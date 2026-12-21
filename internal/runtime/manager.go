package runtime

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/rds"
)

// Deps 는 Manager 가 배선받는 전부다. cmd/manager 가 만든다(§5.15).
type Deps struct {
	Client client.Client // 읽기는 informer cache, 쓰기는 API server
	Cache  *cache.Cache
	PG     pg.Deps
	// RDS 는 리더 전체에 하나인 중앙 RDS worker 다. 그 Sink 는 Cache 다. nil 이면 RDS 관측이 없다.
	RDS   *rds.Worker
	Clock Clock
	// Options 는 Validate 를 통과한 Manager option 이다.
	Options config.Manager
	// ManagerFacts 는 이 Manager Pod 의 image 와 "최신 revision·Ready" 근거다.
	ManagerFacts func(ctx context.Context) control.ManagerFacts
	Log          logr.Logger
	// Recorder 가 nil 이면 event 를 남기지 않는다.
	Recorder record.EventRecorder
}

// Manager 는 리더 수명 하나의 실행 주체 대장이다. New 는 값만 만들고 아무것도 띄우지 않는다.
type Manager struct {
	deps   Deps
	exec   apply.Executor
	names  map[string]bool // --watch-names. nil 이면 범위 안 전체
	timing control.Timing

	// apiTimeout 은 tick 안의 API 단계 하나의 한도, joinTimeout 은 리더 수명이 끝난 뒤 관측 worker 합류를 기다리는 한도,
	// stallLimit 은 /healthz 가 반복이 멈췄다고 보는 경과다. New 가 기본값을 넣고 테스트만 줄인다.
	apiTimeout  time.Duration
	joinTimeout time.Duration
	stallLimit  time.Duration

	// sched 와 startedAt 은 리더 수명 하나의 값이다. Start 가 정한다.
	sched     *Scheduler
	startedAt time.Time

	mu        sync.Mutex
	ctx       context.Context
	accepting bool
	actors    map[observation.CRKey]*actor
	wg        sync.WaitGroup
}

const (
	// defaultAPITimeout 은 tick 안의 API 단계(CR Get, 사실 읽기, Precheck, status 커밋, 효과, 자격 읽기) 하나의 한도다.
	// rest.Config.Timeout 은 informer 의 watch 연결까지 끊으므로 쓰지 않고 단계마다 ctx 로 건다. 효과 단계는 쓰기 여러 번이
	// 한 한도에 들어가므로 쓰기 한 번(보통 수십 ms)보다 넉넉히 둔다. 넘기면 그 tick 을 끝내고 다음 tick 이 이어 간다(Q5).
	defaultAPITimeout = 15 * time.Second
	// defaultJoinTimeout 은 리더 수명이 끝난 뒤 actor 하나가 관측 worker 합류를 기다리는 한도다. worker 는 PostgresTimeout
	// 안에 ctx 취소를 따르므로 정상이면 닿지 않는다.
	defaultJoinTimeout = 10 * time.Second
	// tickAPISteps 는 tick 하나가 apiTimeout 을 거는 단계 수다(CR Get, 사실 읽기, ManagerFacts, Precheck, status 커밋,
	// 효과, 자격 읽기). 단계를 늘리면 이 값도 늘린다 — 아래 한도가 정상 tick 의 최악보다 작아지면 liveness 가 느린 리더를
	// 재시작해 Lease 가 흔들린다.
	tickAPISteps = 7
	// defaultStallLimit 은 tick 하나 또는 cron 예정 하나가 이만큼 끝나지 않으면 /healthz 가 실패하는 경과다.
	// 모든 API 단계가 한도까지 걸린 tick(7×15s)에 1분을 더한 값이라 한도 안에 끝나는 tick 은 여기에 닿지 않는다.
	defaultStallLimit = tickAPISteps*defaultAPITimeout + time.Minute
)

// New 는 값만 만든다. goroutine 을 띄우지 않는다.
func New(deps Deps) *Manager {
	m := &Manager{
		deps:        deps,
		exec:        apply.Executor{Client: deps.Client, Clock: deps.Clock, Recorder: deps.Recorder},
		actors:      make(map[observation.CRKey]*actor),
		timing:      timingOf(deps.Options),
		apiTimeout:  defaultAPITimeout,
		joinTimeout: defaultJoinTimeout,
		stallLimit:  defaultStallLimit,
	}
	if len(deps.Options.WatchNames) > 0 {
		m.names = make(map[string]bool, len(deps.Options.WatchNames))
		for _, n := range deps.Options.WatchNames {
			m.names[n] = true
		}
	}
	return m
}

func timingOf(o config.Manager) control.Timing {
	return control.Timing{
		ReconcileInterval:       o.ReconcileInterval,
		ReconcileFastInterval:   o.ReconcileFastInterval,
		DiscoveryInterval:       o.DiscoveryInterval,
		PostgresTimeout:         o.PostgresTimeout,
		MonitorInterval:         o.MonitorInterval,
		MonitorPreparedInterval: o.MonitorPreparedInterval,
		MonitorFastInterval:     o.MonitorFastInterval,
		MetadataFunction:        o.BlueGreenMetadataFunc,
		MetadataInterval:        o.BlueGreenMetadataFuncInterval,
		MetadataPrepared:        o.BlueGreenMetadataFuncPreparedInterval,
		MetadataFast:            o.BlueGreenMetadataFuncFastInterval,
	}
}

// NeedLeaderElection 은 항상 true 다. 판단과 쓰기는 리더 하나만 한다.
func (m *Manager) NeedLeaderElection() bool { return true }

// call 은 tick 의 API 단계 하나를 apiTimeout 안에서 부른다.
func (m *Manager) call(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, m.apiTimeout)
	defer cancel()
	return fn(ctx)
}

// Healthy 는 /healthz 의 반복 확인이다(§5.15). tick 하나가 stallLimit 넘게 끝나지 않았거나, cron 예정이 stallLimit 넘게
// 지났는데 Scheduler 가 전달하지 않았으면 실패한다. 리더가 아닌 복제본에는 이 반복이 없으므로 언제나 통과한다 —
// follower 는 정상 대기자다. 판단과 같은 Clock 으로 잰다.
func (m *Manager) Healthy(_ *http.Request) error {
	now := m.deps.Clock.Now()
	m.mu.Lock()
	sched, accepting := m.sched, m.accepting
	for key, a := range m.actors {
		if at := a.tickStartedAt(); !at.IsZero() && now.Sub(at) > m.stallLimit {
			m.mu.Unlock()
			return fmt.Errorf("tick of %s/%s running since %s", key.Namespace, key.Name, at.UTC().Format(time.RFC3339))
		}
	}
	m.mu.Unlock()
	if !accepting || sched == nil {
		return nil
	}
	if key, at, ok := sched.earliest(); ok && now.Sub(at) > m.stallLimit {
		return fmt.Errorf("upgrade window of %s/%s due at %s not delivered", key.Namespace, key.Name, at.UTC().Format(time.RFC3339))
	}
	return nil
}

// Start 는 리더 수명 하나를 돈다. ctx 가 끝나면 새 actor 를 막고 전부 합류시킨 뒤 돌아온다.
// 합류 자체에 timeout 을 두지 않는다 — 돌아오기 전에는 controller-runtime 이 Lease 를 놓지 않는다. 대신 합류를 늦추는
// 일(tick 의 API 단계, 관측 worker 합류)마다 한도가 있어 합류가 유한하게 끝난다.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	m.ctx = ctx
	m.accepting = true
	m.startedAt = m.deps.Clock.Now()
	m.sched = NewScheduler(m.deps.Clock, m.deliver)
	m.mu.Unlock()
	schedDone := make(chan struct{})
	go func() { defer close(schedDone); _ = m.sched.Run(ctx) }()
	var rdsDone chan struct{}
	if m.deps.RDS != nil {
		rdsDone = make(chan struct{})
		go func() { defer close(rdsDone); m.deps.RDS.Run(ctx) }()
	}

	var list v1alpha1.PgBouncerAuroraList
	opts := []client.ListOption{}
	if ns := m.deps.Options.WatchNamespace; ns != "" {
		opts = append(opts, client.InNamespace(ns))
	}
	if err := m.deps.Client.List(ctx, &list, opts...); err != nil {
		// 목록을 읽지 못해도 watch 가 CR 마다 Reconcile 을 부르므로 actor 는 그 경로로 생긴다.
		m.deps.Log.Error(err, "list custom resources at leader start")
	}
	// startup edge 는 리더가 시작할 때 이미 있던 CR 중 upgradeWindow 가 빈 것에만 준다. ID 는 리더 시작 시각이라
	// 같은 리더 수명에서 두 번 생기지 않는다. cron 이 있는 CR 은 Scheduler 가 놓친 edge 를 복원한다.
	startup := control.ApprovalEvent{ID: startupEventID(m.startedAt), Source: SourceStartup, OccurredAt: m.startedAt}
	for i := range list.Items {
		key := observation.CRKey{Namespace: list.Items[i].Namespace, Name: list.Items[i].Name}
		if list.Items[i].Spec.Agent.UpgradeWindow == "" {
			m.deliver(key, startup)
		} else {
			m.Notify(key)
		}
	}

	<-ctx.Done()
	m.mu.Lock()
	m.accepting = false
	m.mu.Unlock()
	m.wg.Wait()
	<-schedDone
	if rdsDone != nil {
		<-rdsDone // Run 이 돌아온 뒤에는 cache 에 쓰지 않는다
	}
	return nil
}

// Notify 는 CR 하나의 actor 를 깨운다. 없으면 만든다. tick 을 여기서 돌리지 않는다.
func (m *Manager) Notify(key observation.CRKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.accepting || !m.inScope(key) {
		return
	}
	if a, ok := m.actors[key]; ok {
		select {
		case <-a.done:
			// 정리 중인 actor 는 ⑤ 에서 자기를 지운다. 여기서 바로 지우고 새로 만든다.
		default:
			a.notify()
			return
		}
	}
	m.spawnLocked(key)
}

func (m *Manager) inScope(key observation.CRKey) bool {
	if ns := m.deps.Options.WatchNamespace; ns != "" && key.Namespace != ns {
		return false
	}
	return m.names == nil || m.names[key.Name]
}

// deliver 는 허가 edge 를 actor latch 에 넣고 깨운다. actor 가 없으면 만든다 — 리더 시작 뒤에 생긴 CR 도
// 자기 창에서 허가를 받아야 한다. 수락이 닫혔거나 관리 대상이 아니면 버린다.
func (m *Manager) deliver(key observation.CRKey, ev control.ApprovalEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.accepting || !m.inScope(key) {
		return
	}
	a, ok := m.actors[key]
	if ok {
		select {
		case <-a.done:
			ok = false
		default:
		}
	}
	if !ok {
		a = newActor(m, key)
		a.setLatch(ev)
		m.spawnActorLocked(key, a)
		return
	}
	a.setLatch(ev)
	a.notify()
}

// spawnLocked 는 mu 를 잡은 채 부른다. 옛 actor 의 done 이 닫힌 뒤에만 불린다.
func (m *Manager) spawnLocked(key observation.CRKey) {
	m.spawnActorLocked(key, newActor(m, key))
}

// spawnActorLocked 는 미리 만든 actor(예: latch 를 먼저 채운 것)를 띄운다. mu 를 잡은 채 부른다.
func (m *Manager) spawnActorLocked(key observation.CRKey, a *actor) {
	m.actors[key] = a
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		a.run(m.ctx)
		m.mu.Lock()
		if m.actors[key] == a {
			delete(m.actors, key)
			// 끝나기로 정한 뒤 정리 전에 들어온 깨움은 잃지 않는다. 새 actor 가 CR 을 다시 읽는다.
			if len(a.wake) > 0 && m.accepting {
				m.spawnLocked(key)
			}
		}
		m.mu.Unlock()
	}()
	a.notify()
}

// nextOr 는 d 가 0 이하이면 ReconcileInterval 을 쓴다.
func (m *Manager) nextOr(d time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return m.deps.Options.ReconcileInterval
}

// SourceCron·SourceStartup 은 control.ApprovalEvent.Source 의 두 값이다.
const (
	SourceCron    = "cron"
	SourceStartup = "startup"
)

// startupEventID 는 "startup:<UTC RFC3339Nano>" 다. 초 아래까지 적어 같은 초에 시작한 두 리더 수명의 ID 가 갈린다 —
// 초 단위로 자르면 뒤 리더의 startup edge 가 앞 리더가 커밋한 승인과 같은 ID 라 판정되지 않는다.
func startupEventID(at time.Time) string {
	return SourceStartup + ":" + at.UTC().Format(time.RFC3339Nano)
}
