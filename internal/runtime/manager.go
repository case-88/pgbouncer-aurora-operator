// §5.13 · internal/runtime · Manager: 리더 수명의 실행 주체 대장
//
// 리더가 된 복제본에서 중앙 RDS worker(4), Agent 교체 시각 관리자(7), CR 별 actor(6)를 시작하고,
// leader-work context 가 끝나면 새 작업 수락을 닫고 전부 동기로 합류한 뒤 돌아온다. Reconcile 은 Notify 로만 들어온다.
package runtime

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/rds"
)

// Deps 는 Manager 가 배선받는 전부다. cmd 가 만든다(§5.15).
type Deps struct {
	Client client.Client // informer cache 읽기 + API 쓰기
	Cache  *cache.Cache
	RDS    *rds.Worker
	PG     pg.Deps
	Clock  Clock
	// Options 는 검증이 끝난 Manager option 이다.
	Options config.Manager
	// ManagerFacts 는 이 Manager Pod 의 image 와 "최신 revision·Ready·리더" 여부다(agent-upgrade.md).
	ManagerFacts func(ctx context.Context) control.ManagerFacts
	Log          logr.Logger
	// Recorder 는 거부·전환 사건을 Kubernetes event 로 남긴다. nil 이면 남기지 않는다.
	Recorder record.EventRecorder
}

// Manager 는 리더 수명 하나의 실행 주체 대장이다.
type Manager struct {
	deps  Deps
	exec  apply.Executor
	sched *Scheduler

	mu        sync.Mutex
	ctx       context.Context // leader-work. Start 안에서만 유효
	accepting bool
	actors    map[observation.CRKey]*actor
	wg        sync.WaitGroup
	startedAt time.Time
	names     map[string]bool // --watch-names. 비면 전체
}

// New 는 아직 아무것도 띄우지 않는다.
func New(deps Deps) *Manager {
	m := &Manager{deps: deps, exec: apply.Executor{Client: deps.Client, Clock: deps.Clock}, actors: map[observation.CRKey]*actor{}}
	if len(deps.Options.WatchNames) > 0 {
		m.names = map[string]bool{}
		for _, n := range deps.Options.WatchNames {
			m.names[n] = true
		}
	}
	m.sched = NewScheduler(deps.Clock, m.deliver)
	return m
}

// NeedLeaderElection 은 controller-runtime 에게 리더에서만 Start 하라고 알린다.
func (m *Manager) NeedLeaderElection() bool { return true }

func (m *Manager) managed(name string) bool { return m.names == nil || m.names[name] }

// Start 는 leader-work 수명이다. ctx 가 끝나면 새 작업 수락을 닫고 모든 주체를 동기로 합류한 뒤 돌아온다.
// controller-runtime Runnable 계약: 돌아오면 Manager 프로세스가 끝난다(Lease 상실은 오류 종료, 정상 종료는 합류 뒤 Lease 해제).
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	m.ctx = ctx
	m.accepting = true
	m.startedAt = m.deps.Clock.Now()
	m.mu.Unlock()

	// 4 · 7: 리더 전체 주체
	var leaderWG sync.WaitGroup
	leaderWG.Add(2)
	go func() { defer leaderWG.Done(); m.deps.RDS.Run(ctx) }()
	go func() { defer leaderWG.Done(); m.sched.Run(ctx) }()

	// 기동 시점의 관리 대상 전부에 actor 를 만든다. upgradeWindow 가 없는 CR 은 startup edge 를 한 번 받는다.
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := m.deps.Client.List(ctx, list, client.InNamespace(m.deps.Options.WatchNamespace)); err != nil {
		m.close()
		leaderWG.Wait()
		return fmt.Errorf("runtime: list CRs: %w", err)
	}
	startupID := SourceStartup + "-" + m.startedAt.UTC().Format(time.RFC3339)
	for i := range list.Items {
		cr := &list.Items[i]
		if !m.managed(cr.Name) || cr.DeletionTimestamp != nil {
			continue
		}
		a := m.actorFor(observation.CRKey{Namespace: cr.Namespace, Name: cr.Name})
		if a != nil && cr.Spec.Agent.UpgradeWindow == "" {
			a.deliver(control.ApprovalEvent{ID: startupID, Source: SourceStartup, OccurredAt: m.startedAt})
		}
	}

	<-ctx.Done()
	m.close()
	m.wg.Wait()     // CR 별 runtime(actor → Coordinator → worker) 합류
	leaderWG.Wait() // 중앙 RDS worker · Agent 교체 시각 관리자 합류
	return nil
}

func (m *Manager) close() {
	m.mu.Lock()
	m.accepting = false
	m.mu.Unlock()
}

// Notify 는 Reconcile 의 얇은 진입점이다. 수락이 닫혔으면 버린다.
func (m *Manager) Notify(key observation.CRKey) {
	if a := m.actorFor(key); a != nil {
		a.notify()
	}
}

// deliver 는 scheduler 의 edge 를 CR actor 에 latch 한다. actor 가 없으면 만든다(cron 은 나중에 생긴 CR 에도 적용된다).
func (m *Manager) deliver(key observation.CRKey, ev control.ApprovalEvent) {
	if a := m.actorFor(key); a != nil {
		a.deliver(ev)
	}
}

// actorFor 는 actor 를 찾거나 만든다. 수락이 닫혔거나 관리 대상이 아니면 nil.
func (m *Manager) actorFor(key observation.CRKey) *actor {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.accepting || !m.managed(key.Name) {
		return nil
	}
	if a, ok := m.actors[key]; ok {
		return a
	}
	a := newActor(m, key)
	m.actors[key] = a
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		a.run(m.ctx)
		m.mu.Lock()
		if m.actors[key] == a {
			delete(m.actors, key)
		}
		m.mu.Unlock()
	}()
	return a
}

// timing 은 option 중 판단에 필요한 주기·제한이다.
func (m *Manager) timing() control.Timing {
	o := m.deps.Options
	return control.Timing{
		ReconcileInterval: o.ReconcileInterval, ReconcileFastInterval: o.ReconcileFastInterval,
		DiscoveryInterval: o.DiscoveryInterval, PostgresTimeout: o.PostgresTimeout, PostgresConnectInterval: o.PostgresConnectInterval,
		MonitorInterval: o.MonitorInterval, MonitorPreparedInterval: o.MonitorPreparedInterval, MonitorFastInterval: o.MonitorFastInterval,
		MetadataFunction: o.BlueGreenMetadataFunc, MetadataInterval: o.BlueGreenMetadataFuncInterval,
		MetadataPrepared: o.BlueGreenMetadataFuncPreparedInterval, MetadataFast: o.BlueGreenMetadataFuncFastInterval,
	}
}

// report 는 status 가 바뀐 tick 에서 거부·전환 사건을 event 로 남긴다(RBAC: events create·patch).
func (m *Manager) report(cr *v1alpha1.PgBouncerAurora, prev, next v1alpha1.PgBouncerAuroraStatus) {
	if m.deps.Recorder == nil {
		return
	}
	prevAccepted, nextAccepted := conditionTrue(prev, "SpecAccepted"), conditionTrue(next, "SpecAccepted")
	if prevAccepted && !nextAccepted {
		m.deps.Recorder.Event(cr, corev1.EventTypeWarning, "SpecRejected", conditionMessage(next, "SpecAccepted"))
	}
	pt, nt := transitionKey(prev), transitionKey(next)
	if pt != nt && nt != "" {
		m.deps.Recorder.Event(cr, corev1.EventTypeNormal, "Transition", nt)
	}
}

func conditionTrue(st v1alpha1.PgBouncerAuroraStatus, typ string) bool {
	for _, c := range st.Conditions {
		if c.Type == typ {
			return c.Status == "True"
		}
	}
	return true // 조건이 없으면 거부가 아니다
}

func conditionMessage(st v1alpha1.PgBouncerAuroraStatus, typ string) string {
	for _, c := range st.Conditions {
		if c.Type == typ {
			return c.Message
		}
	}
	return ""
}

func transitionKey(st v1alpha1.PgBouncerAuroraStatus) string {
	t := st.Transition
	if t == nil {
		return ""
	}
	s := string(t.Transition) + " " + t.Phase + "/" + t.Step
	if t.EndedAt != nil {
		s += " ended"
		if t.Exit != "" {
			s += " " + string(t.Exit)
		}
	}
	return s
}
