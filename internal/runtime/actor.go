package runtime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/rds"
	"github.com/go-logr/logr"
)

// actor 는 CR 하나의 tick goroutine 이다. 아래 값은 run 을 도는 goroutine 하나만 만진다.
// 예외는 wake 와 latch 두 개다 — Notify·deliver 가 다른 goroutine 에서 들어오므로 채널과 latchMu 로 지킨다.
type actor struct {
	m    *Manager
	key  observation.CRKey
	uid  types.UID            // 빈 값이면 아직 한 번도 Get 하지 못했다
	co   *observe.Coordinator // uid 수명 하나의 관측
	wake chan struct{}        // 용량 1
	done chan struct{}        // run 이 정리까지 끝내고 닫는다

	latchMu sync.Mutex
	latch   *control.ApprovalEvent // 허가 edge. 커밋 성공 + ConsumeAfterStatus 일 때만 비운다. 새 edge 는 덮는다

	schedSpec string // 마지막으로 Warning 을 남긴 잘못된 upgradeWindow. 같은 문자열의 event 를 반복하지 않는다

	firstSeen      map[string]time.Time
	firstSeenGen   int64
	firstSeenAt    time.Time // firstSeenGen 의 관측 시각. slot 이 다시 만들어져 번호가 겹쳐도 다른 generation 으로 본다
	readerRecovery map[control.PgBouncerGroup]map[string]bool

	// tickStart 는 진행 중인 tick 이 시작한 시각(UnixNano)이다. tick 밖이면 0 이다. /healthz 가 다른 goroutine 에서 읽는다.
	tickStart atomic.Int64
}

func newActor(m *Manager, key observation.CRKey) *actor {
	return &actor{
		m:         m,
		key:       key,
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		firstSeen: make(map[string]time.Time),
	}
}

// setLatch 는 허가 edge 를 넣는다. 남아 있는 edge 보다 OccurredAt 이 이르지 않으면 새 것으로 덮는다 — 허가는 한 번 열리면 되고,
// status 에 남을 ID 는 최신이어야 옛 edge 를 다시 만들지 않는다. Scheduler 의 Set 과 fire 는 잠금 밖에서 전달하므로
// 옛 예정의 edge 가 새 예정의 edge 보다 늦게 도착할 수 있다. 그 edge 는 버린다.
func (a *actor) setLatch(ev control.ApprovalEvent) {
	a.latchMu.Lock()
	if a.latch == nil || !ev.OccurredAt.Before(a.latch.OccurredAt) {
		a.latch = &ev
	}
	a.latchMu.Unlock()
}

func (a *actor) latched() *control.ApprovalEvent {
	a.latchMu.Lock()
	defer a.latchMu.Unlock()
	if a.latch == nil {
		return nil
	}
	ev := *a.latch
	return &ev
}

// consumeLatch 는 이번 tick 이 판단에 쓴 edge 일 때만 비운다. 그사이 새 edge 가 왔으면 남긴다.
func (a *actor) consumeLatch(id string) {
	a.latchMu.Lock()
	if a.latch != nil && a.latch.ID == id {
		a.latch = nil
	}
	a.latchMu.Unlock()
}

// notify 는 non-blocking 이다. 이미 깨움이 쌓여 있으면 하나로 합친다.
func (a *actor) notify() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// run 은 tick 을 직렬로 돈다. ctx 가 끝나거나 CR 이 사라지면 정리하고 돌아온다.
func (a *actor) run(ctx context.Context) {
	defer a.cleanup(ctx)
	clock := a.m.deps.Clock
	// 첫 tick 은 깨움(spawn 이 넣는다)을 기다린다.
	select {
	case <-ctx.Done():
		return
	case <-a.wake:
	}
	for ctx.Err() == nil {
		a.tickStart.Store(clock.Now().UnixNano())
		next, stop := a.safeTick(ctx)
		a.tickStart.Store(0)
		if stop {
			return
		}
		t := clock.NewTimer(next)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-a.wake:
			t.Stop()
		case <-t.C():
		}
	}
}

// tickStartedAt 은 진행 중인 tick 의 시작 시각이다. tick 밖이면 zero 다.
func (a *actor) tickStartedAt() time.Time {
	n := a.tickStart.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// cleanup 순서: ① Coordinator.Stop ② RDS Unregister ③ cache.DeleteCR ④ done 닫기.
// Unregister 가 먼저여야 진행 중 RDS 회차가 지운 slot 을 되살리지 않는다.
// ⑤ actors 에서 자기 삭제는 spawnLocked 의 goroutine 이 한다.
func (a *actor) cleanup(ctx context.Context) {
	if a.co != nil {
		a.stopObservation(ctx)
	}
	if a.m.deps.RDS != nil {
		a.m.deps.RDS.Unregister(a.key)
	}
	if a.m.sched != nil {
		a.m.sched.Remove(a.key)
	}
	a.m.deps.Cache.DeleteCR(a.key)
	close(a.done)
}

// stopObservation 은 Coordinator 를 멈추고 worker 합류를 기다린다. 리더 수명(ctx)이 살아 있는 동안은 끝까지 기다리고,
// 리더 수명이 끝난 뒤에는 joinTimeout 까지만 기다린다. 관측 worker 는 Postgres 읽기와 관측 cache 쓰기만 하므로
// 남겨 두어도 새 리더의 Kubernetes 쓰기를 덮지 못한다 — 합류를 기다리는 이유(늦은 Kubernetes 쓰기)가 여기에는 없다.
// 이 한도가 없으면 ctx 를 무시하는 worker 하나가 Start 의 합류를 kubelet 이 강제로 끝낼 때까지 붙잡고, 그동안 Lease 를
// 쥔 채 아무 CR 도 판단하지 않는다. 시간은 판단 시각이 아니라 안전 한도라 벽시계로 잰다.
func (a *actor) stopObservation(ctx context.Context) {
	stopped := make(chan struct{})
	co := a.co
	go func() {
		co.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		return
	case <-ctx.Done():
	}
	t := time.NewTimer(a.m.joinTimeout)
	defer t.Stop()
	select {
	case <-stopped:
	case <-t.C:
		a.m.deps.Log.Error(errObservationJoin, "leaving observation workers behind at shutdown",
			"namespace", a.key.Namespace, "name", a.key.Name, "waited", a.m.joinTimeout)
	}
}

var errObservationJoin = errors.New("observation workers did not stop in time")

// tick 은 §5.13 5번의 순서로 한 번 돈다. 다음 간격과 actor 종료 여부를 돌려준다.
// API 를 부르는 단계마다 apiTimeout 을 건다. API server 가 응답하지 않아도 tick 이 끝나고, 종료 합류도 그 안에 끝난다.
func (a *actor) tick(ctx context.Context) (time.Duration, bool) {
	m := a.m
	log := m.deps.Log.WithValues("namespace", a.key.Namespace, "name", a.key.Name)

	// 1 CR Get·UID·삭제 확인. 읽지 못한 것과 없는 것은 다르다.
	var cr v1alpha1.PgBouncerAurora
	if err := m.call(ctx, func(ctx context.Context) error {
		return m.deps.Client.Get(ctx, client.ObjectKey{Namespace: a.key.Namespace, Name: a.key.Name}, &cr)
	}); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, true
		}
		if ctx.Err() == nil {
			log.Error(err, "read custom resource")
		}
		return m.deps.Options.ReconcileInterval, false
	}
	if !cr.DeletionTimestamp.IsZero() || !m.inScope(a.key) {
		return 0, true
	}
	if cr.UID != a.uid {
		a.resetLifetime(ctx, cr.UID)
	}

	// 2 Merge·SpecFacts
	in, rejects := apply.Merge(&cr)

	// 4 에서 쓰는 status 사실을 먼저 읽는다. 3 의 Blue/Green 등록이 활성 전환을 본다.
	cur, col := fromStatus(cr.Status)
	opts := apply.SpecFacts(in)

	// 3 cron 등록과 rds.Register. 잘못된 upgradeWindow 는 Warning event·로그로만 알리고 gate 를 닫지 않는다(D-74).
	a.setSchedule(&cr, log)
	// 끝나지 않은 Blue/Green 전환이 있으면 spec 이 기능을 꺼도 관측을 이어 간다(D-85).
	var epoch uint64
	if m.deps.RDS != nil {
		epoch = m.deps.RDS.Register(a.key, rds.Registration{
			Cluster:          opts.ClusterName,
			BlueGreenEnabled: opts.BlueGreenEnabled || (cur.Active() && cur.Transition == control.TransitionBlueGreen),
		})
	}

	// 4 Snapshot 조립
	view := m.deps.Cache.Load(a.key)
	a.updateFirstSeen(view.Discovery)
	var kube *control.KubernetesFacts
	// 승인 뒤 처음 목표를 고정할 때만 관측한 key 원문을 보관한다. Precheck는
	// 더 늦은 시점의 조회라 판단에 사용한 세대와 다른 내용을 돌려줄 수 있다.
	var current map[control.PgBouncerGroup]string
	if r := col.AgentRollout; r != nil && !r.CutoverOpaque && len(r.CutoverDesired) == 0 {
		current = make(map[control.PgBouncerGroup]string, len(in.Groups))
	}
	_ = m.call(ctx, func(ctx context.Context) error {
		kube = readKubernetes(ctx, m.deps.Client, &cr, in, current)
		return nil
	})
	snap := control.Snapshot{
		Now: m.deps.Clock.Now(),
		CR: control.CRFacts{
			Namespace:    cr.Namespace,
			Name:         cr.Name,
			UID:          string(cr.UID),
			Generation:   cr.Generation,
			Deleting:     !cr.DeletionTimestamp.IsZero(),
			SpecRejected: rejects,
		},
		Options:         opts,
		ContractVersion: contract.Version,
		Timing:          m.timing,
		Transition:      cur,
		Collect:         col,
		FirstSeen:       maps.Clone(a.firstSeen),
		ReaderRecovery:  a.readerRecovery,
		Kubernetes:      kube,
		Approval:        a.latched(),
	}
	observed(&snap, view, epoch)
	if m.deps.ManagerFacts != nil {
		_ = m.call(ctx, func(ctx context.Context) error {
			snap.Manager = m.deps.ManagerFacts(ctx)
			return nil
		})
	}
	normalizeImages(&snap)

	// 5 판단은 정확히 한 번
	d := control.Decide(snap)
	a.readerRecovery = d.ReaderRecovery

	// 6 Precheck. 실패하면 status 도 쓰지 않는다.
	var cms map[control.PgBouncerGroup]*corev1.ConfigMap
	if err := m.call(ctx, func(ctx context.Context) (err error) {
		cms, err = m.exec.Precheck(ctx, &cr)
		return err
	}); err != nil {
		if ctx.Err() == nil {
			log.Error(err, "precheck group config maps")
		}
		return m.nextOr(d.NextTick), false
	}

	// 7 status 변환과 조건부 커밋. 내용이 같아도 커밋한다(D-46).
	cutover, err := fixCutover(in, d.Status.Collect.AgentRollout, cr.Status, current)
	if err != nil {
		log.Error(err, "render cutover desired")
		return m.nextOr(d.NextTick), false
	}
	status, trimmed := toStatus(d.Status, d.Gate.Reasons, cutover, cr.Status, cr.Generation, snap.Now)
	for _, t := range trimmed {
		log.Info("condition message truncated", "type", t)
	}
	if err := m.call(ctx, func(ctx context.Context) error { return m.exec.CommitStatus(ctx, &cr, status) }); err != nil {
		switch {
		case ctx.Err() != nil:
		case errors.Is(err, apply.ErrStale):
			log.V(1).Info("status commit stale", "err", err.Error())
		default:
			log.Error(err, "commit status")
		}
		return m.nextOr(d.NextTick), false
	}
	if !statusEqual(cr.Status, status) {
		log.V(1).Info("status changed", "generation", cr.Generation)
		a.recordConditionChanges(&cr, cr.Status.Conditions, status.Conditions)
		a.recordGateReasons(&cr, cr.Status.Report, status.Report)
	}

	// 8 승인 latch 소비. 커밋이 성공했고 control 이 소비를 정한 edge 만 비운다.
	if d.Approval == control.ApprovalConsumeAfterStatus && snap.Approval != nil {
		a.consumeLatch(snap.Approval.ID)
	}

	// 9~14 효과. 실패해도 관측과 예약은 계속한다.
	if err := m.call(ctx, func(ctx context.Context) error { return m.exec.Effects(ctx, in, d, cms, cutover) }); err != nil && ctx.Err() == nil {
		log.Error(err, "apply effects")
	}

	// 15 자격을 채우고 관측 계획을 넘긴다. 자격을 읽지 못하면 넘기지 않는다.
	plan := d.Observation
	var creds observation.Credentials
	if err := m.call(ctx, func(ctx context.Context) (err error) {
		creds, err = a.credentials(ctx, &cr)
		return err
	}); err != nil {
		if ctx.Err() == nil {
			log.Error(err, "read manager secret; keeping current observation plan")
		}
	} else {
		plan.Credentials = creds
		a.co.Sync(plan)
	}

	// 16 status 커밋이 성공한 뒤에만 당긴다. 기다리지 않는다.
	if m.deps.RDS != nil && !d.RefreshRDS.IsZero() {
		m.deps.RDS.Refresh(a.key, d.RefreshRDS)
	}

	// 17 다음 tick
	return m.nextOr(d.NextTick), false
}

// resetLifetime 은 새 CR 수명을 시작한다. 옛 관측을 멈추고 지운 뒤 새 Coordinator 를 띄운다.
func (a *actor) resetLifetime(ctx context.Context, uid types.UID) {
	if a.co != nil {
		// Stop → Unregister → DeleteCR(§5.13). 등록을 남기면 옛 수명의 회차가 새 수명의 slot 을 되살리고,
		// 마지막 성공 기록 때문에 새 수명의 첫 Refresh 가 "이미 만족" 으로 무시된다.
		a.stopObservation(ctx)
		if a.m.deps.RDS != nil {
			a.m.deps.RDS.Unregister(a.key)
		}
		a.m.deps.Cache.DeleteCR(a.key)
		// 이전 수명의 허가 latch 와 cron 등록도 버린다. 새 수명의 status 로 놓친 edge 를 다시 판단한다.
		a.latchMu.Lock()
		a.latch = nil
		a.latchMu.Unlock()
		if a.m.sched != nil {
			a.m.sched.Remove(a.key)
		}
		a.schedSpec = ""
	}
	a.uid = uid
	a.co = observe.New(a.key, a.m.deps.Cache, a.m.deps.PG)
	a.co.Start(ctx)
	clear(a.firstSeen)
	a.firstSeenGen = 0
	a.firstSeenAt = time.Time{}
	a.readerRecovery = nil
}

// updateFirstSeen 은 §5.13 4단계의 FirstSeen 규칙이다. source lane 의 live generation 이 바뀐 tick 에만 갱신한다.
func (a *actor) updateFirstSeen(disc map[observation.Lane]observation.Discovery) {
	src := disc[observation.LaneSource].Current
	if src == nil || src.Source != observation.GenerationLive || (src.Number == a.firstSeenGen && src.ObservedAt.Equal(a.firstSeenAt)) {
		return
	}
	members := make(map[string]struct{}, len(src.Topology.Readers)+1)
	if src.Topology.Writer != "" {
		members[src.Topology.Writer] = struct{}{}
	}
	for _, r := range src.Topology.Readers {
		members[r] = struct{}{}
	}
	for id := range members {
		if _, ok := a.firstSeen[id]; !ok {
			a.firstSeen[id] = src.ObservedAt
		}
	}
	for id := range a.firstSeen {
		if _, ok := members[id]; !ok {
			delete(a.firstSeen, id)
		}
	}
	a.firstSeenGen, a.firstSeenAt = src.Number, src.ObservedAt
}

// credentials 는 Aurora 관측 계정만 읽는다. PgBouncer 콘솔 계정으로 대체하지 않는다.
func (a *actor) credentials(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (observation.Credentials, error) {
	var s corev1.Secret
	if err := a.m.deps.Client.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: cr.Spec.Secrets.Manager}, &s); err != nil {
		return observation.Credentials{}, err
	}
	u := string(s.Data[contract.SecretKeyDiscoveryUsername])
	p := string(s.Data[contract.SecretKeyDiscoveryPassword])
	if u == "" || p == "" {
		return observation.Credentials{}, errNoCredentials
	}
	return observation.Credentials{Username: u, Password: p}, nil
}

// fixCutover 는 cutover Publication 을 status 에 넣을 wire 바이트로 고정한다.
// 이미 고정한 목표가 우선이다. 처음 고정할 때도 현재 게시물이 있으면 새 spec으로 다시 렌더하지 않는다.
func fixCutover(in apply.RenderInput, r *control.AgentRollout, prev v1alpha1.PgBouncerAuroraStatus, current map[control.PgBouncerGroup]string) (map[control.PgBouncerGroup][]byte, error) {
	if r == nil || len(r.CutoverDesired) == 0 {
		return nil, nil
	}
	var prevRaw map[string]string
	if c := prev.Collect; c != nil && c.AgentRollout != nil && c.AgentRollout.ApprovalID == r.ApprovalID {
		prevRaw = c.AgentRollout.CutoverDesired
	}
	out := make(map[control.PgBouncerGroup][]byte, len(r.CutoverDesired))
	missing := make(map[control.PgBouncerGroup]control.Publication)
	for g, pub := range r.CutoverDesired {
		if raw, ok := prevRaw[g.String()]; ok {
			out[g] = []byte(raw)
		} else if raw, ok := current[g]; ok {
			out[g] = []byte(raw)
		} else {
			missing[g] = pub
		}
	}
	if len(missing) > 0 {
		fresh, err := apply.CutoverBytes(in, missing)
		if err != nil {
			return nil, err
		}
		maps.Copy(out, fresh)
	}
	return out, nil
}

// conditionWarnWhenFalse 는 False 가 운영자에게 경고인 condition 이다. 나머지는 상태 변화 알림이다.
var conditionWarnWhenFalse = map[string]bool{
	control.CondReady: true, control.CondSpecAccepted: true, control.CondAgentCompatible: true,
}

// recordConditionChanges 는 커밋된 status 에서 값이나 사유가 바뀐 condition 마다 event 를 하나 남긴다.
// 같은 내용의 tick 은 event 를 만들지 않는다(statusEqual 이 거짓일 때만 부른다).
func (a *actor) recordConditionChanges(cr *v1alpha1.PgBouncerAurora, prev, next []metav1.Condition) {
	rec := a.m.deps.Recorder
	if rec == nil {
		return
	}
	for _, c := range next {
		if p := meta.FindStatusCondition(prev, c.Type); p != nil && p.Status == c.Status && p.Reason == c.Reason {
			continue
		}
		kind := corev1.EventTypeNormal
		if c.Status == metav1.ConditionFalse && conditionWarnWhenFalse[c.Type] {
			kind = corev1.EventTypeWarning
		}
		msg := c.Message
		if len(msg) > 1024 {
			msg = truncateUTF8(msg, 1024)
		}
		rec.Eventf(cr, kind, c.Reason, "%s=%s: %s", c.Type, c.Status, msg)
	}
}

// recordGateReasons 는 report.gateReasons 가 바뀐 커밋마다 event 하나를 남긴다. 이유가 생기거나 바뀌면 Warning,
// 모두 사라지면 Normal 이다. Gate.Reasons 는 control 이 정한 순서라 같은 상태의 tick 은 같은 목록을 낸다.
func (a *actor) recordGateReasons(cr *v1alpha1.PgBouncerAurora, prev, next *v1alpha1.ReportStatus) {
	rec := a.m.deps.Recorder
	if rec == nil {
		return
	}
	var was, now []string
	gate := ""
	if prev != nil {
		was = prev.GateReasons
	}
	if next != nil {
		now, gate = next.GateReasons, next.Gate
	}
	if slices.Equal(was, now) {
		return
	}
	if len(now) == 0 {
		rec.Eventf(cr, corev1.EventTypeNormal, "GateReasonsCleared", "gate=%s: no remaining gate reasons", gate)
		return
	}
	msg := strings.Join(now, "; ")
	if len(msg) > 1024 {
		msg = truncateUTF8(msg, 1024)
	}
	rec.Eventf(cr, corev1.EventTypeWarning, "GateReasons", "gate=%s: %s", gate, msg)
}

// rdsFor 는 cache 의 RDS 사본을 이번 등록 번호로 거른다(§5.13 4단계). 최근 회차가 다른 번호면 넣지 않고,
// 마지막 성공만 다른 번호면 그것만 비운다. cache 에서 지우지는 않는다.
func rdsFor(v *observation.RDS, epoch uint64) *observation.RDS {
	if v == nil || epoch == 0 || v.LatestAttempt.Registration != epoch {
		return nil
	}
	if v.LastSuccess != nil && v.LastSuccess.Registration != epoch {
		v.LastSuccess = nil
	}
	return v
}

// setSchedule 은 이 CR 의 upgradeWindow 를 Scheduler 에 넣는다. 같은 잘못된 문자열은 한 번만 알린다.
func (a *actor) setSchedule(cr *v1alpha1.PgBouncerAurora, log logr.Logger) {
	sched := a.m.sched
	if sched == nil {
		return
	}
	lastID := ""
	if ap := cr.Status.Collect; ap != nil && ap.AgentApproval != nil {
		lastID = ap.AgentApproval.ID
	}
	spec := cr.Spec.Agent.UpgradeWindow
	err := sched.Set(a.key, spec, lastID)
	if err == nil {
		a.schedSpec = ""
		return
	}
	if a.schedSpec == spec {
		return
	}
	a.schedSpec = spec
	log.Error(err, "invalid spec.agent.upgradeWindow; agent upgrades will not be approved by this window", "upgradeWindow", spec)
	if a.m.deps.Recorder != nil {
		a.m.deps.Recorder.Eventf(cr, corev1.EventTypeWarning, "InvalidUpgradeWindow",
			"spec.agent.upgradeWindow %q: %v", spec, err)
	}
}

// observed 는 관측 cache 의 사본을 Snapshot 에 옮긴다. View 의 field 가 늘면 여기도 늘어야 하므로 한 곳에 둔다
// (TestObservedCarriesEveryViewField 가 빠진 field 를 잡는다).
func observed(s *control.Snapshot, v cache.View, epoch uint64) {
	s.Discovery = v.Discovery
	s.Probes = v.Probes
	s.Metadata = v.Metadata
	s.RDS = rdsFor(v.RDS, epoch)
}

// panicBackoff 는 tick 이 panic 한 뒤 같은 CR 을 다시 보기까지의 간격이다. 같은 입력이면 다시 panic 할 가능성이
// 높으므로 짧게 두지 않는다. 그동안 다른 CR 의 actor 는 그대로 돈다.
const panicBackoff = 30 * time.Second

// safeTick 은 CR 하나의 tick panic 이 프로세스를 끝내지 않게 가둔다. 가두지 않으면 리더가 죽고, Lease 를 넘겨받은
// 복제본이 같은 CR 에서 다시 죽어 두 복제본이 번갈아 crash loop 에 빠진다. controller-runtime 의 RecoverPanic 은
// Reconcile 경로에만 걸리고 actor goroutine 에는 닿지 않는다.
func (a *actor) safeTick(ctx context.Context) (next time.Duration, stop bool) {
	defer func() {
		if r := recover(); r != nil {
			log := a.m.deps.Log.WithValues("namespace", a.key.Namespace, "name", a.key.Name)
			log.Error(fmt.Errorf("panic: %v", r), "tick panicked; retrying later", "stack", string(debug.Stack()), "retryAfter", panicBackoff)
			if rec := a.m.deps.Recorder; rec != nil {
				var cr v1alpha1.PgBouncerAurora
				if err := a.m.call(ctx, func(ctx context.Context) error {
					return a.m.deps.Client.Get(ctx, client.ObjectKey{Namespace: a.key.Namespace, Name: a.key.Name}, &cr)
				}); err == nil {
					rec.Eventf(&cr, corev1.EventTypeWarning, "TickPanic", "tick panicked: %v", r)
				}
			}
			next, stop = panicBackoff, false
		}
	}()
	return a.tick(ctx)
}
