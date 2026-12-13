// §5.13 · internal/runtime · CR 별 control tick actor(실행 주체 6)
//
// 한 CR 의 tick 은 이 goroutine 하나가 소유한다. wake(informer 알림)와 timer(Decision.NextTick)를 한 select 에서 받아
// 같은 CR 의 판단과 API 쓰기가 겹치지 않게 한다. 알림이 몰리면 대기 신호 하나로 합친다.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/rds"
)

type actor struct {
	key   observation.CRKey
	m     *Manager
	coord *observe.Coordinator
	wake  chan struct{}

	mu    sync.Mutex
	latch *control.ApprovalEvent // Agent 교체 허가 edge. status 커밋이 결과를 내구화할 때까지 유지
	done  chan struct{}
	// uid 는 이 actor 가 보고 있는 CR 수명이다. 같은 이름의 새 UID 를 보면 관측·등록·latch 를 버리고 새 수명으로 시작한다(overview.md "새 UID 는 이전 CR 의 캐시, 커서, 타이머를 상속하지 않는다").
	uid string
	ctx context.Context
}

func newActor(m *Manager, key observation.CRKey) *actor {
	return &actor{key: key, m: m, coord: observe.New(key, m.deps.Cache, m.deps.PG), wake: make(chan struct{}, 1), done: make(chan struct{})}
}

// notify 는 informer 알림이다. 이미 대기 신호가 있으면 합친다.
func (a *actor) notify() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// deliver 는 허가 edge 를 latch 한다. 같은 ID 는 한 번만. 다른 ID 가 이미 latch 돼 있으면 더 최근 것으로 바꾼다(1차: edge 는 한 번성이며 최신 예정만 복원).
func (a *actor) deliver(ev control.ApprovalEvent) {
	a.mu.Lock()
	if a.latch == nil || a.latch.ID != ev.ID {
		e := ev
		a.latch = &e
	}
	a.mu.Unlock()
	a.notify()
}

func (a *actor) pending() *control.ApprovalEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.latch == nil {
		return nil
	}
	e := *a.latch
	return &e
}

func (a *actor) consume(id string) {
	a.mu.Lock()
	if a.latch != nil && a.latch.ID == id {
		a.latch = nil
	}
	a.mu.Unlock()
}

// run 은 actor 의 수명이다. ctx 는 leader-work 다. 돌아오면 Coordinator·RDS 등록·cache 항목이 모두 정리된 뒤다.
func (a *actor) run(ctx context.Context) {
	defer close(a.done)
	a.ctx = ctx
	a.coord.Start(ctx)
	defer func() {
		a.release()
		a.m.sched.Remove(a.key)
	}()
	next := time.Duration(0)
	for {
		t := a.m.deps.Clock.NewTimer(next)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-a.wake:
			t.Stop()
		case <-t.C():
		}
		if ctx.Err() != nil {
			return
		}
		var stop bool
		next, stop = a.tick(ctx)
		if stop {
			return
		}
	}
}

// release 는 이 수명의 관측 자원을 정리한다. 1차: RDS 등록을 먼저 해제한 뒤 캐시를 지운다. Coordinator.Stop 은 discovery·probe·metadata 항목을 지운다.
func (a *actor) release() {
	a.coord.Stop()
	a.m.deps.RDS.Unregister(a.key)
	a.m.deps.Cache.DeleteCR(a.key)
}

// newLifetime 은 같은 이름의 새 UID 를 봤을 때 이전 수명의 관측·등록·latch 를 버리고 새 Coordinator 를 띄운다.
func (a *actor) newLifetime(uid string) {
	if a.uid != "" {
		a.release()
		a.mu.Lock()
		a.latch = nil
		a.mu.Unlock()
		a.coord = observe.New(a.key, a.m.deps.Cache, a.m.deps.PG)
		a.coord.Start(a.ctx)
	}
	a.uid = uid
}

// tick 은 1차 17단계다. 돌아오는 값은 다음 tick 까지의 간격과 actor 를 끝낼지다.
func (a *actor) tick(ctx context.Context) (time.Duration, bool) {
	m := a.m
	log := m.deps.Log.WithValues("cr", a.key.String())
	fallback := m.deps.Options.ReconcileInterval

	// 1. CR·UID 확인
	cr := &v1alpha1.PgBouncerAurora{}
	if err := m.deps.Client.Get(ctx, types.NamespacedName{Namespace: a.key.Namespace, Name: a.key.Name}, cr); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, true // 삭제됨 → actor 종료
		}
		log.Error(err, "CR 읽기 실패")
		return fallback, false
	}
	if cr.DeletionTimestamp != nil || !m.managed(cr.Name) {
		return 0, true
	}
	if string(cr.UID) != a.uid {
		if a.uid != "" {
			log.Info("같은 이름의 새 CR 수명. 이전 수명의 관측·등록·허가 edge 를 버린다", "oldUID", a.uid, "newUID", string(cr.UID))
		}
		a.newLifetime(string(cr.UID))
	}
	now := m.deps.Clock.Now()

	// 2. spec 병합·검증 → RenderInput · Options
	in, rejects := apply.Merge(cr)
	opts := apply.SpecFacts(in)

	// 3. RDS 등록·등록 번호
	epoch := m.deps.RDS.Register(a.key, rds.Registration{Cluster: opts.ClusterName, BlueGreenEnabled: opts.BlueGreenEnabled})

	// cron 등록(같은 문자열은 재파싱하지 않는다). 잘못된 식은 edge 가 아니다.
	lastID := ""
	if cr.Status.Collect != nil && cr.Status.Collect.AgentApproval != nil {
		lastID = cr.Status.Collect.AgentApproval.ID
	}
	if err := m.sched.Set(a.key, cr.Spec.Agent.UpgradeWindow, lastID); err != nil {
		rejects = append(rejects, "spec.agent.upgradeWindow: "+err.Error())
	}

	// 4. Snapshot 조립: cache 사본 + CR + Receipt + approval edge + Kubernetes 사실
	view := m.deps.Cache.Load(a.key)
	transition, collect := fromStatus(cr.Status)
	snap := control.Snapshot{
		Now:     now,
		CR:      control.CRFacts{Namespace: cr.Namespace, Name: cr.Name, UID: string(cr.UID), Generation: cr.Generation, Deleting: cr.DeletionTimestamp != nil, SpecRejected: rejects},
		Options: opts, ContractVersion: contract.Version, Timing: m.timing(),
		Transition: transition, Collect: collect,
		Discovery: view.Discovery, Probes: view.Probes, Metadata: view.Metadata,
		Approval: a.pending(), Manager: m.deps.ManagerFacts(ctx),
	}
	if view.RDS != nil && view.RDS.LatestAttempt.Registration == epoch {
		r := *view.RDS
		if r.LastSuccess != nil && r.LastSuccess.Registration != epoch {
			r.LastSuccess = nil
		}
		snap.RDS = &r
	}
	if k, err := readKubernetes(ctx, m.deps.Client, cr); err != nil {
		log.Error(err, "Kubernetes 사실 읽기 실패. 이번 tick 은 gate 를 닫는다")
	} else {
		snap.Kubernetes = k
	}

	// 5. Decide
	d := control.Decide(snap)

	// 6. 게시 후보 사전 확인(읽기만)
	cms, err := m.exec.Precheck(ctx, cr)
	if err != nil {
		log.Error(err, "ConfigMap 사전 확인 실패. 이번 tick 을 버린다")
		return fallback, false
	}

	// 7. status 조건부 커밋. 내용이 바뀌었을 때만 쓴다. 실패하면 8~17 없음, latch 유지.
	cutover, err := a.cutoverStrings(in, cr.Status, d)
	if err != nil {
		log.Error(err, "cutover Desired 고정 실패. 이번 tick 을 버린다")
		return fallback, false
	}
	status := toStatus(d.Status, cutover, cr.Status, now)
	if !statusEqual(status, cr.Status) || cr.Status.ObservedGeneration != cr.Generation {
		if err := m.exec.CommitStatus(ctx, cr, status); err != nil {
			if errors.Is(err, apply.ErrStale) {
				log.V(1).Info("status 커밋 충돌. 다음 tick 이 새 CR 로 판단한다")
				return fallback, false
			}
			log.Error(err, "status 커밋 실패")
			return fallback, false
		}
		m.report(cr, cr.Status, status)
	}

	// 8. approval latch 소비
	if d.Approval == control.ApprovalConsumeAfterStatus && snap.Approval != nil {
		a.consume(snap.Approval.ID)
	}

	// 9~14. 외부 효과. 실패해도 되돌리지 않고 15 이후는 계속한다.
	cutoverBytes := map[control.Role][]byte{}
	for role, s := range cutover {
		cutoverBytes[role] = []byte(s)
	}
	if err := m.exec.Effects(ctx, in, d, cms, cutoverBytes); err != nil {
		log.Error(err, "외부 효과 중 실패. 다음 tick 이 실제 상태에서 수렴한다")
	}

	// 15. ObservationPlan → Coordinator
	plan := d.Observation
	if creds, err := a.credentials(ctx, cr); err != nil {
		log.Error(err, "manager Secret 읽기 실패. 관측 계획을 자격 없이 보내지 않는다")
	} else {
		plan.Credentials = creds
		a.coord.Sync(plan)
	}

	// 16. RDS 갱신 요청(비동기)
	if !d.RefreshRDS.IsZero() {
		m.deps.RDS.Refresh(a.key, d.RefreshRDS)
	}

	// 17. NextTick
	next := d.NextTick
	if next <= 0 {
		next = fallback
	}
	return next, false
}

// cutoverStrings 는 status 에 고정할 역할별 wire 문자열이다. 이미 고정된 문자열이 이 Contract 로 읽히면 그대로 잇고,
// 없거나 읽히지 않으면 control 이 채운 Publication 으로 새로 만든다(desiredGeneration=1).
func (a *actor) cutoverStrings(in apply.RenderInput, prev v1alpha1.PgBouncerAuroraStatus, d control.Decision) (map[control.Role]string, error) {
	ro := d.Status.Collect.AgentRollout
	if ro == nil || len(ro.CutoverDesired) == 0 {
		return nil, nil
	}
	out := map[control.Role]string{}
	missing := map[control.Role]control.Publication{}
	for role, pub := range ro.CutoverDesired {
		if prev.Collect != nil && prev.Collect.AgentRollout != nil {
			if s, ok := prev.Collect.AgentRollout.CutoverDesired[v1alpha1.Role(role)]; ok {
				if _, err := contract.Decode([]byte(s)); err == nil {
					out[role] = s
					continue
				}
			}
		}
		missing[role] = pub
	}
	if len(missing) > 0 {
		b, err := apply.CutoverBytes(in, missing)
		if err != nil {
			return nil, err
		}
		for role, bytes := range b {
			out[role] = string(bytes)
		}
	}
	return out, nil
}

// credentials 는 manager Secret 의 admin 계정이다(D-44). Secret 은 informer cache 에서 읽는다(RBAC: secrets get·list·watch).
func (a *actor) credentials(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (observation.Credentials, error) {
	sec := &corev1.Secret{}
	if err := a.m.deps.Client.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Spec.Secrets.Manager}, sec); err != nil {
		return observation.Credentials{}, err
	}
	u, p := sec.Data[contract.SecretKeyAdminUsername], sec.Data[contract.SecretKeyAdminPassword]
	if len(u) == 0 || len(p) == 0 {
		return observation.Credentials{}, fmt.Errorf("secret %s: %s·%s 가 비어 있다", cr.Spec.Secrets.Manager, contract.SecretKeyAdminUsername, contract.SecretKeyAdminPassword)
	}
	return observation.Credentials{Username: string(u), Password: string(p)}, nil
}

var _ client.Reader = client.Client(nil)
