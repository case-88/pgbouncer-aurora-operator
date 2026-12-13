// §5.13 · internal/runtime · 완료 기준: status 왕복, Kubernetes 사실, cron 복원·대기, 기동→tick→삭제→합류
package runtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/rds"
)

var t0 = time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

// ─── fakes ───────────────────────────────────────────────────────────────────

type fakeTimer struct {
	ch chan time.Time
	at time.Time
	mu sync.Mutex
	on bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }
func (t *fakeTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	was := t.on
	t.on = false
	return was
}

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTimer(d time.Duration) observation.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{ch: make(chan time.Time, 1), at: c.now.Add(d), on: true}
	if d <= 0 {
		t.ch <- c.now
		t.on = false
		return t
	}
	c.timers = append(c.timers, t)
	return t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	var keep []*fakeTimer
	for _, t := range c.timers {
		t.mu.Lock()
		if t.on && !t.at.After(c.now) {
			t.on = false
			t.ch <- c.now
		} else if t.on {
			keep = append(keep, t)
		}
		t.mu.Unlock()
	}
	c.timers = keep
	c.mu.Unlock()
}

type noDB struct{}

func (noDB) Dial(context.Context, pg.DialTarget) (pg.Conn, error) { return nil, errors.New("no db") }
func (noDB) LookupHost(context.Context, string) ([]string, error) { return nil, errors.New("no dns") }

type noRDS struct{}

func (noRDS) DescribeDBClusters(context.Context, []string, string) ([]observation.Cluster, string, error) {
	return nil, "", errors.New("no rds")
}
func (noRDS) DescribeDBInstances(context.Context, []string, string) ([]observation.Instance, string, error) {
	return nil, "", errors.New("no rds")
}
func (noRDS) DescribeBlueGreenDeployments(context.Context, []string, string) ([]rds.Deployment, string, error) {
	return nil, "", errors.New("no rds")
}

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1alpha1.AddToScheme, corev1.AddToScheme, appsv1.AddToScheme, policyv1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func sampleCR() *v1alpha1.PgBouncerAurora {
	return &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: "abc", Namespace: "db", UID: "cr-uid", Generation: 2},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Secrets:   v1alpha1.SecretsSpec{Manager: "abc-manager"},
			Discovery: v1alpha1.DiscoverySpec{ClusterName: "abc", EndpointDomain: "abc.cluster-xyz.rds.amazonaws.com", Port: 5432, SSLMode: "verify-full"},
			Agent:     v1alpha1.AgentSpec{UpgradePolicy: "rollout", SelfResumeAfter: metav1.Duration{Duration: time.Minute}, PodReclaimTimeout: metav1.Duration{Duration: 5 * time.Minute}},
			PgBouncer: v1alpha1.PgBouncerSpec{Image: "pgbouncer:1", Config: v1alpha1.PgBouncerConfigSpec{PgBouncer: map[string]string{"pool_mode": "transaction"}, Databases: map[string]map[string]string{"*": {}}}},
			TopologyPolicy: v1alpha1.TopologyPolicySpec{UnhealthyThreshold: 3, UnhealthyAfter: metav1.Duration{Duration: 10 * time.Second}, HealthyThreshold: 2, HealthyAfter: metav1.Duration{Duration: 5 * time.Second},
				MissingThreshold: 3, MissingAfter: metav1.Duration{Duration: 30 * time.Second}, BlueGreen: v1alpha1.BlueGreenSpec{SwitchTimeout: metav1.Duration{Duration: 2 * time.Minute}, SwitchResumeTimeout: metav1.Duration{Duration: 30 * time.Second}}},
		},
	}
}

func managerSecret() *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "abc-manager", Namespace: "db"}, Data: map[string][]byte{
		contract.SecretKeyAdminUsername: []byte("admin"), contract.SecretKeyAdminPassword: []byte("pw"), contract.SecretKeyStatsUsername: []byte("stats"), contract.SecretKeyStatsPassword: []byte("pw2")}}
}

// ─── status 왕복 ──────────────────────────────────────────────────────────────

func TestStatusRoundTripPreservesCursorCollectAndConditionTimes(t *testing.T) {
	cur := &control.Cursor{Transition: control.TransitionWriterChange, Phase: control.PhaseSwitch, Step: control.StepStarted, Since: t0, OpenedAt: t0,
		Writer: &control.WriterChangePayload{NewWriter: "pg-1", OldWriter: "pg-0", Published: map[control.Role]control.Receipt{
			control.RoleWriter: {ContractVersion: contract.Version, Generation: 4, Hosts: []string{"h1"}, Port: 5432, Mode: control.ModeReloadKill, ServerTLSMode: "require", ConvergedGeneration: 4}}}}
	col := control.Collect{LastDeployment: "bgd-1",
		BlueGreen:     &control.BlueGreenCollect{DeploymentIdentifier: "bgd-2", Source: control.LaneCollect{WriterEndpoint: "w", StartGeneration: 3}, Target: control.TargetLaneCollect{Port: 5433, Members: []string{"m1"}, StartGeneration: 1}},
		AgentApproval: &control.AgentApproval{ID: "startup-1", Source: "startup", OccurredAt: t0, Outcome: control.ApprovalApproved},
		AgentRollout:  &control.AgentRollout{ApprovalID: "startup-1", Policy: "rollout", Image: "agent:v2", TargetContract: contract.Version}}
	out := control.StatusOut{Transition: cur, Collect: col, Report: control.Report{Writer: "pg-1", Readers: []string{"pg-2"}, Gate: control.GateOpen, LastObserved: t0},
		Conditions: []control.Condition{{Type: "Ready", Status: true, Reason: "Stable"}, {Type: "SpecAccepted", Status: true, Reason: "Valid"}}}
	d, _ := contract.Encode(contract.Desired{ContractVersion: contract.Version, DesiredGeneration: 1, Role: contract.RoleReader, BackendHosts: []string{"h2"}, BackendPort: 5432, ApplyMode: contract.ApplyReload, Settings: map[string]string{"server_tls_sslmode": "require"}})
	cutover := map[control.Role]string{control.RoleReader: string(d)}

	prev := v1alpha1.PgBouncerAuroraStatus{ObservedGeneration: 7, Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-time.Hour))}}}
	st := toStatus(out, cutover, prev, t0)
	if st.Conditions[0].LastTransitionTime.Time != t0.Add(-time.Hour) || st.Conditions[1].LastTransitionTime.Time != t0 {
		t.Fatalf("같은 상태의 조건은 lastTransitionTime 을 잇고 새 조건은 now: %+v", st.Conditions)
	}
	if st.Collect.AgentRollout.CutoverDesired["reader"] != string(d) || st.Report.Writer != "pg-1" || st.Transition.Payload.Writer.Published["writer"].ConvergedGeneration != 4 {
		t.Fatalf("status: %+v", st)
	}
	gotCur, gotCol := fromStatus(st)
	if gotCur.Phase != control.PhaseSwitch || gotCur.Writer.Published[control.RoleWriter].Mode != control.ModeReloadKill || !gotCur.EndedAt.IsZero() {
		t.Fatalf("cursor 왕복: %+v", gotCur)
	}
	if gotCol.LastDeployment != "bgd-1" || gotCol.BlueGreen.Target.Members[0] != "m1" || gotCol.AgentApproval.ID != "startup-1" || gotCol.AgentRollout.Image != "agent:v2" {
		t.Fatalf("collect 왕복: %+v", gotCol)
	}
	p := gotCol.AgentRollout.CutoverDesired[control.RoleReader]
	if p.Generation != 1 || p.Hosts[0] != "h2" || p.ServerTLSMode != "require" || p.Mode != control.ModeReload {
		t.Fatalf("cutover 문자열 → Publication: %+v", p)
	}
	if !statusEqual(st, toStatus(out, cutover, st, t0.Add(time.Minute))) {
		t.Fatal("같은 내용은 시각이 흘러도 같다(lastTransitionTime 을 이어받으므로)")
	}
}

// ─── Kubernetes 사실 ─────────────────────────────────────────────────────────

func TestReadKubernetesFacts(t *testing.T) {
	cr := sampleCR()
	owner := []metav1.OwnerReference{apply.OwnerRef(cr)}
	cur, _ := contract.Encode(contract.Desired{ContractVersion: contract.Version, DesiredGeneration: 3, Role: contract.RoleWriter, BackendHosts: []string{"h1"}, BackendPort: 5432, ApplyMode: contract.ApplyReload})
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "abc-writer", Namespace: "db", OwnerReferences: owner,
		Annotations: map[string]string{apply.PublishedAtAnnotation(contract.CurrentKey): t0.Format(time.RFC3339Nano)}},
		Data: map[string]string{contract.CurrentKey: string(cur), "desired.v0.json": `{"contractVersion":0,"desiredGeneration":9,"backendHosts":["old"],"backendPort":5432,"applyMode":"reload"}`, "desired.v99.json": "broken"}}
	foreignCM := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "abc-reader", Namespace: "db"}, Data: map[string]string{contract.CurrentKey: "x"}}
	dp := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "abc-writer", Namespace: "db", UID: "dp-uid", OwnerReferences: owner},
		Spec: appsv1.DeploymentSpec{Replicas: ptr.To[int32](2), Selector: &metav1.LabelSelector{MatchLabels: apply.SelectorLabels("abc", control.RoleWriter)},
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: contract.ContainerAgent, Image: "agent:v1"}}}}},
		Status: appsv1.DeploymentStatus{UpdatedReplicas: 1, ReadyReplicas: 2, AvailableReplicas: 2}}
	rsOwner := []metav1.OwnerReference{{UID: "dp-uid", Name: "abc-writer", Kind: "Deployment", APIVersion: "apps/v1"}}
	rsOld := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "abc-writer-old", Namespace: "db", OwnerReferences: rsOwner, Labels: withHash(apply.SelectorLabels("abc", control.RoleWriter), "old"), Annotations: map[string]string{deploymentRevisionAnnotation: "1"}}, Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To[int32](1)}}
	rsNew := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "abc-writer-new", Namespace: "db", OwnerReferences: rsOwner, Labels: withHash(apply.SelectorLabels("abc", control.RoleWriter), "new"), Annotations: map[string]string{deploymentRevisionAnnotation: "2"}}, Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To[int32](2)}}
	ack, _ := contract.EncodeAck(contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 3, SelfResumed: true})
	pod := func(name, hash, ackVal string, ready bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "db", UID: types.UID(name + "-uid"), Labels: withHash(apply.SelectorLabels("abc", control.RoleWriter), hash), CreationTimestamp: metav1.NewTime(t0)},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: contract.ContainerAgent, Image: "agent:v1"}}}}
		if ackVal != "" {
			p.Annotations = map[string]string{contract.AnnotationAck: ackVal}
		}
		if ready {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		}
		return p
	}
	pOK := pod("w-ok", "new", ack, true)
	pBroken := pod("w-broken", "new", "{", true)
	pVersion := pod("w-version", "old", `{"contractVersion":99,"appliedGeneration":1,"selfResumed":false}`, false)
	pAbsent := pod("w-absent", "new", "", false)
	pAbsent.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "agent", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}
	pDeleting := pod("w-deleting", "new", ack, true)
	pDeleting.DeletionTimestamp = &metav1.Time{Time: t0}
	pDeleting.Finalizers = []string{"x"}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(cr, cm, foreignCM, dp, rsOld, rsNew, pOK, pBroken, pVersion, pAbsent, pDeleting).Build()

	k, err := readKubernetes(context.Background(), c, cr)
	if err != nil {
		t.Fatal(err)
	}
	w := k.Roles[control.RoleWriter]
	if w.ConfigMap == nil || w.ConfigMap.Keys[contract.Version].Generation != 3 || w.ConfigMap.Keys[contract.Version].PublishedAt != t0 || w.ConfigMap.Keys[0].Generation != 9 || !w.ConfigMap.Keys[99].Broken {
		t.Fatalf("ConfigMap 사실(현행 strict, 옛 key 머리, 깨짐): %+v", w.ConfigMap)
	}
	if k.Roles[control.RoleReader].ConfigMap != nil {
		t.Fatal("남의 ConfigMap 은 사실이 아니다")
	}
	d := w.Deployment
	if d == nil || d.AgentImage != "agent:v1" || d.Replicas != 2 || d.UpdatedReplicas != 1 || d.LatestRevision != "new" || d.OldRevisionDesired != 1 || !d.ImagePullFailing {
		t.Fatalf("Deployment 사실: %+v", d)
	}
	byName := map[string]control.PodFacts{}
	for _, p := range w.Pods {
		byName[p.Name] = p
	}
	if len(byName) != 4 {
		t.Fatalf("삭제 중 Pod 는 빠진다: %v", byName)
	}
	if p := byName["w-ok"]; p.AckState != control.AckOK || p.AckGeneration != 3 || !p.SelfResumed || !p.Ready || p.Revision != "new" || p.UID != "w-ok-uid" {
		t.Fatalf("ok Pod: %+v", p)
	}
	if byName["w-broken"].AckState != control.AckBroken || byName["w-version"].AckState != control.AckVersion || byName["w-absent"].AckState != control.AckAbsent {
		t.Fatalf("Ack 해석: %+v", byName)
	}
}

func withHash(l map[string]string, hash string) map[string]string {
	out := map[string]string{podTemplateHashLabel: hash}
	for k, v := range l {
		out[k] = v
	}
	return out
}

// ─── scheduler ───────────────────────────────────────────────────────────────

func TestSchedulerRestoresMissedEdgeThenSleepsUntilNext(t *testing.T) {
	clock := &fakeClock{now: t0} // 10:00
	var mu sync.Mutex
	var got []control.ApprovalEvent
	s := NewScheduler(clock, func(_ observation.CRKey, ev control.ApprovalEvent) {
		mu.Lock()
		got = append(got, ev)
		mu.Unlock()
	})
	key := observation.CRKey{Namespace: "db", Name: "abc"}
	if err := s.Set(key, "0 3 * * *", ""); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(got) != 1 || got[0].ID != "2026-01-01T03:00:00Z" || got[0].Source != SourceCron {
		t.Fatalf("놓친 최신 예정(오늘 03:00)을 복원: %+v", got)
	}
	mu.Unlock()
	// 같은 문자열은 다시 파싱하지 않고, 처리된 ID 는 다시 만들지 않는다.
	if err := s.Set(key, "0 3 * * *", "2026-01-01T03:00:00Z"); err != nil {
		t.Fatal(err)
	}
	s2 := NewScheduler(clock, func(_ observation.CRKey, ev control.ApprovalEvent) {
		t.Errorf("처리된 ID 는 복원하지 않는다: %+v", ev)
	})
	_ = s2.Set(key, "0 3 * * *", "2026-01-01T03:00:00Z")
	if err := s.Set(observation.CRKey{Namespace: "db", Name: "bad"}, "not a cron", ""); err == nil {
		t.Fatal("잘못된 식은 error 이고 edge 가 아니다")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	// 다음 03:00 직전까지는 조용하다.
	waitTimers(t, clock, 1)
	clock.Advance(16 * time.Hour) // 02:00 다음날
	time.Sleep(10 * time.Millisecond)
	mu.Lock()
	if len(got) != 1 {
		t.Fatalf("예정 전에는 edge 가 없다: %+v", got)
	}
	mu.Unlock()
	clock.Advance(time.Hour) // 03:00
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	if len(got) != 2 || got[1].ID != "2026-01-02T03:00:00Z" {
		t.Fatalf("예정 시각에 edge: %+v", got)
	}
	mu.Unlock()
	cancel()
	<-done
}

func waitTimers(t *testing.T, c *fakeClock, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		c.mu.Lock()
		k := len(c.timers)
		c.mu.Unlock()
		if k >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timer %d 개를 기다렸다", n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// ─── Manager · actor ─────────────────────────────────────────────────────────

type harness struct {
	m     *Manager
	c     client.Client
	clock *fakeClock
	cache *cache.Cache
	rdsW  *rds.Worker
	rec   *record.FakeRecorder
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	clock := &fakeClock{now: t0}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(objs...).Build()
	ca := cache.New()
	w := rds.New(noRDS{}, ca, rds.Config{Interval: 5 * time.Minute, Timeout: time.Second, PerSecond: 10}, clock)
	opts := config.DefaultManager()
	rec := record.NewFakeRecorder(16)
	m := New(Deps{
		Client: c, Cache: ca, RDS: w, Clock: clock, Options: opts, Log: logr.Discard(), Recorder: rec,
		PG: pg.Deps{Dialer: noDB{}, Resolver: noDB{}, Clock: clock, Rand: func() float64 { return 0 }, Timeout: opts.PostgresTimeout, Lifetime: opts.PostgresConnectInterval},
		ManagerFacts: func(context.Context) control.ManagerFacts {
			return control.ManagerFacts{Image: "manager:v1", ReadyLatestLeader: true}
		},
	})
	return &harness{m: m, c: c, clock: clock, cache: ca, rdsW: w, rec: rec}
}

func (h *harness) waitStatus(t *testing.T, pred func(v1alpha1.PgBouncerAuroraStatus) bool) v1alpha1.PgBouncerAuroraStatus {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		cr := &v1alpha1.PgBouncerAurora{}
		if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "db", Name: "abc"}, cr); err == nil && pred(cr.Status) {
			return cr.Status
		}
		if time.Now().After(deadline) {
			cr := &v1alpha1.PgBouncerAurora{}
			_ = h.c.Get(context.Background(), types.NamespacedName{Namespace: "db", Name: "abc"}, cr)
			t.Fatalf("status 를 기다렸다. 현재: %+v", cr.Status)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestLeaderStartRunsTickCommitsStatusAndJoinsOnCancel(t *testing.T) {
	h := newHarness(t, sampleCR(), managerSecret())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.m.Start(ctx) }()

	// 첫 tick: startup edge 승인 → status 커밋(observedGeneration, SpecAccepted, agentApproval), latch 소비.
	st := h.waitStatus(t, func(s v1alpha1.PgBouncerAuroraStatus) bool { return s.Collect != nil && s.Collect.AgentApproval != nil })
	if st.ObservedGeneration != 2 || st.Collect.AgentApproval.Source != SourceStartup || st.Collect.AgentApproval.Outcome != v1alpha1.ApprovalApproved || st.Collect.AgentRollout == nil {
		t.Fatalf("startup edge 승인 기록: %+v", st.Collect)
	}
	if !conditionTrue(st, "SpecAccepted") || st.Report == nil {
		t.Fatalf("표시: %+v", st)
	}
	key := observation.CRKey{Namespace: "db", Name: "abc"}
	h.m.mu.Lock()
	a := h.m.actors[key]
	h.m.mu.Unlock()
	if a == nil {
		t.Fatal("actor 가 있어야 한다")
	}
	deadline := time.Now().Add(2 * time.Second)
	for a.pending() != nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if a.pending() != nil {
		t.Fatal("status 커밋 뒤 latch 를 비운다")
	}
	// 3: RDS 등록, 15: 관측 계획이 Coordinator 에 갔다(discovery slot 이 생긴다).
	if _, ok := h.rdsW.Epoch(key); !ok {
		t.Fatal("RDS 등록")
	}
	deadline = time.Now().Add(2 * time.Second)
	for len(h.cache.Load(key).Discovery) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(h.cache.Load(key).Discovery) == 0 {
		t.Fatal("ObservationPlan 이 Coordinator 로 가서 discovery slot 이 생긴다")
	}
	// 9: 관측 근거가 없어도 workload 수렴은 gate Open 에서 실행된다. 승인된 image(spec.agent.image 가 비면 Manager image)로 Deployment 가 생긴다.
	dp := &appsv1.Deployment{}
	deadline = time.Now().Add(2 * time.Second)
	for h.c.Get(ctx, types.NamespacedName{Namespace: "db", Name: "abc-writer"}, dp) != nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if dp.Name == "" || dp.Spec.Template.Spec.Containers[1].Image != "manager:v1" || !ownedBy(dp.OwnerReferences, "cr-uid") {
		t.Fatalf("writer Deployment(Manager image, CR 소유): %+v", dp.ObjectMeta)
	}
	if st.Report.Gate != string(control.GateOpen) {
		t.Fatalf("gate: %s", st.Report.Gate)
	}

	// 같은 상태의 tick 은 status 를 다시 쓰지 않는다(resourceVersion 유지). Deployment 생성 직후 몇 tick 은 사실이 바뀌므로 안정될 때까지 본다.
	cr := &v1alpha1.PgBouncerAurora{}
	stable := false
	prevRV := ""
	for i := 0; i < 30 && !stable; i++ {
		h.m.Notify(key)
		time.Sleep(30 * time.Millisecond)
		_ = h.c.Get(ctx, types.NamespacedName{Namespace: "db", Name: "abc"}, cr)
		stable = cr.ResourceVersion == prevRV
		prevRV = cr.ResourceVersion
	}
	if !stable {
		t.Fatal("같은 상태가 이어지면 status 쓰기가 멈춰야 한다")
	}

	// 삭제: actor 종료 → RDS 해제 → cache 정리.
	if err := h.c.Delete(ctx, cr); err != nil {
		t.Fatal(err)
	}
	h.m.Notify(key)
	select {
	case <-a.done:
	case <-time.After(3 * time.Second):
		t.Fatal("삭제된 CR 의 actor 는 끝난다")
	}
	if _, ok := h.rdsW.Epoch(key); ok {
		t.Fatal("RDS 등록 해제")
	}
	if v := h.cache.Load(key); len(v.Discovery) != 0 || v.RDS != nil {
		t.Fatalf("cache 정리: %+v", v)
	}
	h.m.mu.Lock()
	n := len(h.m.actors)
	h.m.mu.Unlock()
	if n != 0 {
		t.Fatal("actor 대장에서 빠진다")
	}

	// 정상 종료: leader-work 취소 → 전부 합류 → Start 반환.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start 는 합류 뒤 돌아온다")
	}
	if h.m.actorFor(key) != nil {
		t.Fatal("수락이 닫힌 뒤에는 actor 를 만들지 않는다")
	}
}

func TestSpecRejectionClosesGateAndReportsEvent(t *testing.T) {
	cr := sampleCR()
	cr.Spec.PgBouncer.DeploymentMetadata = v1alpha1.TemplateMetadataSpec{Labels: map[string]string{apply.LabelCR: "x"}}
	h := newHarness(t, cr, managerSecret())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.m.Start(ctx) }()
	st := h.waitStatus(t, func(s v1alpha1.PgBouncerAuroraStatus) bool { return len(s.Conditions) > 0 })
	if conditionTrue(st, "SpecAccepted") || st.Report == nil || st.Report.Gate != string(control.GateClosed) {
		t.Fatalf("거부된 spec 은 SpecAccepted=False, gate Closed: %+v", st)
	}
	if err := h.c.Get(ctx, types.NamespacedName{Namespace: "db", Name: "abc-writer"}, &appsv1.Deployment{}); err == nil {
		t.Fatal("gate 가 닫히면 workload 를 만들지 않는다")
	}
	select {
	case ev := <-h.rec.Events:
		if !containsAll(ev, "Warning", "SpecRejected") {
			t.Fatalf("거부 event: %s", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("거부는 event 로 남긴다")
	}
	cancel()
	<-done
}

func TestStaleStatusCommitKeepsLatch(t *testing.T) {
	cr := sampleCR()
	h := newHarness(t, cr, managerSecret())
	// actor 를 직접 만들어 tick 하나만 돌린다. 판단 뒤 커밋 전에 CR 이 바뀐 상황을 만들기 위해 CR 의 resourceVersion 을 앞서 바꾼다.
	h.m.mu.Lock()
	h.m.ctx, h.m.accepting = context.Background(), true
	h.m.mu.Unlock()
	key := observation.CRKey{Namespace: "db", Name: "abc"}
	a := newActor(h.m, key)
	a.deliver(control.ApprovalEvent{ID: "startup-x", Source: SourceStartup, OccurredAt: t0})
	// fake client 는 Get 이 cache 가 아니라 저장소를 읽으므로 "판단 때 읽은 CR 이 낡은" 상황은 Executor 를 통해 직접 재현한다.
	snap := &v1alpha1.PgBouncerAurora{}
	_ = h.c.Get(context.Background(), types.NamespacedName{Namespace: "db", Name: "abc"}, snap)
	fresh := snap.DeepCopy()
	fresh.Labels = map[string]string{"touched": "1"}
	if err := h.c.Update(context.Background(), fresh); err != nil {
		t.Fatal(err)
	}
	err := h.m.exec.CommitStatus(context.Background(), snap, v1alpha1.PgBouncerAuroraStatus{})
	if !errors.Is(err, apply.ErrStale) {
		t.Fatalf("옛 resourceVersion 커밋은 ErrStale: %v", err)
	}
	if a.pending() == nil {
		t.Fatal("커밋 전에는 latch 를 비우지 않는다")
	}
	a.consume("other")
	if a.pending() == nil {
		t.Fatal("다른 ID 의 consume 은 latch 를 건드리지 않는다")
	}
	a.consume("startup-x")
	if a.pending() != nil {
		t.Fatal("같은 ID 의 consume 이 latch 를 비운다")
	}
}

func TestSameNameNewUIDStartsFreshLifetime(t *testing.T) {
	cr := sampleCR()
	h := newHarness(t, cr, managerSecret())
	h.m.mu.Lock()
	h.m.ctx, h.m.accepting = context.Background(), true
	h.m.mu.Unlock()
	key := observation.CRKey{Namespace: "db", Name: "abc"}
	a := newActor(h.m, key)
	a.ctx = context.Background()
	a.coord.Start(a.ctx)
	defer a.release()
	ctx := context.Background()

	// 첫 수명: tick 하나 → RDS 등록, latch 는 커밋 뒤 소비되지 않게 정책 none 이 아닌 상태로 그냥 둔다(edge 를 넣지 않는다).
	if _, stop := a.tick(ctx); stop {
		t.Fatal("첫 tick 은 actor 를 끝내지 않는다")
	}
	epoch1, ok := h.rdsW.Epoch(key)
	if !ok || a.uid != "cr-uid" {
		t.Fatalf("첫 수명 등록: ok=%v uid=%q", ok, a.uid)
	}
	a.deliver(control.ApprovalEvent{ID: "cron-old", Source: SourceCron, OccurredAt: t0})

	// 삭제를 관측하지 못한 채 같은 이름의 새 CR(다른 UID)이 생겼다.
	fresh := &v1alpha1.PgBouncerAurora{}
	_ = h.c.Get(ctx, types.NamespacedName{Namespace: "db", Name: "abc"}, fresh)
	if err := h.c.Delete(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	cr2 := sampleCR()
	cr2.UID = "cr-uid-2"
	if err := h.c.Create(ctx, cr2); err != nil {
		t.Fatal(err)
	}
	if _, stop := a.tick(ctx); stop {
		t.Fatal("새 수명은 actor 종료가 아니라 재시작이다")
	}
	epoch2, ok := h.rdsW.Epoch(key)
	if !ok || epoch2 == epoch1 || a.uid != "cr-uid-2" {
		t.Fatalf("새 UID 는 새 등록 번호로 시작한다: ok=%v epoch %d→%d uid=%q", ok, epoch1, epoch2, a.uid)
	}
	if a.pending() != nil {
		t.Fatal("이전 수명의 허가 edge 는 상속하지 않는다")
	}
	got := &v1alpha1.PgBouncerAurora{}
	_ = h.c.Get(ctx, types.NamespacedName{Namespace: "db", Name: "abc"}, got)
	if got.UID != "cr-uid-2" || got.Status.Report == nil {
		t.Fatalf("새 CR 에 status 를 쓴다: %+v", got.ObjectMeta)
	}
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !contains(s, sub) {
			return false
		}
	}
	return true
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
