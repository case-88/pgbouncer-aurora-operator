package runtime

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// testManager 는 envtest client 와 가짜 시계로 runtime.Manager 를 만든다.
func testManager(c client.Client, clock *clocktest.FakeClock, dialer pg.Dialer, rec record.EventRecorder) *Manager {
	return New(Deps{
		Client:       c,
		Cache:        cache.New(),
		PG:           pg.Deps{Dialer: dialer, Resolver: noResolver{}, Clock: clock, Rand: func() float64 { return 0 }, Timeout: time.Second, Lifetime: time.Minute},
		Clock:        clock,
		Options:      config.DefaultManager(),
		ManagerFacts: func(context.Context) control.ManagerFacts { return control.ManagerFacts{} },
		Log:          logr.Discard(),
		Recorder:     rec,
	})
}

func newNamespace(t *testing.T, ctx context.Context, prefix string) string {
	t.Helper()
	nsSeq++
	ns := fmt.Sprintf("%s-%d", prefix, nsSeq)
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	return ns
}

// gate 이유는 status.report.gateReasons 에 남고, 바뀐 커밋에서만 event 하나가 된다.
// Manager image 근거가 없고 pin 도 없으면 첫 Deployment 를 만들지 못하는 이유가 남아야 한다.
func TestGateReasonsReported(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ns := newNamespace(t, ctx, "runtime-gate")
	cr := exampleCR(t)
	cr.Namespace = ns
	cr.Spec.Agent.Image = ""
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	rec := record.NewFakeRecorder(100)
	clock := clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	m := testManager(k8s, clock, blockingDialer{}, rec)
	m.deps.Options.WatchNamespace = ns
	// tick 을 직접 부른다. Start 를 거치면 tick 이 다른 goroutine 에서 돌아, 끝났는지를 기다린 시간으로만 짐작하게 된다.
	a := newActor(m, observation.CRKey{Namespace: ns, Name: cr.Name})
	defer a.cleanup(ctx)
	tick := func() *v1alpha1.ReportStatus {
		t.Helper()
		if _, stop := a.tick(ctx); stop {
			t.Fatal("tick stopped the actor")
		}
		var got v1alpha1.PgBouncerAurora
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(cr), &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Report == nil || got.Status.Report.LastObserved == nil {
			t.Fatalf("status not committed: %+v", got.Status)
		}
		return got.Status.Report
	}

	first := tick()
	if !slices.ContainsFunc(first.GateReasons, func(s string) bool { return strings.HasPrefix(s, "first deployment not created") }) {
		t.Fatalf("gateReasons = %q", first.GateReasons)
	}
	if n := drainGateEvents(t, rec); n != 1 {
		t.Fatalf("the first reasons produced %d GateReasons events, want 1", n)
	}
	// 같은 이유의 tick 은 event 를 더 만들지 않는다. tick 마다 시계를 heartbeat 만큼 옮겨 lastObserved 를 바꾼다 —
	// status 가 달라져 커밋 뒤 event 판정까지 가는 tick 이고, lastObserved 가 옮겨 갔으면 그 커밋이 실제로 있었다.
	prev := first
	for range 3 {
		clock.Advance(reportHeartbeat)
		next := tick()
		if !next.LastObserved.Time.After(prev.LastObserved.Time) {
			t.Fatalf("tick did not commit a new status: lastObserved %v -> %v", prev.LastObserved, next.LastObserved)
		}
		if !slices.Equal(next.GateReasons, first.GateReasons) {
			t.Fatalf("gateReasons changed without a cause: %q -> %q", first.GateReasons, next.GateReasons)
		}
		prev = next
	}
	if n := drainGateEvents(t, rec); n != 0 {
		t.Fatalf("unchanged reasons produced %d more GateReasons events", n)
	}
}

func drainGateEvents(t *testing.T, rec *record.FakeRecorder) int {
	t.Helper()
	n := 0
	for {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, " GateReasons ") {
				t.Log(e)
				n++
			}
		default:
			return n
		}
	}
}

// keepLastObserved 는 gateReasons 까지 견준다. 이유만 바뀌어도 새 시각을 쓰고, 그대로면 시각을 고정한다.
func TestGateReasonsPartOfReport(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	out := control.StatusOut{Report: control.Report{Writer: "w", Gate: control.GateOpen, LastObserved: t0}}
	first, _ := toStatus(out, []string{"a"}, nil, v1alpha1.PgBouncerAuroraStatus{}, 1, t0)
	out.Report.LastObserved = t0.Add(time.Second)
	same, _ := toStatus(out, []string{"a"}, nil, first, 1, t0.Add(time.Second))
	if !statusEqual(first, same) {
		t.Fatalf("same reasons must keep the status identical")
	}
	changed, _ := toStatus(out, []string{"b"}, nil, first, 1, t0.Add(time.Second))
	if !changed.Report.LastObserved.Time.Equal(t0.Add(time.Second)) || !slices.Equal(changed.Report.GateReasons, []string{"b"}) {
		t.Fatalf("changed reasons: %+v", changed.Report)
	}
}

// hangingClient 는 Get 이 ctx 가 끝날 때까지 돌아오지 않는 API server 다. 나머지는 envtest 로 간다.
type hangingClient struct {
	client.Client
	gets atomic.Int32
}

func (h *hangingClient) Get(ctx context.Context, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	h.gets.Add(1)
	<-ctx.Done()
	return ctx.Err()
}

// 응답하지 않는 API server 가 tick 을 붙잡지 않는다. 한도가 지나면 tick 이 끝나고 다음 깨움에 다시 읽는다.
func TestTickAPICallBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ns := newNamespace(t, ctx, "runtime-hang")
	h := &hangingClient{Client: k8s}
	m := testManager(h, clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)), blockingDialer{}, nil)
	m.deps.Options.WatchNamespace = ns
	m.apiTimeout = 50 * time.Millisecond
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()
	key := observation.CRKey{Namespace: ns, Name: "orders"}
	for deadline := time.Now().Add(5 * time.Second); h.gets.Load() < 2; time.Sleep(10 * time.Millisecond) {
		m.Notify(key)
		if time.Now().After(deadline) {
			t.Fatalf("tick stuck in the first API call: gets=%d", h.gets.Load())
		}
	}
	cancel()
	<-done
}

// /healthz: tick 하나가 stallLimit 넘게 끝나지 않으면 실패한다. 리더가 아닌(Start 전) Manager 는 통과한다.
func TestHealthyReportsStuckTick(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ns := newNamespace(t, ctx, "runtime-health")
	clock := clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	h := &hangingClient{Client: k8s}
	m := testManager(h, clock, blockingDialer{}, nil)
	m.deps.Options.WatchNamespace = ns
	if err := m.Healthy(nil); err != nil {
		t.Fatalf("follower must be healthy: %v", err)
	}
	m.apiTimeout = time.Hour
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()
	for deadline := time.Now().Add(5 * time.Second); h.gets.Load() == 0; time.Sleep(10 * time.Millisecond) {
		m.Notify(observation.CRKey{Namespace: ns, Name: "orders"})
		if time.Now().After(deadline) {
			t.Fatal("tick did not start")
		}
	}
	if err := m.Healthy(nil); err != nil {
		t.Fatalf("a tick within the limit is healthy: %v", err)
	}
	clock.Advance(m.stallLimit + time.Second)
	if err := m.Healthy(nil); err == nil {
		t.Fatal("a tick past the stall limit must fail /healthz")
	}
	cancel()
	<-done
}

// /healthz: 지난 cron 예정을 Scheduler 가 stallLimit 넘게 전달하지 않았으면 실패한다(Run 이 멈춘 경우).
func TestHealthyReportsStuckScheduler(t *testing.T) {
	clock := clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	m := testManager(nil, clock, blockingDialer{}, nil)
	m.accepting = true
	m.sched = NewScheduler(clock, func(observation.CRKey, control.ApprovalEvent) {}) // Run 을 돌리지 않는다
	if err := m.sched.Set(observation.CRKey{Namespace: "db", Name: "orders"}, "0 3 * * *", "cron:2026-03-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if err := m.Healthy(nil); err != nil {
		t.Fatalf("future occurrence is healthy: %v", err)
	}
	clock.Advance(3*time.Hour + m.stallLimit + time.Second)
	if err := m.Healthy(nil); err == nil {
		t.Fatal("an undelivered occurrence past the stall limit must fail /healthz")
	}
}

// ctxDialer 는 ctx 를 무시하고 release 가 닫힐 때까지 돌아오지 않는 Postgres 다.
type ctxDialer struct {
	entered chan struct{}
	release chan struct{}
}

func (d ctxDialer) Dial(context.Context, pg.DialTarget) (pg.Conn, error) {
	select {
	case d.entered <- struct{}{}:
	default:
	}
	<-d.release
	return nil, context.Canceled
}

// 관측 worker 가 취소를 따르지 않아도 리더 수명이 끝난 Start 는 joinTimeout 안에 돌아온다.
func TestShutdownJoinBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ns := newNamespace(t, ctx, "runtime-join")
	cr := exampleCR(t)
	cr.Namespace = ns
	if err := k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cr.Spec.Secrets.Manager},
		Data: map[string][]byte{"discovery_username": []byte("u"), "discovery_password": []byte("p")}}); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	d := ctxDialer{entered: make(chan struct{}, 1), release: make(chan struct{})}
	defer close(d.release)
	clock := clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	m := testManager(k8s, clock, d, nil)
	m.deps.Options.WatchNamespace = ns
	m.joinTimeout = 100 * time.Millisecond
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()
	select {
	case <-d.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("observation worker did not dial")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return although an observation worker ignores cancellation")
	}
}

// 읽는 모든 종류의 informer 가 리더 선출과 무관한 Runnable(= /readyz 의 근거) 시작 전에 동기화되어 있고,
// --workers 가 controller 동시성이 된다.
func TestSetupSyncsEveryKindBeforeReadyAndUsesWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                 testScheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := config.DefaultManager()
	opts.Workers = 3
	m := New(Deps{Client: mgr.GetClient(), Cache: cache.New(), Clock: clocktest.New(time.Unix(0, 0)), Options: opts, Log: logr.Discard()})
	if err := SetupWithManager(mgr, m); err != nil {
		t.Fatal(err)
	}
	kinds := []client.Object{&v1alpha1.PgBouncerAurora{}, &appsv1.Deployment{}, &corev1.ConfigMap{}, &corev1.Service{},
		&policyv1.PodDisruptionBudget{}, &corev1.Pod{}, &corev1.Secret{}, &appsv1.ReplicaSet{}}
	unsynced := make(chan []string, 1)
	if err := mgr.Add(nonLeader(func(ctx context.Context) error {
		var miss []string
		for _, o := range kinds {
			inf, err := mgr.GetCache().GetInformer(ctx, o, ctrlcache.BlockUntilSynced(false))
			if err != nil || !inf.HasSynced() {
				miss = append(miss, fmt.Sprintf("%T", o))
			}
		}
		unsynced <- miss
		<-ctx.Done()
		return nil
	})); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	select {
	case miss := <-unsynced:
		if len(miss) > 0 {
			t.Fatalf("informers not synced when ready: %v", miss)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("non-leader runnable did not start")
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if v, ok := gaugeValue(t, "controller_runtime_max_concurrent_reconciles", "pgbouncer-aurora"); ok {
			if v != 3 {
				t.Fatalf("max concurrent reconciles = %v, want 3", v)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("controller did not start")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type nonLeader func(context.Context) error

func (f nonLeader) Start(ctx context.Context) error { return f(ctx) }
func (nonLeader) NeedLeaderElection() bool          { return false }

var _ manager.LeaderElectionRunnable = nonLeader(nil)

func gaugeValue(t *testing.T, name, controller string) (float64, bool) {
	t.Helper()
	fams, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
		for _, mt := range f.GetMetric() {
			for _, l := range mt.GetLabel() {
				if l.GetName() == "controller" && l.GetValue() == controller {
					return mt.GetGauge().GetValue(), true
				}
			}
		}
	}
	return 0, false
}
