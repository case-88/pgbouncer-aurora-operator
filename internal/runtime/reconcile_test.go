// Unit tests for the pump: call order, error handling, and requeue
// propagation.
package runtime

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// --watch-names: an empty list admits every CR; a non-empty list admits
// exactly the named ones (the CR watch filter in SetupWithManager).
func TestWatchNamesPredicate(t *testing.T) {
	sample := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample"}}
	other := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "other"}}

	open := watchNamesPredicate(nil)
	if !open.Generic(event.GenericEvent{Object: sample}) {
		t.Fatalf("an empty watch-names list must admit every CR")
	}
	scoped := watchNamesPredicate([]string{"sample"})
	if !scoped.Generic(event.GenericEvent{Object: sample}) {
		t.Fatalf("a named CR must be admitted")
	}
	if scoped.Generic(event.GenericEvent{Object: other}) {
		t.Fatalf("a CR outside watch-names must be filtered out")
	}
}

// recordingReconciler records which request names reached the inner
// reconciler.
type recordingReconciler struct{ names []string }

func (r *recordingReconciler) Reconcile(_ context.Context, req ctrl.Request) (ctrl.Result, error) {
	r.names = append(r.names, req.Name)
	return ctrl.Result{}, nil
}

// scopedReconciler is the real --watch-names boundary: Owns events and
// RequeueAfter re-enqueues bypass watch predicates, so a request for an
// excluded CR must be dropped by name BEFORE it reaches the pump — else a
// single leaked event self-perpetuates via RequeueAfter.
func TestScopedReconcilerDropsExcludedRequests(t *testing.T) {
	inner := &recordingReconciler{}
	scoped := scopedReconciler([]string{"a"}, inner)

	if _, err := scoped.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "b"}}); err != nil {
		t.Fatalf("excluded request: %v", err)
	}
	if _, err := scoped.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "a"}}); err != nil {
		t.Fatalf("admitted request: %v", err)
	}
	if len(inner.names) != 1 || inner.names[0] != "a" {
		t.Fatalf("only the admitted CR may reach the pump, got %v", inner.names)
	}

	// Empty watch-names: pass-through, no wrapper.
	open := scopedReconciler(nil, inner)
	if _, err := open.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "b"}}); err != nil {
		t.Fatalf("open request: %v", err)
	}
	if len(inner.names) != 2 || inner.names[1] != "b" {
		t.Fatalf("empty watch-names must admit everything, got %v", inner.names)
	}
}

// fakeRDSObserver returns a canned observation and counts offers.
type fakeRDSObserver struct {
	observation observe.RDSObservation
	offers      int
}

func (f *fakeRDSObserver) Observe(context.Context, *v1alpha1.PgBouncerAurora) observe.RDSObservation {
	f.offers++
	return f.observation
}

type fakeManagerSelf struct {
	observation observe.ManagerSelfObservation
}

func (f *fakeManagerSelf) ObserveSelf(context.Context) observe.ManagerSelfObservation {
	return f.observation
}

func readyManagerSelf() *fakeManagerSelf {
	return &fakeManagerSelf{observation: observe.ManagerSelfObservation{
		Observed:       true,
		Ready:          true,
		LatestRevision: true,
		Image:          "agent:operator",
	}}
}

func schedulerScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	scheme := k8sruntime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	return scheme
}

// The central tick enqueues a CR when its steady due elapsed and dedups
// within the due window — drift-free pacing independent of pass outcomes.
func TestSchedulerEnqueuesDueCRsOnce(t *testing.T) {
	now := time.Unix(1752300000, 0)
	a := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "a"}}
	b := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "b"}}
	s := &Scheduler{DiscoveryInterval: 3 * time.Second}

	drain := func() []string {
		var names []string
		for {
			select {
			case ev := <-s.channel():
				names = append(names, ev.Object.GetName())
			default:
				return names
			}
		}
	}

	s.enqueueDue([]v1alpha1.PgBouncerAurora{*a, *b}, now)
	if got := drain(); len(got) != 2 {
		t.Fatalf("first tick must enqueue every CR, got %v", got)
	}
	// One second later: inside the due window, nothing re-enqueues.
	s.enqueueDue([]v1alpha1.PgBouncerAurora{*a, *b}, now.Add(time.Second))
	if got := drain(); len(got) != 0 {
		t.Fatalf("a tick inside the due window must not re-enqueue: %v", got)
	}
	// Past the due: both go again.
	s.enqueueDue([]v1alpha1.PgBouncerAurora{*a, *b}, now.Add(4*time.Second))
	if got := drain(); len(got) != 2 {
		t.Fatalf("a tick past the due must re-enqueue: %v", got)
	}
}

func TestSchedulerSeparatesDiscoveryAndMonitorCadence(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	s := &Scheduler{DiscoveryInterval: 3 * time.Second, MonitorInterval: 10 * time.Second}

	drainOne := func() {
		t.Helper()
		select {
		case event := <-s.channel():
			if event.Object.GetNamespace() != cr.Namespace || event.Object.GetName() != cr.Name {
				t.Fatalf("scheduled %s/%s, want %s/%s", event.Object.GetNamespace(), event.Object.GetName(), cr.Namespace, cr.Name)
			}
		default:
			t.Fatal("expected a scheduled reconcile")
		}
	}

	s.enqueueDue([]v1alpha1.PgBouncerAurora{cr}, now)
	drainOne()
	if trigger := s.TakeObservationTrigger(key); !trigger.DiscoveryDue || !trigger.MonitorDue {
		t.Fatalf("first due trigger = %#v, want both lanes", trigger)
	}

	s.enqueueDue([]v1alpha1.PgBouncerAurora{cr}, now.Add(3*time.Second))
	drainOne()
	if trigger := s.TakeObservationTrigger(key); !trigger.DiscoveryDue || trigger.MonitorDue {
		t.Fatalf("discovery-only trigger = %#v", trigger)
	}

	s.enqueueDue([]v1alpha1.PgBouncerAurora{cr}, now.Add(10*time.Second))
	drainOne()
	if trigger := s.TakeObservationTrigger(key); !trigger.DiscoveryDue || !trigger.MonitorDue {
		t.Fatalf("overlapping due trigger = %#v, want both lanes", trigger)
	}
}

func TestSchedulerPromptsFirstMonitorForUnobservedCachedMember(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Status:     v1alpha1.PgBouncerAuroraStatus{Topology: v1alpha1.TopologyStatus{Writer: "db-1"}},
	}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	s := &Scheduler{
		DiscoveryInterval: time.Hour,
		MonitorInterval:   time.Hour,
		lastDiscovery:     map[types.NamespacedName]time.Time{key: now},
		lastMonitor:       map[types.NamespacedName]time.Time{key: now},
	}

	s.enqueueDue([]v1alpha1.PgBouncerAurora{cr}, now.Add(time.Second))
	select {
	case <-s.channel():
	default:
		t.Fatal("a cache member without health must request its first monitor")
	}
	if trigger := s.TakeObservationTrigger(key); trigger.DiscoveryDue || !trigger.MonitorDue {
		t.Fatalf("first health trigger = %#v, want monitor only", trigger)
	}
}

func TestSchedulerArmedMonitorIsOneShot(t *testing.T) {
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	s := &Scheduler{}
	s.ArmMonitor(key, map[string]string{"db-2": "db-2.example"})
	if trigger := s.TakeObservationTrigger(key); !trigger.MonitorDue || trigger.DiscoveryDue || trigger.MonitorTargets["db-2"] != "db-2.example" {
		t.Fatalf("armed trigger = %#v", trigger)
	}
	if trigger := s.TakeObservationTrigger(key); trigger.DiscoveryDue || trigger.MonitorDue || len(trigger.MonitorTargets) != 0 {
		t.Fatalf("armed monitor must be consumed once, got %#v", trigger)
	}
}

func TestSchedulerIssuesStartupUpgradeTriggerExactlyOnce(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	s := &Scheduler{ManagerSelf: readyManagerSelf()}

	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now)
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartup {
		t.Fatalf("startup trigger = %q, want Startup", got.Kind)
	}

	// A second tick in the same process never recreates the startup trigger.
	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now.Add(time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("startup trigger repeated: %q", got.Kind)
	}
}

func TestSchedulerStartupChecksButDoesNotAuthorizeCRWithUpgradeWindow(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{Agent: v1alpha1.AgentSpec{
			UpgradePolicy: v1alpha1.AgentUpgradeSmart,
			UpgradeWindow: "0 3 * * *",
		}},
	}
	s := &Scheduler{ManagerSelf: readyManagerSelf()}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}

	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now)
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartupCheck || got.AllowsStart() || !got.AllowsCheck() || !got.Manager.CanAuthorizeUpgrade() {
		t.Fatalf("windowed startup must check without campaign authority: %#v", got)
	}
}

func TestSchedulerStartupWaitsForReadyLatestManager(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	manager := readyManagerSelf()
	manager.observation.Ready = false
	s := &Scheduler{ManagerSelf: manager}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}

	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now)
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("unready manager must not authorize startup: %q", got.Kind)
	}

	manager.observation.Ready = true
	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now.Add(time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartup || !got.Manager.CanAuthorizeUpgrade() {
		t.Fatalf("ready latest manager must authorize startup exactly once: %#v", got)
	}
}

func TestSchedulerCronUpgradeTriggerDoesNotReplayAtRegistration(t *testing.T) {
	now := time.Date(2026, time.July, 13, 1, 0, 10, 0, time.UTC)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Agent: v1alpha1.AgentSpec{
				UpgradePolicy: v1alpha1.AgentUpgradeSmart,
				UpgradeWindow: "* * * * *",
			},
		},
	}
	s := &Scheduler{ManagerSelf: readyManagerSelf()}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}

	// Registering a schedule after the process is already running waits for
	// its next occurrence; it must not reinterpret the current minute as cron.
	s.initializeUpgradeLifecycle(context.Background(), nil, now)
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now)
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("registration replayed cron: %q", got.Kind)
	}
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now.Add(50*time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerCron {
		t.Fatalf("cron trigger = %q, want Cron", got.Kind)
	}
	select {
	case event := <-s.channel():
		if event.Object.GetNamespace() != cr.Namespace || event.Object.GetName() != cr.Name {
			t.Fatalf("cron enqueue = %s/%s, want %s/%s", event.Object.GetNamespace(), event.Object.GetName(), cr.Namespace, cr.Name)
		}
	default:
		t.Fatal("cron trigger must enqueue an immediate reconcile")
	}
}

func TestSchedulerCronUpgradeTriggerHonorsIanaTimeZone(t *testing.T) {
	// 23:59:30 UTC is 08:59:30 in Asia/Seoul on the following local day.
	now := time.Date(2026, time.July, 13, 23, 59, 30, 0, time.UTC)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{Agent: v1alpha1.AgentSpec{
			UpgradePolicy: v1alpha1.AgentUpgradeSmart,
			UpgradeWindow: "CRON_TZ=Asia/Seoul 0 9 * * *",
		}},
	}
	s := &Scheduler{ManagerSelf: readyManagerSelf()}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	s.initializeUpgradeLifecycle(context.Background(), nil, now)
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now)
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now.Add(30*time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerCron {
		t.Fatalf("IANA-zone cron trigger = %q, want Cron", got.Kind)
	}
}

func TestSchedulerOrdinaryDueEnqueueNeverCreatesUpgradeTrigger(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	s := &Scheduler{DiscoveryInterval: time.Second}
	s.enqueueDue([]v1alpha1.PgBouncerAurora{cr}, now)
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("ordinary due enqueue created upgrade trigger: %q", got.Kind)
	}
}

// The central RDS worker folds a live Success into status.rds (a patch
// touching only the cache) and writes nothing on a cadence denial.
func TestSchedulerWorkerFillsStatusRDS(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	c := fake.NewClientBuilder().
		WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()

	rds := &fakeRDSObserver{observation: observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}}
	s := &Scheduler{Client: c, RDS: rds, Now: func() time.Time { return now }}

	// Denied offer: no write.
	s.refreshRDS(context.Background(), []v1alpha1.PgBouncerAurora{*cr}, now)
	got := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status.RDS.RefreshedAt != nil {
		t.Fatalf("a denied offer must not write the cache: %+v", got.Status.RDS)
	}

	// Live Success: the cache fills, stamped with the observation time.
	rds.observation = observe.RDSObservation{
		Outcome: observe.RDSOutcomeSuccess, ObservedAt: now, Writer: "db-1",
		Instances: map[string]observe.RDSInstance{"db-2": {Status: "deleting", DBI: "db-RES2"}},
		BlueGreen: observe.BlueGreenObservation{Checked: true, Exists: false},
	}
	s.refreshRDS(context.Background(), []v1alpha1.PgBouncerAurora{*cr}, now)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	cache := got.Status.RDS
	if cache.ClusterWriter != "db-1" || cache.RefreshedAt == nil || !cache.RefreshedAt.Time.Equal(now) {
		t.Fatalf("a live Success must fill status.rds: %+v", cache)
	}
	if cache.Instances["db-2"].DBI != "db-RES2" || cache.Instances["db-2"].Status != "deleting" {
		t.Fatalf("instance facts must persist: %+v", cache.Instances)
	}
	if cache.BluegreenRefreshedAt == nil {
		t.Fatalf("a live B/G lookup must stamp its own window: %+v", cache)
	}
}
