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
// single leaked event self-perpetuates via RequeueAfter (batch-A review).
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
