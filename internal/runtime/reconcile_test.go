// Unit tests for the pump: call order, error handling, and requeue
// propagation.
package runtime

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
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
