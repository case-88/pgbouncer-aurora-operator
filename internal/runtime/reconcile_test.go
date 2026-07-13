// Unit tests for the pump: call order, error handling, and requeue
// propagation.
package runtime

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
