// The home of everything that grows with registration: the controller
// watch chain and, from Phase 6 on, every runnable (web server, schedule
// ticks) via mgr.Add. main.go stays a non-growing wiring file because
// this file absorbs the growth — and this file registers only: no
// judgment, no scenario logic, no observation lives here (plan 3.5).
package runtime

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// SetupWithManager registers the reconciler and its watches. A new owned
// type or runnable is one line here, never a line in main.go.
func (r *Reconciler) SetupWithManager(manager ctrl.Manager) error {
	workers := r.Workers
	if workers <= 0 {
		workers = 4
	}
	return ctrl.NewControllerManagedBy(manager).
		// --watch-names filters the CR watch only; owned resources map back
		// to their owner, so a CR outside the set never gets workloads from
		// this operator in the first place.
		For(&v1alpha1.PgBouncerAurora{}, builder.WithPredicates(watchNamesPredicate(r.WatchNames))).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers}).
		Complete(r)
}

// watchNamesPredicate admits every CR when names is empty, else only the
// named ones (--watch-names).
func watchNamesPredicate(names []string) predicate.Predicate {
	if len(names) == 0 {
		return predicate.NewPredicateFuncs(func(client.Object) bool { return true })
	}
	allowed := make(map[string]bool, len(names))
	for _, name := range names {
		allowed[name] = true
	}
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return allowed[obj.GetName()]
	})
}
