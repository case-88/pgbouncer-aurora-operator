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

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// SetupWithManager registers the reconciler and its watches. A new owned
// type or runnable is one line here, never a line in main.go.
func (r *Reconciler) SetupWithManager(manager ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(manager).
		For(&v1alpha1.PgBouncerAurora{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Complete(r)
}
