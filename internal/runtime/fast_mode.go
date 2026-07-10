package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

// registerFastModeWindow publishes the effective failover/blue-green expiry
// to the scheduler before status persistence. It is safe to call more than
// once in a pass because the registry keeps the latest deadline.
func (r *PgBouncerAuroraReconciler) registerFastModeWindow(resource *v1alpha1.PgBouncerAurora, now metav1.Time) {
	if r == nil || r.FastModeWindows == nil || resource == nil || !domain.FastModeWindowActive(resource, now) {
		return
	}
	expiresAt := fastModeWindowExpiry(resource)
	if expiresAt == nil {
		return
	}
	r.FastModeWindows.Activate(types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, expiresAt)
}
