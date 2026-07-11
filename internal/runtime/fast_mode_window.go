package runtime

import (
	"sort"
	"sync"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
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

// FastModeWindowRegistry shares active failover and blue/green windows between
// the reconcile pump and scheduler. Reconcile registers a newly computed
// window immediately; the scheduler only owns the 100ms fast-lane ticker.
type FastModeWindowRegistry struct {
	mu   sync.Mutex
	keys map[types.NamespacedName]time.Time
	log  logr.Logger
}

// NewFastModeWindowRegistry creates the runtime-local registry used by the
// reconciler and scheduler in one operator process.
func NewFastModeWindowRegistry(log logr.Logger) *FastModeWindowRegistry {
	if log.GetSink() == nil {
		log = ctrl.Log.WithName("runtime.schedule")
	}
	return &FastModeWindowRegistry{log: log}
}

// Activate registers or extends a fast-mode window. The operation is
// idempotent so every reconcile can safely publish its current expiry.
func (r *FastModeWindowRegistry) Activate(key types.NamespacedName, expiresAt *metav1.Time) {
	if r == nil || expiresAt == nil {
		return
	}
	r.mu.Lock()
	if r.keys == nil {
		r.keys = map[types.NamespacedName]time.Time{}
	}
	previous, existed := r.keys[key]
	if !existed || expiresAt.Time.After(previous) {
		r.keys[key] = expiresAt.Time
	}
	log := r.log
	r.mu.Unlock()

	if log.GetSink() == nil {
		return
	}
	if !existed {
		logging.Info(log.WithValues("namespace", key.Namespace, "cr", key.Name), logging.Event{
			Summary: "fast-mode window opened",
			Detail:  "Accelerated this CR's reconcile to a 100ms cadence to handle failover/blue-green",
			Attrs:   []any{"until", expiresAt.UTC().Format("15:04:05Z")},
		})
		return
	}
	if !existed || expiresAt.Time.After(previous) {
		logging.Debug(log.WithValues("namespace", key.Namespace, "cr", key.Name), logging.Event{
			Summary: "fast-mode window deadline extended",
			Detail:  "New expiry is later than the current one, so extended the fast-mode window deadline",
			Attrs:   []any{"expiresAt", expiresAt.Format(time.RFC3339Nano)},
		})
	}
}

// Deactivate removes a fast-mode window after the persisted status expires or
// the resource disappears.
func (r *FastModeWindowRegistry) Deactivate(key types.NamespacedName) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if len(r.keys) == 0 {
		r.mu.Unlock()
		return
	}
	_, existed := r.keys[key]
	delete(r.keys, key)
	log := r.log
	r.mu.Unlock()
	if existed && log.GetSink() != nil {
		logging.Info(log.WithValues("namespace", key.Namespace, "cr", key.Name), logging.Event{
			Summary: "fast-mode window closed",
		})
	}
}

// IsActive reports whether the in-memory window is still live. The scheduler
// uses this to avoid closing a window while its reconcile has not persisted the
// newly computed status yet.
func (r *FastModeWindowRegistry) IsActive(key types.NamespacedName, now time.Time) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	expiresAt, ok := r.keys[key]
	return ok && expiresAt.After(now)
}

// Snapshot returns active keys and removes expired entries.
func (r *FastModeWindowRegistry) Snapshot(now time.Time) []types.NamespacedName {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.keys) == 0 {
		return nil
	}
	keys := make([]types.NamespacedName, 0, len(r.keys))
	for key, expiresAt := range r.keys {
		if !expiresAt.After(now) {
			delete(r.keys, key)
			continue
		}
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Namespace != keys[j].Namespace {
			return keys[i].Namespace < keys[j].Namespace
		}
		return keys[i].Name < keys[j].Name
	})
	return keys
}
