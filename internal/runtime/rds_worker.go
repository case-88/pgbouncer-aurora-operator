// The periodic RDS cache producer. Scheduler offers claimed CR keys; this
// leader-only worker is the only normal-path caller of ObservePeriodic and
// the only writer of status.rds outside an urgent reconcile observation.
package runtime

import (
	"context"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// RDSWorker serializes normal RDS refreshes for every managed CR. The RDS
// ticket authority remains the global API rate limiter; this queue prevents
// a slow describe from blocking the scheduler's discovery or monitor ticks.
type RDSWorker struct {
	// Client is the uncached client. The worker reads the current CR and applies
	// a narrow status.rds patch without relying on a delayed manager cache.
	Client client.Client
	RDS    observe.RDSPeriodicObserver
	Claims *OperatorClaims

	mu      sync.Mutex
	pending map[types.NamespacedName]struct{}
	queue   []types.NamespacedName
	wake    chan struct{}
}

// NeedLeaderElection keeps the periodic API producer off standby managers.
func (*RDSWorker) NeedLeaderElection() bool {
	return true
}

// Offer adds each CR at most once while it is queued or in flight. It never
// waits for an RDS call, so scheduler cadence is independent of AWS latency.
func (w *RDSWorker) Offer(crs []v1alpha1.PgBouncerAurora) {
	w.mu.Lock()
	if w.pending == nil {
		w.pending = map[types.NamespacedName]struct{}{}
	}
	if w.wake == nil {
		w.wake = make(chan struct{}, 1)
	}
	added := false
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if _, exists := w.pending[key]; exists {
			continue
		}
		w.pending[key] = struct{}{}
		w.queue = append(w.queue, key)
		added = true
	}
	wake := w.wake
	w.mu.Unlock()
	if !added {
		return
	}
	select {
	case wake <- struct{}{}:
	default:
	}
}

// Start drains all currently queued CRs as one batch. Each completed or denied
// observation clears its pending key, letting a later scheduler tick offer the
// next periodic attempt without retaining background retry state here.
func (w *RDSWorker) Start(ctx context.Context) error {
	for {
		keys, ok := w.takeBatch()
		if !ok {
			select {
			case <-ctx.Done():
				return nil
			case <-w.wait():
			}
			continue
		}
		w.refreshBatch(ctx, keys)
		w.doneBatch(keys)
	}
}

func (w *RDSWorker) takeBatch() ([]types.NamespacedName, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.queue) == 0 {
		return nil, false
	}
	keys := append([]types.NamespacedName(nil), w.queue...)
	w.queue = nil
	return keys, true
}

func (w *RDSWorker) doneBatch(keys []types.NamespacedName) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, key := range keys {
		delete(w.pending, key)
	}
}

func (w *RDSWorker) wait() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.wake == nil {
		w.wake = make(chan struct{}, 1)
	}
	return w.wake
}

func (w *RDSWorker) refresh(ctx context.Context, key types.NamespacedName) {
	w.refreshBatch(ctx, []types.NamespacedName{key})
}

func (w *RDSWorker) refreshBatch(ctx context.Context, keys []types.NamespacedName) {
	if w.Client == nil || w.RDS == nil || len(keys) == 0 {
		return
	}
	crs := make([]v1alpha1.PgBouncerAurora, 0, len(keys))
	loaded := make(map[types.NamespacedName]*v1alpha1.PgBouncerAurora, len(keys))
	for _, key := range keys {
		cr := &v1alpha1.PgBouncerAurora{}
		if err := w.Client.Get(ctx, key, cr); err != nil {
			if !apierrors.IsNotFound(err) {
				log.Log.WithName("observe.rds").WithValues("cr", key.Name).Error(err, "rds worker: read cr")
			}
			continue
		}
		if !w.claimHeld(key, cr.UID) {
			continue
		}
		crs = append(crs, *cr)
		loaded[key] = cr
	}
	if len(crs) == 0 {
		return
	}

	observations := make(map[types.NamespacedName]observe.RDSObservation, len(crs))
	if batch, ok := w.RDS.(observe.RDSBatchPeriodicObserver); ok {
		observations = batch.ObservePeriodicBatch(ctx, crs)
	} else {
		// Compatibility path for test fakes and alternate observers. Production
		// RDSDiscovery implements the batch interface above.
		for i := range crs {
			cr := &crs[i]
			key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
			observations[key] = w.RDS.ObservePeriodic(ctx, cr)
		}
	}
	for key, cr := range loaded {
		observation, ok := observations[key]
		if !ok {
			continue
		}
		logger := log.Log.WithName("observe.rds").WithValues("cr", key.Name)
		// The RDS call is bounded but may take long enough for ownership to be
		// handed off. Never let a former holder publish its cached result.
		if !w.claimHeld(key, cr.UID) {
			continue
		}
		cacheWrite, err := apply.WriteRDSCache(ctx, w.Client, cr, observation)
		if err != nil {
			logger.Error(err, "rds worker: write cache")
			continue
		}
		logging.Emit(logger, observe.RDSCallEvents(cacheWrite.Prior, observation, cacheWrite.Next))
	}
}

func (w *RDSWorker) claimHeld(key types.NamespacedName, uid types.UID) bool {
	return w.Claims == nil || w.Claims.StillHeld(key, uid)
}
