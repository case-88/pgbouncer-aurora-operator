// The periodic RDS cache producer. This leader-only worker owns both normal
// RDS and Blue/Green cadence; the scheduler only owns discovery/monitor time.
package runtime

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// RDSWorker serializes normal RDS refreshes for every managed CR. The worker
// lists the managed set on the manager cache, while the uncached client is
// reserved for fresh status reads and narrow status patches.
type RDSWorker struct {
	Client client.Client
	Reader client.Reader
	RDS    observe.RDSPeriodicObserver
	Claims *OperatorClaims

	Namespace  string
	WatchNames []string
	Interval   time.Duration
}

// NeedLeaderElection keeps the periodic API producer off standby managers.
func (*RDSWorker) NeedLeaderElection() bool {
	return true
}

// Start owns the RDS lifecycle. The first leader pass forces one combined
// normal-plus-Blue/Green observation; later passes use the durable cache
// timestamps and the observer's configured cadences.
func (w *RDSWorker) Start(ctx context.Context) error {
	interval := w.Interval
	if interval <= 0 {
		interval = time.Second
	}
	w.refreshAll(ctx, true)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			w.refreshAll(ctx, false)
		}
	}
}

func (w *RDSWorker) refreshAll(ctx context.Context, forceStartup bool) {
	reader := w.Reader
	if reader == nil {
		reader = w.Client
	}
	if reader == nil || w.RDS == nil {
		return
	}
	list := &v1alpha1.PgBouncerAuroraList{}
	var opts []client.ListOption
	if w.Namespace != "" {
		opts = append(opts, client.InNamespace(w.Namespace))
	}
	if err := reader.List(ctx, list, opts...); err != nil {
		log.Log.WithName("observe.rds").Error(err, "rds worker: list managed CRs")
		return
	}

	allowed := allowedNames(w.WatchNames)
	crs := make([]v1alpha1.PgBouncerAurora, 0, len(list.Items))
	for i := range list.Items {
		cr := list.Items[i]
		if len(allowed) > 0 && !allowed[cr.Name] {
			continue
		}
		crs = append(crs, cr)
	}
	if w.Claims != nil {
		crs = w.Claims.FilterHeld(ctx, crs, time.Now())
	}
	if len(crs) == 0 {
		return
	}
	w.refreshLoadedBatch(ctx, crs, forceStartup)
}

// refresh is retained for scenario tests and explicit one-CR helpers. Normal
// production cadence enters through refreshAll so all CRs share one batch.
func (w *RDSWorker) refresh(ctx context.Context, key types.NamespacedName) {
	w.refreshBatch(ctx, []types.NamespacedName{key})
}

func (w *RDSWorker) refreshBatch(ctx context.Context, keys []types.NamespacedName) {
	if w.Client == nil || w.RDS == nil || len(keys) == 0 {
		return
	}
	crs := make([]v1alpha1.PgBouncerAurora, 0, len(keys))
	for _, key := range keys {
		cr := &v1alpha1.PgBouncerAurora{}
		if err := w.Client.Get(ctx, key, cr); err != nil {
			if !apierrors.IsNotFound(err) {
				log.Log.WithName("observe.rds").WithValues("cr", key.Name).Error(err, "rds worker: read cr")
			}
			continue
		}
		crs = append(crs, *cr)
	}
	w.refreshLoadedBatch(ctx, crs, false)
}

// refreshLoadedBatch reloads each CR before writing, but keeps the original
// CR as the status-write base. Startup forcing only clears timestamps in the
// observer input copy, so it cannot manufacture a durable refresh timestamp.
func (w *RDSWorker) refreshLoadedBatch(ctx context.Context, crs []v1alpha1.PgBouncerAurora, forceStartup bool) {
	if w.Client == nil || w.RDS == nil || len(crs) == 0 {
		return
	}

	inputs := make([]v1alpha1.PgBouncerAurora, 0, len(crs))
	loaded := make(map[types.NamespacedName]*v1alpha1.PgBouncerAurora, len(crs))
	for i := range crs {
		requested := &crs[i]
		key := types.NamespacedName{Namespace: requested.Namespace, Name: requested.Name}
		current := &v1alpha1.PgBouncerAurora{}
		if err := w.Client.Get(ctx, key, current); err != nil {
			if !apierrors.IsNotFound(err) {
				log.Log.WithName("observe.rds").WithValues("cr", key.Name).Error(err, "rds worker: read current cr")
			}
			continue
		}
		if !w.claimHeld(key, current.UID) {
			continue
		}
		input := *current
		if forceStartup {
			input.Status.RDS.RefreshedAt = nil
			input.Status.RDS.BluegreenRefreshedAt = nil
		}
		inputs = append(inputs, input)
		loaded[key] = current
	}
	if len(inputs) == 0 {
		return
	}

	observations := make(map[types.NamespacedName]observe.RDSObservation, len(inputs))
	if batch, ok := w.RDS.(observe.RDSBatchPeriodicObserver); ok {
		observations = batch.ObservePeriodicBatch(ctx, inputs)
	} else {
		for i := range inputs {
			cr := &inputs[i]
			key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
			observations[key] = w.RDS.ObservePeriodic(ctx, cr)
		}
	}
	for key, cr := range loaded {
		observation, ok := observations[key]
		if !ok || !w.claimHeld(key, cr.UID) {
			continue
		}
		logger := log.Log.WithName("observe.rds").WithValues("cr", key.Name)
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
