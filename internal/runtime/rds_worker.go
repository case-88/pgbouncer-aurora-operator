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

type rdsStartupPhase uint8

const (
	rdsStartupUninitialized rdsStartupPhase = iota
	rdsStartupAttempted
	rdsStartupInitialized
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

	// WaitForCacheSync is the explicit manager-cache barrier. Startup never
	// guesses that the watched CR list will become ready within a fixed delay.
	WaitForCacheSync func(context.Context) bool
	startupByUID     map[types.UID]rdsStartupPhase
}

// NeedLeaderElection keeps the periodic API producer off standby managers.
func (*RDSWorker) NeedLeaderElection() bool {
	return true
}

// Start owns the RDS lifecycle. Every newly observed CR UID gets one combined
// normal-plus-Blue/Green startup observation; initialized UIDs use the durable
// cache timestamps and the observer's configured cadences.
func (w *RDSWorker) Start(ctx context.Context) error {
	if w.WaitForCacheSync != nil && !w.WaitForCacheSync(ctx) {
		return nil
	}
	interval := w.Interval
	if interval <= 0 {
		interval = time.Second
	}
	w.refreshAll(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			w.refreshAll(ctx)
		}
	}
}

func (w *RDSWorker) refreshAll(ctx context.Context) {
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
	scoped := make([]v1alpha1.PgBouncerAurora, 0, len(list.Items))
	seen := make(map[types.UID]struct{}, len(list.Items))
	for i := range list.Items {
		cr := list.Items[i]
		if len(allowed) > 0 && !allowed[cr.Name] {
			continue
		}
		scoped = append(scoped, cr)
		seen[cr.UID] = struct{}{}
	}
	w.pruneStartup(seen)
	if w.Claims != nil {
		scoped = w.Claims.FilterHeld(ctx, scoped, time.Now())
	}

	dueChecker, canPrefilter := w.RDS.(observe.RDSPeriodicDueChecker)
	crs := make([]v1alpha1.PgBouncerAurora, 0, len(scoped))
	startup := make(map[types.UID]struct{})
	for i := range scoped {
		cr := scoped[i]
		if w.startupPhase(cr.UID) == rdsStartupUninitialized {
			startup[cr.UID] = struct{}{}
			crs = append(crs, cr)
			continue
		}
		if canPrefilter && !dueChecker.PeriodicDue(&cr) {
			continue
		}
		crs = append(crs, cr)
	}
	if len(crs) == 0 {
		return
	}
	for uid, observation := range w.refreshLoadedBatch(ctx, crs, startup) {
		w.advanceStartup(uid, observation.Outcome)
	}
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
	current := make([]*v1alpha1.PgBouncerAurora, 0, len(keys))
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
		current = append(current, cr)
	}
	w.observeAndWriteBatch(ctx, current, nil)
}

// refreshLoadedBatch reloads each CR before writing, but keeps the original
// CR as the status-write base. Startup forcing only clears timestamps in the
// observer input copy, so it cannot manufacture a durable refresh timestamp.
func (w *RDSWorker) refreshLoadedBatch(ctx context.Context, crs []v1alpha1.PgBouncerAurora, startup map[types.UID]struct{}) map[types.UID]observe.RDSObservation {
	if w.Client == nil || w.RDS == nil || len(crs) == 0 {
		return nil
	}

	currentCRs := make([]*v1alpha1.PgBouncerAurora, 0, len(crs))
	force := make(map[types.UID]struct{}, len(startup))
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
		if _, ok := startup[current.UID]; ok || w.startupPhase(current.UID) == rdsStartupUninitialized {
			force[current.UID] = struct{}{}
		}
		currentCRs = append(currentCRs, current)
	}
	return w.observeAndWriteBatch(ctx, currentCRs, force)
}

func (w *RDSWorker) observeAndWriteBatch(ctx context.Context, current []*v1alpha1.PgBouncerAurora, startup map[types.UID]struct{}) map[types.UID]observe.RDSObservation {
	if len(current) == 0 {
		return nil
	}
	inputs := make([]v1alpha1.PgBouncerAurora, 0, len(current))
	loaded := make(map[types.NamespacedName]*v1alpha1.PgBouncerAurora, len(current))
	for _, cr := range current {
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		input := *cr
		if _, forceStartup := startup[cr.UID]; forceStartup {
			input.Status.RDS.RefreshedAt = nil
			input.Status.RDS.BluegreenRefreshedAt = nil
		}
		inputs = append(inputs, input)
		loaded[key] = cr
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
		cacheWrite, err := apply.SaveRDSCache(ctx, w.Client, cr, observation)
		if err != nil {
			logger.Error(err, "rds worker: write cache")
			continue
		}
		logging.Emit(logger, observe.RDSCallEvents(cacheWrite.Prior, observation, cacheWrite.Next))
	}
	results := make(map[types.UID]observe.RDSObservation, len(loaded))
	for key, cr := range loaded {
		if observation, ok := observations[key]; ok {
			results[cr.UID] = observation
		}
	}
	return results
}

func (w *RDSWorker) startupPhase(uid types.UID) rdsStartupPhase {
	if w.startupByUID == nil {
		return rdsStartupUninitialized
	}
	return w.startupByUID[uid]
}

func (w *RDSWorker) advanceStartup(uid types.UID, outcome string) {
	if w.startupByUID == nil {
		w.startupByUID = make(map[types.UID]rdsStartupPhase)
	}
	switch outcome {
	case observe.RDSOutcomeSuccess:
		w.startupByUID[uid] = rdsStartupInitialized
	case observe.RDSOutcomeFailed, observe.RDSOutcomeTimeout:
		w.startupByUID[uid] = rdsStartupAttempted
	}
	// Busy and Skipped mean the ticket gate denied the call before AWS I/O.
	// They deliberately leave the UID uninitialized for the next worker tick.
}

func (w *RDSWorker) pruneStartup(seen map[types.UID]struct{}) {
	for uid := range w.startupByUID {
		if _, ok := seen[uid]; !ok {
			delete(w.startupByUID, uid)
		}
	}
}

func (w *RDSWorker) claimHeld(key types.NamespacedName, uid types.UID) bool {
	return w.Claims == nil || w.Claims.StillHeld(key, uid)
}
