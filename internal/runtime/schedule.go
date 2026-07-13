// Time and trigger delivery only: the central fixed-rate observation
// tick and the central RDS worker (plan §5.4). The scheduler decides
// nothing — it hands enqueues and cache refreshes to the pump and the
// durable status; every judgment stays in control.
package runtime

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Scheduler owns the operator's two clock-driven loops (plan §5.4):
//
//   - the observation tick: a fixed --base-interval ticker that enqueues
//     a reconcile for every owned CR whose steady due (--discovery-
//     interval) has elapsed. Unlike RequeueAfter it never drifts with a
//     slow pass and never stops under error backoff — the tick fires on
//     schedule no matter what the last pass did. RequeueAfter stays as
//     the fast-window assist (100ms scenario ticks, T2 deadlines).
//   - the central RDS worker: on the same fixed tick it offers every
//     owned CR one ticketed RDS observation (the tickets keep the real
//     cadence at --rds-api-interval / urgent) and folds a live Success
//     into the durable status.rds cache, so reconcile passes read the
//     cache instead of carrying describes.
//
// The in-memory lastEnqueue map is pacing bookkeeping only — never an
// observation or a decision input; a restart simply enqueues everything
// once immediately.
type Scheduler struct {
	Client client.Client
	RDS    observe.RDSObserver
	Now    func() time.Time
	// BaseInterval is the fixed tick (--base-interval, default 1s);
	// DiscoveryInterval the per-CR steady due (--discovery-interval).
	BaseInterval      time.Duration
	DiscoveryInterval time.Duration
	// WatchNames mirrors the reconciler scope (--watch-names): the tick
	// never enqueues, and the worker never spends an RDS call on, a CR
	// outside the set.
	WatchNames []string

	events chan event.GenericEvent

	mu          sync.Mutex
	lastEnqueue map[types.NamespacedName]time.Time
}

// Source is the watch source the controller consumes tick enqueues from;
// registered by SetupWithManager next to the For/Owns watches.
func (s *Scheduler) Source() source.Source {
	return source.Channel(s.channel(), &handler.EnqueueRequestForObject{})
}

func (s *Scheduler) channel() chan event.GenericEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.events == nil {
		// Buffered so a slow consumer never blocks the tick loop; a full
		// buffer drops the enqueue (the next tick re-offers it anyway).
		s.events = make(chan event.GenericEvent, 1024)
	}
	return s.events
}

// Start runs both loops until the context ends. Registered via mgr.Add,
// so it runs on the leader only (a non-leader must neither enqueue nor
// spend RDS budget).
func (s *Scheduler) Start(ctx context.Context) error {
	interval := s.BaseInterval
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			now := s.Now()
			crs, err := s.list(ctx)
			if err != nil {
				log.FromContext(ctx).Error(err, "schedule: list CRs")
				continue
			}
			s.enqueueDue(crs, now)
			s.refreshRDS(ctx, crs, now)
		}
	}
}

// list reads the owned CRs from the manager cache, already scoped by
// --watch-names.
func (s *Scheduler) list(ctx context.Context) ([]v1alpha1.PgBouncerAurora, error) {
	all := &v1alpha1.PgBouncerAuroraList{}
	if err := s.Client.List(ctx, all); err != nil {
		return nil, err
	}
	if len(s.WatchNames) == 0 {
		return all.Items, nil
	}
	allowed := allowedNames(s.WatchNames)
	scoped := make([]v1alpha1.PgBouncerAurora, 0, len(all.Items))
	for _, cr := range all.Items {
		if allowed[cr.Name] {
			scoped = append(scoped, cr)
		}
	}
	return scoped, nil
}

// enqueueDue offers a reconcile to every CR whose steady due elapsed.
// The workqueue dedups against watch-driven and RequeueAfter enqueues.
func (s *Scheduler) enqueueDue(crs []v1alpha1.PgBouncerAurora, now time.Time) {
	due := s.DiscoveryInterval
	if due <= 0 {
		due = 3 * time.Second
	}
	events := s.channel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastEnqueue == nil {
		s.lastEnqueue = map[types.NamespacedName]time.Time{}
	}
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if last, ok := s.lastEnqueue[key]; ok && now.Sub(last) < due {
			continue
		}
		select {
		case events <- event.GenericEvent{Object: cr}:
			s.lastEnqueue[key] = now
		default:
			// Full buffer: skip — the next tick re-offers.
		}
	}
}

// refreshRDS offers each CR one ticketed RDS observation and folds a live
// Success into the durable status.rds cache. The tickets — shared with
// the reconcile's urgent inline path — keep the real call cadence, so
// most offers return Busy/Skipped without touching the API.
func (s *Scheduler) refreshRDS(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) {
	if s.RDS == nil {
		return
	}
	for i := range crs {
		cr := &crs[i]
		obs := s.RDS.Observe(ctx, cr)
		next := observe.CacheFromObservation(cr.Status.RDS, obs, now)
		if equality.Semantic.DeepEqual(cr.Status.RDS, next) {
			continue
		}
		base := cr.DeepCopy()
		cr.Status.RDS = next
		// A merge patch touching only status.rds: the reconcile's own
		// full-status writes go through optimistic Updates, so a
		// concurrent pass conflicts and retries instead of clobbering.
		if err := s.Client.Status().Patch(ctx, cr, client.MergeFrom(base)); err != nil {
			log.FromContext(ctx).Error(err, "schedule: write status.rds", "cr", cr.Name)
		}
	}
}
