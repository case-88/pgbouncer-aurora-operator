// Time and trigger delivery only: the central fixed-rate observation
// tick and the central RDS worker. The scheduler decides
// nothing — it hands enqueues and cache refreshes to the pump and the
// durable status; every judgment stays in control.
package runtime

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Scheduler owns the operator's two clock-driven loops:
//
//   - the observation tick: a fixed --base-interval ticker that enqueues
//     a reconcile for every owned CR whose discovery or monitor due elapsed.
//     Unlike RequeueAfter it never drifts with a slow pass and never stops
//     under error backoff — the tick fires on schedule no matter what the
//     last pass did. RequeueAfter stays the generic fast-window assist.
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
	Client      client.Client
	RDS         observe.RDSObserver
	ManagerSelf observe.ManagerSelfReader
	// Claims, when set, is the same runtime ownership permit the pump uses
	// (plan 7-10): the tick renews/acquires claims on its own cadence and
	// runs discovery/monitor enqueue, RDS refresh, and status.rds writes
	// only for CRs this operator holds.
	Claims *OperatorClaims
	Now    func() time.Time
	// BaseInterval is the fixed tick (--base-interval, default 1s);
	// DiscoveryInterval and MonitorInterval are independent per-CR due
	// cadences for SQL discovery and direct health probes.
	BaseInterval      time.Duration
	DiscoveryInterval time.Duration
	MonitorInterval   time.Duration
	// WatchNames mirrors the reconciler scope (--watch-names): the tick
	// never enqueues, and the worker never spends an RDS call on, a CR
	// outside the set.
	WatchNames []string

	events chan event.GenericEvent

	mu                  sync.Mutex
	lastEnqueue         map[types.NamespacedName]time.Time
	lastDiscovery       map[types.NamespacedName]time.Time
	lastMonitor         map[types.NamespacedName]time.Time
	observationTriggers map[types.NamespacedName]observe.ObservationTrigger
	// lifecycle is process-local by design. Initializing waits for the current
	// leader manager Pod to be Ready on the newest Deployment revision before
	// authorizing eligible CRs exactly once; Running never turns a Kubernetes
	// watch or topology event into an image-upgrade trigger.
	lifecycle        upgradeLifecycle
	upgradeTriggers  map[types.NamespacedName]observe.UpgradeTrigger
	upgradeSchedules map[types.NamespacedName]upgradeSchedule
}

type upgradeLifecycle uint8

const (
	upgradeLifecycleInitializing upgradeLifecycle = iota
	upgradeLifecycleRunning
)

// upgradeSchedule caches cron parsing and the next occurrence. A nil schedule
// records an invalid expression so a one-second scheduler tick never retries
// parsing it; changing the expression creates a new entry.
type upgradeSchedule struct {
	expression string
	schedule   cron.Schedule
	next       time.Time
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
	s.tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.tick(ctx)
		}
	}
}

// tick is the one clock-owned pass. It first establishes process lifecycle,
// then offers scheduled upgrade authorization, and finally runs the ordinary
// observation/RDS work. The latter never creates an upgrade trigger.
func (s *Scheduler) tick(ctx context.Context) {
	now := s.now()
	crs, err := s.list(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "schedule: list CRs")
		return
	}
	// Runtime ownership gate (plan 7-10): renew/acquire claims on their own
	// cadence, then run every scheduled worker only for the CRs this
	// operator holds. A foreign or unclaimable CR gets no enqueue, no RDS
	// spend, and no status write from this Deployment.
	crs = s.claimedOnly(ctx, crs, now)
	s.initializeUpgradeLifecycle(ctx, crs, now)
	s.enqueueCronUpgradeTriggers(ctx, crs, now)
	s.enqueueDue(crs, now)
	s.refreshRDS(ctx, crs, now)
}

// claimedOnly synchronizes the ownership claims — at most one Lease round per
// CR per renew interval — and filters to the CRs this operator holds. Without
// a claim manager every CR passes through (single-operator deployment).
func (s *Scheduler) claimedOnly(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) []v1alpha1.PgBouncerAurora {
	if s.Claims == nil {
		return crs
	}
	held := make([]v1alpha1.PgBouncerAurora, 0, len(crs))
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if s.Claims.SyncDue(key, now) {
			if ok, err := s.Claims.Permit(ctx, cr); err != nil {
				// Fail-closed: an unreadable Lease stops this CR's workers.
				log.FromContext(ctx).Error(err, "schedule: claim sync", "cr", cr.Name)
				continue
			} else if !ok {
				continue
			}
		} else if !s.Claims.StillHeld(key) {
			continue
		}
		held = append(held, *cr)
	}
	return held
}

func (s *Scheduler) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// initializeUpgradeLifecycle moves the leader process from Initializing to
// Running after checking every initial CR once. A CR without upgradeWindow
// receives Startup campaign authority; a windowed CR receives StartupCheck
// only, so it can report image drift/contract safety without changing an
// existing Deployment before its first cron occurrence. CRs added later do
// not get a synthetic startup.
func (s *Scheduler) initializeUpgradeLifecycle(ctx context.Context, crs []v1alpha1.PgBouncerAurora, _ time.Time) {
	s.mu.Lock()
	if s.lifecycle != upgradeLifecycleInitializing {
		s.mu.Unlock()
		return
	}
	if len(crs) == 0 {
		s.lifecycle = upgradeLifecycleRunning
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	manager := s.observeManagerSelf(ctx)
	if !manager.CanAuthorizeUpgrade() {
		// Keep Initializing so the next fixed tick retries only this local
		// self-readiness check. No CR event can turn into an authorization.
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lifecycle != upgradeLifecycleInitializing {
		return
	}
	if s.upgradeTriggers == nil {
		s.upgradeTriggers = map[types.NamespacedName]observe.UpgradeTrigger{}
	}
	for i := range crs {
		cr := &crs[i]
		kind := observe.UpgradeTriggerStartup
		if strings.TrimSpace(cr.Spec.Agent.UpgradeWindow) != "" {
			kind = observe.UpgradeTriggerStartupCheck
		}
		s.putUpgradeTriggerLocked(types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, observe.UpgradeTrigger{
			Kind:    kind,
			Manager: manager,
		})
		logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
			Summary: "upgrade startup authorization recorded",
			Detail:  "The leader granted this CR its one startup authorization; a windowed CR gets a check only and waits for cron.",
			Attrs:   []any{"kind", string(kind)},
			Debug:   true,
		}})
	}
	s.lifecycle = upgradeLifecycleRunning
	logging.Emit(log.FromContext(ctx), []logging.Event{{
		Summary: "upgrade lifecycle running",
		Detail:  "Every initial CR received its startup authorization; only cron occurrences authorize campaigns from here.",
		Attrs:   []any{"initialCRs", len(crs)},
	}})
}

func (s *Scheduler) observeManagerSelf(ctx context.Context) observe.ManagerSelfObservation {
	if s.ManagerSelf == nil {
		return observe.ManagerSelfObservation{Observed: true, Err: "manager self observer is not configured"}
	}
	return s.ManagerSelf.ObserveSelf(ctx)
}

// enqueueCronUpgradeTriggers records one Cron authorization for each elapsed
// schedule occurrence. Registration starts from schedule.Next(now), so a
// newly seen CR never replays the current cron minute. A late tick coalesces
// missed occurrences into one authorization rather than replaying a burst.
func (s *Scheduler) enqueueCronUpgradeTriggers(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) {
	s.mu.Lock()
	if s.lifecycle != upgradeLifecycleRunning {
		s.mu.Unlock()
		return
	}
	if s.upgradeSchedules == nil {
		s.upgradeSchedules = map[types.NamespacedName]upgradeSchedule{}
	}
	if s.upgradeTriggers == nil {
		s.upgradeTriggers = map[types.NamespacedName]observe.UpgradeTrigger{}
	}

	seen := make(map[types.NamespacedName]bool, len(crs))
	due := make([]v1alpha1.PgBouncerAurora, 0)
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		seen[key] = true
		expression := strings.TrimSpace(cr.Spec.Agent.UpgradeWindow)
		if cr.Spec.Agent.UpgradePolicy == v1alpha1.AgentUpgradeNone || expression == "" {
			delete(s.upgradeSchedules, key)
			continue
		}

		entry, exists := s.upgradeSchedules[key]
		if !exists || entry.expression != expression {
			schedule, err := cron.ParseStandard(expression)
			if err != nil {
				// Admission accepts a string; runtime parsing failure must never
				// turn into an implicit rollout. Cache the failure until spec
				// changes instead of doing work every tick.
				s.upgradeSchedules[key] = upgradeSchedule{expression: expression}
				logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
					Summary: "upgrade schedule invalid",
					Detail:  "The upgradeWindow expression did not parse; no cron authorization will fire until the spec changes.",
					Attrs:   []any{"window", expression},
					Err:     err,
				}})
				continue
			}
			nextFire := schedule.Next(now)
			s.upgradeSchedules[key] = upgradeSchedule{
				expression: expression,
				schedule:   schedule,
				next:       nextFire,
			}
			logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
				Summary: "upgrade schedule registered",
				Detail:  "The upgradeWindow cron parsed; campaign authorizations fire on its occurrences.",
				Attrs:   []any{"window", expression, "nextFire", nextFire.Format(time.RFC3339)},
			}})
			continue
		}
		if entry.schedule == nil || now.Before(entry.next) {
			continue
		}
		due = append(due, *cr.DeepCopy())
		entry.next = entry.schedule.Next(now)
		s.upgradeSchedules[key] = entry
	}
	for key := range s.upgradeSchedules {
		if !seen[key] {
			delete(s.upgradeSchedules, key)
			delete(s.upgradeTriggers, key)
		}
	}
	s.mu.Unlock()
	if len(due) == 0 {
		return
	}

	manager := s.observeManagerSelf(ctx)
	if !manager.CanAuthorizeUpgrade() {
		// The occurrence is deliberately not replayed later from an ordinary
		// reconcile. The next cron occurrence gets a fresh authorization.
		return
	}
	events := s.channel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lifecycle != upgradeLifecycleRunning {
		return
	}
	if s.lastEnqueue == nil {
		s.lastEnqueue = map[types.NamespacedName]time.Time{}
	}
	for i := range due {
		cr := &due[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if _, exists := s.upgradeTriggers[key]; exists {
			continue
		}
		s.putUpgradeTriggerLocked(key, observe.UpgradeTrigger{
			Kind:    observe.UpgradeTriggerCron,
			Manager: manager,
		})
		logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
			Summary: "upgrade cron authorized",
			Detail:  "An upgradeWindow occurrence elapsed; one campaign authorization was recorded for the next reconcile.",
			Attrs:   []any{"window", strings.TrimSpace(cr.Spec.Agent.UpgradeWindow)},
		}})
		// A cron occurrence is an explicit campaign authority, so it must
		// wake reconcile now rather than waiting for the unrelated discovery
		// due window. Record the enqueue to suppress the same tick's normal
		// due event; a full channel leaves the trigger pending for that path.
		select {
		case events <- event.GenericEvent{Object: cr}:
			s.lastEnqueue[key] = now
		default:
		}
	}
}

// TakeUpgradeTrigger transfers a one-shot authorization into the Snapshot.
// Consuming before control is deliberately fail-closed: a failed reconcile can
// defer an upgrade until the next explicit cron occurrence, but can never make
// an ordinary reconcile start one later.
func (s *Scheduler) TakeUpgradeTrigger(key types.NamespacedName) observe.UpgradeTrigger {
	s.mu.Lock()
	defer s.mu.Unlock()
	trigger := s.upgradeTriggers[key]
	delete(s.upgradeTriggers, key)
	return trigger
}

// TakeObservationTrigger transfers the one-shot discovery/monitor cadence
// facts to observe. Consuming them before observe is safe: a failed pass
// cannot turn a later watch into an unbounded probe loop, and the next due
// tick will offer them again.
func (s *Scheduler) TakeObservationTrigger(key types.NamespacedName) observe.ObservationTrigger {
	s.mu.Lock()
	defer s.mu.Unlock()
	trigger := s.observationTriggers[key]
	delete(s.observationTriggers, key)
	return trigger
}

// ArmMonitor records control's generic request for a direct monitor on the
// next RequeueAfter pass. Runtime never names a scenario here; control has
// already collapsed all scenario pace requests into one data-only request.
func (s *Scheduler) ArmMonitor(key types.NamespacedName, targets map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.observationTriggers == nil {
		s.observationTriggers = map[types.NamespacedName]observe.ObservationTrigger{}
	}
	trigger := s.observationTriggers[key]
	trigger.MonitorDue = true
	if len(targets) > 0 {
		if trigger.MonitorTargets == nil {
			trigger.MonitorTargets = make(map[string]string, len(targets))
		}
		for name, endpoint := range targets {
			if name != "" && endpoint != "" {
				trigger.MonitorTargets[name] = endpoint
			}
		}
	}
	s.observationTriggers[key] = trigger
}

func (s *Scheduler) putUpgradeTriggerLocked(key types.NamespacedName, trigger observe.UpgradeTrigger) {
	if _, exists := s.upgradeTriggers[key]; !exists {
		s.upgradeTriggers[key] = trigger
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

// enqueueDue offers a reconcile when either independent steady cadence is
// due. The trigger preserves which lane is due: a monitor fast pass does not
// spend a second SQL discovery, and a discovery-only pass does not spend a
// direct host probe. The workqueue dedups against watch-driven and
// RequeueAfter enqueues.
func (s *Scheduler) enqueueDue(crs []v1alpha1.PgBouncerAurora, now time.Time) {
	discoveryDue := s.DiscoveryInterval
	if discoveryDue <= 0 {
		discoveryDue = 3 * time.Second
	}
	monitorDue := s.MonitorInterval
	if monitorDue <= 0 {
		monitorDue = 10 * time.Second
	}
	events := s.channel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastEnqueue == nil {
		s.lastEnqueue = map[types.NamespacedName]time.Time{}
	}
	if s.lastDiscovery == nil {
		s.lastDiscovery = map[types.NamespacedName]time.Time{}
	}
	if s.lastMonitor == nil {
		s.lastMonitor = map[types.NamespacedName]time.Time{}
	}
	if s.observationTriggers == nil {
		s.observationTriggers = map[types.NamespacedName]observe.ObservationTrigger{}
	}
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		discoveryReady := dueAt(s.lastDiscovery[key], now, discoveryDue)
		monitorReady := dueAt(s.lastMonitor[key], now, monitorDue) || monitorNeedsObservation(cr)
		if !discoveryReady && !monitorReady {
			continue
		}
		select {
		case events <- event.GenericEvent{Object: cr}:
			s.lastEnqueue[key] = now
			trigger := s.observationTriggers[key]
			if discoveryReady {
				s.lastDiscovery[key] = now
				trigger.DiscoveryDue = true
			}
			if monitorReady {
				trigger.MonitorDue = true
				s.lastMonitor[key] = now
			}
			s.observationTriggers[key] = trigger
		default:
			// Full buffer: skip — the next tick re-offers.
		}
	}
}

func dueAt(last, now time.Time, interval time.Duration) bool {
	return last.IsZero() || now.Sub(last) >= interval
}

// monitorNeedsObservation makes a newly discovered durable member probe on
// the next base tick instead of waiting for the full normal monitor interval.
// It reads only observation cache completeness, never a scenario phase or
// routing decision.
func monitorNeedsObservation(cr *v1alpha1.PgBouncerAurora) bool {
	names := append([]string(nil), cr.Status.Topology.Readers...)
	if cr.Status.Topology.Writer != "" {
		names = append(names, cr.Status.Topology.Writer)
	}
	if len(names) == 0 {
		return false
	}
	for _, name := range names {
		health, ok := cr.Status.Topology.Health[name]
		if !ok || health.LastObservedAt == nil {
			return true
		}
	}
	return false
}

// refreshRDS offers each CR one ticketed RDS observation and folds a live
// Success into the durable status.rds cache. The tickets — shared with
// the reconcile's urgent inline path — keep the real call cadence, so
// most offers return Busy/Skipped without touching the API. Each live call
// logs exactly one line through the shared event shape (plan 7-12).
func (s *Scheduler) refreshRDS(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) {
	if s.RDS == nil {
		return
	}
	for i := range crs {
		cr := &crs[i]
		obs := s.RDS.Observe(ctx, cr)
		next := observe.CacheFromObservation(cr.Status.RDS, obs, now)
		logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name, "worker", "rds"),
			observe.RDSCallEvents(cr.Status.RDS, obs, next))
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
