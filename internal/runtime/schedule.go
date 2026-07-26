// Time and trigger delivery only: the central fixed-rate observation tick.
// The scheduler decides nothing — it hands reconcile events and periodic RDS
// work to dedicated consumers; every judgment stays in control.
package runtime

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Scheduler owns the operator's clock-driven observation loop:
//
//   - the observation tick: a fixed --base-interval ticker that enqueues
//     a reconcile for every owned CR whose discovery or monitor due elapsed.
//     Unlike RequeueAfter it never drifts with a slow pass and never stops
//     under error backoff — the tick fires on schedule no matter what the
//     last pass did. RequeueAfter stays the generic fast-window assist.
//
// The in-memory lastEnqueue map is pacing bookkeeping only — never an
// observation or a decision input; a restart simply enqueues everything
// once immediately.
type Scheduler struct {
	Client      client.Client
	ManagerSelf observe.ManagerSelfReader
	// Claims, when set, is the same runtime ownership permit the pump uses.
	// RDS cadence belongs to the separate leader-only RDSWorker.
	Claims *OperatorClaims
	Now    func() time.Time
	// BaseInterval is the fixed tick (--base-interval, default 1s);
	// DiscoveryInterval and MonitorInterval are independent per-CR due
	// cadences for SQL discovery and direct health probes.
	BaseInterval      time.Duration
	DiscoveryInterval time.Duration
	MonitorInterval   time.Duration
	// WatchNames mirrors the reconciler scope (--watch-names): the tick never
	// enqueues a CR outside the set.
	WatchNames []string

	events chan event.GenericEvent

	mu                  sync.Mutex
	lastEnqueue         map[types.NamespacedName]time.Time
	lastDiscovery       map[types.NamespacedName]time.Time
	lastMonitor         map[types.NamespacedName]time.Time
	observationTriggers map[types.NamespacedName]observe.ObservationTrigger
	observationSchedule map[types.NamespacedName]observe.ObservationRequest
	// lifecycle is process-local by design. Initializing waits for the current
	// leader manager Pod to be Ready on the newest Deployment revision before
	// authorizing permitted CRs exactly once; Running never turns a Kubernetes
	// watch or topology event into an image-upgrade trigger.
	lifecycle        upgradeLifecycle
	upgradeTriggers  map[types.NamespacedName]observe.UpgradeTrigger
	upgradeSchedules map[types.NamespacedName]upgradeSchedule
	// trackedUIDs lets cleanup distinguish a deleted CR from a same-name
	// replacement. Every other map above is process-local pacing only and
	// must not leak either object's state into the replacement.
	trackedUIDs map[types.NamespacedName]types.UID
}

// Source is the watch source the controller consumes tick enqueues from;
// registered by SetupWithManager next to the For/Owns watches.
func (s *Scheduler) Source() source.Source {
	return source.Channel(s.channel(), &handler.EnqueueRequestForObject{})
}

// NeedLeaderElection keeps the process-local cadence and one-shot upgrade
// authorization on the same elected manager that owns reconciliation writes.
func (*Scheduler) NeedLeaderElection() bool {
	return true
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

// Start runs the clock loop until the context ends. Registered via mgr.Add,
// so it runs on the leader only (a non-leader must not enqueue work).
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

// tick is the one clock-owned pass. It establishes process lifecycle, offers
// scheduled upgrade authorization, and enqueues ordinary observation work.
// RDS cadence is owned by the separate leader-only RDSWorker.
func (s *Scheduler) tick(ctx context.Context) {
	ctx = log.IntoContext(ctx, log.Log.WithName("runtime.schedule"))
	now := s.now()
	crs, err := s.list(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "schedule: list CRs")
		return
	}
	// Clear process-local pacing state before filtering foreign CRs: a CR that
	// is merely held elsewhere is still present and keeps its schedule state;
	// only deletion or a replacement UID resets it.
	s.forgetUnseen(crs)
	initialCRs := len(crs)
	// Runtime ownership gate: renew/acquire claims on their own cadence, then
	// run every scheduled worker only for CRs this operator holds. A foreign
	// or unclaimable CR gets no enqueue, no RDS spend, and no status write.
	claimsComplete := true
	if s.Claims != nil {
		crs, claimsComplete = s.Claims.FilterHeld(ctx, crs, now)
	}
	s.initializeUpgradeLifecycle(ctx, crs, initialCRs, claimsComplete, now)
	s.enqueueCronUpgradeTriggers(ctx, crs, now)
	s.enqueueDue(crs, now)
}

func (s *Scheduler) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// TakeObservationTrigger transfers the one-shot discovery/monitor cadence
// facts to observe. Consuming them before observe is safe: a failed pass
// cannot turn a later watch into an unbounded probe loop, and the next due
// tick will offer them again.
func (s *Scheduler) TakeObservationTrigger(key types.NamespacedName, now time.Time) observe.ObservationTrigger {
	s.mu.Lock()
	defer s.mu.Unlock()
	trigger := s.observationTriggers[key]
	delete(s.observationTriggers, key)

	request := s.observationSchedule[key]
	if laneDue(request.Discovery, now) {
		trigger.DiscoveryDue = true
		request.Discovery = observe.ObservationLaneRequest{}
	}
	if laneDue(request.TargetDiscovery, now) {
		trigger.TargetDiscoveryDue = true
		request.TargetDiscovery = observe.ObservationLaneRequest{}
	}
	if laneDue(request.RDSImmediate.ObservationLaneRequest, now) {
		trigger.RDSImmediate = request.RDSImmediate.Scope
		trigger.RDSImmediateReason = request.RDSImmediate.Reason
		trigger.RDSImmediateTarget = request.RDSImmediate.Target
		request.RDSImmediate = observe.RDSImmediateLaneRequest{}
	}
	if laneDue(request.Monitor.ObservationLaneRequest, now) {
		mergeMonitorTrigger(&trigger, request.Monitor.Scope, request.Monitor.Targets, request.Monitor.FirstTarget)
		request.Monitor = observe.MonitorLaneRequest{}
	}
	if request.Any() {
		s.observationSchedule[key] = request
	} else {
		delete(s.observationSchedule, key)
	}
	return trigger
}

// ArmObservation records control's generic request for the next pass. Runtime
// never names a scenario here; control has already collapsed scenario cadence
// into discovery, monitor, scope, and target facts.
func (s *Scheduler) ArmObservation(key types.NamespacedName, request observe.ObservationRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.observationSchedule == nil {
		s.observationSchedule = map[types.NamespacedName]observe.ObservationRequest{}
	}
	scheduled := s.observationSchedule[key]
	scheduled.Discovery = earlierLane(scheduled.Discovery, request.Discovery)
	scheduled.TargetDiscovery = earlierLane(scheduled.TargetDiscovery, request.TargetDiscovery)
	scheduled.RDSImmediate = scheduled.RDSImmediate.Merge(request.RDSImmediate)
	if !request.Monitor.NotBefore.IsZero() {
		if scheduled.Monitor.NotBefore.IsZero() {
			scheduled.Monitor.Scope = request.Monitor.Scope
		} else if scheduled.Monitor.Scope != observe.MonitorScopeTargetsOnly || request.Monitor.Scope != observe.MonitorScopeTargetsOnly {
			scheduled.Monitor.Scope = observe.MonitorScopeFull
		}
		scheduled.Monitor.ObservationLaneRequest = earlierLane(
			scheduled.Monitor.ObservationLaneRequest,
			request.Monitor.ObservationLaneRequest,
		)
	}
	if len(request.Monitor.Targets) > 0 {
		if scheduled.Monitor.Targets == nil {
			scheduled.Monitor.Targets = make(map[string]string, len(request.Monitor.Targets))
		}
		for name, endpoint := range request.Monitor.Targets {
			if name != "" && endpoint != "" {
				scheduled.Monitor.Targets[name] = endpoint
			}
		}
	}
	if scheduled.Monitor.FirstTarget == "" {
		scheduled.Monitor.FirstTarget = request.Monitor.FirstTarget
	}
	s.observationSchedule[key] = scheduled
}

func laneDue(lane observe.ObservationLaneRequest, now time.Time) bool {
	return !lane.NotBefore.IsZero() && !lane.NotBefore.After(now)
}

func earlierLane(current, candidate observe.ObservationLaneRequest) observe.ObservationLaneRequest {
	if current.NotBefore.IsZero() || (!candidate.NotBefore.IsZero() && candidate.NotBefore.Before(current.NotBefore)) {
		return candidate
	}
	return current
}

func mergeMonitorTrigger(trigger *observe.ObservationTrigger, scope observe.MonitorScope, targets map[string]string, firstTarget string) {
	if !trigger.MonitorDue {
		trigger.MonitorScope = scope
	} else if trigger.MonitorScope != observe.MonitorScopeTargetsOnly || scope != observe.MonitorScopeTargetsOnly {
		trigger.MonitorScope = observe.MonitorScopeFull
	}
	trigger.MonitorDue = true
	if trigger.MonitorFirstTarget == "" {
		trigger.MonitorFirstTarget = firstTarget
	}
	if len(targets) == 0 {
		return
	}
	if trigger.MonitorTargets == nil {
		trigger.MonitorTargets = make(map[string]string, len(targets))
	}
	for name, endpoint := range targets {
		if name != "" && endpoint != "" {
			trigger.MonitorTargets[name] = endpoint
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

// forgetUnseen drops process-local scheduler state only when a scoped CR
// disappears or is recreated with a different UID. It deliberately runs
// before claim filtering: a foreign-but-existing CR is not deleted state.
func (s *Scheduler) forgetUnseen(crs []v1alpha1.PgBouncerAurora) {
	seen := make(map[types.NamespacedName]types.UID, len(crs))
	for i := range crs {
		cr := &crs[i]
		seen[types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}] = cr.UID
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.trackedUIDs == nil {
		s.trackedUIDs = map[types.NamespacedName]types.UID{}
	}
	forget := func(key types.NamespacedName) {
		delete(s.lastEnqueue, key)
		delete(s.lastDiscovery, key)
		delete(s.lastMonitor, key)
		delete(s.observationTriggers, key)
		delete(s.observationSchedule, key)
		delete(s.upgradeTriggers, key)
		delete(s.upgradeSchedules, key)
	}
	for key, uid := range s.trackedUIDs {
		if currentUID, exists := seen[key]; !exists || currentUID != uid {
			forget(key)
			delete(s.trackedUIDs, key)
		}
	}
	for key, uid := range seen {
		s.trackedUIDs[key] = uid
	}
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
		scheduledReady := observationRequestDue(s.observationSchedule[key], now)
		if !discoveryReady && !monitorReady && !scheduledReady {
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
				trigger.MonitorScope = observe.MonitorScopeFull
				s.lastMonitor[key] = now
			}
			s.observationTriggers[key] = trigger
		default:
			// Full buffer: skip — the next tick re-offers.
		}
	}
}

func observationRequestDue(request observe.ObservationRequest, now time.Time) bool {
	return laneDue(request.Discovery, now) ||
		laneDue(request.TargetDiscovery, now) ||
		laneDue(request.Monitor.ObservationLaneRequest, now) ||
		laneDue(request.RDSImmediate.ObservationLaneRequest, now)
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
