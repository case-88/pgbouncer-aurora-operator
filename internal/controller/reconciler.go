package controller

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

type Discovery interface {
	Discover(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (domain.DiscoveryResult, error)
}

type Monitor interface {
	Check(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) (map[string]domain.HealthStatus, error)
}

type PgBouncerAuroraReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Discovery Discovery
	Monitor   Monitor
	Recorder  events.EventRecorder

	MaxConcurrentReconciles int
	WatchName               string
	ReconcileMinInterval    time.Duration
	ScheduleEvents          <-chan event.GenericEvent
	RDSMetadataRequests     chan<- RDSMetadataRefreshRequest
	Ownership               *OwnershipManager

	lastReconcileMu        sync.Mutex
	lastReconcileStarted   map[types.NamespacedName]time.Time
	ignoredOverrideMu      sync.Mutex
	ignoredOverrideKeySets map[types.NamespacedName]string
}

const (
	defaultDiscoveryInterval = 3 * time.Second
	defaultMonitorInterval   = 10 * time.Second
	defaultFailoverWindow    = 30 * time.Second
	failoverRefreshInterval  = 100 * time.Millisecond
	minCheckInterval         = time.Second
	defaultMaxReconciles     = 64
	missingDebounceCount     = int32(3)
	missingDebounceDuration  = 10 * time.Second
)

func (r *PgBouncerAuroraReconciler) refreshResourceFromAPI(ctx context.Context, key types.NamespacedName, resource *v1alpha1.PgBouncerAurora) error {
	if r.APIReader == nil {
		return nil
	}
	fresh := &v1alpha1.PgBouncerAurora{}
	if err := r.getFreshResource(ctx, key, fresh); err != nil {
		return err
	}
	*resource = *fresh.DeepCopy()
	return nil
}

func (r *PgBouncerAuroraReconciler) getFreshResource(ctx context.Context, key types.NamespacedName, resource *v1alpha1.PgBouncerAurora) error {
	if r.APIReader != nil {
		return r.APIReader.Get(ctx, key, resource)
	}
	return r.Get(ctx, key, resource)
}

// Reconcile drives one convergence pass for a single PgBouncerAurora CR. The
// pipeline is intentionally ordered: discover Aurora topology -> evaluate
// backend health -> compute missing instances -> plan the desired routing ->
// apply it -> project the outcome into status. Everything is recomputed from
// scratch every tick so the loop is idempotent and self-heals after operator
// crashes, leader switches, or partial API failures (there is no atomic Service
// membership transaction to rely on). Discovery is the topology truth; monitor
// health and CR status are observations layered on top, never the source of
// truth.
func (r *PgBouncerAuroraReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// This operator is single-CR scoped; ignore events for any other name so
	// multiple operators can each own a distinct CR without fighting.
	if !r.matchesWatchName(req.Name) {
		return ctrl.Result{}, nil
	}
	started := time.Now()
	log := ctrl.Log.WithName("reconciler").WithValues("namespace", req.Namespace, "cr", req.Name)
	ctx = ctrl.LoggerInto(ctx, log)
	resource := &v1alpha1.PgBouncerAurora{}
	if err := r.Get(ctx, req.NamespacedName, resource); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetReconcileThrottle(req.NamespacedName)
			r.forgetIgnoredInstanceOverridePgBouncerKeys(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	// Coalesce bursts of events (pod churn, rapid status writes) into at most one
	// pass per min-interval; requeue the remainder so nothing is dropped.
	if remaining := r.reconcileThrottleRemaining(req.NamespacedName, started); remaining > 0 {
		log.V(1).Info("reconcile throttled", "remaining", remaining.String(), "reconcileMinInterval", r.reconcileMinInterval().String())
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	// The cached client can lag our own status writes; re-read from the API
	// server so throttle/claim/apply decisions run against the freshest spec and
	// status rather than a stale informer snapshot.
	if err := r.refreshResourceFromAPI(ctx, req.NamespacedName, resource); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetReconcileThrottle(req.NamespacedName)
			r.forgetIgnoredInstanceOverridePgBouncerKeys(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	now := metav1.Now()
	// Ownership gate: if another operator holds the claim we back off silently.
	// Only the claim owner is allowed to mutate this CR's workloads/services.
	claimed, err := r.claimOrSkip(ctx, resource, now, log)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !claimed {
		return ctrl.Result{}, nil
	}
	r.reportIgnoredInstanceOverridePgBouncerKeys(req.NamespacedName, resource, log)
	log.V(1).Info("reconcile started", "generation", resource.Generation, "observedGeneration", resource.Status.ObservedGeneration)
	if r.Discovery == nil {
		return ctrl.Result{}, fmt.Errorf("discovery is required")
	}

	discoveryRan := false
	discoveryFailed := false
	discovery := cachedDiscovery(resource)
	discovery, discoveryRan, discoveryFailed, err = r.discoveryFor(ctx, resource, now)
	if err != nil {
		log.Error(err, "discovery errored")
		return ctrl.Result{}, err
	}
	log.V(1).Info("discovery evaluated",
		"ran", discoveryRan,
		"trusted", discovery.Trusted,
		"failed", discoveryFailed,
		"reason", truncateLogValue(discovery.Reason),
		"instances", len(discovery.Instances),
		"writer", countDiscoveredRole(discovery.Instances, domain.RoleWriter),
		"reader", countDiscoveredRole(discovery.Instances, domain.RoleReader),
	)
	// Log a discovery failure only on the transition into untrusted, not on every
	// tick we stay untrusted, so a persistent outage does not spam Error lines.
	if discoveryFailed || (!discovery.Trusted && !conditionStatusIs(resource.Status.Conditions, "DiscoveryTrusted", metav1.ConditionFalse)) {
		logDiscoveryFailure(log, resource, discovery, discoveryFailed)
	}
	// Only a fresh, trusted run that actually changed topology triggers the
	// event log and an early RDS-metadata refresh (the Reader Add / Failover /
	// Blue-Green cases where fresh AZ/DBI/ARN is worth fetching sooner).
	if discoveryRan && discovery.Trusted && topologyChanged(discovery.Instances, resource.Status.LastKnownTopology.Instances) {
		diff := topologyDiffForLog(discovery.Instances, resource.Status.LastKnownTopology.Instances)
		writer := countDiscoveredRole(discovery.Instances, domain.RoleWriter)
		reader := countDiscoveredRole(discovery.Instances, domain.RoleReader)
		log.Info(topologyChangeMessage(diff, writer, reader),
			"instances", len(discovery.Instances),
			"writer", writer,
			"reader", reader,
		)
		requestRDSMetadataRefresh(r.RDSMetadataRequests, resource, discovery, resource.Status.LastKnownTopology.Instances, log)
	}
	health := healthFromStatus(resource.Status.Instances)
	monitorRan := false
	cachedHealth := true
	monitorErr := ""
	// In schedule-driven mode a separate monitor job owns health probing and
	// records it into status; the reconciler just consumes cached health here.
	// Only in the non-scheduled mode does the reconcile run probes inline.
	if r.ScheduleEvents == nil {
		health, monitorRan, cachedHealth, monitorErr, err = r.healthFor(ctx, resource, discovery, discoveryRan, now)
		if err != nil {
			log.Error(err, "monitor errored")
			return ctrl.Result{}, err
		}
	}
	rawHealthy := countHealthy(health)
	rawUnhealthy := countUnhealthy(health)
	log.V(1).Info("monitor evaluated",
		"ran", monitorRan,
		"cached", cachedHealth,
		"reason", truncateLogValue(monitorErr),
		"probedHealthy", rawHealthy,
		"probedUnhealthy", rawUnhealthy,
		"instances", len(health),
	)
	if monitorErr != "" {
		// Falls back to cached health and self-heals next tick; a trace, not an Error.
		log.V(1).Info("monitor probe failed; using cached health",
			"probedHealthy", rawHealthy,
			"probedUnhealthy", rawUnhealthy,
			"instances", len(health),
			"reason", truncateLogValue(monitorErr),
		)
	} else if rawUnhealthy > 0 && !monitorRan {
		log.V(1).Info("cached monitor status has unhealthy backends",
			"ran", monitorRan,
			"cached", cachedHealth,
			"probedHealthy", rawHealthy,
			"probedUnhealthy", rawUnhealthy,
			"instances", len(health),
		)
	}
	// Missing-instance debounce state only advances on a fresh trusted discovery;
	// a cached tick carries the last computed set forward unchanged.
	missingInstances := cloneMissingInstances(resource.Status.MissingInstances)
	if discoveryRan {
		missingInstances = missingInstancesFor(resource, discovery, discoveryRan, now)
	}

	// Work on a copy: the failover window is recomputed and re-planned against it
	// without mutating the object we re-read, so status is projected once at the end.
	effectiveResource := resource.DeepCopy()
	// Seed the window from discovery/missing state before planning. A plan-less
	// pass here catches windows we can open from a bare writer change; the plan
	// itself may reveal more (fast-path new writer), handled by the recompute below.
	effectiveResource.Status.FailoverWindow = effectiveFailoverWindowStatus(effectiveResource.Status.FailoverWindow, effectiveResource, discovery, planner.Output{}, missingInstances, now)
	plan := planner.Plan(planner.Input{
		Resource:         effectiveResource,
		DiscoveryTrusted: discovery.Trusted,
		Discovered:       discovery.Instances,
		Health:           health,
		CachedHealth:     cachedHealth,
		MissingInstances: missingInstances,
		RDSMetadataFresh: discovery.RDSMetadataFresh,
		RDSMetadata:      discovery.RDSMetadata,
		Now:              now,
	})
	// Promote a confirmed new writer into the plan immediately instead of waiting
	// for the planner's normal health gating, so writer traffic follows a failover
	// within the same tick once the new writer's pod is Ready.
	if err := r.applyWriterFailoverFastPath(ctx, effectiveResource, discovery, &plan); err != nil {
		return ctrl.Result{}, err
	}
	// The plan (incl. the fast-path writer) can reveal a failover the seed pass
	// missed. If recomputing the window changes it, re-plan once against the
	// updated window so old/new-writer protection is reflected in this same apply.
	finalWindow := effectiveFailoverWindowStatus(effectiveResource.Status.FailoverWindow, effectiveResource, discovery, plan, missingInstances, now)
	if hashObject(finalWindow) != hashObject(effectiveResource.Status.FailoverWindow) {
		effectiveResource.Status.FailoverWindow = finalWindow
		plan = planner.Plan(planner.Input{
			Resource:         effectiveResource,
			DiscoveryTrusted: discovery.Trusted,
			Discovered:       discovery.Instances,
			Health:           health,
			CachedHealth:     cachedHealth,
			MissingInstances: missingInstances,
			RDSMetadataFresh: discovery.RDSMetadataFresh,
			RDSMetadata:      discovery.RDSMetadata,
			Now:              now,
		})
		if err := r.applyWriterFailoverFastPath(ctx, effectiveResource, discovery, &plan); err != nil {
			return ctrl.Result{}, err
		}
	}
	resource = effectiveResource
	if monitorRan && monitorErr == "" {
		logMonitorHealthEvents(log, rawHealthy, rawUnhealthy, plan.Instances, healthDiffForLog(resource.Status.Instances, plan.Instances))
	}

	shouldApply, applyReason, err := r.shouldApplyPlan(ctx, resource, plan, missingInstances, discoveryRan, monitorRan, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	eventReport := topologyEventReport(resource, plan)
	// "plan evaluated" is a function-completion trace; the operator-facing story
	// is carried by the topology event and "apply completed" lines below.
	log.V(1).Info("plan evaluated",
		"apply", shouldApply,
		"cause", applyReason,
		"frozen", plan.Frozen,
		"planInstances", len(plan.Instances),
		"writer", len(plan.Membership.Writer),
		"reader", len(plan.Membership.Reader),
		"missingInstances", len(missingInstances),
	)
	if plan.Frozen && !conditionStatusIs(resource.Status.Conditions, "Frozen", metav1.ConditionTrue) {
		// Not an error: a deliberate safety hold that keeps the last known-good
		// routing until discovery/health is trustworthy again.
		log.Info("traffic held: keeping last known routing ("+planReasonsMessage(plan)+")",
			"writer", len(plan.Membership.Writer),
			"reader", len(plan.Membership.Reader),
		)
	}
	if shouldApply {
		// Re-verify ownership right before mutating: the claim may have moved to
		// another operator since the pass began, and only the owner may write.
		if err := r.ensureClaimOwner(ctx, resource, metav1.Now(), log); err != nil {
			if IsNotClaimOwner(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, err
		}
		// Breadcrumb before the mutating apply so a mid-apply failure still shows
		// what was being attempted. V(1) keeps it out of normal production output;
		// the "apply completed" / event line below is the one logged on success.
		if eventReport.Event != "" {
			log.V(1).Info("applying " + topologyEventMessage(eventReport))
		}
		applyStarted := time.Now()
		applyMissingInstances := cloneMissingInstances(missingInstances)
		// When entering reader fallback, switch the Reader Service selector to
		// member-any before changing Pod membership labels. Otherwise the normal
		// member-reader selector can briefly match nothing between the live label
		// patch and the later Service apply.
		if shouldApplyRoleServicesBeforeWorkloads(plan) {
			if err := r.applyReaderRoleService(ctx, resource, plan); err != nil {
				log.Error(err, "apply reader role service failed")
				return ctrl.Result{}, err
			}
		}
		// Patch live Pod labels first so Service membership converges immediately,
		// then reconcile the Deployment templates. The live patch is the fast,
		// rollout-free path; the template apply below is what makes the change
		// durable across pod restarts.
		if err := r.patchPodMembership(ctx, resource, plan, applyMissingInstances, now); err != nil {
			log.Error(err, "patch pod membership failed")
			return ctrl.Result{}, err
		}
		if err := r.applyDesiredWorkloads(ctx, resource, plan); err != nil {
			log.Error(err, "apply desired failed")
			return ctrl.Result{}, err
		}
		if err := r.patchMissingPreviousWriterTemplates(ctx, resource, plan, applyMissingInstances, now); err != nil {
			log.Error(err, "patch missing previous writer templates failed")
			return ctrl.Result{}, err
		}
		if err := r.detachRetainedInstanceTemplates(ctx, resource, plan, applyMissingInstances, now); err != nil {
			log.Error(err, "detach retained instance templates failed")
			return ctrl.Result{}, err
		}
		var err error
		missingInstances, err = r.cleanupRemovedInstanceResources(ctx, resource, discovery, plan, discoveryRan, missingInstances, now)
		if err != nil {
			log.Error(err, "cleanup removed instance resources failed")
			return ctrl.Result{}, err
		}
		if err := r.ensureClaimOwnerMidApply(ctx, resource, applyStarted, log); err != nil {
			if IsNotClaimOwner(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, err
		}
		if err := r.applyRoleServices(ctx, resource, plan); err != nil {
			log.Error(err, "apply role services failed")
			return ctrl.Result{}, err
		}
		// One apply line. cause is the raw apply reason from shouldApplyPlan.
		// The message states the operator-facing event; fields include the
		// target membership so routine label/template syncs are still readable.
		applyFields := []any{"duration", time.Since(applyStarted).String()}
		applyFields = append(applyFields, membershipTransitionFields(
			resource.Status.LastAppliedMembership.Writer, plan.Membership.Writer,
			resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader)...)
		applyFields = append(applyFields, applyTargetFields(plan)...)
		applyFields = append(applyFields, trafficDetachFields(resource, plan, applyMissingInstances, now)...)
		if eventReport.Event != "" {
			applyFields = append(applyFields, "cause", applyReason)
			log.Info(topologyEventMessageForPlan(eventReport, plan, applyMissingInstances), applyFields...)
		} else {
			log.Info(applyLogMessageForPlan(resource, plan, applyReason), applyFields...)
		}
	}
	if err := r.ensureClaimOwner(ctx, resource, metav1.Now(), log); err != nil {
		if IsNotClaimOwner(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if err := r.updateStatus(ctx, resource, discovery, plan, missingInstances, discoveryRan, discoveryFailed, monitorRan, monitorErr, now); err != nil {
		log.Error(err, "status update failed")
		return ctrl.Result{}, err
	}
	result := ctrl.Result{}
	if r.ScheduleEvents == nil {
		result = ctrl.Result{RequeueAfter: requeueAfter(resource)}
	} else {
		// Safety net for schedule-driven mode: ScheduleEvents sends are
		// dropped when the channel is full (buffer 1024), and a dropped
		// trigger would otherwise only recover on the next successful send.
		// A slow periodic requeue bounds that staleness even if the
		// scheduler stalls entirely.
		result = ctrl.Result{RequeueAfter: scheduledModeSafetyRequeue(resource)}
	}
	log.V(1).Info("reconcile completed", "requeueAfter", result.RequeueAfter.String(), "duration", time.Since(started).String())
	return result, nil
}

func (r *PgBouncerAuroraReconciler) claimOrSkip(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) (bool, error) {
	if r.Ownership == nil || !r.Ownership.Enabled() {
		return true, nil
	}
	claimed, err := r.Ownership.ClaimOrSkip(ctx, resource, now)
	if err != nil || claimed {
		return claimed, err
	}
	log.V(1).Info("reconcile skipped: resource claimed by another operator",
		"operatorID", r.Ownership.OperatorID,
		"claimTTL", NormalizeOperatorClaimDuration(r.Ownership.LeaseDuration).String(),
	)
	return false, nil
}

func (r *PgBouncerAuroraReconciler) ensureClaimOwner(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) error {
	if r.Ownership == nil || !r.Ownership.Enabled() {
		return nil
	}
	if err := r.Ownership.EnsureOwner(ctx, resource, now); err != nil {
		if IsNotClaimOwner(err) {
			log.V(1).Info("write skipped: resource claim moved to another operator",
				"operatorID", r.Ownership.OperatorID,
				"claimTTL", NormalizeOperatorClaimDuration(r.Ownership.LeaseDuration).String(),
			)
		}
		return err
	}
	return nil
}

// ensureClaimOwnerMidApply re-verifies claim ownership before pod membership
// writes, but only when the apply already consumed a meaningful share of the
// claim TTL. Fast applies (the common case) skip the extra lease read; slow
// applies are exactly the window where a stale-lease takeover by another
// operator could interleave conflicting writes.
func (r *PgBouncerAuroraReconciler) ensureClaimOwnerMidApply(ctx context.Context, resource *v1alpha1.PgBouncerAurora, applyStarted time.Time, log logr.Logger) error {
	if r.Ownership == nil || !r.Ownership.Enabled() {
		return nil
	}
	ttl := NormalizeOperatorClaimDuration(r.Ownership.LeaseDuration)
	if time.Since(applyStarted) < ttl/4 {
		return nil
	}
	return r.ensureClaimOwner(ctx, resource, metav1.Now(), log)
}

func (r *PgBouncerAuroraReconciler) reportIgnoredInstanceOverridePgBouncerKeys(key types.NamespacedName, resource *v1alpha1.PgBouncerAurora, log logr.Logger) {
	ignored := render.IgnoredInstanceOverridePgBouncerKeys(resource.Spec)
	if len(ignored) == 0 {
		r.forgetIgnoredInstanceOverridePgBouncerKeys(key)
		return
	}
	keys := strings.Join(ignored, ",")
	if !r.markIgnoredInstanceOverridePgBouncerKeysChanged(key, keys) {
		log.V(1).Info("ignored instance override PgBouncer options unchanged",
			"keys", keys,
			"reason", "operator-handled options are global-only")
		return
	}
	log.Info("ignored instance override PgBouncer options",
		"keys", keys,
		"reason", "operator-handled options are global-only")
	if r.Recorder != nil {
		r.Recorder.Eventf(resource, nil, corev1.EventTypeWarning, "IgnoredInstanceOverrideOptions", "IgnoreInstanceOverrideOptions",
			"ignored instance override PgBouncer options because they are operator-handled/global-only: %s", keys)
	}
}

func (r *PgBouncerAuroraReconciler) markIgnoredInstanceOverridePgBouncerKeysChanged(key types.NamespacedName, keys string) bool {
	r.ignoredOverrideMu.Lock()
	defer r.ignoredOverrideMu.Unlock()
	if r.ignoredOverrideKeySets == nil {
		r.ignoredOverrideKeySets = map[types.NamespacedName]string{}
	}
	if r.ignoredOverrideKeySets[key] == keys {
		return false
	}
	r.ignoredOverrideKeySets[key] = keys
	return true
}

func (r *PgBouncerAuroraReconciler) forgetIgnoredInstanceOverridePgBouncerKeys(key types.NamespacedName) {
	r.ignoredOverrideMu.Lock()
	defer r.ignoredOverrideMu.Unlock()
	delete(r.ignoredOverrideKeySets, key)
}

func (r *PgBouncerAuroraReconciler) SetupWithManager(mgr ctrl.Manager) error {
	builder := ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.PgBouncerAurora{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.requestsForManagedPod))
	if r.ScheduleEvents != nil {
		builder = builder.WatchesRawSource(source.Channel(r.ScheduleEvents, &handler.EnqueueRequestForObject{}))
	}
	return builder.
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: r.maxConcurrentReconciles()}).
		Complete(r)
}

func (r *PgBouncerAuroraReconciler) maxConcurrentReconciles() int {
	if r.MaxConcurrentReconciles > 0 {
		return r.MaxConcurrentReconciles
	}
	return defaultMaxReconciles
}

func (r *PgBouncerAuroraReconciler) reconcileMinInterval() time.Duration {
	if r.ReconcileMinInterval > 0 {
		return r.ReconcileMinInterval
	}
	return 0
}

func (r *PgBouncerAuroraReconciler) forgetReconcileThrottle(key types.NamespacedName) {
	r.lastReconcileMu.Lock()
	defer r.lastReconcileMu.Unlock()
	delete(r.lastReconcileStarted, key)
}

func (r *PgBouncerAuroraReconciler) reconcileThrottleRemaining(key types.NamespacedName, now time.Time) time.Duration {
	minInterval := r.reconcileMinInterval()
	if minInterval <= 0 {
		return 0
	}
	r.lastReconcileMu.Lock()
	defer r.lastReconcileMu.Unlock()
	if r.lastReconcileStarted == nil {
		r.lastReconcileStarted = map[types.NamespacedName]time.Time{}
	}
	last, ok := r.lastReconcileStarted[key]
	if ok {
		elapsed := now.Sub(last)
		if elapsed < minInterval {
			return minInterval - elapsed
		}
	}
	r.lastReconcileStarted[key] = now
	return 0
}

func (r *PgBouncerAuroraReconciler) requestsForManagedPod(ctx context.Context, object client.Object) []ctrl.Request {
	_ = ctx
	labels := object.GetLabels()
	if labels[render.LabelManagedBy] != render.ManagedByValue || labels[render.LabelCluster] == "" {
		return nil
	}
	clusterName := object.GetAnnotations()[render.AnnotationClusterName]
	if clusterName == "" {
		clusterName = labels[render.LabelCluster]
	}
	if !r.matchesWatchName(clusterName) {
		return nil
	}
	return []ctrl.Request{{
		NamespacedName: types.NamespacedName{
			Namespace: object.GetNamespace(),
			Name:      clusterName,
		},
	}}
}

func (r *PgBouncerAuroraReconciler) matchesWatchName(name string) bool {
	return matchesWatchNames(r.WatchName, name)
}

func requeueAfter(resource *v1alpha1.PgBouncerAurora) time.Duration {
	discoveryInterval := discoveryInterval(resource)
	monitorInterval := monitorInterval(resource)
	if monitorInterval < discoveryInterval {
		return monitorInterval
	}
	return discoveryInterval
}

// scheduledModeSafetyRequeue is deliberately slower than the scheduler tick
// cadence: the scheduler remains the primary trigger and this requeue only
// bounds staleness after dropped ScheduleEvents sends or a stalled scheduler.
func scheduledModeSafetyRequeue(resource *v1alpha1.PgBouncerAurora) time.Duration {
	interval := requeueAfter(resource) * 5
	const floor = 30 * time.Second
	if interval < floor {
		return floor
	}
	return interval
}
