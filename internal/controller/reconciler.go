package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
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
	failoverRefreshInterval  = time.Second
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

func (r *PgBouncerAuroraReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !r.matchesWatchName(req.Name) {
		return ctrl.Result{}, nil
	}
	started := time.Now()
	log := ctrl.Log.WithName("reconciler").WithValues("namespace", req.Namespace, "cr", req.Name)
	ctx = ctrl.LoggerInto(ctx, log)
	if remaining := r.reconcileThrottleRemaining(req.NamespacedName, started); remaining > 0 {
		log.V(1).Info("reconcile throttled", "remaining", remaining.String(), "reconcileMinInterval", r.reconcileMinInterval().String())
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	resource := &v1alpha1.PgBouncerAurora{}
	if err := r.Get(ctx, req.NamespacedName, resource); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetReconcileThrottle(req.NamespacedName)
			r.forgetIgnoredInstanceOverridePgBouncerKeys(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if err := r.refreshResourceFromAPI(ctx, req.NamespacedName, resource); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetReconcileThrottle(req.NamespacedName)
			r.forgetIgnoredInstanceOverridePgBouncerKeys(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	now := metav1.Now()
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
	if discoveryFailed || (!discovery.Trusted && !conditionStatusIs(resource.Status.Conditions, "DiscoveryTrusted", metav1.ConditionFalse)) {
		logDiscoveryFailure(log, resource, discovery, discoveryFailed)
	}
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
	missingInstances := cloneMissingInstances(resource.Status.MissingInstances)
	if discoveryRan {
		missingInstances = missingInstancesFor(resource, discovery, discoveryRan, now)
	}

	effectiveResource := resource.DeepCopy()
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
	if err := r.applyWriterFailoverFastPath(ctx, effectiveResource, discovery, &plan); err != nil {
		return ctrl.Result{}, err
	}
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
			log.Info(topologyEventMessage(eventReport), applyFields...)
		} else {
			log.Info(applyLogMessage(applyReason), applyFields...)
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

func (r *PgBouncerAuroraReconciler) applyWriterFailoverFastPath(ctx context.Context, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan *planner.Output) error {
	if resource == nil || plan == nil || plan.Frozen || !discovery.Trusted {
		return nil
	}
	newWriter := singleDiscoveredWriter(discovery.Instances)
	if newWriter == "" || sameStringSet(resource.Status.LastAppliedMembership.Writer, []string{newWriter}) || len(resource.Status.LastAppliedMembership.Writer) == 0 {
		return nil
	}
	if instanceDisabled(resource.Spec.PgBouncer, newWriter) {
		return nil
	}
	if sameStringSet(plan.Membership.Writer, []string{newWriter}) {
		return nil
	}
	readyCounts, err := r.readyPodCounts(ctx, resource)
	if err != nil {
		return err
	}
	if readyCounts[newWriter] == 0 {
		return nil
	}
	plan.Membership.Writer = []string{newWriter}
	for i := range plan.Instances {
		if plan.Instances[i].Name == newWriter && plan.Instances[i].ReadyReplicas < readyCounts[newWriter] {
			plan.Instances[i].ReadyReplicas = readyCounts[newWriter]
		}
	}
	plan.Reasons = append(plan.Reasons, "writer failover fast path")
	return nil
}

func singleDiscoveredWriter(instances []domain.InstanceObservation) string {
	writer := ""
	for _, instance := range instances {
		if instance.Role != domain.RoleWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = instance.Name
	}
	return writer
}

func sameStringSet(left []string, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	seen := stringSet(left)
	for _, value := range right {
		if !seen[value] {
			return false
		}
	}
	return true
}

// applyReason* are the causes shouldApplyPlan/cachedPlanNeedsApply return to
// explain why a reconcile applied (or skipped) desired state. They are logged
// verbatim as the apply "cause", so keep the string values readable and stable.
// Each comment states the condition that produces the cause.
const (
	// applyReasonFrozen: the plan is frozen because discovery/health is not
	// trustworthy; nothing is applied and the last known-good routing is kept.
	applyReasonFrozen = "frozen"
	// applyReasonGenerationOrNeverApplied: the CR spec generation changed since
	// the last apply, or the CR has never been applied yet.
	applyReasonGenerationOrNeverApplied = "spec-applied"
	// applyReasonDesiredStateChanged: a fresh discovery/monitor run produced a
	// desired state (membership/topology) that differs from what is applied.
	applyReasonDesiredStateChanged = "routing-changed"
	// applyReasonRemovedInstanceRetentionExpired: a removed instance's retention
	// window elapsed, so its retained resources are due for cleanup.
	applyReasonRemovedInstanceRetentionExpired = "retained-instance-cleanup"
	// applyReasonConfigMapUpdated: a managed ConfigMap no longer matches the
	// desired PgBouncer configuration render.
	applyReasonConfigMapUpdated = "config-updated"
	// applyReasonDeploymentTemplateUpdated: a managed PgBouncer Deployment's pod
	// template must change, usually because role/traffic labels changed.
	applyReasonDeploymentTemplateUpdated = "deployment-template-updated"
	// applyReasonRetainedInstanceDetached: a retained missing instance still has
	// role Service membership labels and must be detached from traffic.
	applyReasonRetainedInstanceDetached = "retained-instance-detached"
	// applyReasonStaleRoleServiceExists: a role Service exists that is no longer
	// expected and must be cleaned up.
	applyReasonStaleRoleServiceExists = "stale-service-cleanup"
	// applyReasonServiceUpdated: a managed Service spec must change.
	applyReasonServiceUpdated = "service-updated"
	// applyReasonPodLabelsUpdated: a live Pod's role/traffic labels must be
	// re-synced to match the current routing plan.
	applyReasonPodLabelsUpdated = "pod-labels-updated"
	// applyReasonNoChange: everything already matches desired state; nothing to apply.
	applyReasonNoChange = "no-change"
	// applyReasonMissingSuffix builds "<kind>-missing:<name>" (kind = configmap,
	// deployment, or service) when an expected managed resource is absent and
	// must be created.
	applyReasonMissingSuffix = "-missing:"
	// trafficDetachCauseMissingThreshold: a missing instance satisfied both
	// removeAfterMissingCount and removeAfterMissingSeconds, so retained
	// PgBouncer resources stay around but stop serving role Service traffic.
	trafficDetachCauseMissingThreshold = "missing-threshold-reached"
)

func (r *PgBouncerAuroraReconciler) shouldApplyPlan(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, discoveryRan bool, monitorRan bool, now metav1.Time) (bool, string, error) {
	if plan.Frozen {
		return false, applyReasonFrozen, nil
	}
	if resource.Generation != resource.Status.ObservedGeneration ||
		resource.Status.LastAppliedTime == nil {
		return true, applyReasonGenerationOrNeverApplied, nil
	}
	if discoveryRan || monitorRan {
		if planDesiredStateChanged(resource, plan) {
			return true, applyReasonDesiredStateChanged, nil
		}
	}
	if instanceLifecycleStateFor(resource, plan, missingInstances, now).DeletionDueAny() {
		return true, applyReasonRemovedInstanceRetentionExpired, nil
	}
	needsApply, reason, err := r.cachedPlanNeedsApply(ctx, resource, plan, missingInstances, now)
	if err != nil {
		return false, "", err
	}
	return needsApply, reason, nil
}

func countDiscoveredRole(instances []domain.InstanceObservation, role domain.Role) int {
	count := 0
	for _, instance := range instances {
		if instance.Role == role {
			count++
		}
	}
	return count
}

func countHealthy(health map[string]domain.HealthStatus) int {
	count := 0
	for _, status := range health {
		if status.Healthy {
			count++
		}
	}
	return count
}

func countUnhealthy(health map[string]domain.HealthStatus) int {
	count := 0
	for _, status := range health {
		if !status.Healthy {
			count++
		}
	}
	return count
}

func countPlanHealthy(instances []domain.InstancePlan) int {
	count := 0
	for _, instance := range instances {
		if instance.Healthy {
			count++
		}
	}
	return count
}

func countPlanUnhealthy(instances []domain.InstancePlan) int {
	count := 0
	for _, instance := range instances {
		if !instance.Healthy {
			count++
		}
	}
	return count
}

func truncateLogValue(value string) string {
	const max = 300
	if len(value) <= max {
		return value
	}
	return value[:max] + "..."
}

func planDesiredStateChanged(resource *v1alpha1.PgBouncerAurora, plan planner.Output) bool {
	return membershipChanged(resource.Status.LastAppliedMembership.Writer, plan.Membership.Writer) ||
		membershipChanged(resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader) ||
		hashObject(instanceApplyShapeFromStatus(resource.Status.Instances)) != hashObject(instanceApplyShapeFromPlan(plan.Instances))
}

type topologyEventLog struct {
	Event          string
	OldWriter      string
	NewWriter      string
	AddedReaders   []string
	RemovedReaders []string
}

func topologyEventReport(resource *v1alpha1.PgBouncerAurora, plan planner.Output) topologyEventLog {
	previousWriter := singleString(resource.Status.LastAppliedMembership.Writer)
	nextWriter := singleString(plan.Membership.Writer)
	addedReaders := stringSetDiff(plan.Membership.Reader, resource.Status.LastAppliedMembership.Reader)
	removedReaders := stringSetDiff(resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader)
	report := topologyEventLog{
		OldWriter:      previousWriter,
		NewWriter:      nextWriter,
		AddedReaders:   addedReaders,
		RemovedReaders: removedReaders,
	}
	if previousWriter != "" && nextWriter != "" && previousWriter != nextWriter {
		report.Event = "failover"
		return report
	}
	if len(addedReaders) > 0 && len(removedReaders) > 0 {
		report.Event = "reader_membership_changed"
		return report
	}
	if len(addedReaders) > 0 {
		report.Event = "reader_added"
		return report
	}
	if len(removedReaders) > 0 {
		report.Event = "reader_removed"
		return report
	}
	return report
}

func singleString(values []string) string {
	if len(values) == 1 {
		return values[0]
	}
	if len(values) == 0 {
		return ""
	}
	return strings.Join(values, ",")
}

func stringSetDiff(left []string, right []string) []string {
	rightSet := stringSet(right)
	out := make([]string, 0)
	for _, value := range left {
		if _, ok := rightSet[value]; !ok {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

type instanceApplyShape struct {
	Name             string        `json:"name,omitempty"`
	Endpoint         string        `json:"endpoint,omitempty"`
	Port             int32         `json:"port,omitempty"`
	Role             v1alpha1.Role `json:"role,omitempty"`
	AvailabilityZone string        `json:"availabilityZone,omitempty"`
	DbiResourceId    string        `json:"dbiResourceId,omitempty"`
	Disabled         bool          `json:"disabled,omitempty"`
	Replicas         int32         `json:"replicas,omitempty"`
}

func instanceApplyShapeFromPlan(instances []domain.InstancePlan) []instanceApplyShape {
	out := make([]instanceApplyShape, 0, len(instances))
	for _, instance := range instances {
		out = append(out, instanceApplyShape{
			Name:             instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
			Disabled:         instance.Disabled,
			Replicas:         instance.Replicas,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func instanceApplyShapeFromStatus(instances []v1alpha1.InstanceStatus) []instanceApplyShape {
	out := make([]instanceApplyShape, 0, len(instances))
	for _, instance := range instances {
		out = append(out, instanceApplyShape{
			Name:             instance.InstanceName,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
			Disabled:         instance.Disabled,
			Replicas:         instance.DesiredReplicas,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (r *PgBouncerAuroraReconciler) cachedPlanNeedsApply(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) (bool, string, error) {
	expectedNames := expectedManagedResourceNames(resource, plan)
	for _, list := range []struct {
		items client.ObjectList
		kind  string
	}{
		{items: &corev1.ConfigMapList{}, kind: "configmap"},
		{items: &appsv1.DeploymentList{}, kind: "deployment"},
		{items: &corev1.ServiceList{}, kind: "service"},
	} {
		if err := r.List(ctx, list.items, client.InNamespace(resource.Namespace), client.MatchingLabels{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   render.ClusterLabelValue(resource.Name),
		}); err != nil {
			return false, "", err
		}
		missing, missingName, err := missingExpectedNames(list.items, expectedNames[list.kind])
		if err != nil {
			return false, "", err
		}
		if missing {
			return true, list.kind + applyReasonMissingSuffix + missingName, nil
		}
		if list.kind == "configmap" && configMapNeedsUpdate(resource, plan, list.items.(*corev1.ConfigMapList)) {
			return true, applyReasonConfigMapUpdated, nil
		}
		if list.kind == "deployment" {
			deployments, ok := list.items.(*appsv1.DeploymentList)
			if !ok {
				return false, "", fmt.Errorf("unexpected list type for deployment kind: %T", list.items)
			}
			needsUpdate, err := r.deploymentTemplateNeedsUpdate(ctx, resource, plan, deployments)
			if err != nil {
				return false, "", err
			}
			if needsUpdate {
				return true, applyReasonDeploymentTemplateUpdated, nil
			}
			if retainedTemplateMembershipNeedsUpdate(resource, plan, deployments, missingInstances, now) {
				return true, applyReasonRetainedInstanceDetached, nil
			}
		}
		if list.kind == "service" {
			services := list.items.(*corev1.ServiceList)
			if staleRoleServiceExists(resource, services, expectedNames[list.kind]) {
				return true, applyReasonStaleRoleServiceExists, nil
			}
			if serviceNeedsUpdate(resource, plan, services) {
				return true, applyReasonServiceUpdated, nil
			}
		}
	}
	needsUpdate, err := r.podMembershipLabelsNeedUpdate(ctx, resource, plan, missingInstances, now)
	if err != nil {
		return false, "", err
	}
	if needsUpdate {
		return true, applyReasonPodLabelsUpdated, nil
	}
	return false, applyReasonNoChange, nil
}

func configMapNeedsUpdate(resource *v1alpha1.PgBouncerAurora, plan planner.Output, configMaps *corev1.ConfigMapList) bool {
	byName := make(map[string]*corev1.ConfigMap, len(configMaps.Items))
	for i := range configMaps.Items {
		configMap := &configMaps.Items[i]
		byName[configMap.Name] = configMap
	}
	for _, instance := range activePlanInstances(plan.Instances) {
		expected := render.ConfigMap(resource, instance.InstanceObservation)
		existing := byName[expected.Name]
		if existing == nil {
			continue
		}
		if !reflect.DeepEqual(existing.Data, expected.Data) || !reflect.DeepEqual(existing.BinaryData, expected.BinaryData) {
			return true
		}
	}
	return false
}

func serviceNeedsUpdate(resource *v1alpha1.PgBouncerAurora, plan planner.Output, services *corev1.ServiceList) bool {
	byName := make(map[string]*corev1.Service, len(services.Items))
	for i := range services.Items {
		service := &services.Items[i]
		byName[service.Name] = service
	}
	for _, instance := range activePlanInstances(plan.Instances) {
		expected := render.InstanceService(resource, instance)
		existing := byName[expected.Name]
		if existing != nil && serviceSpecNeedsUpdate(existing, expected) {
			return true
		}
	}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		expected := render.RoleService(resource, role, plan.ReaderServiceMode == planner.ReaderServiceModeFallbackAny)
		if expected == nil {
			continue
		}
		existing := byName[expected.Name]
		if existing != nil && serviceSpecNeedsUpdate(existing, expected) {
			return true
		}
	}
	return false
}

func serviceSpecNeedsUpdate(existing *corev1.Service, expected *corev1.Service) bool {
	return existing.Spec.Type != expected.Spec.Type ||
		!reflect.DeepEqual(existing.Spec.Selector, expected.Spec.Selector) ||
		!servicePortsEqualIgnoringAllocated(existing.Spec.Ports, expected.Spec.Ports) ||
		!reflect.DeepEqual(existing.Annotations, expected.Annotations)
}

func servicePortsEqualIgnoringAllocated(left []corev1.ServicePort, right []corev1.ServicePort) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].Name != right[i].Name ||
			left[i].Protocol != right[i].Protocol ||
			left[i].Port != right[i].Port ||
			left[i].TargetPort != right[i].TargetPort ||
			left[i].AppProtocol == nil && right[i].AppProtocol != nil ||
			left[i].AppProtocol != nil && right[i].AppProtocol == nil {
			return false
		}
		if left[i].AppProtocol != nil && right[i].AppProtocol != nil && *left[i].AppProtocol != *right[i].AppProtocol {
			return false
		}
	}
	return true
}

func (r *PgBouncerAuroraReconciler) deploymentTemplateNeedsUpdate(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, deployments *appsv1.DeploymentList) (bool, error) {
	if len(activePlanInstances(plan.Instances)) == 0 {
		return false, nil
	}
	byName := make(map[string]*appsv1.Deployment, len(deployments.Items))
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		byName[deployment.Name] = deployment
	}
	authFileHash := r.authFileHash(ctx, resource)
	traffic := trafficIntentSet(plan)
	for _, instance := range activePlanInstances(plan.Instances) {
		expected := render.InstanceDeployment(render.InstanceRenderInput{Owner: resource, Instance: instance, AuthFileHash: authFileHash, Traffic: traffic[instance.Name]})
		existing := byName[expected.Name]
		if existing == nil {
			continue
		}
		if deploymentDbiMetadataNeedsUpdate(existing, expected) ||
			int32Value(existing.Spec.Replicas) != int32Value(expected.Spec.Replicas) ||
			existing.Spec.Strategy.Type != expected.Spec.Strategy.Type ||
			!podTemplateSemanticallyEqual(existing.Spec.Template, expected.Spec.Template) {
			return true, nil
		}
	}
	return false, nil
}

func deploymentDbiMetadataNeedsUpdate(existing *appsv1.Deployment, expected *appsv1.Deployment) bool {
	return deploymentDbiLabelBackfillNeeded(existing, expected) || deploymentDbiIdentityChanged(existing, expected)
}

func deploymentDbiLabelBackfillNeeded(existing *appsv1.Deployment, expected *appsv1.Deployment) bool {
	existingValue := deploymentDbiLabel(existing)
	expectedValue := deploymentDbiLabel(expected)
	return existingValue == "" && expectedValue != ""
}

func deploymentDbiIdentityChanged(existing *appsv1.Deployment, expected *appsv1.Deployment) bool {
	existingValue := deploymentDbiLabel(existing)
	expectedValue := deploymentDbiLabel(expected)
	return existingValue != "" && expectedValue != "" && existingValue != expectedValue
}

func deploymentDbiLabel(deployment *appsv1.Deployment) string {
	if deployment == nil || deployment.Labels == nil {
		return ""
	}
	return strings.TrimSpace(deployment.Labels[render.LabelDbiResourceID])
}

func podTemplateSemanticallyEqual(existing corev1.PodTemplateSpec, expected corev1.PodTemplateSpec) bool {
	normalizePodTemplateForComparison(&existing)
	normalizePodTemplateForComparison(&expected)
	return apiequality.Semantic.DeepEqual(existing, expected)
}

func normalizePodTemplateForComparison(template *corev1.PodTemplateSpec) {
	if len(template.Labels) == 0 {
		template.Labels = nil
	}
	if template.Spec.DNSPolicy == corev1.DNSClusterFirst {
		template.Spec.DNSPolicy = ""
	}
	if template.Spec.SchedulerName == corev1.DefaultSchedulerName {
		template.Spec.SchedulerName = ""
	}
	if template.Spec.DeprecatedServiceAccount != "" && template.Spec.DeprecatedServiceAccount == template.Spec.ServiceAccountName {
		template.Spec.DeprecatedServiceAccount = ""
	}
	if template.Spec.SecurityContext != nil && reflect.DeepEqual(template.Spec.SecurityContext, &corev1.PodSecurityContext{}) {
		template.Spec.SecurityContext = nil
	}
	if template.Spec.EnableServiceLinks != nil && *template.Spec.EnableServiceLinks {
		template.Spec.EnableServiceLinks = nil
	}
	for i := range template.Spec.Volumes {
		normalizeVolumeForComparison(&template.Spec.Volumes[i])
	}
	for i := range template.Spec.Containers {
		normalizeContainerForComparison(&template.Spec.Containers[i])
	}
	for i := range template.Spec.InitContainers {
		normalizeContainerForComparison(&template.Spec.InitContainers[i])
	}
}

func normalizeContainerForComparison(container *corev1.Container) {
	if container.TerminationMessagePath == "/dev/termination-log" {
		container.TerminationMessagePath = ""
	}
	if container.TerminationMessagePolicy == corev1.TerminationMessageReadFile {
		container.TerminationMessagePolicy = ""
	}
	if container.SecurityContext != nil && reflect.DeepEqual(container.SecurityContext, &corev1.SecurityContext{}) {
		container.SecurityContext = nil
	}
	normalizeProbeForComparison(container.ReadinessProbe)
	normalizeProbeForComparison(container.LivenessProbe)
	normalizeProbeForComparison(container.StartupProbe)
	for i := range container.Ports {
		if container.Ports[i].Protocol == corev1.ProtocolTCP {
			container.Ports[i].Protocol = ""
		}
	}
}

func normalizeProbeForComparison(probe *corev1.Probe) {
	if probe == nil {
		return
	}
	if probe.SuccessThreshold == 1 {
		probe.SuccessThreshold = 0
	}
	if probe.FailureThreshold == 3 {
		probe.FailureThreshold = 0
	}
}

func normalizeVolumeForComparison(volume *corev1.Volume) {
	if volume.ConfigMap != nil && volume.ConfigMap.DefaultMode != nil && *volume.ConfigMap.DefaultMode == 420 {
		volume.ConfigMap.DefaultMode = nil
	}
	if volume.Secret != nil && volume.Secret.DefaultMode != nil && *volume.Secret.DefaultMode == 420 {
		volume.Secret.DefaultMode = nil
	}
}

func int32Value(value *int32) int32 {
	if value == nil {
		return 0
	}
	return *value
}

func expectedManagedResourceNames(resource *v1alpha1.PgBouncerAurora, plan planner.Output) map[string]map[string]bool {
	out := map[string]map[string]bool{
		"configmap":  {},
		"deployment": {},
		"service":    {},
	}
	for _, instance := range activePlanInstances(plan.Instances) {
		name := render.InstanceResourceName(resource.Name, instance.Name)
		out["configmap"][name] = true
		out["deployment"][name] = true
		out["service"][name] = true
	}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		if service := render.RoleService(resource, role); service != nil {
			out["service"][service.Name] = true
		}
	}
	return out
}

func missingExpectedNames(list client.ObjectList, expected map[string]bool) (bool, string, error) {
	if len(expected) == 0 {
		return false, "", nil
	}
	seen := map[string]bool{}
	items, err := listItems(list)
	if err != nil {
		return false, "", err
	}
	for _, item := range items {
		seen[item.GetName()] = true
	}
	for name := range expected {
		if !seen[name] {
			return true, name, nil
		}
	}
	return false, "", nil
}

func staleRoleServiceExists(resource *v1alpha1.PgBouncerAurora, services *corev1.ServiceList, desiredNames map[string]bool) bool {
	for i := range services.Items {
		service := &services.Items[i]
		if service.Labels[render.LabelInstance] != "" {
			continue
		}
		if service.Labels[render.LabelServiceRole] == "" && !isLegacyRoleService(resource, service) {
			continue
		}
		if desiredNames[service.Name] {
			continue
		}
		return true
	}
	return false
}

func listItems(list client.ObjectList) ([]client.Object, error) {
	switch typed := list.(type) {
	case *corev1.ConfigMapList:
		out := make([]client.Object, 0, len(typed.Items))
		for i := range typed.Items {
			out = append(out, &typed.Items[i])
		}
		return out, nil
	case *appsv1.DeploymentList:
		out := make([]client.Object, 0, len(typed.Items))
		for i := range typed.Items {
			out = append(out, &typed.Items[i])
		}
		return out, nil
	case *corev1.ServiceList:
		out := make([]client.Object, 0, len(typed.Items))
		for i := range typed.Items {
			out = append(out, &typed.Items[i])
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported list type %T", list)
	}
}

func (r *PgBouncerAuroraReconciler) podMembershipLabelsNeedUpdate(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return false, err
	}
	writer := stringSet(plan.Membership.Writer)
	reader := stringSet(plan.Membership.Reader)
	roles := instanceRoleSet(activePlanInstances(plan.Instances))
	traffic := trafficIntentSet(plan)
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	for i := range pods.Items {
		pod := &pods.Items[i]
		instanceName := pod.Labels[render.LabelInstance]
		if instanceName == "" {
			continue
		}
		intent := desiredPodMembershipIntent(pod.Labels, instanceName, writer, reader, roles, traffic, detached)
		if !membershipLabelsExact(pod.Labels, intent) {
			return true, nil
		}
	}
	return false, nil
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

func discoveryInterval(resource *v1alpha1.PgBouncerAurora) time.Duration {
	return boundedCheckInterval(resource.Spec.Discovery.Interval.Duration, defaultDiscoveryInterval)
}

func monitorInterval(resource *v1alpha1.PgBouncerAurora) time.Duration {
	return boundedCheckInterval(resource.Spec.Monitor.Interval.Duration, defaultMonitorInterval)
}

func boundedCheckInterval(value time.Duration, fallback time.Duration) time.Duration {
	if value <= 0 {
		value = fallback
	}
	if value < minCheckInterval {
		return minCheckInterval
	}
	return value
}

func (r *PgBouncerAuroraReconciler) discoveryFor(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time) (domain.DiscoveryResult, bool, bool, error) {
	if discoveryDue(resource, now) {
		discovery, err := r.Discovery.Discover(ctx, resource)
		if err != nil || discovery.Trusted {
			return discovery, true, false, err
		}
		return discoveryAfterFailureThreshold(resource, discovery), true, true, nil
	}
	if !lastDiscoveryTrusted(resource) {
		return domain.DiscoveryResult{Trusted: false, Reason: "discovery retry interval not due"}, false, false, nil
	}
	return domain.DiscoveryResult{
		Trusted:   true,
		Instances: topologyObservations(resource.Status.LastKnownTopology.Instances),
		Reason:    lastDiscoveryMessage(resource),
	}, false, false, nil
}

func discoveryAfterFailureThreshold(resource *v1alpha1.PgBouncerAurora, failed domain.DiscoveryResult) domain.DiscoveryResult {
	failures := resource.Status.ConsecutiveDiscoveryFailures + 1
	threshold := discoveryFailureThreshold(resource)
	if failures >= threshold || !lastDiscoveryTrusted(resource) || len(resource.Status.LastKnownTopology.Instances) == 0 {
		return failed
	}
	reason := "using cached discovery after transient failure"
	if failed.Reason != "" {
		reason = fmt.Sprintf("%s %d/%d: %s", reason, failures, threshold, failed.Reason)
	}
	return domain.DiscoveryResult{
		Trusted:   true,
		Instances: topologyObservations(resource.Status.LastKnownTopology.Instances),
		Reason:    reason,
	}
}

func discoveryFailureThreshold(resource *v1alpha1.PgBouncerAurora) int32 {
	if resource.Spec.Discovery.FailureThreshold > 0 {
		return resource.Spec.Discovery.FailureThreshold
	}
	return 3
}

func (r *PgBouncerAuroraReconciler) healthFor(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	discoveryRan bool,
	now metav1.Time,
) (map[string]domain.HealthStatus, bool, bool, string, error) {
	if !discovery.Trusted {
		return map[string]domain.HealthStatus{}, false, false, "", nil
	}
	if r.Monitor == nil {
		return healthFromStatus(resource.Status.Instances), false, true, "", nil
	}
	shouldRunMonitor := monitorDue(resource, now) ||
		topologyChanged(discovery.Instances, resource.Status.LastKnownTopology.Instances) ||
		(discoveryRan && len(resource.Status.Instances) == 0)
	if !shouldRunMonitor {
		readinessChanged, err := r.podReadinessChanged(ctx, resource)
		if err != nil {
			return nil, false, false, "", err
		}
		shouldRunMonitor = readinessChanged
	}
	if shouldRunMonitor {
		health, err := r.Monitor.Check(ctx, resource, activeDiscoveryInstances(resource, discovery.Instances))
		if err != nil {
			return healthFromStatus(resource.Status.Instances), false, true, err.Error(), nil
		}
		return health, true, false, "", nil
	}
	return healthFromStatus(resource.Status.Instances), false, true, "", nil
}

func discoveryDue(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource.Generation != resource.Status.ObservedGeneration ||
		resource.Status.LastDiscoveryTime == nil ||
		now.Sub(resource.Status.LastDiscoveryTime.Time) >= effectiveDiscoveryInterval(resource, now)
}

func monitorDue(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource.Generation != resource.Status.ObservedGeneration ||
		resource.Status.LastMonitorTime == nil ||
		len(resource.Status.Instances) == 0 ||
		now.Sub(resource.Status.LastMonitorTime.Time) >= effectiveMonitorInterval(resource, now)
}

func effectiveDiscoveryInterval(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if failoverWindowActive(resource, now) {
		return failoverRefreshInterval
	}
	return discoveryInterval(resource)
}

func effectiveMonitorInterval(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if failoverWindowActive(resource, now) {
		return failoverRefreshInterval
	}
	return monitorInterval(resource)
}

func failoverWindowActive(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource != nil &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time)
}

func failoverWindowStatus(current v1alpha1.FailoverWindowStatus, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan planner.Output, now metav1.Time) v1alpha1.FailoverWindowStatus {
	if current.ExpiresAt != nil && !current.ExpiresAt.After(now.Time) {
		current = v1alpha1.FailoverWindowStatus{}
	}
	if failoverWindowStatusActive(current, now) {
		return fillActiveFailoverWindowNewWriter(current, discovery)
	}
	if resource == nil {
		return current
	}
	oldWriter := singleString(resource.Status.LastAppliedMembership.Writer)
	if oldWriter == "" {
		return current
	}
	if discovery.Trusted {
		newWriter := singleDiscoveredWriter(discovery.Instances)
		if newWriter != "" && oldWriter != newWriter {
			return newFailoverWindowStatus(oldWriter, newWriter, now)
		}
	}
	if newWriter := singleFreshRDSMetadataWriter(discovery); newWriter != "" && oldWriter != newWriter {
		return newFailoverWindowStatus(oldWriter, newWriter, now)
	}
	if appliedWriterRoleMismatchAtThreshold(resource, plan) {
		return newFailoverWindowStatus(oldWriter, current.NewWriter, now)
	}
	return current
}

func fillActiveFailoverWindowNewWriter(current v1alpha1.FailoverWindowStatus, discovery domain.DiscoveryResult) v1alpha1.FailoverWindowStatus {
	if strings.TrimSpace(current.NewWriter) != "" {
		return current
	}
	newWriter := ""
	if discovery.Trusted {
		newWriter = singleDiscoveredWriter(discovery.Instances)
	}
	if newWriter == "" {
		newWriter = singleFreshRDSMetadataWriter(discovery)
	}
	if newWriter == "" || newWriter == current.OldWriter {
		return current
	}
	current.NewWriter = newWriter
	return current
}

func effectiveFailoverWindowStatus(current v1alpha1.FailoverWindowStatus, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) v1alpha1.FailoverWindowStatus {
	window := failoverWindowStatus(current, resource, discovery, plan, now)
	if failoverWindowStatusActive(window, now) {
		return window
	}
	if reconstructed := reconstructFailoverWindowFromMissingOldWriter(resource, plan, missingInstances, now); failoverWindowStatusActive(reconstructed, now) {
		return reconstructed
	}
	return window
}

func failoverWindowStatusActive(window v1alpha1.FailoverWindowStatus, now metav1.Time) bool {
	return !now.Time.IsZero() &&
		window.ExpiresAt != nil &&
		window.ExpiresAt.After(now.Time)
}

func reconstructFailoverWindowFromMissingOldWriter(resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) v1alpha1.FailoverWindowStatus {
	if resource == nil || now.Time.IsZero() {
		return v1alpha1.FailoverWindowStatus{}
	}
	newWriter := singleString(plan.Membership.Writer)
	if newWriter == "" {
		return v1alpha1.FailoverWindowStatus{}
	}
	appliedReaders := stringSet(resource.Status.LastAppliedMembership.Reader)
	for _, missing := range missingInstances {
		if missing.InstanceName == "" ||
			missing.InstanceName == newWriter ||
			missing.Role != v1alpha1.RoleWriter ||
			!appliedReaders[missing.InstanceName] ||
			removedInstanceReadyForDelete(resource, missing, now) {
			continue
		}
		startedAt := missing.FirstMissingTime
		if startedAt == nil {
			startedAt = missing.LastMissingTime
		}
		if startedAt == nil {
			startedAt = &now
		}
		expiresAt := metav1.NewTime(startedAt.Add(defaultFailoverWindow))
		return v1alpha1.FailoverWindowStatus{
			OldWriter: missing.InstanceName,
			NewWriter: newWriter,
			StartedAt: cloneTimePtr(startedAt),
			ExpiresAt: &expiresAt,
		}
	}
	return v1alpha1.FailoverWindowStatus{}
}

func newFailoverWindowStatus(oldWriter string, newWriter string, now metav1.Time) v1alpha1.FailoverWindowStatus {
	startedAt := now.DeepCopy()
	expiresAt := metav1.NewTime(now.Add(defaultFailoverWindow))
	return v1alpha1.FailoverWindowStatus{
		OldWriter: oldWriter,
		NewWriter: newWriter,
		StartedAt: startedAt,
		ExpiresAt: &expiresAt,
	}
}

func singleFreshRDSMetadataWriter(discovery domain.DiscoveryResult) string {
	if !discovery.RDSMetadataFresh {
		return ""
	}
	writer := ""
	for _, item := range discovery.RDSMetadata {
		if !item.ClusterWriterKnown || !item.IsClusterWriter || strings.TrimSpace(item.InstanceName) == "" {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = strings.TrimSpace(item.InstanceName)
	}
	return writer
}

func appliedWriterRoleMismatchAtThreshold(resource *v1alpha1.PgBouncerAurora, plan planner.Output) bool {
	writer := singleString(resource.Status.LastAppliedMembership.Writer)
	if writer == "" {
		return false
	}
	threshold := defaultInt32Value(resource.Spec.Monitor.FailureThreshold, 3)
	for _, instance := range plan.Instances {
		if instance.Name != writer || instance.Role != domain.RoleWriter {
			continue
		}
		return !instance.RawHealthy &&
			instance.ConsecutiveFailures >= threshold &&
			strings.Contains(instance.Reason, "role mismatch")
	}
	return false
}

func defaultInt32Value(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}

func (r *PgBouncerAuroraReconciler) podReadinessChanged(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (bool, error) {
	readyCounts, err := r.readyPodCounts(ctx, resource)
	if err != nil {
		return false, err
	}
	for _, status := range resource.Status.Instances {
		if status.InstanceName == "" {
			continue
		}
		if readyCounts[status.InstanceName] != status.ReadyReplicas {
			return true, nil
		}
		delete(readyCounts, status.InstanceName)
	}
	return len(readyCounts) > 0, nil
}

func (r *PgBouncerAuroraReconciler) readyPodCounts(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (map[string]int32, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return nil, err
	}
	readyCounts := map[string]int32{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podReady(pod) {
			continue
		}
		instanceName := pod.Labels[render.LabelInstance]
		if instanceName != "" {
			readyCounts[instanceName]++
		}
	}
	return readyCounts, nil
}

func podReady(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func lastDiscoveryTrusted(resource *v1alpha1.PgBouncerAurora) bool {
	for _, condition := range resource.Status.Conditions {
		if condition.Type == "DiscoveryTrusted" {
			return condition.Status == metav1.ConditionTrue
		}
	}
	return false
}

func lastDiscoveryMessage(resource *v1alpha1.PgBouncerAurora) string {
	for _, condition := range resource.Status.Conditions {
		if condition.Type == "DiscoveryTrusted" && condition.Message != "" {
			return condition.Message
		}
	}
	return "using cached discovery"
}

func topologyObservations(statuses []v1alpha1.InstanceTopologyStatus) []domain.InstanceObservation {
	out := make([]domain.InstanceObservation, 0, len(statuses))
	for _, status := range statuses {
		out = append(out, domain.InstanceObservation{
			Name:             status.InstanceName,
			Endpoint:         status.Endpoint,
			Port:             status.Port,
			Role:             status.Role,
			AvailabilityZone: status.AvailabilityZone,
			DbiResourceId:    status.DbiResourceId,
		})
	}
	return out
}

func activeDiscoveryInstances(resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) []domain.InstanceObservation {
	out := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		if resource != nil && instanceDisabled(resource.Spec.PgBouncer, instance.Name) {
			continue
		}
		out = append(out, instance)
	}
	return out
}

func healthFromStatus(statuses []v1alpha1.InstanceStatus) map[string]domain.HealthStatus {
	out := make(map[string]domain.HealthStatus, len(statuses))
	for _, status := range statuses {
		if status.InstanceName == "" {
			continue
		}
		out[status.InstanceName] = domain.HealthStatus{Healthy: status.Healthy, FailureKind: status.FailureKind, Reason: status.Reason}
	}
	return out
}

func topologyChanged(instances []domain.InstanceObservation, statuses []v1alpha1.InstanceTopologyStatus) bool {
	if len(instances) != len(statuses) {
		return true
	}
	statusByName := make(map[string]v1alpha1.InstanceTopologyStatus, len(statuses))
	for _, status := range statuses {
		statusByName[status.InstanceName] = status
	}
	for _, instance := range instances {
		status, ok := statusByName[instance.Name]
		if !ok ||
			status.Endpoint != instance.Endpoint ||
			status.Port != instance.Port ||
			status.Role != instance.Role ||
			status.AvailabilityZone != instance.AvailabilityZone ||
			status.DbiResourceId != instance.DbiResourceId {
			return true
		}
	}
	return false
}

func (r *PgBouncerAuroraReconciler) applyDesired(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output) error {
	if err := r.applyDesiredWorkloads(ctx, resource, plan); err != nil {
		return err
	}
	return r.applyRoleServices(ctx, resource, plan)
}

func (r *PgBouncerAuroraReconciler) applyDesiredWorkloads(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output) error {
	authFileHash := ""
	activeInstances := activePlanInstances(plan.Instances)
	if len(activeInstances) > 0 {
		authFileHash = r.authFileHash(ctx, resource)
	}
	traffic := trafficIntentSet(plan)
	for _, instance := range activeInstances {
		cm := render.ConfigMap(resource, instance.InstanceObservation)
		deployment := render.InstanceDeployment(render.InstanceRenderInput{Owner: resource, Instance: instance, AuthFileHash: authFileHash, Traffic: traffic[instance.Name]})
		service := render.InstanceService(resource, instance)
		for _, object := range []client.Object{cm, deployment, service} {
			if err := r.setOwner(resource, object); err != nil {
				return err
			}
			if err := r.applyObject(ctx, object); err != nil {
				return err
			}
		}
	}
	if err := r.cleanupDisabledInstanceResources(ctx, resource, plan); err != nil {
		return err
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) applyRoleServices(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plans ...planner.Output) error {
	readerFallbackAny := false
	if len(plans) > 0 {
		readerFallbackAny = plans[0].ReaderServiceMode == planner.ReaderServiceModeFallbackAny
	}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		service := render.RoleService(resource, role, readerFallbackAny)
		if service == nil {
			continue
		}
		if err := r.setOwner(resource, service); err != nil {
			return err
		}
		if err := r.applyObject(ctx, service); err != nil {
			return err
		}
	}
	if err := r.cleanupStaleRoleServices(ctx, resource); err != nil {
		return err
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) cleanupDisabledInstanceResources(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output) error {
	for _, instance := range plan.Instances {
		if !instance.Disabled {
			continue
		}
		if err := r.deleteInstanceResources(ctx, resource, instance.Name); err != nil {
			return err
		}
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) patchMissingPreviousWriterTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) error {
	if resource == nil || !membershipChanged(resource.Status.LastAppliedMembership.Writer, plan.Membership.Writer) {
		return nil
	}
	desiredWriters := stringSet(plan.Membership.Writer)
	activeRoles := instanceRoleSet(activePlanInstances(plan.Instances))
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	for _, instanceName := range resource.Status.LastAppliedMembership.Writer {
		if instanceName == "" || desiredWriters[instanceName] || activeRoles[instanceName] != "" || detached[instanceName] || instanceDisabled(resource.Spec.PgBouncer, instanceName) {
			continue
		}
		traffic := render.TrafficTrueValue
		if failoverWindowOldWriter(resource, instanceName, now) {
			traffic = render.TrafficFalseValue
		}
		if err := r.patchDeploymentTemplateRole(ctx, resource, instanceName, v1alpha1.RoleReader, traffic); err != nil {
			return err
		}
	}
	return nil
}

// detachRetainedInstanceTemplates strips Writer/Reader Service membership
// labels and marks traffic=none on Deployments of instances that satisfied
// removeAfterMissingCount and removeAfterMissingSeconds.
// removedInstanceRetention preserves the resources, not traffic membership:
// the resulting rollout replaces pods with ones that never match the role
// Service selectors, draining stale client connections gracefully. The role
// label is kept as last observed role for observability.
func (r *PgBouncerAuroraReconciler) detachRetainedInstanceTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) error {
	for instanceName := range trafficDetachedInstancesAt(resource, plan, missingInstances, now) {
		key := types.NamespacedName{Name: render.InstanceResourceName(resource.Name, instanceName), Namespace: resource.Namespace}
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			deployment := &appsv1.Deployment{}
			if err := r.Get(ctx, key, deployment); err != nil {
				return client.IgnoreNotFound(err)
			}
			if !deploymentHasTrafficMembershipLabels(deployment) {
				return nil
			}
			patched := deployment.DeepCopy()
			if patched.Labels == nil {
				patched.Labels = map[string]string{}
			}
			if patched.Spec.Template.Labels == nil {
				patched.Spec.Template.Labels = map[string]string{}
			}
			delete(patched.Labels, render.LabelWriter)
			delete(patched.Labels, render.LabelReader)
			patched.Labels[render.LabelTraffic] = render.TrafficNoneValue
			delete(patched.Spec.Template.Labels, render.LabelWriter)
			delete(patched.Spec.Template.Labels, render.LabelReader)
			patched.Spec.Template.Labels[render.LabelTraffic] = render.TrafficNoneValue
			return r.Patch(ctx, patched, client.MergeFrom(deployment))
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func deploymentHasTrafficMembershipLabels(deployment *appsv1.Deployment) bool {
	for _, labels := range []map[string]string{deployment.Labels, deployment.Spec.Template.Labels} {
		if labels[render.LabelWriter] != "" ||
			labels[render.LabelReader] != "" ||
			labels[render.LabelTraffic] != render.TrafficNoneValue {
			return true
		}
	}
	return false
}

// retainedTemplateMembershipNeedsUpdate reports whether a retained Deployment of a
// traffic-detached instance still carries membership labels, so cached
// reconciles trigger an apply to strip them even when live pods are clean.
func retainedTemplateMembershipNeedsUpdate(resource *v1alpha1.PgBouncerAurora, plan planner.Output, deployments *appsv1.DeploymentList, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	if len(detached) == 0 {
		return false
	}
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		if !detached[deployment.Labels[render.LabelInstance]] {
			continue
		}
		if deploymentHasTrafficMembershipLabels(deployment) {
			return true
		}
	}
	return false
}

func (r *PgBouncerAuroraReconciler) patchDeploymentTemplateRole(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceName string, role v1alpha1.Role, traffic string) error {
	key := types.NamespacedName{Name: render.InstanceResourceName(resource.Name, instanceName), Namespace: resource.Namespace}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		deployment := &appsv1.Deployment{}
		if err := r.Get(ctx, key, deployment); err != nil {
			return client.IgnoreNotFound(err)
		}
		if deployment.Labels == nil {
			deployment.Labels = map[string]string{}
		}
		if deployment.Spec.Template.Labels == nil {
			deployment.Spec.Template.Labels = map[string]string{}
		}
		if traffic == "" {
			traffic = render.TrafficTrueValue
		}
		if roleTemplateLabelsExact(deployment.Labels, deployment.Spec.Template.Labels, role, traffic) {
			return nil
		}
		patched := deployment.DeepCopy()
		if patched.Labels == nil {
			patched.Labels = map[string]string{}
		}
		if patched.Spec.Template.Labels == nil {
			patched.Spec.Template.Labels = map[string]string{}
		}
		render.ApplyRoleTemplateLabels(patched.Labels, patched.Spec.Template.Labels, role, traffic)
		return r.Patch(ctx, patched, client.MergeFrom(deployment))
	})
}

func failoverWindowOldWriter(resource *v1alpha1.PgBouncerAurora, instanceName string, now metav1.Time) bool {
	if resource == nil || strings.TrimSpace(instanceName) == "" || !failoverWindowStatusActive(resource.Status.FailoverWindow, now) {
		return false
	}
	return strings.TrimSpace(resource.Status.FailoverWindow.OldWriter) == strings.TrimSpace(instanceName)
}

func roleTemplateLabelsExact(deploymentLabels map[string]string, templateLabels map[string]string, role v1alpha1.Role, traffic string) bool {
	return roleMembershipLabelExact(deploymentLabels, role) &&
		roleMembershipLabelExact(templateLabels, role) &&
		boolMembershipLabelExact(templateLabels, render.LabelWriter, role == v1alpha1.RoleWriter) &&
		boolMembershipLabelExact(templateLabels, render.LabelReader, role == v1alpha1.RoleReader) &&
		boolMembershipLabelExact(templateLabels, render.LabelAny, role != "") &&
		trafficLabelExact(templateLabels, traffic)
}

func (r *PgBouncerAuroraReconciler) cleanupStaleRoleServices(ctx context.Context, resource *v1alpha1.PgBouncerAurora) error {
	desiredNames := map[string]bool{}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		if service := render.RoleService(resource, role); service != nil {
			desiredNames[service.Name] = true
		}
	}
	services := &corev1.ServiceList{}
	if err := r.List(ctx, services, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return err
	}
	for i := range services.Items {
		service := &services.Items[i]
		if service.Labels[render.LabelInstance] != "" {
			continue
		}
		if service.Labels[render.LabelServiceRole] == "" && !isLegacyRoleService(resource, service) {
			continue
		}
		if desiredNames[service.Name] {
			continue
		}
		if err := r.Delete(ctx, service); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func isLegacyRoleService(resource *v1alpha1.PgBouncerAurora, service *corev1.Service) bool {
	if service == nil || service.Labels[render.LabelInstance] != "" {
		return false
	}
	return service.Spec.Selector[render.LabelWriter] == "true" ||
		service.Spec.Selector[render.LabelReader] == "true" ||
		service.Name == serviceNameForRole(resource, v1alpha1.RoleWriter) ||
		service.Name == serviceNameForRole(resource, v1alpha1.RoleReader)
}

func (r *PgBouncerAuroraReconciler) authFileHash(ctx context.Context, resource *v1alpha1.PgBouncerAurora) string {
	secretName := resource.Spec.PgBouncer.AuthFileSecretRef.Name
	if secretName == "" {
		return ""
	}
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: secretName, Namespace: resource.Namespace}, secret); err != nil {
		return ""
	}
	return authFileMetadataHash(secret)
}

type authFileMetadataHashPayload struct {
	Namespace       string `json:"namespace,omitempty"`
	Name            string `json:"name,omitempty"`
	UID             string `json:"uid,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

func authFileMetadataHash(secret *corev1.Secret) string {
	if secret == nil || secret.Name == "" {
		return ""
	}
	return hashObject(authFileMetadataHashPayload{
		Namespace:       secret.Namespace,
		Name:            secret.Name,
		UID:             string(secret.UID),
		ResourceVersion: secret.ResourceVersion,
	})
}

func (r *PgBouncerAuroraReconciler) cleanupRemovedInstanceResources(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	plan planner.Output,
	discoveryRan bool,
	missingInstances []v1alpha1.MissingInstanceStatus,
	now metav1.Time,
) ([]v1alpha1.MissingInstanceStatus, error) {
	_ = discoveryRan
	if !discovery.Trusted {
		return missingInstances, nil
	}
	lifecycle := instanceLifecycleStateFor(resource, plan, missingInstances, now)
	current := discoveredInstanceSet(discovery.Instances)
	remaining := make([]v1alpha1.MissingInstanceStatus, 0, len(missingInstances))
	for _, missing := range missingInstances {
		if current[missing.InstanceName] || !lifecycle.DeletionDue[missing.InstanceName] {
			remaining = append(remaining, missing)
			continue
		}
		if err := r.deleteInstanceResources(ctx, resource, missing.InstanceName); err != nil {
			return nil, err
		}
	}
	return remaining, nil
}

func removedInstanceReadyForDelete(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if !missingRemovalReady(resource, missing, now) {
		return false
	}
	return now.Sub(missing.FirstMissingTime.Time) >= removedInstanceRetention(resource)
}

func missingRemovalReady(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.InstanceName == "" || missing.MissingCount < missingDebounceThreshold(resource) || missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	return now.Sub(missing.FirstMissingTime.Time) >= missingDebounceWindow(resource)
}

func missingDebounceThreshold(resource *v1alpha1.PgBouncerAurora) int32 {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingCount > 0 {
		return resource.Spec.TopologyPolicy.RemoveAfterMissingCount
	}
	return missingDebounceCount
}

func missingDebounceWindow(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds > 0 {
		return time.Duration(resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds) * time.Second
	}
	return missingDebounceDuration
}

func removedInstanceRetention(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration > 0 {
		return resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration
	}
	return time.Hour
}

type instanceLifecycleState struct {
	Active           map[string]bool
	Disabled         map[string]bool
	MissingPreserved map[string]bool
	TrafficDetached  map[string]bool
	DeletionDue      map[string]bool
}

func instanceLifecycleStateFor(resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) instanceLifecycleState {
	state := instanceLifecycleState{
		Active:           map[string]bool{},
		Disabled:         map[string]bool{},
		MissingPreserved: map[string]bool{},
		TrafficDetached:  map[string]bool{},
		DeletionDue:      map[string]bool{},
	}
	for _, instance := range plan.Instances {
		if instance.Name == "" {
			continue
		}
		state.Active[instance.Name] = true
		if instance.Disabled {
			state.Disabled[instance.Name] = true
		}
	}
	for _, missing := range missingInstances {
		if missing.InstanceName == "" || state.Active[missing.InstanceName] {
			continue
		}
		if !missingRemovalReady(resource, missing, now) || failoverWindowProtectsMissingWriter(resource, missing, now) {
			state.MissingPreserved[missing.InstanceName] = true
			continue
		}
		if removedInstanceReadyForDelete(resource, missing, now) {
			state.TrafficDetached[missing.InstanceName] = true
			state.DeletionDue[missing.InstanceName] = true
			continue
		}
		state.TrafficDetached[missing.InstanceName] = true
	}
	return state
}

func (s instanceLifecycleState) DeletionDueAny() bool {
	return len(s.DeletionDue) > 0
}

func failoverWindowProtectsMissingWriter(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		missing.InstanceName != "" &&
		missing.InstanceName == resource.Status.FailoverWindow.OldWriter &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time) &&
		!removedInstanceReadyForDelete(resource, missing, now)
}

func (r *PgBouncerAuroraReconciler) deleteInstanceResources(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceName string) error {
	name := render.InstanceResourceName(resource.Name, instanceName)
	objects := []client.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
	}
	for _, object := range objects {
		if err := r.Delete(ctx, object); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func membershipChanged(a, b []string) bool {
	if len(a) != len(b) {
		return true
	}
	left := stringSet(a)
	for _, value := range b {
		if !left[value] {
			return true
		}
	}
	return false
}

func (r *PgBouncerAuroraReconciler) setOwner(owner *v1alpha1.PgBouncerAurora, object client.Object) error {
	if r.Scheme == nil {
		return nil
	}
	return controllerutil.SetControllerReference(owner, object, r.Scheme)
}

func (r *PgBouncerAuroraReconciler) applyObject(ctx context.Context, desired client.Object) error {
	key := types.NamespacedName{Name: desired.GetName(), Namespace: desired.GetNamespace()}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := emptyObjectFor(desired)
		if err != nil {
			return err
		}
		if err := r.Get(ctx, key, existing); err != nil {
			if apierrors.IsNotFound(err) {
				if err := r.Create(ctx, desired); err != nil {
					if apierrors.IsAlreadyExists(err) {
						return apierrors.NewConflict(schema.GroupResource{Resource: "objects"}, desired.GetName(), err)
					}
					return err
				}
				return nil
			}
			return err
		}
		before := existing.DeepCopyObject().(client.Object)
		copyDesired(existing, desired)
		if reflect.DeepEqual(before, existing) {
			return nil
		}
		return r.Update(ctx, existing)
	})
}

func emptyObjectFor(object client.Object) (client.Object, error) {
	switch object.(type) {
	case *corev1.ConfigMap:
		return &corev1.ConfigMap{}, nil
	case *corev1.Service:
		return &corev1.Service{}, nil
	case *appsv1.Deployment:
		return &appsv1.Deployment{}, nil
	default:
		return nil, fmt.Errorf("unsupported object type %T", object)
	}
}

func copyDesired(existing client.Object, desired client.Object) {
	existingDbiLabel, existingDbiAnnotation := deploymentDbiIdentity(existing)
	existing.SetLabels(desired.GetLabels())
	existing.SetAnnotations(desired.GetAnnotations())
	existing.SetOwnerReferences(desired.GetOwnerReferences())
	switch target := existing.(type) {
	case *corev1.ConfigMap:
		source := desired.(*corev1.ConfigMap)
		target.Data = source.Data
		target.BinaryData = source.BinaryData
	case *corev1.Service:
		source := desired.(*corev1.Service)
		allocated := target.Spec.DeepCopy()
		target.Spec = source.Spec
		preserveServiceAllocatedFields(&target.Spec, allocated)
	case *appsv1.Deployment:
		source := desired.(*appsv1.Deployment)
		target.Spec = source.Spec
		preserveDeploymentDbiIdentity(target, source, existingDbiLabel, existingDbiAnnotation)
	}
}

func deploymentDbiIdentity(object client.Object) (string, string) {
	deployment, ok := object.(*appsv1.Deployment)
	if !ok {
		return "", ""
	}
	label := ""
	if deployment.Labels != nil {
		label = strings.TrimSpace(deployment.Labels[render.LabelDbiResourceID])
	}
	annotation := ""
	if deployment.Annotations != nil {
		annotation = strings.TrimSpace(deployment.Annotations[render.AnnotationDbiResourceID])
	}
	return label, annotation
}

func preserveDeploymentDbiIdentity(target *appsv1.Deployment, source *appsv1.Deployment, previousLabel string, previousAnnotation string) {
	if target == nil || source == nil {
		return
	}
	if deploymentDbiLabel(source) == "" && previousLabel != "" {
		if target.Labels == nil {
			target.Labels = map[string]string{}
		}
		target.Labels[render.LabelDbiResourceID] = previousLabel
	}
	sourceAnnotation := ""
	if source.Annotations != nil {
		sourceAnnotation = strings.TrimSpace(source.Annotations[render.AnnotationDbiResourceID])
	}
	if sourceAnnotation == "" && previousAnnotation != "" {
		if target.Annotations == nil {
			target.Annotations = map[string]string{}
		}
		target.Annotations[render.AnnotationDbiResourceID] = previousAnnotation
	}
}

func preserveServiceAllocatedFields(target *corev1.ServiceSpec, allocated *corev1.ServiceSpec) {
	if allocated == nil {
		return
	}
	if allocated.ClusterIP != "" {
		target.ClusterIP = allocated.ClusterIP
		target.ClusterIPs = cloneStrings(allocated.ClusterIPs)
	}
	if len(allocated.IPFamilies) > 0 {
		target.IPFamilies = append([]corev1.IPFamily(nil), allocated.IPFamilies...)
	}
	if allocated.IPFamilyPolicy != nil {
		policy := *allocated.IPFamilyPolicy
		target.IPFamilyPolicy = &policy
	}
	if allocated.LoadBalancerClass != nil {
		loadBalancerClass := *allocated.LoadBalancerClass
		target.LoadBalancerClass = &loadBalancerClass
	}
	if shouldPreserveHealthCheckNodePort(target) && allocated.HealthCheckNodePort != 0 {
		target.HealthCheckNodePort = allocated.HealthCheckNodePort
	}
	if shouldPreserveNodePorts(target) {
		preserveServiceNodePorts(target.Ports, allocated.Ports)
	}
}

func shouldPreserveNodePorts(target *corev1.ServiceSpec) bool {
	return target.Type == corev1.ServiceTypeNodePort || target.Type == corev1.ServiceTypeLoadBalancer
}

func shouldPreserveHealthCheckNodePort(target *corev1.ServiceSpec) bool {
	return target.Type == corev1.ServiceTypeLoadBalancer &&
		target.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal
}

func preserveServiceNodePorts(target []corev1.ServicePort, allocated []corev1.ServicePort) {
	nodePorts := map[string]int32{}
	for _, port := range allocated {
		if port.NodePort == 0 {
			continue
		}
		nodePorts[servicePortKey(port)] = port.NodePort
	}
	for i := range target {
		if nodePort := nodePorts[servicePortKey(target[i])]; nodePort != 0 {
			target[i].NodePort = nodePort
		}
	}
}

func servicePortKey(port corev1.ServicePort) string {
	if port.Name != "" {
		return "name:" + port.Name
	}
	return fmt.Sprintf("%s:%d", port.Protocol, port.Port)
}

func (r *PgBouncerAuroraReconciler) patchPodMembership(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, nowValues ...metav1.Time) error {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return err
	}
	writer := stringSet(plan.Membership.Writer)
	reader := stringSet(plan.Membership.Reader)
	roles := instanceRoleSet(activePlanInstances(plan.Instances))
	traffic := trafficIntentSet(plan)
	now := metav1.Time{}
	if len(nowValues) > 0 {
		now = nowValues[0]
	}
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	livePods := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		updated, err := r.patchPodMembershipAdditions(ctx, &pods.Items[i], writer, reader, roles, traffic, detached)
		if err != nil {
			return err
		}
		if updated != nil {
			livePods = append(livePods, *updated)
		}
	}
	for i := range livePods {
		if err := r.patchPodMembershipExact(ctx, &livePods[i], writer, reader, roles, traffic, detached); err != nil {
			return err
		}
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) patchPodMembershipAdditions(
	ctx context.Context,
	pod *corev1.Pod,
	writer map[string]bool,
	reader map[string]bool,
	roles map[string]v1alpha1.Role,
	traffic map[string]string,
	detached map[string]bool,
) (*corev1.Pod, error) {
	var updated *corev1.Pod
	key := types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &corev1.Pod{}
		if err := r.Get(ctx, key, current); err != nil {
			if apierrors.IsNotFound(err) {
				updated = nil
				return nil
			}
			return err
		}
		instanceName := current.Labels[render.LabelInstance]
		intent := desiredPodMembershipIntent(current.Labels, instanceName, writer, reader, roles, traffic, detached)
		if (!intent.Writer || current.Labels[render.LabelWriter] == "true") &&
			(!intent.Reader || current.Labels[render.LabelReader] == "true") &&
			(!intent.Any || current.Labels[render.LabelAny] == "true") &&
			(intent.Role == "" || current.Labels[render.LabelRole] == string(intent.Role)) &&
			(intent.Traffic == "" || current.Labels[render.LabelTraffic] == intent.Traffic) {
			updated = current
			return nil
		}
		patched := current.DeepCopy()
		if patched.Labels == nil {
			patched.Labels = map[string]string{}
		}
		if intent.Writer {
			patched.Labels[render.LabelWriter] = "true"
		}
		if intent.Reader {
			patched.Labels[render.LabelReader] = "true"
		}
		if intent.Any {
			patched.Labels[render.LabelAny] = "true"
		}
		if intent.Role != "" {
			patched.Labels[render.LabelRole] = string(intent.Role)
		}
		if intent.Traffic != "" {
			patched.Labels[render.LabelTraffic] = intent.Traffic
		}
		if err := r.Patch(ctx, patched, client.MergeFrom(current)); err != nil {
			updated = nil
			return client.IgnoreNotFound(err)
		}
		updated = patched
		return nil
	})
	return updated, err
}

func (r *PgBouncerAuroraReconciler) patchPodMembershipExact(
	ctx context.Context,
	pod *corev1.Pod,
	writer map[string]bool,
	reader map[string]bool,
	roles map[string]v1alpha1.Role,
	traffic map[string]string,
	detached map[string]bool,
) error {
	key := types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &corev1.Pod{}
		if err := r.Get(ctx, key, current); err != nil {
			return client.IgnoreNotFound(err)
		}
		instanceName := current.Labels[render.LabelInstance]
		intent := desiredPodMembershipIntent(current.Labels, instanceName, writer, reader, roles, traffic, detached)
		if membershipLabelsExact(current.Labels, intent) {
			return nil
		}
		patched := current.DeepCopy()
		if patched.Labels == nil {
			patched.Labels = map[string]string{}
		}
		setBoolLabel(patched.Labels, render.LabelWriter, intent.Writer)
		setBoolLabel(patched.Labels, render.LabelReader, intent.Reader)
		setBoolLabel(patched.Labels, render.LabelAny, intent.Any)
		if intent.Role != "" {
			patched.Labels[render.LabelRole] = string(intent.Role)
		} else {
			delete(patched.Labels, render.LabelRole)
		}
		setTrafficLabel(patched.Labels, intent.Traffic)
		return client.IgnoreNotFound(r.Patch(ctx, patched, client.MergeFrom(current)))
	})
}

type podMembershipIntent struct {
	Writer  bool
	Reader  bool
	Any     bool
	Role    v1alpha1.Role
	Traffic string
}

func desiredPodMembershipIntent(labels map[string]string, instanceName string, writer map[string]bool, reader map[string]bool, roles map[string]v1alpha1.Role, traffic map[string]string, detached map[string]bool) podMembershipIntent {
	intent := podMembershipIntent{
		Writer: writer[instanceName],
		Reader: reader[instanceName],
		Role:   roles[instanceName],
	}
	if instanceName != "" {
		intent.Any = true
		intent.Traffic = render.TrafficTrueValue
	}
	if value := traffic[instanceName]; value != "" {
		intent.Traffic = value
	}
	currentRole := v1alpha1.Role(labels[render.LabelRole])
	if detached[instanceName] {
		// The instance satisfied the missing removal policy and is only
		// retained for resource cleanup. Keep the last observed role label
		// for observability but never revive Service membership from it.
		intent.Writer = false
		intent.Reader = false
		intent.Traffic = render.TrafficNoneValue
		if currentRole == v1alpha1.RoleReader || currentRole == v1alpha1.RoleWriter {
			intent.Role = currentRole
		}
		return intent
	}
	switch intent.Role {
	case v1alpha1.RoleReader:
		// role=reader is the declared topology/rollout label. member-reader is
		// traffic membership and must come from the planner, not from role alone.
	case v1alpha1.RoleWriter:
		// A writer pod only carries member-reader when Reader fallback adds
		// a temporary writer-as-reader exception.
	default:
		// Missing previous writers can have their Deployment template flipped to
		// reader before discovery returns them. Preserve that declared role label,
		// but do not revive Service membership from it.
		if currentRole == v1alpha1.RoleReader {
			intent.Role = v1alpha1.RoleReader
		}
		if currentRole == v1alpha1.RoleWriter && intent.Writer {
			intent.Role = v1alpha1.RoleWriter
		}
	}
	return intent
}

func membershipLabelsExact(labels map[string]string, intent podMembershipIntent) bool {
	return boolMembershipLabelExact(labels, render.LabelWriter, intent.Writer) &&
		boolMembershipLabelExact(labels, render.LabelReader, intent.Reader) &&
		boolMembershipLabelExact(labels, render.LabelAny, intent.Any) &&
		roleMembershipLabelExact(labels, intent.Role) &&
		trafficLabelExact(labels, intent.Traffic)
}

func boolMembershipLabelExact(labels map[string]string, key string, desired bool) bool {
	value, exists := labels[key]
	if desired {
		return exists && value == "true"
	}
	return !exists
}

func roleMembershipLabelExact(labels map[string]string, desired v1alpha1.Role) bool {
	value, exists := labels[render.LabelRole]
	if desired != "" {
		return exists && value == string(desired)
	}
	return !exists
}

func trafficLabelExact(labels map[string]string, desired string) bool {
	value, exists := labels[render.LabelTraffic]
	if desired != "" {
		return exists && value == desired
	}
	return !exists
}

func instanceRoleSet(instances []domain.InstancePlan) map[string]v1alpha1.Role {
	out := make(map[string]v1alpha1.Role, len(instances))
	for _, instance := range instances {
		if instance.Name != "" {
			out[instance.Name] = instance.Role
		}
	}
	return out
}

func trafficIntentSet(plan planner.Output) map[string]string {
	out := make(map[string]string, len(plan.Instances))
	forceTrue := stringSet(plan.TrafficForceTrue)
	forceFalse := stringSet(plan.TrafficForceFalse)
	forceNone := stringSet(plan.TrafficForceNone)
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Name == "" {
			continue
		}
		if forceNone[instance.Name] {
			out[instance.Name] = render.TrafficNoneValue
			continue
		}
		if forceFalse[instance.Name] {
			out[instance.Name] = render.TrafficFalseValue
			continue
		}
		switch instance.Role {
		case v1alpha1.RoleWriter:
			out[instance.Name] = render.TrafficTrueValue
		case v1alpha1.RoleReader:
			if forceTrue[instance.Name] || (instance.Healthy && instance.ReadyReplicas > 0) {
				out[instance.Name] = render.TrafficTrueValue
			} else {
				out[instance.Name] = render.TrafficFalseValue
			}
		}
	}
	for name := range forceFalse {
		if name != "" && out[name] == "" && !forceNone[name] {
			out[name] = render.TrafficFalseValue
		}
	}
	for name := range forceNone {
		if name != "" {
			out[name] = render.TrafficNoneValue
		}
	}
	return out
}

func activePlanInstances(instances []domain.InstancePlan) []domain.InstancePlan {
	out := make([]domain.InstancePlan, 0, len(instances))
	for _, instance := range instances {
		if instance.Disabled {
			continue
		}
		out = append(out, instance)
	}
	return out
}

// trafficDetachedInstancesAt returns instances that satisfied the missing
// removal policy and are only retained for resource cleanup.
// removedInstanceRetention preserves resources, not traffic membership, so
// these instances must not hold Writer/Reader Service membership labels.
// Instances present in the current plan are excluded so a reappeared
// instance regains membership through the regular active-plan path.
// missingInstances must be the slice computed by the current reconcile (not
// resource.Status.MissingInstances) so detachment applies in the same
// reconcile that crosses the threshold.
func trafficDetachedInstancesAt(resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) map[string]bool {
	return instanceLifecycleStateFor(resource, plan, missingInstances, now).TrafficDetached
}

func instanceDisabled(spec v1alpha1.PgBouncerSpec, instanceName string) bool {
	for _, override := range spec.InstanceOverrides {
		if override.Name == instanceName && override.Enabled != nil && !*override.Enabled {
			return true
		}
	}
	return false
}

func stringSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

func setBoolLabel(labels map[string]string, key string, value bool) {
	if value {
		labels[key] = "true"
		return
	}
	delete(labels, key)
}

func setTrafficLabel(labels map[string]string, value string) {
	if value == "" {
		delete(labels, render.LabelTraffic)
		return
	}
	labels[render.LabelTraffic] = value
}

func (r *PgBouncerAuroraReconciler) updateStatus(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	plan planner.Output,
	missingInstances []v1alpha1.MissingInstanceStatus,
	discoveryRan bool,
	discoveryFailed bool,
	monitorRan bool,
	monitorErr string,
	now metav1.Time,
) error {
	key := types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		fresh := &v1alpha1.PgBouncerAurora{}
		if err := r.getFreshResource(ctx, key, fresh); err != nil {
			return err
		}
		beforeStatus := hashObject(fresh.Status)
		previousConditions := fresh.Status.Conditions
		fresh.Status.ObservedGeneration = resource.Generation
		discoveryStatusIsNewer := fresh.Status.LastDiscoveryTime != nil && fresh.Status.LastDiscoveryTime.After(now.Time)
		monitorStatusIsNewer := fresh.Status.LastMonitorTime != nil && fresh.Status.LastMonitorTime.After(now.Time)
		if discoveryRan && !discoveryStatusIsNewer {
			fresh.Status.LastDiscoveryTime = &now
			if discoveryFailed {
				fresh.Status.ConsecutiveDiscoveryFailures = resource.Status.ConsecutiveDiscoveryFailures + 1
			} else {
				fresh.Status.ConsecutiveDiscoveryFailures = 0
			}
		}
		if monitorRan && !monitorStatusIsNewer {
			fresh.Status.LastMonitorTime = &now
		}
		if discovery.Trusted && discoveryRan && !discoveryStatusIsNewer {
			fresh.Status.LastKnownTopology.Instances = topologyStatus(discovery.Instances)
			fresh.Status.MissingInstances = missingInstances
			fresh.Status.TopologyHash = hashObject(fresh.Status.LastKnownTopology.Instances)
		}
		if discovery.Trusted && !discoveryRan && hashObject(fresh.Status.MissingInstances) != hashObject(missingInstances) {
			fresh.Status.MissingInstances = missingInstances
		}
		fresh.Status.FailoverWindow = effectiveFailoverWindowStatus(fresh.Status.FailoverWindow, resource, discovery, plan, missingInstances, now)
		if !plan.Frozen && ((monitorRan && !monitorStatusIsNewer) || len(fresh.Status.Instances) == 0) {
			fresh.Status.Instances = instanceStatus(plan.Instances)
		}
		if !monitorStatusIsNewer {
			fresh.Status.ServiceSummary = serviceSummaryStatus(resource, plan)
		}
		if !plan.Frozen {
			membersChanged := membershipChanged(fresh.Status.LastAppliedMembership.Writer, plan.Membership.Writer) ||
				membershipChanged(fresh.Status.LastAppliedMembership.Reader, plan.Membership.Reader)
			if membersChanged || fresh.Status.LastAppliedTime == nil {
				fresh.Status.LastAppliedTime = &now
			}
			if membersChanged {
				fresh.Status.LastAppliedMembership.Writer = cloneStrings(plan.Membership.Writer)
				fresh.Status.LastAppliedMembership.Reader = cloneStrings(plan.Membership.Reader)
			}
		}
		fresh.Status.MembershipHash = hashObject(fresh.Status.LastAppliedMembership)
		// The monitor job owns the MonitorSucceeded condition in
		// schedule-driven mode. A reconcile that did not run the monitor must
		// not overwrite a recorded failure with monitorErr=="" - carry the
		// recorded failure into the recomputation so MonitorSucceeded and the
		// monitor contribution to Degraded stay consistent until the monitor
		// job itself records a success.
		effectiveMonitorErr := monitorErr
		if !monitorRan {
			if recorded := recordedMonitorError(previousConditions); recorded != "" {
				effectiveMonitorErr = recorded
			}
		}
		fresh.Status.Conditions = conditionsFor(resource, previousConditions, discovery, plan, effectiveMonitorErr, now)
		if beforeStatus == hashObject(fresh.Status) {
			return nil
		}
		return r.Status().Update(ctx, fresh)
	})
}

// recordedMonitorError returns the failure message recorded by the monitor
// job in the MonitorSucceeded condition, or "" when the last recorded
// monitor run succeeded.
func recordedMonitorError(conditions []metav1.Condition) string {
	for _, condition := range conditions {
		if condition.Type != "MonitorSucceeded" {
			continue
		}
		if condition.Status != metav1.ConditionFalse {
			return ""
		}
		if condition.Message != "" {
			return condition.Message
		}
		return condition.Reason
	}
	return ""
}

func hashObject(value any) string {
	payload, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func missingInstancesFor(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, discoveryRan bool, now metav1.Time) []v1alpha1.MissingInstanceStatus {
	if !discovery.Trusted || !discoveryRan {
		return cloneMissingInstances(resource.Status.MissingInstances)
	}
	current := discoveredInstanceSet(discovery.Instances)
	currentTopology := discoveredTopologyStatus(discovery.Instances)
	currentRDSDeleting := discoveredRDSDeletingReaders(discovery)
	existing := map[string]v1alpha1.MissingInstanceStatus{}
	candidates := map[string]bool{}
	previous := map[string]v1alpha1.InstanceTopologyStatus{}
	for _, topology := range resource.Status.LastKnownTopology.Instances {
		if topology.InstanceName != "" {
			previous[topology.InstanceName] = topology
		}
	}
	for _, missing := range resource.Status.MissingInstances {
		if missing.InstanceName == "" {
			continue
		}
		if current[missing.InstanceName] && !retainCurrentMissingInstance(resource, discovery, missing, currentRDSDeleting[missing.InstanceName]) {
			continue
		}
		existing[missing.InstanceName] = missing
		candidates[missing.InstanceName] = true
	}
	for name := range currentRDSDeleting {
		candidates[name] = true
	}
	for _, topology := range resource.Status.LastKnownTopology.Instances {
		if topology.InstanceName == "" || current[topology.InstanceName] {
			continue
		}
		candidates[topology.InstanceName] = true
	}

	names := make([]string, 0, len(candidates))
	for name := range candidates {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]v1alpha1.MissingInstanceStatus, 0, len(names))
	for _, name := range names {
		item := existing[name]
		item.InstanceName = name
		if topology, ok := currentTopology[name]; ok {
			item = mergeMissingInstanceTopology(item, topology)
		} else if topology, ok := previous[name]; ok {
			item = mergeMissingInstanceTopology(item, topology)
		}
		item.MissingCount++
		if currentRDSDeleting[name] {
			item.Reason = v1alpha1.MissingInstanceReasonRDSDeleting
			if item.MissingCount < missingDebounceThreshold(resource) {
				item.MissingCount = missingDebounceThreshold(resource)
			}
		}
		if shouldBypassMissingDebounceWithRDSMetadata(discovery, previous[name]) && item.MissingCount < missingDebounceThreshold(resource) {
			item.MissingCount = missingDebounceThreshold(resource)
		}
		if item.FirstMissingTime == nil {
			item.FirstMissingTime = cloneTime(now)
		}
		item.LastMissingTime = cloneTime(now)
		out = append(out, item)
	}
	return out
}

func discoveredTopologyStatus(instances []domain.InstanceObservation) map[string]v1alpha1.InstanceTopologyStatus {
	out := make(map[string]v1alpha1.InstanceTopologyStatus, len(instances))
	for _, instance := range instances {
		if instance.Name == "" {
			continue
		}
		out[instance.Name] = v1alpha1.InstanceTopologyStatus{
			InstanceName:     instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
		}
	}
	return out
}

func discoveredRDSDeletingReaders(discovery domain.DiscoveryResult) map[string]bool {
	out := map[string]bool{}
	if !discovery.RDSMetadataFresh {
		return out
	}
	for _, instance := range discovery.Instances {
		if instance.Name == "" || instance.Role != domain.RoleReader {
			continue
		}
		status, found := rdsMetadataStatus(discovery.RDSMetadata, instance.Name)
		if found && strings.EqualFold(strings.TrimSpace(status), "deleting") {
			out[instance.Name] = true
		}
	}
	return out
}

func retainCurrentMissingInstance(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, missing v1alpha1.MissingInstanceStatus, currentRDSDeleting bool) bool {
	if missing.Reason != v1alpha1.MissingInstanceReasonRDSDeleting || missing.MissingCount < missingDebounceThreshold(resource) {
		return false
	}
	if currentRDSDeleting {
		return true
	}
	if !discovery.RDSMetadataFresh {
		return true
	}
	status, found := rdsMetadataStatus(discovery.RDSMetadata, missing.InstanceName)
	if !found {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(status), "deleting")
}

func shouldBypassMissingDebounceWithRDSMetadata(discovery domain.DiscoveryResult, topology v1alpha1.InstanceTopologyStatus) bool {
	if topology.InstanceName == "" || topology.Role != v1alpha1.RoleReader || !discovery.RDSMetadataFresh {
		return false
	}
	status, found := rdsMetadataStatus(discovery.RDSMetadata, topology.InstanceName)
	if !found {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(status), "deleting")
}

func rdsMetadataStatus(items []domain.RDSMetadataObservation, instanceName string) (string, bool) {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item.Status, true
		}
	}
	return "", false
}

func mergeMissingInstanceTopology(item v1alpha1.MissingInstanceStatus, topology v1alpha1.InstanceTopologyStatus) v1alpha1.MissingInstanceStatus {
	if item.Endpoint == "" {
		item.Endpoint = topology.Endpoint
	}
	if item.Port == 0 {
		item.Port = topology.Port
	}
	if item.Role == "" {
		item.Role = topology.Role
	}
	if item.AvailabilityZone == "" {
		item.AvailabilityZone = topology.AvailabilityZone
	}
	if item.DbiResourceId == "" {
		item.DbiResourceId = topology.DbiResourceId
	}
	return item
}

func discoveredInstanceSet(instances []domain.InstanceObservation) map[string]bool {
	out := make(map[string]bool, len(instances))
	for _, instance := range instances {
		if instance.Name != "" {
			out[instance.Name] = true
		}
	}
	return out
}

func topologyStatus(instances []domain.InstanceObservation) []v1alpha1.InstanceTopologyStatus {
	out := make([]v1alpha1.InstanceTopologyStatus, 0, len(instances))
	for _, instance := range instances {
		out = append(out, v1alpha1.InstanceTopologyStatus{
			InstanceName:     instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
		})
	}
	return out
}

func instanceStatus(instances []domain.InstancePlan) []v1alpha1.InstanceStatus {
	out := make([]v1alpha1.InstanceStatus, 0, len(instances))
	for _, instance := range instances {
		out = append(out, v1alpha1.InstanceStatus{
			InstanceName:         instance.Name,
			Endpoint:             instance.Endpoint,
			Port:                 instance.Port,
			Role:                 instance.Role,
			AvailabilityZone:     instance.AvailabilityZone,
			DbiResourceId:        instance.DbiResourceId,
			Disabled:             instance.Disabled,
			Healthy:              instance.Healthy,
			DesiredReplicas:      instance.Replicas,
			ReadyReplicas:        instance.ReadyReplicas,
			ConsecutiveFailures:  instance.ConsecutiveFailures,
			ConsecutiveSuccesses: instance.ConsecutiveSuccesses,
			FailureKind:          instance.FailureKind,
			Reason:               instance.Reason,
		})
	}
	return out
}

func serviceSummaryStatus(resource *v1alpha1.PgBouncerAurora, plan planner.Output) v1alpha1.ServiceSummaryStatus {
	activeInstances := activePlanInstances(plan.Instances)
	traffic := trafficIntentSet(plan)
	return v1alpha1.ServiceSummaryStatus{
		Writer: roleServiceSummary(resource, activeInstances, plan.Membership.Writer, traffic, v1alpha1.RoleWriter),
		Reader: roleServiceSummary(resource, activeInstances, readerServiceMembers(plan, activeInstances, traffic), traffic, v1alpha1.RoleReader),
	}
}

func readerServiceMembers(plan planner.Output, instances []domain.InstancePlan, traffic map[string]string) []string {
	if plan.ReaderServiceMode != planner.ReaderServiceModeFallbackAny {
		return cloneStrings(plan.Membership.Reader)
	}
	out := make([]string, 0, len(instances))
	for _, instance := range instances {
		if instance.Name == "" || !trafficEligibleForService(traffic[instance.Name]) {
			continue
		}
		out = append(out, instance.Name)
	}
	sort.Strings(out)
	return out
}

func roleServiceSummary(resource *v1alpha1.PgBouncerAurora, instances []domain.InstancePlan, members []string, traffic map[string]string, role v1alpha1.Role) v1alpha1.RoleServiceSummaryStatus {
	summary := v1alpha1.RoleServiceSummaryStatus{
		ServiceName: serviceNameForRole(resource, role),
		DesiredRole: role,
	}
	byName := make(map[string]domain.InstancePlan, len(instances))
	countedCandidates := make(map[string]struct{}, len(instances))
	for _, instance := range instances {
		byName[instance.Name] = instance
		if instance.Role != role {
			continue
		}
		countedCandidates[instance.Name] = struct{}{}
		summary.TotalCandidates++
		if instance.Healthy {
			summary.Healthy++
		} else {
			summary.Unhealthy++
		}
	}
	for _, member := range members {
		if !trafficEligibleForService(traffic[member]) {
			continue
		}
		summary.Members++
		instance, ok := byName[member]
		if !ok {
			continue
		}
		if instance.ReadyReplicas > 0 {
			summary.ReadyMembers++
		}
		if role == v1alpha1.RoleReader && instance.Role == v1alpha1.RoleWriter {
			summary.FallbackFromWriter = true
			if _, counted := countedCandidates[member]; counted {
				continue
			}
			countedCandidates[member] = struct{}{}
			summary.TotalCandidates++
			if instance.Healthy {
				summary.Healthy++
			} else {
				summary.Unhealthy++
			}
		}
	}
	return summary
}

func trafficEligibleForService(value string) bool {
	return value == "" || value == render.TrafficTrueValue
}

func serviceNameForRole(resource *v1alpha1.PgBouncerAurora, role v1alpha1.Role) string {
	spec := resource.Spec.Services.Writer
	defaultName := "writer"
	if role == v1alpha1.RoleReader {
		spec = resource.Spec.Services.Reader.ServiceRoleSpec
		defaultName = "reader"
	}
	name := spec.Name
	if name == "" {
		name = defaultName
	}
	return render.RoleServiceName(resource.Name, name)
}

func conditionsFor(resource *v1alpha1.PgBouncerAurora, previous []metav1.Condition, discovery domain.DiscoveryResult, plan planner.Output, monitorErr string, now metav1.Time) []metav1.Condition {
	discoveryStatus := metav1.ConditionFalse
	discoveryReason := "DiscoveryUntrusted"
	if discovery.Trusted {
		discoveryStatus = metav1.ConditionTrue
		discoveryReason = "DiscoveryTrusted"
	}
	monitorStatus := metav1.ConditionTrue
	monitorReason := "MonitorSucceeded"
	if monitorErr != "" {
		monitorStatus = metav1.ConditionFalse
		monitorReason = "MonitorFailed"
	}
	reconcileStatus := metav1.ConditionTrue
	reconcileReason := "Applied"
	if plan.Frozen {
		reconcileStatus = metav1.ConditionFalse
		reconcileReason = "Frozen"
	}
	frozenStatus := metav1.ConditionFalse
	frozenReason := "NotFrozen"
	frozenMessage := ""
	if plan.Frozen {
		frozenStatus = metav1.ConditionTrue
		frozenReason = "Frozen"
		frozenMessage = strings.Join(plan.Reasons, "; ")
	}
	backendHealthyStatus, backendHealthyReason, backendHealthyMessage := backendHealthyCondition(plan)
	writerReadyStatus, writerReadyReason, writerReadyMessage := roleReadyCondition(resource, plan, v1alpha1.RoleWriter)
	readerReadyStatus, readerReadyReason, readerReadyMessage := roleReadyCondition(resource, plan, v1alpha1.RoleReader)
	fallbackStatus := metav1.ConditionFalse
	fallbackReason := "ReaderNormal"
	if readerFallbackFromWriter(plan) {
		fallbackStatus = metav1.ConditionTrue
		fallbackReason = "FallbackFromWriter"
	} else if plan.ReaderFallbackSuppressed {
		fallbackReason = "SuppressedByDisabledReaders"
	}
	fallbackSuppressedStatus := metav1.ConditionFalse
	fallbackSuppressedReason := "NotSuppressed"
	if plan.ReaderFallbackSuppressed {
		fallbackSuppressedStatus = metav1.ConditionTrue
		fallbackSuppressedReason = plan.ReaderFallbackSuppressedReason
	}
	roleMismatchStatus := metav1.ConditionFalse
	roleMismatchReason := "NoRoleMismatch"
	roleMismatchMessage := roleMismatchMessage(plan)
	if roleMismatchMessage != "" {
		roleMismatchStatus = metav1.ConditionTrue
		roleMismatchReason = "RoleMismatch"
	}
	trafficTransitionStatus, trafficTransitionReason, trafficTransitionMessage := trafficTransitionCondition(discovery, plan)
	degradedStatus, degradedReason, degradedMessage := degradedCondition(
		discovery,
		plan,
		monitorErr,
		backendHealthyStatus,
		backendHealthyMessage,
		writerReadyStatus,
		writerReadyMessage,
		readerReadyStatus,
		readerReadyMessage,
		roleMismatchMessage,
	)
	return []metav1.Condition{
		conditionWithTransition(previous, "DiscoveryTrusted", discoveryStatus, discoveryReason, discovery.Reason, now),
		conditionWithTransition(previous, "MonitorSucceeded", monitorStatus, monitorReason, monitorErr, now),
		conditionWithTransition(previous, "Reconciled", reconcileStatus, reconcileReason, "", now),
		conditionWithTransition(previous, "Frozen", frozenStatus, frozenReason, frozenMessage, now),
		conditionWithTransition(previous, "BackendHealthy", backendHealthyStatus, backendHealthyReason, backendHealthyMessage, now),
		conditionWithTransition(previous, "WriterReady", writerReadyStatus, writerReadyReason, writerReadyMessage, now),
		conditionWithTransition(previous, "ReaderReady", readerReadyStatus, readerReadyReason, readerReadyMessage, now),
		conditionWithTransition(previous, "ReaderFallback", fallbackStatus, fallbackReason, "", now),
		conditionWithTransition(previous, "ReaderFallbackSuppressed", fallbackSuppressedStatus, fallbackSuppressedReason, "", now),
		conditionWithTransition(previous, "RoleMismatch", roleMismatchStatus, roleMismatchReason, roleMismatchMessage, now),
		conditionWithTransition(previous, "TrafficTransitioning", trafficTransitionStatus, trafficTransitionReason, trafficTransitionMessage, now),
		conditionWithTransition(previous, "Degraded", degradedStatus, degradedReason, degradedMessage, now),
	}
}

func trafficTransitionCondition(discovery domain.DiscoveryResult, plan planner.Output) (metav1.ConditionStatus, string, string) {
	messages := make([]string, 0)
	members := make(map[string]struct{}, len(plan.Membership.Writer)+len(plan.Membership.Reader))
	for _, name := range plan.Membership.Writer {
		members[name] = struct{}{}
	}
	for _, name := range plan.Membership.Reader {
		members[name] = struct{}{}
	}
	pending := make([]string, 0)
	for _, instance := range activePlanInstances(plan.Instances) {
		if _, ok := members[instance.Name]; ok {
			continue
		}
		if instance.Healthy && instance.ReadyReplicas > 0 {
			continue
		}
		reason := instance.Reason
		if reason == "" {
			reason = "waiting for health/readiness"
		}
		pending = append(pending, fmt.Sprintf("%s:%s", instance.Name, reason))
	}
	if len(pending) > 0 {
		sort.Strings(pending)
		messages = append(messages, fmt.Sprintf("pendingMembership=%s", strings.Join(pending, ",")))
	}
	if len(messages) == 0 {
		return metav1.ConditionFalse, "TrafficStable", ""
	}
	return metav1.ConditionTrue, "TrafficTransitioning", strings.Join(messages, "; ")
}

func backendHealthyCondition(plan planner.Output) (metav1.ConditionStatus, string, string) {
	instances := activePlanInstances(plan.Instances)
	if len(instances) == 0 {
		return metav1.ConditionFalse, "NoBackends", "no backend instances"
	}
	unhealthy := make([]string, 0)
	for _, instance := range instances {
		if instance.Healthy {
			continue
		}
		message := instance.Name
		if instance.Reason != "" {
			message = fmt.Sprintf("%s: %s", instance.Name, instance.Reason)
		}
		unhealthy = append(unhealthy, message)
	}
	if len(unhealthy) > 0 {
		return metav1.ConditionFalse, "BackendUnhealthy", strings.Join(unhealthy, "; ")
	}
	return metav1.ConditionTrue, "AllBackendsHealthy", ""
}

func roleReadyCondition(resource *v1alpha1.PgBouncerAurora, plan planner.Output, role v1alpha1.Role) (metav1.ConditionStatus, string, string) {
	members := plan.Membership.Writer
	roleName := "Writer"
	if role == v1alpha1.RoleReader {
		members = readerServiceMembers(plan, activePlanInstances(plan.Instances), trafficIntentSet(plan))
		roleName = "Reader"
	}
	if len(members) == 0 {
		if role == v1alpha1.RoleReader && plan.ReaderFallbackSuppressed {
			return metav1.ConditionFalse, "ReaderMembersDisabledByOverride", plan.ReaderFallbackSuppressedReason
		}
		return metav1.ConditionFalse, fmt.Sprintf("No%sMembers", roleName), ""
	}
	activeInstances := activePlanInstances(plan.Instances)
	instances := make(map[string]domain.InstancePlan, len(activeInstances))
	for _, instance := range activeInstances {
		instances[instance.Name] = instance
	}
	notReady := make([]string, 0)
	for _, member := range members {
		instance, ok := instances[member]
		if ok && instance.ReadyReplicas > 0 {
			return metav1.ConditionTrue, fmt.Sprintf("%sReady", roleName), ""
		}
		if ok {
			notReady = append(notReady, fmt.Sprintf("%s readyReplicas=%d", member, instance.ReadyReplicas))
			continue
		}
		notReady = append(notReady, fmt.Sprintf("%s missing from plan", member))
	}
	return metav1.ConditionFalse, fmt.Sprintf("%sPodsNotReady", roleName), strings.Join(notReady, "; ")
}

func degradedCondition(
	discovery domain.DiscoveryResult,
	plan planner.Output,
	monitorErr string,
	backendHealthyStatus metav1.ConditionStatus,
	backendHealthyMessage string,
	writerReadyStatus metav1.ConditionStatus,
	writerReadyMessage string,
	readerReadyStatus metav1.ConditionStatus,
	readerReadyMessage string,
	roleMismatchMessage string,
) (metav1.ConditionStatus, string, string) {
	reasons := make([]string, 0)
	if !discovery.Trusted {
		reason := "discovery untrusted"
		if discovery.Reason != "" {
			reason = fmt.Sprintf("%s: %s", reason, discovery.Reason)
		}
		reasons = append(reasons, reason)
	}
	if monitorErr != "" {
		reasons = append(reasons, fmt.Sprintf("monitor failed: %s", monitorErr))
	}
	if plan.Frozen {
		reasons = append(reasons, "plan frozen")
	}
	if backendHealthyStatus != metav1.ConditionTrue {
		reason := "backend unhealthy"
		if backendHealthyMessage != "" {
			reason = fmt.Sprintf("%s: %s", reason, backendHealthyMessage)
		}
		reasons = append(reasons, reason)
	}
	if writerReadyStatus != metav1.ConditionTrue {
		reason := "writer not ready"
		if writerReadyMessage != "" {
			reason = fmt.Sprintf("%s: %s", reason, writerReadyMessage)
		}
		reasons = append(reasons, reason)
	}
	if readerReadyStatus != metav1.ConditionTrue {
		reason := "reader not ready"
		if readerReadyMessage != "" {
			reason = fmt.Sprintf("%s: %s", reason, readerReadyMessage)
		}
		reasons = append(reasons, reason)
	}
	if roleMismatchMessage != "" {
		reasons = append(reasons, fmt.Sprintf("role mismatch: %s", roleMismatchMessage))
	}
	reasons = append(reasons, degradedPlanReasons(plan.Reasons)...)
	if len(reasons) == 0 {
		return metav1.ConditionFalse, "Healthy", ""
	}
	return metav1.ConditionTrue, "Degraded", strings.Join(reasons, "; ")
}

func degradedPlanReasons(planReasons []string) []string {
	reasons := make([]string, 0, len(planReasons))
	for _, reason := range planReasons {
		if strings.HasPrefix(reason, "reader fallback to writer") || strings.HasPrefix(reason, "reader fallback carried") {
			continue
		}
		reasons = append(reasons, reason)
	}
	return reasons
}

func roleMismatchMessage(plan planner.Output) string {
	messages := make([]string, 0)
	for _, instance := range activePlanInstances(plan.Instances) {
		if !strings.Contains(instance.Reason, "role mismatch") {
			continue
		}
		messages = append(messages, fmt.Sprintf("%s: %s", instance.Name, instance.Reason))
	}
	return strings.Join(messages, "; ")
}

func readerFallbackFromWriter(plan planner.Output) bool {
	if plan.ReaderServiceMode != planner.ReaderServiceModeFallbackAny {
		return false
	}
	activeInstances := activePlanInstances(plan.Instances)
	instances := make(map[string]domain.InstancePlan, len(activeInstances))
	for _, instance := range activeInstances {
		instances[instance.Name] = instance
	}
	traffic := trafficIntentSet(plan)
	for _, member := range readerServiceMembers(plan, activeInstances, traffic) {
		if instances[member].Role == v1alpha1.RoleWriter {
			return true
		}
	}
	return false
}

func conditionWithTransition(previous []metav1.Condition, conditionType string, status metav1.ConditionStatus, reason string, message string, now metav1.Time) metav1.Condition {
	condition := metav1.Condition{Type: conditionType, Status: status, Reason: reason, Message: message, LastTransitionTime: now}
	for _, old := range previous {
		if old.Type != conditionType {
			continue
		}
		if old.Status == status && old.Reason == reason && old.Message == message {
			condition.LastTransitionTime = old.LastTransitionTime
		}
		return condition
	}
	return condition
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cloneMissingInstances(in []v1alpha1.MissingInstanceStatus) []v1alpha1.MissingInstanceStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]v1alpha1.MissingInstanceStatus, len(in))
	for i := range in {
		out[i] = in[i]
		out[i].FirstMissingTime = cloneTimePtr(in[i].FirstMissingTime)
		out[i].LastMissingTime = cloneTimePtr(in[i].LastMissingTime)
	}
	return out
}

func cloneTime(value metav1.Time) *metav1.Time {
	out := value.DeepCopy()
	return out
}

func cloneTimePtr(value *metav1.Time) *metav1.Time {
	if value == nil {
		return nil
	}
	return value.DeepCopy()
}
