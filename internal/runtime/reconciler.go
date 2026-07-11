package runtime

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
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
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
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

type PgBouncerAuroraReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *k8sruntime.Scheme
	Discovery observe.Discovery
	Monitor   observe.Monitor
	Recorder  events.EventRecorder

	MaxConcurrentReconciles int
	WatchName               string
	ReconcileMinInterval    time.Duration
	ScheduleEvents          <-chan event.GenericEvent
	AgentUpgradeEvents      <-chan event.GenericEvent
	RDSMetadataRequests     chan<- RDSMetadataRefreshRequest
	MetadataCompletions     *observe.RDSMetadataCompletions
	Ownership               *OwnershipManager
	FastModeWindows         *FastModeWindowRegistry
	AgentUpgradeRuns        *AgentUpgradeRuns

	// Writer enables the v0.3 writer path when non-nil: the
	// writer role is served by <cr>-writer with the config-agent, and no
	// per-instance writer workload is rendered.
	Writer *apply.WriterApplier

	// BlueGreenCache is the metadata worker's blue/green observation shared
	// into the planner glue (read-only here).
	BlueGreenCache *observe.BlueGreenCache

	lastReconcileMu            sync.Mutex
	lastReconcileStarted       map[types.NamespacedName]time.Time
	ignoredOverrideMu          sync.Mutex
	ignoredOverrideKeySets     map[types.NamespacedName]string
	blueGreenBackendLogMu      sync.Mutex
	blueGreenBackendSnapshots  map[types.NamespacedName]blueGreenBackendSnapshot
	urgentBlueGreenRefreshGate blueGreenRefreshGate
}

const defaultMaxReconciles = 64

const agentUpgradeContinuationInterval = time.Second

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
	return r.reconcile(ctx, req, false)
}

func (r *PgBouncerAuroraReconciler) reconcileAgentUpgrade(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return r.reconcile(ctx, req, true)
}

func (r *PgBouncerAuroraReconciler) reconcile(ctx context.Context, req ctrl.Request, agentUpgradeTrigger bool) (ctrl.Result, error) {
	// This operator is single-CR scoped; ignore events for any other name so
	// multiple operators can each own a distinct CR without fighting.
	if !r.matchesWatchName(req.Name) {
		return ctrl.Result{}, nil
	}
	started := time.Now()
	log := ctrl.Log.WithName("runtime.reconcile").WithValues("namespace", req.Namespace, "cr", req.Name)
	ctx = ctrl.LoggerInto(ctx, log)
	resource := &v1alpha1.PgBouncerAurora{}
	if err := r.Get(ctx, req.NamespacedName, resource); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetReconcileThrottle(req.NamespacedName)
			r.forgetIgnoredInstanceOverridePgBouncerKeys(req.NamespacedName)
			r.AgentUpgradeRuns.Forget(req.NamespacedName)
			r.forgetBlueGreenBackendSnapshot(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	// Coalesce bursts of events (pod churn, rapid status writes) into at most one
	// pass per min-interval; requeue the remainder so nothing is dropped.
	if remaining := r.reconcileThrottleRemaining(req.NamespacedName, started); remaining > 0 {
		logging.Debug(log, logging.Event{
			Summary: "reconcile throttled",
			Detail:  "coalescing an event burst into at most one pass per min-interval; skipped this pass and requeued the remainder",
			Attrs:   []any{"remaining", remaining.String(), "reconcileMinInterval", r.reconcileMinInterval().String()},
		})
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	// The cached client can lag our own status writes; re-read from the API
	// server so throttle/claim/apply decisions run against the freshest spec and
	// status rather than a stale informer snapshot.
	if err := r.refreshResourceFromAPI(ctx, req.NamespacedName, resource); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetReconcileThrottle(req.NamespacedName)
			r.forgetIgnoredInstanceOverridePgBouncerKeys(req.NamespacedName)
			r.AgentUpgradeRuns.Forget(req.NamespacedName)
			r.forgetBlueGreenBackendSnapshot(req.NamespacedName)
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
	logging.Debug(log, logging.Event{
		Summary: "reconcile started",
		Detail:  "starting this tick's convergence pass (discover -> health -> plan -> apply -> status)",
		Attrs:   []any{"generation", resource.Generation, "observedGeneration", resource.Status.ObservedGeneration},
	})
	if r.Discovery == nil {
		return ctrl.Result{}, fmt.Errorf("discovery is required")
	}

	obs, err := r.observe(ctx, resource, now, log)
	if err != nil {
		return ctrl.Result{}, err
	}

	// One Aurora topology entry: control.Decide (via r.decide) produces the
	// reader plan, effective failover window, writer target, and blue/green
	// switch in a single pass. Agent upgrade is a separate pure control decision
	// invoked only when Scheduler marks a startup or upgrade-schedule run.
	decision, fwCtx, err := r.decide(ctx, resource, obs, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	if obs.discoveryRan && obs.discovery.Trusted && decision.DiscoveryTopology.Changed {
		logging.Info(log, logging.Event{
			Summary: "topology change detected",
			Detail:  discoveryTopologyMessage(decision.DiscoveryTopology),
			Attrs: []any{
				"instances", len(obs.discovery.Instances),
				"writer", decision.DiscoveryTopology.WriterCount,
				"reader", decision.DiscoveryTopology.ReaderCount,
			},
		})
		requestRDSMetadataRefresh(r.RDSMetadataRequests, resource, obs.discovery, resource.Status.LastKnownTopology.Instances, r.BlueGreenCache, log)
	}
	if fwCtx != nil {
		r.logBlueGreenBackendCoordinates(resource, fwCtx.bgObs, log)
	}
	resource = resource.DeepCopy()
	resource.Status.FailoverWindow = decision.FailoverWindow
	r.registerFastModeWindow(resource, now)
	topologyPlan := r.stripPerInstanceWriterMembership(decision.Reader.Plan)
	// The control layer is pure and never logs; its decision reasoning surfaces
	// here at V(1) under the decide voice so the "why" behind a writer/reader/
	// fallback/blue-green choice is visible with --zap-devel. Event-driven:
	// control records a reason only on a notable decision (Output.Reasons is
	// empty on a boring healthy tick), so this stays silent in the steady state
	// and does not spam the 100ms fast-mode window.
	decideReasons := append([]string(nil), topologyPlan.Reasons...)
	if decision.BlueGreen.Confirmed {
		decideReasons = append(decideReasons, "blue/green switch confirmed: "+decision.BlueGreen.Reason)
	}
	if len(decideReasons) > 0 {
		logging.Debug(
			ctrl.Log.WithName("control.decide").WithValues("namespace", resource.Namespace, "cr", resource.Name),
			logging.Event{
				Summary: "decision recorded",
				Detail:  strings.Join(decideReasons, "; "),
				Attrs: []any{
					"writer", decision.Writer.Host,
					"readers", formatMemberList(topologyPlan.Membership.Reader),
					"readerService", string(topologyPlan.ReaderServiceMode),
					"frozen", topologyPlan.Frozen,
				},
			},
		)
	}
	compatibility := control.AgentCompatibilityDecision{}
	compatibilityStatus := v1alpha1.AgentCompatibilityStatus{}
	if fwCtx != nil {
		compatibility = observedAgentCompatibility(fwCtx.acks)
		compatibilityStatus = agentCompatibilityStatus(compatibility)
	}
	previousCompatibilityStatus := resource.Status.AgentCompatibility
	resource.Status.AgentCompatibility = compatibilityStatus
	if fwCtx != nil {
		logAgentCompatibilityTransition(
			ctrl.Log.WithName("control.contract").WithValues("namespace", resource.Namespace, "cr", resource.Name),
			previousCompatibilityStatus,
			compatibilityStatus,
		)
	}
	retiredReaders := control.RetiredReaderPlan{Statuses: resource.Status.RetiredReaderResources}
	var managedDeployments *appsv1.DeploymentList
	if fwCtx != nil {
		managedDeployments, err = observe.ManagedDeployments(ctx, r.Client, resource)
		if err != nil {
			return ctrl.Result{}, err
		}
		retiredReaders = r.planRetiredReaders(resource, topologyPlan, fwCtx, compatibility, managedDeployments, now)
	}
	agentUpgradeProjection := agentUpgradeProjection{Status: resource.Status.AgentUpgrade}
	upgradeTopologyIdle := agentUpgradeTopologyIdle(resource, decision, now.Time)
	if agentUpgradeTrigger && upgradeTopologyIdle && r.AgentUpgradeRuns.Consume(req.NamespacedName, now.Time) {
		agentUpgradeProjection, err = r.planAgentUpgrade(ctx, resource, topologyPlan, fwCtx, managedDeployments, retiredReaders, now)
		if err != nil {
			return ctrl.Result{}, err
		}
		if agentUpgradeProjection.Status.CurrentDeployment != "" &&
			agentUpgradeProjection.Status.Phase != v1alpha1.AgentUpgradePhaseComplete {
			r.AgentUpgradeRuns.ScheduleAfter(req.NamespacedName, agentUpgradeContinuationInterval)
		}
	} else if agentUpgradeTrigger && !upgradeTopologyIdle && r.AgentUpgradeRuns.Pending(req.NamespacedName) {
		// Keep the scheduler-owned trigger alive. The next scheduler tick will
		// send another upgrade-only event after the topology window closes.
		r.AgentUpgradeRuns.ScheduleAfter(req.NamespacedName, agentUpgradeContinuationInterval)
	}
	plan := control.EnforceAgentCompatibility(topologyPlan, compatibility)
	agentUpgrade := agentUpgradeProjection.Plan
	previousAgentUpgradeStatus := resource.Status.AgentUpgrade
	if agentUpgrade.SelectedDeployment != "" {
		// Persist selection before mutating a Deployment. This closes the crash /
		// status-conflict gap that could otherwise let Smart advance twice.
		if err := r.persistAgentUpgradeIntent(ctx, resource, agentUpgradeProjection.Status); err != nil {
			return ctrl.Result{}, err
		}
	}
	if len(agentUpgrade.Reasons) > 0 && agentUpgradeLogStateChanged(previousAgentUpgradeStatus, agentUpgradeProjection.Status) {
		upgradeLog := ctrl.Log.WithName("control.upgrade").WithValues("namespace", resource.Namespace, "cr", resource.Name)
		event := logging.Event{
			Summary: "agent upgrade planned",
			Detail:  strings.Join(agentUpgrade.Reasons, "; "),
			Attrs:   agentUpgradeLogFields(agentUpgradeProjection.Status),
		}
		if agentUpgrade.FailureReason != "" {
			event.Summary = "agent upgrade blocked"
			event.Err = fmt.Errorf("%s", agentUpgrade.FailureReason)
			logging.Error(upgradeLog, event)
		} else {
			logging.Info(upgradeLog, event)
		}
	}

	missingInstances := obs.missing
	shouldApply, applyReason, applyDetail, err := r.shouldApplyPlan(ctx, resource, plan, decision.Reader, agentUpgrade, missingInstances, obs.discoveryRan, obs.monitorRan, now, retiredReaders)
	if err != nil {
		return ctrl.Result{}, err
	}
	// "plan evaluated" is a function-completion trace; the operator-facing story
	// is carried by the topology event and "apply completed" lines below.
	// Writer counts come from the semantic writer, never the apply-only
	// projection that writer mode deliberately empties.
	semanticWriter, semanticWriterKnown := writerMembershipForComparison(plan, r.writerEnabled())
	if !semanticWriterKnown {
		semanticWriter = plan.Membership.Writer
	}
	logging.Debug(log, logging.Event{
		Summary: "plan evaluated",
		Attrs: []any{
			"apply", shouldApply,
			"cause", applyReason,
			"frozen", plan.Frozen,
			"planInstances", len(plan.Instances),
			"writer", len(semanticWriter),
			"reader", len(plan.Membership.Reader),
			"missingInstances", len(missingInstances),
		},
	})
	if plan.Frozen && !conditionStatusIs(resource.Status.Conditions, "Frozen", metav1.ConditionTrue) {
		// A deliberate safety hold keeps the last known-good routing until the
		// condition that froze this plan becomes trustworthy again.
		logging.Info(log, logging.Event{
			Summary: "traffic held",
			Detail:  "holding the last known-good routing and normal CR mutation (reason: " + planReasonsMessage(plan) + ")",
			Attrs: []any{
				"writer", len(semanticWriter),
				"reader", len(plan.Membership.Reader),
			},
		})
	}
	if compatibility.Freeze {
		if err := r.ensureClaimOwner(ctx, resource, metav1.Now(), log); err != nil {
			if IsNotClaimOwner(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, err
		}
		if err := r.applyAgentUpgradeOnly(ctx, resource, agentUpgrade); err != nil {
			return ctrl.Result{}, err
		}
	} else {
		if shouldApply {
			missingInstances, err = r.applyPlan(ctx, resource, plan, decision.Reader, obs, fwCtx, agentUpgrade, decision.Topology, applyReason, applyDetail, now, log, retiredReaders)
			if err != nil {
				if IsNotClaimOwner(err) {
					return ctrl.Result{}, nil
				}
				return ctrl.Result{}, err
			}
		}
		if r.writerEnabled() {
			// Runs every round, not only on apply: publishing is idempotent (the
			// generation advances only on real change), the slot deployment must
			// exist even when the reader-side plan has nothing to do, and reader
			// desired configs must follow a blue/green switch without waiting
			// for a membership change.
			for _, instance := range activePlanInstances(plan.Instances) {
				if instance.Role == v1alpha1.RoleWriter {
					continue
				}
				if err := r.ensureReaderDesiredConfig(ctx, resource, instance, fwCtx, log); err != nil {
					return ctrl.Result{}, err
				}
			}
			if err := r.finishWriter(ctx, resource, fwCtx, obs, plan, agentUpgrade, now, log); err != nil {
				return ctrl.Result{}, err
			}
			// This pass may have spent several seconds in discovery/RDS work. Use the
			// wall clock at the end of the pass so an expired window captured at the
			// start cannot be reactivated after the scheduler already closed it.
			r.registerFastModeWindow(resource, metav1.Now())
		}
	}
	if err := r.ensureClaimOwner(ctx, resource, metav1.Now(), log); err != nil {
		if IsNotClaimOwner(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if err := r.updateStatus(ctx, resource, obs.discovery, plan, agentUpgradeProjection.Status, missingInstances, obs.discoveryRan, obs.discoveryFailed, obs.monitorRan, obs.monitorErr, now, decision, retiredReaders.Statuses); err != nil {
		logging.Error(log, logging.Event{
			Summary: "status update failed",
			Err:     err,
		})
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
	// Active agent rollouts are re-triggered by Scheduler through the dedicated
	// upgrade channel. A normal reconcile requeue must not become an upgrade
	// trigger.
	result.RequeueAfter = soonerRequeueAfter(result.RequeueAfter, rdsMetadataGateRequeueAfter(resource, metav1.Now()))
	logging.Debug(log, logging.Event{
		Summary: "reconcile completed",
		Attrs:   []any{"requeueAfter", result.RequeueAfter.String(), "duration", logging.FormatSeconds(time.Since(started))},
	})
	return result, nil
}

func (r *PgBouncerAuroraReconciler) claimOrSkip(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) (bool, error) {
	return claimOrSkipWithLog(ctx, r.Ownership, resource, now, log, "reconcile skipped: resource claimed by another operator")
}

func (r *PgBouncerAuroraReconciler) ensureClaimOwner(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) error {
	if r.Ownership == nil || !r.Ownership.Enabled() {
		return nil
	}
	if err := r.Ownership.EnsureOwner(ctx, resource, now); err != nil {
		if IsNotClaimOwner(err) {
			logging.Debug(log, logging.Event{
				Summary: "write skipped",
				Detail:  "the ownership claim for this CR moved to another operator, so this write was skipped",
				Attrs: []any{
					"operatorID", r.Ownership.OperatorID,
					"claimTTL", NormalizeOperatorClaimDuration(r.Ownership.LeaseDuration).String(),
				},
			})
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
		logging.Debug(log, logging.Event{
			Summary: "ignored override options unchanged",
			Attrs: []any{
				"keys", keys,
				"reason", "operator-handled options are global-only",
			},
		})
		return
	}
	logging.Info(log, logging.Event{
		Summary: "ignored override options",
		Attrs: []any{
			"keys", keys,
			"reason", "operator-handled options are global-only",
		},
	})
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
	if err := builder.
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: r.maxConcurrentReconciles()}).
		Complete(r); err != nil {
		return err
	}
	if r.AgentUpgradeEvents == nil {
		return nil
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("pgbounceraurora-agent-upgrade").
		WatchesRawSource(source.Channel(r.AgentUpgradeEvents, &handler.EnqueueRequestForObject{})).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: r.maxConcurrentReconciles()}).
		Complete(&agentUpgradeReconciler{parent: r})
}

type agentUpgradeReconciler struct {
	parent *PgBouncerAuroraReconciler
}

func (r *agentUpgradeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return r.parent.reconcileAgentUpgrade(ctx, req)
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
	discoveryInterval := observe.DiscoveryInterval(resource)
	monitorInterval := observe.MonitorInterval(resource)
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

func soonerRequeueAfter(current, candidate time.Duration) time.Duration {
	if candidate <= 0 || current > 0 && current <= candidate {
		return current
	}
	return candidate
}
