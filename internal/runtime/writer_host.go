package runtime

import (
	"context"
	"strings"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// Migration glue between the v0.2 reconcile pipeline and the v0.3 writer.
// The topology decision and its conducting (blue/green window, ack-gated writer
// switch) live in internal/control; Kubernetes writes in apply. This
// file assembles observations (green probes, source-0, blue/green inputs) and
// gathers the switch observation and executes control.DecideSwitchActions
// (finishWriter). It dissolves into internal/runtime when the pipeline moves.

// writerEnabled reports whether the v0.3 writer path is active for
// this operator process. Always true in production wiring; unit tests of the
// inherited v0.2 pipeline run with it disabled.
func (r *PgBouncerAuroraReconciler) writerEnabled() bool {
	return r.Writer != nil
}

// writerContext carries one reconcile pass's writer state between
// the pre-apply computation and the post-apply execution.
type writerContext struct {
	out       control.Decision
	published apply.PublishedState
	acks      []observe.PodAck
	manager   contract.ManagerSecret
	tuning    control.AgentTuning
	// bgObs is the blue/green observation the switch decision was composed
	// from. The window logic needs its raw signals (BlueWriterWriteLocked) that
	// the composed switch output does not carry.
	bgObs observe.BlueGreenObservation
	// windowActive reflects the window state at the start of the pass, which
	// is what apply-mode decisions must use: the pass that confirms a switch
	// still publishes the coordinate jump with the standard pause procedure.
	windowActive bool
}

// stripPerInstanceWriterMembership empties the plan's per-instance writer
// membership in writer mode: the Writer Service is served exclusively by the
// <cr>-writer pods (whose labels are static), so per-instance pods must never
// carry member-writer or the service would route to two writer paths. The
// old writer's former reader pods consequently lose both memberships and
// drop out of traffic, which is the intended demotion behavior.
func (r *PgBouncerAuroraReconciler) stripPerInstanceWriterMembership(plan control.Output) control.Output {
	if !r.writerEnabled() {
		return plan
	}
	return control.StripPerInstanceWriterMembership(plan)
}

// decide is the Aurora topology entry: it builds the observation snapshot and
// calls control.Decide exactly once, so the reader plan, effective failover
// window, writer target, and blue/green switch come from one place. In
// writer mode it also gathers the published/ack state the switch control
// needs and returns its context. No other path recomputes the topology plan.
func (r *PgBouncerAuroraReconciler) decide(ctx context.Context, resource *v1alpha1.PgBouncerAurora, obs observation, now metav1.Time) (control.Decision, *writerContext, error) {
	readyCounts := obs.readyCounts
	if readyCounts == nil {
		var err error
		readyCounts, err = r.observer().ReadyPodCountsForDiscovery(ctx, resource, obs.discovery.Instances)
		if err != nil {
			return control.Decision{}, nil, err
		}
	}
	snapshot := control.Snapshot{
		Input: control.Input{
			Resource:         resource,
			DiscoveryTrusted: obs.discovery.Trusted,
			Discovered:       obs.discovery.Instances,
			Health:           obs.health,
			CachedHealth:     obs.cachedHealth,
			MissingInstances: obs.missing,
			RDSMetadataFresh: obs.discovery.RDSMetadataFresh,
			RDSMetadata:      obs.discovery.RDSMetadata,
			ReadyCounts:      readyCounts,
			Now:              now,
		},
	}
	if !r.writerEnabled() {
		return control.Decide(snapshot), nil, nil
	}
	published, err := r.Writer.CurrentPublished(ctx, resource)
	if err != nil {
		return control.Decision{}, nil, err
	}
	acks, err := observe.ClusterAgentAcks(ctx, r.Client, resource)
	if err != nil {
		return control.Decision{}, nil, err
	}
	compatibility := observedAgentCompatibility(acks)
	manager, err := r.Writer.ManagerSecret(ctx, resource)
	if err != nil {
		return control.Decision{}, nil, err
	}
	windowActive := domain.BlueGreenWindowActive(resource, now)
	tuning := resolveAgentTuning(resource)
	bgObs := r.observer().BlueGreenObservation(resource, obs.discovery, obs.health, obs.greenProbes, obs.switchover, obs.monitorRan)
	snapshot.CurrentWriterBackendHost = published.BackendHost
	// The published apply mode arms control's resume gate: while a
	// pause-kill-reload-hold is on the wire nothing may replace it except the
	// green writer's read-write release. Without this the gate never fires and
	// a mid-switch coordinate re-observation republishes a second hold.
	snapshot.CurrentWriterApplyMode = published.ApplyMode
	snapshot.BlueGreenWindowActive = windowActive
	snapshot.BlueGreen = bgObs
	snapshot.AgentTuning = tuning
	snapshot.Input.AgentCompatibility = compatibility
	out := control.Decide(snapshot)
	return out, &writerContext{
		out:          out,
		published:    published,
		acks:         acks,
		manager:      manager,
		tuning:       tuning,
		bgObs:        bgObs,
		windowActive: windowActive,
	}, nil
}

// finishWriter is the writer-switch executor: it gathers the observed
// state, asks control for the decided SwitchActions (pure, in bluegreen.go),
// and runs them. All judgment lives in the pure decision; this only reads and
// writes Kubernetes. It moves into internal/runtime with the reconcile pump.
func (r *PgBouncerAuroraReconciler) finishWriter(ctx context.Context, resource *v1alpha1.PgBouncerAurora, fwCtx *writerContext, obs observation, plan control.Output, agentUpgrade control.AgentUpgradePlan, now metav1.Time, log logr.Logger) error {
	acks, err := observe.ClusterAgentAcks(ctx, r.Client, resource)
	if err != nil {
		return err
	}
	published, err := r.Writer.CurrentPublished(ctx, resource)
	if err != nil {
		return err
	}
	readerPublished := map[string]control.Published{}
	for _, instance := range control.ActivePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			continue
		}
		rp, err := r.Writer.PublishedFor(ctx, resource, render.InstanceResourceName(resource.Name, instance.Name))
		if err != nil {
			return err
		}
		readerPublished[instance.Name] = toTopologyPublished(rp)
	}
	// SwitchStillInProgress backs the near-expiry window extension only and can be
	// a live describe, so probe it only in that band.
	switchInProgress := false
	if control.WindowNearExpiry(resource, now) {
		switchInProgress = r.switchoverInProgressNearExpiry(resource, obs, log)
	}

	actions := control.DecideSwitchActions(resource, control.ConductInput{
		Decision:               fwCtx.out,
		BlueGreen:              fwCtx.bgObs,
		Plan:                   plan,
		DiscoveryTrusted:       obs.discovery.Trusted,
		BlueGreenAliasDetected: obs.discovery.BlueGreenAliasDetected,
	}, control.SwitchObservation{
		Published:         toTopologyPublished(published),
		ReaderPublished:   readerPublished,
		Acks:              acks,
		SwitchInProgress:  switchInProgress,
		SwitchFailed:      fwCtx.bgObs.SwitchoverFailed,
		PodReclaimTimeout: resolvePodReclaimTimeout(resource),
	}, now)

	if actions.WindowChanged {
		resource.Status.BlueGreenWindow = actions.NextBlueGreenWindow
		if actions.WindowLog != "" {
			logging.Info(log, logging.Event{
				Summary: "blue-green window changed",
				Detail:  actions.WindowLog,
				Attrs:   []any{"reason", actions.NextBlueGreenWindow.Reason},
			})
		}
	}
	if actions.EnsureWriterBackend != nil &&
		actions.EnsureWriterBackend.CommittedPhysicalTarget != "" &&
		actions.EnsureWriterBackend.CoordinateKind != control.CoordinateCanonical &&
		resource.Status.BlueGreenWindow.ExpiresAt != nil {
		resource.Status.BlueGreenWindow.CommittedPhysicalTarget = actions.EnsureWriterBackend.CommittedPhysicalTarget
		resource.Status.BlueGreenWindow.CommittedCoordinate = actions.EnsureWriterBackend.CommittedCoordinate
		resource.Status.BlueGreenWindow.CommittedCoordinateKind = string(actions.EnsureWriterBackend.CoordinateKind)
	}
	if domain.BlueGreenSuspicionWindowActive(resource, now) {
		r.advanceBlueGreenSource1Gate(resource, now, log)
	} else if actions.RequestMetadataRefresh {
		r.requestBlueGreenRefresh(resource, "transition:"+actions.WindowLog, log)
	}
	writerImage := agentUpgrade.ImageFor(render.WriterName(resource), r.Writer.EffectiveAgentImage(resource))
	writerConfigHash := agentUpgrade.ConfigHashFor(
		render.WriterName(resource),
		render.AgentConfigurationHash(resource, r.Writer.EffectiveAgentImage(resource), render.WriterName(resource)),
	)
	applyWriterConfig := agentUpgrade.ShouldApplyConfig(render.WriterName(resource))
	writerDeploymentEnsured := false
	if actions.EnsureWriterBackend != nil {
		writerVersion := observe.MinSupportedContractVersion(observe.ForInstance(acks, render.WriterInstanceName))
		if err := r.Writer.Ensure(ctx, resource, *actions.EnsureWriterBackend, writerVersion, writerImage, writerConfigHash, applyWriterConfig); err != nil {
			return err
		}
		writerDeploymentEnsured = true
	}
	if !writerDeploymentEnsured && agentUpgrade.SelectedDeployment == render.WriterName(resource) {
		if err := r.Writer.EnsureDeployment(ctx, resource, writerImage, writerConfigHash, applyWriterConfig); err != nil {
			return err
		}
	}
	for _, podName := range actions.DeletePods {
		pod := &corev1.Pod{}
		pod.Name = podName
		pod.Namespace = resource.Namespace
		if err := r.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	if actions.DemoteFormerWriterReader {
		return r.demoteFormerReaderOfWriter(ctx, resource, log)
	}
	return nil
}

// toTopologyPublished converts the apply-layer published state to control's
// minimal view of the published topology.
func toTopologyPublished(p apply.PublishedState) control.Published {
	return control.Published{BackendHost: p.BackendHost, Generation: p.Generation, PublishedAt: p.PublishedAt}
}

// ensureReaderDesiredConfig publishes a reader's desired ConfigMap when its
// backend coordinate or config content changed. The backend target itself is
// decided in topology (DecideReaderBackend); this only writes the result.
func (r *PgBouncerAuroraReconciler) ensureReaderDesiredConfig(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instance domain.InstancePlan, fwCtx *writerContext, log logr.Logger) error {
	name := render.InstanceResourceName(resource.Name, instance.Name)
	current, err := r.Writer.DesiredConfigMapFor(ctx, resource, name)
	if err != nil {
		return err
	}
	target := control.DecideReaderBackend(instance, fwCtx.out.BlueGreen, fwCtx.tuning, fwCtx.windowActive, apply.CurrentWriterBackendHost(current))
	agentVersion := observe.MinSupportedContractVersion(observe.ForInstance(fwCtx.acks, instance.Name))
	desired, changed, err := apply.BuildReaderDesiredConfigMap(resource, instance.Name, target, fwCtx.manager, current, agentVersion)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	logging.Info(log, logging.Event{
		Summary: "reader desired config published",
		Detail:  "Reader backend target or config changed, so published a new ConfigMap generation to apply",
		Attrs:   []any{"instance", instance.Name, "backendHost", target.Host, "applyMode", string(target.ApplyMode)},
	})
	return r.Writer.ApplyDesiredConfigMap(ctx, resource, desired)
}

// switchoverInProgressNearExpiry reads whether the switch is still running.
// Source 0 (the function) is authoritative when available. Otherwise it
// enqueues one urgent describe and reads the current cache without waiting;
// missing evidence does not extend the window. COMPLETED/FAILED, or a status
// showing nothing in flight, also lets the window close.
func (r *PgBouncerAuroraReconciler) switchoverInProgressNearExpiry(resource *v1alpha1.PgBouncerAurora, obs observation, log logr.Logger) bool {
	if obs.switchover.Capable && obs.switchover.OK {
		return obs.switchover.InProgress && !obs.switchover.Completed && !obs.switchover.Failed
	}
	// Source 0 unavailable: request fresh evidence asynchronously. This pass may
	// use only an already-usable cache entry; the completion event drives another.
	phase := "near-expiry-confirmed"
	if resource.Status.BlueGreenWindow.Suspected {
		phase = "near-expiry-suspected"
	}
	r.requestBlueGreenRefresh(resource, phase, log)
	if r.BlueGreenCache == nil {
		return false
	}
	state, ok := r.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || !state.UsableForDecision() || state.RefreshFailed {
		return false
	}
	return state.SwitchoverInProgress()
}

// demoteFormerReaderOfWriter sets traffic=none on the per-instance
// deployment that belonged to the instance now serving as writer. Ack-gated:
// it only runs after every agent applied the published generation, so
// reader capacity is never reduced while the writer switch is still in
// flight.
func (r *PgBouncerAuroraReconciler) demoteFormerReaderOfWriter(ctx context.Context, resource *v1alpha1.PgBouncerAurora, log logr.Logger) error {
	writerName := domain.SingleTopologyWriter(resource.Status.LastKnownTopology.Instances)
	if writerName == "" {
		return nil
	}
	name := render.InstanceResourceName(resource.Name, writerName)
	var deployment appsv1.Deployment
	if err := r.Get(ctx, types.NamespacedName{Namespace: resource.Namespace, Name: name}, &deployment); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if deployment.Spec.Template.Labels[render.LabelTraffic] == render.TrafficNoneValue {
		return nil
	}
	logging.Info(log, logging.Event{
		Summary: "former reader demoted",
		Detail:  "Set traffic=none on the former reader deployment of the instance now promoted to writer, removing it from traffic",
		Attrs:   []any{"deployment", name, "instance", writerName},
	})
	return r.patchDeploymentTemplateRole(ctx, resource, writerName, v1alpha1.RoleReader, render.TrafficNoneValue)
}
