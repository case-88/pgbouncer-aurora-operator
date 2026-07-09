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
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

// Migration glue between the v0.2 reconcile pipeline and the v0.3 fixed writer.
// The topology decision and its conducting (blue/green window, ack-gated writer
// switch) live in internal/topology; Kubernetes writes in apply. This
// file assembles observations (green probes, source-0, blue/green inputs) and
// gathers the switch observation and executes topology.DecideSwitchActions
// (finishFixedWriter). It dissolves into internal/runtime when the pipeline moves.

// fixedWriterEnabled reports whether the v0.3 fixed writer path is active for
// this operator process. Always true in production wiring; unit tests of the
// inherited v0.2 pipeline run with it disabled.
func (r *PgBouncerAuroraReconciler) fixedWriterEnabled() bool {
	return r.FixedWriter != nil
}

// fixedWriterContext carries one reconcile pass's fixed-writer state between
// the pre-apply computation and the post-apply execution.
type fixedWriterContext struct {
	out       topology.Decision
	published apply.PublishedState
	acks      []observe.PodAck
	manager   contract.ManagerSecret
	tuning    topology.AgentTuning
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
// membership in fixed-writer mode: the Writer Service is served exclusively by the
// <cr>-writer pods (whose labels are static), so per-instance pods must never
// carry member-writer or the service would route to two writer paths. The
// old writer's former reader pods consequently lose both memberships and
// drop out of traffic, which is the intended demotion behavior.
func (r *PgBouncerAuroraReconciler) stripPerInstanceWriterMembership(plan topology.Output) topology.Output {
	if !r.fixedWriterEnabled() {
		return plan
	}
	return topology.StripPerInstanceWriterMembership(plan)
}

// decide is the single decision entry: it builds the observation snapshot and
// calls topology.Decide exactly once, so the whole desired state (reader plan,
// effective failover window, writer target, blue/green switch) comes from one
// place. In fixed-writer mode it also gathers the published/ack/control state the
// fixed-writer conducting needs and returns its context. The reconciler consumes
// the Decision; no other path recomputes the plan.
func (r *PgBouncerAuroraReconciler) decide(ctx context.Context, resource *v1alpha1.PgBouncerAurora, obs observation, now metav1.Time) (topology.Decision, *fixedWriterContext, error) {
	readyCounts, err := r.observer().ReadyPodCounts(ctx, resource)
	if err != nil {
		return topology.Decision{}, nil, err
	}
	snapshot := topology.Snapshot{
		Input: topology.Input{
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
	if !r.fixedWriterEnabled() {
		return topology.Decide(snapshot), nil, nil
	}
	published, err := r.FixedWriter.CurrentPublished(ctx, resource)
	if err != nil {
		return topology.Decision{}, nil, err
	}
	acks, err := observe.ClusterAgentAcks(ctx, r.Client, resource)
	if err != nil {
		return topology.Decision{}, nil, err
	}
	manager, err := r.FixedWriter.ManagerSecret(ctx, resource)
	if err != nil {
		return topology.Decision{}, nil, err
	}
	windowActive := domain.BlueGreenWindowActive(resource, now)
	tuning := resolveAgentTuning(resource)
	bgObs := r.observer().BlueGreenObservation(resource, obs.discovery, obs.health, obs.greenProbes, obs.switchover)
	snapshot.CurrentWriterBackendHost = published.BackendHost
	snapshot.BlueGreenWindowActive = windowActive
	snapshot.BlueGreen = bgObs
	snapshot.AgentTuning = tuning
	out := topology.Decide(snapshot)
	return out, &fixedWriterContext{
		out:          out,
		published:    published,
		acks:         acks,
		manager:      manager,
		tuning:       tuning,
		bgObs:        bgObs,
		windowActive: windowActive,
	}, nil
}

// finishFixedWriter is the writer-switch executor: it gathers the observed
// state, asks topology for the decided SwitchActions (pure, in bluegreen.go),
// and runs them. All judgment lives in the pure decision; this only reads and
// writes Kubernetes. It moves into internal/runtime with the reconcile pump.
func (r *PgBouncerAuroraReconciler) finishFixedWriter(ctx context.Context, resource *v1alpha1.PgBouncerAurora, fwCtx *fixedWriterContext, obs observation, plan topology.Output, now metav1.Time, log logr.Logger) error {
	acks, err := observe.ClusterAgentAcks(ctx, r.Client, resource)
	if err != nil {
		return err
	}
	published, err := r.FixedWriter.CurrentPublished(ctx, resource)
	if err != nil {
		return err
	}
	readerPublished := map[string]topology.Published{}
	for _, instance := range topology.ActivePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			continue
		}
		rp, err := r.FixedWriter.PublishedFor(ctx, resource, render.InstanceResourceName(resource.Name, instance.Name))
		if err != nil {
			return err
		}
		readerPublished[instance.Name] = toTopologyPublished(rp)
	}
	// SwitchStillInProgress backs the near-expiry window extension only and can be
	// a live describe, so probe it only in that band.
	switchInProgress := false
	if topology.WindowNearExpiry(resource, now) {
		switchInProgress = r.switchoverInProgressNearExpiry(resource, obs, log)
	}

	actions := topology.DecideSwitchActions(resource, topology.ConductInput{
		Decision:               fwCtx.out,
		BlueGreen:              fwCtx.bgObs,
		Plan:                   plan,
		DiscoveryTrusted:       obs.discovery.Trusted,
		BlueGreenAliasDetected: obs.discovery.BlueGreenAliasDetected,
	}, topology.SwitchObservation{
		Published:         toTopologyPublished(published),
		ReaderPublished:   readerPublished,
		Acks:              acks,
		SwitchInProgress:  switchInProgress,
		PodReclaimTimeout: resolvePodReclaimTimeout(resource),
	}, now)

	if actions.WindowChanged {
		resource.Status.BlueGreenWindow = actions.NextBlueGreenWindow
		if actions.WindowLog != "" {
			log.Info(actions.WindowLog, "reason", actions.NextBlueGreenWindow.Reason)
		}
	}
	if actions.RequestMetadataRefresh {
		requestRDSMetadataRefreshForBlueGreenSwitch(r.RDSMetadataRequests, resource, log)
	}
	if actions.EnsureWriterBackend != nil {
		writerVersion := observe.MinSupportedContractVersion(observe.ForInstance(acks, render.FixedWriterInstanceName))
		if err := r.FixedWriter.Ensure(ctx, resource, *actions.EnsureWriterBackend, writerVersion); err != nil {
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

// toTopologyPublished converts the apply-layer published state to the topology
// switch decision's minimal view.
func toTopologyPublished(p apply.PublishedState) topology.Published {
	return topology.Published{BackendHost: p.BackendHost, Generation: p.Generation, PublishedAt: p.PublishedAt}
}

// ensureReaderDesiredConfig publishes a reader's desired ConfigMap when its
// backend coordinate or config content changed. The backend target itself is
// decided in topology (DecideReaderBackend); this only writes the result.
func (r *PgBouncerAuroraReconciler) ensureReaderDesiredConfig(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instance domain.InstancePlan, fwCtx *fixedWriterContext, log logr.Logger) error {
	name := render.InstanceResourceName(resource.Name, instance.Name)
	current, err := r.FixedWriter.DesiredConfigMapFor(ctx, resource, name)
	if err != nil {
		return err
	}
	target := topology.DecideReaderBackend(instance, fwCtx.out.BlueGreen, fwCtx.tuning, fwCtx.windowActive, apply.CurrentWriterBackendHost(current))
	agentVersion := observe.MinSupportedContractVersion(observe.ForInstance(fwCtx.acks, instance.Name))
	desired, changed, err := apply.BuildReaderDesiredConfigMap(resource, instance.Name, target, fwCtx.manager, current, agentVersion)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	log.Info("published reader desired config",
		"instance", instance.Name, "backendHost", target.Host, "applyMode", string(target.ApplyMode))
	return r.FixedWriter.ApplyDesiredConfigMap(ctx, resource, desired)
}

// switchoverInProgressNearExpiry reads whether the switch is still running.
// Source 0 (the function) is authoritative when available; otherwise it pulls a
// fresh describe (source 1's control-plane path) and reads the cache status.
// COMPLETED/FAILED, or a status showing nothing in flight, returns false so the
// window is allowed to close.
func (r *PgBouncerAuroraReconciler) switchoverInProgressNearExpiry(resource *v1alpha1.PgBouncerAurora, obs observation, log logr.Logger) bool {
	if obs.switchover.Capable && obs.switchover.OK {
		return obs.switchover.InProgress && !obs.switchover.Completed && !obs.switchover.Failed
	}
	// Source 0 unavailable: pull a fresh describe (bounded wait) before deciding.
	requestRDSMetadataRefreshForBlueGreenSwitch(r.RDSMetadataRequests, resource, log)
	if r.BlueGreenCache == nil {
		return false
	}
	state, ok := r.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || state.SwitchoverCompleted() {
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
	log.Info("demoting former reader deployment of the new writer to traffic=none",
		"deployment", name, "instance", writerName)
	return r.patchDeploymentTemplateRole(ctx, resource, writerName, v1alpha1.RoleReader, render.TrafficNoneValue)
}
