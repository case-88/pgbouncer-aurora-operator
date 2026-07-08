package controller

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
	applyconfig "github.com/case-88/pgbouncer-aurora-operator/internal/apply/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply/workload"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

// Migration glue between the v0.2 reconcile pipeline and the v0.3 fixed writer.
// The topology decision and its conducting (blue/green window, ack-gated writer
// switch) live in internal/topology; Kubernetes writes in apply/workload. This
// file assembles observations (green probes, source-0, blue/green inputs) and
// gathers the switch observation and executes topology.DecideSwitchActions
// (finishFixedWriter). It dissolves into internal/runtime when the pipeline moves.

// fixedWriterEnabled reports whether the v0.3 fixed writer path is active for
// this operator process. Always true in production wiring; unit tests of the
// inherited v0.2 pipeline run with it disabled.
func (r *PgBouncerAuroraReconciler) fixedWriterEnabled() bool {
	return r.FixedWriter != nil
}

// fixedWriterContext carries one reconcile pass's slot-related state between
// the pre-apply computation and the post-apply execution.
type fixedWriterContext struct {
	out       topology.Decision
	published workload.PublishedState
	acks      []observe.PodAck
	control   contract.InternalControlSecret
	tuning    topology.AgentTuning
	// bgObs is the blue/green observation the switch decision was composed
	// from. The window logic needs its raw signals (BlueWriterWriteLocked) that
	// the composed switch output does not carry.
	bgObs topology.BlueGreenObservation
	// windowActive reflects the window state at the start of the pass, which
	// is what apply-mode decisions must use: the pass that confirms a switch
	// still publishes the coordinate jump with the standard pause procedure.
	windowActive bool
}

// stripPerInstanceWriterMembership empties the plan's per-instance writer
// membership in slot mode: the Writer Service is served exclusively by the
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
// slot conducting needs and returns the slot context. The reconciler consumes
// the Decision; no other path recomputes the plan.
func (r *PgBouncerAuroraReconciler) decide(ctx context.Context, resource *v1alpha1.PgBouncerAurora, obs observation, now metav1.Time) (topology.Decision, *fixedWriterContext, error) {
	readyCounts, err := r.readyPodCounts(ctx, resource)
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
	control, err := r.FixedWriter.InternalControl(ctx, resource)
	if err != nil {
		return topology.Decision{}, nil, err
	}
	windowActive := domain.BlueGreenWindowActive(resource, now)
	tuning := resolveAgentTuning(resource)
	bgObs := r.blueGreenObservation(resource, obs)
	snapshot.CurrentWriterBackendHost = published.BackendHost
	snapshot.BlueGreenWindowActive = windowActive
	snapshot.BlueGreen = bgObs
	snapshot.AgentTuning = tuning
	out := topology.Decide(snapshot)
	return out, &fixedWriterContext{
		out:          out,
		published:    published,
		acks:         acks,
		control:      control,
		tuning:       tuning,
		bgObs:        bgObs,
		windowActive: windowActive,
	}, nil
}

// finishFixedWriter is the writer-switch executor: it gathers the observed
// state, asks topology for the decided SwitchActions (pure, in bluegreen.go),
// and runs them. All judgment lives in the pure decision; this only reads and
// writes Kubernetes. It moves into internal/runtime with the reconcile pump.
func (r *PgBouncerAuroraReconciler) finishFixedWriter(ctx context.Context, resource *v1alpha1.PgBouncerAurora, slotCtx *fixedWriterContext, obs observation, plan topology.Output, now metav1.Time, log logr.Logger) error {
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
		Decision:               slotCtx.out,
		BlueGreen:              slotCtx.bgObs,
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
		if err := r.FixedWriter.Ensure(ctx, resource, *actions.EnsureWriterBackend); err != nil {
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
func toTopologyPublished(p workload.PublishedState) topology.Published {
	return topology.Published{BackendHost: p.BackendHost, Generation: p.Generation, PublishedAt: p.PublishedAt}
}

// blueGreenObservation assembles the blue/green inputs for the composer from
// the metadata worker's cache: deployment presence, the blue->green member
// mapping (green instance endpoints as coordinates; the IP map upgrade rides
// on green monitoring later), switchover progress, and green-only members.
// SQL discovery's green-alias signal stays as the fallback when the cache
// has nothing yet.
// probeGreenMembers runs the tolerant green probe over every green member of a
// prepared blue/green deployment. Returns nil outside the prepared window
// (no cache, no state, or the switch already completed).
func (r *PgBouncerAuroraReconciler) probeGreenMembers(ctx context.Context, resource *v1alpha1.PgBouncerAurora) map[string]domain.GreenProbe {
	if r.BlueGreenCache == nil || r.Monitor == nil {
		return nil
	}
	state, ok := r.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || state.SwitchoverCompleted() || len(state.GreenMembers) == 0 {
		return nil
	}
	domainName := strings.TrimSpace(resource.Spec.Discovery.DomainName)
	port := resource.Spec.Discovery.Port
	if port == 0 {
		port = 5432
	}
	// Tier 1 — endpoint monitor: probe each green member by its name to read
	// write-readiness and discover its current IP. Dial the member's own RDS
	// port (a green cluster may listen on a non-default one the probe cannot
	// self-discover).
	greens := make([]domain.InstanceObservation, 0, len(state.GreenMembers))
	for _, member := range state.GreenMembers {
		greens = append(greens, domain.InstanceObservation{
			Name:     member,
			Endpoint: member + "." + domainName,
			Port:     greenMemberPort(state, member, port),
		})
	}
	byName := r.Monitor.ProbeGreen(ctx, resource, greens)

	// Tier 2 — IP monitor: the switch routes to the discovered IP directly, so
	// verify that IP is reachable on its own before committing to it. Probe the
	// IP:port directly; if it does not answer (e.g. a network path that only
	// works by name, or verify-full TLS that rejects an IP), drop the IP so the
	// coordinate falls back to the green endpoint name.
	ipTargets := make([]domain.InstanceObservation, 0, len(byName))
	for member, probe := range byName {
		if probe.Address == "" {
			continue
		}
		ipTargets = append(ipTargets, domain.InstanceObservation{
			Name:     member,
			Endpoint: probe.Address,
			Port:     greenMemberPort(state, member, port),
		})
	}
	if len(ipTargets) > 0 {
		ipReachable := r.Monitor.ProbeGreen(ctx, resource, ipTargets)
		for member, probe := range byName {
			if probe.Address == "" {
				continue
			}
			if ip, ok := ipReachable[member]; !ok || !ip.Reachable {
				probe.Address = ""
				byName[member] = probe
			}
		}
	}
	return byName
}

// greenMemberPort returns the green member's RDS-reported port, falling back to
// the CR discovery port when RDS did not report one.
func greenMemberPort(state observe.BlueGreenState, member string, fallback int32) int32 {
	if p, ok := state.GreenMemberPorts[member]; ok && p > 0 {
		return p
	}
	return fallback
}

// probeSwitchoverStatus runs source 0 — the fast-switchover metadata function
// on the blue writer endpoint — during the prepared window. A query failure or
// zero rows leaves ok=false, the operator's signal that the null-arg approach is
// not usable here and source 1 (blue write-lock) must lead; source 0 keeps
// being checked regardless.
func (r *PgBouncerAuroraReconciler) probeSwitchoverStatus(ctx context.Context, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, log logr.Logger) switchoverSignal {
	if r.BlueGreenCache == nil || r.Monitor == nil {
		return switchoverSignal{}
	}
	state, ok := r.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || state.SwitchoverCompleted() {
		return switchoverSignal{}
	}
	writer := domain.SingleDiscoveredWriter(discovery.Instances)
	var endpoint string
	var port int32
	for _, instance := range discovery.Instances {
		if instance.Name == writer {
			endpoint, port = instance.Endpoint, instance.Port
			break
		}
	}
	if endpoint == "" {
		return switchoverSignal{}
	}
	probe, err := r.Monitor.ProbeSwitchoverMetadata(ctx, resource, endpoint, port)
	sig := switchoverSignal{queried: true}
	if err != nil {
		log.V(1).Info("source0 fast-switchover probe errored; source1 leads", "error", err)
		return sig
	}
	sig.capable = probe.Capable
	if !probe.Capable {
		// Older Aurora PG without the function: this is a clean capability gap,
		// not an alpha problem — source 1 leads.
		log.V(1).Info("source0 fast-switchover function absent; source1 leads")
		return sig
	}
	if len(probe.Rows) == 0 {
		log.V(1).Info("source0 fast-switchover returned no rows; source1 leads")
		return sig
	}
	sig.ok = true
	sig.started = observe.SwitchoverStarted(probe.Rows)
	sig.inProgress = observe.SwitchoverInProgress(probe.Rows)
	sig.completed = observe.SwitchoverCompleted(probe.Rows)
	sig.failed = observe.SwitchoverFailed(probe.Rows)
	return sig
}

func (r *PgBouncerAuroraReconciler) blueGreenObservation(resource *v1alpha1.PgBouncerAurora, obs observation) topology.BlueGreenObservation {
	observed := topology.BlueGreenObservation{
		DeploymentKnown: obs.discovery.BlueGreenAliasDetected,
	}
	if r.BlueGreenCache == nil {
		return observed
	}
	state, ok := r.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || state.SwitchoverCompleted() {
		return observed
	}
	domainName := strings.TrimSpace(resource.Spec.Discovery.DomainName)
	port := resource.Spec.Discovery.Port
	if port == 0 {
		port = 5432
	}
	observed.DeploymentKnown = true
	// Source 0 (the fast-switchover metadata function) is the primary START
	// signal; the RDS describe-cache status backs it. Either one confirms.
	observed.SwitchoverInProgress = obs.switchover.started || state.SwitchoverInProgress()

	// greenCoordinate prefers the probed VPC-internal IP (which tracks the
	// green side across the window and any mid-window re-address), and falls
	// back to the green endpoint name when the IP was not readable — the IP is
	// only valid inside the VPC, so an unprobed member routes by name.
	greenCoordinate := func(greenName string) (string, int32) {
		coordPort := greenMemberPort(state, greenName, port)
		if probe, ok := obs.greenProbes[greenName]; ok && probe.Address != "" {
			return probe.Address, coordPort
		}
		return greenName + "." + domainName, coordPort
	}

	observed.GreenEndpoints = map[string]string{}
	observed.GreenEndpointPorts = map[string]int32{}
	for blue, green := range state.PairsByBlueInstance {
		host, greenPort := greenCoordinate(green)
		observed.GreenEndpoints[blue] = host
		observed.GreenEndpointPorts[blue] = greenPort
	}

	// Old-engine detector inputs and the resume gate come from probes: the
	// green writer is the counterpart of the trusted blue writer.
	blueWriter := domain.SingleDiscoveredWriter(obs.discovery.Instances)
	if blueWriter != "" {
		if greenWriter, ok := state.PairsByBlueInstance[blueWriter]; ok {
			probe := obs.greenProbes[greenWriter]
			observed.GreenWriterProbeOK = probe.Reachable
			observed.GreenWriterReadWrite = probe.ReadWrite
		}
	}
	// The coordinated-outage confirmation must rest on observed failure, not on
	// absence of data: a missing health entry (cold cache, monitor error) or an
	// untrusted topology is not evidence that blue failed, and treating it as
	// such could affirm a switch before blue actually goes down.
	if obs.discovery.Trusted {
		if blueWriter != "" {
			observed.BlueWriterFailing = blueInstanceProbedUnhealthy(obs.health, blueWriter)
			// Source 1 condition 1: the writer is up (healthy) but read_only —
			// writes deliberately disabled, the cutover's first move.
			if writer, ok := obs.health[blueWriter]; ok && writer.Healthy && writer.ReadOnly {
				observed.BlueWriterWriteLocked = true
			}
		}
		observed.BlueReadersFailing = blueReadersAllProbedFailing(obs)
	}
	return observed
}

// blueInstanceProbedUnhealthy is true only when the instance was actually
// probed and reported unhealthy. A missing entry returns false: absence of a
// fresh probe is not evidence of failure, so it can never affirm a switch.
func blueInstanceProbedUnhealthy(health map[string]domain.HealthStatus, name string) bool {
	status, ok := health[name]
	return ok && !status.Healthy
}

// blueReadersAllProbedFailing is true when there is at least one blue reader
// and every one of them was probed and reported unhealthy. If any reader lacks
// a fresh probe result, it returns false — a coordinated outage cannot be
// affirmed on partial data.
func blueReadersAllProbedFailing(obs observation) bool {
	readers := 0
	for _, instance := range obs.discovery.Instances {
		if instance.Role != domain.RoleReader {
			continue
		}
		readers++
		if !blueInstanceProbedUnhealthy(obs.health, instance.Name) {
			return false
		}
	}
	return readers > 0
}

// readerBackendSlot decides one reader deployment's desired backend: its
// canonical instance endpoint normally, its green counterpart during a
// confirmed switch. Mode semantics mirror the writer's: a coordinate change
// is the standard pause procedure (the blue side is dying), the settle back
// to the canonical name inside the window is a plain reload, and an
// unchanged host publishes nothing at all.
func readerBackendSlot(instance domain.InstancePlan, slotCtx *fixedWriterContext, currentHost string) topology.WriterTarget {
	target := instance.Endpoint
	targetPort := instance.Port
	if slotCtx.out.BlueGreen.Confirmed {
		if green, ok := slotCtx.out.BlueGreen.Targets[instance.Name]; ok && green != "" {
			target = green
			if p, ok := slotCtx.out.BlueGreen.TargetPorts[instance.Name]; ok && p > 0 {
				targetPort = p
			}
		}
	}
	tuning := slotCtx.tuning.WithDefaults()
	slot := topology.WriterTarget{
		Known:                   true,
		Host:                    target,
		Port:                    targetPort,
		ApplyMode:               contract.ApplyModeReload,
		KillPolicy:              contract.KillPolicyActive,
		DrainMillis:             tuning.DrainMillis,
		PausePhaseTimeoutMillis: tuning.PausePhaseTimeoutMillis,
		TimeoutSeconds:          30,
	}
	if currentHost != "" && currentHost != target && !slotCtx.windowActive {
		slot.ApplyMode = contract.ApplyModePauseKillReloadResume
	}
	return slot
}

// ensureReaderDesiredConfig publishes a reader's desired ConfigMap when its
// backend coordinate or config content changed.
func (r *PgBouncerAuroraReconciler) ensureReaderDesiredConfig(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instance domain.InstancePlan, slotCtx *fixedWriterContext, log logr.Logger) error {
	name := render.InstanceResourceName(resource.Name, instance.Name)
	current, err := r.FixedWriter.DesiredConfigMapFor(ctx, resource, name)
	if err != nil {
		return err
	}
	slot := readerBackendSlot(instance, slotCtx, applyconfig.CurrentWriterBackendHost(current))
	desired, changed, err := applyconfig.BuildReaderDesiredConfigMap(resource, instance.Name, slot, slotCtx.control, current)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	log.Info("published reader desired config",
		"instance", instance.Name, "backendHost", slot.Host, "applyMode", string(slot.ApplyMode))
	return r.FixedWriter.ApplyDesiredConfigMap(ctx, resource, desired)
}

// switchoverInProgressNearExpiry reads whether the switch is still running.
// Source 0 (the function) is authoritative when available; otherwise it pulls a
// fresh describe (source 1's control-plane path) and reads the cache status.
// COMPLETED/FAILED, or a status showing nothing in flight, returns false so the
// window is allowed to close.
func (r *PgBouncerAuroraReconciler) switchoverInProgressNearExpiry(resource *v1alpha1.PgBouncerAurora, obs observation, log logr.Logger) bool {
	if obs.switchover.capable && obs.switchover.ok {
		return obs.switchover.inProgress && !obs.switchover.completed && !obs.switchover.failed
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
// it only runs after every slot agent applied the published generation, so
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
