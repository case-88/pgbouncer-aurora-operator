// Package control turns observations into deterministic desired state and
// ordered actions. It performs no I/O. Aurora topology responses live here
// together with operational policies such as staged agent upgrades, while
// observation and execution remain in their own layers.
//
// The topology side covers failover (the writer's backend,
// DecideWriterHost), the blue/green switch (BlueGreenSwitchDesired), and the
// reader add/delete/fallback membership math, so each scenario reads in one
// place rather than being split across packages.
//
// Decide (this file) is the thin entry: it builds the reader/membership plan
// (Plan), overlays the writer target and blue/green switch, and merges them by
// priority. Priority lives here and only here:
//
//  1. A confirmed blue/green switch overrides the failover-decided writer
//     backend — during the switch window the green coordinate is the only
//     address that works, so it wins over the (dead) blue writer endpoint.
//  2. The writer target decision (DecideWriterHost) applies otherwise.
//  3. Reader membership, traffic gating, fallback, and lifecycle come from the
//     reader plan (Plan).
package control

import (
	"reflect"
	"sort"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Decide runs every Aurora topology decision against the snapshot and composes them.
// It stays thin: each response owns its own logic in its file, and Decide only
// calls them and merges by priority.
func Decide(snapshot Snapshot) Decision {
	// decidePlan builds the base membership then dispatches every topology
	// scenario in priority order (below); we take its plan and effective window.
	plan, failoverWindow := decidePlan(snapshot)
	reader := ReaderLifecycleVerdict{Plan: plan}
	if snapshot.Resource != nil {
		reader.State = InstanceLifecycleStateFor(snapshot.Resource, plan, snapshot.MissingInstances, snapshot.Now)
	}
	bgExplicit := snapshot.BlueGreen.SwitchoverInProgress || snapshot.BlueGreen.GreenWriterReadWrite
	failoverOwned := !bgExplicit && (FailoverWindowStatusActive(failoverWindow, snapshot.Now) ||
		discoveryWriterChanged(snapshot.Resource, snapshot.DiscoveryTrusted, snapshot.Discovered))
	failoverWriter := DecideWriterHost(snapshot)
	blueGreen := DecideBlueGreen(snapshot, failoverWriter, failoverOwned)
	out := Decision{
		Reader:            reader,
		Topology:          DecideTopologyTransition(snapshot.Resource, plan),
		DiscoveryTopology: DecideDiscoveryTopology(snapshot.Discovered, lastKnownTopology(snapshot.Resource)),
		FailoverWindow:    failoverWindow,
		Writer:            blueGreen.Writer,
		FailoverOwned:     failoverOwned,
		BlueGreen:         blueGreen.Switch,
	}
	return out
}

func lastKnownTopology(resource *v1alpha1.PgBouncerAurora) []v1alpha1.InstanceTopologyStatus {
	if resource == nil {
		return nil
	}
	return resource.Status.LastKnownTopology.Instances
}

// decidePlan is the plan side of Decide: it seeds the failover protection window,
// builds the plan (base membership + scenario dispatch, via Plan), then
// recomputes the window against the planned writer and replans once if it
// changed. Returns the plan and the effective window.
func decidePlan(snapshot Snapshot) (Output, v1alpha1.FailoverWindowStatus) {
	base := snapshot.Input
	if base.Resource == nil {
		return Plan(base), v1alpha1.FailoverWindowStatus{}
	}
	discovery := domain.DiscoveryResult{
		Trusted:          base.DiscoveryTrusted,
		Instances:        base.Discovered,
		RDSMetadataFresh: base.RDSMetadataFresh,
		RDSMetadata:      base.RDSMetadata,
	}
	// Scenarios read the failover window off the resource, so seed it on a
	// working copy before planning; the copy stays local to this decision.
	eff := base.Resource.DeepCopy()
	eff.Status.FailoverWindow = EffectiveFailoverWindowStatus(eff.Status.FailoverWindow, eff, discovery, Output{}, base.MissingInstances, base.Now)
	input := base
	input.Resource = eff
	plan := Plan(input)
	finalWindow := EffectiveFailoverWindowStatus(eff.Status.FailoverWindow, eff, discovery, plan, base.MissingInstances, base.Now)
	if !reflect.DeepEqual(finalWindow, eff.Status.FailoverWindow) {
		eff.Status.FailoverWindow = finalWindow
		input.Resource = eff
		plan = Plan(input)
	}
	return plan, eff.Status.FailoverWindow
}

// buildPlan assembles the base membership from the observation and then
// dispatches each topology scenario in priority order. This is the one place the
// scenario order lives; each scenario owns its logic in its own file:
//
//  1. failover        — keep one writer, stage the old one as a closed reader (failover.go)
//  2. reader delete    — preserve missing readers within retention (reader_delete.go)
//  3. reader fallback  — recovery fast-path + membership stabilization (fallback.go)
//  4. failover fastpath — promote a ready new writer immediately (failover.go)
func Plan(input Input) Output {
	out := assembleBaseMembership(input)
	if out.Frozen {
		return out
	}
	discoveredWriter := domain.SingleDiscoveredWriter(input.Discovered)
	discovery := domain.DiscoveryResult{
		Trusted:          input.DiscoveryTrusted,
		Instances:        input.Discovered,
		RDSMetadataFresh: input.RDSMetadataFresh,
		RDSMetadata:      input.RDSMetadata,
	}
	applyFailover(input.Resource, &out, discoveredWriter, input.MissingInstances, input.Now)
	preserveMissingReaderMembership(input.Resource, &out, input.MissingInstances, input.Now)
	applyReaderRecoveryFastPath(input.Resource, &out)
	stabilizeReaderMembership(input.Resource, &out, input.MissingInstances, input.CachedHealth, input.Now)
	// Apply this last: fallback stabilization may preserve or re-add a reader,
	// but a new non-serving Pod must remain outside traffic until its first ack.
	applyPendingAckTrafficGate(&out, input.AgentCompatibility)
	ApplyWriterFailoverFastPath(input.Resource, discovery, &out, input.ReadyCounts)
	return out
}

// applyPendingAckTrafficGate keeps a newly rolled reader Deployment out of
// reader traffic until its agent posts the first contract ack. Existing writer
// pods continue serving while their replacement is pending, so writer
// membership is intentionally not removed here.
func applyPendingAckTrafficGate(out *Output, compatibility AgentCompatibilityDecision) {
	if out == nil || len(compatibility.PendingAckInstances) == 0 {
		return
	}
	pending := domain.StringSet(compatibility.PendingAckInstances)
	readers := make([]string, 0, len(out.Membership.Reader))
	for _, reader := range out.Membership.Reader {
		if pending[reader] {
			out.TrafficForceNone = append(out.TrafficForceNone, reader)
			out.Reasons = append(out.Reasons, "reader traffic held for pending agent ack")
			continue
		}
		readers = append(readers, reader)
	}
	out.Membership.Reader = readers
}

// assembleBaseMembership turns one observation into the base reader/writer
// membership plan: per-instance health/readiness/lifecycle gates and the base
// Service membership, before any scenario amends it. Untrusted discovery or a
// missing resource freezes the plan at the last known-good.
func assembleBaseMembership(input Input) Output {
	out := Output{ReaderServiceMode: ReaderServiceModeNormal}
	if input.Resource == nil {
		out.Frozen = true
		out.Reasons = append(out.Reasons, "missing resource")
		return out
	}
	if !input.DiscoveryTrusted {
		out.Frozen = true
		out.Reasons = append(out.Reasons, "discovery untrusted")
		out.Instances = instancePlansFromStatus(input.Resource.Status.Instances)
		out.Membership = domain.ServiceMembership{
			Writer: domain.CloneStrings(input.Resource.Status.LastAppliedMembership.Writer),
			Reader: domain.CloneStrings(input.Resource.Status.LastAppliedMembership.Reader),
		}
		out.ReaderServiceMode = readerServiceModeFromStatus(input.Resource)
		return out
	}

	previous := previousInstanceStatus(input.Resource.Status.Instances)
	discoveredReaderCount := 0
	disabledDiscoveredReaderCount := 0
	enabledDiscoveredReaderCount := 0
	for _, observed := range input.Discovered {
		previousStatus, hadPrevious := previous[observed.Name]
		replacementToken := ""
		if observed.Role == domain.RoleReader {
			replacementToken = readerReplacementToken(input, observed.Name, previousStatus)
		}
		if physicalIdentityChanged(observed.DbiResourceId, previousStatus.DbiResourceId) {
			previousStatus = v1alpha1.InstanceStatus{}
			hadPrevious = false
		}
		if replacementToken != "" && replacementToken != previousStatus.ReplacementToken {
			previousStatus = v1alpha1.InstanceStatus{}
			hadPrevious = false
		}
		plan := domain.InstancePlan{
			InstanceObservation: observed,
			ReplacementToken:    replacementToken,
			Healthy:             false,
			Reason:              "monitor unknown",
			Replicas:            domain.DesiredReplicas(input.Resource.Spec.PgBouncer, observed.Name),
		}
		if domain.InstanceDisabled(input.Resource.Spec.PgBouncer, observed.Name) {
			if observed.Role == domain.RoleReader {
				discoveredReaderCount++
				disabledDiscoveredReaderCount++
			}
			plan.Disabled = true
			plan.Replicas = 0
			plan.PodsReady = true
			plan.Reason = "disabled by spec.pgbouncer.instanceOverrides"
			out.Instances = append(out.Instances, plan)
			continue
		}
		if observed.Role == domain.RoleReader {
			discoveredReaderCount++
			enabledDiscoveredReaderCount++
		}
		// The health verdict is the monitor's to make: probe + pod-readiness gate +
		// failure/recovery threshold debounce all live in observe. topology consumes
		// that verdict (traffic open = healthy AND ready) and does not recompute
		// health, readiness, or thresholds here.
		if input.CachedHealth {
			plan = observe.ApplyCachedHealth(plan, previousStatus)
		} else if health, ok := input.Health[observed.Name]; ok {
			plan.ProbeObserved = true
			plan.RawHealthy = health.Healthy
			plan.Healthy = health.Healthy
			plan.FailureKind = health.FailureKind
			plan.Reason = health.Reason
			plan.ReadyReplicas = health.ReadyReplicas
			plan.PodsReady = health.PodsReady
			plan.ReadOnly = health.ReadOnly
			plan.ReadOnlyKnown = health.ReadOnlyKnown
			if plan.Healthy && plan.Reason == "" {
				plan.Reason = "healthy"
			}
		}
		if !input.CachedHealth {
			// Debounce the raw PROBE result first, then apply the pod-readiness
			// gate. Gating before the debounce made a not-ready pod (whose probe
			// was still healthy) count as a probe failure, restarting the
			// recovery counter and withholding traffic for an extra
			// recoveryThreshold ticks once the pod became Ready again.
			plan = observe.ApplyMonitorThresholds(input.Resource, plan, previousStatus, hadPrevious)
			plan = observe.ApplyPodReadinessGate(plan)
		}
		out.Instances = append(out.Instances, plan)
		if readerTrafficSuppressed(input, observed) {
			out.TrafficForceNone = append(out.TrafficForceNone, observed.Name)
			out.Reasons = append(out.Reasons, "reader traffic disabled by lifecycle")
			continue
		}
		switch observed.Role {
		case domain.RoleWriter:
			out.Membership.Writer = append(out.Membership.Writer, observed.Name)
		case domain.RoleReader:
			out.Membership.Reader = append(out.Membership.Reader, observed.Name)
		}
	}

	sortInstancePlans(out.Instances)
	sort.Strings(out.Membership.Writer)
	sort.Strings(out.Membership.Reader)
	sort.Strings(out.TrafficForceNone)

	if discoveredReaderCount > 0 && enabledDiscoveredReaderCount == 0 && disabledDiscoveredReaderCount == discoveredReaderCount {
		out.ReaderFallbackSuppressed = true
		out.ReaderFallbackSuppressedReason = "AllDiscoveredReadersDisabledByOverride"
	}
	return out
}
