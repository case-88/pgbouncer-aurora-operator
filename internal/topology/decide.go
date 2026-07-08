// Package topology is the single decide layer for Aurora topology changes: it
// reads one observation snapshot and produces the whole desired state for the
// round. Every topology response lives here together — failover (the fixed
// writer's backend, DecideWriterHost), the blue/green switch
// (BlueGreenSwitchDesired), and the reader add/delete/fallback membership math
// — so the flow reads in one place rather than split across packages.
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
//     inherited v0.2 reader math (Plan) unchanged.
package topology

import (
	"reflect"
	"sort"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Decide runs every topology decision against the snapshot and composes them.
// It stays thin: each response owns its own logic in its file, and Decide only
// calls them and merges by priority.
func Decide(snapshot Snapshot) Decision {
	// decidePlan builds the base membership then dispatches every topology
	// scenario in priority order (below); we take its plan and effective window.
	plan, failoverWindow := decidePlan(snapshot)
	out := Decision{
		Planner:        plan,
		FailoverWindow: failoverWindow,
		Writer:         DecideWriterHost(snapshot),
		BlueGreen:      BlueGreenSwitchDesired(snapshot),
	}

	if out.BlueGreen.Confirmed {
		if green, blue := blueGreenWriterTarget(snapshot, out); green != "" {
			// The switch window is short and blue is already gone; jump the
			// fixed writer straight to the green coordinate with the standard
			// pause procedure — held paused, because clients released before
			// the green writer opens read-write would only collect errors.
			// The resume gate below releases it.
			tuning := snapshot.AgentTuning.WithDefaults()
			timeoutSeconds := out.Writer.TimeoutSeconds
			if timeoutSeconds == 0 {
				timeoutSeconds = 30
			}
			backendPort := out.Writer.Port
			if p, ok := out.BlueGreen.TargetPorts[blue]; ok && p > 0 {
				backendPort = p
			}
			out.Writer = WriterTarget{
				Known:                   true,
				Host:                    green,
				Port:                    backendPort,
				ApplyMode:               contract.ApplyModePauseKillReloadHold,
				KillPolicy:              contract.KillPolicyActive,
				DrainMillis:             tuning.DrainMillis,
				PausePhaseTimeoutMillis: tuning.PausePhaseTimeoutMillis,
				TimeoutSeconds:          timeoutSeconds,
			}
		}
	}
	// Resume gate: while a hold is published, nothing else may replace it.
	// The observed green writer opening read-write releases the hold with a
	// resume generation; until then the writer decision is "keep holding".
	if snapshot.CurrentWriterApplyMode == contract.ApplyModePauseKillReloadHold {
		if snapshot.BlueGreen.GreenWriterReadWrite {
			out.Writer = WriterTarget{
				Known:          true,
				Host:           snapshot.CurrentWriterBackendHost,
				ApplyMode:      contract.ApplyModeResume,
				KillPolicy:     contract.KillPolicyNone,
				TimeoutSeconds: 30,
			}
		} else {
			out.Writer = WriterTarget{}
		}
	}
	return out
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
	ApplyWriterFailoverFastPath(input.Resource, discovery, &out, input.ReadyCounts)
	return out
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
		if physicalIdentityChanged(observed.DbiResourceId, previousStatus.DbiResourceId) {
			previousStatus = v1alpha1.InstanceStatus{}
			hadPrevious = false
		}
		plan := domain.InstancePlan{
			InstanceObservation: observed,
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
			if plan.Healthy && plan.Reason == "" {
				plan.Reason = "healthy"
			}
			plan = observe.ApplyPodReadinessGate(plan)
		}
		if !input.CachedHealth {
			plan = observe.ApplyMonitorThresholds(input.Resource, plan, previousStatus, hadPrevious)
		}
		if readerPhysicalIdentityPending(input, observed, input.Now) {
			plan.Healthy = false
			plan.RawHealthy = false
			plan.Reason = "pending fresh RDS metadata"
			out.Reasons = append(out.Reasons, "reader traffic waiting for fresh RDS metadata")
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
