// The single decision entrypoint and the only place scenario priority lives.
// Decide takes one Snapshot and returns one complete Decision.
//
// Decide is an arbiter, not a scenario. Scenario files evaluate their own
// entry conditions and return verdicts; Decide reads verdict fields, merges
// by priority, and composes the final Decision.
package control

import (
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// RoleTarget is one role's complete publication outcome. Generation
// bookkeeping belongs to apply.
type RoleTarget struct {
	Publish bool
	Desired contract.Desired
}

// ObservationRequest is the scenario-neutral lane schedule shared with
// runtime. Targets are transient coordinates and never become routing facts.
type ObservationRequest = observe.ObservationRequest

// TopologyTransition is the one cross-scenario control verdict. StartedAt is
// an optional durable scenario coordinate; report owns its display timestamp.
type TopologyTransition struct {
	Scenario   v1alpha1.TransitionScenario
	Phase      string
	Reason     string
	StartedAt  time.Time
	InProgress bool
}

// Decision is the complete verdict of one pass. Runtime and apply execute it
// without recomputing scenario judgment.
type Decision struct {
	Evidence   EvidenceVerdict
	Topology   TopologyTransition
	Writer     RoleTarget
	Reader     RoleTarget
	Contract   AgentContractVerdict
	Upgrade    AgentUpgradeVerdict
	Workloads  WorkloadPlan
	Gate       GateVerdict
	Checkpoint ControlCheckpoint
	Report     v1alpha1.PgBouncerAuroraStatus
	// CheckpointEvents describe facts persisted by Checkpoint. Apply emits
	// them only after SaveControlCheckpoint succeeds.
	CheckpointEvents []logging.Event
	// Events describe the complete applied projection. Apply emits them only
	// after SaveAppliedStatus succeeds.
	Events       []logging.Event
	ReclaimPods  []ReclaimTarget
	Now          time.Time
	Observation  ObservationRequest
	RequeueAfter time.Duration
}

// Decide calls each scenario once and merges their verdicts. Pure: no clients,
// clock reads, logging, or writes.
func Decide(s observe.Snapshot) Decision {
	d := Decision{
		Now:          s.Now,
		Gate:         GateVerdict{Mode: GateClosed},
		RequeueAfter: requeueAfter(s),
	}
	if s.Resource == nil {
		return d
	}
	s = resetBlueGreenForDeployment(s)

	healthSnapshot := s
	healthSnapshot.Monitor = s.SourceMonitor
	health := DecideHealth(healthSnapshot)
	d.Contract = DecideAgentContract(s)
	d.Evidence = DecideEvidence(s)
	blueGreen := DecideBlueGreen(s, d.Evidence, health)
	if blueGreen.OwnsReader {
		health = freezeOrdinaryReaderHealth(s, health)
	}
	writer := chooseWriter(s, d.Evidence, blueGreen, health)

	// Writer owner: confirmed blue/green > failover/steady writer.
	if blueGreen.OwnsWriter && !blueGreen.Suspected {
		d.Writer = blueGreen.Target
	} else {
		d.Writer = writer.Target
	}

	readers := holdOrdinaryReaders(s)
	if !blueGreen.OwnsReader {
		keep, block := failoverReaderRules(writer)
		if block == nil && len(blueGreen.BlockReaders) > 0 {
			block = map[string]bool{}
		}
		for name := range blueGreen.BlockReaders {
			block[name] = true
		}
		readers = decideReaders(s, d.Evidence, d.Writer, keep, block, health)
	}
	readerSelected := false
	var readerEvents []logging.Event
	switch {
	case blueGreen.OwnsReader:
		// Blue/green owns readers for its entire window. A non-publishing
		// verdict is an intentional freeze, not fall-through.
		d.Reader = blueGreen.Reader
	default:
		d.Reader = readers.Target
		readerSelected = true
		readerEvents = append(readerMembershipEvents(readers), readerAdmissionEvents(s, readers)...)
		if writer.ReaderAction != FailoverReaderNone {
			d.Reader = overlayFailoverReaders(s, d.Reader, d.Writer, writer)
		}
	}

	// Report the selected topology before upgrade planning. Upgrade consumes
	// only the typed InProgress fact and never inspects scenario phases.
	fallback := chooseReaderFallback(s, d.Reader, d.Writer, writer, blueGreen)
	readerSet := reportReaderSet(readers, readerSelected && d.Reader.Publish)
	d.Topology = selectTopologyTransition(writer, readers, readerSet, blueGreen, fallback)
	d.Upgrade = decideAgentUpgrade(s, d.Contract, AgentUpgradeGate{
		TopologyTransitionInProgress: d.Topology.InProgress,
	})
	d.Workloads = d.Upgrade.Workloads
	upgradeCheckpointEvents, upgradeAppliedEvents := agentUpgradeEvents(s, d.Contract, d.Upgrade)
	d.CheckpointEvents = upgradeCheckpointEvents
	d.Events = upgradeAppliedEvents

	// Both roles always use the same negotiated contract dialect.
	if d.Contract.ActiveVersion > 0 {
		d.Writer.Desired.ContractVersion = d.Contract.ActiveVersion
		d.Reader.Desired.ContractVersion = d.Contract.ActiveVersion
	}

	reclaim, reclaimTick := decideReclaim(s)
	d.ReclaimPods = reclaim
	d.Gate = decideGate(s, d.Contract, d.Workloads)
	if applyGate(&d, d.Gate) {
		reclaimTick = 0
		// Reports describe executable intent, so a closed gate projects the
		// retained routing rather than the suppressed candidate write.
		fallback = chooseReaderFallback(s, d.Reader, d.Writer, writer, blueGreen)
		readerSet = reportReaderSet(readers, false)
		d.Topology = selectTopologyTransition(writer, readers, readerSet, blueGreen, fallback)
	}

	if d.Reader.Publish {
		d.Events = append(d.Events, readerEvents...)
	}
	d.Report = buildReport(s, d, writer, readers, blueGreen, health, fallback, readerSet)
	d.Checkpoint = buildControlCheckpoint(d.Report)
	statusEvents := reportChangeEvents(s, d.Report, writer.Suppressed)
	d.CheckpointEvents = append(d.CheckpointEvents, statusEvents.Checkpoint...)
	d.Events = append(d.Events, statusEvents.Applied...)

	d.Observation = mergeObservationRequests(
		writerObservationRequest(s.Now, writer),
		blueGreen.Observation,
	)
	d.RequeueAfter = fastestTick(d.RequeueAfter, writer.Tick, blueGreen.Tick, reclaimTick)
	d.Events = append(d.Events, reportDebugEvents(s, d)...)
	return d
}

func chooseWriter(s observe.Snapshot, evidence EvidenceVerdict, blueGreen BlueGreenVerdict, health HealthVerdict) WriterVerdict {
	if blueGreen.OwnsWriter && !blueGreen.Suspected {
		return holdFailover(s)
	}
	return decideWriter(s, evidence, health)
}

func chooseReaderFallback(s observe.Snapshot, reader, writer RoleTarget, failover WriterVerdict, blueGreen BlueGreenVerdict) v1alpha1.FallbackStatus {
	if failover.WindowOpen || blueGreen.OwnsReader {
		return v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackInactive}
	}
	return readerFallbackStatus(s, reader, writer)
}

// selectTopologyTransition applies the documented cross-scenario priority
// once. It returns control facts only; CR status timestamp preservation belongs
// to status.go.
func selectTopologyTransition(writer WriterVerdict, readers ReaderVerdict, readerSet v1alpha1.ReaderSetStatus, blueGreen BlueGreenVerdict, fallback v1alpha1.FallbackStatus) TopologyTransition {
	transition := TopologyTransition{
		Scenario: v1alpha1.TransitionNone,
		Phase:    string(v1alpha1.ReaderSetStable),
	}

	switch {
	case blueGreen.OwnsWriter && !blueGreen.Suspected:
		transition.Scenario = v1alpha1.TransitionBlueGreen
		transition.Phase = string(blueGreen.Phase)
		transition.Reason = blueGreenTransitionReason(blueGreen.Phase)
		if blueGreen.BlockedReason != "" {
			transition.Reason = blueGreen.BlockedReason
		}
		transition.StartedAt = blueGreen.SwitchedAt
		transition.InProgress = true
	case writer.Phase != v1alpha1.FailoverStable:
		transition.Scenario = v1alpha1.TransitionFailover
		transition.Phase = string(writer.Phase)
		transition.Reason = failoverTransitionReason(writer.Phase)
		transition.StartedAt = writer.SwitchedAt
		transition.InProgress = true
	case blueGreen.Suspected:
		transition.Scenario = v1alpha1.TransitionBlueGreen
		transition.Phase = string(blueGreen.Phase)
		transition.Reason = blueGreenTransitionReason(blueGreen.Phase)
		if blueGreen.BlockedReason != "" {
			transition.Reason = blueGreen.BlockedReason
		}
		transition.StartedAt = blueGreen.SwitchedAt
		transition.InProgress = true
	case fallback.Phase != v1alpha1.FallbackInactive:
		transition.Scenario = v1alpha1.TransitionReaderFallback
		transition.Phase = string(fallback.Phase)
		transition.Reason = fallbackTransitionReason(fallback.Phase)
		transition.InProgress = fallback.Phase == v1alpha1.FallbackEntering || fallback.Phase == v1alpha1.FallbackExiting
	case readerSet.Phase != v1alpha1.ReaderSetStable:
		transition.Scenario = v1alpha1.TransitionReaderSet
		transition.Phase = string(readerSet.Phase)
		transition.Reason = readerSetTransitionReason(readerSet.Phase)
		transition.InProgress = true
	}
	return transition
}

// writerObservationRequest converts an active failover tick into a full
// monitor request.
func writerObservationRequest(now time.Time, writer WriterVerdict) ObservationRequest {
	requestRDS := writer.OldWriterCheckPending && writer.Phase == v1alpha1.FailoverWaiting
	if writer.Tick <= 0 && !requestRDS {
		return ObservationRequest{}
	}
	request := ObservationRequest{}
	if writer.Tick > 0 {
		request.Monitor = observe.MonitorLaneRequest{
			ObservationLaneRequest: observationLane(now, writer.Tick),
			Scope:                  observe.MonitorScopeFull,
		}
	}
	if requestRDS {
		request.RDSImmediate = rdsImmediateLane(
			now, 0, observe.RDSImmediateCore,
			observe.RDSImmediateFailoverWriter, writer.OldWriter,
		)
	}
	return request
}

func observationLane(now time.Time, after time.Duration) observe.ObservationLaneRequest {
	return observe.ObservationLaneRequest{NotBefore: now.Add(after)}
}

func rdsImmediateLane(now time.Time, after time.Duration, scope observe.RDSImmediateScope, reason observe.RDSImmediateReason, target string) observe.RDSImmediateLaneRequest {
	return observe.RDSImmediateLaneRequest{
		ObservationLaneRequest: observationLane(now, after),
		Scope:                  scope,
		Reason:                 reason,
		Target:                 target,
	}
}

// mergeObservationRequests keeps an independent earliest due time per lane.
// Full monitor scope dominates target-only while transient targets are unioned.
func mergeObservationRequests(requests ...ObservationRequest) ObservationRequest {
	merged := ObservationRequest{}
	for _, request := range requests {
		merged.Discovery = earlierObservationLane(merged.Discovery, request.Discovery)
		merged.TargetDiscovery = earlierObservationLane(merged.TargetDiscovery, request.TargetDiscovery)
		merged.RDSImmediate = merged.RDSImmediate.Merge(request.RDSImmediate)
		if !request.Monitor.NotBefore.IsZero() {
			if merged.Monitor.NotBefore.IsZero() {
				merged.Monitor.Scope = request.Monitor.Scope
			} else if merged.Monitor.Scope != observe.MonitorScopeTargetsOnly || request.Monitor.Scope != observe.MonitorScopeTargetsOnly {
				merged.Monitor.Scope = observe.MonitorScopeFull
			}
			merged.Monitor.ObservationLaneRequest = earlierObservationLane(
				merged.Monitor.ObservationLaneRequest,
				request.Monitor.ObservationLaneRequest,
			)
		}
		if len(request.Monitor.Targets) > 0 {
			if merged.Monitor.Targets == nil {
				merged.Monitor.Targets = map[string]string{}
			}
			for name, endpoint := range request.Monitor.Targets {
				if name != "" && endpoint != "" {
					merged.Monitor.Targets[name] = endpoint
				}
			}
		}
		if merged.Monitor.FirstTarget == "" {
			merged.Monitor.FirstTarget = request.Monitor.FirstTarget
		}
	}
	return merged
}

func earlierObservationLane(current, candidate observe.ObservationLaneRequest) observe.ObservationLaneRequest {
	if current.NotBefore.IsZero() || (!candidate.NotBefore.IsZero() && candidate.NotBefore.Before(current.NotBefore)) {
		return candidate
	}
	return current
}

func fastestTick(base time.Duration, ticks ...time.Duration) time.Duration {
	fastest := base
	for _, tick := range ticks {
		if tick > 0 && tick < fastest {
			fastest = tick
		}
	}
	return fastest
}

// endpointOf resolves an instance name to a connectable endpoint.
func endpointOf(s observe.Snapshot, name string) (string, bool) {
	if name == "" {
		return "", false
	}
	if endpoint, ok := s.Discovery.Endpoints[name]; ok && endpoint != "" {
		return endpoint, true
	}
	if instance, ok := s.RDS.Instances[name]; ok && instance.Endpoint != "" {
		return instance.Endpoint, true
	}
	return "", false
}

func backendPort(s observe.Snapshot) int32 {
	if s.Discovery.Port > 0 {
		return s.Discovery.Port
	}
	if s.Resource.Spec.Discovery.Port > 0 {
		return s.Resource.Spec.Discovery.Port
	}
	return 5432
}

// desiredForRole applies the CR's pure common-to-role config merge around a
// scenario-selected host list and apply mode.
func desiredForRole(s observe.Snapshot, role string, hosts []string, mode string) contract.Desired {
	config := s.Resource.Spec.PgBouncer.ConfigForRole(role)
	if len(config.Databases) == 0 {
		config.Databases = map[string]map[string]string{"*": {}}
	}
	return contract.Desired{
		Role:         role,
		BackendHosts: append([]string(nil), hosts...),
		BackendPort:  backendPort(s),
		ApplyMode:    mode,
		Settings:     config.PgBouncer,
		Databases:    config.Databases,
		Users:        config.Users,
		Peers:        config.Peers,
	}
}

func requeueAfter(s observe.Snapshot) time.Duration {
	if s.DiscoveryInterval > 0 {
		return s.DiscoveryInterval
	}
	return 3 * time.Second
}

// Shared wire helpers. Every scenario builds its writer payloads, judges
// one-shot convergence, and copies name maps through these — so their home
// is here, not in any one scenario file.
func publishedWriterHost(s observe.Snapshot) string {
	hosts := s.Published.Writer.Desired.BackendHosts
	if len(hosts) == 0 {
		return ""
	}
	return hosts[0]
}

func reloadWriterTarget(s observe.Snapshot, host string) RoleTarget {
	return RoleTarget{
		Publish: true,
		Desired: desiredForRole(s, contract.RoleWriter, []string{host}, contract.ApplyModeReload),
	}
}

func switchWriterTarget(s observe.Snapshot, host string) RoleTarget {
	return pausedWriterTarget(s, host, contract.ApplyModeSwitch)
}

// holdWriterTarget is the blue/green jump: same as the switch but the
// agent holds the pause (no RESUME) until a resume generation releases it.
func holdWriterTarget(s observe.Snapshot, host string) RoleTarget {
	return pausedWriterTarget(s, host, contract.ApplyModeHold)
}

func pausedWriterTarget(s observe.Snapshot, host, mode string) RoleTarget {
	pause := s.Resource.Spec.Agent.PausePhaseTimeout.Duration
	if pause <= 0 {
		pause = 15 * time.Second
	}
	target := reloadWriterTarget(s, host)
	target.Desired.ApplyMode = mode
	target.Desired.DrainMillis = drainMillis(s)
	target.Desired.PausePhaseTimeoutMillis = int(pause.Milliseconds())
	target.Desired.TimeoutSeconds = 30
	return target
}

// resumeWriterTarget releases a hold: RESUME only, config untouched. The
// host rides along so the payload validates; the agent ignores it.
func resumeWriterTarget(s observe.Snapshot, host string) RoleTarget {
	target := reloadWriterTarget(s, host)
	target.Desired.ApplyMode = contract.ApplyModeResume
	return target
}

func drainMillis(s observe.Snapshot) int {
	drain := s.Resource.Spec.Agent.Drain.Duration
	if drain <= 0 {
		drain = 1500 * time.Millisecond
	}
	return int(drain.Milliseconds())
}

// isOneShot reports the pause-phase apply modes that must not be skipped
// by a coalescing ConfigMap watch — they must stay on the wire until acked
// before the next generation supersedes them.
func isOneShot(mode string) bool {
	return mode == contract.ApplyModeSwitch ||
		mode == contract.ApplyModeHold ||
		mode == contract.ApplyModeResume
}

// oneShotPending is true while a one-shot payload is on the wire but not
// yet acked by every serving Pod — the window in which normalizing it away
// would drop the pause-phase action.
func oneShotPending(published observe.RolePublished, workload observe.RoleWorkload) bool {
	return isOneShot(published.Desired.ApplyMode) && !roleWorkloadConverged(published, workload)
}

// keepPublished republishes the payload already on the wire verbatim
// (apply's dedup keeps the generation), holding a one-shot in place until
// it is acked.
func keepPublished(published observe.RolePublished) RoleTarget {
	if !published.Exists {
		return RoleTarget{}
	}
	return RoleTarget{Publish: true, Desired: published.Desired}
}

// roleWorkloadConverged is the shared completion contract for one-shot config
// commands and staged image rollouts. Exact replica and Pod counts reject the
// transient maxSurge state; every live Pod must be Ready and acknowledge the
// complete published payload, not merely its generation number.
func roleWorkloadConverged(published observe.RolePublished, workload observe.RoleWorkload) bool {
	if !published.Exists || !workload.DeploymentExists || workload.ObservedGeneration < workload.DeploymentGeneration {
		return false
	}
	desired := workload.DesiredReplicas
	if desired <= 0 || workload.UpdatedReplicas != desired ||
		workload.ReadyReplicas != desired || workload.AvailableReplicas != desired {
		return false
	}
	live := int32(0)
	for _, pod := range workload.Pods {
		if pod.Deleting {
			continue
		}
		live++
		if !pod.Ready || !pod.HasAck || !pod.Ack.ConvergedFor(published.Desired) {
			return false
		}
	}
	return live == desired
}

func copyNameMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for name, value := range in {
		out[name] = value
	}
	return out
}

// Transition vocabulary. The cross-scenario TopologyTransition lives here,
// and so do its phase sentences.
func blueGreenTransitionReason(phase v1alpha1.BlueGreenPhase) string {
	switch phase {
	case v1alpha1.BlueGreenPrepared:
		return "blue/green deployment is prepared"
	case v1alpha1.BlueGreenSuspected:
		return "blue/green switch is suspected"
	case v1alpha1.BlueGreenConfirmed:
		return "blue/green switch is confirmed"
	case v1alpha1.BlueGreenSwitching:
		return "blue/green backends are switching"
	case v1alpha1.BlueGreenSwitchingResume:
		return "blue/green backends are switching and resuming"
	case v1alpha1.BlueGreenHolding:
		return "blue/green writer is held"
	case v1alpha1.BlueGreenResuming:
		return "blue/green writer is resuming"
	case v1alpha1.BlueGreenWaiting:
		return "blue/green waits for the source writer"
	case v1alpha1.BlueGreenSettling:
		return "blue/green coordinates are settling"
	case v1alpha1.BlueGreenSettled:
		return "blue/green routing is settled"
	case v1alpha1.BlueGreenCompleted:
		return "blue/green switch completed"
	default:
		return "blue/green transition is active"
	}
}

func failoverTransitionReason(phase v1alpha1.FailoverPhase) string {
	switch phase {
	case v1alpha1.FailoverDetected:
		return "writer change awaits corroboration"
	case v1alpha1.FailoverSwitching:
		return "writer failover is switching"
	case v1alpha1.FailoverWaiting:
		return "writer failover waits for recovery"
	case v1alpha1.FailoverSettling:
		return "writer failover is settling"
	case v1alpha1.FailoverSettled:
		return "writer failover is settled"
	case v1alpha1.FailoverHeld:
		return "writer routing is held"
	default:
		return "writer failover is active"
	}
}

func fallbackTransitionReason(phase v1alpha1.FallbackPhase) string {
	switch phase {
	case v1alpha1.FallbackEntering:
		return "reader fallback is entering"
	case v1alpha1.FallbackActive:
		return "reader fallback routes to the writer"
	case v1alpha1.FallbackExiting:
		return "reader fallback is exiting"
	default:
		return "reader fallback is active"
	}
}
