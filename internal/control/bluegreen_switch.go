// Blue/green target switch, serving, and observation requests.
package control

import (
	"slices"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// advancePendingSwitch holds a suspected window until confirmation and never
// publishes a Green route before the target facts resolve.
func advancePendingSwitch(s observe.Snapshot, evidence EvidenceVerdict, view observe.BlueGreenObservation, roles blueGreenRoles, prior v1alpha1.BlueGreenStatus, verdict BlueGreenVerdict, signals blueGreenSignals) BlueGreenVerdict {
	if prior.Phase == v1alpha1.BlueGreenConfirmed || !verdict.ConfirmedAt.IsZero() {
		verdict.Source = updateSourceWriter(s, evidence, verdict.Source)
		return switchToGreen(s, verdict, view, roles)
	}
	if prior.Phase != v1alpha1.BlueGreenSuspected {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
	}
	if blueGreenPresence(view) == blueGreenDeploymentAbsent {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
	}
	if signals.claimed || signals.greenOpen {
		verdict.Suspected = false
		verdict.Phase = v1alpha1.BlueGreenConfirmed
		verdict.ConfirmedAt = s.Now
		verdict.Source = updateSourceWriter(s, evidence, verdict.Source)
		return verdict
	}
	if metadataFuncUnsupported(s, prior.DeploymentIdentifier) {
		switch blueWriteLockState(s, verdict.Coordinates) {
		case blueWriteLockLocked, blueWriteLockUnchecked:
			verdict.Suspected = true
			verdict.Phase = v1alpha1.BlueGreenSuspected
			return verdict
		case blueWriteLockClear:
			// The exact frozen Source coordinate is writable again.
		}
	}
	return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
}

// replayGreenSwitch restores a committed one-shot when a crash happened after
// the checkpoint but before the route was published.
func replayGreenSwitch(s observe.Snapshot, roles blueGreenRoles, verdict BlueGreenVerdict) BlueGreenVerdict {
	if verdict.Phase == v1alpha1.BlueGreenSwitchingResume {
		verdict.Target = switchWriterTarget(s, verdict.Committed)
	} else {
		verdict.Target = holdWriterTarget(s, verdict.Committed)
		verdict.Phase = v1alpha1.BlueGreenSwitching
	}
	if roles.Certain {
		verdict.Reader = greenReaderTarget(s, roles, verdict.Coordinates)
	}
	if !verdict.Reader.Publish {
		verdict.Reader = keepPublished(s.Published.Reader)
	}
	return verdict
}

// changeGreenWriter moves only after the old coordinate closes and the new
// coordinate opens. It never extends the original switch deadline.
func changeGreenWriter(s observe.Snapshot, roles blueGreenRoles, verdict BlueGreenVerdict) (BlueGreenVerdict, bool) {
	nextWriter, found := targetCoordinateByLabel(verdict.Coordinates, roles.TargetWriter)
	if roles.TargetWriter == "" || !found {
		return BlueGreenVerdict{}, false
	}
	coordinate := targetWriterProposedCoordinate(nextWriter)
	if coordinate == "" || coordinate == verdict.Committed {
		return BlueGreenVerdict{}, false
	}
	// An unverified label proposes nothing. Mid-rename the new writer label
	// briefly carries only its DNS endpoint — an observation gap, not a
	// coordinate move — and entering the change machine on it backsteps the
	// window to Holding for every switchover. A real move arrives with a
	// verified active coordinate or a candidate and still passes the full
	// confirmation gate below.
	if nextWriter.Candidate == nil && nextWriter.ActiveCoordinate == "" {
		return BlueGreenVerdict{}, false
	}
	oldWriter, oldFound := targetCoordinateByHost(verdict.Coordinates, verdict.Committed)
	splitBrain := oldFound && targetWriterSplitBrain(s, oldWriter, nextWriter, coordinate)
	if splitBrain {
		verdict.BlockedReason = blueGreenBlockedSplitBrain
	}
	if !oldFound || splitBrain || !targetWriterChangeConfirmed(s, oldWriter, nextWriter, coordinate) {
		if !splitBrain {
			verdict.BlockedReason = blueGreenBlockedWriterGate
		}
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		return verdict, true
	}
	if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		return verdict, true
	}

	if nextWriter.Candidate != nil && nextWriter.Candidate.Address == coordinate {
		verdict.Coordinates, nextWriter = promoteTargetWriterCandidate(s, verdict.Coordinates, nextWriter)
		coordinate = targetCoordinateHost(nextWriter)
	}
	verdict.Target = switchWriterTarget(s, coordinate)
	if oneShotPending(s.Published.Reader, s.Workloads.Reader) {
		verdict.Reader = keepPublished(s.Published.Reader)
	} else {
		verdict.Reader = reloadReaderTarget(greenReaderTarget(s, roles, verdict.Coordinates))
		if !verdict.Reader.Publish {
			verdict.Reader = holdReaderRoute(s)
		}
	}
	verdict.CommittedWriter = nextWriter.ObservedLabel
	verdict.Committed = coordinate
	verdict.BlockedReason = ""
	verdict.Phase = v1alpha1.BlueGreenSwitchingResume
	return verdict, true
}

// serveGreen finishes every pending apply command before it may return traffic
// to the source names.
func serveGreen(s observe.Snapshot, health HealthVerdict, roles blueGreenRoles, verdict BlueGreenVerdict, signals blueGreenSignals) BlueGreenVerdict {
	if verdict.BlockedReason != "" && targetWriterGateResolved(s, roles, verdict) {
		verdict.BlockedReason = ""
	}
	verdict.Reader = chooseGreenReaders(s, roles, verdict.Coordinates)
	acked := roleWorkloadConverged(s.Published.Writer, s.Workloads.Writer)
	switch s.Published.Writer.Desired.ApplyMode {
	case contract.ApplyModeHold:
		// The checkpoint won; a later probe cannot reopen the spent HOLD.
		if verdict.Phase == v1alpha1.BlueGreenResuming {
			verdict.Target = resumeWriterTarget(s, verdict.Committed)
			return verdict
		}
		if !acked {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Phase = v1alpha1.BlueGreenHolding
			return verdict
		}
		// The HOLD ack is its own durable recovery boundary. Even when this
		// snapshot already contains a writable Green sample, RESUME belongs to
		// the next reconcile reading the saved Holding phase.
		if verdict.Phase == v1alpha1.BlueGreenSwitching {
			verdict.Phase = v1alpha1.BlueGreenHolding
			return verdict
		}
		heldFor := s.Now.Sub(verdict.SwitchedAt)
		resumeTimeout := s.BlueGreenSwitchResumeTimeout
		if resumeTimeout <= 0 {
			resumeTimeout = DefaultBlueGreenSwitchResumeTimeout
		}
		if signals.greenOpen || (!verdict.SwitchedAt.IsZero() && heldFor >= resumeTimeout) {
			verdict.Target = resumeWriterTarget(s, verdict.Committed)
			verdict.Phase = v1alpha1.BlueGreenResuming
			return verdict
		}
		verdict.Phase = v1alpha1.BlueGreenHolding
		return verdict
	case contract.ApplyModeSwitch:
		if !acked {
			verdict.Target = keepPublished(s.Published.Writer)
			if verdict.Phase != v1alpha1.BlueGreenSwitchingResume {
				verdict.Phase = v1alpha1.BlueGreenSwitching
			}
			return verdict
		}
		// The acked switch is spent: it stays on the wire as the record of
		// the executed command and the window continues below.
	case contract.ApplyModeResume:
		if !acked {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Phase = v1alpha1.BlueGreenResuming
			return verdict
		}
		// The acked resume is spent the same way.
	}

	// Only the real terminal state — SWITCHOVER_COMPLETED from the metadata
	// function or the RDS budget, or proven absence — opens the name return.
	// Names and DNS settle only after that state; traffic already flows on
	// the committed coordinates, so jumping earlier buys nothing and risks
	// reading the old world under its final names.
	if signals.completed {
		verdict.CompletionSource = terminalCompletionSource(signals, verdict.CompletionSource, "")
		return returnToSource(s, verdict, health, completionEvidenceAt(s, signals))
	}
	verdict.Target = reloadWriterTarget(s, verdict.Committed)
	verdict.Phase = v1alpha1.BlueGreenSettling
	return verdict
}

// targetWriterGateResolved clears a prior coordinate-change reason only when
// this capture directly proves the same target writer writable at the
// committed coordinate. Independent reader edges cannot resolve a writer gate.
func targetWriterGateResolved(s observe.Snapshot, roles blueGreenRoles, verdict BlueGreenVerdict) bool {
	writer, found := targetCoordinateByLabel(verdict.Coordinates, roles.TargetWriter)
	if !found || targetWriterProposedCoordinate(writer) != verdict.Committed {
		return false
	}
	for _, sample := range s.DirectEdges {
		if sample.Key.Lane != observe.DirectLaneTarget || sample.Key.Member != roles.TargetWriter {
			continue
		}
		check := sample.ProjectedCheck()
		if (sample.Endpoint == verdict.Committed || check.Address == verdict.Committed) &&
			targetWriterCheckWritable(writer, check) {
			return true
		}
	}
	return false
}

// blueGreenObservationRequest owns the scenario's cadence and scope.
// Prepared and Suspected probe the whole durable source group in one pass;
// probeGreen owns green coordinates so they are never probed twice.
func blueGreenObservationRequest(s observe.Snapshot, verdict BlueGreenVerdict) ObservationRequest {
	if verdict.Tick <= 0 {
		return ObservationRequest{}
	}
	completionObserved := blueGreenCompletionObserved(s, verdict)
	// Only the monitor lane accelerates in a window. SQL discovery keeps its
	// steady cadence: millisecond reactions ride direct probes, membership
	// and names are slow facts, and every extra discovery attempt is a fresh
	// TLS handshake by design. Target discovery has no autonomous loop, so
	// it is still requested here — at the steady pace, never the fast tick.
	request := ObservationRequest{
		Monitor: observe.MonitorLaneRequest{
			ObservationLaneRequest: observationLane(s.Now, verdict.Tick),
			Scope:                  observe.MonitorScopeFull,
		},
	}
	if verdict.Phase == v1alpha1.BlueGreenHolding {
		request.Monitor.FirstTarget = verdict.CommittedWriter
	}
	if !completionObserved {
		request.TargetDiscovery = observationLane(s.Now, steadyDiscoveryInterval(s))
	}
	if (verdict.Phase == v1alpha1.BlueGreenPrepared || verdict.Phase == v1alpha1.BlueGreenSuspected) &&
		addSourceMonitorTargets(s, verdict.Coordinates, &request) {
		return request
	}
	if completionObserved && addSourceMonitorTargets(s, nil, &request) {
		addClusterWriterProbe(s, &request)
		return request
	}
	source := verdict.Source
	if source == "" {
		source = publishedWriterHost(s)
	}
	if name := instanceNameOf(source); name != "" && source != "" {
		request.Monitor.Targets = map[string]string{name: source}
	}
	if verdict.Committed != "" {
		addClusterWriterProbe(s, &request)
	}
	return request
}

// The identity-free cluster endpoint probes in the monitor target map. A
// terminal lifecycle answer starts return checks; these probes then prove
// that both cluster endpoints reached the committed Green group. Neither
// endpoint answer can open or complete a window by itself.
const (
	clusterWriterProbeName = "cluster:writer"
	clusterReaderProbeName = "cluster:reader"
)

// steadyDiscoveryInterval is the operator's normal SQL discovery pace
// (--discovery-interval); a window never accelerates it.
func steadyDiscoveryInterval(s observe.Snapshot) time.Duration {
	if s.DiscoveryInterval > 0 {
		return s.DiscoveryInterval
	}
	return 3 * time.Second
}

// addClusterWriterProbe adds identity-free writer and reader cluster endpoint probes.
func addClusterWriterProbe(s observe.Snapshot, request *ObservationRequest) {
	if s.Resource == nil {
		return
	}
	spec := s.Resource.Spec.Discovery
	targets := map[string]string{
		clusterWriterProbeName: observe.ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain),
		clusterReaderProbeName: observe.ClusterEndpoint(spec.ClusterName, "cluster-ro", spec.EndpointDomain),
	}
	for name, endpoint := range targets {
		if endpoint == "" {
			continue
		}
		if request.Monitor.Targets == nil {
			request.Monitor.Targets = map[string]string{}
		}
		request.Monitor.Targets[name] = endpoint
	}
}

// blueGreenCompletionObserved reports whether metadata or immediate RDS supplied terminal completion evidence.
func blueGreenCompletionObserved(s observe.Snapshot, verdict BlueGreenVerdict) bool {
	if verdict.ReturnMode != "" {
		return true
	}
	if metadata := currentMetadataFuncLifecycle(s, verdict.DeploymentIdentifier); metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
		return true
	}
	if s.Resource == nil {
		return false
	}
	view := greenView(s)
	return sameDeploymentImmediateRDS(s, view, s.Resource.Status.BlueGreen) && view.Checked && !view.Partial &&
		(view.Status == blueGreenCompleted || !view.Exists)
}

// addSourceMonitorTargets probes frozen addresses before completion and the
// current instance endpoints after completion.
func addSourceMonitorTargets(s observe.Snapshot, coordinates *v1alpha1.BlueGreenCoordinateSetStatus, request *ObservationRequest) bool {
	if s.Resource == nil || request == nil {
		return false
	}
	checkpoint := s.Resource.Status.Topology.LastDiscovery
	if checkpoint.Writer == "" || checkpoint.Endpoints[checkpoint.Writer] == "" {
		return false
	}
	sourceAddresses := map[string]string{}
	if coordinates != nil {
		for _, member := range coordinates.Members {
			if member.Lane == v1alpha1.BlueGreenLaneSource && member.ObservedLabel != "" && member.Address != "" {
				sourceAddresses[member.ObservedLabel] = member.Address
			}
		}
	}
	sourceTarget := func(name string) string {
		if address := sourceAddresses[name]; address != "" {
			return address
		}
		return checkpoint.Endpoints[name]
	}
	request.Monitor.Targets = map[string]string{checkpoint.Writer: sourceTarget(checkpoint.Writer)}
	for _, name := range checkpoint.Readers {
		if endpoint := sourceTarget(name); name != "" && endpoint != "" {
			request.Monitor.Targets[name] = endpoint
		}
	}
	return true
}

// setBlueGreenID records completion against the durable deployment identifier.
func setBlueGreenID(s observe.Snapshot, verdict *BlueGreenVerdict) {
	if s.Resource == nil || verdict == nil {
		return
	}
	if verdict.Closed {
		// A closed window keeps only what the close chose to keep; refilling
		// the identifier from the prior record would re-arm the latch loop.
		return
	}
	prior := s.Resource.Status.BlueGreen
	view := greenView(s)
	verdict.DeploymentIdentifier = view.DeploymentIdentifier
	if verdict.DeploymentIdentifier == "" {
		verdict.DeploymentIdentifier = prior.DeploymentIdentifier
	}
	verdict.LastCompletedDeploymentIdentifier = prior.LastCompletedDeploymentIdentifier
	if verdict.CompletionSource == "" && verdict.DeploymentIdentifier == prior.DeploymentIdentifier {
		verdict.CompletionSource = prior.CompletionSource
	}
	if verdict.Phase == v1alpha1.BlueGreenCompleted && verdict.DeploymentIdentifier != "" &&
		(prior.Source != "" || view.Status == blueGreenCompleted || prior.LastCompletedDeploymentIdentifier == verdict.DeploymentIdentifier) {
		verdict.LastCompletedDeploymentIdentifier = verdict.DeploymentIdentifier
	}
}

// completedAfterRestart closes a deployment observed only after a full operator
// outage. It never replays Blue/Green traffic commands; ordinary control uses
// the live source SQL topology in the same Decision.
func completedAfterRestart(s observe.Snapshot, view observe.BlueGreenObservation, prior v1alpha1.BlueGreenStatus) bool {
	return view.DeploymentIdentifier != "" && view.DeploymentIdentifier == prior.DeploymentIdentifier &&
		view.Checked && !view.Partial && view.Exists && view.Status == blueGreenCompleted &&
		prior.Source == "" && prior.CommittedCoordinate == "" && prior.ReturnMode == "" &&
		s.Discovery.Source == observe.DiscoverySourceLive && s.Discovery.Err == "" &&
		s.Discovery.Writer != "" && !s.Discovery.ObservedAt.IsZero()
}

// terminalRDSPollInterval paces the fallback RDS polling that stands in for
// a silent metadata function: slow enough to respect the API budget, fast
// enough that the name return is not stuck behind a function that cannot
// answer.
const terminalRDSPollInterval = 30 * time.Second

// requestTerminalRDS keeps asking RDS for the deployment's terminal state
// while a settling window waits on it. The name return moves only on the
// real SWITCHOVER_COMPLETED (or FAILED), so when the metadata function
// abstains, only this paced budget can ever finish the window.
func requestTerminalRDS(s observe.Snapshot, verdict *BlueGreenVerdict) {
	if verdict == nil || verdict.DeploymentIdentifier == "" || verdict.Committed == "" ||
		verdict.Phase != v1alpha1.BlueGreenSettling || verdict.ReturnMode != "" ||
		verdict.CompletionSource != "" {
		return
	}
	if !metadataFuncUnavailable(s, verdict.DeploymentIdentifier) {
		return
	}
	verdict.Observation.RDSImmediate = rdsImmediateLane(
		s.Now, terminalRDSPollInterval, observe.RDSImmediateBlueGreen,
		observe.RDSImmediateBlueGreenTerminal, "",
	)
}

// metadataFuncUnavailable reports a produced or durable abstention. A nil
// paced answer with no prior result is merely not due.
func metadataFuncUnavailable(s observe.Snapshot, deploymentID string) bool {
	if check, _, produced := liveMetadataFuncCheck(s); produced {
		return check.Err != "" || !check.Capable || check.Status == ""
	}
	if s.Resource == nil || s.Resource.Status.BlueGreen.MetadataFunc == nil {
		return false
	}
	metadata := s.Resource.Status.BlueGreen.MetadataFunc
	if metadata.DeploymentIdentifier != "" && metadata.DeploymentIdentifier != deploymentID {
		return false
	}
	return metadata.Supported != nil && !*metadata.Supported ||
		metadata.State == v1alpha1.BlueGreenMetadataFuncEmpty ||
		metadata.State == v1alpha1.BlueGreenMetadataFuncError
}

// requestSuspectedRDS spends one best-effort Blue/Green read on the transition
// into Suspected. Continued passes and the same reconcile's result do not
// create another request.
func requestSuspectedRDS(s observe.Snapshot, verdict *BlueGreenVerdict) {
	if verdict == nil || verdict.Phase != v1alpha1.BlueGreenSuspected || !verdict.Suspected ||
		verdict.DeploymentIdentifier == "" ||
		s.Trigger.RDSImmediate == observe.RDSImmediateBlueGreen ||
		s.Resource == nil || s.Resource.Status.BlueGreen.Phase == v1alpha1.BlueGreenSuspected {
		return
	}
	verdict.Observation.RDSImmediate = rdsImmediateLane(
		s.Now, 0, observe.RDSImmediateBlueGreen,
		observe.RDSImmediateBlueGreenSuspectedStart, instanceNameOf(verdict.Source),
	)
}

// switchToGreen resolves the green writer coordinate and publishes the
// one jump — writer and readers together. Until the coordinate
// resolves, the window stays Confirmed: open (suppressing failover) but
// not moving.
func switchToGreen(s observe.Snapshot, verdict BlueGreenVerdict, view observe.BlueGreenObservation, roles blueGreenRoles) BlueGreenVerdict {
	if view.Partial || !targetEvidenceReady(s, verdict, view, roles) {
		// A live deployment with missing target facts is evidence of an
		// incomplete read. The first HOLD uses prepared identity and role facts;
		// durable health and current writability belong to RESUME selection.
		verdict.Phase = v1alpha1.BlueGreenConfirmed
		return verdict
	}
	green, ok := view.TargetMembers[roles.TargetWriter]
	if roles.TargetWriter == "" || !ok || green.Endpoint == "" {
		verdict.Phase = v1alpha1.BlueGreenConfirmed
		return verdict
	}
	writerCoordinate, found := targetCoordinateByLabel(verdict.Coordinates, roles.TargetWriter)
	if !found {
		verdict.Phase = v1alpha1.BlueGreenConfirmed
		return verdict
	}
	coordinate := targetCoordinateHost(writerCoordinate)
	if coordinate == "" {
		verdict.Phase = v1alpha1.BlueGreenConfirmed
		return verdict
	}

	if greenWriterOpenNow(s, roles.TargetWriter) {
		verdict.Target = switchWriterTarget(s, coordinate)
		verdict.Phase = v1alpha1.BlueGreenSwitchingResume
	} else {
		verdict.Target = holdWriterTarget(s, coordinate)
		verdict.Phase = v1alpha1.BlueGreenSwitching
	}
	// The readers follow to their green coordinates (health-gated:
	// a confirmed-Unhealthy green reader never enters the list) with the
	// plain reload, never pause/kill/hold. With no resolvable green reader
	// target at all, the published payload is FROZEN rather than
	// falling through to the ordinary reader machine.
	verdict.OwnsReader = true
	verdict.Reader = greenReaderTarget(s, roles, verdict.Coordinates)
	if !verdict.Reader.Publish {
		verdict.Reader = keepPublished(s.Published.Reader)
	}

	verdict.CommittedWriter = roles.TargetWriter
	verdict.Committed = coordinate
	verdict.SwitchedAt = s.Now
	return verdict
}

// targetEvidenceReady consumes the target SQL checkpoint and verified
// coordinates already prepared before the switch signal. Requiring a target
// checkpoint newer than IN_PROGRESS would delay PAUSE-KILL-RELOAD after the
// movement authority arrived.
func targetEvidenceReady(s observe.Snapshot, verdict BlueGreenVerdict, view observe.BlueGreenObservation, roles blueGreenRoles) bool {
	if s.Resource == nil {
		return false
	}
	checkpoint := s.Resource.Status.BlueGreen.TargetDiscovery
	deploymentID := verdict.DeploymentIdentifier
	if deploymentID == "" {
		deploymentID = view.DeploymentIdentifier
	}
	if checkpoint == nil || checkpoint.ObservedAt == nil ||
		checkpoint.DeploymentIdentifier != deploymentID ||
		checkpoint.Writer == "" || checkpoint.Writer != roles.TargetWriter {
		return false
	}
	// Readers excluded by the health verdict are not part of this publish and
	// therefore must not block it. They remain in the SQL checkpoint and can be
	// admitted by a later health-driven reload while the window stays open.
	names := append([]string{checkpoint.Writer}, roles.Groups.Reader.Green...)
	for _, name := range names {
		member, exists := view.TargetMembers[name]
		coordinate, coordinateFound := targetCoordinateByLabel(verdict.Coordinates, name)
		if !exists || member.Endpoint == "" || checkpoint.Endpoints[name] != member.Endpoint || !coordinateFound {
			return false
		}
		if name == checkpoint.Writer {
			if targetCoordinateHost(coordinate) == "" || !coordinate.IdentityVerified ||
				coordinate.Candidate != nil || coordinate.InRecovery ||
				coordinate.CoordinatePhase != v1alpha1.BlueGreenCoordinateIPVerified &&
					coordinate.CoordinatePhase != v1alpha1.BlueGreenCoordinateDNSFallback {
				return false
			}
			continue
		}
		if !targetReaderCoordinateUsable(s, coordinate) {
			return false
		}
	}
	return true
}

// committedGreenWriter restores the writer name for status written before the
// explicit writer field. The durable selected coordinate and target SQL
// checkpoint are sufficient; RDS DBI never authorizes a routing identity.
func committedGreenWriter(coordinates *v1alpha1.BlueGreenCoordinateSetStatus, committed string) string {
	if member, found := targetCoordinateByHost(coordinates, committed); found {
		return member.ObservedLabel
	}
	return ""
}

// targetWriterProposedCoordinate returns the candidate address when present, otherwise the active writer coordinate.
func targetWriterProposedCoordinate(member v1alpha1.BlueGreenMemberCoordinateStatus) string {
	if member.Candidate != nil && member.Candidate.Address != "" {
		return member.Candidate.Address
	}
	return targetCoordinateHost(member)
}

// targetWriterChangeConfirmed requires split-brain safety plus old-close and new-open role gates.
func targetWriterChangeConfirmed(s observe.Snapshot, oldWriter, newWriter v1alpha1.BlueGreenMemberCoordinateStatus, proposed string) bool {
	// Never move without both coordinates, and never move while two distinct
	// physical writers answer writable in the same observation.
	if targetCoordinateHost(oldWriter) == "" || proposed == "" ||
		targetWriterSplitBrain(s, oldWriter, newWriter, proposed) {
		return false
	}
	if newWriter.Candidate != nil && newWriter.Candidate.Address == proposed {
		if !blueGreenCoordinateCandidateReady(s, newWriter.Candidate) {
			return false
		}
	} else if targetCoordinateHost(newWriter) != proposed || !healthPhaseFresh(s, newWriter.MemberHealth, v1alpha1.HealthHealthy) {
		return false
	}
	// The handoff is atomic only after the old writer closed and the proposed
	// writer opened through their independent durable role gates.
	return blueGreenWriterNonWritableReady(s, oldWriter.WriterRoleGate) &&
		blueGreenWriterWritableReady(s, newWriter.WriterRoleGate)
}

// targetWriterCandidateSplitBrain checks whether a candidate address would make two target writers writable.
func targetWriterCandidateSplitBrain(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return member.Candidate != nil && targetWriterSplitBrain(s, member, member, member.Candidate.Address)
}

// targetWriterSplitBrain reports simultaneous writable evidence at distinct writer coordinates.
func targetWriterSplitBrain(s observe.Snapshot, oldWriter, newWriter v1alpha1.BlueGreenMemberCoordinateStatus, proposed string) bool {
	proposedAddress, proposedPort := newWriter.Address, newWriter.Port
	if newWriter.Candidate != nil && newWriter.Candidate.Address == proposed {
		proposedAddress, proposedPort = newWriter.Candidate.Address, newWriter.Candidate.Port
	}
	if oldWriter.Address != "" && oldWriter.Address == proposedAddress &&
		oldWriter.Port > 0 && oldWriter.Port == proposedPort {
		// Two labels on one address are a rename, not two writable writers.
		return false
	}
	return targetWriterWritableNowAt(s, oldWriter, targetCoordinateHost(oldWriter)) &&
		targetWriterWritableNowAt(s, newWriter, proposed)
}

// targetWriterWritableNowAt checks current-pass writable evidence at one exact coordinate.
func targetWriterWritableNowAt(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus, coordinate string) bool {
	if coordinate == "" {
		return false
	}
	for _, slot := range []string{"active", "candidate", "discovered", "dns"} {
		check, sample, ok := s.DirectLevels.Projected(observe.DirectLaneTarget, member.ObservedLabel, slot)
		if !ok || (sample.Endpoint != coordinate && check.Address != coordinate) {
			continue
		}
		return targetWriterCheckWritable(member, check)
	}
	return false
}

// writable is the one writer-role fact: the host answered, accepts writes,
// and is not replaying. Every writable judgement reads through here.
func writable(check observe.HostCheck) bool {
	return check.Reachable && !check.ReadOnly && !check.InRecovery
}

// targetWriterCheckWritable requires both member identity and writable role evidence.
func targetWriterCheckWritable(member v1alpha1.BlueGreenMemberCoordinateStatus, check observe.HostCheck) bool {
	return blueGreenMonitorIdentityVerified(member.ObservedLabel, member.Port, check) && writable(check)
}

// promoteTargetWriterCandidate atomically promotes the confirmed writer candidate in a copied coordinate set.
func promoteTargetWriterCandidate(s observe.Snapshot, coordinates *v1alpha1.BlueGreenCoordinateSetStatus, writer v1alpha1.BlueGreenMemberCoordinateStatus) (*v1alpha1.BlueGreenCoordinateSetStatus, v1alpha1.BlueGreenMemberCoordinateStatus) {
	next := copyCoordinateSet(coordinates)
	if next == nil || writer.Candidate == nil {
		return next, writer
	}
	for index := range next.Members {
		member := next.Members[index]
		if member.Lane != v1alpha1.BlueGreenLaneTarget || member.ObservedLabel != writer.ObservedLabel ||
			member.Candidate == nil || member.Candidate.Address != writer.Candidate.Address {
			continue
		}
		promoted := promoteBlueGreenCoordinateCandidate(s, member)
		next.Members[index] = promoted
		return next, promoted
	}
	return next, writer
}

// greenReaderHosts is the reader jump's coordinate set: every green
// instance except the green writer, at its verified-IP-or-DNS coordinate,
// sorted.
// greenReaderHosts is the green reader GROUP: membership comes from the
// target SQL reader group alone, and a coordinate only supplies each
// member's current representation (verified IP or DNS). Only a durable
// health verdict moves the list — a Confirmed Unhealthy member leaves, a
// recovered one rejoins. A member with no verified representation yet is
// not resolved either way, so the group is incomplete and the wire must
// hold whole: publishing the partial rest would shrink the wire on a
// verification gap, which is noise, not truth.
func greenReaderHosts(s observe.Snapshot, roles blueGreenRoles, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) ([]string, bool) {
	byName := map[string]string{}
	complete := true
	for _, name := range roles.Groups.Reader.Green {
		member, ok := targetCoordinateByLabel(coordinates, name)
		switch {
		case ok && healthPhaseFresh(s, member.MemberHealth, v1alpha1.HealthUnhealthy):
			// Confirmedly dead: resolved out of the group.
		case ok && member.IdentityVerified:
			byName[name] = targetCoordinateHost(member)
		default:
			complete = false
		}
	}
	return sortedHosts(byName), complete
}

// greenReaderTarget builds the reader jump to the green coordinates as a plain
// reload. Unlike the writer, a reader never pause-kills on a switch: the green
// readers are already up and serving, so a reload swings new connections to
// them while existing ones drain naturally — clients are never interrupted.
// An empty admissible reader set falls back to the green writer; an unresolved
// writer returns no target so the window freezes the last published payload.
func greenReaderTarget(s observe.Snapshot, roles blueGreenRoles, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) RoleTarget {
	hosts, complete := greenReaderHosts(s, roles, coordinates)
	if !complete {
		// An unresolved member (no verified representation, not confirmedly
		// dead) holds the whole wire: partial publishes are forbidden.
		return RoleTarget{}
	}
	if len(hosts) == 0 {
		// No green reader (an asymmetric deployment with readers only on
		// blue): fall back to the green WRITER coordinate so reads route to
		// it — never an empty reader list.
		if writer, ok := targetCoordinateByLabel(coordinates, roles.TargetWriter); ok && targetWriterCoordinateUsable(s, writer) {
			hosts = []string{targetCoordinateHost(writer)}
		} else {
			return RoleTarget{}
		}
	}
	target := readerTargetFromHosts(s, hosts, RoleTarget{})
	target.Desired.ApplyMode = contract.ApplyModeReload
	return target
}

// chooseGreenReaders keeps the reader payload on its green group through
// the window. The wire republishes only when the GROUP's representation
// list actually changes (a membership change from target SQL, or a durable
// coordinate transition) — never on a per-member health blip, never through
// a host-to-member mapping. An unacked one-shot always stays put.
func chooseGreenReaders(s observe.Snapshot, roles blueGreenRoles, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) RoleTarget {
	if oneShotPending(s.Published.Reader, s.Workloads.Reader) {
		return keepPublished(s.Published.Reader)
	}
	if !roles.Certain {
		return holdReaderRoute(s)
	}
	want := greenReaderTarget(s, roles, coordinates)
	if !want.Publish {
		// No resolvable green group this pass: freeze the published
		// payload — an open window never yields to the ordinary machine.
		return holdReaderRoute(s)
	}
	if slices.Equal(s.Published.Reader.Desired.BackendHosts, want.Desired.BackendHosts) {
		// Unchanged: describe the steady reload. Apply treats it as the
		// same payload, so a spent one-shot stays on the wire unreplaced.
		return holdReaderRoute(s)
	}
	return reloadReaderTarget(want)
}

// reloadReaderTarget converts an already-resolved reader target into a
// non-destructive reload and clears one-shot timing fields.
func reloadReaderTarget(target RoleTarget) RoleTarget {
	retuned := target.Desired
	retuned.ApplyMode = contract.ApplyModeReload
	retuned.DrainMillis = 0
	retuned.PausePhaseTimeoutMillis = 0
	retuned.TimeoutSeconds = 0
	return RoleTarget{Publish: target.Publish, Desired: retuned}
}

// holdReaderRoute keeps the published green reader list steady through the
// window. Before every Pod acks the one-shot jump it repeats the published
// payload exactly; after the ack it describes the same hosts as a plain
// reload, which apply reads as the same payload — the spent one-shot stays
// on the wire, and a restarted pod never replays it because the init
// marker seeds its applied generation.
func holdReaderRoute(s observe.Snapshot) RoleTarget {
	published := s.Published.Reader
	if !published.Exists {
		return RoleTarget{}
	}
	if !isOneShot(published.Desired.ApplyMode) || !roleWorkloadConverged(published, s.Workloads.Reader) {
		return RoleTarget{Publish: true, Desired: published.Desired}
	}
	return reloadReaderTarget(RoleTarget{Publish: true, Desired: published.Desired})
}

// greenWriterOpenNow reports the specific green writer answering writable in
// this pass's direct monitor result. Identity needs no re-check here: the
// probe layer already rejects a mismatched answerer (hostCheckFromProbe
// returns it unreachable), so Reachable itself proves the identity.
func greenWriterOpenNow(s observe.Snapshot, greenWriter string) bool {
	for _, slot := range []string{"active", "candidate", "discovered", "dns"} {
		check, _, ok := s.DirectLevels.Projected(observe.DirectLaneTarget, greenWriter, slot)
		if ok && writable(check) {
			return true
		}
	}
	return false
}
