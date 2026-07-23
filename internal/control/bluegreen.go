// The blue/green scenario, readable top to bottom: entry, the jump to the
// green physical target, the hold against flapping observations, the
// name-cleanup return to the source, and the FAILED path. Every blue/green
// feature — judgment, state transitions, execution order, apply mode,
// coordinate choice, exit — lives in this file. SQL member identity and
// monitor-verified coordinates drive routing; RDS DBI remains report metadata.
//
// Entry is OR: either switch-state evidence — the SQL metadata function
// riding the discovery connection, or the RDS metadata view — reporting
// SWITCHOVER_IN_PROGRESS alone confirms the window. Return is blocked by
// OR and allowed by AND over the available sources — and the return is a
// plain reload, never another kill, because the original name then
// points at the same physical writer.
//
// The window is durable (status.blueGreen: source, physical target,
// committed coordinate — the same status exception streaks use), so a
// restart or a Skipped RDS pass changes nothing: the hold is re-derived,
// not remembered in memory.
package control

import (
	"net"
	"regexp"
	"slices"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Blue/green switchover states reported by Aurora's SQL metadata function
// and the RDS control plane. INITIATED is preparation; IN_PROGRESS and
// POST_PROCESSING own the active window; COMPLETED and FAILED are terminal.
const (
	blueGreenInitiated         = "SWITCHOVER_INITIATED"
	blueGreenInProgress        = "SWITCHOVER_IN_PROGRESS"
	blueGreenPostProcessing    = "SWITCHOVER_IN_POST_PROCESSING"
	blueGreenCompleted         = "SWITCHOVER_COMPLETED"
	blueGreenFailed            = "SWITCHOVER_FAILED"
	completionMetadataFunc     = "metadataFunc"
	completionImmediateRDS     = "immediateRDS"
	completionStartupRDS       = "rdsCompleted+sourceSQL"
	completionSwitchTimeout    = "switchTimeout"
	blueGreenBlockedSplitBrain = "target writer coordinates are simultaneously writable"
	blueGreenBlockedWriterGate = "target writer coordinate change is awaiting health and role confirmation"
)

// DefaultBlueGreenSwitchResumeTimeout is how long an acked hold waits for the
// Green writer to open before releasing anyway. Waiting clients past this get
// errors, which beats an unbounded hold.
const DefaultBlueGreenSwitchResumeTimeout = 30 * time.Second

// DefaultBlueGreenSwitchTimeout is the whole window's hard ceiling, anchored
// on the actual Green writer publish.
const DefaultBlueGreenSwitchTimeout = 3 * time.Minute

// BlueGreenVerdict is the blue/green scenario's complete outcome.
type BlueGreenVerdict struct {
	// OwnsWriter claims the writer payload for this pass. A confirmed
	// blue/green switch outranks failover. While true, the failover
	// scenario treats writer movement as switchover shake, not a failover.
	OwnsWriter bool
	// Suspected marks a blue-write-lock-only window (no switch-state confirmation
	// yet): it suppresses a LOW-confidence failover but yields to a
	// CONFIRMED one.
	Suspected bool
	Target    RoleTarget
	// OwnsReader claims the reader payload too: on the jump the readers
	// follow the writer to their green coordinates.
	OwnsReader                        bool
	Reader                            RoleTarget
	Phase                             v1alpha1.BlueGreenPhase
	DeploymentIdentifier              string
	LastCompletedDeploymentIdentifier string
	CompletionSource                  string
	ImmediateAttempt                  *v1alpha1.BlueGreenImmediateAttemptStatus
	BlockedReason                     string
	Coordinates                       *v1alpha1.BlueGreenCoordinateSetStatus
	// Window record to persist: Source is the coordinate we came from and
	// return to, CommittedWriter the target SQL writer, Committed the coordinate
	// on the wire, and SwitchedAt clocks the 30s give-up. All
	// empty = no window.
	Source          string
	CommittedWriter string
	Committed       string
	ReturnMode      v1alpha1.BlueGreenReturnMode
	ConfirmedAt     time.Time
	SwitchedAt      time.Time
	// Closed ends the durable window record this pass: the deleted
	// deployment is conclusively gone, so only the completion latch
	// survives and no coordinate state is carried forward.
	Closed bool
	// Tick and Observation are the pace and exact observation lanes this
	// scenario asks runtime to execute next (zero = no opinion).
	Tick        time.Duration
	Observation ObservationRequest
	// BlockReaders names the instances the ordinary reader machine must not
	// admit this pass — green clones and members an open or recent window
	// still owns. Decide merges it by field, never by calling back in here.
	BlockReaders map[string]bool
	// RoleGroups is the one execution projection for this pass. Raw AWS
	// relations never participate in routing; report only displays them.
	RoleGroups BlueGreenRoleGroups
	// RolesCertain is false when direct monitor facts contradict the SQL role
	// group. Monitor may veto a destructive publish but never select a writer.
	RolesCertain bool
}

// BlueGreenRoleGroup holds the current members on each side of one PgBouncer
// role. Blue and Green cardinalities are independent.
type BlueGreenRoleGroup struct {
	Blue  []string
	Green []string
}

// BlueGreenRoleGroups is the complete writer/reader execution projection.
type BlueGreenRoleGroups struct {
	Writer BlueGreenRoleGroup
	Reader BlueGreenRoleGroup
}

type blueGreenRoles struct {
	Groups       BlueGreenRoleGroups
	TargetWriter string
	Certain      bool
}

type metadataFuncLifecycle struct {
	State         v1alpha1.BlueGreenMetadataFuncState
	ObservedAt    time.Time
	Authoritative bool
}

type blueGreenSignals struct {
	metadata     metadataFuncLifecycle
	immediateRDS bool
	greenOpen    bool
	claimed      bool
	failed       bool
	completed    bool
}

// classifyMetadataFunc is the single vocabulary boundary shared by decision
// and status projection. Unknown values remain observable but abstain from
// lifecycle control.
func classifyMetadataFunc(check observe.MetadataFuncCheck) v1alpha1.BlueGreenMetadataFuncState {
	switch {
	case check.Err != "":
		return v1alpha1.BlueGreenMetadataFuncError
	case !check.Capable:
		return ""
	case check.Status == "":
		return v1alpha1.BlueGreenMetadataFuncEmpty
	case check.Status == blueGreenInitiated:
		return v1alpha1.BlueGreenMetadataFuncInitiated
	case check.Status == blueGreenInProgress:
		return v1alpha1.BlueGreenMetadataFuncInProgress
	case check.Status == blueGreenPostProcessing:
		return v1alpha1.BlueGreenMetadataFuncPostProcess
	case check.Status == blueGreenCompleted:
		return v1alpha1.BlueGreenMetadataFuncCompleted
	case check.Status == blueGreenFailed:
		return v1alpha1.BlueGreenMetadataFuncFailed
	default:
		return v1alpha1.BlueGreenMetadataFuncOther
	}
}

func conclusiveMetadataFuncState(state v1alpha1.BlueGreenMetadataFuncState) bool {
	switch state {
	case v1alpha1.BlueGreenMetadataFuncInitiated,
		v1alpha1.BlueGreenMetadataFuncInProgress,
		v1alpha1.BlueGreenMetadataFuncPostProcess,
		v1alpha1.BlueGreenMetadataFuncCompleted,
		v1alpha1.BlueGreenMetadataFuncFailed:
		return true
	default:
		return false
	}
}

// liveMetadataFuncCheck is this pass's metadata answer — the paced monitor
// wire is its only producer; nil means the cadence was not due, never an
// abstention.
func liveMetadataFuncCheck(s observe.Snapshot) (observe.MetadataFuncCheck, time.Time, bool) {
	if s.Monitor.Ran && s.Monitor.MetadataFunc != nil && s.Monitor.MetadataFunc.Checked {
		return *s.Monitor.MetadataFunc, s.Now, true
	}
	return observe.MetadataFuncCheck{}, time.Time{}, false
}

// currentMetadataFuncLifecycle prefers the current live SQL answer. A
// same-deployment COMPLETED checkpoint is terminal and survives the function
// error Aurora may return after the switch has finished.
func currentMetadataFuncLifecycle(s observe.Snapshot, deploymentID string) metadataFuncLifecycle {
	prior, priorCompleted := completedMetadataFuncLifecycle(s, deploymentID)
	if priorCompleted {
		return prior
	}
	if check, observedAt, live := liveMetadataFuncCheck(s); live {
		state := classifyMetadataFunc(check)
		// The SQL function has no deployment identity. COMPLETED belongs only to
		// an epoch that already entered its lifecycle; otherwise it may be the
		// previous deployment's terminal echo.
		if state == v1alpha1.BlueGreenMetadataFuncCompleted && !metadataFuncCompletionBelongsTo(s, deploymentID) {
			return metadataFuncLifecycle{}
		}
		if conclusiveMetadataFuncState(state) {
			if observedAt.IsZero() {
				observedAt = s.Now
			}
			return metadataFuncLifecycle{State: state, ObservedAt: observedAt, Authoritative: true}
		}
	}
	return metadataFuncLifecycle{}
}

// resetBlueGreenForDeployment is the sole deployment-boundary transition. Every
// scenario and status projection in this Decision sees the returned Snapshot.
func resetBlueGreenForDeployment(s observe.Snapshot) observe.Snapshot {
	if s.Resource == nil {
		return s
	}
	view := greenView(s)
	deploymentID := view.DeploymentIdentifier
	if deploymentID == "" {
		return s
	}
	prior := s.Resource.Status.BlueGreen
	invalidCompleted := prior.Phase == v1alpha1.BlueGreenCompleted &&
		prior.LastCompletedDeploymentIdentifier != deploymentID
	invalidTarget := prior.TargetDiscovery != nil &&
		prior.TargetDiscovery.DeploymentIdentifier != deploymentID
	invalidAttempt := prior.ImmediateAttempt != nil &&
		prior.ImmediateAttempt.DeploymentIdentifier != deploymentID
	invalidMetadata := prior.MetadataFunc != nil && prior.MetadataFunc.DeploymentIdentifier != "" &&
		prior.MetadataFunc.DeploymentIdentifier != deploymentID
	if prior.DeploymentIdentifier == deploymentID && !invalidCompleted && !invalidTarget && !invalidAttempt && !invalidMetadata {
		return s
	}

	s.Resource = s.Resource.DeepCopy()
	s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		DeploymentIdentifier:              deploymentID,
		LastCompletedDeploymentIdentifier: prior.LastCompletedDeploymentIdentifier,
	}
	return s
}

// metadataFuncCompletionBelongsTo proves that a terminal SQL result is scoped
// to this deployment even though Aurora's function does not return an ID.
func metadataFuncCompletionBelongsTo(s observe.Snapshot, deploymentID string) bool {
	if s.Resource == nil || deploymentID == "" {
		return false
	}
	prior := s.Resource.Status.BlueGreen
	if prior.DeploymentIdentifier != deploymentID {
		return false
	}
	if prior.LastCompletedDeploymentIdentifier == deploymentID || prior.Source != "" {
		return true
	}
	metadata := prior.MetadataFunc
	if metadata == nil || (metadata.DeploymentIdentifier != "" && metadata.DeploymentIdentifier != deploymentID) {
		return false
	}
	switch metadata.State {
	case v1alpha1.BlueGreenMetadataFuncInitiated,
		v1alpha1.BlueGreenMetadataFuncInProgress,
		v1alpha1.BlueGreenMetadataFuncPostProcess:
		return true
	default:
		return false
	}
}

func completedMetadataFuncLifecycle(s observe.Snapshot, deploymentID string) (metadataFuncLifecycle, bool) {
	if s.Resource == nil || s.Resource.Status.BlueGreen.MetadataFunc == nil ||
		s.Resource.Status.BlueGreen.MetadataFunc.State != v1alpha1.BlueGreenMetadataFuncCompleted {
		return metadataFuncLifecycle{}, false
	}
	prior := s.Resource.Status.BlueGreen
	if deploymentID == "" || prior.DeploymentIdentifier == "" || deploymentID != prior.DeploymentIdentifier {
		return metadataFuncLifecycle{}, false
	}
	if prior.MetadataFunc.DeploymentIdentifier != "" && prior.MetadataFunc.DeploymentIdentifier != deploymentID {
		return metadataFuncLifecycle{}, false
	}
	observedAt := time.Time{}
	if prior.MetadataFunc.ObservedAt != nil {
		observedAt = prior.MetadataFunc.ObservedAt.Time
	}
	return metadataFuncLifecycle{
		State:         v1alpha1.BlueGreenMetadataFuncCompleted,
		ObservedAt:    observedAt,
		Authoritative: true,
	}, true
}

// DecideBlueGreen evaluates the blue/green scenario for one pass.
//
// The durable window record in status is the baseline; fresh RDS facts
// (present only on Success passes) advance it. In between — Skipped,
// Busy, failed passes, operator restarts — the window holds exactly as
// published, because per-pass re-derivation needs no memory.
func DecideBlueGreen(s observe.Snapshot, evidence EvidenceVerdict, health HealthVerdict) BlueGreenVerdict {
	view := greenView(s)
	deploymentID := view.DeploymentIdentifier
	if deploymentID == "" && s.Resource != nil {
		deploymentID = s.Resource.Status.BlueGreen.DeploymentIdentifier
	}
	priorReturnMode := v1alpha1.BlueGreenReturnMode("")
	if s.Resource != nil {
		priorReturnMode = s.Resource.Status.BlueGreen.ReturnMode
	}
	coordinateVerdict := BlueGreenVerdict{DeploymentIdentifier: deploymentID}
	reduceBlueGreenCoordinates(s, &coordinateVerdict, !blueGreenCompletionObserved(s, BlueGreenVerdict{
		DeploymentIdentifier: deploymentID,
		ReturnMode:           priorReturnMode,
	}))
	roles := findBlueGreenRoles(s, evidence, view, coordinateVerdict.Coordinates)
	verdict := decideBlueGreen(s, evidence, health, view, roles, coordinateVerdict.Coordinates)
	if verdict.Closed || terminalBlueGreenCompleted(verdict) {
		// The window record ends here — and a latched Completed with no
		// open window keeps no coordinates either: the wire is back on
		// ordinary names, so window-scoped members (and the fossils a
		// switchover's transient names minted) stop being carried and
		// probed the moment the scenario completes.
		verdict.Coordinates = nil
	} else if verdict.Coordinates == nil {
		verdict.Coordinates = coordinateVerdict.Coordinates
	}
	finalRoles := findBlueGreenRoles(s, evidence, view, verdict.Coordinates)
	verdict.RoleGroups = finalRoles.Groups
	verdict.RolesCertain = finalRoles.Certain
	verdict.BlockReaders = blockGreenReaders(s, evidence.Readers, map[string]bool{})
	setBlueGreenID(s, &verdict)
	verdict.Observation = blueGreenObservationRequest(s, verdict)
	requestBlueGreenImmediate(s, &verdict)
	requestTerminalRDS(s, &verdict)
	return verdict
}

// terminalBlueGreenCompleted marks the latched end state: the scenario
// completed and no window remains open. Only the completion latch itself
// (identifiers, metadataFunc) stays durable past this point.
func terminalBlueGreenCompleted(verdict BlueGreenVerdict) bool {
	return verdict.Phase == v1alpha1.BlueGreenCompleted && verdict.Source == "" && verdict.ReturnMode == ""
}

type blueGreenCoordinateLaneView struct {
	lane              v1alpha1.BlueGreenLane
	discovery         observe.DiscoveryObservation
	monitor           observe.MonitorObservation
	coordinateMonitor observe.BlueGreenCoordinateMonitorObservation
	roles             map[string]v1alpha1.BlueGreenSQLRole
}

// reduceBlueGreenCoordinates advances only durable coordinate state. Routing
// changes remain owned by the phase decision below.
func reduceBlueGreenCoordinates(s observe.Snapshot, verdict *BlueGreenVerdict, promote bool) {
	if verdict == nil || s.Resource == nil || verdict.DeploymentIdentifier == "" {
		return
	}

	var members []v1alpha1.BlueGreenMemberCoordinateStatus
	if saved := s.Resource.Status.BlueGreen.Coordinates; saved != nil {
		for _, member := range saved.Members {
			if member.DeploymentIdentifier == verdict.DeploymentIdentifier {
				members = append(members, copyBlueGreenMemberCoordinate(member))
			}
		}
	}
	lanes := []blueGreenCoordinateLaneView{
		newBlueGreenCoordinateLaneView(v1alpha1.BlueGreenLaneSource, s.Discovery, s.SourceMonitor, observe.BlueGreenCoordinateMonitorObservation{}, ""),
		newBlueGreenCoordinateLaneView(v1alpha1.BlueGreenLaneTarget, s.BlueGreenTargetDiscovery, s.BlueGreenTargetMonitor, s.BlueGreenCoordinateMonitor, verdict.DeploymentIdentifier),
	}
	if len(members) == 0 && (len(lanes[0].roles) == 0 || !lanes[0].monitor.Ran || len(lanes[1].roles) == 0 || !lanes[1].monitor.Ran) {
		return
	}
	for _, lane := range lanes {
		if len(lane.roles) == 0 {
			continue
		}
		members = reduceBlueGreenCoordinateLane(s, verdict.DeploymentIdentifier, members, lane)
	}
	if promote {
		members = promoteReadyBlueGreenCoordinates(s, verdict.DeploymentIdentifier, members)
	}
	sortBlueGreenCoordinates(members)
	if len(members) == 0 {
		verdict.Coordinates = nil
		return
	}
	verdict.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: members}
}

func newBlueGreenCoordinateLaneView(lane v1alpha1.BlueGreenLane, discovery observe.DiscoveryObservation, monitor observe.MonitorObservation, coordinateMonitor observe.BlueGreenCoordinateMonitorObservation, deploymentID string) blueGreenCoordinateLaneView {
	view := blueGreenCoordinateLaneView{lane: lane, discovery: discovery, monitor: monitor, coordinateMonitor: coordinateMonitor}
	if !discovery.DiscoveryAvailable() || discovery.Writer == "" ||
		(deploymentID != "" && discovery.DeploymentIdentifier != deploymentID) {
		return view
	}
	view.roles = sqlRoleMap(discovery.Writer, discovery.Readers)
	return view
}

// sqlRoleMap turns one discovery result into the writer/reader role map.
func sqlRoleMap(writer string, readers []string) map[string]v1alpha1.BlueGreenSQLRole {
	roles := map[string]v1alpha1.BlueGreenSQLRole{writer: v1alpha1.BlueGreenSQLRoleWriter}
	for _, name := range readers {
		if name != "" && name != writer {
			roles[name] = v1alpha1.BlueGreenSQLRoleReader
		}
	}
	return roles
}

func reduceBlueGreenCoordinateLane(s observe.Snapshot, deploymentID string, prior []v1alpha1.BlueGreenMemberCoordinateStatus, view blueGreenCoordinateLaneView) []v1alpha1.BlueGreenMemberCoordinateStatus {
	consumed := make(map[int]bool)
	names := make([]string, 0, len(view.roles))
	for name := range view.roles {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]v1alpha1.BlueGreenMemberCoordinateStatus, 0, len(prior)+len(names))
	for _, name := range names {
		endpoint := view.discovery.Endpoints[name]
		if endpoint == "" {
			continue
		}
		port := blueGreenDiscoveryPort(s, view.discovery)
		check, checked := view.monitor.Hosts[name]
		probes := view.coordinateMonitor.Hosts[name]
		index := coordinateIndexByLabel(prior, consumed, view.lane, name)
		if index >= 0 && checked && prior[index].Address == "" {
			// A placeholder born from an unchecked first pass after a rename
			// must not shadow the member's real coordinate forever: absorb it
			// and inherit the unique unobserved same-address coordinate.
			consumed[index] = true
			if legacy := coordinateAliasIndex(prior, consumed, view, name, check, port); legacy >= 0 {
				index = legacy
			}
		}
		if index < 0 && checked {
			index = coordinateAliasIndex(prior, consumed, view, name, check, port)
		}

		var previous v1alpha1.BlueGreenMemberCoordinateStatus
		hasPrevious := index >= 0
		if hasPrevious {
			consumed[index] = true
			previous = copyBlueGreenMemberCoordinate(prior[index])
		}
		obs := memberObservation{
			deploymentID:  deploymentID,
			lane:          view.lane,
			label:         name,
			endpoint:      endpoint,
			port:          port,
			role:          view.roles[name],
			discoveryLive: view.discovery.DiscoveryLive(),
			check:         check,
			checked:       checked,
			probes:        probes,
			claimed:       coordinateClaimedByCurrentMember(prior, view, name, check, port),
		}
		out = append(out, advanceBlueGreenMemberCoordinate(s, previous, hasPrevious, obs))
	}

	// A live target omission advances its own gate. Partial, cached, source-lane,
	// and watch-only passes preserve the prior member exactly.
	for index, member := range prior {
		if !consumed[index] {
			out = append(out, advanceMissingBlueGreenMemberCoordinate(s, member, view))
		}
	}
	return out
}

// memberObservation is one member's complete input for one reducer pass:
// the identity the discovery observed, this pass's direct check, and the
// coordinate probes, bundled so the reducer chain reads one name.
type memberObservation struct {
	deploymentID  string
	lane          v1alpha1.BlueGreenLane
	label         string
	endpoint      string
	port          int32
	role          v1alpha1.BlueGreenSQLRole
	discoveryLive bool
	check         observe.HostCheck
	checked       bool
	probes        observe.BlueGreenMemberCoordinateObservation
	claimed       bool
}

// restampMemberIdentity carries the durable coordinate into this pass under
// its current identity, clearing a confirmed removal's health history when
// the member reappears.
func restampMemberIdentity(previous v1alpha1.BlueGreenMemberCoordinateStatus, obs memberObservation) v1alpha1.BlueGreenMemberCoordinateStatus {
	next := previous
	next.DeploymentIdentifier = obs.deploymentID
	next.Lane = obs.lane
	next.ObservedLabel = obs.label
	next.Endpoint = obs.endpoint
	next.Port = obs.port
	return next
}

// seedEmptyCoordinate promotes a same-pass verified proposal into a brand-new
// active coordinate. Only a true cold start may do this; an existing active
// always goes through the candidate gate instead.
func seedEmptyCoordinate(s observe.Snapshot, next, previous v1alpha1.BlueGreenMemberCoordinateStatus, hasPrevious bool, obs memberObservation, proposal blueGreenCoordinateProposalObservation) v1alpha1.BlueGreenMemberCoordinateStatus {
	_, healthyThreshold := healthPolicy(s)
	next.Address = proposal.check.Address
	if obs.lane == v1alpha1.BlueGreenLaneSource {
		next.ActiveCoordinate = obs.endpoint
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSUnverified
	} else {
		next.ActiveCoordinate = proposal.check.Address
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
	}
	next.Candidate = nil
	next.MemberHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
	if obs.lane == v1alpha1.BlueGreenLaneTarget {
		next.AddressHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
		next.WriterRoleGate = advanceBlueGreenWriterRoleGate(s, next.WriterRoleGate, obs.role, previous, next, obs.check, obs.checked, obs.probes)
	}
	stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
	return next
}

func advanceBlueGreenMemberCoordinate(s observe.Snapshot, previous v1alpha1.BlueGreenMemberCoordinateStatus, hasPrevious bool, obs memberObservation) v1alpha1.BlueGreenMemberCoordinateStatus {
	next := restampMemberIdentity(previous, obs)

	if !obs.checked {
		stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
		return next
	}
	proposal, proposalChecked := blueGreenCoordinateProposal(obs)
	identityVerified := blueGreenMonitorIdentityVerified(obs.label, obs.port, obs.check)
	addressVerified := identityVerified && obs.check.AddressVerified && obs.check.Address != ""
	memberReachable := identityVerified && obs.check.Reachable

	next.Reachable = memberReachable
	next.AddressVerified = addressVerified
	if identityVerified {
		next.IdentityVerified = true
		next.ReadOnly = obs.check.ReadOnly
		next.InRecovery = obs.check.InRecovery
	} else if !hasPrevious || previous.ActiveCoordinate == "" {
		next.IdentityVerified = false
	}

	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	demotionFloor := unhealthyAfter(s)
	hadActive := hasPrevious && previous.ActiveCoordinate != ""
	if !hadActive && !proposal.verified && obs.lane == v1alpha1.BlueGreenLaneTarget &&
		obs.role == v1alpha1.BlueGreenSQLRoleWriter && addressVerified && !obs.check.InRecovery {
		// A prepared target writer is intentionally read-only. Its verified IP
		// may seed an empty coordinate, but it cannot replace an existing one.
		proposal = blueGreenCoordinateProposalObservation{check: obs.check, verified: true}
		proposalChecked = true
	}
	if !hadActive && proposalChecked && proposal.verified && !obs.claimed {
		return seedEmptyCoordinate(s, next, previous, hasPrevious, obs, proposal)
	}

	advanceCoordinateHealth(s, &next.MemberHealth, memberReachable)

	activeObserved, activeReachable := blueGreenActiveAddressObservation(previous, obs, proposal, proposalChecked)
	if hadActive && previous.Address != "" && activeObserved {
		advanceCoordinateHealth(s, &next.AddressHealth, activeReachable)
	}

	candidateSucceeded := false
	switch {
	case proposalChecked && proposal.verified && previous.Address != "" && proposal.check.Address == previous.Address:
		next.Address = previous.Address
		if next.CoordinatePhase == v1alpha1.BlueGreenCoordinateDNSFallback && next.AddressHealth.Phase == v1alpha1.HealthHealthy {
			next.ActiveCoordinate = previous.Address
			next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
		}
	case proposalChecked && proposal.verified && proposal.check.Address != previous.Address:
		next.Candidate = advanceBlueGreenCoordinateCandidate(next.Candidate, obs.label, obs.endpoint, proposal.check, true, s.Now, s.MonitorInterval, unhealthyThreshold, healthyThreshold, demotionFloor)
		candidateSucceeded = true
	}
	if !candidateSucceeded && obs.probes.Candidate.Checked && next.Candidate != nil {
		next.Candidate = advanceBlueGreenCoordinateCandidate(next.Candidate, obs.label, obs.endpoint, obs.probes.Candidate.Check, false, s.Now, s.MonitorInterval, unhealthyThreshold, healthyThreshold, demotionFloor)
	}

	if hadActive && next.AddressHealth.Phase == v1alpha1.HealthUnhealthy && memberReachable && obs.endpoint != "" {
		next.ActiveCoordinate = obs.endpoint
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSFallback
	}
	if next.CoordinatePhase == "" {
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSUnverified
	}
	if obs.lane == v1alpha1.BlueGreenLaneTarget {
		next.WriterRoleGate = advanceBlueGreenWriterRoleGate(s, next.WriterRoleGate, obs.role, previous, next, obs.check, obs.checked, obs.probes)
	}
	stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
	return next
}

// promoteReadyBlueGreenCoordinates advances candidates that do not require a
// wire-side atomic decision. Readers may advance after their own recovery gate;
// a target writer may advance only before any Green writer is serving.
func promoteReadyBlueGreenCoordinates(s observe.Snapshot, deploymentID string, members []v1alpha1.BlueGreenMemberCoordinateStatus) []v1alpha1.BlueGreenMemberCoordinateStatus {
	if s.Resource == nil {
		return members
	}
	roles := newBlueGreenCoordinateLaneView(
		v1alpha1.BlueGreenLaneTarget,
		s.BlueGreenTargetDiscovery,
		s.BlueGreenTargetMonitor,
		s.BlueGreenCoordinateMonitor,
		deploymentID,
	).roles
	servingGreen := s.Resource.Status.BlueGreen.Source != "" &&
		s.Resource.Status.BlueGreen.CommittedCoordinate != ""
	for index := range members {
		member := members[index]
		if member.Lane != v1alpha1.BlueGreenLaneTarget || member.Candidate == nil ||
			!blueGreenCoordinateCandidateReady(s, member.Candidate) {
			continue
		}
		switch roles[member.ObservedLabel] {
		case v1alpha1.BlueGreenSQLRoleReader:
			members[index] = promoteBlueGreenCoordinateCandidate(s, member)
		case v1alpha1.BlueGreenSQLRoleWriter:
			if servingGreen || targetWriterCandidateSplitBrain(s, member) ||
				!blueGreenWriterNonWritableReady(s, member.WriterRoleGate) ||
				!blueGreenWriterWritableReady(s, member.WriterRoleGate) {
				continue
			}
			members[index] = promoteBlueGreenCoordinateCandidate(s, member)
		}
	}
	return members
}

// promoteBlueGreenCoordinateCandidate is the one candidate-to-active state
// transition. The candidate's completed gate starts fresh health on its IP.
func promoteBlueGreenCoordinateCandidate(s observe.Snapshot, previous v1alpha1.BlueGreenMemberCoordinateStatus) v1alpha1.BlueGreenMemberCoordinateStatus {
	if previous.Candidate == nil {
		return previous
	}
	next := copyBlueGreenMemberCoordinate(previous)
	candidate := copyBlueGreenCoordinateCandidate(*previous.Candidate)
	next.ObservedLabel = candidate.ObservedLabel
	if candidate.Endpoint != "" {
		next.Endpoint = candidate.Endpoint
	}
	next.Address = candidate.Address
	next.Port = candidate.Port
	next.ActiveCoordinate = candidate.Address
	next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
	next.Reachable = candidate.Reachable
	next.IdentityVerified = candidate.IdentityVerified
	next.AddressVerified = true
	next.ReadOnly = candidate.ReadOnly
	next.InRecovery = candidate.InRecovery
	_, healthyThreshold := healthPolicy(s)
	next.MemberHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
	next.AddressHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
	next.Candidate = nil
	stampBlueGreenCoordinateObservation(&next, previous, true, s.Now)
	return next
}

func advanceMissingBlueGreenMemberCoordinate(s observe.Snapshot, previous v1alpha1.BlueGreenMemberCoordinateStatus, view blueGreenCoordinateLaneView) v1alpha1.BlueGreenMemberCoordinateStatus {
	next := copyBlueGreenMemberCoordinate(previous)
	if previous.Lane != view.lane || view.lane != v1alpha1.BlueGreenLaneTarget || !view.discovery.DiscoveryLive() {
		return next
	}
	check, checked := view.monitor.Hosts[next.ObservedLabel]
	if checked {
		advanceMissingBlueGreenCoordinateHealth(s, &next, check, view.coordinateMonitor.Hosts[next.ObservedLabel])
	}
	committedWriter := blueGreenMemberHasHost(next, committedBlueGreenCoordinate(s))
	if committedWriter {
		next.WriterRoleGate = advanceBlueGreenWriterRoleGate(
			s, next.WriterRoleGate, v1alpha1.BlueGreenSQLRoleWriter,
			previous, next, check, checked, view.coordinateMonitor.Hosts[next.ObservedLabel],
		)
	}

	// Discovery absence deliberately mutates nothing here: a replica status
	// row can go silent while the instance lives, so a coordinate is never
	// reset or dropped for being unlisted. Health owns serving; the window
	// close owns cleanup.
	stampBlueGreenCoordinateObservation(&next, previous, true, s.Now)
	return next
}

// advanceCoordinateHealth moves one health record by one observation and
// keeps its observation freshness — the pair every health field advances
// through, in both the observed and the missing paths.
func advanceCoordinateHealth(s observe.Snapshot, health *v1alpha1.InstanceHealthStatus, ok bool) {
	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	demotionFloor, recoveryFloor := unhealthyAfter(s), healthyAfter(s)
	previous := *health
	*health = advanceHealth(previous, ok, unhealthyThreshold, healthyThreshold, demotionFloor, recoveryFloor, s.Now)
	refreshInstanceHealthObservation(health, previous, s.Now, s.MonitorInterval)
}

func advanceMissingBlueGreenCoordinateHealth(s observe.Snapshot, next *v1alpha1.BlueGreenMemberCoordinateStatus, check observe.HostCheck, probes observe.BlueGreenMemberCoordinateObservation) {
	identityVerified := blueGreenMonitorIdentityVerified(next.ObservedLabel, next.Port, check)
	memberReachable := identityVerified && check.Reachable
	advanceCoordinateHealth(s, &next.MemberHealth, memberReachable)

	activeObserved, activeReachable := false, false
	if probes.Active.Checked {
		activeObserved = true
		active := probes.Active.Check
		activeReachable = blueGreenMonitorIdentityVerified(next.ObservedLabel, next.Port, active) &&
			active.AddressVerified && active.Address == next.Address
	} else if check.AddressVerified {
		activeObserved = true
		activeReachable = identityVerified && check.Address == next.Address
	}
	if activeObserved && next.Address != "" {
		advanceCoordinateHealth(s, &next.AddressHealth, activeReachable)
	}
	if next.AddressHealth.Phase == v1alpha1.HealthUnhealthy && memberReachable && next.Endpoint != "" {
		next.ActiveCoordinate = next.Endpoint
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSFallback
	}
}

func advanceBlueGreenWriterRoleGate(s observe.Snapshot, previous v1alpha1.BlueGreenWriterRoleGateStatus, role v1alpha1.BlueGreenSQLRole, prior, current v1alpha1.BlueGreenMemberCoordinateStatus, fallback observe.HostCheck, fallbackChecked bool, probes observe.BlueGreenMemberCoordinateObservation) v1alpha1.BlueGreenWriterRoleGateStatus {
	next := previous
	active, activeChecked := blueGreenRoleProbe(prior.Port, prior.Address, fallback, fallbackChecked, probes.Active)
	proposed, proposedChecked := blueGreenRoleProbe(current.Port, "", fallback, fallbackChecked, probes.Candidate)
	if current.Candidate == nil {
		proposed, proposedChecked = active, activeChecked
	} else if probes.Discovered.Checked && probes.Discovered.Check.Address == current.Candidate.Address {
		proposed, proposedChecked = probes.Discovered.Check, true
	}

	proposedWritable := proposedChecked && targetWriterCheckWritable(current, proposed)
	nonWritableObserved := activeChecked || current.MemberHealth.Phase == v1alpha1.HealthUnhealthy
	nonWritable := current.MemberHealth.Phase == v1alpha1.HealthUnhealthy
	if activeChecked {
		nonWritable = !targetWriterCheckWritable(current, active)
	}
	writableObserved := proposedChecked
	if role == v1alpha1.BlueGreenSQLRoleReader && !activeChecked {
		writableObserved = false
	}

	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	next.WritableStreak, next.WritableSince = advanceBlueGreenRoleCounter(
		next.WritableStreak, next.WritableSince, writableObserved, proposedWritable, healthyThreshold, s.Now,
	)
	next.NonWritableStreak, next.NonWritableSince = advanceBlueGreenRoleCounter(
		next.NonWritableStreak, next.NonWritableSince, nonWritableObserved, nonWritable, unhealthyThreshold, s.Now,
	)
	if writableObserved || nonWritableObserved {
		if !equality.Semantic.DeepEqual(previous, next) || shouldRefreshHealthTimestamp(previous.LastObservedAt, s.Now, s.MonitorInterval) {
			observedAt := metav1.NewTime(s.Now)
			next.LastObservedAt = &observedAt
		}
	}
	return next
}

func blueGreenRoleProbe(port int32, activeAddress string, fallback observe.HostCheck, fallbackChecked bool, dedicated observe.BlueGreenCoordinateProbeObservation) (observe.HostCheck, bool) {
	if dedicated.Checked {
		return dedicated.Check, true
	}
	if !fallbackChecked || (port > 0 && fallback.Port > 0 && fallback.Port != port) {
		return observe.HostCheck{}, false
	}
	if activeAddress != "" && fallback.AddressVerified && fallback.Address != activeAddress {
		return observe.HostCheck{}, false
	}
	return fallback, true
}

func advanceBlueGreenRoleCounter(streak int32, since *metav1.Time, observed, success bool, threshold int32, now time.Time) (int32, *metav1.Time) {
	if !observed {
		return streak, copyMetaTime(since)
	}
	if !success {
		return 0, nil
	}
	if since == nil {
		value := metav1.NewTime(now)
		since = &value
	}
	return cappedIncrement(streak, threshold), copyMetaTime(since)
}

func blueGreenWriterWritableReady(s observe.Snapshot, gate v1alpha1.BlueGreenWriterRoleGateStatus) bool {
	_, threshold := healthPolicy(s)
	return gate.WritableStreak >= threshold && gate.WritableSince != nil && healthFresh(s, gate.LastObservedAt) &&
		s.Now.Sub(gate.WritableSince.Time) >= healthyAfter(s)
}

func blueGreenWriterNonWritableReady(s observe.Snapshot, gate v1alpha1.BlueGreenWriterRoleGateStatus) bool {
	threshold, _ := healthPolicy(s)
	return gate.NonWritableStreak >= threshold && gate.NonWritableSince != nil && healthFresh(s, gate.LastObservedAt) &&
		s.Now.Sub(gate.NonWritableSince.Time) >= unhealthyAfter(s)
}

type blueGreenCoordinateProposalObservation struct {
	check    observe.HostCheck
	verified bool
}

func blueGreenCoordinateProposal(obs memberObservation) (blueGreenCoordinateProposalObservation, bool) {
	lane, label, endpoint, port, role := obs.lane, obs.label, obs.endpoint, obs.port, obs.role
	fallback, fallbackChecked, probes := obs.check, obs.checked, obs.probes
	ordered := []struct {
		probe      observe.BlueGreenCoordinateProbeObservation
		discovered bool
	}{
		{probe: probes.Discovered, discovered: true},
		{probe: probes.Candidate},
		{probe: probes.Active},
	}
	for _, item := range ordered {
		probe := item.probe
		if !probe.Checked {
			continue
		}
		check := probe.Check
		verified := check.Reachable && check.AddressVerified && blueGreenMonitorIdentityVerified(label, port, check) && blueGreenMonitorRoleMatches(role, check)
		if item.discovered {
			verified = verified && probes.DNS.Checked && probes.DNS.Dialed == endpoint &&
				probes.DNS.Check.Err == "" && probes.DNS.Check.Reachable && probes.DNS.Check.Address == probe.Dialed
		}
		if verified {
			return blueGreenCoordinateProposalObservation{check: check, verified: true}, true
		}
	}
	if !fallbackChecked {
		return blueGreenCoordinateProposalObservation{}, false
	}
	verified := blueGreenMonitorIdentityVerified(label, port, fallback) && blueGreenMonitorRoleMatches(role, fallback) &&
		(lane == v1alpha1.BlueGreenLaneSource || fallback.AddressVerified)
	return blueGreenCoordinateProposalObservation{check: fallback, verified: verified}, true
}

func blueGreenActiveAddressObservation(previous v1alpha1.BlueGreenMemberCoordinateStatus, obs memberObservation, proposal blueGreenCoordinateProposalObservation, proposalChecked bool) (bool, bool) {
	label, port := obs.label, obs.port
	fallback, fallbackChecked, probes := obs.check, obs.checked, obs.probes
	if probes.Active.Checked {
		check := probes.Active.Check
		return true, check.Reachable && check.AddressVerified && check.Address == previous.Address &&
			blueGreenMonitorIdentityVerified(label, port, check)
	}
	if previous.CoordinatePhase == v1alpha1.BlueGreenCoordinateDNSFallback && proposalChecked && proposal.check.Address == previous.Address {
		return true, proposal.check.AddressVerified && proposal.check.Address == previous.Address &&
			blueGreenMonitorIdentityVerified(label, port, proposal.check)
	}
	if fallbackChecked {
		if fallback.AddressVerified && fallback.Address == previous.Address {
			return true, blueGreenMonitorIdentityVerified(label, port, fallback)
		}
		if fallback.AddressVerified && fallback.Address != previous.Address {
			return true, false
		}
	}
	return false, false
}

func advanceBlueGreenCoordinateCandidate(previous *v1alpha1.BlueGreenCoordinateCandidateStatus, label, endpoint string, check observe.HostCheck, success bool, now time.Time, monitorInterval time.Duration, unhealthyThreshold, healthyThreshold int32, failureFloor time.Duration) *v1alpha1.BlueGreenCoordinateCandidateStatus {
	if previous == nil && !success {
		return nil
	}
	sameCandidate := previous != nil && (!success || (previous.Address == check.Address && previous.Port == check.Port))
	var next v1alpha1.BlueGreenCoordinateCandidateStatus
	if sameCandidate {
		next = copyBlueGreenCoordinateCandidate(*previous)
	} else {
		next.FirstObservedAt = metav1.NewTime(now)
	}
	next.ObservedLabel = label
	next.Endpoint = endpoint
	if success {
		next.Address = check.Address
		next.Port = check.Port
	}
	next.Reachable = success && check.Reachable
	next.IdentityVerified = check.Identity == label && check.Err == ""
	next.RoleVerified = success
	next.ReadOnly = check.ReadOnly
	next.InRecovery = check.InRecovery

	beforeGate := next.Gate
	if success {
		next.Gate.FailureStreak = 0
		next.Gate.FailingSince = nil
		if next.Gate.SucceedingSince == nil {
			value := metav1.NewTime(now)
			next.Gate.SucceedingSince = &value
		}
		next.Gate.SuccessStreak = cappedIncrement(next.Gate.SuccessStreak, healthyThreshold)
	} else {
		next.Gate.SuccessStreak = 0
		next.Gate.SucceedingSince = nil
		if next.Gate.FailingSince == nil {
			value := metav1.NewTime(now)
			next.Gate.FailingSince = &value
		}
		next.Gate.FailureStreak = cappedIncrement(next.Gate.FailureStreak, unhealthyThreshold)
	}
	if candidateGateChanged(beforeGate, next.Gate) || shouldRefreshHealthTimestamp(beforeGate.LastObservedAt, now, monitorInterval) {
		value := metav1.NewTime(now)
		next.Gate.LastObservedAt = &value
	}
	if !sameCandidate || !sameBlueGreenCandidateFacts(*previous, next) {
		value := metav1.NewTime(now)
		next.ObservedAt = &value
	}
	if !success && next.Gate.FailureStreak >= unhealthyThreshold && next.Gate.FailingSince != nil && now.Sub(next.Gate.FailingSince.Time) >= failureFloor {
		return nil
	}
	return &next
}

// blueGreenCoordinateCandidateReady requires both the saved count and elapsed
// time before a replacement coordinate can be used.
func blueGreenCoordinateCandidateReady(s observe.Snapshot, candidate *v1alpha1.BlueGreenCoordinateCandidateStatus) bool {
	if candidate == nil || !candidate.Reachable || !candidate.IdentityVerified || !candidate.RoleVerified ||
		candidate.Gate.SucceedingSince == nil || !healthFresh(s, candidate.Gate.LastObservedAt) {
		return false
	}
	_, healthyThreshold := healthPolicy(s)
	return candidate.Gate.SuccessStreak >= healthyThreshold && s.Now.Sub(candidate.Gate.SucceedingSince.Time) >= healthyAfter(s)
}

func coordinateIndexByLabel(members []v1alpha1.BlueGreenMemberCoordinateStatus, consumed map[int]bool, lane v1alpha1.BlueGreenLane, label string) int {
	for index := range members {
		if !consumed[index] && members[index].Lane == lane && members[index].ObservedLabel == label {
			return index
		}
	}
	return -1
}

func coordinateAliasIndex(members []v1alpha1.BlueGreenMemberCoordinateStatus, consumed map[int]bool, view blueGreenCoordinateLaneView, label string, check observe.HostCheck, port int32) int {
	if !blueGreenMonitorIdentityVerified(label, port, check) || !blueGreenMonitorRoleMatches(view.roles[label], check) || check.Address == "" {
		return -1
	}
	candidate := -1
	for index := range members {
		member := members[index]
		if consumed[index] || member.Lane != view.lane || member.Address != check.Address || member.Port != check.Port {
			continue
		}
		if _, stillObserved := view.roles[member.ObservedLabel]; stillObserved {
			return -1
		}
		if candidate >= 0 {
			return -1
		}
		candidate = index
	}
	return candidate
}

func coordinateClaimedByCurrentMember(members []v1alpha1.BlueGreenMemberCoordinateStatus, view blueGreenCoordinateLaneView, label string, check observe.HostCheck, port int32) bool {
	if check.Address == "" || check.Port != port {
		return false
	}
	for _, member := range members {
		if member.Lane != view.lane || member.ObservedLabel == label || member.Address != check.Address || member.Port != check.Port {
			continue
		}
		if _, current := view.roles[member.ObservedLabel]; current {
			return true
		}
	}
	return false
}

func blueGreenMonitorIdentityVerified(label string, port int32, check observe.HostCheck) bool {
	return check.Err == "" && check.Reachable && check.Identity == label && check.Address != "" && check.Port > 0 && (port <= 0 || check.Port == port)
}

func blueGreenMonitorRoleMatches(role v1alpha1.BlueGreenSQLRole, check observe.HostCheck) bool {
	switch role {
	case v1alpha1.BlueGreenSQLRoleWriter:
		return !check.ReadOnly && !check.InRecovery
	case v1alpha1.BlueGreenSQLRoleReader:
		return check.InRecovery
	default:
		return false
	}
}

func blueGreenDiscoveryPort(s observe.Snapshot, discovery observe.DiscoveryObservation) int32 {
	if discovery.Port > 0 {
		return discovery.Port
	}
	if s.Resource != nil && s.Resource.Spec.Discovery.Port > 0 {
		return s.Resource.Spec.Discovery.Port
	}
	return 5432
}

func confirmedHealthyStatus(healthyThreshold int32, now time.Time) v1alpha1.InstanceHealthStatus {
	value := metav1.NewTime(now)
	return v1alpha1.InstanceHealthStatus{
		Phase:           v1alpha1.HealthHealthy,
		RecoveryStreak:  healthyThreshold,
		RecoveringSince: &value,
		LastObservedAt:  value.DeepCopy(),
	}
}

func refreshInstanceHealthObservation(next *v1alpha1.InstanceHealthStatus, previous v1alpha1.InstanceHealthStatus, now time.Time, interval time.Duration) {
	if healthStateChanged(previous, *next) || shouldRefreshHealthTimestamp(previous.LastObservedAt, now, interval) {
		value := metav1.NewTime(now)
		next.LastObservedAt = &value
	}
}

func stampBlueGreenCoordinateObservation(next *v1alpha1.BlueGreenMemberCoordinateStatus, previous v1alpha1.BlueGreenMemberCoordinateStatus, hadPrevious bool, now time.Time) {
	before := copyBlueGreenMemberCoordinate(previous)
	after := copyBlueGreenMemberCoordinate(*next)
	before.ObservedAt = nil
	after.ObservedAt = nil
	if !hadPrevious || !equality.Semantic.DeepEqual(before, after) {
		value := metav1.NewTime(now)
		next.ObservedAt = &value
	} else {
		next.ObservedAt = previous.ObservedAt
	}
}

func candidateGateChanged(a, b v1alpha1.BlueGreenCandidateGateStatus) bool {
	left, right := a, b
	left.LastObservedAt, right.LastObservedAt = nil, nil
	return !equality.Semantic.DeepEqual(left, right)
}

func sameBlueGreenCandidateFacts(a, b v1alpha1.BlueGreenCoordinateCandidateStatus) bool {
	left, right := a, b
	left.ObservedAt, right.ObservedAt = nil, nil
	return equality.Semantic.DeepEqual(left, right)
}

func sortBlueGreenCoordinates(members []v1alpha1.BlueGreenMemberCoordinateStatus) {
	sort.Slice(members, func(i, j int) bool {
		if members[i].Lane != members[j].Lane {
			return members[i].Lane < members[j].Lane
		}
		if members[i].ObservedLabel != members[j].ObservedLabel {
			return members[i].ObservedLabel < members[j].ObservedLabel
		}
		if members[i].Address != members[j].Address {
			return members[i].Address < members[j].Address
		}
		return members[i].Port < members[j].Port
	})
}

func copyBlueGreenMemberCoordinate(input v1alpha1.BlueGreenMemberCoordinateStatus) v1alpha1.BlueGreenMemberCoordinateStatus {
	out := input
	out.ObservedAt = copyMetaTime(input.ObservedAt)
	out.MemberHealth = copyInstanceHealthStatus(input.MemberHealth)
	out.AddressHealth = copyInstanceHealthStatus(input.AddressHealth)
	if input.Candidate != nil {
		candidate := copyBlueGreenCoordinateCandidate(*input.Candidate)
		out.Candidate = &candidate
	}
	out.WriterRoleGate.WritableSince = copyMetaTime(input.WriterRoleGate.WritableSince)
	out.WriterRoleGate.NonWritableSince = copyMetaTime(input.WriterRoleGate.NonWritableSince)
	out.WriterRoleGate.LastObservedAt = copyMetaTime(input.WriterRoleGate.LastObservedAt)
	return out
}

func copyBlueGreenCoordinateCandidate(input v1alpha1.BlueGreenCoordinateCandidateStatus) v1alpha1.BlueGreenCoordinateCandidateStatus {
	out := input
	out.ObservedAt = copyMetaTime(input.ObservedAt)
	out.Gate.SucceedingSince = copyMetaTime(input.Gate.SucceedingSince)
	out.Gate.FailingSince = copyMetaTime(input.Gate.FailingSince)
	out.Gate.LastObservedAt = copyMetaTime(input.Gate.LastObservedAt)
	return out
}

func copyInstanceHealthStatus(input v1alpha1.InstanceHealthStatus) v1alpha1.InstanceHealthStatus {
	out := input
	out.FailingSince = copyMetaTime(input.FailingSince)
	out.RecoveringSince = copyMetaTime(input.RecoveringSince)
	out.LastObservedAt = copyMetaTime(input.LastObservedAt)
	return out
}

func copyMetaTime(input *metav1.Time) *metav1.Time {
	if input == nil {
		return nil
	}
	return input.DeepCopy()
}

// findBlueGreenRoles converts current cluster role facts into the only
// writer/reader grouping used by the Blue/Green state machine. AWS identity
// relations are deliberately absent: source and target member counts and
// roles are independent.
func findBlueGreenRoles(s observe.Snapshot, evidence EvidenceVerdict, view observe.BlueGreenObservation, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) blueGreenRoles {
	blueWriter := evidence.Writer
	blueReaders := append([]string(nil), evidence.Readers...)
	if blueWriter == "" && s.Resource != nil {
		blueWriter = s.Resource.Status.Topology.Writer
		blueReaders = append([]string(nil), s.Resource.Status.Topology.Readers...)
	}

	targetWriter := view.TargetWriter
	writerCoordinate, writerFound := targetCoordinateByLabel(coordinates, targetWriter)
	certain := targetWriter != "" && writerFound && targetWriterCoordinateUsable(s, writerCoordinate)

	greenReaders := make([]string, 0, len(view.TargetMembers))
	for name := range view.TargetMembers {
		if name == targetWriter {
			continue
		}
		if member, ok := targetCoordinateByLabel(coordinates, name); ok && targetReaderCoordinateUsable(s, member) {
			greenReaders = append(greenReaders, name)
		}
	}
	// A live one-pass omission may keep only a reader already serving on the
	// Green wire. Current SQL still owns every new admission.
	if coordinates != nil {
		for _, member := range coordinates.Members {
			if member.Lane != v1alpha1.BlueGreenLaneTarget || member.ObservedLabel == targetWriter ||
				!targetReaderCoordinateUsable(s, member) ||
				!publishedReaderHasCoordinate(s, member) || containsString(greenReaders, member.ObservedLabel) {
				continue
			}
			greenReaders = append(greenReaders, member.ObservedLabel)
		}
	}
	blueReaders = uniqueSortedNamesExcluding(blueReaders, blueWriter)
	sort.Strings(greenReaders)

	groups := BlueGreenRoleGroups{
		Reader: BlueGreenRoleGroup{Blue: blueReaders, Green: greenReaders},
	}
	if blueWriter != "" {
		groups.Writer.Blue = []string{blueWriter}
	}
	if targetWriter != "" {
		groups.Writer.Green = []string{targetWriter}
	}
	return blueGreenRoles{Groups: groups, TargetWriter: targetWriter, Certain: certain}
}

func targetCoordinateByLabel(coordinates *v1alpha1.BlueGreenCoordinateSetStatus, label string) (v1alpha1.BlueGreenMemberCoordinateStatus, bool) {
	if coordinates == nil || label == "" {
		return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
	}
	for _, member := range coordinates.Members {
		if member.Lane == v1alpha1.BlueGreenLaneTarget && member.ObservedLabel == label {
			return member, true
		}
	}
	return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
}

func targetCoordinateByHost(coordinates *v1alpha1.BlueGreenCoordinateSetStatus, host string) (v1alpha1.BlueGreenMemberCoordinateStatus, bool) {
	if coordinates == nil || host == "" {
		return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
	}
	for _, member := range coordinates.Members {
		if member.Lane == v1alpha1.BlueGreenLaneTarget && blueGreenMemberHasHost(member, host) {
			return member, true
		}
	}
	return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
}

func blueGreenMemberHasHost(member v1alpha1.BlueGreenMemberCoordinateStatus, host string) bool {
	return host != "" && (host == member.ActiveCoordinate || host == member.Address || host == member.Endpoint)
}

func committedBlueGreenCoordinate(s observe.Snapshot) string {
	if s.Resource == nil {
		return ""
	}
	return s.Resource.Status.BlueGreen.CommittedCoordinate
}

func targetCoordinateHost(member v1alpha1.BlueGreenMemberCoordinateStatus) string {
	if member.ActiveCoordinate != "" {
		return member.ActiveCoordinate
	}
	return member.Endpoint
}

// targetCoordinateUsable is the shared core of both role predicates: a
// routable host, a verified identity, and durably fresh member health. The
// role wrappers add only what distinguishes a writer from a reader.
func targetCoordinateUsable(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return targetCoordinateHost(member) != "" && member.IdentityVerified &&
		healthPhaseFresh(s, member.MemberHealth, v1alpha1.HealthHealthy)
}

func targetWriterCoordinateUsable(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return member.Candidate == nil && targetCoordinateUsable(s, member) && !member.InRecovery
}

func targetReaderCoordinateUsable(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return targetCoordinateUsable(s, member) && member.InRecovery
}

func publishedReaderHasCoordinate(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	for _, host := range s.Published.Reader.Desired.BackendHosts {
		if host == member.ActiveCoordinate || host == member.Address || host == member.Endpoint {
			return true
		}
	}
	return false
}

func uniqueSortedNamesExcluding(names []string, excluded string) []string {
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name != "" && name != excluded {
			set[name] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for name := range set {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// decideBlueGreen advances one deployment by calling each state step in
// wire order. The steps own their local rules; this entry only preserves
// precedence between them.
func decideBlueGreen(s observe.Snapshot, evidence EvidenceVerdict, health HealthVerdict, view observe.BlueGreenObservation, roles blueGreenRoles, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) BlueGreenVerdict {
	prior := s.Resource.Status.BlueGreen
	deploymentID := view.DeploymentIdentifier
	if deploymentID == "" {
		deploymentID = prior.DeploymentIdentifier
	}
	signals := checkBlueGreen(s, view, roles, prior, deploymentID)
	if prior.Source == "" {
		return startBlueGreen(s, view, roles, prior, deploymentID, signals, coordinates)
	}

	verdict := BlueGreenVerdict{
		OwnsWriter: true, OwnsReader: true, Reader: keepPublished(s.Published.Reader),
		Phase: v1alpha1.BlueGreenHolding, Source: prior.Source,
		Committed: prior.CommittedCoordinate, ReturnMode: prior.ReturnMode,
		BlockedReason: prior.BlockedReason, Coordinates: coordinates, Tick: tickWindow,
	}
	if prior.ConfirmedAt != nil {
		verdict.ConfirmedAt = prior.ConfirmedAt.Time
	} else if prior.CommittedCoordinate != "" {
		// Windows saved before ConfirmedAt use the best durable switch time.
		verdict.ConfirmedAt = s.Now
		if prior.SwitchedAt != nil {
			verdict.ConfirmedAt = prior.SwitchedAt.Time
		}
	}
	if prior.SwitchedAt != nil {
		verdict.SwitchedAt = prior.SwitchedAt.Time
	}
	if verdict.Committed != "" {
		verdict.CommittedWriter = committedGreenWriter(verdict.Coordinates, verdict.Committed)
	}

	if signals.failed {
		return failedWindow(s, verdict, health)
	}
	switchTimeout := s.BlueGreenSwitchTimeout
	if switchTimeout <= 0 {
		switchTimeout = DefaultBlueGreenSwitchTimeout
	}
	if !verdict.SwitchedAt.IsZero() && s.Now.Sub(verdict.SwitchedAt) >= switchTimeout {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: completionSwitchTimeout}
	}
	if verdict.ReturnMode != "" {
		verdict.BlockedReason = ""
		return continueSourceReturn(s, verdict, health, signals)
	}
	if verdict.Committed == "" {
		return advancePendingSwitch(s, evidence, view, roles, prior, verdict, signals)
	}
	if publishedWriterHost(s) != verdict.Committed {
		return replayGreenSwitch(s, roles, verdict)
	}
	if signals.completed {
		verdict.Coordinates = discardBlueGreenCandidates(verdict.Coordinates)
		return serveGreen(s, health, roles, verdict, signals)
	}
	if changed, ok := changeGreenWriter(s, roles, verdict); ok {
		return changed
	}
	return serveGreen(s, health, roles, verdict, signals)
}

// checkBlueGreen reads lifecycle signals without choosing a route.
func checkBlueGreen(s observe.Snapshot, view observe.BlueGreenObservation, roles blueGreenRoles, prior v1alpha1.BlueGreenStatus, deploymentID string) blueGreenSignals {
	metadata := currentMetadataFuncLifecycle(s, deploymentID)
	immediateRDS := sameDeploymentImmediateRDS(s, view, prior)
	greenOpen := greenWriterOpenNow(s, roles.TargetWriter)
	claimed := metadata.State == v1alpha1.BlueGreenMetadataFuncInProgress ||
		metadata.State == v1alpha1.BlueGreenMetadataFuncPostProcess ||
		(!metadata.Authoritative && immediateRDS && view.Exists &&
			(view.Status == blueGreenInProgress || view.Status == blueGreenPostProcessing))
	return blueGreenSignals{
		metadata:     metadata,
		immediateRDS: immediateRDS,
		greenOpen:    greenOpen,
		claimed:      claimed,
		failed: metadata.State == v1alpha1.BlueGreenMetadataFuncFailed ||
			(!metadata.Authoritative && immediateRDS && view.Exists && view.Status == blueGreenFailed),
		completed: metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted ||
			(!metadata.Authoritative && immediateRDS && view.Checked && !view.Partial &&
				(view.Exists && view.Status == blueGreenCompleted || !view.Exists)),
	}
}

func discardBlueGreenCandidates(coordinates *v1alpha1.BlueGreenCoordinateSetStatus) *v1alpha1.BlueGreenCoordinateSetStatus {
	next := copyCoordinateSet(coordinates)
	if next == nil {
		return nil
	}
	for index := range next.Members {
		next.Members[index].Candidate = nil
	}
	return next
}

// startBlueGreen handles a deployment with no saved window. A writable Green
// writer alone cannot open a window because it stays writable after completion.
func startBlueGreen(s observe.Snapshot, view observe.BlueGreenObservation, roles blueGreenRoles, prior v1alpha1.BlueGreenStatus, deploymentID string, signals blueGreenSignals, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) BlueGreenVerdict {
	if deploymentID != "" && deploymentID == prior.LastCompletedDeploymentIdentifier {
		// The deployment record outlives the switchover until its owner
		// deletes it. A conclusive absence closes the durable window
		// remnant — coordinates, discovery checkpoint, probes — and only
		// the completion latch survives so the same identifier can never
		// reopen. The cached view counts too: control consumes RDS through
		// the central worker's cache, and that cache records an absence
		// only from a live checked pass. Stale-present and error views
		// keep the latch.
		if blueGreenPresence(view) == blueGreenDeploymentAbsent {
			return BlueGreenVerdict{Closed: true, LastCompletedDeploymentIdentifier: prior.LastCompletedDeploymentIdentifier}
		}
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: prior.CompletionSource}
	}
	if completedAfterRestart(s, view, prior) {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: completionStartupRDS}
	}
	if signals.metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: completionMetadataFunc}
	}
	if signals.metadata.State == v1alpha1.BlueGreenMetadataFuncFailed {
		return BlueGreenVerdict{}
	}
	if !signals.metadata.Authoritative && signals.immediateRDS && view.Checked && view.Exists {
		switch view.Status {
		case blueGreenCompleted:
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: completionImmediateRDS}
		case blueGreenFailed:
			return BlueGreenVerdict{}
		}
	}

	source := publishedWriterHost(s)
	permitted := deploymentPermitted(s, view, prior.LastCompletedDeploymentIdentifier)
	switch {
	case signals.claimed && source != "":
		verdict := BlueGreenVerdict{
			OwnsWriter: true, OwnsReader: true, Reader: keepPublished(s.Published.Reader),
			Phase: v1alpha1.BlueGreenConfirmed, Source: source, ConfirmedAt: s.Now,
			Coordinates: coordinates, Tick: tickWindow,
		}
		return switchToGreen(s, verdict, view, roles)
	case permitted && blueWriteLocked(s) && source != "":
		return BlueGreenVerdict{
			OwnsWriter: true, OwnsReader: true, Reader: keepPublished(s.Published.Reader),
			Suspected: true, Phase: v1alpha1.BlueGreenSuspected, Source: source, Tick: tickWindow,
		}
	case permitted, preservePreparedOnUnchecked(prior, view):
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
	default:
		return BlueGreenVerdict{}
	}
}

// advancePendingSwitch holds a suspected window until confirmation and never
// publishes a Green route before the target facts resolve.
func advancePendingSwitch(s observe.Snapshot, evidence EvidenceVerdict, view observe.BlueGreenObservation, roles blueGreenRoles, prior v1alpha1.BlueGreenStatus, verdict BlueGreenVerdict, signals blueGreenSignals) BlueGreenVerdict {
	if signals.claimed || signals.greenOpen || !verdict.ConfirmedAt.IsZero() {
		if verdict.ConfirmedAt.IsZero() {
			verdict.ConfirmedAt = s.Now
		}
		verdict.Source = updateSourceWriter(s, evidence, verdict.Source)
		if len(view.TargetMembers) > 0 {
			return switchToGreen(s, verdict, view, roles)
		}
		verdict.Phase = v1alpha1.BlueGreenConfirmed
		return verdict
	}
	if preserveSuspectedWithoutWriterMonitor(prior, s, view) {
		verdict.Suspected = true
		verdict.Phase = v1alpha1.BlueGreenSuspected
		return verdict
	}
	if blueWriteLocked(s) {
		verdict.Source = updateSourceWriter(s, evidence, verdict.Source)
		verdict.Suspected = true
		verdict.Phase = v1alpha1.BlueGreenSuspected
		return verdict
	}
	return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
}

// replayGreenSwitch restores a committed one-shot when a crash happened after
// the checkpoint but before the route was published.
func replayGreenSwitch(s observe.Snapshot, roles blueGreenRoles, verdict BlueGreenVerdict) BlueGreenVerdict {
	verdict.Target = holdWriterTarget(s, verdict.Committed)
	verdict.Phase = v1alpha1.BlueGreenSwitching
	if roles.Certain {
		verdict.Reader = greenReaderTarget(s, roles, verdict.Coordinates)
	}
	if !verdict.Reader.Publish {
		verdict.Reader = keepPublished(s.Published.Reader)
	}
	return verdict
}

// changeGreenWriter moves only after the old coordinate is durably
// non-writable and the proposed coordinate is durably healthy and writable.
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
		verdict.Target = reloadWriterTarget(s, verdict.Committed)
		verdict.Reader = holdReaderRoute(s)
		verdict.Phase = v1alpha1.BlueGreenHolding
		return verdict, true
	}
	if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		verdict.Phase = v1alpha1.BlueGreenSwitching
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
	verdict.SwitchedAt = s.Now
	verdict.Phase = v1alpha1.BlueGreenSwitching
	return verdict, true
}

// serveGreen finishes every pending apply command before it may return traffic
// to the source names.
func serveGreen(s observe.Snapshot, health HealthVerdict, roles blueGreenRoles, verdict BlueGreenVerdict, signals blueGreenSignals) BlueGreenVerdict {
	if verdict.BlockedReason != "" && (s.BlueGreenTargetMonitor.Ran || s.BlueGreenCoordinateMonitor.Ran) {
		verdict.BlockedReason = ""
	}
	verdict.Reader = chooseGreenReaders(s, roles, verdict.Coordinates)
	acked := roleWorkloadConverged(s.Published.Writer, s.Workloads.Writer)
	switch s.Published.Writer.Desired.ApplyMode {
	case contract.ApplyModeHold:
		if !acked {
			verdict.Target = keepPublished(s.Published.Writer)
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
			verdict.Phase = v1alpha1.BlueGreenSwitching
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
		if signals.metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
			verdict.CompletionSource = completionMetadataFunc
		} else if signals.immediateRDS {
			verdict.CompletionSource = completionImmediateRDS
		} else {
			verdict.CompletionSource = ""
		}
		return returnToSource(s, verdict, health, completionEvidenceAt(s, signals))
	}
	verdict.Target = reloadWriterTarget(s, verdict.Committed)
	verdict.Phase = v1alpha1.BlueGreenSettling
	return verdict
}

// blueGreenObservationRequest owns the scenario's cadence and scope. The
// regular monitor checks only the current blue writer; probeGreen owns green
// coordinates in the same observation pass so they are never probed twice.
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
	if !completionObserved {
		request.TargetDiscovery = observationLane(s.Now, steadyDiscoveryInterval(s))
	}
	if completionObserved && addSourceMonitorTargets(s, &request) {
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

func addSourceMonitorTargets(s observe.Snapshot, request *ObservationRequest) bool {
	if s.Resource == nil || request == nil {
		return false
	}
	checkpoint := s.Resource.Status.Topology.LastDiscovery
	if checkpoint.Writer == "" || checkpoint.Endpoints[checkpoint.Writer] == "" {
		return false
	}
	request.Monitor.Targets = map[string]string{checkpoint.Writer: checkpoint.Endpoints[checkpoint.Writer]}
	for _, name := range checkpoint.Readers {
		if endpoint := checkpoint.Endpoints[name]; name != "" && endpoint != "" {
			request.Monitor.Targets[name] = endpoint
		}
	}
	return true
}

// setBlueGreenID carries the deployment-scoped one-shot budget and
// records completion against the same durable deployment identifier.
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
	if prior.ImmediateAttempt != nil && prior.ImmediateAttempt.DeploymentIdentifier == verdict.DeploymentIdentifier {
		attempt := *prior.ImmediateAttempt
		verdict.ImmediateAttempt = &attempt
	}
	if s.Trigger.RDSImmediate != observe.RDSImmediateNone && verdict.ImmediateAttempt != nil {
		if s.RDS.Immediate {
			verdict.ImmediateAttempt.Outcome = immediateOutcome(s.RDS.Outcome)
		} else {
			verdict.ImmediateAttempt.Outcome = v1alpha1.BlueGreenImmediateFailed
		}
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
		verdict.CompletionSource != "" || s.Trigger.RDSImmediate != observe.RDSImmediateNone {
		return
	}
	check, _, produced := liveMetadataFuncCheck(s)
	if !produced || (check.Err == "" && check.Capable && check.Status != "") {
		return
	}
	if attempt := verdict.ImmediateAttempt; attempt != nil &&
		s.Now.Sub(attempt.RequestedAt.Time) < terminalRDSPollInterval {
		return
	}
	requestedAt := metav1.NewTime(s.Now)
	verdict.ImmediateAttempt = &v1alpha1.BlueGreenImmediateAttemptStatus{
		DeploymentIdentifier: verdict.DeploymentIdentifier,
		Reason:               v1alpha1.BlueGreenImmediateMetadataFuncAbstained,
		Outcome:              v1alpha1.BlueGreenImmediateRequested,
		RequestedAt:          requestedAt,
	}
	verdict.Observation.RDSImmediate = rdsImmediateLane(s.Now, 0, observe.RDSImmediateBlueGreen)
}

// requestBlueGreenImmediate spends one deployment-scoped RDS observation only
// when a write lock opened suspicion and metadataFunc abstained.
func requestBlueGreenImmediate(s observe.Snapshot, verdict *BlueGreenVerdict) {
	view := greenView(s)
	if verdict == nil || !verdict.Suspected || verdict.DeploymentIdentifier == "" ||
		verdict.ImmediateAttempt != nil || s.Trigger.RDSImmediate != observe.RDSImmediateNone || greenWriterOpenNow(s, view.TargetWriter) {
		return
	}
	var metadataSupported *bool
	if s.Resource != nil && s.Resource.Status.BlueGreen.MetadataFunc != nil {
		metadata := s.Resource.Status.BlueGreen.MetadataFunc
		if metadata.DeploymentIdentifier == verdict.DeploymentIdentifier {
			metadataSupported = metadata.Supported
		}
	}
	if metadataSupported == nil || *metadataSupported {
		if !s.Discovery.DiscoveryAttemptedLive() {
			return
		}
		// Transient errors and empty answers spend the fallback budget only on
		// the pass that produced them. A nil answer is merely not due.
		metadata, _, produced := liveMetadataFuncCheck(s)
		if !produced || metadata.Err == "" && metadata.Capable && metadata.Status != "" {
			return
		}
	}
	reason := v1alpha1.BlueGreenImmediateMetadataFuncAbstained
	if len(view.TargetMembers) == 0 {
		reason = v1alpha1.BlueGreenImmediateCoordinatesMissing
	}
	requestedAt := metav1.NewTime(s.Now)
	verdict.ImmediateAttempt = &v1alpha1.BlueGreenImmediateAttemptStatus{
		DeploymentIdentifier: verdict.DeploymentIdentifier,
		Reason:               reason,
		Outcome:              v1alpha1.BlueGreenImmediateRequested,
		RequestedAt:          requestedAt,
	}
	verdict.Observation.RDSImmediate = rdsImmediateLane(s.Now, 0, observe.RDSImmediateBlueGreen)
}

// immediateOutcome maps an RDS worker outcome to the durable one-shot result.
func immediateOutcome(outcome string) v1alpha1.BlueGreenImmediateOutcome {
	switch outcome {
	case observe.RDSOutcomeSuccess:
		return v1alpha1.BlueGreenImmediateSuccess
	case observe.RDSOutcomeBusy:
		return v1alpha1.BlueGreenImmediateBusy
	case observe.RDSOutcomeSkipped:
		return v1alpha1.BlueGreenImmediateSkipped
	case observe.RDSOutcomeTimeout:
		return v1alpha1.BlueGreenImmediateTimeout
	default:
		return v1alpha1.BlueGreenImmediateFailed
	}
}

// switchToGreen resolves the green writer coordinate and publishes the
// one jump — writer and readers together. Until the coordinate
// resolves, the window stays Confirmed: open (suppressing failover) but
// not moving.
func switchToGreen(s observe.Snapshot, verdict BlueGreenVerdict, view observe.BlueGreenObservation, roles blueGreenRoles) BlueGreenVerdict {
	if view.Partial || !roles.Certain || !targetEvidenceReady(s, verdict, view, roles) {
		// A live deployment with missing target facts is evidence of an
		// incomplete read. An ambiguous direct role observation likewise cannot
		// authorize a destructive switch.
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

	// The first command always stops at hold. Green writable authorizes a
	// separate RESUME generation only after every writer Pod applied this
	// PAUSE-KILL-RELOAD command.
	verdict.Target = holdWriterTarget(s, coordinate)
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

	verdict.Phase = v1alpha1.BlueGreenSwitching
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
			if !targetWriterCoordinateUsable(s, coordinate) {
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

func targetWriterProposedCoordinate(member v1alpha1.BlueGreenMemberCoordinateStatus) string {
	if member.Candidate != nil && member.Candidate.Address != "" {
		return member.Candidate.Address
	}
	return targetCoordinateHost(member)
}

func targetWriterChangeConfirmed(s observe.Snapshot, oldWriter, newWriter v1alpha1.BlueGreenMemberCoordinateStatus, proposed string) bool {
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
	return blueGreenWriterNonWritableReady(s, oldWriter.WriterRoleGate) &&
		blueGreenWriterWritableReady(s, newWriter.WriterRoleGate)
}

func targetWriterCandidateSplitBrain(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return member.Candidate != nil && targetWriterSplitBrain(s, member, member, member.Candidate.Address)
}

func targetWriterSplitBrain(s observe.Snapshot, oldWriter, newWriter v1alpha1.BlueGreenMemberCoordinateStatus, proposed string) bool {
	proposedAddress, proposedPort := newWriter.Address, newWriter.Port
	if newWriter.Candidate != nil && newWriter.Candidate.Address == proposed {
		proposedAddress, proposedPort = newWriter.Candidate.Address, newWriter.Candidate.Port
	}
	if oldWriter.Address != "" && oldWriter.Address == proposedAddress &&
		oldWriter.Port > 0 && oldWriter.Port == proposedPort {
		return false
	}
	return targetWriterWritableNowAt(s, oldWriter, targetCoordinateHost(oldWriter)) &&
		targetWriterWritableNowAt(s, newWriter, proposed)
}

func targetWriterWritableNowAt(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus, coordinate string) bool {
	if coordinate == "" {
		return false
	}
	if probes, found := s.BlueGreenCoordinateMonitor.Hosts[member.ObservedLabel]; found {
		for _, probe := range []observe.BlueGreenCoordinateProbeObservation{
			probes.Active,
			probes.Candidate,
			probes.Discovered,
			probes.DNS,
		} {
			if probe.Checked && probe.Dialed == coordinate {
				return targetWriterCheckWritable(member, probe.Check)
			}
		}
	}
	if !s.BlueGreenTargetMonitor.Ran {
		return false
	}
	check, ok := s.BlueGreenTargetMonitor.Hosts[member.ObservedLabel]
	if !ok || (coordinate != member.Endpoint && check.Address != coordinate) {
		return false
	}
	return targetWriterCheckWritable(member, check)
}

// writable is the one writer-role fact: the host answered, accepts writes,
// and is not replaying. Every writable judgement reads through here.
func writable(check observe.HostCheck) bool {
	return check.Reachable && !check.ReadOnly && !check.InRecovery
}

func targetWriterCheckWritable(member v1alpha1.BlueGreenMemberCoordinateStatus, check observe.HostCheck) bool {
	return blueGreenMonitorIdentityVerified(member.ObservedLabel, member.Port, check) && writable(check)
}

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
	if !s.BlueGreenTargetMonitor.Ran {
		return false
	}
	check, ok := s.BlueGreenTargetMonitor.Hosts[greenWriter]
	return ok && writable(check)
}

// completionEvidenceAt returns only a conclusive, deployment-scoped terminal
// observation. MetadataFunc is authoritative when available; the one-shot RDS
// result supplies the timestamp only when that function abstained.
func completionEvidenceAt(s observe.Snapshot, signals blueGreenSignals) time.Time {
	metadata := signals.metadata
	if metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
		return metadata.ObservedAt
	}
	if !signals.immediateRDS {
		return time.Time{}
	}
	if !s.RDS.ObservedAt.IsZero() {
		return s.RDS.ObservedAt
	}
	if s.Resource != nil && s.Resource.Status.RDS.BluegreenRefreshedAt != nil {
		return s.Resource.Status.RDS.BluegreenRefreshedAt.Time
	}
	return time.Time{}
}

// returnToSource is the post-completion name cleanup. The core SQL
// checkpoint must be newer than completion and every source endpoint must
// pass identity, role, and durable health validation. The old direct IP is
// diagnostic state, not a return gate: a legitimate address change must not
// strand traffic on the temporary Green coordinate.
func returnToSource(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, completedAt time.Time) BlueGreenVerdict {
	if verdict.Committed == "" {
		// Completed without us ever moving: nothing to clean up.
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: verdict.CompletionSource}
	}
	writer, reader, _, ok := sourceReturnTargets(s, verdict, health, completedAt)
	if !ok {
		verdict.Phase = v1alpha1.BlueGreenSettling
		verdict.Target = reloadWriterTarget(s, verdict.Committed)
		verdict.Reader = keepPublished(s.Published.Reader)
		return verdict
	}
	verdict.Phase = v1alpha1.BlueGreenSettling
	verdict.ReturnMode = v1alpha1.BlueGreenReturnReload
	verdict.Source = writer.Desired.BackendHosts[0]
	verdict.Target = writer
	verdict.Reader = reader
	return verdict
}

func sourceReturnTargets(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, completedAt time.Time) (RoleTarget, RoleTarget, bool, bool) {
	writerAnswer, answered := s.Monitor.Hosts[clusterWriterProbeName]
	if !answered || !writable(writerAnswer) ||
		!publishedGroupAddress(s, []string{verdict.Committed}, writerAnswer) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	if s.Resource == nil || completedAt.IsZero() || s.Resource.Status.Topology.LastDiscovery.ObservedAt == nil ||
		!s.Resource.Status.Topology.LastDiscovery.ObservedAt.Time.After(completedAt) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	// The monitor still reflects the durable checkpoint when live SQL changes
	// in this pass. Save that SQL first, then validate both roles next pass.
	if sourceTopologyChangedThisPass(s) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	return checkedSourceReturnTargets(s, health)
}

func checkedSourceReturnTargets(s observe.Snapshot, health HealthVerdict) (RoleTarget, RoleTarget, bool, bool) {
	if s.Resource == nil || !s.SourceMonitor.Ran {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	checkpoint := s.Resource.Status.Topology.LastDiscovery
	writerEndpoint := checkpoint.Endpoints[checkpoint.Writer]
	if checkpoint.Writer == "" || writerEndpoint == "" {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	check, ok := s.SourceMonitor.Hosts[checkpoint.Writer]
	if !ok || !check.Reachable || check.ReadOnly || check.InRecovery ||
		!health.Healthy(s, checkpoint.Writer) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	writer := reloadWriterTarget(s, writerEndpoint)
	reader, settled := returnReaderTarget(s, checkpoint, writer, health)
	return writer, reader, settled, true
}

// returnReaderTarget is the whole reader return in one decision, from
// durable inputs only — the post-completion checkpoint and the floored
// health verdicts — so a restart replays the exact same answer. Two proofs,
// one jump. First, the reader endpoint (cluster-ro) must answer from a
// coordinate proved by the serving Green group or the restored source
// reader group: the cluster endpoints are the owner-designated proof that
// AWS finished the endpoint handoff, so an answer outside both groups means
// the old world is still routing. Second,
// every restored reader name must have resolved by the durable health law
// alone — Healthy joins, Unhealthy is excluded, anything else holds the
// published green wire whole; reads keep flowing on the healthy IPs. A
// writer answering the reader endpoint is conclusive only when the
// restored group resolved to nothing — the true no-reader cluster. An
// extra reload onto the writer is never free: a reconnect storm, skewed
// balancing, and load on the busiest backend.
func returnReaderTarget(s observe.Snapshot, checkpoint v1alpha1.DiscoveryStatus, writer RoleTarget, health HealthVerdict) (RoleTarget, bool) {
	answer, answered := s.Monitor.Hosts[clusterReaderProbeName]
	if !answered || !answer.Reachable {
		return keepPublished(s.Published.Reader), false
	}
	restored := map[string]string{}
	unresolved := false
	for _, name := range checkpoint.Readers {
		if name == "" || name == checkpoint.Writer || checkpoint.Endpoints[name] == "" {
			continue
		}
		switch {
		case health.Healthy(s, name):
			restored[name] = checkpoint.Endpoints[name]
		case health.Unhealthy(s, name):
			// Confirmedly dead: the durable law resolved it out.
		default:
			unresolved = true
		}
	}
	if !answer.InRecovery {
		if !unresolved && len(restored) == 0 &&
			publishedGroupAddress(s, s.Published.Reader.Desired.BackendHosts, answer) {
			return readerTargetFromHosts(s, nil, writer), true
		}
		return keepPublished(s.Published.Reader), false
	}
	if unresolved || len(restored) == 0 {
		return keepPublished(s.Published.Reader), false
	}
	target := readerTargetFromHosts(s, sortedHosts(restored), writer)
	if slices.Equal(s.Published.Reader.Desired.BackendHosts, target.Desired.BackendHosts) {
		// The jump already happened; replaying the same answer settles it.
		return target, true
	}
	endpointReady := publishedGroupAddress(s, s.Published.Reader.Desired.BackendHosts, answer)
	for name := range restored {
		check, ok := s.SourceMonitor.Hosts[name]
		endpointReady = endpointReady || ok && check.Reachable && check.InRecovery &&
			check.Address == answer.Address && check.Port == answer.Port
	}
	if !endpointReady {
		return keepPublished(s.Published.Reader), false
	}
	return target, true
}

// publishedGroupAddress reports whether an endpoint answered from a coordinate
// the given wire group serves now. DNS representations use only this pass's
// verified target probe; durable candidates cannot prove endpoint handoff.
func publishedGroupAddress(s observe.Snapshot, hosts []string, answer observe.HostCheck) bool {
	if !answer.Reachable || answer.Address == "" || answer.Port <= 0 {
		return false
	}
	published := map[string]bool{}
	for _, host := range hosts {
		if bare, _, err := net.SplitHostPort(host); err == nil {
			host = bare
		}
		published[host] = true
	}
	if published[answer.Address] && answer.Port == backendPort(s) {
		return true
	}
	if s.Resource == nil || s.Resource.Status.BlueGreen.Coordinates == nil {
		return false
	}
	for _, member := range s.Resource.Status.BlueGreen.Coordinates.Members {
		if member.Lane != v1alpha1.BlueGreenLaneTarget {
			continue
		}
		host := targetCoordinateHost(member)
		if bare, _, err := net.SplitHostPort(host); err == nil {
			host = bare
		}
		if !published[host] {
			continue
		}
		if check, ok := s.BlueGreenTargetMonitor.Hosts[member.ObservedLabel]; ok &&
			check.Reachable && check.Address == answer.Address && check.Port == answer.Port {
			return true
		}
	}
	return false
}

func sourceTopologyChangedThisPass(s observe.Snapshot) bool {
	if s.Resource == nil {
		return false
	}
	prior := s.Resource.Status.Topology.LastDiscovery
	current := reportDiscoveryCheckpoint(s)
	prior.ObservedAt = nil
	current.ObservedAt = nil
	return !equality.Semantic.DeepEqual(prior, current)
}

func continueSourceReturn(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, signals blueGreenSignals) BlueGreenVerdict {
	var writer, reader RoleTarget
	var readerSettled, ok bool
	switch verdict.ReturnMode {
	case v1alpha1.BlueGreenReturnReload:
		// ReturnMode and LastDiscovery first land in the same checkpoint. A
		// live topology change lands before its monitor pass, so hold both roles
		// until the next pass can validate and replace the whole return command.
		if !sourceTopologyChangedThisPass(s) {
			writer, reader, readerSettled, ok = checkedSourceReturnTargets(s, health)
		}
		if ok {
			verdict.Source = writer.Desired.BackendHosts[0]
		}
	case v1alpha1.BlueGreenReturnSwitch:
		writer = switchWriterTarget(s, verdict.Source)
		if s.Resource != nil && writer.Publish {
			reader, readerSettled = returnReaderTarget(s, s.Resource.Status.Topology.LastDiscovery, writer, health)
			ok = true
		}
	default:
		// Unknown durable commands fail closed: keep ownership and the current
		// wire rather than guessing which connection semantics were intended.
		verdict.Phase = v1alpha1.BlueGreenWaiting
		return verdict
	}

	if !ok {
		verdict.Phase = v1alpha1.BlueGreenWaiting
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		return verdict
	}
	// The reader must have jumped — a held wire never closes the record,
	// and no timer may close it before the jump published: closing early
	// would hand the migration to the ordinary machine as extra reloads.
	// The wire keeps serving on green either way; only observation waits.
	if !readerSettled {
		verdict.Target = writer
		verdict.Reader = reader
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	writerMatches := publishedDesiredMatches(s.Published.Writer, writer)
	readerMatches := publishedDesiredMatches(s.Published.Reader, reader)
	if !writerMatches || !readerMatches {
		verdict.Target = writer
		verdict.Reader = reader
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	if !roleWorkloadConverged(s.Published.Writer, s.Workloads.Writer) ||
		!roleWorkloadConverged(s.Published.Reader, s.Workloads.Reader) {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	if !signals.completed {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	switch {
	case signals.metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted:
		verdict.CompletionSource = completionMetadataFunc
	case signals.completed:
		verdict.CompletionSource = completionImmediateRDS
	}
	return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: verdict.CompletionSource}
}

func publishedDesiredMatches(published observe.RolePublished, target RoleTarget) bool {
	if !published.Exists || !target.Publish {
		return false
	}
	current := published.Desired
	want := target.Desired
	current.DesiredGeneration = 0
	want.DesiredGeneration = 0
	// Scenario targets are built before the negotiated contract dialect is
	// attached by Decide. The return state machine owns routing/config equality;
	// upgrade planning owns dialect changes. Compare against the dialect already
	// on the durable published payload, then require its exact agent ack below.
	want.ContractVersion = current.ContractVersion
	return equality.Semantic.DeepEqual(current, want)
}

type blueWriteLockObservation uint8

const (
	blueWriteLockUnchecked blueWriteLockObservation = iota
	blueWriteLockClear
	blueWriteLockLocked
)

// blueWriteLockState distinguishes a missing writer probe from a probe that
// actually disproved the write lock. A target-only monitor pass sets Ran=true
// but remains Unchecked for the published blue writer.
func blueWriteLockState(s observe.Snapshot) blueWriteLockObservation {
	name := instanceNameOf(publishedWriterHost(s))
	if name == "" || !s.SourceMonitor.Ran {
		return blueWriteLockUnchecked
	}
	check, ok := s.SourceMonitor.Hosts[name]
	if !ok {
		return blueWriteLockUnchecked
	}
	if check.Reachable && check.ReadOnly && !check.InRecovery {
		return blueWriteLockLocked
	}
	return blueWriteLockClear
}

// blueWriteLocked reports the writer we currently route to as reachable but
// read-only while still NOT in recovery — the blue write-lock that leads a
// switchover (measured +8.6s).
func blueWriteLocked(s observe.Snapshot) bool {
	return blueWriteLockState(s) == blueWriteLockLocked
}

// updateSourceWriter repoints an open-but-uncommitted window's source to the
// live blue writer when a blue-internal failover moved it. Only a confirmed,
// writable, reachable new writer wins;
// anything less keeps the current anchor.
func updateSourceWriter(s observe.Snapshot, evidence EvidenceVerdict, current string) string {
	writer := s.Resource.Status.Topology.Writer
	if s.Discovery.DiscoveryAvailable() && s.Discovery.Writer != "" {
		writer = s.Discovery.Writer
	}
	if writer == "" || writer == instanceNameOf(current) {
		return current
	}
	// Two-source confirmation, not a single-pass flicker: only a
	// Confirmed evidence writer — two independent observations agreeing —
	// re-anchors the source. A raw discovery blip does not move it.
	if evidence.Confidence != ConfidenceConfirmed || evidence.Writer != writer {
		return current
	}
	check, ok := s.SourceMonitor.Hosts[writer]
	if !ok || !check.Reachable || check.ReadOnly || check.InRecovery {
		return current
	}
	if endpoint, resolved := endpointOf(s, writer); resolved {
		return endpoint
	}
	return current
}

// failedWindow implements the FAILED transition:
//   - before any commit: stop — nothing moved, close the window;
//   - after the commit: wait until the source observes healthy, then go
//     back to it physically (pause-kill-reload-resume, unlike the
//     completed-path name cleanup) and finish;
//   - the return itself closes the window, so a FAILED echo afterwards
//     never reaches this code — the window is already gone.
func failedWindow(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict) BlueGreenVerdict {
	if verdict.Committed == "" {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted}
	}
	if !sourceHealthy(s, verdict.Source, health) {
		verdict.Phase = v1alpha1.BlueGreenWaiting
		return verdict
	}
	verdict.Phase = v1alpha1.BlueGreenSettling
	verdict.ReturnMode = v1alpha1.BlueGreenReturnSwitch
	verdict.Target = switchWriterTarget(s, verdict.Source)
	return verdict
}

// sourceHealthy requires saved health and a current writable check. Health
// alone only debounces reachability and cannot prove write capability.
func sourceHealthy(s observe.Snapshot, sourceHost string, health HealthVerdict) bool {
	if !s.SourceMonitor.Ran {
		return false
	}
	name := instanceNameOf(sourceHost)
	check, ok := s.SourceMonitor.Hosts[name]
	return health.Healthy(s, name) && ok && writable(check)
}

// greenClonePattern names the auto-generated green clones. It is used for
// write-open detection and to keep transient names out of ordinary readers.
var greenClonePattern = regexp.MustCompile(`^(.+)-green-[a-z0-9]{6}$`)

func blockGreenReaders(s observe.Snapshot, names []string, block map[string]bool) map[string]bool {
	candidates := append([]string(nil), names...)
	if s.Resource != nil {
		for name := range s.Resource.Status.Topology.PendingReaders {
			candidates = append(candidates, name)
		}
	}
	for _, name := range candidates {
		instance, listed := s.RDS.Instances[name]
		allowed := s.Resource != nil && s.Resource.Status.BlueGreen.Source == "" &&
			s.RDS.Outcome == observe.RDSOutcomeSuccess && listed && instance.Endpoint != "" && !rdsInstanceLeaving(instance.Status)
		if !greenClonePattern.MatchString(name) || allowed {
			continue
		}
		if block == nil {
			block = map[string]bool{}
		}
		block[name] = true
	}
	return block
}

type blueGreenDeploymentPresence uint8

const (
	blueGreenDeploymentUnchecked blueGreenDeploymentPresence = iota
	blueGreenDeploymentPresent
	blueGreenDeploymentAbsent
)

// blueGreenPresence separates a conclusive absence from a pass that did not
// establish any deployment fact. Partial observations can prove presence but
// cannot prove absence.
func blueGreenPresence(view observe.BlueGreenObservation) blueGreenDeploymentPresence {
	switch {
	case !view.Checked || view.Err != "" || (!view.Exists && view.Partial):
		return blueGreenDeploymentUnchecked
	case view.Exists:
		return blueGreenDeploymentPresent
	default:
		return blueGreenDeploymentAbsent
	}
}

// preservePreparedOnUnchecked bridges only the due/save race for the same
// deployment epoch. Checked absence and every other prior phase fall through.
func preservePreparedOnUnchecked(prior v1alpha1.BlueGreenStatus, view observe.BlueGreenObservation) bool {
	return prior.Phase == v1alpha1.BlueGreenPrepared &&
		prior.DeploymentIdentifier != "" &&
		view.DeploymentIdentifier == prior.DeploymentIdentifier &&
		blueGreenPresence(view) == blueGreenDeploymentUnchecked
}

// preserveSuspectedWithoutWriterMonitor prevents a partial observation pass
// from cancelling an open suspicion window. A checked deployment absence
// remains a valid cancellation fact and falls through to the normal close path.
func preserveSuspectedWithoutWriterMonitor(prior v1alpha1.BlueGreenStatus, s observe.Snapshot, view observe.BlueGreenObservation) bool {
	return prior.Phase == v1alpha1.BlueGreenSuspected && blueWriteLockState(s) == blueWriteLockUnchecked &&
		blueGreenPresence(view) != blueGreenDeploymentAbsent
}

// deploymentKnown reports a blue/green deployment is present — either this
// pass's fresh RDS view shows it, or the durable green record carries its
// coordinates (so Prepared/Suspected and the fast tick survive Skipped
// passes and restarts).
func deploymentKnown(s observe.Snapshot, view observe.BlueGreenObservation) bool {
	fresh := liveRDS(s)
	// A Fresh durable cache is sufficient to expose an existing deployment as
	// Prepared. It is not sufficient to claim an active switch: claimed and
	// switching states still require live RDS/SQL/monitor evidence above.
	return (fresh || view.FromCache) && blueGreenPresence(view) == blueGreenDeploymentPresent
}

// deploymentPermitted allows only a known, non-terminal deployment that has
// not already completed under the same identifier.
func deploymentPermitted(s observe.Snapshot, view observe.BlueGreenObservation, completedID string) bool {
	if view.DeploymentIdentifier == "" || view.DeploymentIdentifier == completedID || !deploymentKnown(s, view) {
		return false
	}
	switch view.Status {
	case blueGreenCompleted, blueGreenFailed:
		return false
	default:
		return true
	}
}

// liveRDS is deliberately narrower than a Fresh status.rds cache. Cached RDS
// metadata can support ordinary topology evidence, but it cannot confirm or
// complete an active Blue/Green window whose state may have changed since the
// periodic describe. Those transitions require the window's immediate call.
func liveRDS(s observe.Snapshot) bool {
	return s.RDS.Outcome == observe.RDSOutcomeSuccess && !s.RDS.FromCache
}

// sameDeploymentImmediateCache accepts cached switch evidence only when it was
// produced by this open window's one-shot observation.
func sameDeploymentImmediateCache(s observe.Snapshot, view observe.BlueGreenObservation, prior v1alpha1.BlueGreenStatus) bool {
	return prior.Source != "" && s.RDS.Outcome == observe.RDSOutcomeSuccess && s.RDS.FromCache &&
		view.FromImmediateCache && view.DeploymentIdentifier != "" &&
		view.DeploymentIdentifier == prior.DeploymentIdentifier
}

// sameDeploymentImmediateRDS is the only RDS lifecycle fallback. Periodic
// cache values may prepare target discovery, but they cannot open, advance,
// or close an active switch window.
func sameDeploymentImmediateRDS(s observe.Snapshot, view observe.BlueGreenObservation, prior v1alpha1.BlueGreenStatus) bool {
	if view.DeploymentIdentifier == "" || prior.DeploymentIdentifier == "" ||
		view.DeploymentIdentifier != prior.DeploymentIdentifier || s.RDS.Outcome != observe.RDSOutcomeSuccess {
		return false
	}
	return s.RDS.Immediate || sameDeploymentImmediateCache(s, view, prior)
}

// scopeViewToWindow pins the observation to the open window's deployment
// and resolves the identifier when the pass itself carries none — from the
// strongest identity down to the weakest continuity fact.
func scopeViewToWindow(s observe.Snapshot, view observe.BlueGreenObservation) observe.BlueGreenObservation {
	prior := s.Resource.Status.BlueGreen
	if prior.Source != "" && prior.DeploymentIdentifier != "" &&
		view.DeploymentIdentifier != "" && view.DeploymentIdentifier != prior.DeploymentIdentifier {
		// An open window is deployment-scoped. A newly observed deployment may
		// prepare independently after this window closes, but its RDS inventory
		// and target SQL result cannot mutate the active window.
		view = observe.BlueGreenObservation{DeploymentIdentifier: prior.DeploymentIdentifier}
	}
	if view.DeploymentIdentifier == "" && !view.Checked && !view.FromCache {
		// A pass that did not look keeps the durable identity — not-looked
		// is never absence.
		view.DeploymentIdentifier = prior.DeploymentIdentifier
	}
	if view.DeploymentIdentifier == "" && prior.Source != "" {
		// An open window keeps its identity even through a checked absence;
		// the close paths judge that fact, not this resolver.
		view.DeploymentIdentifier = prior.DeploymentIdentifier
	}
	if view.DeploymentIdentifier == "" {
		// Between B/G cadences the durable RDS cache still names the
		// deployment this pass belongs to.
		view.DeploymentIdentifier = s.Resource.Status.RDS.BlueGreen.DeploymentIdentifier
	}
	return view
}

// targetDiscoveryOrCheckpoint returns this pass's target discovery, or the
// durable checkpoint when no live attempt ran — continuity across Skipped
// passes and restarts.
func targetDiscoveryOrCheckpoint(s observe.Snapshot) observe.DiscoveryObservation {
	discovery := s.BlueGreenTargetDiscovery
	if discovery.DiscoveryAvailable() || discovery.DiscoveryAttemptedLive() {
		return discovery
	}
	checkpoint := s.Resource.Status.BlueGreen.TargetDiscovery
	if checkpoint == nil || checkpoint.DeploymentIdentifier == "" || checkpoint.ObservedAt == nil {
		return discovery
	}
	return observe.DiscoveryObservation{
		Ran:                  true,
		Source:               observe.DiscoverySourceCached,
		ObservedAt:           checkpoint.ObservedAt.Time,
		DeploymentIdentifier: checkpoint.DeploymentIdentifier,
		Writer:               checkpoint.Writer,
		Readers:              append([]string(nil), checkpoint.Readers...),
		Endpoints:            copyNameMap(checkpoint.Endpoints),
		Port:                 checkpoint.Port,
	}
}

// greenView combines RDS lifecycle facts with the same deployment's
// SQL target topology. RDS members may annotate SQL names with slow metadata,
// but they can neither create a member nor choose its role.
func greenView(s observe.Snapshot) observe.BlueGreenObservation {
	view := s.RDS.BlueGreen
	if s.Resource == nil {
		view.TargetWriter = ""
		view.TargetMembers = nil
		return view
	}
	view = scopeViewToWindow(s, view)
	rdsMembers := view.TargetMembers
	view.TargetWriter = ""
	view.TargetMembers = map[string]observe.RDSInstance{}

	discovery := targetDiscoveryOrCheckpoint(s)
	if !discovery.DiscoveryAvailable() || discovery.DeploymentIdentifier == "" ||
		discovery.DeploymentIdentifier != view.DeploymentIdentifier {
		return view
	}

	metadata := map[string]observe.RDSInstance{}
	for name, member := range rdsMembers {
		metadata[name] = member
	}
	if s.Resource.Status.RDS.BlueGreen.DeploymentIdentifier == discovery.DeploymentIdentifier {
		for name, member := range s.Resource.Status.RDS.BlueGreen.TargetInventory {
			metadata[name] = observe.RDSInstance{
				Status: member.Status, AZ: member.AZ, DBI: member.DBI,
			}
		}
	}
	port := discovery.Port
	if port <= 0 {
		port = s.Resource.Spec.Discovery.Port
	}
	if port <= 0 {
		port = 5432
	}
	names := append([]string{discovery.Writer}, discovery.Readers...)
	for _, name := range names {
		endpoint := discovery.Endpoints[name]
		if name == "" || endpoint == "" {
			continue
		}
		member := observe.RDSInstance{Endpoint: endpoint, Port: port}
		if extra, found := metadata[name]; found {
			member.Status = extra.Status
			member.AZ = extra.AZ
			member.DBI = extra.DBI
		}
		view.TargetMembers[name] = member
	}
	if _, found := view.TargetMembers[discovery.Writer]; !found {
		return view
	}
	view.TargetWriter = discovery.Writer
	return view
}

// reportBlueGreen projects the decided scenario and its durable facts without
// reinterpreting RDS inventory, SQL roles, or monitor coordinates.
func reportBlueGreen(s observe.Snapshot, bg BlueGreenVerdict) v1alpha1.BlueGreenStatus {
	status := v1alpha1.BlueGreenStatus{
		Phase:                             bg.Phase,
		DeploymentIdentifier:              bg.DeploymentIdentifier,
		LastCompletedDeploymentIdentifier: bg.LastCompletedDeploymentIdentifier,
		CompletionSource:                  bg.CompletionSource,
		Source:                            bg.Source,
		CommittedCoordinate:               bg.Committed,
		ReturnMode:                        bg.ReturnMode,
		BlockedReason:                     bg.BlockedReason,
		Coordinates:                       copyCoordinateSet(bg.Coordinates),
		ImmediateAttempt:                  bg.ImmediateAttempt,
		MetadataFunc:                      reportMetadataFunc(s),
	}
	if !terminalBlueGreenCompleted(bg) {
		status.TargetDiscovery = reportTargetDiscovery(s, bg.DeploymentIdentifier)
	}
	if !bg.ConfirmedAt.IsZero() {
		confirmedAt := metav1.NewTime(bg.ConfirmedAt)
		status.ConfirmedAt = &confirmedAt
	}
	if !bg.SwitchedAt.IsZero() {
		switchedAt := metav1.NewTime(bg.SwitchedAt)
		status.SwitchedAt = &switchedAt
	}
	return status
}

func copyCoordinateSet(input *v1alpha1.BlueGreenCoordinateSetStatus) *v1alpha1.BlueGreenCoordinateSetStatus {
	if input == nil {
		return nil
	}
	out := &v1alpha1.BlueGreenCoordinateSetStatus{Members: make([]v1alpha1.BlueGreenMemberCoordinateStatus, len(input.Members))}
	for i := range input.Members {
		out.Members[i] = copyBlueGreenMemberCoordinate(input.Members[i])
	}
	return out
}

// reportTargetDiscovery advances target SQL truth only from a complete live
// observation scoped to the current deployment epoch.
func reportTargetDiscovery(s observe.Snapshot, deploymentID string) *v1alpha1.BlueGreenTargetDiscoveryStatus {
	var prior *v1alpha1.BlueGreenTargetDiscoveryStatus
	if current := s.Resource.Status.BlueGreen.TargetDiscovery; current != nil &&
		current.DeploymentIdentifier == deploymentID {
		prior = copyTargetDiscoveryStatus(current)
	}
	observation := s.BlueGreenTargetDiscovery
	if observation.Source != observe.DiscoverySourceLive || observation.Err != "" ||
		observation.Writer == "" || observation.ObservedAt.IsZero() ||
		observation.DeploymentIdentifier == "" || observation.DeploymentIdentifier != deploymentID {
		return prior
	}
	observedAt := metav1.NewTime(observation.ObservedAt)
	return &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: observation.DeploymentIdentifier,
		Writer:               observation.Writer,
		Readers:              append([]string(nil), observation.Readers...),
		Endpoints:            copyNameMap(observation.Endpoints),
		Port:                 observation.Port,
		ObservedAt:           &observedAt,
	}
}

func copyTargetDiscoveryStatus(current *v1alpha1.BlueGreenTargetDiscoveryStatus) *v1alpha1.BlueGreenTargetDiscoveryStatus {
	if current == nil {
		return nil
	}
	copied := *current
	copied.Readers = append([]string(nil), current.Readers...)
	copied.Endpoints = copyNameMap(current.Endpoints)
	if current.ObservedAt != nil {
		copied.ObservedAt = current.ObservedAt.DeepCopy()
	}
	return &copied
}

// reportMetadataFunc advances the durable metadata function state only from
// this pass's paced monitor metadata answer and preserves the prior state on
// every other pass.
func reportMetadataFunc(s observe.Snapshot) *v1alpha1.BlueGreenMetadataFuncStatus {
	deploymentID := greenView(s).DeploymentIdentifier
	var prior *v1alpha1.BlueGreenMetadataFuncStatus
	if s.Resource != nil && s.Resource.Status.BlueGreen.MetadataFunc != nil {
		value := *s.Resource.Status.BlueGreen.MetadataFunc
		if value.ObservedAt != nil {
			observed := *value.ObservedAt
			value.ObservedAt = &observed
		}
		if value.DeploymentIdentifier == "" || value.DeploymentIdentifier == deploymentID {
			prior = &value
		}
	}
	check, _, live := liveMetadataFuncCheck(s)
	if !live {
		return prior
	}
	next := &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: deploymentID,
		State:                classifyMetadataFunc(check),
		RawStatus:            check.Status,
		Error:                check.Err,
		TargetEndpoint:       check.TargetEndpoint,
		TargetPort:           check.TargetPort,
	}
	if check.Capable {
		supported := true
		next.Supported = &supported
	} else if check.Err == "" {
		supported := false
		next.Supported = &supported
	}
	if next.State == v1alpha1.BlueGreenMetadataFuncCompleted &&
		!metadataFuncCompletionBelongsTo(s, deploymentID) {
		return prior
	}
	if prior != nil && prior.State == v1alpha1.BlueGreenMetadataFuncCompleted &&
		sameMetadataFuncDeployment(s) && next.State != v1alpha1.BlueGreenMetadataFuncCompleted {
		return prior
	}
	if prior != nil && sameMetadataFuncStatus(*prior, *next) {
		next.ObservedAt = prior.ObservedAt
	} else if !s.Now.IsZero() {
		observed := metav1.NewTime(s.Now)
		next.ObservedAt = &observed
	}
	return next
}

func sameMetadataFuncDeployment(s observe.Snapshot) bool {
	if s.Resource == nil || s.Resource.Status.BlueGreen.DeploymentIdentifier == "" {
		return false
	}
	current := greenView(s).DeploymentIdentifier
	return current == "" || current == s.Resource.Status.BlueGreen.DeploymentIdentifier
}

// sameMetadataFuncStatus compares semantic metadata function output while
// deliberately ignoring its observation timestamp.
func sameMetadataFuncStatus(a, b v1alpha1.BlueGreenMetadataFuncStatus) bool {
	return a.DeploymentIdentifier == b.DeploymentIdentifier &&
		(a.Supported == nil && b.Supported == nil ||
			a.Supported != nil && b.Supported != nil && *a.Supported == *b.Supported) &&
		a.State == b.State &&
		a.RawStatus == b.RawStatus && a.Error == b.Error &&
		a.TargetEndpoint == b.TargetEndpoint && a.TargetPort == b.TargetPort
}

// metadataFuncStatusEqual compares optional durable status values without
// treating timestamp-only differences as a new state.
func metadataFuncStatusEqual(a, b *v1alpha1.BlueGreenMetadataFuncStatus) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return sameMetadataFuncStatus(*a, *b)
}

// metadataFuncStateLabel supplies the change-event label for an absent or typed state.
func metadataFuncStateLabel(status *v1alpha1.BlueGreenMetadataFuncStatus) string {
	if status == nil {
		return "Unobserved"
	}
	if status.Supported != nil && !*status.Supported {
		return "Unsupported"
	}
	if status.State == "" {
		return "Unobserved"
	}
	return string(status.State)
}
