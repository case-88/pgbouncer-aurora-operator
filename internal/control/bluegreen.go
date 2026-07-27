// Blue/green lifecycle routing and status projection.
package control

import (
	"regexp"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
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

// conclusiveMetadataFuncState reports whether a metadata-function state can close or reject a window.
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
	if s.MetadataFunc != nil && s.MetadataFunc.Checked {
		return *s.MetadataFunc, s.Now, true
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
	invalidMetadata := prior.MetadataFunc != nil && prior.MetadataFunc.DeploymentIdentifier != "" &&
		prior.MetadataFunc.DeploymentIdentifier != deploymentID
	if prior.DeploymentIdentifier == deploymentID && !invalidCompleted && !invalidTarget && !invalidMetadata {
		return s
	}

	// Function availability is an engine capability, not a lifecycle fact.
	// Keep it visible across deployment epochs without binding it to the new
	// epoch or reusing the old source-specific shortcut.
	var metadataCapability *v1alpha1.BlueGreenMetadataFuncStatus
	if prior.MetadataFunc != nil && prior.MetadataFunc.Supported != nil {
		supported := *prior.MetadataFunc.Supported
		metadataCapability = &v1alpha1.BlueGreenMetadataFuncStatus{Supported: &supported}
		if prior.MetadataFunc.ObservedAt != nil {
			metadataCapability.ObservedAt = prior.MetadataFunc.ObservedAt.DeepCopy()
		}
	}
	s.Resource = s.Resource.DeepCopy()
	s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		DeploymentIdentifier:              deploymentID,
		LastCompletedDeploymentIdentifier: prior.LastCompletedDeploymentIdentifier,
		MetadataFunc:                      metadataCapability,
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

// completedMetadataFuncLifecycle restores a deployment-scoped completed answer from durable status.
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
	requestSuspectedRDS(s, &verdict)
	requestTerminalRDS(s, &verdict)
	return verdict
}

// terminalBlueGreenCompleted marks the latched end state: the scenario
// completed and no window remains open. Only the completion latch itself
// (identifiers, metadataFunc) stays durable past this point.
func terminalBlueGreenCompleted(verdict BlueGreenVerdict) bool {
	return verdict.Phase == v1alpha1.BlueGreenCompleted && verdict.Source == "" && verdict.ReturnMode == ""
}

// decideBlueGreen advances one deployment by calling each state step in
// wire order. The steps own their local rules; this entry only preserves
// precedence between them.
func decideBlueGreen(s observe.Snapshot, evidence EvidenceVerdict, health HealthVerdict, view observe.BlueGreenObservation, roles blueGreenRoles, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) BlueGreenVerdict {
	prior := s.Resource.Status.BlueGreen
	if prior.Phase == v1alpha1.BlueGreenSettled {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: prior.CompletionSource}
	}
	deploymentID := view.DeploymentIdentifier
	if deploymentID == "" {
		deploymentID = prior.DeploymentIdentifier
	}
	signals := checkBlueGreen(s, view, roles, prior, deploymentID)
	if prior.Source == "" {
		return startBlueGreen(s, view, prior, deploymentID, signals, coordinates)
	}
	phase := prior.Phase
	if phase == "" {
		phase = v1alpha1.BlueGreenHolding
	}
	verdict := BlueGreenVerdict{
		OwnsWriter: true, OwnsReader: true, Reader: keepPublished(s.Published.Reader), Coordinates: coordinates, Tick: tickWindow,
		Phase: phase, Source: prior.Source, Committed: prior.CommittedCoordinate, ReturnMode: prior.ReturnMode,
		CompletionSource: prior.CompletionSource, BlockedReason: prior.BlockedReason,
	}
	if prior.ConfirmedAt != nil {
		verdict.ConfirmedAt = prior.ConfirmedAt.Time
	} else if prior.CommittedCoordinate != "" { // Old windows use their best durable switch time.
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
		verdict.CompletionSource = terminalCompletionSource(signals, verdict.CompletionSource, completionSwitchTimeout)
		if verdict.ReturnMode != "" {
			return continueSourceReturn(s, verdict, health, signals)
		}
		writer, reader, _, ok := checkpointReturnTargets(s, health, false)
		if !ok {
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: verdict.CompletionSource}
		}
		verdict.Phase = v1alpha1.BlueGreenSettling
		verdict.ReturnMode = v1alpha1.BlueGreenReturnReload
		verdict.Source = writer.Desired.BackendHosts[0]
		verdict.Target = writer
		verdict.Reader = reader
		return verdict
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
	} else if verdict.Phase != v1alpha1.BlueGreenResuming { // Finish the saved RESUME before another writer episode.
		if changed, ok := changeGreenWriter(s, roles, verdict); ok {
			return changed
		}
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

// discardBlueGreenCandidates clears transient coordinate candidates after terminal completion.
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
func startBlueGreen(s observe.Snapshot, view observe.BlueGreenObservation, prior v1alpha1.BlueGreenStatus, deploymentID string, signals blueGreenSignals, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) BlueGreenVerdict {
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
	case metadataClaimsSwitch(signals.metadata) && source != "":
		return BlueGreenVerdict{
			OwnsWriter: true, OwnsReader: true,
			Phase: v1alpha1.BlueGreenConfirmed, Source: source, ConfirmedAt: s.Now,
			Coordinates: coordinates, Tick: tickWindow,
		}
	case permitted && metadataFuncUnsupported(s, deploymentID) &&
		blueWriteLockState(s, coordinates) == blueWriteLockLocked && source != "":
		return BlueGreenVerdict{
			OwnsWriter: true, Suspected: true, OwnsReader: true,
			Reader: keepPublished(s.Published.Reader),
			Phase:  v1alpha1.BlueGreenSuspected, Source: source,
			Coordinates: coordinates, Tick: tickWindow,
		}
	case permitted, preservePreparedOnUnchecked(prior, view):
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
	default:
		return BlueGreenVerdict{}
	}
}

// metadataClaimsSwitch is source 0: a supported metadata function explicitly
// reports that the switchover has started. RDS is reserved for a Suspected
// window and must not cold-open or skip the durable cursor from Prepared.
func metadataClaimsSwitch(metadata metadataFuncLifecycle) bool {
	return metadata.State == v1alpha1.BlueGreenMetadataFuncInProgress ||
		metadata.State == v1alpha1.BlueGreenMetadataFuncPostProcess
}

// metadataFuncUnsupported enables source 1 only when the selected metadata
// path is conclusively unsupported. A transient error or not-due pass retains
// the last durable capability; true and unknown both keep source 1 disabled.
func metadataFuncUnsupported(s observe.Snapshot, deploymentID string) bool {
	if check, _, produced := liveMetadataFuncCheck(s); produced && check.Err == "" {
		return !check.Capable
	}
	if s.Resource == nil || s.Resource.Status.BlueGreen.MetadataFunc == nil {
		return false
	}
	metadata := s.Resource.Status.BlueGreen.MetadataFunc
	if metadata.DeploymentIdentifier != "" && metadata.DeploymentIdentifier != deploymentID {
		return false
	}
	return metadata.Supported != nil && !*metadata.Supported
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
func blueWriteLockState(s observe.Snapshot, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) blueWriteLockObservation {
	member, ok := sourceWriterCoordinate(s, coordinates)
	if !ok || member.Address == "" || member.Port <= 0 {
		return blueWriteLockUnchecked
	}
	check, _, ok := s.DirectLevels.Projected(observe.DirectLaneSource, member.ObservedLabel, "requested")
	if !ok {
		check, _, ok = s.DirectLevels.Projected(observe.DirectLaneSource, member.ObservedLabel, "instance")
	}
	if !ok || check.Address != member.Address || check.Port != member.Port {
		return blueWriteLockUnchecked
	}
	if check.Err == "" && check.Reachable && check.Identity == member.ObservedLabel && !check.InRecovery {
		if check.ReadOnly {
			return blueWriteLockLocked
		}
		return blueWriteLockClear
	}
	return blueWriteLockUnchecked
}

// sourceWriterCoordinate returns the frozen physical source member behind the
// published writer route. DNS may later point at Green, but this address does not.
func sourceWriterCoordinate(s observe.Snapshot, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) (v1alpha1.BlueGreenMemberCoordinateStatus, bool) {
	if coordinates == nil {
		return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
	}
	host := publishedWriterHost(s)
	name := instanceNameOf(host)
	for _, member := range coordinates.Members {
		if member.Lane == v1alpha1.BlueGreenLaneSource &&
			(member.ObservedLabel == name || blueGreenMemberHasHost(member, host)) {
			return member, true
		}
	}
	return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
}

// blueWriteLocked reports the writer we currently route to as reachable but
// read-only while still NOT in recovery — the blue write-lock that leads a
// switchover (measured +8.6s).
func blueWriteLocked(s observe.Snapshot, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) bool {
	return blueWriteLockState(s, coordinates) == blueWriteLockLocked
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
	check, _, ok := s.DirectLevels.Projected(observe.DirectLaneSource, writer, "instance")
	if !ok || !check.Reachable || check.ReadOnly || check.InRecovery {
		return current
	}
	if endpoint, resolved := endpointOf(s, writer); resolved {
		return endpoint
	}
	return current
}

// greenClonePattern names the auto-generated green clones. It is used for
// write-open detection and to keep transient names out of ordinary readers.
var greenClonePattern = regexp.MustCompile(`^(.+)-green-[a-z0-9]{6}$`)

// blockGreenReaders blocks unapproved green clone names from ordinary reader admission.
func blockGreenReaders(s observe.Snapshot, names []string, block map[string]bool) map[string]bool {
	candidates := append([]string(nil), names...)
	if s.Resource != nil {
		for name := range s.Resource.Status.Topology.PendingReaders {
			candidates = append(candidates, name)
		}
	}
	for _, name := range candidates {
		instance, listed := s.RDS.Instances[name]
		// A clone name may join ordinary readers only after the window closed
		// and a successful RDS inventory proved that exact live instance.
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
	return s.RDS.Immediate && s.RDS.ImmediateScope == observe.RDSImmediateBlueGreen ||
		sameDeploymentImmediateCache(s, view, prior)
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

// copyCoordinateSet deep-copies the durable blue/green coordinate set.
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

// copyTargetDiscoveryStatus deep-copies the target discovery checkpoint.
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

// reportMetadataFunc advances durable state only from this pass's independent
// metadata answer and preserves the prior state on every other pass.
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
	if check.SourceSupported != nil {
		supported := *check.SourceSupported
		next.SourceSupported = &supported
	} else if prior != nil && prior.SourceSupported != nil {
		supported := *prior.SourceSupported
		next.SourceSupported = &supported
	}
	if check.Capable {
		supported := true
		next.Supported = &supported
	} else if check.Err == "" {
		supported := false
		next.Supported = &supported
	} else if prior != nil && prior.Supported != nil {
		supported := *prior.Supported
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

// sameMetadataFuncDeployment reports whether the durable metadata answer belongs to the current deployment.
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
		(a.SourceSupported == nil && b.SourceSupported == nil ||
			a.SourceSupported != nil && b.SourceSupported != nil && *a.SourceSupported == *b.SourceSupported) &&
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
