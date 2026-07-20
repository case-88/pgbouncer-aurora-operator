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
	"regexp"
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
	blueGreenInitiated      = "SWITCHOVER_INITIATED"
	blueGreenInProgress     = "SWITCHOVER_IN_PROGRESS"
	blueGreenPostProcessing = "SWITCHOVER_IN_POST_PROCESSING"
	blueGreenCompleted      = "SWITCHOVER_COMPLETED"
	blueGreenFailed         = "SWITCHOVER_FAILED"
	completionMetadataFunc  = "metadataFunc"
	completionImmediateRDS  = "immediateRDS"
	completionStartupRDS    = "rdsCompleted+canonicalSQL"
)

// resumeGiveUp is how long the hold waits for the green writer to open
// before releasing anyway — matched to the AWS wrapper's switchover
// timeout. Waiting clients past this get errors, which beats an unbounded
// hold.
const resumeGiveUp = 30 * time.Second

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
	// follow the writer to their green pair coordinates.
	OwnsReader                        bool
	Reader                            RoleTarget
	Phase                             v1alpha1.BlueGreenPhase
	DeploymentIdentifier              string
	LastCompletedDeploymentIdentifier string
	CompletionSource                  string
	ImmediateAttempt                  *v1alpha1.BlueGreenImmediateAttemptStatus
	StartSnapshot                     *v1alpha1.BlueGreenStartSnapshotStatus
	SnapshotIncomplete                bool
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
	// Tick and Observation are the pace and exact observation lanes this
	// scenario asks runtime to execute next (zero = no opinion).
	Tick        time.Duration
	Observation ObservationRequest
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

type blueGreenRoleProjection struct {
	Groups       BlueGreenRoleGroups
	TargetWriter string
	Certain      bool
}

type metadataFuncLifecycle struct {
	State         v1alpha1.BlueGreenMetadataFuncState
	ObservedAt    time.Time
	Authoritative bool
}

// classifyMetadataFunc is the single vocabulary boundary shared by decision
// and status projection. Unknown values remain observable but abstain from
// lifecycle control.
func classifyMetadataFunc(check observe.MetadataFuncCheck) v1alpha1.BlueGreenMetadataFuncState {
	switch {
	case check.Err != "":
		return v1alpha1.BlueGreenMetadataFuncError
	case !check.Capable:
		return v1alpha1.BlueGreenMetadataFuncUnsupported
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

// currentMetadataFuncLifecycle prefers the current live SQL answer. A
// same-deployment COMPLETED checkpoint is terminal and survives the function
// error Aurora may return after the switch has finished.
func currentMetadataFuncLifecycle(s observe.Snapshot, deploymentID string) metadataFuncLifecycle {
	prior, priorCompleted := completedMetadataFuncLifecycle(s, deploymentID)
	if priorCompleted {
		return prior
	}
	if s.Discovery.DiscoveryAttemptedLive() && s.Discovery.MetadataFunc.Checked {
		state := classifyMetadataFunc(s.Discovery.MetadataFunc)
		// The SQL function has no deployment identity. COMPLETED belongs only to
		// an epoch that already entered its lifecycle; otherwise it may be the
		// previous deployment's terminal echo.
		if state == v1alpha1.BlueGreenMetadataFuncCompleted && !metadataFuncCompletionBelongsTo(s, deploymentID) {
			return metadataFuncLifecycle{}
		}
		if conclusiveMetadataFuncState(state) {
			observedAt := s.Discovery.ObservedAt
			if observedAt.IsZero() {
				observedAt = s.Now
			}
			return metadataFuncLifecycle{State: state, ObservedAt: observedAt, Authoritative: true}
		}
	}
	return metadataFuncLifecycle{}
}

// scopeBlueGreenEpoch is the sole deployment-boundary transition. Every
// scenario and status projection in this Decision sees the returned Snapshot.
func scopeBlueGreenEpoch(s observe.Snapshot) observe.Snapshot {
	if s.Resource == nil {
		return s
	}
	view := effectiveGreenView(s)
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
	view := effectiveGreenView(s)
	roles := projectBlueGreenRoles(s, evidence, health, view)
	verdict := decideBlueGreen(s, evidence, health, view, roles)
	verdict.RoleGroups = roles.Groups
	verdict.RolesCertain = roles.Certain
	finalizeBlueGreenIdentity(s, &verdict)
	reduceBlueGreenStartSnapshot(s, &verdict)
	reduceBlueGreenCoordinates(s, &verdict)
	verdict.Observation = blueGreenObservationRequest(s, verdict)
	requestBlueGreenImmediate(s, &verdict)
	return verdict
}

// projectBlueGreenRoles converts current cluster role facts into the only
// writer/reader grouping used by the Blue/Green state machine. AWS identity
// relations are deliberately absent: source and target member counts and
// roles are independent.
func projectBlueGreenRoles(s observe.Snapshot, evidence EvidenceVerdict, health HealthVerdict, view observe.BlueGreenObservation) blueGreenRoleProjection {
	blueWriter := evidence.Writer
	blueReaders := append([]string(nil), evidence.Readers...)
	if blueWriter == "" && s.Resource != nil {
		blueWriter = s.Resource.Status.Topology.Writer
		blueReaders = append([]string(nil), s.Resource.Status.Topology.Readers...)
	}

	targetWriter := view.TargetWriter
	_, baselinePresent := view.TargetMembers[targetWriter]
	certain := targetWriter != "" && baselinePresent
	if s.Monitor.Ran {
		if check, checked := s.Monitor.Hosts[targetWriter]; checked && check.Reachable && check.InRecovery {
			certain = false
		}
		for _, name := range s.BlueGreenTargetDiscovery.Readers {
			if check, checked := s.Monitor.Hosts[name]; checked && check.Reachable && !check.InRecovery {
				certain = false
			}
		}
	}

	greenReaders := make([]string, 0, len(view.TargetMembers))
	for name := range view.TargetMembers {
		if name != targetWriter && health.Healthy(s, name) {
			greenReaders = append(greenReaders, name)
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
	return blueGreenRoleProjection{Groups: groups, TargetWriter: targetWriter, Certain: certain}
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

// decideBlueGreen advances the durable Blue/Green window from the current
// SQL, RDS, and direct-monitor facts without performing observation or I/O.
func decideBlueGreen(s observe.Snapshot, evidence EvidenceVerdict, health HealthVerdict, view observe.BlueGreenObservation, roles blueGreenRoleProjection) BlueGreenVerdict {
	prior := s.Resource.Status.BlueGreen
	deploymentID := view.DeploymentIdentifier
	if deploymentID == "" {
		deploymentID = prior.DeploymentIdentifier
	}

	metadata := currentMetadataFuncLifecycle(s, deploymentID)
	immediateRDS := sameDeploymentImmediateRDS(s, view, prior)
	// A green writer answering writable. The clone-name pattern
	// catches it without any RDS view; the named green writer (fresh or
	// from the durable record) catches it precisely, even on a Skipped pass.
	greenOpen := greenWriteOpen(s) || greenWriterWritable(s, roles.TargetWriter)
	// claimed means metadataFunc or RDS says IN_PROGRESS. Only switch-state
	// evidence cold-opens a window: green write-open alone must not, because a
	// green writer stays writable forever after completion.
	// A write-open result instead promotes an already-open blue-write-lock
	// suspicion window. Otherwise a stale durable green record plus an
	// unrelated writer outage could re-open the window on stale coordinates.
	claimed := metadata.State == v1alpha1.BlueGreenMetadataFuncInProgress ||
		metadata.State == v1alpha1.BlueGreenMetadataFuncPostProcess ||
		(!metadata.Authoritative && immediateRDS && view.Exists &&
			(view.Status == blueGreenInProgress || view.Status == blueGreenPostProcessing))
	entry := claimed || greenOpen
	sawFailed := metadata.State == v1alpha1.BlueGreenMetadataFuncFailed ||
		(!metadata.Authoritative && immediateRDS && view.Exists && view.Status == blueGreenFailed)
	completed := metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted ||
		(!metadata.Authoritative && immediateRDS && view.Checked && !view.Partial &&
			(view.Exists && view.Status == blueGreenCompleted || !view.Exists))

	windowOpen := prior.Source != ""

	// --- Entry ---------------------------------------------------------
	if !windowOpen {
		if deploymentID != "" && deploymentID == prior.LastCompletedDeploymentIdentifier {
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: prior.CompletionSource}
		}
		if completedEpochRecovery(s, view, prior) {
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: completionStartupRDS}
		}
		if metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: completionMetadataFunc}
		}
		if metadata.State == v1alpha1.BlueGreenMetadataFuncFailed {
			return BlueGreenVerdict{}
		}
		if !metadata.Authoritative && immediateRDS && view.Checked && view.Exists {
			switch view.Status {
			case blueGreenCompleted:
				return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: completionImmediateRDS}
			case blueGreenFailed:
				return BlueGreenVerdict{}
			}
		}
		source := publishedWriterHost(s)
		switch {
		case claimed && source != "":
			// Cold entry: a switch-STATE source confirms alone. The window anchors
			// on the currently published writer — with nothing published
			// yet there is nothing to protect or return to, so the
			// degenerate bootstrap case stays out on purpose.
			verdict := BlueGreenVerdict{
				OwnsWriter: true,
				// The window owns the readers for its WHOLE life (batch F):
				// until a jump target resolves, the published payload is
				// frozen — the ordinary reader machine never publishes
				// under an open window.
				OwnsReader:  true,
				Reader:      keepPublished(s.Published.Reader),
				Phase:       v1alpha1.BlueGreenConfirmed,
				Source:      source,
				ConfirmedAt: s.Now,
				Tick:        tickWindow,
			}
			return switchToGreen(s, verdict, view, health, roles)
		case deploymentPermitted(s, view, prior.LastCompletedDeploymentIdentifier) && blueWriteLocked(s) && source != "":
			// The blue writer write-lock fires ~8.6s before the
			// switch-state sources confirm. With a deployment present,
			// that is a strong enough suspicion to open the window early
			// and suppress failover — but NOT to jump. The window commits
			// only on real confirmation (entry OR).
			return BlueGreenVerdict{
				OwnsWriter: true,
				OwnsReader: true,
				Reader:     keepPublished(s.Published.Reader),
				Suspected:  true,
				Phase:      v1alpha1.BlueGreenSuspected,
				Source:     source,
				Tick:       tickWindow,
			}
		case deploymentPermitted(s, view, prior.LastCompletedDeploymentIdentifier):
			// A deployment at rest is worth surfacing, not acting on —
			// but it is the prepared mode: watch faster. The durable green
			// record persists so the fast tick and the green probe survive
			// Skipped passes and restarts.
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
		case preservePreparedOnUnchecked(prior, view):
			// The periodic cache and worker use the same due boundary. A watch
			// pass can therefore arrive after cache expiry but before the new
			// describe result is saved. Unchecked preserves only the existing
			// Prepared fact; it cannot open or advance a deployment lifecycle.
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
		default:
			return BlueGreenVerdict{}
		}
	}

	// --- Window open: the writer AND the readers are ours until this pass
	// says otherwise (batch F). The default reader stance is a freeze of
	// the published payload; the jump/reconcile paths below replace it.
	verdict := BlueGreenVerdict{
		OwnsWriter: true,
		OwnsReader: true,
		Reader:     keepPublished(s.Published.Reader),
		Phase:      v1alpha1.BlueGreenHolding,
		Source:     prior.Source,
		Committed:  prior.CommittedCoordinate,
		ReturnMode: prior.ReturnMode,
		Tick:       tickWindow,
	}
	if prior.ConfirmedAt != nil {
		verdict.ConfirmedAt = prior.ConfirmedAt.Time
	} else if prior.CommittedCoordinate != "" {
		// Compatibility for a window written before ConfirmedAt existed.
		verdict.ConfirmedAt = s.Now
		if prior.SwitchedAt != nil {
			verdict.ConfirmedAt = prior.SwitchedAt.Time
		}
	}
	if prior.SwitchedAt != nil {
		verdict.SwitchedAt = prior.SwitchedAt.Time
	}
	if verdict.Committed != "" {
		verdict.CommittedWriter = committedGreenWriter(s, view, verdict.Committed)
	}
	// A return command is checkpointed before its ConfigMap publish. Resume it
	// before interpreting fresh switch-state echoes; otherwise a restart could
	// mistake the still-green wire for a failed jump and bounce back to green.
	if verdict.ReturnMode != "" {
		return continueSourceReturn(s, verdict, health)
	}

	// FAILED from either source: the window owns the failure to the end.
	if sawFailed {
		return failedWindow(s, verdict, health)
	}

	// Not committed yet — the window is open on suspicion or confirmation
	// but has not jumped. Three ways forward:
	if verdict.Committed == "" {
		switch {
		case entry:
			if verdict.ConfirmedAt.IsZero() {
				verdict.ConfirmedAt = s.Now
			}
			// Confirmed. Jump when the green coordinate resolves; before
			// the jump, a blue-internal failover repoints the source (pair
			// realignment): the window keeps command, but the
			// coordinate it will return to must track the live blue writer.
			verdict.Source = reanchorSource(s, evidence, verdict.Source)
			if len(view.TargetMembers) > 0 {
				return switchToGreen(s, verdict, view, health, roles)
			}
			verdict.Phase = v1alpha1.BlueGreenConfirmed
			return verdict
		case !verdict.ConfirmedAt.IsZero():
			// A confirmed window never collapses on a transient metadata gap.
			// POST_PROCESSING is an explicit active state and reaches this same
			// durable ownership path.
			verdict.Source = reanchorSource(s, evidence, verdict.Source)
			if len(view.TargetMembers) > 0 {
				return switchToGreen(s, verdict, view, health, roles)
			}
			verdict.Phase = v1alpha1.BlueGreenConfirmed
			return verdict
		case preserveSuspectedWithoutWriterMonitor(prior, s, view):
			// A watch or another observation lane may reconcile before the
			// 100ms monitor lane is due. Missing monitor evidence cannot cancel
			// the write-lock fact that opened this window.
			verdict.Suspected = true
			verdict.Phase = v1alpha1.BlueGreenSuspected
			return verdict
		case blueWriteLocked(s):
			// Still only suspected — keep suppressing a low-confidence
			// failover, keep the source anchored to the live blue writer,
			// do not jump.
			verdict.Source = reanchorSource(s, evidence, verdict.Source)
			verdict.Suspected = true
			verdict.Phase = v1alpha1.BlueGreenSuspected
			return verdict
		default:
			// Suspicion cleared with no confirmation: close the window and
			// hand ownership back (natural re-derivation, no bound timer).
			return BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared, Tick: tickCounting}
		}
	}

	// Crash recovery: the window record is checkpointed
	// before the ConfigMap publish, so if the process died between the two,
	// the durable committed coordinate is set but the wire still shows the
	// old writer. Re-issue the exact jump from the committed coordinate —
	// a plain reload here would move the backend without the pause.
	if publishedWriterHost(s) != verdict.Committed {
		if greenOpen {
			verdict.Target = switchWriterTarget(s, verdict.Committed)
		} else {
			verdict.Target = holdWriterTarget(s, verdict.Committed)
		}
		verdict.Phase = v1alpha1.BlueGreenSwitching
		// The window owns the readers unconditionally here (batch F): with
		// no resolvable green target the published payload is FROZEN — an
		// open window must never fall through to the ordinary reader
		// machine.
		verdict.OwnsReader = true
		if roles.Certain {
			verdict.Reader = greenReaderTarget(s, view, health, roles)
		}
		if !verdict.Reader.Publish {
			verdict.Reader = keepPublished(s.Published.Reader)
		}
		return verdict
	}

	// The target cluster can change writer while this window is serving Green.
	// SQL role wobble alone freezes both payloads. Retarget only when the old
	// committed writer is durably Unhealthy and the new SQL writer is durably
	// Healthy plus writable in the current direct check.
	if verdict.CommittedWriter != "" && roles.TargetWriter != "" && roles.TargetWriter != verdict.CommittedWriter {
		if !targetWriterChangeConfirmed(s, health, verdict.CommittedWriter, roles.TargetWriter) {
			verdict.Target = reloadWriterTarget(s, verdict.Committed)
			verdict.Reader = normalizeReader(s)
			verdict.Phase = v1alpha1.BlueGreenHolding
			return verdict
		}
		green, ok := view.TargetMembers[roles.TargetWriter]
		if !ok || green.Endpoint == "" {
			verdict.Target = reloadWriterTarget(s, verdict.Committed)
			verdict.Reader = normalizeReader(s)
			verdict.Phase = v1alpha1.BlueGreenHolding
			return verdict
		}
		if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Reader = keepPublished(s.Published.Reader)
			verdict.Phase = v1alpha1.BlueGreenSwitching
			return verdict
		}
		coordinate := greenCoordinate(s, health, roles.TargetWriter, green)
		verdict.Target = switchWriterTarget(s, coordinate)
		if oneShotPending(s.Published.Reader, s.Workloads.Reader) {
			verdict.Reader = keepPublished(s.Published.Reader)
		} else {
			verdict.Reader = reloadReaderTarget(greenReaderTarget(s, view, health, roles))
			if !verdict.Reader.Publish {
				verdict.Reader = normalizeReader(s)
			}
		}
		verdict.CommittedWriter = roles.TargetWriter
		verdict.Committed = coordinate
		verdict.SwitchedAt = s.Now
		verdict.Phase = v1alpha1.BlueGreenSwitching
		return verdict
	}

	// Readers stay steady on their published green list through the window,
	// normalizing their one-shot jump to a reload once acked.
	// But if the reader jump never landed — a partial publish where the
	// writer ConfigMap went out and the reader ConfigMap did not — a fresh
	// pass re-issues it from the green view,
	// so the readers cannot be stranded on the old blue coordinates.
	verdict.OwnsReader = true
	verdict.Reader = reconcileReader(s, view, health, roles)

	// The pause ladder runs BEFORE the return gate: a paused writer must
	// be resumed before its coordinate can be cleaned up, or the return
	// reload would land on a still-paused pod. Every one-shot stays on the
	// wire until acked so a coalescing watch cannot skip it.
	acked := roleWorkloadConverged(s.Published.Writer, s.Workloads.Writer)
	switch s.Published.Writer.Desired.ApplyMode {
	case contract.ApplyModeHold:
		// The hold must be applied (acked) before it can be released —
		// publishing the resume first would let a coalescing watch skip
		// the hold and no-op the resume on a still-blue config.
		if !acked {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Phase = v1alpha1.BlueGreenHolding
			return verdict
		}
		// Release when the green writer opens for writes (source 2), or
		// give up at 30s (waiting clients then error, which beats an
		// unbounded pause).
		greenWritable := greenOpen
		heldFor := s.Now.Sub(verdict.SwitchedAt)
		if greenWritable || (!verdict.SwitchedAt.IsZero() && heldFor >= resumeGiveUp) {
			verdict.Target = resumeWriterTarget(s, verdict.Committed)
			verdict.Phase = v1alpha1.BlueGreenResuming
			return verdict
		}
		verdict.Phase = v1alpha1.BlueGreenHolding
		return verdict
	case contract.ApplyModeSwitch:
		// A hold-skipping switch (source 2 already open at the jump): keep
		// it until acked, then normalize.
		if !acked {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Phase = v1alpha1.BlueGreenSwitching
			return verdict
		}
		verdict.Target = reloadWriterTarget(s, verdict.Committed)
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	case contract.ApplyModeResume:
		// Resume published: once every writer pod acked it, normalize the
		// wire to a plain reload so a restart never replays the sequence.
		if !acked {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Phase = v1alpha1.BlueGreenResuming
			return verdict
		}
		verdict.Target = reloadWriterTarget(s, verdict.Committed)
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}

	// Serving green normally (wire is reload/switch). Now the return gate.
	// Blocked by OR: while EITHER source still claims the switch runs,
	// nothing goes back. Past that gate the AND side runs: RDS
	// COMPLETED, or (after a commit) the deployment having CONCLUSIVELY
	// vanished — view.Checked distinguishes a real deletion from a transient
	// describe failure. A partial describe error abstains so it cannot
	// return to the source too early.
	// metadataFunc stays queryable reporting COMPLETED until the deployment is
	// deleted, so its explicit COMPLETED alone also allows the return.
	if completed {
		verdict.CompletionSource = completionEvidenceSource(metadata, immediateRDS)
		return returnToCanonical(s, verdict, health, completionEvidenceAt(s, metadata, immediateRDS))
	}

	// Committed and serving green: the coordinate is sacred while the
	// switch runs (any shake during IN_PROGRESS is a wobble by rule). The
	// reload republish normalizes the wire ON PURPOSE so a restarting pod
	// re-applies a reload, never a replayed kill sequence.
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
	request := ObservationRequest{
		Discovery: observationLane(s.Now, verdict.Tick),
		Monitor: observe.MonitorLaneRequest{
			ObservationLaneRequest: observationLane(s.Now, verdict.Tick),
			Scope:                  observe.MonitorScopeFull,
		},
	}
	if !completionObserved {
		request.TargetDiscovery = observationLane(s.Now, verdict.Tick)
	}
	if completionObserved && addCanonicalMonitorTargets(s, &request) {
		return request
	}
	source := verdict.Source
	if source == "" {
		source = publishedWriterHost(s)
	}
	if name := instanceNameOf(source); name != "" && source != "" {
		request.Monitor.Targets = map[string]string{name: source}
	}
	return request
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
	view := effectiveGreenView(s)
	return sameDeploymentImmediateRDS(s, view, s.Resource.Status.BlueGreen) && view.Checked && !view.Partial &&
		(view.Status == blueGreenCompleted || !view.Exists)
}

func addCanonicalMonitorTargets(s observe.Snapshot, request *ObservationRequest) bool {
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

// finalizeBlueGreenIdentity carries the deployment-scoped one-shot budget and
// records completion against the same durable deployment identifier.
func finalizeBlueGreenIdentity(s observe.Snapshot, verdict *BlueGreenVerdict) {
	if s.Resource == nil || verdict == nil {
		return
	}
	prior := s.Resource.Status.BlueGreen
	view := effectiveGreenView(s)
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
	if s.Trigger.RDSImmediateDue && verdict.ImmediateAttempt != nil {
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

// completedEpochRecovery closes an epoch observed only after a full operator
// outage. It never replays Blue/Green traffic commands; ordinary control uses
// the live canonical SQL topology in the same Decision.
func completedEpochRecovery(s observe.Snapshot, view observe.BlueGreenObservation, prior v1alpha1.BlueGreenStatus) bool {
	return view.DeploymentIdentifier != "" && view.DeploymentIdentifier == prior.DeploymentIdentifier &&
		view.Checked && !view.Partial && view.Exists && view.Status == blueGreenCompleted &&
		prior.Source == "" && prior.CommittedCoordinate == "" && prior.ReturnMode == "" &&
		s.Discovery.Source == observe.DiscoverySourceLive && s.Discovery.Err == "" &&
		s.Discovery.Writer != "" && !s.Discovery.ObservedAt.IsZero()
}

func completionEvidenceSource(metadata metadataFuncLifecycle, immediateRDS bool) string {
	if metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
		return completionMetadataFunc
	}
	if immediateRDS {
		return completionImmediateRDS
	}
	return ""
}

// requestBlueGreenImmediate spends one deployment-scoped RDS observation only
// when a write lock opened suspicion and metadataFunc abstained.
func requestBlueGreenImmediate(s observe.Snapshot, verdict *BlueGreenVerdict) {
	if verdict == nil || !verdict.Suspected || verdict.DeploymentIdentifier == "" ||
		verdict.ImmediateAttempt != nil || s.Trigger.RDSImmediateDue || greenWriteOpen(s) {
		return
	}
	if !s.Discovery.DiscoveryAttemptedLive() {
		return
	}
	metadata := s.Discovery.MetadataFunc
	if metadata.Err == "" && metadata.Capable && metadata.Status != "" {
		return
	}
	reason := v1alpha1.BlueGreenImmediateMetadataFuncAbstained
	if len(effectiveGreenView(s).TargetMembers) == 0 {
		reason = v1alpha1.BlueGreenImmediateCoordinatesMissing
	}
	requestedAt := metav1.NewTime(s.Now)
	verdict.ImmediateAttempt = &v1alpha1.BlueGreenImmediateAttemptStatus{
		DeploymentIdentifier: verdict.DeploymentIdentifier,
		Reason:               reason,
		Outcome:              v1alpha1.BlueGreenImmediateRequested,
		RequestedAt:          requestedAt,
	}
	verdict.Observation.RDSImmediate = observationLane(s.Now, 0)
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
func switchToGreen(s observe.Snapshot, verdict BlueGreenVerdict, view observe.BlueGreenObservation, health HealthVerdict, roles blueGreenRoleProjection) BlueGreenVerdict {
	if view.Partial || !roles.Certain || !targetEvidenceReady(s, verdict, view, health, roles) {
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
	coordinate := greenCoordinate(s, health, roles.TargetWriter, green)

	// The writer jumps with a hold — waiting clients keep their TCP while
	// the green side opens for writes. The one exception: if source 2
	// already shows the green writer WRITABLE at this very moment, the
	// hold's whole reason (waiting for that) is already satisfied, so we
	// skip Holding/Resuming and resume immediately.
	if greenWriterWritable(s, roles.TargetWriter) {
		verdict.Target = switchWriterTarget(s, coordinate)
	} else {
		verdict.Target = holdWriterTarget(s, coordinate)
	}
	// The readers follow to their green pair coordinates (health-gated:
	// a confirmed-Unhealthy green reader never enters the list) with the
	// plain pause-kill-reload-resume — no hold. With no resolvable green
	// reader target at all, the published payload is FROZEN rather than
	// falling through to the ordinary reader machine (batch F).
	verdict.OwnsReader = true
	verdict.Reader = greenReaderTarget(s, view, health, roles)
	if !verdict.Reader.Publish {
		verdict.Reader = keepPublished(s.Published.Reader)
	}

	verdict.Phase = v1alpha1.BlueGreenSwitching
	verdict.CommittedWriter = roles.TargetWriter
	verdict.Committed = coordinate
	verdict.SwitchedAt = s.Now
	return verdict
}

// targetEvidenceReady enforces the two-pass destructive gate: confirmation is
// checkpointed first, then a later target SQL topology checkpoint is monitored.
// The parallel target discovery result from this pass can never authorize its
// own jump because the monitor used the previous durable checkpoint.
func targetEvidenceReady(s observe.Snapshot, verdict BlueGreenVerdict, view observe.BlueGreenObservation, health HealthVerdict, roles blueGreenRoleProjection) bool {
	if s.Resource == nil || verdict.ConfirmedAt.IsZero() || !s.Monitor.Ran {
		return false
	}
	checkpoint := s.Resource.Status.BlueGreen.TargetDiscovery
	deploymentID := verdict.DeploymentIdentifier
	if deploymentID == "" {
		deploymentID = view.DeploymentIdentifier
	}
	if checkpoint == nil || checkpoint.ObservedAt == nil ||
		!checkpoint.ObservedAt.Time.After(verdict.ConfirmedAt) ||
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
		check, checked := s.Monitor.Hosts[name]
		if !exists || member.Endpoint == "" || checkpoint.Endpoints[name] != member.Endpoint ||
			!checked || !check.Reachable || (check.Identity != "" && check.Identity != name) {
			return false
		}
		if name == checkpoint.Writer {
			if check.InRecovery {
				return false
			}
			continue
		}
		if !check.InRecovery || !health.Healthy(s, name) {
			return false
		}
	}
	return true
}

// committedGreenWriter restores the writer name for status written before the
// explicit writer field. The durable selected coordinate and target SQL
// checkpoint are sufficient; RDS DBI never authorizes a routing identity.
func committedGreenWriter(s observe.Snapshot, view observe.BlueGreenObservation, committed string) string {
	if s.Resource != nil {
		for _, coordinate := range s.Resource.Status.BlueGreen.TargetCoordinates {
			if coordinate.ActiveCoordinate == committed || coordinate.Address == committed || coordinate.Endpoint == committed {
				return coordinate.Name
			}
		}
	}
	for name, member := range view.TargetMembers {
		if member.Endpoint == committed {
			return name
		}
	}
	return ""
}

// targetWriterChangeConfirmed is the only target-side writer failover gate.
// SQL supplies both role names; durable health rejects the old writer and a
// current direct writable check confirms the new writer.
func targetWriterChangeConfirmed(s observe.Snapshot, health HealthVerdict, oldWriter, newWriter string) bool {
	if oldWriter == "" || newWriter == "" || oldWriter == newWriter ||
		!health.Unhealthy(s, oldWriter) || !health.Healthy(s, newWriter) || !s.Monitor.Ran {
		return false
	}
	check, ok := s.Monitor.Hosts[newWriter]
	return ok && check.Reachable && !check.ReadOnly && !check.InRecovery
}

// greenCoordinate is the direct IP first — the one address the switchover
// window never kills (measured) — but only a two-step verified one.
// Otherwise the green DNS name carries the jump.
func greenCoordinate(s observe.Snapshot, health HealthVerdict, name string, instance observe.RDSInstance) string {
	if coordinate, ok := durableTargetCoordinate(s, name, instance); ok {
		phase := coordinate.CoordinatePhase
		if phase == "" && coordinate.CoordinateSource == "direct-ip" {
			phase = v1alpha1.BlueGreenCoordinateIPVerified
		}
		switch phase {
		case v1alpha1.BlueGreenCoordinateDNSFallback:
			return instance.Endpoint
		case v1alpha1.BlueGreenCoordinateIPVerified:
			if health.Unhealthy(s, name) {
				return instance.Endpoint
			}
			if coordinate.ActiveCoordinate != "" {
				return coordinate.ActiveCoordinate
			}
			if coordinate.Address != "" {
				return coordinate.Address
			}
		}
	}
	if check, ok := s.Monitor.Hosts[name]; ok && check.Reachable && check.AddressVerified && check.Address != "" {
		return check.Address
	}
	return instance.Endpoint
}

// durableTargetCoordinate returns a coordinate only while SQL member name,
// endpoint, and port still identify the same target member. RDS DBI and AWS
// source relations are not routing identity.
func durableTargetCoordinate(s observe.Snapshot, name string, instance observe.RDSInstance) (v1alpha1.BlueGreenTargetCoordinateStatus, bool) {
	if s.Resource == nil {
		return v1alpha1.BlueGreenTargetCoordinateStatus{}, false
	}
	for _, coordinate := range s.Resource.Status.BlueGreen.TargetCoordinates {
		// Identity is name + endpoint + port, matching sameTargetCoordinateIdentity:
		// a rename changes both name and endpoint (endpoint is name.domain), so a
		// changed endpoint is a fresh coordinate whose prior IP must not carry over.
		if coordinate.Name == name && coordinate.Endpoint == instance.Endpoint && coordinate.Port == instance.Port {
			return coordinate, true
		}
	}
	return v1alpha1.BlueGreenTargetCoordinateStatus{}, false
}

// greenReaderHosts is the reader jump's coordinate set: every green
// instance except the green writer, at its verified-IP-or-DNS coordinate,
// sorted.
func greenReaderHosts(s observe.Snapshot, view observe.BlueGreenObservation, health HealthVerdict, roles blueGreenRoleProjection) []string {
	byName := map[string]string{}
	for _, name := range roles.Groups.Reader.Green {
		instance, ok := view.TargetMembers[name]
		if !ok || instance.Endpoint == "" || !health.Healthy(s, name) {
			continue
		}
		byName[instanceNameOf(name)] = greenCoordinate(s, health, name, instance)
	}
	return sortedHosts(byName)
}

// greenReaderTarget builds the reader jump to the green coordinates as a plain
// reload. Unlike the writer, a reader never pause-kills on a switch: the green
// readers are already up and serving, so a reload swings new connections to
// them while existing ones drain naturally — clients are never interrupted.
// An empty admissible reader set falls back to the green writer; an unresolved
// writer returns no target so the window freezes the last published payload.
func greenReaderTarget(s observe.Snapshot, view observe.BlueGreenObservation, health HealthVerdict, roles blueGreenRoleProjection) RoleTarget {
	hosts := greenReaderHosts(s, view, health, roles)
	if len(hosts) == 0 {
		// No green reader (an asymmetric deployment with readers only on
		// blue): fall back to the green WRITER coordinate so reads route to
		// it — never an empty reader list.
		if writer, ok := view.TargetMembers[roles.TargetWriter]; ok && writer.Endpoint != "" {
			hosts = []string{greenCoordinate(s, health, roles.TargetWriter, writer)}
		} else {
			return RoleTarget{}
		}
	}
	target := readerTargetFromHosts(s, hosts, RoleTarget{})
	target.Desired.ApplyMode = contract.ApplyModeReload
	return target
}

// reconcileReader keeps the reader payload on its green coordinates
// through the window. It re-issues the JUMP only when the published reader
// list is not on green at all — a genuine partial publish. It deliberately
// does NOT re-jump on a coordinate WOBBLE (a verified IP lapsing to the
// green DNS name, a mapping shake): those are the same physical green
// reader in a different representation. Once landed, the window keeps
// tracking green reader HEALTH (batch F): a member the monitor confirms
// Unhealthy leaves the list, a recovered member rejoins, and with no
// healthy green reader left the list falls back to the green writer — all
// as plain reloads, never another pause-kill. An unacked one-shot always
// stays put above everything else.
func reconcileReader(s observe.Snapshot, view observe.BlueGreenObservation, health HealthVerdict, roles blueGreenRoleProjection) RoleTarget {
	// 1. An unacked one-shot on the wire stays put, above everything else:
	//    a coordinate blip must never overwrite an in-flight pause-kill with
	//    a new switch generation before the agent acked the old one.
	if oneShotPending(s.Published.Reader, s.Workloads.Reader) {
		return keepPublished(s.Published.Reader)
	}
	if !roles.Certain {
		return normalizeReader(s)
	}
	want := greenReaderTarget(s, view, health, roles)
	if !want.Publish {
		// No resolvable green target this pass: freeze the published
		// payload — an open window never yields to the ordinary machine.
		return normalizeReader(s)
	}
	// 2. Partial publish: the readers are not on green at all (still old
	//    blue) — re-issue the jump. greenReaderTarget carries the
	//    zero-healthy-reader writer fallback, so that case re-issues too
	//    instead of normalizing an old blue payload.
	if !readerOnGreen(s, view) {
		return want
	}
	// 3. Landed. Health tracking: compare MEMBERSHIP by green identity, not
	//    by host string (representation wobbles are not membership changes).
	//    A changed set — an Unhealthy member dropped, a recovered member
	//    rejoining, or the writer-fallback engaging/releasing — republishes
	//    the health-gated list as a plain reload.
	if published, ok := greenMemberNames(s, view, s.Published.Reader.Desired.BackendHosts); ok {
		if !sameNameSet(published, greenMemberSet(s, view, want.Desired.BackendHosts)) ||
			!sameHosts(s.Published.Reader.Desired.BackendHosts, want.Desired.BackendHosts) {
			return reloadReaderTarget(want)
		}
	}
	// 4. Unchanged: normalize the acked one-shot to a reload.
	return normalizeReader(s)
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

// greenMemberNames maps published reader hosts back to green instance names,
// accepting every representation of a coordinate (endpoint name or verified
// IP). ok=false when any host maps to no known green coordinate — the caller
// then leaves the payload to the jump/normalize paths rather than guessing.
func greenMemberNames(s observe.Snapshot, view observe.BlueGreenObservation, hosts []string) (map[string]bool, bool) {
	coords := map[string]string{} // representation -> green instance name
	add := func(name string, instance observe.RDSInstance) {
		if instance.Endpoint == "" {
			return
		}
		coords[instance.Endpoint] = name
		if check, ok := s.Monitor.Hosts[name]; ok && check.Address != "" {
			coords[check.Address] = name
		}
	}
	for name, instance := range view.TargetMembers {
		add(name, instance)
	}
	if s.Resource != nil {
		for _, coordinate := range s.Resource.Status.BlueGreen.TargetCoordinates {
			for _, representation := range []string{coordinate.Endpoint, coordinate.Address, coordinate.ActiveCoordinate} {
				if representation != "" {
					coords[representation] = coordinate.Name
				}
			}
		}
	}
	members := map[string]bool{}
	for _, host := range hosts {
		name, ok := coords[host]
		if !ok {
			return nil, false
		}
		members[name] = true
	}
	return members, len(hosts) > 0
}

// greenMemberSet is greenMemberNames for a list the window itself just
// built — every host maps by construction.
func greenMemberSet(s observe.Snapshot, view observe.BlueGreenObservation, hosts []string) map[string]bool {
	members, _ := greenMemberNames(s, view, hosts)
	return members
}

func sameNameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for name := range a {
		if !b[name] {
			return false
		}
	}
	return true
}

// readerOnGreen reports every published reader host is one of the green
// coordinates, in ANY representation (endpoint name or verified IP). The
// green WRITER coordinate counts too, for the zero-green-reader fallback.
// The jump has landed; a differing string is a wobble, not a miss.
func readerOnGreen(s observe.Snapshot, view observe.BlueGreenObservation) bool {
	// Accept every green reader coordinate plus the green writer fallback.
	// Membership differences are handled below by the identity-set comparison,
	// which turns fallback entry/exit and health changes into plain reloads.
	accept := map[string]bool{}
	addCoord := func(name string, instance observe.RDSInstance) {
		if instance.Endpoint == "" {
			return
		}
		accept[instance.Endpoint] = true
		if check, ok := s.Monitor.Hosts[name]; ok && check.Address != "" {
			accept[check.Address] = true
		}
	}
	for name, instance := range view.TargetMembers {
		if name == view.TargetWriter {
			continue
		}
		// EVERY green reader coordinate counts as "on green" — a published
		// member that later went Unhealthy is still landed (the health
		// reshape is step 3's job, not a re-jump). Only the writer-fallback
		// acceptance below is health-gated.
		addCoord(name, instance)
	}
	// The green WRITER coordinate is always an accepted representation: a
	// published writer-fallback (no healthy green reader at the time) is
	// LANDED — upgrading it back to the reader list when a member recovers
	// is the health-reshape step's job (a plain reload), never a re-jump.
	if writer, ok := view.TargetMembers[view.TargetWriter]; ok {
		addCoord(view.TargetWriter, writer)
	}
	if s.Resource != nil {
		for _, coordinate := range s.Resource.Status.BlueGreen.TargetCoordinates {
			for _, representation := range []string{coordinate.Endpoint, coordinate.Address, coordinate.ActiveCoordinate} {
				if representation != "" {
					accept[representation] = true
				}
			}
		}
	}
	hosts := s.Published.Reader.Desired.BackendHosts
	if len(hosts) == 0 {
		return false
	}
	for _, host := range hosts {
		if !accept[host] {
			return false
		}
	}
	return true
}

func sameHosts(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// normalizeReader keeps the published green reader list steady through the
// window: the one-shot jump stays on the wire until every reader Pod acks
// it, then normalizes to a plain reload on the same green hosts so a
// restart never replays the reader pause-kill.
func normalizeReader(s observe.Snapshot) RoleTarget {
	published := s.Published.Reader
	if !published.Exists {
		return RoleTarget{}
	}
	if !isOneShot(published.Desired.ApplyMode) || !roleWorkloadConverged(published, s.Workloads.Reader) {
		return RoleTarget{Publish: true, Desired: published.Desired}
	}
	normalized := published.Desired
	normalized.ApplyMode = contract.ApplyModeReload
	normalized.DrainMillis = 0
	normalized.PausePhaseTimeoutMillis = 0
	normalized.TimeoutSeconds = 0
	return RoleTarget{Publish: true, Desired: normalized}
}

// greenWriterOpenNow reports the specific green writer answering writable in
// this pass's direct monitor result.
func greenWriterOpenNow(s observe.Snapshot, greenWriter string) bool {
	if !s.Monitor.Ran {
		return false
	}
	check, ok := s.Monitor.Hosts[greenWriter]
	return ok && check.Reachable && !check.ReadOnly && !check.InRecovery
}

// greenWriterWritable accepts only the current direct probe. A prior writable
// result cannot skip the post-confirmation monitor gate or release a later hold.
func greenWriterWritable(s observe.Snapshot, targetWriter string) bool {
	return greenWriterOpenNow(s, targetWriter)
}

// completionEvidenceAt returns only a conclusive, deployment-scoped terminal
// observation. MetadataFunc is authoritative when available; the one-shot RDS
// result supplies the timestamp only when that function abstained.
func completionEvidenceAt(s observe.Snapshot, metadata metadataFuncLifecycle, immediateRDS bool) time.Time {
	if metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
		return metadata.ObservedAt
	}
	if !immediateRDS {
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

// returnToCanonical is the post-completion name cleanup. The core SQL
// checkpoint must be newer than completion and every canonical endpoint must
// pass identity, role, and durable health validation. The old direct IP is
// diagnostic state, not a return gate: a legitimate address change must not
// strand traffic on the temporary Green coordinate.
func returnToCanonical(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, completedAt time.Time) BlueGreenVerdict {
	if verdict.Committed == "" {
		// Completed without us ever moving: nothing to clean up.
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: verdict.CompletionSource}
	}
	writer, reader, ok := canonicalReturnTargets(s, verdict, health, completedAt)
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

func canonicalReturnTargets(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, completedAt time.Time) (RoleTarget, RoleTarget, bool) {
	if s.Resource == nil || completedAt.IsZero() || s.Resource.Status.Topology.LastDiscovery.ObservedAt == nil ||
		!s.Resource.Status.Topology.LastDiscovery.ObservedAt.Time.After(completedAt) || !s.Monitor.Ran {
		return RoleTarget{}, RoleTarget{}, false
	}
	checkpoint := s.Resource.Status.Topology.LastDiscovery
	writerEndpoint := checkpoint.Endpoints[checkpoint.Writer]
	if checkpoint.Writer == "" || writerEndpoint == "" {
		return RoleTarget{}, RoleTarget{}, false
	}
	check, ok := s.Monitor.Hosts[checkpoint.Writer]
	if !ok || !check.Reachable || check.ReadOnly || check.InRecovery ||
		!health.Healthy(s, checkpoint.Writer) {
		return RoleTarget{}, RoleTarget{}, false
	}

	readerHosts := make(map[string]string, len(checkpoint.Readers))
	for _, name := range checkpoint.Readers {
		if name == "" || name == checkpoint.Writer {
			continue
		}
		endpoint := checkpoint.Endpoints[name]
		readerCheck, checked := s.Monitor.Hosts[name]
		if endpoint == "" || !checked || !readerCheck.Reachable || !readerCheck.InRecovery || !health.Healthy(s, name) {
			return RoleTarget{}, RoleTarget{}, false
		}
		readerHosts[name] = endpoint
	}
	writer := reloadWriterTarget(s, writerEndpoint)
	reader := readerTargetFromHosts(s, sortedHosts(readerHosts), writer)
	return writer, reader, true
}

func continueSourceReturn(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict) BlueGreenVerdict {
	var writer RoleTarget
	switch verdict.ReturnMode {
	case v1alpha1.BlueGreenReturnReload:
		writer = reloadWriterTarget(s, verdict.Source)
	case v1alpha1.BlueGreenReturnSwitch:
		writer = switchWriterTarget(s, verdict.Source)
	default:
		// Unknown durable commands fail closed: keep ownership and the current
		// wire rather than guessing which connection semantics were intended.
		verdict.Phase = v1alpha1.BlueGreenWaiting
		return verdict
	}

	reader, ok := canonicalReaderTarget(s, writer, health)
	if !ok {
		verdict.Phase = v1alpha1.BlueGreenWaiting
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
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
	return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: verdict.CompletionSource}
}

// canonicalReaderTarget replays an already-authorized return after restart.
// The writer coordinate is durable in Source; readers are rebuilt from the
// latest canonical SQL checkpoint and still require durable Healthy state.
func canonicalReaderTarget(s observe.Snapshot, writer RoleTarget, health HealthVerdict) (RoleTarget, bool) {
	if s.Resource == nil || s.Resource.Status.Topology.LastDiscovery.Writer == "" || !writer.Publish {
		return RoleTarget{}, false
	}
	checkpoint := s.Resource.Status.Topology.LastDiscovery
	if checkpoint.Endpoints[checkpoint.Writer] != writer.Desired.BackendHosts[0] {
		return RoleTarget{}, false
	}
	readerHosts := make(map[string]string, len(checkpoint.Readers))
	for _, name := range checkpoint.Readers {
		if name == "" || name == checkpoint.Writer {
			continue
		}
		endpoint := checkpoint.Endpoints[name]
		if endpoint == "" || !health.Healthy(s, name) {
			return RoleTarget{}, false
		}
		readerHosts[name] = endpoint
	}
	return readerTargetFromHosts(s, sortedHosts(readerHosts), writer), true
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
	if name == "" || !s.Monitor.Ran {
		return blueWriteLockUnchecked
	}
	check, ok := s.Monitor.Hosts[name]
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

// reanchorSource repoints an open-but-uncommitted window's source to the
// live blue writer when a blue-internal failover moved it. Only a confirmed,
// writable, reachable new writer wins;
// anything less keeps the current anchor.
func reanchorSource(s observe.Snapshot, evidence EvidenceVerdict, current string) string {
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
	check, ok := s.Monitor.Hosts[writer]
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

// sourceHealthy is the direct check: the source answers and takes writes.
// sourceHealthy gates the return to the canonical coordinate on BOTH the
// durable health state machine (the demotion/recovery thresholds absorb the
// probe dips Aurora shows right after a switchover — batch F, §13-3) and a
// CURRENT direct writable check. Healthy alone is only a reachability
// debounce, never a write-capability signal, so the live read-write answer
// is still required this pass.
func sourceHealthy(s observe.Snapshot, sourceHost string, health HealthVerdict) bool {
	if !s.Monitor.Ran {
		return false
	}
	name := instanceNameOf(sourceHost)
	check, ok := s.Monitor.Hosts[name]
	return health.Healthy(s, name) && ok && check.Reachable && !check.ReadOnly && !check.InRecovery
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

// greenWriteOpen is source 2: some green instance answers reachable and
// WRITABLE on a direct check. Before the switchover flips, every green
// member is read-only — one opening for writes means the switch is on.
func greenWriteOpen(s observe.Snapshot) bool {
	if !s.Monitor.Ran {
		return false
	}
	for name, check := range s.Monitor.Hosts {
		if !greenClonePattern.MatchString(name) {
			continue
		}
		if check.Reachable && !check.ReadOnly && !check.InRecovery {
			return true
		}
	}
	return false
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

// effectiveGreenView combines RDS lifecycle facts with the same deployment's
// SQL target topology. RDS members may annotate SQL names with slow metadata,
// but they can neither create a member nor choose its role.
func effectiveGreenView(s observe.Snapshot) observe.BlueGreenObservation {
	view := s.RDS.BlueGreen
	if s.Resource == nil {
		view.TargetWriter = ""
		view.TargetMembers = nil
		return view
	}
	prior := s.Resource.Status.BlueGreen
	if prior.Source != "" && prior.DeploymentIdentifier != "" &&
		view.DeploymentIdentifier != "" && view.DeploymentIdentifier != prior.DeploymentIdentifier {
		// An open window is deployment-scoped. A newly observed deployment may
		// prepare independently after this window closes, but its RDS inventory
		// and target SQL result cannot mutate the active window.
		view = observe.BlueGreenObservation{DeploymentIdentifier: prior.DeploymentIdentifier}
	}
	if view.DeploymentIdentifier == "" && !view.Checked && !view.FromCache {
		view.DeploymentIdentifier = s.Resource.Status.BlueGreen.DeploymentIdentifier
	}
	if view.DeploymentIdentifier == "" && s.Resource.Status.BlueGreen.Source != "" {
		view.DeploymentIdentifier = s.Resource.Status.BlueGreen.DeploymentIdentifier
	}
	if view.DeploymentIdentifier == "" {
		view.DeploymentIdentifier = s.Resource.Status.RDS.BlueGreen.DeploymentIdentifier
	}
	rdsMembers := view.TargetMembers
	view.TargetWriter = ""
	view.TargetMembers = map[string]observe.RDSInstance{}
	view.GreenWriter = ""
	view.GreenInstances = view.TargetMembers

	discovery := s.BlueGreenTargetDiscovery
	if !discovery.DiscoveryAvailable() && !discovery.DiscoveryAttemptedLive() {
		checkpoint := s.Resource.Status.BlueGreen.TargetDiscovery
		if checkpoint != nil && checkpoint.DeploymentIdentifier != "" && checkpoint.ObservedAt != nil {
			discovery = observe.DiscoveryObservation{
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
	}
	if !discovery.DiscoveryAvailable() || discovery.DeploymentIdentifier == "" ||
		discovery.DeploymentIdentifier != view.DeploymentIdentifier {
		return view
	}

	metadata := map[string]observe.RDSInstance{}
	for name, member := range rdsMembers {
		metadata[name] = member
	}
	if s.Resource.Status.RDS.BlueGreen.DeploymentIdentifier == discovery.DeploymentIdentifier {
		for _, member := range s.Resource.Status.RDS.BlueGreen.TargetMembers {
			metadata[member.Name] = observe.RDSInstance{
				Status: member.Status, Endpoint: member.Endpoint, Port: member.Port,
				AZ: member.AZ, DBI: member.DBI,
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
	view.GreenWriter = discovery.Writer
	return view
}

func copyNameMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for name, value := range in {
		out[name] = value
	}
	return out
}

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
	case v1alpha1.BlueGreenHolding:
		return "blue/green writer is held"
	case v1alpha1.BlueGreenResuming:
		return "blue/green writer is resuming"
	case v1alpha1.BlueGreenWaiting:
		return "blue/green waits for the source writer"
	case v1alpha1.BlueGreenSettling:
		return "blue/green coordinates are settling"
	case v1alpha1.BlueGreenCompleted:
		return "blue/green switch completed"
	default:
		return "blue/green transition is active"
	}
}
