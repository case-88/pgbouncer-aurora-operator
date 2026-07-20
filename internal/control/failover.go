// The failover scenario is one reducer with two durable states: an observed
// candidate and a committed recovery window. Every writer move requires the
// same writer on a later live discovery pass before any destructive command.
// A committed window's old/new coordinates survive single-pass wobble; only a
// separately confirmed chained failover replaces them with a new window.
//
// The window (fixed 30 seconds, expires naturally) commands the reader
// list for its two members: the promoted new writer STAYS in the reader
// list (a fallback-like effect kept on purpose — the list must never be
// left without a healthy member), and the recovered old writer joins the
// moment the monitor sees it healthy — no add threshold, because the
// window expects this exact instance back. Both edits land as ONE reader
// publish (one RELOAD), which is the reason the window exists. If the old
// writer never returns, the window just expires and the ordinary reader
// machine inherits the cleanup.
package control

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// failoverWindow is fixed for one committed writer move: the old writer
// returns within it (live-measured 10-20s) or the window closes on its own.
// A separately confirmed chained failover starts a new window.
const failoverWindow = 30 * time.Second

// Fast ticks, live-verified in the old model. Pace is a control output
// : verdicts request a tick and Decide takes the fastest.
const (
	// tickCounting paces watch-closely-but-don't-act states such as failover
	// Detected and blue/green Prepared.
	tickCounting = time.Second
	tickWindow   = 100 * time.Millisecond
)

// WriterVerdict is the failover scenario's complete outcome.
type WriterVerdict struct {
	Target RoleTarget
	// ReaderAction is a two-member overlay applied after the ordinary reader
	// machine. It never owns or discards unrelated reader membership.
	ReaderAction FailoverReaderAction
	Phase        v1alpha1.FailoverPhase
	// CandidateWriter persists the observation that must be repeated by a
	// later live SQL pass before a switch can be committed.
	CandidateWriter string
	// Window record to persist: both are durable facts (a coordinate and
	// a clock), empty when no window is open.
	OldWriter  string
	NewWriter  string
	SwitchedAt time.Time
	// OldWriterDeleting is a terminal fact scoped to this exact committed
	// window. Once observed it survives RDS cache expiry and failed/skipped
	// passes, preventing a shutting-down old writer from re-entering reads.
	OldWriterDeleting bool
	// WindowOpen keeps the two window members under this scenario until the
	// window closes.
	WindowOpen bool
	// Suppressed means another scenario owns writer movement for this pass.
	Suppressed bool
	// Tick is the pace this scenario asks for (zero = no opinion).
	Tick time.Duration
}

type FailoverReaderAction uint8

const (
	FailoverReaderNone FailoverReaderAction = iota
	FailoverReaderKeepPromoted
	FailoverReaderSwapRecovered
)

// DecideWriter evaluates the writer scenario for one pass.
//
// The baseline is the PUBLISHED writer payload (durable, restart-safe).
// Against it:
//   - same writer: plain reload payload (settings drift republishes via
//     apply's own dedup; an identical payload never republishes);
//   - different writer: the first live pass records a candidate; the next
//     matching live pass may publish ONE pause-kill-reload-resume payload;
//   - conflict/unknown evidence: nothing moves — an unreadable pass is
//     not a writer change.
func DecideWriter(s observe.Snapshot, evidence EvidenceVerdict) WriterVerdict {
	return decideWriter(s, evidence, DecideHealth(s))
}

func decideWriter(s observe.Snapshot, evidence EvidenceVerdict, health HealthVerdict) WriterVerdict {
	verdict := loadFailover(s)

	currentHost := publishedWriterHost(s)
	currentName := instanceNameOf(currentHost)

	// A committed window is the first branch. No later observation can rewrite
	// its coordinates from a single observation. A later writer must repeat on
	// two live SQL passes before it can supersede the committed window.
	if verdict.WindowOpen {
		return advanceOpenFailoverWindow(s, verdict, evidence, currentName, currentHost, health)
	}

	// Bootstrap: nothing published yet — the first payload is a plain
	// reload; there is no old backend to drain or kill, and therefore no
	// failover phase to report.
	if !s.Published.Writer.Exists {
		newHost, ok := endpointOf(s, evidence.Writer)
		if !ok {
			return verdict
		}
		verdict.Target = reloadWriterTarget(s, newHost)
		return verdict
	}
	if verdict.CandidateWriter != "" {
		return advanceFailoverCandidate(s, verdict, evidence, currentName)
	}
	if !s.Discovery.DiscoveryLive() || !proceedable(evidence) {
		return verdict
	}

	// Same writer: steady state.
	newName := evidence.Writer
	if currentName == newName {
		// Keep a one-shot switch on the wire until every serving writer
		// Pod has acked it: a ConfigMap
		// watch can skip intermediate generations, so normalizing to a
		// reload before the switch is applied would let the agent see only
		// the reload and never run the pause-kill sequence.
		if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Phase = v1alpha1.FailoverSwitching
			return verdict
		}
		// Acked (or already a reload): normalize the wire to a plain
		// reload ON PURPOSE so a pod that restarts later re-applies a
		// reload, never replays a pause-kill sequence.
		verdict.Target = reloadWriterTarget(s, currentHost)
		return verdict
	}

	// A prior writer switch is still a one-shot command until every serving
	// writer agent acknowledges it. Do not replace it with a second switch
	// payload here: ConfigMap watch coalescing could otherwise skip the first
	// PAUSE/KILL sequence entirely. This mirrors the reader High-6b guard in
	// the blue/green path.
	if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Phase = v1alpha1.FailoverSwitching
		return verdict
	}

	// The first observation creates only a durable candidate. A later live SQL
	// pass must repeat it before advanceFailoverCandidate commits the switch.
	verdict.CandidateWriter = newName
	verdict.ReaderAction = FailoverReaderKeepPromoted
	verdict.Phase = v1alpha1.FailoverDetected
	verdict.Tick = tickCounting
	return verdict
}

func loadFailover(s observe.Snapshot) WriterVerdict {
	verdict := WriterVerdict{Phase: v1alpha1.FailoverStable}

	record := s.Resource.Status.Failover
	if record.NewWriter != "" && record.SwitchedAt == nil {
		verdict.CandidateWriter = record.NewWriter
		verdict.Phase = v1alpha1.FailoverDetected
		verdict.Tick = tickCounting
	}
	// Re-derive the committed window independently from the candidate record.
	// An expired window is simply not carried forward through projection.
	if record.OldWriter != "" && record.SwitchedAt != nil &&
		s.Now.Sub(record.SwitchedAt.Time) < failoverWindow {
		verdict.CandidateWriter = ""
		verdict.OldWriter = record.OldWriter
		verdict.NewWriter = record.NewWriter
		verdict.SwitchedAt = record.SwitchedAt.Time
		verdict.OldWriterDeleting = record.OldWriterDeleting || rdsInstanceDeleting(s, record.OldWriter)
		verdict.WindowOpen = true
		verdict.Tick = tickWindow
	}

	return verdict
}

func holdFailover(s observe.Snapshot) WriterVerdict {
	verdict := loadFailover(s)
	verdict.Phase = v1alpha1.FailoverStable
	verdict.Tick = 0
	verdict.Suppressed = true
	return verdict
}

func advanceFailoverCandidate(s observe.Snapshot, verdict WriterVerdict, evidence EvidenceVerdict, currentName string) WriterVerdict {
	verdict.Phase = v1alpha1.FailoverDetected
	verdict.Tick = tickCounting
	verdict.ReaderAction = FailoverReaderKeepPromoted
	if !s.Discovery.DiscoveryLive() {
		return verdict
	}

	observed := s.Discovery.Writer
	if observed == currentName {
		verdict.CandidateWriter = ""
		verdict.ReaderAction = FailoverReaderNone
		verdict.Phase = v1alpha1.FailoverStable
		verdict.Tick = 0
		return verdict
	}
	if observed != verdict.CandidateWriter {
		verdict.CandidateWriter = observed
		return verdict
	}
	if !proceedable(evidence) {
		return verdict
	}
	newHost, ok := endpointOf(s, observed)
	if !ok || oneShotPending(s.Published.Writer, s.Workloads.Writer) {
		return verdict
	}

	verdict.CandidateWriter = ""
	verdict.OldWriter = currentName
	verdict.NewWriter = observed
	verdict.OldWriterDeleting = rdsInstanceDeleting(s, currentName)
	verdict.Target = switchWriterTarget(s, newHost)
	verdict.ReaderAction = FailoverReaderKeepPromoted
	verdict.Phase = v1alpha1.FailoverSwitching
	verdict.SwitchedAt = s.Now
	verdict.WindowOpen = true
	verdict.Tick = tickWindow
	return verdict
}

func advanceOpenFailoverWindow(s observe.Snapshot, verdict WriterVerdict, evidence EvidenceVerdict, currentName, currentHost string, health HealthVerdict) WriterVerdict {
	if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.ReaderAction = FailoverReaderKeepPromoted
		verdict.Phase = v1alpha1.FailoverSwitching
		return verdict
	}
	if chained, handled := advanceChainedFailover(s, verdict, evidence, currentName, currentHost); handled {
		return chained
	}

	switch currentName {
	case verdict.OldWriter:
		newHost, ok := endpointOf(s, verdict.NewWriter)
		if !ok {
			verdict.Phase = v1alpha1.FailoverHeld
			return verdict
		}
		verdict.Target = switchWriterTarget(s, newHost)
		verdict.ReaderAction = FailoverReaderKeepPromoted
		verdict.Phase = v1alpha1.FailoverSwitching
		return verdict
	case verdict.NewWriter:
		verdict.Target = reloadWriterTarget(s, currentHost)
		return settleWindow(s, verdict, health)
	default:
		verdict.Phase = v1alpha1.FailoverHeld
		return verdict
	}
}

// advanceChainedFailover protects an open window from both stale SQL wobble
// and a real second failover. The previous live SQL checkpoint is the first
// vote; only a later matching live pass may replace the committed route.
func advanceChainedFailover(s observe.Snapshot, verdict WriterVerdict, evidence EvidenceVerdict, currentName, currentHost string) (WriterVerdict, bool) {
	previousNewWriter := verdict.NewWriter
	priorCandidate := confirmedOpenWindowCandidate(s, verdict)
	if !s.Discovery.DiscoveryLive() {
		if priorCandidate == "" {
			return verdict, false
		}
		verdict.CandidateWriter = priorCandidate
		verdict.ReaderAction = FailoverReaderKeepPromoted
		verdict.Phase = v1alpha1.FailoverDetected
		verdict.Tick = tickCounting
		return verdict, true
	}

	observed := s.Discovery.Writer
	if observed == verdict.NewWriter {
		return verdict, false
	}
	if observed == verdict.OldWriter {
		verdict.ReaderAction = FailoverReaderKeepPromoted
		verdict.Phase = v1alpha1.FailoverHeld
		verdict.Tick = tickCounting
		return verdict, true
	}
	if observed == "" || !proceedable(evidence) {
		verdict.CandidateWriter = observed
		verdict.ReaderAction = FailoverReaderKeepPromoted
		verdict.Phase = v1alpha1.FailoverHeld
		verdict.Tick = tickCounting
		return verdict, true
	}

	verdict.CandidateWriter = observed
	verdict.ReaderAction = FailoverReaderKeepPromoted
	verdict.Phase = v1alpha1.FailoverDetected
	verdict.Tick = tickCounting
	if priorCandidate != observed {
		return verdict, true
	}

	newHost, ok := endpointOf(s, observed)
	if !ok {
		return verdict, true
	}
	verdict.CandidateWriter = ""
	verdict.OldWriter = currentName
	verdict.NewWriter = observed
	verdict.OldWriterDeleting = rdsInstanceDeleting(s, currentName)
	verdict.SwitchedAt = s.Now
	verdict.WindowOpen = true
	verdict.Tick = tickWindow
	verdict.Phase = v1alpha1.FailoverSwitching
	if currentName == observed {
		// The switch payload landed but its final status write did not. Record the
		// superseding window without replaying a destructive command.
		verdict.OldWriter = previousNewWriter
		verdict.OldWriterDeleting = rdsInstanceDeleting(s, previousNewWriter)
		verdict.Target = reloadWriterTarget(s, currentHost)
		return verdict, true
	}
	verdict.Target = switchWriterTarget(s, newHost)
	return verdict, true
}

// confirmedOpenWindowCandidate returns only a prior live SQL vote recorded
// after this window opened and accepted by topology arbitration.
func confirmedOpenWindowCandidate(s observe.Snapshot, verdict WriterVerdict) string {
	checkpoint := s.Resource.Status.Topology.LastDiscovery
	if checkpoint.Writer == "" || checkpoint.Writer == verdict.NewWriter || checkpoint.Writer == verdict.OldWriter || checkpoint.ObservedAt == nil ||
		!checkpoint.ObservedAt.Time.After(verdict.SwitchedAt) {
		return ""
	}
	topology := s.Resource.Status.Topology
	if topology.Writer != checkpoint.Writer ||
		(topology.Confidence != ConfidenceConfirmed && topology.Confidence != ConfidenceProbable) {
		return ""
	}
	return checkpoint.Writer
}

// settleWindow runs the open window's aftermath on a steady-writer pass:
//
//	Waiting  — the old writer is not back yet; the reader list stays
//	           untouched (the promoted writer deliberately kept in it);
//	Settling — the old writer answers healthy: publish the ONE combined
//	           reader edit (old in, new out). Idempotent by construction:
//	           the target re-derives from the published list every pass
//	           and apply's dedup drops it once it landed, so a crash
//	           between publish and status write just re-runs harmlessly;
//	Settled  — the swapped payload is published and every reader pod
//	           acked it: the window record clears and the pass after
//	           re-derives plain Stable.
func settleWindow(s observe.Snapshot, verdict WriterVerdict, health HealthVerdict) WriterVerdict {
	if !failoverReaderRecovered(s, verdict, health) {
		// Keep the promoted writer available for reads while the old writer
		// recovers. This is failover-owned fallback; ordinary reader admission
		// must not replace it during the window.
		verdict.ReaderAction = FailoverReaderKeepPromoted
		verdict.Phase = v1alpha1.FailoverWaiting
		return verdict
	}

	verdict.ReaderAction = FailoverReaderSwapRecovered
	if readerSwapLanded(s, verdict) {
		verdict.Phase = v1alpha1.FailoverSettled
		verdict.OldWriter = ""
		verdict.NewWriter = ""
		verdict.SwitchedAt = time.Time{}
		verdict.OldWriterDeleting = false
		verdict.WindowOpen = false
		verdict.Tick = 0
		return verdict
	}
	verdict.Phase = v1alpha1.FailoverSettling
	return verdict
}

// failoverReaderRecovered is stricter than ordinary reader admission: an RDS
// deleting fact means this exact old writer is not returning, even if it still
// answers read-only briefly while Aurora shuts it down. The open window keeps
// the promoted writer until expiry, then ordinary reader control publishes the
// final list without ever routing reads back to the deleting instance.
func failoverReaderRecovered(s observe.Snapshot, verdict WriterVerdict, health HealthVerdict) bool {
	return !verdict.OldWriterDeleting && !rdsInstanceDeleting(s, verdict.OldWriter) &&
		readReady(s, verdict.OldWriter, health)
}

func failoverReaderRules(verdict WriterVerdict) (map[string]bool, map[string]bool) {
	if !verdict.WindowOpen {
		return nil, nil
	}
	keep := map[string]bool{verdict.OldWriter: true, verdict.NewWriter: true}
	block := map[string]bool{verdict.OldWriter: true}
	delete(keep, "")
	delete(block, "")
	return keep, block
}

func overlayFailoverReaders(s observe.Snapshot, ordinary RoleTarget, writer RoleTarget, verdict WriterVerdict) RoleTarget {
	next := map[string]string{}
	hosts := s.Published.Reader.Desired.BackendHosts
	if ordinary.Publish {
		hosts = ordinary.Desired.BackendHosts
	}
	for _, host := range hosts {
		next[instanceNameOf(host)] = host
	}

	switch verdict.ReaderAction {
	case FailoverReaderKeepPromoted:
		delete(next, verdict.OldWriter)
		if verdict.NewWriter != "" {
			if endpoint, ok := endpointOf(s, verdict.NewWriter); ok {
				next[verdict.NewWriter] = endpoint
			} else if endpoint, ok := publishedReaderEndpoint(s, verdict.NewWriter); ok {
				next[verdict.NewWriter] = endpoint
			}
		}
		// A candidate may retain a coordinate that was already serving, but it
		// cannot create a new reader route before writer confirmation.
		if endpoint, ok := publishedReaderEndpoint(s, verdict.CandidateWriter); ok {
			next[verdict.CandidateWriter] = endpoint
		}
	case FailoverReaderSwapRecovered:
		delete(next, verdict.NewWriter)
		if endpoint, ok := endpointOf(s, verdict.OldWriter); ok {
			next[verdict.OldWriter] = endpoint
		}
		if len(next) == 0 {
			if endpoint, ok := endpointOf(s, verdict.NewWriter); ok {
				next[verdict.NewWriter] = endpoint
			}
		}
	}
	return readerTargetFromHosts(s, sortedHosts(next), writer)
}

func publishedReaderEndpoint(s observe.Snapshot, name string) (string, bool) {
	for _, endpoint := range s.Published.Reader.Desired.BackendHosts {
		if instanceNameOf(endpoint) == name {
			return endpoint, true
		}
	}
	return "", false
}

// readerSwapLanded reports that the swap is on the wire and every
// serving reader pod acked it — the window's exit condition.
func readerSwapLanded(s observe.Snapshot, verdict WriterVerdict) bool {
	published := s.Published.Reader
	if !published.Exists {
		return false
	}
	hasOld, hasNew := false, false
	for _, host := range published.Desired.BackendHosts {
		switch instanceNameOf(host) {
		case verdict.OldWriter:
			hasOld = true
		case verdict.NewWriter:
			hasNew = true
		}
	}
	if !hasOld || hasNew {
		return false
	}
	for _, pod := range s.Workloads.Reader.Pods {
		if pod.Deleting {
			continue
		}
		if !pod.HasAck || pod.Ack.AppliedGeneration != published.Desired.DesiredGeneration {
			return false
		}
	}
	return true
}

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

// failoverStatus projects the failover verdict; OldWriter/SwitchedAt
// double as the durable window record.
func failoverStatus(writer WriterVerdict) v1alpha1.FailoverStatus {
	status := v1alpha1.FailoverStatus{
		Phase:             writer.Phase,
		OldWriter:         writer.OldWriter,
		NewWriter:         writer.NewWriter,
		OldWriterDeleting: writer.OldWriterDeleting,
	}
	if writer.CandidateWriter != "" && writer.SwitchedAt.IsZero() {
		status.NewWriter = writer.CandidateWriter
	}
	if !writer.SwitchedAt.IsZero() {
		switchedAt := metav1.NewTime(writer.SwitchedAt)
		status.SwitchedAt = &switchedAt
	}
	return status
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
