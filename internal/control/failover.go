// The failover scenario, readable top to bottom: writer-change signal,
// the corroboration gate, the switch, and the window that owns the
// aftermath — Stable -> (Detected while uncorroborated) -> Switching ->
// Waiting -> Settling -> Settled -> Stable. A corroborated
// change switches on its first pass (threshold constant 1.2) —
// there is no counting stage; Detected is the visible-but-held display.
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

// The writer-change threshold is the constant 1 — one
// corroborated pass moves the writer, so there is no counting stage and
// no persisted change streak. The debounce lives in the evidence
// machine's corroboration gate (writerCorroborated): a real failover
// must not wait an extra discovery interval.

// failoverWindow is fixed and never extended: the old writer returns
// within it (live-measured 10-20s) or the window closes on its own.
const failoverWindow = 30 * time.Second

// Fast ticks, live-verified in the old model. Pace is a control output
// : verdicts request a tick and Decide takes the fastest.
const (
	// tickCounting paces a watch-closely-but-don't-act state (used by the
	// blue/green Prepared phase).
	tickCounting = time.Second
	tickWindow   = 100 * time.Millisecond
)

// WriterVerdict is the failover scenario's complete outcome.
type WriterVerdict struct {
	Target RoleTarget
	// Reader is the window's one combined edit (old writer in, new writer
	// out) — published while settling; the reader machine yields to it.
	Reader RoleTarget
	Phase  v1alpha1.FailoverPhase
	// Window record to persist: both are durable facts (a coordinate and
	// a clock), empty when no window is open.
	OldWriter  string
	NewWriter  string
	SwitchedAt time.Time
	// WindowOpen tells the reader machine to leave the two window members
	// to this scenario's judgment for the window's lifetime.
	WindowOpen bool
	// Tick is the pace this scenario asks for (zero = no opinion).
	Tick time.Duration
	// MonitorTargets are transient direct-probe coordinates for an
	// uncorroborated writer candidate. They are not a topology cache and do
	// not survive restart; the next steady discovery/RDS pass remains the
	// correctness path if the fast observation is missed.
	MonitorTargets map[string]string
}

// DecideWriter evaluates the writer scenario for one pass.
//
// The baseline is the PUBLISHED writer payload (durable, restart-safe).
// Against it:
//   - same writer: plain reload payload (settings drift republishes via
//     apply's own dedup; an identical payload never republishes);
//   - different writer: a corroborated change (SQL or a direct writable
//     check — RDS alone never suffices) switches THIS pass, publishing
//     ONE pause-kill-reload-resume payload — the writer must never keep
//     working against the old backend, so remaining work is killed
//     unconditionally after the drain;
//   - conflict/unknown evidence: nothing moves — an unreadable pass is
//     not a writer change.
func DecideWriter(s observe.Snapshot, evidence EvidenceVerdict, blueGreen BlueGreenVerdict) WriterVerdict {
	return decideWriter(s, evidence, blueGreen, DecideHealth(s))
}

func decideWriter(s observe.Snapshot, evidence EvidenceVerdict, blueGreen BlueGreenVerdict, health HealthVerdict) WriterVerdict {
	verdict := WriterVerdict{Phase: v1alpha1.FailoverStable}

	// Re-derive the window from its durable record. An expired window is
	// simply not carried forward — the record clears through projection.
	record := s.Resource.Status.Failover
	if record.OldWriter != "" && record.SwitchedAt != nil &&
		s.Now.Sub(record.SwitchedAt.Time) < failoverWindow {
		verdict.OldWriter = record.OldWriter
		verdict.NewWriter = record.NewWriter
		verdict.SwitchedAt = record.SwitchedAt.Time
		verdict.WindowOpen = true
		verdict.Tick = tickWindow
	}

	currentHost := publishedWriterHost(s)
	currentName := instanceNameOf(currentHost)

	// A CONFIRMED blue/green window owns the writer: a visible writer
	// movement during switchover is held as shake, not executed as failover.
	// Ownership alone is not a failover event, however. With no open failover
	// window and no observed writer change, this scenario remains Stable.
	if blueGreen.OwnsWriter && !blueGreen.Suspected {
		writerChanged := s.Published.Writer.Exists &&
			(s.Discovery.DiscoveryAvailable() && s.Discovery.Writer != "" && currentName != s.Discovery.Writer ||
				s.RDS.Writer != "" && currentName != s.RDS.Writer)
		if verdict.WindowOpen || writerChanged {
			verdict.Phase = v1alpha1.FailoverHeld
		}
		return verdict
	}

	// A monitor-only fast pass has no new topology observation. If the
	// published writer still matches the durable window's promoted writer,
	// continue that already-committed transition from direct health facts
	// instead of letting an older status.rds cache re-arbitrate the writer.
	// A current successful SQL pass, or an actionable RDS+direct-monitor
	// verdict for another writer, still follows the normal path below.
	discoveryCurrent := s.Discovery.DiscoveryAvailable()
	if verdict.WindowOpen && !discoveryCurrent && !proceedable(evidence) {
		switch currentName {
		case verdict.NewWriter:
			if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
				verdict.Target = keepPublished(s.Published.Writer)
				verdict.Phase = v1alpha1.FailoverSwitching
				return verdict
			}
			verdict.Target = reloadWriterTarget(s, currentHost)
			return settleWindow(s, verdict, health)
		case verdict.OldWriter:
			// Checkpoint landed but the switch payload did not. Reissue the
			// durable command; if its coordinate is temporarily unavailable,
			// hold rather than falling back to an auxiliary RDS topology.
			if newHost, ok := endpointOf(s, verdict.NewWriter); ok {
				verdict.Target = switchWriterTarget(s, newHost)
				verdict.Phase = v1alpha1.FailoverSwitching
				return verdict
			}
			verdict.Phase = v1alpha1.FailoverHeld
			return verdict
		}
	}

	if !proceedable(evidence) {
		// An uncorroborated RDS writer is only a direct-probe request. It must
		// never enter the normal topology/readers path until that probe reports
		// writable (or SQL discovery names it).
		candidate := evidence.CandidateWriter
		if candidate != "" && candidate != currentName {
			if candidateHost, ok := endpointOf(s, candidate); ok {
				verdict.Tick = tickWindow
				verdict.MonitorTargets = map[string]string{candidate: candidateHost}
				if verdict.WindowOpen {
					verdict.Phase = v1alpha1.FailoverHeld
				} else {
					verdict.Phase = v1alpha1.FailoverDetected
				}
				return verdict
			}
		}
		if verdict.WindowOpen {
			// Mid-window and suddenly unreadable: hold everything as-is.
			verdict.Phase = v1alpha1.FailoverHeld
		}
		return verdict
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
		if verdict.WindowOpen {
			return settleWindow(s, verdict, health)
		}
		return verdict
	}

	// Endpoint resolution is relevant only after an actual writer-name
	// change. A transient endpoint-map gap for the already-published writer
	// must not manufacture a Held failover phase.
	newHost, ok := endpointOf(s, newName)
	if !ok {
		verdict.Phase = v1alpha1.FailoverHeld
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

	// A physical writer SWITCH is disruptive, so the new writer must be
	// corroborated by a primary source: SQL discovery reporting it, or the
	// monitor confirming it reachable and WRITABLE. RDS alone is auxiliary
	// — an RDS-only writer with no direct
	// confirmation (e.g. SQL discovery failed) holds the last-known-good
	// rather than switching the backend to an unverified host.
	if !writerCorroborated(s, newName) {
		// RDS may name the new writer before SQL discovery can connect through
		// the changing cluster endpoint. Ask the next fast monitor pass to
		// probe that exact observed coordinate; only a writable result or a
		// later SQL result can corroborate the switch.
		verdict.Tick = tickWindow
		verdict.MonitorTargets = map[string]string{newName: newHost}
		if verdict.WindowOpen {
			verdict.Phase = v1alpha1.FailoverHeld
		} else {
			// Seen but not acted on: the change signal is visible while the
			// corroboration gate holds the switch — display it honestly
			// instead of pretending the topology is Stable.
			verdict.Phase = v1alpha1.FailoverDetected
		}
		return verdict
	}

	// The switch, on this very pass (threshold constant 1): one payload,
	// pause-kill-reload-resume, unconditional kill after the drain. The
	// window opens here — its record (old writer + clock) persists in
	// status so a restart mid-window keeps commanding the same aftermath.
	verdict.OldWriter = currentName
	verdict.NewWriter = newName
	verdict.Target = switchWriterTarget(s, newHost)
	verdict.Phase = v1alpha1.FailoverSwitching
	verdict.SwitchedAt = s.Now
	verdict.WindowOpen = true
	verdict.Tick = tickWindow
	return verdict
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
	if !readerConfirmed(s, verdict.OldWriter, health) {
		verdict.Phase = v1alpha1.FailoverWaiting
		return verdict
	}

	verdict.Reader = swappedReaderTarget(s, verdict)
	if readerSwapLanded(s, verdict) {
		verdict.Phase = v1alpha1.FailoverSettled
		verdict.OldWriter = ""
		verdict.NewWriter = ""
		verdict.SwitchedAt = time.Time{}
		verdict.WindowOpen = false
		verdict.Tick = 0
		return verdict
	}
	verdict.Phase = v1alpha1.FailoverSettling
	return verdict
}

// swappedReaderTarget builds the window's combined reader edit from the
// published list: the old writer joins, the promoted new writer leaves —
// unless it is the only healthy member left, because the reader list is
// never left without one (the rule shared with reader fallback).
func swappedReaderTarget(s observe.Snapshot, verdict WriterVerdict) RoleTarget {
	next := map[string]string{}
	for _, host := range s.Published.Reader.Desired.BackendHosts {
		name := instanceNameOf(host)
		if name == verdict.NewWriter {
			continue
		}
		next[name] = host
	}
	if endpoint, ok := endpointOf(s, verdict.OldWriter); ok {
		next[verdict.OldWriter] = endpoint
	}
	if len(next) == 0 {
		// No other member: keep the promoted writer in the list.
		return readerTargetFromHosts(s, s.Published.Reader.Desired.BackendHosts, verdict.Target)
	}
	return readerTargetFromHosts(s, sortedHosts(next), verdict.Target)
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

// writerCorroborated reports the proposed new writer is backed by a primary
// source: SQL discovery named it, or the monitor confirmed it reachable and
// writable. RDS is auxiliary and cannot drive a switch alone.
func writerCorroborated(s observe.Snapshot, name string) bool {
	if s.Discovery.DiscoveryAvailable() && s.Discovery.Writer == name {
		return true
	}
	if s.Monitor.Ran {
		if check, ok := s.Monitor.Hosts[name]; ok && check.Reachable && !check.ReadOnly && !check.InRecovery {
			return true
		}
	}
	return false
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
		Phase:     writer.Phase,
		OldWriter: writer.OldWriter,
		NewWriter: writer.NewWriter,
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
