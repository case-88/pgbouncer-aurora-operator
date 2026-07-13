// The failover scenario, readable top to bottom: writer-change signal,
// the change streak, the switch, and the window that owns the aftermath —
// Stable -> Detected -> Verifying -> Switching -> Waiting -> Settling ->
// Settled -> Stable (plan 7.2).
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

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// defaultWriterChangeThreshold is how many consecutive passes must agree
// on a NEW writer before the switch fires. An internal constant — not a
// spec field or flag (plan §4.2): one corroborated pass moves the writer.
// The debounce that used to need a second pass lives in the evidence
// machine's corroboration gate (writerCorroborated) instead, and a real
// failover must not wait an extra discovery interval.
const defaultWriterChangeThreshold = 1

// failoverWindow is fixed and never extended: the old writer returns
// within it (live-measured 10-20s) or the window closes on its own.
const failoverWindow = 30 * time.Second

// Fast ticks, live-verified in the old model. Pace is a control output
// (invariant 10): verdicts request a tick and Decide takes the fastest.
const (
	tickCounting = time.Second
	tickWindow   = 100 * time.Millisecond
)

// WriterVerdict is the failover scenario's complete outcome.
type WriterVerdict struct {
	Target RoleTarget
	// Reader is the window's one combined edit (old writer in, new writer
	// out) — published while settling; the reader machine yields to it.
	Reader RoleTarget
	// ChangeStreak is the advanced consecutive-change counter to persist.
	ChangeStreak int32
	Phase        FailoverPhase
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
}

// DecideWriter evaluates the writer scenario for one pass.
//
// The baseline is the PUBLISHED writer payload (durable, restart-safe).
// Against it:
//   - same writer: plain reload payload (settings drift republishes via
//     apply's own dedup; an identical payload never republishes);
//   - different writer: the change must hold for the threshold of
//     consecutive passes (the streak persists in status), then the
//     switch publishes ONE pause-kill-reload-resume payload — the writer
//     must never keep working against the old backend, so remaining work
//     is killed unconditionally after the drain (plan 6.1);
//   - conflict/unknown evidence: nothing moves and the streak freezes —
//     an unreadable pass is not a writer change.
func DecideWriter(s observe.Snapshot, evidence EvidenceVerdict, blueGreen BlueGreenVerdict) WriterVerdict {
	prior := s.Resource.Status.Topology.Streaks.WriterChange
	verdict := WriterVerdict{Phase: FailoverStable, ChangeStreak: prior}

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

	// A CONFIRMED blue/green window owns the writer (plan 7.7): discovery
	// writer movement during a switchover is switchover shake, not a
	// failover. The streak freezes. A merely SUSPECTED window (source 1
	// only) does NOT hold — it suppresses a low-confidence failover simply
	// by the streak not reaching threshold, but a confirmed failover (a
	// real blue-internal writer change past threshold) still fires (P1-3).
	if blueGreen.OwnsWriter && !blueGreen.Suspected {
		verdict.Phase = FailoverHeld
		return verdict
	}

	if !proceedable(evidence) {
		if prior > 0 || verdict.WindowOpen {
			// Mid-change and suddenly unreadable: hold everything as-is.
			verdict.Phase = FailoverHeld
		}
		return verdict
	}

	newName := evidence.Writer
	newHost, ok := endpointOf(s, newName)
	if !ok {
		verdict.Phase = FailoverHeld
		return verdict
	}

	// Bootstrap: nothing published yet — the first payload is a plain
	// reload; there is no old backend to drain or kill.
	if !s.Published.Writer.Exists {
		verdict.Target = reloadWriterTarget(s, newHost)
		verdict.Phase = FailoverPublishing
		verdict.NewWriter = newName
		verdict.ChangeStreak = 0
		return verdict
	}

	currentHost := publishedWriterHost(s)
	currentName := instanceNameOf(currentHost)

	// Same writer: steady state. The streak resets by assignment.
	if currentName == newName {
		verdict.ChangeStreak = 0
		// Keep a one-shot switch on the wire until every serving writer
		// Pod has acked it (coalescing-safe, codex P0-2): a ConfigMap
		// watch can skip intermediate generations, so normalizing to a
		// reload before the switch is applied would let the agent see only
		// the reload and never run the pause-kill sequence.
		if oneShotPending(s.Published.Writer, s.Workloads.Writer) {
			verdict.Target = keepPublished(s.Published.Writer)
			verdict.Phase = FailoverSwitching
			return verdict
		}
		// Acked (or already a reload): normalize the wire to a plain
		// reload ON PURPOSE so a pod that restarts later re-applies a
		// reload, never replays a pause-kill sequence.
		verdict.Target = reloadWriterTarget(s, currentHost)
		if verdict.WindowOpen {
			return settleWindow(s, verdict)
		}
		verdict.Phase = writerConvergencePhase(s)
		return verdict
	}

	// A physical writer SWITCH is disruptive, so the new writer must be
	// corroborated by a primary source: SQL discovery reporting it, or the
	// monitor confirming it reachable and WRITABLE. RDS alone is auxiliary
	// (plan 7.1, codex re-review High 2) — an RDS-only writer with no direct
	// confirmation (e.g. SQL discovery failed) holds the last-known-good
	// rather than switching the backend to an unverified host.
	if !writerCorroborated(s, newName) {
		if prior > 0 || verdict.WindowOpen {
			verdict.Phase = FailoverHeld
		}
		return verdict
	}

	// Writer change: count consecutive agreeing passes before moving —
	// the streak lives in status so a restart mid-count keeps counting.
	verdict.OldWriter = currentName
	verdict.NewWriter = newName
	verdict.ChangeStreak = prior + 1
	verdict.Tick = tickCounting
	if verdict.ChangeStreak < defaultWriterChangeThreshold {
		// Not yet: publish nothing, keep the last known good on the
		// wire. Detected on the first pass, Verifying while counting.
		// The counting verdict does NOT carry a window — only the switch
		// opens one.
		verdict.SwitchedAt = time.Time{}
		verdict.WindowOpen = false
		if verdict.ChangeStreak == 1 {
			verdict.Phase = FailoverDetected
		} else {
			verdict.Phase = FailoverVerifying
		}
		return verdict
	}

	// The switch: one payload, pause-kill-reload-resume, unconditional
	// kill after the drain. The window opens here — its record (old
	// writer + clock) persists in status so a restart mid-window keeps
	// commanding the same aftermath.
	verdict.Target = switchWriterTarget(s, newHost)
	verdict.Phase = FailoverSwitching
	verdict.ChangeStreak = 0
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
func settleWindow(s observe.Snapshot, verdict WriterVerdict) WriterVerdict {
	if !readerConfirmed(s, verdict.OldWriter) {
		verdict.Phase = FailoverWaiting
		return verdict
	}

	verdict.Reader = swappedReaderTarget(s, verdict)
	if readerSwapLanded(s, verdict) {
		verdict.Phase = FailoverSettled
		verdict.OldWriter = ""
		verdict.NewWriter = ""
		verdict.SwitchedAt = time.Time{}
		verdict.WindowOpen = false
		verdict.Tick = 0
		return verdict
	}
	verdict.Phase = FailoverSettling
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

// writerConvergencePhase is display only: Waiting while some writer pod
// still runs an older generation, Stable once everything acked.
func writerConvergencePhase(s observe.Snapshot) FailoverPhase {
	if !s.Published.Writer.Exists {
		return FailoverStable
	}
	generation := s.Published.Writer.Desired.DesiredGeneration
	for _, pod := range s.Workloads.Writer.Pods {
		if pod.Deleting {
			continue
		}
		if !pod.HasAck || pod.Ack.AppliedGeneration != generation {
			return FailoverWaiting
		}
	}
	return FailoverStable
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
		Desired: contract.Desired{
			Role:         contract.RoleWriter,
			BackendHosts: []string{host},
			BackendPort:  backendPort(s),
			ApplyMode:    contract.ApplyModeReload,
			Settings:     mergedSettings(s.Resource, contract.RoleWriter),
			Database:     mergedDatabase(s.Resource, contract.RoleWriter),
		},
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
// writable. RDS is auxiliary and cannot drive a switch alone (plan 7.1).
func writerCorroborated(s observe.Snapshot, name string) bool {
	if s.Discovery.Ran && s.Discovery.Err == "" && s.Discovery.Writer == name {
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
// before the next generation supersedes them (codex P0-2).
func isOneShot(mode string) bool {
	return mode == contract.ApplyModeSwitch ||
		mode == contract.ApplyModeHold ||
		mode == contract.ApplyModeResume
}

// allAcked reports every serving (non-deleting) Pod of a role acked the
// published generation.
func allAcked(published observe.RolePublished, workload observe.RoleWorkload) bool {
	if !published.Exists {
		return false
	}
	generation := published.Desired.DesiredGeneration
	for _, pod := range workload.Pods {
		if pod.Deleting {
			continue
		}
		if !pod.HasAck || pod.Ack.AppliedGeneration != generation {
			return false
		}
	}
	return true
}

// oneShotPending is true while a one-shot payload is on the wire but not
// yet acked by every serving Pod — the window in which normalizing it away
// would drop the pause-phase action.
func oneShotPending(published observe.RolePublished, workload observe.RoleWorkload) bool {
	return isOneShot(published.Desired.ApplyMode) && !allAcked(published, workload)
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
