// The blue/green scenario, readable top to bottom: entry, the jump to the
// green physical target, the hold against flapping observations, the
// name-cleanup return to the source, and the FAILED path. Every blue/green
// feature — judgment, state transitions, execution order, apply mode,
// coordinate choice, exit — lives in this file (plan 7.6). Coordinates
// compare by physical identity (DBI), never by raw host strings.
//
// Entry is OR: either switch-state source (RDS metadata today, the SQL
// source-0 function when it lands) reporting SWITCHOVER_IN_PROGRESS alone
// confirms the window. Return is AND: every available source must report
// completion — and the return is a plain reload, never another kill,
// because the original name then points at the same physical writer.
//
// The window is durable (status.blueGreen: source, physical target,
// committed coordinate — the same status exception streaks use), so a
// restart or a Skipped RDS pass changes nothing: the hold is re-derived,
// not remembered in memory.
package control

import (
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Blue/green switchover states as the RDS control plane reports them.
const (
	blueGreenInProgress = "SWITCHOVER_IN_PROGRESS"
	blueGreenCompleted  = "SWITCHOVER_COMPLETED"
	blueGreenFailed     = "SWITCHOVER_FAILED"
)

// BlueGreenVerdict is the blue/green scenario's complete outcome.
type BlueGreenVerdict struct {
	// OwnsWriter claims the writer payload for this pass (plan 7.7:
	// blue/green confirmed outranks failover). While true, the failover
	// scenario treats writer movement as switchover shake, not a failover.
	OwnsWriter bool
	Target     RoleTarget
	Phase      string
	// Window record to persist: Source is the coordinate we came from and
	// return to, PhysicalTarget the green writer's DBI, Committed the
	// coordinate on the wire. All empty = no window.
	Source         string
	PhysicalTarget string
	Committed      string
}

// DecideBlueGreen evaluates the blue/green scenario for one pass.
//
// The durable window record in status is the baseline; fresh RDS facts
// (present only on Success passes) advance it. In between — Skipped,
// Busy, failed passes, operator restarts — the window holds exactly as
// published, because per-pass re-derivation needs no memory.
func DecideBlueGreen(s observe.Snapshot, evidence EvidenceVerdict) BlueGreenVerdict {
	prior := s.Resource.Status.BlueGreen
	fresh := s.RDS.Outcome == observe.RDSOutcomeSuccess
	view := s.RDS.BlueGreen

	windowOpen := prior.Source != ""

	// --- Entry ---------------------------------------------------------
	if !windowOpen {
		if !fresh || !view.Exists {
			return BlueGreenVerdict{}
		}
		if view.Status != blueGreenInProgress {
			// A deployment at rest is worth surfacing, not acting on.
			return BlueGreenVerdict{Phase: "Prepared"}
		}
		// IN_PROGRESS is a strong truth: it confirms alone (entry OR).
		// The window anchors on the currently published writer — with
		// nothing published yet there is nothing to protect or return to,
		// so the degenerate bootstrap case stays out on purpose.
		source := publishedWriterHost(s)
		if source == "" {
			return BlueGreenVerdict{}
		}
		verdict := BlueGreenVerdict{
			OwnsWriter: true,
			Phase:      "Confirmed",
			Source:     source,
		}
		return switchToGreen(s, verdict, view)
	}

	// --- Window open: the writer is ours until this pass says otherwise.
	verdict := BlueGreenVerdict{
		OwnsWriter:     true,
		Phase:          "Holding",
		Source:         prior.Source,
		PhysicalTarget: prior.PhysicalTarget,
		Committed:      prior.CommittedCoordinate,
	}

	// FAILED: the window owns the failure to the end (plan 7.6, new
	// design — ownership never returns to failover).
	if fresh && view.Exists && view.Status == blueGreenFailed {
		return failedWindow(s, verdict)
	}

	// Completion: every available switch-state source must agree (AND).
	// Today RDS metadata is the one available source; the SQL source-0
	// probe joins this conjunction when it lands. A Success pass where the
	// deployment vanished after we committed counts as completion too —
	// AWS removes the deployment after a finished switchover, and the
	// original name already points at the new writer.
	if fresh && ((view.Exists && view.Status == blueGreenCompleted) || (!view.Exists && verdict.Committed != "")) {
		return returnToSource(s, verdict)
	}
	// A vanished deployment before any commit means nothing ever moved:
	// close the window without touching the wire.
	if fresh && !view.Exists && verdict.Committed == "" {
		return BlueGreenVerdict{Phase: "Completed"}
	}

	// Not committed yet: the entering pass could not resolve the green
	// coordinate. Keep trying on fresh passes; hold quietly on the rest.
	if verdict.Committed == "" {
		if fresh && view.Exists {
			return switchToGreen(s, verdict, view)
		}
		verdict.Phase = "Confirmed"
		return verdict
	}

	// Committed: the coordinate is sacred while the switch runs. Any
	// discovery/monitor shake during IN_PROGRESS is a wobble by rule
	// (plan 7.6) — the committed coordinate stays. The pass right after
	// the switch republishes the same host as a plain reload ON PURPOSE:
	// it normalizes the wire so a pod restarting later re-applies a
	// reload, never a replayed kill sequence.
	if publishedWriterHost(s) == verdict.Committed {
		verdict.Target = reloadWriterTarget(s, verdict.Committed)
	}
	return verdict
}

// switchToGreen resolves the green writer coordinate and publishes the
// one switch. Until the coordinate resolves, the window stays Confirmed —
// open (suppressing failover) but not moving.
func switchToGreen(s observe.Snapshot, verdict BlueGreenVerdict, view observe.BlueGreenObservation) BlueGreenVerdict {
	green, ok := view.GreenInstances[view.GreenWriter]
	if view.GreenWriter == "" || !ok || green.Endpoint == "" {
		verdict.Phase = "Confirmed"
		return verdict
	}
	// Direct IP arrives with the monitor's green probe (next slice); the
	// green DNS endpoint is the coordinate until then (plan 7.6: IP
	// first, DNS as the fallback).
	verdict.Target = switchWriterTarget(s, green.Endpoint)
	verdict.Phase = "Switching"
	verdict.PhysicalTarget = green.DBI
	verdict.Committed = green.Endpoint
	return verdict
}

// returnToSource is the name cleanup after a completed switchover: the
// original endpoint name now points at the same physical writer the green
// coordinate reached, so the return is a reload — no drain, no kill, no
// client interruption. The window closes with it.
func returnToSource(s observe.Snapshot, verdict BlueGreenVerdict) BlueGreenVerdict {
	if verdict.Committed == "" {
		// Completed without us ever moving: nothing to clean up.
		return BlueGreenVerdict{Phase: "Completed"}
	}
	return BlueGreenVerdict{
		OwnsWriter: true,
		Phase:      "Completed",
		Target:     reloadWriterTarget(s, verdict.Source),
	}
}

// failedWindow implements plan 7.6's FAILED rules:
//   - before any commit: stop — nothing moved, close the window;
//   - after the commit: wait until the source observes healthy, then go
//     back to it physically (pause-kill-reload-resume, unlike the
//     completed-path name cleanup) and finish;
//   - the return itself closes the window, so a FAILED echo afterwards
//     never reaches this code — the window is already gone.
func failedWindow(s observe.Snapshot, verdict BlueGreenVerdict) BlueGreenVerdict {
	if verdict.Committed == "" {
		return BlueGreenVerdict{Phase: "Completed"}
	}
	if !sourceHealthy(s, verdict.Source) {
		verdict.Phase = "Waiting"
		return verdict
	}
	return BlueGreenVerdict{
		OwnsWriter: true,
		Phase:      "Completed",
		Target:     switchWriterTarget(s, verdict.Source),
	}
}

// sourceHealthy is the direct check: the source answers and takes writes.
func sourceHealthy(s observe.Snapshot, sourceHost string) bool {
	if !s.Monitor.Ran {
		return false
	}
	check, ok := s.Monitor.Hosts[instanceNameOf(sourceHost)]
	return ok && check.Reachable && !check.ReadOnly && !check.InRecovery
}
