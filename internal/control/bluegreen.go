// The blue/green scenario, readable top to bottom: entry, the jump to the
// green physical target, the hold against flapping observations, the
// name-cleanup return to the source, and the FAILED path. Every blue/green
// feature — judgment, state transitions, execution order, apply mode,
// coordinate choice, exit — lives in this file (plan 7.6). Coordinates
// compare by physical identity (DBI), never by raw host strings.
//
// Entry is OR: either switch-state source — the SQL source-0 function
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
	"time"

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
	// Tick is the pace this scenario asks for (zero = no opinion).
	Tick time.Duration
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

	// The switch-state sources. Source 0 rides the discovery connection
	// (free every pass); the RDS view only exists on a granted Success
	// pass; source 2 is the monitor seeing a green writer open for writes
	// (measured +11.2s — the switch is undeniably underway). Any one of
	// them is a strong truth for entry (entry OR, three sources).
	source0 := s.Discovery.Switchover.Status
	source2Open := greenWriteOpen(s)
	// claimed = a switch-STATE source says IN_PROGRESS. Source 2 joins the
	// ENTRY OR only: a green writer stays writable forever after the
	// switchover (it IS the new writer), so it must never block the
	// return — the return OR is over source 0 and RDS alone (plan 7.6).
	claimed := (fresh && view.Exists && view.Status == blueGreenInProgress) ||
		source0 == blueGreenInProgress
	entry := claimed || source2Open
	sawFailed := (fresh && view.Exists && view.Status == blueGreenFailed) ||
		source0 == blueGreenFailed

	windowOpen := prior.Source != ""

	// --- Entry ---------------------------------------------------------
	if !windowOpen {
		switch {
		case entry:
			// Entry OR: either source confirms alone. The window anchors
			// on the currently published writer — with nothing published
			// yet there is nothing to protect or return to, so the
			// degenerate bootstrap case stays out on purpose.
			source := publishedWriterHost(s)
			if source == "" {
				return BlueGreenVerdict{}
			}
			verdict := BlueGreenVerdict{
				OwnsWriter: true,
				Phase:      "Confirmed",
				Source:     source,
				Tick:       tickWindow,
			}
			return switchToGreen(s, verdict, view)
		case fresh && view.Exists:
			// A deployment at rest is worth surfacing, not acting on —
			// but it is the prepared mode: watch faster.
			return BlueGreenVerdict{Phase: "Prepared", Tick: tickCounting}
		default:
			return BlueGreenVerdict{}
		}
	}

	// --- Window open: the writer is ours until this pass says otherwise.
	verdict := BlueGreenVerdict{
		OwnsWriter:     true,
		Phase:          "Holding",
		Source:         prior.Source,
		PhysicalTarget: prior.PhysicalTarget,
		Committed:      prior.CommittedCoordinate,
		Tick:           tickWindow,
	}

	// FAILED from either source: the window owns the failure to the end
	// (plan 7.6, new design — ownership never returns to failover).
	if sawFailed {
		return failedWindow(s, verdict)
	}

	// Return is blocked by OR: while EITHER source still claims the
	// switch runs, nothing goes back (plan 7.6 — the 2026-07-11 live
	// incident was exactly a too-early return). Only past that gate does
	// the AND side run: the RDS view confirming completion — or, after a
	// commit, the deployment having vanished (once the deployment is
	// deleted, and the original name already points at the new writer).
	// Source 0 stays queryable and reports COMPLETED until the deployment
	// is deleted (operator-verified across many live switchovers); its
	// absence simply abstains.
	if !claimed {
		if fresh && ((view.Exists && view.Status == blueGreenCompleted) || (!view.Exists && verdict.Committed != "")) {
			return returnToSource(s, verdict)
		}
		// A vanished deployment before any commit means nothing ever
		// moved: close the window without touching the wire.
		if fresh && !view.Exists && verdict.Committed == "" {
			return BlueGreenVerdict{Phase: "Completed"}
		}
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
	// The coordinate is the direct IP first — the one address the
	// switchover window never kills (measured) — but ONLY when the
	// two-step monitor verified a direct dial to it. Otherwise the green
	// DNS name carries the jump (plan 7.6 coordinate rules).
	coordinate := green.Endpoint
	if check, ok := s.Monitor.Hosts[view.GreenWriter]; ok && check.AddressVerified && check.Address != "" {
		coordinate = check.Address
	}
	verdict.Target = switchWriterTarget(s, coordinate)
	verdict.Phase = "Switching"
	verdict.PhysicalTarget = green.DBI
	verdict.Committed = coordinate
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

// greenClonePattern names the auto-generated green clones. It doubles as
// the source-2 detector's green test and (in the reader machine) the
// transient-name shield — it needs no RDS view, so it covers the RDS-down
// case too (the AWS wrapper uses the same rule).
var greenClonePattern = regexp.MustCompile(`^(.+)-green-[a-z0-9]{6}$`)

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
