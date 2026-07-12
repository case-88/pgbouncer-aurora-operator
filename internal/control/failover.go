// The failover scenario, readable top to bottom: writer-change signal,
// the change streak, new writer selection, apply mode, and completion.
//
// The old writer's re-entry as a reader needs NO code here on purpose:
// once the old writer recovers, discovery observes it as a reader and
// the reader machine admits it through its normal confirmed-join path.
// Per-pass re-derivation makes the handoff free.
package control

import (
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// defaultWriterChangeThreshold is how many consecutive passes must agree
// on a NEW writer before the switch fires (spec.topologyPolicy overrides).
// Discovery shakes during failovers and blue/green switches — one pass is
// an observation, two are a topology.
const defaultWriterChangeThreshold = 2

// WriterVerdict is the failover scenario's complete outcome.
type WriterVerdict struct {
	Target RoleTarget
	// ChangeStreak is the advanced consecutive-change counter to persist.
	ChangeStreak int32
	Phase        string
	OldWriter    string
	NewWriter    string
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
	verdict := WriterVerdict{Phase: "Stable", ChangeStreak: prior}

	// An open blue/green window owns the writer (plan 7.7): discovery
	// writer movement during a switchover is switchover shake, not a
	// failover. The streak freezes — those passes are not evidence of a
	// writer change, and they must not spend it either.
	if blueGreen.OwnsWriter {
		verdict.Phase = "Held"
		return verdict
	}

	if !proceedable(evidence) {
		if prior > 0 {
			// Mid-change and suddenly unreadable: hold everything as-is.
			verdict.Phase = "Held"
		}
		return verdict
	}

	newName := evidence.Writer
	newHost, ok := endpointOf(s, newName)
	if !ok {
		verdict.Phase = "Held"
		return verdict
	}

	// Bootstrap: nothing published yet — the first payload is a plain
	// reload; there is no old backend to drain or kill.
	if !s.Published.Writer.Exists {
		verdict.Target = reloadWriterTarget(s, newHost)
		verdict.Phase = "Publishing"
		verdict.NewWriter = newName
		verdict.ChangeStreak = 0
		return verdict
	}

	currentHost := publishedWriterHost(s)
	currentName := instanceNameOf(currentHost)

	// Same writer: steady state. The streak resets by assignment; the
	// reload payload goes out and apply's dedup drops it unless the
	// settings actually changed. Note the pass right after a switch lands
	// here and republishes ON PURPOSE: the reload payload differs from
	// the switch payload (mode, drain timings), which normalizes the wire
	// back to reload — a pod that restarts later must re-apply a plain
	// reload, never replay a pause-kill sequence.
	if currentName == newName {
		verdict.Target = reloadWriterTarget(s, currentHost)
		verdict.ChangeStreak = 0
		verdict.Phase = writerConvergencePhase(s)
		return verdict
	}

	// Writer change: count consecutive agreeing passes before moving —
	// the streak lives in status so a restart mid-count keeps counting.
	verdict.OldWriter = currentName
	verdict.NewWriter = newName
	verdict.ChangeStreak = prior + 1
	threshold := thresholdOr(s.Resource.Spec.TopologyPolicy.WriterChangeThreshold, defaultWriterChangeThreshold)
	if verdict.ChangeStreak < threshold {
		// Not yet: publish nothing, keep the last known good on the
		// wire. Detected on the first pass, Verifying while counting.
		if verdict.ChangeStreak == 1 {
			verdict.Phase = "Detected"
		} else {
			verdict.Phase = "Verifying"
		}
		return verdict
	}

	// The switch: one payload, pause-kill-reload-resume, unconditional
	// kill after the drain. The streak resets — the next pass sees the
	// new writer as the published baseline.
	verdict.Target = switchWriterTarget(s, newHost)
	verdict.Phase = "Switching"
	verdict.ChangeStreak = 0
	return verdict
}

// writerConvergencePhase is display only: Waiting while some writer pod
// still runs an older generation, Stable once everything acked.
func writerConvergencePhase(s observe.Snapshot) string {
	if !s.Published.Writer.Exists {
		return "Stable"
	}
	generation := s.Published.Writer.Desired.DesiredGeneration
	for _, pod := range s.Workloads.Writer.Pods {
		if pod.Deleting {
			continue
		}
		if !pod.HasAck || pod.Ack.AppliedGeneration != generation {
			return "Waiting"
		}
	}
	return "Stable"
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
	drain := s.Resource.Spec.Agent.Drain.Duration
	if drain <= 0 {
		drain = 1500 * time.Millisecond
	}
	pause := s.Resource.Spec.Agent.PausePhaseTimeout.Duration
	if pause <= 0 {
		pause = 15 * time.Second
	}
	target := reloadWriterTarget(s, host)
	target.Desired.ApplyMode = contract.ApplyModeSwitch
	target.Desired.DrainMillis = int(drain.Milliseconds())
	target.Desired.PausePhaseTimeoutMillis = int(pause.Milliseconds())
	target.Desired.TimeoutSeconds = 30
	return target
}
