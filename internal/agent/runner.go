// Sidecar generation, acknowledgement, and stats loop.
package agent

import (
	"context"
	"fmt"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Runner is the sidecar loop: it applies each desired generation exactly
// once and posts the resulting ack. It never judges topology — the
// operator decides, the agent executes and reports.
//
// The applied generation seeds from the init container's marker so a fresh
// Pod does not re-apply the generation its init already wrote (no redundant
// startup RELOAD). A generation older-or-equal to the applied one is
// skipped; when several land during a hold, only the latest is applied
// (generation-chain absorption). A resume generation releases a hold; a
// Pod that restarted mid-hold booted unpaused, so applying resume is a
// harmless no-op that still advances the applied generation and acks.
type Runner struct {
	Applier Applier
	// ReadDesired returns the current desired payload, or ok=false when the
	// ConfigMap is absent. A read error holds the pass (returned to caller).
	ReadDesired func(ctx context.Context) (contract.Desired, bool, error)
	// PostAck publishes the ack on the Pod annotation.
	PostAck func(ctx context.Context, ack contract.Ack) error
	// LogError, when set, reports a non-fatal operational error — currently an
	// ack PATCH failure that is being retried — so a flaky ack write is at
	// least observable instead of silently stashed. Called
	// once per fresh failure (log-on-change), not on every retry. Optional.
	LogError func(error)

	applied int64
	// ackedGen is the highest applied generation whose ack was actually
	// delivered. It lags `applied` when a PostAck fails or when a seeded
	// generation has not been acked yet.
	ackedGen int64
	// pendingAck holds an ack whose delivery failed; the next Step retries it
	// FIRST and never re-runs Apply, so a generation's disruptive admin work
	// (PAUSE/KILL/RELOAD) executes exactly once even when the ack PATCH is
	// flaky.
	pendingAck *contract.Ack
	// lastAck is the most recent ack this Runner produced. ReportStats
	// re-posts it augmented with a fresh SHOW DATABASES sample, so the load
	// telemetry rides the real applied state (ready/holding/error) instead of
	// a synthesized one.
	lastAck contract.Ack
}

// SeedApplied sets the applied generation from the init container's marker
// so the sidecar skips re-applying what init already wrote.
func (r *Runner) SeedApplied(generation int64) { r.applied = generation }

// Applied is the highest generation the Runner has applied.
func (r *Runner) Applied() int64 { return r.applied }

// Step runs one watch iteration: read the desired payload, apply it if it
// advances the applied generation, post the ack, and record the applied
// generation on success. A no-op pass (nothing published, or already
// applied) returns nil without touching PgBouncer.
func (r *Runner) Step(ctx context.Context) error {
	// Deliver a pending ack before any new work: a failed ack PATCH is retried
	// on its own and never by re-applying the generation, so the disruptive
	// admin work runs exactly once.
	if r.pendingAck != nil {
		if err := r.PostAck(ctx, *r.pendingAck); err != nil {
			return err
		}
		if s := r.pendingAck.State; s == contract.AckStateReady || s == contract.AckStateHolding {
			r.ackedGen = r.pendingAck.AppliedGeneration
		}
		r.pendingAck = nil
	}

	desired, ok, err := r.ReadDesired(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	if desired.ContractVersion == 0 {
		desired.ContractVersion = contract.Version
	}

	if desired.DesiredGeneration <= r.applied {
		// Already applied — including the generation the init container
		// rendered and seeded from the marker. Post one ready ack so the
		// operator sees the Pod converged without waiting for the stats tick
		//; no admin reload runs, the config is on disk.
		if r.ackedGen < r.applied {
			ack := contract.NewAck()
			ack.AppliedContractVersion = desired.ContractVersion
			ack.AppliedGeneration = r.applied
			ack.CurrentBackendHosts = desired.BackendHosts
			ack.State = contract.AckStateReady
			r.deliver(ctx, ack)
		}
		return nil
	}

	ack := r.Applier.Apply(ctx, desired)
	// A ready or holding apply commits the generation IMMEDIATELY — its
	// disruptive admin work has run and must not run again even if the ack
	// PATCH below fails. Holding is paused ON PURPOSE, awaiting a later resume
	// generation. Only an error leaves the generation unapplied for the
	// operator's T2 reclaim.
	if ack.State == contract.AckStateReady || ack.State == contract.AckStateHolding {
		r.applied = desired.DesiredGeneration
	}
	r.deliver(ctx, ack)
	return nil
}

// deliver posts an ack, stashing it for retry if the PATCH fails so the caller
// never re-runs Apply just to redeliver.
func (r *Runner) deliver(ctx context.Context, ack contract.Ack) {
	r.lastAck = ack
	if err := r.PostAck(ctx, ack); err != nil {
		// Log on change: a fresh failure (nothing pending yet), not every retry.
		if r.pendingAck == nil && r.LogError != nil {
			r.LogError(fmt.Errorf("ack post failed (generation %d, will retry): %w", ack.AppliedGeneration, err))
		}
		stash := ack
		r.pendingAck = &stash
		return
	}
	if ack.State == contract.AckStateReady || ack.State == contract.AckStateHolding {
		r.ackedGen = ack.AppliedGeneration
	}
}

// ReportStats re-posts the last ack augmented with a fresh SHOW DATABASES
// per-host connection-load sample, so the operator sees live load between
// generation changes. A sampling error skips the tick, leaving the last ack
// (and its stats) intact — telemetry never overwrites a good ack with noise.
// cmd/agent drives this on its own cadence, separate from the
// desired watch.
func (r *Runner) ReportStats(ctx context.Context) error {
	stats, err := r.Applier.Stats(ctx)
	if err != nil {
		return err
	}
	ack := r.lastAck
	if ack.State == "" {
		// No generation applied yet (a fresh pod idling before the first
		// desired lands): report a minimal ready ack carrying the seeded
		// applied generation plus the load sample.
		ack = contract.NewAck()
		ack.AppliedContractVersion = contract.MaxSupportedVersion
		ack.AppliedGeneration = r.applied
		ack.State = contract.AckStateReady
	}
	ack.HostConnections = stats
	return r.PostAck(ctx, ack)
}
