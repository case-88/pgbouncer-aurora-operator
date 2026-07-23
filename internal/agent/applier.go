// Desired payload execution through the PgBouncer admin console.
package agent

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Pause-phase constants.
const (
	// defaultPausePhaseTimeout is T1: the whole pause phase (drain + kill
	// sweep) must finish inside it, or a bare KILL forces completion.
	defaultPausePhaseTimeout = 15 * time.Second
	// sweepInterval paces the KILL_CLIENT rounds while PAUSE drains.
	sweepInterval = 100 * time.Millisecond
	// defaultApplyTimeout bounds one WHOLE apply attempt when the payload
	// leaves TimeoutSeconds unset.
	defaultApplyTimeout = 60 * time.Second
)

// Applier executes one desired payload. WriteConfig persists the rendered
// ini where PgBouncer reads it; Sleep and Now are injected so the drain
// wait and the T1 deadline are testable. All wired by cmd/agent.
type Applier struct {
	Console     Console
	WriteConfig func(ini string) (changed bool, err error)
	Sleep       func(d time.Duration)
	Now         func() time.Time
	Log         logr.Logger
	// Secrets re-renders the userlist from the mounted Secrets on every apply,
	// so a RELOAD picks up userlist/credential rotations, and supplies the
	// manager accounts for the ini's admin_users. nil skips the refresh (the
	// ini then renders with empty accounts) — used by tests.
	Secrets SecretReader
	// UserlistPath is the operator-owned auth_file path. It remains injectable
	// for standalone tests but is never read from the Desired payload.
	UserlistPath string
}

// pausePhaseAttempts is the idempotent retry budget for RELOAD/RESUME
// inside a pause phase: a paused pooler with a
// failed release is the worst state, so these commands get three tries
// before the generation is left unapplied for the pod reclaim to catch.
const pausePhaseAttempts = 3

// Apply runs one desired payload to completion and returns the ack to post.
// It performs these apply sequences:
//
//	reload:                   write config -> RELOAD (except a proven, unchanged one-shot normalization)
//	pause-kill-reload-resume: PAUSE -> drain -> KILL -> write -> RELOAD -> RESUME
//	pause-kill-reload-hold:   the same, WITHOUT the RESUME — waiting clients
//	                          keep their TCP while the green side opens
//	resume:                   RESUME only, config untouched
//
// The reload path never touches PAUSE/KILL/RESUME — client connections
// stay untouched by contract. Any failure after a successful PAUSE gets a
// best-effort RESUME so PgBouncer is never left paused by accident, and
// the ack reports the error instead of the new generation. Being paused
// ON PURPOSE is the holding ack — the durable trace that a resume
// generation is owed.
func (a Applier) Apply(ctx context.Context, d contract.Desired) contract.Ack {
	log := a.Log.WithName("apply")
	if d.ContractVersion == 0 {
		// ParseDesired already normalizes wire payloads. Keep the direct Applier
		// boundary equally safe for init/tests and any future embedded caller.
		d.ContractVersion = contract.Version
	}
	if err := d.Validate(); err != nil {
		log.Error(err, "apply rejected",
			"generation", d.DesiredGeneration,
			"role", d.Role,
			"mode", d.ApplyMode,
			"backendHosts", d.BackendHosts,
		)
		ack := contract.NewAck()
		ack.State = contract.AckStateError
		ack.LastError = fmt.Sprintf("validate desired: %v", err)
		return ack
	}
	log.Info("apply started",
		"generation", d.DesiredGeneration,
		"role", d.Role,
		"mode", d.ApplyMode,
		"backendHosts", d.BackendHosts,
	)
	// One deadline bounds the WHOLE attempt: every
	// admin command below — the pause phase AND the RELOAD/RESUME after it —
	// runs under it, so a hung transport at any step ends in an error ack
	// within TimeoutSeconds, not a stuck agent. WriteConfig is a local file
	// write, not a network call, so it is intentionally outside this bound.
	attempt := time.Duration(d.TimeoutSeconds) * time.Second
	if attempt <= 0 {
		attempt = defaultApplyTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, attempt)
	defer cancel()

	fail := func(step string, err error) contract.Ack {
		log.Error(err, "apply failed",
			"generation", d.DesiredGeneration,
			"role", d.Role,
			"mode", d.ApplyMode,
			"backendHosts", d.BackendHosts,
			"step", step,
		)
		ack := contract.NewAck()
		ack.State = contract.AckStateError
		ack.LastError = fmt.Sprintf("%s: %v", step, err)
		return ack
	}

	state := contract.AckStateReady
	var ini string
	var configChanged, userlistChanged, reloaded bool
	if d.ApplyMode != contract.ApplyModeResume {
		// Refresh the userlist from the mounted Secrets (a RELOAD re-reads
		// auth_file, so rotations take effect) and get the manager accounts
		// for the ini's admin_users. Resume is deliberately release-only: it
		// must not depend on a Secret read or rewrite local config files.
		var accounts ManagerAccounts
		if a.Secrets != nil {
			path := a.UserlistPath
			if path == "" {
				path = contract.AuthFilePath
			}
			refreshed, changed, err := WriteUserlist(ctx, a.Secrets, path)
			if err != nil {
				return fail("userlist", err)
			}
			accounts = refreshed
			userlistChanged = changed
		}
		var err error
		ini, err = RenderINI(d, accounts)
		if err != nil {
			return fail("render config", err)
		}
	}

	switch d.ApplyMode {
	case contract.ApplyModeReload:
		var err error
		configChanged, err = a.WriteConfig(ini)
		if err != nil {
			return fail("write config", err)
		}
		if err := a.Console.Reload(ctx); err != nil {
			return fail("reload", err)
		}
		reloaded = true

	case contract.ApplyModeSwitch, contract.ApplyModeHold:
		if err := a.pausePhase(ctx, d); err != nil {
			return fail("pause phase", err)
		}
		var err error
		configChanged, err = a.WriteConfig(ini)
		if err != nil {
			a.bestEffortResume(ctx)
			return fail("write config", err)
		}
		if err := withRetry(ctx, a.Console.Reload); err != nil {
			a.bestEffortResume(ctx)
			return fail("reload", err)
		}
		reloaded = true
		if d.ApplyMode == contract.ApplyModeHold {
			// No RESUME on purpose: the operator releases the hold with a
			// later resume generation once green opens for writes.
			state = contract.AckStateHolding
			break
		}
		if err := withRetry(ctx, a.Console.Resume); err != nil {
			return fail("resume", err)
		}

	case contract.ApplyModeResume:
		// Config untouched: this generation only releases the hold. A pod
		// that restarted mid-hold boots unpaused, so its watch loop acks
		// resume generations without calling in here.
		if err := withRetry(ctx, a.Console.Resume); err != nil {
			return fail("resume", err)
		}

	default:
		return fail("apply mode", fmt.Errorf("unknown apply mode %q", d.ApplyMode))
	}

	ack := contract.NewAck()
	ack.AppliedContractVersion = d.ContractVersion
	ack.AppliedGeneration = d.DesiredGeneration
	ack.CurrentBackendHosts = d.BackendHosts
	ack.State = state
	log.Info("apply completed",
		"generation", d.DesiredGeneration,
		"role", d.Role,
		"mode", d.ApplyMode,
		"backendHosts", d.BackendHosts,
		"state", state,
		"configChanged", configChanged,
		"userlistChanged", userlistChanged,
		"reloaded", reloaded,
	)
	return ack
}

func withRetry(ctx context.Context, command func(context.Context) error) error {
	var err error
	for attempt := 0; attempt < pausePhaseAttempts; attempt++ {
		if err = command(ctx); err == nil {
			return nil
		}
	}
	return err
}

// pausePhase runs PAUSE to completion.
// PAUSE blocks until every server connection is released, so it runs in
// its own goroutine while this side sweeps the work that blocks it:
//
//   - the drain grace (clamped to T1) lets in-flight transactions finish
//     on their own — a clean drain kills nothing;
//   - then the sweep repeatedly KILL_CLIENTs the remaining ACTIVE clients
//     only. Waiting clients keep their TCP: preserving them through the
//     pause is the whole point. On poolers without KILL_CLIENT (<1.24)
//     the sweep is skipped and the natural drain runs out the clock;
//   - on poolers older than 1.24 only, the T1 deadline uses bare KILL
//     (admin excluded) because KILL_CLIENT is unavailable. Newer poolers
//     never sacrifice waiting clients with bare KILL;
//   - and TimeoutSeconds is a HARD bound: if PAUSE still cannot return
//     (including a hung admin transport), the phase gives up with an
//     error rather than looping forever. The error ack
//     leaves the generation unapplied for the operator's T2 Pod reclaim.
func (a Applier) pausePhase(ctx context.Context, d contract.Desired) error {
	t1 := time.Duration(d.PausePhaseTimeoutMillis) * time.Millisecond
	if t1 <= 0 {
		t1 = defaultPausePhaseTimeout
	}
	hard := time.Duration(d.TimeoutSeconds) * time.Second
	if hard <= t1 {
		hard = t1 + defaultPausePhaseTimeout
	}
	// A real hard deadline bounds every admin command: a hung transport is
	// cancelled by this context rather than blocking the loop forever. The
	// virtual clock still paces the T1 KILL
	// escalation so tests stay fast.
	phaseCtx, cancel := context.WithTimeout(ctx, hard)
	defer cancel()

	pauseDone := make(chan error, 1)
	go func() { pauseDone <- a.Console.Pause(phaseCtx) }()

	deadline := a.Now().Add(t1)
	hardDeadline := a.Now().Add(hard)

	// The drain grace is a floor on when the ACTIVE-client sweep may START, not
	// a delay the phase must always serve. PAUSE runs in its own goroutine; if
	// it returns on its own during the grace — a clean pause with no stuck work
	// — the loop exits immediately below rather than waiting out the full drain.
	drainUntil := a.Now().Add(time.Duration(d.DrainMillis) * time.Millisecond)
	if drainUntil.After(deadline) {
		drainUntil = deadline
	}

	canKillClient := a.Console.SupportsKillClient()
	legacyKillSent := false
	for {
		select {
		case err := <-pauseDone:
			return err
		case <-phaseCtx.Done():
			return fmt.Errorf("pause did not complete within %s: %w", hard, phaseCtx.Err())
		default:
		}
		if canKillClient && !a.Now().Before(drainUntil) {
			// Errors keep the sweep going: a client may already be gone,
			// and the next round retries anything genuinely stuck.
			if ids, err := a.Console.ActiveClients(phaseCtx); err == nil {
				for _, id := range ids {
					_ = a.Console.KillClient(phaseCtx, id)
				}
			}
		}
		if !canKillClient && !legacyKillSent && !a.Now().Before(deadline) {
			_ = a.Console.Kill(phaseCtx)
			legacyKillSent = true
		}
		if !a.Now().Before(hardDeadline) {
			return fmt.Errorf("pause did not complete within %s", hard)
		}
		a.Sleep(sweepInterval)
	}
}

// bestEffortResume unfreezes PgBouncer after a mid-switch failure. Resume
// draws a FREE pool connection, so it never queues behind a PAUSE still
// holding another one. The error path already reports the real failure; a
// resume failure here adds nothing.
func (a Applier) bestEffortResume(ctx context.Context) {
	_ = a.Console.Resume(ctx)
}

// Stats samples SHOW DATABASES and rolls it up to per-host connection load.
// It is best-effort telemetry: the caller skips the tick on error and keeps
// the previously published ack, so a flaky admin query never overwrites a
// good ack with noise.
func (a Applier) Stats(ctx context.Context) ([]contract.HostConnStat, error) {
	databases, err := a.Console.Databases(ctx)
	if err != nil {
		return nil, err
	}
	return hostConnStats(databases), nil
}

// hostConnStats rolls SHOW DATABASES rows up to one entry per backend host,
// summing the server- and client-side connection counts across that host's
// [databases] entries. Rows without a backend host (the admin/virtual
// entries) are skipped, and the result is ordered by host then port so the
// ack payload is stable.
func hostConnStats(databases []Database) []contract.HostConnStat {
	type key struct {
		host string
		port int
	}
	order := make([]key, 0, len(databases))
	byHost := make(map[key]*contract.HostConnStat, len(databases))
	for _, db := range databases {
		if db.Host == "" {
			continue
		}
		k := key{host: db.Host, port: db.Port}
		stat, ok := byHost[k]
		if !ok {
			stat = &contract.HostConnStat{Host: db.Host, Port: db.Port}
			byHost[k] = stat
			order = append(order, k)
		}
		stat.CurrentConnections += db.CurrentConnections
		stat.CurrentClientConnections += db.CurrentClientConnections
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].host != order[j].host {
			return order[i].host < order[j].host
		}
		return order[i].port < order[j].port
	})
	stats := make([]contract.HostConnStat, 0, len(order))
	for _, k := range order {
		stats = append(stats, *byHost[k])
	}
	return stats
}
