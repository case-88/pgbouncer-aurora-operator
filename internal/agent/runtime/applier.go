// Package runtime holds the agent's apply state machine. It converges
// PgBouncer onto the operator's desired config without making topology
// decisions of its own: the operator says what and how (apply mode, kill
// policy, drain grace), the agent executes exactly that and reports back.
package runtime

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent/admin"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// AdminAPI is the slice of the admin client the applier drives. It is an
// interface so the state machine can be tested against a scripted fake.
type AdminAPI interface {
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
	// ForceResume releases a PAUSE via the non-blocked admin session, for the
	// emergency release when a PAUSE is still holding the control session.
	ForceResume(ctx context.Context) error
	Reload(ctx context.Context) error
	ShowClients(ctx context.Context) ([]admin.ShowClient, error)
	KillClient(ctx context.Context, id int64) error
	// Kill drops every non-admin connection at once; the agent's own admin
	// sessions are excluded by PgBouncer. It is the T1 force lever.
	Kill(ctx context.Context) error
	// SupportsKillClient is false on poolers older than 1.24, where the agent
	// cannot selectively kill clients and can only wait then force with Kill.
	SupportsKillClient(ctx context.Context) bool
	// ShowDatabases backs the periodic connection-load status report.
	ShowDatabases(ctx context.Context) ([]admin.Database, error)
}

// maxAdminRetries is how many times an idempotent admin command (RELOAD,
// RESUME) is retried before the generation is left unapplied for the operator's
// T2 ladder to reclaim the Pod. RELOAD and RESUME are safe to repeat.
const maxAdminRetries = 3

// Ack step and state tokens shared with the operator through the ack contract.
const (
	PhaseApply = contract.AgentPhase("apply")
	PhaseIdle  = contract.AgentPhase("idle")

	StepPause       = contract.AgentStep("pause")
	StepDrain       = contract.AgentStep("drain")
	StepKillSweep   = contract.AgentStep("kill-sweep")
	StepWriteConfig = contract.AgentStep("write-config")
	StepReload      = contract.AgentStep("reload")
	StepResume      = contract.AgentStep("resume")

	BackendStateApplying = contract.BackendState("applying")
	BackendStateReloaded = contract.BackendState("reloaded")
)

// Applier runs desired generations to completion, one at a time, absorbing
// newer generations that arrive while PgBouncer is paused.
type Applier struct {
	Admin       AdminAPI
	WriteConfig func(ini string) error
	Report      func(contract.AgentAck)
	Log         logr.Logger

	// InitialGeneration is the desired generation the init container already
	// materialized into pgbouncer.ini before PgBouncer booted. Seeding the
	// applied generation with it makes the first desired snapshot a cheap
	// generation no-op (desired <= applied) instead of a redundant startup
	// RELOAD — no config diff, so a long ini costs nothing. A generation is a
	// content version (the operator bumps it only when the payload changes), so
	// desired == this means identical config. Zero when unknown (no init or an
	// unreadable marker), which applies the first generation as before.
	InitialGeneration int64

	// KillSweepInterval is agent-local tuning, deliberately outside the
	// desired contract: it shapes how the sweep runs, not what it means.
	KillSweepInterval time.Duration

	// StatsInterval is how often the idle agent runs SHOW DATABASES to report
	// per-host connection load. Zero uses DefaultStatsInterval.
	StatsInterval time.Duration

	// heldPausedAt is set while a hold-mode generation keeps the pooler
	// paused, so idle acks keep reporting pausedAt and the operator's
	// stuck-pause watch stays armed until the resume generation lands.
	// Only the Run goroutine touches it.
	heldPausedAt *time.Time

	now func() time.Time
}

func (a *Applier) clock() time.Time {
	if a.now != nil {
		return a.now()
	}
	return time.Now()
}

func (a *Applier) sweepInterval() time.Duration {
	if a.KillSweepInterval > 0 {
		return a.KillSweepInterval
	}
	return 500 * time.Millisecond
}

// DefaultStatsInterval is how often the idle agent samples SHOW DATABASES.
const DefaultStatsInterval = 15 * time.Second

func (a *Applier) statsInterval() time.Duration {
	if a.StatsInterval > 0 {
		return a.StatsInterval
	}
	return DefaultStatsInterval
}

// Run consumes desired snapshots until ctx ends. Generations at or below the
// applied one are acknowledged and skipped, which makes duplicate watch
// events and operator retries naturally idempotent.
func (a *Applier) Run(ctx context.Context, desired <-chan contract.DesiredConfigMap) {
	applied := a.InitialGeneration
	var lastSuccess *time.Time
	if applied > 0 {
		// The init container already materialized this generation and PgBouncer
		// booted with it, so it counts as applied: the first matching desired is
		// skipped by the desired<=applied gate below (a cheap generation compare,
		// no ini diff) and no redundant startup RELOAD is issued.
		t := a.clock()
		lastSuccess = &t
		logging.Debug(a.Log, logging.Event{
			Summary: "startup reload skipped",
			Detail:  "init container already materialized this generation, so the boot config re-apply (RELOAD) is skipped",
			Attrs:   []any{"generation", applied},
		})
	}
	var lastErr string
	var lastSpec contract.DesiredConfig

	stats := time.NewTicker(a.statsInterval())
	defer stats.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-stats.C:
			// Idle-only by construction: apply() runs synchronously in the
			// desired case below, so a tick can only land between generations.
			// Skip until the first generation has been seen, so we never emit a
			// zero-value "generation 0" ack before any desired config arrives.
			if lastSpec.DesiredGeneration > 0 {
				a.reportStats(ctx, lastSpec, applied, lastSuccess, lastErr)
			}
		case next, ok := <-desired:
			if !ok {
				return
			}
			lastSpec = next.Desired
			if next.Desired.DesiredGeneration <= applied {
				idle := ackIdle(next.Desired, applied, lastSuccess, lastErr, a.clock())
				idle.PausedAt = a.heldPausedAt
				a.report(idle)
				continue
			}
			// apply returns the newest spec it acted on, which can be a later
			// generation absorbed inside the pause window; the idle ack must
			// reference that spec or applied could exceed desired.
			newApplied, latestSpec, err := a.apply(ctx, next, desired, applied)
			applied = newApplied
			lastSpec = latestSpec
			if err != nil {
				lastErr = err.Error()
				logging.Error(a.Log, logging.Event{
					Summary: "apply failed",
					Attrs:   []any{"generation", latestSpec.DesiredGeneration},
					Err:     err,
				})
			} else {
				lastErr = ""
				t := a.clock()
				lastSuccess = &t
			}
			idle := ackIdle(latestSpec, applied, lastSuccess, lastErr, a.clock())
			idle.PausedAt = a.heldPausedAt
			a.report(idle)
		}
	}
}

// apply executes one desired generation. For pause modes the sequence is:
// PAUSE (blocking, control session) -> immediate kill sweep on remaining
// clients (observe session, no grace wait) -> config write -> RELOAD -> RESUME.
// If PAUSE does not finish draining within T1 the agent stops waiting and
// forces completion with a bare KILL, because a lingering pause only queues
// new clients and accrues pooler overhead. Newer generations arriving mid-pause
// are absorbed before the single RESUME, so chained switches share one
// client-visible pause window.
//
// A pause-mode generation counts as applied only after RESUME succeeds:
// clients cannot reach the new backend while the pooler is still paused, so
// a reloaded-but-unresumed config is not a completed switch. Plain reload
// mode completes at RELOAD success since nothing was ever held.
func (a *Applier) apply(ctx context.Context, d contract.DesiredConfigMap, incoming <-chan contract.DesiredConfigMap, applied int64) (int64, contract.DesiredConfig, error) {
	spec := d.Desired
	deadline := a.clock().Add(time.Duration(spec.TimeoutSeconds) * time.Second)
	applyCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	logging.Info(a.Log, logging.Event{
		Summary: "apply started",
		Attrs: []any{
			"generation", spec.DesiredGeneration, "mode", string(spec.ApplyMode),
			"backendHost", spec.ExpectedBackendHost,
		},
	})

	if spec.ApplyMode == contract.ApplyModeReload {
		if err := a.writeAndReload(applyCtx, d, applied, nil); err != nil {
			return applied, spec, err
		}
		logging.Info(a.Log, logging.Event{
			Summary: "apply completed",
			Detail:  "reload mode: rewrote config and issued RELOAD only, no pause",
			Attrs: []any{
				"generation", spec.DesiredGeneration,
				"mode", string(spec.ApplyMode), "resumed", false, "killedClients", 0,
			},
		})
		return spec.DesiredGeneration, spec, nil
	}
	if spec.ApplyMode == contract.ApplyModeResume {
		// Resume releases a previous hold and nothing else: no config write,
		// no reload, so backend connections are never disturbed.
		a.reportStep(spec, applied, StepResume, a.heldPausedAt)
		if err := a.retryAdmin(applyCtx, "resume", func() error { return a.Admin.Resume(applyCtx) }); err != nil {
			// The pooler is still held; try once more on a detached context so a
			// deadline-expired in-band retry does not leave clients paused.
			a.resumeBestEffort(ctx)
			return applied, spec, err
		}
		a.heldPausedAt = nil
		logging.Info(a.Log, logging.Event{
			Summary: "hold released",
			Detail:  "resume generation released the previous hold via RESUME; no config rewrite or RELOAD",
			Attrs: []any{
				"generation", spec.DesiredGeneration,
				"mode", string(spec.ApplyMode), "resumed", true, "killedClients", 0,
			},
		})
		return spec.DesiredGeneration, spec, nil
	}

	pausedAt := a.clock()
	killedClients := 0
	a.reportStep(spec, applied, StepPause, &pausedAt)

	pauseDone := make(chan error, 1)
	go func() { pauseDone <- a.Admin.Pause(applyCtx) }()

	if (spec.ApplyMode == contract.ApplyModePauseKillReloadResume || spec.ApplyMode == contract.ApplyModePauseKillReloadHold) && spec.KillPolicy != contract.KillPolicyNone {
		var err error
		killedClients, err = a.pauseKillSweep(applyCtx, spec, applied, pauseDone, &pausedAt)
		if err != nil {
			a.resumeBestEffort(ctx)
			return applied, spec, err
		}
	} else if err := a.waitForPause(applyCtx, spec, applied, pauseDone, &pausedAt); err != nil {
		a.resumeBestEffort(ctx)
		return applied, spec, err
	}

	// Absorb any newer generation that landed while paused: rewrite and
	// reload with the latest config, resume only once, never re-kill. New
	// active clients cannot appear behind PAUSE, so the earlier sweep holds.
	latest := d
	for {
		if err := a.writeAndReload(applyCtx, latest, applied, &pausedAt); err != nil {
			a.resumeBestEffort(ctx)
			return applied, latest.Desired, err
		}
		next, absorbed := a.absorbNewer(incoming, latest)
		if !absorbed {
			break
		}
		latest = next
		if latest.Desired.ApplyMode == contract.ApplyModeResume {
			// A resume generation landing inside the window is the release
			// signal itself: nothing to rewrite, fall through to RESUME.
			break
		}
	}

	if latest.Desired.ApplyMode == contract.ApplyModePauseKillReloadHold {
		// Hold: the reload succeeded and the pooler deliberately stays
		// paused. The intent of a hold generation ends here — the operator
		// releases it with a follow-up resume generation once its gate
		// condition is observed.
		a.heldPausedAt = &pausedAt
		logging.Info(a.Log, logging.Event{
			Summary: "held paused",
			Detail:  "RELOAD finished but hold mode keeps the pooler paused until the operator's follow-up resume generation releases it",
			Attrs: []any{
				"generation", latest.Desired.DesiredGeneration,
				"mode", string(latest.Desired.ApplyMode), "resumed", false,
				"killedClients", killedClients, "pausedFor", a.clock().Sub(pausedAt).String(),
			},
		})
		return latest.Desired.DesiredGeneration, latest.Desired, nil
	}
	a.reportStep(latest.Desired, applied, StepResume, &pausedAt)
	if err := a.retryAdmin(applyCtx, "resume", func() error { return a.Admin.Resume(applyCtx) }); err != nil {
		// Consistent with the other failure paths: never return leaving the
		// pooler paused if a detached best-effort RESUME can still release it.
		a.resumeBestEffort(ctx)
		return applied, latest.Desired, err
	}
	a.heldPausedAt = nil
	logging.Info(a.Log, logging.Event{
		Summary: "apply completed",
		Detail:  "rewrote config, reloaded, and resumed the pooler to complete the switch; clients can now reach the new backend",
		Attrs: []any{
			"generation", latest.Desired.DesiredGeneration,
			"mode", string(latest.Desired.ApplyMode), "resumed", true,
			"killedClients", killedClients, "pausedFor", a.clock().Sub(pausedAt).String(),
		},
	})
	return latest.Desired.DesiredGeneration, latest.Desired, nil
}

// absorbNewer picks up a newer generation that arrived while the pooler is
// paused (latest wins, non-blocking).
func (a *Applier) absorbNewer(incoming <-chan contract.DesiredConfigMap, latest contract.DesiredConfigMap) (contract.DesiredConfigMap, bool) {
	select {
	case next, ok := <-incoming:
		if ok && next.Desired.DesiredGeneration > latest.Desired.DesiredGeneration {
			logging.Info(a.Log, logging.Event{
				Summary: "newer generation absorbed",
				Detail:  "a newer generation arrived while paused; absorbing it to rewrite and reload with the latest config before resuming",
				Attrs:   []any{"from", latest.Desired.DesiredGeneration, "to", next.Desired.DesiredGeneration},
			})
			return next, true
		}
	default:
	}
	return latest, false
}

// waitForPause blocks until the pooler finishes draining, re-reporting the
// pause step periodically so the operator's staleness watch sees a live agent
// during a long drain.
func (a *Applier) waitForPause(ctx context.Context, spec contract.DesiredConfig, applied int64, pauseDone <-chan error, pausedAt *time.Time) error {
	heartbeat := time.NewTicker(time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case err := <-pauseDone:
			if err != nil {
				return fmt.Errorf("pause: %w", err)
			}
			return nil
		case <-heartbeat.C:
			a.reportStep(spec, applied, StepPause, pausedAt)
		case <-ctx.Done():
			return fmt.Errorf("pause did not complete within %ds", spec.TimeoutSeconds)
		}
	}
}

// DefaultPausePhaseTimeout (T1) bounds the pause phase when the operator does
// not size one against the backend's query_wait_timeout.
const DefaultPausePhaseTimeout = 15 * time.Second

func pausePhaseTimeout(spec contract.DesiredConfig) time.Duration {
	if spec.PausePhaseTimeoutMillis > 0 {
		return time.Duration(spec.PausePhaseTimeoutMillis) * time.Millisecond
	}
	return DefaultPausePhaseTimeout
}

// pauseKillSweep runs the kill phase of a pause-kill switch. PAUSE is already
// in flight on the control session; here the agent immediately (no grace)
// starts killing the clients still holding servers and repeats until PAUSE
// completes. cl_waiting clients are spared while the graceful drain runs —
// keeping their TCP alive through RESUME is the whole point of pausing instead
// of restarting.
//
// The graceful drain is bounded by T1. When it elapses the agent stops waiting
// and forces PAUSE to finish with a bare KILL, which drops every non-admin
// connection at once (its own admin sessions are excluded by PgBouncer). This
// sacrifices the waiting clients, but the alternative — holding PAUSE open —
// only piles up queued connections and pooler overhead the longer it runs.
//
// On poolers older than 1.24 there is no KILL_CLIENT, so the per-client sweep
// is skipped: the agent waits out the natural drain until T1 and then forces
// with the same KILL. The admin exclusion means even that coarse KILL never
// cuts the agent's control plane, so no separate legacy path is needed.
func (a *Applier) pauseKillSweep(ctx context.Context, spec contract.DesiredConfig, applied int64, pauseDone <-chan error, pausedAt *time.Time) (int, error) {
	canKillClient := a.Admin.SupportsKillClient(ctx)
	deadline := pausedAt.Add(pausePhaseTimeout(spec))
	killedClients := 0

	// Natural-drain grace: give in-flight transactions a moment to finish
	// before killing. PAUSE completing here means a clean drain — nothing to
	// kill. The window is agent-timed (a context/timer deadline), not a
	// PostgreSQL-side timeout. drainMillis=0 skips straight to the sweep.
	//
	// The drain is clamped to the T1 deadline: a DrainMillis >= T1 must not
	// postpone the forced KILL past the pause-phase budget. T1 bounds the whole
	// phase (drain + kill), so the drain can consume at most that budget.
	if drain := time.Duration(spec.DrainMillis) * time.Millisecond; drain > 0 {
		if until := deadline.Sub(a.clock()); drain > until {
			drain = until
		}
		if drain > 0 {
			a.reportStep(spec, applied, StepDrain, pausedAt)
			select {
			case err := <-pauseDone:
				if err != nil {
					return killedClients, fmt.Errorf("pause: %w", err)
				}
				return killedClients, nil
			case <-time.After(drain):
			case <-ctx.Done():
				return killedClients, fmt.Errorf("pause did not complete within %ds", spec.TimeoutSeconds)
			}
		}
	}

	forced := false
	ticker := time.NewTicker(a.sweepInterval())
	defer ticker.Stop()
	for {
		// Reported every round: the sweep doubles as the liveness heartbeat
		// while PAUSE keeps the control session blocked.
		a.reportStep(spec, applied, StepKillSweep, pausedAt)
		if canKillClient {
			killed, err := a.killSweep(ctx, spec.KillPolicy)
			killedClients += killed
			if err != nil {
				logging.Error(a.Log, logging.Event{
					Summary: "kill sweep failed",
					Detail:  "a kill-sweep round failed; retrying next round while PAUSE keeps draining",
					Err:     err,
				})
			}
		}
		if !forced && !a.clock().Before(deadline) {
			logging.Info(a.Log, logging.Event{
				Summary: "pause phase forced",
				Detail:  "graceful drain exceeded the T1 budget; sacrificing waiting clients and forcing PAUSE to finish with a bare KILL",
				Attrs: []any{
					"generation", spec.DesiredGeneration,
					"t1", pausePhaseTimeout(spec).String(),
					"pausedFor", a.clock().Sub(*pausedAt).String(),
				},
			})
			if err := a.Admin.Kill(ctx); err != nil {
				logging.Error(a.Log, logging.Event{
					Summary: "force kill failed",
					Detail:  "the bare KILL forcing T1 completion failed; pause continues",
					Err:     err,
				})
			}
			forced = true
		}
		select {
		case err := <-pauseDone:
			if err != nil {
				return killedClients, fmt.Errorf("pause: %w", err)
			}
			return killedClients, nil
		case <-ticker.C:
		case <-ctx.Done():
			return killedClients, fmt.Errorf("pause did not complete within %ds", spec.TimeoutSeconds)
		}
	}
}

// killSweep terminates the client connections that block PAUSE completion.
// Admin-console clients are always excluded so the agent cannot cut its own
// control sessions.
func (a *Applier) killSweep(ctx context.Context, policy contract.KillPolicy) (int, error) {
	clients, err := a.Admin.ShowClients(ctx)
	if err != nil {
		return 0, err
	}
	var killErr error
	killedClients := 0
	for _, client := range clients {
		if client.Database == admin.AdminDatabase {
			continue
		}
		if policy == contract.KillPolicyActive && client.State != "active" {
			continue
		}
		if err := a.Admin.KillClient(ctx, client.ID); err != nil {
			// Keep sweeping: the client may already be gone, and the
			// next round retries anything genuinely stuck.
			killErr = err
			continue
		}
		killedClients++
	}
	return killedClients, killErr
}

func (a *Applier) writeAndReload(ctx context.Context, d contract.DesiredConfigMap, applied int64, pausedAt *time.Time) error {
	a.reportStep(d.Desired, applied, StepWriteConfig, pausedAt)
	if err := a.WriteConfig(d.PGBouncerINI); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	a.reportStep(d.Desired, applied, StepReload, pausedAt)
	if err := a.retryAdmin(ctx, "reload", func() error { return a.Admin.Reload(ctx) }); err != nil {
		return err
	}
	return nil
}

// retryAdmin runs an idempotent admin command up to maxAdminRetries times,
// stopping early if the context is done. Leaving the generation unapplied after
// exhausting retries is deliberate: the operator's T2 ladder reclaims the Pod
// as the final backstop.
func (a *Applier) retryAdmin(ctx context.Context, name string, op func() error) error {
	var err error
	for attempt := 1; attempt <= maxAdminRetries; attempt++ {
		if err = op(); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			break
		}
		logging.Error(a.Log, logging.Event{
			Summary: "admin command retrying",
			Attrs:   []any{"command", name, "attempt", attempt, "max", maxAdminRetries},
			Err:     err,
		})
	}
	return fmt.Errorf("%s failed after %d attempts: %w", name, maxAdminRetries, err)
}

// resumeBestEffort is the failure-path safety valve: after an apply error the
// agent prefers releasing waiting clients over holding PAUSE indefinitely.
// It uses ForceResume so the release runs on the free admin session even when a
// PAUSE is still blocking the control session — otherwise the 2s bound would be
// swallowed waiting behind that PAUSE. The operator's escalation ladder owns
// the harsher recoveries.
func (a *Applier) resumeBestEffort(ctx context.Context) {
	resumeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := a.Admin.ForceResume(resumeCtx); err != nil {
		logging.Error(a.Log, logging.Event{
			Summary: "best-effort resume failed",
			Detail:  "the detached best-effort RESUME (ForceResume) meant to release waiting clients after the apply failure failed",
			Err:     err,
		})
	}
}

func (a *Applier) reportStep(spec contract.DesiredConfig, applied int64, step contract.AgentStep, pausedAt *time.Time) {
	now := a.clock()
	a.report(contract.AgentAck{
		DesiredGeneration:        spec.DesiredGeneration,
		SupportedContractVersion: contract.CurrentContractVersion,
		AppliedGeneration:        applied,
		CurrentPhase:             PhaseApply,
		CurrentStep:              step,
		CurrentBackendHost:       spec.ExpectedBackendHost,
		CurrentBackendState:      BackendStateApplying,
		CurrentUpdatedAt:         &now,
		PausedAt:                 pausedAt,
	})
}

func (a *Applier) report(ack contract.AgentAck) {
	if a.Report != nil {
		a.Report(ack)
	}
}

// reportStats samples SHOW DATABASES and re-reports the idle ack augmented with
// per-host connection load. A collection error skips the tick entirely so the
// previously published ack (and its stats) is left intact.
func (a *Applier) reportStats(ctx context.Context, spec contract.DesiredConfig, applied int64, lastSuccess *time.Time, lastErr string) {
	stats, err := a.collectHostStats(ctx)
	if err != nil {
		logging.Error(a.Log, logging.Event{
			Summary: "status sample failed",
			Detail:  "the per-host connection-load SHOW DATABASES sample failed; skipping this tick and keeping the previous ack",
			Err:     err,
		})
		return
	}
	idle := ackIdle(spec, applied, lastSuccess, lastErr, a.clock())
	idle.PausedAt = a.heldPausedAt
	idle.HostConnections = stats
	a.report(idle)
}

// collectHostStats rolls SHOW DATABASES rows up to one entry per backend host,
// summing the server- and client-side connection counts across that host's
// [databases] entries. The result is ordered for a stable ack payload.
func (a *Applier) collectHostStats(ctx context.Context) ([]contract.HostConnStat, error) {
	databases, err := a.Admin.ShowDatabases(ctx)
	if err != nil {
		return nil, err
	}
	type key struct {
		host string
		port int
	}
	order := make([]key, 0, len(databases))
	byHost := make(map[key]*contract.HostConnStat, len(databases))
	for _, db := range databases {
		if db.Host == "" {
			continue // admin/virtual entries have no backend host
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
	return stats, nil
}

func ackIdle(spec contract.DesiredConfig, applied int64, lastSuccess *time.Time, lastErr string, now time.Time) contract.AgentAck {
	return contract.AgentAck{
		DesiredGeneration:        spec.DesiredGeneration,
		SupportedContractVersion: contract.CurrentContractVersion,
		AppliedGeneration:        applied,
		CurrentPhase:             PhaseIdle,
		CurrentBackendHost:       spec.ExpectedBackendHost,
		CurrentBackendState:      BackendStateReloaded,
		CurrentUpdatedAt:         &now,
		LastSuccessAt:            lastSuccess,
		LastError:                lastErr,
	}
}
