// The in-pod agent loop: watch the role ConfigMap, render files, apply
// via the admin console (reload or pause/kill/reload/resume), post the
// ack. The agent never judges topology — it executes and reports.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"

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
		canSkipReload := d.SkipReloadAfterGeneration != 0 && !configChanged && !userlistChanged
		if !canSkipReload {
			if err := a.Console.Reload(ctx); err != nil {
				return fail("reload", err)
			}
			reloaded = true
		}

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

	// A normalization hint is valid only for a Pod that actually applied its
	// named predecessor. A restarted or lagging Pod executes the normal RELOAD
	// even when the on-disk files happen to match.
	if desired.SkipReloadAfterGeneration != r.applied {
		desired.SkipReloadAfterGeneration = 0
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

// RenderINI builds the complete pgbouncer.ini for one Desired payload. It is
// pure and deterministic: map sections render sorted by key, and the backend
// hosts keep the exact order control decided. The [pgbouncer] section applies
// the agent-owned auth defaults and folds the manager console usernames into
// admin_users/stats_users (accounts). This is the only place an ini is
// rendered — init and sidecar both call it with the same accounts.
func RenderINI(d contract.Desired, accounts ManagerAccounts) (string, error) {
	if err := d.ValidateConfig(); err != nil {
		return "", err
	}
	runtime, err := contract.ResolveRuntimeSettings(d.Settings)
	if err != nil {
		return "", err
	}

	var b strings.Builder
	settings := pgbouncerSettings(d.Settings, accounts, runtime)
	databases := d.Databases
	if len(databases) == 0 {
		databases = map[string]map[string]string{"*": {}}
	}

	b.WriteString("[databases]\n")
	for _, name := range sortedKeys(databases) {
		fmt.Fprintf(&b, "%s = host=%s port=%d", name, strings.Join(d.BackendHosts, ","), d.BackendPort)
		options := databases[name]
		for _, key := range sortedKeys(options) {
			fmt.Fprintf(&b, " %s=%s", key, options[key])
		}
		b.WriteByte('\n')
	}
	b.WriteString("\n[pgbouncer]\n")
	for _, key := range sortedKeys(settings) {
		fmt.Fprintf(&b, "%s = %s\n", key, settings[key])
	}
	renderOptionSection(&b, "users", d.Users)
	renderOptionSection(&b, "peers", d.Peers)
	return b.String(), nil
}

// pgbouncerSettings applies the [pgbouncer] auth config the agent owns because
// it — not the operator — reads the manager Secret: the auth_type/auth_file
// defaults (user config wins), and the manager console usernames folded into
// admin_users/stats_users. Without admin_users the sidecar cannot run admin
// commands, so the accounts are always appended (after any user value,
// deduped). This mirrors the old render/config.go.
func pgbouncerSettings(user map[string]string, accounts ManagerAccounts, runtime contract.RuntimeSettings) map[string]string {
	settings := canonicalManagedSettings(user)
	if _, found := settings["auth_type"]; !found {
		settings["auth_type"] = contract.DefaultAuthType
	}
	settings["auth_file"] = contract.AuthFilePath
	settings["listen_addr"] = runtime.ListenAddress
	settings["listen_port"] = strconv.FormatInt(int64(runtime.ListenPort), 10)
	settings["unix_socket_dir"] = runtime.SocketDir
	settings["unix_socket_mode"] = runtime.SocketMode
	settings["admin_users"] = appendCSV(settings["admin_users"], accounts.Admin.Username)
	settings["stats_users"] = appendCSV(settings["stats_users"], accounts.Stats.Username)
	if settings["admin_users"] == "" {
		delete(settings, "admin_users")
	}
	if settings["stats_users"] == "" {
		delete(settings, "stats_users")
	}
	return settings
}

func renderOptionSection(b *strings.Builder, name string, entries map[string]map[string]string) {
	if len(entries) == 0 {
		return
	}
	fmt.Fprintf(b, "\n[%s]\n", name)
	for _, entry := range sortedKeys(entries) {
		fmt.Fprintf(b, "%s =", entry)
		options := entries[entry]
		for _, key := range sortedKeys(options) {
			fmt.Fprintf(b, " %s=%s", key, options[key])
		}
		b.WriteByte('\n')
	}
}

func canonicalManagedSettings(options map[string]string) map[string]string {
	out := make(map[string]string, len(options))
	for key, value := range options {
		canonical := strings.ToLower(key)
		switch canonical {
		case "auth_type", "admin_users", "stats_users", "listen_addr", "listen_port", "unix_socket_dir", "unix_socket_mode":
			out[canonical] = value
		default:
			out[key] = value
		}
	}
	return out
}

// appendCSV appends account to a comma-separated value, skipping an empty
// account and dropping duplicates; the user's entries keep their order first.
func appendCSV(value, account string) string {
	if account == "" {
		return value
	}
	for _, existing := range strings.Split(value, ",") {
		if strings.TrimSpace(existing) == account {
			return value
		}
	}
	if strings.TrimSpace(value) == "" {
		return account
	}
	return value + "," + account
}

// UserlistAccount is one "user" "password" entry for the rendered userlist.
type UserlistAccount struct {
	Username string
	Password string
}

// RenderUserlist builds the final PgBouncer userlist from the user Secret's
// userlist.txt plus the manager Secret's admin/stats accounts, so the sidecar
// can actually log in to the admin console. Entries are
// deduplicated by username; the same username with two different passwords is
// a hard error (the operator/user must not collide). The result keeps the
// user's lines first, then the appended accounts, each as `"user" "password"`.
func RenderUserlist(userUserlist string, accounts ...UserlistAccount) (string, error) {
	var order []string
	byUser := map[string]string{}
	add := func(user, password string) error {
		if user == "" {
			return nil
		}
		if existing, ok := byUser[user]; ok {
			if existing != password {
				return fmt.Errorf("userlist conflict: user %q has two different passwords", user)
			}
			return nil // identical duplicate: drop
		}
		byUser[user] = password
		order = append(order, user)
		return nil
	}

	for _, line := range strings.Split(userUserlist, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		user, password, ok := userlistFields(line)
		if !ok {
			continue // ignore comments / malformed lines
		}
		if err := add(user, password); err != nil {
			return "", err
		}
	}
	for _, account := range accounts {
		if err := add(account.Username, account.Password); err != nil {
			return "", err
		}
	}

	var b strings.Builder
	for _, user := range order {
		fmt.Fprintf(&b, "%q %q\n", user, byUser[user])
	}
	return b.String(), nil
}

// userlistFields pulls the first two double-quoted fields (user, password)
// out of a PgBouncer userlist line. Extra fields are ignored.
func userlistFields(line string) (user, password string, ok bool) {
	var fields []string
	var cur strings.Builder
	inQuote := false
	for _, r := range line {
		switch {
		case r == '"':
			if inQuote {
				fields = append(fields, cur.String())
				cur.Reset()
			}
			inQuote = !inQuote
		case inQuote:
			cur.WriteRune(r)
		}
	}
	if len(fields) < 2 {
		return "", "", false
	}
	return fields[0], fields[1], true
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// Config is the in-pod agent's runtime configuration, assembled by cmd/agent
// from flags and the downward API. It is transport-facing only — no topology
// judgment lives here.
type Config struct {
	Namespace     string // POD_NAMESPACE: the ConfigMap and Pod live here.
	PodName       string // POD_NAME: the sidecar patches its ack onto this Pod.
	ConfigMapName string // the role ConfigMap: <cr>-writer / <cr>-reader.
	ConfigPath    string // where the rendered ini is written for PgBouncer.
	MarkerPath    string // generation marker the init container writes.
	UserlistPath  string // operator-owned auth_file path.

	AdminSocketDir   string // PgBouncer Unix admin socket dir (preferred).
	AdminHost        string // TCP host, local-run fallback when no socket dir.
	AdminPort        int
	AdminUser        string
	AdminPassword    string
	AdminDatabase    string // PgBouncer's admin pseudo-database.
	AdminConnections int    // pool size; DialPool forces it up to three.

	ManagerSecretDir string // mounted manager Secret (admin/stats flat keys).
	UserSecretDir    string // mounted user Secret (userlist.txt).
}

// DesiredReader is the desired-payload source (the role ConfigMap). KubeIO
// implements it against a live cluster; tests fake it.
type DesiredReader interface {
	ReadDesired(ctx context.Context) (contract.Desired, bool, error)
}

// ManagerAccounts are the PgBouncer console accounts from the manager Secret
// that the init container folds into the rendered userlist. Stats is optional
// (empty username is skipped).
type ManagerAccounts struct {
	Admin UserlistAccount
	Stats UserlistAccount
}

// SecretReader reads the mounted Secrets (files) for the init render and the
// sidecar's per-apply userlist refresh. MountedSecrets implements it against
// the mounted directories; tests fake it.
type SecretReader interface {
	ReadUserlist(ctx context.Context) (string, error)
	ReadManagerAccounts(ctx context.Context) (ManagerAccounts, error)
}

// MountedSecrets reads the manager and user Secrets from their mounted
// directories — Kubernetes projects each Secret key as a file. Reading
// locally means no per-Pod Secret API load; kubelet syncs rotations, and the
// sidecar re-reads on every apply so a RELOAD picks them up.
type MountedSecrets struct {
	ManagerDir string
	UserDir    string
}

// ReadUserlist returns the app userlist.txt from the mounted user Secret.
// A missing file is an empty list (the manager accounts still render).
func (m MountedSecrets) ReadUserlist(context.Context) (string, error) {
	data, err := os.ReadFile(filepath.Join(m.UserDir, "userlist.txt"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// ReadManagerAccounts returns the admin (required) and stats (optional)
// console accounts from the mounted manager Secret.
func (m MountedSecrets) ReadManagerAccounts(context.Context) (ManagerAccounts, error) {
	return ManagerAccounts{
		Admin: UserlistAccount{Username: strings.TrimSpace(m.file(contract.SecretKeyAdminUsername)), Password: m.file(contract.SecretKeyAdminPassword)},
		Stats: UserlistAccount{Username: strings.TrimSpace(m.file(contract.SecretKeyStatsUsername)), Password: m.file(contract.SecretKeyStatsPassword)},
	}, nil
}

// AdminPassword is the mounted admin password for the pgx admin login.
func (m MountedSecrets) AdminPassword() string { return m.file(contract.SecretKeyAdminPassword) }

// AdminUsername returns the admin account name from the mounted manager
// Secret, or "" when the key is absent so the caller keeps its default. The
// admin console must log in as whatever account the manager Secret defines,
// not a hardcoded name.
func (m MountedSecrets) AdminUsername() string {
	return strings.TrimSpace(m.file(contract.SecretKeyAdminUsername))
}

// file reads one flat-key file verbatim (a missing key is ""). Passwords are
// returned as stored; usernames are trimmed by the caller.
func (m MountedSecrets) file(key string) string {
	data, err := os.ReadFile(filepath.Join(m.ManagerDir, key))
	if err != nil {
		return ""
	}
	return string(data)
}

// WriteMarker records the generation the init container rendered so the
// sidecar can seed its applied generation and skip a redundant startup
// RELOAD. It is the durable trace of what config is already on disk.
func WriteMarker(path string, generation int64) error {
	return writeFileAtomic(path, strconv.FormatInt(generation, 10))
}

// ReadMarker reads the generation the init container recorded. A missing or
// empty marker reads as 0 (nothing applied yet), not an error: a Pod whose
// init wrote no config simply starts from zero.
func ReadMarker(path string) (int64, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	text := strings.TrimSpace(string(data))
	if text == "" {
		return 0, nil
	}
	return strconv.ParseInt(text, 10, 64)
}

// WriteConfigFile persists the rendered ini where PgBouncer reads it, for the
// sidecar Applier. It is a local file write, deliberately outside the admin
// deadline (see Applier.Apply).
func WriteConfigFile(path string) func(string) (bool, error) {
	return func(ini string) (bool, error) {
		return writeFileAtomicIfChanged(path, ini)
	}
}

// RenderInitConfig is the init container's whole job: render the first
// pgbouncer.ini from the current published payload and record its generation,
// then exit so PgBouncer boots on it. The sidecar seeds its applied
// generation from the marker and skips a redundant startup RELOAD. A
// ConfigMap with no desired payload yet writes marker 0 and leaves the
// baked-in config in place — the sidecar applies the first generation when it
// appears. It is a few lines over RenderINI; the init container is the same
// binary run with --init, not a separate file.
func RenderInitConfig(ctx context.Context, desired DesiredReader, secrets SecretReader, configPath, markerPath, userlistFallback string) error {
	d, ok, err := desired.ReadDesired(ctx)
	if err != nil {
		return err
	}
	// auth_file is operator-owned. The explicit path remains an injection point
	// for tests and standalone agent use, not a Desired payload override.
	userlistPath := userlistFallback
	if userlistPath == "" {
		userlistPath = contract.AuthFilePath
	}
	// Render the userlist from the two Secrets, independent of the desired
	// payload — PgBouncer must accept the sidecar's admin login even before a
	// generation is published. Returns the manager accounts for the ini too.
	accounts, _, err := WriteUserlist(ctx, secrets, userlistPath)
	if err != nil {
		return err
	}

	if !ok {
		return WriteMarker(markerPath, 0)
	}
	ini, err := RenderINI(d, accounts)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(configPath, ini); err != nil {
		return err
	}
	return WriteMarker(markerPath, d.DesiredGeneration)
}

// WriteUserlist renders the final userlist from the mounted Secrets (app
// userlist.txt + manager admin/stats) and atomically writes it (0644) to path.
// PgBouncer runs as a different UID from the agent and must be able to read the
// file. Shared by init and sidecar apply paths.
func WriteUserlist(ctx context.Context, secrets SecretReader, path string) (ManagerAccounts, bool, error) {
	userlist, err := secrets.ReadUserlist(ctx)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	accounts, err := secrets.ReadManagerAccounts(ctx)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	content, err := RenderUserlist(userlist, accounts.Admin, accounts.Stats)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	changed, err := writeFileAtomicIfChanged(path, content)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	return accounts, changed, nil
}

// writeFileAtomicIfChanged avoids a filesystem write and lets the reload path
// skip its admin command when both rendered files already match. A wrong mode
// still counts as a change because PgBouncer must be able to read the file.
func writeFileAtomicIfChanged(path, content string) (bool, error) {
	data, err := os.ReadFile(path)
	if err == nil && string(data) == content {
		info, statErr := os.Stat(path)
		if statErr != nil {
			return false, statErr
		}
		if info.Mode().Perm() == 0o644 {
			return false, nil
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := writeFileAtomic(path, content); err != nil {
		return false, err
	}
	return true, nil
}

// writeFileAtomic publishes a complete 0644 file through a same-directory
// rename. PgBouncer never observes a partial config or userlist during RELOAD.
func writeFileAtomic(path, content string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// KubeIO is the operator<->agent wire over a Kubernetes clientset: it reads
// the role ConfigMap for the desired payload and patches the ack onto the
// agent's own Pod. Nothing here judges topology.
type KubeIO struct {
	Client        kubernetes.Interface
	Namespace     string
	ConfigMapName string
	PodName       string
}

// Watch opens a watch on just the role ConfigMap (field-selected by name), so
// the sidecar reacts to a published generation immediately instead of polling
// — at scale the whole role's Pods share one ConfigMap, so this is far lighter
// than a per-Pod poll. The caller re-establishes on close.
func (k KubeIO) Watch(ctx context.Context) (watch.Interface, error) {
	return k.Client.CoreV1().ConfigMaps(k.Namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector: "metadata.name=" + k.ConfigMapName,
	})
}

// ReadDesired returns the current desired payload from the role ConfigMap. A
// missing ConfigMap or a missing desired key is ok=false (nothing to apply
// yet), not an error; a present-but-invalid payload is an error.
func (k KubeIO) ReadDesired(ctx context.Context) (contract.Desired, bool, error) {
	cm, err := k.Client.CoreV1().ConfigMaps(k.Namespace).Get(ctx, k.ConfigMapName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return contract.Desired{}, false, nil
	}
	if err != nil {
		return contract.Desired{}, false, err
	}
	raw, ok := cm.Data[contract.DesiredKey]
	if !ok || raw == "" {
		return contract.Desired{}, false, nil
	}
	desired, err := contract.ParseDesired([]byte(raw))
	if err != nil {
		return contract.Desired{}, false, err
	}
	return desired, true, nil
}

// PostAck patches the ack JSON onto the Pod's own annotation. The Pod owns
// this state: a strategic-merge patch touches only the one annotation, so a
// replaced Pod starts with no ack and a deleted Pod takes its stale ack.
func (k KubeIO) PostAck(ctx context.Context, ack contract.Ack) error {
	data, err := contract.EncodeAck(ack)
	if err != nil {
		return err
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{contract.AckKey: string(data)},
		},
	})
	if err != nil {
		return err
	}
	_, err = k.Client.CoreV1().Pods(k.Namespace).Patch(
		ctx, k.PodName, types.StrategicMergePatchType, patch, metav1.PatchOptions{})
	return err
}
