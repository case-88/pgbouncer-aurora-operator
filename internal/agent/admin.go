// PgBouncer admin console commands. The transport (the postgres wire to
// the admin database, two sessions — PAUSE blocks the control session, so
// the sweep and any emergency RESUME ride the other) is injected by
// cmd/agent; this file only owns which commands exist and their words.
//
// Every command takes a context so a hung admin transport is bounded by
// the caller's deadline instead of blocking the agent forever (codex
// re-review High 3). The real pgx transport honors it; the fake in tests
// selects on it.
package agent

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// adminDatabase is PgBouncer's own admin pseudo-database: its clients are
// the agent's control plane and are never swept.
const adminDatabase = "pgbouncer"

// Console is the admin surface one apply drives. The fake in tests and
// the real wire implementation both satisfy it.
type Console interface {
	Reload(ctx context.Context) error
	// Pause blocks until PgBouncer finishes draining server connections —
	// the applier runs it concurrently with the kill sweep.
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
	// Kill is the bare KILL: every non-admin connection drops at once,
	// waiting clients included. The T1 last resort only.
	Kill(ctx context.Context) error
	// ActiveClients lists the cl_active client ids blocking PAUSE, admin
	// connections excluded.
	ActiveClients(ctx context.Context) ([]int64, error)
	// KillClient terminates one client by its SHOW CLIENTS id (1.24.0+).
	KillClient(ctx context.Context, id int64) error
	// SupportsKillClient is the capability check. Unknown reads true:
	// trying costs per-client errors and the T1 force cleans up after.
	SupportsKillClient() bool
}

// AdminConsole sends admin commands through injected executors. Exec runs
// one admin statement; Query runs one SHOW command and returns rows as
// column-name maps. KillClientSupported is resolved once at startup from
// SHOW VERSION (nil reads as true — self-healing via the T1 force).
type AdminConsole struct {
	Exec                func(ctx context.Context, command string) error
	Query               func(ctx context.Context, command string) ([]map[string]string, error)
	KillClientSupported func() bool
}

func (c AdminConsole) Reload(ctx context.Context) error { return c.Exec(ctx, "RELOAD") }
func (c AdminConsole) Pause(ctx context.Context) error  { return c.Exec(ctx, "PAUSE") }
func (c AdminConsole) Kill(ctx context.Context) error   { return c.Exec(ctx, "KILL") }

// Resume treats "not paused" as success: the desired end state holds
// either way, and a freshly booted pod is already serving.
func (c AdminConsole) Resume(ctx context.Context) error {
	err := c.Exec(ctx, "RESUME")
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "not paused") {
		return nil
	}
	return err
}

func (c AdminConsole) ActiveClients(ctx context.Context) ([]int64, error) {
	rows, err := c.Query(ctx, "SHOW CLIENTS")
	if err != nil {
		return nil, err
	}
	var ids []int64
	for _, row := range rows {
		if row["state"] != "active" || row["database"] == adminDatabase {
			continue
		}
		raw, ok := row["id"]
		if !ok {
			return nil, fmt.Errorf("SHOW CLIENTS has no id column; KILL_CLIENT needs client ids")
		}
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("client id %q: %w", raw, err)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func (c AdminConsole) KillClient(ctx context.Context, id int64) error {
	return c.Exec(ctx, fmt.Sprintf("KILL_CLIENT %d", id))
}

func (c AdminConsole) SupportsKillClient() bool {
	if c.KillClientSupported == nil {
		return true
	}
	return c.KillClientSupported()
}
