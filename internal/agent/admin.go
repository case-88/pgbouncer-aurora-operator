// PgBouncer admin console commands over TWO persistent sessions with
// distinct duties (the design confirmed from the start): the CONTROL
// session issues PAUSE/RELOAD/RESUME — PAUSE blocks it until the drain
// finishes — and the OBSERVE session runs the SHOW CLIENTS / KILL_CLIENT
// sweep, the bare KILL that forces PAUSE, and the emergency ForceResume.
// Splitting them is not cosmetic: the sweep and the force must run WHILE
// PAUSE holds the control session, so they cannot share its connection or
// they would deadlock behind the very PAUSE they are meant to unblock.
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
	// Reload, Pause, Resume run on the CONTROL session. Pause blocks until
	// PgBouncer finishes draining server connections.
	Reload(ctx context.Context) error
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
	// ForceResume is the emergency release on the OBSERVE session, used
	// when an apply fails while PAUSE still blocks the control session — it
	// must not queue behind that PAUSE.
	ForceResume(ctx context.Context) error
	// Kill (bare), ActiveClients, KillClient run on the OBSERVE session so
	// they proceed while PAUSE holds the control session. Kill drops every
	// non-admin connection at once (the T1 last resort); ActiveClients
	// lists the cl_active ids blocking PAUSE; KillClient terminates one.
	Kill(ctx context.Context) error
	ActiveClients(ctx context.Context) ([]int64, error)
	KillClient(ctx context.Context, id int64) error
	// SupportsKillClient is the capability check. Unknown reads true:
	// trying costs per-client errors and the T1 force cleans up after.
	SupportsKillClient() bool
}

// Session is one admin connection: a statement runner and a query runner.
// cmd/agent wires two of them (control and observe).
type Session struct {
	Exec  func(ctx context.Context, command string) error
	Query func(ctx context.Context, command string) ([]map[string]string, error)
}

// AdminConsole routes each command to the correct session (see the package
// doc). KillClientSupported is resolved once at startup from SHOW VERSION
// (nil reads as true — self-healing via the T1 force).
type AdminConsole struct {
	Control             Session
	Observe             Session
	KillClientSupported func() bool
}

func (c AdminConsole) Reload(ctx context.Context) error { return c.Control.Exec(ctx, "RELOAD") }
func (c AdminConsole) Pause(ctx context.Context) error  { return c.Control.Exec(ctx, "PAUSE") }

// Resume releases on the CONTROL session (the normal end-of-switch path).
func (c AdminConsole) Resume(ctx context.Context) error { return resume(ctx, c.Control.Exec) }

// ForceResume releases on the OBSERVE session so it never queues behind a
// PAUSE still holding the control session.
func (c AdminConsole) ForceResume(ctx context.Context) error { return resume(ctx, c.Observe.Exec) }

// resume treats "not paused" as success: the desired end state holds
// either way, and a freshly booted pod is already serving.
func resume(ctx context.Context, exec func(context.Context, string) error) error {
	err := exec(ctx, "RESUME")
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "not paused") {
		return nil
	}
	return err
}

func (c AdminConsole) Kill(ctx context.Context) error { return c.Observe.Exec(ctx, "KILL") }

func (c AdminConsole) ActiveClients(ctx context.Context) ([]int64, error) {
	rows, err := c.Observe.Query(ctx, "SHOW CLIENTS")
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
	return c.Observe.Exec(ctx, fmt.Sprintf("KILL_CLIENT %d", id))
}

func (c AdminConsole) SupportsKillClient() bool {
	if c.KillClientSupported == nil {
		return true
	}
	return c.KillClientSupported()
}
