// PgBouncer admin console commands over a POOL of admin connections (each
// a separate login to PgBouncer's admin database). The roles are NOT
// fixed: PAUSE holds one connection for its whole blocking duration, and
// every other command — the SHOW CLIENTS / KILL_CLIENT sweep, the bare
// KILL that forces PAUSE, the emergency RESUME — draws whatever connection
// is free. That is the point of the pool: the sweep and the force must run
// WHILE PAUSE holds a connection, so they cannot share it or they would
// deadlock behind the very PAUSE they exist to unblock. The pool needs at
// least two connections; cmd/agent (Phase 6) opens them.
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
	// Reload, Pause, Resume: Pause blocks until PgBouncer finishes draining
	// server connections, holding its pooled connection for the duration.
	Reload(ctx context.Context) error
	Pause(ctx context.Context) error
	// Resume releases a PAUSE. It draws a FREE connection from the pool, so
	// it works both as the normal end-of-switch release and as the
	// emergency release while a PAUSE still blocks another connection.
	Resume(ctx context.Context) error
	// Kill (bare), ActiveClients, KillClient run on free pool connections so
	// they proceed while PAUSE holds one. Kill drops every non-admin
	// connection at once (the T1 last resort); ActiveClients lists the
	// cl_active ids blocking PAUSE; KillClient terminates one.
	Kill(ctx context.Context) error
	ActiveClients(ctx context.Context) ([]int64, error)
	KillClient(ctx context.Context, id int64) error
	// SupportsKillClient is the capability check. Unknown reads true:
	// trying costs per-client errors and the T1 force cleans up after.
	SupportsKillClient() bool
	// Databases lists the configured databases with their live connection
	// counts (SHOW DATABASES). The agent rolls these up into per-host load
	// for the ack; it is telemetry, never a routing input.
	Databases(ctx context.Context) ([]Database, error)
}

// Database is one SHOW DATABASES row reduced to the connection-load fields the
// agent reports. Columns are read by name because the SHOW DATABASES layout
// varies across PgBouncer versions.
type Database struct {
	Name                     string
	Host                     string
	Port                     int
	CurrentConnections       int
	CurrentClientConnections int
}

// Session is one admin connection: a statement runner and a query runner.
type Session struct {
	Exec  func(ctx context.Context, command string) error
	Query func(ctx context.Context, command string) ([]map[string]string, error)
}

// Pool hands out admin connections. A command acquires a free one, runs,
// and releases it; PAUSE holds its acquired connection until it returns.
// With at least two connections, the sweep and the force always find a
// free one while PAUSE blocks (see the package doc).
type Pool struct {
	free chan Session
}

// NewPool builds a pool over the given connections (open at least two in
// Phase 6, or PAUSE will starve the sweep).
func NewPool(sessions ...Session) *Pool {
	free := make(chan Session, len(sessions))
	for _, s := range sessions {
		free <- s
	}
	return &Pool{free: free}
}

// exec acquires a free connection, runs command on it, and releases it.
// A denied acquisition (context cancelled) is returned as the error.
func (p *Pool) exec(ctx context.Context, command string) error {
	return p.with(ctx, func(s Session) error { return s.Exec(ctx, command) })
}

func (p *Pool) query(ctx context.Context, command string) ([]map[string]string, error) {
	var rows []map[string]string
	err := p.with(ctx, func(s Session) error {
		var qErr error
		rows, qErr = s.Query(ctx, command)
		return qErr
	})
	return rows, err
}

func (p *Pool) with(ctx context.Context, fn func(Session) error) error {
	select {
	case s := <-p.free:
		defer func() { p.free <- s }()
		return fn(s)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// AdminConsole drives the admin surface over a Pool. KillClientSupported
// is resolved once at startup from SHOW VERSION (nil reads as true —
// self-healing via the T1 force).
type AdminConsole struct {
	Pool                *Pool
	KillClientSupported func() bool
}

func (c AdminConsole) Reload(ctx context.Context) error { return c.Pool.exec(ctx, "RELOAD") }
func (c AdminConsole) Pause(ctx context.Context) error  { return c.Pool.exec(ctx, "PAUSE") }
func (c AdminConsole) Kill(ctx context.Context) error   { return c.Pool.exec(ctx, "KILL") }

// Resume treats "not paused" as success: the desired end state holds
// either way, and a freshly booted pod is already serving.
func (c AdminConsole) Resume(ctx context.Context) error {
	err := c.Pool.exec(ctx, "RESUME")
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "not paused") {
		return nil
	}
	return err
}

func (c AdminConsole) ActiveClients(ctx context.Context) ([]int64, error) {
	rows, err := c.Pool.query(ctx, "SHOW CLIENTS")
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
	return c.Pool.exec(ctx, fmt.Sprintf("KILL_CLIENT %d", id))
}

func (c AdminConsole) SupportsKillClient() bool {
	if c.KillClientSupported == nil {
		return true
	}
	return c.KillClientSupported()
}

// Databases reads SHOW DATABASES over a free pool connection. Columns are
// resolved by name (the layout differs across PgBouncer versions); an absent
// or non-numeric numeric cell reads as zero.
func (c AdminConsole) Databases(ctx context.Context) ([]Database, error) {
	rows, err := c.Pool.query(ctx, "SHOW DATABASES")
	if err != nil {
		return nil, err
	}
	databases := make([]Database, 0, len(rows))
	for _, row := range rows {
		databases = append(databases, Database{
			Name:                     row["name"],
			Host:                     row["host"],
			Port:                     atoiField(row["port"]),
			CurrentConnections:       atoiField(row["current_connections"]),
			CurrentClientConnections: atoiField(row["current_client_connections"]),
		})
	}
	return databases, nil
}

// atoiField parses a SHOW output cell as an int, returning 0 for an absent or
// non-numeric value (a virtual entry's empty port, say).
func atoiField(s string) int {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0
	}
	return n
}
