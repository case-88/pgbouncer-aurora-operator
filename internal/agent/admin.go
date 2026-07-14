// PgBouncer admin console commands over a POOL of admin connections (each
// a separate login to PgBouncer's admin database). The roles are NOT
// fixed: PAUSE holds one connection for its whole blocking duration, and
// every other command — the SHOW CLIENTS / KILL_CLIENT sweep, the bare
// KILL that forces PAUSE, the emergency RESUME — draws whatever connection
// is free. That is the point of the pool: the sweep and the force must run
// WHILE PAUSE holds a connection, so they cannot share it or they would
// deadlock behind the very PAUSE they exist to unblock. The pool needs at
// least two connections; cmd/agent opens them.
//
// Every command takes a context so a hung admin transport is bounded by
// the caller's deadline instead of blocking the agent forever. The real pgx
// transport honors it; the fake in tests
// selects on it.
package agent

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/jackc/pgx/v5"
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

// NewPool builds a pool over the given connections. Open at least two, or
// PAUSE will starve the sweep.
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
	Log                 logr.Logger
}

func (c AdminConsole) Reload(ctx context.Context) error { return c.exec(ctx, "RELOAD", "RELOAD") }
func (c AdminConsole) Pause(ctx context.Context) error  { return c.exec(ctx, "PAUSE", "PAUSE") }
func (c AdminConsole) Kill(ctx context.Context) error   { return c.exec(ctx, "KILL", "KILL") }

func (c AdminConsole) exec(ctx context.Context, statement, command string, attrs ...any) error {
	log := c.Log.WithName("admin")
	fields := append([]any{"command", command}, attrs...)
	log.Info("admin command started", fields...)
	started := time.Now()
	err := c.Pool.exec(ctx, statement)
	duration := time.Since(started).String()
	if err != nil {
		log.Error(err, "admin command failed", append(fields, "duration", duration)...)
		return err
	}
	log.Info("admin command completed", append(fields, "duration", duration)...)
	return nil
}

// Resume treats "not paused" as success: the desired end state holds
// either way, and a freshly booted pod is already serving.
func (c AdminConsole) Resume(ctx context.Context) error {
	log := c.Log.WithName("admin")
	fields := []any{"command", "RESUME"}
	log.Info("admin command started", fields...)
	started := time.Now()
	err := c.Pool.exec(ctx, "RESUME")
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "not paused") {
		log.Info("admin command completed", "command", "RESUME", "duration", time.Since(started).String(), "result", "already-resumed")
		return nil
	}
	if err != nil {
		log.Error(err, "admin command failed", "command", "RESUME", "duration", time.Since(started).String())
		return err
	}
	log.Info("admin command completed", "command", "RESUME", "duration", time.Since(started).String())
	return nil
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
	return c.exec(ctx, fmt.Sprintf("KILL_CLIENT %d", id), "KILL_CLIENT", "clientID", id)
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

// minAdminConnections is the hard floor: PAUSE holds one connection for its
// whole blocking duration, the SHOW CLIENTS / KILL_CLIENT sweep runs on a
// second, and a third serves the periodic checks (SHOW DATABASES) so stats
// never compete with a switch in progress. Fewer would deadlock or starve, so
// startup opens at least three.
const minAdminConnections = 3

// DialPool opens the admin connection pool over pgx and probes the
// KILL_CLIENT capability once from SHOW VERSION. It returns the pool, the
// capability, and a close function for the owned connections. Opening fewer
// than minAdminConnections is a startup failure — the pause phase needs two.
// cmd/agent calls this to build the sidecar's Console.
func DialPool(ctx context.Context, cfg Config) (*Pool, bool, func(), error) {
	want := cfg.AdminConnections
	if want < minAdminConnections {
		want = minAdminConnections
	}
	database := cfg.AdminDatabase
	if database == "" {
		database = adminDatabase
	}
	// The agent connects over PgBouncer's Unix admin socket (host = the shared
	// socket directory; pgx opens <dir>/.s.PGSQL.<port>), never TCP — the
	// AdminHost is only a local-run fallback. TLS is off (local socket).
	host := cfg.AdminSocketDir
	if host == "" {
		host = cfg.AdminHost
	}
	dsn := adminDSN(cfg, host, database)

	var conns []*pgx.Conn
	closeAll := func() {
		for _, conn := range conns {
			_ = conn.Close(context.Background())
		}
	}
	for i := 0; i < want; i++ {
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			closeAll()
			return nil, false, nil, fmt.Errorf("admin connection %d/%d: %w", i+1, want, err)
		}
		conns = append(conns, conn)
	}

	sessions := make([]Session, 0, len(conns))
	for _, conn := range conns {
		sessions = append(sessions, pgxSession(conn))
	}
	supported, err := detectKillClient(ctx, sessions[0])
	if err != nil {
		closeAll()
		return nil, false, nil, fmt.Errorf("detect KILL_CLIENT support: %w", err)
	}
	return NewPool(sessions...), supported, closeAll, nil
}

// adminDSN forces pgx's simple query protocol because PgBouncer's virtual
// admin database rejects the extended protocol.
func adminDSN(cfg Config, host, database string) string {
	return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable default_query_exec_mode=simple_protocol",
		host, cfg.AdminPort, cfg.AdminUser, cfg.AdminPassword, database)
}

// pgxSession adapts one pgx connection to the pool's Session shape. Exec runs
// a statement; Query returns rows as string maps — PgBouncer's admin SHOW
// output is all text, and ActiveClients/Databases read columns by name.
func pgxSession(conn *pgx.Conn) Session {
	return Session{
		Exec: func(ctx context.Context, command string) error {
			_, err := conn.Exec(ctx, command)
			return err
		},
		Query: func(ctx context.Context, command string) ([]map[string]string, error) {
			rows, err := conn.Query(ctx, command)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			fields := rows.FieldDescriptions()
			var out []map[string]string
			for rows.Next() {
				values, err := rows.Values()
				if err != nil {
					return nil, err
				}
				row := make(map[string]string, len(fields))
				for i, field := range fields {
					if i < len(values) && values[i] != nil {
						row[string(field.Name)] = fmt.Sprintf("%v", values[i])
					} else {
						row[string(field.Name)] = ""
					}
				}
				out = append(out, row)
			}
			return out, rows.Err()
		},
	}
}

// detectKillClient reads SHOW VERSION once and decides whether KILL_CLIENT is
// available (PgBouncer >= 1.24). An unparsable version reads true: the T1
// bare KILL cleans up if the per-client kills error, so optimism costs only a
// few failed commands.
func detectKillClient(ctx context.Context, s Session) (bool, error) {
	rows, err := s.Query(ctx, "SHOW VERSION")
	if err != nil {
		return false, err
	}
	return killClientFromVersion(versionText(rows)), nil
}

// versionText pulls the version string out of SHOW VERSION output. The admin
// command returns a single row whose column name has varied across PgBouncer
// versions, so the first non-empty cell is taken.
func versionText(rows []map[string]string) string {
	for _, row := range rows {
		for _, value := range row {
			if strings.TrimSpace(value) != "" {
				return value
			}
		}
	}
	return ""
}

// killClientFromVersion reports whether a PgBouncer version string is at least
// 1.24 — the release that added KILL_CLIENT. "PgBouncer 1.24.0" and a bare
// "1.24.1" both parse; anything unrecognized reads true.
func killClientFromVersion(version string) bool {
	major, minor, ok := parseVersion(version)
	if !ok {
		return true
	}
	if major != 1 {
		return major > 1
	}
	return minor >= 24
}

// parseVersion finds the first dotted-number token, e.g. "1.24.0" inside
// "PgBouncer 1.24.0".
func parseVersion(version string) (int, int, bool) {
	for _, field := range strings.Fields(version) {
		field = strings.TrimLeft(field, "vV")
		parts := strings.SplitN(field, ".", 3)
		if len(parts) < 2 {
			continue
		}
		major, err1 := strconv.Atoi(parts[0])
		minor, err2 := strconv.Atoi(parts[1])
		if err1 == nil && err2 == nil {
			return major, minor, true
		}
	}
	return 0, 0, false
}
