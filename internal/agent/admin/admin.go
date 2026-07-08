// Package admin manages the agent's PgBouncer admin console access. It keeps
// two persistent sessions with distinct duties: the control session issues
// PAUSE/RESUME/RELOAD, and the observe session runs SHOW/KILL sweeps. The
// split exists because PAUSE blocks its session until the pooler drains, and
// the kill sweep must keep working while that block is in progress.
package admin

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// Default session tuning from the v0.3 agent contract.
const (
	DefaultConnectTimeout = 1 * time.Second
	DefaultPingInterval   = 3 * time.Second
	DefaultPingTimeout    = 800 * time.Millisecond
	DefaultSessionRefresh = 300 * time.Second
)

// AdminDatabase is the PgBouncer virtual admin database. Connections to it are
// excluded from kill sweeps so the agent never kills its own control plane.
const AdminDatabase = "pgbouncer"

// KillClientMinMajor/KillClientMinMinor is the first PgBouncer release that
// ships the KILL_CLIENT admin command (1.24.0, 2025-01-10). Older poolers can
// only KILL whole databases, so the agent must fall back to that coarser tool.
const (
	KillClientMinMajor = 1
	KillClientMinMinor = 24
)

// versionRe pulls a dotted version out of the SHOW VERSION string, whose exact
// wording ("PgBouncer 1.24.0") is not contractual across releases.
var versionRe = regexp.MustCompile(`(\d+)\.(\d+)(?:\.(\d+))?`)

// Config describes how to reach the local PgBouncer admin console. When
// SocketDir is set the unix socket is used; TCP via Host is the fallback for
// environments where the socket volume is not shared.
type Config struct {
	SocketDir string
	Host      string
	Port      int
	User      string
	Password  string

	ConnectTimeout time.Duration
	PingInterval   time.Duration
	PingTimeout    time.Duration
	SessionRefresh time.Duration
}

func (c Config) withDefaults() Config {
	if c.Port == 0 {
		c.Port = 6432
	}
	if c.ConnectTimeout <= 0 {
		c.ConnectTimeout = DefaultConnectTimeout
	}
	if c.PingInterval <= 0 {
		c.PingInterval = DefaultPingInterval
	}
	if c.PingTimeout <= 0 {
		c.PingTimeout = DefaultPingTimeout
	}
	if c.SessionRefresh <= 0 {
		c.SessionRefresh = DefaultSessionRefresh
	}
	return c
}

// connString builds the admin console DSN. The console only speaks the simple
// query protocol, so the exec mode is forced accordingly.
func (c Config) connString() string {
	host := c.SocketDir
	if host == "" {
		host = c.Host
	}
	parts := []string{
		"host=" + host,
		fmt.Sprintf("port=%d", c.Port),
		"user=" + c.User,
		"dbname=" + AdminDatabase,
		"sslmode=disable",
		"default_query_exec_mode=simple_protocol",
		fmt.Sprintf("connect_timeout=%d", int(c.ConnectTimeout.Seconds())+1),
	}
	if c.Password != "" {
		parts = append(parts, "password="+c.Password)
	}
	return strings.Join(parts, " ")
}

// Client is the agent's handle on the PgBouncer admin control plane.
type Client struct {
	cfg     Config
	control *session
	observe *session

	versionMu    sync.Mutex
	versionKnown bool
	versionMajor int
	versionMinor int
	versionRaw   string
}

// ShowClient is one row of SHOW CLIENTS reduced to the fields kill sweeps and
// diagnostics need.
type ShowClient struct {
	ID       int64
	State    string
	Database string
	User     string
	Addr     string
}

// New builds a Client from cfg. No connection is made until first use; the
// sessions connect lazily and reconnect on demand.
func New(cfg Config) *Client {
	cfg = cfg.withDefaults()
	return &Client{
		cfg:     cfg,
		control: newSession(cfg),
		observe: newSession(cfg),
	}
}

// Ping verifies the control plane end to end on both sessions, reconnecting
// as needed. This is the readiness signal: failure here means the agent lost
// the ability to steer PgBouncer.
func (c *Client) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.PingTimeout)
	defer cancel()
	if err := c.control.ping(ctx); err != nil {
		return fmt.Errorf("control session: %w", err)
	}
	if err := c.observe.ping(ctx); err != nil {
		return fmt.Errorf("observe session: %w", err)
	}
	return nil
}

// Pause issues PAUSE on the control session. The call blocks until PgBouncer
// finishes draining server connections, so callers run it concurrently with
// the kill sweep and bound it with a context deadline.
func (c *Client) Pause(ctx context.Context) error {
	return c.control.exec(ctx, "PAUSE")
}

// Resume releases a previous PAUSE. An already-running pooler answers with
// "pooler is not paused"; that is treated as success because the desired end
// state holds either way.
func (c *Client) Resume(ctx context.Context) error {
	return resumeVia(ctx, c.control)
}

// ForceResume issues RESUME on the observe session instead of the control
// session. The two admin sessions exist precisely so their roles are not fixed:
// when an apply fails while a PAUSE is still blocking the control session, the
// emergency release must not queue behind that very PAUSE, so it runs on the
// lane that is free. RESUME on any admin connection cancels the pause.
func (c *Client) ForceResume(ctx context.Context) error {
	return resumeVia(ctx, c.observe)
}

func resumeVia(ctx context.Context, s *session) error {
	err := s.exec(ctx, "RESUME")
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "not paused") {
		return nil
	}
	return err
}

// Reload asks PgBouncer to re-read its configuration files.
func (c *Client) Reload(ctx context.Context) error {
	return c.control.exec(ctx, "RELOAD")
}

// ShowClients lists current client connections via the observe session.
func (c *Client) ShowClients(ctx context.Context) ([]ShowClient, error) {
	rows, release, err := c.observe.query(ctx, "SHOW CLIENTS")
	if err != nil {
		return nil, err
	}
	defer release()

	// SHOW CLIENTS columns vary across PgBouncer versions, so fields are
	// resolved by name instead of position.
	index := map[string]int{}
	for i, fd := range rows.FieldDescriptions() {
		index[string(fd.Name)] = i
	}
	if _, ok := index["id"]; !ok {
		return nil, fmt.Errorf("SHOW CLIENTS has no id column; KILL_CLIENT requires PgBouncer with client ids")
	}

	var clients []ShowClient
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		client := ShowClient{
			ID:       asInt64(values[index["id"]]),
			State:    asString(values, index, "state"),
			Database: asString(values, index, "database"),
			User:     asString(values, index, "user"),
			Addr:     asString(values, index, "addr"),
		}
		clients = append(clients, client)
	}
	return clients, rows.Err()
}

// KillClient terminates one client connection by its SHOW CLIENTS id, using
// the observe session so an in-flight PAUSE is never disturbed.
func (c *Client) KillClient(ctx context.Context, id int64) error {
	return c.observe.exec(ctx, fmt.Sprintf("KILL_CLIENT %d", id))
}

// Database is one SHOW DATABASES row reduced to the connection-load fields the
// agent reports as status. Fields are resolved by column name because SHOW
// DATABASES layout varies across PgBouncer versions.
type Database struct {
	Name                     string
	Host                     string
	Port                     int
	CurrentConnections       int
	CurrentClientConnections int
}

// ShowDatabases lists configured databases with their live connection counts
// via the observe session.
func (c *Client) ShowDatabases(ctx context.Context) ([]Database, error) {
	rows, release, err := c.observe.query(ctx, "SHOW DATABASES")
	if err != nil {
		return nil, err
	}
	defer release()

	index := map[string]int{}
	for i, fd := range rows.FieldDescriptions() {
		index[string(fd.Name)] = i
	}
	var databases []Database
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		databases = append(databases, Database{
			Name:                     asString(values, index, "name"),
			Host:                     asString(values, index, "host"),
			Port:                     int(asInt64(valueAt(values, index, "port"))),
			CurrentConnections:       int(asInt64(valueAt(values, index, "current_connections"))),
			CurrentClientConnections: int(asInt64(valueAt(values, index, "current_client_connections"))),
		})
	}
	return databases, rows.Err()
}

// valueAt returns the raw column value or nil when the column is absent.
func valueAt(values []any, index map[string]int, name string) any {
	if i, ok := index[name]; ok {
		return values[i]
	}
	return nil
}

// Kill issues a bare KILL: PgBouncer immediately drops every client and server
// connection on all databases except the admin database. It is the force lever
// when a graceful pause will not finish in time — the admin exclusion means the
// agent's own control and observe sessions survive it. Runs on the observe
// session so a blocking PAUSE on the control session is not in the way.
func (c *Client) Kill(ctx context.Context) error {
	return c.observe.exec(ctx, "KILL")
}

// SupportsKillClient reports whether the running PgBouncer is new enough for
// KILL_CLIENT (>= 1.24). Detection failures return true: attempting KILL_CLIENT
// on an older pooler only produces a per-client error the sweep already
// tolerates, whereas a false negative would needlessly drop waiting clients.
func (c *Client) SupportsKillClient(ctx context.Context) bool {
	major, minor, _, err := c.Version(ctx)
	if err != nil {
		return true
	}
	return killClientSupported(major, minor)
}

// killClientSupported is the pure version comparison behind SupportsKillClient.
func killClientSupported(major, minor int) bool {
	if major != KillClientMinMajor {
		return major > KillClientMinMajor
	}
	return minor >= KillClientMinMinor
}

// Version returns the running PgBouncer version, parsed from SHOW VERSION and
// cached after the first success (the binary does not change under a live
// process; a restart into a new version is absorbed on the next reconnect).
func (c *Client) Version(ctx context.Context) (int, int, string, error) {
	c.versionMu.Lock()
	defer c.versionMu.Unlock()
	if c.versionKnown {
		return c.versionMajor, c.versionMinor, c.versionRaw, nil
	}

	rows, release, err := c.observe.query(ctx, "SHOW VERSION")
	if err != nil {
		return 0, 0, "", err
	}
	var raw string
	if rows.Next() {
		values, err := rows.Values()
		if err != nil {
			release()
			return 0, 0, "", err
		}
		if len(values) > 0 && values[0] != nil {
			raw = fmt.Sprintf("%v", values[0])
		}
	}
	rowsErr := rows.Err()
	release()
	if rowsErr != nil {
		return 0, 0, "", rowsErr
	}

	match := versionRe.FindStringSubmatch(raw)
	if match == nil {
		return 0, 0, raw, fmt.Errorf("SHOW VERSION returned %q with no parseable version", raw)
	}
	major, _ := strconv.Atoi(match[1])
	minor, _ := strconv.Atoi(match[2])
	c.versionKnown = true
	c.versionMajor = major
	c.versionMinor = minor
	c.versionRaw = raw
	return major, minor, raw, nil
}

// Close tears down both sessions.
func (c *Client) Close() {
	c.control.close()
	c.observe.close()
}

func asString(values []any, index map[string]int, name string) string {
	i, ok := index[name]
	if !ok || values[i] == nil {
		return ""
	}
	return fmt.Sprintf("%v", values[i])
}

// asInt64 tolerates the type variance of admin-console results: depending on
// PgBouncer version and protocol mode the id column may decode as an integer
// or arrive as text.
func asInt64(value any) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case int32:
		return int64(v)
	case int:
		return int64(v)
	case string:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			return parsed
		}
		return -1
	default:
		return -1
	}
}

// session is one persistent admin connection with lazy connect, broken-conn
// replacement, and periodic refresh so PgBouncer restarts are absorbed.
//
// useMu serializes command execution because a pgx connection must not be
// used concurrently. A blocking PAUSE therefore owns its session for the
// whole drain; pings treat a busy session as alive instead of queueing
// behind it.
type session struct {
	cfg         Config
	useMu       sync.Mutex
	mu          sync.Mutex
	conn        *pgx.Conn
	connectedAt time.Time
}

func newSession(cfg Config) *session {
	return &session{cfg: cfg}
}

// acquire returns a live connection, dialing a fresh one when the session is
// empty, expired, or was closed by a previous failure.
func (s *session) acquire(ctx context.Context) (*pgx.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil && !s.conn.IsClosed() && time.Since(s.connectedAt) < s.cfg.SessionRefresh {
		return s.conn, nil
	}
	if s.conn != nil && !s.conn.IsClosed() {
		_ = s.conn.Close(ctx)
	}
	dialCtx, cancel := context.WithTimeout(ctx, s.cfg.ConnectTimeout)
	defer cancel()
	conn, err := pgx.Connect(dialCtx, s.cfg.connString())
	if err != nil {
		s.conn = nil
		return nil, err
	}
	s.conn = conn
	s.connectedAt = time.Now()
	return conn, nil
}

// exec runs an admin command, retrying once on a fresh connection when the
// current one turns out to be dead. One retry keeps failover-window latency
// bounded while still absorbing routine session expiry.
func (s *session) exec(ctx context.Context, command string) error {
	s.useMu.Lock()
	defer s.useMu.Unlock()
	return s.execLocked(ctx, command)
}

func (s *session) execLocked(ctx context.Context, command string) error {
	for attempt := 0; ; attempt++ {
		conn, err := s.acquire(ctx)
		if err != nil {
			return err
		}
		if _, err = conn.Exec(ctx, command); err == nil {
			return nil
		}
		s.drop(conn)
		if attempt > 0 || ctx.Err() != nil || !isConnBroken(err) {
			return err
		}
	}
}

// query holds the usage lock until release (rows closed) is called, since the
// connection stays busy while rows are being read.
func (s *session) query(ctx context.Context, command string) (pgx.Rows, func(), error) {
	s.useMu.Lock()
	conn, err := s.acquire(ctx)
	if err != nil {
		s.useMu.Unlock()
		return nil, nil, err
	}
	rows, err := conn.Query(ctx, command)
	if err != nil {
		s.drop(conn)
		s.useMu.Unlock()
		return nil, nil, err
	}
	release := func() {
		rows.Close()
		s.useMu.Unlock()
	}
	return rows, release, nil
}

// ping verifies the session end to end. A session busy running a command
// (for example a blocking PAUSE) is alive by definition, so ping does not
// queue behind it.
func (s *session) ping(ctx context.Context) error {
	if !s.useMu.TryLock() {
		return nil
	}
	defer s.useMu.Unlock()
	return s.execLocked(ctx, "SHOW VERSION")
}

// drop discards conn if it is still the current session connection, so a
// concurrent acquire cannot close a newer connection by accident.
func (s *session) drop(conn *pgx.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == conn {
		s.conn = nil
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(ctx)
	}()
}

func (s *session) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.conn.Close(ctx)
		s.conn = nil
	}
}

// isConnBroken distinguishes transport failures (worth one retry on a new
// connection) from command errors PgBouncer answered deliberately.
func isConnBroken(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{"conn closed", "broken pipe", "connection reset", "unexpected eof", "closed network connection"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}
