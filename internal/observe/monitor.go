// Direct backend checks per observed instance: reachable, read-only,
// recovery, server identity, latency. Health facts only — whether a host
// stays in a list is control's call.
package observe

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// DefaultMonitorWorkersPerCR bounds one CR's direct-monitor lane. The global
// reconcile worker limit bounds how many such lanes run at once.
const DefaultMonitorWorkersPerCR = 10

// One pooled monitor connection serves this many probes before it is closed
// and re-dialed, and never outlives the age cap. Count-based reuse adapts to
// cadence: ten probes is one second of a fast window but a hundred seconds
// of steady state. The age cap forces periodic DNS re-resolution and
// credential pickup even for rarely probed members.
const (
	DefaultMonitorConnReuse    = 10
	DefaultMonitorConnLifetime = 10 * time.Minute
)

// HostChecks is the real HostMonitor: it dials every given endpoint
// concurrently and records per-host facts.
type HostChecks struct {
	Client client.Client
	// Timeout bounds one per-host check — an operator flag
	// (--monitor-timeout), common to every CR; zero means the default.
	Timeout time.Duration
	// Workers bounds direct checks inside one CR's monitor lane. Zero keeps
	// DefaultMonitorWorkersPerCR; the manager's --workers separately bounds
	// the number of CR lanes that can run together.
	Workers int
	// ReuseCount is how many probes one pooled connection serves before a
	// reconnect (--monitor-conn-reuse); zero means the default.
	ReuseCount int
	// MaxLifetime is the pooled connection age cap
	// (--monitor-conn-lifetime); zero means the default.
	MaxLifetime time.Duration
	// Pool keeps probe connections alive across observation passes. A nil
	// pool dials fresh for every probe.
	Pool *ProbePool
	// MetadataFuncPreparedInterval, MetadataFuncWindowInterval, and
	// MetadataFuncIdleInterval pace the fast-switchover metadata check that
	// rides the monitor pass on a pooled source-cluster wire
	// (--metadata-func-*-interval); zero keeps the defaults.
	MetadataFuncPreparedInterval time.Duration
	MetadataFuncWindowInterval   time.Duration
	MetadataFuncIdleInterval     time.Duration
	// dial and now are test seams; nil uses pgx.Connect and time.Now.
	dial func(ctx context.Context, dsn string) (probeConn, error)
	now  func() time.Time
}

// The metadata check cadence per blue/green phase: one second while a
// deployment is being prepared or served, one minute at rest.
const (
	DefaultMetadataFuncPreparedInterval = time.Second
	DefaultMetadataFuncWindowInterval   = time.Second
	DefaultMetadataFuncIdleInterval     = time.Minute
)

// probeConn is the slice of *pgx.Conn the monitor uses; tests fake it.
type probeConn interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Close(ctx context.Context) error
}

// ProbePool holds live monitor connections. It exists once per operator
// process; entries are keyed per CR and member so same-named instances in
// different clusters never share a wire.
type ProbePool struct {
	mu    sync.Mutex
	conns map[poolKey]*pooledConn
	// metadataAt paces the per-CR metadata check without a CR status field:
	// a restart merely re-checks once early, which is harmless.
	metadataAt map[string]time.Time
}

func NewProbePool() *ProbePool {
	return &ProbePool{conns: map[poolKey]*pooledConn{}}
}

type poolKey struct {
	cr       string
	endpoint string
	port     int32
}

// ProbeTarget names one pooled wire: the dialed endpoint and port. The
// retained set Observe assembles after all probe rounds is expressed in
// these, never in member labels — labels can share and swap endpoints.
type ProbeTarget struct {
	Endpoint string
	Port     int32
}

// pooledConn serializes probes of one member: a concurrent lane waits on the
// entry lock rather than interleave queries on one wire.
type pooledConn struct {
	mu          sync.Mutex
	conn        probeConn
	uses        int
	connectedAt time.Time
}

// close must run under the entry lock.
func (c *pooledConn) close() {
	if c.conn != nil {
		_ = c.conn.Close(context.Background())
		c.conn = nil
	}
	c.uses = 0
}

func (p *ProbePool) entry(cr, endpoint string, port int32) *pooledConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := poolKey{cr: cr, endpoint: endpoint, port: port}
	entry, ok := p.conns[key]
	if !ok {
		entry = &pooledConn{}
		p.conns[key] = entry
	}
	return entry
}

// prune closes this CR's wires that are outside the retained target set.
// Observe calls it once per pass, after every probe round, with the union of
// source targets, the whole green plan, freshly verified IPs, and the
// metadata endpoint — never from inside a single Check call, whose partial
// target view would close the other rounds' wires.
func (p *ProbePool) prune(cr string, retained map[ProbeTarget]bool) {
	p.mu.Lock()
	var stale []*pooledConn
	for key, entry := range p.conns {
		if key.cr != cr {
			continue
		}
		if retained[ProbeTarget{Endpoint: key.endpoint, Port: key.port}] {
			continue
		}
		stale = append(stale, entry)
		delete(p.conns, key)
	}
	p.mu.Unlock()
	for _, entry := range stale {
		entry.mu.Lock()
		entry.close()
		entry.mu.Unlock()
	}
}

// Forget closes everything a deleted CR owned, including its metadata pacing
// record. The runtime NotFound boundary calls this; without it the entries
// would outlive the CR until operator restart.
func (p *ProbePool) Forget(cr string) {
	p.mu.Lock()
	var stale []*pooledConn
	for key, entry := range p.conns {
		if key.cr != cr {
			continue
		}
		stale = append(stale, entry)
		delete(p.conns, key)
	}
	delete(p.metadataAt, cr)
	p.mu.Unlock()
	for _, entry := range stale {
		entry.mu.Lock()
		entry.close()
		entry.mu.Unlock()
	}
}

// Check dials each instance endpoint once. A failed dial is a fact
// (Reachable=false plus the error), never an aborted observation. Check is a
// pure probe: pool pruning and the metadata check belong to Observe's
// assembly point, because one Check call sees only its own round's targets.
func (m HostChecks) Check(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoints map[string]string, port int32) MonitorObservation {
	out := MonitorObservation{Ran: true, Hosts: map[string]HostCheck{}}
	if len(endpoints) == 0 {
		return out
	}

	username, password, err := m.credentials(ctx, cr)
	if err != nil {
		for name := range endpoints {
			out.Hosts[name] = HostCheck{Err: err.Error()}
		}
		return out
	}

	timeout := m.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}

	workers := monitorWorkerCount(m.Workers, len(endpoints))
	tasks := make(chan monitorTask)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range tasks {
				check := m.checkOne(ctx, cr, task.name, task.endpoint, port, username, password, timeout)
				mu.Lock()
				out.Hosts[task.name] = check
				mu.Unlock()
			}
		}()
	}
	for name, endpoint := range endpoints {
		tasks <- monitorTask{name: name, endpoint: endpoint}
	}
	close(tasks)
	wg.Wait()
	return out
}

type monitorTask struct {
	name     string
	endpoint string
}

// expectedIdentityFor maps a monitor target key to its identity expectation.
// "cluster:" keys probe an Aurora cluster DNS name whose answering instance
// is the observation itself, so they carry no expectation.
func expectedIdentityFor(name string) string {
	if strings.HasPrefix(name, "cluster:") {
		return ""
	}
	return name
}

func monitorWorkerCount(configured, targets int) int {
	if targets <= 0 {
		return 0
	}
	if configured <= 0 {
		configured = DefaultMonitorWorkersPerCR
	}
	if configured > targets {
		return targets
	}
	return configured
}

func crKey(cr *v1alpha1.PgBouncerAurora) string {
	return cr.Namespace + "/" + cr.Name
}

// PruneProbes applies the pass-wide retained set Observe assembled. A nil
// pool has nothing to prune.
func (m HostChecks) PruneProbes(cr *v1alpha1.PgBouncerAurora, retained map[ProbeTarget]bool) {
	if m.Pool == nil {
		return
	}
	m.Pool.prune(crKey(cr), retained)
}

// ForgetProbes is the CR-deletion boundary: the runtime calls it on NotFound
// so a deleted CR's wires and pacing record do not outlive it.
func (m HostChecks) ForgetProbes(namespace, name string) {
	if m.Pool == nil {
		return
	}
	m.Pool.Forget(namespace + "/" + name)
}

func (m HostChecks) metadataFuncInterval(cr *v1alpha1.PgBouncerAurora) time.Duration {
	interval, fallback := time.Duration(0), time.Duration(0)
	switch phase := cr.Status.BlueGreen.Phase; {
	case phase == "" || phase == v1alpha1.BlueGreenPrepared || phase == v1alpha1.BlueGreenCompleted:
		if cr.Status.BlueGreen.DeploymentIdentifier == "" {
			interval, fallback = m.MetadataFuncIdleInterval, DefaultMetadataFuncIdleInterval
		} else {
			interval, fallback = m.MetadataFuncPreparedInterval, DefaultMetadataFuncPreparedInterval
		}
	default:
		interval, fallback = m.MetadataFuncWindowInterval, DefaultMetadataFuncWindowInterval
	}
	if interval > 0 {
		return interval
	}
	return fallback
}

// CheckMetadataFunc runs the fast-switchover metadata check on the pooled
// source cluster wire when the per-phase cadence elapsed; nil means not due.
// The source monitor path is its only caller — one producer per pass. The
// pool's pacing map is process-local: a restart merely re-checks once early.
func (m HostChecks) CheckMetadataFunc(ctx context.Context, cr *v1alpha1.PgBouncerAurora) *MetadataFuncCheck {
	if m.Pool == nil {
		return nil
	}
	spec := cr.Spec.Discovery
	endpoint := ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain)
	if endpoint == "" {
		return nil
	}
	interval := m.metadataFuncInterval(cr)
	key := crKey(cr)
	now := m.clock()
	m.Pool.mu.Lock()
	if m.Pool.metadataAt == nil {
		m.Pool.metadataAt = map[string]time.Time{}
	}
	last, seen := m.Pool.metadataAt[key]
	if seen && now.Sub(last) < interval {
		m.Pool.mu.Unlock()
		return nil
	}
	m.Pool.metadataAt[key] = now
	m.Pool.mu.Unlock()

	username, password, err := m.credentials(ctx, cr)
	if err != nil {
		return &MetadataFuncCheck{Checked: true, Err: err.Error()}
	}
	timeout := m.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	port := spec.Port
	if port <= 0 {
		port = 5432
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dsn := discoveryDSN(cr, endpoint, port, username, password, timeout)
	entry := m.Pool.entry(key, endpoint, port)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	reused := entry.conn != nil &&
		entry.uses < m.reuseLimit() && now.Sub(entry.connectedAt) < m.connLifetime()
	if !reused {
		entry.close()
		if err := m.redial(dialCtx, entry, dsn); err != nil {
			return &MetadataFuncCheck{Checked: true, Err: err.Error()}
		}
	}
	check := checkMetadataFunc(dialCtx, entry.conn)
	if check.Err != "" && reused {
		entry.close()
		if err := m.redial(dialCtx, entry, dsn); err != nil {
			return &MetadataFuncCheck{Checked: true, Err: err.Error()}
		}
		check = checkMetadataFunc(dialCtx, entry.conn)
	}
	if check.Err != "" {
		entry.close()
	} else {
		entry.uses++
	}
	return &check
}

func (m HostChecks) checkOne(ctx context.Context, cr *v1alpha1.PgBouncerAurora, name, endpoint string, port int32, username, password string, timeout time.Duration) HostCheck {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	expectedIdentity := expectedIdentityFor(name)
	dsn := discoveryDSN(cr, endpoint, port, username, password, timeout)
	started := m.clock()

	if m.Pool == nil {
		conn, err := m.connect(dialCtx, dsn)
		if err != nil {
			return HostCheck{Err: err.Error()}
		}
		defer conn.Close(context.Background())
		return probeHost(dialCtx, conn, expectedIdentity, started)
	}

	entry := m.Pool.entry(crKey(cr), endpoint, port)
	entry.mu.Lock()
	defer entry.mu.Unlock()

	reused := entry.conn != nil &&
		entry.uses < m.reuseLimit() && started.Sub(entry.connectedAt) < m.connLifetime()
	if !reused {
		entry.close()
		if err := m.redial(dialCtx, entry, dsn); err != nil {
			return HostCheck{Err: err.Error()}
		}
	}
	check := probeHost(dialCtx, entry.conn, expectedIdentity, started)
	if !check.Reachable && reused {
		// A reused wire may be stale — broken, or silently re-pointed at
		// another instance. One fresh dial decides whether the member or
		// the wire failed.
		entry.close()
		if err := m.redial(dialCtx, entry, dsn); err != nil {
			return HostCheck{Err: err.Error()}
		}
		check = probeHost(dialCtx, entry.conn, expectedIdentity, started)
	}
	if check.Reachable {
		entry.uses++
	} else {
		// Only a successful observation keeps a pooled wire.
		entry.close()
	}
	return check
}

// redial must run under the entry lock.
func (m HostChecks) redial(ctx context.Context, entry *pooledConn, dsn string) error {
	conn, err := m.connect(ctx, dsn)
	if err != nil {
		return err
	}
	entry.conn = conn
	entry.connectedAt = m.clock()
	return nil
}

func (m HostChecks) connect(ctx context.Context, dsn string) (probeConn, error) {
	if m.dial != nil {
		return m.dial(ctx, dsn)
	}
	return pgx.Connect(ctx, dsn)
}

func (m HostChecks) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

func (m HostChecks) reuseLimit() int {
	if m.ReuseCount > 0 {
		return m.ReuseCount
	}
	return DefaultMonitorConnReuse
}

func (m HostChecks) connLifetime() time.Duration {
	if m.MaxLifetime > 0 {
		return m.MaxLifetime
	}
	return DefaultMonitorConnLifetime
}

func probeHost(ctx context.Context, conn probeConn, expectedIdentity string, started time.Time) HostCheck {
	var inRecovery bool
	var readOnly string
	var identity string
	var address string
	var serverPort int32
	err := conn.QueryRow(ctx,
		"SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), aurora_db_instance_identifier(), coalesce(host(inet_server_addr()), ''), inet_server_port()",
	).Scan(&inRecovery, &readOnly, &identity, &address, &serverPort)
	latency := time.Since(started)
	return hostCheckFromProbe(expectedIdentity, inRecovery, readOnly, identity, address, serverPort, latency, err)
}

// hostCheckFromProbe accepts a monitor fact only when the entire role/identity
// query succeeded and the answering Aurora instance is the member requested by
// control. A TCP connection alone is not health or role evidence.
func hostCheckFromProbe(expectedIdentity string, inRecovery bool, readOnly, identity, address string, serverPort int32, latency time.Duration, queryErr error) HostCheck {
	if queryErr != nil {
		return HostCheck{Err: fmt.Sprintf("probe query: %v", queryErr)}
	}
	if expectedIdentity != "" && identity != expectedIdentity {
		// Typed, with the observed identity preserved: consumers must never
		// parse this error string to learn what answered.
		return HostCheck{
			Err:              fmt.Sprintf("probe identity mismatch: expected %s, got %s", expectedIdentity, identity),
			IdentityMismatch: true,
			Identity:         identity,
		}
	}
	return HostCheck{
		Reachable:     true,
		InRecovery:    inRecovery,
		ReadOnly:      strings.EqualFold(readOnly, "on"),
		Identity:      identity,
		Address:       address,
		Port:          serverPort,
		LatencyMillis: latency.Milliseconds(),
	}
}

func (m HostChecks) credentials(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (string, string, error) {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Spec.Secrets.Manager}
	if err := m.Client.Get(ctx, key, secret); err != nil {
		return "", "", fmt.Errorf("manager secret %s: %w", key.Name, err)
	}
	username := strings.TrimSpace(string(secret.Data[SecretKeyDiscoveryUsername]))
	password := string(secret.Data[SecretKeyDiscoveryPassword])
	if username == "" {
		return "", "", fmt.Errorf("manager secret %s: %s is empty", key.Name, SecretKeyDiscoveryUsername)
	}
	return username, password, nil
}
