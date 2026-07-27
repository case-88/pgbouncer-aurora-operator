// Shared PostgreSQL connection materials. Discovery and metadata checks dial
// fresh connections; only direct monitor probes reuse the process-scoped pool.
package observe

import (
	"context"
	"errors"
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

// Manager secret keys for the discovery/monitor DB login.
const (
	SecretKeyDiscoveryUsername = "discovery_username"
	SecretKeyDiscoveryPassword = "discovery_password"
)

// A pooled wire serves this many probes before reconnect and never outlives
// the age cap. This bounds stale DNS and credential reuse.
const (
	DefaultMonitorConnReuse    = 10
	DefaultMonitorConnLifetime = 10 * time.Minute
)

type rowScanner interface {
	Scan(dest ...any) error
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) rowScanner
}

type rowsScanner interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close()
}

type probeConn interface {
	rowQuerier
	Close(ctx context.Context) error
}

type postgresConn interface {
	probeConn
	Query(ctx context.Context, sql string, args ...any) (rowsScanner, error)
}

type pgxConn struct {
	conn *pgx.Conn
}

func (c pgxConn) QueryRow(ctx context.Context, sql string, args ...any) rowScanner {
	return c.conn.QueryRow(ctx, sql, args...)
}

func (c pgxConn) Query(ctx context.Context, sql string, args ...any) (rowsScanner, error) {
	return c.conn.Query(ctx, sql, args...)
}

func (c pgxConn) Close(ctx context.Context) error {
	return c.conn.Close(ctx)
}

func dial(ctx context.Context, dsn string) (postgresConn, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return pgxConn{conn: conn}, nil
}

func rowNotFound(err error) bool {
	return errors.Is(err, pgx.ErrNoRows)
}

func managerCredentials(kube client.Client, ctx context.Context, cr *v1alpha1.PgBouncerAurora) (string, string, error) {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Spec.Secrets.Manager}
	if err := kube.Get(ctx, key, secret); err != nil {
		return "", "", fmt.Errorf("manager secret %s: %w", key.Name, err)
	}
	username := strings.TrimSpace(string(secret.Data[SecretKeyDiscoveryUsername]))
	password := string(secret.Data[SecretKeyDiscoveryPassword])
	if username == "" {
		return "", "", fmt.Errorf("manager secret %s: %s is empty", key.Name, SecretKeyDiscoveryUsername)
	}
	return username, password, nil
}

func crKey(cr *v1alpha1.PgBouncerAurora) string {
	return cr.Namespace + "/" + cr.Name
}

func discoveryDSN(cr *v1alpha1.PgBouncerAurora, endpoint string, port int32, username, password string, timeout time.Duration) string {
	database := cr.Spec.Discovery.Database
	if database == "" {
		database = "postgres"
	}
	sslMode := cr.Spec.Discovery.SSLMode
	if sslMode == "" {
		sslMode = "require"
	}
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s connect_timeout=%d",
		endpoint, port, username, password, database, sslMode, int(timeout.Seconds())+1,
	)
}

// ClusterEndpoint composes one Aurora cluster DNS name ("cluster" or
// "cluster-ro").
func ClusterEndpoint(clusterName, kind, endpointDomain string) string {
	clusterName = strings.TrimSpace(clusterName)
	endpointDomain = strings.TrimSpace(endpointDomain)
	if clusterName == "" || endpointDomain == "" {
		return ""
	}
	return clusterName + "." + kind + "-" + endpointDomain
}

func instanceEndpoint(name, domain string) string {
	name = strings.TrimSpace(name)
	domain = strings.TrimSpace(domain)
	if name == "" || domain == "" {
		return name
	}
	return name + "." + domain
}

// ProbePool holds direct-monitor connections. Entries are keyed by CR and
// endpoint coordinate, so labels can change without replacing a wire.
type ProbePool struct {
	mu          sync.Mutex
	conns       map[poolKey]*pooledConn
	owners      map[types.UID]types.NamespacedName
	reuseCount  int
	maxLifetime time.Duration
	dial        func(context.Context, string) (probeConn, error)
	now         func() time.Time
}

// NewProbePool creates an empty UID-scoped direct-monitor wire registry.
func NewProbePool(reuseCount int, maxLifetime time.Duration) *ProbePool {
	return &ProbePool{
		conns:       map[poolKey]*pooledConn{},
		owners:      map[types.UID]types.NamespacedName{},
		reuseCount:  reuseCount,
		maxLifetime: maxLifetime,
	}
}

type poolKey struct {
	uid      types.UID
	endpoint string
	port     int32
}

// ProbeTarget names one pooled wire. Labels can share and swap endpoints, so
// retained sets use coordinates rather than member names.
type ProbeTarget struct {
	Endpoint string
	Port     int32
}

type pooledConn struct {
	mu          sync.Mutex
	conn        probeConn
	uses        int
	connectedAt time.Time
	identity    string
}

// close must run under the entry lock.
func (c *pooledConn) close() {
	if c.conn != nil {
		_ = c.conn.Close(context.Background())
		c.conn = nil
	}
	c.uses = 0
	c.identity = ""
}

// entry returns the one wire lock for a physical UID+endpoint+port target.
func (p *ProbePool) entry(uid types.UID, owner types.NamespacedName, endpoint string, port int32) *pooledConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := poolKey{uid: uid, endpoint: endpoint, port: port}
	entry, ok := p.conns[key]
	if !ok {
		entry = &pooledConn{}
		p.conns[key] = entry
	}
	p.owners[uid] = owner
	return entry
}

// prune closes wires removed from one UID's current observation plan.
func (p *ProbePool) prune(uid types.UID, retained map[ProbeTarget]bool) {
	p.mu.Lock()
	var stale []*pooledConn
	for key, entry := range p.conns {
		if key.uid != uid {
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

// Forget closes every monitor wire owned by one CR UID.
func (p *ProbePool) Forget(uid types.UID) {
	p.mu.Lock()
	var stale []*pooledConn
	for key, entry := range p.conns {
		if key.uid != uid {
			continue
		}
		stale = append(stale, entry)
		delete(p.conns, key)
	}
	delete(p.owners, uid)
	p.mu.Unlock()
	for _, entry := range stale {
		entry.mu.Lock()
		entry.close()
		entry.mu.Unlock()
	}
}

// redial replaces one locked pooled wire with a fresh PostgreSQL connection.
func (p *ProbePool) redial(ctx context.Context, entry *pooledConn, dsn string) error {
	conn, err := p.connect(ctx, dsn)
	if err != nil {
		return err
	}
	entry.conn = conn
	entry.connectedAt = p.clock()
	return nil
}

func (p *ProbePool) connect(ctx context.Context, dsn string) (probeConn, error) {
	if p.dial != nil {
		return p.dial(ctx, dsn)
	}
	return dial(ctx, dsn)
}

func (p *ProbePool) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

func (p *ProbePool) reuseLimit() int {
	if p.reuseCount > 0 {
		return p.reuseCount
	}
	return DefaultMonitorConnReuse
}

func (p *ProbePool) connLifetime() time.Duration {
	if p.maxLifetime > 0 {
		return p.maxLifetime
	}
	return DefaultMonitorConnLifetime
}

func (m HostChecks) connect(ctx context.Context, dsn string) (probeConn, error) {
	if m.dial != nil {
		return m.dial(ctx, dsn)
	}
	return dial(ctx, dsn)
}

func (m HostChecks) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}
