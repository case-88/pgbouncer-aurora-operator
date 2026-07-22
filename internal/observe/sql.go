// SQL discovery: aurora_replica_status() against the configured endpoints.
// Returns rows plus the server identity that answered — never promotes a
// first success to absolute truth.
package observe

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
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

// masterSessionID marks the writer row in aurora_replica_status().
const masterSessionID = "MASTER_SESSION_ID"

// The fast-switchover metadata function. Its presence is a
// capability — some Aurora PG minors ship it and AWS can add it in a
// patch, so the code checks existence instead of hard-coding versions.
const (
	switchoverFunction   = "pg_catalog.get_blue_green_fast_switchover_metadata"
	switchoverRoleTarget = "BLUE_GREEN_DEPLOYMENT_TARGET"
)

// staleReplicaRow drops rows aurora_replica_status keeps for instances
// that stopped reporting (a failed-over old writer lingers for a while).
// Five minutes matches the AWS wrapper's topology filter and Aurora's own
// replica-lag tolerance; membership eviction is health's job, so this only
// guards discovery input freshness.
const staleReplicaRow = 300 * time.Second

// SQLDiscovery is the real SQLDiscoverer: it reads the manager secret,
// composes Aurora's cluster endpoints, dials them in order, and parses the
// replica status.
type SQLDiscovery struct {
	Client client.Client
	// Timeout bounds one discovery attempt — an operator flag
	// (--discovery-timeout), common to every CR; zero means the default.
	Timeout time.Duration
}

// replicaRow is one aurora_replica_status() row.
type replicaRow struct {
	ServerID   string
	SessionID  string
	LastUpdate time.Time
}

type replicaRowScanner interface {
	Scan(dest ...any) error
}

// REVIEWED: Aurora reports NULL for the row local to the answering instance.
// Preserve that row as an observation without a freshness timestamp.
func scanReplicaRow(scanner replicaRowScanner) (replicaRow, error) {
	var row replicaRow
	var lastUpdate pgtype.Timestamptz
	if err := scanner.Scan(&row.ServerID, &row.SessionID, &lastUpdate); err != nil {
		return replicaRow{}, err
	}
	if lastUpdate.Valid {
		row.LastUpdate = lastUpdate.Time
	}
	return row, nil
}

// Discover connects to the first answering endpoint and returns the
// parsed topology. Every failure is a fact in the observation.
func (d SQLDiscovery) Discover(ctx context.Context, cr *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	out := DiscoveryObservation{Ran: true}

	username, password, err := d.credentials(ctx, cr)
	if err != nil {
		out.Err = err.Error()
		return out
	}

	timeout := d.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	port := cr.Spec.Discovery.Port
	if port <= 0 {
		port = 5432
	}

	endpoints := discoveryEndpoints(cr.Spec.Discovery)

	var lastErr error
	for _, endpoint := range endpoints {
		rows, identity, metadataFunc, err := d.query(ctx, cr, endpoint, port, username, password, timeout, true)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", endpoint, err)
			continue
		}
		parsed := parseReplicaRows(rows, identity, cr.Spec.Discovery.EndpointDomain, port, time.Now())
		parsed.Endpoint = endpoint
		parsed.ServerIdentity = identity
		parsed.MetadataFunc = metadataFunc
		return parsed
	}
	if lastErr != nil {
		out.Err = lastErr.Error()
	} else {
		out.Err = "no discovery endpoint configured"
	}
	return out
}

// DiscoverTarget reads only topology from the RDS-supplied target cluster
// endpoints. Member endpoints and roles still come from SQL; metadataFunc is
// intentionally not executed on the target connection.
func (d SQLDiscovery) DiscoverTarget(ctx context.Context, cr *v1alpha1.PgBouncerAurora, target TargetDiscoveryTarget) DiscoveryObservation {
	out := DiscoveryObservation{Ran: true, DeploymentIdentifier: target.DeploymentIdentifier}
	username, password, err := d.credentials(ctx, cr)
	if err != nil {
		out.Err = err.Error()
		return out
	}
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	dialPort := target.Port
	if dialPort <= 0 {
		dialPort = cr.Spec.Discovery.Port
	}
	if dialPort <= 0 {
		dialPort = 5432
	}
	memberPort := cr.Spec.Discovery.Port
	if memberPort <= 0 {
		memberPort = dialPort
	}

	var lastErr error
	for _, endpoint := range targetDiscoveryEndpoints(target) {
		rows, identity, _, err := d.query(ctx, cr, endpoint, dialPort, username, password, timeout, false)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", endpoint, err)
			continue
		}
		parsed := parseReplicaRows(rows, identity, cr.Spec.Discovery.EndpointDomain, memberPort, time.Now())
		parsed.DeploymentIdentifier = target.DeploymentIdentifier
		parsed.Endpoint = endpoint
		parsed.ServerIdentity = identity
		return parsed
	}
	if lastErr != nil {
		out.Err = lastErr.Error()
	} else {
		out.Err = "no target discovery endpoint configured"
	}
	return out
}

func targetDiscoveryEndpoints(target TargetDiscoveryTarget) []string {
	seen := map[string]bool{}
	var endpoints []string
	for _, endpoint := range []string{target.WriterEndpoint, target.ReaderEndpoint} {
		endpoint = strings.TrimSpace(endpoint)
		if endpoint == "" || seen[endpoint] {
			continue
		}
		seen[endpoint] = true
		endpoints = append(endpoints, endpoint)
	}
	return endpoints
}

func (d SQLDiscovery) credentials(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (string, string, error) {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Spec.Secrets.Manager}
	if err := d.Client.Get(ctx, key, secret); err != nil {
		return "", "", fmt.Errorf("manager secret %s: %w", key.Name, err)
	}
	username := strings.TrimSpace(string(secret.Data[SecretKeyDiscoveryUsername]))
	password := string(secret.Data[SecretKeyDiscoveryPassword])
	if username == "" {
		return "", "", fmt.Errorf("manager secret %s: %s is empty", key.Name, SecretKeyDiscoveryUsername)
	}
	return username, password, nil
}

// query collects topology identity and replica rows from one connection. The
// source discovery optionally adds metadataFunc; target discovery never does.
func (d SQLDiscovery) query(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoint string, port int32, username, password string, timeout time.Duration, includeMetadataFunc bool) ([]replicaRow, string, MetadataFuncCheck, error) {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := pgx.Connect(dialCtx, discoveryDSN(cr, endpoint, port, username, password, timeout))
	if err != nil {
		return nil, "", MetadataFuncCheck{}, err
	}
	defer conn.Close(context.Background())

	var identity string
	if err := conn.QueryRow(dialCtx, "SELECT aurora_db_instance_identifier()").Scan(&identity); err != nil {
		return nil, "", MetadataFuncCheck{}, fmt.Errorf("identity: %w", err)
	}

	rows, err := conn.Query(dialCtx,
		"SELECT server_id, session_id, last_update_timestamp FROM aurora_replica_status()")
	if err != nil {
		return nil, "", MetadataFuncCheck{}, fmt.Errorf("replica status: %w", err)
	}
	defer rows.Close()

	var parsed []replicaRow
	for rows.Next() {
		row, err := scanReplicaRow(rows)
		if err != nil {
			return nil, "", MetadataFuncCheck{}, fmt.Errorf("scan replica row: %w", err)
		}
		parsed = append(parsed, row)
	}
	if err := rows.Err(); err != nil {
		return nil, "", MetadataFuncCheck{}, err
	}
	metadataFunc := MetadataFuncCheck{}
	if includeMetadataFunc {
		metadataFunc = d.checkMetadataFunc(dialCtx, conn)
	}
	return parsed, identity, metadataFunc, nil
}

// checkMetadataFunc runs the Aurora fast-switchover metadata function on the
// discovery connection. Failures are facts on the check, never discovery
// errors: the topology answer above stands on its own.
func (d SQLDiscovery) checkMetadataFunc(ctx context.Context, conn *pgx.Conn) MetadataFuncCheck {
	out := MetadataFuncCheck{Checked: true}
	if err := conn.QueryRow(ctx,
		"SELECT to_regproc($1) IS NOT NULL", switchoverFunction).Scan(&out.Capable); err != nil {
		out.Err = fmt.Sprintf("capability: %v", err)
		return out
	}
	if !out.Capable {
		return out
	}
	rows, err := conn.Query(ctx, "SELECT endpoint, port, role, status FROM "+switchoverFunction+"(null)")
	if err != nil {
		out.Err = fmt.Sprintf("metadata: %v", err)
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var endpoint *string
		var port *int32
		var role, status string
		if err := rows.Scan(&endpoint, &port, &role, &status); err != nil {
			out.Err = fmt.Sprintf("scan: %v", err)
			return out
		}
		// The TARGET (green) row carries the switchover state and the green
		// cluster endpoint — the primary bootstrap for target SQL discovery
		// (the RDS API answers the same facts only as the fallback).
		if role == switchoverRoleTarget {
			out.Status = status
			if endpoint != nil {
				out.TargetEndpoint = *endpoint
			}
			if port != nil {
				out.TargetPort = *port
			}
		}
	}
	if err := rows.Err(); err != nil {
		out.Err = err.Error()
	}
	return out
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

// parseReplicaRows turns the raw rows into a topology observation: the
// answering instance's MASTER_SESSION_ID row is the writer, every other fresh
// non-master row is a reader, and rows past the staleness cutoff are dropped.
// Aurora can transiently return two master rows while the old writer lingers.
// The local row has a NULL timestamp, so timestamp ordering is only a fallback
// when the endpoint answered from an instance that is not a master.
func parseReplicaRows(rows []replicaRow, answeringIdentity, domain string, port int32, now time.Time) DiscoveryObservation {
	out := DiscoveryObservation{
		Ran:       true,
		Endpoints: map[string]string{},
		Port:      port,
	}
	readers := map[string]bool{}
	var writer replicaRow
	hasWriter := false
	for _, row := range rows {
		if row.ServerID == "" {
			continue
		}
		if !row.LastUpdate.IsZero() && now.Sub(row.LastUpdate) > staleReplicaRow {
			continue
		}
		out.Endpoints[row.ServerID] = instanceEndpoint(row.ServerID, domain)
		if row.SessionID == masterSessionID {
			// REVIEWED: query identity is collected on the same connection as
			// aurora_replica_status(). A local master row is stronger than a
			// lingering remote master row with a non-NULL timestamp.
			if row.ServerID == answeringIdentity {
				writer = row
				hasWriter = true
				continue
			}
			if hasWriter && writer.ServerID == answeringIdentity {
				continue
			}
			if !hasWriter || row.LastUpdate.After(writer.LastUpdate) ||
				(row.LastUpdate.Equal(writer.LastUpdate) && row.ServerID < writer.ServerID) {
				writer = row
				hasWriter = true
			}
		} else {
			readers[row.ServerID] = true
		}
	}
	if hasWriter {
		out.Writer = writer.ServerID
		delete(readers, writer.ServerID)
	}
	for reader := range readers {
		out.Readers = append(out.Readers, reader)
	}
	sort.Strings(out.Readers)
	return out
}

// discoveryEndpoints constructs Aurora's two cluster DNS names from the
// cluster identifier and its endpoint suffix. Their order deliberately keeps
// the writer endpoint first, then tries the reader endpoint after a writer
// endpoint failure.
func discoveryEndpoints(spec v1alpha1.DiscoverySpec) []string {
	return []string{
		ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain),
		ClusterEndpoint(spec.ClusterName, "cluster-ro", spec.EndpointDomain),
	}
}

// ClusterEndpoint composes one Aurora cluster DNS name ("cluster" or
// "cluster-ro"). Control also probes the writer one during a blue/green
// window as identity-free completion evidence.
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
