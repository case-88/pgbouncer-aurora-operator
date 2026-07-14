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

// Source 0: the fast-switchover metadata function. Its presence is a
// capability — some Aurora PG minors ship it and AWS can add it in a
// patch, so the code checks existence instead of hard-coding versions.
const (
	switchoverFunction   = "pg_catalog.get_blue_green_fast_switchover_metadata"
	switchoverRoleTarget = "BLUE_GREEN_DEPLOYMENT_TARGET"
)

// staleReplicaRow drops rows aurora_replica_status keeps for instances
// that stopped reporting (a failed-over old writer lingers for a while).
const staleReplicaRow = 30 * time.Second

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
		rows, identity, switchover, err := d.query(ctx, cr, endpoint, port, username, password, timeout)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", endpoint, err)
			continue
		}
		parsed := parseReplicaRows(rows, identity, cr.Spec.Discovery.EndpointDomain, port, time.Now())
		parsed.Endpoint = endpoint
		parsed.ServerIdentity = identity
		parsed.Switchover = switchover
		return parsed
	}
	if lastErr != nil {
		out.Err = lastErr.Error()
	} else {
		out.Err = "no discovery endpoint configured"
	}
	return out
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

func (d SQLDiscovery) query(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoint string, port int32, username, password string, timeout time.Duration) ([]replicaRow, string, SwitchoverCheck, error) {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := pgx.Connect(dialCtx, discoveryDSN(cr, endpoint, port, username, password, timeout))
	if err != nil {
		return nil, "", SwitchoverCheck{}, err
	}
	defer conn.Close(context.Background())

	var identity string
	if err := conn.QueryRow(dialCtx, "SELECT aurora_db_instance_identifier()").Scan(&identity); err != nil {
		return nil, "", SwitchoverCheck{}, fmt.Errorf("identity: %w", err)
	}

	rows, err := conn.Query(dialCtx,
		"SELECT server_id, session_id, last_update_timestamp FROM aurora_replica_status()")
	if err != nil {
		return nil, "", SwitchoverCheck{}, fmt.Errorf("replica status: %w", err)
	}
	defer rows.Close()

	var parsed []replicaRow
	for rows.Next() {
		row, err := scanReplicaRow(rows)
		if err != nil {
			return nil, "", SwitchoverCheck{}, fmt.Errorf("scan replica row: %w", err)
		}
		parsed = append(parsed, row)
	}
	if err := rows.Err(); err != nil {
		return nil, "", SwitchoverCheck{}, err
	}
	return parsed, identity, d.checkSwitchover(dialCtx, conn), nil
}

// checkSwitchover runs source 0 on the discovery connection. Failures are
// facts on the check, never discovery errors: the topology answer above
// stands on its own, and an abstaining source 0 simply claims nothing.
func (d SQLDiscovery) checkSwitchover(ctx context.Context, conn *pgx.Conn) SwitchoverCheck {
	out := SwitchoverCheck{Checked: true}
	if err := conn.QueryRow(ctx,
		"SELECT to_regproc($1) IS NOT NULL", switchoverFunction).Scan(&out.Capable); err != nil {
		out.Err = fmt.Sprintf("capability: %v", err)
		return out
	}
	if !out.Capable {
		return out
	}
	rows, err := conn.Query(ctx, "SELECT role, status FROM "+switchoverFunction+"(null)")
	if err != nil {
		out.Err = fmt.Sprintf("metadata: %v", err)
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var role, status string
		if err := rows.Scan(&role, &status); err != nil {
			out.Err = fmt.Sprintf("scan: %v", err)
			return out
		}
		// The TARGET (green) row carries the switchover state.
		if role == switchoverRoleTarget {
			out.Status = status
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
// freshest MASTER_SESSION_ID row is the writer, every other fresh non-master
// row is a reader, and rows past the staleness cutoff are dropped (a
// failed-over old writer lingers in the function output for a while). Aurora
// can transiently return two master rows. The instance that answered this
// query wins when it reports MASTER_SESSION_ID because Aurora leaves that
// local row's timestamp NULL; remaining ties use timestamp then lexical order.
func parseReplicaRows(rows []replicaRow, answeringInstance, domain string, port int32, now time.Time) DiscoveryObservation {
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
			if !hasWriter || writerRowPrecedes(row, writer, answeringInstance) {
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

func writerRowPrecedes(candidate, current replicaRow, answeringInstance string) bool {
	candidateAnswered := candidate.ServerID == answeringInstance
	currentAnswered := current.ServerID == answeringInstance
	if candidateAnswered != currentAnswered {
		return candidateAnswered
	}
	if !candidate.LastUpdate.Equal(current.LastUpdate) {
		return candidate.LastUpdate.After(current.LastUpdate)
	}
	return candidate.ServerID < current.ServerID
}

// discoveryEndpoints constructs Aurora's two cluster DNS names from the
// cluster identifier and its endpoint suffix. Their order deliberately keeps
// the writer endpoint first, then tries the reader endpoint after a writer
// endpoint failure.
func discoveryEndpoints(spec v1alpha1.DiscoverySpec) []string {
	return []string{
		clusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain),
		clusterEndpoint(spec.ClusterName, "cluster-ro", spec.EndpointDomain),
	}
}

func clusterEndpoint(clusterName, kind, endpointDomain string) string {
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
