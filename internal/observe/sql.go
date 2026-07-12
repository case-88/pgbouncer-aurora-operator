// SQL discovery: aurora_replica_status() against the configured endpoints.
// Returns rows plus the server identity that answered — never promotes a
// first success to absolute truth.
package observe

import (
	"context"
	"fmt"
	"strings"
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

// masterSessionID marks the writer row in aurora_replica_status().
const masterSessionID = "MASTER_SESSION_ID"

// staleReplicaRow drops rows aurora_replica_status keeps for instances
// that stopped reporting (a failed-over old writer lingers for a while).
const staleReplicaRow = 30 * time.Second

// SQLDiscovery is the real SQLDiscoverer: it reads the manager secret,
// dials the configured endpoints in order, and parses the replica status.
type SQLDiscovery struct {
	Client client.Client
}

// replicaRow is one aurora_replica_status() row.
type replicaRow struct {
	ServerID   string
	SessionID  string
	LastUpdate time.Time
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

	timeout := cr.Spec.Discovery.Timeout.Duration
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	port := cr.Spec.Discovery.Port
	if port <= 0 {
		port = 5432
	}

	endpoints := []string{cr.Spec.Discovery.WriterEndpoint}
	if cr.Spec.Discovery.ReaderEndpoint != "" {
		endpoints = append(endpoints, cr.Spec.Discovery.ReaderEndpoint)
	}

	var lastErr error
	for _, endpoint := range endpoints {
		rows, identity, err := d.query(ctx, cr, endpoint, port, username, password, timeout)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", endpoint, err)
			continue
		}
		parsed := parseReplicaRows(rows, instanceDomain(cr.Spec.Discovery.WriterEndpoint), port, time.Now())
		parsed.Endpoint = endpoint
		parsed.ServerIdentity = identity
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

func (d SQLDiscovery) query(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoint string, port int32, username, password string, timeout time.Duration) ([]replicaRow, string, error) {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := pgx.Connect(dialCtx, discoveryDSN(cr, endpoint, port, username, password, timeout))
	if err != nil {
		return nil, "", err
	}
	defer conn.Close(context.Background())

	var identity string
	if err := conn.QueryRow(dialCtx, "SELECT aurora_db_instance_identifier()").Scan(&identity); err != nil {
		return nil, "", fmt.Errorf("identity: %w", err)
	}

	rows, err := conn.Query(dialCtx,
		"SELECT server_id, session_id, last_update_timestamp FROM aurora_replica_status()")
	if err != nil {
		return nil, "", fmt.Errorf("replica status: %w", err)
	}
	defer rows.Close()

	var parsed []replicaRow
	for rows.Next() {
		var row replicaRow
		if err := rows.Scan(&row.ServerID, &row.SessionID, &row.LastUpdate); err != nil {
			return nil, "", fmt.Errorf("scan replica row: %w", err)
		}
		parsed = append(parsed, row)
	}
	return parsed, identity, rows.Err()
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
// MASTER_SESSION_ID row is the writer, everything else fresh enough is a
// reader, and rows past the staleness cutoff are dropped (a failed-over
// old writer lingers in the function output for a while).
func parseReplicaRows(rows []replicaRow, domain string, port int32, now time.Time) DiscoveryObservation {
	out := DiscoveryObservation{
		Ran:       true,
		Endpoints: map[string]string{},
		Port:      port,
	}
	for _, row := range rows {
		if row.ServerID == "" {
			continue
		}
		if !row.LastUpdate.IsZero() && now.Sub(row.LastUpdate) > staleReplicaRow {
			continue
		}
		out.Endpoints[row.ServerID] = instanceEndpoint(row.ServerID, domain)
		if row.SessionID == masterSessionID {
			out.Writer = row.ServerID
		} else {
			out.Readers = append(out.Readers, row.ServerID)
		}
	}
	return out
}

// instanceDomain derives the instance endpoint domain from the cluster
// endpoint: the first label is dropped and the "cluster-" prefix comes
// off the next label. mycluster.cluster-abc.region.rds.amazonaws.com ->
// abc.region.rds.amazonaws.com.
func instanceDomain(clusterEndpoint string) string {
	labels := strings.Split(clusterEndpoint, ".")
	if len(labels) < 2 {
		return ""
	}
	rest := labels[1:]
	rest[0] = strings.TrimPrefix(rest[0], "cluster-")
	return strings.Join(rest, ".")
}

func instanceEndpoint(name, domain string) string {
	if domain == "" {
		return name
	}
	return name + "." + domain
}
