package observe

import (
	"context"
	"database/sql"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/postgres"
)

// ProbeGreen runs the tolerant probe against each green instance, returning one
// result per instance name. Unreachable instances get a zero-value
// (Reachable=false) entry rather than being dropped, so callers can tell
// "probed and down" from "not probed". Green membership is small (writer plus a
// few readers), so this stays a simple sequential sweep rather than reusing the
// worker pool.
func (m ProbeMonitor) ProbeGreen(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) map[string]domain.GreenProbe {
	results := make(map[string]domain.GreenProbe, len(instances))
	if len(instances) == 0 {
		return results
	}
	creds, err := m.credentials(ctx, resource)
	if err != nil {
		for _, instance := range instances {
			results[instance.Name] = domain.GreenProbe{}
		}
		return results
	}
	for _, instance := range instances {
		results[instance.Name] = m.probeGreenInstance(ctx, resource, creds, instance)
	}
	return results
}

func (m ProbeMonitor) probeGreenInstance(ctx context.Context, resource *v1alpha1.PgBouncerAurora, creds postgres.Credentials, instance domain.InstanceObservation) domain.GreenProbe {
	probeCtx, cancel := context.WithTimeout(ctx, monitorProbeTimeout(resource))
	defer cancel()

	db, err := m.DBFactory.Open(probeCtx, postgres.ConnInfo{
		Host:     instance.Endpoint,
		Port:     defaultPort(instance.Port, resource.Spec.Discovery.Port),
		Database: defaultString(resource.Spec.Discovery.Database, "postgres"),
		Username: creds.Username,
		Password: creds.Password,
		SSLMode:  resource.Spec.Discovery.SSLMode,
	})
	if err != nil || db == nil {
		return domain.GreenProbe{}
	}
	defer func() { _ = db.Close() }()
	return greenReadWriteProbe(probeCtx, db)
}

// greenReadWriteProbe reads write-readiness and the server address without the
// role sanity checks roleProbe applies: a pre-switch green writer is
// legitimately (not in recovery, read-only), which roleProbe would reject.
func greenReadWriteProbe(ctx context.Context, db *sql.DB) domain.GreenProbe {
	var inRecovery bool
	var readOnly bool
	var address sql.NullString
	var port sql.NullInt32
	if err := db.QueryRowContext(ctx,
		"select pg_is_in_recovery(), current_setting('transaction_read_only')::boolean, host(inet_server_addr()), inet_server_port()",
	).Scan(&inRecovery, &readOnly, &address, &port); err != nil {
		return domain.GreenProbe{}
	}
	probe := domain.GreenProbe{Reachable: true, ReadWrite: !inRecovery && !readOnly}
	if address.Valid {
		probe.Address = address.String
	}
	if port.Valid {
		probe.Port = port.Int32
	}
	return probe
}
