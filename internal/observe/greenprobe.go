package observe

import (
	"context"
	"database/sql"
	"strings"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/postgres"
)

// ProbeGreenMembers runs the tolerant green probe over every green member of a
// prepared blue/green deployment. Returns nil outside the prepared window
// (no cache, no state, or the switch already completed).
func (o *Observer) ProbeGreenMembers(ctx context.Context, resource *v1alpha1.PgBouncerAurora) map[string]domain.GreenProbe {
	if o.BlueGreenCache == nil || o.Monitor == nil {
		return nil
	}
	state, ok := o.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || state.SwitchoverCompleted() || len(state.GreenMembers) == 0 {
		return nil
	}
	domainName := strings.TrimSpace(resource.Spec.Discovery.DomainName)
	port := resource.Spec.Discovery.Port
	if port == 0 {
		port = 5432
	}
	// Tier 1 — endpoint monitor: probe each green member by its name to read
	// write-readiness and discover its current IP. Dial the member's own RDS
	// port (a green cluster may listen on a non-default one the probe cannot
	// self-discover).
	greens := make([]domain.InstanceObservation, 0, len(state.GreenMembers))
	for _, member := range state.GreenMembers {
		greens = append(greens, domain.InstanceObservation{
			Name:     member,
			Endpoint: member + "." + domainName,
			Port:     GreenMemberPort(state, member, port),
		})
	}
	byName := o.Monitor.ProbeGreen(ctx, resource, greens)

	// Tier 2 — IP monitor: the switch routes to the discovered IP directly, so
	// verify that IP is reachable on its own before committing to it. Probe the
	// IP:port directly; if it does not answer (e.g. a network path that only
	// works by name, or verify-full TLS that rejects an IP), drop the IP so the
	// coordinate falls back to the green endpoint name.
	ipTargets := make([]domain.InstanceObservation, 0, len(byName))
	for member, probe := range byName {
		if probe.Address == "" {
			continue
		}
		ipTargets = append(ipTargets, domain.InstanceObservation{
			Name:     member,
			Endpoint: probe.Address,
			Port:     GreenMemberPort(state, member, port),
		})
	}
	if len(ipTargets) > 0 {
		ipReachable := o.Monitor.ProbeGreen(ctx, resource, ipTargets)
		for member, probe := range byName {
			if probe.Address == "" {
				continue
			}
			if ip, ok := ipReachable[member]; !ok || !ip.Reachable {
				probe.Address = ""
				byName[member] = probe
			}
		}
	}
	return byName
}

// GreenMemberPort returns the green member's RDS-reported port, falling back to
// the CR discovery port when RDS did not report one.
func GreenMemberPort(state BlueGreenState, member string, fallback int32) int32 {
	if p, ok := state.GreenMemberPorts[member]; ok && p > 0 {
		return p
	}
	return fallback
}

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
