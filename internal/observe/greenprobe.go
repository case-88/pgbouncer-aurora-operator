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

	db, err := m.resolveDBFactory().Open(probeCtx, postgres.ConnInfo{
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

// BlueGreenObservation is what the observe layer knows about an in-flight
// blue/green switch this reconcile: deployment presence, the blue->green
// coordinate map, switchover progress, and the source-0/1/2 probe signals.
// topology decides on these; it does not re-derive them.
type BlueGreenObservation struct {
	// DeploymentKnown is true while describe-blue-green-deployments reports a
	// deployment for this cluster ARN.
	DeploymentKnown bool
	// GreenEndpoints maps blue instance name -> its green counterpart's
	// stable coordinate (IP when the map is warm, green endpoint name as the
	// downgrade path). Empty entries mean the map is not usable yet.
	GreenEndpoints map[string]string
	// GreenEndpointPorts maps blue instance name -> its green counterpart's
	// port. A green cluster can listen on a port other than the CR's discovery
	// port, so the switch must carry it; missing entries default downstream.
	GreenEndpointPorts map[string]int32
	// GreenWriterProbeOK / BlueProbesFailing feed the old-engine switch
	// detector: a coordinated blue outage with green still answering.
	GreenWriterProbeOK bool
	// GreenWriterReadWrite means the green writer answered a probe with
	// read-write open — the resume gate for the fixed writer's hold.
	GreenWriterReadWrite bool
	BlueWriterFailing    bool
	BlueReadersFailing   bool
	// BlueWriterWriteLocked is source 1 condition 1: the blue writer is
	// reachable but reports read_only=true (writes deliberately disabled), which
	// during a prepared window is the earliest sign a cutover has begun. It only
	// opens the suspicion window and stages the green config; confirmation still
	// needs source 0, the describe status, or the green writer opening.
	BlueWriterWriteLocked bool
	// SwitchoverInProgress is the new-engine path: the metadata function
	// reported SWITCHOVER_IN_PROGRESS (or later) directly.
	SwitchoverInProgress bool
}

// BlueGreenObservation assembles the blue/green switch signals from the
// metadata worker's cache and this pass's probes/health: deployment presence,
// the blue->green member coordinate map (probed VPC IP when warm, green
// endpoint name as the downgrade), switchover progress, and the source-0/1/2
// confirmation signals. Pure observation — it derives what is true; topology
// (BlueGreenSwitchDesired) decides what to do about it.
func (o *Observer) BlueGreenObservation(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, health map[string]domain.HealthStatus, greenProbes map[string]domain.GreenProbe, switchover SwitchoverSignal) BlueGreenObservation {
	observed := BlueGreenObservation{DeploymentKnown: discovery.BlueGreenAliasDetected}
	if o.BlueGreenCache == nil {
		return observed
	}
	state, ok := o.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || state.SwitchoverCompleted() {
		return observed
	}
	domainName := strings.TrimSpace(resource.Spec.Discovery.DomainName)
	port := resource.Spec.Discovery.Port
	if port == 0 {
		port = 5432
	}
	observed.DeploymentKnown = true
	// Source 0 (the fast-switchover metadata function) is the primary START
	// signal; the RDS describe-cache status backs it. Either one confirms.
	observed.SwitchoverInProgress = switchover.Started || state.SwitchoverInProgress()

	// greenCoordinate prefers the probed VPC-internal IP (which tracks the
	// green side across the window and any mid-window re-address), and falls
	// back to the green endpoint name when the IP was not readable — the IP is
	// only valid inside the VPC, so an unprobed member routes by name.
	greenCoordinate := func(greenName string) (string, int32) {
		coordPort := GreenMemberPort(state, greenName, port)
		if probe, ok := greenProbes[greenName]; ok && probe.Address != "" {
			return probe.Address, coordPort
		}
		return greenName + "." + domainName, coordPort
	}

	observed.GreenEndpoints = map[string]string{}
	observed.GreenEndpointPorts = map[string]int32{}
	for blue, green := range state.PairsByBlueInstance {
		host, greenPort := greenCoordinate(green)
		observed.GreenEndpoints[blue] = host
		observed.GreenEndpointPorts[blue] = greenPort
	}

	// Old-engine detector inputs and the resume gate come from probes: the
	// green writer is the counterpart of the trusted blue writer.
	blueWriter := domain.SingleDiscoveredWriter(discovery.Instances)
	if blueWriter != "" {
		if greenWriter, ok := state.PairsByBlueInstance[blueWriter]; ok {
			probe := greenProbes[greenWriter]
			observed.GreenWriterProbeOK = probe.Reachable
			observed.GreenWriterReadWrite = probe.ReadWrite
		}
	}
	// The coordinated-outage confirmation must rest on observed failure, not on
	// absence of data: a missing health entry (cold cache, monitor error) or an
	// untrusted topology is not evidence that blue failed, and treating it as
	// such could affirm a switch before blue actually goes down.
	if discovery.Trusted {
		if blueWriter != "" {
			observed.BlueWriterFailing = BlueInstanceProbedUnhealthy(health, blueWriter)
			// Source 1 condition 1: the writer is up (healthy) but read_only —
			// writes deliberately disabled, the cutover's first move.
			if writer, ok := health[blueWriter]; ok && writer.Healthy && writer.ReadOnly {
				observed.BlueWriterWriteLocked = true
			}
		}
		observed.BlueReadersFailing = BlueReadersAllProbedFailing(discovery.Instances, health)
	}
	return observed
}
