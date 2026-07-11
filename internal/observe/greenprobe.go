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
	if !ok || !state.UsableForProbe() || len(state.GreenMembers) == 0 {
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

	// Tier 2 — IP monitor: the switch may route to the discovered IP directly,
	// so detect whether that IP answers on its own. Probe the IP:port directly.
	// A single transient miss must not condemn the IP — in 100ms fast mode one
	// blip would otherwise flip the reported reachability every pass and make the
	// coordinate oscillate — so retry a few times and report it reachable if any
	// attempt answers, unreachable only when every consecutive attempt fails.
	// This is detection only: the Address is never dropped here. The coordinate
	// choice (prefer the IP, fall back to the green name, or freeze on the IP
	// once committed) is topology's call (ResolveGreenCoordinate).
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
		reachable := make(map[string]bool, len(ipTargets))
		for attempt := 0; attempt < greenIPProbeAttempts; attempt++ {
			pending := make([]domain.InstanceObservation, 0, len(ipTargets))
			for _, t := range ipTargets {
				if !reachable[t.Name] {
					pending = append(pending, t)
				}
			}
			if len(pending) == 0 {
				break
			}
			ipProbe := o.Monitor.ProbeGreen(ctx, resource, pending)
			for member, ip := range ipProbe {
				if ip.Reachable {
					reachable[member] = true
				}
			}
		}
		for member, probe := range byName {
			if probe.Address == "" {
				continue
			}
			probe.IPReachable = reachable[member]
			byName[member] = probe
		}
	}
	return byName
}

// greenIPProbeAttempts is how many consecutive direct-IP probes must all fail
// before the green IP is reported unreachable. A single failure never condemns
// it — the design's "3 consecutive failures" rule so a transient blip in fast
// mode does not flip the reported reachability.
const greenIPProbeAttempts = 3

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
// blue/green switch this reconcile: deployment presence, the raw per-member
// green coordinate signals (IP, IP reachability, endpoint name, port),
// switchover progress, and the source-0/1/2 probe signals. observe reports
// these facts; topology (ResolveGreenCoordinate) decides the coordinate to
// publish from them — the layer does not pre-decide IP-vs-name here.
type BlueGreenObservation struct {
	// DeploymentKnown is true while describe-blue-green-deployments reports a
	// deployment for this cluster ARN.
	DeploymentKnown bool
	// GreenInstance maps each blue instance to the current role-aware green
	// instance identity. It makes the probe coordinate trace explicit without
	// parsing the green endpoint DNS name.
	GreenInstance map[string]string
	// GreenIP maps blue instance name -> its green counterpart's discovered
	// VPC-internal IP (empty until a probe discovers one). The IP is valid only
	// inside the cluster VPC.
	GreenIP map[string]string
	// GreenIPReachable maps blue instance name -> whether that green IP answered
	// a direct IP probe this pass (Tier 2, debounced over greenIPProbeAttempts).
	// Detection only; the coordinate choice is topology's.
	GreenIPReachable map[string]bool
	// GreenName maps blue instance name -> its green counterpart's endpoint DNS
	// name, the pre-jump / degraded coordinate used before (or instead of) the IP.
	GreenName map[string]string
	// GreenEndpointPorts maps blue instance name -> its green counterpart's
	// port. A green cluster can listen on a port other than the CR's discovery
	// port, so the switch must carry it; missing entries default downstream.
	GreenEndpointPorts map[string]int32
	// GreenWriterProbeOK / BlueProbesFailing feed the old-engine switch
	// detector: a coordinated blue outage with green still answering.
	GreenWriterProbeOK bool
	// GreenWriterReadWrite means the green writer answered a probe with
	// read-write open — the resume gate for the writer's hold.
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
	// Source0Usable means the fast-switchover function existed, executed
	// successfully, and returned a valid target row. It does not mean a switch
	// is in progress; that is SwitchoverInProgress's role.
	Source0Usable bool
	// MappingStable means fresh RDS metadata reports a usable AVAILABLE mapping
	// for the current green members. It is a release guard, not a switch trigger.
	MappingStable bool
	// ReturnToSourceAllowed is the observe-side release fact consumed by control.
	ReturnToSourceAllowed bool
	// SwitchoverFailed is terminal evidence that the source-0/metadata
	// switchover was aborted. The window state machine consumes it immediately.
	SwitchoverFailed bool
}

// BlueGreenObservation assembles the blue/green switch signals from the
// metadata worker's cache and this pass's probes/health: deployment presence,
// the blue->green member coordinate map (probed VPC IP when warm, green
// endpoint name as the downgrade), switchover progress, and the source-0/1/2
// confirmation signals. Pure observation — it derives what is true; topology
// (BlueGreenSwitchDesired) decides what to do about it. monitorRan is true
// only when the monitor produced a fresh health map this pass; outage flags
// never infer failure from cached status.
func (o *Observer) BlueGreenObservation(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, health map[string]domain.HealthStatus, greenProbes map[string]domain.GreenProbe, switchover SwitchoverSignal, monitorRan bool) BlueGreenObservation {
	observed := BlueGreenObservation{DeploymentKnown: discovery.BlueGreenAliasDetected}
	if o.BlueGreenCache == nil {
		return observed
	}
	state, ok := o.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || !state.UsableForDecision() {
		return observed
	}
	domainName := strings.TrimSpace(resource.Spec.Discovery.DomainName)
	port := resource.Spec.Discovery.Port
	if port == 0 {
		port = 5432
	}
	observed.DeploymentKnown = true
	observed.Source0Usable = switchover.Queried && switchover.Capable && switchover.OK
	// Source 0 is the primary current-progress signal; the RDS describe-cache
	// status backs it. A late source-0 read may report COMPLETED through
	// SwitchoverStarted, but completion is not evidence that a switch is still
	// running and must not reopen or extend the active window.
	observed.SwitchoverInProgress = switchover.InProgress || (!state.RefreshFailed && state.SwitchoverInProgress())
	observed.SwitchoverFailed = switchover.Failed || (!state.RefreshFailed && state.SwitchoverFailed())
	observed.MappingStable = !state.RefreshFailed && strings.EqualFold(strings.TrimSpace(state.Deployment.Status), "AVAILABLE") &&
		state.GreenWriter != "" && len(state.PairsByBlueInstance) > 0
	observed.ReturnToSourceAllowed = !observed.SwitchoverInProgress && !observed.SwitchoverFailed && observed.MappingStable

	// Report the raw per-member signals; control decides the coordinate.
	// The IP (when a probe discovered it) tracks the green side across the
	// window and any mid-window re-address, but is valid only inside the VPC;
	// the green endpoint name is the pre-jump / degraded path. IPReachable is
	// the debounced Tier-2 result. No IP-vs-name choice is made here.
	observed.GreenInstance = map[string]string{}
	observed.GreenIP = map[string]string{}
	observed.GreenIPReachable = map[string]bool{}
	observed.GreenName = map[string]string{}
	observed.GreenEndpointPorts = map[string]int32{}
	for blue, green := range state.PairsByBlueInstance {
		observed.GreenInstance[blue] = green
		observed.GreenName[blue] = green + "." + domainName
		observed.GreenEndpointPorts[blue] = GreenMemberPort(state, green, port)
		if probe, ok := greenProbes[green]; ok {
			if probe.Address != "" {
				observed.GreenIP[blue] = probe.Address
			}
			observed.GreenIPReachable[blue] = probe.IPReachable
		}
	}

	// Old-engine detector inputs and the resume gate come from probes against
	// the current green writer. Static AWS member pairs do not follow a green-
	// side failover, so use the role-aware field when available.
	blueWriter := domain.SingleDiscoveredWriter(discovery.Instances)
	if blueWriter != "" {
		greenWriter := state.GreenWriter
		if greenWriter == "" {
			greenWriter = state.PairsByBlueInstance[blueWriter]
		}
		if greenWriter != "" {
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
			if monitorRan {
				observed.BlueWriterFailing = BlueInstanceProbedUnhealthy(health, blueWriter)
			}
			// Source 1 condition 1: the writer is up (healthy) but read_only —
			// writes deliberately disabled, the cutover's first move.
			if writer, ok := health[blueWriter]; ok && monitorRan && writer.Healthy && writer.ReadOnly && writer.ReadOnlyKnown &&
				previousWriterWasWritable(resource, blueWriter, currentWriterIdentity(discovery.Instances, blueWriter)) {
				observed.BlueWriterWriteLocked = true
			}
		}
		if monitorRan {
			observed.BlueReadersFailing = BlueReadersAllProbedFailing(discovery.Instances, health)
		}
	}
	return observed
}

// previousWriterWasWritable implements Source 1 condition 1 as an edge, not
// a level: the trusted unique blue writer must have a persisted prior
// read_only=false observation for the same physical instance. Missing or
// identity-changed history is unknown and therefore cannot open suspicion.
func previousWriterWasWritable(resource *v1alpha1.PgBouncerAurora, writerName, dbiResourceID string) bool {
	if resource == nil || writerName == "" {
		return false
	}
	for _, previous := range resource.Status.Instances {
		if previous.InstanceName != writerName {
			continue
		}
		if dbiResourceID != "" && previous.DbiResourceId != "" && previous.DbiResourceId != dbiResourceID {
			return false
		}
		return previous.ReadOnlyKnown && !previous.ReadOnly
	}
	return false
}

func currentWriterIdentity(instances []domain.InstanceObservation, writerName string) string {
	for _, instance := range instances {
		if instance.Name == writerName {
			return instance.DbiResourceId
		}
	}
	return ""
}
