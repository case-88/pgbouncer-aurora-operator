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

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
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

// The metadata check cadence per blue/green phase: one second while a
// deployment is being prepared or served, one minute at rest.
const (
	DefaultMetadataFuncPreparedInterval = time.Second
	DefaultMetadataFuncWindowInterval   = time.Second
	DefaultMetadataFuncIdleInterval     = time.Minute
	DefaultMetadataFuncTimeout          = time.Second
)

// staleReplicaRow drops rows aurora_replica_status keeps for instances
// that stopped reporting (a failed-over old writer lingers for a while).
// Five minutes matches the AWS wrapper's topology filter and Aurora's own
// replica-lag tolerance; membership eviction is health's job, so this only
// guards discovery input freshness.
const staleReplicaRow = 300 * time.Second

// SQLDiscovery executes coordinator-owned fresh topology and metadata attempts.
type SQLDiscovery struct {
	Client client.Client
	// Timeout bounds one discovery attempt — an operator flag
	// (--discovery-timeout), common to every CR; zero means the default.
	Timeout time.Duration
	// MetadataTimeout bounds the whole source/Green metadata check. It is
	// independent from topology discovery and direct monitor timeouts.
	MetadataTimeout time.Duration
	metadataDial    func(context.Context, string) (probeConn, error)
	topologyDial    func(context.Context, string) (postgresConn, error)
}

// replicaRow is one aurora_replica_status() row.
type replicaRow struct {
	ServerID   string
	SessionID  string
	LastUpdate time.Time
}

// REVIEWED: Aurora reports NULL for the row local to the answering instance.
// Preserve that row as an observation without a freshness timestamp.
func scanReplicaRow(scanner rowScanner) (replicaRow, error) {
	var row replicaRow
	var lastUpdate *time.Time
	if err := scanner.Scan(&row.ServerID, &row.SessionID, &lastUpdate); err != nil {
		return replicaRow{}, err
	}
	if lastUpdate != nil {
		row.LastUpdate = *lastUpdate
	}
	return row, nil
}

// ObserveSourceTopology prefers the source writer cluster endpoint while
// starting the reader endpoint as a concurrent fallback under one deadline.
func (d *SQLDiscovery) ObserveSourceTopology(ctx context.Context, cr *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	spec := cr.Spec.Discovery
	return d.ObserveTargetTopology(ctx, cr, TargetDiscoveryTarget{
		WriterEndpoint: ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain),
		ReaderEndpoint: ClusterEndpoint(spec.ClusterName, "cluster-ro", spec.EndpointDomain),
		Port:           spec.Port,
	})
}

// ObserveTargetTopology executes one same-deployment target writer-cluster attempt.
func (d *SQLDiscovery) ObserveTargetTopology(ctx context.Context, cr *v1alpha1.PgBouncerAurora, target TargetDiscoveryTarget) DiscoveryObservation {
	out := DiscoveryObservation{Ran: true, DeploymentIdentifier: target.DeploymentIdentifier}
	endpoint := strings.TrimSpace(target.WriterEndpoint)
	if endpoint == "" {
		out.Err = "no writer discovery endpoint configured"
		return out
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
	username, password, err := managerCredentials(d.Client, ctx, cr)
	if err != nil {
		out.Err = err.Error()
		return out
	}
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	type topologyResult struct {
		endpoint string
		rows     []replicaRow
		identity string
		err      error
	}
	query := func(queryCtx context.Context, queryEndpoint string) topologyResult {
		rows, identity, err := d.query(queryCtx, cr, queryEndpoint, dialPort, username, password, timeout)
		return topologyResult{endpoint: queryEndpoint, rows: rows, identity: identity, err: err}
	}

	selected := topologyResult{}
	readerEndpoint := strings.TrimSpace(target.ReaderEndpoint)
	if readerEndpoint == "" || readerEndpoint == endpoint {
		selected = query(ctx, endpoint)
	} else {
		queryCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		writerDone := make(chan topologyResult, 1)
		readerDone := make(chan topologyResult, 1)
		go func() { writerDone <- query(queryCtx, endpoint) }()
		go func() { readerDone <- query(queryCtx, readerEndpoint) }()

		writer := <-writerDone
		if writer.err == nil {
			selected = writer
			cancel()
			<-readerDone
		} else {
			reader := <-readerDone
			if reader.err == nil {
				selected = reader
			} else {
				out.Err = fmt.Sprintf("writer endpoint %s: %v; reader endpoint %s: %v", endpoint, writer.err, readerEndpoint, reader.err)
				return out
			}
		}
	}
	if selected.err != nil {
		out.Err = fmt.Sprintf("%s: %v", selected.endpoint, selected.err)
		return out
	}
	parsed := parseReplicaRows(selected.rows, selected.identity, cr.Spec.Discovery.EndpointDomain, memberPort, time.Now())
	parsed.DeploymentIdentifier = target.DeploymentIdentifier
	parsed.Endpoint = selected.endpoint
	parsed.ServerIdentity = selected.identity
	return parsed
}

// mergeDiscoveryCache carries the last accepted SQL topology across a pass
// that did not run discovery. A live failure remains visible.
func (o Observer) mergeDiscoveryCache(cr *v1alpha1.PgBouncerAurora, live DiscoveryObservation, now time.Time) DiscoveryObservation {
	if live.Source == DiscoverySourceLive || live.Ran {
		return live
	}
	if cr == nil || cr.Status.Topology.LastDiscovery.ObservedAt == nil {
		return live
	}
	interval := o.DiscoveryInterval
	if interval <= 0 {
		interval = 3 * time.Second
	}
	if now.Sub(cr.Status.Topology.LastDiscovery.ObservedAt.Time) >= 3*interval {
		return live
	}
	checkpoint := cr.Status.Topology.LastDiscovery
	return DiscoveryObservation{
		Ran:       true,
		Source:    DiscoverySourceCached,
		Writer:    checkpoint.Writer,
		Readers:   append([]string(nil), checkpoint.Readers...),
		Endpoints: copyStringMap(checkpoint.Endpoints),
		Port:      checkpoint.Port,
	}
}

// targetDiscoveryTarget selects connection bootstrap facts. Metadata is the
// primary source, RDS is fallback, and a durable same-deployment window may
// reuse its stored endpoints across restart.
func (o Observer) targetDiscoveryTarget(cr *v1alpha1.PgBouncerAurora, rds RDSObservation) (TargetDiscoveryTarget, bool) {
	if target, ok := targetDiscoveryTargetFromMetadataFunc(cr); ok {
		return target, true
	}
	if target, ok := targetDiscoveryTargetFromRDS(rds.BlueGreen); ok {
		return target, true
	}
	if cr == nil || !hasDurableBlueGreenWindow(cr.Status.BlueGreen) {
		return TargetDiscoveryTarget{}, false
	}
	cache := cr.Status.RDS.BlueGreen
	if cache.DeploymentIdentifier == "" || cache.DeploymentIdentifier != cr.Status.BlueGreen.DeploymentIdentifier {
		return TargetDiscoveryTarget{}, false
	}
	return targetDiscoveryTargetFromCache(cache)
}

func targetDiscoveryTargetFromMetadataFunc(cr *v1alpha1.PgBouncerAurora) (TargetDiscoveryTarget, bool) {
	if cr == nil || cr.Status.BlueGreen.MetadataFunc == nil {
		return TargetDiscoveryTarget{}, false
	}
	metadata := cr.Status.BlueGreen.MetadataFunc
	deployment := cr.Status.BlueGreen.DeploymentIdentifier
	if deployment == "" || metadata.TargetEndpoint == "" ||
		(metadata.DeploymentIdentifier != "" && metadata.DeploymentIdentifier != deployment) {
		return TargetDiscoveryTarget{}, false
	}
	return TargetDiscoveryTarget{
		DeploymentIdentifier: deployment,
		WriterEndpoint:       metadata.TargetEndpoint,
		Port:                 metadata.TargetPort,
	}, true
}

func targetDiscoveryTargetFromRDS(view BlueGreenObservation) (TargetDiscoveryTarget, bool) {
	target := TargetDiscoveryTarget{
		DeploymentIdentifier: view.DeploymentIdentifier,
		ClusterIdentifier:    view.TargetClusterIdentifier,
		WriterEndpoint:       view.TargetWriterEndpoint,
		Port:                 view.TargetPort,
	}
	return target, target.DeploymentIdentifier != "" && target.WriterEndpoint != ""
}

func targetDiscoveryTargetFromCache(cache v1alpha1.RDSCacheBlueGreenStatus) (TargetDiscoveryTarget, bool) {
	target := TargetDiscoveryTarget{
		DeploymentIdentifier: cache.DeploymentIdentifier,
		ClusterIdentifier:    cache.TargetClusterIdentifier,
		WriterEndpoint:       cache.TargetWriterEndpoint,
		Port:                 cache.TargetPort,
	}
	return target, target.DeploymentIdentifier != "" && target.WriterEndpoint != ""
}

func hasDurableBlueGreenWindow(status v1alpha1.BlueGreenStatus) bool {
	return status.Source != "" || status.ConfirmedAt != nil || status.CommittedCoordinate != "" ||
		status.SwitchedAt != nil
}

func targetDiscoveryIdentifier(cr *v1alpha1.PgBouncerAurora, rds RDSObservation) string {
	if rds.BlueGreen.DeploymentIdentifier != "" {
		return rds.BlueGreen.DeploymentIdentifier
	}
	if cr != nil {
		return cr.Status.BlueGreen.DeploymentIdentifier
	}
	return ""
}

// mergeTargetDiscoveryCache provides continuity only for the same deployment.
// A live failure remains visible and is never replaced by the checkpoint.
func (o Observer) mergeTargetDiscoveryCache(cr *v1alpha1.PgBouncerAurora, live DiscoveryObservation, deploymentIdentifier string) DiscoveryObservation {
	if live.Source == DiscoverySourceLive || live.Ran || cr == nil || deploymentIdentifier == "" {
		return live
	}
	checkpoint := cr.Status.BlueGreen.TargetDiscovery
	if checkpoint == nil || checkpoint.DeploymentIdentifier != deploymentIdentifier || checkpoint.ObservedAt == nil {
		return live
	}
	return DiscoveryObservation{
		Ran:                  true,
		Source:               DiscoverySourceCached,
		ObservedAt:           checkpoint.ObservedAt.Time,
		DeploymentIdentifier: checkpoint.DeploymentIdentifier,
		Writer:               checkpoint.Writer,
		Readers:              append([]string(nil), checkpoint.Readers...),
		Endpoints:            copyStringMap(checkpoint.Endpoints),
		Port:                 checkpoint.Port,
	}
}

// ObserveMetadataFunc executes one fresh source/Green attempt without pacing.
func (d *SQLDiscovery) ObserveMetadataFunc(ctx context.Context, cr *v1alpha1.PgBouncerAurora) *MetadataFuncCheck {
	if d == nil || cr == nil {
		return nil
	}
	spec := cr.Spec.Discovery
	endpoint := ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain)
	if endpoint == "" {
		return nil
	}
	timeout := d.MetadataTimeout
	if timeout <= 0 {
		timeout = DefaultMetadataFuncTimeout
	}
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	username, password, err := managerCredentials(d.Client, checkCtx, cr)
	if err != nil {
		return &MetadataFuncCheck{Checked: true, Err: err.Error()}
	}
	port := spec.Port
	if port <= 0 {
		port = 5432
	}
	greenEndpoint, greenPort, greenOK := metadataFuncGreenWriterTarget(cr)
	sourceUnsupported := false
	if status := cr.Status.BlueGreen.MetadataFunc; status != nil &&
		status.DeploymentIdentifier != "" &&
		status.DeploymentIdentifier == cr.Status.BlueGreen.DeploymentIdentifier {
		switch {
		case status.SourceSupported != nil:
			sourceUnsupported = !*status.SourceSupported
		case status.Supported != nil && !*status.Supported:
			// Before SourceSupported existed, Unsupported could only come
			// from the source because Green was retried only after errors.
			sourceUnsupported = true
		}
	}
	if sourceUnsupported {
		supported := false
		if greenOK && (greenEndpoint != endpoint || greenPort != port) {
			check := d.checkMetadataFuncEndpoint(checkCtx, cr, greenEndpoint, greenPort, username, password, timeout)
			check.GreenRetry = true
			check.SourceSupported = &supported
			return &check
		}
		return &MetadataFuncCheck{Checked: true, SourceSupported: &supported}
	}

	if !greenOK || greenEndpoint == endpoint && greenPort == port {
		check := d.checkMetadataFuncEndpoint(checkCtx, cr, endpoint, port, username, password, timeout)
		if check.Err != "" {
			// A transport/query failure is not a lifecycle answer. Without a
			// same-deployment Green endpoint there is nothing final to project.
			return nil
		}
		supported := check.Capable
		check.SourceSupported = &supported
		return &check
	}

	sourceDone := make(chan MetadataFuncCheck, 1)
	greenDone := make(chan MetadataFuncCheck, 1)
	go func() {
		sourceDone <- d.checkMetadataFuncEndpoint(checkCtx, cr, endpoint, port, username, password, timeout)
	}()
	go func() {
		greenDone <- d.checkMetadataFuncEndpoint(checkCtx, cr, greenEndpoint, greenPort, username, password, timeout)
	}()

	var source, green *MetadataFuncCheck
	for source == nil || green == nil {
		select {
		case result := <-sourceDone:
			source = &result
			if source.Err == "" {
				supported := source.Capable
				source.SourceSupported = &supported
				if green == nil {
					cancel()
					<-greenDone
				}
				return source
			}
		case result := <-greenDone:
			green = &result
		}
	}
	if source.Capable {
		sourceSupported := true
		source.SourceSupported = &sourceSupported
	}
	green.GreenRetry = true
	green.SourceErr = source.Err
	green.SourceSupported = source.SourceSupported
	if green.Err != "" {
		if source.Err != "" {
			green.Err = fmt.Sprintf(
				"source metadata %s:%d: %s; Green writer metadata %s:%d: %s",
				endpoint, port, source.Err, greenEndpoint, greenPort, green.Err,
			)
		}
	}
	return green
}

// checkMetadataFuncEndpoint uses one fresh connection owned by this check.
func (d *SQLDiscovery) checkMetadataFuncEndpoint(
	ctx context.Context,
	cr *v1alpha1.PgBouncerAurora,
	endpoint string,
	port int32,
	username, password string,
	timeout time.Duration,
) MetadataFuncCheck {
	dsn := discoveryDSN(cr, endpoint, port, username, password, timeout)
	var (
		conn probeConn
		err  error
	)
	if d.metadataDial != nil {
		conn, err = d.metadataDial(ctx, dsn)
	} else {
		conn, err = dial(ctx, dsn)
	}
	if err != nil {
		return MetadataFuncCheck{Checked: true, Err: err.Error()}
	}
	defer conn.Close(context.Background())
	return checkMetadataFunc(ctx, conn)
}

// metadataFuncGreenWriterTarget returns only a same-deployment SQL checkpoint
// endpoint; the fallback never invents an address or starts an RDS call.
func metadataFuncGreenWriterTarget(cr *v1alpha1.PgBouncerAurora) (string, int32, bool) {
	if cr == nil || cr.Status.BlueGreen.DeploymentIdentifier == "" ||
		cr.Status.BlueGreen.TargetDiscovery == nil {
		return "", 0, false
	}
	target := cr.Status.BlueGreen.TargetDiscovery
	if target.DeploymentIdentifier != cr.Status.BlueGreen.DeploymentIdentifier || target.Writer == "" {
		return "", 0, false
	}
	endpoint := target.Endpoints[target.Writer]
	if endpoint == "" {
		return "", 0, false
	}
	port := target.Port
	if port <= 0 {
		port = cr.Spec.Discovery.Port
	}
	if port <= 0 {
		port = 5432
	}
	return endpoint, port, true
}

// query collects topology identity and replica rows from one fresh connection.
// The fast-switchover metadata check uses a separate fresh connection.
func (d *SQLDiscovery) query(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoint string, port int32, username, password string, timeout time.Duration) ([]replicaRow, string, error) {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	connect := dial
	if d.topologyDial != nil {
		connect = d.topologyDial
	}
	conn, err := connect(dialCtx, discoveryDSN(cr, endpoint, port, username, password, timeout))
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
		row, err := scanReplicaRow(rows)
		if err != nil {
			return nil, "", fmt.Errorf("scan replica row: %w", err)
		}
		parsed = append(parsed, row)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return parsed, identity, nil
}

// checkMetadataFunc runs the Aurora fast-switchover metadata function.
// Failures are facts on the check, never lane errors: the topology answer
// stands on its own. Row-at-a-time queries keep capability and lifecycle
// reads on the same short-lived connection.
func checkMetadataFunc(ctx context.Context, conn rowQuerier) MetadataFuncCheck {
	out := MetadataFuncCheck{Checked: true}
	if err := conn.QueryRow(ctx,
		"SELECT to_regproc($1) IS NOT NULL", switchoverFunction).Scan(&out.Capable); err != nil {
		out.Err = fmt.Sprintf("capability: %v", err)
		return out
	}
	if !out.Capable {
		return out
	}
	// The TARGET (green) row carries the switchover state and the green
	// cluster endpoint — the primary bootstrap for target SQL discovery
	// (the RDS API answers the same facts only as the fallback).
	var endpoint *string
	var port *int32
	var status string
	err := conn.QueryRow(ctx,
		"SELECT endpoint, port, status FROM "+switchoverFunction+"(null) WHERE role = $1 LIMIT 1",
		switchoverRoleTarget).Scan(&endpoint, &port, &status)
	if rowNotFound(err) {
		return out
	}
	if err != nil {
		out.Err = fmt.Sprintf("metadata: %v", err)
		return out
	}
	out.Status = status
	if endpoint != nil {
		out.TargetEndpoint = *endpoint
	}
	if port != nil {
		out.TargetPort = *port
	}
	return out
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
