// Synchronous, bounded RDS API observation: TryAcquire -> call -> outcome
// (Success/Busy/Skipped/Timeout/Failed). Never waits on a lock, never
// holds a reconcile past its timeout, and never passes stale cache data off
// as a fresh observation. Durable-cache composition lives in observe.go;
// this file reports only the live call or its denial/failure fact.
//
// The caller chooses an explicit lane. Periodic observation belongs to the
// leader-only runtime worker; only an already-open topology window or reader
// admission may make an inline immediate observation during reconcile.
package observe

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	rdstypes "github.com/aws/aws-sdk-go-v2/service/rds/types"
	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

const (
	// DefaultRDSRefreshInterval is the steady per-cluster observation
	// cadence — the periodic loop's period, an operator flag
	// (--rds-api-interval). This axis is NOT the global rate: it stops one
	// fast-requeuing cluster from wasting calls and eating other clusters'
	// global budget. The central worker keeps status.rds warm, and passes
	// between refreshes read that cache.
	DefaultRDSRefreshInterval = 5 * time.Minute
	// DefaultRDSBlueGreenInterval is the separate, longer Blue/Green
	// describe cadence (--rds-api-bluegreen-interval.1): a
	// deployment appears rarely, so a steady refresh carries the B/G
	// lookup only when this window has elapsed. Immediate passes (an open
	// window) always include it.
	DefaultRDSBlueGreenInterval = 15 * time.Minute
	// DefaultRDSImmediatePerSecond is the per-cluster ticket rate for
	// current-pass control-plane observations.
	DefaultRDSImmediatePerSecond = 2
	// DefaultRDSImmediateTimeout bounds one immediate observation separately
	// from the slower periodic worker.
	DefaultRDSImmediateTimeout = 1500 * time.Millisecond
	// DefaultRDSTimeout bounds one whole observation (all describe calls
	// share the deadline) so a slow control plane cannot hold a reconcile.
	DefaultRDSTimeout = 3 * time.Second
	// DefaultRDSRatePerSecond is the operator-wide ceiling on granted
	// observations, exposed as an operator flag.
	DefaultRDSRatePerSecond = 10
)

// RDSAPI is the narrow slice of the RDS control plane this operator reads.
// The real client satisfies it; tests inject fakes.
type RDSAPI interface {
	DescribeDBClusters(ctx context.Context, params *rds.DescribeDBClustersInput, optFns ...func(*rds.Options)) (*rds.DescribeDBClustersOutput, error)
	DescribeDBInstances(ctx context.Context, params *rds.DescribeDBInstancesInput, optFns ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error)
	DescribeBlueGreenDeployments(ctx context.Context, params *rds.DescribeBlueGreenDeploymentsInput, optFns ...func(*rds.Options)) (*rds.DescribeBlueGreenDeploymentsOutput, error)
}

// RDSTickets is the operator-global rate authority for synchronous RDS
// calls. A CR worker never calls the API on its own judgment — it asks for
// a ticket and takes the denial as a fact when refused.
type RDSTickets struct {
	Now func() time.Time
	// MinGap is the operator-wide floor between any two grants; zero means
	// the default rate (DefaultRDSRatePerSecond).
	MinGap time.Duration

	mu            sync.Mutex
	lastGrant     time.Time
	lastGrantCost int
	clusters      map[string]*rdsClusterSlot
}

type rdsClusterSlot struct {
	inFlight  bool
	lastGrant time.Time
}

// TryAcquire asks for permission to observe one cluster right now. It
// never blocks: the answer is a granted ticket (empty outcome plus a
// release func) or a denial outcome — Busy while another call for the
// same cluster is in flight, Skipped while the per-cluster minimum
// interval or the global gap has not elapsed.
func (t *RDSTickets) TryAcquire(cluster string, minInterval time.Duration) (release func(), outcome string) {
	return t.tryAcquireCost(cluster, minInterval, 1)
}

func (t *RDSTickets) tryAcquireCost(cluster string, minInterval time.Duration, cost int) (release func(), outcome string) {
	if t == nil {
		return func() {}, ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clusters == nil {
		t.clusters = map[string]*rdsClusterSlot{}
	}
	slot, ok := t.clusters[cluster]
	if !ok {
		slot = &rdsClusterSlot{}
		t.clusters[cluster] = slot
	}
	if slot.inFlight {
		return nil, RDSOutcomeBusy
	}
	now := t.ticketNow()
	if !slot.lastGrant.IsZero() && now.Sub(slot.lastGrant) < minInterval {
		return nil, RDSOutcomeSkipped
	}
	gap := t.rateGap(t.lastGrantCost)
	if !t.lastGrant.IsZero() && now.Sub(t.lastGrant) < gap {
		return nil, RDSOutcomeSkipped
	}
	slot.inFlight = true
	slot.lastGrant = now
	t.lastGrant = now
	t.lastGrantCost = cost
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		slot.inFlight = false
	}, ""
}

// TryAcquireBatch reserves one operator-wide grant for a deduplicated set of
// clusters. Busy clusters are denied individually so one immediate observation
// cannot starve unrelated CRs. cost is the maximum number of AWS API calls
// the batch may issue and is charged against the same global rate budget as
// an immediate observation.
func (t *RDSTickets) TryAcquireBatch(clusters []string, cost int) (release func(), granted []string, denied map[string]string) {
	if t == nil {
		return func() {}, uniqueStrings(clusters), nil
	}
	unique := make([]string, 0, len(clusters))
	seen := map[string]struct{}{}
	for _, cluster := range clusters {
		if cluster == "" {
			continue
		}
		if _, ok := seen[cluster]; ok {
			continue
		}
		seen[cluster] = struct{}{}
		unique = append(unique, cluster)
	}
	if len(unique) == 0 {
		return func() {}, nil, nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clusters == nil {
		t.clusters = map[string]*rdsClusterSlot{}
	}
	now := t.ticketNow()
	denied = make(map[string]string)
	for _, cluster := range unique {
		if slot := t.clusters[cluster]; slot != nil && slot.inFlight {
			denied[cluster] = RDSOutcomeBusy
		}
	}
	if gap := t.rateGap(t.lastGrantCost); !t.lastGrant.IsZero() && now.Sub(t.lastGrant) < gap {
		for _, cluster := range unique {
			if _, busy := denied[cluster]; !busy {
				denied[cluster] = RDSOutcomeSkipped
			}
		}
		return func() {}, nil, denied
	}
	for _, cluster := range unique {
		if _, blocked := denied[cluster]; blocked {
			continue
		}
		slot := t.clusters[cluster]
		if slot == nil {
			slot = &rdsClusterSlot{}
			t.clusters[cluster] = slot
		}
		slot.inFlight = true
		slot.lastGrant = now
		granted = append(granted, cluster)
	}
	if len(granted) == 0 {
		return func() {}, nil, denied
	}
	t.lastGrant = now
	t.lastGrantCost = cost
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		for _, cluster := range granted {
			if slot := t.clusters[cluster]; slot != nil {
				slot.inFlight = false
			}
		}
	}, granted, denied
}

func (t *RDSTickets) rateGap(cost int) time.Duration {
	if cost < 1 {
		cost = 1
	}
	gap := t.MinGap
	if gap <= 0 {
		gap = time.Second / DefaultRDSRatePerSecond
	}
	return time.Duration(cost) * gap
}

func (t *RDSTickets) ticketNow() time.Time {
	if t.Now != nil {
		return t.Now()
	}
	return time.Now()
}

// RDSDiscovery reads the RDS control plane once per granted ticket and
// returns everything as facts — a denial, a timeout, and an API error are
// observations too, never plumbing errors.
type RDSDiscovery struct {
	Tickets *RDSTickets
	Now     func() time.Time
	// Region and Timeout are operator-wide configuration. An empty Region
	// deliberately delegates selection to the AWS SDK default chain.
	Region  string
	Timeout time.Duration
	// RefreshInterval is the steady per-cluster cadence and
	// BlueGreenInterval the separate (longer) Blue/Green describe cadence.
	// ImmediatePerSecond and ImmediateTimeout bound current-pass reads.
	// All come from operator flags; zero means the default.
	RefreshInterval    time.Duration
	BlueGreenInterval  time.Duration
	ImmediatePerSecond int
	ImmediateTimeout   time.Duration
	// NewAPI builds a region-bound client. Tests inject it; nil means the
	// real AWS SDK with its default credential chain.
	NewAPI func(ctx context.Context, region string) (RDSAPI, error)

	mu   sync.Mutex
	apis map[string]RDSAPI

	// periodicFailAt holds the last failed periodic attempt per CR. A failure
	// never refreshes the durable cache, so without this hold the due
	// predicate would re-arm every worker tick and a deleted cluster would
	// turn the steady cadence into a request storm (2026-07-22 account
	// throttling incident).
	periodicFailMu sync.Mutex
	periodicFailAt map[types.NamespacedName]time.Time
}

// recordPeriodicOutcome marks or clears the failure hold. Only completed
// attempts count: a ticket denial is not an attempt and must not delay the
// next one.
func (d *RDSDiscovery) recordPeriodicOutcome(key types.NamespacedName, observation RDSObservation, now time.Time) {
	switch observation.Outcome {
	case RDSOutcomeSuccess:
		d.periodicFailMu.Lock()
		delete(d.periodicFailAt, key)
		d.sweepPeriodicHolds(now)
		d.periodicFailMu.Unlock()
	case RDSOutcomeFailed, RDSOutcomeTimeout:
		d.periodicFailMu.Lock()
		if d.periodicFailAt == nil {
			d.periodicFailAt = map[types.NamespacedName]time.Time{}
		}
		d.periodicFailAt[key] = now
		d.sweepPeriodicHolds(now)
		d.periodicFailMu.Unlock()
	}
}

// sweepPeriodicHolds drops entries whose hold expired long ago — a deleted
// CR is never observed again, so without this its entry would outlive it.
// Must run under periodicFailMu.
func (d *RDSDiscovery) sweepPeriodicHolds(now time.Time) {
	interval := d.RefreshInterval
	if interval <= 0 {
		interval = DefaultRDSRefreshInterval
	}
	for key, failedAt := range d.periodicFailAt {
		if now.Sub(failedAt) >= 2*interval {
			delete(d.periodicFailAt, key)
		}
	}
}

func (d *RDSDiscovery) heldAfterFailure(key types.NamespacedName, now time.Time, interval time.Duration) bool {
	d.periodicFailMu.Lock()
	defer d.periodicFailMu.Unlock()
	failedAt, ok := d.periodicFailAt[key]
	return ok && now.Sub(failedAt) < interval
}

// ObservePeriodic performs the central worker's ticketed, bounded steady
// observation. It never inspects topology-window state: normal refresh stays
// a cache producer even while another reconcile is handling a transition.
func (d *RDSDiscovery) ObservePeriodic(ctx context.Context, cr *v1alpha1.PgBouncerAurora) RDSObservation {
	if cr == nil {
		return RDSObservation{}
	}
	floor := d.RefreshInterval
	if floor <= 0 {
		floor = DefaultRDSRefreshInterval
	}
	// The Blue/Green lookup rides its own longer cadence: a
	// steady refresh includes it only when the durable bluegreenRefreshedAt
	// window has elapsed.
	bgInterval := d.BlueGreenInterval
	if bgInterval <= 0 {
		bgInterval = DefaultRDSBlueGreenInterval
	}
	includeBG :=
		cr.Status.RDS.BluegreenRefreshedAt == nil ||
			d.Now().Sub(cr.Status.RDS.BluegreenRefreshedAt.Time) >= bgInterval
	observation := d.observe(ctx, cr, floor, d.Timeout, includeBG, false, false)
	d.recordPeriodicOutcome(types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, observation, d.discoveryNow())
	return observation
}

// PeriodicDue is the single public cadence predicate used by the central
// worker's cached prefilter. ObservePeriodicBatch calls the same calculation
// again on uncached CRs before spending an API ticket.
func (d *RDSDiscovery) PeriodicDue(cr *v1alpha1.PgBouncerAurora) bool {
	coreDue, blueGreenDue := d.periodicDue(cr, d.discoveryNow())
	return coreDue || blueGreenDue
}

func (d *RDSDiscovery) periodicDue(cr *v1alpha1.PgBouncerAurora, now time.Time) (bool, bool) {
	if cr == nil {
		return false, false
	}
	refreshInterval := d.RefreshInterval
	if refreshInterval <= 0 {
		refreshInterval = DefaultRDSRefreshInterval
	}
	blueGreenInterval := d.BlueGreenInterval
	if blueGreenInterval <= 0 {
		blueGreenInterval = DefaultRDSBlueGreenInterval
	}
	coreDue := cr.Status.RDS.RefreshedAt == nil || now.Sub(cr.Status.RDS.RefreshedAt.Time) >= refreshInterval
	blueGreenDue := cr.Status.RDS.BluegreenRefreshedAt == nil || now.Sub(cr.Status.RDS.BluegreenRefreshedAt.Time) >= blueGreenInterval
	// A failed attempt holds the configured cadence: a broken or deleted
	// cluster is re-checked at the steady interval, never at the worker tick.
	if (coreDue || blueGreenDue) &&
		d.heldAfterFailure(types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, now, refreshInterval) {
		return false, false
	}
	return coreDue, blueGreenDue
}

// ObservePeriodicBatch performs one central periodic observation for all due
// CRs in this operator's region. Source cluster and instance facts are
// collected in bulk; when any CR needs its Blue/Green cadence, one deployment
// list, one target-cluster describe, and one target-instance describe serve
// every due CR. The returned map keeps the API fact scoped to each CR for
// independent status writes.
func (d *RDSDiscovery) ObservePeriodicBatch(ctx context.Context, crs []v1alpha1.PgBouncerAurora) map[types.NamespacedName]RDSObservation {
	results := d.observePeriodicBatch(ctx, crs)
	now := d.discoveryNow()
	for key, observation := range results {
		d.recordPeriodicOutcome(key, observation, now)
	}
	return results
}

func (d *RDSDiscovery) observePeriodicBatch(ctx context.Context, crs []v1alpha1.PgBouncerAurora) map[types.NamespacedName]RDSObservation {
	results := make(map[types.NamespacedName]RDSObservation, len(crs))
	if len(crs) == 0 {
		return results
	}
	now := d.discoveryNow()
	type dueCR struct {
		cr        *v1alpha1.PgBouncerAurora
		key       types.NamespacedName
		includeBG bool
	}
	due := make([]dueCR, 0, len(crs))
	clusters := make([]string, 0, len(crs))
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		coreDue, bgDue := d.periodicDue(cr, now)
		if !coreDue && !bgDue {
			results[key] = RDSObservation{Outcome: RDSOutcomeSkipped, ObservedAt: now}
			continue
		}
		// A B/G lookup needs the source cluster ARN. Treat its due CR as a
		// complete source refresh so the A -> B -> C chain stays one pass.
		includeBG := bgDue
		due = append(due, dueCR{cr: cr, key: key, includeBG: includeBG})
		clusters = append(clusters, cr.Spec.Discovery.ClusterName)
	}
	if len(due) == 0 {
		return results
	}
	batchCost := 2
	for _, item := range due {
		if item.includeBG {
			batchCost = 5
			break
		}
	}
	release, granted, denied := d.Tickets.TryAcquireBatch(clusters, batchCost)
	grantedSet := make(map[string]struct{}, len(granted))
	for _, cluster := range granted {
		grantedSet[cluster] = struct{}{}
	}
	permitted := make([]dueCR, 0, len(due))
	for _, item := range due {
		cluster := item.cr.Spec.Discovery.ClusterName
		if outcome, blocked := denied[cluster]; blocked {
			results[item.key] = RDSObservation{Outcome: outcome, ObservedAt: now}
			continue
		}
		if _, ok := grantedSet[cluster]; ok {
			permitted = append(permitted, item)
		}
	}
	if len(permitted) == 0 {
		return results
	}
	defer release()

	timeout := d.Timeout
	if timeout <= 0 {
		timeout = DefaultRDSTimeout
	}
	start := now
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	api, err := d.api(callCtx, d.Region)
	if err != nil {
		for _, item := range permitted {
			results[item.key] = batchFailure(callCtx, err, start, d.discoveryNow())
		}
		return results
	}

	permittedClusters := make([]string, 0, len(permitted))
	for _, item := range permitted {
		permittedClusters = append(permittedClusters, item.cr.Spec.Discovery.ClusterName)
	}
	clusterIDs := uniqueStrings(permittedClusters)
	sourceClusters, err := describeClustersBatch(callCtx, api, clusterIDs)
	if err != nil {
		for _, item := range permitted {
			results[item.key] = batchFailure(callCtx, err, start, d.discoveryNow())
		}
		return results
	}
	sourceInstances, err := describeInstancesBatch(callCtx, api, clusterIDs)
	if err != nil {
		for _, item := range permitted {
			results[item.key] = batchFailure(callCtx, err, start, d.discoveryNow())
		}
		return results
	}

	needsBG := false
	for _, item := range permitted {
		needsBG = needsBG || item.includeBG
	}
	var deployments []rdstypes.BlueGreenDeployment
	var bgErr error
	if needsBG {
		deployments, bgErr = describeBlueGreenBatch(callCtx, api)
	}
	targetARNs := make([]string, 0)
	deploymentBySource := map[string]rdstypes.BlueGreenDeployment{}
	for _, item := range permitted {
		if !item.includeBG {
			continue
		}
		cluster, sourceFound := sourceClusters[item.cr.Spec.Discovery.ClusterName]
		if !sourceFound {
			continue
		}
		deployment, ok := deploymentForCluster(deployments, aws.ToString(cluster.DBClusterArn))
		if ok {
			deploymentBySource[aws.ToString(cluster.DBClusterArn)] = deployment
			targetARNs = append(targetARNs, aws.ToString(deployment.Target))
		}
	}
	targetClusters := map[string]rdstypes.DBCluster{}
	targetInstances := map[string][]rdstypes.DBInstance{}
	if bgErr == nil && len(targetARNs) > 0 {
		targetClusters, bgErr = describeClustersByARNBatch(callCtx, api, uniqueStrings(targetARNs))
		if bgErr == nil {
			targetInstances, bgErr = describeInstancesBatch(callCtx, api, uniqueStrings(targetARNs))
		}
	}

	for _, item := range permitted {
		clusterName := item.cr.Spec.Discovery.ClusterName
		blue, sourceFound := sourceClusters[clusterName]
		if !sourceFound {
			results[item.key] = RDSObservation{
				Outcome:    RDSOutcomeFailed,
				ObservedAt: start,
				Duration:   d.discoveryNow().Sub(start),
				Err:        "cluster not found: " + clusterName,
			}
			continue
		}
		observation := RDSObservation{
			Outcome:    RDSOutcomeSuccess,
			ObservedAt: start,
			Writer:     rdsWriterOf(blue.DBClusterMembers),
			Instances:  rdsInstancesOf(sourceInstances[clusterName]),
		}
		if item.includeBG {
			if bgErr != nil {
				observation.BlueGreen.Err = bgErr.Error()
			} else if aws.ToString(blue.DBClusterArn) == "" {
				observation.BlueGreen.Err = "cluster ARN unavailable"
			} else if deployment, ok := deploymentBySource[aws.ToString(blue.DBClusterArn)]; ok {
				observation.BlueGreen = blueGreenOf(deployment)
				observation.BlueGreen.Checked = true
				targetARN := aws.ToString(deployment.Target)
				target, targetFound := targetClusters[targetARN]
				if targetFound {
					setTargetClusterCoordinates(&observation.BlueGreen, target)
				}
				observation.BlueGreen.TargetWriter = rdsWriterOf(target.DBClusterMembers)
				targetIdentifier := aws.ToString(target.DBClusterIdentifier)
				if !targetFound || targetIdentifier == "" {
					observation.BlueGreen.Partial = true
				}
				observation.BlueGreen.TargetMembers = rdsInstancesOf(targetInstances[targetIdentifier])
				markMissingTargetFacts(&observation.BlueGreen)
			} else {
				observation.BlueGreen = BlueGreenObservation{Checked: true}
			}
		}
		observation.Duration = d.discoveryNow().Sub(start)
		results[item.key] = observation
	}
	return results
}

// ObserveImmediate performs the current-pass supplemental observation using
// the same ticket authority as the periodic worker and the shorter immediate
// floor. Control decides whether the request also needs Blue/Green metadata.
func (d *RDSDiscovery) ObserveImmediate(ctx context.Context, cr *v1alpha1.PgBouncerAurora, scope RDSImmediateScope) RDSObservation {
	if cr == nil {
		return RDSObservation{}
	}
	rate := d.ImmediatePerSecond
	if rate <= 0 {
		rate = DefaultRDSImmediatePerSecond
	}
	timeout := d.ImmediateTimeout
	if timeout <= 0 {
		timeout = DefaultRDSImmediateTimeout
	}
	observation := d.observe(
		ctx,
		cr,
		time.Second/time.Duration(rate),
		timeout,
		scope == RDSImmediateBlueGreen,
		false,
		true,
	)
	observation.ImmediateScope = scope
	return observation
}

func (d *RDSDiscovery) observe(ctx context.Context, cr *v1alpha1.PgBouncerAurora, floor, timeout time.Duration, includeBG, readerAdmission, immediate bool) RDSObservation {
	cluster := cr.Spec.Discovery.ClusterName
	if timeout <= 0 {
		timeout = DefaultRDSTimeout
	}

	cost := 2
	if includeBG {
		cost = 5
	}
	start := d.discoveryNow()
	release, denied := d.Tickets.tryAcquireCost(cluster, floor, cost)
	if denied != "" {
		return RDSObservation{
			Outcome: denied, ObservedAt: start, Duration: d.discoveryNow().Sub(start),
			ReaderAdmission: readerAdmission, Immediate: immediate,
		}
	}
	defer release()

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	observation := d.describe(ctx, cluster, d.Region, includeBG)
	observation.ObservedAt = start
	observation.Duration = d.discoveryNow().Sub(start)
	observation.ReaderAdmission = readerAdmission
	observation.Immediate = immediate
	return observation
}

func (d *RDSDiscovery) discoveryNow() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func batchFailure(ctx context.Context, err error, started, observed time.Time) RDSObservation {
	result := rdsFailure(ctx, err)
	result.ObservedAt = started
	result.Duration = observed.Sub(started)
	return result
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func describeClustersBatch(ctx context.Context, api RDSAPI, identifiers []string) (map[string]rdstypes.DBCluster, error) {
	out, err := describeClustersWithFilter(ctx, api, identifiers)
	if err != nil {
		return nil, err
	}
	clusters := make(map[string]rdstypes.DBCluster, len(out))
	for _, cluster := range out {
		clusters[aws.ToString(cluster.DBClusterIdentifier)] = cluster
	}
	return clusters, nil
}

func describeClustersByARNBatch(ctx context.Context, api RDSAPI, arns []string) (map[string]rdstypes.DBCluster, error) {
	out, err := describeClustersWithFilter(ctx, api, arns)
	if err != nil {
		return nil, err
	}
	clusters := make(map[string]rdstypes.DBCluster, len(out))
	for _, cluster := range out {
		if arn := aws.ToString(cluster.DBClusterArn); arn != "" {
			clusters[arn] = cluster
		}
		if identifier := aws.ToString(cluster.DBClusterIdentifier); identifier != "" {
			clusters[identifier] = cluster
		}
	}
	return clusters, nil
}

func describeClustersWithFilter(ctx context.Context, api RDSAPI, values []string) ([]rdstypes.DBCluster, error) {
	var result []rdstypes.DBCluster
	var marker *string
	for {
		out, err := api.DescribeDBClusters(ctx, &rds.DescribeDBClustersInput{
			Filters:    []rdstypes.Filter{{Name: aws.String("db-cluster-id"), Values: values}},
			Marker:     marker,
			MaxRecords: aws.Int32(100),
		})
		if err != nil {
			return nil, err
		}
		result = append(result, out.DBClusters...)
		if out.Marker == nil || aws.ToString(out.Marker) == "" {
			return result, nil
		}
		marker = out.Marker
	}
}

func describeInstancesBatch(ctx context.Context, api RDSAPI, identifiers []string) (map[string][]rdstypes.DBInstance, error) {
	out, err := describeInstancesWithFilter(ctx, api, identifiers)
	if err != nil {
		return nil, err
	}
	instances := make(map[string][]rdstypes.DBInstance)
	for _, instance := range out {
		cluster := aws.ToString(instance.DBClusterIdentifier)
		instances[cluster] = append(instances[cluster], instance)
	}
	return instances, nil
}

func describeInstancesWithFilter(ctx context.Context, api RDSAPI, values []string) ([]rdstypes.DBInstance, error) {
	var result []rdstypes.DBInstance
	var marker *string
	for {
		out, err := api.DescribeDBInstances(ctx, &rds.DescribeDBInstancesInput{
			Filters:    []rdstypes.Filter{{Name: aws.String("db-cluster-id"), Values: values}},
			Marker:     marker,
			MaxRecords: aws.Int32(100),
		})
		if err != nil {
			return nil, err
		}
		result = append(result, out.DBInstances...)
		if out.Marker == nil || aws.ToString(out.Marker) == "" {
			return result, nil
		}
		marker = out.Marker
	}
}

func describeBlueGreenBatch(ctx context.Context, api RDSAPI) ([]rdstypes.BlueGreenDeployment, error) {
	var result []rdstypes.BlueGreenDeployment
	var marker *string
	for {
		out, err := api.DescribeBlueGreenDeployments(ctx, &rds.DescribeBlueGreenDeploymentsInput{
			Marker:     marker,
			MaxRecords: aws.Int32(100),
		})
		if err != nil {
			return nil, err
		}
		result = append(result, out.BlueGreenDeployments...)
		if out.Marker == nil || aws.ToString(out.Marker) == "" {
			return result, nil
		}
		marker = out.Marker
	}
}

func deploymentForCluster(deployments []rdstypes.BlueGreenDeployment, clusterARN string) (rdstypes.BlueGreenDeployment, bool) {
	if clusterARN == "" {
		return rdstypes.BlueGreenDeployment{}, false
	}
	for _, deployment := range deployments {
		if aws.ToString(deployment.Source) == clusterARN || aws.ToString(deployment.Target) == clusterARN {
			return deployment, true
		}
	}
	return rdstypes.BlueGreenDeployment{}, false
}

func (d *RDSDiscovery) describe(ctx context.Context, cluster, region string, includeBG bool) RDSObservation {
	api, err := d.api(ctx, region)
	if err != nil {
		return rdsFailure(ctx, err)
	}

	clusterOut, err := api.DescribeDBClusters(ctx, &rds.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String(cluster),
	})
	if err != nil {
		return rdsFailure(ctx, err)
	}
	if len(clusterOut.DBClusters) == 0 {
		return RDSObservation{Outcome: RDSOutcomeFailed, Err: "cluster not found: " + cluster}
	}
	blue := clusterOut.DBClusters[0]

	instancesOut, err := api.DescribeDBInstances(ctx, &rds.DescribeDBInstancesInput{
		Filters: []rdstypes.Filter{{Name: aws.String("db-cluster-id"), Values: []string{cluster}}},
	})
	if err != nil {
		return rdsFailure(ctx, err)
	}

	observation := RDSObservation{
		Outcome:   RDSOutcomeSuccess,
		Writer:    rdsWriterOf(blue.DBClusterMembers),
		Instances: rdsInstancesOf(instancesOut.DBInstances),
	}

	// Blue/green enrichment: the deployment is looked up by this cluster's
	// ARN on both sides of the pair, because AWS renames the clusters when
	// the switchover completes. The core topology above already succeeded,
	// so a describe error here is NOT a failed observation — but it also is
	// NOT "no deployment": Checked stays false so control abstains from
	// treating absence as a vanished switchover. A refresh
	// whose B/G cadence has not elapsed skips the lookup the same honest
	// way: Checked=false (not looked), never a conclusive absence.
	if !includeBG {
		return observation
	}
	clusterARN := aws.ToString(blue.DBClusterArn)
	deployment, found, bgErr := d.findBlueGreen(ctx, api, clusterARN)
	switch {
	case clusterARN == "":
		// Without the cluster ARN neither side was queried — inconclusive,
		// never a conclusive absence.
		observation.BlueGreen = BlueGreenObservation{Err: "cluster ARN unavailable"}
	case bgErr != nil:
		observation.BlueGreen = BlueGreenObservation{Err: bgErr.Error()}
	case found:
		observation.BlueGreen = blueGreenOf(deployment)
		observation.BlueGreen.Checked = true
		target := d.greenTarget(ctx, api, aws.ToString(deployment.Target))
		mergeTargetClusterObservation(&observation.BlueGreen, target)
		markMissingTargetFacts(&observation.BlueGreen)
	default:
		// Both sides answered and none matched: conclusively absent.
		observation.BlueGreen = BlueGreenObservation{Checked: true}
	}
	return observation
}

// greenTarget reads the target cluster role and every target member as one
// observation. A partial response is retained for status but cannot authorize
// a destructive switch.
func (d *RDSDiscovery) greenTarget(ctx context.Context, api RDSAPI, targetARN string) BlueGreenObservation {
	out := BlueGreenObservation{}
	name := arnName(targetARN)
	if name == "" {
		out.Partial = true
		return out
	}
	clusters, err := api.DescribeDBClusters(ctx, &rds.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String(name),
	})
	if err != nil || len(clusters.DBClusters) == 0 {
		out.Partial = true
		return out
	}
	setTargetClusterCoordinates(&out, clusters.DBClusters[0])
	out.TargetWriter = rdsWriterOf(clusters.DBClusters[0].DBClusterMembers)
	instances, err := api.DescribeDBInstances(ctx, &rds.DescribeDBInstancesInput{
		Filters: []rdstypes.Filter{{Name: aws.String("db-cluster-id"), Values: []string{name}}},
	})
	if err != nil {
		out.Partial = true
		return out
	}
	out.TargetMembers = rdsInstancesOf(instances.DBInstances)
	return out
}

// setTargetClusterCoordinates records only the connection bootstrap facts
// needed by target SQL discovery. RDS roles and members remain advisory.
func setTargetClusterCoordinates(view *BlueGreenObservation, cluster rdstypes.DBCluster) {
	if view == nil {
		return
	}
	view.TargetClusterIdentifier = aws.ToString(cluster.DBClusterIdentifier)
	view.TargetWriterEndpoint = aws.ToString(cluster.Endpoint)
	view.TargetReaderEndpoint = aws.ToString(cluster.ReaderEndpoint)
	view.TargetPort = aws.ToInt32(cluster.Port)
}

// mergeTargetClusterObservation copies the target-cluster half of a live RDS
// observation without changing deployment lifecycle facts already collected.
func mergeTargetClusterObservation(destination *BlueGreenObservation, target BlueGreenObservation) {
	if destination == nil {
		return
	}
	destination.TargetClusterIdentifier = target.TargetClusterIdentifier
	destination.TargetWriterEndpoint = target.TargetWriterEndpoint
	destination.TargetReaderEndpoint = target.TargetReaderEndpoint
	destination.TargetPort = target.TargetPort
	destination.TargetWriter = target.TargetWriter
	destination.TargetMembers = target.TargetMembers
	destination.Partial = target.Partial
}

// findBlueGreen looks the deployment up as source first, then as target.
// It is conclusive only when BOTH describe calls succeed: any error is
// returned so the caller abstains rather than reading a transient failure
// as "no deployment".
func (d *RDSDiscovery) findBlueGreen(ctx context.Context, api RDSAPI, clusterARN string) (rdstypes.BlueGreenDeployment, bool, error) {
	if clusterARN == "" {
		return rdstypes.BlueGreenDeployment{}, false, nil
	}
	for _, side := range []string{"source", "target"} {
		out, err := api.DescribeBlueGreenDeployments(ctx, &rds.DescribeBlueGreenDeploymentsInput{
			Filters: []rdstypes.Filter{{Name: aws.String(side), Values: []string{clusterARN}}},
		})
		if err != nil {
			return rdstypes.BlueGreenDeployment{}, false, err
		}
		if len(out.BlueGreenDeployments) > 0 {
			return out.BlueGreenDeployments[0], true, nil
		}
	}
	return rdstypes.BlueGreenDeployment{}, false, nil
}

func (d *RDSDiscovery) api(ctx context.Context, region string) (RDSAPI, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if api, ok := d.apis[region]; ok {
		return api, nil
	}
	build := d.NewAPI
	if build == nil {
		build = newRDSClient
	}
	api, err := build(ctx, region)
	if err != nil {
		return nil, err
	}
	if d.apis == nil {
		d.apis = map[string]RDSAPI{}
	}
	d.apis[region] = api
	return api, nil
}

func newRDSClient(ctx context.Context, region string) (RDSAPI, error) {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return rds.NewFromConfig(cfg), nil
}

// rdsFailure classifies one failed call: a deadline hit is Timeout,
// everything else is Failed. Both carry the error text as a fact.
func rdsFailure(ctx context.Context, err error) RDSObservation {
	outcome := RDSOutcomeFailed
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		outcome = RDSOutcomeTimeout
	}
	return RDSObservation{Outcome: outcome, Err: err.Error()}
}

// rdsWriterOf reads the writer from the cluster membership list.
func rdsWriterOf(members []rdstypes.DBClusterMember) string {
	for _, member := range members {
		if aws.ToBool(member.IsClusterWriter) {
			return strings.TrimSpace(aws.ToString(member.DBInstanceIdentifier))
		}
	}
	return ""
}

// rdsInstancesOf maps the instance list to facts, keyed by instance name.
// DbiResourceId is the immutable physical identity retained for status and
// Blue/Green mapping. Reader admission does not turn a DBI-only change into
// a ConfigMap generation when its hostname is unchanged.
func rdsInstancesOf(instances []rdstypes.DBInstance) map[string]RDSInstance {
	out := map[string]RDSInstance{}
	for _, instance := range instances {
		name := strings.TrimSpace(aws.ToString(instance.DBInstanceIdentifier))
		if name == "" {
			continue
		}
		fact := RDSInstance{
			Status: aws.ToString(instance.DBInstanceStatus),
			AZ:     aws.ToString(instance.AvailabilityZone),
			DBI:    aws.ToString(instance.DbiResourceId),
		}
		if instance.Endpoint != nil {
			fact.Endpoint = aws.ToString(instance.Endpoint.Address)
			fact.Port = aws.ToInt32(instance.Endpoint.Port)
		}
		out[name] = fact
	}
	return out
}

// blueGreenOf preserves the deployment and every raw SwitchoverDetails row.
// Relations are audit facts only; current target roles come from the target
// cluster describe and direct monitor.
func blueGreenOf(deployment rdstypes.BlueGreenDeployment) BlueGreenObservation {
	observation := BlueGreenObservation{
		DeploymentIdentifier: strings.TrimSpace(aws.ToString(deployment.BlueGreenDeploymentIdentifier)),
		Exists:               true,
		Status:               aws.ToString(deployment.Status),
	}
	for _, detail := range deployment.SwitchoverDetails {
		source := strings.TrimSpace(aws.ToString(detail.SourceMember))
		target := strings.TrimSpace(aws.ToString(detail.TargetMember))
		if strings.Contains(source, ":cluster:") || strings.Contains(target, ":cluster:") {
			// The cluster pair is already carried by the target cluster facts.
			continue
		}
		// Instance ARNs compact to names; an empty side stays empty — it is
		// a meaningful MISSING_SOURCE/MISSING_TARGET fact.
		sourceName, _ := relationInstanceName(source)
		targetName, _ := relationInstanceName(target)
		observation.Relations = append(observation.Relations, BlueGreenRelation{
			SourceName: sourceName,
			TargetName: targetName,
			Status:     strings.TrimSpace(aws.ToString(detail.Status)),
		})
	}
	return observation
}

func markMissingTargetFacts(observation *BlueGreenObservation) {
	if observation == nil {
		return
	}
	if observation.TargetWriter != "" {
		if _, ok := observation.TargetMembers[observation.TargetWriter]; !ok {
			observation.Partial = true
		}
	}
	for _, relation := range observation.Relations {
		if relation.TargetName == "" {
			continue
		}
		if _, ok := observation.TargetMembers[relation.TargetName]; !ok {
			observation.Partial = true
		}
	}
}

func relationInstanceName(member string) (string, bool) {
	member = strings.TrimSpace(member)
	if member == "" || strings.Contains(member, ":cluster:") {
		return "", false
	}
	if strings.Contains(member, ":db:") {
		return arnName(member), true
	}
	return member, true
}

// arnName returns the resource name of an ARN — the segment after the
// last colon.
func arnName(arn string) string {
	if arn == "" {
		return ""
	}
	parts := strings.Split(arn, ":")
	return parts[len(parts)-1]
}
