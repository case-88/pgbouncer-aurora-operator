// Synchronous, bounded RDS API observation: TryAcquire -> call -> outcome
// (Success/Busy/Skipped/Timeout/Failed). Never waits on a lock, never
// holds a reconcile past its timeout, and never passes stale cache data off
// as a fresh observation. Durable-cache composition lives in observe.go;
// this file reports only the live call or its denial/failure fact.
//
// The caller chooses an explicit lane. Periodic observation belongs to the
// leader-only runtime worker; only an already-open topology window or reader
// admission may make an inline urgent observation during reconcile.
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
	// lookup only when this window has elapsed. Urgent passes (an open
	// window) always include it.
	DefaultRDSBlueGreenInterval = 15 * time.Minute
	// DefaultRDSUrgentInterval is the per-cluster floor while a scenario
	// needs fresh control-plane answers NOW (an open blue/green or failover
	// window, or healthy reader admission without Fresh metadata) — the
	// immediate path's minimum spacing, an operator flag.
	DefaultRDSUrgentInterval = 5 * time.Second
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

	mu        sync.Mutex
	lastGrant time.Time
	clusters  map[string]*rdsClusterSlot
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
	now := t.Now()
	if !slot.lastGrant.IsZero() && now.Sub(slot.lastGrant) < minInterval {
		return nil, RDSOutcomeSkipped
	}
	gap := t.MinGap
	if gap <= 0 {
		gap = time.Second / DefaultRDSRatePerSecond
	}
	if !t.lastGrant.IsZero() && now.Sub(t.lastGrant) < gap {
		return nil, RDSOutcomeSkipped
	}
	slot.inFlight = true
	slot.lastGrant = now
	t.lastGrant = now
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		slot.inFlight = false
	}, ""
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
	// RefreshInterval is the steady per-cluster cadence,
	// BlueGreenInterval the separate (longer) Blue/Green describe cadence,
	// and UrgentInterval the floor while a scenario needs fresh answers
	// now. All come from operator flags; zero means the default.
	RefreshInterval   time.Duration
	BlueGreenInterval time.Duration
	UrgentInterval    time.Duration
	// NewAPI builds a region-bound client. Tests inject it; nil means the
	// real AWS SDK with its default credential chain.
	NewAPI func(ctx context.Context, region string) (RDSAPI, error)

	mu   sync.Mutex
	apis map[string]RDSAPI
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
	return d.observe(ctx, cr, floor, includeBG, false, false)
}

// ObserveWindowUrgent performs the current-pass supplemental observation for
// an already-open failover or Blue/Green window. It uses the same ticket
// authority as the periodic worker but the shorter urgent floor, and always
// includes the Blue/Green describe because stale periodic state must not
// decide an active switch.
func (d *RDSDiscovery) ObserveWindowUrgent(ctx context.Context, cr *v1alpha1.PgBouncerAurora) RDSObservation {
	if cr == nil {
		return RDSObservation{}
	}
	floor := d.UrgentInterval
	if floor <= 0 {
		floor = DefaultRDSUrgentInterval
	}
	return d.observe(ctx, cr, floor, true, false, true)
}

// ObserveReaderAdmission makes the bounded metadata attempt for a healthy new
// reader candidate. Reader admission is the only non-window path allowed to
// request an urgent RDS read. Ticket denial is a fact, never a retry loop or
// topology freeze.
func (d *RDSDiscovery) ObserveReaderAdmission(ctx context.Context, cr *v1alpha1.PgBouncerAurora) RDSObservation {
	if cr == nil {
		return RDSObservation{}
	}
	floor := d.UrgentInterval
	if floor <= 0 {
		floor = DefaultRDSUrgentInterval
	}
	// Admission needs instance metadata only. The normal window path remains
	// the sole source that pays for a Blue/Green deployment describe.
	return d.observe(ctx, cr, floor, false, true, false)
}

func (d *RDSDiscovery) observe(ctx context.Context, cr *v1alpha1.PgBouncerAurora, floor time.Duration, includeBG, readerAdmission, urgent bool) RDSObservation {
	cluster := cr.Spec.Discovery.ClusterName
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = DefaultRDSTimeout
	}

	release, denied := d.Tickets.TryAcquire(cluster, floor)
	if denied != "" {
		return RDSObservation{Outcome: denied, ReaderAdmission: readerAdmission, Urgent: urgent}
	}
	defer release()

	start := d.Now()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	observation := d.describe(ctx, cluster, d.Region, includeBG)
	observation.ObservedAt = start
	observation.Duration = d.Now().Sub(start)
	observation.ReaderAdmission = readerAdmission
	observation.Urgent = urgent
	return observation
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
		observation.BlueGreen.GreenWriter = d.greenWriter(ctx, api, aws.ToString(deployment.Target))
		observation.BlueGreen.GreenInstances = d.greenInstances(ctx, api, observation.BlueGreen.PairsByBlue)
	default:
		// Both sides answered and none matched: conclusively absent.
		observation.BlueGreen = BlueGreenObservation{Checked: true}
	}
	return observation
}

// greenInstances reads the green-side instances by name — their endpoints
// and DBI identities are the switch coordinates. Best effort like the
// rest of the green view.
func (d *RDSDiscovery) greenInstances(ctx context.Context, api RDSAPI, pairsByBlue map[string]string) map[string]RDSInstance {
	if len(pairsByBlue) == 0 {
		return nil
	}
	names := make([]string, 0, len(pairsByBlue))
	for _, green := range pairsByBlue {
		names = append(names, green)
	}
	out, err := api.DescribeDBInstances(ctx, &rds.DescribeDBInstancesInput{
		Filters: []rdstypes.Filter{{Name: aws.String("db-instance-id"), Values: names}},
	})
	if err != nil {
		return nil
	}
	return rdsInstancesOf(out.DBInstances)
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
			Filters: []rdstypes.Filter{{Name: aws.String("blue-green-deployment-" + side), Values: []string{clusterARN}}},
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

// greenWriter resolves the green cluster's current writer. Best effort:
// after a completed switchover the green cluster may already be renamed
// or deleted, and an empty answer is the honest fact for that.
func (d *RDSDiscovery) greenWriter(ctx context.Context, api RDSAPI, targetARN string) string {
	name := arnName(targetARN)
	if name == "" {
		return ""
	}
	out, err := api.DescribeDBClusters(ctx, &rds.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String(name),
	})
	if err != nil || len(out.DBClusters) == 0 {
		return ""
	}
	return rdsWriterOf(out.DBClusters[0].DBClusterMembers)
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

// blueGreenOf maps one deployment to facts. Instance pairs come from the
// switchover details whose members are instance ARNs; the cluster-level
// pair row is skipped.
func blueGreenOf(deployment rdstypes.BlueGreenDeployment) BlueGreenObservation {
	observation := BlueGreenObservation{
		Exists: true,
		Status: aws.ToString(deployment.Status),
	}
	for _, detail := range deployment.SwitchoverDetails {
		source := aws.ToString(detail.SourceMember)
		target := aws.ToString(detail.TargetMember)
		if !strings.Contains(source, ":db:") || !strings.Contains(target, ":db:") {
			continue
		}
		if observation.PairsByBlue == nil {
			observation.PairsByBlue = map[string]string{}
		}
		observation.PairsByBlue[arnName(source)] = arnName(target)
	}
	return observation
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
