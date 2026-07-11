package observe

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

type fakeRDSClient struct {
	seenClusters   []string
	seenInstances  []string
	seenBlueGreen  []string
	clusterMembers []types.DBClusterMember
	clusterArn     *string
	blueGreen      []types.BlueGreenDeployment
	data           map[string]types.DBInstance
	err            error
}

func (f *fakeRDSClient) DescribeDBClusters(ctx context.Context, params *rds.DescribeDBClustersInput, optFns ...func(*rds.Options)) (*rds.DescribeDBClustersOutput, error) {
	if params.DBClusterIdentifier != nil {
		f.seenClusters = append(f.seenClusters, *params.DBClusterIdentifier)
	}
	if f.err != nil {
		return nil, f.err
	}
	return &rds.DescribeDBClustersOutput{DBClusters: []types.DBCluster{{DBClusterIdentifier: stringPtr(rdsTestClusterName), DBClusterArn: f.clusterArn, DBClusterMembers: f.clusterMembers}}}, nil
}

func (f *fakeRDSClient) DescribeDBInstances(ctx context.Context, params *rds.DescribeDBInstancesInput, optFns ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error) {
	clusterID := clusterIDFromDescribeInput(params)
	f.seenInstances = append(f.seenInstances, clusterID)
	if f.err != nil {
		return nil, f.err
	}
	instances := make([]types.DBInstance, 0, len(f.data))
	for _, instance := range f.data {
		instances = append(instances, instance)
	}
	return &rds.DescribeDBInstancesOutput{DBInstances: instances}, nil
}

func (f *fakeRDSClient) DescribeBlueGreenDeployments(ctx context.Context, params *rds.DescribeBlueGreenDeploymentsInput, optFns ...func(*rds.Options)) (*rds.DescribeBlueGreenDeploymentsOutput, error) {
	if f.err != nil {
		return nil, f.err
	}
	for _, filter := range params.Filters {
		f.seenBlueGreen = append(f.seenBlueGreen, fmt.Sprintf("%s=%s", aws.ToString(filter.Name), strings.Join(filter.Values, ",")))
	}
	return &rds.DescribeBlueGreenDeploymentsOutput{BlueGreenDeployments: f.blueGreen}, nil
}

const rdsTestClusterName = "pg-poc"

func TestRDSMetadataResolverResolve(t *testing.T) {
	az := "ap-northeast-2a"
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1")},
	}}
	resolver := RDSMetadataResolver{Client: client}
	metadata, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(client.seenClusters, []string{rdsTestClusterName}) {
		t.Fatalf("seen clusters = %#v", client.seenClusters)
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("seen instances = %#v", client.seenInstances)
	}
	got := metadata["db-1"]
	if got.InstanceName != "db-1" || got.AvailabilityZone != az || got.DbiResourceId != "dbi-db-1" || got.Status != "available" {
		t.Fatalf("metadata = %#v", got)
	}
}

func TestRDSMetadataResolverIncludesClusterWriterFlag(t *testing.T) {
	az := "ap-northeast-2a"
	clusterArn := "arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-a"
	client := &fakeRDSClient{
		clusterArn: &clusterArn,
		clusterMembers: []types.DBClusterMember{
			{DBInstanceIdentifier: stringPtr("db-1"), IsClusterWriter: boolPtr(true)},
			{DBInstanceIdentifier: stringPtr("db-2"), IsClusterWriter: boolPtr(false)},
		},
		data: map[string]types.DBInstance{
			"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1"), DBInstanceArn: stringPtr("arn:aws:rds:ap-northeast-2:123456789012:db:db-1")},
			"db-2": {DBInstanceIdentifier: stringPtr("db-2"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-2"), DBInstanceArn: stringPtr("arn:aws:rds:ap-northeast-2:123456789012:db:db-2")},
		},
	}
	resolver := RDSMetadataResolver{Client: client}

	metadata, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1", "db-2"})
	if err != nil {
		t.Fatal(err)
	}
	if !metadata["db-1"].ClusterWriterKnown || !metadata["db-1"].IsClusterWriter {
		t.Fatalf("writer metadata missing cluster writer flag: %#v", metadata["db-1"])
	}
	if !metadata["db-2"].ClusterWriterKnown || metadata["db-2"].IsClusterWriter {
		t.Fatalf("reader metadata missing cluster writer false flag: %#v", metadata["db-2"])
	}
	if metadata["db-1"].ClusterArn != clusterArn || metadata["db-1"].InstanceArn == "" {
		t.Fatalf("metadata missing ARN fields: %#v", metadata["db-1"])
	}
}

func TestRDSMetadataResolverRefreshBlueGreenDeployments(t *testing.T) {
	sourceArn := "arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-a"
	targetArn := "arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-a-green"
	client := &fakeRDSClient{blueGreen: []types.BlueGreenDeployment{{
		BlueGreenDeploymentIdentifier: stringPtr("bgd-1"),
		BlueGreenDeploymentName:       stringPtr("pg-a-bgd"),
		Status:                        stringPtr("SWITCHOVER_IN_PROGRESS"),
		Source:                        stringPtr(sourceArn),
		Target:                        stringPtr(targetArn),
		SwitchoverDetails: []types.SwitchoverDetail{{
			SourceMember: stringPtr("arn:aws:rds:ap-northeast-2:123456789012:db:pg-a-0"),
			TargetMember: stringPtr("arn:aws:rds:ap-northeast-2:123456789012:db:pg-a-0-green-t88kol"),
			Status:       stringPtr("SWITCHOVER_IN_PROGRESS"),
		}},
	}}}
	resolver := RDSMetadataResolver{Client: client}

	deployments, err := resolver.RefreshBlueGreenDeployments(context.Background(), []string{sourceArn})
	if err != nil {
		t.Fatal(err)
	}
	if len(deployments) != 1 {
		t.Fatalf("blue/green deployments = %#v", deployments)
	}
	got := deployments[0]
	if got.Identifier != "bgd-1" || got.Status != "SWITCHOVER_IN_PROGRESS" || got.Source != sourceArn || got.Target != targetArn {
		t.Fatalf("deployment metadata mismatch: %#v", got)
	}
	if len(got.SwitchoverDetails) != 1 || got.SwitchoverDetails[0].TargetMember == "" {
		t.Fatalf("switchover details mismatch: %#v", got.SwitchoverDetails)
	}
	if len(client.seenBlueGreen) != 2 || !strings.HasPrefix(client.seenBlueGreen[0], "source=") || !strings.HasPrefix(client.seenBlueGreen[1], "target=") {
		t.Fatalf("expected source and target filters: %#v", client.seenBlueGreen)
	}
}

func TestRDSMetadataResolverUsesCacheWithinTTL(t *testing.T) {
	az := "ap-northeast-2a"
	addr := "db-1.example"
	addr2 := "db-2.example"
	now := time.Date(2026, 6, 22, 1, 0, 0, 0, time.UTC)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1"), Endpoint: &types.Endpoint{Address: &addr}},
		"db-2": {DBInstanceIdentifier: stringPtr("db-2"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-2"), Endpoint: &types.Endpoint{Address: &addr2}},
	}}
	resolver := RDSMetadataResolver{Client: client, CacheTTL: time.Minute, Now: func() time.Time { return now }}

	if _, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1", "db-2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1", "db-2"}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("cache should avoid second API call, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverCacheTTLDefaultAndOverride(t *testing.T) {
	if got := (&RDSMetadataResolver{}).cacheTTL(); got != time.Minute {
		t.Fatalf("default cache ttl mismatch: %v", got)
	}
	if got := (&RDSMetadataResolver{CacheTTL: 30 * time.Second}).cacheTTL(); got != 30*time.Second {
		t.Fatalf("override cache ttl mismatch: %v", got)
	}
}

func TestRDSMetadataResolverCachesZoneMetadataWithoutEndpoint(t *testing.T) {
	az := "ap-northeast-2a"
	now := time.Date(2026, 6, 22, 1, 0, 0, 0, time.UTC)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1")},
	}}
	resolver := RDSMetadataResolver{Client: client, CacheTTL: time.Minute, Now: func() time.Time { return now }}

	first, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if first["db-1"].AvailabilityZone != az {
		t.Fatalf("first metadata should include AZ: %#v", first["db-1"])
	}

	client.data = map[string]types.DBInstance{}
	second, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if second["db-1"].AvailabilityZone != az {
		t.Fatalf("zone metadata should be served from cache: %#v", second["db-1"])
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("zone metadata should be cached, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverCachesMissingAZUntilTTL(t *testing.T) {
	az := "ap-northeast-2a"
	addr := "db-1.example"
	now := time.Date(2026, 6, 22, 1, 0, 0, 0, time.UTC)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), Endpoint: &types.Endpoint{Address: &addr}},
	}}
	resolver := RDSMetadataResolver{Client: client, CacheTTL: time.Minute, Now: func() time.Time { return now }}
	resource := rdsSampleResource()

	first, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if first["db-1"].AvailabilityZone != "" {
		t.Fatalf("first metadata should miss zone: %#v", first["db-1"])
	}

	client.data["db-1"] = types.DBInstance{DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1"), Endpoint: &types.Endpoint{Address: &addr}}
	second, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if second["db-1"].AvailabilityZone != "" {
		t.Fatalf("missing zone metadata should be cached until TTL: %#v", second["db-1"])
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("missing zone metadata should be cached, seen = %#v", client.seenInstances)
	}
	now = now.Add(2 * time.Minute)
	third, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if third["db-1"].AvailabilityZone != az {
		t.Fatalf("missing zone metadata should refresh after TTL: %#v", third["db-1"])
	}
}

func TestRDSMetadataResolverCachesMissingDbiResourceIdUntilTTL(t *testing.T) {
	az := "ap-northeast-2a"
	now := time.Date(2026, 6, 22, 1, 0, 0, 0, time.UTC)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az},
	}}
	resolver := RDSMetadataResolver{Client: client, CacheTTL: time.Minute, Now: func() time.Time { return now }}
	resource := rdsSampleResource()

	first, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if first["db-1"].DbiResourceId != "" {
		t.Fatalf("first metadata should miss dbi resource id: %#v", first["db-1"])
	}

	client.data = map[string]types.DBInstance{}
	second, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if second["db-1"].DbiResourceId != "" {
		t.Fatalf("missing dbi resource id metadata should be cached until TTL: %#v", second["db-1"])
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("missing dbi resource id metadata should be cached, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverBypassesCacheForReappearedMissingInstance(t *testing.T) {
	azA := "ap-northeast-2a"
	azC := "ap-northeast-2c"
	now := time.Date(2026, 6, 22, 1, 0, 0, 0, time.UTC)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &azA, DbiResourceId: stringPtr("dbi-old")},
	}}
	resolver := RDSMetadataResolver{Client: client, CacheTTL: time.Minute, Now: func() time.Time { return now }}

	if _, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"}); err != nil {
		t.Fatal(err)
	}

	resource := rdsSampleResource()
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{InstanceName: "db-1"}}
	client.data["db-1"] = types.DBInstance{DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &azC, DbiResourceId: stringPtr("dbi-new")}
	second, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if second["db-1"].AvailabilityZone != azC || second["db-1"].DbiResourceId != "dbi-new" {
		t.Fatalf("reappeared instance should use fresh metadata: %#v", second["db-1"])
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName, rdsTestClusterName}) {
		t.Fatalf("reappeared instance should bypass cache, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverDoesNotUseStaleCacheOnRefreshError(t *testing.T) {
	az := "ap-northeast-2a"
	addr := "db-1.example"
	now := time.Date(2026, 6, 22, 1, 0, 0, 0, time.UTC)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1"), Endpoint: &types.Endpoint{Address: &addr}},
	}}
	resolver := RDSMetadataResolver{Client: client, CacheTTL: time.Minute, Now: func() time.Time { return now }}

	if _, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	client.err = errors.New("rds unavailable")
	metadata, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err == nil {
		t.Fatalf("expected refresh error, got metadata=%#v", metadata)
	}
	if !reflect.DeepEqual(client.seenClusters, []string{rdsTestClusterName, rdsTestClusterName}) {
		t.Fatalf("cluster refresh should be attempted once, seen = %#v", client.seenClusters)
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("instance refresh should not run after cluster error, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverDoesNotUseStaleCacheOnIncompleteRefresh(t *testing.T) {
	az := "ap-northeast-2a"
	addr := "db-1.example"
	now := time.Date(2026, 6, 22, 1, 0, 0, 0, time.UTC)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1"), Endpoint: &types.Endpoint{Address: &addr}},
	}}
	resolver := RDSMetadataResolver{Client: client, CacheTTL: time.Minute, Now: func() time.Time { return now }}

	if _, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	client.data = map[string]types.DBInstance{}
	metadata, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err != nil {
		t.Fatalf("incomplete metadata refresh should not be fatal: %v", err)
	}
	if len(metadata) != 0 {
		t.Fatalf("stale metadata must not be returned after incomplete refresh: %#v", metadata)
	}
}

type fakeWaitLimiter struct {
	calls int
	err   error
}

func (f *fakeWaitLimiter) Wait(ctx context.Context) error {
	f.calls++
	return f.err
}

func TestRDSMetadataResolverBatchLookupAndRateLimit(t *testing.T) {
	az := "ap-northeast-2a"
	addr1 := "db-1.example"
	addr2 := "db-2.example"
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1"), Endpoint: &types.Endpoint{Address: &addr1}},
		"db-2": {DBInstanceIdentifier: stringPtr("db-2"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-2"), Endpoint: &types.Endpoint{Address: &addr2}},
	}}
	limiter := &fakeWaitLimiter{}
	resolver := RDSMetadataResolver{Client: client, RateLimiter: limiter}

	metadata, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-2", "db-1", "db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if limiter.calls != 2 {
		t.Fatalf("limiter calls = %d", limiter.calls)
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("expected one cluster inventory call, seen = %#v", client.seenInstances)
	}
	if metadata["db-1"].AvailabilityZone != az || metadata["db-2"].AvailabilityZone != az {
		t.Fatalf("metadata = %#v", metadata)
	}
}

func TestRDSMetadataResolverReturnsLimiterError(t *testing.T) {
	limiter := &fakeWaitLimiter{err: errors.New("rate limited")}
	resolver := RDSMetadataResolver{Client: &fakeRDSClient{}, RateLimiter: limiter}
	if _, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"}); err == nil {
		t.Fatal("expected limiter error")
	}
}

func TestRDSMetadataResolverCachedOnlyDoesNotCallAWSOnCacheMiss(t *testing.T) {
	client := &fakeRDSClient{data: map[string]types.DBInstance{}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true}
	metadata, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(metadata) != 0 {
		t.Fatalf("cache miss should return empty metadata: %#v", metadata)
	}
	if len(client.seenClusters) != 0 || len(client.seenInstances) != 0 {
		t.Fatalf("cached-only resolve must not call AWS: clusters=%#v instances=%#v", client.seenClusters, client.seenInstances)
	}
}

func TestRDSMetadataResolverRefreshClusterRequiresClient(t *testing.T) {
	_, err := (&RDSMetadataResolver{}).RefreshCluster(context.Background(), rdsTestClusterName)
	if err == nil || err.Error() != "rds client is nil" {
		t.Fatalf("expected nil client error, got %v", err)
	}
}

func TestRDSMetadataResolverCachedOnlyUsesSharedCache(t *testing.T) {
	az := "ap-northeast-2a"
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1")},
	}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true}
	if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
		t.Fatal(err)
	}
	client.data = map[string]types.DBInstance{}
	metadata, err := resolver.Resolve(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if metadata["db-1"].AvailabilityZone != az {
		t.Fatalf("cached metadata = %#v", metadata)
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("cached-only resolve should not refresh, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverResolveFreshReportsSharedCacheHit(t *testing.T) {
	az := "ap-northeast-2a"
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("deleting"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1")},
	}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true}
	if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
		t.Fatal(err)
	}
	client.data = map[string]types.DBInstance{}

	result, err := resolver.ResolveFresh(context.Background(), rdsSampleResource(), []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Fresh {
		t.Fatalf("cached cluster snapshot should be reported as fresh")
	}
	if result.Instances["db-1"].Status != "deleting" {
		t.Fatalf("cached status mismatch: %#v", result.Instances)
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("cached-only resolve should not refresh, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverCachedOnlyReportsPartialSharedCacheAsStale(t *testing.T) {
	az := "ap-northeast-2a"
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1")},
	}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true}
	if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
		t.Fatal(err)
	}
	client.data = map[string]types.DBInstance{}

	result, err := resolver.ResolveFresh(context.Background(), rdsSampleResource(), []string{"db-1", "db-2"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Fresh {
		t.Fatalf("cached-only partial cluster snapshot must not be reported as fresh")
	}
	if _, ok := result.Instances["db-1"]; !ok {
		t.Fatalf("covered cached metadata should still be returned: %#v", result.Instances)
	}
	if _, ok := result.Instances["db-2"]; ok {
		t.Fatalf("missing requested metadata should not be fabricated: %#v", result.Instances)
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("cached-only resolve should not refresh, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverCachedOnlyOmitsReappearedMissingInstanceMetadata(t *testing.T) {
	az := "ap-northeast-2a"
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("deleting"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-1")},
		"db-2": {DBInstanceIdentifier: stringPtr("db-2"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-db-2")},
	}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true}
	if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
		t.Fatal(err)
	}
	resource := rdsSampleResource()
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{InstanceName: "db-1"}}

	metadata, err := resolver.Resolve(context.Background(), resource, []string{"db-1", "db-2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := metadata["db-1"]; ok {
		t.Fatalf("reappeared missing instance should not use stale metadata: %#v", metadata["db-1"])
	}
	if metadata["db-2"].AvailabilityZone != az {
		t.Fatalf("unrelated cached metadata should be preserved: %#v", metadata)
	}
}

func TestRDSMetadataResolverCachedOnlyKeepsReappearedRDSDeletingInstanceWhenNewAvailable(t *testing.T) {
	az := "ap-northeast-2a"
	gateStarted := time.Date(2026, 7, 11, 5, 50, 25, 0, time.UTC)
	refreshedAt := gateStarted.Add(time.Second)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-new")},
	}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true, Now: func() time.Time { return refreshedAt }}
	if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
		t.Fatal(err)
	}
	resource := rdsSampleResource()
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:  "db-1",
		DbiResourceId: "dbi-old",
		Reason:        v1alpha1.MissingInstanceReasonRDSDeleting,
		MissingCount:  3,
	}}
	startedAt := metav1.NewTime(gateStarted)
	resource.Status.RDSMetadataGates = []v1alpha1.RDSMetadataGateStatus{{
		Scenario:  v1alpha1.RDSMetadataGateReaderReappearance,
		Target:    "db-1",
		Policy:    v1alpha1.RDSMetadataRequire,
		Phase:     v1alpha1.RDSMetadataGateWaiting,
		StartedAt: &startedAt,
	}}

	metadata, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if metadata["db-1"].DbiResourceId != "dbi-new" || metadata["db-1"].Status != "available" {
		t.Fatalf("reappeared rds-deleting instance should keep new available metadata: %#v", metadata["db-1"])
	}
	if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
		t.Fatalf("cached-only resolve should not refresh, seen = %#v", client.seenInstances)
	}
}

func TestRDSMetadataResolverCachedOnlyUsesReaderGateAfterMissingRecordIsDropped(t *testing.T) {
	az := "ap-northeast-2a"
	gateStarted := time.Date(2026, 7, 11, 5, 50, 25, 0, time.UTC)
	refreshedAt := gateStarted.Add(time.Second)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-new")},
	}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true, Now: func() time.Time { return refreshedAt }}
	if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
		t.Fatal(err)
	}
	resource := rdsSampleResource()
	startedAt := metav1.NewTime(gateStarted)
	resource.Status.RDSMetadataGates = []v1alpha1.RDSMetadataGateStatus{{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "db-1",
		Policy:                v1alpha1.RDSMetadataRequire,
		Phase:                 v1alpha1.RDSMetadataGateWaiting,
		PreviousDbiResourceId: "dbi-old",
		StartedAt:             &startedAt,
	}}

	result, err := resolver.ResolveFresh(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Fresh || result.Instances["db-1"].DbiResourceId != "dbi-new" {
		t.Fatalf("reader gate should accept the fresh replacement identity: %+v", result)
	}
}

func TestRDSMetadataResolverCachedOnlyUsesReaderGateForSameIdentity(t *testing.T) {
	az := "ap-northeast-2a"
	gateStarted := time.Date(2026, 7, 11, 5, 50, 25, 0, time.UTC)
	refreshedAt := gateStarted.Add(time.Second)
	client := &fakeRDSClient{data: map[string]types.DBInstance{
		"db-1": {DBInstanceIdentifier: stringPtr("db-1"), DBInstanceStatus: stringPtr("available"), AvailabilityZone: &az, DbiResourceId: stringPtr("dbi-old")},
	}}
	resolver := RDSMetadataResolver{Client: client, CachedOnly: true, Now: func() time.Time { return refreshedAt }}
	if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
		t.Fatal(err)
	}
	startedAt := metav1.NewTime(gateStarted)
	resource := rdsSampleResource()
	resource.Status.RDSMetadataGates = []v1alpha1.RDSMetadataGateStatus{{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "db-1",
		Policy:                v1alpha1.RDSMetadataRequire,
		Phase:                 v1alpha1.RDSMetadataGateWaiting,
		PreviousDbiResourceId: "dbi-old",
		StartedAt:             &startedAt,
	}}

	result, err := resolver.ResolveFresh(context.Background(), resource, []string{"db-1"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Fresh || result.Instances["db-1"].DbiResourceId != "dbi-old" || !result.RefreshedAt.Equal(refreshedAt) {
		t.Fatalf("reader gate should accept the fresh same identity: %+v", result)
	}
}

func TestRDSMetadataResolverCachedOnlyOmitsUnsafeReappearedRDSDeletingMetadata(t *testing.T) {
	az := "ap-northeast-2a"
	cases := []struct {
		name       string
		status     string
		currentDbi string
	}{
		{name: "creating", status: "creating", currentDbi: "dbi-new"},
		{name: "same dbi", status: "available", currentDbi: "dbi-old"},
		{name: "missing dbi", status: "available", currentDbi: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			instance := types.DBInstance{
				DBInstanceIdentifier: stringPtr("db-1"),
				DBInstanceStatus:     stringPtr(tc.status),
				AvailabilityZone:     &az,
			}
			if tc.currentDbi != "" {
				instance.DbiResourceId = stringPtr(tc.currentDbi)
			}
			client := &fakeRDSClient{data: map[string]types.DBInstance{"db-1": instance}}
			resolver := RDSMetadataResolver{Client: client, CachedOnly: true}
			if _, err := resolver.RefreshCluster(context.Background(), rdsTestClusterName); err != nil {
				t.Fatal(err)
			}
			resource := rdsSampleResource()
			resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
				InstanceName:  "db-1",
				DbiResourceId: "dbi-old",
				Reason:        v1alpha1.MissingInstanceReasonRDSDeleting,
				MissingCount:  3,
			}}

			metadata, err := resolver.Resolve(context.Background(), resource, []string{"db-1"})
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := metadata["db-1"]; ok {
				t.Fatalf("unsafe reappeared metadata should be omitted: %#v", metadata["db-1"])
			}
			if !reflect.DeepEqual(client.seenInstances, []string{rdsTestClusterName}) {
				t.Fatalf("cached-only resolve should not refresh, seen = %#v", client.seenInstances)
			}
		})
	}
}

func clusterIDFromDescribeInput(params *rds.DescribeDBInstancesInput) string {
	for _, filter := range params.Filters {
		if filter.Name != nil && *filter.Name == "db-cluster-id" && len(filter.Values) == 1 {
			return filter.Values[0]
		}
	}
	panic(fmt.Sprintf("unexpected describe input: %#v", params))
}

func rdsSampleResource() *v1alpha1.PgBouncerAurora {
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = rdsTestClusterName
	return resource
}

func stringPtr(value string) *string {
	return &value
}

func boolPtr(value bool) *bool {
	return &value
}
