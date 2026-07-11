package observe

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"
	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	oplog "github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type RDSDescribeDBInstancesAPI interface {
	DescribeDBClusters(ctx context.Context, params *rds.DescribeDBClustersInput, optFns ...func(*rds.Options)) (*rds.DescribeDBClustersOutput, error)
	DescribeDBInstances(ctx context.Context, params *rds.DescribeDBInstancesInput, optFns ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error)
	DescribeBlueGreenDeployments(ctx context.Context, params *rds.DescribeBlueGreenDeploymentsInput, optFns ...func(*rds.Options)) (*rds.DescribeBlueGreenDeploymentsOutput, error)
}

type WaitLimiter interface {
	Wait(ctx context.Context) error
}

type RDSMetadataResolver struct {
	Client      RDSDescribeDBInstancesAPI
	CacheTTL    time.Duration
	Now         func() time.Time
	RateLimiter WaitLimiter
	CachedOnly  bool

	mu    sync.Mutex
	cache map[string]cachedInstanceMetadata
}

type cachedInstanceMetadata struct {
	metadata    InstanceMetadata
	cluster     map[string]InstanceMetadata
	refreshedAt time.Time
	expiresAt   time.Time
}

type rdsClusterMetadata struct {
	ClusterArn       string
	WriterByInstance map[string]bool
}

type BlueGreenDeploymentMetadata struct {
	Identifier        string
	Name              string
	Status            string
	Source            string
	Target            string
	SwitchoverDetails []BlueGreenSwitchoverDetailMetadata
}

type BlueGreenSwitchoverDetailMetadata struct {
	SourceMember string
	TargetMember string
	Status       string
}

func NewRDSMetadataResolver(ctx context.Context, region string) (*RDSMetadataResolver, error) {
	var options []func(*awsconfig.LoadOptions) error
	if region != "" {
		options = append(options, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, options...)
	if err != nil {
		return nil, err
	}
	return &RDSMetadataResolver{Client: rds.NewFromConfig(cfg)}, nil
}

func (r *RDSMetadataResolver) Resolve(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceNames []string) (map[string]InstanceMetadata, error) {
	result, err := r.ResolveFresh(ctx, resource, instanceNames)
	return result.Instances, err
}

func (r *RDSMetadataResolver) ResolveFresh(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceNames []string) (MetadataResult, error) {
	logger := log.Log.WithName("observe.rds")
	if resource != nil {
		logger = logger.WithValues("cr", resource.Name)
	}
	if r.Client == nil {
		return MetadataResult{}, fmt.Errorf("rds client is nil")
	}
	clusterName := ""
	if resource != nil {
		clusterName = strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	}
	if clusterName == "" {
		return MetadataResult{}, fmt.Errorf("discovery.clusterName is required for RDS metadata inventory")
	}
	now := r.now()
	r.prune(now)
	requestedNames := uniqueSorted(instanceNames)
	reappearedNames := reappearedInstanceNames(resource, requestedNames)
	forceRefresh := len(reappearedNames) > 0
	if r.CachedOnly {
		if cached, refreshedAt, ok := r.clusterSnapshot(clusterName, now); ok {
			for name := range reappearedNames {
				if !cachedReappearedMetadataAvailableAfterGate(resource, name, cached[name], refreshedAt) {
					delete(cached, name)
				}
			}
			fresh := requestedNamesCovered(cached, requestedNames)
			oplog.Debug(logger, oplog.Event{
				Summary: "rds metadata cache hit",
				Detail:  "served the cached cluster instance metadata and skipped a fresh describe (CachedOnly mode)",
				Attrs: []any{
					"cluster", clusterName,
					"instances", len(cached),
					"fresh", fresh,
					"ttl", r.cacheTTL().String(),
				},
			})
			return MetadataResult{Instances: cached, Fresh: fresh, RefreshedAt: refreshedAt}, nil
		}
		if len(reappearedNames) > 0 {
			oplog.Debug(logger, oplog.Event{
				Summary: "rds metadata cache bypassed",
				Detail:  "a previously missing instance reappeared, so the cache was bypassed (CachedOnly mode returns an empty result)",
				Attrs: []any{
					"cluster", clusterName,
					"reason", "previously missing instance reappeared",
				},
			})
			return MetadataResult{Instances: map[string]InstanceMetadata{}}, nil
		}
		oplog.Debug(logger, oplog.Event{
			Summary: "rds metadata cache miss; using aurora replica status only",
			Detail:  "no cluster snapshot in cache, so proceeding on Aurora replica status alone without a describe (CachedOnly mode)",
			Attrs: []any{
				"cluster", clusterName,
				"requestedInstances", len(requestedNames),
			},
		})
		return MetadataResult{Instances: map[string]InstanceMetadata{}}, nil
	}
	if !forceRefresh {
		if cached, refreshedAt, ok := r.clusterCached(clusterName, requestedNames, now); ok {
			oplog.Debug(logger, oplog.Event{
				Summary: "rds metadata cache hit",
				Detail:  "served the cached instance metadata and skipped a fresh describe",
				Attrs: []any{
					"cluster", clusterName,
					"instances", len(cached),
					"ttl", r.cacheTTL().String(),
				},
			})
			return MetadataResult{Instances: cached, Fresh: true, RefreshedAt: refreshedAt}, nil
		}
	} else {
		oplog.Debug(logger, oplog.Event{
			Summary: "rds metadata cache bypassed",
			Detail:  "a previously missing instance reappeared, so the cache was skipped and a fresh describe was run",
			Attrs: []any{
				"cluster", clusterName,
				"reason", "previously missing instance reappeared",
			},
		})
	}
	metadata, err := r.RefreshCluster(ctx, clusterName)
	if err != nil {
		return MetadataResult{Instances: metadata}, err
	}
	_, refreshedAt, _ := r.clusterSnapshot(clusterName, r.now())
	return MetadataResult{Instances: metadata, Fresh: true, RefreshedAt: refreshedAt}, nil
}

func requestedNamesCovered(metadata map[string]InstanceMetadata, requestedNames []string) bool {
	for _, name := range requestedNames {
		if strings.TrimSpace(name) == "" {
			continue
		}
		if _, ok := metadata[name]; !ok {
			return false
		}
	}
	return true
}

func (r *RDSMetadataResolver) RefreshCluster(ctx context.Context, clusterName string) (map[string]InstanceMetadata, error) {
	if r.Client == nil {
		return nil, fmt.Errorf("rds client is nil")
	}
	clusterName = strings.TrimSpace(clusterName)
	if clusterName == "" {
		return nil, fmt.Errorf("clusterName is required for RDS metadata refresh")
	}
	logger := log.Log.WithName("observe.rds")
	// now is captured BEFORE the describe calls and becomes the snapshot's
	// refresh-started stamp (DiscoveryResult.RDSMetadataRefreshStartedAt): a
	// freshness lower bound, deliberately conservative for the evidence gates
	// that compare it against their own StartedAt.
	now := r.now()
	ttl := r.cacheTTL()
	r.prune(now)
	oplog.Debug(logger, oplog.Event{
		Summary: "rds metadata refresh started",
		Attrs: []any{
			"cluster", clusterName,
			"ttl", ttl.String(),
		},
	})
	startedAt := time.Now()
	clusterMeta, err := r.describeCluster(ctx, clusterName, startedAt)
	if err != nil {
		oplog.Error(logger, oplog.Event{
			Summary: "rds cluster metadata refresh failed",
			Detail:  "DescribeDBClusters call failed, so cluster metadata could not be refreshed",
			Attrs: []any{
				"cluster", clusterName,
				"duration", time.Since(startedAt).String(),
			},
			Err: err,
		})
		return nil, err
	}
	if err := r.waitRateLimit(ctx, clusterName, "DescribeDBInstances", startedAt); err != nil {
		return nil, err
	}
	resp, err := r.Client.DescribeDBInstances(ctx, &rds.DescribeDBInstancesInput{
		Filters: []types.Filter{{
			Name:   aws.String("db-cluster-id"),
			Values: []string{clusterName},
		}},
	})
	if err != nil {
		oplog.Error(logger, oplog.Event{
			Summary: "rds metadata refresh failed",
			Detail:  "DescribeDBInstances call failed, so instance metadata could not be refreshed",
			Attrs: []any{
				"cluster", clusterName,
				"duration", time.Since(startedAt).String(),
			},
			Err: err,
		})
		return nil, err
	}
	out := make(map[string]InstanceMetadata, len(resp.DBInstances))
	for _, instance := range resp.DBInstances {
		meta, ok := metadataFromDBInstance(instance)
		if !ok {
			continue
		}
		meta.ClusterArn = clusterMeta.ClusterArn
		if isWriter, ok := clusterMeta.WriterByInstance[meta.InstanceName]; ok {
			meta.IsClusterWriter = isWriter
			meta.ClusterWriterKnown = true
		}
		out[meta.InstanceName] = meta
		r.store(nameCacheKey(clusterName, meta.InstanceName), meta, now, now.Add(ttl))
	}
	r.storeCluster(clusterName, out, now, now.Add(ttl))
	oplog.Debug(logger, oplog.Event{
		Summary: "rds metadata refresh completed",
		Attrs: []any{
			"cluster", clusterName,
			"found", len(out),
			"duration", time.Since(startedAt).String(),
		},
	})
	return out, nil
}

func (r *RDSMetadataResolver) RefreshBlueGreenDeployments(ctx context.Context, resourceARNs []string) ([]BlueGreenDeploymentMetadata, error) {
	if r.Client == nil {
		return nil, fmt.Errorf("rds client is nil")
	}
	arns := uniqueSorted(resourceARNs)
	if len(arns) == 0 {
		return nil, nil
	}
	startedAt := time.Now()
	out := map[string]BlueGreenDeploymentMetadata{}
	for _, filterName := range []string{"source", "target"} {
		items, err := r.describeBlueGreenDeployments(ctx, filterName, arns, startedAt)
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			key := blueGreenDeploymentKey(item)
			out[key] = item
		}
	}
	items := make([]BlueGreenDeploymentMetadata, 0, len(out))
	for _, item := range out {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Identifier != items[j].Identifier {
			return items[i].Identifier < items[j].Identifier
		}
		if items[i].Source != items[j].Source {
			return items[i].Source < items[j].Source
		}
		return items[i].Target < items[j].Target
	})
	return items, nil
}

func (r *RDSMetadataResolver) describeBlueGreenDeployments(ctx context.Context, filterName string, arns []string, startedAt time.Time) ([]BlueGreenDeploymentMetadata, error) {
	input := &rds.DescribeBlueGreenDeploymentsInput{
		Filters: []types.Filter{{
			Name:   aws.String(filterName),
			Values: arns,
		}},
		MaxRecords: aws.Int32(100),
	}
	out := []BlueGreenDeploymentMetadata{}
	for {
		if err := r.waitRateLimit(ctx, "", "DescribeBlueGreenDeployments", startedAt); err != nil {
			return nil, err
		}
		resp, err := r.Client.DescribeBlueGreenDeployments(ctx, input)
		if err != nil {
			return nil, err
		}
		for _, item := range resp.BlueGreenDeployments {
			out = append(out, blueGreenDeploymentMetadata(item))
		}
		if resp.Marker == nil || strings.TrimSpace(*resp.Marker) == "" {
			break
		}
		input.Marker = resp.Marker
	}
	return out, nil
}

func blueGreenDeploymentMetadata(item types.BlueGreenDeployment) BlueGreenDeploymentMetadata {
	out := BlueGreenDeploymentMetadata{
		Identifier: aws.ToString(item.BlueGreenDeploymentIdentifier),
		Name:       aws.ToString(item.BlueGreenDeploymentName),
		Status:     aws.ToString(item.Status),
		Source:     aws.ToString(item.Source),
		Target:     aws.ToString(item.Target),
	}
	for _, detail := range item.SwitchoverDetails {
		out.SwitchoverDetails = append(out.SwitchoverDetails, BlueGreenSwitchoverDetailMetadata{
			SourceMember: aws.ToString(detail.SourceMember),
			TargetMember: aws.ToString(detail.TargetMember),
			Status:       aws.ToString(detail.Status),
		})
	}
	return out
}

func blueGreenDeploymentKey(item BlueGreenDeploymentMetadata) string {
	if item.Identifier != "" {
		return item.Identifier
	}
	return item.Source + "->" + item.Target
}

func (r *RDSMetadataResolver) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *RDSMetadataResolver) cacheTTL() time.Duration {
	if r.CacheTTL > 0 {
		return r.CacheTTL
	}
	return time.Minute
}

func reappearedInstanceNames(resource *v1alpha1.PgBouncerAurora, requestedNames []string) map[string]struct{} {
	out := map[string]struct{}{}
	if resource == nil || len(requestedNames) == 0 {
		return out
	}
	requested := map[string]bool{}
	for _, name := range requestedNames {
		requested[strings.TrimSpace(name)] = true
	}
	for _, missing := range resource.Status.MissingInstances {
		name := strings.TrimSpace(missing.InstanceName)
		if requested[name] {
			out[name] = struct{}{}
		}
	}
	for _, gate := range resource.Status.RDSMetadataGates {
		name := strings.TrimSpace(gate.Target)
		if gate.Scenario == v1alpha1.RDSMetadataGateReaderReappearance &&
			gate.Phase != v1alpha1.RDSMetadataGateSatisfied && requested[name] {
			out[name] = struct{}{}
		}
	}
	return out
}

func readerReappearanceGateStatus(resource *v1alpha1.PgBouncerAurora, instanceName string) (v1alpha1.RDSMetadataGateStatus, bool) {
	if resource == nil {
		return v1alpha1.RDSMetadataGateStatus{}, false
	}
	instanceName = strings.TrimSpace(instanceName)
	for _, gate := range resource.Status.RDSMetadataGates {
		if gate.Scenario == v1alpha1.RDSMetadataGateReaderReappearance && strings.TrimSpace(gate.Target) == instanceName {
			return gate, true
		}
	}
	return v1alpha1.RDSMetadataGateStatus{}, false
}

func cachedReappearedMetadataAvailableAfterGate(resource *v1alpha1.PgBouncerAurora, instanceName string, metadata InstanceMetadata, refreshedAt time.Time) bool {
	gate, ok := readerReappearanceGateStatus(resource, instanceName)
	return ok && gate.StartedAt != nil && refreshedAt.After(gate.StartedAt.Time) &&
		strings.TrimSpace(metadata.DbiResourceId) != "" &&
		strings.EqualFold(strings.TrimSpace(metadata.Status), "available")
}

func (r *RDSMetadataResolver) describeCluster(ctx context.Context, clusterName string, startedAt time.Time) (rdsClusterMetadata, error) {
	if err := r.waitRateLimit(ctx, clusterName, "DescribeDBClusters", startedAt); err != nil {
		return rdsClusterMetadata{}, err
	}
	resp, err := r.Client.DescribeDBClusters(ctx, &rds.DescribeDBClustersInput{DBClusterIdentifier: aws.String(clusterName)})
	if err != nil {
		return rdsClusterMetadata{}, err
	}
	if len(resp.DBClusters) == 0 {
		return rdsClusterMetadata{}, fmt.Errorf("DB cluster %q not found", clusterName)
	}
	cluster := resp.DBClusters[0]
	out := rdsClusterMetadata{WriterByInstance: map[string]bool{}}
	if cluster.DBClusterArn != nil {
		out.ClusterArn = strings.TrimSpace(*cluster.DBClusterArn)
	}
	for _, member := range cluster.DBClusterMembers {
		if member.DBInstanceIdentifier == nil || strings.TrimSpace(*member.DBInstanceIdentifier) == "" || member.IsClusterWriter == nil {
			continue
		}
		out.WriterByInstance[strings.TrimSpace(*member.DBInstanceIdentifier)] = *member.IsClusterWriter
	}
	return out, nil
}

func (r *RDSMetadataResolver) waitRateLimit(ctx context.Context, clusterName string, operation string, startedAt time.Time) error {
	if r.RateLimiter == nil {
		return nil
	}
	if err := r.RateLimiter.Wait(ctx); err != nil {
		oplog.Error(log.Log.WithName("observe.rds"), oplog.Event{
			Summary: "rds metadata rate limit wait failed",
			Detail:  "rate limiter wait failed, so the describe call could not proceed",
			Attrs: []any{
				"cluster", clusterName,
				"operation", operation,
				"duration", time.Since(startedAt).String(),
			},
			Err: err,
		})
		return err
	}
	return nil
}

func (r *RDSMetadataResolver) clusterCached(clusterName string, requestedNames []string, now time.Time) (map[string]InstanceMetadata, time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil {
		return nil, time.Time{}, false
	}
	key := clusterCacheKey(clusterName)
	entry, ok := r.cache[key]
	if !ok || now.After(entry.expiresAt) {
		if ok {
			delete(r.cache, key)
		}
		return nil, time.Time{}, false
	}
	out := map[string]InstanceMetadata{}
	for name, meta := range entry.cluster {
		out[name] = meta
	}
	for _, name := range requestedNames {
		if _, ok := out[name]; !ok {
			return nil, time.Time{}, false
		}
	}
	return out, entry.refreshedAt, true
}

func (r *RDSMetadataResolver) clusterSnapshot(clusterName string, now time.Time) (map[string]InstanceMetadata, time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil {
		return nil, time.Time{}, false
	}
	key := clusterCacheKey(clusterName)
	entry, ok := r.cache[key]
	if !ok || now.After(entry.expiresAt) {
		if ok {
			delete(r.cache, key)
		}
		return nil, time.Time{}, false
	}
	out := map[string]InstanceMetadata{}
	for name, meta := range entry.cluster {
		out[name] = meta
	}
	return out, entry.refreshedAt, true
}

func (r *RDSMetadataResolver) store(name string, metadata InstanceMetadata, refreshedAt, expiresAt time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil {
		r.cache = map[string]cachedInstanceMetadata{}
	}
	r.cache[name] = cachedInstanceMetadata{metadata: metadata, refreshedAt: refreshedAt, expiresAt: expiresAt}
}

func (r *RDSMetadataResolver) storeCluster(clusterName string, metadata map[string]InstanceMetadata, refreshedAt, expiresAt time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil {
		r.cache = map[string]cachedInstanceMetadata{}
	}
	cluster := map[string]InstanceMetadata{}
	for name, meta := range metadata {
		cluster[name] = meta
	}
	r.cache[clusterCacheKey(clusterName)] = cachedInstanceMetadata{cluster: cluster, refreshedAt: refreshedAt, expiresAt: expiresAt}
}

func nameCacheKey(clusterName, instanceName string) string {
	return "instance:" + clusterName + ":" + instanceName
}

func clusterCacheKey(clusterName string) string {
	return "cluster:" + clusterName
}

func (r *RDSMetadataResolver) prune(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, entry := range r.cache {
		if now.After(entry.expiresAt) {
			delete(r.cache, name)
		}
	}
}

func metadataFromDBInstance(instance types.DBInstance) (InstanceMetadata, bool) {
	if instance.DBInstanceIdentifier == nil || *instance.DBInstanceIdentifier == "" {
		return InstanceMetadata{}, false
	}
	meta := InstanceMetadata{InstanceName: *instance.DBInstanceIdentifier}
	if instance.AvailabilityZone != nil {
		meta.AvailabilityZone = *instance.AvailabilityZone
	}
	if instance.DbiResourceId != nil {
		meta.DbiResourceId = *instance.DbiResourceId
	}
	if instance.DBInstanceStatus != nil {
		meta.Status = *instance.DBInstanceStatus
	}
	if instance.DBInstanceArn != nil {
		meta.InstanceArn = *instance.DBInstanceArn
	}
	if instance.Endpoint != nil && instance.Endpoint.Port != nil {
		meta.Port = *instance.Endpoint.Port
	}
	return meta, true
}
