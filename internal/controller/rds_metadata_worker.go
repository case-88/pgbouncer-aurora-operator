package controller

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	auroradiscovery "github.com/case-88/pgbouncer-aurora-operator/internal/discovery"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

type RDSMetadataRefresher interface {
	RefreshCluster(ctx context.Context, clusterName string) (map[string]auroradiscovery.InstanceMetadata, error)
}

type RDSBlueGreenDeploymentRefresher interface {
	RefreshBlueGreenDeployments(ctx context.Context, resourceARNs []string) ([]auroradiscovery.BlueGreenDeploymentMetadata, error)
}

type RDSMetadataWorker struct {
	Client         client.Client
	Refresher      RDSMetadataRefresher
	Requests       <-chan RDSMetadataRefreshRequest
	Events         chan<- event.GenericEvent
	Namespace      string
	WatchName      string
	Interval       time.Duration
	CoalesceWindow time.Duration
	ClusterTimeout time.Duration
	Log            logr.Logger
	Ownership      *OwnershipManager
}

const defaultRDSMetadataClusterTimeout = 10 * time.Second
const defaultRDSMetadataCoalesceWindow = 3 * time.Second

// rdsMetadataRefreshReason* explain why the operator pulled the periodic RDS
// metadata refresh forward. They are logged verbatim as "reason", so keep the
// string values stable for operators and log pipelines.
const (
	// rdsMetadataRefreshReasonBlueGreenAlias: SQL discovery saw an Aurora
	// Blue/Green-style green alias name and wants fresh RDS metadata now.
	rdsMetadataRefreshReasonBlueGreenAlias = "blue-green-alias"
	// rdsMetadataRefreshReasonWriterChange: discovery saw a Writer identity
	// change and wants fresh RDS metadata to catch up with the transition.
	rdsMetadataRefreshReasonWriterChange = "writer-change"
	// rdsMetadataRefreshReasonReaderAdd: discovery saw a new Reader topology
	// member and wants fresh RDS metadata before the normal interval.
	rdsMetadataRefreshReasonReaderAdd = "reader-add"
	// rdsMetadataRefreshReasonReaderRemove: discovery saw a Reader disappear or
	// change role and wants fresh RDS metadata before the normal interval.
	rdsMetadataRefreshReasonReaderRemove = "reader-remove"
)

type RDSMetadataRefreshRequest struct {
	ClusterName string
	Reason      string
}

func requestRDSMetadataRefresh(requests chan<- RDSMetadataRefreshRequest, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, previous []v1alpha1.InstanceTopologyStatus, log logr.Logger) {
	if requests == nil || resource == nil || !discovery.Trusted {
		return
	}
	clusterName := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	if clusterName == "" {
		return
	}
	reason := rdsMetadataRefreshReason(discovery.Instances, previous, discovery.BlueGreenAliasDetected)
	if reason == "" {
		return
	}
	request := RDSMetadataRefreshRequest{ClusterName: clusterName, Reason: reason}
	select {
	case requests <- request:
		log.V(1).Info("rds metadata refresh requested", "cluster", clusterName, "reason", reason)
	default:
		log.V(1).Info("rds metadata refresh request dropped: queue full", "cluster", clusterName, "reason", reason)
	}
}

func rdsMetadataRefreshReason(instances []domain.InstanceObservation, previous []v1alpha1.InstanceTopologyStatus, blueGreenAliasDetected bool) string {
	currentByName := make(map[string]domain.InstanceObservation, len(instances))
	previousByName := make(map[string]v1alpha1.InstanceTopologyStatus, len(previous))
	for _, instance := range instances {
		if instance.Name != "" {
			currentByName[instance.Name] = instance
		}
	}
	for _, status := range previous {
		if status.InstanceName != "" {
			previousByName[status.InstanceName] = status
		}
	}
	reasons := map[string]struct{}{}
	if blueGreenAliasDetected {
		reasons[rdsMetadataRefreshReasonBlueGreenAlias] = struct{}{}
	}
	if previousWriter, currentWriter := topologyWriter(previousByName), discoveryWriter(currentByName); previousWriter != "" && currentWriter != "" && previousWriter != currentWriter {
		reasons[rdsMetadataRefreshReasonWriterChange] = struct{}{}
	}
	for name, instance := range currentByName {
		status, hadPrevious := previousByName[name]
		if instance.Role == domain.RoleReader && (!hadPrevious || status.Role != v1alpha1.RoleReader) {
			reasons[rdsMetadataRefreshReasonReaderAdd] = struct{}{}
		}
	}
	for name, status := range previousByName {
		if status.Role != v1alpha1.RoleReader {
			continue
		}
		instance, stillPresent := currentByName[name]
		if !stillPresent || instance.Role != domain.RoleReader {
			reasons[rdsMetadataRefreshReasonReaderRemove] = struct{}{}
		}
	}
	if len(reasons) == 0 {
		return ""
	}
	out := make([]string, 0, len(reasons))
	for reason := range reasons {
		out = append(out, reason)
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

func topologyWriter(previous map[string]v1alpha1.InstanceTopologyStatus) string {
	writer := ""
	for _, status := range previous {
		if status.Role != v1alpha1.RoleWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = status.InstanceName
	}
	return writer
}

func discoveryWriter(current map[string]domain.InstanceObservation) string {
	writer := ""
	for _, instance := range current {
		if instance.Role != domain.RoleWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = instance.Name
	}
	return writer
}

func (w *RDSMetadataWorker) Start(ctx context.Context) error {
	if w.Client == nil || w.Refresher == nil || strings.TrimSpace(w.Namespace) == "" {
		return nil
	}
	if w.Log.GetSink() == nil {
		w.Log = ctrl.Log.WithName("rds-metadata")
	}
	interval := w.interval()
	w.Log.Info("rds metadata worker started",
		"namespace", w.Namespace,
		"watchName", w.WatchName,
		"interval", interval.String(),
	)
	w.refresh(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case request, ok := <-w.Requests:
			if !ok {
				w.Requests = nil
				continue
			}
			w.refreshRequested(ctx, []RDSMetadataRefreshRequest{request})
		case <-ticker.C:
			w.refresh(ctx)
		}
	}
}

func (w *RDSMetadataWorker) NeedLeaderElection() bool {
	return true
}

func (w *RDSMetadataWorker) refresh(ctx context.Context) {
	clusters, err := w.clusterNames(ctx)
	if err != nil {
		w.Log.Error(err, "rds metadata managed CR list failed")
		return
	}
	if len(clusters) == 0 {
		w.Log.V(1).Info("rds metadata refresh skipped: no managed clusters")
		return
	}
	startedAt := time.Now()
	failures := 0
	for _, cluster := range clusters {
		if ctx.Err() != nil {
			return
		}
		clusterCtx, cancel := context.WithTimeout(ctx, w.clusterTimeout())
		_, err := w.Refresher.RefreshCluster(clusterCtx, cluster)
		cancel()
		if err != nil {
			failures++
			w.Log.Error(err, "rds metadata cluster refresh failed", "cluster", cluster)
			continue
		}
		w.enqueueCluster(ctx, cluster)
	}
	w.Log.V(1).Info("rds metadata refresh completed",
		"clusters", len(clusters),
		"failures", failures,
		"duration", time.Since(startedAt).String(),
	)
}

func (w *RDSMetadataWorker) refreshRequested(ctx context.Context, initial []RDSMetadataRefreshRequest) {
	requests := w.collectRefreshRequests(ctx, initial)
	clusters := requestedClusterNames(requests)
	if len(clusters) == 0 {
		return
	}
	startedAt := time.Now()
	failures := 0
	for _, cluster := range clusters {
		if ctx.Err() != nil {
			return
		}
		clusterCtx, cancel := context.WithTimeout(ctx, w.clusterTimeout())
		metadata, err := w.Refresher.RefreshCluster(clusterCtx, cluster)
		cancel()
		if err != nil {
			failures++
			w.Log.Error(err, "requested rds metadata cluster refresh failed", "cluster", cluster)
			continue
		}
		if blueGreenRequestedForCluster(requests, cluster) {
			if err := w.refreshBlueGreenDeploymentsForCluster(ctx, cluster, metadata); err != nil {
				failures++
				w.Log.Error(err, "requested blue/green deployment refresh failed", "cluster", cluster)
			}
		}
		w.enqueueCluster(ctx, cluster)
	}
	fields := []any{
		"reason", requestedRefreshReasons(requests),
		"clusters", len(clusters),
		"requests", len(requests),
		"failures", failures,
		"duration", time.Since(startedAt).String(),
	}
	if len(clusters) == 1 {
		fields = append([]any{"cluster", clusters[0]}, fields...)
	}
	w.Log.Info("rds metadata refresh pulled forward", fields...)
}

func (w *RDSMetadataWorker) refreshBlueGreenDeploymentsForCluster(ctx context.Context, clusterName string, metadata map[string]auroradiscovery.InstanceMetadata) error {
	refresher, ok := w.Refresher.(RDSBlueGreenDeploymentRefresher)
	if !ok {
		w.Log.V(1).Info("blue/green deployment refresh skipped: refresher unsupported", "cluster", clusterName)
		return nil
	}
	arns := metadataResourceARNs(metadata)
	if len(arns) == 0 {
		w.Log.V(1).Info("blue/green deployment refresh skipped: no resource ARNs", "cluster", clusterName)
		return nil
	}
	clusterCtx, cancel := context.WithTimeout(ctx, w.clusterTimeout())
	defer cancel()
	deployments, err := refresher.RefreshBlueGreenDeployments(clusterCtx, arns)
	if err != nil {
		return err
	}
	w.Log.V(1).Info("blue/green deployment refresh completed",
		"cluster", clusterName,
		"resourceARNs", len(arns),
		"deployments", len(deployments),
	)
	return nil
}

func (w *RDSMetadataWorker) collectRefreshRequests(ctx context.Context, initial []RDSMetadataRefreshRequest) []RDSMetadataRefreshRequest {
	requests := append([]RDSMetadataRefreshRequest(nil), initial...)
	timer := time.NewTimer(w.coalesceWindow())
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return requests
		case request, ok := <-w.Requests:
			if !ok {
				return requests
			}
			requests = append(requests, request)
		case <-timer.C:
			return requests
		}
	}
}

func blueGreenRequestedForCluster(requests []RDSMetadataRefreshRequest, clusterName string) bool {
	clusterName = strings.TrimSpace(clusterName)
	if clusterName == "" {
		return false
	}
	for _, request := range requests {
		if strings.TrimSpace(request.ClusterName) != clusterName {
			continue
		}
		for _, reason := range strings.Split(request.Reason, ",") {
			if strings.TrimSpace(reason) == rdsMetadataRefreshReasonBlueGreenAlias {
				return true
			}
		}
	}
	return false
}

func metadataResourceARNs(metadata map[string]auroradiscovery.InstanceMetadata) []string {
	seen := map[string]struct{}{}
	for _, item := range metadata {
		for _, arn := range []string{item.ClusterArn, item.InstanceArn} {
			arn = strings.TrimSpace(arn)
			if arn == "" {
				continue
			}
			seen[arn] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for arn := range seen {
		out = append(out, arn)
	}
	sort.Strings(out)
	return out
}

func requestedClusterNames(requests []RDSMetadataRefreshRequest) []string {
	seen := map[string]struct{}{}
	for _, request := range requests {
		clusterName := strings.TrimSpace(request.ClusterName)
		if clusterName == "" {
			continue
		}
		seen[clusterName] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for clusterName := range seen {
		out = append(out, clusterName)
	}
	sort.Strings(out)
	return out
}

func requestedRefreshReasons(requests []RDSMetadataRefreshRequest) string {
	seen := map[string]struct{}{}
	for _, request := range requests {
		for _, reason := range strings.Split(request.Reason, ",") {
			reason = strings.TrimSpace(reason)
			if reason == "" {
				continue
			}
			seen[reason] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for reason := range seen {
		out = append(out, reason)
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

func (w *RDSMetadataWorker) enqueueCluster(ctx context.Context, clusterName string) {
	if w.Events == nil || w.Client == nil {
		return
	}
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := w.Client.List(ctx, list, client.InNamespace(w.Namespace)); err != nil {
		w.Log.Error(err, "rds metadata enqueue list failed", "cluster", clusterName)
		return
	}
	for i := range list.Items {
		resource := &list.Items[i]
		if !schedulerMatchesWatchName(w.WatchName, resource.Name) {
			continue
		}
		if strings.TrimSpace(resource.Spec.Discovery.ClusterName) != clusterName {
			continue
		}
		select {
		case w.Events <- event.GenericEvent{Object: resource}:
		default:
			w.Log.Info("metadata refresh event dropped; scheduler queue full",
				"namespace", resource.Namespace,
				"cr", resource.Name,
				"cluster", clusterName,
			)
		}
	}
}

func (w *RDSMetadataWorker) clusterNames(ctx context.Context) ([]string, error) {
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := w.Client.List(ctx, list, client.InNamespace(w.Namespace)); err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	for i := range list.Items {
		resource := &list.Items[i]
		if !schedulerMatchesWatchName(w.WatchName, resource.Name) {
			continue
		}
		claimed, err := w.claimOrSkip(ctx, resource, metav1.Now())
		if err != nil {
			w.Log.Error(err, "rds metadata claim check failed; skipping resource",
				"namespace", resource.Namespace,
				"cr", resource.Name,
			)
			continue
		}
		if !claimed {
			continue
		}
		clusterName := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
		if clusterName == "" {
			continue
		}
		seen[clusterName] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for clusterName := range seen {
		out = append(out, clusterName)
	}
	sort.Strings(out)
	return out, nil
}

func (w *RDSMetadataWorker) claimOrSkip(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time) (bool, error) {
	if w.Ownership == nil || !w.Ownership.Enabled() {
		return true, nil
	}
	claimed, err := w.Ownership.ClaimOrSkip(ctx, resource, now)
	if err != nil || claimed {
		return claimed, err
	}
	w.Log.V(1).Info("rds metadata refresh skipped: resource claimed by another operator",
		"namespace", resource.Namespace,
		"cr", resource.Name,
		"operatorID", w.Ownership.OperatorID,
		"claimTTL", NormalizeOperatorClaimDuration(w.Ownership.LeaseDuration).String(),
	)
	return false, nil
}

func (w *RDSMetadataWorker) interval() time.Duration {
	if w.Interval > 0 {
		return w.Interval
	}
	return time.Minute
}

func (w *RDSMetadataWorker) coalesceWindow() time.Duration {
	if w.CoalesceWindow > 0 {
		return w.CoalesceWindow
	}
	return defaultRDSMetadataCoalesceWindow
}

func (w *RDSMetadataWorker) clusterTimeout() time.Duration {
	if w.ClusterTimeout > 0 {
		return w.ClusterTimeout
	}
	return defaultRDSMetadataClusterTimeout
}
