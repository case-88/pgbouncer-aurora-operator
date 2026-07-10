package runtime

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

type RDSMetadataRefresher interface {
	RefreshCluster(ctx context.Context, clusterName string) (map[string]observe.InstanceMetadata, error)
}

type RDSBlueGreenDeploymentRefresher interface {
	RefreshBlueGreenDeployments(ctx context.Context, resourceARNs []string) ([]observe.BlueGreenDeploymentMetadata, error)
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
	Completions    *observe.RDSMetadataCompletions

	// BlueGreen shares the blue/green deployment state (mapping table, green
	// members) with the reconcile loop. Written here, read by the planner
	// glue; nil disables blue/green metadata observation.
	BlueGreen *observe.BlueGreenCache

	// reportedDeleting remembers, per cluster, which instances were already
	// logged as deleting so the periodic refresh does not repeat the event
	// every interval while the deletion is in progress.
	reportedDeleting map[string]map[string]bool
	// lastBlueGreenCheck tracks the low-frequency periodic blue/green probe
	// per cluster (advance detection before any green name shows up in SQL).
	lastBlueGreenCheck map[string]time.Time
	// lastBlueGreenObserved remembers, per cluster, the signature of the last
	// logged blue/green observation so the periodic refresh only logs when the
	// observation actually changes instead of every interval.
	lastBlueGreenObserved map[string]string
}

const defaultRDSMetadataClusterTimeout = 10 * time.Second
const defaultRDSMetadataCoalesceWindow = time.Second

// rdsMetadataUrgentWaitTarget is the maximum acceptable end-to-end goal for a
// hard refresh. It is measured from request creation in the completion log.
const rdsMetadataUrgentWaitTarget = 1300 * time.Millisecond

// rdsMetadataUrgentWaitBudget is the hard upper bound for an urgent requester.
// Client-visible failover errors continue during the wait, so this cap is kept
// equal to the 1300ms target rather than spending extra time for tail stability.
const rdsMetadataUrgentWaitBudget = 1300 * time.Millisecond

// rdsMetadataRefreshReason* explain why the operator pulled the periodic RDS
// metadata refresh forward. They are logged verbatim as "reason", so keep the
// string values stable for operators and log pipelines.
const (
	// rdsMetadataRefreshReasonBlueGreenAlias: SQL discovery saw an Aurora
	// Blue/Green-style green alias name and wants fresh RDS metadata now.
	rdsMetadataRefreshReasonBlueGreenAlias = "blue-green-alias"
	// rdsMetadataRefreshReasonBlueGreenSwitch: the blue/green switch detector
	// confirmed (or strongly suspects) an in-flight switchover; fresh metadata
	// is wanted urgently for identity mapping and confirmation.
	rdsMetadataRefreshReasonBlueGreenSwitch = "blue-green-switch"
	// rdsMetadataRefreshReasonWriterChange: discovery saw a Writer identity
	// change and wants fresh RDS metadata to catch up with the transition.
	rdsMetadataRefreshReasonWriterChange = "writer-change"
	// rdsMetadataRefreshReasonReaderAdd: discovery saw a new Reader topology
	// member and wants fresh RDS metadata before the normal interval.
	rdsMetadataRefreshReasonReaderAdd = "reader-add"
	// rdsMetadataRefreshReasonReaderDelete: discovery saw a Reader disappear or
	// change role and wants fresh RDS metadata to confirm whether the instance
	// is being deleted.
	rdsMetadataRefreshReasonReaderDelete = "reader-delete"
)

type RDSMetadataRefreshRequest struct {
	ClusterName string
	CRName      string
	Reason      string
	// RequestedAt stamps when the requester fired the request; the worker logs
	// it (with the resulting queue wait) on completion.
	RequestedAt time.Time
	// Done, when set, marks the request urgent: the worker skips the coalesce
	// window and closes the channel once the refresh attempt for this batch
	// finished (regardless of success). Requesters wait on it with a bounded
	// budget; nobody blocks the worker.
	Done chan struct{}
	// Result receives the worker's outcome before Done is closed. It is buffered
	// so reporting never blocks the single refresh worker.
	Result chan RDSMetadataRefreshResult
}

// RDSMetadataRefreshResult is the outcome a bounded-wait requester logs after
// the worker signals completion. Success includes the blue/green deployment
// refresh when the request asked for one.
type RDSMetadataRefreshResult struct {
	ClusterName   string
	Status        string
	Success       bool
	CacheUpdated  bool
	EventEnqueued bool
	Error         string
}

func requestRDSMetadataRefresh(requests chan<- RDSMetadataRefreshRequest, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, previous []v1alpha1.InstanceTopologyStatus, cache *observe.BlueGreenCache, log logr.Logger) {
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
	request := RDSMetadataRefreshRequest{ClusterName: clusterName, CRName: resource.Name, Reason: reason, RequestedAt: time.Now()}
	// Blue/green decisions want their metadata confirmation inside this pass if
	// it is cheap: mark the request urgent and wait a short, bounded budget.
	// Other reasons stay fire-and-forget; the completion event plus the
	// metadata-aware discovery gate deliver the result on the next pass.
	urgent := strings.Contains(reason, rdsMetadataRefreshReasonBlueGreenAlias) ||
		strings.Contains(reason, rdsMetadataRefreshReasonBlueGreenSwitch)
	if urgent {
		request.Done = make(chan struct{})
		request.Result = make(chan RDSMetadataRefreshResult, 1)
	}
	waitStarted := time.Now()
	select {
	case requests <- request:
		logging.Debug(log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds metadata refresh requested",
			Detail:  "enqueued an RDS metadata refresh after discovery detected a topology change",
			Attrs:   []any{"reason", reason, "urgent", urgent},
		})
	default:
		if urgent {
			if cache != nil {
				cache.MarkRefreshFailed(clusterName)
			}
			logging.Info(log.WithValues("cluster", clusterName), logging.Event{
				Summary: "rds metadata urgent refresh result",
				Detail:  "worker queue was full, so the urgent refresh request could not be enqueued and is reported as failed",
				Attrs: []any{
					"waited", logging.FormatSeconds(time.Since(waitStarted)),
					"endToEnd", logging.FormatSeconds(refreshEndToEnd(waitStarted, request.RequestedAt)),
					"targetExceeded", true, "status", "queue-full", "success", false,
					"cacheUpdated", false, "eventEnqueued", false,
				},
			})
		} else {
			logging.Debug(log.WithValues("cluster", clusterName), logging.Event{
				Summary: "rds metadata refresh request dropped",
				Detail:  "worker queue was full; dropped this non-urgent refresh request",
				Attrs:   []any{"reason", reason},
			})
		}
		return
	}
	if !urgent {
		return
	}
	awaitUrgentRefreshResult(request, waitStarted, cache, log, "rds metadata urgent refresh result")
}

// requestRDSMetadataRefreshForBlueGreenSwitch fires the high-pass path for a
// confirmed (or strongly suspected) blue/green switchover: an urgent request
// that skips the coalesce window, waited on with the same bounded budget as
// the alias path. Stale metadata is never promoted; the switch handling
// proceeds either way and fresh identity mapping lands within this pass when
// it is cheap, next pass otherwise.
func requestRDSMetadataRefreshForBlueGreenSwitch(requests chan<- RDSMetadataRefreshRequest, resource *v1alpha1.PgBouncerAurora, cache *observe.BlueGreenCache, log logr.Logger) bool {
	if requests == nil || resource == nil {
		return false
	}
	clusterName := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	if clusterName == "" {
		return false
	}
	request := RDSMetadataRefreshRequest{
		ClusterName: clusterName,
		CRName:      resource.Name,
		Reason:      rdsMetadataRefreshReasonBlueGreenSwitch,
		RequestedAt: time.Now(),
		Done:        make(chan struct{}),
		Result:      make(chan RDSMetadataRefreshResult, 1),
	}
	waitStarted := time.Now()
	select {
	case requests <- request:
		logging.Debug(log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds metadata hard refresh requested",
			Detail:  "enqueued a hard RDS metadata refresh after a blue/green switchover was confirmed or strongly suspected",
		})
	default:
		if cache != nil {
			cache.MarkRefreshFailed(clusterName)
		}
		logging.Info(log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds metadata hard refresh result",
			Detail:  "worker queue was full, so the blue/green-switch hard refresh request could not be enqueued and is reported as failed",
			Attrs: []any{
				"waited", logging.FormatSeconds(time.Since(waitStarted)),
				"endToEnd", logging.FormatSeconds(refreshEndToEnd(waitStarted, request.RequestedAt)),
				"targetExceeded", true, "status", "queue-full", "success", false,
				"cacheUpdated", false, "eventEnqueued", false,
			},
		})
		return false
	}
	awaitUrgentRefreshResult(request, waitStarted, cache, log, "rds metadata hard refresh result")
	return true
}

func refreshEndToEnd(waitStarted, requestedAt time.Time) time.Duration {
	if requestedAt.IsZero() {
		return time.Since(waitStarted)
	}
	return time.Since(requestedAt)
}

// awaitUrgentRefreshResult keeps the reconcile path bounded while preserving
// the eventual worker outcome for operators. A timeout fences cached
// blue/green status immediately; when the accepted request later completes,
// the asynchronous completion log records the real cache/event result.
func awaitUrgentRefreshResult(request RDSMetadataRefreshRequest, waitStarted time.Time, cache *observe.BlueGreenCache, log logr.Logger, message string) {
	awaitUrgentRefreshResultWithBudget(request, waitStarted, cache, log, message, rdsMetadataUrgentWaitBudget)
}

func awaitUrgentRefreshResultWithBudget(request RDSMetadataRefreshRequest, waitStarted time.Time, cache *observe.BlueGreenCache, log logr.Logger, message string, budget time.Duration) {
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case <-request.Done:
		logRefreshResult(log, message, request, waitStarted, receiveRefreshResult(request), "within-budget")
	case <-timer.C:
		if cache != nil {
			cache.MarkRefreshFailed(strings.TrimSpace(request.ClusterName))
		}
		logRefreshResult(log, message, request, waitStarted, RDSMetadataRefreshResult{
			ClusterName: request.ClusterName,
			Status:      "wait-timeout",
		}, "timeout")
		go func() {
			<-request.Done
			logRefreshResult(log, message, request, waitStarted, receiveRefreshResult(request), "after-timeout")
		}()
	}
}

func logRefreshResult(log logr.Logger, message string, request RDSMetadataRefreshRequest, waitStarted time.Time, result RDSMetadataRefreshResult, completion string) {
	endToEnd := refreshEndToEnd(waitStarted, request.RequestedAt)
	logging.Info(log.WithValues("cluster", strings.TrimSpace(request.ClusterName)), logging.Event{
		Summary: message,
		Detail:  "records the bounded-wait outcome of an urgent or hard refresh request (completed within budget, timed out, or completed after timeout)",
		Attrs: []any{
			"waited", logging.FormatSeconds(time.Since(waitStarted)),
			"endToEnd", logging.FormatSeconds(endToEnd),
			"targetExceeded", endToEnd > rdsMetadataUrgentWaitTarget,
			"completion", completion,
			"status", result.Status, "success", result.Success,
			"cacheUpdated", result.CacheUpdated, "eventEnqueued", result.EventEnqueued,
			"error", result.Error,
		},
	})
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
			reasons[rdsMetadataRefreshReasonReaderDelete] = struct{}{}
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
		w.Log = ctrl.Log.WithName("observe.rds")
	}
	interval := w.interval()
	logging.Info(w.Log.WithValues("namespace", w.Namespace), logging.Event{
		Summary: "rds metadata worker started",
		Attrs: []any{
			"watchName", w.WatchName,
			"interval", interval.String(),
		},
	})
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
		logging.Error(w.Log, logging.Event{
			Summary: "rds metadata managed CR list failed",
			Detail:  "could not list managed CRs, so this refresh cycle is skipped",
			Err:     err,
		})
		return
	}
	if len(clusters) == 0 {
		logging.Debug(w.Log, logging.Event{
			Summary: "rds metadata refresh skipped",
			Detail:  "no managed clusters, so this refresh cycle is skipped",
		})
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
			logging.Error(w.Log.WithValues("cluster", cluster), logging.Event{
				Summary: "rds metadata cluster refresh failed",
				Detail:  "could not refresh this cluster's RDS metadata, so it is skipped this cycle",
				Err:     err,
			})
			continue
		}
		w.reportDeletingInstances(cluster, metadata)
		if w.blueGreenCheckDue(cluster) {
			if err := w.refreshBlueGreenDeploymentsForCluster(ctx, cluster, metadata); err != nil {
				failures++
				logging.Error(w.Log.WithValues("cluster", cluster), logging.Event{
					Summary: "periodic blue/green deployment check failed",
					Err:     err,
				})
			}
		}
		w.Completions.MarkCompleted(cluster, time.Now())
		w.enqueueCluster(ctx, cluster)
	}
	logging.Debug(w.Log, logging.Event{
		Summary: "rds metadata refresh completed",
		Attrs: []any{
			"clusters", len(clusters),
			"failures", failures,
			"duration", logging.FormatSeconds(time.Since(startedAt)),
		},
	})
}

func (w *RDSMetadataWorker) refreshRequested(ctx context.Context, initial []RDSMetadataRefreshRequest) {
	requests := w.collectRefreshRequests(ctx, initial)
	// Whatever happens below, urgent requesters must be released: Done means
	// "this batch's attempt finished", not "it succeeded".
	results := map[string]RDSMetadataRefreshResult{}
	defer closeRequestDones(requests, results)
	clusters := requestedClusterNames(requests)
	if len(clusters) == 0 {
		return
	}
	startedAt := time.Now()
	failures := 0
	for _, cluster := range clusters {
		if ctx.Err() != nil {
			results[cluster] = RDSMetadataRefreshResult{
				ClusterName: cluster,
				Status:      "canceled",
				Error:       ctx.Err().Error(),
			}
			return
		}
		result := RDSMetadataRefreshResult{ClusterName: cluster, Status: "refresh-failed"}
		clusterCtx, cancel := context.WithTimeout(ctx, w.clusterTimeout())
		metadata, err := w.Refresher.RefreshCluster(clusterCtx, cluster)
		cancel()
		if err != nil {
			failures++
			if blueGreenRequestedForCluster(requests, cluster) && w.BlueGreen != nil {
				w.BlueGreen.MarkRefreshFailed(cluster)
			}
			logging.Error(w.Log.WithValues("cluster", cluster), logging.Event{
				Summary: "requested rds metadata cluster refresh failed",
				Err:     err,
			})
			result.Error = err.Error()
			results[cluster] = result
			continue
		}
		result.Status = "refreshed"
		result.Success = true
		if blueGreenRequestedForCluster(requests, cluster) {
			if err := w.refreshBlueGreenDeploymentsForCluster(ctx, cluster, metadata); err != nil {
				failures++
				result.Status = "blue-green-refresh-failed"
				result.Success = false
				result.Error = err.Error()
				logging.Error(w.Log.WithValues("cluster", cluster), logging.Event{
					Summary: "requested blue/green deployment refresh failed",
					Err:     err,
				})
			} else if w.BlueGreen != nil {
				result.CacheUpdated = true
			}
		}
		w.reportDeletingInstances(cluster, metadata)
		w.Completions.MarkCompleted(cluster, time.Now())
		result.EventEnqueued = w.enqueueCluster(ctx, cluster)
		results[cluster] = result
	}
	log := w.Log
	if crNames := requestedCRNames(requests); crNames != "" {
		log = log.WithValues("cr", crNames)
	}
	fields := []any{
		"reason", requestedRefreshReasons(requests),
		"requests", len(requests),
		"failures", failures,
		"duration", logging.FormatSeconds(time.Since(startedAt)),
	}
	if requestedAt := earliestRequestTime(requests); !requestedAt.IsZero() {
		fields = append(fields,
			"requestedAt", requestedAt.Format("2006-01-02T15:04:05.000Z07:00"),
			"queueWait", logging.FormatSeconds(startedAt.Sub(requestedAt)),
		)
	}
	if len(clusters) > 1 {
		fields = append(fields, "clusters", len(clusters))
	}
	logging.Info(log, logging.Event{
		Summary: "rds metadata refreshed early",
		Detail:  "coalesced refresh requests pulled the RDS metadata refresh ahead of the normal interval",
		Attrs:   fields,
	})
}

func (w *RDSMetadataWorker) refreshBlueGreenDeploymentsForCluster(ctx context.Context, clusterName string, metadata map[string]observe.InstanceMetadata) error {
	refresher, ok := w.Refresher.(RDSBlueGreenDeploymentRefresher)
	if !ok {
		if w.BlueGreen != nil {
			w.BlueGreen.MarkRefreshFailed(clusterName)
		}
		logging.Debug(w.Log.WithValues("cluster", clusterName), logging.Event{
			Summary: "blue/green deployment refresh skipped",
			Detail:  "refresher does not support blue/green deployment lookups, so the refresh is skipped",
		})
		return fmt.Errorf("blue/green refresher unsupported")
	}
	arns := metadataResourceARNs(metadata)
	if len(arns) == 0 {
		if w.BlueGreen != nil {
			w.BlueGreen.MarkRefreshFailed(clusterName)
		}
		logging.Debug(w.Log.WithValues("cluster", clusterName), logging.Event{
			Summary: "blue/green deployment refresh skipped",
			Detail:  "target cluster has no resource ARNs, so the refresh is skipped",
		})
		return fmt.Errorf("blue/green refresh has no resource ARNs")
	}
	clusterCtx, cancel := context.WithTimeout(ctx, w.clusterTimeout())
	defer cancel()
	deployments, err := refresher.RefreshBlueGreenDeployments(clusterCtx, arns)
	if err != nil {
		if w.BlueGreen != nil {
			w.BlueGreen.MarkRefreshFailed(clusterName)
		}
		return err
	}
	w.markBlueGreenChecked(clusterName)
	logging.Debug(w.Log.WithValues("cluster", clusterName), logging.Event{
		Summary: "blue/green deployment refresh completed",
		Attrs: []any{
			"resourceARNs", len(arns),
			"deployments", len(deployments),
		},
	})
	if w.BlueGreen == nil {
		return nil
	}
	if len(deployments) == 0 {
		w.BlueGreen.Clear(clusterName)
		// Forget the last observation so a re-appearing blue/green logs again.
		delete(w.lastBlueGreenObserved, clusterName)
		return nil
	}
	activeIndex := -1
	for index := range deployments {
		if observe.BlueGreenDeploymentStatusUsable(deployments[index].Status) {
			activeIndex = index
			break
		}
	}
	if activeIndex < 0 {
		w.BlueGreen.Clear(clusterName)
		status := deployments[0].Status
		signature := "ignored|" + strings.ToUpper(strings.TrimSpace(status))
		if w.lastBlueGreenObserved == nil {
			w.lastBlueGreenObserved = map[string]string{}
		}
		if w.lastBlueGreenObserved[clusterName] != signature {
			w.lastBlueGreenObserved[clusterName] = signature
			logging.Info(w.Log.WithValues("cluster", clusterName), logging.Event{
				Summary: "blue/green deployment ignored",
				Detail:  "cleared the cached blue/green mapping and ignored this deployment",
				Attrs: []any{
					"status", status,
					"reason", "deployment is no longer active",
				},
			})
		}
		return nil
	}
	state := w.resolveBlueGreenState(ctx, clusterName, deployments[activeIndex])
	w.BlueGreen.Set(clusterName, state)
	// Log only when the observation actually changes; the periodic refresh
	// re-observes the same state every interval and must not repeat the event.
	signature := fmt.Sprintf("%s|%s|%d|%d",
		state.Deployment.Status, state.GreenClusterName,
		len(state.PairsByBlueInstance), len(state.UnmappedGreenMembers()))
	if w.lastBlueGreenObserved == nil {
		w.lastBlueGreenObserved = map[string]string{}
	}
	if w.lastBlueGreenObserved[clusterName] != signature {
		w.lastBlueGreenObserved[clusterName] = signature
		logging.Info(w.Log.WithValues("cluster", clusterName), logging.Event{
			Summary: "blue/green deployment observed",
			Detail:  "observed an active blue/green deployment and cached the member mapping state",
			Attrs: []any{
				"status", state.Deployment.Status,
				"greenCluster", state.GreenClusterName,
				"mappedPairs", len(state.PairsByBlueInstance),
				"unmappedGreen", len(state.UnmappedGreenMembers()),
			},
		})
	}
	return nil
}

// resolveBlueGreenState turns raw deployment metadata into the member
// mapping the planner consumes: instance-level SwitchoverDetails pairs plus
// the green cluster's full member list (so green-only additions are visible
// even though they have no blue source).
func (w *RDSMetadataWorker) resolveBlueGreenState(ctx context.Context, clusterName string, deployment observe.BlueGreenDeploymentMetadata) observe.BlueGreenState {
	state := observe.BlueGreenState{
		Deployment:          deployment,
		GreenClusterName:    observe.ClusterNameFromARN(deployment.Target),
		PairsByBlueInstance: map[string]string{},
		GreenMemberPorts:    map[string]int32{},
		UpdatedAt:           time.Now(),
	}
	for _, detail := range deployment.SwitchoverDetails {
		blue := observe.InstanceNameFromARN(detail.SourceMember)
		green := observe.InstanceNameFromARN(detail.TargetMember)
		if blue != "" && green != "" {
			state.PairsByBlueInstance[blue] = green
		}
	}
	if state.GreenClusterName != "" {
		greenCtx, cancel := context.WithTimeout(ctx, w.clusterTimeout())
		defer cancel()
		if greenMetadata, err := w.Refresher.RefreshCluster(greenCtx, state.GreenClusterName); err != nil {
			// The mapped pairs still work without the full green roster;
			// only green-only additions stay invisible until the next check.
			logging.Error(w.Log, logging.Event{
				Summary: "green cluster member refresh failed",
				Detail:  "failed to list the green cluster's full member set; mapped pairs stay valid, but green-only additions remain invisible until the next check",
				Attrs:   []any{"greenCluster", state.GreenClusterName},
				Err:     err,
			})
		} else {
			for name, meta := range greenMetadata {
				state.GreenMembers = append(state.GreenMembers, name)
				if meta.Port > 0 {
					state.GreenMemberPorts[name] = meta.Port
				}
			}
			sort.Strings(state.GreenMembers)
		}
	}
	return state
}

// blueGreenCheckDue paces the advance detection probe: frequent enough to
// notice a new blue/green deployment before any switch, cheap enough to run
// forever (MIN(metadata interval x 10, 5m)).
func (w *RDSMetadataWorker) blueGreenCheckDue(clusterName string) bool {
	if w.BlueGreen == nil {
		return false
	}
	interval := 10 * w.interval()
	if interval > 5*time.Minute {
		interval = 5 * time.Minute
	}
	last, ok := w.lastBlueGreenCheck[clusterName]
	return !ok || time.Since(last) >= interval
}

func (w *RDSMetadataWorker) markBlueGreenChecked(clusterName string) {
	if w.lastBlueGreenCheck == nil {
		w.lastBlueGreenCheck = map[string]time.Time{}
	}
	w.lastBlueGreenCheck[clusterName] = time.Now()
}

func (w *RDSMetadataWorker) collectRefreshRequests(ctx context.Context, initial []RDSMetadataRefreshRequest) []RDSMetadataRefreshRequest {
	requests := append([]RDSMetadataRefreshRequest(nil), initial...)
	// An urgent request must not pay the coalesce window: drain whatever is
	// already queued and run immediately.
	if urgentRefreshRequested(requests) {
		return drainPendingRefreshRequests(w.Requests, requests)
	}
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
			// An urgent arrival cuts the remaining window short.
			if request.Done != nil {
				return drainPendingRefreshRequests(w.Requests, requests)
			}
		case <-timer.C:
			return requests
		}
	}
}

func urgentRefreshRequested(requests []RDSMetadataRefreshRequest) bool {
	for _, request := range requests {
		if request.Done != nil {
			return true
		}
	}
	return false
}

func drainPendingRefreshRequests(ch <-chan RDSMetadataRefreshRequest, requests []RDSMetadataRefreshRequest) []RDSMetadataRefreshRequest {
	for {
		select {
		case request, ok := <-ch:
			if !ok {
				return requests
			}
			requests = append(requests, request)
		default:
			return requests
		}
	}
}

func closeRequestDones(requests []RDSMetadataRefreshRequest, results map[string]RDSMetadataRefreshResult) {
	for _, request := range requests {
		if request.Result != nil {
			result, ok := results[strings.TrimSpace(request.ClusterName)]
			if !ok {
				result = RDSMetadataRefreshResult{
					ClusterName: strings.TrimSpace(request.ClusterName),
					Status:      "not-processed",
				}
			}
			select {
			case request.Result <- result:
			default:
				// Result is advisory; Done must never be held up by a caller
				// that supplied an unbuffered or abandoned result channel.
			}
			close(request.Result)
		}
		if request.Done != nil {
			close(request.Done)
		}
	}
}

func receiveRefreshResult(request RDSMetadataRefreshRequest) RDSMetadataRefreshResult {
	if request.Result == nil {
		return RDSMetadataRefreshResult{ClusterName: request.ClusterName, Status: "attempt-completed"}
	}
	result, ok := <-request.Result
	if !ok {
		return RDSMetadataRefreshResult{ClusterName: request.ClusterName, Status: "attempt-completed"}
	}
	return result
}

func earliestRequestTime(requests []RDSMetadataRefreshRequest) time.Time {
	var earliest time.Time
	for _, request := range requests {
		if request.RequestedAt.IsZero() {
			continue
		}
		if earliest.IsZero() || request.RequestedAt.Before(earliest) {
			earliest = request.RequestedAt
		}
	}
	return earliest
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
			trimmed := strings.TrimSpace(reason)
			if trimmed == rdsMetadataRefreshReasonBlueGreenAlias || trimmed == rdsMetadataRefreshReasonBlueGreenSwitch {
				return true
			}
		}
	}
	return false
}

func metadataResourceARNs(metadata map[string]observe.InstanceMetadata) []string {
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

func requestedCRNames(requests []RDSMetadataRefreshRequest) string {
	seen := map[string]bool{}
	names := make([]string, 0, len(requests))
	for _, request := range requests {
		name := strings.TrimSpace(request.CRName)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ",")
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

// reportDeletingInstances logs, once per instance, the moment a refresh first
// shows an RDS instance in "deleting" status — the evidence the later
// "reader deleted ... (found rds instance status: deleting)" apply acts on.
// The worker runs single-threaded, so the dedupe map needs no lock.
func (w *RDSMetadataWorker) reportDeletingInstances(clusterName string, metadata map[string]observe.InstanceMetadata) {
	if w.reportedDeleting == nil {
		w.reportedDeleting = map[string]map[string]bool{}
	}
	reported := w.reportedDeleting[clusterName]
	if reported == nil {
		reported = map[string]bool{}
		w.reportedDeleting[clusterName] = reported
	}
	current := map[string]bool{}
	for name, instance := range metadata {
		if !strings.EqualFold(strings.TrimSpace(instance.Status), "deleting") {
			continue
		}
		current[name] = true
		if reported[name] {
			continue
		}
		reported[name] = true
		logging.Info(w.Log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds instance deleting observed",
			Detail:  "first refresh to see this RDS instance in 'deleting' status (logged once per instance)",
			Attrs:   []any{"instance", name},
		})
	}
	// Forget instances that finished deleting (or came back) so a future
	// deletion of the same name logs again.
	for name := range reported {
		if !current[name] {
			delete(reported, name)
		}
	}
}

func (w *RDSMetadataWorker) enqueueCluster(ctx context.Context, clusterName string) bool {
	if w.Events == nil || w.Client == nil {
		return false
	}
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := w.Client.List(ctx, list, client.InNamespace(w.Namespace)); err != nil {
		logging.Error(w.Log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds metadata enqueue list failed",
			Detail:  "failed to list CRs while enqueuing metadata refresh events",
			Err:     err,
		})
		return false
	}
	enqueued := false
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
			enqueued = true
		default:
			logging.Info(w.Log.WithValues("namespace", resource.Namespace, "cr", resource.Name, "cluster", clusterName), logging.Event{
				Summary: "metadata refresh event dropped",
				Detail:  "scheduler queue was full, so this metadata refresh event was dropped",
			})
		}
	}
	return enqueued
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
			logging.Error(w.Log.WithValues("namespace", resource.Namespace, "cr", resource.Name), logging.Event{
				Summary: "rds metadata claim check failed",
				Detail:  "ownership claim check failed, so this resource is skipped",
				Err:     err,
			})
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
	log := w.Log.WithValues("namespace", resource.Namespace, "cr", resource.Name)
	return claimOrSkipWithLog(ctx, w.Ownership, resource, now, log, "rds metadata refresh skipped: resource claimed by another operator")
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
