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
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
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
	Client            client.Client
	Refresher         RDSMetadataRefresher
	Requests          <-chan RDSMetadataRefreshRequest
	Events            chan<- event.GenericEvent
	Namespace         string
	WatchName         string
	Interval          time.Duration
	BlueGreenInterval time.Duration
	CoalesceWindow    time.Duration
	ClusterTimeout    time.Duration
	Log               logr.Logger
	Ownership         *OwnershipManager
	Completions       *observe.RDSMetadataCompletions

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
	lastBlueGreenObserved map[string]blueGreenLogSnapshot
}

const defaultRDSMetadataClusterTimeout = 10 * time.Second
const defaultRDSMetadataCoalesceWindow = time.Second
const defaultBlueGreenMetadataRefreshInterval = 5 * time.Minute

// rdsMetadataRefreshReason* explain why the operator pulled the periodic RDS
// metadata refresh forward. They are logged verbatim as "reason", so keep the
// string values stable for operators and log pipelines.
type metadataRefreshReason string

const (
	// rdsMetadataRefreshReasonBlueGreenAlias: SQL discovery saw an Aurora
	// Blue/Green-style green alias name and wants fresh RDS metadata now.
	rdsMetadataRefreshReasonBlueGreenAlias metadataRefreshReason = "blue-green-alias"
	// rdsMetadataRefreshReasonBlueGreenSwitch: the blue/green switch detector
	// confirmed (or strongly suspects) an in-flight switchover; fresh metadata
	// is wanted urgently for identity mapping and confirmation.
	rdsMetadataRefreshReasonBlueGreenSwitch metadataRefreshReason = "blue-green-switch"
	// rdsMetadataRefreshReasonWriterChange: discovery saw a Writer identity
	// change and wants fresh RDS metadata to catch up with the transition.
	rdsMetadataRefreshReasonWriterChange metadataRefreshReason = "writer-change"
	// rdsMetadataRefreshReasonReaderAdd: discovery saw a new Reader topology
	// member and wants fresh RDS metadata before the normal interval.
	rdsMetadataRefreshReasonReaderAdd metadataRefreshReason = "reader-add"
	// rdsMetadataRefreshReasonReaderDelete: discovery saw a Reader disappear or
	// change role and wants fresh RDS metadata to confirm whether the instance
	// is being deleted.
	rdsMetadataRefreshReasonReaderDelete metadataRefreshReason = "reader-delete"
)

type metadataRefreshIntent struct {
	reasons []metadataRefreshReason
}

type RDSMetadataRefreshRequest struct {
	ClusterName      string
	CRName           string
	Reason           string
	RequestID        string
	RefreshBlueGreen bool
	// Dispatch is decided by control. Urgent skips the coalesce window but
	// never makes reconcile wait.
	Dispatch v1alpha1.RDSMetadataDispatch
	// RequestedAt stamps when the requester fired the request; the worker logs
	// it (with the resulting queue wait) on completion.
	RequestedAt time.Time
}

type rdsMetadataRefreshOutcome struct {
	Status  string
	Success bool
	Error   string
}

func requestRDSMetadataRefresh(requests chan<- RDSMetadataRefreshRequest, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, previous []v1alpha1.InstanceTopologyStatus, cache *observe.BlueGreenCache, log logr.Logger) {
	if requests == nil || resource == nil || !discovery.Trusted {
		return
	}
	clusterName := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	if clusterName == "" {
		return
	}
	intent := rdsMetadataRefreshIntent(discovery.Instances, previous, discovery.BlueGreenAliasDetected)
	if readerAddRefreshCoveredByGates(resource, discovery.Instances, previous) {
		intent = intent.without(rdsMetadataRefreshReasonReaderAdd)
	}
	if intent.empty() {
		return
	}
	reason := intent.String()
	dispatch := intent.dispatch(resource)
	request := RDSMetadataRefreshRequest{
		ClusterName:      clusterName,
		CRName:           resource.Name,
		Reason:           reason,
		RefreshBlueGreen: intent.refreshBlueGreen(),
		RequestedAt:      time.Now(),
		Dispatch:         dispatch,
	}
	select {
	case requests <- request:
		logging.Debug(log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds metadata refresh requested",
			Detail:  "enqueued an RDS metadata refresh after discovery detected a topology change",
			Attrs:   []any{"reason", reason, "dispatch", dispatch},
		})
	default:
		if dispatch == v1alpha1.RDSMetadataDispatchUrgent {
			if cache != nil {
				cache.MarkRefreshFailed(clusterName)
			}
			logging.Info(log.WithValues("cluster", clusterName), logging.Event{
				Summary: "rds metadata urgent refresh result",
				Detail:  "worker queue was full, so the asynchronous urgent refresh request was not accepted",
				Attrs:   []any{"status", "queue-full", "success", false},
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
}

func readerAddRefreshCoveredByGates(resource *v1alpha1.PgBouncerAurora, current []domain.InstanceObservation, previous []v1alpha1.InstanceTopologyStatus) bool {
	if resource == nil {
		return false
	}
	previousReaders := make(map[string]bool, len(previous))
	for _, status := range previous {
		if status.Role == v1alpha1.RoleReader {
			previousReaders[strings.TrimSpace(status.InstanceName)] = true
		}
	}
	addedReaders := make([]string, 0)
	for _, instance := range current {
		name := strings.TrimSpace(instance.Name)
		if instance.Role == domain.RoleReader && name != "" && !previousReaders[name] {
			addedReaders = append(addedReaders, name)
		}
	}
	if len(addedReaders) == 0 {
		return false
	}
	gated := make(map[string]bool, len(resource.Status.RDSMetadataGates))
	for _, gate := range resource.Status.RDSMetadataGates {
		if gate.Scenario == v1alpha1.RDSMetadataGateReaderReappearance {
			gated[strings.TrimSpace(gate.Target)] = true
		}
	}
	for _, name := range addedReaders {
		if !gated[name] {
			return false
		}
	}
	return true
}

func (intent metadataRefreshIntent) dispatch(resource *v1alpha1.PgBouncerAurora) v1alpha1.RDSMetadataDispatch {
	dispatch := v1alpha1.RDSMetadataDispatchCoalesced
	for _, reason := range intent.reasons {
		candidate := control.MetadataPolicyForScenario(resource, reason.scenario()).Dispatch
		if candidate == v1alpha1.RDSMetadataDispatchUrgent {
			return candidate
		}
		if candidate != v1alpha1.RDSMetadataDispatchNone {
			dispatch = candidate
		}
	}
	return dispatch
}

func (intent metadataRefreshIntent) without(excluded metadataRefreshReason) metadataRefreshIntent {
	out := make([]metadataRefreshReason, 0, len(intent.reasons))
	for _, reason := range intent.reasons {
		if reason != excluded {
			out = append(out, reason)
		}
	}
	return metadataRefreshIntent{reasons: out}
}

func (intent metadataRefreshIntent) empty() bool {
	return len(intent.reasons) == 0
}

func (intent metadataRefreshIntent) String() string {
	out := make([]string, 0, len(intent.reasons))
	for _, reason := range intent.reasons {
		out = append(out, string(reason))
	}
	return strings.Join(out, ",")
}

func (intent metadataRefreshIntent) refreshBlueGreen() bool {
	for _, reason := range intent.reasons {
		if reason == rdsMetadataRefreshReasonBlueGreenAlias || reason == rdsMetadataRefreshReasonBlueGreenSwitch {
			return true
		}
	}
	return false
}

func (reason metadataRefreshReason) scenario() control.MetadataScenario {
	switch reason {
	case rdsMetadataRefreshReasonBlueGreenAlias:
		return control.MetadataScenarioBlueGreenAlias
	case rdsMetadataRefreshReasonBlueGreenSwitch:
		return control.MetadataScenarioBlueGreenBackendJump
	case rdsMetadataRefreshReasonWriterChange:
		return control.MetadataScenarioFailoverDetection
	case rdsMetadataRefreshReasonReaderAdd:
		return control.MetadataScenarioReaderAdd
	case rdsMetadataRefreshReasonReaderDelete:
		return control.MetadataScenarioReaderRemoval
	default:
		return ""
	}
}

// requestRDSMetadataRefreshForBlueGreenSwitch fires the high-pass path for a
// confirmed (or strongly suspected) blue/green switchover. It skips coalescing
// but never blocks reconcile; the next pass consumes the completed refresh.
// The requestID lets the caller observe the attempt outcome and retry a
// failed refresh instead of losing the window phase for good.
func requestRDSMetadataRefreshForBlueGreenSwitch(requests chan<- RDSMetadataRefreshRequest, resource *v1alpha1.PgBouncerAurora, cache *observe.BlueGreenCache, requestID string, completions *observe.RDSMetadataCompletions, log logr.Logger) bool {
	if requests == nil || resource == nil {
		return false
	}
	clusterName := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	if clusterName == "" {
		return false
	}
	request := RDSMetadataRefreshRequest{
		ClusterName:      clusterName,
		CRName:           resource.Name,
		Reason:           string(rdsMetadataRefreshReasonBlueGreenSwitch),
		RequestID:        strings.TrimSpace(requestID),
		RefreshBlueGreen: true,
		RequestedAt:      time.Now(),
		Dispatch:         control.MetadataPolicyForScenario(resource, control.MetadataScenarioBlueGreenBackendJump).Dispatch,
	}
	select {
	case requests <- request:
		completions.MarkAccepted(request.RequestID, request.RequestedAt)
		logging.Debug(log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds metadata refresh requested",
			Detail:  "enqueued an asynchronous high-priority refresh for blue/green evidence",
		})
	default:
		if cache != nil {
			cache.MarkRefreshFailed(clusterName)
		}
		logging.Info(log.WithValues("cluster", clusterName), logging.Event{
			Summary: "rds metadata refresh result",
			Detail:  "worker queue was full, so the blue/green refresh request was not accepted",
			Attrs:   []any{"status", "queue-full", "success", false},
		})
		return false
	}
	return true
}

func rdsMetadataRefreshIntent(instances []domain.InstanceObservation, previous []v1alpha1.InstanceTopologyStatus, blueGreenAliasDetected bool) metadataRefreshIntent {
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
	reasons := map[metadataRefreshReason]struct{}{}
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
		return metadataRefreshIntent{}
	}
	out := make([]metadataRefreshReason, 0, len(reasons))
	for reason := range reasons {
		out = append(out, reason)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return metadataRefreshIntent{reasons: out}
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
	blueGreenInterval := w.blueGreenInterval()
	logging.Info(w.Log.WithValues("namespace", w.Namespace), logging.Event{
		Summary: "rds metadata worker started",
		Attrs: []any{
			"watchName", w.WatchName,
			"interval", interval.String(),
			"blueGreenInterval", blueGreenInterval.String(),
		},
	})
	w.refresh(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	blueGreenTicker := time.NewTicker(blueGreenInterval)
	defer blueGreenTicker.Stop()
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
		case <-blueGreenTicker.C:
			w.refreshBlueGreen(ctx)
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

func (w *RDSMetadataWorker) refreshBlueGreen(ctx context.Context) {
	if w.BlueGreen == nil {
		return
	}
	clusters, err := w.clusterNames(ctx)
	if err != nil {
		logging.Error(w.Log, logging.Event{
			Summary: "blue/green metadata managed CR list failed",
			Detail:  "could not list managed CRs, so this Blue/Green refresh cycle is skipped",
			Err:     err,
		})
		return
	}
	startedAt := time.Now()
	failures := 0
	for _, cluster := range clusters {
		if ctx.Err() != nil {
			return
		}
		if !w.blueGreenCheckDue(cluster) {
			continue
		}
		clusterCtx, cancel := context.WithTimeout(ctx, w.clusterTimeout())
		metadata, err := w.Refresher.RefreshCluster(clusterCtx, cluster)
		cancel()
		if err != nil {
			failures++
			logging.Error(w.Log.WithValues("cluster", cluster), logging.Event{
				Summary: "blue/green source metadata refresh failed",
				Detail:  "could not refresh source cluster metadata, so this Blue/Green deployment check is skipped",
				Err:     err,
			})
			continue
		}
		w.reportDeletingInstances(cluster, metadata)
		if err := w.refreshBlueGreenDeploymentsForCluster(ctx, cluster, metadata); err != nil {
			failures++
			logging.Error(w.Log.WithValues("cluster", cluster), logging.Event{
				Summary: "periodic blue/green deployment check failed",
				Err:     err,
			})
			continue
		}
		w.Completions.MarkCompleted(cluster, time.Now())
		w.enqueueCluster(ctx, cluster)
	}
	logging.Debug(w.Log, logging.Event{
		Summary: "blue/green metadata refresh completed",
		Attrs: []any{
			"clusters", len(clusters),
			"failures", failures,
			"duration", logging.FormatSeconds(time.Since(startedAt)),
		},
	})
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
			outcome := rdsMetadataRefreshOutcome{
				Status: "canceled",
				Error:  ctx.Err().Error(),
			}
			w.recordRequestAttemptsForCluster(requests, cluster, outcome, outcome, time.Now())
			return
		}
		metadataOutcome := rdsMetadataRefreshOutcome{Status: "refresh-failed"}
		blueGreenOutcome := rdsMetadataRefreshOutcome{Status: "blue-green-not-requested", Success: true}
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
			metadataOutcome.Error = err.Error()
			w.recordRequestAttemptsForCluster(requests, cluster, metadataOutcome, metadataOutcome, time.Now())
			w.enqueueCluster(ctx, cluster)
			continue
		}
		metadataOutcome.Status = "refreshed"
		metadataOutcome.Success = true
		if blueGreenRequestedForCluster(requests, cluster) {
			blueGreenOutcome = rdsMetadataRefreshOutcome{Status: "blue-green-refreshed", Success: true}
			if err := w.refreshBlueGreenDeploymentsForCluster(ctx, cluster, metadata); err != nil {
				failures++
				blueGreenOutcome.Status = "blue-green-refresh-failed"
				blueGreenOutcome.Success = false
				blueGreenOutcome.Error = err.Error()
				logging.Error(w.Log.WithValues("cluster", cluster), logging.Event{
					Summary: "requested blue/green deployment refresh failed",
					Err:     err,
				})
			}
		}
		w.reportDeletingInstances(cluster, metadata)
		w.Completions.MarkCompleted(cluster, time.Now())
		w.recordRequestAttemptsForCluster(requests, cluster, metadataOutcome, blueGreenOutcome, time.Now())
		w.enqueueCluster(ctx, cluster)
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
	dispatch, detail := "coalesced", "completed a refresh batch after the coalesce window combined nearby requests"
	if urgentRefreshRequested(requests) {
		dispatch = "urgent"
		detail = "completed an urgent asynchronous refresh that bypassed the coalesce window"
	}
	fields = append(fields, "dispatch", dispatch)
	logging.Info(log, logging.Event{
		Summary: "rds metadata refresh completed",
		Detail:  detail,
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
		w.logBlueGreenIgnored(clusterName, deployments[0].Status)
		return nil
	}
	state := w.resolveBlueGreenState(ctx, clusterName, metadata, deployments[activeIndex])
	w.BlueGreen.Set(clusterName, state)
	w.logBlueGreenObserved(clusterName, state)
	return nil
}

// resolveBlueGreenState turns raw deployment metadata into the member
// mapping the planner consumes: instance-level SwitchoverDetails pairs plus
// the green cluster's full member list (so green-only additions are visible
// even though they have no blue source).
func (w *RDSMetadataWorker) resolveBlueGreenState(ctx context.Context, clusterName string, sourceMetadata map[string]observe.InstanceMetadata, deployment observe.BlueGreenDeploymentMetadata) observe.BlueGreenState {
	state := observe.BlueGreenState{
		Deployment:          deployment,
		GreenClusterName:    observe.ClusterNameFromARN(deployment.Target),
		PairsByBlueInstance: map[string]string{},
		GreenMemberPorts:    map[string]int32{},
		UpdatedAt:           time.Now(),
	}
	rawPairs := map[string]string{}
	for _, detail := range deployment.SwitchoverDetails {
		blue := observe.InstanceNameFromARN(detail.SourceMember)
		green := observe.InstanceNameFromARN(detail.TargetMember)
		if blue != "" && green != "" {
			rawPairs[blue] = green
		}
	}
	state.PairsByBlueInstance = rawPairs
	state.SourceWriter = clusterWriterFromMetadata(sourceMetadata)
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
			state.GreenWriter = clusterWriterFromMetadata(greenMetadata)
			state.PairsByBlueInstance = roleAwareBlueGreenPairs(sourceMetadata, greenMetadata, rawPairs, state.SourceWriter, state.GreenWriter)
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

func clusterWriterFromMetadata(metadata map[string]observe.InstanceMetadata) string {
	writer := ""
	for name, item := range metadata {
		if !item.ClusterWriterKnown || !item.IsClusterWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = name
	}
	return writer
}

// roleAwareBlueGreenPairs repairs the static AWS source-target pairs after a
// failover on either cluster. It only rewrites when both current writers are
// known; otherwise the raw mapping is safer than inventing a role assignment.
func roleAwareBlueGreenPairs(source, target map[string]observe.InstanceMetadata, raw map[string]string, sourceWriter, targetWriter string) map[string]string {
	if sourceWriter == "" || targetWriter == "" {
		return cloneStringPairs(raw)
	}
	out := map[string]string{sourceWriter: targetWriter}
	usedTargets := map[string]bool{targetWriter: true}
	sourceReaders := metadataReaders(source, sourceWriter)
	targetReaders := metadataReaders(target, targetWriter)
	targetReaderSet := make(map[string]bool, len(targetReaders))
	for _, name := range targetReaders {
		targetReaderSet[name] = true
	}
	for _, sourceReader := range sourceReaders {
		if paired := raw[sourceReader]; targetReaderSet[paired] && !usedTargets[paired] {
			out[sourceReader] = paired
			usedTargets[paired] = true
			continue
		}
		for _, targetReader := range targetReaders {
			if usedTargets[targetReader] {
				continue
			}
			out[sourceReader] = targetReader
			usedTargets[targetReader] = true
			break
		}
	}
	// Preserve role-unknown raw pairs only when they do not collide with a
	// writer or an already assigned reader.
	rawSources := make([]string, 0, len(raw))
	for name := range raw {
		rawSources = append(rawSources, name)
	}
	sort.Strings(rawSources)
	for _, sourceName := range rawSources {
		if _, assigned := out[sourceName]; assigned {
			continue
		}
		targetName := raw[sourceName]
		if targetName == "" || usedTargets[targetName] || targetName == targetWriter {
			continue
		}
		out[sourceName] = targetName
		usedTargets[targetName] = true
	}
	return out
}

func metadataReaders(metadata map[string]observe.InstanceMetadata, writer string) []string {
	readers := make([]string, 0, len(metadata))
	for name, item := range metadata {
		if name == writer || (item.ClusterWriterKnown && item.IsClusterWriter) {
			continue
		}
		readers = append(readers, name)
	}
	sort.Strings(readers)
	return readers
}

func cloneStringPairs(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

// blueGreenCheckDue paces the advance detection probe: frequent enough to
// notice a new blue/green deployment before any switch. It has an independent
// operator interval because multiplying the general metadata interval hid the
// actual cadence and made it change as an unrelated option changed.
func (w *RDSMetadataWorker) blueGreenCheckDue(clusterName string) bool {
	if w.BlueGreen == nil {
		return false
	}
	last, ok := w.lastBlueGreenCheck[clusterName]
	return !ok || time.Since(last) >= w.blueGreenInterval()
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
			if request.Dispatch == v1alpha1.RDSMetadataDispatchUrgent {
				return drainPendingRefreshRequests(w.Requests, requests)
			}
		case <-timer.C:
			return requests
		}
	}
}

func urgentRefreshRequested(requests []RDSMetadataRefreshRequest) bool {
	for _, request := range requests {
		if request.Dispatch == v1alpha1.RDSMetadataDispatchUrgent {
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

func (w *RDSMetadataWorker) recordRequestAttemptsForCluster(requests []RDSMetadataRefreshRequest, clusterName string, metadata, blueGreen rdsMetadataRefreshOutcome, completedAt time.Time) {
	for _, request := range requests {
		if strings.TrimSpace(request.RequestID) == "" || strings.TrimSpace(request.ClusterName) != strings.TrimSpace(clusterName) {
			continue
		}
		result := metadata
		if requestNeedsBlueGreenRefresh(request) && metadata.Success {
			result = blueGreen
		}
		w.Completions.MarkAttempt(request.RequestID, observe.RDSMetadataAttemptResult{
			CompletedAt: completedAt,
			Success:     result.Success,
			Status:      result.Status,
			Error:       result.Error,
		})
	}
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
		if requestNeedsBlueGreenRefresh(request) {
			return true
		}
	}
	return false
}

func requestNeedsBlueGreenRefresh(request RDSMetadataRefreshRequest) bool {
	return request.RefreshBlueGreen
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

func (w *RDSMetadataWorker) blueGreenInterval() time.Duration {
	if w.BlueGreenInterval > 0 {
		return w.BlueGreenInterval
	}
	return defaultBlueGreenMetadataRefreshInterval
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
