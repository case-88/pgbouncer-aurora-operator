package controller

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	auroradiscovery "github.com/case-88/pgbouncer-aurora-operator/internal/discovery"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestRDSMetadataWorkerDedupeClustersAndHonorsWatchName(t *testing.T) {
	scheme := testScheme(t)
	first := metadataWorkerResource("first", "pg-a")
	second := metadataWorkerResource("second", "pg-a")
	third := metadataWorkerResource("third", "pg-b")
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(first, second, third).Build()
	worker := RDSMetadataWorker{
		Client:    c,
		Namespace: first.Namespace,
		WatchName: "first,second",
	}

	got, err := worker.clusterNames(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"pg-a"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("clusters = %#v, want %#v", got, want)
	}
}

func TestRDSMetadataWorkerRunsUnderLeaderElection(t *testing.T) {
	if !(&RDSMetadataWorker{}).NeedLeaderElection() {
		t.Fatalf("metadata worker should run only on the elected leader")
	}
}

func TestRDSMetadataWorkerUsesPerClusterDeadline(t *testing.T) {
	scheme := testScheme(t)
	resource := metadataWorkerResource("first", "pg-a")
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource).Build()
	refresher := &deadlineRefresher{}
	worker := RDSMetadataWorker{
		Client:         c,
		Refresher:      refresher,
		Namespace:      resource.Namespace,
		ClusterTimeout: 250 * time.Millisecond,
	}

	worker.refresh(context.Background())

	if len(refresher.deadlines) != 1 || !refresher.deadlines[0] {
		t.Fatalf("refresh should pass a per-cluster deadline: %#v", refresher.deadlines)
	}
}

func TestRDSMetadataWorkerCoalescesRequestedRefreshes(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 4)
	requests <- RDSMetadataRefreshRequest{ClusterName: "pg-b", Reason: "reader-add"}
	requests <- RDSMetadataRefreshRequest{ClusterName: "pg-a", Reason: "reader-delete"}
	requests <- RDSMetadataRefreshRequest{ClusterName: "pg-a", Reason: "duplicate"}
	requests <- RDSMetadataRefreshRequest{ClusterName: "  "}
	refresher := &recordingRefresher{}
	worker := RDSMetadataWorker{
		Refresher:      refresher,
		Requests:       requests,
		CoalesceWindow: time.Millisecond,
	}

	worker.refreshRequested(context.Background(), []RDSMetadataRefreshRequest{{ClusterName: "pg-c", Reason: "initial"}})

	want := []string{"pg-a", "pg-b", "pg-c"}
	if !reflect.DeepEqual(refresher.clusters, want) {
		t.Fatalf("requested clusters = %#v, want %#v", refresher.clusters, want)
	}
}

func TestRequestedRefreshReasonsDeduplicatesAndSorts(t *testing.T) {
	requests := []RDSMetadataRefreshRequest{
		{ClusterName: "pg-b", Reason: "reader-add,writer-change"},
		{ClusterName: "pg-a", Reason: " reader-delete "},
		{ClusterName: "pg-a", Reason: "reader-add"},
		{ClusterName: "pg-c"},
	}

	got := requestedRefreshReasons(requests)
	if got != "reader-add,reader-delete,writer-change" {
		t.Fatalf("requested reasons = %q", got)
	}
}

func TestRDSMetadataWorkerRefreshesBlueGreenOnlyForAliasRequests(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 2)
	requests <- RDSMetadataRefreshRequest{ClusterName: "pg-a", Reason: "reader-add"}
	requests <- RDSMetadataRefreshRequest{ClusterName: "pg-b", Reason: "blue-green-alias"}
	refresher := &recordingRefresher{metadata: map[string]map[string]auroradiscovery.InstanceMetadata{
		"pg-b": {
			"pg-b-0": {
				InstanceName: "pg-b-0",
				ClusterArn:   "arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-b",
				InstanceArn:  "arn:aws:rds:ap-northeast-2:123456789012:db:pg-b-0",
			},
		},
	}}
	worker := RDSMetadataWorker{
		Refresher:      refresher,
		Requests:       requests,
		CoalesceWindow: time.Millisecond,
	}

	worker.refreshRequested(context.Background(), nil)

	if !reflect.DeepEqual(refresher.clusters, []string{"pg-a", "pg-b"}) {
		t.Fatalf("requested clusters = %#v", refresher.clusters)
	}
	if len(refresher.blueGreenARNs) != 1 {
		t.Fatalf("blue/green should run once for alias request: %#v", refresher.blueGreenARNs)
	}
	got := refresher.blueGreenARNs[0]
	want := []string{
		"arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-b",
		"arn:aws:rds:ap-northeast-2:123456789012:db:pg-b-0",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("blue/green ARNs = %#v, want %#v", got, want)
	}
}

func TestRDSMetadataWorkerEnqueuesMatchingCRAfterRefresh(t *testing.T) {
	scheme := testScheme(t)
	first := metadataWorkerResource("first", "pg-a")
	second := metadataWorkerResource("second", "pg-b")
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(first, second).Build()
	events := make(chan event.GenericEvent, 2)
	worker := RDSMetadataWorker{
		Client:    c,
		Refresher: &recordingRefresher{},
		Events:    events,
		Namespace: first.Namespace,
		WatchName: "*",
	}

	worker.refresh(context.Background())

	got := map[string]bool{}
	for len(events) > 0 {
		event := <-events
		got[event.Object.GetName()] = true
	}
	if !got["first"] || !got["second"] || len(got) != 2 {
		t.Fatalf("metadata refresh should enqueue matching CRs: %#v", got)
	}
}

func TestRDSMetadataRefreshReasonDetectsTopologyHints(t *testing.T) {
	previous := []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-old", Role: v1alpha1.RoleWriter},
		{InstanceName: "db-removed", Role: v1alpha1.RoleReader},
		{InstanceName: "db-stable", Role: v1alpha1.RoleReader},
	}
	current := []domain.InstanceObservation{
		{Name: "db-new", Role: domain.RoleWriter},
		{Name: "db-added", Role: domain.RoleReader},
		{Name: "db-stable", Role: domain.RoleReader},
	}

	got := rdsMetadataRefreshReason(current, previous, false)
	if got != "reader-add,reader-delete,writer-change" {
		t.Fatalf("refresh reason = %q", got)
	}
}

func TestRDSMetadataRefreshReasonDetectsBlueGreenAliasHint(t *testing.T) {
	previous := []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-1", Role: v1alpha1.RoleWriter}}
	current := []domain.InstanceObservation{{Name: "db-1", Role: domain.RoleWriter}}

	got := rdsMetadataRefreshReason(current, previous, true)
	if got != "blue-green-alias" {
		t.Fatalf("refresh reason = %q", got)
	}
}

func TestRequestRDSMetadataRefreshEnqueuesHint(t *testing.T) {
	resource := metadataWorkerResource("sample", "pg-a")
	requests := make(chan RDSMetadataRefreshRequest, 1)
	previous := []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-1", Role: v1alpha1.RoleReader}}
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "db-2", Role: domain.RoleReader}}}

	requestRDSMetadataRefresh(requests, resource, discovery, previous, logr.Discard())

	select {
	case request := <-requests:
		if request.ClusterName != "pg-a" || request.Reason != "reader-add,reader-delete" {
			t.Fatalf("request mismatch: %#v", request)
		}
	default:
		t.Fatalf("metadata refresh request was not enqueued")
	}
}

func metadataWorkerResource(name string, clusterName string) *v1alpha1.PgBouncerAurora {
	resource := sampleResource()
	resource.ObjectMeta = metav1.ObjectMeta{Name: name, Namespace: "default"}
	resource.Spec.Discovery.ClusterName = clusterName
	return resource
}

type deadlineRefresher struct {
	deadlines []bool
}

func (r *deadlineRefresher) RefreshCluster(ctx context.Context, clusterName string) (map[string]auroradiscovery.InstanceMetadata, error) {
	if clusterName == "" {
		return nil, fmt.Errorf("clusterName is empty")
	}
	_, ok := ctx.Deadline()
	r.deadlines = append(r.deadlines, ok)
	return map[string]auroradiscovery.InstanceMetadata{}, nil
}

type recordingRefresher struct {
	clusters      []string
	blueGreenARNs [][]string
	metadata      map[string]map[string]auroradiscovery.InstanceMetadata
}

func (r *recordingRefresher) RefreshCluster(ctx context.Context, clusterName string) (map[string]auroradiscovery.InstanceMetadata, error) {
	r.clusters = append(r.clusters, clusterName)
	if r.metadata != nil {
		return r.metadata[clusterName], nil
	}
	return map[string]auroradiscovery.InstanceMetadata{}, nil
}

func (r *recordingRefresher) RefreshBlueGreenDeployments(ctx context.Context, resourceARNs []string) ([]auroradiscovery.BlueGreenDeploymentMetadata, error) {
	r.blueGreenARNs = append(r.blueGreenARNs, append([]string(nil), resourceARNs...))
	return nil, nil
}

func TestRDSMetadataWorkerUrgentRequestSkipsCoalesceWindow(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 4)
	refresher := &recordingRefresher{}
	worker := RDSMetadataWorker{
		Refresher:      refresher,
		Requests:       requests,
		CoalesceWindow: 5 * time.Second,
	}
	done := make(chan struct{})
	started := time.Now()

	worker.refreshRequested(context.Background(), []RDSMetadataRefreshRequest{{
		ClusterName: "pg-a",
		Reason:      "blue-green-alias",
		RequestedAt: started,
		Done:        done,
	}})

	if elapsed := time.Since(started); elapsed >= worker.CoalesceWindow {
		t.Fatalf("urgent request should skip the coalesce window, took %s", elapsed)
	}
	select {
	case <-done:
	default:
		t.Fatalf("urgent request done channel should be closed after the batch")
	}
	if !reflect.DeepEqual(refresher.clusters, []string{"pg-a"}) {
		t.Fatalf("urgent request should refresh its cluster: %#v", refresher.clusters)
	}
}

func TestRDSMetadataWorkerClosesDoneEvenWhenRefreshFails(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 1)
	worker := RDSMetadataWorker{
		Refresher:      failingRefresher{},
		Requests:       requests,
		CoalesceWindow: time.Millisecond,
	}
	done := make(chan struct{})

	worker.refreshRequested(context.Background(), []RDSMetadataRefreshRequest{{
		ClusterName: "pg-a",
		Reason:      "blue-green-alias",
		Done:        done,
	}})

	select {
	case <-done:
	default:
		t.Fatalf("done must be closed even when the refresh attempt fails")
	}
}

func TestRDSMetadataWorkerRecordsCompletionForRequestedRefresh(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 1)
	completions := NewRDSMetadataCompletions()
	worker := RDSMetadataWorker{
		Refresher:      &recordingRefresher{},
		Requests:       requests,
		CoalesceWindow: time.Millisecond,
		Completions:    completions,
	}
	before := metav1.NewTime(time.Now().Add(-time.Second))

	worker.refreshRequested(context.Background(), []RDSMetadataRefreshRequest{{ClusterName: "pg-a", Reason: "reader-delete"}})

	if !completions.CompletedSince("pg-a", &before) {
		t.Fatalf("completed refresh should be recorded for the cluster")
	}
	if completions.CompletedSince("pg-other", &before) {
		t.Fatalf("completion must be scoped to the refreshed cluster")
	}
}

func TestDiscoveryMetadataDueTriggersOnFreshCompletion(t *testing.T) {
	now := metav1.Now()
	lastDiscovery := metav1.NewTime(now.Add(-time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Discovery.ClusterName = "pg-a"
	resource.Status.LastDiscoveryTime = &lastDiscovery

	if discoveryMetadataDue(resource, nil, now) {
		t.Fatalf("inside the interval with no completions, discovery must not be due")
	}
	completions := NewRDSMetadataCompletions()
	completions.MarkCompleted("pg-a", now.Add(-2*time.Second))
	if discoveryMetadataDue(resource, completions, now) {
		t.Fatalf("a completion older than the last discovery must not force discovery")
	}
	completions.MarkCompleted("pg-a", now.Time)
	if !discoveryMetadataDue(resource, completions, now) {
		t.Fatalf("a completion newer than the last discovery must force discovery")
	}
}

func TestEarliestRequestTimePicksOldestStamp(t *testing.T) {
	now := time.Now()
	got := earliestRequestTime([]RDSMetadataRefreshRequest{
		{ClusterName: "a", RequestedAt: now},
		{ClusterName: "b"},
		{ClusterName: "c", RequestedAt: now.Add(-time.Second)},
	})
	if !got.Equal(now.Add(-time.Second)) {
		t.Fatalf("earliest request time = %v", got)
	}
}

type failingRefresher struct{}

func (failingRefresher) RefreshCluster(ctx context.Context, clusterName string) (map[string]auroradiscovery.InstanceMetadata, error) {
	return nil, context.DeadlineExceeded
}

func TestRDSMetadataWorkerReportsDeletingInstancesOnce(t *testing.T) {
	worker := RDSMetadataWorker{Log: logr.Discard()}
	deleting := map[string]auroradiscovery.InstanceMetadata{
		"pg-poc-2": {InstanceName: "pg-poc-2", Status: "deleting"},
	}
	worker.reportDeletingInstances("pg-poc", deleting)
	if !worker.reportedDeleting["pg-poc"]["pg-poc-2"] {
		t.Fatalf("deleting instance should be remembered after the first report")
	}
	// 같은 상태 반복 → 계속 기억 (재로그 방지)
	worker.reportDeletingInstances("pg-poc", deleting)
	if !worker.reportedDeleting["pg-poc"]["pg-poc-2"] {
		t.Fatalf("still-deleting instance must stay remembered")
	}
	// 삭제 완료(메타데이터에서 사라짐) → 기억 해제
	worker.reportDeletingInstances("pg-poc", map[string]auroradiscovery.InstanceMetadata{})
	if worker.reportedDeleting["pg-poc"]["pg-poc-2"] {
		t.Fatalf("finished deletion must be forgotten so a future delete logs again")
	}
}
