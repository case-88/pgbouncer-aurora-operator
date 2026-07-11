package runtime

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func TestEnqueueMetadataGateAttemptCountsOnlyAcceptedRequests(t *testing.T) {
	now := metav1.Now()
	resource := metadataWorkerResource("sample", "pg-a")
	decision := control.DecideRDSMetadataGate(control.RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-a-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config: control.MetadataScenarioPolicy{
			Dispatch:   v1alpha1.RDSMetadataDispatchUrgent,
			Dependency: v1alpha1.RDSMetadataRequire,
			Scope:      v1alpha1.RDSMetadataScopeReaderIdentityReconcile,
			MaxWait:    10 * time.Second,
			Attempts:   3,
		},
		Now: now,
	})

	full := make(chan RDSMetadataRefreshRequest, 1)
	full <- RDSMetadataRefreshRequest{ClusterName: "other"}
	completions := observe.NewRDSMetadataCompletions()
	reconciler := &PgBouncerAuroraReconciler{RDSMetadataRequests: full, MetadataCompletions: completions}
	status := reconciler.enqueueMetadataGateAttempt(resource, decision, now, rdsMetadataRefreshReasonReaderAdd)
	if status.Attempts != 0 || status.EnqueueFailures != 1 || status.LastOutcome != "queue-full" {
		t.Fatalf("queue-full status = %+v", status)
	}

	requests := make(chan RDSMetadataRefreshRequest, 1)
	reconciler.RDSMetadataRequests = requests
	status = reconciler.enqueueMetadataGateAttempt(resource, decision, now, rdsMetadataRefreshReasonReaderAdd)
	if status.Attempts != 1 || status.EnqueueFailures != 0 || status.LastOutcome != "request-accepted" {
		t.Fatalf("accepted status = %+v", status)
	}
	request := <-requests
	if request.RequestID == "" || request.Dispatch != v1alpha1.RDSMetadataDispatchUrgent {
		t.Fatalf("accepted request = %+v", request)
	}
	if !completions.Tracked(request.RequestID) {
		t.Fatalf("accepted request %q was not tracked", request.RequestID)
	}
	status = reconciler.enqueueMetadataGateAttempt(resource, decision, now, rdsMetadataRefreshReasonReaderAdd)
	if status.Attempts != 1 || status.LastRequestId != request.RequestID {
		t.Fatalf("recovered accepted status = %+v", status)
	}
	select {
	case duplicate := <-requests:
		t.Fatalf("tracked request must not be enqueued twice after a status retry: %+v", duplicate)
	default:
	}
}

func TestBlueGreenSource1GateDeduplicatesAcrossStatusTimeRoundTrip(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 7, 11, 8, 33, 32, 146000000, time.UTC))
	expires := metav1.NewTime(started.Add(30 * time.Second))
	resource := metadataWorkerResource("sample", "pg-a")
	resource.Status.BlueGreenWindow = v1alpha1.BlueGreenWindowStatus{
		Suspected: true,
		StartedAt: &started,
		ExpiresAt: &expires,
	}
	stale := resource.DeepCopy()
	requests := make(chan RDSMetadataRefreshRequest, 2)
	completions := observe.NewRDSMetadataCompletions()
	reconciler := &PgBouncerAuroraReconciler{RDSMetadataRequests: requests, MetadataCompletions: completions}

	reconciler.advanceBlueGreenSource1Gate(resource, started, logr.Discard())
	first := <-requests
	if first.RequestID == "" {
		t.Fatal("first source 1 request has no stable ID")
	}

	storedTime := metav1.NewTime(started.Time.Truncate(time.Second))
	stale.Status.BlueGreenWindow.StartedAt = &storedTime
	reconciler.advanceBlueGreenSource1Gate(stale, metav1.NewTime(started.Add(time.Second)), logr.Discard())
	select {
	case duplicate := <-requests:
		t.Fatalf("status time normalization must not enqueue the same gate twice: first=%q duplicate=%q", first.RequestID, duplicate.RequestID)
	default:
	}
	gate, ok := control.RDSMetadataGateStatusFor(stale, v1alpha1.RDSMetadataGateBlueGreenSource1, "pg-a")
	if !ok || gate.LastRequestId != first.RequestID || gate.Attempts != 1 {
		t.Fatalf("stale-cache retry did not recover the tracked attempt: %+v", gate)
	}
}

func TestAdvanceBlueGreenSource1GateIgnoresLapsedSuspicionWindow(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 7, 11, 8, 33, 32, 0, time.UTC))
	expires := metav1.NewTime(started.Add(30 * time.Second))
	resource := metadataWorkerResource("sample", "pg-a")
	resource.Status.BlueGreenWindow = v1alpha1.BlueGreenWindowStatus{
		Suspected: true,
		StartedAt: &started,
		ExpiresAt: &expires,
	}
	requests := make(chan RDSMetadataRefreshRequest, 1)
	completions := observe.NewRDSMetadataCompletions()
	reconciler := &PgBouncerAuroraReconciler{RDSMetadataRequests: requests, MetadataCompletions: completions}

	lapsed := metav1.NewTime(expires.Add(time.Second))
	reconciler.advanceBlueGreenSource1Gate(resource, lapsed, logr.Discard())

	select {
	case request := <-requests:
		t.Fatalf("a lapsed suspicion window must not request metadata: %#v", request)
	default:
	}
	if _, ok := control.RDSMetadataGateStatusFor(resource, v1alpha1.RDSMetadataGateBlueGreenSource1, "pg-a"); ok {
		t.Fatal("a lapsed suspicion window must not advance the source 1 gate")
	}
}

func TestAdvanceReaderMetadataGateConvergesAfterOneFreshAttempt(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	for _, currentDbi := range []string{"dbi-old", "dbi-new"} {
		t.Run(currentDbi, func(t *testing.T) {
			resource := metadataWorkerResource("sample", "pg-a")
			resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
				InstanceName:     "pg-a-0",
				Role:             v1alpha1.RoleReader,
				DbiResourceId:    "dbi-old",
				FirstMissingTime: now.DeepCopy(),
			}}
			requests := make(chan RDSMetadataRefreshRequest, 2)
			completions := observe.NewRDSMetadataCompletions()
			reconciler := &PgBouncerAuroraReconciler{RDSMetadataRequests: requests, MetadataCompletions: completions}
			discovery := domain.DiscoveryResult{
				Trusted:   true,
				Instances: []domain.InstanceObservation{{Name: "pg-a-0", Role: domain.RoleReader, DbiResourceId: "dbi-old"}},
			}

			reconciler.advanceReaderMetadataGates(resource, discovery, now, logr.Discard())
			gate, ok := control.RDSMetadataGateStatusFor(resource, v1alpha1.RDSMetadataGateReaderReappearance, "pg-a-0")
			if !ok || gate.Phase != v1alpha1.RDSMetadataGateWaiting || gate.Attempts != 1 {
				t.Fatalf("initial reader gate = %+v, ok=%v", gate, ok)
			}
			request := <-requests
			completedAt := now.Add(time.Second)
			completions.MarkAttempt(request.RequestID, observe.RDSMetadataAttemptResult{
				CompletedAt: completedAt,
				Success:     true,
				Status:      "refreshed",
			})
			discovery.RDSMetadataFresh = true
			discovery.RDSMetadataRefreshStartedAt = completedAt
			discovery.RDSMetadata = []domain.RDSMetadataObservation{{
				InstanceName:  "pg-a-0",
				DbiResourceId: currentDbi,
				Status:        "available",
			}}
			reconciler.advanceReaderMetadataGates(resource, discovery, metav1.NewTime(completedAt), logr.Discard())
			gate, _ = control.RDSMetadataGateStatusFor(resource, v1alpha1.RDSMetadataGateReaderReappearance, "pg-a-0")
			if gate.Phase != v1alpha1.RDSMetadataGateSatisfied || gate.Attempts != 1 ||
				control.RDSMetadataScopeHeld(resource, v1alpha1.RDSMetadataScopeReaderIdentityReconcile, gate.Target) {
				t.Fatalf("converged reader gate = %+v", gate)
			}
			select {
			case extra := <-requests:
				t.Fatalf("fresh available identity must not enqueue a retry: %+v", extra)
			default:
			}
		})
	}
}

func TestRoleAwareBlueGreenPairsFollowCurrentWriters(t *testing.T) {
	source := map[string]observe.InstanceMetadata{
		"pg-0": {InstanceName: "pg-0", ClusterWriterKnown: true, IsClusterWriter: false},
		"pg-1": {InstanceName: "pg-1", ClusterWriterKnown: true, IsClusterWriter: true},
	}
	target := map[string]observe.InstanceMetadata{
		"pg-0-green": {InstanceName: "pg-0-green", ClusterWriterKnown: true, IsClusterWriter: true},
		"pg-1-green": {InstanceName: "pg-1-green", ClusterWriterKnown: true, IsClusterWriter: false},
	}
	raw := map[string]string{"pg-0": "pg-0-green", "pg-1": "pg-1-green"}

	got := roleAwareBlueGreenPairs(source, target, raw, clusterWriterFromMetadata(source), clusterWriterFromMetadata(target))
	want := map[string]string{"pg-0": "pg-1-green", "pg-1": "pg-0-green"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("role-aware pairs = %#v, want %#v", got, want)
	}
	if got["pg-1"] == raw["pg-1"] {
		t.Fatalf("source writer must not retain its stale reader target: %#v", got)
	}
}

func TestResolveBlueGreenStateStoresCurrentWriters(t *testing.T) {
	source := map[string]observe.InstanceMetadata{
		"pg-0": {InstanceName: "pg-0", ClusterWriterKnown: true},
		"pg-1": {InstanceName: "pg-1", ClusterWriterKnown: true, IsClusterWriter: true},
	}
	refresher := &recordingRefresher{metadata: map[string]map[string]observe.InstanceMetadata{
		"pg-green": {
			"pg-0-green": {InstanceName: "pg-0-green", ClusterWriterKnown: true, IsClusterWriter: true, Port: 5432},
			"pg-1-green": {InstanceName: "pg-1-green", ClusterWriterKnown: true, Port: 5432},
		},
	}}
	worker := &RDSMetadataWorker{Refresher: refresher, ClusterTimeout: time.Second}
	state := worker.resolveBlueGreenState(context.Background(), "pg", source, observe.BlueGreenDeploymentMetadata{
		Status: "AVAILABLE",
		Target: "arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-green",
		SwitchoverDetails: []observe.BlueGreenSwitchoverDetailMetadata{
			{SourceMember: "arn:aws:rds:ap-northeast-2:123456789012:db:pg-0", TargetMember: "arn:aws:rds:ap-northeast-2:123456789012:db:pg-0-green"},
			{SourceMember: "arn:aws:rds:ap-northeast-2:123456789012:db:pg-1", TargetMember: "arn:aws:rds:ap-northeast-2:123456789012:db:pg-1-green"},
		},
	})
	if state.SourceWriter != "pg-1" || state.GreenWriter != "pg-0-green" || state.PairsByBlueInstance["pg-1"] != "pg-0-green" {
		t.Fatalf("resolved role-aware state = %+v", state)
	}
}

func TestBlueGreenMetadataRefreshIntervalIsIndependent(t *testing.T) {
	worker := &RDSMetadataWorker{Interval: 10 * time.Second}
	if got := worker.blueGreenInterval(); got != 5*time.Minute {
		t.Fatalf("default Blue/Green interval = %s", got)
	}
	worker.Interval = time.Hour
	worker.BlueGreenInterval = 45 * time.Second
	if got := worker.blueGreenInterval(); got != 45*time.Second {
		t.Fatalf("configured Blue/Green interval = %s", got)
	}
}

func TestBlueGreenMetadataRefreshRunsIndependently(t *testing.T) {
	scheme := testScheme(t)
	resource := metadataWorkerResource("sample", "pg-a")
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource).Build()
	refresher := &recordingRefresher{metadata: map[string]map[string]observe.InstanceMetadata{
		"pg-a": {
			"pg-a-0": {
				InstanceName: "pg-a-0",
				ClusterArn:   "arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-a",
				InstanceArn:  "arn:aws:rds:ap-northeast-2:123456789012:db:pg-a-0",
			},
		},
	}}
	worker := &RDSMetadataWorker{
		Client:      client,
		Refresher:   refresher,
		BlueGreen:   observe.NewBlueGreenCache(),
		Namespace:   resource.Namespace,
		WatchName:   "*",
		Completions: observe.NewRDSMetadataCompletions(),
	}

	worker.refreshBlueGreen(context.Background())
	if !reflect.DeepEqual(refresher.clusters, []string{"pg-a"}) || len(refresher.blueGreenARNs) != 1 {
		t.Fatalf("independent Blue/Green refresh did not run: clusters=%#v blueGreen=%#v", refresher.clusters, refresher.blueGreenARNs)
	}
}

func TestBlueGreenSnapshotDiffReportsWriterAndPairChanges(t *testing.T) {
	before := blueGreenLogSnapshot{
		Status:       "AVAILABLE",
		SourceWriter: "pg-0",
		GreenWriter:  "pg-0-green",
		Pairs:        map[string]string{"pg-0": "pg-0-green", "pg-1": "pg-1-green"},
	}
	after := blueGreenLogSnapshot{
		Status:       "AVAILABLE",
		SourceWriter: "pg-1",
		GreenWriter:  "pg-0-green",
		Pairs:        map[string]string{"pg-0": "pg-1-green", "pg-1": "pg-0-green"},
	}
	attrs := blueGreenSnapshotAttrs(before, after, false)
	if !containsLogAttr(attrs, "sourceWriterChanged") || !containsLogAttr(attrs, "pairsChanged") {
		t.Fatalf("change attrs = %#v", attrs)
	}
}

func containsLogAttr(attrs []any, key string) bool {
	for i := 0; i+1 < len(attrs); i += 2 {
		if attrs[i] == key {
			return true
		}
	}
	return false
}
