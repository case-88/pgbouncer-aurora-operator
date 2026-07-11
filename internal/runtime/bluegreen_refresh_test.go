package runtime

import (
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func TestBlueGreenRefreshGateDeduplicatesOnlySamePhase(t *testing.T) {
	var gate blueGreenRefreshGate
	if !gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed", "req-1", 3, nil) {
		t.Fatal("first urgent attempt must be allowed immediately")
	}
	if gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed", "req-2", 3, nil) {
		t.Fatal("same window phase must be deduplicated")
	}
	if !gate.tryStart("pg-poc", "window-1", "transition:confirmed", "req-3", 3, nil) {
		t.Fatal("a new phase must be allowed immediately")
	}
	if !gate.tryStart("pg-poc", "window-2", "near-expiry-confirmed", "req-4", 3, nil) {
		t.Fatal("a new window must be allowed immediately")
	}
	gate.release("pg-poc", "window-2", "near-expiry-confirmed")
	if !gate.tryStart("pg-poc", "window-2", "near-expiry-confirmed", "req-5", 3, nil) {
		t.Fatal("a failed enqueue must be retryable after release")
	}
}

func TestBlueGreenRefreshGateAllowsRetryOnlyAfterFailedAttempt(t *testing.T) {
	var gate blueGreenRefreshGate
	failed := map[string]bool{}
	attemptFailed := func(requestID string) bool { return failed[requestID] }

	if !gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed", "req-1", 3, attemptFailed) {
		t.Fatal("first urgent attempt must be allowed immediately")
	}
	if gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed", "req-2", 3, attemptFailed) {
		t.Fatal("an in-flight attempt must be deduplicated")
	}
	failed["req-1"] = true
	if !gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed", "req-2", 3, attemptFailed) {
		t.Fatal("a completed failed attempt must free the phase for a retry")
	}
	if gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed", "req-3", 3, attemptFailed) {
		t.Fatal("the replacement attempt must be deduplicated while it has not failed")
	}
}

func TestBlueGreenRefreshGateStopsAfterAttemptBudget(t *testing.T) {
	var gate blueGreenRefreshGate
	failed := map[string]bool{}
	attemptFailed := func(requestID string) bool { return failed[requestID] }
	if !gate.tryStart("pg-poc", "window-1", "phase", "req-1", 2, attemptFailed) {
		t.Fatal("first attempt must be allowed")
	}
	failed["req-1"] = true
	if !gate.tryStart("pg-poc", "window-1", "phase", "req-2", 2, attemptFailed) {
		t.Fatal("second attempt must be allowed after failure")
	}
	failed["req-2"] = true
	if gate.tryStart("pg-poc", "window-1", "phase", "req-3", 2, attemptFailed) {
		t.Fatal("attempt budget must stop repeated failures in one window")
	}
}

func TestBlueGreenRefreshGateCancelDoesNotConsumeBudget(t *testing.T) {
	var gate blueGreenRefreshGate
	if !gate.tryStart("pg-poc", "window-1", "phase", "req-1", 1, nil) {
		t.Fatal("first attempt must be allowed")
	}
	gate.cancel("pg-poc", "window-1", "phase")
	if !gate.tryStart("pg-poc", "window-1", "phase", "req-2", 1, nil) {
		t.Fatal("queue rejection cancellation must return the attempt budget")
	}
}

func TestBlueGreenRefreshWindowKeyIsStableAcrossStatusTimeRoundTrip(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 7, 11, 8, 33, 32, 146000000, time.UTC))
	resource := metadataWorkerResource("sample", "pg-a")
	resource.Status.BlueGreenWindow.StartedAt = &started
	before := blueGreenRefreshWindowKey(resource)

	stored := metav1.NewTime(started.Time.Truncate(time.Second))
	resource.Status.BlueGreenWindow.StartedAt = &stored
	after := blueGreenRefreshWindowKey(resource)
	if before != after {
		t.Fatalf("window key changed across API time normalization: before=%q after=%q", before, after)
	}
}

func TestBlueGreenRefreshFirstAttemptIsAsyncAndSamePhaseIsSkipped(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 2)
	reconciler := &PgBouncerAuroraReconciler{RDSMetadataRequests: requests}
	resource := metadataWorkerResource("sample", "pg-a")
	started := metav1.Now()
	resource.Status.BlueGreenWindow.StartedAt = &started

	reconciler.requestBlueGreenRefresh(resource, "near-expiry-confirmed", logr.Discard())

	select {
	case request := <-requests:
		if request.Dispatch != "Urgent" {
			t.Fatalf("refresh must be high-priority but asynchronous: %#v", request)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("the first urgent refresh must be enqueued without an added delay")
	}

	reconciler.requestBlueGreenRefresh(resource, "near-expiry-confirmed", logr.Discard())
	select {
	case duplicate := <-requests:
		t.Fatalf("same window phase must not enqueue another request: %#v", duplicate)
	default:
	}
}

func TestBlueGreenRefreshRetriesSamePhaseAfterWorkerFailure(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 2)
	completions := observe.NewRDSMetadataCompletions()
	reconciler := &PgBouncerAuroraReconciler{RDSMetadataRequests: requests, MetadataCompletions: completions}
	resource := metadataWorkerResource("sample", "pg-a")
	started := metav1.Now()
	resource.Status.BlueGreenWindow.StartedAt = &started

	reconciler.requestBlueGreenRefresh(resource, "near-expiry-confirmed", logr.Discard())
	first := <-requests
	if first.RequestID == "" {
		t.Fatal("the urgent refresh must carry a request ID so its outcome is observable")
	}
	if !completions.Tracked(first.RequestID) {
		t.Fatalf("accepted request %q was not tracked", first.RequestID)
	}

	reconciler.requestBlueGreenRefresh(resource, "near-expiry-confirmed", logr.Discard())
	select {
	case duplicate := <-requests:
		t.Fatalf("in-flight attempt must not enqueue another request: %#v", duplicate)
	default:
	}

	completions.MarkAttempt(first.RequestID, observe.RDSMetadataAttemptResult{
		CompletedAt: time.Now(),
		Success:     false,
		Status:      "refresh-failed",
	})
	reconciler.requestBlueGreenRefresh(resource, "near-expiry-confirmed", logr.Discard())
	var second RDSMetadataRefreshRequest
	select {
	case second = <-requests:
	default:
		t.Fatal("a completed failed attempt must allow the same window phase to retry")
	}
	if second.RequestID == "" || second.RequestID == first.RequestID {
		t.Fatalf("retry must carry a fresh request ID: first=%q second=%q", first.RequestID, second.RequestID)
	}

	completions.MarkAttempt(second.RequestID, observe.RDSMetadataAttemptResult{
		CompletedAt: time.Now(),
		Success:     true,
		Status:      "refreshed",
	})
	reconciler.requestBlueGreenRefresh(resource, "near-expiry-confirmed", logr.Discard())
	select {
	case extra := <-requests:
		t.Fatalf("a succeeded phase must stay deduplicated: %#v", extra)
	default:
	}
}
