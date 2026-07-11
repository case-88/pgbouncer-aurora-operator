package runtime

import (
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestBlueGreenRefreshGateDeduplicatesOnlySamePhase(t *testing.T) {
	var gate blueGreenRefreshGate
	if !gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed") {
		t.Fatal("first urgent attempt must be allowed immediately")
	}
	if gate.tryStart("pg-poc", "window-1", "near-expiry-confirmed") {
		t.Fatal("same window phase must be deduplicated")
	}
	if !gate.tryStart("pg-poc", "window-1", "transition:confirmed") {
		t.Fatal("a new phase must be allowed immediately")
	}
	if !gate.tryStart("pg-poc", "window-2", "near-expiry-confirmed") {
		t.Fatal("a new window must be allowed immediately")
	}
	gate.release("pg-poc", "window-2", "near-expiry-confirmed")
	if !gate.tryStart("pg-poc", "window-2", "near-expiry-confirmed") {
		t.Fatal("a failed enqueue must be retryable after release")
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
