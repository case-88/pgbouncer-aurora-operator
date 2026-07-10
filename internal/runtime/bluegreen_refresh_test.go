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

func TestBlueGreenHardRefreshFirstAttemptIsImmediateAndSamePhaseIsSkipped(t *testing.T) {
	requests := make(chan RDSMetadataRefreshRequest, 2)
	reconciler := &PgBouncerAuroraReconciler{RDSMetadataRequests: requests}
	resource := metadataWorkerResource("sample", "pg-a")
	started := metav1.Now()
	resource.Status.BlueGreenWindow.StartedAt = &started

	finished := make(chan struct{})
	go func() {
		reconciler.requestBlueGreenHardRefresh(resource, "near-expiry-confirmed", logr.Discard())
		close(finished)
	}()

	var request RDSMetadataRefreshRequest
	select {
	case request = <-requests:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("the first urgent refresh must be enqueued without an added delay")
	}
	request.Result <- RDSMetadataRefreshResult{ClusterName: "pg-a", Status: "refreshed", Success: true}
	close(request.Result)
	close(request.Done)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("urgent refresh requester did not finish")
	}

	reconciler.requestBlueGreenHardRefresh(resource, "near-expiry-confirmed", logr.Discard())
	select {
	case duplicate := <-requests:
		t.Fatalf("same window phase must not enqueue another request: %#v", duplicate)
	default:
	}
}
