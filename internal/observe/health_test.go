package observe

import (
	"testing"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func resourceWithThresholds(failure, recovery int32) *v1alpha1.PgBouncerAurora {
	r := &v1alpha1.PgBouncerAurora{}
	r.Spec.Monitor.FailureThreshold = failure
	r.Spec.Monitor.RecoveryThreshold = recovery
	return r
}

// A newly-failing instance keeps serving until ConsecutiveFailures reaches the
// failure threshold — the monitor owns this debounce.
func TestApplyMonitorThresholdsPreservesUntilFailureThreshold(t *testing.T) {
	res := resourceWithThresholds(3, 2)
	plan := domain.InstancePlan{Healthy: false, Reason: "connect-failed"}
	previous := v1alpha1.InstanceStatus{Healthy: true, ConsecutiveFailures: 0}

	got := ApplyMonitorThresholds(res, plan, previous, true)
	if !got.Healthy {
		t.Fatalf("expected instance preserved healthy inside failure window, got unhealthy")
	}
	if got.ConsecutiveFailures != 1 {
		t.Fatalf("expected ConsecutiveFailures=1, got %d", got.ConsecutiveFailures)
	}
}

// Once failures reach the threshold, the instance is dropped.
func TestApplyMonitorThresholdsDropsAtFailureThreshold(t *testing.T) {
	res := resourceWithThresholds(3, 2)
	plan := domain.InstancePlan{Healthy: false, Reason: "connect-failed"}
	previous := v1alpha1.InstanceStatus{Healthy: true, ConsecutiveFailures: 2}

	got := ApplyMonitorThresholds(res, plan, previous, true)
	if got.Healthy {
		t.Fatalf("expected instance dropped once ConsecutiveFailures reached threshold")
	}
	if got.ConsecutiveFailures != 3 {
		t.Fatalf("expected ConsecutiveFailures=3, got %d", got.ConsecutiveFailures)
	}
}

// A recovering instance is withheld until ConsecutiveSuccesses reaches the
// recovery threshold.
func TestApplyMonitorThresholdsWithholdsUntilRecoveryThreshold(t *testing.T) {
	res := resourceWithThresholds(3, 2)
	plan := domain.InstancePlan{RawHealthy: true, Healthy: true, Reason: "healthy"}
	previous := v1alpha1.InstanceStatus{Healthy: false, FailureKind: domain.FailureKindConnectFailed, ConsecutiveSuccesses: 0}

	got := ApplyMonitorThresholds(res, plan, previous, true)
	if got.Healthy {
		t.Fatalf("expected instance withheld while recovering below threshold")
	}
	if got.ConsecutiveSuccesses != 1 {
		t.Fatalf("expected ConsecutiveSuccesses=1, got %d", got.ConsecutiveSuccesses)
	}

	previous.ConsecutiveSuccesses = 1
	got = ApplyMonitorThresholds(res, plan, previous, true)
	if !got.Healthy {
		t.Fatalf("expected instance restored once recovery threshold reached")
	}
}

// Recovering from a pod-readiness hold (not a probe failure) must open
// immediately: the probe never failed, so the recovery debounce must not apply.
func TestApplyMonitorThresholdsOpensImmediatelyAfterPodReadinessHold(t *testing.T) {
	res := resourceWithThresholds(3, 2)
	plan := domain.InstancePlan{RawHealthy: true, Healthy: true, Reason: "healthy"}
	previous := v1alpha1.InstanceStatus{Healthy: false, FailureKind: domain.FailureKindPodNotReady, ConsecutiveSuccesses: 0}

	got := ApplyMonitorThresholds(res, plan, previous, true)
	if !got.Healthy {
		t.Fatalf("a pod-readiness hold must not trigger the probe recovery debounce: %#v", got)
	}
}

// The "AND ready" half: a probe-healthy instance whose pods are not Ready is
// held out of traffic.
func TestApplyPodReadinessGateHoldsUnreadyPods(t *testing.T) {
	plan := domain.InstancePlan{RawHealthy: true, Healthy: true, PodsReady: false, ReadyReplicas: 0, Replicas: 1, Reason: "healthy"}
	got := ApplyPodReadinessGate(plan)
	if got.Healthy {
		t.Fatalf("expected pod-not-ready instance held out of traffic")
	}
	if got.FailureKind != domain.FailureKindPodNotReady {
		t.Fatalf("expected FailureKindPodNotReady, got %q", got.FailureKind)
	}
}

func TestApplyPodReadinessGatePassesReadyPods(t *testing.T) {
	plan := domain.InstancePlan{RawHealthy: true, Healthy: true, PodsReady: true, ReadyReplicas: 1, Replicas: 1, Reason: "healthy"}
	got := ApplyPodReadinessGate(plan)
	if !got.Healthy {
		t.Fatalf("expected ready + healthy instance to stay open")
	}
}

// On a cached tick the previous verdict is carried forward unchanged.
func TestApplyCachedHealthCarriesForward(t *testing.T) {
	plan := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "r1"}, Replicas: 1}
	previous := v1alpha1.InstanceStatus{
		InstanceName: "r1", Healthy: true, Reason: "healthy",
		ConsecutiveSuccesses: 5, ReadyReplicas: 1,
	}
	got := ApplyCachedHealth(plan, previous)
	if !got.Healthy || got.ConsecutiveSuccesses != 5 || got.ReadyReplicas != 1 {
		t.Fatalf("expected cached verdict carried forward, got %+v", got)
	}
}
