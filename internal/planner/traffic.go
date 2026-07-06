// traffic.go is the shared traffic/health policy every scenario builds on:
// failure/recovery thresholds, the pod-readiness gate, and what makes an
// instance eligible for reader traffic. healthy means the monitor probe
// succeeded — pod readiness is a separate signal (PodsReady) and both are
// required before a reader serves traffic. Writers never lose traffic to a
// monitor failure.
package planner

import (
	"fmt"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func applyCachedHealth(plan domain.InstancePlan, previous v1alpha1.InstanceStatus) domain.InstancePlan {
	if previous.InstanceName == "" {
		return plan
	}
	plan.Healthy = previous.Healthy
	plan.FailureKind = previous.FailureKind
	plan.Reason = previous.Reason
	plan.ConsecutiveFailures = previous.ConsecutiveFailures
	plan.ConsecutiveSuccesses = previous.ConsecutiveSuccesses
	plan.ReadyReplicas = previous.ReadyReplicas
	plan.PodsReady = domain.InstanceAllPodsReady(plan)
	return plan
}

func previousInstanceStatus(items []v1alpha1.InstanceStatus) map[string]v1alpha1.InstanceStatus {
	out := make(map[string]v1alpha1.InstanceStatus, len(items))
	for _, item := range items {
		if item.InstanceName != "" {
			out[item.InstanceName] = item
		}
	}
	return out
}

func applyMonitorThresholds(resource *v1alpha1.PgBouncerAurora, plan domain.InstancePlan, previous v1alpha1.InstanceStatus, hadPrevious bool) domain.InstancePlan {
	failureThreshold := defaultInt32(resource.Spec.Monitor.FailureThreshold, 3)
	recoveryThreshold := defaultInt32(resource.Spec.Monitor.RecoveryThreshold, 2)
	rawHealthy := plan.Healthy
	rawReason := plan.Reason

	if rawHealthy {
		plan.ConsecutiveSuccesses = previous.ConsecutiveSuccesses + 1
		plan.ConsecutiveFailures = 0
		if hadPrevious && !previous.Healthy && plan.ConsecutiveSuccesses < recoveryThreshold {
			plan.Healthy = false
			plan.FailureKind = previous.FailureKind
			plan.Reason = fmt.Sprintf("recovering %d/%d: %s", plan.ConsecutiveSuccesses, recoveryThreshold, rawReason)
		}
		return plan
	}

	plan.ConsecutiveFailures = previous.ConsecutiveFailures + 1
	plan.ConsecutiveSuccesses = 0
	if previous.Healthy && plan.ConsecutiveFailures < failureThreshold {
		plan.Healthy = true
		plan.Reason = fmt.Sprintf("preserved until failureThreshold %d/%d: %s", plan.ConsecutiveFailures, failureThreshold, rawReason)
	}
	return plan
}

func applyPodReadinessGate(plan domain.InstancePlan) domain.InstancePlan {
	if !plan.RawHealthy || plan.PodsReady {
		return plan
	}
	plan.Healthy = false
	plan.FailureKind = domain.FailureKindPodNotReady
	plan.Reason = fmt.Sprintf("waiting for pod readiness %d/%d: %s", plan.ReadyReplicas, plan.Replicas, plan.Reason)
	return plan
}

func instanceTrafficRecovered(instance domain.InstancePlan) bool {
	return !instance.Disabled && instance.PodsReady && (instance.Healthy || (instance.ProbeObserved && instance.RawHealthy))
}

func readerTrafficEligible(instance domain.InstancePlan, forceNone map[string]bool, forceTrue map[string]bool) bool {
	if forceNone[instance.Name] {
		return false
	}
	if forceTrue != nil && forceTrue[instance.Name] {
		return true
	}
	return instanceTrafficRecovered(instance)
}
