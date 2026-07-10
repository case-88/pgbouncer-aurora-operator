// health.go makes the monitor the single owner of the "traffic open" verdict:
// whether an instance is healthy AND ready and may therefore serve traffic.
//
// traffic open = healthy (the monitor probe succeeded) AND ready (every desired
// PgBouncer pod passed its Kubernetes readinessProbe), after the
// failure/recovery threshold debounce that absorbs transient blips. The probe
// itself (probe.go) produces the raw signal; these functions turn that raw
// signal into the acted-on verdict. topology CONSUMES this verdict — it does not
// recompute health, readiness, or thresholds. Writers never lose traffic to a
// monitor failure while inside the failure-threshold window.
//
// The verdict is pure: it reads the prior consecutive-success/failure counters
// from the snapshot and emits the new counters as data. Persisting those
// counters to CR status stays in the status projection (runtime/apply); nothing
// here writes Kubernetes.
package observe

import (
	"fmt"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

// ApplyCachedHealth carries a previous verdict forward on a tick where the
// monitor did not probe: health, failure kind, reason, and the debounce
// counters all come from the last recorded status, and pod readiness is
// re-derived from the carried ready-replica count.
func ApplyCachedHealth(plan domain.InstancePlan, previous v1alpha1.InstanceStatus) domain.InstancePlan {
	if previous.InstanceName == "" {
		return plan
	}
	plan.Healthy = previous.Healthy
	plan.ReadOnly = previous.ReadOnly
	plan.ReadOnlyKnown = previous.ReadOnlyKnown
	plan.FailureKind = previous.FailureKind
	plan.Reason = previous.Reason
	plan.ConsecutiveFailures = previous.ConsecutiveFailures
	plan.ConsecutiveSuccesses = previous.ConsecutiveSuccesses
	plan.ReadyReplicas = previous.ReadyReplicas
	plan.PodsReady = domain.InstanceAllPodsReady(plan)
	return plan
}

// ApplyMonitorThresholds debounces the raw probe result: a newly-failing
// instance keeps serving until ConsecutiveFailures reaches failureThreshold, and
// a recovering instance is withheld until ConsecutiveSuccesses reaches
// recoveryThreshold. It advances the consecutive counters and returns the
// debounced verdict.
func ApplyMonitorThresholds(resource *v1alpha1.PgBouncerAurora, plan domain.InstancePlan, previous v1alpha1.InstanceStatus, hadPrevious bool) domain.InstancePlan {
	failureThreshold := defaultInt32(resource.Spec.Monitor.FailureThreshold, 3)
	recoveryThreshold := defaultInt32(resource.Spec.Monitor.RecoveryThreshold, 2)
	// Debounce the raw PROBE verdict, not the pod-readiness-gated one (the gate
	// is applied after this). RawHealthy is the probe result the counters track.
	rawHealthy := plan.RawHealthy
	rawReason := plan.Reason

	if rawHealthy {
		// Read-only is an instantaneous role-side signal, not a traffic health
		// verdict. Preserve the probe value even while health is debounced.
		plan.ConsecutiveSuccesses = previous.ConsecutiveSuccesses + 1
		plan.ConsecutiveFailures = 0
		// Apply the recovery debounce only when the previous not-healthy was an
		// actual probe failure. If it was a pod-readiness hold
		// (FailureKind=PodNotReady) the probe never failed, so a recovered pod
		// must open immediately instead of re-serving the recoveryThreshold wait.
		probeWasFailing := hadPrevious && !previous.Healthy && previous.FailureKind != domain.FailureKindPodNotReady
		if probeWasFailing && plan.ConsecutiveSuccesses < recoveryThreshold {
			plan.Healthy = false
			plan.FailureKind = previous.FailureKind
			plan.Reason = fmt.Sprintf("recovering %d/%d: %s", plan.ConsecutiveSuccesses, recoveryThreshold, rawReason)
		}
		return plan
	}

	plan.ConsecutiveFailures = previous.ConsecutiveFailures + 1
	plan.ConsecutiveSuccesses = 0
	if hadPrevious {
		// A failed probe does not answer transaction_read_only. Carry the last
		// known value instead of turning "unknown" into a false edge on the next
		// healthy pass.
		plan.ReadOnly = previous.ReadOnly
		plan.ReadOnlyKnown = previous.ReadOnlyKnown
	}
	if previous.Healthy && plan.ConsecutiveFailures < failureThreshold {
		plan.Healthy = true
		plan.Reason = fmt.Sprintf("preserved until failureThreshold %d/%d: %s", plan.ConsecutiveFailures, failureThreshold, rawReason)
	}
	return plan
}

// ApplyPodReadinessGate is the "AND ready" half of the verdict: a probe-healthy
// instance whose pods are not all Ready is held out of traffic. This is why
// traffic open requires both signals — a green probe against a not-yet-Ready pod
// must not open traffic.
func ApplyPodReadinessGate(plan domain.InstancePlan) domain.InstancePlan {
	if !plan.RawHealthy || plan.PodsReady {
		return plan
	}
	plan.Healthy = false
	plan.FailureKind = domain.FailureKindPodNotReady
	plan.Reason = fmt.Sprintf("waiting for pod readiness %d/%d: %s", plan.ReadyReplicas, plan.Replicas, plan.Reason)
	return plan
}

func defaultInt32(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}

func CountHealthy(health map[string]domain.HealthStatus) int {
	count := 0
	for _, status := range health {
		if status.Healthy {
			count++
		}
	}
	return count
}

func CountUnhealthy(health map[string]domain.HealthStatus) int {
	count := 0
	for _, status := range health {
		if !status.Healthy {
			count++
		}
	}
	return count
}

func CountPlanHealthy(instances []domain.InstancePlan) int {
	count := 0
	for _, instance := range instances {
		if instance.Healthy {
			count++
		}
	}
	return count
}

func CountPlanUnhealthy(instances []domain.InstancePlan) int {
	count := 0
	for _, instance := range instances {
		if !instance.Healthy {
			count++
		}
	}
	return count
}

func HealthFromStatus(statuses []v1alpha1.InstanceStatus) map[string]domain.HealthStatus {
	out := make(map[string]domain.HealthStatus, len(statuses))
	for _, status := range statuses {
		if status.InstanceName == "" {
			continue
		}
		out[status.InstanceName] = domain.HealthStatus{
			Healthy:       status.Healthy,
			FailureKind:   status.FailureKind,
			Reason:        status.Reason,
			ReadOnly:      status.ReadOnly,
			ReadOnlyKnown: status.ReadOnlyKnown,
		}
	}
	return out
}

// BlueInstanceProbedUnhealthy is true only when the instance was actually
// probed and reported unhealthy. A missing entry returns false: absence of a
// fresh probe is not evidence of failure, so it can never affirm a switch.
func BlueInstanceProbedUnhealthy(health map[string]domain.HealthStatus, name string) bool {
	status, ok := health[name]
	return ok && !status.Healthy
}

// BlueReadersAllProbedFailing is true when there is at least one blue reader
// and every one of them was probed and reported unhealthy. If any reader lacks
// a fresh probe result, it returns false — a coordinated outage cannot be
// affirmed on partial data.
func BlueReadersAllProbedFailing(instances []domain.InstanceObservation, health map[string]domain.HealthStatus) bool {
	readers := 0
	for _, instance := range instances {
		if instance.Role != domain.RoleReader {
			continue
		}
		readers++
		if !BlueInstanceProbedUnhealthy(health, instance.Name) {
			return false
		}
	}
	return readers > 0
}
