// Shared direct-monitor health laws. Writer, reader, failover, and blue/green
// scenarios consume the same durable phase and freshness decisions.
package control

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

const (
	defaultUnhealthyThreshold = 3
	defaultHealthyThreshold   = 2
	// These time floors prevent a 100ms fast window from confirming a brief
	// probe change after only a few counter increments.
	defaultUnhealthyAfter = 10 * time.Second
	defaultHealthyAfter   = 10 * time.Second
)

// HealthVerdict is the direct-monitor state machine shared by the writer and
// reader scenarios in one Decide pass. It is pure: raw HostCheck facts enter,
// durable counters/timestamps leave for status checkpointing.
type HealthVerdict struct {
	Status map[string]v1alpha1.InstanceHealthStatus
}

// DecideHealth advances only hosts that this pass directly checked. An absent
// raw check is not a failed check: watch-only passes keep the durable fact and
// freshness expires naturally. Counters cap at their threshold, which prevents
// a long outage or 100ms fast window from creating status-write churn.
func DecideHealth(s observe.Snapshot) HealthVerdict {
	prior := map[string]v1alpha1.InstanceHealthStatus{}
	if s.Resource != nil {
		for name, status := range s.Resource.Status.Topology.Health {
			prior[name] = status
		}
	}
	verdict := HealthVerdict{Status: prior}
	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	demotionFloor := unhealthyAfter(s)
	recoveryFloor := healthyAfter(s)
	for _, sample := range s.DirectEdges {
		if sample.Key.Lane != observe.DirectLaneSource || sample.Key.Coordinate != "instance" {
			continue
		}
		observedAt := sample.ObservedAt
		if observedAt.IsZero() {
			observedAt = s.Now
		}
		name := sample.Key.Member
		check := sample.ProjectedCheck()
		previous := verdict.Status[name]
		next := advanceHealth(previous, check.Reachable, unhealthyThreshold, healthyThreshold, demotionFloor, recoveryFloor, observedAt)
		if healthStateChanged(previous, next) || shouldRefreshHealthTimestamp(previous.LastObservedAt, observedAt, s.MonitorInterval) {
			observedAt := metav1.NewTime(observedAt)
			next.LastObservedAt = &observedAt
		}
		verdict.Status[name] = next
	}
	return verdict
}

func healthPolicy(s observe.Snapshot) (int32, int32) {
	unhealthyThreshold, healthyThreshold := int32(defaultUnhealthyThreshold), int32(defaultHealthyThreshold)
	if s.Resource == nil {
		return unhealthyThreshold, healthyThreshold
	}
	if configured := s.Resource.Spec.TopologyPolicy.UnhealthyThreshold; configured > 0 {
		unhealthyThreshold = configured
	}
	if configured := s.Resource.Spec.TopologyPolicy.HealthyThreshold; configured > 0 {
		healthyThreshold = configured
	}
	return unhealthyThreshold, healthyThreshold
}

// advanceHealth moves one instance's durable monitor state. BOTH phase
// transitions need their COUNT and a DURATION floor together: on the normal
// cadence the count is already the slower gate (unchanged behavior), but
// inside a 100ms fast window the count alone would confirm in ~300ms.
// Demotion needs the floor because Aurora shows brief probe dips during
// switches; recovery needs it because a DELETING instance can briefly keep
// answering probes while terminating — a count-only recovery would re-admit
// that flicker.
func advanceHealth(previous v1alpha1.InstanceHealthStatus, reachable bool, unhealthyThreshold, healthyThreshold int32, demotionFloor, recoveryFloor time.Duration, now time.Time) v1alpha1.InstanceHealthStatus {
	next := previous
	if next.Phase == "" {
		next.Phase = v1alpha1.HealthUnknown
	}
	if reachable {
		next.FailureStreak = 0
		next.FailingSince = nil
		if next.RecoveringSince == nil {
			recoveringSince := metav1.NewTime(now)
			next.RecoveringSince = &recoveringSince
		}
		next.RecoveryStreak = cappedIncrement(next.RecoveryStreak, healthyThreshold)
		if next.RecoveryStreak >= healthyThreshold && now.Sub(next.RecoveringSince.Time) >= recoveryFloor {
			next.Phase = v1alpha1.HealthHealthy
		}
		return next
	}
	next.RecoveryStreak = 0
	next.RecoveringSince = nil
	if next.FailingSince == nil {
		failingSince := metav1.NewTime(now)
		next.FailingSince = &failingSince
	}
	next.FailureStreak = cappedIncrement(next.FailureStreak, unhealthyThreshold)
	if next.FailureStreak >= unhealthyThreshold && now.Sub(next.FailingSince.Time) >= demotionFloor {
		next.Phase = v1alpha1.HealthUnhealthy
	}
	return next
}

// unhealthyAfter is the demotion time floor (spec.topologyPolicy
// .unhealthyAfterSeconds; zero means the 10s default).
func unhealthyAfter(s observe.Snapshot) time.Duration {
	if s.Resource != nil && s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds > 0 {
		return time.Duration(s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds) * time.Second
	}
	return defaultUnhealthyAfter
}

// healthyAfter is the recovery time floor (spec.topologyPolicy
// .healthyAfterSeconds; zero means the 10s default).
func healthyAfter(s observe.Snapshot) time.Duration {
	if s.Resource != nil && s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds > 0 {
		return time.Duration(s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds) * time.Second
	}
	return defaultHealthyAfter
}

func cappedIncrement(value, limit int32) int32 {
	if value >= limit {
		return limit
	}
	return value + 1
}

func healthStateChanged(previous, next v1alpha1.InstanceHealthStatus) bool {
	return previous.Phase != next.Phase ||
		previous.FailureStreak != next.FailureStreak ||
		previous.RecoveryStreak != next.RecoveryStreak
}

// shouldRefreshHealthTimestamp is quantized to a shared boundary: every
// record the pass observed refreshes together in the first pass after each
// boundary. Per-record clocks would smear one status write per record
// across the whole interval; one boundary coalesces them into one write.
func shouldRefreshHealthTimestamp(previous *metav1.Time, now time.Time, interval time.Duration) bool {
	if previous == nil {
		return true
	}
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return !now.Before(previous.Time) && now.Truncate(interval).After(previous.Time.Truncate(interval))
}

func (v HealthVerdict) Healthy(s observe.Snapshot, name string) bool {
	return healthPhaseFresh(s, v.Status[name], v1alpha1.HealthHealthy)
}

func (v HealthVerdict) Unhealthy(s observe.Snapshot, name string) bool {
	return healthPhaseFresh(s, v.Status[name], v1alpha1.HealthUnhealthy)
}

// healthPhaseFresh is the one phase-plus-freshness predicate every durable
// health consumer shares: the recorded phase matches AND the record is
// recent enough to act on.
func healthPhaseFresh(s observe.Snapshot, status v1alpha1.InstanceHealthStatus, phase v1alpha1.HealthPhase) bool {
	return status.Phase == phase && healthFresh(s, status.LastObservedAt)
}

func healthFresh(s observe.Snapshot, observedAt *metav1.Time) bool {
	if observedAt == nil || observedAt.Time.IsZero() {
		return false
	}
	interval := s.MonitorInterval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return !s.Now.Before(observedAt.Time) && s.Now.Sub(observedAt.Time) <= interval
}
