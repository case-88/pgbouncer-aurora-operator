package controller

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func discoveryInterval(resource *v1alpha1.PgBouncerAurora) time.Duration {
	return boundedCheckInterval(resource.Spec.Discovery.Interval.Duration, defaultDiscoveryInterval)
}

func monitorInterval(resource *v1alpha1.PgBouncerAurora) time.Duration {
	return boundedCheckInterval(resource.Spec.Monitor.Interval.Duration, defaultMonitorInterval)
}

func boundedCheckInterval(value time.Duration, fallback time.Duration) time.Duration {
	if value <= 0 {
		value = fallback
	}
	if value < minCheckInterval {
		return minCheckInterval
	}
	return value
}

// discoveryFor returns the topology to reconcile against and whether it was
// freshly run (discoveryRan) and whether that fresh run failed (discoveryFailed).
// When discovery is not due, it serves the last trusted topology from status so
// off-tick reconciles (pod events, status writes) plan against stable truth
// rather than re-probing Aurora on every wake-up.
func (r *PgBouncerAuroraReconciler) discoveryFor(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time) (domain.DiscoveryResult, bool, bool, error) {
	if discoveryDue(resource, now) {
		discovery, err := r.Discovery.Discover(ctx, resource)
		if err != nil || discovery.Trusted {
			return discovery, true, false, err
		}
		// A single untrusted result is not yet acted on: absorb transient blips via
		// the failure-threshold path before we drop the cached trusted topology.
		return discoveryAfterFailureThreshold(resource, discovery), true, true, nil
	}
	// Not due and last run was untrusted: stay untrusted rather than fabricating
	// a trusted topology from stale state.
	if !lastDiscoveryTrusted(resource) {
		return domain.DiscoveryResult{Trusted: false, Reason: "discovery retry interval not due"}, false, false, nil
	}
	return domain.DiscoveryResult{
		Trusted:   true,
		Instances: topologyObservations(resource.Status.LastKnownTopology.Instances),
		Reason:    lastDiscoveryMessage(resource),
	}, false, false, nil
}

// discoveryAfterFailureThreshold keeps serving the last trusted topology while
// discovery failures are still transient. Only once failures reach the
// threshold (or there is no prior trusted topology to fall back to) does it let
// the untrusted result through, which freezes routing at the last known-good state.
func discoveryAfterFailureThreshold(resource *v1alpha1.PgBouncerAurora, failed domain.DiscoveryResult) domain.DiscoveryResult {
	failures := resource.Status.ConsecutiveDiscoveryFailures + 1
	threshold := discoveryFailureThreshold(resource)
	// Give up caching and surface the untrusted result once we've failed enough
	// times, or when there's simply nothing trusted to fall back to.
	if failures >= threshold || !lastDiscoveryTrusted(resource) || len(resource.Status.LastKnownTopology.Instances) == 0 {
		return failed
	}
	reason := "using cached discovery after transient failure"
	if failed.Reason != "" {
		reason = fmt.Sprintf("%s %d/%d: %s", reason, failures, threshold, failed.Reason)
	}
	return domain.DiscoveryResult{
		Trusted:   true,
		Instances: topologyObservations(resource.Status.LastKnownTopology.Instances),
		Reason:    reason,
	}
}

func discoveryFailureThreshold(resource *v1alpha1.PgBouncerAurora) int32 {
	if resource.Spec.Discovery.FailureThreshold > 0 {
		return resource.Spec.Discovery.FailureThreshold
	}
	return 3
}

func discoveryDue(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource.Generation != resource.Status.ObservedGeneration ||
		resource.Status.LastDiscoveryTime == nil ||
		now.Sub(resource.Status.LastDiscoveryTime.Time) >= effectiveDiscoveryInterval(resource, now)
}

func monitorDue(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource.Generation != resource.Status.ObservedGeneration ||
		resource.Status.LastMonitorTime == nil ||
		len(resource.Status.Instances) == 0 ||
		now.Sub(resource.Status.LastMonitorTime.Time) >= effectiveMonitorInterval(resource, now)
}

// effectiveDiscoveryInterval collapses the discovery cadence to the fast
// failover-refresh interval while a failover window is open, so the operator
// tracks the new writer with sub-second latency instead of the normal interval.
func effectiveDiscoveryInterval(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if domain.FailoverWindowActive(resource, now) {
		return failoverRefreshInterval
	}
	return discoveryInterval(resource)
}

// effectiveMonitorInterval mirrors effectiveDiscoveryInterval: during a failover
// window the monitor probes fast so a recovered backend can rejoin traffic quickly.
func effectiveMonitorInterval(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if domain.FailoverWindowActive(resource, now) {
		return failoverRefreshInterval
	}
	return monitorInterval(resource)
}

func lastDiscoveryTrusted(resource *v1alpha1.PgBouncerAurora) bool {
	for _, condition := range resource.Status.Conditions {
		if condition.Type == "DiscoveryTrusted" {
			return condition.Status == metav1.ConditionTrue
		}
	}
	return false
}

func lastDiscoveryMessage(resource *v1alpha1.PgBouncerAurora) string {
	for _, condition := range resource.Status.Conditions {
		if condition.Type == "DiscoveryTrusted" && condition.Message != "" {
			return condition.Message
		}
	}
	return "using cached discovery"
}

func topologyObservations(statuses []v1alpha1.InstanceTopologyStatus) []domain.InstanceObservation {
	out := make([]domain.InstanceObservation, 0, len(statuses))
	for _, status := range statuses {
		out = append(out, domain.InstanceObservation{
			Name:             status.InstanceName,
			Endpoint:         status.Endpoint,
			Port:             status.Port,
			Role:             status.Role,
			AvailabilityZone: status.AvailabilityZone,
			DbiResourceId:    status.DbiResourceId,
		})
	}
	return out
}

// enabledDiscoveryInstances removes instances explicitly disabled by the user.
// It does not apply health or traffic policy; those belong to planner/monitor
// specific filters layered on top of this base discovery set.
func enabledDiscoveryInstances(resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) []domain.InstanceObservation {
	out := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		if resource != nil && domain.InstanceDisabled(resource.Spec.PgBouncer, instance.Name) {
			continue
		}
		out = append(out, instance)
	}
	return out
}

func topologyChanged(instances []domain.InstanceObservation, statuses []v1alpha1.InstanceTopologyStatus) bool {
	if len(instances) != len(statuses) {
		return true
	}
	statusByName := make(map[string]v1alpha1.InstanceTopologyStatus, len(statuses))
	for _, status := range statuses {
		statusByName[status.InstanceName] = status
	}
	for _, instance := range instances {
		status, ok := statusByName[instance.Name]
		if !ok ||
			status.Endpoint != instance.Endpoint ||
			status.Port != instance.Port ||
			status.Role != instance.Role ||
			status.AvailabilityZone != instance.AvailabilityZone ||
			status.DbiResourceId != instance.DbiResourceId {
			return true
		}
	}
	return false
}

func discoveredTopologyStatus(instances []domain.InstanceObservation) map[string]v1alpha1.InstanceTopologyStatus {
	out := make(map[string]v1alpha1.InstanceTopologyStatus, len(instances))
	for _, instance := range instances {
		if instance.Name == "" {
			continue
		}
		out[instance.Name] = v1alpha1.InstanceTopologyStatus{
			InstanceName:     instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
		}
	}
	return out
}

func discoveredInstanceSet(instances []domain.InstanceObservation) map[string]bool {
	out := make(map[string]bool, len(instances))
	for _, instance := range instances {
		if instance.Name != "" {
			out[instance.Name] = true
		}
	}
	return out
}

func topologyStatus(instances []domain.InstanceObservation) []v1alpha1.InstanceTopologyStatus {
	out := make([]v1alpha1.InstanceTopologyStatus, 0, len(instances))
	for _, instance := range instances {
		out = append(out, v1alpha1.InstanceTopologyStatus{
			InstanceName:     instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
		})
	}
	return out
}
