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

func (r *PgBouncerAuroraReconciler) discoveryFor(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time) (domain.DiscoveryResult, bool, bool, error) {
	if discoveryDue(resource, now) {
		discovery, err := r.Discovery.Discover(ctx, resource)
		if err != nil || discovery.Trusted {
			return discovery, true, false, err
		}
		return discoveryAfterFailureThreshold(resource, discovery), true, true, nil
	}
	if !lastDiscoveryTrusted(resource) {
		return domain.DiscoveryResult{Trusted: false, Reason: "discovery retry interval not due"}, false, false, nil
	}
	return domain.DiscoveryResult{
		Trusted:   true,
		Instances: topologyObservations(resource.Status.LastKnownTopology.Instances),
		Reason:    lastDiscoveryMessage(resource),
	}, false, false, nil
}

func discoveryAfterFailureThreshold(resource *v1alpha1.PgBouncerAurora, failed domain.DiscoveryResult) domain.DiscoveryResult {
	failures := resource.Status.ConsecutiveDiscoveryFailures + 1
	threshold := discoveryFailureThreshold(resource)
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

func effectiveDiscoveryInterval(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if failoverWindowActive(resource, now) {
		return failoverRefreshInterval
	}
	return discoveryInterval(resource)
}

func effectiveMonitorInterval(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if failoverWindowActive(resource, now) {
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

func activeDiscoveryInstances(resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) []domain.InstanceObservation {
	out := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		if resource != nil && instanceDisabled(resource.Spec.PgBouncer, instance.Name) {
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
