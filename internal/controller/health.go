package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func countHealthy(health map[string]domain.HealthStatus) int {
	count := 0
	for _, status := range health {
		if status.Healthy {
			count++
		}
	}
	return count
}

func countUnhealthy(health map[string]domain.HealthStatus) int {
	count := 0
	for _, status := range health {
		if !status.Healthy {
			count++
		}
	}
	return count
}

func countPlanHealthy(instances []domain.InstancePlan) int {
	count := 0
	for _, instance := range instances {
		if instance.Healthy {
			count++
		}
	}
	return count
}

func countPlanUnhealthy(instances []domain.InstancePlan) int {
	count := 0
	for _, instance := range instances {
		if !instance.Healthy {
			count++
		}
	}
	return count
}

// healthFor decides whether to probe backends this tick and returns the health
// map, whether it ran, whether the value is cached, and any probe error. It only
// probes when there is something new to learn (monitor interval elapsed, topology
// changed, first observation, or pod readiness shifted); otherwise it reuses
// cached health to avoid hammering every backend on unrelated wake-ups. Health
// is never trusted while discovery is untrusted.
func (r *PgBouncerAuroraReconciler) healthFor(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	discoveryRan bool,
	now metav1.Time,
) (map[string]domain.HealthStatus, bool, bool, string, error) {
	// No trusted topology means no meaningful backend set to probe; return empty
	// so the planner keeps the last known routing instead of reacting to health.
	if !discovery.Trusted {
		return map[string]domain.HealthStatus{}, false, false, "", nil
	}
	if r.Monitor == nil {
		return healthFromStatus(resource.Status.Instances), false, true, "", nil
	}
	shouldRunMonitor := monitorDue(resource, now) ||
		topologyChanged(discovery.Instances, resource.Status.LastKnownTopology.Instances) ||
		(discoveryRan && len(resource.Status.Instances) == 0)
	// Even if not otherwise due, a change in pod readiness can flip traffic
	// eligibility, so re-probe to keep membership decisions in sync with pods.
	if !shouldRunMonitor {
		readinessChanged, err := r.podReadinessChanged(ctx, resource)
		if err != nil {
			return nil, false, false, "", err
		}
		shouldRunMonitor = readinessChanged
	}
	if shouldRunMonitor {
		health, err := r.Monitor.Check(ctx, resource, monitorDiscoveryInstances(resource, discovery, now))
		if err != nil {
			// A probe error must not detach traffic: fall back to cached health and
			// surface the error string so status/logs record it and self-heal next tick.
			return healthFromStatus(resource.Status.Instances), false, true, err.Error(), nil
		}
		return health, true, false, "", nil
	}
	return healthFromStatus(resource.Status.Instances), false, true, "", nil
}

func monitorDiscoveryInstances(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, now metav1.Time) []domain.InstanceObservation {
	instances := enabledDiscoveryInstances(resource, discovery.Instances)
	if resource == nil || !discovery.Trusted || len(instances) == 0 {
		return instances
	}
	prePlan := planner.Plan(planner.Input{
		Resource:         resource,
		DiscoveryTrusted: discovery.Trusted,
		Discovered:       instances,
		CachedHealth:     true,
		MissingInstances: domain.CloneMissingInstances(resource.Status.MissingInstances),
		RDSMetadataFresh: discovery.RDSMetadataFresh,
		RDSMetadata:      discovery.RDSMetadata,
		Now:              now,
	})
	suppressed := domain.StringSet(prePlan.TrafficForceNone)
	if len(suppressed) == 0 {
		return instances
	}
	out := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		if suppressed[instance.Name] {
			continue
		}
		out = append(out, instance)
	}
	return out
}

func (r *PgBouncerAuroraReconciler) podReadinessChanged(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (bool, error) {
	readyCounts, err := r.readyPodCounts(ctx, resource)
	if err != nil {
		return false, err
	}
	for _, status := range resource.Status.Instances {
		if status.InstanceName == "" {
			continue
		}
		if readyCounts[status.InstanceName] != status.ReadyReplicas {
			return true, nil
		}
		delete(readyCounts, status.InstanceName)
	}
	return len(readyCounts) > 0, nil
}

func (r *PgBouncerAuroraReconciler) readyPodCounts(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (map[string]int32, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return nil, err
	}
	readyCounts := map[string]int32{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podReady(pod) {
			continue
		}
		instanceName := pod.Labels[render.LabelInstance]
		if instanceName != "" {
			readyCounts[instanceName]++
		}
	}
	return readyCounts, nil
}

func podReady(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func healthFromStatus(statuses []v1alpha1.InstanceStatus) map[string]domain.HealthStatus {
	out := make(map[string]domain.HealthStatus, len(statuses))
	for _, status := range statuses {
		if status.InstanceName == "" {
			continue
		}
		out[status.InstanceName] = domain.HealthStatus{Healthy: status.Healthy, FailureKind: status.FailureKind, Reason: status.Reason}
	}
	return out
}
