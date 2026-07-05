package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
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

func (r *PgBouncerAuroraReconciler) healthFor(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	discoveryRan bool,
	now metav1.Time,
) (map[string]domain.HealthStatus, bool, bool, string, error) {
	if !discovery.Trusted {
		return map[string]domain.HealthStatus{}, false, false, "", nil
	}
	if r.Monitor == nil {
		return healthFromStatus(resource.Status.Instances), false, true, "", nil
	}
	shouldRunMonitor := monitorDue(resource, now) ||
		topologyChanged(discovery.Instances, resource.Status.LastKnownTopology.Instances) ||
		(discoveryRan && len(resource.Status.Instances) == 0)
	if !shouldRunMonitor {
		readinessChanged, err := r.podReadinessChanged(ctx, resource)
		if err != nil {
			return nil, false, false, "", err
		}
		shouldRunMonitor = readinessChanged
	}
	if shouldRunMonitor {
		health, err := r.Monitor.Check(ctx, resource, activeDiscoveryInstances(resource, discovery.Instances))
		if err != nil {
			return healthFromStatus(resource.Status.Instances), false, true, err.Error(), nil
		}
		return health, true, false, "", nil
	}
	return healthFromStatus(resource.Status.Instances), false, true, "", nil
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
