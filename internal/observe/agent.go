package observe

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// AgentImagePullFailure reports an agent container image-pull failure observed
// in a Deployment's Pods. It is observation only; control decides whether the
// failure blocks the next rollout target.
func AgentImagePullFailure(ctx context.Context, cl client.Client, deployment *appsv1.Deployment) (string, error) {
	if cl == nil || deployment == nil || deployment.Spec.Selector == nil {
		return "", nil
	}
	selector, err := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
	if err != nil {
		return "", fmt.Errorf("parse deployment pod selector: %w", err)
	}
	pods := &corev1.PodList{}
	if err := cl.List(ctx, pods,
		client.InNamespace(deployment.Namespace),
		client.MatchingLabelsSelector{Selector: selector},
	); err != nil {
		return "", err
	}
	for _, pod := range pods.Items {
		if reason := agentImagePullFailureReason(pod.Status.InitContainerStatuses); reason != "" {
			return fmt.Sprintf("%s: %s", pod.Name, reason), nil
		}
		if reason := agentImagePullFailureReason(pod.Status.ContainerStatuses); reason != "" {
			return fmt.Sprintf("%s: %s", pod.Name, reason), nil
		}
	}
	return "", nil
}

func agentImagePullFailureReason(statuses []corev1.ContainerStatus) string {
	for _, status := range statuses {
		if status.Name != "agent" && status.Name != "agent-init" {
			continue
		}
		waiting := status.State.Waiting
		if waiting == nil || (waiting.Reason != "ErrImagePull" && waiting.Reason != "ImagePullBackOff") {
			continue
		}
		if waiting.Message != "" {
			return fmt.Sprintf("%s: %s: %s", status.Name, waiting.Reason, waiting.Message)
		}
		return fmt.Sprintf("%s: %s", status.Name, waiting.Reason)
	}
	return ""
}
