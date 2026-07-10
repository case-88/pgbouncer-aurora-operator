package observe

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestAgentImagePullFailureReportsAgentContainer(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: "default"}, Spec: appsv1.DeploymentSpec{
		Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "reader"}},
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "reader-pod", Namespace: "default", Labels: map[string]string{"app": "reader"}}, Status: corev1.PodStatus{
		InitContainerStatuses: []corev1.ContainerStatus{{Name: "agent-init", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}},
	}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment, pod).Build()

	got, err := AgentImagePullFailure(context.Background(), cl, deployment)
	if err != nil {
		t.Fatal(err)
	}
	if got != "reader-pod: agent-init: ImagePullBackOff" {
		t.Fatalf("failure reason = %q", got)
	}
}

func TestAgentImagePullFailureIgnoresPgBouncerContainer(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: "default"}, Spec: appsv1.DeploymentSpec{
		Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "reader"}},
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "reader-pod", Namespace: "default", Labels: map[string]string{"app": "reader"}}, Status: corev1.PodStatus{
		ContainerStatuses: []corev1.ContainerStatus{{Name: "pgbouncer", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}},
	}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment, pod).Build()

	got, err := AgentImagePullFailure(context.Background(), cl, deployment)
	if err != nil {
		t.Fatal(err)
	}
	if got != "" {
		t.Fatalf("failure reason = %q, want empty", got)
	}
}
