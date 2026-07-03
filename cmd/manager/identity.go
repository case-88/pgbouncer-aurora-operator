package main

import (
	"context"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type deploymentIdentity struct {
	Namespace        string
	DeploymentName   string
	OperatorID       string
	LeaderElectionID string
}

func detectDeploymentIdentity(ctx context.Context, reader client.Reader, namespace string, podName string) (deploymentIdentity, error) {
	namespace = strings.TrimSpace(namespace)
	podName = strings.TrimSpace(podName)
	if reader == nil || namespace == "" || podName == "" {
		return deploymentIdentity{}, nil
	}
	pod := &corev1.Pod{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: podName}, pod); err != nil {
		return deploymentIdentity{}, err
	}
	if owner, ok := ownerReference(pod.OwnerReferences, "Deployment"); ok {
		return newDeploymentIdentity(namespace, owner.Name), nil
	}
	replicaSetOwner, ok := ownerReference(pod.OwnerReferences, "ReplicaSet")
	if !ok {
		return deploymentIdentity{}, fmt.Errorf("pod %s/%s is not owned by a Deployment or ReplicaSet", namespace, podName)
	}
	replicaSet := &appsv1.ReplicaSet{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: replicaSetOwner.Name}, replicaSet); err != nil {
		return deploymentIdentity{}, err
	}
	deploymentOwner, ok := ownerReference(replicaSet.OwnerReferences, "Deployment")
	if !ok {
		return deploymentIdentity{}, fmt.Errorf("replicaset %s/%s is not owned by a Deployment", namespace, replicaSet.Name)
	}
	return newDeploymentIdentity(namespace, deploymentOwner.Name), nil
}

func newDeploymentIdentity(namespace string, deploymentName string) deploymentIdentity {
	operatorID := namespace + "/" + deploymentName
	return deploymentIdentity{
		Namespace:        namespace,
		DeploymentName:   deploymentName,
		OperatorID:       operatorID,
		LeaderElectionID: namespace + "-" + deploymentName + ".pgbouncer-aurora.io",
	}
}

func ownerReference(references []metav1.OwnerReference, kind string) (metav1.OwnerReference, bool) {
	for _, reference := range references {
		if reference.Kind != kind {
			continue
		}
		if reference.Controller != nil && *reference.Controller {
			return reference, true
		}
	}
	for _, reference := range references {
		if reference.Kind == kind {
			return reference, true
		}
	}
	return metav1.OwnerReference{}, false
}
