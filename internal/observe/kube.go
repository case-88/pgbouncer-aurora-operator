// Kubernetes reads for one pass: the two Deployments, their Pods and acks,
// the published role ConfigMaps, and Secrets. One List per kind per pass.
package observe

import (
	"context"
	"fmt"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// The fixed label keys, mirrored from apply (observe must not import
// apply; the values are part of the resource contract).
const (
	labelCluster = "pgbouncer-aurora.io/cluster"
	labelRole    = "pgbouncer-aurora.io/role"
)

// KubeManagerSelf reads the actual leader manager Pod, then verifies that its
// owning ReplicaSet is the newest revision of its owning Deployment. It is an
// operator-process observation, not a managed-CR workload read.
type KubeManagerSelf struct {
	Client    client.Client
	Namespace string
	PodName   string
}

// ObserveSelf returns an abstaining fact on every read/ownership failure. The
// caller can still observe CR state, but control must not start or advance an
// agent image campaign from an unverified manager revision.
func (s KubeManagerSelf) ObserveSelf(ctx context.Context) ManagerSelfObservation {
	out := ManagerSelfObservation{Observed: true}
	if s.Client == nil {
		out.Err = "manager self client is not configured"
		return out
	}
	if s.Namespace == "" || s.PodName == "" {
		out.Err = "manager POD_NAMESPACE or POD_NAME is not configured"
		return out
	}

	pod := &corev1.Pod{}
	if err := s.Client.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: s.PodName}, pod); err != nil {
		out.Err = fmt.Sprintf("read manager pod: %v", err)
		return out
	}
	if pod.DeletionTimestamp != nil {
		out.Err = "manager pod is deleting"
		return out
	}
	out.Ready = podReady(pod)
	out.Image = containerImage(pod.Spec.Containers, "manager")
	if out.Image == "" {
		out.Err = "manager container image is missing"
		return out
	}

	replicaSetName := controllerOwnerName(pod.OwnerReferences, "ReplicaSet")
	if replicaSetName == "" {
		out.Err = "manager pod is not controlled by a ReplicaSet"
		return out
	}
	replicaSet := &appsv1.ReplicaSet{}
	if err := s.Client.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: replicaSetName}, replicaSet); err != nil {
		out.Err = fmt.Sprintf("read manager ReplicaSet: %v", err)
		return out
	}
	deploymentName := controllerOwnerName(replicaSet.OwnerReferences, "Deployment")
	if deploymentName == "" {
		out.Err = "manager ReplicaSet is not controlled by a Deployment"
		return out
	}
	currentRevision, ok := replicaSetRevision(replicaSet)
	if !ok {
		out.Err = "manager ReplicaSet revision is missing or invalid"
		return out
	}

	all := &appsv1.ReplicaSetList{}
	if err := s.Client.List(ctx, all, client.InNamespace(s.Namespace)); err != nil {
		out.Err = fmt.Sprintf("list manager Deployment ReplicaSets: %v", err)
		return out
	}
	latestRevision := int64(-1)
	for i := range all.Items {
		candidate := &all.Items[i]
		if controllerOwnerName(candidate.OwnerReferences, "Deployment") != deploymentName {
			continue
		}
		if revision, ok := replicaSetRevision(candidate); ok && revision > latestRevision {
			latestRevision = revision
		}
	}
	if latestRevision < 0 {
		out.Err = "manager Deployment has no revisioned ReplicaSet"
		return out
	}
	out.LatestRevision = currentRevision == latestRevision
	return out
}

func controllerOwnerName(references []metav1.OwnerReference, kind string) string {
	for _, reference := range references {
		if reference.Kind == kind && reference.Controller != nil && *reference.Controller {
			return reference.Name
		}
	}
	return ""
}

func replicaSetRevision(replicaSet *appsv1.ReplicaSet) (int64, bool) {
	if replicaSet == nil {
		return 0, false
	}
	raw := replicaSet.Annotations["deployment.kubernetes.io/revision"]
	revision, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || revision < 1 {
		return 0, false
	}
	return revision, true
}

func (o Observer) readWorkloads(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (WorkloadObservation, error) {
	var out WorkloadObservation
	pods := &corev1.PodList{}
	if err := o.Client.List(ctx, pods,
		client.InNamespace(cr.Namespace),
		client.MatchingLabels{labelCluster: cr.Name},
	); err != nil {
		return out, fmt.Errorf("list pods: %w", err)
	}
	byRole := map[string][]PodFact{}
	for _, pod := range pods.Items {
		fact := PodFact{
			Name:      pod.Name,
			UID:       string(pod.UID),
			Ready:     podReady(&pod),
			Deleting:  pod.DeletionTimestamp != nil,
			CreatedAt: pod.CreationTimestamp.Time,
		}
		if raw, ok := pod.Annotations[contract.AckKey]; ok {
			if ack, err := contract.ParseAck([]byte(raw)); err == nil {
				fact.HasAck = true
				fact.Ack = ack
			}
		}
		role := pod.Labels[labelRole]
		byRole[role] = append(byRole[role], fact)
	}

	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		workload := RoleWorkload{Pods: byRole[role]}
		deployment := &appsv1.Deployment{}
		err := o.Client.Get(ctx, types.NamespacedName{
			Namespace: cr.Namespace,
			Name:      fmt.Sprintf("%s-%s", cr.Name, role),
		}, deployment)
		switch {
		case err == nil:
			workload.DeploymentExists = true
			if deployment.Spec.Replicas != nil {
				workload.DesiredReplicas = *deployment.Spec.Replicas
			}
			workload.ReadyReplicas = deployment.Status.ReadyReplicas
			workload.UpdatedReplicas = deployment.Status.UpdatedReplicas
			workload.AvailableReplicas = deployment.Status.AvailableReplicas
			workload.DeploymentGeneration = deployment.Generation
			workload.ObservedGeneration = deployment.Status.ObservedGeneration
			workload.AgentInitImage = containerImage(deployment.Spec.Template.Spec.InitContainers, "agent-init")
			workload.AgentSidecarImage = containerImage(deployment.Spec.Template.Spec.Containers, "agent")
		case !apierrors.IsNotFound(err):
			return out, fmt.Errorf("read %s deployment: %w", role, err)
		}
		if role == contract.RoleWriter {
			out.Writer = workload
		} else {
			out.Reader = workload
		}
	}
	return out, nil
}

func containerImage(containers []corev1.Container, name string) string {
	for _, container := range containers {
		if container.Name == name {
			return container.Image
		}
	}
	return ""
}

func (o Observer) readPublished(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (PublishedObservation, error) {
	var out PublishedObservation
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		cm := &corev1.ConfigMap{}
		err := o.Client.Get(ctx, types.NamespacedName{
			Namespace: cr.Namespace,
			Name:      fmt.Sprintf("%s-%s", cr.Name, role),
		}, cm)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return out, fmt.Errorf("read %s desired configmap: %w", role, err)
		}
		desired, perr := contract.ParseDesired([]byte(cm.Data[contract.DesiredKey]))
		if perr != nil {
			// An unparsable payload is observed as not published; apply
			// replaces it on the next publish.
			continue
		}
		published := RolePublished{Exists: true, Desired: desired}
		if stamp := cm.Annotations[contract.GenerationPublishedAtAnnotation]; stamp != "" {
			if publishedAt, terr := time.Parse(time.RFC3339Nano, stamp); terr == nil {
				published.PublishedAt = publishedAt
			}
		}
		if role == contract.RoleWriter {
			out.Writer = published
		} else {
			out.Reader = published
		}
	}
	return out, nil
}

func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}
