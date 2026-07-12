// Kubernetes reads for one pass: the two Deployments, their Pods and acks,
// the published role ConfigMaps, and Secrets. One List per kind per pass.
package observe

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
