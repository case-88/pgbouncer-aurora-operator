package apply

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// SetOwner stamps the controller owner reference so the object is garbage
// collected with its PgBouncerAurora. A nil scheme is a no-op (test wiring).
func SetOwner(owner *v1alpha1.PgBouncerAurora, object client.Object, scheme *runtime.Scheme) error {
	if scheme == nil {
		return nil
	}
	return controllerutil.SetControllerReference(owner, object, scheme)
}

// Object creates the object if absent, otherwise merges the desired spec onto
// the live object and updates only when something actually changed. It runs
// under RetryOnConflict and maps an AlreadyExists race on create into a conflict
// so the retry re-reads and switches to the update path.
func Object(ctx context.Context, cl client.Client, desired client.Object) error {
	key := types.NamespacedName{Name: desired.GetName(), Namespace: desired.GetNamespace()}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := emptyObjectFor(desired)
		if err != nil {
			return err
		}
		if err := cl.Get(ctx, key, existing); err != nil {
			if apierrors.IsNotFound(err) {
				if err := cl.Create(ctx, desired); err != nil {
					if apierrors.IsAlreadyExists(err) {
						return apierrors.NewConflict(schema.GroupResource{Resource: "objects"}, desired.GetName(), err)
					}
					return err
				}
				return nil
			}
			return err
		}
		before := existing.DeepCopyObject().(client.Object)
		CopyDesired(existing, desired)
		if reflect.DeepEqual(before, existing) {
			return nil
		}
		return cl.Update(ctx, existing)
	})
}

func emptyObjectFor(object client.Object) (client.Object, error) {
	switch object.(type) {
	case *corev1.ConfigMap:
		return &corev1.ConfigMap{}, nil
	case *corev1.Service:
		return &corev1.Service{}, nil
	case *appsv1.Deployment:
		return &appsv1.Deployment{}, nil
	default:
		return nil, fmt.Errorf("unsupported object type %T", object)
	}
}

// CopyDesired overwrites the live object's managed fields with the desired ones
// while preserving values the cluster allocates and we do not render: Service
// cluster/node IPs and ports (below) and the DBI identity label/annotation. This
// keeps the update from thrashing server-assigned fields to empty every reconcile.
func CopyDesired(existing client.Object, desired client.Object) {
	existingDbiLabel, existingDbiAnnotation := deploymentDbiIdentity(existing)
	existingDeploymentRevision := deploymentRevision(existing)
	existing.SetLabels(desired.GetLabels())
	existing.SetAnnotations(desired.GetAnnotations())
	existing.SetOwnerReferences(desired.GetOwnerReferences())
	switch target := existing.(type) {
	case *corev1.ConfigMap:
		source := desired.(*corev1.ConfigMap)
		target.Data = source.Data
		target.BinaryData = source.BinaryData
	case *corev1.Service:
		source := desired.(*corev1.Service)
		allocated := target.Spec.DeepCopy()
		target.Spec = source.Spec
		preserveServiceAllocatedFields(&target.Spec, allocated)
	case *appsv1.Deployment:
		source := desired.(*appsv1.Deployment)
		target.Spec = source.Spec
		preserveDeploymentDbiIdentity(target, source, existingDbiLabel, existingDbiAnnotation)
		preserveDeploymentRevision(target, existingDeploymentRevision)
	}
}

func deploymentRevision(object client.Object) string {
	deployment, ok := object.(*appsv1.Deployment)
	if !ok || deployment.Annotations == nil {
		return ""
	}
	return strings.TrimSpace(deployment.Annotations[render.AnnotationDeploymentRevision])
}

// preserveDeploymentRevision keeps the revision marker owned by the Kubernetes
// Deployment controller. The rendered Deployment intentionally does not own
// this annotation, but removing it makes current ReplicaSet observation
// ambiguous during a rollout.
func preserveDeploymentRevision(target *appsv1.Deployment, revision string) {
	if target == nil || revision == "" {
		return
	}
	if target.Annotations == nil {
		target.Annotations = map[string]string{}
	}
	target.Annotations[render.AnnotationDeploymentRevision] = revision
}

func deploymentDbiIdentity(object client.Object) (string, string) {
	deployment, ok := object.(*appsv1.Deployment)
	if !ok {
		return "", ""
	}
	label := ""
	if deployment.Labels != nil {
		label = strings.TrimSpace(deployment.Labels[render.LabelDbiResourceID])
	}
	annotation := ""
	if deployment.Annotations != nil {
		annotation = strings.TrimSpace(deployment.Annotations[render.AnnotationDbiResourceID])
	}
	return label, annotation
}

// preserveDeploymentDbiIdentity keeps a previously-recorded DbiResourceId on the
// Deployment when the fresh render lacks one (RDS metadata not yet available), so
// a temporary metadata gap never erases the physical-identity marker used to
// detect instance re-creation.
func preserveDeploymentDbiIdentity(target *appsv1.Deployment, source *appsv1.Deployment, previousLabel string, previousAnnotation string) {
	if target == nil || source == nil {
		return
	}
	sourceLabel := ""
	if source.Labels != nil {
		sourceLabel = strings.TrimSpace(source.Labels[render.LabelDbiResourceID])
	}
	if sourceLabel == "" && previousLabel != "" {
		if target.Labels == nil {
			target.Labels = map[string]string{}
		}
		target.Labels[render.LabelDbiResourceID] = previousLabel
	}
	sourceAnnotation := ""
	if source.Annotations != nil {
		sourceAnnotation = strings.TrimSpace(source.Annotations[render.AnnotationDbiResourceID])
	}
	if sourceAnnotation == "" && previousAnnotation != "" {
		if target.Annotations == nil {
			target.Annotations = map[string]string{}
		}
		target.Annotations[render.AnnotationDbiResourceID] = previousAnnotation
	}
}

// preserveServiceAllocatedFields carries over the cluster-allocated networking
// fields (ClusterIP(s), IP families/policy, LoadBalancerClass, and NodePort /
// HealthCheckNodePort where the Service type uses them) from the live spec onto
// the desired spec. We never render these, so without preserving them each update
// would try to clear immutable/allocated values and be rejected or cause churn.
func preserveServiceAllocatedFields(target *corev1.ServiceSpec, allocated *corev1.ServiceSpec) {
	if allocated == nil {
		return
	}
	if allocated.ClusterIP != "" {
		target.ClusterIP = allocated.ClusterIP
		target.ClusterIPs = domain.CloneStrings(allocated.ClusterIPs)
	}
	if len(allocated.IPFamilies) > 0 {
		target.IPFamilies = append([]corev1.IPFamily(nil), allocated.IPFamilies...)
	}
	if allocated.IPFamilyPolicy != nil {
		policy := *allocated.IPFamilyPolicy
		target.IPFamilyPolicy = &policy
	}
	if allocated.LoadBalancerClass != nil {
		loadBalancerClass := *allocated.LoadBalancerClass
		target.LoadBalancerClass = &loadBalancerClass
	}
	if shouldPreserveHealthCheckNodePort(target) && allocated.HealthCheckNodePort != 0 {
		target.HealthCheckNodePort = allocated.HealthCheckNodePort
	}
	if shouldPreserveNodePorts(target) {
		preserveServiceNodePorts(target.Ports, allocated.Ports)
	}
}

func shouldPreserveNodePorts(target *corev1.ServiceSpec) bool {
	return target.Type == corev1.ServiceTypeNodePort || target.Type == corev1.ServiceTypeLoadBalancer
}

func shouldPreserveHealthCheckNodePort(target *corev1.ServiceSpec) bool {
	return target.Type == corev1.ServiceTypeLoadBalancer &&
		target.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal
}

func preserveServiceNodePorts(target []corev1.ServicePort, allocated []corev1.ServicePort) {
	nodePorts := map[string]int32{}
	for _, port := range allocated {
		if port.NodePort == 0 {
			continue
		}
		nodePorts[servicePortKey(port)] = port.NodePort
	}
	for i := range target {
		if nodePort := nodePorts[servicePortKey(target[i])]; nodePort != 0 {
			target[i].NodePort = nodePort
		}
	}
}

func servicePortKey(port corev1.ServicePort) string {
	if port.Name != "" {
		return "name:" + port.Name
	}
	return fmt.Sprintf("%s:%d", port.Protocol, port.Port)
}

// AuthFileHash fingerprints the app userlist Secret's identity/version so a
// change to it triggers a config re-render, without embedding the secret data
// itself. Absent or unreadable Secret hashes to the empty string.
func AuthFileHash(ctx context.Context, cl client.Client, resource *v1alpha1.PgBouncerAurora) string {
	secretName := resource.Spec.PgBouncer.AuthFileSecretRef.Name
	if secretName == "" {
		return ""
	}
	secret := &corev1.Secret{}
	if err := cl.Get(ctx, types.NamespacedName{Name: secretName, Namespace: resource.Namespace}, secret); err != nil {
		return ""
	}
	return AuthFileMetadataHash(secret)
}

type authFileMetadataHashPayload struct {
	Namespace       string `json:"namespace,omitempty"`
	Name            string `json:"name,omitempty"`
	UID             string `json:"uid,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

func AuthFileMetadataHash(secret *corev1.Secret) string {
	if secret == nil || secret.Name == "" {
		return ""
	}
	return domain.HashObject(authFileMetadataHashPayload{
		Namespace:       secret.Namespace,
		Name:            secret.Name,
		UID:             string(secret.UID),
		ResourceVersion: secret.ResourceVersion,
	})
}
