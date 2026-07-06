package controller

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func (r *PgBouncerAuroraReconciler) applyDesired(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output) error {
	if shouldApplyRoleServicesBeforeWorkloads(plan) {
		if err := r.applyReaderRoleService(ctx, resource, plan); err != nil {
			return err
		}
	}
	if err := r.applyDesiredWorkloads(ctx, resource, plan); err != nil {
		return err
	}
	return r.applyRoleServices(ctx, resource, plan)
}

func shouldApplyRoleServicesBeforeWorkloads(plan planner.Output) bool {
	return plan.ReaderServiceMode == planner.ReaderServiceModeFallbackAny
}

func (r *PgBouncerAuroraReconciler) applyDesiredWorkloads(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output) error {
	authFileHash := ""
	activeInstances := activePlanInstances(plan.Instances)
	if len(activeInstances) > 0 {
		authFileHash = r.authFileHash(ctx, resource)
	}
	traffic := trafficIntentSet(plan)
	for _, instance := range activeInstances {
		cm := render.ConfigMap(resource, instance.InstanceObservation)
		deployment := render.InstanceDeployment(render.InstanceRenderInput{Owner: resource, Instance: instance, AuthFileHash: authFileHash, Traffic: traffic[instance.Name]})
		service := render.InstanceService(resource, instance)
		for _, object := range []client.Object{cm, deployment, service} {
			if err := r.setOwner(resource, object); err != nil {
				return err
			}
			if err := r.applyObject(ctx, object); err != nil {
				return err
			}
		}
	}
	if err := r.cleanupDisabledInstanceResources(ctx, resource, plan); err != nil {
		return err
	}
	return nil
}

// applyRoleServices reconciles the Writer and Reader role Services. When the plan
// is in Reader Fallback mode the Reader Service is rendered with the member-any
// selector, which lets the writer receive reader traffic without a rollout.
func (r *PgBouncerAuroraReconciler) applyRoleServices(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plans ...planner.Output) error {
	readerFallbackAny := false
	if len(plans) > 0 {
		readerFallbackAny = plans[0].ReaderServiceMode == planner.ReaderServiceModeFallbackAny
	}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		if err := r.applyRoleService(ctx, resource, role, readerFallbackAny); err != nil {
			return err
		}
	}
	if err := r.cleanupStaleRoleServices(ctx, resource); err != nil {
		return err
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) applyReaderRoleService(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output) error {
	return r.applyRoleService(ctx, resource, v1alpha1.RoleReader, plan.ReaderServiceMode == planner.ReaderServiceModeFallbackAny)
}

func (r *PgBouncerAuroraReconciler) applyRoleService(ctx context.Context, resource *v1alpha1.PgBouncerAurora, role v1alpha1.Role, readerFallbackAny bool) error {
	service := render.RoleService(resource, role, readerFallbackAny)
	if service == nil {
		return nil
	}
	if err := r.setOwner(resource, service); err != nil {
		return err
	}
	return r.applyObject(ctx, service)
}

func (r *PgBouncerAuroraReconciler) cleanupDisabledInstanceResources(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output) error {
	for _, instance := range plan.Instances {
		if !instance.Disabled {
			continue
		}
		if err := r.deleteInstanceResources(ctx, resource, instance.Name); err != nil {
			return err
		}
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) cleanupStaleRoleServices(ctx context.Context, resource *v1alpha1.PgBouncerAurora) error {
	desiredNames := map[string]bool{}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		if service := render.RoleService(resource, role); service != nil {
			desiredNames[service.Name] = true
		}
	}
	services := &corev1.ServiceList{}
	if err := r.List(ctx, services, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return err
	}
	for i := range services.Items {
		service := &services.Items[i]
		if service.Labels[render.LabelInstance] != "" {
			continue
		}
		if service.Labels[render.LabelServiceRole] == "" && !isLegacyRoleService(resource, service) {
			continue
		}
		if desiredNames[service.Name] {
			continue
		}
		if err := r.Delete(ctx, service); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// isLegacyRoleService recognizes role Services created before the LabelServiceRole
// marker existed, by their selector or their conventional name, so cleanup and
// drift logic still treat them as managed role Services rather than strangers.
func isLegacyRoleService(resource *v1alpha1.PgBouncerAurora, service *corev1.Service) bool {
	if service == nil || service.Labels[render.LabelInstance] != "" {
		return false
	}
	return service.Spec.Selector[render.LabelWriter] == "true" ||
		service.Spec.Selector[render.LabelReader] == "true" ||
		service.Name == serviceNameForRole(resource, v1alpha1.RoleWriter) ||
		service.Name == serviceNameForRole(resource, v1alpha1.RoleReader)
}

func (r *PgBouncerAuroraReconciler) authFileHash(ctx context.Context, resource *v1alpha1.PgBouncerAurora) string {
	secretName := resource.Spec.PgBouncer.AuthFileSecretRef.Name
	if secretName == "" {
		return ""
	}
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: secretName, Namespace: resource.Namespace}, secret); err != nil {
		return ""
	}
	return authFileMetadataHash(secret)
}

type authFileMetadataHashPayload struct {
	Namespace       string `json:"namespace,omitempty"`
	Name            string `json:"name,omitempty"`
	UID             string `json:"uid,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

func authFileMetadataHash(secret *corev1.Secret) string {
	if secret == nil || secret.Name == "" {
		return ""
	}
	return hashObject(authFileMetadataHashPayload{
		Namespace:       secret.Namespace,
		Name:            secret.Name,
		UID:             string(secret.UID),
		ResourceVersion: secret.ResourceVersion,
	})
}

func (r *PgBouncerAuroraReconciler) setOwner(owner *v1alpha1.PgBouncerAurora, object client.Object) error {
	if r.Scheme == nil {
		return nil
	}
	return controllerutil.SetControllerReference(owner, object, r.Scheme)
}

// applyObject creates the object if absent, otherwise merges the desired spec
// onto the live object and updates only when something actually changed. It runs
// under RetryOnConflict and maps an AlreadyExists race on create into a conflict
// so the retry re-reads and switches to the update path.
func (r *PgBouncerAuroraReconciler) applyObject(ctx context.Context, desired client.Object) error {
	key := types.NamespacedName{Name: desired.GetName(), Namespace: desired.GetNamespace()}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := emptyObjectFor(desired)
		if err != nil {
			return err
		}
		if err := r.Get(ctx, key, existing); err != nil {
			if apierrors.IsNotFound(err) {
				if err := r.Create(ctx, desired); err != nil {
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
		copyDesired(existing, desired)
		if reflect.DeepEqual(before, existing) {
			return nil
		}
		return r.Update(ctx, existing)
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

// copyDesired overwrites the live object's managed fields with the desired ones
// while preserving values the cluster allocates and we do not render: Service
// cluster/node IPs and ports (below) and the DBI identity label/annotation. This
// keeps the update from thrashing server-assigned fields to empty every reconcile.
func copyDesired(existing client.Object, desired client.Object) {
	existingDbiLabel, existingDbiAnnotation := deploymentDbiIdentity(existing)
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
	}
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
	if deploymentDbiLabel(source) == "" && previousLabel != "" {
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
		target.ClusterIPs = cloneStrings(allocated.ClusterIPs)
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
