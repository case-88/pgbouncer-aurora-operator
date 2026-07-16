// Kubernetes child writes for the two fixed Deployments, Services, and
// optional PDBs. Pure template merge, validation, and rendering live in
// render.go; this file owns client I/O and child ownership repair.
package apply

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

const deploymentRevisionAnnotation = "deployment.kubernetes.io/revision"

// EnsureWorkloads renders and validates every owned workload before the first
// Kubernetes write. Invalid template combinations therefore leave the current
// writer and reader data planes untouched.
func EnsureWorkloads(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) error {
	bundle, err := renderWorkloadBundle(cr, plan)
	if err != nil {
		return err
	}
	if err := setBundleOwnerReferences(cr, c.Scheme(), bundle); err != nil {
		return err
	}

	for _, role := range bundle.roles {
		if err := ensureDeployment(ctx, c, cr, role.deployment, workloadIntent(plan, role.role)); err != nil {
			return err
		}
		if err := ensureService(ctx, c, cr, role.service); err != nil {
			return err
		}
		if err := ensurePDB(ctx, c, cr, role.role, role.pdb); err != nil {
			return err
		}
	}
	return nil
}

func setBundleOwnerReferences(cr *v1alpha1.PgBouncerAurora, scheme *runtime.Scheme, bundle workloadBundle) error {
	for _, role := range bundle.roles {
		if err := controllerutil.SetControllerReference(cr, role.deployment, scheme); err != nil {
			return fmt.Errorf("own deployment %s: %w", role.deployment.Name, err)
		}
		if err := controllerutil.SetControllerReference(cr, role.service, scheme); err != nil {
			return fmt.Errorf("own service %s: %w", role.service.Name, err)
		}
		if role.pdb != nil {
			if err := controllerutil.SetControllerReference(cr, role.pdb, scheme); err != nil {
				return fmt.Errorf("own pod disruption budget %s: %w", role.pdb.Name, err)
			}
		}
	}
	return nil
}

// EnsureAgentImages is the contract-freeze recovery path for an already
// authorized agent upgrade. Unlike EnsureWorkloads it never renders the full
// template, creates a missing Deployment, or touches a Service: it patches
// only the existing agent-init and agent container image fields.
func EnsureAgentImages(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) error {
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		current := &appsv1.Deployment{}
		err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr, role)}, current)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read deployment %s: %w", RoleName(cr, role), err)
		}
		base := current.DeepCopy()
		intent := workloadIntent(plan, role)
		if !intent.SetAgentImages {
			continue
		}
		changed := setContainerImage(current.Spec.Template.Spec.InitContainers, "agent-init", intent.AgentInitImage)
		changed = setContainerImage(current.Spec.Template.Spec.Containers, "agent", intent.AgentSidecarImage) || changed
		if changed {
			if err := c.Patch(ctx, current, client.MergeFrom(base)); err != nil {
				return fmt.Errorf("update agent images for deployment %s: %w", current.Name, err)
			}
		}
	}
	return nil
}

func setContainerImage(containers []corev1.Container, name, image string) bool {
	if image == "" {
		return false
	}
	for i := range containers {
		if containers[i].Name == name && containers[i].Image != image {
			containers[i].Image = image
			return true
		}
	}
	return false
}

func ensureDeployment(
	ctx context.Context,
	c client.Client,
	cr *v1alpha1.PgBouncerAurora,
	desired *appsv1.Deployment,
	intent control.RoleWorkloadIntent,
) error {
	// Compare the render after Kubernetes defaulting. Otherwise fields such as
	// revisionHistoryLimit and progressDeadlineSeconds exist only on the stored
	// object, producing a false patch and a false rollout log every reconcile.
	current := &appsv1.Deployment{}
	err := c.Get(ctx, types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, current)
	if apierrors.IsNotFound(err) {
		if err := c.Create(ctx, desired); err != nil {
			return fmt.Errorf("create deployment %s: %w", desired.Name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("read deployment %s: %w", desired.Name, err)
	}
	if !intent.SetAgentImages {
		preserveAgentImages(current, desired)
	}
	base := current.DeepCopy()
	if _, err := reconcileControllerReference(cr, c.Scheme(), current); err != nil {
		return fmt.Errorf("own deployment %s: %w", desired.Name, err)
	}
	agentImageOnly := deploymentChangeIsAgentImageOnly(current, desired)
	previousReplicas := deploymentReplicas(current.Spec.Replicas)
	nextReplicas := deploymentReplicas(desired.Spec.Replicas)
	current.Spec = desired.Spec
	current.Labels = copyStringMap(desired.Labels)
	current.Annotations = deploymentAnnotations(desired.Annotations, current.Annotations)
	current.OwnerReferences = append([]metav1.OwnerReference(nil), desired.OwnerReferences...)

	// Defaults exist only in comparison copies. Mutating current or desired here
	// would leak a comparison-only field into the real Pod template and cause the
	// rollout this normalization exists to prevent.
	comparisonBase := base.DeepCopy()
	comparisonTarget := current.DeepCopy()
	defaultDeploymentForComparison(comparisonBase)
	defaultDeploymentForComparison(comparisonTarget)
	comparisonPatch := client.MergeFrom(comparisonBase)
	data, err := comparisonPatch.Data(comparisonTarget)
	if err != nil {
		return fmt.Errorf("diff deployment %s: %w", desired.Name, err)
	}
	if len(data) == 0 || string(data) == "{}" {
		return nil
	}

	// Ownership repair is a real Kubernetes write but not a CR render change.
	// Compare the same normalized objects with owner references held constant
	// so the workload event reports only fields produced by render.
	renderComparisonTarget := comparisonTarget.DeepCopy()
	renderComparisonTarget.OwnerReferences = append([]metav1.OwnerReference(nil), comparisonBase.OwnerReferences...)
	renderData, err := client.MergeFrom(comparisonBase).Data(renderComparisonTarget)
	if err != nil {
		return fmt.Errorf("diff rendered deployment %s: %w", desired.Name, err)
	}
	renderChanged := len(renderData) > 0 && string(renderData) != "{}"
	templateChanged := renderChanged && patchTouchesTemplate(renderData)
	patch := client.MergeFrom(base)
	if err := c.Patch(ctx, current, patch); err != nil {
		return fmt.Errorf("update deployment %s: %w", desired.Name, err)
	}
	if current.ResourceVersion == base.ResourceVersion {
		// The server stored no change: the diff was only in fields it defaults
		// or canonicalizes back to the same object. Not a real rollout.
		return nil
	}
	if renderChanged && !agentImageOnly {
		logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
			Source:  logging.SourceApplyWorkload,
			Summary: "deployment render applied",
			Detail:  "The current CR render changed this fixed PgBouncer Deployment; this is normal workload reconciliation, not an agent upgrade campaign.",
			Attrs: []any{
				"deployment", desired.Name,
				"role", desired.Labels[LabelRole],
				"replicas", fmt.Sprintf("%d->%d", previousReplicas, nextReplicas),
				"podTemplateChanged", templateChanged,
				"rolloutExpected", templateChanged,
				"specGeneration", cr.Generation,
			},
		}})
	}
	return nil
}

// preserveAgentImages keeps normal workload convergence out of the upgrade
// machine's field ownership. The current Deployment read already required for
// reconciliation is the source; this adds no API call and a stale cache cannot
// create a rollback patch because the preserved image is equal on both sides.
func preserveAgentImages(current, desired *appsv1.Deployment) {
	copyContainerImage(current.Spec.Template.Spec.InitContainers, desired.Spec.Template.Spec.InitContainers, "agent-init")
	copyContainerImage(current.Spec.Template.Spec.Containers, desired.Spec.Template.Spec.Containers, "agent")
}

func copyContainerImage(source, target []corev1.Container, name string) {
	var image string
	found := false
	for i := range source {
		if source[i].Name == name {
			image = source[i].Image
			found = true
			break
		}
	}
	if !found {
		return
	}
	for i := range target {
		if target[i].Name == name {
			target[i].Image = image
			return
		}
	}
}

// defaultDeploymentForComparison mirrors the stable API-server defaults that
// appear on a stored Deployment but are absent from a client-side render. The
// operator therefore compares semantic desired state, while a removed custom
// value still converges back to the Kubernetes default.
func defaultDeploymentForComparison(deployment *appsv1.Deployment) {
	if deployment.Spec.RevisionHistoryLimit == nil {
		value := int32(10)
		deployment.Spec.RevisionHistoryLimit = &value
	}
	if deployment.Spec.ProgressDeadlineSeconds == nil {
		value := int32(600)
		deployment.Spec.ProgressDeadlineSeconds = &value
	}
	if deployment.Spec.Strategy.Type == "" {
		deployment.Spec.Strategy.Type = appsv1.RollingUpdateDeploymentStrategyType
	}
	if deployment.Spec.Strategy.Type == appsv1.RollingUpdateDeploymentStrategyType {
		if deployment.Spec.Strategy.RollingUpdate == nil {
			deployment.Spec.Strategy.RollingUpdate = &appsv1.RollingUpdateDeployment{}
		}
		if deployment.Spec.Strategy.RollingUpdate.MaxUnavailable == nil {
			value := intstr.FromString("25%")
			deployment.Spec.Strategy.RollingUpdate.MaxUnavailable = &value
		}
		if deployment.Spec.Strategy.RollingUpdate.MaxSurge == nil {
			value := intstr.FromString("25%")
			deployment.Spec.Strategy.RollingUpdate.MaxSurge = &value
		}
	}

	pod := &deployment.Spec.Template.Spec
	if pod.TerminationGracePeriodSeconds == nil {
		value := int64(30)
		pod.TerminationGracePeriodSeconds = &value
	}
	if pod.DNSPolicy == "" {
		pod.DNSPolicy = corev1.DNSClusterFirst
	}
	if pod.SchedulerName == "" {
		pod.SchedulerName = corev1.DefaultSchedulerName
	}
	if pod.EnableServiceLinks == nil {
		value := true
		pod.EnableServiceLinks = &value
	}
	if pod.PreemptionPolicy == nil {
		value := corev1.PreemptLowerPriority
		pod.PreemptionPolicy = &value
	}
	defaultContainersForComparison(pod.InitContainers)
	defaultContainersForComparison(pod.Containers)
}

func defaultContainersForComparison(containers []corev1.Container) {
	for i := range containers {
		container := &containers[i]
		if container.ImagePullPolicy == "" {
			container.ImagePullPolicy = defaultImagePullPolicy(container.Image)
		}
		if container.TerminationMessagePath == "" {
			container.TerminationMessagePath = corev1.TerminationMessagePathDefault
		}
		if container.TerminationMessagePolicy == "" {
			container.TerminationMessagePolicy = corev1.TerminationMessageReadFile
		}
		for j := range container.Ports {
			if container.Ports[j].Protocol == "" {
				container.Ports[j].Protocol = corev1.ProtocolTCP
			}
		}
		defaultProbeForComparison(container.LivenessProbe)
		defaultProbeForComparison(container.ReadinessProbe)
		defaultProbeForComparison(container.StartupProbe)
	}
}

func defaultImagePullPolicy(image string) corev1.PullPolicy {
	name := image
	if slash := strings.LastIndex(name, "/"); slash >= 0 {
		name = name[slash+1:]
	}
	if !strings.Contains(name, ":") || strings.HasSuffix(name, ":latest") {
		return corev1.PullAlways
	}
	return corev1.PullIfNotPresent
}

func defaultProbeForComparison(probe *corev1.Probe) {
	if probe == nil {
		return
	}
	if probe.TimeoutSeconds == 0 {
		probe.TimeoutSeconds = 1
	}
	if probe.PeriodSeconds == 0 {
		probe.PeriodSeconds = 10
	}
	if probe.SuccessThreshold == 0 {
		probe.SuccessThreshold = 1
	}
	if probe.FailureThreshold == 0 {
		probe.FailureThreshold = 3
	}
}

// patchTouchesTemplate reports whether the merge-patch body changes the pod
// template — the field a rollout depends on — so the log distinguishes a
// template change from a replicas-only edit.
func patchTouchesTemplate(data []byte) bool {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return true
	}
	raw, ok := top["spec"]
	if !ok {
		return false
	}
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(raw, &spec); err != nil {
		return true
	}
	_, ok = spec["template"]
	return ok
}

// deploymentChangeIsAgentImageOnly recognizes the image fields owned by the
// authorized upgrade machine. Those patches already have upgrade phase logs;
// ordinary CR-render logs must not duplicate them.
func deploymentChangeIsAgentImageOnly(current, desired *appsv1.Deployment) bool {
	if !deploymentRenderedMetadataEqual(current.ObjectMeta, desired.ObjectMeta) {
		return false
	}
	normalized := current.Spec.DeepCopy()
	changed := setContainerImage(normalized.Template.Spec.InitContainers, "agent-init", containerImage(desired.Spec.Template.Spec.InitContainers, "agent-init"))
	changed = setContainerImage(normalized.Template.Spec.Containers, "agent", containerImage(desired.Spec.Template.Spec.Containers, "agent")) || changed
	return changed && equality.Semantic.DeepDerivative(desired.Spec, *normalized)
}

// containerImage returns one named container's rendered image.
func containerImage(containers []corev1.Container, name string) string {
	for i := range containers {
		if containers[i].Name == name {
			return containers[i].Image
		}
	}
	return ""
}

// deploymentReplicas resolves Kubernetes' nil default to one for log output.
func deploymentReplicas(replicas *int32) int32 {
	if replicas == nil {
		return 1
	}
	return *replicas
}

func ensureService(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, desired *corev1.Service) error {
	current := &corev1.Service{}
	err := c.Get(ctx, types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, current)
	if apierrors.IsNotFound(err) {
		if err := c.Create(ctx, desired); err != nil {
			return fmt.Errorf("create service %s: %w", desired.Name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("read service %s: %w", desired.Name, err)
	}
	if err := preserveServiceAllocatedFields(&desired.Spec, &current.Spec); err != nil {
		return fmt.Errorf("preserve immutable service fields for %s: %w", desired.Name, err)
	}
	ownerChanged, err := reconcileControllerReference(cr, c.Scheme(), current)
	if err != nil {
		return fmt.Errorf("own service %s: %w", desired.Name, err)
	}
	if equality.Semantic.DeepDerivative(desired.Spec, current.Spec) && metadataEqual(current.ObjectMeta, desired.ObjectMeta) && !ownerChanged {
		return nil
	}
	current.Spec = desired.Spec
	current.Labels = copyStringMap(desired.Labels)
	current.Annotations = copyStringMap(desired.Annotations)
	current.OwnerReferences = append([]metav1.OwnerReference(nil), desired.OwnerReferences...)
	if err := c.Update(ctx, current); err != nil {
		return fmt.Errorf("update service %s: %w", desired.Name, err)
	}
	return nil
}

func ensurePDB(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, role string, desired *policyv1.PodDisruptionBudget) error {
	name := pdbName(cr, role)
	current := &policyv1.PodDisruptionBudget{}
	err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: name}, current)
	if desired == nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read pod disruption budget %s: %w", name, err)
		}
		if err := c.Delete(ctx, current); err != nil {
			return fmt.Errorf("delete pod disruption budget %s: %w", name, err)
		}
		return nil
	}
	if apierrors.IsNotFound(err) {
		if err := c.Create(ctx, desired); err != nil {
			return fmt.Errorf("create pod disruption budget %s: %w", desired.Name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("read pod disruption budget %s: %w", desired.Name, err)
	}
	ownerChanged, err := reconcileControllerReference(cr, c.Scheme(), current)
	if err != nil {
		return fmt.Errorf("own pod disruption budget %s: %w", name, err)
	}
	if equality.Semantic.DeepDerivative(desired.Spec, current.Spec) && metadataEqual(current.ObjectMeta, desired.ObjectMeta) && !ownerChanged {
		return nil
	}
	current.Spec = desired.Spec
	current.Labels = copyStringMap(desired.Labels)
	current.Annotations = copyStringMap(desired.Annotations)
	current.OwnerReferences = append([]metav1.OwnerReference(nil), desired.OwnerReferences...)
	if err := c.Update(ctx, current); err != nil {
		return fmt.Errorf("update pod disruption budget %s: %w", desired.Name, err)
	}
	return nil
}

func metadataEqual(current, desired metav1.ObjectMeta) bool {
	return equality.Semantic.DeepEqual(current.Labels, desired.Labels) &&
		equality.Semantic.DeepEqual(current.Annotations, desired.Annotations) &&
		equality.Semantic.DeepEqual(metav1.GetControllerOf(&current), metav1.GetControllerOf(&desired))
}

// deploymentRenderedMetadataEqual compares only operator-rendered metadata;
// the controller owner is repaired separately and must not produce this log.
func deploymentRenderedMetadataEqual(current, desired metav1.ObjectMeta) bool {
	current.Annotations = copyStringMap(current.Annotations)
	delete(current.Annotations, deploymentRevisionAnnotation)
	return equality.Semantic.DeepEqual(current.Labels, desired.Labels) &&
		equality.Semantic.DeepEqual(current.Annotations, desired.Annotations)
}

func deploymentAnnotations(desired, current map[string]string) map[string]string {
	out := copyStringMap(desired)
	if revision, ok := current[deploymentRevisionAnnotation]; ok {
		if out == nil {
			out = map[string]string{}
		}
		out[deploymentRevisionAnnotation] = revision
	}
	return out
}

// reconcileControllerReference validates the existing controller owner before
// an update and normalizes a missing or stale reference for this CR. The
// controller-runtime helper refuses a child controlled by another object, so
// deterministic child names cannot silently adopt foreign resources.
func reconcileControllerReference(cr *v1alpha1.PgBouncerAurora, scheme *runtime.Scheme, object client.Object) (bool, error) {
	before := append([]metav1.OwnerReference(nil), object.GetOwnerReferences()...)
	if err := controllerutil.SetControllerReference(cr, object, scheme); err != nil {
		return false, err
	}
	return !equality.Semantic.DeepEqual(before, object.GetOwnerReferences()), nil
}

// preserveServiceAllocatedFields carries over API-assigned fields. Fields that
// Kubernetes makes immutable (cluster IP family selection and load balancer
// class) can be selected at Service creation but cannot be silently changed.
func preserveServiceAllocatedFields(desired, current *corev1.ServiceSpec) error {
	desired.ClusterIP = current.ClusterIP
	desired.ClusterIPs = append([]string(nil), current.ClusterIPs...)
	if current.IPFamilyPolicy != nil {
		if desired.IPFamilyPolicy != nil && *desired.IPFamilyPolicy != *current.IPFamilyPolicy {
			return fmt.Errorf("ipFamilyPolicy is immutable (%q -> %q)", *current.IPFamilyPolicy, *desired.IPFamilyPolicy)
		}
		desired.IPFamilyPolicy = copyIPFamilyPolicy(current.IPFamilyPolicy)
	}
	if len(current.IPFamilies) > 0 {
		if len(desired.IPFamilies) > 0 && !sameIPFamilies(desired.IPFamilies, current.IPFamilies) {
			return fmt.Errorf("ipFamilies is immutable")
		}
		desired.IPFamilies = append([]corev1.IPFamily(nil), current.IPFamilies...)
	}
	if current.LoadBalancerClass != nil {
		if desired.Type != corev1.ServiceTypeLoadBalancer {
			return fmt.Errorf("loadBalancerClass requires Service recreation before changing type")
		}
		if desired.LoadBalancerClass != nil && *desired.LoadBalancerClass != *current.LoadBalancerClass {
			return fmt.Errorf("loadBalancerClass is immutable (%q -> %q)", *current.LoadBalancerClass, *desired.LoadBalancerClass)
		}
		desired.LoadBalancerClass = copyString(current.LoadBalancerClass)
	}
	if desired.Type == corev1.ServiceTypeNodePort || desired.Type == corev1.ServiceTypeLoadBalancer {
		preserveServiceNodePorts(desired.Ports, current.Ports)
	}
	if desired.Type == corev1.ServiceTypeLoadBalancer && desired.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal && desired.HealthCheckNodePort == 0 {
		desired.HealthCheckNodePort = current.HealthCheckNodePort
	}
	return nil
}

func preserveServiceNodePorts(desired, current []corev1.ServicePort) {
	allocated := make(map[string]int32, len(current))
	for _, port := range current {
		if port.NodePort != 0 {
			allocated[servicePortKey(port)] = port.NodePort
		}
	}
	for i := range desired {
		if desired[i].NodePort == 0 {
			desired[i].NodePort = allocated[servicePortKey(desired[i])]
		}
	}
}

func servicePortKey(port corev1.ServicePort) string {
	if port.Name != "" {
		return "name:" + port.Name
	}
	return fmt.Sprintf("%s:%d", port.Protocol, port.Port)
}

func sameIPFamilies(left, right []corev1.IPFamily) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func workloadIntent(plan control.WorkloadPlan, role string) control.RoleWorkloadIntent {
	if role == contract.RoleWriter {
		return plan.Writer
	}
	return plan.Reader
}
