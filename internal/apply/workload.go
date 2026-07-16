// Kubernetes child writes for the two fixed Deployments, Services, and
// optional PDBs. Pure template merge, validation, and rendering live in
// render.go; this file owns client I/O and child ownership repair.
package apply

import (
	"context"
	"crypto/sha256"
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

const (
	deploymentRevisionAnnotation = "deployment.kubernetes.io/revision"
	deploymentRenderAnnotation   = "pgbouncer-aurora.io/workload-render-hash"
)

// ApplyResult is the semantic outcome of one Deployment apply. Logging consumes
// this result only after a successful write; it never re-reads Kubernetes or
// re-interprets a merge patch to decide whether a change happened.
type ApplyResult struct {
	Created          bool
	Patched          bool
	RenderChanged    bool
	TemplateChanged  bool
	ChangedFields    []string
	Deployment       string
	Role             string
	PreviousReplicas int32
	Replicas         int32
	SpecGeneration   int64
}

// EnsureBaseWorkloads renders and validates every owned workload before the
// first Kubernetes write. Existing agent images are preserved because only
// PatchAgentImages owns those fields after Deployment creation.
func EnsureBaseWorkloads(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) error {
	bundle, err := renderWorkloadBundle(cr, plan)
	if err != nil {
		return err
	}
	if err := setBundleOwnerReferences(cr, c.Scheme(), bundle); err != nil {
		return err
	}

	for _, role := range bundle.roles {
		result, err := ensureDeployment(ctx, c, cr, role.deployment)
		if err != nil {
			return err
		}
		logDeploymentApply(ctx, cr.Name, result)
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

// PatchAgentImages is the contract-freeze recovery path for an already
// authorized agent upgrade. Unlike EnsureBaseWorkloads it never renders the full
// template, creates a missing Deployment, or touches a Service: it patches
// only the existing agent-init and agent container image fields. Apply receives
// runtime's uncached ApplyClient, so a same-pass base patch is visible to this
// command's GET and cannot be overwritten by an informer-stale container list.
func PatchAgentImages(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) error {
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		intent := workloadIntent(plan, role)
		if !intent.SetAgentImages {
			continue
		}
		current := &appsv1.Deployment{}
		err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr, role)}, current)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read deployment %s: %w", RoleName(cr, role), err)
		}
		base := current.DeepCopy()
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
) (ApplyResult, error) {
	result := ApplyResult{
		Deployment:     desired.Name,
		Role:           desired.Labels[LabelRole],
		Replicas:       deploymentReplicas(desired.Spec.Replicas),
		SpecGeneration: cr.Generation,
	}
	renderHash, err := deploymentRenderHash(desired)
	if err != nil {
		return result, fmt.Errorf("hash deployment render %s: %w", desired.Name, err)
	}
	if desired.Annotations == nil {
		desired.Annotations = map[string]string{}
	}
	desired.Annotations[deploymentRenderAnnotation] = renderHash
	// Compare the render after Kubernetes defaulting. Otherwise fields such as
	// revisionHistoryLimit and progressDeadlineSeconds exist only on the stored
	// object, producing a false patch and a false rollout log every reconcile.
	current := &appsv1.Deployment{}
	err = c.Get(ctx, types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, current)
	if apierrors.IsNotFound(err) {
		if err := c.Create(ctx, desired); err != nil {
			return result, fmt.Errorf("create deployment %s: %w", desired.Name, err)
		}
		result.Created = true
		return result, nil
	}
	if err != nil {
		return result, fmt.Errorf("read deployment %s: %w", desired.Name, err)
	}
	previousRenderHash, renderTracked := current.Annotations[deploymentRenderAnnotation]
	renderHashChanged := previousRenderHash != renderHash
	result.RenderChanged = renderTracked && renderHashChanged
	preserveAgentImages(current, desired)
	base := current.DeepCopy()
	ownerChanged, err := reconcileControllerReference(cr, c.Scheme(), current)
	if err != nil {
		return result, fmt.Errorf("own deployment %s: %w", desired.Name, err)
	}
	result.PreviousReplicas = deploymentReplicas(current.Spec.Replicas)
	current.Spec = desired.Spec
	current.Labels = copyStringMap(desired.Labels)
	current.Annotations = deploymentAnnotations(desired.Annotations, current.Annotations)
	current.OwnerReferences = append([]metav1.OwnerReference(nil), desired.OwnerReferences...)

	// Defaults exist only in comparison copies. Mutating current or desired here
	// would leak a comparison-only field into the real Pod template and cause the
	// rollout this normalization exists to prevent.
	comparisonBase := base.DeepCopy()
	comparisonTarget := current.DeepCopy()
	applyDeploymentAPIDefaultsForComparison(comparisonBase)
	applyDeploymentAPIDefaultsForComparison(comparisonTarget)
	delete(comparisonBase.Annotations, deploymentRenderAnnotation)
	delete(comparisonTarget.Annotations, deploymentRenderAnnotation)
	result.ChangedFields, result.TemplateChanged = deploymentChangedFields(comparisonBase, comparisonTarget)
	if len(result.ChangedFields) == 0 && !ownerChanged && !renderHashChanged {
		return result, nil
	}
	if len(result.ChangedFields) == 0 && !renderHashChanged {
		// An ownership repair must not carry comparison-only default differences
		// into the real patch as apparent spec mutations.
		current.Spec = base.Spec
		current.Labels = copyStringMap(base.Labels)
		current.Annotations = copyStringMap(base.Annotations)
	}
	patch := client.MergeFrom(base)
	if err := c.Patch(ctx, current, patch); err != nil {
		return result, fmt.Errorf("update deployment %s: %w", desired.Name, err)
	}
	result.Patched = true
	return result, nil
}

func logDeploymentApply(ctx context.Context, crName string, result ApplyResult) {
	if !result.Patched || !result.RenderChanged || len(result.ChangedFields) == 0 {
		return
	}
	logging.Emit(log.FromContext(ctx).WithValues("cr", crName), []logging.Event{{
		Source:  logging.SourceApplyWorkload,
		Summary: "deployment render applied",
		Detail:  "The current CR render changed this fixed PgBouncer Deployment; this is normal workload reconciliation, not an agent upgrade campaign.",
		Attrs: []any{
			"deployment", result.Deployment,
			"role", result.Role,
			"changedFields", result.ChangedFields,
			"replicas", fmt.Sprintf("%d->%d", result.PreviousReplicas, result.Replicas),
			"podTemplateChanged", result.TemplateChanged,
			"rolloutExpected", result.TemplateChanged,
			"specGeneration", result.SpecGeneration,
		},
	}})
}

// deploymentRenderHash tracks only the operator's rendered workload intent.
// API-server defaults and external drift never enter it, and agent images stay
// under the separate upgrade command's ownership.
func deploymentRenderHash(deployment *appsv1.Deployment) (string, error) {
	candidate := deployment.DeepCopy()
	delete(candidate.Annotations, deploymentRevisionAnnotation)
	delete(candidate.Annotations, deploymentRenderAnnotation)
	clearContainerImage(candidate.Spec.Template.Spec.InitContainers, "agent-init")
	clearContainerImage(candidate.Spec.Template.Spec.Containers, "agent")

	payload := struct {
		Labels      map[string]string     `json:"labels,omitempty"`
		Annotations map[string]string     `json:"annotations,omitempty"`
		Spec        appsv1.DeploymentSpec `json:"spec"`
	}{
		Labels:      candidate.Labels,
		Annotations: candidate.Annotations,
		Spec:        candidate.Spec,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(encoded)), nil
}

func clearContainerImage(containers []corev1.Container, name string) {
	for i := range containers {
		if containers[i].Name == name {
			containers[i].Image = ""
			return
		}
	}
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

// applyDeploymentAPIDefaultsForComparison mirrors the apps/v1 Deployment
// defaults materialized by Kubernetes v1.36.2. It is the single source used by
// reconciliation and the API-server fixture tests, and it may only receive a
// comparison copy: the real rendered object must remain free of implicit API
// defaults. When Kubernetes dependencies are upgraded, compare this function
// with pkg/apis/apps/v1.SetObjectDefaults_Deployment and let the S5 envtest
// prove that the local contract still matches a real API server.
func applyDeploymentAPIDefaultsForComparison(deployment *appsv1.Deployment) {
	if deployment.Spec.Replicas == nil {
		value := int32(1)
		deployment.Spec.Replicas = &value
	}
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
	if pod.DNSPolicy == "" {
		pod.DNSPolicy = corev1.DNSClusterFirst
	}
	if pod.RestartPolicy == "" {
		pod.RestartPolicy = corev1.RestartPolicyAlways
	}
	if pod.SecurityContext == nil {
		pod.SecurityContext = &corev1.PodSecurityContext{}
	}
	if pod.TerminationGracePeriodSeconds == nil {
		value := int64(corev1.DefaultTerminationGracePeriodSeconds)
		pod.TerminationGracePeriodSeconds = &value
	}
	if pod.SchedulerName == "" {
		pod.SchedulerName = corev1.DefaultSchedulerName
	}
	defaultVolumesForComparison(pod.Volumes)
	defaultContainersForComparison(pod.InitContainers)
	defaultContainersForComparison(pod.Containers)
}

func defaultVolumesForComparison(volumes []corev1.Volume) {
	for i := range volumes {
		volume := &volumes[i]
		if equality.Semantic.DeepEqual(volume.VolumeSource, corev1.VolumeSource{}) {
			volume.EmptyDir = &corev1.EmptyDirVolumeSource{}
		}
		if volume.Secret != nil && volume.Secret.DefaultMode == nil {
			value := int32(corev1.SecretVolumeSourceDefaultMode)
			volume.Secret.DefaultMode = &value
		}
		if volume.ConfigMap != nil && volume.ConfigMap.DefaultMode == nil {
			value := int32(corev1.ConfigMapVolumeSourceDefaultMode)
			volume.ConfigMap.DefaultMode = &value
		}
		if volume.DownwardAPI != nil {
			if volume.DownwardAPI.DefaultMode == nil {
				value := int32(corev1.DownwardAPIVolumeSourceDefaultMode)
				volume.DownwardAPI.DefaultMode = &value
			}
			defaultDownwardAPIItemsForComparison(volume.DownwardAPI.Items)
		}
		if volume.Projected != nil {
			if volume.Projected.DefaultMode == nil {
				value := int32(corev1.ProjectedVolumeSourceDefaultMode)
				volume.Projected.DefaultMode = &value
			}
			for j := range volume.Projected.Sources {
				source := &volume.Projected.Sources[j]
				if source.DownwardAPI != nil {
					defaultDownwardAPIItemsForComparison(source.DownwardAPI.Items)
				}
				if source.ServiceAccountToken != nil && source.ServiceAccountToken.ExpirationSeconds == nil {
					value := int64(3600)
					source.ServiceAccountToken.ExpirationSeconds = &value
				}
			}
		}
	}
}

func defaultDownwardAPIItemsForComparison(items []corev1.DownwardAPIVolumeFile) {
	for i := range items {
		if items[i].FieldRef != nil && items[i].FieldRef.APIVersion == "" {
			items[i].FieldRef.APIVersion = "v1"
		}
	}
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
		for j := range container.Env {
			if source := container.Env[j].ValueFrom; source != nil {
				if source.FieldRef != nil && source.FieldRef.APIVersion == "" {
					source.FieldRef.APIVersion = "v1"
				}
				if source.FileKeyRef != nil && source.FileKeyRef.Optional == nil {
					value := false
					source.FileKeyRef.Optional = &value
				}
			}
		}
		defaultProbeForComparison(container.LivenessProbe)
		defaultProbeForComparison(container.ReadinessProbe)
		defaultProbeForComparison(container.StartupProbe)
		defaultLifecycleForComparison(container.Lifecycle)
	}
}

func defaultImagePullPolicy(image string) corev1.PullPolicy {
	name := image
	if slash := strings.LastIndex(name, "/"); slash >= 0 {
		name = name[slash+1:]
	}
	if strings.Contains(name, "@") {
		return corev1.PullIfNotPresent
	}
	if colon := strings.LastIndex(name, ":"); colon >= 0 {
		if name[colon+1:] == "latest" {
			return corev1.PullAlways
		}
		return corev1.PullIfNotPresent
	}
	return corev1.PullAlways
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
	defaultHTTPGetForComparison(probe.HTTPGet)
	if probe.GRPC != nil && probe.GRPC.Service == nil {
		value := ""
		probe.GRPC.Service = &value
	}
}

func defaultLifecycleForComparison(lifecycle *corev1.Lifecycle) {
	if lifecycle == nil {
		return
	}
	if lifecycle.PostStart != nil {
		defaultHTTPGetForComparison(lifecycle.PostStart.HTTPGet)
	}
	if lifecycle.PreStop != nil {
		defaultHTTPGetForComparison(lifecycle.PreStop.HTTPGet)
	}
}

func defaultHTTPGetForComparison(action *corev1.HTTPGetAction) {
	if action == nil {
		return
	}
	if action.Path == "" {
		action.Path = "/"
	}
	if action.Scheme == "" {
		action.Scheme = corev1.URISchemeHTTP
	}
}

// deploymentChangedFields compares only fields produced by the CR render.
// Controller ownership is repaired by the same patch but deliberately omitted
// because it is not a CR spec change and must not emit a render event.
func deploymentChangedFields(current, desired *appsv1.Deployment) ([]string, bool) {
	fields := make([]string, 0, 10)
	if !equality.Semantic.DeepEqual(current.Labels, desired.Labels) {
		fields = append(fields, "metadata.labels")
	}
	if !equality.Semantic.DeepEqual(current.Annotations, desired.Annotations) {
		fields = append(fields, "metadata.annotations")
	}

	currentSpec := &current.Spec
	desiredSpec := &desired.Spec
	if !equality.Semantic.DeepEqual(currentSpec.Replicas, desiredSpec.Replicas) {
		fields = append(fields, "spec.replicas")
	}
	templateChanged := !equality.Semantic.DeepEqual(currentSpec.Template, desiredSpec.Template)
	if templateChanged {
		fields = append(fields, "spec.template")
	}
	if !equality.Semantic.DeepEqual(currentSpec.Selector, desiredSpec.Selector) {
		fields = append(fields, "spec.selector")
	}
	if !equality.Semantic.DeepEqual(currentSpec.Strategy, desiredSpec.Strategy) {
		fields = append(fields, "spec.strategy")
	}
	if currentSpec.MinReadySeconds != desiredSpec.MinReadySeconds {
		fields = append(fields, "spec.minReadySeconds")
	}
	if !equality.Semantic.DeepEqual(currentSpec.RevisionHistoryLimit, desiredSpec.RevisionHistoryLimit) {
		fields = append(fields, "spec.revisionHistoryLimit")
	}
	if currentSpec.Paused != desiredSpec.Paused {
		fields = append(fields, "spec.paused")
	}
	if !equality.Semantic.DeepEqual(currentSpec.ProgressDeadlineSeconds, desiredSpec.ProgressDeadlineSeconds) {
		fields = append(fields, "spec.progressDeadlineSeconds")
	}
	return fields, templateChanged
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
