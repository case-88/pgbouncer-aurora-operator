// The two fixed Deployments, Services, and optional PDBs. This file owns the
// pure workload template merge/render/validation boundary; it never chooses a
// topology target or an agent upgrade step.
package apply

import (
	"context"
	"fmt"
	"sort"
	"strconv"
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

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// Fixed label keys. Service selectors use exactly these two labels and never
// change with topology or caller-owned template metadata.
const (
	LabelCluster = "pgbouncer-aurora.io/cluster"
	LabelRole    = "pgbouncer-aurora.io/role"

	defaultPgBouncerListenPort int32 = 6432
	pdbNameSuffix                    = "-pdb"

	externalDNSHostnameAnnotation = "external-dns.alpha.kubernetes.io/hostname"
	externalDNSTargetAnnotation   = "external-dns.alpha.kubernetes.io/target"
	externalDNSTTLAnnotation      = "external-dns.alpha.kubernetes.io/ttl"
)

var reservedVolumeNames = map[string]struct{}{
	"config":         {},
	"manager-secret": {},
	"user-secret":    {},
	"socket":         {},
}

var reservedContainerNames = map[string]struct{}{
	"pgbouncer":  {},
	"agent":      {},
	"agent-init": {},
}

func roleLabels(cr *v1alpha1.PgBouncerAurora, role string) map[string]string {
	return map[string]string{
		LabelCluster: cr.Name,
		LabelRole:    role,
	}
}

type workloadBundle struct {
	roles []roleWorkload
}

type roleWorkload struct {
	role       string
	deployment *appsv1.Deployment
	service    *corev1.Service
	pdb        *policyv1.PodDisruptionBudget
}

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
		if err := ensureDeployment(ctx, c, cr, role.deployment); err != nil {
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

func renderWorkloadBundle(cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) (workloadBundle, error) {
	bundle := workloadBundle{roles: make([]roleWorkload, 0, 2)}
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		workload := effectiveWorkload(cr, role)
		if err := validateWorkload(workload, role); err != nil {
			return workloadBundle{}, fmt.Errorf("invalid %s workload template: %w", role, err)
		}
		listenPort, err := listenPortForRole(cr, role)
		if err != nil {
			return workloadBundle{}, fmt.Errorf("invalid %s PgBouncer listen port: %w", role, err)
		}
		serviceSpec := serviceSpecForRole(cr, role)
		if err := validateServiceSpec(serviceSpec, listenPort, role); err != nil {
			return workloadBundle{}, err
		}

		intent := workloadIntent(plan, role)
		deployment, err := renderDeployment(cr, role, intent, workload, listenPort)
		if err != nil {
			return workloadBundle{}, err
		}
		service, err := renderService(cr, role, serviceSpec, listenPort)
		if err != nil {
			return workloadBundle{}, err
		}
		bundle.roles = append(bundle.roles, roleWorkload{
			role:       role,
			deployment: deployment,
			service:    service,
			pdb:        renderPDB(cr, role, workload.PodDisruptionBudget),
		})
	}
	return bundle, nil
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
		intent := workloadIntent(plan, role)
		changed := setContainerImage(current.Spec.Template.Spec.InitContainers, "agent-init", intent.AgentInitImage)
		changed = setContainerImage(current.Spec.Template.Spec.Containers, "agent", intent.AgentSidecarImage) || changed
		if changed {
			if err := c.Update(ctx, current); err != nil {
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

// RoleReplicas resolves one role's replica count: role override first, then
// the common count, then one. Invalid explicit values are rejected before
// apply by renderWorkloadBundle.
func RoleReplicas(cr *v1alpha1.PgBouncerAurora, role string) int32 {
	workload := effectiveWorkload(cr, role)
	if workload.Replicas != nil {
		return *workload.Replicas
	}
	return 1
}

func effectiveWorkload(cr *v1alpha1.PgBouncerAurora, role string) v1alpha1.WorkloadSpec {
	override := cr.Spec.PgBouncer.Writer.WorkloadSpec
	if role == contract.RoleReader {
		override = cr.Spec.PgBouncer.Reader.WorkloadSpec
	}
	return mergeWorkloads(cr.Spec.PgBouncer.WorkloadSpec, override)
}

func mergeWorkloads(common, override v1alpha1.WorkloadSpec) v1alpha1.WorkloadSpec {
	var out v1alpha1.WorkloadSpec
	common.DeepCopyInto(&out)
	if override.Replicas != nil {
		out.Replicas = copyInt32(override.Replicas)
	}
	out.DeploymentMetadata = mergeTemplateMetadata(out.DeploymentMetadata, override.DeploymentMetadata)
	out.PodMetadata = mergeTemplateMetadata(out.PodMetadata, override.PodMetadata)
	if override.Strategy != nil {
		out.Strategy = override.Strategy.DeepCopy()
	}
	if override.MinReadySeconds != nil {
		out.MinReadySeconds = copyInt32(override.MinReadySeconds)
	}
	if override.RevisionHistoryLimit != nil {
		out.RevisionHistoryLimit = copyInt32(override.RevisionHistoryLimit)
	}
	if override.ProgressDeadlineSeconds != nil {
		out.ProgressDeadlineSeconds = copyInt32(override.ProgressDeadlineSeconds)
	}
	if override.TerminationGracePeriodSeconds != nil {
		out.TerminationGracePeriodSeconds = copyInt64(override.TerminationGracePeriodSeconds)
	}
	if override.ServiceAccountName != "" {
		out.ServiceAccountName = override.ServiceAccountName
	}
	out.ImagePullSecrets = mergeImagePullSecrets(out.ImagePullSecrets, override.ImagePullSecrets)
	out.NodeSelector = mergeStringMap(out.NodeSelector, override.NodeSelector)
	if override.Affinity != nil {
		out.Affinity = override.Affinity.DeepCopy()
	}
	if len(override.Tolerations) > 0 {
		out.Tolerations = copyTolerations(override.Tolerations)
	}
	if len(override.TopologySpreadConstraints) > 0 {
		out.TopologySpreadConstraints = copyTopologySpreadConstraints(override.TopologySpreadConstraints)
	}
	if override.PriorityClassName != "" {
		out.PriorityClassName = override.PriorityClassName
	}
	if override.PreemptionPolicy != nil {
		out.PreemptionPolicy = copyPreemptionPolicy(override.PreemptionPolicy)
	}
	if override.RuntimeClassName != nil {
		out.RuntimeClassName = copyString(override.RuntimeClassName)
	}
	if override.SchedulerName != "" {
		out.SchedulerName = override.SchedulerName
	}
	if len(override.HostAliases) > 0 {
		out.HostAliases = copyHostAliases(override.HostAliases)
	}
	if override.DNSPolicy != "" {
		out.DNSPolicy = override.DNSPolicy
	}
	if override.DNSConfig != nil {
		out.DNSConfig = override.DNSConfig.DeepCopy()
	}
	if override.Hostname != "" {
		out.Hostname = override.Hostname
	}
	if override.Subdomain != "" {
		out.Subdomain = override.Subdomain
	}
	if len(override.ReadinessGates) > 0 {
		out.ReadinessGates = append([]corev1.PodReadinessGate(nil), override.ReadinessGates...)
	}
	if override.EnableServiceLinks != nil {
		out.EnableServiceLinks = copyBool(override.EnableServiceLinks)
	}
	if override.PodSecurityContext != nil {
		out.PodSecurityContext = override.PodSecurityContext.DeepCopy()
	}
	if override.ImagePullPolicy != "" {
		out.ImagePullPolicy = override.ImagePullPolicy
	}
	if len(override.Command) > 0 {
		out.Command = append([]string(nil), override.Command...)
	}
	if len(override.Args) > 0 {
		out.Args = append([]string(nil), override.Args...)
	}
	if override.WorkingDir != "" {
		out.WorkingDir = override.WorkingDir
	}
	if len(override.Env) > 0 {
		out.Env = copyEnv(override.Env)
	}
	if len(override.EnvFrom) > 0 {
		out.EnvFrom = copyEnvFrom(override.EnvFrom)
	}
	if resourceRequirementsSet(override.Resources) {
		override.Resources.DeepCopyInto(&out.Resources)
	}
	if override.ContainerSecurityContext != nil {
		out.ContainerSecurityContext = override.ContainerSecurityContext.DeepCopy()
	}
	if override.Lifecycle != nil {
		out.Lifecycle = override.Lifecycle.DeepCopy()
	}
	if override.LivenessProbe != nil {
		out.LivenessProbe = override.LivenessProbe.DeepCopy()
	}
	if override.ReadinessProbe != nil {
		out.ReadinessProbe = override.ReadinessProbe.DeepCopy()
	}
	if override.StartupProbe != nil {
		out.StartupProbe = override.StartupProbe.DeepCopy()
	}
	if len(override.VolumeMounts) > 0 {
		out.VolumeMounts = copyVolumeMounts(override.VolumeMounts)
	}
	out.ExtraInitContainers = mergeContainers(out.ExtraInitContainers, override.ExtraInitContainers)
	out.Sidecars = mergeContainers(out.Sidecars, override.Sidecars)
	out.Volumes = mergeVolumes(out.Volumes, override.Volumes)
	if override.PodDisruptionBudget != nil {
		out.PodDisruptionBudget = copyPDBSpec(override.PodDisruptionBudget)
	}
	return out
}

func mergeTemplateMetadata(common, override v1alpha1.TemplateMetadataSpec) v1alpha1.TemplateMetadataSpec {
	return v1alpha1.TemplateMetadataSpec{
		Labels:      mergeStringMap(common.Labels, override.Labels),
		Annotations: mergeStringMap(common.Annotations, override.Annotations),
	}
}

func resourceRequirementsSet(resources corev1.ResourceRequirements) bool {
	return len(resources.Requests) > 0 || len(resources.Limits) > 0 || len(resources.Claims) > 0
}

func mergeImagePullSecrets(common, override []corev1.LocalObjectReference) []corev1.LocalObjectReference {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := append([]corev1.LocalObjectReference(nil), common...)
	index := make(map[string]int, len(out))
	for i, secret := range out {
		index[secret.Name] = i
	}
	for _, secret := range override {
		if i, found := index[secret.Name]; found {
			out[i] = secret
			continue
		}
		index[secret.Name] = len(out)
		out = append(out, secret)
	}
	return out
}

func mergeContainers(common, override []corev1.Container) []corev1.Container {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := copyContainers(common)
	index := make(map[string]int, len(out))
	for i, container := range out {
		index[container.Name] = i
	}
	for _, container := range override {
		copy := container.DeepCopy()
		if i, found := index[container.Name]; found {
			out[i] = *copy
			continue
		}
		index[container.Name] = len(out)
		out = append(out, *copy)
	}
	return out
}

func mergeVolumes(common, override []corev1.Volume) []corev1.Volume {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := copyVolumes(common)
	index := make(map[string]int, len(out))
	for i, volume := range out {
		index[volume.Name] = i
	}
	for _, volume := range override {
		copy := volume.DeepCopy()
		if i, found := index[volume.Name]; found {
			out[i] = *copy
			continue
		}
		index[volume.Name] = len(out)
		out = append(out, *copy)
	}
	return out
}

func validateWorkload(workload v1alpha1.WorkloadSpec, role string) error {
	if workload.Replicas != nil && *workload.Replicas < 1 {
		return fmt.Errorf("replicas must be at least one")
	}
	if workload.TerminationGracePeriodSeconds != nil && *workload.TerminationGracePeriodSeconds < 0 {
		return fmt.Errorf("terminationGracePeriodSeconds must not be negative")
	}
	if workload.Strategy != nil && workload.Strategy.Type != "" && workload.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType {
		return fmt.Errorf("strategy.type=%q is unsafe; only RollingUpdate is supported", workload.Strategy.Type)
	}
	if err := validateTemplateLabels(workload.DeploymentMetadata.Labels, "deploymentMetadata.labels"); err != nil {
		return err
	}
	if err := validateTemplateLabels(workload.PodMetadata.Labels, "podMetadata.labels"); err != nil {
		return err
	}
	if err := validateVolumes(workload.Volumes); err != nil {
		return err
	}
	if err := validateExtensionContainers(workload.ExtraInitContainers, workload.Sidecars, workload.Volumes); err != nil {
		return err
	}
	if err := validatePgBouncerMounts(workload.VolumeMounts, workload.Volumes); err != nil {
		return err
	}
	if err := validatePDB(workload.PodDisruptionBudget); err != nil {
		return err
	}
	return nil
}

func validateTemplateLabels(labels map[string]string, field string) error {
	for _, key := range []string{LabelCluster, LabelRole} {
		if _, found := labels[key]; found {
			return fmt.Errorf("%s cannot set operator-owned label %q", field, key)
		}
	}
	return nil
}

func validateVolumes(volumes []corev1.Volume) error {
	seen := make(map[string]bool, len(volumes))
	for _, volume := range volumes {
		if strings.TrimSpace(volume.Name) == "" {
			return fmt.Errorf("volume name is required")
		}
		if _, reserved := reservedVolumeNames[volume.Name]; reserved {
			return fmt.Errorf("volume %q is operator-owned", volume.Name)
		}
		if seen[volume.Name] {
			return fmt.Errorf("volume %q is duplicated", volume.Name)
		}
		seen[volume.Name] = true
	}
	return nil
}

func validateExtensionContainers(extraInit, sidecars []corev1.Container, volumes []corev1.Volume) error {
	seen := make(map[string]bool, len(extraInit)+len(sidecars))
	availableVolumes := userVolumeSet(volumes)
	for _, group := range [][]corev1.Container{extraInit, sidecars} {
		for _, container := range group {
			if strings.TrimSpace(container.Name) == "" {
				return fmt.Errorf("extra container name is required")
			}
			if _, reserved := reservedContainerNames[container.Name]; reserved {
				return fmt.Errorf("container %q is operator-owned", container.Name)
			}
			if seen[container.Name] {
				return fmt.Errorf("extra container %q is duplicated", container.Name)
			}
			seen[container.Name] = true
			for _, mount := range container.VolumeMounts {
				if strings.TrimSpace(mount.Name) == "" || strings.TrimSpace(mount.MountPath) == "" {
					return fmt.Errorf("extra container %q has an incomplete volume mount", container.Name)
				}
				if _, reserved := reservedVolumeNames[mount.Name]; reserved {
					return fmt.Errorf("extra container %q cannot mount operator-owned volume %q", container.Name, mount.Name)
				}
				if !availableVolumes[mount.Name] {
					return fmt.Errorf("extra container %q mounts undefined volume %q", container.Name, mount.Name)
				}
			}
		}
	}
	return nil
}

func validatePgBouncerMounts(mounts []corev1.VolumeMount, volumes []corev1.Volume) error {
	protected := []string{"/etc/pgbouncer", contract.SecretMountManager, contract.SecretMountUser, contract.SocketDir}
	availableVolumes := userVolumeSet(volumes)
	for _, mount := range mounts {
		if strings.TrimSpace(mount.Name) == "" || strings.TrimSpace(mount.MountPath) == "" {
			return fmt.Errorf("pgbouncer.volumeMounts has an incomplete volume mount")
		}
		if _, reserved := reservedVolumeNames[mount.Name]; reserved {
			return fmt.Errorf("pgbouncer.volumeMounts cannot mount operator-owned volume %q", mount.Name)
		}
		if !availableVolumes[mount.Name] {
			return fmt.Errorf("pgbouncer.volumeMounts references undefined volume %q", mount.Name)
		}
		for _, path := range protected {
			if mountPathOverlaps(mount.MountPath, path) {
				return fmt.Errorf("pgbouncer.volumeMounts path %q overlaps operator-owned path %q", mount.MountPath, path)
			}
		}
	}
	return nil
}

func userVolumeSet(volumes []corev1.Volume) map[string]bool {
	set := make(map[string]bool, len(volumes))
	for _, volume := range volumes {
		set[volume.Name] = true
	}
	return set
}

func mountPathOverlaps(left, right string) bool {
	left = strings.TrimSuffix(strings.TrimSpace(left), "/")
	right = strings.TrimSuffix(strings.TrimSpace(right), "/")
	if left == "" || right == "" {
		return false
	}
	return left == right || strings.HasPrefix(left, right+"/") || strings.HasPrefix(right, left+"/")
}

func validatePDB(pdb *v1alpha1.PodDisruptionBudgetSpec) error {
	if pdb == nil {
		return nil
	}
	if (pdb.MinAvailable == nil) == (pdb.MaxUnavailable == nil) {
		return fmt.Errorf("podDisruptionBudget requires exactly one of minAvailable or maxUnavailable")
	}
	if pdb.UnhealthyPodEvictionPolicy != nil {
		value := string(*pdb.UnhealthyPodEvictionPolicy)
		if value != "IfHealthyBudget" && value != "AlwaysAllow" {
			return fmt.Errorf("podDisruptionBudget.unhealthyPodEvictionPolicy=%q is invalid", value)
		}
	}
	return nil
}

func listenPortForRole(cr *v1alpha1.PgBouncerAurora, role string) (int32, error) {
	value := strings.TrimSpace(cr.Spec.PgBouncer.ConfigForRole(role).PgBouncer["listen_port"])
	if value == "" {
		return defaultPgBouncerListenPort, nil
	}
	port, err := strconv.ParseInt(value, 10, 32)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("listen_port=%q must be an integer from 1 to 65535", value)
	}
	return int32(port), nil
}

func renderDeployment(cr *v1alpha1.PgBouncerAurora, role string, intent control.RoleWorkloadIntent, workload v1alpha1.WorkloadSpec, listenPort int32) (*appsv1.Deployment, error) {
	labels := roleLabels(cr, role)
	podLabels := mergeStringMap(labels, workload.PodMetadata.Labels)
	deploymentLabels := mergeStringMap(labels, workload.DeploymentMetadata.Labels)
	replicas := RoleReplicas(cr, role)

	configVolume := corev1.Volume{
		Name:         "config",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	// The two Secrets are mounted rather than fetched through the Kubernetes
	// API by every Pod. Kubelet keeps the files current and the agent reads the
	// local flat-key files.
	managerVolume := corev1.Volume{
		Name:         "manager-secret",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: cr.Spec.Secrets.Manager}},
	}
	userVolume := corev1.Volume{
		Name:         "user-secret",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: cr.Spec.Secrets.User}},
	}
	socketVolume := corev1.Volume{
		Name:         "socket",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	configMount := corev1.VolumeMount{Name: "config", MountPath: "/etc/pgbouncer"}
	managerMount := corev1.VolumeMount{Name: "manager-secret", MountPath: contract.SecretMountManager, ReadOnly: true}
	userMount := corev1.VolumeMount{Name: "user-secret", MountPath: contract.SecretMountUser, ReadOnly: true}
	socketMount := corev1.VolumeMount{Name: "socket", MountPath: contract.SocketDir}
	podEnv := []corev1.EnvVar{
		{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
		{Name: "ROLE", Value: role},
		{Name: "DESIRED_CONFIGMAP", Value: RoleName(cr, role)},
	}

	init := corev1.Container{
		Name:            "agent-init",
		Image:           intent.AgentInitImage,
		ImagePullPolicy: cr.Spec.Agent.ImagePullPolicy,
		Args:            []string{"--init"},
		Env:             copyEnv(podEnv),
		Resources:       copyResources(cr.Spec.Agent.Resources),
		SecurityContext: operatorAgentSecurityContext(),
		VolumeMounts:    []corev1.VolumeMount{configMount, managerMount, userMount},
	}
	agent := corev1.Container{
		Name:            "agent",
		Image:           intent.AgentSidecarImage,
		ImagePullPolicy: cr.Spec.Agent.ImagePullPolicy,
		Env:             copyEnv(podEnv),
		Resources:       copyResources(cr.Spec.Agent.Resources),
		SecurityContext: operatorAgentSecurityContext(),
		VolumeMounts:    []corev1.VolumeMount{configMount, managerMount, userMount, socketMount},
	}

	initContainers := mergeContainers(workload.ExtraInitContainers, []corev1.Container{init})
	containers := []corev1.Container{renderPgBouncerContainer(cr, workload, listenPort, configMount, socketMount), agent}
	containers = append(containers, copyContainers(workload.Sidecars)...)
	volumes := append(copyVolumes(workload.Volumes), configVolume, managerVolume, userVolume, socketVolume)
	strategy := deploymentStrategy(workload.Strategy)
	minReadySeconds := int32(0)
	if workload.MinReadySeconds != nil {
		minReadySeconds = *workload.MinReadySeconds
	}
	podSpec := corev1.PodSpec{
		ServiceAccountName:            workload.ServiceAccountName,
		TerminationGracePeriodSeconds: copyInt64(workload.TerminationGracePeriodSeconds),
		ImagePullSecrets:              append([]corev1.LocalObjectReference(nil), workload.ImagePullSecrets...),
		NodeSelector:                  copyStringMap(workload.NodeSelector),
		Affinity:                      copyAffinity(workload.Affinity),
		Tolerations:                   copyTolerations(workload.Tolerations),
		TopologySpreadConstraints:     copyTopologySpreadConstraints(workload.TopologySpreadConstraints),
		PriorityClassName:             workload.PriorityClassName,
		PreemptionPolicy:              copyPreemptionPolicy(workload.PreemptionPolicy),
		RuntimeClassName:              copyString(workload.RuntimeClassName),
		SchedulerName:                 workload.SchedulerName,
		HostAliases:                   copyHostAliases(workload.HostAliases),
		DNSPolicy:                     workload.DNSPolicy,
		DNSConfig:                     copyDNSConfig(workload.DNSConfig),
		Hostname:                      workload.Hostname,
		Subdomain:                     workload.Subdomain,
		ReadinessGates:                append([]corev1.PodReadinessGate(nil), workload.ReadinessGates...),
		EnableServiceLinks:            copyBool(workload.EnableServiceLinks),
		SecurityContext:               copyPodSecurityContext(workload.PodSecurityContext),
		RestartPolicy:                 corev1.RestartPolicyAlways,
		Volumes:                       volumes,
		InitContainers:                initContainers,
		Containers:                    containers,
	}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   cr.Namespace,
			Name:        RoleName(cr, role),
			Labels:      deploymentLabels,
			Annotations: copyStringMap(workload.DeploymentMetadata.Annotations),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas:                &replicas,
			Selector:                &metav1.LabelSelector{MatchLabels: labels},
			Strategy:                strategy,
			MinReadySeconds:         minReadySeconds,
			RevisionHistoryLimit:    copyInt32(workload.RevisionHistoryLimit),
			ProgressDeadlineSeconds: copyInt32(workload.ProgressDeadlineSeconds),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels, Annotations: copyStringMap(workload.PodMetadata.Annotations)},
				Spec:       podSpec,
			},
		},
	}, nil
}

func deploymentStrategy(spec *appsv1.DeploymentStrategy) appsv1.DeploymentStrategy {
	if spec == nil {
		return appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType}
	}
	out := *spec.DeepCopy()
	if out.Type == "" {
		out.Type = appsv1.RollingUpdateDeploymentStrategyType
	}
	return out
}

func renderPgBouncerContainer(cr *v1alpha1.PgBouncerAurora, spec v1alpha1.WorkloadSpec, listenPort int32, configMount, socketMount corev1.VolumeMount) corev1.Container {
	readiness := tcpProbe(listenPort)
	if spec.ReadinessProbe != nil {
		readiness = spec.ReadinessProbe.DeepCopy()
	}
	liveness := tcpProbe(listenPort)
	if spec.LivenessProbe != nil {
		liveness = spec.LivenessProbe.DeepCopy()
	}
	mounts := append([]corev1.VolumeMount{configMount, socketMount}, copyVolumeMounts(spec.VolumeMounts)...)
	return corev1.Container{
		Name:            "pgbouncer",
		Image:           cr.Spec.PgBouncer.Image,
		ImagePullPolicy: spec.ImagePullPolicy,
		Command:         append([]string(nil), spec.Command...),
		Args:            append([]string(nil), spec.Args...),
		WorkingDir:      spec.WorkingDir,
		Env:             copyEnv(spec.Env),
		EnvFrom:         copyEnvFrom(spec.EnvFrom),
		Ports: []corev1.ContainerPort{{
			Name:          "pgbouncer",
			ContainerPort: listenPort,
			Protocol:      corev1.ProtocolTCP,
		}},
		Resources:       copyResources(spec.Resources),
		SecurityContext: copySecurityContext(spec.ContainerSecurityContext),
		Lifecycle:       copyLifecycle(spec.Lifecycle),
		LivenessProbe:   liveness,
		ReadinessProbe:  readiness,
		StartupProbe:    copyProbe(spec.StartupProbe),
		VolumeMounts:    mounts,
	}
}

func tcpProbe(port int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(port)}},
		InitialDelaySeconds: 5,
		TimeoutSeconds:      3,
		PeriodSeconds:       10,
	}
}

func serviceSpecForRole(cr *v1alpha1.PgBouncerAurora, role string) v1alpha1.ServiceSpec {
	if role == contract.RoleReader {
		return cr.Spec.Services.Reader
	}
	return cr.Spec.Services.Writer
}

func validateServiceSpec(spec v1alpha1.ServiceSpec, listenPort int32, role string) error {
	if err := validateTemplateLabels(spec.Labels, fmt.Sprintf("services.%s.labels", role)); err != nil {
		return err
	}
	serviceType := normalizedServiceType(spec.Type)
	if serviceType != corev1.ServiceTypeClusterIP && serviceType != corev1.ServiceTypeNodePort && serviceType != corev1.ServiceTypeLoadBalancer {
		return fmt.Errorf("invalid %s Service template: type %q is unsupported; ExternalName is not a PgBouncer data plane", role, serviceType)
	}
	port := listenPort
	if spec.Port != nil {
		port = *spec.Port
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid %s Service template: port must be from 1 to 65535", role)
	}
	if spec.Protocol != "" && spec.Protocol != corev1.ProtocolTCP {
		return fmt.Errorf("invalid %s Service template: protocol %q is unsupported; PgBouncer requires TCP", role, spec.Protocol)
	}
	if spec.NodePort != nil && serviceType != corev1.ServiceTypeNodePort && serviceType != corev1.ServiceTypeLoadBalancer {
		return fmt.Errorf("invalid %s Service template: nodePort requires NodePort or LoadBalancer type", role)
	}
	if spec.SessionAffinityConfig != nil && spec.SessionAffinity != corev1.ServiceAffinityClientIP {
		return fmt.Errorf("invalid %s Service template: sessionAffinityConfig requires sessionAffinity=ClientIP", role)
	}
	if spec.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal && serviceType != corev1.ServiceTypeNodePort && serviceType != corev1.ServiceTypeLoadBalancer {
		return fmt.Errorf("invalid %s Service template: externalTrafficPolicy=Local requires NodePort or LoadBalancer type", role)
	}
	if spec.LoadBalancerClass != nil || len(spec.LoadBalancerSourceRanges) > 0 || spec.AllocateLoadBalancerNodePorts != nil {
		if serviceType != corev1.ServiceTypeLoadBalancer {
			return fmt.Errorf("invalid %s Service template: load balancer fields require LoadBalancer type", role)
		}
	}
	if spec.HealthCheckNodePort != nil && (serviceType != corev1.ServiceTypeLoadBalancer || spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal) {
		return fmt.Errorf("invalid %s Service template: healthCheckNodePort requires LoadBalancer with externalTrafficPolicy=Local", role)
	}
	if _, err := externalDNSAnnotations(spec.ExternalDNS); err != nil {
		return fmt.Errorf("invalid %s Service template: %w", role, err)
	}
	if err := validateExternalDNSAnnotationConflicts(spec.Annotations, spec.ExternalDNS); err != nil {
		return fmt.Errorf("invalid %s Service template: %w", role, err)
	}
	return nil
}

func renderService(cr *v1alpha1.PgBouncerAurora, role string, spec v1alpha1.ServiceSpec, listenPort int32) (*corev1.Service, error) {
	labels := mergeStringMap(roleLabels(cr, role), spec.Labels)
	annotations, err := mergeExternalDNSAnnotations(spec.Annotations, spec.ExternalDNS)
	if err != nil {
		return nil, err
	}
	port := listenPort
	if spec.Port != nil {
		port = *spec.Port
	}
	protocol := spec.Protocol
	if protocol == "" {
		protocol = corev1.ProtocolTCP
	}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: RoleName(cr, role), Labels: labels, Annotations: annotations},
		Spec: corev1.ServiceSpec{
			Type:                          normalizedServiceType(spec.Type),
			Selector:                      roleLabels(cr, role),
			SessionAffinity:               normalizedSessionAffinity(spec.SessionAffinity),
			SessionAffinityConfig:         copySessionAffinityConfig(spec.SessionAffinityConfig),
			InternalTrafficPolicy:         copyInternalTrafficPolicy(spec.InternalTrafficPolicy),
			ExternalTrafficPolicy:         normalizedExternalTrafficPolicy(spec.ExternalTrafficPolicy),
			LoadBalancerClass:             copyString(spec.LoadBalancerClass),
			LoadBalancerSourceRanges:      append([]string(nil), spec.LoadBalancerSourceRanges...),
			AllocateLoadBalancerNodePorts: copyBool(spec.AllocateLoadBalancerNodePorts),
			HealthCheckNodePort:           dereferenceInt32(spec.HealthCheckNodePort),
			ExternalIPs:                   append([]string(nil), spec.ExternalIPs...),
			IPFamilyPolicy:                copyIPFamilyPolicy(spec.IPFamilyPolicy),
			IPFamilies:                    append([]corev1.IPFamily(nil), spec.IPFamilies...),
			Ports: []corev1.ServicePort{{
				Name:        "pgbouncer",
				Protocol:    protocol,
				Port:        port,
				TargetPort:  intstr.FromString("pgbouncer"),
				AppProtocol: copyString(spec.AppProtocol),
				NodePort:    dereferenceInt32(spec.NodePort),
			}},
		},
	}
	return service, nil
}

func normalizedServiceType(value corev1.ServiceType) corev1.ServiceType {
	if value == "" {
		return corev1.ServiceTypeClusterIP
	}
	return value
}

func normalizedSessionAffinity(value corev1.ServiceAffinity) corev1.ServiceAffinity {
	if value == "" {
		return corev1.ServiceAffinityNone
	}
	return value
}

func normalizedExternalTrafficPolicy(value corev1.ServiceExternalTrafficPolicy) corev1.ServiceExternalTrafficPolicy {
	if value == "" {
		return corev1.ServiceExternalTrafficPolicyCluster
	}
	return value
}

func externalDNSAnnotations(spec *v1alpha1.ExternalDNSSpec) (map[string]string, error) {
	if spec == nil {
		return nil, nil
	}
	hostnames := make([]string, 0, len(spec.Hostnames))
	seen := make(map[string]bool, len(spec.Hostnames))
	for _, hostname := range spec.Hostnames {
		hostname = strings.TrimSpace(hostname)
		if hostname == "" {
			return nil, fmt.Errorf("externalDNS.hostnames must not contain an empty value")
		}
		if !seen[hostname] {
			seen[hostname] = true
			hostnames = append(hostnames, hostname)
		}
	}
	if len(hostnames) == 0 {
		return nil, fmt.Errorf("externalDNS.hostnames is required when externalDNS is set")
	}
	sort.Strings(hostnames)
	annotations := map[string]string{externalDNSHostnameAnnotation: strings.Join(hostnames, ",")}
	if target := strings.TrimSpace(spec.Target); target != "" {
		annotations[externalDNSTargetAnnotation] = target
	}
	if spec.TTL != nil {
		if *spec.TTL < 1 {
			return nil, fmt.Errorf("externalDNS.ttl must be positive")
		}
		annotations[externalDNSTTLAnnotation] = strconv.FormatInt(*spec.TTL, 10)
	}
	return annotations, nil
}

func validateExternalDNSAnnotationConflicts(annotations map[string]string, externalDNS *v1alpha1.ExternalDNSSpec) error {
	generated, err := externalDNSAnnotations(externalDNS)
	if err != nil {
		return err
	}
	for key, value := range generated {
		if current, found := annotations[key]; found && current != value {
			return fmt.Errorf("annotations[%q]=%q conflicts with externalDNS value %q", key, current, value)
		}
	}
	return nil
}

func mergeExternalDNSAnnotations(user map[string]string, externalDNS *v1alpha1.ExternalDNSSpec) (map[string]string, error) {
	annotations := copyStringMap(user)
	generated, err := externalDNSAnnotations(externalDNS)
	if err != nil {
		return nil, err
	}
	for key, value := range generated {
		if current, found := annotations[key]; found && current != value {
			return nil, fmt.Errorf("annotations[%q]=%q conflicts with externalDNS value %q", key, current, value)
		}
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[key] = value
	}
	return annotations, nil
}

func renderPDB(cr *v1alpha1.PgBouncerAurora, role string, spec *v1alpha1.PodDisruptionBudgetSpec) *policyv1.PodDisruptionBudget {
	if spec == nil {
		return nil
	}
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: pdbName(cr, role), Labels: roleLabels(cr, role)},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable:               copyIntOrString(spec.MinAvailable),
			MaxUnavailable:             copyIntOrString(spec.MaxUnavailable),
			UnhealthyPodEvictionPolicy: copyUnhealthyPodEvictionPolicy(spec.UnhealthyPodEvictionPolicy),
			Selector:                   &metav1.LabelSelector{MatchLabels: roleLabels(cr, role)},
		},
	}
}

func pdbName(cr *v1alpha1.PgBouncerAurora, role string) string {
	return RoleName(cr, role) + pdbNameSuffix
}

func ensureDeployment(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, desired *appsv1.Deployment) error {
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
	ownerChanged, err := reconcileControllerReference(cr, c.Scheme(), current)
	if err != nil {
		return fmt.Errorf("own deployment %s: %w", desired.Name, err)
	}
	if equality.Semantic.DeepDerivative(desired.Spec, current.Spec) && metadataEqual(current.ObjectMeta, desired.ObjectMeta) && !ownerChanged {
		return nil
	}
	current.Spec = desired.Spec
	current.Labels = copyStringMap(desired.Labels)
	current.Annotations = copyStringMap(desired.Annotations)
	current.OwnerReferences = append([]metav1.OwnerReference(nil), desired.OwnerReferences...)
	if err := c.Update(ctx, current); err != nil {
		return fmt.Errorf("update deployment %s: %w", desired.Name, err)
	}
	return nil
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

func mergeStringMap(common, override map[string]string) map[string]string {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(common)+len(override))
	for key, value := range common {
		out[key] = value
	}
	for key, value := range override {
		out[key] = value
	}
	return out
}

func copyStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func copyContainers(in []corev1.Container) []corev1.Container {
	if in == nil {
		return nil
	}
	out := make([]corev1.Container, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyVolumes(in []corev1.Volume) []corev1.Volume {
	if in == nil {
		return nil
	}
	out := make([]corev1.Volume, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyTolerations(in []corev1.Toleration) []corev1.Toleration {
	if in == nil {
		return nil
	}
	out := make([]corev1.Toleration, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyTopologySpreadConstraints(in []corev1.TopologySpreadConstraint) []corev1.TopologySpreadConstraint {
	if in == nil {
		return nil
	}
	out := make([]corev1.TopologySpreadConstraint, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyHostAliases(in []corev1.HostAlias) []corev1.HostAlias {
	if in == nil {
		return nil
	}
	out := make([]corev1.HostAlias, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyEnv(in []corev1.EnvVar) []corev1.EnvVar {
	if in == nil {
		return nil
	}
	out := make([]corev1.EnvVar, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyEnvFrom(in []corev1.EnvFromSource) []corev1.EnvFromSource {
	if in == nil {
		return nil
	}
	out := make([]corev1.EnvFromSource, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyVolumeMounts(in []corev1.VolumeMount) []corev1.VolumeMount {
	if in == nil {
		return nil
	}
	out := make([]corev1.VolumeMount, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyResources(in corev1.ResourceRequirements) corev1.ResourceRequirements {
	var out corev1.ResourceRequirements
	in.DeepCopyInto(&out)
	return out
}

func copyAffinity(in *corev1.Affinity) *corev1.Affinity {
	if in == nil {
		return nil
	}
	return in.DeepCopy()
}

func copySecurityContext(in *corev1.SecurityContext) *corev1.SecurityContext {
	if in == nil {
		return nil
	}
	return in.DeepCopy()
}

// operatorAgentSecurityContext is fixed because the two agent containers are
// implementation details of the operator, not caller-provided workloads.
func operatorAgentSecurityContext() *corev1.SecurityContext {
	no := false
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: &no,
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{corev1.Capability("ALL")},
		},
	}
}

func copyPodSecurityContext(in *corev1.PodSecurityContext) *corev1.PodSecurityContext {
	if in == nil {
		return nil
	}
	return in.DeepCopy()
}

func copyDNSConfig(in *corev1.PodDNSConfig) *corev1.PodDNSConfig {
	if in == nil {
		return nil
	}
	return in.DeepCopy()
}

func copyLifecycle(in *corev1.Lifecycle) *corev1.Lifecycle {
	if in == nil {
		return nil
	}
	return in.DeepCopy()
}

func copyProbe(in *corev1.Probe) *corev1.Probe {
	if in == nil {
		return nil
	}
	return in.DeepCopy()
}

func copySessionAffinityConfig(in *corev1.SessionAffinityConfig) *corev1.SessionAffinityConfig {
	if in == nil {
		return nil
	}
	return in.DeepCopy()
}

func copyInt32(in *int32) *int32 {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyInt64(in *int64) *int64 {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyBool(in *bool) *bool {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyString(in *string) *string {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyPreemptionPolicy(in *corev1.PreemptionPolicy) *corev1.PreemptionPolicy {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyInternalTrafficPolicy(in *corev1.ServiceInternalTrafficPolicy) *corev1.ServiceInternalTrafficPolicy {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyIPFamilyPolicy(in *corev1.IPFamilyPolicy) *corev1.IPFamilyPolicy {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyIntOrString(in *intstr.IntOrString) *intstr.IntOrString {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyUnhealthyPodEvictionPolicy(in *policyv1.UnhealthyPodEvictionPolicyType) *policyv1.UnhealthyPodEvictionPolicyType {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyPDBSpec(in *v1alpha1.PodDisruptionBudgetSpec) *v1alpha1.PodDisruptionBudgetSpec {
	if in == nil {
		return nil
	}
	out := new(v1alpha1.PodDisruptionBudgetSpec)
	in.DeepCopyInto(out)
	return out
}

func dereferenceInt32(in *int32) int32 {
	if in == nil {
		return 0
	}
	return *in
}
