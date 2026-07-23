// Pure Deployment rendering and workload template merge.
package apply

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// Fixed label keys. Service selectors use exactly these two labels and never
// change with topology or caller-owned template metadata.
const (
	LabelCluster = "pgbouncer-aurora.io/cluster"
	LabelRole    = "pgbouncer-aurora.io/role"
)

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

func renderWorkloadBundle(cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) (workloadBundle, error) {
	runtimeSettings, err := validatePgBouncerConfig(cr)
	if err != nil {
		return workloadBundle{}, err
	}
	agentLogFormat, err := logging.ParseFormat(string(cr.Spec.Agent.LogFormat))
	if err != nil {
		return workloadBundle{}, fmt.Errorf("invalid agent log format: %w", err)
	}
	bundle := workloadBundle{roles: make([]roleWorkload, 0, 2)}
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		workload := effectiveWorkload(cr, role)
		if err := validateWorkload(workload, role, runtimeSettings.SocketDir); err != nil {
			return workloadBundle{}, fmt.Errorf("invalid %s workload template: %w", role, err)
		}
		serviceSpec := serviceSpecForRole(cr, role)
		if err := validateServiceSpec(serviceSpec, runtimeSettings.ListenPort, role); err != nil {
			return workloadBundle{}, err
		}

		intent := workloadIntent(plan, role)
		deployment, err := renderDeployment(cr, role, intent, workload, runtimeSettings, agentLogFormat)
		if err != nil {
			return workloadBundle{}, err
		}
		service, err := renderService(cr, role, serviceSpec, runtimeSettings.ListenPort)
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
	override := cr.Spec.PgBouncer.Writer
	if role == contract.RoleReader {
		override = cr.Spec.PgBouncer.Reader
	}
	return mergeWorkloads(cr.Spec.PgBouncer.WorkloadSpec, override)
}

func mergeWorkloads(common v1alpha1.WorkloadSpec, override v1alpha1.RoleOverrideSpec) v1alpha1.WorkloadSpec {
	var out v1alpha1.WorkloadSpec
	common.DeepCopyInto(&out)
	if override.Replicas != nil {
		out.Replicas = clonePtr(override.Replicas)
	}
	out.DeploymentMetadata = mergeTemplateMetadata(out.DeploymentMetadata, override.DeploymentMetadata)
	out.PodMetadata = mergeTemplateMetadata(out.PodMetadata, override.PodMetadata)
	out.NodeSelector = mergeStringMap(out.NodeSelector, override.NodeSelector)
	if override.Affinity != nil {
		out.Affinity = override.Affinity.DeepCopy()
	}
	if len(override.Tolerations) > 0 {
		out.Tolerations = copySlice(override.Tolerations, (*corev1.Toleration).DeepCopyInto)
	}
	if len(override.TopologySpreadConstraints) > 0 {
		out.TopologySpreadConstraints = copySlice(override.TopologySpreadConstraints, (*corev1.TopologySpreadConstraint).DeepCopyInto)
	}
	if resourceRequirementsSet(override.Resources) {
		override.Resources.DeepCopyInto(&out.Resources)
	}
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

func mergeContainers(common, override []corev1.Container) []corev1.Container {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := copySlice(common, (*corev1.Container).DeepCopyInto)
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

func renderDeployment(cr *v1alpha1.PgBouncerAurora, role string, intent control.RoleWorkloadIntent, workload v1alpha1.WorkloadSpec, runtimeSettings contract.RuntimeSettings, agentLogFormat logging.Format) (*appsv1.Deployment, error) {
	listenPort := runtimeSettings.ListenPort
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
	socketMount := corev1.VolumeMount{Name: "socket", MountPath: runtimeSettings.SocketDir}
	podEnv := []corev1.EnvVar{
		{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
		{Name: "ROLE", Value: role},
		{Name: "DESIRED_CONFIGMAP", Value: RoleName(cr, role)},
	}
	adminPortArg := fmt.Sprintf("--admin-port=%d", listenPort)
	adminSocketArg := "--admin-socket-dir=" + runtimeSettings.SocketDir
	logFormatArg := "--log-format=" + string(agentLogFormat)

	init := corev1.Container{
		Name:            "agent-init",
		Image:           intent.AgentInitImage,
		ImagePullPolicy: cr.Spec.Agent.ImagePullPolicy,
		Command:         []string{"/agent"},
		Args:            []string{"--init", adminPortArg, adminSocketArg, logFormatArg},
		Env:             copySlice(podEnv, (*corev1.EnvVar).DeepCopyInto),
		Resources:       copyResources(cr.Spec.Agent.Resources),
		SecurityContext: operatorAgentSecurityContext(),
		VolumeMounts:    []corev1.VolumeMount{configMount, managerMount, userMount},
	}
	agent := corev1.Container{
		Name:            "agent",
		Image:           intent.AgentSidecarImage,
		ImagePullPolicy: cr.Spec.Agent.ImagePullPolicy,
		Command:         []string{"/agent"},
		Args:            []string{adminPortArg, adminSocketArg, logFormatArg},
		Env:             copySlice(podEnv, (*corev1.EnvVar).DeepCopyInto),
		Resources:       copyResources(cr.Spec.Agent.Resources),
		SecurityContext: operatorAgentSecurityContext(),
		VolumeMounts:    []corev1.VolumeMount{configMount, managerMount, userMount, socketMount},
	}

	initContainers := mergeContainers(workload.ExtraInitContainers, []corev1.Container{init})
	containers := []corev1.Container{renderPgBouncerContainer(cr, workload, listenPort, configMount, socketMount), agent}
	containers = append(containers, copySlice(workload.Sidecars, (*corev1.Container).DeepCopyInto)...)
	volumes := append(copySlice(workload.Volumes, (*corev1.Volume).DeepCopyInto), configVolume, managerVolume, userVolume, socketVolume)
	strategy := deploymentStrategy(workload.Strategy)
	minReadySeconds := int32(0)
	if workload.MinReadySeconds != nil {
		minReadySeconds = *workload.MinReadySeconds
	}
	podSpec := corev1.PodSpec{
		ServiceAccountName:            workload.ServiceAccountName,
		TerminationGracePeriodSeconds: clonePtr(workload.TerminationGracePeriodSeconds),
		ImagePullSecrets:              append([]corev1.LocalObjectReference(nil), workload.ImagePullSecrets...),
		NodeSelector:                  copyStringMap(workload.NodeSelector),
		Affinity:                      copyDeep(workload.Affinity, (*corev1.Affinity).DeepCopyInto),
		Tolerations:                   copySlice(workload.Tolerations, (*corev1.Toleration).DeepCopyInto),
		TopologySpreadConstraints:     copySlice(workload.TopologySpreadConstraints, (*corev1.TopologySpreadConstraint).DeepCopyInto),
		PriorityClassName:             workload.PriorityClassName,
		PreemptionPolicy:              clonePtr(workload.PreemptionPolicy),
		RuntimeClassName:              clonePtr(workload.RuntimeClassName),
		SchedulerName:                 workload.SchedulerName,
		HostAliases:                   copySlice(workload.HostAliases, (*corev1.HostAlias).DeepCopyInto),
		DNSPolicy:                     workload.DNSPolicy,
		DNSConfig:                     copyDeep(workload.DNSConfig, (*corev1.PodDNSConfig).DeepCopyInto),
		Hostname:                      workload.Hostname,
		Subdomain:                     workload.Subdomain,
		ReadinessGates:                append([]corev1.PodReadinessGate(nil), workload.ReadinessGates...),
		EnableServiceLinks:            clonePtr(workload.EnableServiceLinks),
		SecurityContext:               copyDeep(workload.PodSecurityContext, (*corev1.PodSecurityContext).DeepCopyInto),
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
			RevisionHistoryLimit:    clonePtr(workload.RevisionHistoryLimit),
			ProgressDeadlineSeconds: clonePtr(workload.ProgressDeadlineSeconds),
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
	mounts := append([]corev1.VolumeMount{configMount, socketMount}, copySlice(spec.VolumeMounts, (*corev1.VolumeMount).DeepCopyInto)...)
	return corev1.Container{
		Name:            "pgbouncer",
		Image:           cr.Spec.PgBouncer.Image,
		ImagePullPolicy: spec.ImagePullPolicy,
		Command:         append([]string(nil), spec.Command...),
		Args:            append([]string(nil), spec.Args...),
		WorkingDir:      spec.WorkingDir,
		Env:             copySlice(spec.Env, (*corev1.EnvVar).DeepCopyInto),
		EnvFrom:         copySlice(spec.EnvFrom, (*corev1.EnvFromSource).DeepCopyInto),
		Ports: []corev1.ContainerPort{{
			Name:          "pgbouncer",
			ContainerPort: listenPort,
			Protocol:      corev1.ProtocolTCP,
		}},
		Resources:       copyResources(spec.Resources),
		SecurityContext: copyDeep(spec.ContainerSecurityContext, (*corev1.SecurityContext).DeepCopyInto),
		Lifecycle:       copyDeep(spec.Lifecycle, (*corev1.Lifecycle).DeepCopyInto),
		LivenessProbe:   liveness,
		ReadinessProbe:  readiness,
		StartupProbe:    copyDeep(spec.StartupProbe, (*corev1.Probe).DeepCopyInto),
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
