package render

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

const (
	// Keep the Kubernetes default drain window unless an operator explicitly
	// chooses a shorter stale-connection bound for failover-driven rollouts.
	defaultTerminationGracePeriodSeconds = int64(30)

	LabelManagedBy         = "pgbouncer-aurora.io/managed-by"
	LabelCluster           = "pgbouncer-aurora.io/cluster"
	LabelInstance          = "pgbouncer-aurora.io/instance"
	LabelRole              = "pgbouncer-aurora.io/role"
	LabelServiceRole       = "pgbouncer-aurora.io/service-role"
	LabelWriter            = "pgbouncer-aurora.io/member-writer"
	LabelReader            = "pgbouncer-aurora.io/member-reader"
	LabelAny               = "pgbouncer-aurora.io/member-any"
	LabelTraffic           = "pgbouncer-aurora.io/traffic"
	LabelDbiResourceID     = "pgbouncer-aurora.io/dbi-resource-id"
	LabelAppName           = "app.kubernetes.io/name"
	LabelAppComponent      = "app.kubernetes.io/component"
	LabelAppInstance       = "app.kubernetes.io/instance"
	LabelAppManagedBy      = "app.kubernetes.io/managed-by"
	LabelAppPartOf         = "app.kubernetes.io/part-of"
	AnnotationClusterName  = "pgbouncer-aurora.io/cluster-name"
	AnnotationConfigHash   = "pgbouncer-aurora.io/config-hash"
	AnnotationAuthFileHash = "pgbouncer-aurora.io/auth-file-hash"
	// AnnotationDeploymentRevision is managed by the Kubernetes Deployment
	// controller. The operator must preserve it when applying a Deployment.
	AnnotationDeploymentRevision = "deployment.kubernetes.io/revision"
	// AnnotationAgentConfigHash records the complete rendered agent container
	// configuration. It is deliberately separate from the PgBouncer config
	// hash: a backend/config generation must reload in place, not roll Pods.
	AnnotationAgentConfigHash  = "pgbouncer-aurora.io/agent-config-hash"
	AnnotationDbiResourceID    = LabelDbiResourceID
	AnnotationReplacementToken = "pgbouncer-aurora.io/replacement-token"
	ManagedByValue             = "pgbouncer-aurora-operator"
	TrafficTrueValue           = "true"
	TrafficFalseValue          = "false"
	TrafficNoneValue           = "none"
	AppNameValue               = "pgbouncer-aurora"
	AppComponentValue          = "pgbouncer"
	AppPartOfValue             = "pgbouncer-aurora"

	maxDNSLabelLength = 63
	nameHashLength    = 10
)

type InstanceRenderInput struct {
	Owner        *v1alpha1.PgBouncerAurora
	Instance     domain.InstancePlan
	AuthFileHash string
	Traffic      string
}

func InstanceDeployment(input InstanceRenderInput) *appsv1.Deployment {
	owner := input.Owner
	instance := input.Instance
	replicas := instance.Replicas
	listenPort := ListenPort(owner.Spec)
	wl := domain.EffectiveWorkload(owner.Spec.PgBouncer, instance.Name, false)
	labels := mergeMap(wl.Labels, baseLabels(owner.Name, instance.Name))
	delete(labels, LabelDbiResourceID)
	deploymentLabels := cloneMap(labels)
	ApplyRoleTemplateLabels(deploymentLabels, labels, instance.Role, input.Traffic)
	applyDbiResourceIDLabel(deploymentLabels, instance.DbiResourceId)
	annotations := mergeMap(wl.Annotations, podTemplateAnnotations(owner, instance.InstanceObservation, input.AuthFileHash))
	delete(annotations, AnnotationDbiResourceID)
	applyReplacementTokenAnnotation(annotations, instance.ReplacementToken)
	deploymentMetadataAnnotations := deploymentAnnotations(owner, instance.InstanceObservation, input.AuthFileHash)
	applyReplacementTokenAnnotation(deploymentMetadataAnnotations, instance.ReplacementToken)
	selector := baseLabels(owner.Name, instance.Name)
	podSpec := podSpec(owner, instance.Name, listenPort)

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        instanceResourceName(owner.Name, instance.Name),
			Namespace:   owner.Namespace,
			Labels:      deploymentLabels,
			Annotations: deploymentMetadataAnnotations,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: rollingUpdateStrategy(),
			Selector: &metav1.LabelSelector{MatchLabels: selector},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: annotations},
				Spec:       podSpec,
			},
		},
	}
	return deployment
}

// ApplyRoleTemplateLabels keeps Deployment-level role labels and Pod-template
// membership labels in sync without adding membership labels to the selector.
func ApplyRoleTemplateLabels(deploymentLabels map[string]string, templateLabels map[string]string, role v1alpha1.Role, traffic string) {
	delete(deploymentLabels, LabelWriter)
	delete(deploymentLabels, LabelReader)
	delete(deploymentLabels, LabelAny)
	delete(deploymentLabels, LabelRole)
	delete(deploymentLabels, LabelTraffic)
	delete(templateLabels, LabelWriter)
	delete(templateLabels, LabelReader)
	delete(templateLabels, LabelAny)
	delete(templateLabels, LabelRole)
	if traffic == "" {
		traffic = TrafficTrueValue
	}
	templateLabels[LabelTraffic] = traffic
	if role != "" {
		templateLabels[LabelAny] = "true"
	}
	switch role {
	case v1alpha1.RoleWriter:
		templateLabels[LabelWriter] = "true"
		templateLabels[LabelRole] = string(v1alpha1.RoleWriter)
	case v1alpha1.RoleReader:
		templateLabels[LabelReader] = "true"
		templateLabels[LabelRole] = string(v1alpha1.RoleReader)
	}
	if role != "" {
		deploymentLabels[LabelRole] = string(role)
	}
}

func rollingUpdateStrategy() appsv1.DeploymentStrategy {
	return appsv1.DeploymentStrategy{
		Type: appsv1.RollingUpdateDeploymentStrategyType,
		RollingUpdate: &appsv1.RollingUpdateDeployment{
			MaxUnavailable: intstrPtr(0),
			MaxSurge:       intstrPtr(1),
		},
	}
}

func intstrPtr(value int) *intstr.IntOrString {
	out := intstr.FromInt(value)
	return &out
}

func int64Ptr(value int64) *int64 {
	return &value
}

func cloneInt64(in *int64) *int64 {
	if in == nil {
		return nil
	}
	out := new(int64)
	*out = *in
	return out
}

func podSpec(owner *v1alpha1.PgBouncerAurora, instanceName string, listenPort int32) corev1.PodSpec {
	spec := corev1.PodSpec{}
	// The effective workload layers writer/reader/per-reader overrides over the
	// common spec.pgbouncer for this instance.
	wl := domain.EffectiveWorkload(owner.Spec.PgBouncer, instanceName, instanceName == WriterInstanceName)
	if wl.ServiceAccountName != "" {
		spec.ServiceAccountName = wl.ServiceAccountName
	}
	spec.NodeSelector = mergeMap(spec.NodeSelector, wl.NodeSelector)
	if wl.Affinity != nil {
		spec.Affinity = wl.Affinity.DeepCopy()
	}
	if len(wl.Tolerations) > 0 {
		spec.Tolerations = append(spec.Tolerations, cloneTolerations(wl.Tolerations)...)
	}
	if len(wl.ImagePullSecrets) > 0 {
		spec.ImagePullSecrets = append(spec.ImagePullSecrets, wl.ImagePullSecrets...)
	}
	if len(wl.TopologySpreadConstraints) > 0 {
		spec.TopologySpreadConstraints = append(spec.TopologySpreadConstraints, cloneTopologySpreadConstraints(wl.TopologySpreadConstraints)...)
	}
	if wl.PriorityClassName != "" {
		spec.PriorityClassName = wl.PriorityClassName
	}
	if wl.RuntimeClassName != "" {
		spec.RuntimeClassName = stringPtr(wl.RuntimeClassName)
	}
	if wl.PodSecurityContext != nil {
		spec.SecurityContext = wl.PodSecurityContext.DeepCopy()
	}
	spec.TerminationGracePeriodSeconds = terminationGracePeriodSeconds(wl)
	if len(wl.Sidecars) > 0 {
		spec.Containers = append(spec.Containers, cloneContainers(wl.Sidecars)...)
	}
	if len(wl.Volumes) > 0 {
		spec.Volumes = append(spec.Volumes, cloneVolumes(wl.Volumes)...)
	}
	spec.RestartPolicy = corev1.RestartPolicyAlways
	spec.Containers = mergeContainers(spec.Containers, pgbouncerContainer(owner, wl, listenPort, instanceName))
	spec.Volumes = mergeVolumes(spec.Volumes, requiredVolumes(owner, instanceName))
	return spec
}

func terminationGracePeriodSeconds(wl v1alpha1.PgBouncerWorkloadSpec) *int64 {
	if wl.TerminationGracePeriodSeconds != nil {
		return cloneInt64(wl.TerminationGracePeriodSeconds)
	}
	return int64Ptr(defaultTerminationGracePeriodSeconds)
}

func pgbouncerContainer(owner *v1alpha1.PgBouncerAurora, wl v1alpha1.PgBouncerWorkloadSpec, listenPort int32, instanceName string) corev1.Container {
	readinessProbe := tcpProbe(listenPort)
	if probeConfigured(wl.ReadinessProbe) {
		readinessProbe = wl.ReadinessProbe.DeepCopy()
	}
	livenessProbe := tcpProbe(listenPort)
	if probeConfigured(wl.LivenessProbe) {
		livenessProbe = wl.LivenessProbe.DeepCopy()
	}
	volumeMounts := mergeVolumeMounts(wl.VolumeMounts, []corev1.VolumeMount{
		{Name: "config", MountPath: "/etc/pgbouncer/pgbouncer.ini", SubPath: "pgbouncer.ini", ReadOnly: true},
		{Name: "auth-file", MountPath: AuthFilePath(owner.Spec, instanceName), SubPath: "userlist.txt", ReadOnly: true},
	})
	return corev1.Container{
		Name:            "pgbouncer",
		Image:           owner.Spec.PgBouncer.Image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Ports: []corev1.ContainerPort{{
			Name:          "pgbouncer",
			ContainerPort: listenPort,
		}},
		ReadinessProbe:  readinessProbe,
		LivenessProbe:   livenessProbe,
		Resources:       wl.Resources,
		SecurityContext: wl.ContainerSecurityContext.DeepCopy(),
		VolumeMounts:    volumeMounts,
	}
}

func requiredVolumes(owner *v1alpha1.PgBouncerAurora, instanceName string) []corev1.Volume {
	return []corev1.Volume{
		{Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: instanceResourceName(owner.Name, instanceName)}}}},
		{Name: "auth-file", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: owner.Spec.PgBouncer.AuthFileSecretRef.Name}}},
	}
}

func tcpProbe(port int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt(int(port))},
		},
		InitialDelaySeconds: 5,
		TimeoutSeconds:      3,
		PeriodSeconds:       10,
	}
}

func probeConfigured(probe *corev1.Probe) bool {
	if probe == nil {
		return false
	}
	return probe.Exec != nil || probe.HTTPGet != nil || probe.TCPSocket != nil || probe.GRPC != nil
}

func InstanceService(owner *v1alpha1.PgBouncerAurora, instance domain.InstancePlan) *corev1.Service {
	serviceType := owner.Spec.Services.PerInstances.Type
	if serviceType == "" {
		serviceType = corev1.ServiceTypeClusterIP
	}
	listenPort := ListenPort(owner.Spec)
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        instanceResourceName(owner.Name, instance.Name),
			Namespace:   owner.Namespace,
			Labels:      baseLabels(owner.Name, instance.Name),
			Annotations: mergeMap(owner.Spec.Services.PerInstances.Annotations, clusterAnnotations(owner.Name)),
		},
		Spec: corev1.ServiceSpec{
			Type:     serviceType,
			Selector: baseLabels(owner.Name, instance.Name),
			Ports: []corev1.ServicePort{{
				Name:       "pgbouncer",
				Protocol:   corev1.ProtocolTCP,
				Port:       listenPort,
				TargetPort: intstr.FromString("pgbouncer"),
			}},
		},
	}
}

func RoleService(owner *v1alpha1.PgBouncerAurora, role v1alpha1.Role, readerFallbackAny ...bool) *corev1.Service {
	spec := owner.Spec.Services.Writer
	selectorKey := LabelWriter
	defaultName := "writer"
	if role == v1alpha1.RoleReader {
		spec = owner.Spec.Services.Reader.ServiceRoleSpec
		selectorKey = LabelReader
		defaultName = "reader"
		if len(readerFallbackAny) > 0 && readerFallbackAny[0] {
			selectorKey = LabelAny
		}
	}
	serviceType := spec.Type
	if serviceType == "" {
		serviceType = corev1.ServiceTypeClusterIP
	}
	name := spec.Name
	if name == "" {
		name = defaultName
	}
	listenPort := ListenPort(owner.Spec)
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        RoleServiceName(owner.Name, name),
			Namespace:   owner.Namespace,
			Labels:      mergeMap(baseClusterLabels(owner.Name), map[string]string{LabelServiceRole: string(role)}),
			Annotations: mergeMap(spec.Annotations, clusterAnnotations(owner.Name)),
		},
		Spec: corev1.ServiceSpec{
			Type: serviceType,
			Selector: map[string]string{
				LabelManagedBy: ManagedByValue,
				LabelCluster:   ClusterLabelValue(owner.Name),
				selectorKey:    "true",
				LabelTraffic:   TrafficTrueValue,
			},
			Ports: []corev1.ServicePort{{
				Name:       "pgbouncer",
				Protocol:   corev1.ProtocolTCP,
				Port:       listenPort,
				TargetPort: intstr.FromString("pgbouncer"),
			}},
		},
	}
}

func ConfigMap(owner *v1alpha1.PgBouncerAurora, instance domain.InstanceObservation) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        instanceResourceName(owner.Name, instance.Name),
			Namespace:   owner.Namespace,
			Labels:      baseLabels(owner.Name, instance.Name),
			Annotations: clusterAnnotations(owner.Name),
		},
		Data: map[string]string{
			"pgbouncer.ini": PgBouncerINI(owner.Spec, instance),
		},
	}
}

func baseLabels(clusterName, instanceName string) map[string]string {
	labels := baseClusterLabels(clusterName)
	labels[LabelInstance] = instanceName
	return labels
}

func baseClusterLabels(clusterName string) map[string]string {
	return map[string]string{
		LabelManagedBy:    ManagedByValue,
		LabelCluster:      ClusterLabelValue(clusterName),
		LabelAppName:      AppNameValue,
		LabelAppComponent: AppComponentValue,
		LabelAppInstance:  ClusterLabelValue(clusterName),
		LabelAppManagedBy: ManagedByValue,
		LabelAppPartOf:    AppPartOfValue,
	}
}

func clusterAnnotations(clusterName string) map[string]string {
	return map[string]string{AnnotationClusterName: clusterName}
}

func deploymentAnnotations(owner *v1alpha1.PgBouncerAurora, instance domain.InstanceObservation, authFileHash string) map[string]string {
	annotations := podTemplateAnnotations(owner, instance, authFileHash)
	if strings.TrimSpace(instance.DbiResourceId) != "" {
		annotations[AnnotationDbiResourceID] = strings.TrimSpace(instance.DbiResourceId)
	}
	return annotations
}

func podTemplateAnnotations(owner *v1alpha1.PgBouncerAurora, instance domain.InstanceObservation, authFileHash string) map[string]string {
	annotations := clusterAnnotations(owner.Name)
	annotations[AnnotationConfigHash] = hashString(PgBouncerINI(owner.Spec, instance))
	if authFileHash == "" {
		authFileHash = hashString(owner.Spec.PgBouncer.AuthFileSecretRef.Name)
	}
	annotations[AnnotationAuthFileHash] = authFileHash
	return annotations
}

func applyDbiResourceIDLabel(labels map[string]string, dbiResourceID string) {
	value := strings.TrimSpace(dbiResourceID)
	if value == "" {
		delete(labels, LabelDbiResourceID)
		return
	}
	labels[LabelDbiResourceID] = value
}

func applyReplacementTokenAnnotation(annotations map[string]string, token string) {
	value := strings.TrimSpace(token)
	if value == "" {
		delete(annotations, AnnotationReplacementToken)
		return
	}
	annotations[AnnotationReplacementToken] = value
}

func hashString(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func ClusterLabelValue(clusterName string) string {
	return safeDNSLabel(clusterName)
}

// instanceResourceName names an instance's Deployment/ConfigMap/Service. The
// writer keeps <cr>-writer; every other (per-instance, always a reader in
// writer mode) instance is <cr>-reader-<instance>, so the role is legible
// in the resource name and the awkward <cr>-<cr>-N doubling goes away. Readers
// are named this way regardless of failover/reader-add because a per-instance
// deployment is always a reader — only the writer's backend switches.
func instanceResourceName(clusterName, instanceName string) string {
	if instanceName == WriterInstanceName {
		return safeDNSLabel(clusterName, instanceName)
	}
	return safeDNSLabel(clusterName, "reader", instanceName)
}

func InstanceResourceName(clusterName, instanceName string) string {
	return instanceResourceName(clusterName, instanceName)
}

func RoleServiceName(clusterName, serviceName string) string {
	return safeDNSLabel(clusterName, serviceName)
}

func safeDNSLabel(parts ...string) string {
	raw := strings.Join(parts, "-")
	normalized := normalizeDNSLabel(raw)
	if len(normalized) <= maxDNSLabelLength {
		return normalized
	}
	sum := sha1.Sum([]byte(raw))
	suffix := hex.EncodeToString(sum[:])[:nameHashLength]
	prefixLimit := maxDNSLabelLength - nameHashLength - 1
	prefix := strings.TrimRight(normalized[:prefixLimit], "-")
	if prefix == "" {
		prefix = "x"
	}
	return fmt.Sprintf("%s-%s", prefix, suffix)
}

func normalizeDNSLabel(value string) string {
	value = strings.ToLower(value)
	var builder strings.Builder
	lastDash := false
	for _, char := range value {
		allowed := (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9')
		if allowed {
			builder.WriteRune(char)
			lastDash = false
			continue
		}
		if char == '-' || !allowed {
			if !lastDash {
				builder.WriteByte('-')
				lastDash = true
			}
		}
	}
	out := strings.Trim(builder.String(), "-")
	if out == "" {
		return "x"
	}
	return out
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func stringPtr(value string) *string {
	return &value
}

func cloneTolerations(in []corev1.Toleration) []corev1.Toleration {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Toleration, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
	}
	return out
}

func cloneContainers(in []corev1.Container) []corev1.Container {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Container, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
	}
	return out
}

func cloneTopologySpreadConstraints(in []corev1.TopologySpreadConstraint) []corev1.TopologySpreadConstraint {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.TopologySpreadConstraint, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
	}
	return out
}

func cloneVolumes(in []corev1.Volume) []corev1.Volume {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Volume, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
	}
	return out
}
