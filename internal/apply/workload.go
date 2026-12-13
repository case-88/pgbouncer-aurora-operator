// §5.12 · internal/apply · 이름·label 과 workload 렌더
//
// Service 와 Deployment 는 topology 에 반응하지 않는다. backend host 는 Pod template 에 없다.
// 사용자 소유(배치·자원·metadata)와 operator 소유(신원·전달 경로)를 합친다. 충돌은 Merge 가 이미 거부했다.
package apply

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// operator 소유 label·annotation.
const (
	LabelPrefix          = "pgbouncer-aurora.io/"
	LabelCR              = LabelPrefix + "cr"
	LabelRole            = LabelPrefix + "role"
	LabelName            = "app.kubernetes.io/name"
	LabelManagedBy       = "app.kubernetes.io/managed-by"
	AppName              = "pgbouncer-aurora"
	ManagedBy            = "pgbouncer-aurora-operator"
	AnnotationAgentHash  = LabelPrefix + "agent-config-hash"
	AnnotationPublished  = LabelPrefix + "published-at." // + key
	AnnotationDesiredSHA = LabelPrefix + "sha."          // + key
)

// RoleName 은 역할 자원(Deployment·Service·PDB·ConfigMap)의 이름이다. 1차: <cr-name>-writer / -reader.
func RoleName(cr string, role control.Role) string { return cr + "-" + string(role) }

// SelectorLabels 는 Service selector 와 Deployment selector 가 쓰는 operator 소유 label 이다.
func SelectorLabels(cr string, role control.Role) map[string]string {
	return map[string]string{LabelName: AppName, LabelCR: cr, LabelRole: string(role)}
}

// Labels 는 selector label 에 managed-by 를 더한 것이다.
func Labels(cr string, role control.Role) map[string]string {
	l := SelectorLabels(cr, role)
	l[LabelManagedBy] = ManagedBy
	return l
}

// Deployment 는 역할 Deployment 의 최종 상태다. agentImage 는 이번 tick 에 허가된 image 이거나 보존할 현재 image 다.
func Deployment(in RenderInput, role control.Role, agentImage string) *appsv1.Deployment {
	cr := in.CR
	ri := in.Roles[role]
	w := ri.Workload
	spec := cr.Spec
	name := RoleName(cr.Name, role)

	labels := mergeMap(w.DeploymentMetadata.Labels, Labels(cr.Name, role))
	podLabels := mergeMap(w.PodMetadata.Labels, Labels(cr.Name, role))
	podAnn := map[string]string{}
	for k, v := range w.PodMetadata.Annotations {
		podAnn[k] = v
	}

	agentEnv := []corev1.EnvVar{
		{Name: contract.EnvNamespace, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
		{Name: contract.EnvPodName, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		{Name: contract.EnvRole, Value: string(role)},
		{Name: contract.EnvConfigMap, Value: contract.ConfigMapName(cr.Name, contract.Role(role))},
		{Name: contract.EnvLogFormat, Value: string(spec.Agent.LogFormat)},
		{Name: contract.EnvSelfResumeAfter, Value: spec.Agent.SelfResumeAfter.Duration.String()},
	}
	agentMounts := []corev1.VolumeMount{
		{Name: contract.VolumeConfig, MountPath: contract.ConfigDir},
		{Name: contract.VolumeManagerSecret, MountPath: contract.ManagerSecretDir, ReadOnly: true},
		{Name: contract.VolumeUserSecret, MountPath: contract.UserSecretDir, ReadOnly: true},
		{Name: contract.VolumeSocket, MountPath: ri.SocketDir},
	}
	agentInit := corev1.Container{Name: contract.ContainerAgentInit, Image: agentImage, ImagePullPolicy: spec.Agent.ImagePullPolicy, Args: []string{"--init"},
		Env: agentEnv, VolumeMounts: agentMounts, Resources: spec.Agent.Resources}
	agent := corev1.Container{Name: contract.ContainerAgent, Image: agentImage, ImagePullPolicy: spec.Agent.ImagePullPolicy,
		Env: agentEnv, VolumeMounts: agentMounts, Resources: spec.Agent.Resources}
	podAnn[AnnotationAgentHash] = agentConfigHash(agentInit, agent)

	pgb := corev1.Container{Name: contract.ContainerPgBouncer, Image: spec.PgBouncer.Image, Command: w.Command, Env: w.Env, Resources: w.Resources,
		Ports:         []corev1.ContainerPort{{Name: "pgbouncer", ContainerPort: int32(ri.ListenPort), Protocol: corev1.ProtocolTCP}},
		LivenessProbe: w.LivenessProbe, ReadinessProbe: w.ReadinessProbe, StartupProbe: w.StartupProbe,
		VolumeMounts: append([]corev1.VolumeMount{
			{Name: contract.VolumeConfig, MountPath: contract.ConfigDir, ReadOnly: true},
			{Name: contract.VolumeSocket, MountPath: ri.SocketDir},
		}, w.VolumeMounts...)}
	if len(pgb.Command) == 0 {
		pgb.Command = []string{"pgbouncer", contract.FileINI}
	}
	if pgb.ReadinessProbe == nil {
		pgb.ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(int32(ri.ListenPort))}}, PeriodSeconds: 5}
	}

	volumes := []corev1.Volume{
		{Name: contract.VolumeConfig, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: contract.VolumeSocket, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: contract.VolumeManagerSecret, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: spec.Secrets.Manager}}},
		{Name: contract.VolumeUserSecret, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: userSecretName(spec.Secrets.User), Optional: ptr.To(true)}}},
	}
	volumes = append(volumes, w.Volumes...)

	replicas := int32(1)
	if w.Replicas != nil {
		replicas = *w.Replicas
	}
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cr.Namespace, Labels: labels, Annotations: w.DeploymentMetadata.Annotations},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(replicas),
			Selector: &metav1.LabelSelector{MatchLabels: SelectorLabels(cr.Name, role)},
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{MaxUnavailable: ptr.To(intstr.FromInt32(0)), MaxSurge: ptr.To(intstr.FromString("25%"))}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels, Annotations: podAnn},
				Spec: corev1.PodSpec{
					ServiceAccountName:            contract.AgentServiceAccount,
					TerminationGracePeriodSeconds: w.TerminationGracePeriodSeconds,
					NodeSelector:                  w.NodeSelector,
					Affinity:                      w.Affinity,
					Tolerations:                   w.Tolerations,
					InitContainers:                append([]corev1.Container{agentInit}, w.ExtraInitContainers...),
					Containers:                    append([]corev1.Container{pgb, agent}, w.Sidecars...),
					Volumes:                       volumes,
				},
			},
		},
	}
	if d.Spec.Template.Spec.TerminationGracePeriodSeconds == nil {
		d.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](30)
	}
	return d
}

// userSecretName 은 user Secret 이 없을 때도 volume 정의를 고정한다(optional). 이름이 비면 존재하지 않는 고정 이름을 쓴다.
func userSecretName(name string) string {
	if name == "" {
		return "pgbouncer-aurora-no-user-secret"
	}
	return name
}

// agentConfigHash 는 init container 와 sidecar 의 image·command·env·mount·probe 의 hash 다. Desired 내용은 넣지 않는다.
func agentConfigHash(cs ...corev1.Container) string {
	type part struct {
		Image, Pull string
		Args, Cmd   []string
		Env         []corev1.EnvVar
		Mounts      []corev1.VolumeMount
		Resources   corev1.ResourceRequirements
	}
	var parts []part
	for _, c := range cs {
		parts = append(parts, part{Image: c.Image, Pull: string(c.ImagePullPolicy), Args: c.Args, Cmd: c.Command, Env: c.Env, Mounts: c.VolumeMounts, Resources: c.Resources})
	}
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// Service 는 역할 Service 의 최종 상태다. selector·targetPort·역할 label 은 operator 소유다.
func Service(in RenderInput, role control.Role) *corev1.Service {
	cr := in.CR
	ri := in.Roles[role]
	s := ri.Service
	t := s.Type
	if t == "" {
		t = corev1.ServiceTypeClusterIP
	}
	port := s.Port
	if port == 0 {
		port = 6432
	}
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: RoleName(cr.Name, role), Namespace: cr.Namespace, Labels: mergeMap(s.Labels, Labels(cr.Name, role)), Annotations: s.Annotations},
		Spec: corev1.ServiceSpec{
			Type:     t,
			Selector: SelectorLabels(cr.Name, role),
			Ports:    []corev1.ServicePort{{Name: "pgbouncer", Port: port, TargetPort: intstr.FromInt32(int32(ri.ListenPort)), Protocol: corev1.ProtocolTCP}},
		},
	}
	if s.NodePort != nil {
		svc.Spec.Ports[0].NodePort = *s.NodePort
	}
	svc.Spec.ExternalTrafficPolicy = s.ExternalTrafficPolicy
	svc.Spec.InternalTrafficPolicy = s.InternalTrafficPolicy
	svc.Spec.SessionAffinity = s.SessionAffinity
	svc.Spec.SessionAffinityConfig = s.SessionAffinityConfig
	if s.HealthCheckNodePort != nil {
		svc.Spec.HealthCheckNodePort = *s.HealthCheckNodePort
	}
	svc.Spec.LoadBalancerClass = s.LoadBalancerClass
	svc.Spec.LoadBalancerSourceRanges = s.LoadBalancerSourceRanges
	svc.Spec.AllocateLoadBalancerNodePorts = s.AllocateLoadBalancerNodePorts
	return svc
}

// PDB 는 설정했을 때만 만든다. 없으면 nil.
func PDB(in RenderInput, role control.Role) *policyv1.PodDisruptionBudget {
	p := in.Roles[role].Workload.PodDisruptionBudget
	if p == nil {
		return nil
	}
	cr := in.CR
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: RoleName(cr.Name, role), Namespace: cr.Namespace, Labels: Labels(cr.Name, role)},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: SelectorLabels(cr.Name, role)}, MinAvailable: p.MinAvailable, MaxUnavailable: p.MaxUnavailable, UnhealthyPodEvictionPolicy: p.UnhealthyPodEvictionPolicy,
		},
	}
}

// OwnerRef 는 CR 을 가리키는 controller ownerReference 다.
func OwnerRef(cr *v1alpha1.PgBouncerAurora) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: v1alpha1.GroupVersion.String(), Kind: "PgBouncerAurora", Name: cr.Name, UID: cr.UID, Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}
}

// sortedKeys 는 결정적 순회를 위한 것이다.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// PublishedAtAnnotation 은 key 별 게시 시각 annotation 이름이다.
func PublishedAtAnnotation(key string) string { return AnnotationPublished + key }

// SHAAnnotation 은 key 별 SHA annotation 이름이다.
func SHAAnnotation(key string) string { return AnnotationDesiredSHA + key }

func itoa(i int) string { return strconv.Itoa(i) }

var _ = fmt.Sprintf
