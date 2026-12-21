package apply

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// defaultServicePort 는 spec.services.*.port 가 0 일 때의 Service 포트다.
const defaultServicePort = 6432

// defaultReaderGroup 은 이름 없는 reader 그룹이다. 대표 reader Service 의 이름과 metadata label 이 이 그룹을 가리킨다.
var defaultReaderGroup = control.PgBouncerGroup{Role: control.RoleReader}

// volumeAPIAccess 는 Agent 두 container 에만 mount 하는 ServiceAccount token volume 이다. Pod 는 token 자동 mount 를
// 끄므로 PgBouncer·사용자 container 에는 token 이 없다. Agent 는 이 이름을 모르고 표준 경로만 읽으므로
// (rest.InClusterConfig) contract 가 아니라 이 패키지의 상수다.
const volumeAPIAccess = "kube-api-access"

// apiAccessDir 은 client-go 의 in-cluster 설정이 token·ca.crt·namespace 를 읽는 표준 경로다.
const apiAccessDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// apiAccessVolume 은 kubelet 이 자동 mount 하던 것과 같은 세 파일(token·ca.crt·namespace)을 투영한다.
// token 은 kubelet 이 만료 전에 갈아 끼우고 client-go 가 파일을 다시 읽는다.
func apiAccessVolume() corev1.Volume {
	return corev1.Volume{Name: volumeAPIAccess, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
		DefaultMode: ptr.To(corev1.ProjectedVolumeSourceDefaultMode),
		Sources: []corev1.VolumeProjection{
			{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token", ExpirationSeconds: ptr.To[int64](3600)}},
			{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "kube-root-ca.crt"},
				Items: []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}}}},
			{DownwardAPI: &corev1.DownwardAPIProjection{Items: []corev1.DownwardAPIVolumeFile{
				{Path: "namespace", FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.namespace"}}}}},
		},
	}}}
}

// agentSecurityContext 는 Agent 두 container 의 securityContext 다. operator 가 정하고 CR 로 바꿀 수 없다.
// Pod Security Admission restricted 를 채운다. Agent 는 mount 한 volume 안에만 쓰므로 root filesystem 은 읽기 전용이다.
func agentSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		RunAsNonRoot:             ptr.To(true),
		AllowPrivilegeEscalation: ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// Deployment 는 §5.12 Deployment 렌더 표의 최종 상태다. ownerReferences 는 Executor 가 쓰기 직전에 채운다.
func Deployment(in RenderInput, g control.PgBouncerGroup, agentImage string) *appsv1.Deployment {
	cr, gi := in.CR, in.Groups[g]
	w, spec := gi.Workload, cr.Spec

	agentEnv := []corev1.EnvVar{
		{Name: contract.EnvNamespace, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.namespace"}}},
		{Name: contract.EnvPodName, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.name"}}},
		{Name: contract.EnvGroup, Value: g.String()},
		{Name: contract.EnvRole, Value: string(g.Role)},
		{Name: contract.EnvConfigMap, Value: contract.ConfigMapName(cr.Name, g.String())},
		{Name: contract.EnvLogFormat, Value: string(spec.Agent.LogFormat)},
		{Name: contract.EnvSelfResumeAfter, Value: spec.Agent.SelfResumeAfter.Duration.String()},
	}
	agentMounts := func() []corev1.VolumeMount {
		m := []corev1.VolumeMount{
			{Name: contract.VolumeConfig, MountPath: contract.ConfigDir},
			{Name: contract.VolumeManagerSecret, MountPath: contract.ManagerSecretDir, ReadOnly: true},
			{Name: contract.VolumeSocket, MountPath: gi.SocketDir},
		}
		if spec.Secrets.User != "" {
			m = append(m, corev1.VolumeMount{Name: contract.VolumeUserSecret, MountPath: contract.UserSecretDir, ReadOnly: true})
		}
		return append(m, corev1.VolumeMount{Name: volumeAPIAccess, MountPath: apiAccessDir, ReadOnly: true})
	}
	agentContainer := func(name string, args []string) corev1.Container {
		return corev1.Container{
			Name: name, Image: agentImage, ImagePullPolicy: spec.Agent.ImagePullPolicy, Args: args,
			Env: cloneEnv(agentEnv), VolumeMounts: agentMounts(), Resources: *spec.Agent.Resources.DeepCopy(),
			SecurityContext: agentSecurityContext(),
		}
	}
	initAgent := agentContainer(contract.ContainerAgentInit, []string{"--init"})
	sidecar := agentContainer(contract.ContainerAgent, nil)

	command := w.Command
	if len(command) == 0 {
		command = []string{"pgbouncer", contract.FileINI}
	}
	readiness := w.ReadinessProbe.DeepCopy()
	if readiness == nil {
		readiness = &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt(gi.ListenPort)}},
			PeriodSeconds: 5,
		}
	}
	pgb := corev1.Container{
		Name:    contract.ContainerPgBouncer,
		Image:   spec.PgBouncer.Image,
		Command: append([]string(nil), command...),
		Ports:   []corev1.ContainerPort{{Name: "pgbouncer", ContainerPort: int32(gi.ListenPort), Protocol: corev1.ProtocolTCP}},
		Env:     cloneEnv(w.Env), Resources: *w.Resources.DeepCopy(),
		LivenessProbe: w.LivenessProbe.DeepCopy(), ReadinessProbe: readiness, StartupProbe: w.StartupProbe.DeepCopy(),
		SecurityContext: w.SecurityContext.DeepCopy(),
		VolumeMounts: append([]corev1.VolumeMount{
			{Name: contract.VolumeConfig, MountPath: contract.ConfigDir, ReadOnly: true},
			{Name: contract.VolumeSocket, MountPath: gi.SocketDir},
		}, w.VolumeMounts...),
	}

	volumes := []corev1.Volume{
		{Name: contract.VolumeConfig, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: contract.VolumeSocket, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		// Aurora 관측 계정은 PgBouncer Pod에 전달하지 않는다.
		{Name: contract.VolumeManagerSecret, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: spec.Secrets.Manager, DefaultMode: ptr.To(secretDefaultMode),
			Items: []corev1.KeyToPath{
				{Key: contract.SecretKeyAdminUsername, Path: contract.SecretKeyAdminUsername},
				{Key: contract.SecretKeyAdminPassword, Path: contract.SecretKeyAdminPassword},
				{Key: contract.SecretKeyStatsUsername, Path: contract.SecretKeyStatsUsername},
				{Key: contract.SecretKeyStatsPassword, Path: contract.SecretKeyStatsPassword},
			},
		}}},
	}
	if spec.Secrets.User != "" {
		volumes = append(volumes, corev1.Volume{Name: contract.VolumeUserSecret, VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName: spec.Secrets.User, Optional: ptr.To(true), DefaultMode: ptr.To(secretDefaultMode),
				Items: []corev1.KeyToPath{{Key: contract.SecretKeyUserlist, Path: contract.SecretKeyUserlist}},
			}}})
	}
	volumes = append(volumes, apiAccessVolume())
	for i := range w.Volumes {
		volumes = append(volumes, *w.Volumes[i].DeepCopy())
	}

	initContainers := []corev1.Container{initAgent}
	for i := range w.ExtraInitContainers {
		initContainers = append(initContainers, *w.ExtraInitContainers[i].DeepCopy())
	}
	containers := []corev1.Container{pgb, sidecar}
	for i := range w.Sidecars {
		containers = append(containers, *w.Sidecars[i].DeepCopy())
	}

	podAnn := maps.Clone(w.PodMetadata.Annotations)
	if podAnn == nil {
		podAnn = map[string]string{}
	}
	podAnn[AnnotationAgentHash] = agentHash(initAgent, sidecar)

	replicas := ptr.To[int32](1)
	if w.Replicas != nil {
		replicas = ptr.To(*w.Replicas)
	}
	grace := ptr.To[int64](30)
	if w.TerminationGracePeriodSeconds != nil {
		grace = ptr.To(*w.TerminationGracePeriodSeconds)
	}
	tolerations := make([]corev1.Toleration, 0, len(w.Tolerations))
	for i := range w.Tolerations {
		tolerations = append(tolerations, *w.Tolerations[i].DeepCopy())
	}
	if len(tolerations) == 0 {
		tolerations = nil
	}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: control.GroupName(cr.Name, g), Namespace: cr.Namespace,
			Labels:      mergeLabels(w.DeploymentMetadata.Labels, GroupLabels(cr.Name, g)),
			Annotations: maps.Clone(w.DeploymentMetadata.Annotations),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: replicas,
			Selector: &metav1.LabelSelector{MatchLabels: SelectorLabels(cr.Name, g)},
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxUnavailable: ptr.To(intstr.FromInt(0)),
					MaxSurge:       ptr.To(intstr.FromString("25%")),
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      mergeLabels(w.PodMetadata.Labels, TemplateLabels(cr.Name, g, gi.InReaderService)),
					Annotations: podAnn,
				},
				Spec: corev1.PodSpec{
					ServiceAccountName:            contract.AgentServiceAccount,
					AutomountServiceAccountToken:  ptr.To(false), // token 은 Agent 두 container 에만 volumeAPIAccess 로 준다
					SecurityContext:               w.PodSecurityContext.DeepCopy(),
					TerminationGracePeriodSeconds: grace,
					NodeSelector:                  maps.Clone(w.NodeSelector),
					Affinity:                      AffinityFor(w.Affinity, zoneNodeLabel(in), gi.Zone).DeepCopy(),
					Tolerations:                   tolerations,
					InitContainers:                initContainers,
					Containers:                    containers,
					Volumes:                       volumes,
				},
			},
		},
	}
}

func zoneNodeLabel(in RenderInput) string {
	if l := in.CR.Spec.PgBouncer.ZoneNodeLabel; l != "" {
		return l
	}
	return control.DefaultZoneNodeLabel
}

// agentHashInput 은 Agent 구성 요약의 입력이다. Desired 내용은 넣지 않는다 — failover 로 Pod 가 교체되면 안 된다.
type agentHashInput struct {
	Image           string                      `json:"image"`
	ImagePullPolicy corev1.PullPolicy           `json:"imagePullPolicy"`
	Command         []string                    `json:"command"`
	Args            []string                    `json:"args"`
	Env             []corev1.EnvVar             `json:"env"`
	VolumeMounts    []corev1.VolumeMount        `json:"volumeMounts"`
	Resources       corev1.ResourceRequirements `json:"resources"`
	LivenessProbe   *corev1.Probe               `json:"livenessProbe"`
	ReadinessProbe  *corev1.Probe               `json:"readinessProbe"`
	StartupProbe    *corev1.Probe               `json:"startupProbe"`
	SecurityContext *corev1.SecurityContext     `json:"securityContext"`
}

// agentHash 는 두 Agent container 의 구성을 JSON 으로 직렬화한 SHA-256 의 앞 8바이트다.
func agentHash(cs ...corev1.Container) string {
	in := make([]agentHashInput, len(cs))
	for i, c := range cs {
		in[i] = agentHashInput{c.Image, c.ImagePullPolicy, c.Command, c.Args, c.Env, c.VolumeMounts, c.Resources,
			c.LivenessProbe, c.ReadinessProbe, c.StartupProbe, c.SecurityContext}
	}
	b, _ := json.Marshal(in)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// AffinityFor 는 사용자 affinity 를 복사해 zone 고정 조건을 모든 nodeSelectorTerms 에 얹는다. zone 이 비면 입력을 그대로 돌려준다.
func AffinityFor(a *corev1.Affinity, zoneNodeLabel, zone string) *corev1.Affinity {
	if zone == "" {
		return a
	}
	out := a.DeepCopy()
	if out == nil {
		out = &corev1.Affinity{}
	}
	if out.NodeAffinity == nil {
		out.NodeAffinity = &corev1.NodeAffinity{}
	}
	req := out.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if req == nil {
		req = &corev1.NodeSelector{}
		out.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = req
	}
	pin := corev1.NodeSelectorRequirement{Key: zoneNodeLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{zone}}
	if len(req.NodeSelectorTerms) == 0 {
		req.NodeSelectorTerms = []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{pin}}}
		return out
	}
	for i := range req.NodeSelectorTerms {
		req.NodeSelectorTerms[i].MatchExpressions = append(req.NodeSelectorTerms[i].MatchExpressions, pin)
	}
	return out
}

// Service 는 그룹 Service 다. 기본 reader 그룹의 자리는 ReaderService 가 쓰므로 nil 을 돌려준다.
func Service(in RenderInput, g control.PgBouncerGroup) *corev1.Service {
	if g == defaultReaderGroup {
		return nil
	}
	gi := in.Groups[g]
	sel := SelectorLabels(in.CR.Name, g)
	sel[LabelTraffic] = "true"
	if g.Role == control.RoleReader {
		// reader 그룹은 spec.services.reader 한 벌을 대표 Service 와 공유한다. 고정 nodePort 는 클러스터에 하나뿐이므로
		// 대표 Service 만 가진다 — 그룹 Service 에도 복사하면 할당이 충돌해 Effects 가 매 tick 실패한다.
		gi.Service.NodePort, gi.Service.HealthCheckNodePort = nil, nil
	}
	return baseService(in, gi, control.GroupName(in.CR.Name, g), GroupLabels(in.CR.Name, g), sel)
}

// ReaderService 는 대표 reader Service <cr>-reader 다. 편입 그룹이 하나도 없으면 nil 이다(D-98).
func ReaderService(in RenderInput) *corev1.Service {
	var gi GroupInput
	found := false
	for _, g := range control.SortedGroups(in.Groups) {
		if g.Role == control.RoleReader && (g == defaultReaderGroup || in.Groups[g].InReaderService) {
			gi, found = in.Groups[g], true
			break
		}
	}
	if !found {
		return nil
	}
	sel := map[string]string{
		LabelName: AppName, LabelCR: in.CR.Name, LabelRole: string(control.RoleReader),
		LabelReaderService: "true", LabelTraffic: "true",
	}
	reader := in.CR.Spec.Services.Reader
	gi.Service = *reader.DeepCopy()
	svc := baseService(in, gi, control.GroupName(in.CR.Name, defaultReaderGroup), GroupLabels(in.CR.Name, defaultReaderGroup), sel)
	svc.Spec.TrafficDistribution = ptrCopy(reader.TrafficDistribution)
	return svc
}

func baseService(in RenderInput, gi GroupInput, name string, labels, selector map[string]string) *corev1.Service {
	s := gi.Service
	typ := s.Type
	if typ == "" {
		typ = corev1.ServiceTypeClusterIP
	}
	port := s.Port
	if port == 0 {
		port = defaultServicePort
	}
	sp := corev1.ServicePort{Name: "pgbouncer", Port: port, TargetPort: intstr.FromInt(gi.ListenPort), Protocol: corev1.ProtocolTCP}
	if s.NodePort != nil {
		sp.NodePort = *s.NodePort
	}
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: in.CR.Namespace,
			Labels: mergeLabels(s.Labels, labels), Annotations: maps.Clone(s.Annotations),
		},
		Spec: corev1.ServiceSpec{
			Type: typ, Selector: selector, Ports: []corev1.ServicePort{sp},
			ExternalTrafficPolicy:         s.ExternalTrafficPolicy,
			InternalTrafficPolicy:         ptrCopy(s.InternalTrafficPolicy),
			SessionAffinity:               s.SessionAffinity,
			SessionAffinityConfig:         s.SessionAffinityConfig.DeepCopy(),
			LoadBalancerClass:             ptrCopy(s.LoadBalancerClass),
			LoadBalancerSourceRanges:      append([]string(nil), s.LoadBalancerSourceRanges...),
			AllocateLoadBalancerNodePorts: ptrCopy(s.AllocateLoadBalancerNodePorts),
		},
	}
	if s.HealthCheckNodePort != nil {
		svc.Spec.HealthCheckNodePort = *s.HealthCheckNodePort
	}
	if len(svc.Spec.LoadBalancerSourceRanges) == 0 {
		svc.Spec.LoadBalancerSourceRanges = nil
	}
	defaultServiceSpec(&svc.Spec)
	return svc
}

// secretDefaultMode 는 API server 가 Secret volume 에 채우는 기본값(0644)이다. 명시해야 비교가 매 tick 다르지 않다.
const secretDefaultMode = int32(0o644)

// defaultServiceSpec 은 API server 가 채우는 기본값을 렌더에 명시한다. 그래야 비교가 정확 일치로 되고,
// CR 에서 값을 지웠을 때 기본값으로 되돌아간다(비교에서 빈 값을 "모름" 으로 건너뛰지 않는다).
func defaultServiceSpec(s *corev1.ServiceSpec) {
	if s.SessionAffinity == "" {
		s.SessionAffinity = corev1.ServiceAffinityNone
	}
	// sessionAffinityConfig 도 서버 규칙(SetDefaults_Service)대로 채운다. None 이면 지우고, ClientIP 인데
	// timeoutSeconds 가 없으면 기본 10800 초를 넣는다.
	switch s.SessionAffinity {
	case corev1.ServiceAffinityNone:
		s.SessionAffinityConfig = nil
	case corev1.ServiceAffinityClientIP:
		if c := s.SessionAffinityConfig; c == nil || c.ClientIP == nil || c.ClientIP.TimeoutSeconds == nil {
			s.SessionAffinityConfig = &corev1.SessionAffinityConfig{ClientIP: &corev1.ClientIPConfig{
				TimeoutSeconds: ptr.To(corev1.DefaultClientIPServiceAffinitySeconds)}}
		}
	}
	if s.InternalTrafficPolicy == nil {
		s.InternalTrafficPolicy = ptr.To(corev1.ServiceInternalTrafficPolicyCluster)
	}
	external := s.Type == corev1.ServiceTypeNodePort || s.Type == corev1.ServiceTypeLoadBalancer
	if external && s.ExternalTrafficPolicy == "" {
		s.ExternalTrafficPolicy = corev1.ServiceExternalTrafficPolicyCluster
	}
	if s.Type == corev1.ServiceTypeLoadBalancer && s.AllocateLoadBalancerNodePorts == nil {
		s.AllocateLoadBalancerNodePorts = ptr.To(true)
	}
}

// PDB 는 podDisruptionBudget 이 nil 이면 nil 이다. selector 에 LabelTraffic 을 넣지 않는다.
func PDB(in RenderInput, g control.PgBouncerGroup) *policyv1.PodDisruptionBudget {
	p := in.Groups[g].Workload.PodDisruptionBudget
	if p == nil {
		return nil
	}
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: control.GroupName(in.CR.Name, g), Namespace: in.CR.Namespace, Labels: GroupLabels(in.CR.Name, g)},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector:                   &metav1.LabelSelector{MatchLabels: SelectorLabels(in.CR.Name, g)},
			MinAvailable:               ptrCopy(p.MinAvailable),
			MaxUnavailable:             ptrCopy(p.MaxUnavailable),
			UnhealthyPodEvictionPolicy: ptrCopy(p.UnhealthyPodEvictionPolicy),
		},
	}
}

// mergeLabels 는 사용자 label 과 operator label 을 한 map 으로 합친다. 겹치는 key 는 Merge 가 이미 거부했다.
func mergeLabels(user, ours map[string]string) map[string]string {
	out := maps.Clone(ours)
	maps.Copy(out, user)
	maps.Copy(out, ours)
	return out
}

func cloneEnv(e []corev1.EnvVar) []corev1.EnvVar {
	if e == nil {
		return nil
	}
	out := make([]corev1.EnvVar, len(e))
	for i := range e {
		out[i] = *e[i].DeepCopy()
	}
	return out
}

func ptrCopy[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
