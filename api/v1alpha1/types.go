// §5.3 · api/v1alpha1 · spec
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pgba
// +kubebuilder:printcolumn:name="Writer",type=string,JSONPath=`.status.report.writer`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Transition",type=string,JSONPath=`.status.transition.transition`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// PgBouncerAurora 는 Aurora 클러스터 하나와 그 앞의 고정 writer·reader PgBouncer 두 벌을 나타낸다.
// 모든 CR 에 같은 값(주기·timeout·동시성)은 여기 없다. 그것은 Manager option 이다.
type PgBouncerAurora struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PgBouncerAuroraSpec   `json:"spec,omitempty"`
	Status PgBouncerAuroraStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PgBouncerAuroraList 는 PgBouncerAurora 목록이다. informer 와 client 가 쓴다.
type PgBouncerAuroraList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PgBouncerAurora `json:"items"`
}

func init() { SchemeBuilder.Register(&PgBouncerAurora{}, &PgBouncerAuroraList{}) }

// PgBouncerAuroraSpec 은 사용자가 선언하는 원하는 상태다. 갈래 하나가 질문 하나에 답한다.
// secrets 는 어떤 자격으로 붙는지, discovery 는 Aurora 를 어떻게 찾는지, pgbouncer 는 무엇을 배치하는지,
// services 는 client 가 어디로 붙는지, topologyPolicy 는 변화에 어떻게 반응하는지, agent 는 Pod 안 적용 주체를 어떻게 운영하는지.
//
// +kubebuilder:validation:XValidation:rule="!has(self.agent) || !has(self.agent.selfResumeAfter) || !has(self.topologyPolicy) || !has(self.topologyPolicy.bluegreen) || !has(self.topologyPolicy.bluegreen.switchResumeTimeout) || duration(self.agent.selfResumeAfter) > duration(self.topologyPolicy.bluegreen.switchResumeTimeout)",message="spec.agent.selfResumeAfter must be greater than spec.topologyPolicy.bluegreen.switchResumeTimeout"
type PgBouncerAuroraSpec struct {
	Secrets   SecretsSpec   `json:"secrets"`
	Discovery DiscoverySpec `json:"discovery"`
	// +kubebuilder:default={}
	Agent     AgentSpec     `json:"agent,omitempty"`
	PgBouncer PgBouncerSpec `json:"pgbouncer"`
	// +kubebuilder:default={}
	Services ServicesSpec `json:"services,omitempty"`
	// +kubebuilder:default={}
	TopologyPolicy TopologyPolicySpec `json:"topologyPolicy,omitempty"`
}

// SecretsSpec 은 Manager 와 Agent 가 쓰는 Secret 의 이름이다. 평문은 CR 에 두지 않는다.
type SecretsSpec struct {
	// Manager 는 admin_username·admin_password·stats_username·stats_password 키를 가진 Secret 이름이다.
	// Manager 는 API 로 읽어 관측 연결 자격에만 쓰고, Agent 는 Pod 에 mount 된 파일로 읽어 admin·stats 계정을 만든다.
	// +kubebuilder:validation:MinLength=1
	Manager string `json:"manager"`
	// User 는 PgBouncer userlist.txt 의 사용자 계정 Secret 이름이다. 비우면 사용자 목록은 비고 manager 계정만 렌더한다.
	// +optional
	User string `json:"user,omitempty"`
}

// DiscoverySpec 은 source Aurora 클러스터에 접속하고 instance hostname 을 만드는 데 꼭 필요한 값이다.
// writer endpoint = clusterName + ".cluster-" + endpointDomain, reader = clusterName + ".cluster-ro-" + endpointDomain,
// instance = server_id + "." + endpointDomain. RDS 가 주소를 주더라도 instance hostname 은 이 규칙 하나로 만든다.
type DiscoverySpec struct {
	// ClusterName 은 Aurora 클러스터 이름이자 cluster endpoint 의 prefix 다.
	// +kubebuilder:validation:MinLength=1
	ClusterName string `json:"clusterName"`
	// EndpointDomain 은 cluster prefix 를 뺀 endpoint domain suffix 다. 예: abc.ap-northeast-2.rds.amazonaws.com
	// +kubebuilder:validation:MinLength=1
	EndpointDomain string `json:"endpointDomain"`
	// Port 는 source 클러스터의 SQL discovery 와 평상시 monitor 포트다. Blue/Green target 포트는 여기서 재사용하지 않는다.
	// +kubebuilder:default=5432
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
	// Database 는 SQL discovery 와 monitor 가 질의할 PostgreSQL database 다.
	// +kubebuilder:default=postgres
	// +kubebuilder:validation:MinLength=1
	Database string `json:"database,omitempty"`
	// SSLMode 는 source PostgreSQL 연결의 TLS mode 다. libpq sslmode 값을 그대로 쓴다.
	// +kubebuilder:default=verify-full
	// +kubebuilder:validation:Enum=disable;allow;prefer;require;verify-ca;verify-full
	SSLMode string `json:"sslMode,omitempty"`
}

// AgentSpec 은 data plane Pod 안에서 설정을 적용하는 Agent 의 image 와 수명 정책이다.
type AgentSpec struct {
	// Image 는 승인된 Agent 교체의 목표 image 다. 비우면 승인 시점의 최신 Ready Manager leader Pod 가 실행 중인 image 를 쓴다.
	// 허가가 없으면 현재 Deployment image 를 보존한다.
	// +optional
	Image string `json:"image,omitempty"`
	// ImagePullPolicy 는 init container 와 sidecar 에 함께 적용한다.
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// Resources 는 init container 와 sidecar 에 함께 적용한다.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// LogFormat 은 Agent 로그 형식이다.
	// +kubebuilder:default=plain
	// +kubebuilder:validation:Enum=plain;json
	LogFormat AgentLogFormat `json:"logFormat,omitempty"`
	// UpgradePolicy 는 허가된 Agent image 교체를 적용하는 방식이다.
	// none 은 자동 교체 안 함, rollout 은 허가된 역할을 일반 Deployment rollout, smart 는 reader 수렴 뒤 writer 교체.
	// +kubebuilder:default=rollout
	// +kubebuilder:validation:Enum=none;rollout;smart
	UpgradePolicy AgentUpgradePolicy `json:"upgradePolicy,omitempty"`
	// UpgradeWindow 는 Agent 교체 허가 사건을 만드는 cron 식이다. 비우면 leader 기동 때 한 번 허가한다.
	// 값이 있으면 기동 때 놓친 최신 예약 하나만 복원하고 다음 예약 시각까지 잔다. cron 문법 검증은 Manager 가 병합 뒤에 한다.
	// +optional
	UpgradeWindow string `json:"upgradeWindow,omitempty"`
	// SelfResumeAfter 는 Manager 가 사라진 채 PAUSE 가 유지될 때 Agent 가 스스로 RESUME 하기까지의 시간이다.
	// 마지막 안전망이지 정상 제어 경로가 아니다. switchResumeTimeout 보다 커야 한다(CEL 이 검사한다).
	// +kubebuilder:default="1m"
	SelfResumeAfter metav1.Duration `json:"selfResumeAfter,omitempty"`
	// PodReclaimTimeout 은 현재 게시를 Ack 하지 않는 serving Pod 를 회수하기 전에 기다리는 시간이다.
	// +kubebuilder:default="5m"
	PodReclaimTimeout metav1.Duration `json:"podReclaimTimeout,omitempty"`
}

// AgentLogFormat 은 Agent 로그 형식이다.
type AgentLogFormat string

const (
	AgentLogFormatPlain AgentLogFormat = "plain"
	AgentLogFormatJSON  AgentLogFormat = "json"
)

// AgentUpgradePolicy 는 허가된 Agent image 교체를 어떻게 적용하는지 정한다. 허가 자체는 시각 사건이지 topology 사건이 아니다.
type AgentUpgradePolicy string

const (
	// AgentUpgradeNone 은 자동 image 교체를 하지 않는다.
	AgentUpgradeNone AgentUpgradePolicy = "none"
	// AgentUpgradeRollout 은 허가된 역할을 일반 Deployment rollout 으로 교체한다.
	AgentUpgradeRollout AgentUpgradePolicy = "rollout"
	// AgentUpgradeSmart 는 reader 가 새 Agent 로 응답하는 것을 확인한 뒤 writer 를 교체한다.
	AgentUpgradeSmart AgentUpgradePolicy = "smart"
)

// PgBouncerSpec 은 writer·reader data plane 의 공통 workload 와 역할별 override, PgBouncer 설정 map 이다.
// 병합은 공통 → writer|reader override 한 번이다. 두 역할이 실제로 다른 값만 override 에 적는다.
type PgBouncerSpec struct {
	// Image 는 PgBouncer image 다.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// Config 는 PgBouncer INI 의 세 영역이다.
	// +optional
	Config PgBouncerConfigSpec `json:"config,omitempty"`
	// WorkloadSpec 은 두 역할이 공유하는 Deployment·Pod 표면이다. operator 가 소유하는 selector·label·예약 container·volume 은 여기 없다.
	WorkloadSpec `json:",inline"`

	// Writer 는 writer workload 의 역할별 override 다.
	// +optional
	Writer RoleOverrideSpec `json:"writer,omitempty"`
	// Reader 는 reader workload 의 역할별 override 다.
	// +optional
	Reader RoleOverrideSpec `json:"reader,omitempty"`
}

// PgBouncerConfigSpec 은 PgBouncer INI 의 세 영역을 map 으로 받는다.
// [databases] 의 backend host·port 는 사용자가 정하는 값이 아니다. control 이 게시한 값을 Desired 가 주입한다.
type PgBouncerConfigSpec struct {
	// PgBouncer 는 [pgbouncer] 영역이다. auth_file·load_balance_hosts·server_round_robin 은 operator 소유라 지정하면 병합 검증이 거부한다.
	// listen_port 는 1~65535, unix_socket_mode 는 네 자리 8진수여야 한다(CEL 이 저장 전에 검사한다).
	// +optional
	// +kubebuilder:validation:XValidation:rule="!('listen_port' in self) || (self['listen_port'].matches('^[0-9]+$') && int(self['listen_port']) >= 1 && int(self['listen_port']) <= 65535)",message="listen_port must be 1..65535"
	// +kubebuilder:validation:XValidation:rule="!('unix_socket_mode' in self) || self['unix_socket_mode'].matches('^[0-7]{4}$')",message="unix_socket_mode must be a four-digit octal number"
	PgBouncer map[string]string `json:"pgbouncer,omitempty"`
	// Databases 는 [databases] 영역이다. 항목 이름이 key 이고 값은 그 항목의 설정 map 이다.
	// +optional
	Databases map[string]map[string]string `json:"databases,omitempty"`
	// Users 는 [users] 영역이다.
	// +optional
	Users map[string]map[string]string `json:"users,omitempty"`
}

// RoleOverrideSpec 은 두 역할 사이에서 실제로 달라질 수 있는 값만 둔다.
// listen_addr·listen_port·unix_socket_dir·unix_socket_mode·auth_file 은 공통 전용이라 여기서 바꾸면 병합 검증이 거부한다.
type RoleOverrideSpec struct {
	// Config 는 이 역할에만 적용할 PgBouncer 설정이다. [pgbouncer] 는 key 단위, [databases]·[users] 는 항목 단위로 공통 설정을 덮는다.
	// +optional
	Config PgBouncerConfigSpec `json:"config,omitempty"`
	// Replicas 는 이 역할의 replica 수다. 있으면 공통 replicas 를 덮는다.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Replicas *int32 `json:"replicas,omitempty"`
	// DeploymentMetadata 는 이 역할 Deployment 에 더할 label·annotation 이다. 공통 값과 key 단위로 합친다.
	// +optional
	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	// PodMetadata 는 이 역할 Pod 에 더할 label·annotation 이다.
	// +optional
	PodMetadata TemplateMetadataSpec `json:"podMetadata,omitempty"`
	// NodeSelector 는 공통 값과 key 단위로 합친다.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// Affinity 는 있으면 공통 값을 통째로 바꾼다.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// Tolerations 는 있으면 공통 값을 통째로 바꾼다.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// Resources 는 있으면 공통 PgBouncer container 의 resources 를 통째로 바꾼다.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// PodDisruptionBudget 는 있으면 공통 값을 통째로 바꾼다.
	// +optional
	PodDisruptionBudget *PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
}

// WorkloadSpec 은 두 역할이 공유하는 Deployment·Pod 표면이다. .docs/configuration.md 가 공개하기로 한 항목만 있다.
// Kubernetes Deployment·Pod 전체를 복제하지 않는다.
type WorkloadSpec struct {
	// Replicas 는 공통 writer·reader workload replica 수다. 역할 override 가 있으면 그 값이 이긴다.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	Replicas *int32 `json:"replicas,omitempty"`
	// +optional
	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	// +optional
	PodMetadata TemplateMetadataSpec `json:"podMetadata,omitempty"`
	// Strategy 는 RollingUpdate 만 받는다. Recreate 는 serving Pod 를 전부 없애므로 거부한다.
	// +optional
	Strategy *DeploymentStrategySpec `json:"strategy,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// 아래는 operator 가 소유하는 PgBouncer container 에 적용하는 표준 container 항목이다. image 와 필수 mount 는 operator 소유다.
	// +optional
	Command []string `json:"command,omitempty"`
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// +optional
	LivenessProbe *corev1.Probe `json:"livenessProbe,omitempty"`
	// +optional
	ReadinessProbe *corev1.Probe `json:"readinessProbe,omitempty"`
	// +optional
	StartupProbe *corev1.Probe `json:"startupProbe,omitempty"`
	// VolumeMounts 는 PgBouncer container 의 추가 mount 다. operator 소유 경로와 겹치거나 정의되지 않은 volume 을 참조하면 병합 검증이 거부한다.
	// +optional
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`

	// Volumes 는 Pod 의 추가 volume 이다. 예약 이름 config·manager-secret·user-secret·socket 은 쓸 수 없다.
	// +optional
	Volumes []corev1.Volume `json:"volumes,omitempty"`
	// Sidecars 는 추가 container 다. 예약 이름 pgbouncer·agent·agent-init 은 쓸 수 없다.
	// +optional
	Sidecars []corev1.Container `json:"sidecars,omitempty"`
	// ExtraInitContainers 는 추가 init container 다. 예약 이름 규칙은 Sidecars 와 같다.
	// +optional
	ExtraInitContainers []corev1.Container `json:"extraInitContainers,omitempty"`
	// +optional
	PodDisruptionBudget *PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
}

// DeploymentStrategySpec 은 Deployment strategy 중 type 만 공개한다.
type DeploymentStrategySpec struct {
	// +kubebuilder:default=RollingUpdate
	// +kubebuilder:validation:Enum=RollingUpdate
	Type string `json:"type,omitempty"`
}

// TemplateMetadataSpec 은 사용자가 소유하는 label·annotation 이다. operator 소유 label 을 지정하면 병합 검증이 거부한다.
type TemplateMetadataSpec struct {
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// PodDisruptionBudgetSpec 은 역할 Deployment 하나를 보호한다. minAvailable 과 maxUnavailable 은 같은 허용 중단량을
// 반대 방향으로 정하므로 함께 쓰지 않는다(CEL 이 저장 전에 검사한다).
//
// +kubebuilder:validation:XValidation:rule="!(has(self.minAvailable) && has(self.maxUnavailable))",message="minAvailable and maxUnavailable are mutually exclusive"
type PodDisruptionBudgetSpec struct {
	// +optional
	MinAvailable *intstr.IntOrString `json:"minAvailable,omitempty"`
	// +optional
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
	// +optional
	// +kubebuilder:validation:Enum=IfHealthyBudget;AlwaysAllow
	UnhealthyPodEvictionPolicy *policyv1.UnhealthyPodEvictionPolicyType `json:"unhealthyPodEvictionPolicy,omitempty"`
}

// ServicesSpec 은 애플리케이션이 붙는 고정 Service 두 개다. topology 변경으로는 바뀌지 않는다.
type ServicesSpec struct {
	// +kubebuilder:default={}
	Writer ServiceSpec `json:"writer,omitempty"`
	// +kubebuilder:default={}
	Reader ServiceSpec `json:"reader,omitempty"`
}

// ServiceSpec 은 고정 Service 하나의 사용자 소유 표면이다. selector·targetPort·역할 label 은 operator 소유다.
// port 는 client 가 보는 Service port 이고, targetPort 는 renderer 가 PgBouncer listen_port 로 맞춘다.
// ExternalName 은 data plane 이 아니라 받지 않는다. type 과 맞지 않는 field 조합은 병합 검증이 거부한다.
type ServiceSpec struct {
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
	// +kubebuilder:default=ClusterIP
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	Type corev1.ServiceType `json:"type,omitempty"`
	// +kubebuilder:default=6432
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	NodePort *int32 `json:"nodePort,omitempty"`
	// +optional
	ExternalTrafficPolicy corev1.ServiceExternalTrafficPolicy `json:"externalTrafficPolicy,omitempty"`
	// +optional
	InternalTrafficPolicy *corev1.ServiceInternalTrafficPolicy `json:"internalTrafficPolicy,omitempty"`
	// +optional
	SessionAffinity corev1.ServiceAffinity `json:"sessionAffinity,omitempty"`
	// +optional
	SessionAffinityConfig *corev1.SessionAffinityConfig `json:"sessionAffinityConfig,omitempty"`
	// +optional
	HealthCheckNodePort *int32 `json:"healthCheckNodePort,omitempty"`
	// +optional
	LoadBalancerClass *string `json:"loadBalancerClass,omitempty"`
	// +optional
	LoadBalancerSourceRanges []string `json:"loadBalancerSourceRanges,omitempty"`
	// +optional
	AllocateLoadBalancerNodePorts *bool `json:"allocateLoadBalancerNodePorts,omitempty"`
}

// TopologyPolicySpec 은 Aurora 에 접속한 뒤 관측을 어떻게 해석하고 변화에 어떻게 반응할지 정한다.
// threshold(연속 횟수)와 after(지속 시간)는 AND 로 묶는다.
type TopologyPolicySpec struct {
	// UnhealthyThreshold 는 backend 에서 빼기 위한 연속 실패 횟수다.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	UnhealthyThreshold int32 `json:"unhealthyThreshold,omitempty"`
	// UnhealthyAfter 는 실패가 이어져야 하는 시간이다.
	// +kubebuilder:default="5s"
	UnhealthyAfter metav1.Duration `json:"unhealthyAfter,omitempty"`
	// HealthyThreshold 는 unhealthy 대상이 backend 로 돌아오기 위한 연속 성공 횟수다. 이미 healthy 인 대상에는 적용하지 않는다.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	HealthyThreshold int32 `json:"healthyThreshold,omitempty"`
	// HealthyAfter 는 unhealthy 대상이 성공 상태를 유지해야 하는 시간이다.
	// +kubebuilder:default="5s"
	HealthyAfter metav1.Duration `json:"healthyAfter,omitempty"`
	// MissingThreshold 는 성공한 SQL discovery 회차에서 연속으로 보이지 않은 횟수다. 회차 자체가 실패하면 누적하지 않는다.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	MissingThreshold int32 `json:"missingThreshold,omitempty"`
	// MissingAfter 는 미관측 상태가 이어져야 하는 시간이다. 이 시간이 지나면 그 주소의 monitor 를 끝낸다.
	// +kubebuilder:default="30s"
	MissingAfter metav1.Duration `json:"missingAfter,omitempty"`
	// WriterIsAlsoReader 는 실제 reader 가 있을 때 writer 를 reader 목록에도 넣을지 정한다. reader 가 없으면 값과 무관하게 writer 를 fallback 으로 넣는다.
	// +optional
	WriterIsAlsoReader bool `json:"writerIsAlsoReader,omitempty"`
	// DropOldWriterConnections 는 RELOAD 뒤 이전 writer server 에 연결돼 있던 PgBouncer client 를 KILL_CLIENT 할지 정한다.
	// +optional
	DropOldWriterConnections bool `json:"dropOldWriterConnections,omitempty"`
	// +kubebuilder:default={}
	BlueGreen BlueGreenSpec `json:"bluegreen,omitempty"`
}

// BlueGreenSpec 은 source 에서 target 으로 backend 를 바꾸는 전환을 켜고, 안전 회수 시점과 연결 처리 방식을 정한다.
type BlueGreenSpec struct {
	// Enabled 는 Blue/Green 관측과 전용 전환 경로를 켠다. 꺼도 일반 writer·reader 시나리오는 topology 를 따라간다.
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`
	// SwitchTimeout 은 source 인계가 늦을 때 중간 게시와 PAUSE 를 안전 회수 경로로 넘기는 시점이다.
	// 전환을 반드시 끝내야 하는 시한이 아니다. 표준 이름 게시에는 여전히 source SQL 인계 증거가 필요하다.
	// +kubebuilder:default="2m"
	SwitchTimeout metav1.Duration `json:"switchTimeout,omitempty"`
	// SwitchResumeTimeout 은 PAUSE 부터 writer RESUME 까지의 상한이다. 만료되면 green 개방을 못 봤어도 RESUME 한다.
	// +kubebuilder:default="30s"
	SwitchResumeTimeout metav1.Duration `json:"switchResumeTimeout,omitempty"`
	// DropBlueConnections 는 host 변경 뒤 blue backend 에 남은 client 연결을 끊을지 정한다. 쓰기 정지 여부와는 다른 축이다.
	// +kubebuilder:default=true
	DropBlueConnections *bool `json:"dropBlueConnections,omitempty"`
	// SuspendBlueWriteConnections 는 green writer 가 아직 열리지 않았을 때 쓰기 연결을 PAUSE 로 붙들지 정한다(두방 경로).
	// +kubebuilder:default=true
	SuspendBlueWriteConnections *bool `json:"suspendBlueWriteConnections,omitempty"`
}
