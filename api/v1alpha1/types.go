// §5.3 · CR 의 spec. 여섯 갈래를 위에서 아래로 적는다

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Role 은 PgBouncer 워크로드 그룹이 지는 의무다.
// +kubebuilder:validation:Enum=writer;reader
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// AgentLogFormat 은 Agent 로그 출력 형식이다.
// +kubebuilder:validation:Enum=plain;json
type AgentLogFormat string

// NoHealthyReaderPolicy 는 기본 reader 그룹에 healthy reader 가 하나도 없을 때 가리킬 대상이다.
// +kubebuilder:validation:Enum=writer;allReaders
type NoHealthyReaderPolicy string

// NoZoneMatchPolicy 는 zone 그룹에 그 AZ 의 reader 가 하나도 없을 때의 처리다.
// +kubebuilder:validation:Enum=exclude;anyZone
type NoZoneMatchPolicy string

const (
	AgentLogFormatPlain AgentLogFormat = "plain"
	AgentLogFormatJSON  AgentLogFormat = "json"
)

// AgentUpgradePolicy 는 승인된 Agent 교체를 어떻게 rollout 할지다.
// +kubebuilder:validation:Enum=none;rollout;smart
type AgentUpgradePolicy string

const (
	AgentUpgradePolicyNone    AgentUpgradePolicy = "none"
	AgentUpgradePolicyRollout AgentUpgradePolicy = "rollout"
	AgentUpgradePolicySmart   AgentUpgradePolicy = "smart"
)

// ApprovalOutcome 은 Agent 교체 허가 사건의 결과다.
// +kubebuilder:validation:Enum=Approved;Rejected
type ApprovalOutcome string

const (
	ApprovalOutcomeApproved ApprovalOutcome = "Approved"
	ApprovalOutcomeRejected ApprovalOutcome = "Rejected"
)

// TransitionKind 는 여러 tick 에 걸친 전환의 종류다.
// +kubebuilder:validation:Enum=WriterChange;BlueGreen
type TransitionKind string

const (
	TransitionKindWriterChange TransitionKind = "WriterChange"
	TransitionKindBlueGreen    TransitionKind = "BlueGreen"
)

// TransitionExit 는 전환이 끝난 경로다. 정상 진행·정상 종료는 빈 값이다.
// +kubebuilder:validation:Enum=Timeout;Failed
type TransitionExit string

const (
	TransitionExitTimeout TransitionExit = "Timeout"
	TransitionExitFailed  TransitionExit = "Failed"
)

// PgBouncerAurora 는 PgBouncer 워크로드 한 벌을 선언하는 CR 이다.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pgba
// +kubebuilder:printcolumn:name="Writer",type=string,JSONPath=`.status.report.writer`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Transition",type=string,JSONPath=`.status.transition.transition`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type PgBouncerAurora struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PgBouncerAuroraSpec   `json:"spec,omitempty"`
	Status PgBouncerAuroraStatus `json:"status,omitempty"`
}

// PgBouncerAuroraList 는 PgBouncerAurora 의 목록이다.
// +kubebuilder:object:root=true
type PgBouncerAuroraList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PgBouncerAurora `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PgBouncerAurora{}, &PgBouncerAuroraList{})
}

// PgBouncerAuroraSpec 은 CR 의 spec 이다.
// selfResumeAfter 는 switchResumeTimeout 보다 커야 한다. 두 값 중 하나라도 없을 수 있으므로
// has() 로 존재를 먼저 확인한다.
// +kubebuilder:validation:XValidation:rule="!has(self.agent) || !has(self.agent.selfResumeAfter) || !has(self.topologyPolicy) || !has(self.topologyPolicy.bluegreen) || !has(self.topologyPolicy.bluegreen.switchResumeTimeout) || duration(self.agent.selfResumeAfter) > duration(self.topologyPolicy.bluegreen.switchResumeTimeout)",message="spec.agent.selfResumeAfter must be greater than spec.topologyPolicy.bluegreen.switchResumeTimeout"
type PgBouncerAuroraSpec struct {
	Secrets   SecretsSpec   `json:"secrets"`
	Discovery DiscoverySpec `json:"discovery"`
	PgBouncer PgBouncerSpec `json:"pgbouncer"`
	// +kubebuilder:default={}
	Services ServicesSpec `json:"services,omitempty"`
	// +kubebuilder:default={}
	TopologyPolicy TopologyPolicySpec `json:"topologyPolicy,omitempty"`
	// +kubebuilder:default={}
	Agent AgentSpec `json:"agent,omitempty"`
}

// SecretsSpec 은 Secret 이름만 갖는다. 평문은 CR 에 들어가지 않는다.
type SecretsSpec struct {
	// Manager 는 Manager 가 SQL 관측에 쓰고 Agent 가 admin·stats 계정을 만드는 데 쓰는 Secret 이름이다.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Manager string `json:"manager"`
	// User 는 Agent 가 userlist.txt 를 만드는 데 쓰는 Secret 이름이다. 없으면 manager 계정만 렌더한다.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	User string `json:"user,omitempty"`
}

// DiscoverySpec 은 Aurora 를 찾는 값이다.
type DiscoverySpec struct {
	// ClusterName 은 현재 Aurora 클러스터 이름이자 cluster endpoint 의 prefix 다.
	// RDS 식별자 형식이다. RDS 는 식별자를 소문자로 저장해 돌려주므로 대문자를 받으면 응답과 맞춰 볼 수 없다.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z]([a-z0-9]|-[a-z0-9])*$`
	ClusterName string `json:"clusterName"`
	// EndpointDomain 은 cluster prefix 를 뺀 endpoint domain suffix 다.
	// +kubebuilder:validation:MinLength=1
	EndpointDomain string `json:"endpointDomain"`
	// Port 는 source 클러스터의 SQL discovery 와 평상시 monitor port 다.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=5432
	Port int32 `json:"port,omitempty"`
	// Database 는 discovery 와 monitor 가 질의할 database 다.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:default=postgres
	Database string `json:"database,omitempty"`
	// SSLMode 는 source PostgreSQL 연결의 libpq sslmode 다.
	// +kubebuilder:validation:Enum=disable;allow;prefer;require;verify-ca;verify-full
	// +kubebuilder:default=require
	SSLMode string `json:"sslMode,omitempty"`
}

// AgentSpec 은 Pod 안 적용 주체의 운영 값이다.
// +kubebuilder:default={}
type AgentSpec struct {
	// Image 는 승인된 Agent 교체의 목표 image pin 이다. 없으면 승인 시점의 Manager image 를 쓴다.
	Image string `json:"image,omitempty"`
	// ImagePullPolicy 는 init container 와 sidecar 에 함께 적용한다.
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// Resources 는 init container 와 sidecar 에 함께 적용한다.
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// LogFormat 은 Agent 로그 형식이다.
	// +kubebuilder:default=plain
	LogFormat AgentLogFormat `json:"logFormat,omitempty"`
	// UpgradePolicy 는 자동 교체 정책이다.
	// +kubebuilder:default=rollout
	UpgradePolicy AgentUpgradePolicy `json:"upgradePolicy,omitempty"`
	// UpgradeWindow 는 교체 허가 사건을 만드는 cron 식이다. 없으면 leader 기동에서 한 번 허가한다.
	UpgradeWindow string `json:"upgradeWindow,omitempty"`
	// SelfResumeAfter 는 Manager 부재 중 Agent 가 스스로 RESUME 하기까지의 시간이다.
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +kubebuilder:default="1m"
	SelfResumeAfter metav1.Duration `json:"selfResumeAfter,omitempty,omitzero"`
	// PodReclaimTimeout 은 현재 게시를 Ack 하지 않는 serving Pod 를 회수하기 전에 기다리는 시간이다.
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +kubebuilder:default="5m"
	PodReclaimTimeout metav1.Duration `json:"podReclaimTimeout,omitempty,omitzero"`
}

// PgBouncerSpec 은 data plane workload 의 공통값과 그룹 override 를 담는다.
// zone 은 additionalReaders 항목에만 둔다. writer 와 기본 reader 에도 필드를 선언해 두고 여기서 금지한다.
// 이 규칙이 없으면 structural pruning 이 그 key 를 조용히 지운다.
// +kubebuilder:validation:XValidation:rule="(!has(self.writer) || !has(self.writer.zone)) && (!has(self.reader) || !has(self.reader.zone))",message="zone is only allowed under spec.pgbouncer.additionalReaders"
type PgBouncerSpec struct {
	// WorkloadSpec 은 공통 Deployment·Pod 표면이다. 사용자가 보는 key 는 spec.pgbouncer 바로 아래다.
	WorkloadSpec `json:",inline"`

	// Image 는 PgBouncer image 다.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// Config 는 INI 세 영역이다.
	Config PgBouncerConfigSpec `json:"config,omitempty"`
	// ZoneNodeLabel 은 zone 을 노드에서 찾을 때 읽는 노드 라벨 key 다.
	// +kubebuilder:default=topology.kubernetes.io/zone
	ZoneNodeLabel string `json:"zoneNodeLabel,omitempty"`
	// Writer 는 writer 그룹을 덮는 값이다. writer 그룹은 항상 하나 있다.
	Writer RoleOverrideSpec `json:"writer,omitempty"`
	// Reader 는 기본 reader 그룹을 덮는 값과 생성 여부다.
	// +kubebuilder:default={}
	Reader ReaderSpec `json:"reader,omitempty"`
	// AdditionalReaders 의 key 하나가 reader 그룹 하나다. 최대 4개다.
	// key 는 RFC 1123 label 이어야 하고 writer·reader 는 쓸 수 없다.
	// +kubebuilder:validation:MaxProperties=4
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.size() <= 63 && k.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && k != 'writer' && k != 'reader')",message="additionalReaders keys must be RFC 1123 labels and must not be writer or reader"
	AdditionalReaders map[string]AdditionalReaderSpec `json:"additionalReaders,omitempty"`
}

// PgBouncerConfigSpec 은 PgBouncer INI 의 세 영역이다. 값은 전부 문자열이다.
type PgBouncerConfigSpec struct {
	// PgBouncer 는 [pgbouncer] 영역이다. 값이 문자열이라 listen_port 범위와 unix_socket_mode 형식은
	// map 전체를 보는 CEL 이 검사한다.
	// +kubebuilder:validation:XValidation:rule="!('listen_port' in self) || (self['listen_port'].matches('^[1-9][0-9]{0,4}$') && int(self['listen_port']) >= 1 && int(self['listen_port']) <= 65535)",message="listen_port must be a decimal 1..65535 without a leading zero"
	// +kubebuilder:validation:XValidation:rule="!('unix_socket_mode' in self) || self['unix_socket_mode'].matches('^[0-7]{4}$')",message="unix_socket_mode must be a four-digit octal number"
	PgBouncer map[string]string `json:"pgbouncer,omitempty"`
	// Databases 는 [databases] 다. 항목 이름이 key 이고 값이 그 항목의 설정 map 이다.
	Databases map[string]map[string]string `json:"databases,omitempty"`
	// Users 는 [users] 다.
	Users map[string]map[string]string `json:"users,omitempty"`
}

// WorkloadSpec 은 모든 그룹이 공유하는 Deployment·Pod 표면이다.
type WorkloadSpec struct {
	// Replicas 는 공통 replica 수다.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1
	Replicas *int32 `json:"replicas,omitempty"`
	// DeploymentMetadata 는 Deployment 에 더할 label·annotation 이다.
	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	// PodMetadata 는 Pod 에 더할 label·annotation 이다.
	PodMetadata TemplateMetadataSpec `json:"podMetadata,omitempty"`
	// Strategy 는 Deployment 전략이다. Recreate 는 serving Pod 를 전부 없애므로 받지 않는다.
	// +kubebuilder:default={}
	Strategy *DeploymentStrategySpec `json:"strategy,omitempty"`
	// TerminationGracePeriodSeconds 는 없으면 renderer 가 30 을 쓴다.
	// +kubebuilder:validation:Minimum=0
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// NodeSelector 는 그룹 override 와 key 단위로 합친다.
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// Affinity 는 그룹 override 가 있으면 통째로 바뀐다.
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// Tolerations 는 그룹 override 가 있으면 통째로 바뀐다.
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// Command 는 operator 가 소유하는 PgBouncer container 에 적용한다.
	Command []string `json:"command,omitempty"`
	// Env 는 PgBouncer container 에 적용한다.
	Env []corev1.EnvVar `json:"env,omitempty"`
	// Resources 는 PgBouncer container 에 적용한다.
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// LivenessProbe 는 PgBouncer container 에 적용한다.
	LivenessProbe *corev1.Probe `json:"livenessProbe,omitempty"`
	// ReadinessProbe 는 PgBouncer container 에 적용한다.
	ReadinessProbe *corev1.Probe `json:"readinessProbe,omitempty"`
	// StartupProbe 는 PgBouncer container 에 적용한다.
	StartupProbe *corev1.Probe `json:"startupProbe,omitempty"`
	// VolumeMounts 는 PgBouncer container 의 추가 mount 다.
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`
	// Volumes 는 Pod 의 추가 volume 이다. 예약 이름 config·manager-secret·user-secret·socket·kube-api-access 와 projected volume 의 serviceAccountToken source 는 쓸 수 없다.
	Volumes []corev1.Volume `json:"volumes,omitempty"`
	// Sidecars 는 추가 container 다. 예약 이름 pgbouncer·agent·agent-init 은 쓸 수 없다.
	Sidecars []corev1.Container `json:"sidecars,omitempty"`
	// ExtraInitContainers 는 추가 init container 다. 같은 예약 이름 규칙을 따른다.
	ExtraInitContainers []corev1.Container `json:"extraInitContainers,omitempty"`
	// PodDisruptionBudget 은 그룹 Deployment 하나를 보호한다.
	PodDisruptionBudget *PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
	// PodSecurityContext 는 Pod 수준 securityContext 다. Pod Security Admission restricted namespace 에 필요하다.
	PodSecurityContext *corev1.PodSecurityContext `json:"podSecurityContext,omitempty"`
	// SecurityContext 는 PgBouncer container 의 securityContext 다. Agent 두 container 는 operator 가 정한다.
	SecurityContext *corev1.SecurityContext `json:"securityContext,omitempty"`
}

// WorkloadOverrideSpec 은 그룹별로 실제로 달라질 수 있는 workload 값이다.
type WorkloadOverrideSpec struct {
	// +kubebuilder:validation:Minimum=1
	Replicas *int32 `json:"replicas,omitempty"`
	// DeploymentMetadata 는 공통값에 더한다.
	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	// PodMetadata 는 공통값에 더한다.
	PodMetadata TemplateMetadataSpec `json:"podMetadata,omitempty"`
	// NodeSelector 는 공통값과 key 단위로 합친다.
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// Affinity 는 있으면 공통값을 통째로 바꾼다.
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// Tolerations 는 있으면 공통값을 통째로 바꾼다.
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// Resources 는 있으면 공통값을 통째로 바꾼다.
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// PodDisruptionBudget 은 있으면 공통값을 통째로 바꾼다.
	PodDisruptionBudget *PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
}

// RoleOverrideSpec 은 역할 그룹을 덮는 값이다. config 와 workload override 를 함께 담는다.
type RoleOverrideSpec struct {
	// Config 는 이 그룹의 INI 세 영역이다.
	Config PgBouncerConfigSpec `json:"config,omitempty"`
	// WorkloadOverrideSpec 의 항목이 spec.pgbouncer.writer·reader 바로 아래 key 로 나온다.
	WorkloadOverrideSpec `json:",inline"`
	// Zone 은 additionalReaders 항목에만 뜻이 있다. 여기 값은 spec.pgbouncer CEL 이 거부한다.
	Zone *string `json:"zone,omitempty"`
}

// ReaderSpec 은 기본 reader 그룹(이름이 빈 값)을 덮는 값과 생성 여부다.
type ReaderSpec struct {
	RoleOverrideSpec `json:",inline"`
	// Enabled 는 기본 reader 그룹을 만드는지다. false 면 그 그룹의 자원을 지운다.
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`
}

// AdditionalReaderSpec 은 추가 reader 그룹 하나다. PgBouncer 설정은 받지 않는다.
// +kubebuilder:validation:XValidation:rule="!has(self.noZoneMatch) || (has(self.zone) && size(self.zone) > 0)",message="noZoneMatch requires zone"
type AdditionalReaderSpec struct {
	// WorkloadOverrideSpec 의 항목이 이 항목 아래 key 로 나온다.
	WorkloadOverrideSpec `json:",inline"`
	// Zone 은 이 AZ 의 reader 만 담는다. 없으면 AZ 로 거르지 않는다.
	Zone *string `json:"zone,omitempty"`
	// Include 는 비면 모든 reader, 값이 있으면 그 이름들과의 교집합만 남긴다.
	Include []string `json:"include,omitempty"`
	// Exclude 는 항상 차집합으로 뺀다.
	Exclude []string `json:"exclude,omitempty"`
	// NoZoneMatch 는 zone·include·exclude 를 모두 통과한 reader 가 없을 때의 처리다.
	// exclude(기본값)는 traffic 게이트로 그룹을 Service 에서 빼고, 현행 목록에 writer 가 남았으면 목록을 비운다.
	// anyZone 은 zone 조건만 빼고 다시 고른다. 그 후보 가운데 AZ 를 아직 모르는 reader 가 있으면 넓히지 않는다.
	// 그동안에도 현행 목록에 writer 가 남았으면 그 host 만 빼고, 남는 host 가 없으면 목록을 비운다.
	NoZoneMatch NoZoneMatchPolicy `json:"noZoneMatch,omitempty"`
	// InReaderService 는 이 그룹을 대표 Service <cr>-reader 에 편입할지다.
	// +kubebuilder:default=false
	InReaderService bool `json:"inReaderService,omitempty"`
}

// DeploymentStrategySpec 은 Deployment 전략이다. RollingUpdate 만 받는다.
type DeploymentStrategySpec struct {
	// +kubebuilder:validation:Enum=RollingUpdate
	// +kubebuilder:default=RollingUpdate
	Type string `json:"type,omitempty"`
}

// TemplateMetadataSpec 은 객체 metadata 에 더할 label·annotation 이다.
type TemplateMetadataSpec struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// PodDisruptionBudgetSpec 은 그룹 Deployment 하나를 보호한다.
// minAvailable 과 maxUnavailable 은 같은 허용 중단량을 반대 방향으로 정하므로 함께 쓰지 않는다.
// +kubebuilder:validation:XValidation:rule="!(has(self.minAvailable) && has(self.maxUnavailable))",message="minAvailable and maxUnavailable are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="has(self.minAvailable) || has(self.maxUnavailable)",message="one of minAvailable or maxUnavailable is required"
type PodDisruptionBudgetSpec struct {
	MinAvailable   *intstr.IntOrString `json:"minAvailable,omitempty"`
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
	// +kubebuilder:validation:Enum=IfHealthyBudget;AlwaysAllow
	UnhealthyPodEvictionPolicy *policyv1.UnhealthyPodEvictionPolicyType `json:"unhealthyPodEvictionPolicy,omitempty"`
}

// ServicesSpec 은 client 가 붙는 Service 둘이다.
type ServicesSpec struct {
	// +kubebuilder:default={}
	Writer ServiceSpec `json:"writer,omitempty"`
	// +kubebuilder:default={}
	Reader ServiceSpec `json:"reader,omitempty"`
}

// ServiceSpec 은 Service 하나의 표면이다.
// sessionAffinityConfig 는 sessionAffinity 가 ClientIP 일 때만 받는다.
// +kubebuilder:validation:XValidation:rule="!has(self.sessionAffinityConfig) || (has(self.sessionAffinity) && self.sessionAffinity == 'ClientIP')",message="sessionAffinityConfig requires sessionAffinity ClientIP"
// +kubebuilder:validation:XValidation:rule="!has(self.sessionAffinityConfig) || !has(self.sessionAffinityConfig.clientIP) || !has(self.sessionAffinityConfig.clientIP.timeoutSeconds) || (self.sessionAffinityConfig.clientIP.timeoutSeconds >= 1 && self.sessionAffinityConfig.clientIP.timeoutSeconds <= 86400)",message="sessionAffinityConfig.clientIP.timeoutSeconds must be 1..86400"
type ServiceSpec struct {
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	// +kubebuilder:default=ClusterIP
	Type corev1.ServiceType `json:"type,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=6432
	Port        int32             `json:"port,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	NodePort *int32 `json:"nodePort,omitempty"`
	// +kubebuilder:validation:Enum=Cluster;Local
	ExternalTrafficPolicy corev1.ServiceExternalTrafficPolicy `json:"externalTrafficPolicy,omitempty"`
	// +kubebuilder:validation:Enum=Cluster;Local
	InternalTrafficPolicy *corev1.ServiceInternalTrafficPolicy `json:"internalTrafficPolicy,omitempty"`
	// TrafficDistribution 은 대표 Service 에만 뜻이 있다. PreferSameZone 만 받는다.
	// +kubebuilder:validation:Enum=PreferSameZone
	TrafficDistribution *string `json:"trafficDistribution,omitempty"`
	// +kubebuilder:validation:Enum=None;ClientIP
	SessionAffinity       corev1.ServiceAffinity        `json:"sessionAffinity,omitempty"`
	SessionAffinityConfig *corev1.SessionAffinityConfig `json:"sessionAffinityConfig,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	HealthCheckNodePort           *int32   `json:"healthCheckNodePort,omitempty"`
	LoadBalancerClass             *string  `json:"loadBalancerClass,omitempty"`
	LoadBalancerSourceRanges      []string `json:"loadBalancerSourceRanges,omitempty"`
	AllocateLoadBalancerNodePorts *bool    `json:"allocateLoadBalancerNodePorts,omitempty"`
}

// TopologyPolicySpec 은 topology 변화에 반응하는 정책이다.
type TopologyPolicySpec struct {
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=3
	UnhealthyThreshold int32 `json:"unhealthyThreshold,omitempty"`
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +kubebuilder:default="5s"
	UnhealthyAfter metav1.Duration `json:"unhealthyAfter,omitempty,omitzero"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=2
	HealthyThreshold int32 `json:"healthyThreshold,omitempty"`
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +kubebuilder:default="5s"
	HealthyAfter metav1.Duration `json:"healthyAfter,omitempty,omitzero"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=3
	MissingThreshold int32 `json:"missingThreshold,omitempty"`
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +kubebuilder:default="30s"
	MissingAfter metav1.Duration `json:"missingAfter,omitempty,omitzero"`
	// WriterIsAlsoReader 는 실제 reader 가 있을 때 writer 를 기본 reader 목록에도 넣을지다.
	WriterIsAlsoReader bool `json:"writerIsAlsoReader,omitempty"`
	// NoHealthyReader 는 기본 reader 그룹에 healthy reader 가 없을 때 writer 를 가리킬지(writer),
	// discovery 의 reader 를 모두 가리킬지(allReaders)다. 추가 reader 그룹은 언제나 자기 reader 를 모두 가리킨다.
	// +kubebuilder:default=writer
	NoHealthyReader NoHealthyReaderPolicy `json:"noHealthyReader,omitempty"`
	// DropOldWriterConnections 는 RELOAD 뒤 이전 writer server 를 붙든 client 를 KILL_CLIENT 할지다.
	DropOldWriterConnections bool `json:"dropOldWriterConnections,omitempty"`
	// +kubebuilder:default={}
	BlueGreen BlueGreenSpec `json:"bluegreen,omitempty"`
}

// BlueGreenSpec 은 Blue/Green 관측과 전용 전환 경로를 켠다.
type BlueGreenSpec struct {
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +kubebuilder:default="2m"
	SwitchTimeout metav1.Duration `json:"switchTimeout,omitempty,omitzero"`
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +kubebuilder:default="30s"
	SwitchResumeTimeout metav1.Duration `json:"switchResumeTimeout,omitempty,omitzero"`
	// +kubebuilder:default=true
	DropBlueConnections *bool `json:"dropBlueConnections,omitempty"`
	// +kubebuilder:default=true
	SuspendBlueWriteConnections *bool `json:"suspendBlueWriteConnections,omitempty"`
}
