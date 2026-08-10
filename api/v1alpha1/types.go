package v1alpha1

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pgba

// PgBouncerAurora 는 Aurora 클러스터 하나와 그 앞의 고정 PgBouncer 두 벌을 묶는다.
type PgBouncerAurora struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PgBouncerAuroraSpec   `json:"spec,omitempty"`
	Status PgBouncerAuroraStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

type PgBouncerAuroraList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PgBouncerAurora `json:"items"`
}

func init() { SchemeBuilder.Register(&PgBouncerAurora{}, &PgBouncerAuroraList{}) }

// PgBouncerAuroraSpec 은 원하는 상태다.
//
// 모든 CR 에 같은 값인 주기·타임아웃·동시성은 여기 없다. 그것들은 operator
// 플래그다 — 클러스터마다 다른 값만 CR 필드다. docs/operator.md
type PgBouncerAuroraSpec struct {
	// OperatorID 는 이 CR 을 맡을 operator 를 선언한다. operator 의
	// --operator-id 와 일치할 때만 관리된다. 비우면 --operator-id 없이 뜬
	// operator 가 맡는다 — 빈 값도 값이다.
	OperatorID string `json:"operatorID,omitempty"`

	Secrets        SecretsSpec        `json:"secrets"`
	Discovery      DiscoverySpec      `json:"discovery"`
	Agent          AgentSpec          `json:"agent"`
	PgBouncer      PgBouncerSpec      `json:"pgbouncer"`
	Services       ServicesSpec       `json:"services,omitempty"`
	TopologyPolicy TopologyPolicySpec `json:"topologyPolicy,omitempty"`
}

// SecretsSpec 은 입력 Secret 두 개를 가리킨다.
type SecretsSpec struct {
	// Manager 는 기계 계정을 담는다 — discovery/monitor 의 DB 로그인과
	// PgBouncer admin/stats 계정.
	// +kubebuilder:validation:MinLength=1
	Manager string `json:"manager"`
	// User 는 PgBouncer userlist 를 담는다.
	// +kubebuilder:validation:MinLength=1
	User string `json:"user"`
}

// DiscoverySpec 은 Aurora 클러스터를 어떻게 찾고 접속하는지 정한다.
// 주기와 타임아웃은 여기 없다(operator 플래그).
type DiscoverySpec struct {
	// ClusterName 은 RDS API 가 쓰는 DB cluster 식별자이자 cluster endpoint 의
	// 첫 DNS 레이블이다.
	// +kubebuilder:validation:MinLength=1
	ClusterName string `json:"clusterName"`
	// EndpointDomain 은 cluster prefix 를 뺀 endpoint 접미사다.
	// 예: "abcdefghijk.ap-northeast-2.rds.amazonaws.com"
	//
	// 셋을 이 접미사에서 조합한다. 각각 따로 흔들리는 URL 을 받지 않기 위해서다.
	// writer 는 {clusterName}.cluster-{endpointDomain},
	// reader 는 {clusterName}.cluster-ro-{endpointDomain},
	// instance 는 {instanceName}.{endpointDomain} 이다.
	//
	// backend host 로 쓰는 것은 instance 뿐이다. cluster endpoint 는 Blue/Green
	// 2차 점프 판정에만 쓴다 — 그 이름이 green 주소를 내놓는 시점이 이름
	// 정상화의 신호다.
	// +kubebuilder:validation:MinLength=1
	EndpointDomain string `json:"endpointDomain"`

	Port     int32  `json:"port,omitempty"`
	Database string `json:"database,omitempty"`
	SSLMode  string `json:"sslMode,omitempty"`
}

// BlueGreenSpec 은 Blue/Green 감지를 켜고 끈다.
//
// 꺼도 전환 자체는 된다 — writer/reader 시나리오가 결국 따라간다. 다만
// backend 연결이 끊긴 시간이 길어진다. docs/bluegreen.md
type BlueGreenSpec struct {
	// Enabled 는 메타데이터 함수 수집과 Blue/Green 시나리오를 켠다.
	//
	// 꺼도 전환 자체는 된다 — writer/reader 시나리오가 결국 따라간다. 다만
	// backend 연결이 끊긴 시간이 길어진다. RDS 중앙 워커는 이 값과 무관하게
	// 뜨고, Blue/Green describe 만 건너뛴다.
	Enabled bool `json:"enabled,omitempty"`

	// SwitchTimeout 은 **관측이 고장났을 때 창을 강제로 닫는 시간**이다.
	// 만료되면 스위치오버가 완료된 것으로 간주하고 원본 discovery 의
	// 인스턴스 엔드포인트로 게시한 뒤 커서를 해제한다.
	//
	// 창이 열려 있다는 것은 IP 좌표로 라우팅한다는 뜻이므로, 관측이 죽으면
	// DB 가 정상인데도 잘못된 host 를 영원히 가리킬 수 있다. 그것을 막는
	// 유일한 장치다. 진행 중임을 관측한 동안에만 연장된다.
	//
	// AWS JDBC/Python wrapper 가 기본 3분을 쓴다.
	// docs/bluegreen.md
	// +kubebuilder:default="2m"
	SwitchTimeout metav1.Duration `json:"switchTimeout,omitempty"`

	// SwitchResumeTimeout 은 **PAUSE 의 최대 시간**이다. Switch/Done 에서
	// green writer 개방을 기다리는 동안 이 시간이 되면, 개방을 못 봤어도
	// Resume/Started 로 **강제 진입**한다. 포기가 아니라 전이다.
	//
	// 계속 멈춰 있으면 pgbouncer query_wait_timeout 에 걸려 어차피 오류가
	// 되고 그때는 회복 경로도 없다. 실측 green 개방이 +11.2s 다.
	// agent.selfResumeAfter 는 반드시 이 값보다 커야 한다 — 작으면 정상
	// 전환 중에 agent 가 스스로 풀어 버린다. docs/agent.md
	// +kubebuilder:default="30s"
	SwitchResumeTimeout metav1.Duration `json:"switchResumeTimeout,omitempty"`

	// 아래 둘이 조작을 고르는 두 축이고 서로 독립이다.
	// docs/decisions/0013-host-change-is-two-axes.md

	// DropBlueConnections 는 전환 때 blue 를 붙들고 있는 client 를 끊을지
	// 정한다.
	//
	// 끄면 그 client 는 자기 연결이 끝날 때까지 blue 를 계속 붙든다. blue 는
	// 아직 살아 있으므로 오류는 아니지만 수렴이 늦다.
	// +kubebuilder:default=true
	DropBlueConnections bool `json:"dropBlueConnections,omitempty"`

	// SuspendBlueWriteConnections 는 전환 동안 blue 쓰기를 PAUSE 로 멈출지
	// 정한다.
	//
	// 멈추면 그 사이 요청이 끊기지 않고 큐에 쌓였다가 새 host 로 나가므로
	// logical replication catch-up 이 짧아진다. 대가는 그 구간의 지연이다.
	// +kubebuilder:default=true
	SuspendBlueWriteConnections bool `json:"suspendBlueWriteConnections,omitempty"`
}

// AgentSpec 은 config-agent 와 그 업그레이드 정책을 정한다.
//
// 전환 조작의 시간 예산은 여기 없다. 드레인 유예는 아예 없고(끊기로 한 연결은
// RELOAD 직후 즉시 끊는다), PAUSE 부터 RESUME 까지의 상한은
// spec.topologyPolicy.bluegreen 의 switchTimeout/switchResumeTimeout 이
// 그것이 전환의 의미상 예산이고, 여기 또 두면 둘이 어긋난다.
// docs/decisions/0012-connection-handling-is-a-policy.md
type AgentSpec struct {
	// Image 를 비우면 operator 가 자기 이미지에 맞춘다.
	Image string `json:"image,omitempty"`
	// ImagePullPolicy 와 Resources 는 operator 소유 agent 컨테이너 양쪽에
	// 적용된다. init 과 sidecar 는 구현 세부이지 별개 워크로드가 아니다.
	ImagePullPolicy corev1.PullPolicy           `json:"imagePullPolicy,omitempty"`
	Resources       corev1.ResourceRequirements `json:"resources,omitempty"`

	// +kubebuilder:default=plain
	// +kubebuilder:validation:Enum=plain;json
	LogFormat AgentLogFormat `json:"logFormat,omitempty"`

	// +kubebuilder:default=rollout
	// +kubebuilder:validation:Enum=none;rollout;smart
	UpgradePolicy AgentUpgradePolicy `json:"upgradePolicy,omitempty"`

	// UpgradeWindow 는 cron 표현식이다(CRON_TZ 접두 허용). 각 발생이 새 이미지
	// 캠페인을 허가하며, 이미 허가된 캠페인을 중단시키지는 않는다. 비우면
	// 프로세스 시작 시에만 허가한다.
	UpgradeWindow string `json:"upgradeWindow,omitempty"`

	// SelfResumeAfter 는 PAUSE 가 이만큼 지속되면 agent 가 **스스로**
	// RESUME 하는 임계다. 0 이면 비활성.
	//
	// operator 부재 중에는 podReclaimTimeout 이 동작하지 못한다 — Pod 를
	// 회수할 주체가 죽어 있기 때문이다. 이것이 그 구멍을 막는 유일한 장치다.
	//
	// agent 가 topology 를 판단하는 것이 아니다. 자기가 걸어 놓은 것을
	// 스스로 되돌리는 로컬 안전장치이며 host 를 고르지 않는다.
	// 반드시 bluegreen.switchResumeTimeout 보다 커야 한다 — 작으면 정상
	// 전환 중에 발동해 검증 전 트래픽을 흘려보낸다. docs/agent.md
	// +kubebuilder:default="1m"
	SelfResumeAfter metav1.Duration `json:"selfResumeAfter,omitempty"`

	// PodReclaimTimeout 은 agent 가 지시에 응답하지 않을 때 operator 가
	// Pod 를 회수하는 상한이다.
	//
	// 유독 긴 이유는 파괴적이기 때문이다 — 넘기면 Pod 를 지운다.
	// bluegreen.switchResumeTimeout(30s) 보다 훨씬 길어야 정상 전환 중에
	// 멀쩡한 Pod 를 죽이지 않는다. docs/crd.md
	// +kubebuilder:default="5m"
	PodReclaimTimeout metav1.Duration `json:"podReclaimTimeout,omitempty"`
}

type AgentLogFormat string

const (
	AgentLogFormatPlain AgentLogFormat = "plain"
	AgentLogFormatJSON  AgentLogFormat = "json"
)

// AgentUpgradePolicy 는 허가된 agent 이미지 캠페인이 고정 Deployment 두 벌을
// 어떻게 바꾸는지 정한다. 허가 자체는 시각 사건이지 topology 사건이 아니다.
// docs/decisions/0011-agent-upgrade-is-a-separate-axis.md
type AgentUpgradePolicy string

const (
	// AgentUpgradeNone 은 그대로 둔다.
	AgentUpgradeNone AgentUpgradePolicy = "none"
	// AgentUpgradeRollout 은 Deployment 를 패치해 롤아웃한다.
	AgentUpgradeRollout AgentUpgradePolicy = "rollout"
	// AgentUpgradeSmart 는 reader 를 먼저 끝내고 writer 로 간다.
	AgentUpgradeSmart AgentUpgradePolicy = "smart"
)

// PgBouncerSpec 은 공통 Deployment 설정과 역할별 override 다.
// 워크로드 필드를 inline 으로 둔 이유는 공개 CR 이 Kubernetes 의 평평한
// Deployment 템플릿 모양과 같아 보이게 하기 위해서다. 병합 순서는
// 공통 -> writer/reader.
type PgBouncerSpec struct {
	// +kubebuilder:validation:MinLength=1
	Image        string              `json:"image"`
	Config       PgBouncerConfigSpec `json:"config,omitempty"`
	WorkloadSpec `json:",inline"`

	Writer RoleOverrideSpec `json:"writer,omitempty"`
	Reader RoleOverrideSpec `json:"reader,omitempty"`
}

// PgBouncerConfigSpec 은 구조화된 pgbouncer 설정이다.
type PgBouncerConfigSpec struct {
	// PgBouncer 는 [pgbouncer] 섹션이다.
	PgBouncer map[string]string `json:"pgbouncer,omitempty"`
	// Databases 는 [databases] 섹션이며 항목 이름으로 키를 잡는다.
	Databases map[string]map[string]string `json:"databases,omitempty"`
	// Users 는 선택적인 [users] 섹션이다.
	Users map[string]map[string]string `json:"users,omitempty"`
	// Peers 는 선택적인 [peers] 섹션이다.
	Peers map[string]map[string]string `json:"peers,omitempty"`
}

// RoleOverrideSpec 은 두 역할 사이에서 실제로 달라지는 것만 노출한다.
// 전체 워크로드 표면은 PgBouncerSpec 에만 두어, Kubernetes 의 커다란 Pod
// 스키마가 CRD 에 한 번만 펼쳐지게 한다.
type RoleOverrideSpec struct {
	Config PgBouncerConfigSpec `json:"config,omitempty"`

	Replicas           *int32               `json:"replicas,omitempty"`
	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	PodMetadata        TemplateMetadataSpec `json:"podMetadata,omitempty"`

	NodeSelector              map[string]string                 `json:"nodeSelector,omitempty"`
	Affinity                  *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations               []corev1.Toleration               `json:"tolerations,omitempty"`
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	Resources                 corev1.ResourceRequirements       `json:"resources,omitempty"`
	PodDisruptionBudget       *PodDisruptionBudgetSpec          `json:"podDisruptionBudget,omitempty"`
}

// WorkloadSpec 은 두 역할이 공유하는 Deployment/Pod 템플릿 표면 전체다.
//
// operator 가 늘 소유하는 것은 여기 없다 — selector, 역할 label, restart
// policy, PgBouncer/agent 컨테이너, agent 환경변수, config/secret/socket
// 볼륨. 공통과 역할 값의 병합 규칙은 apply 가 문서화한다: metadata 와
// nodeSelector 는 키 단위로 합치고, resources 와 순서 있는 배치 목록은 역할
// 값이 있으면 대체한다.
type WorkloadSpec struct {
	// Replicas 는 공통·역할 어느 쪽도 없으면 1 이다.
	Replicas *int32 `json:"replicas,omitempty"`

	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	PodMetadata        TemplateMetadataSpec `json:"podMetadata,omitempty"`

	// Strategy 는 RollingUpdate 만 받는다. Recreate 는 고정 data plane 과
	// agent 수렴 보장을 깨므로 거부한다.
	Strategy                *appsv1.DeploymentStrategy `json:"strategy,omitempty"`
	MinReadySeconds         *int32                     `json:"minReadySeconds,omitempty"`
	RevisionHistoryLimit    *int32                     `json:"revisionHistoryLimit,omitempty"`
	ProgressDeadlineSeconds *int32                     `json:"progressDeadlineSeconds,omitempty"`

	TerminationGracePeriodSeconds *int64                            `json:"terminationGracePeriodSeconds,omitempty"`
	ServiceAccountName            string                            `json:"serviceAccountName,omitempty"`
	ImagePullSecrets              []corev1.LocalObjectReference     `json:"imagePullSecrets,omitempty"`
	NodeSelector                  map[string]string                 `json:"nodeSelector,omitempty"`
	Affinity                      *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations                   []corev1.Toleration               `json:"tolerations,omitempty"`
	TopologySpreadConstraints     []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	PriorityClassName             string                            `json:"priorityClassName,omitempty"`
	PreemptionPolicy              *corev1.PreemptionPolicy          `json:"preemptionPolicy,omitempty"`
	RuntimeClassName              *string                           `json:"runtimeClassName,omitempty"`
	SchedulerName                 string                            `json:"schedulerName,omitempty"`
	HostAliases                   []corev1.HostAlias                `json:"hostAliases,omitempty"`
	DNSPolicy                     corev1.DNSPolicy                  `json:"dnsPolicy,omitempty"`
	DNSConfig                     *corev1.PodDNSConfig              `json:"dnsConfig,omitempty"`
	Hostname                      string                            `json:"hostname,omitempty"`
	Subdomain                     string                            `json:"subdomain,omitempty"`
	ReadinessGates                []corev1.PodReadinessGate         `json:"readinessGates,omitempty"`
	EnableServiceLinks            *bool                             `json:"enableServiceLinks,omitempty"`
	PodSecurityContext            *corev1.PodSecurityContext        `json:"podSecurityContext,omitempty"`

	// 아래 표준 컨테이너 필드는 operator 소유 PgBouncer 컨테이너에 적용된다.
	// 이미지와 필수 config/socket 마운트는 operator 소유로 남는다.
	ImagePullPolicy          corev1.PullPolicy           `json:"imagePullPolicy,omitempty"`
	Command                  []string                    `json:"command,omitempty"`
	Args                     []string                    `json:"args,omitempty"`
	WorkingDir               string                      `json:"workingDir,omitempty"`
	Env                      []corev1.EnvVar             `json:"env,omitempty"`
	EnvFrom                  []corev1.EnvFromSource      `json:"envFrom,omitempty"`
	Resources                corev1.ResourceRequirements `json:"resources,omitempty"`
	ContainerSecurityContext *corev1.SecurityContext     `json:"containerSecurityContext,omitempty"`
	Lifecycle                *corev1.Lifecycle           `json:"lifecycle,omitempty"`
	LivenessProbe            *corev1.Probe               `json:"livenessProbe,omitempty"`
	ReadinessProbe           *corev1.Probe               `json:"readinessProbe,omitempty"`
	StartupProbe             *corev1.Probe               `json:"startupProbe,omitempty"`
	VolumeMounts             []corev1.VolumeMount        `json:"volumeMounts,omitempty"`

	ExtraInitContainers []corev1.Container       `json:"extraInitContainers,omitempty"`
	Sidecars            []corev1.Container       `json:"sidecars,omitempty"`
	Volumes             []corev1.Volume          `json:"volumes,omitempty"`
	PodDisruptionBudget *PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
}

// TemplateMetadataSpec 은 호출자가 소유하는 label/annotation 이다.
// operator 의 cluster/role label 은 따로 붙으며 대체할 수 없다.
type TemplateMetadataSpec struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// PodDisruptionBudgetSpec 은 역할 Deployment 하나를 보호한다.
// 이 블록이 있으면 MinAvailable 과 MaxUnavailable 중 정확히 하나가 있어야 한다.
type PodDisruptionBudgetSpec struct {
	MinAvailable               *intstr.IntOrString                      `json:"minAvailable,omitempty"`
	MaxUnavailable             *intstr.IntOrString                      `json:"maxUnavailable,omitempty"`
	UnhealthyPodEvictionPolicy *policyv1.UnhealthyPodEvictionPolicyType `json:"unhealthyPodEvictionPolicy,omitempty"`
}

// ServicesSpec 은 고정 Service 두 개를 설정한다. topology 변경으로는 절대
// 바뀌지 않는다. docs/decisions/0001-fixed-two-dataplanes.md
type ServicesSpec struct {
	Writer ServiceSpec `json:"writer,omitempty"`
	Reader ServiceSpec `json:"reader,omitempty"`
}

// ServiceSpec 은 고정 Service 하나에서 호출자가 소유하는 표면이다.
// 역할 selector, cluster IP 할당, target port 는 operator 소유로 남는다.
type ServiceSpec struct {
	Labels                        map[string]string                    `json:"labels,omitempty"`
	Annotations                   map[string]string                    `json:"annotations,omitempty"`
	Type                          corev1.ServiceType                   `json:"type,omitempty"`
	Port                          *int32                               `json:"port,omitempty"`
	Protocol                      corev1.Protocol                      `json:"protocol,omitempty"`
	AppProtocol                   *string                              `json:"appProtocol,omitempty"`
	NodePort                      *int32                               `json:"nodePort,omitempty"`
	SessionAffinity               corev1.ServiceAffinity               `json:"sessionAffinity,omitempty"`
	SessionAffinityConfig         *corev1.SessionAffinityConfig        `json:"sessionAffinityConfig,omitempty"`
	InternalTrafficPolicy         *corev1.ServiceInternalTrafficPolicy `json:"internalTrafficPolicy,omitempty"`
	ExternalTrafficPolicy         corev1.ServiceExternalTrafficPolicy  `json:"externalTrafficPolicy,omitempty"`
	LoadBalancerClass             *string                              `json:"loadBalancerClass,omitempty"`
	LoadBalancerSourceRanges      []string                             `json:"loadBalancerSourceRanges,omitempty"`
	AllocateLoadBalancerNodePorts *bool                                `json:"allocateLoadBalancerNodePorts,omitempty"`
	HealthCheckNodePort           *int32                               `json:"healthCheckNodePort,omitempty"`
	ExternalIPs                   []string                             `json:"externalIPs,omitempty"`
	IPFamilyPolicy                *corev1.IPFamilyPolicy               `json:"ipFamilyPolicy,omitempty"`
	IPFamilies                    []corev1.IPFamily                    `json:"ipFamilies,omitempty"`
	ExternalDNS                   *ExternalDNSSpec                     `json:"externalDNS,omitempty"`
}

// ExternalDNSSpec 은 provider 중립 external-dns annotation 을 렌더한다.
// provider 고유 annotation 은 ServiceSpec.Annotations 로 계속 넣을 수 있다.
type ExternalDNSSpec struct {
	Hostnames []string `json:"hostnames,omitempty"`
	Target    string   `json:"target,omitempty"`
	TTL       *int64   `json:"ttl,omitempty"`
}

// TopologyPolicySpec 은 사용자가 조절하는 health 게이트와 topology 옵션이다.
// docs/evidence.md
type TopologyPolicySpec struct {
	// 게이트 셋은 모두 <조건>Threshold(연속 횟수)와 <조건>After(지속 시간)
	// 한 쌍이다. 둘을 AND 로 묶는 이유는 횟수만 보면 100ms 창에서 지나치게
	// 민감하고, 시간만 보면 단발 실패 후 시간만 흘러도 걸리기 때문이다.
	// docs/gates.md

	// UnhealthyThreshold 는 연속 실패 횟수다.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=3
	UnhealthyThreshold int32 `json:"unhealthyThreshold,omitempty"`
	// UnhealthyAfter 는 실패 지속 시간 하한이다.
	// +kubebuilder:default="5s"
	UnhealthyAfter metav1.Duration `json:"unhealthyAfter,omitempty"`

	// HealthyThreshold 는 연속 성공 횟수다.
	// 복구 판정에만 쓴다 — 이미 healthy 인 대상에는 적용하지 않는다.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=2
	HealthyThreshold int32 `json:"healthyThreshold,omitempty"`
	// HealthyAfter 는 성공 지속 시간 하한이다.
	// +kubebuilder:default="5s"
	// 삭제 중인 Aurora 인스턴스가 잠깐 프로브에 응답할 수 있어, 그 깜빡임이
	// 다시 들어오는 것을 막는다.
	HealthyAfter metav1.Duration `json:"healthyAfter,omitempty"`

	// MissingThreshold 는 discovery 목록에서 연속으로 안 보인 횟수다.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=3
	MissingThreshold int32 `json:"missingThreshold,omitempty"`
	// MissingAfter 는 부재 지속 시간 하한이다.
	// +kubebuilder:default="30s"
	//
	// health 게이트와 층이 다르다. health 는 backend 목록에 넣고 빼는 것을,
	// 이것은 프로브 타겟으로 계속 둘지를 정한다. 구 writer 가 강등 재시작
	// 동안 8.8~13.7 초 사라지므로 30s 면 그 안에 돌아온다.
	MissingAfter metav1.Duration `json:"missingAfter,omitempty"`

	// WriterIsAlsoReader 는 writer 를 실제 reader 들과 **함께** reader 풀에
	// 넣는다.
	//
	// 읽기가 갈 곳을 가질지를 정하지는 않는다. reader 인스턴스가 하나도 없으면
	// 이 값과 무관하게 writer 를 가리킨다 — 호스트 없는 풀은 모든 읽기를
	// 실패시킨다. docs/decisions/0009-reader-pool-is-never-empty.md
	WriterIsAlsoReader bool `json:"writerIsAlsoReader,omitempty"`

	// BlueGreen 은 Blue/Green 감지와 그 전환의 시간 예산이다. discovery 가
	// 아니라 여기 있는 이유는 그것이 "클러스터를 어떻게 찾는가"가 아니라
	// "토폴로지 변화에 어떻게 반응하는가"이기 때문이다 — 아래 연결 처리
	// 정책과 같은 축이다.
	BlueGreen BlueGreenSpec `json:"bluegreen,omitempty"`

	// DropOldWriterConnections 는 failover 로 writer 를 바꿀 때 기존 client
	// 연결을 끊을지 정한다. 기본은 **끊지 않음**이다.
	//
	// Aurora 가 failover 시점에 이미 옛 writer 연결을 끊으므로, 여기서 또
	// 끊으면 그 사이 새 writer 로 재연결한 client 까지 끊게 된다.
	// docs/decisions/0013-host-change-is-two-axes.md
	DropOldWriterConnections bool `json:"dropOldWriterConnections,omitempty"`
}

// PgBouncerAuroraStatus 는 네 갈래로 나뉜다. 가르는 기준은 "판단에 쓰이는가"
// 이고, 그것이 이름에서 읽혀야 한다. docs/crd.md
//
// transition·upgrade(진행 중인 커서)와 collect(기억해 둔 관측), report(보고
// 전용)는 각각 그 필드를 채우는 배치에서 더해진다. 소비자 없는 필드를 미리
// 만들지 않는다.
type PgBouncerAuroraStatus struct {
	// ObservedGeneration 은 마지막으로 반영한 spec 세대다.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions 는 표준 조건 배열이다.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
