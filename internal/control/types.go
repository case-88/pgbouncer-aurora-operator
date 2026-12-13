// §5.11 · internal/control · Snapshot·Decision·cursor 타입
//
// control 은 순수하다. Kubernetes·AWS·PostgreSQL·시계·난수·JSON 을 모른다(§5.2 금지 목록). 입력은 Snapshot 하나, 출력은 Decision 하나다.
// runtime 이 cache·CR·informer 에서 Snapshot 을 조립하고(D-12), apply 가 Decision 을 실행한다(D-09).
// CR 타입을 import 하지 않으므로 status 의 cursor·collect 는 여기 같은 모양의 타입으로 둔다. runtime 이 양방향으로 옮긴다.
package control

import (
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Role 은 writer 또는 reader 다.
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// Roles 는 결정적 순서다.
var Roles = []Role{RoleWriter, RoleReader}

// Mode 는 Agent 적용 방법이다. 값은 contract.ApplyMode 와 같은 문자열이다. control 은 contract 를 import 하지 않으므로 여기 다시 둔다.
type Mode string

const (
	ModeReload                Mode = "reload"
	ModeReloadKill            Mode = "reloadKill"
	ModePauseReloadResume     Mode = "pauseReloadResume"
	ModePauseReloadKillResume Mode = "pauseReloadKillResume"
	ModeResume                Mode = "resume"
)

// Pauses 는 pause 계열인지다.
func (m Mode) Pauses() bool { return m == ModePauseReloadResume || m == ModePauseReloadKillResume }

// ─── 입력 ────────────────────────────────────────────────────────────────────

// Snapshot 은 한 tick 이 읽는 전부다. 조립이 끝난 뒤 바뀌지 않는다.
type Snapshot struct {
	Now time.Time
	CR  CRFacts
	// Options 는 병합·검증을 끝낸 spec 에서 판단에 필요한 값만 옮긴 것이다.
	Options Options
	// ContractVersion 은 이 Manager 의 현행 Contract 다.
	ContractVersion int32
	Timing          Timing
	// Transition 은 status.transition 이다. 없으면 nil.
	Transition *Cursor
	Collect    Collect
	// Observation 은 cache 사본이다. RDS 는 등록 번호가 이번 tick 과 같을 때만 있다.
	Discovery map[observation.Lane]observation.Discovery
	Probes    map[observation.ProbeKey]observation.Probe
	Metadata  *observation.Metadata
	RDS       *observation.RDS
	// Kubernetes 는 informer 에서 읽은 실제 자원이다. 읽기가 불완전하면 nil 이고 gate 는 Closed 다.
	Kubernetes *KubernetesFacts
	// Approval 은 runtime 이 latch 한 Agent 교체 허가 edge 다. 없으면 nil.
	Approval *ApprovalEvent
	// Manager 는 기본 Agent image 의 근거다.
	Manager ManagerFacts
}

// CRFacts 는 CR 의 신원과 수명이다.
type CRFacts struct {
	Namespace  string
	Name       string
	UID        string
	Generation int64
	Deleting   bool
	// SpecRejected 는 병합 검증 실패 이유다. 비어 있으면 통과.
	SpecRejected []string
}

// Options 는 spec 에서 판단에 필요한 값이다.
type Options struct {
	ClusterName    string
	EndpointDomain string
	Port           int
	Database       string
	SSLMode        string

	UnhealthyThreshold int
	UnhealthyAfter     time.Duration
	HealthyThreshold   int
	HealthyAfter       time.Duration
	MissingThreshold   int
	MissingAfter       time.Duration

	WriterIsAlsoReader       bool
	DropOldWriterConnections bool

	BlueGreenEnabled            bool
	SwitchTimeout               time.Duration
	SwitchResumeTimeout         time.Duration
	DropBlueConnections         bool
	SuspendBlueWriteConnections bool

	AgentImage        string // spec.agent.image 원문. 비면 Manager image
	UpgradePolicy     string // none | rollout | smart
	PodReclaimTimeout time.Duration
	// UserServerTLSMode 는 사용자 설정의 server_tls_sslmode 다. 비면 없음.
	UserServerTLSMode string
}

// Timing 은 Manager option 중 판단에 필요한 주기·제한이다.
type Timing struct {
	ReconcileInterval       time.Duration
	ReconcileFastInterval   time.Duration
	DiscoveryInterval       time.Duration
	PostgresTimeout         time.Duration
	PostgresConnectInterval time.Duration
	MonitorInterval         time.Duration
	MonitorPreparedInterval time.Duration
	MonitorFastInterval     time.Duration
	MetadataFunction        string
	MetadataInterval        time.Duration
	MetadataPrepared        time.Duration
	MetadataFast            time.Duration
}

// ManagerFacts 는 기본 Agent image 근거다.
type ManagerFacts struct {
	Image string
	// ReadyLatestLeader 는 이 Manager Pod 가 최신 revision 소속·Ready·리더인지다. 아니면 Manager image 를 목표로 쓰지 않는다.
	ReadyLatestLeader bool
}

// ApprovalEvent 는 Agent 교체 허가 edge 다.
type ApprovalEvent struct {
	ID         string
	Source     string
	OccurredAt time.Time
}

// KubernetesFacts 는 역할별 실제 자원이다.
type KubernetesFacts struct {
	Roles map[Role]RoleFacts
}

// RoleFacts 는 역할 하나의 ConfigMap·Deployment·serving Pod 다.
type RoleFacts struct {
	ConfigMap  *ConfigMapFacts // 없으면 nil
	Deployment *DeploymentFacts
	// Pods 는 삭제 중이 아닌 역할 Pod 전부다.
	Pods []PodFacts
}

// ConfigMapFacts 는 Contract key 별로 실제 게시된 값이다.
type ConfigMapFacts struct {
	Keys map[int32]PublishedFacts // contract version → 게시물
}

// PublishedFacts 는 key 하나의 사실이다. Desired 를 해석하지 못했으면 Broken.
type PublishedFacts struct {
	Broken        bool
	Generation    int64
	Hosts         []string
	Port          int32
	Mode          Mode
	ServerTLSMode string
	PublishedAt   time.Time // key 게시 시각. 모르면 zero
}

// DeploymentFacts 는 역할 Deployment 의 rollout 상태다.
type DeploymentFacts struct {
	AgentImage       string
	Replicas         int32
	UpdatedReplicas  int32
	ReadyReplicas    int32
	AvailableReplica int32
	// LatestRevision 은 현재 template 의 pod-template-hash 다. OldRevisionDesired 는 옛 ReplicaSet 들의 desired replica 합이다.
	LatestRevision     string
	OldRevisionDesired int32
	ImagePullFailing   bool
}

// AckState 는 Pod Ack 의 해석이다.
type AckState string

const (
	AckAbsent  AckState = "absent"
	AckBroken  AckState = "broken"
	AckVersion AckState = "version" // 다른 Contract
	AckOK      AckState = "ok"
)

// PodFacts 는 serving Pod 하나다.
type PodFacts struct {
	Name       string
	UID        string
	CreatedAt  time.Time
	Ready      bool
	Revision   string
	AgentImage string
	AckState   AckState
	// 아래 둘은 AckState==ok 일 때만 뜻이 있다.
	AckGeneration int64
	SelfResumed   bool
}

// ─── cursor 와 collect (status 와 같은 모양) ──────────────────────────────────

// TransitionKind 는 전환 종류다.
type TransitionKind string

const (
	TransitionWriterChange TransitionKind = "WriterChange"
	TransitionBlueGreen    TransitionKind = "BlueGreen"
)

// Phase·Step 값. 시나리오 문서의 표기다.
type Phase string
type Step string

const (
	PhaseConfirm Phase = "Confirm"
	PhaseSuspect Phase = "Suspect"
	PhaseSwitch  Phase = "Switch"
	PhaseResume  Phase = "Resume"
	PhaseSettle  Phase = "Settle"

	StepStarted Step = "Started"
	StepDone    Step = "Done"
)

// Exit 는 전환이 끝난 경로다.
type Exit string

const (
	ExitNormal  Exit = ""
	ExitTimeout Exit = "Timeout"
	ExitFailed  Exit = "Failed"
)

// Receipt 는 Started 커밋의 재생 기록이다.
type Receipt struct {
	ContractVersion     int32
	Generation          int64
	Hosts               []string
	Port                int32
	Mode                Mode
	ServerTLSMode       string
	SkipReloadAfter     int64
	ConvergedGeneration int64
}

// Cursor 는 status.transition 이다.
type Cursor struct {
	Transition TransitionKind
	Phase      Phase
	Step       Step
	Since      time.Time
	OpenedAt   time.Time
	EndedAt    time.Time // zero 면 진행 중
	Exit       Exit
	Writer     *WriterChangePayload
	BlueGreen  *BlueGreenPayload
}

// Active 는 끝나지 않은 전환인지다.
func (c *Cursor) Active() bool { return c != nil && c.EndedAt.IsZero() }

// WriterChangePayload 는 writer failover 창의 재생 정보다.
type WriterChangePayload struct {
	NewWriter string
	OldWriter string
	Published map[Role]Receipt
}

// BlueGreenPayload 는 Blue/Green 전환의 재생 정보다.
type BlueGreenPayload struct {
	DeploymentIdentifier  string
	SourceStartGeneration int64
	SourceStartMemberIPs  map[string]string
	TargetWriterEndpoint  string
	TargetReaderEndpoint  string
	TargetPort            int32
	TargetReaders         []string
	OneShot               bool
	TargetIPPublished     map[Role]Receipt
	Published             map[Role]Receipt
	// SuspectBasis 는 Confirm·Suspect 를 연 근거다. 표시용.
	Basis string
	// ResumeObligation 은 PAUSE 가 실행됐을 가능성이 있어 RESUME 을 먼저 내구 게시해야 하는지다.
	ResumeObligation bool
}

// Collect 는 status.collect 다.
type Collect struct {
	BlueGreen      *BlueGreenCollect
	LastDeployment string
	AgentApproval  *AgentApproval
	AgentRollout   *AgentRollout
}

// BlueGreenCollect 는 관측 중인 배포 묶음이다.
type BlueGreenCollect struct {
	DeploymentIdentifier string
	Source               LaneCollect
	Target               TargetLaneCollect
}

type LaneCollect struct {
	WriterEndpoint  string
	ReaderEndpoint  string
	StartGeneration int64
}

type TargetLaneCollect struct {
	WriterEndpoint  string
	ReaderEndpoint  string
	Port            int32
	Members         []string
	StartGeneration int64
}

// ApprovalOutcome 은 Approved 또는 Rejected 다.
type ApprovalOutcome string

const (
	ApprovalApproved ApprovalOutcome = "Approved"
	ApprovalRejected ApprovalOutcome = "Rejected"
)

// AgentApproval 은 한 번 발생한 허가 edge 의 결과다.
type AgentApproval struct {
	ID         string
	Source     string
	OccurredAt time.Time
	Outcome    ApprovalOutcome
	Reason     string
}

// AgentRollout 은 승인된 교체의 통행 권한과 cutover 목표다.
type AgentRollout struct {
	ApprovalID          string
	Policy              string
	SpecImageAtApproval string
	Image               string
	TargetContract      int32
	// CutoverDesired 는 역할별 cutover 게시 내용이다. Contract 가 다를 때만 있다. wire 바이트는 apply 가 만든다.
	CutoverDesired map[Role]Publication
}

// ─── 출력 ────────────────────────────────────────────────────────────────────

// Publication 은 역할 하나의 게시 의도다. Desired 가 아니다(control 은 settings 를 모른다). apply 가 RenderInput 과 합쳐 Desired 를 만든다.
type Publication struct {
	ContractVersion int32
	// Generation 은 Receipt 가 고정한 desiredGeneration 이다. 0 이면 apply 가 정한다: 내용이 다르면 현재+1, 같으면 쓰지 않는다.
	Generation      int64
	Hosts           []string
	Port            int32
	Mode            Mode
	ServerTLSMode   string
	SkipReloadAfter int64
}

// GateState 는 이번 tick 의 외부 효과 범위다.
type GateState string

const (
	GateOpen             GateState = "Open"
	GateAgentCutoverOnly GateState = "AgentCutoverOnly"
	GateClosed           GateState = "Closed"
)

// Gate 는 상태와 이유다.
type Gate struct {
	State   GateState
	Reasons []string
}

// ApprovalAction 은 latch 처리다.
type ApprovalAction string

const (
	ApprovalRetain             ApprovalAction = "Retain"
	ApprovalConsumeAfterStatus ApprovalAction = "ConsumeAfterStatus"
)

// PodRef 는 이름과 UID 다. 삭제 순간 UID 가 같을 때만 지운다.
type PodRef struct {
	Name string
	UID  string
}

// CutoverAction 은 Contract clean cutover 의 key 수명 효과다.
type CutoverAction struct {
	// AddCurrentKey 는 현행 Contract key 를 desiredGeneration=1 로 추가한다(옛 key 보존). 내용은 AgentRollout.CutoverDesired[role].
	AddCurrentKey bool
	// RemoveOldKeys 는 옛 Contract key 를 지운다. 수렴 확인 뒤에만 true.
	RemoveOldKeys bool
}

// Condition 은 status.conditions 한 줄이다.
type Condition struct {
	Type    string
	Status  bool
	Reason  string
	Message string
}

// Report 는 사람이 읽는 현재 사실이다.
type Report struct {
	Writer       string
	Readers      []string
	Published    map[Role]PublishedReport
	Health       map[observation.Lane]map[string]string
	AckedPods    map[Role][]string
	Gate         GateState
	Metadata     *MetadataReport
	SelfResumed  []string
	LastObserved time.Time
}

type PublishedReport struct {
	ContractVersion   int32
	Generation        int64
	Hosts             []string
	RetainedContracts []int32
}

type MetadataReport struct {
	ClusterStatus       string
	Instances           []InstanceReport
	BlueGreenDeployment string
	BlueGreenStatus     string
}

type InstanceReport struct {
	Name     string
	Status   string
	IsWriter bool
}

// StatusOut 은 한 status 요청으로 함께 쓰는 네 갈래다.
type StatusOut struct {
	Transition *Cursor
	Collect    Collect
	Report     Report
	Conditions []Condition
}

// Decision 은 한 tick 의 최종 결과다. 실행할 명령의 순서 목록이 아니다.
type Decision struct {
	// Workload 는 Deployment·Service·PDB 일반 수렴을 허용하는지다.
	Workload bool
	// AgentImage 는 이번 tick 에 image 변경 권한을 받은 역할과 image 다.
	AgentImage map[Role]string
	// Cutover 는 역할별 Contract key 효과다.
	Cutover map[Role]CutoverAction
	// Reclaim 은 UID 가 같을 때만 지울 Pod 다.
	Reclaim []PodRef
	// Publish 는 역할별 게시 의도다. 역할이 없으면 그 ConfigMap 을 건드리지 않는다. Hosts 가 빈 게시는 없다.
	Publish map[Role]Publication
	Status  StatusOut
	// Observation 은 status 커밋 뒤 Coordinator 에 넘길 plan 이다. Credentials 는 비어 있다.
	Observation observation.ObservationPlan
	// RefreshRDS 는 이 시각 뒤에 시작한 RDS 회차가 필요하다는 요청이다. zero 면 없음.
	RefreshRDS time.Time
	Gate       Gate
	NextTick   time.Duration
	Approval   ApprovalAction
}
