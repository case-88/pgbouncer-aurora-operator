// §5.3 · api/v1alpha1 · status
//
// status 는 네 갈래다. transition 과 collect 만 다음 tick 의 판단 입력으로 돌아오고,
// report 와 conditions 는 사람이 읽는 표시다. 표시가 비거나 낡았다는 이유로 topology 판단이 바뀌지 않는다.
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Role 은 writer 또는 reader 다. status 의 역할별 map 에 key 로 쓴다.
// +kubebuilder:validation:Enum=writer;reader
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// PgBouncerAuroraStatus 는 판단 입력(transition·collect)과 표시(report·conditions)를 나눈다.
type PgBouncerAuroraStatus struct {
	// ObservedGeneration 은 마지막으로 처리한 spec 의 metadata.generation 이다.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Transition 은 진행 중이거나 마지막으로 끝난 topology 전환 하나의 cursor 다. 끝나도 종착 기록으로 남는다.
	// +optional
	Transition *TransitionStatus `json:"transition,omitempty"`
	// Collect 는 다시 얻기 느린 사실과 재시작을 넘어야 하는 승인 기록이다.
	// +optional
	Collect *CollectStatus `json:"collect,omitempty"`
	// Report 는 사람이 읽는 현재 사실이다. 판단 입력이 아니다.
	// +optional
	Report *ReportStatus `json:"report,omitempty"`
	// Conditions 는 Ready·SpecAccepted·AgentCompatible·ReaderFallback·Transitioning 이다.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// TransitionKind 는 전환 종류다.
// +kubebuilder:validation:Enum=WriterChange;BlueGreen
type TransitionKind string

const (
	TransitionWriterChange TransitionKind = "WriterChange"
	TransitionBlueGreen    TransitionKind = "BlueGreen"
)

// TransitionExit 는 전환이 끝난 경로다. 정상 진행 중이면 비어 있다.
// +kubebuilder:validation:Enum=Timeout;Failed
type TransitionExit string

const (
	TransitionExitTimeout TransitionExit = "Timeout"
	TransitionExitFailed  TransitionExit = "Failed"
)

// TransitionStatus 는 topology 전환 하나를 재시작 뒤에도 같은 명령으로 이어 가기 위한 cursor 다.
type TransitionStatus struct {
	Transition TransitionKind `json:"transition"`
	// Phase 는 Switch·Resume·Settle 같은 단계, Step 은 Started·Done 이다. 값의 목록과 순서는 시나리오 문서가 정한다.
	Phase string `json:"phase"`
	Step  string `json:"step"`
	// Since 는 현재 단계가 마지막으로 바뀐 시각이다.
	Since metav1.Time `json:"since"`
	// OpenedAt 은 전환이 열린 시각이다.
	OpenedAt metav1.Time `json:"openedAt"`
	// EndedAt 은 끝났으면 종착 시각이다.
	// +optional
	EndedAt *metav1.Time `json:"endedAt,omitempty"`
	// +optional
	Exit TransitionExit `json:"exit,omitempty"`
	// +optional
	Payload TransitionPayload `json:"payload,omitempty"`
}

// TransitionPayload 는 전환 종류별 재생 정보다. Transition 값에 맞는 갈래 하나만 채운다.
type TransitionPayload struct {
	// +optional
	Writer *WriterChangePayload `json:"writer,omitempty"`
	// +optional
	BlueGreen *BlueGreenPayload `json:"blueGreen,omitempty"`
}

// WriterChangePayload 는 일반 writer failover 창의 재생 정보다.
type WriterChangePayload struct {
	NewWriter string `json:"newWriter"`
	// +optional
	OldWriter string `json:"oldWriter,omitempty"`
	// Published 는 역할별 Receipt 다. writer 와 reader 가 다른 tick 에 게시될 수 있어 역할마다 한 기록을 둔다.
	// +optional
	Published map[Role]Receipt `json:"published,omitempty"`
}

// BlueGreenPayload 는 Blue/Green 전환의 신원과 게시 의무다. 필드는 bluegreen-scenario.md 의 Cursor 절을 따른다.
type BlueGreenPayload struct {
	DeploymentIdentifier string `json:"deploymentIdentifier"`
	// SourceStartGeneration 은 전환이 열릴 때의 source discovery generation 이다.
	// +optional
	SourceStartGeneration int64 `json:"sourceStartGeneration,omitempty"`
	// SourceStartMemberIPs 는 전환이 열릴 때 source member 의 IP 다. 재시작 뒤 같은 좌표를 다시 만들기 위해 남긴다.
	// +optional
	SourceStartMemberIPs map[string]string `json:"sourceStartMemberIPs,omitempty"`
	// +optional
	TargetWriterEndpoint string `json:"targetWriterEndpoint,omitempty"`
	// +optional
	TargetReaderEndpoint string `json:"targetReaderEndpoint,omitempty"`
	// +optional
	TargetPort int32 `json:"targetPort,omitempty"`
	// +optional
	TargetReaders []string `json:"targetReaders,omitempty"`
	// OneShot 은 true 면 Switch 에 PAUSE 가 없어 Resume 을 생략하는 한방, false 면 두방이다.
	OneShot bool `json:"oneShot"`
	// TargetIPPublished 는 역할별 최신 target IP 게시 Receipt 다.
	// +optional
	TargetIPPublished map[Role]Receipt `json:"targetIPPublished,omitempty"`
	// Published 는 역할별 Published Receipt 다.
	// +optional
	Published map[Role]Receipt `json:"published,omitempty"`
}

// Receipt 는 외부 효과 전에 status 에 남겨 재시작 뒤 같은 게시를 재생하는 기록이다.
// Receipt 만 보고 ConfigMap 게시가 성공했다고 판단하지 않는다.
type Receipt struct {
	// ContractVersion 은 게시할 Desired 의 Contract 다.
	ContractVersion int32 `json:"contractVersion"`
	// Generation 은 게시할 desiredGeneration 이다.
	Generation int64 `json:"generation"`
	// Hosts 는 그대로 재생할 backend 순서다.
	Hosts []string `json:"hosts"`
	Port  int32    `json:"port"`
	// Mode 는 Agent 적용 방법(ApplyMode)이다. 값의 목록은 agent-contract.md 가 정한다.
	Mode string `json:"mode"`
	// ServerTLSMode 는 임시 TLS mode 다. 없으면 빈 값이다.
	// +optional
	ServerTLSMode string `json:"serverTLSMode,omitempty"`
	// SkipReloadAfter 는 같은 Contract 에서 이 generation 까지 init 렌더가 끝났으면 새 Pod 의 첫 RELOAD 를 생략할 수 있다는 기준이다. 없으면 0.
	// +optional
	SkipReloadAfter int64 `json:"skipReloadAfter,omitempty"`
	// ConvergedGeneration 은 역할 Pod 의 Ack 가 모두 수렴했다고 확인한 desiredGeneration 이다. 확인 전이면 0.
	// +optional
	ConvergedGeneration int64 `json:"convergedGeneration,omitempty"`
}

// CollectStatus 는 재시작 뒤 다시 얻는 동안 전환을 놓칠 수 있는 사실과 승인 당시 값이다.
type CollectStatus struct {
	// +optional
	BlueGreen *BlueGreenCollect `json:"blueGreen,omitempty"`
	// LastDeployment 는 이미 끝낸 Blue/Green deployment 식별자다. 현재 blueGreen 묶음의 신원을 대신하지 않는다.
	// +optional
	LastDeployment string `json:"lastDeployment,omitempty"`
	// +optional
	AgentApproval *AgentApproval `json:"agentApproval,omitempty"`
	// +optional
	AgentRollout *AgentRollout `json:"agentRollout,omitempty"`
}

// BlueGreenCollect 는 deployment 식별자, source·target 연결 정보, 두 lane 의 start generation 을 한 덩어리로 둔다.
type BlueGreenCollect struct {
	DeploymentIdentifier string `json:"deploymentIdentifier"`
	// +optional
	Source LaneCollect `json:"source,omitempty"`
	// +optional
	Target TargetLaneCollect `json:"target,omitempty"`
}

// LaneCollect 는 source lane 의 endpoint 와 start generation 이다.
type LaneCollect struct {
	// +optional
	WriterEndpoint string `json:"writerEndpoint,omitempty"`
	// +optional
	ReaderEndpoint string `json:"readerEndpoint,omitempty"`
	// StartGeneration 은 그 lane 의 topology 와 member IP 좌표다.
	// +optional
	StartGeneration int64 `json:"startGeneration,omitempty"`
}

// TargetLaneCollect 는 target lane 의 endpoint·port·member 와 start generation 이다.
type TargetLaneCollect struct {
	// +optional
	WriterEndpoint string `json:"writerEndpoint,omitempty"`
	// +optional
	ReaderEndpoint string `json:"readerEndpoint,omitempty"`
	// +optional
	Port int32 `json:"port,omitempty"`
	// +optional
	Members []string `json:"members,omitempty"`
	// +optional
	StartGeneration int64 `json:"startGeneration,omitempty"`
}

// ApprovalOutcome 은 Agent 교체 허가 사건의 결과다.
// +kubebuilder:validation:Enum=Approved;Rejected
type ApprovalOutcome string

const (
	ApprovalApproved ApprovalOutcome = "Approved"
	ApprovalRejected ApprovalOutcome = "Rejected"
)

// AgentApproval 은 한 번 발생한 Agent 교체 허가 사건(edge)의 ID·출처·시각과 결과다. 완료 뒤에도 마지막 ID 를 남겨 같은 사건을 다시 허가하지 않는다.
type AgentApproval struct {
	ID         string          `json:"id"`
	Source     string          `json:"source"`
	OccurredAt metav1.Time     `json:"occurredAt"`
	Outcome    ApprovalOutcome `json:"outcome"`
	// +optional
	Reason string `json:"reason,omitempty"`
}

// AgentRollout 은 승인된 Agent 교체의 통행 권한과 cutover 목표다. 첫 승인 커밋에서는 approvalID·policy·specImageAtApproval 만 있고,
// image·targetContract·cutoverDesired 는 근거가 준비된 뒤 채운다.
type AgentRollout struct {
	ApprovalID string             `json:"approvalID"`
	Policy     AgentUpgradePolicy `json:"policy"`
	// SpecImageAtApproval 은 승인 당시 spec.agent.image 원문이다.
	// +optional
	SpecImageAtApproval string `json:"specImageAtApproval,omitempty"`
	// +optional
	Image string `json:"image,omitempty"`
	// +optional
	TargetContract int32 `json:"targetContract,omitempty"`
	// CutoverDesired 는 Contract 변경 때 고정한 역할별 Desired 전체다. 값은 wire 형식 그대로의 JSON 문자열이다.
	// +optional
	CutoverDesired map[Role]string `json:"cutoverDesired,omitempty"`
}

// ReportStatus 는 운영자에게 보여 주는 현재 사실이다. 판단 입력에서 제외한다.
type ReportStatus struct {
	// +optional
	Writer string `json:"writer,omitempty"`
	// Readers 는 게시 순서의 reader 목록이다.
	// +optional
	Readers []string `json:"readers,omitempty"`
	// Published 는 역할별로 ConfigMap 에 실제로 게시된 host 목록이다. 현행 key 와 cutover 보존 key 를 구분한다.
	// +optional
	Published map[Role]PublishedReport `json:"published,omitempty"`
	// Health 는 lane 별 instance health 다. lane key 는 source 또는 target 이고, target key 가 없으면 Blue/Green 전환이 없다는 뜻이다.
	// +optional
	Health map[string]map[string]string `json:"health,omitempty"`
	// AckedPods 는 현행 (Contract, appliedGeneration) 에 수렴한 역할별 Pod 이름이다.
	// +optional
	AckedPods map[Role][]string `json:"ackedPods,omitempty"`
	// Gate 는 이번 tick 의 외부 효과 범위다. Open, AgentCutoverOnly, Closed.
	// +optional
	Gate string `json:"gate,omitempty"`
	// Metadata 는 운영자에게 보이는 RDS cluster·instance·Blue/Green 사실이다.
	// +optional
	Metadata *MetadataReport `json:"metadata,omitempty"`
	// SelfResumed 는 Agent 가 스스로 RESUME 한 Pod 이름이다.
	// +optional
	SelfResumed []string `json:"selfResumed,omitempty"`
	// LastObserved 는 표시 사실의 마지막 관측 시각이다.
	// +optional
	LastObserved *metav1.Time `json:"lastObserved,omitempty"`
}

// PublishedReport 는 역할 하나의 실제 게시 내용이다.
type PublishedReport struct {
	// ContractVersion 은 현행 key 의 Contract 다.
	ContractVersion int32 `json:"contractVersion"`
	// Generation 은 현행 key 의 desiredGeneration 이다.
	Generation int64 `json:"generation"`
	// +optional
	Hosts []string `json:"hosts,omitempty"`
	// RetainedContracts 는 cutover 중 보존하는 옛 Contract key 의 버전이다.
	// +optional
	RetainedContracts []int32 `json:"retainedContracts,omitempty"`
}

// MetadataReport 는 RDS 에서 본 사실의 표시용 요약이다.
type MetadataReport struct {
	// +optional
	ClusterStatus string `json:"clusterStatus,omitempty"`
	// +optional
	Instances []InstanceReport `json:"instances,omitempty"`
	// +optional
	BlueGreenDeployment string `json:"blueGreenDeployment,omitempty"`
	// +optional
	BlueGreenStatus string `json:"blueGreenStatus,omitempty"`
}

// InstanceReport 는 RDS instance 하나의 표시용 사실이다.
type InstanceReport struct {
	Name string `json:"name"`
	// +optional
	Status string `json:"status,omitempty"`
	// +optional
	IsWriter bool `json:"isWriter,omitempty"`
}
