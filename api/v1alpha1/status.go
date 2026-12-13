// §5.3 · CR 의 status. transition·collect 만 판단 입력이고 report·conditions 는 표시다

package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// PgBouncerAuroraStatus 는 CR 의 status 다. 모든 필드는 omitempty 다.
type PgBouncerAuroraStatus struct {
	// ObservedGeneration 은 마지막으로 처리한 spec 의 metadata.generation 이다.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Transition 은 여러 tick 에 걸친 전환의 내구 커서다. 끝나도 종착 기록으로 남긴다.
	Transition *TransitionStatus `json:"transition,omitempty"`
	// Collect 는 다시 얻기 느린 사실과 승인 기록이다.
	Collect *CollectStatus `json:"collect,omitempty"`
	// Report 는 사람이 보는 표시다.
	Report *ReportStatus `json:"report,omitempty"`
	// Conditions 의 type 이 key 다.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// TransitionStatus 는 전환 하나의 cursor 다.
// 진행 중(endedAt 없음)이면 종류와 payload 갈래가 짝을 이뤄야 한다. Manager 는 이 모양만 만든다.
// 짝이 어긋난 활성 cursor 는 어느 시나리오도 닫지 못해 topology 추종이 멈추므로 status 편집에서도 거부한다.
// 끝난 기록은 보지 않는다.
// +kubebuilder:validation:XValidation:rule="has(self.endedAt) || (has(self.transition) && has(self.payload) && (self.transition == 'WriterChange' ? (has(self.payload.writer) && !has(self.payload.blueGreen)) : (has(self.payload.blueGreen) && !has(self.payload.writer))))",message="an active transition needs exactly the payload of its kind: WriterChange needs payload.writer, BlueGreen needs payload.blueGreen"
type TransitionStatus struct {
	Transition TransitionKind `json:"transition,omitempty"`
	// Phase 는 시나리오가 소유하는 단계 이름이다. CRD enum 으로 고정하지 않는다.
	Phase string `json:"phase,omitempty"`
	// Step 은 Started(Receipt 커밋, 외부 적용 미확인) 또는 Done(Ack 수렴 확인)이다.
	Step string `json:"step,omitempty"`
	// Since 는 현재 단계가 마지막으로 바뀐 시각이다.
	Since metav1.Time `json:"since"`
	// OpenedAt 은 전환이 열린 시각이다.
	OpenedAt metav1.Time `json:"openedAt"`
	// EndedAt 이 없으면 진행 중이다.
	EndedAt *metav1.Time   `json:"endedAt,omitempty"`
	Exit    TransitionExit `json:"exit,omitempty"`
	// Payload 는 전환 종류에 맞는 갈래 하나만 채운다.
	Payload TransitionPayload `json:"payload,omitempty"`
}

// TransitionPayload 는 전환 종류별 cursor 다.
type TransitionPayload struct {
	Writer    *WriterChangePayload `json:"writer,omitempty"`
	BlueGreen *BlueGreenPayload    `json:"blueGreen,omitempty"`
}

// WriterChangePayload 는 writer 변경 전환의 좌표다.
type WriterChangePayload struct {
	NewWriter string `json:"newWriter"`
	OldWriter string `json:"oldWriter,omitempty"`
	// Published 의 key 는 그룹 g.String() 이다.
	Published       map[string]Receipt `json:"published,omitempty"`
	RefreshAfter    metav1.Time        `json:"refreshAfter,omitempty"`
	RefreshResolved bool               `json:"refreshResolved,omitempty"`
}

// BlueGreenPayload 는 Blue/Green 전환의 cursor 다.
type BlueGreenPayload struct {
	DeploymentIdentifier string           `json:"deploymentIdentifier"`
	SourceStart          *StartGeneration `json:"sourceStart,omitempty"`
	TargetWriterEndpoint string           `json:"targetWriterEndpoint,omitempty"`
	TargetReaderEndpoint string           `json:"targetReaderEndpoint,omitempty"`
	TargetPort           int32            `json:"targetPort,omitempty"`
	TargetReaders        []string         `json:"targetReaders,omitempty"`
	OneShot              bool             `json:"oneShot"`
	// TargetIPPublished·Published 의 key 는 그룹 g.String() 이다.
	TargetIPPublished map[string]Receipt `json:"targetIPPublished,omitempty"`
	Published         map[string]Receipt `json:"published,omitempty"`
	Basis             string             `json:"basis,omitempty"`
	ResumeObligation  bool               `json:"resumeObligation,omitempty"`
	LastTargetStatus  string             `json:"lastTargetStatus,omitempty"`
}

// Receipt 는 그룹 하나의 게시 기록이다. 외부 쓰기의 증거가 아니다.
type Receipt struct {
	ContractVersion     int32    `json:"contractVersion,omitempty"`
	Generation          int64    `json:"generation,omitempty"`
	Hosts               []string `json:"hosts,omitempty"`
	Port                int32    `json:"port,omitempty"`
	Mode                string   `json:"mode,omitempty"`
	ServerTLSMode       string   `json:"serverTLSMode,omitempty"`
	SkipReloadAfter     int64    `json:"skipReloadAfter,omitempty"`
	ConvergedGeneration int64    `json:"convergedGeneration,omitempty"`
}

// CollectStatus 는 다시 얻기 느린 사실과 승인 기록이다.
type CollectStatus struct {
	BlueGreen      *BlueGreenCollect `json:"blueGreen,omitempty"`
	LastDeployment string            `json:"lastDeployment,omitempty"`
	AgentApproval  *AgentApproval    `json:"agentApproval,omitempty"`
	AgentRollout   *AgentRollout     `json:"agentRollout,omitempty"`
}

// BlueGreenCollect 는 배포 식별자와 두 lane 의 관측 기준이다.
type BlueGreenCollect struct {
	DeploymentIdentifier string            `json:"deploymentIdentifier"`
	Source               LaneCollect       `json:"source,omitempty"`
	Target               TargetLaneCollect `json:"target,omitempty"`
}

// LaneCollect 는 한 lane 의 endpoint 와 시작 generation 이다.
type LaneCollect struct {
	WriterEndpoint string           `json:"writerEndpoint,omitempty"`
	ReaderEndpoint string           `json:"readerEndpoint,omitempty"`
	Start          *StartGeneration `json:"startGeneration,omitempty"`
}

// TargetLaneCollect 는 target lane 의 endpoint·시작 generation·port·멤버다.
type TargetLaneCollect struct {
	WriterEndpoint string           `json:"writerEndpoint,omitempty"`
	ReaderEndpoint string           `json:"readerEndpoint,omitempty"`
	Start          *StartGeneration `json:"startGeneration,omitempty"`
	Port           int32            `json:"port,omitempty"`
	Members        []string         `json:"members,omitempty"`
}

// StartGeneration 은 재시작 뒤 되살리는 배포의 topology·IP·원래 관측 시각이다.
type StartGeneration struct {
	Number     int64             `json:"number,omitempty"`
	ObservedAt metav1.Time       `json:"observedAt,omitempty"`
	Writer     string            `json:"writer,omitempty"`
	Readers    []string          `json:"readers,omitempty"`
	Endpoints  map[string]string `json:"endpoints,omitempty"`
	MemberIPs  map[string]string `json:"memberIPs,omitempty"`
	Port       int32             `json:"port,omitempty"`
}

// AgentApproval 은 마지막으로 처리한 허가 사건의 결과다.
type AgentApproval struct {
	ID         string          `json:"id"`
	Source     string          `json:"source"`
	OccurredAt metav1.Time     `json:"occurredAt"`
	Outcome    ApprovalOutcome `json:"outcome,omitempty"`
	Reason     string          `json:"reason,omitempty"`
}

// AgentRollout 은 승인된 교체의 통행 권한과 cutover 목표다.
type AgentRollout struct {
	ApprovalID          string             `json:"approvalID"`
	Policy              AgentUpgradePolicy `json:"policy"`
	SpecImageAtApproval string             `json:"specImageAtApproval,omitempty"`
	Image               string             `json:"image,omitempty"`
	TargetContract      int32              `json:"targetContract,omitempty"`
	CutoverDesired      map[string]string  `json:"cutoverDesired,omitempty"`
}

// ReportStatus 는 사람이 보는 표시다. 판단 입력이 아니다.
type ReportStatus struct {
	// Writer 는 현재 writer 판정이다.
	Writer string `json:"writer,omitempty"`
	// Groups·Published·AckedPods 의 key 는 그룹 g.String() 이다.
	Groups    map[string]GroupReport     `json:"groups,omitempty"`
	Published map[string]PublishedReport `json:"published,omitempty"`
	// Health 의 밖의 key 는 lane(source·target), 안의 key 는 인스턴스 이름이다.
	Health    map[string]map[string]string `json:"health,omitempty"`
	AckedPods map[string][]string          `json:"ackedPods,omitempty"`
	Gate      string                       `json:"gate,omitempty"`
	// GateReasons 는 gate 판정의 이유다(Decision.Gate.Reasons). Open 이어도 남는다.
	GateReasons  []string        `json:"gateReasons,omitempty"`
	Metadata     *MetadataReport `json:"metadata,omitempty"`
	SelfResumed  []string        `json:"selfResumed,omitempty"`
	LastObserved *metav1.Time    `json:"lastObserved,omitempty"`
}

// GroupReport 는 그룹 하나의 표시다.
type GroupReport struct {
	Role          Role     `json:"role,omitempty"`
	Name          string   `json:"name,omitempty"`
	Zone          string   `json:"zone,omitempty"`
	Hosts         []string `json:"hosts,omitempty"`
	Traffic       bool     `json:"traffic,omitempty"`
	TrafficReason string   `json:"trafficReason,omitempty"`
	Deployment    string   `json:"deployment,omitempty"`
	Service       string   `json:"service,omitempty"`
}

// PublishedReport 는 그룹 하나의 실제 게시다.
type PublishedReport struct {
	ContractVersion   int32    `json:"contractVersion,omitempty"`
	Generation        int64    `json:"generation,omitempty"`
	Hosts             []string `json:"hosts,omitempty"`
	RetainedContracts []int32  `json:"retainedContracts,omitempty"`
}

// MetadataReport 는 RDS cluster·instance·Blue/Green 사실의 표시다.
type MetadataReport struct {
	ClusterStatus       string           `json:"clusterStatus,omitempty"`
	Instances           []InstanceReport `json:"instances,omitempty"`
	BlueGreenDeployment string           `json:"blueGreenDeployment,omitempty"`
	BlueGreenStatus     string           `json:"blueGreenStatus,omitempty"`
}

// InstanceReport 는 인스턴스 하나의 표시다.
type InstanceReport struct {
	Name     string `json:"name"`
	Status   string `json:"status,omitempty"`
	IsWriter bool   `json:"isWriter,omitempty"`
}
