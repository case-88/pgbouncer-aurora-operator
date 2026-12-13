// §5.6 · internal/observation · 관측 결과 값 타입
//
// observe 가 만들고 control 이 Snapshot 에서 읽는 값이다. 표준 라이브러리만 쓴다(D-07).
// 이 패키지는 값의 모양만 정한다. 누적(연속 부재, Level·Edge)은 observe/cache 가, 해석(Fresh·health)은 control 이 한다.
// 관측 실패는 error 가 아니라 이 값 안의 사실이다(Checked, Err, Reachable).
package observation

import "time"

// CRKey 는 cache 와 중앙 worker 가 CR 을 구분하는 key 다. UID 교체는 runtime 이 해제·재등록으로 다룬다.
type CRKey struct {
	Namespace string
	Name      string
}

func (k CRKey) String() string { return k.Namespace + "/" + k.Name }

// Lane 은 관측에 쓴 cluster endpoint 가 현재(source)인지 Blue/Green 대상(target)인지다.
type Lane string

const (
	LaneSource Lane = "source"
	LaneTarget Lane = "target"
)

// Role 은 aurora_replica_status() 가 알려 준 인스턴스 역할이다.
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// EndpointSide 는 discovery 회차의 결과를 준 cluster endpoint 가 쓰기 쪽인지 읽기 쪽인지다.
type EndpointSide string

const (
	SideWriter EndpointSide = "writer"
	SideReader EndpointSide = "reader"
)

// CoordinateKind 는 monitor 가 연결하는 좌표가 인스턴스 endpoint 이름인지 resolve 한 IP 인지다.
type CoordinateKind string

const (
	CoordinateName CoordinateKind = "name"
	CoordinateIP   CoordinateKind = "ip"
)

// Coordinate 는 monitor 가 연결하는 주소 하나다. 같은 인스턴스의 이름 좌표와 IP 좌표는 서로 다른 probe slot 이다.
type Coordinate struct {
	Kind    CoordinateKind
	Address string
}

// ProbeKey 는 probe cache slot 의 신원이다. {CR 은 cache 의 key, 여기서는 lane·member·coordinate}.
type ProbeKey struct {
	Lane       Lane
	Member     string // 인스턴스 이름(server_id)
	Coordinate Coordinate
}

// ─── SQL discovery ───────────────────────────────────────────────────────────

// ReplicaRow 는 aurora_replica_status() 의 원본 행이다. 운영 표시·분석용으로 반환 순서 그대로 보존한다.
// LastUpdate 는 응답한 인스턴스 자신의 행에서 NULL 일 수 있어 zero time 이 "시각 없음" 이다.
type ReplicaRow struct {
	ServerID   string
	Role       Role
	DurableLSN int64
	CPU        float64
	LastUpdate time.Time
}

// Topology 는 성공한 SQL 회차 하나에서 파생한 결과다.
type Topology struct {
	// Writer 는 MASTER_SESSION_ID 행이 정확히 하나일 때 그 server_id 다. 아니면 빈 값이고 WriterCount 가 0 또는 2 이상이다.
	Writer      string
	WriterCount int
	// Readers 는 writer 를 뺀 server_id 의 정렬 목록이다.
	Readers []string
	// Endpoints 는 server_id → 인스턴스 endpoint(<server_id>.<endpointDomain>) 다. endpointDomain 이 비면 비어 있다.
	Endpoints map[string]string
	// Port 는 이 회차의 인스턴스 port 다.
	Port int
	Rows []ReplicaRow
}

// MemberIP 는 Blue/Green mode 에서 같은 회차에 resolve 한 member hostname 의 결과다.
type MemberIP struct {
	Address    string // 성공하면 IP, 실패하면 빈 값
	ResolvedAt time.Time
	Err        string
}

// Generation 은 한 lane 의 성공 SQL 회차와 같은 회차의 member IP 를 묶은 게시 단위다.
type Generation struct {
	// Number 는 lane 안에서 성공 회차마다 1 씩 는다.
	Number     int64
	Topology   Topology
	From       EndpointSide
	ObservedAt time.Time
	// MemberIPs 는 hostname → IP 다. normal mode 의 source 에는 없다.
	MemberIPs map[string]MemberIP
}

// Attempt 는 마지막 회차의 시도 기록이다. 성공·실패 모두 남는다.
type Attempt struct {
	StartedAt  time.Time
	ObservedAt time.Time
	// Checked 는 이번 회차가 끝나 결과가 확정됐는지다. false 면 두 endpoint 모두에서 결과를 얻지 못했다.
	Checked bool
	Err     string
}

// Missing 은 직전 성공 회차에는 있었지만 이후 성공 회차에 보이지 않은 인스턴스의 연속 부재다.
type Missing struct {
	Count int
	Since time.Time
}

// Discovery 는 discovery cache slot 의 값이다. lane 마다 하나다.
type Discovery struct {
	Lane                 Lane
	DeploymentIdentifier string
	// Start 는 Blue/Green 준비 뒤 처음 완성한 generation 이다. 이후 고정. normal mode 에서는 nil.
	Start *Generation
	// Current 는 가장 최근 성공 회차다. 성공한 적이 없으면 nil.
	Current       *Generation
	LatestAttempt Attempt
	// Missing 은 server_id → 연속 부재다.
	Missing map[string]Missing
}

// ─── monitor / probe ─────────────────────────────────────────────────────────

// ProbeResult 는 완료된 probe 하나의 원시 결과다. timeout 도 Reachable=false 의 완료 결과다.
type ProbeResult struct {
	StartedAt  time.Time
	ObservedAt time.Time
	// Reachable 은 연결·쿼리·응답 신원이 모두 맞았는지다. Identity 가 기대와 다르면 false 이되 Identity 는 남긴다.
	Reachable  bool
	ReadOnly   bool
	InRecovery bool
	Identity   string
	Latency    time.Duration
	Err        string
}

// Level 은 같은 Reachable 상태가 이어진 횟수와 시작 시각이다.
type Level struct {
	Reachable bool
	Count     int
	Since     time.Time
}

// Probe 는 probe cache slot 의 값이다.
type Probe struct {
	Key              ProbeKey
	ExpectedIdentity string
	// StartedAt 은 마지막 회차의 시작, ObservedAt 은 마지막 완료다. 둘의 순서로 진행 중·완료·stall 을 가른다(control 이).
	StartedAt  time.Time
	ObservedAt time.Time
	// Last 는 마지막 완료 결과다. 없으면 nil.
	Last  *ProbeResult
	Level Level
	// Edges 는 최근 EdgeWindow 안의 완료 결과를 시간순으로 둔 것이다. 읽어도 줄지 않는다.
	Edges []ProbeResult
}

// EdgeWindow 는 Edges 보관 시간이다. 1차: 고정 60초. 고정 개수가 아니다.
const EdgeWindow = 60 * time.Second

// ─── Blue/Green metadata 함수 ────────────────────────────────────────────────

// SwitchStatus 는 metadata 함수가 주는 빠른 전환 단계다. RDS 의 DeploymentStatus 와 섞지 않는다.
type SwitchStatus string

const (
	SwitchAvailable        SwitchStatus = "AVAILABLE"
	SwitchInitiated        SwitchStatus = "SWITCHOVER_INITIATED"
	SwitchInProgress       SwitchStatus = "SWITCHOVER_IN_PROGRESS"
	SwitchInPostProcessing SwitchStatus = "SWITCHOVER_IN_POST_PROCESSING"
	SwitchCompleted        SwitchStatus = "SWITCHOVER_COMPLETED"
	SwitchFailed           SwitchStatus = "SWITCHOVER_FAILED"
)

// Support 는 연결이 metadata 함수를 지원하는지다. "아직 확인 안 함" 을 "없음" 으로 저장하지 않는다.
type Support string

const (
	SupportUnknown     Support = ""
	SupportYes         Support = "yes"
	SupportNo          Support = "no"
	SupportNotAttached Support = "not-attached" // 그 lane 의 연결이 아직 없다
)

// Metadata 는 metadata cache slot 의 값이다. CR 마다 하나, 회차마다 양쪽에 질의하고 하나를 고른다.
type Metadata struct {
	StartedAt  time.Time
	ObservedAt time.Time
	Checked    bool
	Err        string
	// From 은 고른 결과가 어느 연결에서 왔는지다. target 실패로 source 결과를 쓴 경우를 구분한다.
	From    Lane
	Support map[Lane]Support
	// Present 는 role='BLUE_GREEN_DEPLOYMENT_TARGET' 행이 있었는지다.
	Present        bool
	Status         SwitchStatus
	TargetEndpoint string
	TargetPort     int
}

// ─── RDS ─────────────────────────────────────────────────────────────────────

// DeploymentStatus 는 RDS Blue/Green 배포 자원의 상태다(대문자). SwitchStatus 와 섞지 않는다.
type DeploymentStatus string

const (
	DeploymentProvisioning         DeploymentStatus = "PROVISIONING"
	DeploymentAvailable            DeploymentStatus = "AVAILABLE"
	DeploymentSwitchoverInProgress DeploymentStatus = "SWITCHOVER_IN_PROGRESS"
	DeploymentSwitchoverCompleted  DeploymentStatus = "SWITCHOVER_COMPLETED"
	DeploymentInvalidConfiguration DeploymentStatus = "INVALID_CONFIGURATION"
	DeploymentSwitchoverFailed     DeploymentStatus = "SWITCHOVER_FAILED"
	DeploymentDeleting             DeploymentStatus = "DELETING"
)

// TaskStatus 는 RDS 가 수행하는 비동기 전환 작업의 상태다.
type TaskStatus string

const (
	TaskPending    TaskStatus = "PENDING"
	TaskInProgress TaskStatus = "IN_PROGRESS"
	TaskCompleted  TaskStatus = "COMPLETED"
	TaskFailed     TaskStatus = "FAILED"
)

// RelationStatus 는 배포가 기록한 source·target 인스턴스 관계의 상태다.
type RelationStatus string

const (
	RelationAvailable     RelationStatus = "AVAILABLE"
	RelationMissingSource RelationStatus = "MISSING_SOURCE"
	RelationMissingTarget RelationStatus = "MISSING_TARGET"
)

// ClusterMember 는 DescribeDBClusters 의 DBClusterMembers 한 줄이다. IsWriter 는 표시용이지 writer 판정이 아니다.
type ClusterMember struct {
	Identifier string
	IsWriter   bool
}

// Cluster 는 DescribeDBClusters 에서 쓰는 값이다.
type Cluster struct {
	ARN            string
	Identifier     string
	Status         string // 소문자(available, ...)
	Endpoint       string
	ReaderEndpoint string
	Port           int
	Members        []ClusterMember
}

// Instance 는 DescribeDBInstances 에서 쓰는 값이다. Class·AvailabilityZone·ResourceID 는 표시·감사용이다.
type Instance struct {
	ClusterIdentifier string
	Identifier        string
	Status            string // 소문자
	Class             string
	Address           string
	Port              int
	AvailabilityZone  string
	ResourceID        string
}

// BlueGreenTask 는 배포의 Tasks 한 줄이다.
type BlueGreenTask struct {
	Name   string
	Status TaskStatus
}

// Relation 은 배포 생성 시점의 SwitchoverDetails 다. 감사 사실이고 현재 역할이 아니다.
type Relation struct {
	SourceName string
	TargetName string
	Status     RelationStatus
}

// BlueGreen 은 배포 조회 사슬의 결과다. Checked → Exists → Partial 순서로 완전성을 가른다.
type BlueGreen struct {
	// Checked 가 false 면 조회 결과를 확정하지 못했다. Exists 는 Checked 가 true 일 때만 뜻이 있다.
	Checked                 bool
	Exists                  bool
	DeploymentIdentifier    string
	TargetClusterIdentifier string
	TargetWriterEndpoint    string
	TargetReaderEndpoint    string
	TargetPort              int
	Status                  DeploymentStatus
	CreateTime              time.Time
	Tasks                   []BlueGreenTask
	Relations               []Relation
	TargetInstances         []Instance
	// Partial 은 relation 이 가리키는 target member 가 실제 target 목록에 없다는 뜻이다. 조회는 끝났지만 그림이 아직 맞지 않았다.
	Partial bool
}

// RDSRound 는 중앙 RDS worker 가 CR 하나에 나눠 준 회차 결과다.
type RDSRound struct {
	// Registration 은 이 회차를 시작할 때의 CR 등록 번호다. 이번 tick 의 등록 번호와 다르면 Snapshot 에 넣지 않는다.
	Registration uint64
	StartedAt    time.Time
	ObservedAt   time.Time
	Err          string
	Cluster      *Cluster // 관리 대상 cluster 가 응답에 없으면 nil
	Instances    []Instance
	BlueGreen    BlueGreen
}

// RDS 는 RDS cache slot 의 값이다. 마지막 시도와 마지막 성공을 따로 둔다.
type RDS struct {
	LatestAttempt RDSRound
	LastSuccess   *RDSRound
}
