// §5.6 · 축 타입 → SQL discovery → monitor·probe → Blue/Green metadata → RDS

package observation

import (
	"maps"
	"slices"
	"time"
)

// CRKey 는 cache 와 중앙 worker 가 CR 을 구분하는 key 다. UID 교체는 runtime 이 해제·재등록으로 다룬다.
type CRKey struct {
	Namespace string
	Name      string
}

func (k CRKey) String() string { return k.Namespace + "/" + k.Name }

// Lane 은 관측에 쓴 cluster endpoint 가 현재 구성(source)인지 Blue/Green 대상(target)인지다.
type Lane string

const (
	LaneSource Lane = "source"
	LaneTarget Lane = "target"
)

// Role 은 aurora_replica_status() 가 알려 준 인스턴스 역할이다. contract.Role 과 뜻이 다르다.
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// EndpointSide 는 discovery 회차의 답을 준 cluster endpoint 가 쓰기 쪽인지 읽기 쪽인지다.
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

// Coordinate 는 monitor 가 연결하는 주소 하나다.
type Coordinate struct {
	Kind    CoordinateKind
	Address string
}

// ProbeKey 는 probe cache slot 의 신원이다.
// IP 가 바뀌면 Address 가 달라져 새 slot 이 생긴다. 이전 IP 의 연속 health 를 새 IP 에 이어 붙이지 않는다.
type ProbeKey struct {
	Lane       Lane
	Member     string // 인스턴스 이름(server_id)
	Coordinate Coordinate
}

// ReplicaRow 는 aurora_replica_status() 의 원본 행이다. 반환 순서 그대로 보존한다.
type ReplicaRow struct {
	ServerID   string
	Role       Role
	DurableLSN int64
	CPU        float64
	// LastUpdate 는 응답한 인스턴스 자신의 행에서 NULL 일 수 있다. zero time 이 "시각 없음" 이다.
	LastUpdate time.Time
}

// Topology 는 성공한 SQL 회차 하나에서 파생한 결과다.
type Topology struct {
	// Writer 는 MASTER_SESSION_ID 행이 정확히 하나일 때 그 server_id 다. 아니면 빈 값이다.
	Writer string
	// WriterCount 는 MASTER 행의 개수다. 0 과 2 이상을 구분해야 "확정 못 함" 과 "충돌" 이 갈린다.
	WriterCount int
	// Readers 는 writer 를 뺀 server_id 의 정렬 목록이다.
	Readers []string
	// Endpoints 는 server_id → 인스턴스 endpoint 이름이다.
	Endpoints map[string]string
	// Port 는 이 회차의 인스턴스 port 다.
	Port int
	Rows []ReplicaRow
}

// MemberIP 는 Blue/Green mode 에서 같은 회차에 resolve 한 member hostname 의 결과다.
type MemberIP struct {
	// Address 는 성공하면 IP, 실패하면 빈 값이다. 실패를 직전 성공 주소로 메우지 않는다.
	Address    string
	ResolvedAt time.Time
	Err        string
}

// Generation 은 한 lane 의 성공 SQL 회차와 "같은 회차" 의 member IP 를 묶은 게시 단위다.
type Generation struct {
	// Number 는 lane 안에서 성공 회차마다 1 씩 는다.
	Number   int64
	Topology Topology
	From     EndpointSide
	// ObservedAt 은 이 generation 을 실제로 관측한 시각이다. cached 로 되살릴 때도 다시 찍지 않는다.
	ObservedAt time.Time
	// MemberIPs 는 hostname → IP 다. 평상시 source(normal mode)에는 없다.
	MemberIPs map[string]MemberIP
	// Source 는 방금 관측한 값(live)인지 CR status.collect 에서 되살린 값(cached)인지다.
	Source GenerationSource
}

// GenerationSource 는 generation 의 출처다.
type GenerationSource string

const (
	// GenerationLive: worker 가 방금 얻은 topology 와 member IP 좌표다.
	GenerationLive GenerationSource = "live"
	// GenerationCached: CR status.collect 에서 되살린 start baseline 이다.
	GenerationCached GenerationSource = "cached"
)

// Attempt 는 마지막 회차의 시도 기록이다. 성공·실패 모두 남는다.
type Attempt struct {
	StartedAt  time.Time
	ObservedAt time.Time
	// Checked 는 이번 회차가 끝나 결과가 확정됐는지다. false 는 "답을 얻지 못했다" 는 뜻이다.
	Checked bool
	Err     string
}

// Missing 은 직전 성공 회차에는 있었지만 이후 성공 회차에 보이지 않은 인스턴스의 연속 부재다.
// 횟수와 시각뿐이고 "빠졌다" 는 결론은 여기 없다. 조회 자체가 실패한 회차는 세지 않는다.
type Missing struct {
	Count int
	Since time.Time
}

// Discovery 는 discovery cache slot 의 값이다. lane 마다 하나다.
type Discovery struct {
	Lane Lane
	// DeploymentIdentifier 는 RDS 가 확정해 DiscoverySpec 으로 전달한 배포 ID 다.
	DeploymentIdentifier string
	// Start 는 Blue/Green 준비 뒤 처음 완성한 generation 이다. normal mode 에서는 nil.
	Start *Generation
	// Current 는 가장 최근 성공 회차다. 성공한 적이 없으면 nil. SQL 실패는 이 값을 지우지 않는다.
	Current *Generation
	// LatestAttempt 는 마지막 시도다.
	LatestAttempt Attempt
	// Missing 은 server_id → 연속 부재다.
	Missing map[string]Missing
}

// ProbeResult 는 완료된 probe 하나의 원시 결과다. timeout 도 Reachable=false 의 "완료된" 결과다.
type ProbeResult struct {
	StartedAt  time.Time
	ObservedAt time.Time
	// Reachable 은 연결·쿼리·응답 신원이 모두 맞았는지다.
	Reachable bool
	// ReadOnly·InRecovery 는 원본 결과에 남기지만 기대한 인스턴스의 상태로 쓰는 것은 Reachable=true 일 때뿐이다.
	ReadOnly   bool
	InRecovery bool
	// Identity 는 실제로 응답한 Aurora 인스턴스 이름이다.
	Identity string
	// Latency 는 연결과 쿼리를 마칠 때까지 걸린 시간이다.
	Latency time.Duration
	// Err 는 연결이나 쿼리가 실패한 이유다. 성공이면 빈 값이다.
	Err string
}

// Level 은 같은 Reachable 상태가 이어진 횟수와 시작 시각이다.
type Level struct {
	Reachable bool
	Count     int
	// Since 는 그 상태가 시작된 시각이다. Edge 60초 창을 넘어서도 지속 시간을 보존한다.
	Since time.Time
}

// Probe 는 probe cache slot 의 값이다.
type Probe struct {
	Key ProbeKey
	// ExpectedIdentity 는 이 좌표에서 기대하는 인스턴스 이름이다. 비어 있지 않다.
	ExpectedIdentity string
	// StartedAt 은 마지막 회차를 보내기 직전, ObservedAt 은 마지막 완료 시각이다.
	StartedAt  time.Time
	ObservedAt time.Time
	// Last 는 마지막 완료 결과다. 완료된 적이 없으면 nil.
	Last  *ProbeResult
	Level Level
	// Edges 는 최근 EdgeWindow 안의 응답한 결과 중 쓰기 상태(ReadOnly·InRecovery)가 이어진 구간마다 마지막
	// 결과를 시간순으로 둔 것이다. 이웃한 두 결과의 쓰기 상태가 다르면 그 사이에 바뀐 것이다.
	// 연속 횟수는 Level 이 센다.
	Edges []ProbeResult
}

// EdgeWindow 는 Edges 보관 시간이다. 고정 60초이고 고정 "개수" 가 아니다.
const EdgeWindow = 60 * time.Second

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

// Support 는 그 연결이 metadata 함수를 지원하는지다.
// "아직 연결하지 않음" 을 "함수 없음" 으로 저장하지 않는다.
type Support string

const (
	SupportUnknown     Support = "" // 연결은 있으나 아직 확인하지 않았다
	SupportYes         Support = "yes"
	SupportNo          Support = "no"
	SupportNotAttached Support = "not-attached" // 그 lane 의 연결이 아직 없다
)

// Metadata 는 metadata cache slot 의 값이다.
type Metadata struct {
	StartedAt  time.Time
	ObservedAt time.Time
	// Checked 가 false 면 이번 회차가 전환 상태를 확정하지 못했다.
	Checked bool
	Err     string
	// From 은 고른 결과가 어느 연결에서 왔는지다(응답 출처).
	From    Lane
	Support map[Lane]Support
	// Present 는 role='BLUE_GREEN_DEPLOYMENT_TARGET' 행이 있었는지다.
	Present bool
	Status  SwitchStatus
	// TargetEndpoint·TargetPort 는 함수가 알려 준 대상 좌표다.
	TargetEndpoint string
	TargetPort     int
}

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

// TaskStatus 는 RDS 가 수행하는 비동기 전환 작업의 진행 상태다.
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

// RDSOutcome 은 한 회차가 이 CR 에 무엇을 했는지다.
type RDSOutcome string

const (
	// RDSSuccess: 그림을 완성했다. 데이터 field 는 이때만 뜻이 있다.
	RDSSuccess RDSOutcome = "Success"
	// RDSFailed: 조회를 시도했지만 완료하지 못했다. timeout 도 여기다.
	RDSFailed RDSOutcome = "Failed"
	// RDSSkipped: 이 회차가 이 CR 을 조회할 필요가 없었다. 실패가 아니다.
	RDSSkipped RDSOutcome = "Skipped"
)

// ClusterMember 는 DescribeDBClusters 의 DBClusterMembers 한 줄이다.
type ClusterMember struct {
	Identifier string
	IsWriter   bool
}

// Cluster 는 DescribeDBClusters 에서 쓰는 값이다.
type Cluster struct {
	// ARN 은 Blue/Green 배포의 source 필터와 현재 CR 을 잇는 값이다.
	ARN        string
	Identifier string
	// Status 는 소문자다(available, deleting …).
	Status         string
	Endpoint       string
	ReaderEndpoint string
	Port           int
	Members        []ClusterMember
}

// Instance 는 DescribeDBInstances 에서 쓰는 값이다.
type Instance struct {
	ClusterIdentifier string
	Identifier        string
	// Status 는 소문자다. deleting 은 삭제 확인의 근거가 된다.
	Status string
	// Class·ResourceID 는 운영 표시와 감사용이고 topology 판단에 쓰지 않는다.
	Class string
	// Address·Port 는 target discovery 의 연결 재료다.
	Address string
	Port    int
	// AvailabilityZone 은 표시·감사가 아니라 zone 을 쓴 reader 그룹의 멤버 선택 입력이다.
	AvailabilityZone string
	ResourceID       string
}

// BlueGreenTask 는 배포의 Tasks 한 줄이다.
type BlueGreenTask struct {
	Name   string
	Status TaskStatus
}

// Relation 은 배포 생성 시점의 SwitchoverDetails 한 줄이다. 감사 사실이고 현재 역할이 아니다.
type Relation struct {
	SourceName string
	TargetName string
	Status     RelationStatus
}

// BlueGreen 은 배포 조회 사슬의 결과다. Checked → Exists → Partial 순서로 완전성을 가른다.
type BlueGreen struct {
	// Checked=false 는 조회 결과를 확정하지 못했다는 뜻이다.
	Checked bool
	Exists  bool
	// DeploymentIdentifier 는 RDS 만 제공하는 배포 ID 다.
	DeploymentIdentifier    string
	TargetClusterIdentifier string
	TargetWriterEndpoint    string
	TargetReaderEndpoint    string
	TargetPort              int
	Status                  DeploymentStatus
	CreateTime              time.Time
	Tasks                   []BlueGreenTask
	Relations               []Relation
	// TargetInstances 는 target cluster 의 인스턴스 목록이다.
	TargetInstances []Instance
	// Partial 은 relation 이 가리키는 target member 가 실제 target 목록에 없다는 뜻이다.
	Partial bool
}

// RDSRound 는 중앙 RDS worker 가 CR 하나에 나눠 준 회차 결과다.
type RDSRound struct {
	// Registration 은 이 회차를 시작할 때의 CR 등록 번호다.
	Registration uint64
	StartedAt    time.Time
	ObservedAt   time.Time
	// Duration 은 이 회차가 걸린 시간이다.
	Duration time.Duration
	// Outcome 은 성공·실패·조회 생략을 가른다. Err 가 비었다는 것만으로 성공이라고 읽지 않는다.
	Outcome RDSOutcome
	Err     string
	// FromCache 는 이 그림이 방금 조회한 결과가 아니라 되살린 값이라는 표시다.
	FromCache bool
	// 아래 세 field 는 Outcome==RDSSuccess 일 때만 뜻이 있다.
	Cluster   *Cluster // 관리 대상 cluster 가 응답에 없으면 nil
	Instances []Instance
	BlueGreen BlueGreen
}

// RDS 는 RDS cache slot 의 값이다. 마지막 시도와 마지막 성공을 따로 둔다.
type RDS struct {
	LatestAttempt RDSRound
	// LastSuccess 는 마지막 성공 회차다. 성공한 적이 없으면 nil.
	LastSuccess *RDSRound
}

// Clone 은 Generation 의 깊은 사본이다. nil 이면 nil 이다. cache 와 Coordinator 가 함께 쓴다.
func (g *Generation) Clone() *Generation {
	if g == nil {
		return nil
	}
	c := *g
	c.Topology.Readers = slices.Clone(g.Topology.Readers)
	c.Topology.Endpoints = maps.Clone(g.Topology.Endpoints)
	c.Topology.Rows = slices.Clone(g.Topology.Rows)
	c.MemberIPs = maps.Clone(g.MemberIPs)
	return &c
}

// Clone 은 회차 하나의 깊은 사본이다. Cluster·Members·Instances·BlueGreen 안의 slice 를 새로 만든다.
func (r RDSRound) Clone() RDSRound {
	if r.Cluster != nil {
		c := *r.Cluster
		c.Members = slices.Clone(r.Cluster.Members)
		r.Cluster = &c
	}
	r.Instances = slices.Clone(r.Instances)
	r.BlueGreen.Tasks = slices.Clone(r.BlueGreen.Tasks)
	r.BlueGreen.Relations = slices.Clone(r.BlueGreen.Relations)
	r.BlueGreen.TargetInstances = slices.Clone(r.BlueGreen.TargetInstances)
	return r
}

// Clone 은 두 회차의 깊은 사본이다.
func (r RDS) Clone() RDS {
	r.LatestAttempt = r.LatestAttempt.Clone()
	if r.LastSuccess != nil {
		s := r.LastSuccess.Clone()
		r.LastSuccess = &s
	}
	return r
}
