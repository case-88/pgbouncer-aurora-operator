// §5.6 · ObservationPlan. control 이 정하고 observe 가 읽는다

package observation

import "time"

// Mode 는 discovery 가 SQL 만 게시하는지(normal), member hostname 의 IP 좌표까지 같은 generation 으로
// 게시하는지(bluegreen)다.
type Mode string

const (
	ModeNormal    Mode = "normal"
	ModeBlueGreen Mode = "bluegreen"
)

// Phase 는 Coordinator 가 monitor 좌표를 투영하는 규칙을 고르는 구간이다. Mode 와 다른 축이다.
//
//	normal   source 는 current topology 의 이름 좌표만
//	prepare  source 는 current 이름 + start generation 의 blue IP / target 은 current 이름 + current target IP
//	switch   source 는 start generation 의 blue IP / target 은 prepare 와 같다
//	settle   source 는 green 에 재연결된 성공 generation 의 표준 이름
type Phase string

const (
	PhaseNormal  Phase = "normal"
	PhasePrepare Phase = "prepare"
	PhaseSwitch  Phase = "switch"
	PhaseSettle  Phase = "settle"
)

// Credentials 는 관측 연결 자격이다. control 은 채우지 않고 runtime 이 Sync 직전에 넣는다.
type Credentials struct {
	Username string
	Password string
}

// String·GoString 은 자격 전체를 가린다. plan 이나 Credentials 를 JSON 으로 로그에 쓰지 않는다.
func (c Credentials) String() string   { return "Credentials{redacted}" }
func (c Credentials) GoString() string { return c.String() }

// Endpoint 는 host 와 port 다.
type Endpoint struct {
	Host string
	Port int
}

// DiscoverySpec 은 lane 하나의 discovery worker 설정이다.
type DiscoverySpec struct {
	Lane Lane
	// Writer·Reader 는 cluster endpoint 다. 한 회차가 둘 다 질의하고 하나를 고른다.
	Writer Endpoint
	Reader Endpoint
	// EndpointDomain 은 server_id 로 인스턴스 endpoint 이름을 만들 때 쓴다. 비면 Endpoints 를 만들지 않는다.
	EndpointDomain string
	Mode           Mode
	Every          time.Duration
	// DeploymentIdentifier 는 RDS 가 확정한 배포 ID 다. 평상시는 빈 값이다.
	DeploymentIdentifier string
	// StartGeneration 은 CR status.collect 에서 되살린 start baseline 이다.
	// Source 는 cached 이고 ObservedAt 은 원래 시각이다.
	StartGeneration *Generation
}

// MetadataSpec 은 Blue/Green metadata worker 설정이다. 연결이 둘이어도 worker 는 하나다.
type MetadataSpec struct {
	// Function 은 --bluegreen-metadata-func 값이다.
	Function string
	Every    time.Duration
	Source   Endpoint
	// Target 은 배포가 보일 때만 있다. 없으면 원본 연결 하나만 유지한다.
	Target *Endpoint
}

// MonitorPolicy 는 모든 monitor worker 의 공통 정책이다. 주소는 없다.
type MonitorPolicy struct {
	Every time.Duration
	// MissingThreshold·MissingAfter 는 source discovery 에서 사라진 member 의 monitor 를 언제 끝낼지다.
	// AND 조건이고 Coordinator 는 이 값을 그대로 적용한다.
	MissingThreshold int
	MissingAfter     time.Duration
}

// ObservationPlan 은 CR 하나의 관측 계획 전체다.
type ObservationPlan struct {
	// Phase 는 좌표 투영 규칙이다. normal 이 아니면 Source.Mode 는 bluegreen 이어야 한다.
	Phase Phase
	// SettleViaSource 는 settle 구간의 인계 좌표를 target lane 대신 source current 로 만들라는 표시다(D-128).
	// control 이 target lane 이 신선하지 않고 source current 의 member hostname 이 모두 start 의 이름일 때 켠다.
	// 그러면 source current 의 start 이름 member 마다 이름 좌표와 같은 회차 IP 좌표를 그 member 신원으로 만든다.
	SettleViaSource bool
	Source          DiscoverySpec
	// Target 은 Blue/Green 묶음이 있을 때만 있다.
	Target *DiscoverySpec
	// Metadata 는 Blue/Green 기능을 켰을 때 있다.
	Metadata *MetadataSpec
	Monitor  MonitorPolicy
	// 공통 연결 재료. discovery·monitor·metadata 가 같은 값을 쓴다.
	Database string
	SSLMode  string
	// 회차 제한과 연결 수명은 plan 에 없다. 프로세스 전체 값이라 pg.Deps 가 준다.
	Credentials Credentials
}
