// §5.6 · internal/observation · ObservationPlan
//
// control 이 만들고 observe.Coordinator 가 읽는 최종 상태형 계획이다. control 은 mode·주기·임계값·연결 재료만 적는다.
// member 이름·IP·ExpectedIdentity 는 plan 에 없다. Coordinator 가 discovery generation 에서 투영한다.
package observation

import "time"

// Mode 는 discovery 가 SQL 만 게시하는지(normal), 같은 회차에 member hostname 을 resolve 해 IP 좌표까지 게시하는지(bluegreen)다.
type Mode string

const (
	ModeNormal    Mode = "normal"
	ModeBlueGreen Mode = "bluegreen"
)

// Phase 는 Coordinator 가 monitor 좌표를 투영하는 규칙을 고르는 Blue/Green 구간이다. control 이 정한다.
//
//	normal   source current 이름
//	prepare  source current 이름 + start blue IP / target current 이름 + current target IP
//	switch   source start blue IP / target current 이름 + current target IP
//	settle   source current 이름 중 현재 IP 가 target member IP 와 유일하게 같은 것(ExpectedIdentity 는 그 target member) / target 은 prepare 와 같음
type Phase string

const (
	PhaseNormal  Phase = "normal"
	PhasePrepare Phase = "prepare"
	PhaseSwitch  Phase = "switch"
	PhaseSettle  Phase = "settle"
)

// Credentials 는 관측 연결 자격이다. control 은 채우지 않는다. runtime 이 manager Secret 을 읽어 Sync 직전에 넣는다.
type Credentials struct {
	Username string
	Password string
}

// String 은 비밀번호를 가린다. %v·%+v 로 plan 을 찍어도 평문이 남지 않는다.
func (c Credentials) String() string { return "Credentials{Username:" + c.Username + " Password:***}" }

// GoString 은 %#v 도 가린다.
func (c Credentials) GoString() string { return c.String() }

// Endpoint 는 host 와 port 다.
type Endpoint struct {
	Host string
	Port int
}

// DiscoverySpec 은 lane 하나의 discovery worker 설정이다.
type DiscoverySpec struct {
	Lane Lane
	// Writer·Reader 는 cluster endpoint 다. 한 회차에 둘 다 질의한다.
	Writer Endpoint
	Reader Endpoint
	// EndpointDomain 은 server_id 로 인스턴스 endpoint 이름을 만들 때 쓴다. 비면 Endpoints 를 만들지 않는다.
	EndpointDomain string
	Mode           Mode
	Every          time.Duration
	// DeploymentIdentifier 는 RDS 가 확정한 배포 ID 다. control 이 두 lane 에 같은 값을 넣는다. 평상시는 빈 값.
	DeploymentIdentifier string
}

// MetadataSpec 은 Blue/Green metadata worker 설정이다. 연결이 둘이어도 worker 는 하나다.
type MetadataSpec struct {
	// Function 은 --bluegreen-metadata-func 다.
	Function string
	Every    time.Duration
	Source   Endpoint
	// Target 은 배포가 보일 때만 있다.
	Target *Endpoint
}

// MonitorPolicy 는 모든 monitor worker 의 공통 정책이다. 주소는 없다.
type MonitorPolicy struct {
	Every time.Duration
	// MissingThreshold·MissingAfter 는 source discovery 에서 사라진 member 의 monitor 를 언제 끝낼지다. AND 조건이다.
	MissingThreshold int
	MissingAfter     time.Duration
}

// ObservationPlan 은 CR 하나의 관측 계획 전체다. status 커밋이 성공한 뒤 runtime 이 Coordinator.Sync 로 넘긴다.
type ObservationPlan struct {
	// Phase 는 좌표 투영 규칙이다. normal 이 아니면 Source.Mode 는 bluegreen 이어야 한다.
	Phase  Phase
	Source DiscoverySpec
	// Target 은 Blue/Green 일 때만 있다.
	Target   *DiscoverySpec
	Metadata *MetadataSpec
	Monitor  MonitorPolicy
	// 공통 연결 재료. discovery·monitor·metadata 가 같은 값을 쓴다.
	Database string
	SSLMode  string
	// Timeout 은 --postgres-timeout(회차 제한, connect 포함), Lifetime 은 --postgres-connect-interval(연결 수명·backoff 상한)이다.
	Timeout  time.Duration
	Lifetime time.Duration
	// Credentials 는 runtime 이 채운다. control 이 만든 plan 에서는 비어 있다.
	Credentials Credentials
}
