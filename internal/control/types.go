package control

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Role 은 그룹이 지는 의무를 정하는 두 값이다. 그룹의 Desired 가 PAUSE·RESUME·cutover 중 무엇을 해야 하는지를
// 이 값이 정하고, 그룹이 몇 개인지는 정하지 않는다 — 그 축은 PgBouncerGroup.Name 이다. 이름과 뜻은 유지한다.
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// PgBouncerGroup 은 PgBouncer 워크로드 한 벌의 신원이다.
// Role 은 그 그룹이 지는 의무를 정하고, Name 은 같은 역할 안에서 그룹을 나눈다.
type PgBouncerGroup struct {
	Role Role   // writer | reader
	Name string // 같은 역할의 기본 그룹이면 빈 값. reader 의 추가 그룹이면 additionalReaders 의 키
}

// String 은 자원 이름·라벨 값·status key·cutover key 를 한 곳에서 정한다.
// 값은 writer | reader | reader-analytics 중 하나다.
func (g PgBouncerGroup) String() string {
	// 이름이 없으면 역할 이름 하나가 곧 그룹 이름이다. 기본 reader 그룹의 이름이 "reader" 이고,
	// 대표 Service 이름과 글자가 같지만 객체 종류가 달라 충돌이 아니다.
	if g.Name == "" {
		return string(g.Role)
	}
	// 추가 reader 그룹은 역할 이름 뒤에 키를 붙인다("reader-analytics").
	// 이 문자열이 그대로 ConfigMap·Deployment·Service·PDB 이름과 label 값이 되므로 63자 상한은 spec 검증이 본다(D-99).
	return string(g.Role) + "-" + g.Name
}

// ParseGroup 은 String() 의 역이다. label 값과 status key 에서 그룹 값을 되돌린다 —
// runtime 이 label 로 수집한 객체를 그룹별로 나눌 때와, status 에서 그룹 보고를 다시 읽어 들일 때 쓴다.
// 두 함수를 나란히 두는 이유는 한쪽만 고치는 실수를 막기 위해서다.
// 받는 형태는 String() 이 만드는 세 가지뿐이다 — writer · reader · reader-<이름>.
func ParseGroup(s string) (PgBouncerGroup, error) {
	// 추가 reader 그룹을 먼저 본다. "reader-" 로 시작하는 값을 나중에 보면 "reader" 와 구분되지 않는다.
	if name, ok := strings.CutPrefix(s, "reader-"); ok && name != "" {
		return PgBouncerGroup{Role: RoleReader, Name: name}, nil
	}
	// 이름이 없는 두 그룹은 역할 이름 그대로다.
	switch Role(s) {
	case RoleWriter:
		return PgBouncerGroup{Role: RoleWriter}, nil
	case RoleReader:
		return PgBouncerGroup{Role: RoleReader}, nil
	}
	// 모르는 값은 빈 그룹으로 삼키지 않고 오류로 돌려준다. 제로값 PgBouncerGroup{} 은 Role 과 Name 이 모두 비어
	// String() 이 "" 이고, GroupName 은 "<cr>-" 라는 이름을 만들며, Role 비교에도 걸리지 않는다 —
	// 그래서 어떤 그룹도 가리키지 못한다. 오류를 무시하고 제로값을 흘려보내면 오타 하나가 이름 없는 그룹으로 바뀌어
	// 자원 이름·label·status key 가 빈 값으로 나가거나 그룹별 판단에서 조용히 빠진다.
	return PgBouncerGroup{}, fmt.Errorf("control: unknown pgbouncer group %q", s)
}

// GroupName 은 그룹의 Kubernetes 자원 이름이다. Deployment·Service·PDB·ConfigMap 이 모두 이 이름을 쓴다.
func GroupName(cr string, g PgBouncerGroup) string { return cr + "-" + g.String() }

// RoleGroups 는 한 역할에 속한 그룹을 키 오름차순으로 돌려준다. writer 는 하나뿐이라 순서가 뜻이 없고,
// reader 는 Name 오름차순이라 기본 reader(Name=="")가 추가 reader 보다 앞에 온다.
func RoleGroups(groups []PgBouncerGroup, role Role) []PgBouncerGroup {
	out := make([]PgBouncerGroup, 0, len(groups))
	for _, g := range groups {
		if g.Role == role {
			out = append(out, g)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// CutoverOrder 는 Contract clean cutover 의 그룹 순서다. 정책과 무관하게 reader 그룹을 키 정렬로 먼저 수렴시키고
// writer 를 마지막에 둔다. Agent 교체(upgradePolicy 의 rollout·smart)의 대상 순서도 이 목록이다.
// 최대 6단계다 — 기본 reader 1개와 additionalReaders 최대 4개, 그리고 writer 1개다.
func CutoverOrder(groups []PgBouncerGroup) []PgBouncerGroup {
	out := RoleGroups(groups, RoleReader)
	for _, g := range groups {
		if g.Role == RoleWriter {
			out = append(out, g)
		}
	}
	return out
}

// SortedGroups 는 그룹 map 의 key 를 결정적인 순서(reader 그룹 키 오름차순 → writer)로 돌려준다.
// 이 함수가 보장하는 것은 "같은 입력이면 같은 순회" 까지다 — 단계마다 다른 Effects 적용 순서의 정본은
// §5.12 5번(호출 순서)의 `Effects` 목록이고, 이 파일은 그 순서를 정하지 않는다.
// 정렬을 빠뜨리면 같은 입력이 다른 순회를 내고, 그 순회를 보고 만든 값도 tick마다 달라진다(아래 Go 쪽지).
func SortedGroups[V any](m map[PgBouncerGroup]V) []PgBouncerGroup {
	keys := make([]PgBouncerGroup, 0, len(m))
	for g := range m {
		keys = append(keys, g)
	}
	// writer 를 마지막으로 밀고 reader 끼리는 Name 오름차순으로 세운다. reader 안에서는 String() 오름차순과 같은 순서다.
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Role != keys[j].Role {
			return keys[i].Role == RoleReader
		}
		return keys[i].Name < keys[j].Name
	})
	return keys
}

// TrafficPreferSameZone 은 spec.services.reader.trafficDistribution 의 유일한 허용 값이다. 대표 Service 에만 넣는다(D-95).
// internalTrafficPolicy: Local 과 함께 설정되면 SpecAccepted=False 다 — Local 이 이기고 폴백 없이 트래픽을 버린다.
const TrafficPreferSameZone = "PreferSameZone"

// DefaultZoneNodeLabel 은 spec.pgbouncer.zoneNodeLabel 의 기본값이다. RDS 가 주는 AZ 이름과 이 노드 라벨의 값이
// 같은 문자열이므로 AZ→label 매핑 조회가 필요 없다(D-88). ec2:DescribeAvailabilityZones 호출과 IAM 권한도 늘지 않는다.
const DefaultZoneNodeLabel = "topology.kubernetes.io/zone"

// Mode 는 Agent 가 파일과 PgBouncer 명령을 적용하는 순서다. 값은 contract.ApplyMode 와 같은 다섯 문자열이고,
// control 은 contract 를 import 하지 않으므로 여기 다시 둔다. 변환은 둘 다 import 하는 apply 가 한다.
type Mode string

const (
	// ModeReload: 파일 교체 → RELOAD. 이 세대에서 끝난다.
	ModeReload Mode = "reload"
	// ModeReloadKill: 파일 교체 → RELOAD → KILL_CLIENT sweep. sweep 은 부가 조각이다.
	ModeReloadKill Mode = "reloadKill"
	// ModePauseReloadResume: 파일 교체 → PAUSE 시작 → RELOAD. 뒤에 별도 resume 세대가 와야 열린다.
	ModePauseReloadResume Mode = "pauseReloadResume"
	// ModePauseReloadKillResume: 위와 같고 sweep 이 붙는다.
	ModePauseReloadKillResume Mode = "pauseReloadKillResume"
	// ModeResume: 디스크가 이 세대 렌더와 다르면 파일 교체 → RELOAD 뒤 RESUME, 같으면 RESUME 만. pause 계열 세대를 닫는다.
	ModeResume Mode = "resume"
)

// Pauses 는 이 세대가 PAUSE 를 시도하는지다. RESUME 의무가 생기는 기준이다.
func (m Mode) Pauses() bool { return m == ModePauseReloadResume || m == ModePauseReloadKillResume }

// Kills 는 이 세대가 KILL_CLIENT sweep 을 하는지다.
func (m Mode) Kills() bool { return m == ModeReloadKill || m == ModePauseReloadKillResume }

// TLSRequire 는 backend 로 IP 를 게시하는 동안 settings["server_tls_sslmode"] 에 덮어쓰는 값이다.
// 사용자가 verify-full 을 쓰더라도 IP 직결에서는 hostname 검증을 만족할 수 없어 준비 모드부터 이 값으로 낮춘다.
const TLSRequire = "require"

// UpgradePolicy 는 승인된 Agent 교체가 어느 그룹을 어떤 순서로 바꾸는지다. spec.agent.upgradePolicy 의 값이다.
// 대상은 역할이 아니라 그룹이다 — cutover key 비교와 마지막 Ready Pod 보호가 그룹별이다(D-84).
type UpgradePolicy string

const (
	// UpgradeNone: 자동 image 교체를 하지 않는다. 기존 Desired·topology·health 관리는 계속한다.
	UpgradeNone UpgradePolicy = "none"
	// UpgradeRollout: 승인 하나로 모든 그룹을 대상으로 삼는다. 순서는 CutoverOrder 다.
	UpgradeRollout UpgradePolicy = "rollout"
	// UpgradeSmart: reader 그룹을 키 정렬로 돌고 writer 를 마지막에 둔다. 앞 그룹이 수렴한 것을 확인한 뒤 다음 그룹으로 간다.
	UpgradeSmart UpgradePolicy = "smart"
)

// NoHealthyReader 는 spec.topologyPolicy.noHealthyReader 의 값이다.
type NoHealthyReader string

const (
	// NoHealthyReaderWriter: 기본 reader 그룹에 healthy reader 가 없으면 쓸 수 있는 writer 를 가리킨다. 기본값이다.
	NoHealthyReaderWriter NoHealthyReader = "writer"
	// NoHealthyReaderAllReaders: 기본 reader 그룹에 healthy reader 가 없으면 마지막 성공 discovery 의 reader 를 모두 가리킨다.
	NoHealthyReaderAllReaders NoHealthyReader = "allReaders"
)

// NoZoneMatch 는 spec.pgbouncer.additionalReaders.<key>.noZoneMatch 의 값이다.
type NoZoneMatch string

const (
	// NoZoneMatchExclude: 현행 목록을 두고 그룹을 traffic 게이트에 맡긴다. 기본값이다.
	NoZoneMatchExclude NoZoneMatch = "exclude"
	// NoZoneMatchAnyZone: zone 조건만 빼고 include·exclude 로 다시 고른다.
	NoZoneMatchAnyZone NoZoneMatch = "anyZone"
)

// AckState 는 Pod annotation 의 Ack 를 해석한 결과다. 네 값이 서로 다른 행동을 부른다.
type AckState string

const (
	// AckAbsent: annotation 이 없다. 새 Pod 의 정상 대기이고 Contract 불일치가 아니다. podReclaimTimeout 이 다룬다.
	AckAbsent AckState = "absent"
	// AckBroken: annotation 이 있으나 해석할 수 없다. Contract 불일치로 다룬다.
	AckBroken AckState = "broken"
	// AckVersion: 해석했으나 contractVersion 이 현행과 다르다. Contract 불일치로 다룬다.
	AckVersion AckState = "version"
	// AckOK: 현행 Contract 로 해석했다. 이때만 AckGeneration·SelfResumed 에 뜻이 있다.
	AckOK AckState = "ok"
)

// WriterState 는 성공한 SQL discovery 가 writer 를 어떻게 답했는지다. writer 권위는 SQL 하나뿐이다.
type WriterState string

const (
	// WriterUnknown: 성공한 discovery 결과가 아직 없다. 부재가 아니라 모름이다.
	WriterUnknown WriterState = "Unknown"
	// WriterPresent: MASTER_SESSION_ID 행이 정확히 하나다.
	WriterPresent WriterState = "Present"
	// WriterUnresolved: 조회는 성공했는데 MASTER 행이 없다.
	WriterUnresolved WriterState = "Unresolved"
	// WriterConflict: MASTER 행이 둘 이상이다. 임의로 하나를 고르지 않는다.
	WriterConflict WriterState = "Conflict"
)

// TransitionKind 는 전환 종류다. 한 tick 에 하나만 주도권을 갖는다.
type TransitionKind string

const (
	TransitionWriterChange TransitionKind = "WriterChange"
	TransitionBlueGreen    TransitionKind = "BlueGreen"
)

// Phase 는 전환 안의 단계다. WriterChange 는 Switch·Settle 만, BlueGreen 은 다섯 값을 모두 쓴다.
type Phase string

const (
	PhaseConfirm Phase = "Confirm"
	PhaseSuspect Phase = "Suspect"
	PhaseSwitch  Phase = "Switch"
	PhaseResume  Phase = "Resume"
	PhaseSettle  Phase = "Settle"
)

// Step 은 단계 안의 위치다. Started 는 Receipt 를 커밋했고 외부 적용은 아직 확인하지 않은 자리,
// Done 은 Pod Ack 가 그 목표에 수렴한 것을 확인한 자리다.
type Step string

const (
	StepStarted Step = "Started"
	StepDone    Step = "Done"
)

// Exit 는 전환이 끝난 경로다. 정상 종료는 빈 값이다.
type Exit string

const (
	// ExitNormal: 종료 경로 표시가 없다는 뜻이다(빈 값).
	ExitNormal Exit = ""
	// ExitTimeout: 기다리기를 끝낸 안전 종료다. 장애가 아니다.
	ExitTimeout Exit = "Timeout"
	// ExitFailed: 전환이 실패로 끝났다. 배포가 사라져 취소한 경우도 새 값을 만들지 않고 이 값을 쓰며,
	// 무엇이 취소를 부른 것인지는 report 와 payload 의 Basis 가 설명한다. 값 셋을 넘기지 않는다.
	ExitFailed Exit = "Failed"
)

// 주의: Exit 와 EndedAt 은 독립이다. Exit 가 채워졌어도 EndedAt 이 zero 면 아직 진행 중이다.
// Blue/Green 의 게시 뒤 만료가 그 경우다 — Exit=Timeout 을 기록하지만 RESUME 의무와 source 인계 대기는 계속한다.
// "끝났는가" 는 EndedAt 하나로만 판단한다(Cursor.Active()).

// GateState 는 이번 tick 에 허용하는 외부 효과의 범위다.
type GateState string

const (
	// GateOpen: Deployment·Service·PDB, Agent image, Pod 회수, 현행 Desired 게시를 모두 허용한다.
	GateOpen GateState = "Open"
	// GateAgentCutoverOnly: 승인된 그룹의 Contract key 추가·보존·안전한 정리와 Agent image patch 만 허용한다.
	GateAgentCutoverOnly GateState = "AgentCutoverOnly"
	// GateClosed: 외부 변경이 없다. 관측·status·condition 은 계속한다.
	GateClosed GateState = "Closed"
)

// ApprovalOutcome 은 허가 edge 하나의 결과다.
type ApprovalOutcome string

const (
	ApprovalApproved ApprovalOutcome = "Approved"
	ApprovalRejected ApprovalOutcome = "Rejected"
)

// 거절 사유는 세 가지다. status.collect.agentApproval.reason 에 그대로 들어간다.
const (
	// ReasonPolicyNone: upgradePolicy 가 none 이다.
	ReasonPolicyNone = "PolicyNone"
	// ReasonRolloutInProgress: 이미 승인된 교체가 진행 중이다.
	ReasonRolloutInProgress = "RolloutInProgress"
	// ReasonTopologyActive: Contract 는 일치하는데 topology 전환이 열려 있다.
	ReasonTopologyActive = "TopologyActive"
)

// ApprovalAction 은 runtime 이 latch 한 허가 edge 를 어떻게 다룰지다.
type ApprovalAction string

const (
	// ApprovalRetain: 같은 event 를 다음 tick 에도 그대로 전달한다.
	ApprovalRetain ApprovalAction = "Retain"
	// ApprovalConsumeAfterStatus: 조건부 status commit 이 성공한 뒤에만 latch 를 비운다.
	ApprovalConsumeAfterStatus ApprovalAction = "ConsumeAfterStatus"
)

// Condition 의 Type 다섯 개와 대표 Reason. 표시 전용이고 다음 tick 의 판단 입력이 아니다.
const (
	CondReady           = "Ready"
	CondSpecAccepted    = "SpecAccepted"
	CondAgentCompatible = "AgentCompatible"
	CondReaderFallback  = "ReaderFallback"
	CondTransitioning   = "Transitioning"

	ReasonPublished        = "Published"        // Ready=true
	ReasonPendingAck       = "PendingAck"       // 게시한 목표에 아직 수렴하지 않은 serving Pod 가 있다
	ReasonEvidenceUnknown  = "EvidenceUnknown"  // 게시를 바꾸는 데 필요한 근거가 없거나 낡았다
	ReasonContractMismatch = "ContractMismatch" // serving Agent 의 Contract 가 현행과 다르다
	ReasonSelfResumed      = "SelfResumed"      // Manager 확인 전에 Agent 안전망이 RESUME 했다
	ReasonHandoverStalled  = "HandoverStalled"  // Blue/Green 전환이 switchTimeout 뒤에도 표준 이름으로 인계하지 못했다(D-128)
	ReasonAccepted         = "Accepted"         // SpecAccepted=true
	ReasonSpecRejected     = "SpecRejected"     // 병합 검증 실패. message 에 이유 전체
	ReasonContractMatch    = "ContractMatch"    // AgentCompatible=true
	ReasonWriterInReaders  = "WriterInReaderPool"
	ReasonFallbackInactive = "FallbackInactive"
	ReasonStable           = "Stable" // Transitioning=false
)

// HealthLabel 은 report 의 instance 상태 표시 어휘다. gate 가 쓰는 낱말 그대로 세 값으로 닫는다.
type HealthLabel string

const (
	// HealthUnknown: Fresh 한 완료 결과가 없다. 게시를 바꾸는 근거가 아니다.
	HealthUnknown HealthLabel = "unknown"
	// HealthHealthy: health gate 를 통과해 주소 목록에 있을 수 있는 상태다.
	HealthHealthy HealthLabel = "healthy"
	// HealthUnhealthy: Fresh 한 결과가 있으나 gate 를 통과하지 못한 상태다.
	// 도달 실패와 "도달은 되지만 아직 복구 조건을 못 채운" 경우가 모두 여기다.
	HealthUnhealthy HealthLabel = "unhealthy"
)

// Snapshot 은 한 tick 의 입력 전부다. control 은 이 밖의 어떤 값도 읽지 않는다.
type Snapshot struct {
	// Now 는 이 tick 의 유일한 시각이다. control 은 time.Now() 를 부르지 않는다.
	Now time.Time
	CR  CRFacts
	// Options 는 병합·검증을 끝낸 spec 에서 판단에 필요한 값만 옮긴 것이다.
	Options Options
	// ContractVersion 은 이 Manager 바이너리의 현행 Contract 다. contract.Version 을 runtime 이 넣는다.
	ContractVersion int32
	// Timing 은 Manager option 중 주기·제한이다. 모든 CR 에 같은 값이라 spec 이 아니다.
	Timing Timing

	// Transition 은 CR status.transition 이다. 없으면 nil. 끝난 전환도 종착 기록으로 남아 여기 들어온다.
	Transition *Cursor
	// Collect 는 CR status.collect 다. 갈래마다 없을 수 있어 안쪽이 포인터다.
	Collect Collect

	// Discovery 는 lane 별 discovery cache 사본이다. target 은 Blue/Green 일 때만 있다.
	Discovery map[observation.Lane]observation.Discovery
	// Probes 는 monitor cache 사본이다. key 하나가 {lane, member, coordinate} 좌표 하나다.
	Probes map[observation.ProbeKey]observation.Probe
	// FirstSeen 은 멤버 이름별 "처음 본 시각" 이다. key 는 server_id 다. 소유자는 runtime 이고,
	// 관측 cache 가 아니라 Manager 프로세스의 기억이다 — CR별로 들고 있다가 매 tick 이 Snapshot 에 실어 준다.
	// 재시작하면 이 map 이 비므로 모든 멤버의 처음 본 시각이 재시작 시각이 된다. 그래도 안전하다 —
	// 그때 RDS 회차를 한 번 당기게 되고, 그 뒤에는 정상으로 돌아온다.
	FirstSeen map[string]time.Time
	// ReaderRecovery는 전멸 때 게시한 주소를 복구 성공으로 오인하지 않도록 구분한다.
	ReaderRecovery map[string]bool
	// Metadata 는 Blue/Green metadata 함수 결과다. 기능이 꺼져 있거나 아직 없으면 nil.
	Metadata *observation.Metadata
	// RDS 는 RDS cache 사본이다. 등록 번호가 이번 tick 의 값과 다른 결과는 runtime 이 넣지 않는다.
	RDS *observation.RDS

	// Kubernetes 는 informer 에서 읽은 실제 자원이다. 한 가지라도 읽지 못했으면 nil 이고 gate 는 Closed 다.
	Kubernetes *KubernetesFacts
	// Approval 은 runtime 이 latch 한 Agent 교체 허가 edge 다. 없으면 nil.
	Approval *ApprovalEvent
	// Manager 는 기본 Agent image 의 근거다.
	Manager ManagerFacts
}

// CRFacts 는 CR 의 신원과 수명이다.
type CRFacts struct {
	Namespace string
	Name      string
	// UID 는 같은 이름으로 다시 만든 CR 을 구분한다. runtime 이 수명 경계로 쓰고 control 은 표시·비교에만 쓴다.
	UID string
	// Generation 은 spec 의 metadata.generation 이다. status.observedGeneration 에 그대로 들어간다.
	Generation int64
	// Deleting 은 deletionTimestamp 가 있는지다. true 면 gate 는 Closed 다.
	Deleting bool
	// SpecRejected 는 병합 뒤 Manager 검증이 찾은 거부 이유 전체다. 비어 있으면 통과다.
	SpecRejected []string
}

// Options 는 CR spec 에서 판단에 필요한 값만 옮긴 것이다. Kubernetes 타입은 하나도 없다.
type Options struct {
	// ── spec.discovery. cluster endpoint 와 instance endpoint 이름을 만드는 재료다.
	ClusterName    string
	EndpointDomain string
	Port           int
	Database       string
	SSLMode        string

	// ── spec.topologyPolicy. threshold(연속 횟수)와 after(지속 시간)는 AND 로 묶는다.
	UnhealthyThreshold int
	UnhealthyAfter     time.Duration
	HealthyThreshold   int
	HealthyAfter       time.Duration
	MissingThreshold   int
	MissingAfter       time.Duration

	// WriterIsAlsoReader 는 건강한 reader 가 있을 때 기본 reader 그룹(Name 이 빈 값)에 writer 를 함께 넣을지다.
	// writer 를 더하는 일과 writer fallback 은 둘 다 기본 reader 그룹에서만 한다(D-68).
	WriterIsAlsoReader bool
	// NoHealthyReader 는 기본 reader 그룹에 healthy reader 가 없을 때의 대상이다. 빈 값은 NoHealthyReaderWriter 다.
	NoHealthyReader NoHealthyReader
	// DropOldWriterConnections 는 writer failover 의 RELOAD 뒤 옛 writer 를 붙든 client 를 끊을지다.
	DropOldWriterConnections bool

	// ── spec.topologyPolicy.bluegreen
	BlueGreenEnabled bool
	// SwitchTimeout 은 OpenedAt 부터 재는 안전 회수 시점이다. 전환을 강제로 끝내는 시한이 아니다.
	SwitchTimeout time.Duration
	// SwitchResumeTimeout 은 PAUSE 부터 writer RESUME 까지의 상한이다.
	SwitchResumeTimeout time.Duration
	// DropBlueConnections 는 host 를 바꾼 뒤 blue 에 남은 client 를 끊을지다.
	DropBlueConnections bool
	// SuspendBlueWriteConnections 는 green writer 가 아직 열리지 않았을 때 쓰기를 PAUSE 로 붙들지다.
	SuspendBlueWriteConnections bool

	// ── spec.agent
	// AgentImage 는 spec.agent.image 원문이다. 비어 있으면 최신 revision 의 Ready leader Manager image 를 쓴다.
	AgentImage    string
	UpgradePolicy UpgradePolicy
	// PodReclaimTimeout 은 max(Pod 생성 시각, 현행 key 게시 시각) 부터 재는 회수 유예다.
	PodReclaimTimeout time.Duration

	// UserServerTLSMode 는 병합된 설정의 server_tls_sslmode 다. 사용자가 적지 않았으면 빈 값이고,
	// 전환이 끝날 때 이 값(빈 값 포함)으로 되돌린다.
	UserServerTLSMode string

	// ── spec.pgbouncer · spec.services.reader. reader 그룹의 집합과 각 그룹의 조건이다.
	// ReaderGroups 는 reader 그룹 전부다. spec 에서 사라진 그룹은 여기 없고, 그러면 그 그룹의 자원을 지운다(D-91).
	ReaderGroups []ReaderGroupOptions
	// ZoneNodeLabel 은 spec.pgbouncer.zoneNodeLabel 이다. 기본값은 DefaultZoneNodeLabel 이고 사용자가 바꿀 수 있다.
	// zone 을 쓴 그룹의 nodeAffinity 가 이 label key 로 합성된다.
	ZoneNodeLabel string
	// ReaderTrafficDistribution 은 spec.services.reader.trafficDistribution 이다. 허용 값은 TrafficPreferSameZone 하나다(D-95).
	ReaderTrafficDistribution string
}

// ReaderGroupOptions 는 reader 그룹 하나의 사실이다. 신원은 {Role: RoleReader, Name: Name} 이다.
// 이름에 Spec 을 쓰지 않는다 — CRD 쪽 ReaderSpec·AdditionalReaderSpec 과 한 글자만 달라지면 둘을 같은 것으로 읽는다.
// Spec 접미사는 CRD 타입에만 쓴다.
// 그룹 집합은 이 목록만으로 결정하고, 관측 결과로 그룹을 만들거나 지우지 않는다(D-91).
// 이 slice 의 순서는 뜻이 없다 — 도는 코드는 언제나 CutoverOrder·SortedGroups 로 순서를 다시 만든다.
// WorkloadSpec override(replicas·nodeSelector·affinity·tolerations·PDB 등)는 판단에 쓰이지 않으므로 여기 없다.
// apply 가 CR spec 에서 직접 읽는다.
type ReaderGroupOptions struct {
	// Name 은 additionalReaders 의 키다. 기본 reader 그룹은 빈 값이다.
	Name string
	// Zone 은 이 그룹이 담을 AZ 이름이다(예: ap-northeast-2a). zone 은 additionalReaders 항목에만 있고
	// writer 와 기본 reader 에는 없다(D-89). 비어 있으면 zone 조건이 없어 RDS AZ 자료 없이도 목록을 만든다.
	Zone string
	// Include 는 담을 인스턴스 이름 목록이다. 비어 있으면 모든 reader 다.
	Include []string
	// NoZoneMatch 는 zone 조건까지 통과한 reader 가 없을 때의 처리다. 빈 값은 NoZoneMatchExclude 다.
	NoZoneMatch NoZoneMatch
	// Exclude 는 언제나 차집합으로 뺀다. 알 수 없는 인스턴스 이름은 Warning event 와 로그로만 알리고
	// 거부하지 않는다(D-96) — 오타 하나로 failover 까지 막지 않는다.
	Exclude []string
	// InReaderService 는 대표 Service(<cr>-reader)에 편입할지다. 추가 그룹은 spec 기본값 false, 기본 reader 그룹은 언제나 true 다(§5.3).
	// 편입 그룹이 하나도 없으면 대표 Service 를 만들지 않는다(D-98).
	InReaderService bool
}

// Timing 은 Manager option 중 control 이 보는 값이다. 이름과 기본값은 operations.md 가 소유한다.
type Timing struct {
	// ReconcileInterval 은 안정 상태 tick(1s), ReconcileFastInterval 은 전환 창 tick(100ms)이다.
	ReconcileInterval     time.Duration
	ReconcileFastInterval time.Duration
	// DiscoveryInterval 은 SQL discovery 주기(3s)다. 전환 중에도 올리지 않는다.
	DiscoveryInterval time.Duration
	// PostgresTimeout 은 한 관측 회차의 제한(1.5s)이다. Fresh 허용 간격을 유도하는 재료다.
	PostgresTimeout time.Duration
	// monitor 주기 세 개: 평상시 10s, Blue/Green 준비 1s, 전환 창 100ms.
	MonitorInterval         time.Duration
	MonitorPreparedInterval time.Duration
	MonitorFastInterval     time.Duration
	// MetadataFunction 은 --bluegreen-metadata-func 값이다. plan 에 그대로 싣는다.
	MetadataFunction string
	// metadata 주기 세 개: 배포 없음 60s, 준비 1s, 전환 100ms.
	MetadataInterval time.Duration
	MetadataPrepared time.Duration
	MetadataFast     time.Duration
}

// ManagerFacts 는 spec.agent.image 가 비었을 때 쓸 기본 Agent image 의 근거다.
type ManagerFacts struct {
	// Image 는 현재 Manager Pod 가 실제로 실행 중인 image 다. Deployment template 의 희망 값이 아니다.
	Image string
	// ReadyLatestLeader 는 이 Pod 가 리더이고 Ready 이며 Manager Deployment 의 최신 revision 소속인지다.
	// 셋 중 하나라도 아니면 Manager image 를 목표로 쓰지 않는다. 옛 리더가 Agent 를 되감는 것을 막는 조건이다.
	ReadyLatestLeader bool
}

// ApprovalEvent 는 cron 예정 시각이나 leader startup 에서 한 번 생긴 허가 edge 다.
type ApprovalEvent struct {
	// ID 는 cron 이면 예정 시각으로 결정적인 문자열이다. 같은 ID 를 다시 승인하지 않는다.
	ID string
	// Source 는 cron 또는 startup 이다. 표시와 감사용이다.
	Source     string
	OccurredAt time.Time
}

// KubernetesFacts 는 그룹별 실제 자원이다. 목록 조회가 실패한 tick 에는 Snapshot.Kubernetes 자체가 nil 이다.
// 빈 map 으로 만들어 "자원이 없다" 로 읽지 않는다. 관측 대상은 spec 이 정한 그룹 전부다(D-91·D-97). runtime 은
// label·owner 로 찾은 spec 밖 그룹(apply 가 지울 정리 대상)의 자원도 담을 수 있지만, control 은 spec 그룹만 읽는다.
type KubernetesFacts struct {
	Groups map[PgBouncerGroup]GroupFacts
}

// GroupFacts 는 그룹 하나의 실제 게시물·workload·Pod 다.
type GroupFacts struct {
	// ConfigMap 은 <cr>-<role> ConfigMap 이다. 객체 자체가 없으면 nil("아직 게시하지 않음").
	ConfigMap *ConfigMapFacts
	// Deployment 는 역할 Deployment 다. 없으면 nil(첫 생성 전).
	Deployment *DeploymentFacts
	// Pods 는 이 그룹의 Pod 전부다. 삭제 중인 Pod 도 뺀 목록이 아니라 그대로 들어온다.
	// control 이 삭제 중인 Pod 를 걸러 serving 집합을 만든다(PodFacts.Deleting).
	Pods []PodFacts
	// SpecSettingsDigest 는 이번 tick 의 렌더 입력으로 만든 Desired 에서 host·port 를 뺀 부분의 요약이다.
	// PublishedFacts.SettingsDigest 와 비교해 "내용이 바뀌었나" 를 판정한다. 현행 key 가 없으면 빈 값이다.
	SpecSettingsDigest string
	// SpecServerTLSMode 는 이 그룹의 병합된 설정에 적힌 server_tls_sslmode 다(없으면 빈 값). spec 에 없는 그룹이면 빈 값이다.
	// PublishedFacts.ServerTLSMode 는 게시물에 실제로 실린 값(override 가 있으면 override, 없으면 사용자 설정)이므로,
	// 게시 의도와 견줄 때는 Publication.ServerTLSMode 가 비면 이 값을 실효 값으로 쓴다.
	SpecServerTLSMode string
	// SpecAgentConfigHash 는 이번 tick 의 렌더 입력 + "현재 Deployment 의 Agent image" 로 만든 Agent 구성 요약이다.
	// DeploymentFacts.AgentConfigHash 와 비교하면 image 를 뺀 Agent 구성이 drift 했는지 알 수 있다.
	// Deployment 가 없으면 빈 값이다.
	SpecAgentConfigHash string
	// CutoverMatchesCurrent 는 현행 key 와 승인 시 고정한 Desired 를 비교한 사실이다.
	// generation 과 내용 전체가 같을 때만 true 다. wire 파싱은 runtime 이 한다.
	CutoverMatchesCurrent bool
}

// ConfigMapFacts 는 ConfigMap 하나의 Contract key 별 사실이다.
// 현행 key 만 해석하고, 다른 Contract key 는 존재와 게시 시각만 읽는다.
type ConfigMapFacts struct {
	// Current 는 현행 Contract key 의 사실이다. 그 key 가 없으면 nil.
	Current *PublishedFacts
	// Retained 는 현행이 아닌 Contract key 다. cutover 중 보존하는 opaque payload 이므로
	// 현행 형식으로 해석하지 않는다. 타입이 그 금지를 강제한다 — 내용 field 가 없다.
	Retained map[int32]RetainedKeyFacts
}

// RetainedKeyFacts 는 옛 Contract key 에서 읽는 전부다.
type RetainedKeyFacts struct {
	// PublishedAt 은 그 key 의 게시 시각이다. 모르면 zero.
	PublishedAt time.Time
}

// PublishedFacts 는 현행 Contract key 에 실제로 게시된 사실이다.
type PublishedFacts struct {
	// Broken 은 key 가 있으나 현행 형식으로 해석할 수 없다는 뜻이다. "없음" 과 구분한다.
	// true 면 아래 값들은 비어 있고 gate 는 Closed 다.
	Broken bool
	// Generation 은 그 key 의 desiredGeneration 이다. 다음 번호 계산의 기준이다.
	Generation int64
	// Hosts 는 게시된 backend 순서 그대로다. 정렬하지 않는다.
	Hosts []string
	Port  int32
	Mode  Mode
	// ServerTLSMode 는 게시물 settings 의 server_tls_sslmode 실효 값이다. override 와 사용자 설정을 구분하지 않는다.
	ServerTLSMode string
	// SkipReloadAfter 는 현행 Desired 의 skipReloadAfterGeneration 이다. 번호 비교에서 생략하지 않는다.
	SkipReloadAfter int64
	// SettingsDigest 는 이 게시물에서 host·port 를 뺀 부분의 요약이다. GroupFacts.SpecSettingsDigest 와 짝이다.
	SettingsDigest string
	// PublishedAt 은 이 key 의 게시 시각이다. 모르면 zero 이고, 그러면 그 그룹의 Pod 회수를 건너뛴다.
	PublishedAt time.Time
}

// DeploymentFacts 는 그룹 Deployment 의 실제 rollout 상태다.
type DeploymentFacts struct {
	// AgentImage 는 Agent sidecar container 가 지정한 image, AgentInitImage 는 init container 가 지정한 image 다.
	// 두 값이 갈릴 수 있으므로 함께 읽는다. 교체 수렴은 둘이 모두 목표 image 일 때다.
	AgentImage     string
	AgentInitImage string
	// AgentConfigHash 는 Pod template 에 붙은 Agent 구성 요약 annotation 값이다.
	// image·pullPolicy·command·args·env·volumeMounts·resources 를 담고 Desired 내용은 담지 않는다.
	// 이 값이 바뀌면 template 이 바뀌어 Deployment 가 Pod 를 교체한다. 없으면 빈 값이다.
	AgentConfigHash string
	// Replicas 는 원하는 수, 아래 셋은 갱신·Ready·사용 가능 수다.
	Replicas          int32
	UpdatedReplicas   int32
	ReadyReplicas     int32
	AvailableReplicas int32
	// Generation·ObservedGeneration 은 controller 가 현재 template 을 봤는지다. 이것만으로 rollout 완료를 판단하지 않는다.
	Generation         int64
	ObservedGeneration int64
	// LatestRevision 은 현재 template 의 pod-template-hash 다. Pod 가 이 revision 소속인지로 옛 Pod 를 찾는다.
	LatestRevision string
	// OldRevisionDesired 는 옛 ReplicaSet 들의 desired replica 합이다. 0 이어야 옛 key 를 지울 수 있다.
	OldRevisionDesired int32
	// ImagePullFailing 은 ImagePullBackOff·ErrImagePull 이 보이는지다. 그 그룹에서 멈추고 완료로 표시하지 않는다.
	ImagePullFailing bool
}

// PodFacts 는 그룹 Pod 하나다.
type PodFacts struct {
	Name string
	// UID 는 삭제 순간에 다시 확인한다. 같은 이름으로 새로 생긴 Pod 를 지우지 않기 위해서다.
	UID       string
	CreatedAt time.Time
	Ready     bool
	// TrafficOff는 operator가 이 Pod를 Service에서 제외한 상태다.
	TrafficOff bool
	// Deleting 은 deletionTimestamp 가 있는지다. 삭제 중인 Pod 는 serving 집합에서 빼고, Agent 교체의
	// "옛 image Pod 가 없다" 판정에도 세지 않는다 — 종료 중인 Pod 는 다시 부팅하지 않는다(§5.11c 5.2).
	Deleting bool
	// Revision 은 이 Pod 의 pod-template-hash 다.
	Revision string
	// AgentImage 는 이 Pod 가 실제로 실행 중인 Agent image 다.
	AgentImage string
	AckState   AckState
	// AckGeneration·SelfResumed 는 AckState==AckOK 일 때만 뜻이 있다.
	AckGeneration int64
	SelfResumed   bool
}

// Receipt 는 Started 커밋의 재생 기록이다. 외부 효과 전에 status 에 먼저 커밋한다.
// Receipt 가 보존하는 것은 게시할 "내용" 이고, 번호는 매 tick 관측에서 다시 계산한다.
type Receipt struct {
	ContractVersion int32
	// Generation 은 이 tick 에 게시할 desiredGeneration 이다. 관측이 앞서 있으면 내용을 그대로 두고 번호만 다시 매긴다.
	Generation int64
	// Hosts 는 재생할 backend 순서 그대로다.
	Hosts []string
	Port  int32
	Mode  Mode
	// ServerTLSMode 는 임시 TLS override 다. 없으면 빈 값이고 그때는 사용자 설정을 그대로 쓴다.
	ServerTLSMode string
	// SkipReloadAfter 는 같은 Contract 에서 이 세대까지 init 렌더가 끝났으면 새 Pod 의 첫 RELOAD 를 생략할 수 있다는 기준이다.
	SkipReloadAfter int64
	// ConvergedGeneration 은 그 그룹의 Pod Ack 가 수렴했다고 확인한 desiredGeneration 이다. 확인 전이면 0.
	ConvergedGeneration int64
}

// Cursor 는 여러 tick 에 걸친 전환 하나의 위치다. 전환이 끝나도 종착 기록으로 남고, 다음 전환이 열릴 때 교체된다.
type Cursor struct {
	Transition TransitionKind
	Phase      Phase
	Step       Step
	// Since 는 현재 (phase, step) 이 시작된 시각, OpenedAt 은 전환이 열린 시각이다.
	// writerChangeTimeout 은 Since 부터, switchTimeout 은 OpenedAt 부터 잰다.
	// 예외 하나: Blue/Green 의 Switch/Done 은 Since 를 바꾸지 않는다 — switchResumeTimeout 을 PAUSE 를 게시한
	// Switch/Started 부터 재기 위해서다(§5.11b 6).
	// cursor 의 네 시각(Since·OpenedAt·EndedAt·WriterChangePayload.RefreshAfter)은 status 저장 정밀도(초)로 올림한 값이다.
	Since    time.Time
	OpenedAt time.Time
	// EndedAt 이 zero 면 진행 중이다.
	EndedAt time.Time
	Exit    Exit
	// 전환 종류에 맞는 payload 하나만 채운다.
	Writer    *WriterChangePayload
	BlueGreen *BlueGreenPayload
}

// Active 는 끝나지 않은 전환인지다. nil 수신자를 허용해 호출한 쪽이 nil 검사를 반복하지 않게 한다.
func (c *Cursor) Active() bool { return c != nil && c.EndedAt.IsZero() }

// WriterChangePayload 는 writer failover 창의 재생 정보다.
type WriterChangePayload struct {
	// NewWriter·OldWriter 는 host 이름이다(server_id 가 아니다). 게시한 값과 직접 비교하기 때문이다.
	NewWriter string
	OldWriter string
	// Published 는 그룹별 Receipt 다. writer 그룹과 reader 그룹이 다른 tick 에 게시될 수 있어 그룹마다 하나씩 둔다.
	Published map[PgBouncerGroup]Receipt
	// RefreshAfter 는 이전 writer 가 성공한 discovery 목록에서 처음 사라진 것을 본 시각이다.
	// RDS Refresh 요청의 하한이고 Switch/Done 의 Since 가 아니다. 한 번 정하면 이 창 안에서 다시 밀지 않는다.
	// zero 면 아직 부재를 본 적이 없다.
	RefreshAfter time.Time
	// RefreshResolved 는 그 하한 뒤에 시작한 RDS 성공을 이미 채택했다는 표시다.
	// 채택한 결과가 인스턴스를 available 로 보여 주면 삭제 근거가 아니므로, After 를 밀거나 다시 요청하지 않고
	// 원래 30초 만료를 기다린다. 이 표시가 없으면 매 tick 같은 요청을 반복한다.
	RefreshResolved bool
}

// BlueGreenPayload 는 Blue/Green 전환의 신원과 게시 의무다.
type BlueGreenPayload struct {
	// DeploymentIdentifier 는 RDS 만 만드는 배포 ID 다. 이 값이 다른 관측은 다른 배포다.
	DeploymentIdentifier string
	// SourceStart는 이 cursor의 deployment가 사용하는 blue 시작 기준 전체다.
	// Collect가 후속 deployment로 바뀌어도 활성 전환의 기준은 잃지 않는다.
	// 없으면 nil이다. 번호만으로 과거 topology와 IP를 복원했다고 가정하지 않는다.
	SourceStart *StartGeneration
	// target 좌표. Port 는 source 의 port 를 재사용하지 않고 metadata 또는 RDS 가 준 값이다.
	TargetWriterEndpoint string
	TargetReaderEndpoint string
	TargetPort           int32
	TargetReaders        []string
	// OneShot은 실제로 선택한 모드에 PAUSE가 없는 경로다. green 개방뿐 아니라 suspend=false일 때도 참이다.
	OneShot bool
	// TargetIPPublished 는 1차 전환(target IP)의 그룹별 Receipt, Published 는 2차 전환(표준 이름)의 Receipt 다.
	TargetIPPublished map[PgBouncerGroup]Receipt
	Published         map[PgBouncerGroup]Receipt
	// Basis 는 Confirm·Suspect 를 연 근거의 문자열이다. 표시에 쓰고, 판단에도 하나 쓴다 — 함수 없이(Suspect) 연
	// 전환만 게시 뒤 실패를 RDS·monitor 근거로 따로 본다(§5.11b 7.1). 그 두 값은 bluegreen.go 의 상수다.
	Basis string
	// ResumeObligation 은 PAUSE 가 실행됐을 가능성이 있어 종료 경로에서도 RESUME 을 먼저 게시해야 하는지다.
	ResumeObligation bool
	// LastTargetStatus 는 From==target 인 metadata 결과에서 마지막으로 본 전환 단계다.
	// 단계 후퇴 판정에 직전 값이 필요한데 metadata cache 에는 최신 결과만 남으므로 여기 내구화한다.
	// From==target 인 tick 에만 갱신한다. source 로 내려온 결과와 비교하면 후퇴로 오인한다.
	LastTargetStatus observation.SwitchStatus
}

// Collect 는 전환 cursor 가 끝나도 남아야 하거나, 재시작 직후 같은 의미로 다시 관측할 수 없는 값이다.
type Collect struct {
	// BlueGreen 은 현재 관측 중인 배포 묶음이다. 배포가 사라진 것을 확인하면 지운다.
	BlueGreen *BlueGreenCollect
	// LastDeployment 는 이미 끝낸 배포 식별자 표시다. 현재 묶음의 신원을 대신하지 않는다.
	LastDeployment string
	// AgentApproval 은 마지막으로 처리한 허가 edge 의 결과다. 완료 뒤에도 남겨 같은 ID 를 다시 승인하지 않는다.
	AgentApproval *AgentApproval
	// AgentRollout 은 승인된 교체의 통행 권한이다. 진행률이 아니다. 대상 그룹이 모두 수렴하면 지운다.
	// 대상 단위는 그룹이고 순서는 CutoverOrder 다 — smart 는 reader 그룹을 키 정렬로 돌고 마지막에 writer 로 가며,
	// rollout 도 같은 목록을 그룹 단위로 적용한다(D-86).
	AgentRollout *AgentRollout
}

// BlueGreenCollect 는 배포 식별자와 두 lane 의 관측 기준을 한 덩어리로 둔다. 다른 배포의 좌표와 섞이지 않게 하는 묶음이다.
type BlueGreenCollect struct {
	DeploymentIdentifier string
	Source               LaneCollect
	Target               TargetLaneCollect
}

// LaneCollect 는 source lane 의 연결 정보와 start baseline 이다.
type LaneCollect struct {
	WriterEndpoint string
	ReaderEndpoint string
	// Start 는 그 lane 이 처음 완성한 topology·member IP 묶음 전체다. 번호만 남기면 복구할 수 없다.
	// 없으면 nil 이고, 그러면 다음 성공 회차가 새 start 를 만든다.
	Start *StartGeneration
}

// TargetLaneCollect 는 target lane 의 연결 정보·port·member 와 start baseline 이다.
type TargetLaneCollect struct {
	WriterEndpoint string
	ReaderEndpoint string
	// Port 는 metadata 함수나 RDS 가 준 target port 다. source 의 port 를 재사용하지 않는다.
	Port int32
	// Members 는 target 구성원 이름이다.
	Members []string
	Start   *StartGeneration
}

// StartGeneration 은 CR status 에 내구화하는 start baseline 이다.
// 전환 전 기준은 이미 바뀌었으므로 다시 관측해 만들 수 없다. 그래서 이 값만 CR 에 남긴다.
// observation.Generation 에서 복구에 필요한 부분만 옮기고, 원본 SQL 행·CPU·LSN 같은 표시값은 넣지 않는다.
type StartGeneration struct {
	// Number 는 그 lane 의 generation 번호, ObservedAt 은 실제로 관측한 시각이다.
	// 되살릴 때 ObservedAt 을 현재 시각으로 바꾸지 않는다. 바꾸면 낡은 사실이 계속 Fresh 해 보인다.
	Number     int64
	ObservedAt time.Time
	// Writer·Readers·Endpoints 는 그 회차의 topology 다. Endpoints 는 server_id → instance endpoint 이름이다.
	Writer    string
	Readers   []string
	Endpoints map[string]string
	// MemberIPs 는 같은 회차에 resolve 에 성공한 hostname → IP 다. 실패한 hostname 은 넣지 않는다.
	MemberIPs map[string]string
	// Port 는 그 회차의 instance port 다.
	Port int32
}

// AgentApproval 은 한 번 발생한 허가 edge 의 결과다.
type AgentApproval struct {
	ID         string
	Source     string
	OccurredAt time.Time
	Outcome    ApprovalOutcome
	// Reason 은 거절일 때 ReasonPolicyNone·ReasonRolloutInProgress·ReasonTopologyActive 중 하나다.
	Reason string
}

// AgentRollout 은 승인된 교체의 통행 권한과 목표다. 첫 승인 커밋은 ApprovalID·Policy·SpecImageAtApproval 만 담고,
// Image·TargetContract·CutoverDesired 는 근거가 준비된 뒤 같은 기록에 채운다.
type AgentRollout struct {
	ApprovalID string
	// Policy 와 SpecImageAtApproval 은 승인 당시 값이다. 진행 중 spec 이 바뀌어도 이 값을 바꾸지 않는다.
	Policy              UpgradePolicy
	SpecImageAtApproval string
	// Image 는 확정한 목표 image, TargetContract 는 목표 Contract 다.
	Image          string
	TargetContract int32
	// CutoverDesired는 기존 key의 세대와 내용을 유지하고 새 key만 세대 1로 시작한다.
	CutoverDesired map[PgBouncerGroup]Publication
	// CutoverOpaque는 승인된 원문이 있지만 이 Manager가 해석할 수 없는 상태다.
	// 아직 목표를 고정하지 않은 일반 교체와 구별한다.
	CutoverOpaque bool
}

// Publication 은 그룹 하나의 게시 의도다. Desired 가 아니다 — control 은 사용자 설정과 파일 렌더를 모른다.
// apply 가 같은 tick 의 렌더 입력과 합쳐 Desired 를 만든다.
type Publication struct {
	ContractVersion int32
	// Generation 은 이 tick 에 게시할 desiredGeneration 이다. 항상 1 이상이다. 0 은 만들지 않는다.
	Generation int64
	// Hosts 는 control 이 정한 순서 그대로다. apply 와 Agent 가 다시 정렬하지 않는다. 빈 게시는 만들지 않는다.
	Hosts           []string
	Port            int32
	Mode            Mode
	ServerTLSMode   string
	SkipReloadAfter int64
	// ReuseCurrent 는 apply 가 이번 spec 으로 렌더하지 않고 현행 key 의 내용에 Generation 과 Mode 만 바꿔 쓰라는 뜻이다.
	// gate 가 spec 거부로 닫힌 tick 의 Blue/Green RESUME 세대에만 참이다(§5.11 5단계) — 거부된 설정을 내보내지 않는다.
	// 현행 key 가 없거나 해석할 수 없으면 apply 는 쓰지 않는다. Hosts·Port·ServerTLSMode 는 Receipt 기록용이다.
	ReuseCurrent bool
}

// Gate 는 이번 tick 의 외부 효과 범위와 그 이유다. 이유는 report 에 남는다.
type Gate struct {
	State GateState
	// Reasons 는 무엇이 막혔는지 사람이 읽는 문장이다. Open 이어도 대기 사유가 있을 수 있다.
	Reasons []string
}

// CutoverAction 은 Contract clean cutover 의 key 수명 효과다. 두 값은 서로 다른 tick 의 일이다.
type CutoverAction struct {
	// AddCurrentKey 는 현행 Contract key 를 desiredGeneration=1 로 추가한다. 옛 key 는 그대로 둔다.
	AddCurrentKey bool
	// RemoveOldKeys 는 옛 Contract key 를 지운다. 그 그룹의 수렴을 확인한 뒤에만 true 다.
	RemoveOldKeys bool
}

// PodRef 는 회수 대상 Pod 다. 이름만으로 지우지 않고 삭제 순간의 UID 가 같을 때만 지운다.
type PodRef struct {
	Name string
	UID  string
}

// Condition 은 status.conditions 한 줄이다. lastTransitionTime·observedGeneration 은 runtime 이 채운다.
type Condition struct {
	Type   string
	Status bool
	Reason string
	// Message 는 사람이 읽는 보충이다. SpecRejected 면 거부 이유 전체가 들어간다.
	Message string
}

// Report 는 사람이 읽는 현재 사실이다. 다음 tick 의 판단 입력이 아니다.
// 이 타입은 CR status 로 그대로 나가는 모양이라 그룹 map 의 key 에 문자열(g.String())을 쓴다.
// 판단 map(Evidence·Decision)은 PgBouncerGroup key 를 그대로 두고, Decide 의 status 단계가 이 경계를 한 번만 넘는다.
// 두 표현을 섞으면 같은 그룹이 두 항목으로 갈린다.
type Report struct {
	// Writer 는 현재 writer 의 host 다.
	Writer string
	// Groups 는 그룹별 보고다. 단일 reader 목록(report.readers)을 폐기하고 이 map 하나로 바꾼다.
	// key 는 g.String() 이다 — writer · reader · reader-analytics.
	Groups map[string]GroupReport
	// Published 는 그룹별 실제 게시 내용이다. 현행 key 와 보존 key 를 구분해 보여 준다. key 는 g.String() 이다.
	Published map[string]PublishedReport
	// Health 는 lane 별 instance 표시 상태다. 밖의 key 는 관측 lane(source·target)이고 그룹과 다른 축이다.
	// target key 가 없으면 Blue/Green 전환이 없다는 뜻이다.
	Health map[observation.Lane]map[string]HealthLabel
	// AckedPods 는 현행 (Contract, appliedGeneration) 에 수렴한 그룹별 Pod 이름이다. key 는 g.String() 이다.
	AckedPods map[string][]string
	Gate      GateState
	// Metadata 는 RDS 에서 본 사실의 표시용 요약이다. 성공한 RDS 결과가 없으면 nil.
	Metadata *MetadataReport
	// SelfResumed 는 Agent 안전망이 RESUME 한 Pod 이름이다.
	SelfResumed []string
	// LastObserved 는 이 표시를 만든 tick 의 시각이다.
	LastObserved time.Time
}

// GroupReport 는 그룹 하나의 표시다. 역할·이름·zone·host 목록·traffic 값과 그 사유·자원 이름을 남긴다.
// CRD status 의 field 이름은 role·name·zone·hosts·traffic·trafficReason·deployment·service 다 — 이 여덟 개를 넘기지 않는다.
type GroupReport struct {
	// Role·Name 은 map key(g.String())를 되돌린 신원이다. key 가 문자열이라 사람이 읽기 위해 여기에도 남긴다.
	Role Role
	Name string
	// Zone 은 이 그룹이 고정한 AZ 이름이다. zone 을 쓰지 않는 그룹(writer·기본 reader)은 빈 값이다(D-89).
	Zone string
	// Hosts 는 이 그룹의 게시 목록을 순서 그대로 옮긴 것이다. 게시가 없으면 빈 목록이다.
	Hosts []string
	// Traffic 은 이 그룹에 지금 적용된 traffic 게이트 값이고, TrafficReason 은 그 값의 사유다.
	// 도달성 문제와 추가 reader 그룹에 writer가 남은 경우를 구분한다(D-93).
	Traffic       bool
	TrafficReason string
	// Deployment·Service 는 이 그룹의 자원 이름이다. 둘 다 GroupName(cr, g) 다 — 기본 reader 그룹은
	// 대표 Service 와 이름이 같지만 객체 종류가 달라 충돌이 아니다(D-98).
	Deployment string
	Service    string
}

// PublishedReport 는 그룹 하나의 게시 표시다.
type PublishedReport struct {
	ContractVersion int32
	Generation      int64
	Hosts           []string
	// RetainedContracts 는 cutover 중 보존하는 옛 Contract 버전이다.
	RetainedContracts []int32
}

// MetadataReport 는 RDS cluster·instance·Blue/Green 사실의 표시용 요약이다.
type MetadataReport struct {
	// ClusterStatus 는 RDS cluster 상태 문자열이다(소문자).
	ClusterStatus string
	Instances     []InstanceReport
	// BlueGreenDeployment·BlueGreenStatus 는 배포 식별자와 배포 상태(대문자)다.
	BlueGreenDeployment string
	BlueGreenStatus     string
}

// InstanceReport 는 RDS instance 하나의 표시다. IsWriter 는 RDS 의 표시일 뿐 writer 판정이 아니다.
type InstanceReport struct {
	Name     string
	Status   string
	IsWriter bool
}

// StatusOut 은 한 status 요청으로 함께 쓰는 네 갈래다. 나눠 쓰면 한쪽만 남은 상태로 재시작할 수 있다.
type StatusOut struct {
	Transition *Cursor
	Collect    Collect
	Report     Report
	Conditions []Condition
}

// Decision 은 한 tick 의 최종 결과다.
type Decision struct {
	// Workload 는 이번 tick 에 Deployment·Service·PDB 를 병합 결과로 맞춰도 되는지다.
	Workload bool
	// AgentImage 는 image 변경 권한을 받은 그룹과 그 image 다. 맵에 없는 그룹은 현재 image 를 보존한다.
	AgentImage map[PgBouncerGroup]string
	// Cutover 는 그룹별 Contract key 수명 효과다.
	Cutover map[PgBouncerGroup]CutoverAction
	// Reclaim 은 회수할 Pod 다. UID 가 같을 때만 지운다.
	Reclaim []PodRef
	// Publish 는 그룹별 게시 의도다. 그룹이 없으면 그 ConfigMap 을 건드리지 않는다.
	// "근거가 없어 게시하지 않음" 과 "빈 주소 목록을 게시함" 을 같은 모양으로 만들지 않는다.
	Publish map[PgBouncerGroup]Publication
	// Traffic 은 그룹별 traffic 게이트 적용 값이다. 값이 바뀐 그룹의 살아 있는 Pod 만 patch 하고,
	// pod template 의 LabelTraffic 은 언제나 "true" 로 둔다(D-92). template 을 바꾸면 새 ReplicaSet 이 생겨
	// Pod 가 전부 교체되고, 회복할 때도 교체되므로 오르내리면 롤아웃이 반복된다.
	// 항목이 없는 그룹의 Pod label 은 건드리지 않는다. writer 그룹은 여기에 넣지 않는다.
	Traffic map[PgBouncerGroup]bool
	Status  StatusOut
	// Observation 은 status 커밋이 성공한 뒤 Coordinator 에 넘길 계획이다. Credentials 는 비어 있다.
	Observation observation.ObservationPlan
	// RefreshRDS 는 "이 시각 뒤에 시작한 RDS 회차가 필요하다" 는 요청이다. zero 면 요청이 없다.
	RefreshRDS time.Time
	// HoldGroupCreate 는 이번 tick 에 새 그룹의 객체를 만들지 말라는 뜻이다(D-97).
	// 활성 cursor 나 Agent 교체 승인이 진행 중일 때 참이고, 기존 그룹의 관측·게시·Ack 의무는 그대로 둔다.
	// 그룹 목록은 담지 않는다 — 새 그룹인지는 apply 가 그 그룹의 Deployment 유무로 판정한다.
	HoldGroupCreate bool
	Gate            Gate
	// NextTick 은 다음 판단까지 기다릴 시간이다. runtime 은 이유를 해석하지 않고 그대로 예약한다.
	NextTick time.Duration
	// ReaderRecovery는 다음 tick까지 복구 판정을 기다릴 source reader 주소다.
	ReaderRecovery map[string]bool
	// Approval 은 latch 처리다.
	Approval ApprovalAction
}
