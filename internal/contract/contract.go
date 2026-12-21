// §5.6 · wire 형식과 그 값

package contract

import (
	"errors"
	"strconv"
	"strings"
)

// Version 은 이 바이너리가 이해하고 발행하는 유일한 Contract 버전이다.
// 같은 버전에서 field 집합·의미·적용 순서는 바뀌지 않는다. 하나라도 바꾸면 이 숫자를 올린다.
const Version int32 = 2

// ErrVersion 은 payload 의 contractVersion 이 Version 과 다르다는 뜻이다.
// Decode·DecodeAck 가 %w 로 감싼다.
var ErrVersion = errors.New("contract: unsupported contract version")

// Key 는 그룹 ConfigMap 의 data key 다. ConfigMap 은 그룹마다 하나이므로 reader 그룹이 여럿이면
// 같은 key 를 쓰는 ConfigMap 도 여럿이다. Agent 는 자기 Version 의 key 하나만 읽고 다른 버전을 찾아보지 않는다.
func Key(version int32) string {
	return "desired.v" + itoa(version) + ".json"
}

// ParseKey 는 Key 의 역이다. Key(n) 이 그대로 되돌아오는 key 만 받으므로 부호·앞자리 0·0 이하를 거부한다.
func ParseKey(key string) (int32, bool) {
	rest, ok := strings.CutPrefix(key, "desired.v")
	if !ok {
		return 0, false
	}
	num, ok := strings.CutSuffix(rest, ".json")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(num, 10, 32)
	if err != nil || n < 1 || Key(int32(n)) != key {
		return 0, false
	}
	return int32(n), true
}

// CurrentKey 는 Key(Version) 이다.
var CurrentKey = Key(Version)

// Role 은 writer 또는 reader 다. 그룹이 지는 의무를 정한다.
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// ApplyMode 는 Agent 가 파일과 PgBouncer 명령을 적용하는 순서다. 닫힌 값이다.
type ApplyMode string

const (
	// ApplyReload: 파일 교체 → RELOAD. 이 세대에서 끝난다.
	ApplyReload ApplyMode = "reload"
	// ApplyReloadKill: 파일 교체 → RELOAD → KILL_CLIENT sweep.
	ApplyReloadKill ApplyMode = "reloadKill"
	// ApplyPauseReloadResume: 파일 교체 → PAUSE 시작 → RELOAD. 별도 resume 세대가 닫는다.
	ApplyPauseReloadResume ApplyMode = "pauseReloadResume"
	// ApplyPauseReloadKillResume: 위와 같고 sweep 이 붙는다.
	ApplyPauseReloadKillResume ApplyMode = "pauseReloadKillResume"
	// ApplyResume: 디스크가 이 세대 렌더와 다르면 파일 교체 → RELOAD 뒤 RESUME, 같으면 RESUME 만. pause 계열 세대를 닫는다.
	ApplyResume ApplyMode = "resume"
)

// Valid 는 닫힌 값 안에 있는지다.
func (m ApplyMode) Valid() bool {
	switch m {
	case ApplyReload, ApplyReloadKill, ApplyPauseReloadResume, ApplyPauseReloadKillResume, ApplyResume:
		return true
	}
	return false
}

// Pauses 는 이 세대가 PAUSE 를 시도하는 pause 계열인지다.
func (m ApplyMode) Pauses() bool {
	return m == ApplyPauseReloadResume || m == ApplyPauseReloadKillResume
}

// Kills 는 이 세대가 KILL_CLIENT sweep 을 하는지다.
func (m ApplyMode) Kills() bool {
	return m == ApplyReloadKill || m == ApplyPauseReloadKillResume
}

func (r Role) valid() bool {
	return r == RoleWriter || r == RoleReader
}

// Desired 는 Manager 가 PgBouncer 그룹 하나를 수렴시킬 최종 상태다.
// Agent 가 이전 게시물과의 차이를 해석해 목표를 추측하지 않도록 최종 host 와 설정을 전부 싣는다.
// 시간 제한과 Secret 값은 넣지 않는다.
type Desired struct {
	ContractVersion   int32 `json:"contractVersion"`
	DesiredGeneration int64 `json:"desiredGeneration"`
	Role              Role  `json:"role"`
	// Group 은 이 게시물이 대상으로 삼는 그룹 문자열이다. Role 은 의무, Group 은 설정 대상이다.
	Group string `json:"group"`
	// BackendHosts 는 Manager 가 정한 순서 그대로다. apply 와 Agent 가 다시 정렬하지 않는다.
	// reader 그룹은 빈 목록을 받을 수 있다. 그 그룹을 닫는다는 뜻이고, Agent 는 [databases] 항목 없이 렌더한다.
	BackendHosts []string  `json:"backendHosts"`
	BackendPort  int32     `json:"backendPort"`
	ApplyMode    ApplyMode `json:"applyMode"`
	// SkipReloadAfterGeneration 이 0 이면 생략 없음이다.
	SkipReloadAfterGeneration int64 `json:"skipReloadAfterGeneration"`
	// Settings 는 TLS override 까지 반영한 [pgbouncer] 최종 사용자 설정이다.
	// operator 고정값은 여기 없다. Agent 가 넣는다.
	Settings map[string]string `json:"settings"`
	// Databases·Users 는 [databases]·[users] 항목이다.
	Databases map[string]map[string]string `json:"databases"`
	Users     map[string]map[string]string `json:"users"`
}

// Ack 는 한 Pod 가 어느 Contract 의 어느 세대의 "필수 조각" 을 끝냈는지 알리는 영수증이다.
type Ack struct {
	ContractVersion   int32 `json:"contractVersion"`
	AppliedGeneration int64 `json:"appliedGeneration"`
	// SelfResumed 는 Manager 부재 중 Agent 가 스스로 RESUME 한 이력이다.
	SelfResumed bool `json:"selfResumed"`
}
