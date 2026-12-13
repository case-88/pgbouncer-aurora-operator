// §5.6 · internal/contract · Manager 와 Agent 사이의 wire 계약
//
// 현행 Contract 버전 하나의 Desired·Ack 형식과 ConfigMap key, Pod annotation 이름을 정한다. 표준 라이브러리만 쓴다.
// 같은 버전에서 field 집합·의미·적용 순서는 바뀌지 않는다. 모르는 field 를 무시하거나 옛 형식을 정규화하는 호환 규칙은 없다.
// field 를 더하거나 빼거나 뜻을 바꾸면 Version 을 올린다.
package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// Version 은 이 바이너리가 이해하고 발행하는 유일한 Contract 버전이다.
const Version int32 = 1

// Key 는 역할 ConfigMap 의 data key 다. Agent 는 자기 Version 의 key 하나만 읽는다.
func Key(version int32) string { return fmt.Sprintf("desired.v%d.json", version) }

// CurrentKey 는 Key(Version) 이다.
var CurrentKey = Key(Version)

// Role 은 writer 또는 reader 다.
type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

// ApplyMode 는 Agent 가 파일과 PgBouncer 명령을 적용하는 순서다. 닫힌 값이다. control 과 agent 가 같은 값을 쓴다.
type ApplyMode string

const (
	// ApplyReload: 파일 교체 → RELOAD. 이 세대에서 끝난다.
	ApplyReload ApplyMode = "reload"
	// ApplyReloadKill: 파일 교체 → RELOAD → KILL_CLIENT sweep.
	ApplyReloadKill ApplyMode = "reloadKill"
	// ApplyPauseReloadResume: 파일 교체 → PAUSE 시작 → RELOAD. 열림 판단 뒤 별도 resume 세대가 닫는다.
	ApplyPauseReloadResume ApplyMode = "pauseReloadResume"
	// ApplyPauseReloadKillResume: 파일 교체 → PAUSE 시작 → RELOAD → sweep. 별도 resume 세대가 닫는다.
	ApplyPauseReloadKillResume ApplyMode = "pauseReloadKillResume"
	// ApplyResume: 파일을 바꾸지 않고 RESUME. pause 계열 세대를 닫는다.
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

// Desired 는 Manager 가 한 역할의 PgBouncer 를 수렴시킬 최종 상태다. 이전 게시물과의 차이를 Agent 가 해석하지 않도록 전부 싣는다.
// 시간 제한과 Secret 값은 없다.
type Desired struct {
	ContractVersion   int32 `json:"contractVersion"`
	DesiredGeneration int64 `json:"desiredGeneration"`
	Role              Role  `json:"role"`
	// BackendHosts 는 Manager 가 정한 순서 그대로다. 정렬하지 않는다.
	BackendHosts []string  `json:"backendHosts"`
	BackendPort  int32     `json:"backendPort"`
	ApplyMode    ApplyMode `json:"applyMode"`
	// SkipReloadAfterGeneration 은 0 이면 생략 없음. 같은 Contract 의 같은 Pod 가 이 세대를 실제로 적용했고 두 파일이 모두 같을 때만 RELOAD 를 건너뛴다.
	SkipReloadAfterGeneration int64 `json:"skipReloadAfterGeneration"`
	// Settings 는 TLS override 까지 반영한 [pgbouncer] 최종 사용자 설정이다. operator 고정값은 Agent 가 넣는다.
	Settings  map[string]string            `json:"settings"`
	Databases map[string]map[string]string `json:"databases"`
	Users     map[string]map[string]string `json:"users"`
}

// Encode 는 Desired 를 ConfigMap 에 넣을 바이트로 만든다. encoding/json 은 map key 를 정렬하므로 같은 값은 같은 바이트다.
// nil map 은 빈 map 으로 쓴다(null 이 아니라 {}).
func Encode(d Desired) ([]byte, error) {
	if err := validate(d); err != nil {
		return nil, err
	}
	if d.Settings == nil {
		d.Settings = map[string]string{}
	}
	if d.Databases == nil {
		d.Databases = map[string]map[string]string{}
	}
	if d.Users == nil {
		d.Users = map[string]map[string]string{}
	}
	if d.BackendHosts == nil {
		d.BackendHosts = []string{}
	}
	return json.Marshal(d)
}

// ErrVersion 은 payload 의 contractVersion 이 이 바이너리의 Version 과 다르다는 뜻이다. Agent 는 errors.Is 로 이 오류를 구분해
// "옛 key 의 게시물" 과 "깨진 게시물" 을 다르게 기록한다.
var ErrVersion = errors.New("contract: version mismatch")

// Decode 는 정확 일치로 읽는다. 모르는 field, 다른 버전, 빠진 필수값은 모두 error 다.
func Decode(b []byte) (Desired, error) {
	var d Desired
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return Desired{}, fmt.Errorf("contract: decode: %w", err)
	}
	if dec.More() {
		return Desired{}, errors.New("contract: decode: trailing data")
	}
	if d.ContractVersion != Version {
		return Desired{}, fmt.Errorf("%w: got v%d, this binary is v%d", ErrVersion, d.ContractVersion, Version)
	}
	if err := validate(d); err != nil {
		return Desired{}, err
	}
	return d, nil
}

func validate(d Desired) error {
	var errs []error
	if d.ContractVersion != Version {
		errs = append(errs, fmt.Errorf("%w: v%d", ErrVersion, d.ContractVersion))
	}
	if d.DesiredGeneration < 1 {
		errs = append(errs, fmt.Errorf("contract: desiredGeneration 은 1 이상이어야 한다: %d", d.DesiredGeneration))
	}
	if d.Role != RoleWriter && d.Role != RoleReader {
		errs = append(errs, fmt.Errorf("contract: role 은 writer 또는 reader 여야 한다: %q", d.Role))
	}
	if !d.ApplyMode.Valid() {
		errs = append(errs, fmt.Errorf("contract: applyMode 가 닫힌 값 밖이다: %q", d.ApplyMode))
	}
	if d.BackendPort < 1 || d.BackendPort > 65535 {
		errs = append(errs, fmt.Errorf("contract: backendPort 는 1~65535 여야 한다: %d", d.BackendPort))
	}
	for i, h := range d.BackendHosts {
		if h == "" {
			errs = append(errs, fmt.Errorf("contract: backendHosts[%d] 가 비어 있다", i))
		}
	}
	if d.SkipReloadAfterGeneration < 0 {
		errs = append(errs, fmt.Errorf("contract: skipReloadAfterGeneration 은 0 이상이어야 한다: %d", d.SkipReloadAfterGeneration))
	}
	return errors.Join(errs...)
}

// Ack 는 한 Pod 가 어느 Contract 의 어느 세대의 필수 적용을 끝냈는지 알리는 영수증이다. Pod annotation 에 쓴다.
type Ack struct {
	ContractVersion   int32 `json:"contractVersion"`
	AppliedGeneration int64 `json:"appliedGeneration"`
	// SelfResumed 는 Manager 부재 중 Agent 가 스스로 RESUME 했다는 이력이다.
	SelfResumed bool `json:"selfResumed"`
}

// EncodeAck 는 annotation 값이다.
func EncodeAck(a Ack) (string, error) {
	if a.ContractVersion != Version {
		return "", fmt.Errorf("%w: v%d", ErrVersion, a.ContractVersion)
	}
	if a.AppliedGeneration < 1 {
		return "", fmt.Errorf("contract: appliedGeneration 은 1 이상이어야 한다: %d", a.AppliedGeneration)
	}
	b, err := json.Marshal(a)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DecodeAck 는 annotation 값을 읽는다. 다른 버전이면 ErrVersion 이다. Manager 는 그 Pod 를 "계약을 확인할 수 없는 Pod" 로 본다.
func DecodeAck(s string) (Ack, error) {
	var a Ack
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return Ack{}, fmt.Errorf("contract: decode ack: %w", err)
	}
	if a.ContractVersion != Version {
		return Ack{}, fmt.Errorf("%w: got v%d, this binary is v%d", ErrVersion, a.ContractVersion, Version)
	}
	if a.AppliedGeneration < 1 {
		return Ack{}, fmt.Errorf("contract: appliedGeneration 은 1 이상이어야 한다: %d", a.AppliedGeneration)
	}
	return a, nil
}
