package apply

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// Desired 는 그룹 하나의 게시 후보다. generation 은 부르는 쪽이 이미 정한 값이다.
func Desired(in RenderInput, g control.PgBouncerGroup, pub control.Publication, generation int64) (contract.Desired, error) {
	gi, ok := in.Groups[g]
	if !ok {
		return contract.Desired{}, fmt.Errorf("apply: no render input for group %s", g)
	}
	cfg := gi.Config.Clone() // 원본을 건드리지 않는다. 아래에서 settings 를 덮기 때문이다
	if cfg.Settings == nil {
		// Clone 은 nil map 을 nil 로 돌려준다. 아래 대입이 nil map 이면 panic 이므로 먼저 만든다.
		cfg.Settings = pgbouncer.Section{}
	}
	if pub.ServerTLSMode != "" {
		cfg.Settings["server_tls_sslmode"] = pub.ServerTLSMode
	}
	d := contract.Desired{
		ContractVersion:           pub.ContractVersion,
		DesiredGeneration:         generation,
		Group:                     g.String(),                          // 자원 이름·status key 와 같은 값이다(계약 7장)
		Role:                      contract.Role(g.Role),               // 역할 의무는 역할 값이 나른다
		BackendHosts:              append([]string(nil), pub.Hosts...), // 순서를 그대로 옮긴다
		BackendPort:               pub.Port,
		ApplyMode:                 contract.ApplyMode(pub.Mode),
		SkipReloadAfterGeneration: pub.SkipReloadAfter,
		Settings:                  map[string]string(cfg.Settings),
		Databases:                 toStringMaps(cfg.Databases),
		Users:                     toStringMaps(cfg.Users),
	}
	if d.ContractVersion == 0 {
		d.ContractVersion = in.ContractVersion
	}
	return d, nil
}

// toStringMaps 는 이미 복사된 항목 map 을 wire 타입으로 바꾼다. Section 은 map[string]string 이라 복사가 없다.
func toStringMaps(m map[string]pgbouncer.Section) map[string]map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]map[string]string, len(m))
	for k, v := range m {
		out[k] = map[string]string(v)
	}
	return out
}

// SameContent 는 generation 을 뺀 내용이 같은지다. 두 값을 같은 유효 generation 1 로 맞춰 Encode 바이트를 비교한다.
// 0 으로 맞추면 Encode 가 거부해 비교가 언제나 false 가 되고, 내용이 그대로인 tick 마다 다시 쓴다.
func SameContent(a, b contract.Desired) bool {
	a.DesiredGeneration, b.DesiredGeneration = 1, 1
	ab, err := contract.Encode(a)
	if err != nil {
		return false
	}
	bb, err := contract.Encode(b)
	if err != nil {
		return false
	}
	return bytes.Equal(ab, bb)
}

// digestBody 는 Desired 에서 topology(host·port)와 generation 을 뺀 부분이다(D-55).
type digestBody struct {
	ContractVersion           int32                        `json:"contractVersion"`
	Group                     string                       `json:"group"`
	Role                      contract.Role                `json:"role"`
	ApplyMode                 contract.ApplyMode           `json:"applyMode"`
	SkipReloadAfterGeneration int64                        `json:"skipReloadAfterGeneration"`
	Settings                  map[string]string            `json:"settings"`
	Databases                 map[string]map[string]string `json:"databases"`
	Users                     map[string]map[string]string `json:"users"`
}

// SettingsDigest 는 Desired 에서 topology 가 아닌 부분의 요약이다. encoding/json 이 map key 를 정렬하므로 결정적이다.
func SettingsDigest(d contract.Desired) string {
	b, err := json.Marshal(digestBody{
		ContractVersion:           d.ContractVersion,
		Group:                     d.Group,
		Role:                      d.Role,
		ApplyMode:                 d.ApplyMode,
		SkipReloadAfterGeneration: d.SkipReloadAfterGeneration,
		Settings:                  nonNil(d.Settings),
		Databases:                 nonNilItems(d.Databases),
		Users:                     nonNilItems(d.Users),
	})
	if err != nil {
		// map[string]string 뿐인 값이라 실패할 수 없다. 만약 실패하면 빈 요약이 "현행 없음" 과 같게 보이지 않도록 표시한다.
		return "invalid"
	}
	return SHA(b)
}

// nonNil·nonNilItems 는 contract.Encode 와 같은 정규화다. nil 과 빈 map 은 wire 에서 같은 {} 이므로
// 요약도 같아야 한다. 다르면 Decode 한 현행 key 와 후보의 요약이 늘 어긋나 SettingsChanged 가 참으로 굳는다.
func nonNil(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func nonNilItems(m map[string]map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string, len(m))
	for k, v := range m {
		out[k] = nonNil(v)
	}
	return out
}

// SHA 는 바이트의 SHA-256 앞 8바이트를 16진수로 적는다. annotation 과 로그용이다.
func SHA(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// PlanPublish 는 실제 key 와 후보를 비교해 쓸지 정한다. 번호는 control 이 정하고 apply 는 번호를 만들지 않는다(D-55).
// current 는 그룹 ConfigMap 의 현행 key(contract.CurrentKey) 바이트다. nil 이면 "현행 없음" 이다.
// pub.ReuseCurrent 면 이번 RenderInput 으로 렌더하지 않는다. 현행 key 의 내용에 desiredGeneration 과 applyMode 만 바꾼
// 것이 후보다 — spec 이 거부된 tick 의 RESUME 이 거부된 설정을 함께 내보내지 않게 하기 위해서다(§5.11 5단계).
// 그때 현행 key 가 없거나 해석할 수 없으면 이어 쓸 내용이 없으므로 쓰지 않는다.
func PlanPublish(in RenderInput, g control.PgBouncerGroup, pub control.Publication, current []byte) (write bool, d contract.Desired, err error) {
	if pub.Generation == 0 {
		return false, contract.Desired{}, fmt.Errorf("%w: generation is 0", ErrGenerationConflict)
	}
	var cur contract.Desired
	if pub.ReuseCurrent {
		if current == nil {
			return false, contract.Desired{}, nil
		}
		if cur, err = contract.Decode(current); err != nil {
			return false, contract.Desired{}, nil
		}
		d = cur
		d.DesiredGeneration, d.ApplyMode = pub.Generation, contract.ApplyMode(pub.Mode)
		return comparePublish(cur, d)
	}
	d, err = Desired(in, g, pub, pub.Generation)
	if err != nil {
		return false, contract.Desired{}, err
	}
	if current == nil {
		return true, d, nil
	}
	if cur, err = contract.Decode(current); err != nil {
		return true, d, nil // 깨진 현행 key 는 새 게시로 덮는다
	}
	return comparePublish(cur, d)
}

// comparePublish 는 해석한 현행 key 와 후보를 견준다. 내용이 같으면 쓰지 않고, 다른데 번호가 앞서지 않으면 충돌이다.
func comparePublish(cur, d contract.Desired) (bool, contract.Desired, error) {
	if SameContent(cur, d) {
		return false, d, nil // 내용이 같으면 번호와 무관하게 쓰지 않는다
	}
	if d.DesiredGeneration <= cur.DesiredGeneration {
		return false, d, fmt.Errorf("%w: key has %d, receipt fixed %d", ErrGenerationConflict, cur.DesiredGeneration, d.DesiredGeneration)
	}
	return true, d, nil
}

// CutoverBytes 는 승인 기록에 고정할 cutover Desired 를 wire 바이트로 만든다. 번호는 control 이 정한 pub.Generation 이다 —
// 새로 더할 key 는 1, 현행 key 가 이미 있는 그룹은 그 key 의 번호다(§5.11c 6.4).
func CutoverBytes(in RenderInput, pubs map[control.PgBouncerGroup]control.Publication) (map[control.PgBouncerGroup][]byte, error) {
	out := make(map[control.PgBouncerGroup][]byte, len(pubs))
	for _, g := range control.SortedGroups(pubs) {
		d, err := Desired(in, g, pubs[g], pubs[g].Generation)
		if err != nil {
			return nil, err
		}
		b, err := contract.Encode(d)
		if err != nil {
			return nil, fmt.Errorf("apply: encode cutover desired for %s: %w", g, err)
		}
		out[g] = b
	}
	return out, nil
}
