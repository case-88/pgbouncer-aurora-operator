// §5.12 · internal/apply · 역할별 Desired 렌더와 비교
//
// Publication(control) + RenderInput(병합 설정) → contract.Desired. 내용이 같으면 ConfigMap 을 다시 쓰지 않는다.
package apply

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// Desired 는 역할의 Desired 후보다. generation 은 이미 정한 값이다.
func Desired(in RenderInput, role control.Role, pub control.Publication, generation int64) (contract.Desired, error) {
	ri, ok := in.Roles[role]
	if !ok {
		return contract.Desired{}, fmt.Errorf("apply: no render input for role %s", role)
	}
	cfg := ri.Config.Clone()
	if cfg.Settings == nil {
		cfg.Settings = pgbouncer.Section{}
	}
	if pub.ServerTLSMode != "" {
		cfg.Settings["server_tls_sslmode"] = pub.ServerTLSMode
	}
	d := contract.Desired{
		ContractVersion: pub.ContractVersion, DesiredGeneration: generation, Role: contract.Role(role),
		BackendHosts: append([]string(nil), pub.Hosts...), BackendPort: pub.Port, ApplyMode: contract.ApplyMode(pub.Mode), SkipReloadAfterGeneration: pub.SkipReloadAfter,
		Settings: map[string]string(cfg.Settings), Databases: toStringMaps(cfg.Databases), Users: toStringMaps(cfg.Users),
	}
	if d.ContractVersion == 0 {
		d.ContractVersion = in.ContractVersion
	}
	return d, nil
}

func toStringMaps(m map[string]pgbouncer.Section) map[string]map[string]string {
	out := map[string]map[string]string{}
	for k, v := range m {
		out[k] = map[string]string(v)
	}
	return out
}

// SameContent 는 generation 을 뺀 내용이 같은지다. 비교 항목은 1차 표 그대로: Contract·Role, Hosts 와 순서, Port, Mode, SkipReloadAfter, Settings(TLS 반영), Databases, Users.
func SameContent(a, b contract.Desired) bool {
	// Encode 는 generation 0 을 거부하므로 둘을 같은 유효 값으로 맞춘 뒤 바이트를 비교한다.
	a.DesiredGeneration, b.DesiredGeneration = 1, 1
	ab, errA := contract.Encode(a)
	bb, errB := contract.Encode(b)
	return errA == nil && errB == nil && bytes.Equal(ab, bb)
}

// ErrGenerationConflict 는 실제 key 의 generation 이 Receipt 가 고정한 값보다 앞서 있어 그 후보를 쓸 수 없다는 뜻이다.
var ErrGenerationConflict = errors.New("apply: desired generation conflict")

// PlanPublish 는 실제 key 의 현재 게시물과 후보를 비교해 쓸지, 어느 generation 으로 쓸지 정한다.
//
//	현재 key 없음                       → 쓴다. generation = pub.Generation(0 이면 1)
//	내용 같음                           → 쓰지 않는다
//	내용 다름, pub.Generation == 0      → 쓴다. generation = 현재+1
//	내용 다름, pub.Generation > 현재    → 쓴다. generation = pub.Generation
//	내용 다름, pub.Generation <= 현재   → ErrGenerationConflict (다음 tick 이 실제 상태에서 다시 판단)
func PlanPublish(in RenderInput, role control.Role, pub control.Publication, current []byte) (write bool, d contract.Desired, err error) {
	var cur *contract.Desired
	if len(current) > 0 {
		c, decErr := contract.Decode(current)
		if decErr == nil {
			cur = &c
		}
		// 깨진 현행 게시물은 새 게시로 덮는다(gate 는 control 이 닫았다가 연다).
	}
	gen := pub.Generation
	if cur == nil {
		if gen == 0 {
			gen = 1
		}
		d, err = Desired(in, role, pub, gen)
		return true, d, err
	}
	cand, err := Desired(in, role, pub, cur.DesiredGeneration)
	if err != nil {
		return false, cand, err
	}
	if SameContent(*cur, cand) {
		if gen == 0 || gen == cur.DesiredGeneration {
			return false, *cur, nil
		}
	}
	switch {
	case gen == 0:
		cand.DesiredGeneration = cur.DesiredGeneration + 1
	case gen > cur.DesiredGeneration:
		cand.DesiredGeneration = gen
	case gen == cur.DesiredGeneration && SameContent(*cur, cand):
		return false, *cur, nil
	default:
		return false, cand, fmt.Errorf("%w: key has %d, receipt fixed %d", ErrGenerationConflict, cur.DesiredGeneration, gen)
	}
	return true, cand, nil
}

// SHA 는 게시물 바이트의 SHA-256 앞 16자다(annotation·로그용).
func SHA(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:8])
}
