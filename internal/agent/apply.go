// §5.14 · internal/agent · 한 세대의 적용
//
// 필수 조각(파일 쓰기·RELOAD 또는 RESUME)이 성공해야 Ack 한다. 부가 조각(PAUSE·KILL_CLIENT sweep)의 실패는 state 에 남기고 Ack 를 막지 않는다.
// 실패 표(agent-contract.md "실패 표는 Ack 여부를 한곳에서 닫는다")를 이 파일이 그대로 구현한다.
package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// AckStore 는 자기 Pod 의 ack annotation 이다.
type AckStore interface {
	// Load 는 기동 때 한 번 읽는다. 없으면 ok=false.
	Load(ctx context.Context) (ack contract.Ack, ok bool, err error)
	Store(ctx context.Context, ack contract.Ack) error
}

// Applier 는 sidecar 의 적용 주체다. 한 번에 하나의 세대만 적용한다(호출자가 직렬화한다).
type Applier struct {
	Paths   Paths
	Secrets func() (Secrets, error)
	Dial    Dialer
	Acks    AckStore
	Clock   func() time.Time
	Log     Logger
	State   *State
	Marker  Marker // 기동 때 읽은 렌더 marker
	B       *link  // RELOAD·KILL_CLIENT·RESUME
	Display *Display

	mu sync.Mutex
	// ack 는 이 Pod 가 마지막으로 보고한 값이다. ok=false 면 이 Pod 는 아직 Ack 가 없다(새 Pod).
	ack    contract.Ack
	hasAck bool
	// dialTimeout 은 관리 연결 성립 제한이다(Agent 시간).
	dialTimeout time.Duration
}

// Logger 는 로그 최소 계약이다. cmd 가 slog 로 채운다.
type Logger interface {
	Info(msg string, kv ...any)
	Error(msg string, err error, kv ...any)
}

// NewApplier 는 기동 때 Ack 를 한 번 읽는다(Pod 는 살아 있고 Agent 만 재시작했을 수 있다).
func NewApplier(ctx context.Context, p Paths, secrets func() (Secrets, error), dial Dialer, acks AckStore, clock func() time.Time, log Logger, state *State, display *Display) (*Applier, error) {
	a := &Applier{Paths: p, Secrets: secrets, Dial: dial, Acks: acks, Clock: clock, Log: log, State: state, Display: display, B: &link{dial: dial}, dialTimeout: 5 * time.Second}
	ack, ok, err := acks.Load(ctx)
	if err != nil {
		return nil, err
	}
	a.ack, a.hasAck = ack, ok
	m, err := ReadMarker(p.Marker)
	if err != nil {
		log.Error("render marker 를 읽지 못했다. (0,0) 으로 본다", err)
	}
	a.Marker = m
	return a, nil
}

// Current 는 마지막 Ack 다.
func (a *Applier) Current() (contract.Ack, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ack, a.hasAck
}

// Outcome 은 한 적용의 결과다. 로그·테스트용.
type Outcome string

const (
	OutcomeBroken   Outcome = "broken"   // Desired 해석 실패. 새 Ack 없음
	OutcomeSkipped  Outcome = "skipped"  // 같은 (Contract, generation) 재수신
	OutcomeFailed   Outcome = "failed"   // 필수 조각 실패. 새 Ack 없음
	OutcomeAcked    Outcome = "acked"    // 필수 성공(+ 부가 시도), Ack 보고
	OutcomeNoTarget Outcome = "noTarget" // 게시물 없음(ConfigMap·key 없음). 기다림
)

// Apply 는 자기 Contract key 의 현재 바이트를 한 번 적용한다.
func (a *Applier) Apply(ctx context.Context, raw []byte) Outcome {
	if len(raw) == 0 {
		return OutcomeNoTarget
	}
	d, err := contract.Decode(raw)
	if err != nil {
		a.Log.Error("현행 key 의 Desired 를 해석할 수 없다. 기존 Ack 를 유지한다", err, "contract", contract.Version)
		a.State.recordApplyError("decode: " + err.Error())
		return OutcomeBroken
	}
	cur, has := a.Current()
	if has && cur.ContractVersion == d.ContractVersion && cur.AppliedGeneration == d.DesiredGeneration {
		return OutcomeSkipped
	}
	kv := []any{"contract", d.ContractVersion, "generation", d.DesiredGeneration, "mode", string(d.ApplyMode)}

	if d.ApplyMode == contract.ApplyResume {
		// 새로 부팅한 Pod(이 Pod 의 Ack 없음)는 자기가 건 pause 가 없으므로 RESUME 없이 Ack 한다. 실행 중이던 Pod 는 RESUME 이 필수다.
		if has {
			if err := a.B.exec(ctx, "RESUME"); err != nil {
				a.Log.Error("RESUME 실패. resume 세대를 Ack 하지 않는다", err, kv...)
				a.State.recordApplyError("RESUME: " + err.Error())
				return OutcomeFailed
			}
			a.Display.resumed()
		}
		return a.ack_(ctx, d, kv)
	}

	// 필수: 파일 쓰기
	secrets, err := a.Secrets()
	if err != nil {
		a.Log.Error("Secret 파일을 읽지 못했다", err, kv...)
		a.State.recordApplyError("secrets: " + err.Error())
		return OutcomeFailed
	}
	files, err := Render(d, secrets)
	if err != nil {
		a.Log.Error("렌더 실패", err, kv...)
		a.State.recordApplyError("render: " + err.Error())
		return OutcomeFailed
	}
	changed, err := writeFiles(a.Paths, files)
	if err != nil {
		a.Log.Error("설정 파일 쓰기 실패", err, kv...)
		a.State.recordApplyError("write: " + err.Error())
		return OutcomeFailed
	}

	// 부가: PAUSE (A 연결). 응답을 기다리지 않는다.
	pausing := d.ApplyMode.Pauses()
	if pausing {
		if err := pauseFireAndForget(ctx, a.Dial, a.dialTimeout); err != nil {
			a.Log.Error("PAUSE 시도 실패(부가). 계속 진행한다", err, kv...)
			a.State.recordBestEffortFailure(err.Error())
		}
		a.Display.pauseIssued(a.Clock())
	}

	// 필수: RELOAD. 생략 조건은 둘뿐이다.
	//   (1) skipReloadAfterGeneration: 같은 Contract 의 이 Pod 가 그 세대를 실제로 적용했고 두 파일이 같다
	//   (2) 기동 직후: 이 Pod 에 Ack 가 없고 marker 가 이 (Contract, generation) 이며 파일이 같다 — init 이 만든 파일로 PgBouncer 가 이미 떴다
	skip := !changed && ((d.SkipReloadAfterGeneration != 0 && has && cur.ContractVersion == d.ContractVersion && cur.AppliedGeneration == d.SkipReloadAfterGeneration) ||
		(!has && a.Marker.ContractVersion == d.ContractVersion && a.Marker.DesiredGeneration == d.DesiredGeneration))
	if !skip {
		if err := a.B.exec(ctx, "RELOAD"); err != nil {
			a.Log.Error("RELOAD 실패. 이 세대를 Ack 하지 않는다", err, kv...)
			a.State.recordApplyError("RELOAD: " + err.Error())
			if pausing {
				// PAUSE 를 실행했을 가능성이 있으므로 best-effort RESUME. 실패 의미는 바뀌지 않는다.
				if rerr := a.B.exec(ctx, "RESUME"); rerr != nil {
					a.State.recordBestEffortFailure("cleanup RESUME: " + rerr.Error())
				} else {
					a.Display.resumed()
				}
			}
			return OutcomeFailed
		}
	}

	// 부가: KILL_CLIENT sweep
	if d.ApplyMode == contract.ApplyReloadKill || d.ApplyMode == contract.ApplyPauseReloadKillResume {
		if n, err := a.sweep(ctx); err != nil {
			a.Log.Error("KILL_CLIENT sweep 중 오류(부가)", err, append(kv, "killed", n)...)
			a.State.recordBestEffortFailure("sweep: " + err.Error())
		} else if n > 0 {
			a.Log.Info("옛 backend 의 active client 를 끊었다", append(kv, "killed", n)...)
		}
	}
	return a.ack_(ctx, d, kv)
}

func (a *Applier) ack_(ctx context.Context, d contract.Desired, kv []any) Outcome {
	ack := contract.Ack{ContractVersion: d.ContractVersion, AppliedGeneration: d.DesiredGeneration}
	if err := a.Acks.Store(ctx, ack); err != nil {
		a.Log.Error("Ack 쓰기 실패. 다음 회차가 같은 세대를 다시 적용한다", err, kv...)
		a.State.recordApplyError("ack: " + err.Error())
		return OutcomeFailed
	}
	a.mu.Lock()
	a.ack, a.hasAck = ack, true
	a.mu.Unlock()
	a.State.recordApplied(d, a.Clock())
	a.Log.Info("세대를 적용하고 Ack 했다", kv...)
	return OutcomeAcked
}

// MarkSelfResumed 는 자가 RESUME 이력을 Ack 에 남긴다. 세대는 바뀌지 않는다.
func (a *Applier) MarkSelfResumed(ctx context.Context) error {
	a.mu.Lock()
	ack, has := a.ack, a.hasAck
	a.mu.Unlock()
	if !has {
		return nil
	}
	ack.SelfResumed = true
	if err := a.Acks.Store(ctx, ack); err != nil {
		return err
	}
	a.mu.Lock()
	a.ack = ack
	a.mu.Unlock()
	return nil
}

// sweep 은 close_needed=1 인 server 를 붙든 active client 만 끊는다. 한 대상의 실패는 다음 대상을 막지 않는다.
func (a *Applier) sweep(ctx context.Context) (int, error) {
	servers, err := a.B.query(ctx, "SHOW SERVERS")
	if err != nil {
		return 0, fmt.Errorf("SHOW SERVERS: %w", err)
	}
	old := map[string]bool{}
	for _, s := range servers {
		if s["close_needed"] == "1" && s["ptr"] != "" {
			old[s["ptr"]] = true
		}
	}
	if len(old) == 0 {
		return 0, nil
	}
	clients, err := a.B.query(ctx, "SHOW CLIENTS")
	if err != nil {
		return 0, fmt.Errorf("SHOW CLIENTS: %w", err)
	}
	killed := 0
	var errs []error
	for _, c := range clients {
		if c["state"] != "active" || c["database"] == "pgbouncer" || !old[c["link"]] {
			continue
		}
		id := c["id"]
		if id == "" {
			errs = append(errs, errors.New("SHOW CLIENTS 에 id 열이 없다(PgBouncer 1.24 이상 필요)"))
			break
		}
		if err := a.B.exec(ctx, "KILL_CLIENT "+id); err != nil {
			errs = append(errs, fmt.Errorf("KILL_CLIENT %s: %w", id, err))
			continue
		}
		killed++
	}
	return killed, errors.Join(errs...)
}
