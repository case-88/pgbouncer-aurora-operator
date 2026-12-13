package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Outcome 은 한 번의 Apply 결과다. 로그와 확인에 쓴다.
type Outcome string

const (
	OutcomeNoTarget Outcome = "noTarget" // 게시물 없음. 기다린다
	OutcomeBroken   Outcome = "broken"   // 현행 게시물을 받아들이지 못함(해석 실패 또는 신원 불일치). 기존 Ack 와 파일 유지
	OutcomeSkipped  Outcome = "skipped"  // 같은 (Contract, generation) 재수신. 이미 성공했다
	OutcomeFailed   Outcome = "failed"   // 필수 조각 실패. 새 Ack 없음
	OutcomeAcked    Outcome = "acked"    // 필수 성공 + 부가 시도. Ack 보고
)

// AckStore 는 자기 Pod 의 ack annotation 이다. Kube 위에 얹는다.
type AckStore interface {
	Load(ctx context.Context) (ack contract.Ack, ok bool, err error) // ok=false 면 Ack 가 없다
	Store(ctx context.Context, ack contract.Ack) error
}

// Logger 는 로그 최소 계약이다. cmd 가 slog 로 채운다.
type Logger interface {
	Info(msg string, kv ...any)
	Error(msg string, err error, kv ...any)
}

// Applier 는 한 번에 한 세대를 적용한다. Apply 를 동시에 부르지 않는 것은 호출자 책임이다.
type Applier struct {
	Paths   Paths
	Secrets func() (Secrets, error) // 적용마다 다시 읽는다(rotation)
	Dial    Dialer                  // A 연결을 새로 열 때 쓴다
	Acks    AckStore
	Clock   func() time.Time
	Log     Logger
	State   *State
	Marker  Marker   // 기동 때 한 번 읽은 렌더 marker
	B       *link    // RELOAD·KILL_CLIENT·RESUME 의 장수 연결. Display 와 공유한다
	Display *Display // PAUSE 발행 시각과 RESUME 성공을 알린다

	// group·role 은 Env 의 두 값이다. 게시물의 신원과 각각 견준다.
	group, role string

	mu          sync.Mutex
	ack         contract.Ack // 이 Pod 가 마지막으로 보고한 값
	hasAck      bool         // false 면 이 Pod 는 아직 Ack 가 없다(새 Pod)
	dialTimeout time.Duration
}

// NewApplier 는 Pod annotation 의 Ack 와 marker 를 한 번 읽는다.
// Ack 가 다른 Contract 이거나 깨졌으면 이 바이너리의 Ack 가 아니므로 새 Pod 처럼 시작한다.
// Ack 를 읽지 못한 것(API 오류)은 오류다 — 새 Pod 로 오판하면 resume 세대에서 RESUME 을 건너뛴다.
func NewApplier(ctx context.Context, p Paths, secrets func() (Secrets, error), dial Dialer,
	acks AckStore, clock func() time.Time, log Logger, state *State, display *Display) (*Applier, error) {
	ack, ok, err := acks.Load(ctx)
	if err != nil {
		return nil, fmt.Errorf("read ack annotation: %w", err)
	}
	m, err := ReadMarker(p.Marker)
	if err != nil {
		log.Error("render marker unreadable; treating as absent", err)
	}
	a := &Applier{
		Paths: p, Secrets: secrets, Dial: dial, Acks: acks, Clock: clock, Log: log,
		State: state, Marker: m, Display: display,
		ack: ack, hasAck: ok, dialTimeout: DefaultOptions().DialTimeout,
	}
	if display != nil {
		a.B = display.B
	}
	if a.B == nil {
		a.B = newLink(dial, a.dialTimeout)
	}
	return a, nil
}

// Current 는 이 Pod 가 마지막으로 보고한 Ack 다.
func (a *Applier) Current() (contract.Ack, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ack, a.hasAck
}

// MarkSelfResumed 는 tuple 세대의 Ack 에 selfResumed 를 남긴다. 그 사이 다른 세대가 Ack 됐거나 Ack 가 없으면
// 남길 세대가 없다 — 다음 세대에 붙이면 그 세대가 스스로 풀린 것처럼 보인다.
func (a *Applier) MarkSelfResumed(ctx context.Context, tuple contract.Ack) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.hasAck || a.ack.SelfResumed || a.ack.ContractVersion != tuple.ContractVersion || a.ack.AppliedGeneration != tuple.AppliedGeneration {
		return nil
	}
	next := a.ack
	next.SelfResumed = true
	if err := a.Acks.Store(ctx, next); err != nil {
		return err
	}
	a.ack = next
	return nil
}

// Apply 는 §5.14 Apply 표의 순서로 한 세대를 적용한다. raw 는 자기 Contract key 의 바이트다(없으면 nil).
func (a *Applier) Apply(ctx context.Context, raw []byte) Outcome {
	if len(raw) == 0 {
		return OutcomeNoTarget
	}
	d, err := contract.Decode(raw)
	if err != nil {
		a.Log.Error("desired is not readable", err)
		a.state().applyError("desired is not readable: " + err.Error())
		return OutcomeBroken
	}
	if d.Group != a.group || string(d.Role) != a.role {
		msg := fmt.Sprintf("identity mismatch: desired group=%q role=%q, pod group=%q role=%q", d.Group, d.Role, a.group, a.role)
		a.Log.Error("desired is for another identity", errors.New(msg))
		a.state().applyError(msg)
		return OutcomeBroken
	}
	cur, has := a.Current()
	if has && cur.ContractVersion == d.ContractVersion && cur.AppliedGeneration == d.DesiredGeneration {
		return OutcomeSkipped
	}
	log := []any{"contract", d.ContractVersion, "generation", d.DesiredGeneration, "mode", string(d.ApplyMode)}

	if d.ApplyMode == contract.ApplyResume {
		// resume 세대는 파일이 아니라 명령이 목적이다. 새 Pod 는 자기가 건 pause 가 없다.
		if has {
			if err := a.resume(ctx); err != nil {
				a.Log.Error("RESUME failed", err, log...)
				a.state().applyError("RESUME: " + err.Error())
				return OutcomeFailed
			}
		}
		return a.ackGeneration(ctx, d, log)
	}

	s, err := a.Secrets()
	if err != nil {
		a.Log.Error("read secrets", err, log...)
		a.state().applyError("read secrets: " + err.Error())
		return OutcomeFailed
	}
	files, err := Render(d, s)
	if err != nil {
		a.Log.Error("render", err, log...)
		a.state().applyError("render: " + err.Error())
		return OutcomeFailed
	}
	iniChanged, err := WriteAtomic(a.Paths.INI, files.INI)
	if err != nil {
		a.Log.Error("write pgbouncer.ini", err, log...)
		a.state().applyError("write pgbouncer.ini: " + err.Error())
		return OutcomeFailed
	}
	ulChanged, err := WriteAtomic(a.Paths.Userlist, files.Userlist)
	if err != nil {
		a.Log.Error("write userlist.txt", err, log...)
		a.state().applyError("write userlist.txt: " + err.Error())
		return OutcomeFailed
	}
	unchanged := !iniChanged && !ulChanged
	if !unchanged && (a.Marker.ContractVersion != 0 || a.Marker.DesiredGeneration != 0) {
		// sidecar 가 init 의 렌더를 바꿨다. marker 의 (cv, gen) 은 더 이상 "PgBouncer 가 이 파일로 기동했다" 를 뜻하지
		// 않으므로 지운다. RELOAD 가 실패한 뒤의 재시도나 Agent 재시작이 "파일 그대로 + marker 일치" 로 RELOAD 를
		// 생략하지 않게 하는 내구 상태다(§5.14 — 재시도 상태를 메모리에 두지 않는다). socket 좌표는 그대로 둔다.
		m := a.Marker
		m.ContractVersion, m.DesiredGeneration = 0, 0
		if err := WriteMarker(a.Paths.Marker, m); err != nil {
			a.Log.Error("clear render marker", err, log...)
			a.state().applyError("clear render marker: " + err.Error())
			return OutcomeFailed
		}
		a.Marker = m
	}
	tuple := contract.Ack{ContractVersion: d.ContractVersion, AppliedGeneration: d.DesiredGeneration}

	// 부가: PAUSE 는 RELOAD 보다 먼저 간다. 실패해도 이 세대를 Ack 할 수 있다.
	pauseSent := false
	if d.ApplyMode.Pauses() {
		pauseSent = a.pause(ctx, tuple)
	}

	if !a.skipReload(d, cur, has, unchanged) {
		if err := a.B.exec(ctx, "RELOAD"); err != nil {
			a.cleanupResume(ctx, pauseSent)
			a.Log.Error("RELOAD failed", err, log...)
			a.state().applyError("RELOAD: " + err.Error())
			return OutcomeFailed
		}
	}

	if d.ApplyMode.Kills() {
		if err := sweep(ctx, a.B); err != nil {
			a.state().bestEffortError("KILL_CLIENT sweep: " + err.Error())
		}
	}
	out := a.ackGeneration(ctx, d, log)
	if out == OutcomeFailed {
		// PAUSE 뒤 Ack 를 남기지 못한 것도 실패 경로다. pause 를 남겨 둔 채 재시도하지 않는다.
		a.cleanupResume(ctx, pauseSent)
	}
	return out
}

// pause 는 PAUSE 를 A 로 보내고 보내졌는지를 돌려준다. 실패해도 이 세대를 Ack 할 수 있다(부가).
// Display 가 있으면 발행 전에 측정을 시작하고, 자가 RESUME 과 직렬로 만든다.
func (a *Applier) pause(ctx context.Context, tuple contract.Ack) bool {
	if a.Display != nil {
		a.Display.pauseMu.Lock()
		defer a.Display.pauseMu.Unlock()
		a.Display.notePause(a.Clock(), tuple)
	}
	if err := pauseFireAndForget(ctx, a.Dial, a.dialTimeout); err != nil {
		a.state().bestEffortError(err.Error())
		var de *dialError
		if errors.As(err, &de) {
			return false // 연결이 없었으면 PAUSE 는 나가지 않았다. 측정은 읽기 loop 가 paused=no 를 보고 비운다
		}
	}
	return true
}

// cleanupResume 은 PAUSE 를 보낸 세대가 실패할 때 B 로 RESUME 을 보낸다. A 를 닫는 것만으로는 pause 가 풀리지 않는다.
// 정리의 성패는 실패의 뜻을 바꾸지 않는다.
func (a *Applier) cleanupResume(ctx context.Context, pauseSent bool) {
	if !pauseSent {
		return
	}
	if err := a.B.exec(ctx, "RESUME"); err != nil {
		a.state().bestEffortError("cleanup RESUME: " + err.Error())
		return
	}
	if a.Display != nil {
		a.Display.clearPause()
	}
}

// skipReload 는 D-49 의 두 경우다. 둘 다 파일이 그대로일 때만 성립한다.
func (a *Applier) skipReload(d contract.Desired, cur contract.Ack, has, unchanged bool) bool {
	if !unchanged {
		return false
	}
	if d.SkipReloadAfterGeneration != 0 && has && cur.ContractVersion == d.ContractVersion && cur.AppliedGeneration == d.SkipReloadAfterGeneration {
		return true
	}
	return !has && a.Marker.ContractVersion == d.ContractVersion && a.Marker.DesiredGeneration == d.DesiredGeneration
}

// ackGeneration 은 필수 조각이 전부 성공한 뒤에만 부른다. selfResumed 는 세대마다 false 로 시작한다.
func (a *Applier) ackGeneration(ctx context.Context, d contract.Desired, log []any) Outcome {
	next := contract.Ack{ContractVersion: d.ContractVersion, AppliedGeneration: d.DesiredGeneration}
	a.mu.Lock()
	err := a.Acks.Store(ctx, next)
	if err == nil {
		a.ack, a.hasAck = next, true
	}
	a.mu.Unlock()
	if err != nil {
		a.Log.Error("store ack", err, log...)
		a.state().applyError("store ack: " + err.Error())
		return OutcomeFailed
	}
	a.state().applied(d.ContractVersion, d.DesiredGeneration, string(d.ApplyMode), a.Clock())
	a.Log.Info("applied", log...)
	return OutcomeAcked
}

// alreadyResumed 는 PgBouncer 가 "이미 해제됨" 을 뜻하는 정확한 오류 두 문구다(D-72).
func alreadyResumed(err error) bool {
	var pe *pgconn.PgError
	if !errors.As(err, &pe) {
		return false
	}
	return pe.Message == "pooler is not paused/suspended" || pe.Message == "pooler is not paused"
}

// resume 은 B 로 RESUME 을 보낸다. 정확한 "이미 해제됨" 이면 같은 잠금 안에서 fresh SHOW STATE 로
// active=yes·paused=no 를 확인했을 때만 성공이다.
func (a *Applier) resume(ctx context.Context) error {
	verified := false
	err := a.B.do(ctx, func(c Admin) error {
		err := c.Exec(ctx, "RESUME")
		if err == nil || !alreadyResumed(err) {
			return err
		}
		rows, qerr := c.Query(ctx, "SHOW STATE")
		if qerr != nil {
			return fmt.Errorf("%w; verify state: %v", err, qerr)
		}
		st := stateRows(rows)
		if st["active"] == "yes" && st["paused"] == "no" {
			verified = true
			return nil
		}
		return fmt.Errorf("%w; state active=%q paused=%q", err, st["active"], st["paused"])
	})
	if verified {
		a.state().resumedAlready(a.Clock())
	}
	if err == nil && a.Display != nil {
		a.Display.clearPause()
	}
	return err
}

// stateRows 는 SHOW STATE 의 key·value 행을 map 으로 모은다.
func stateRows(rows []map[string]string) map[string]string {
	out := make(map[string]string, len(rows))
	for _, r := range rows {
		out[r["key"]] = r["value"]
	}
	return out
}

// sweep 은 RELOAD 가 close_needed 로 표시한 server 를 link 한 active client 만 끊는다.
// waiting client 와 admin client(database=pgbouncer)는 건드리지 않는다.
func sweep(ctx context.Context, b *link) error {
	servers, err := b.query(ctx, "SHOW SERVERS")
	if err != nil {
		return fmt.Errorf("SHOW SERVERS: %w", err)
	}
	stale := make(map[string]bool)
	for _, s := range servers {
		if s["close_needed"] == "1" && s["ptr"] != "" {
			stale[s["ptr"]] = true
		}
	}
	if len(stale) == 0 {
		return nil
	}
	clients, err := b.query(ctx, "SHOW CLIENTS")
	if err != nil {
		return fmt.Errorf("SHOW CLIENTS: %w", err)
	}
	var errs []error
	for _, c := range clients {
		if c["state"] != "active" || c["database"] == "pgbouncer" || !stale[c["link"]] {
			continue
		}
		id, ok := c["id"]
		if !ok {
			return errors.New("SHOW CLIENTS has no id column")
		}
		if err := b.exec(ctx, "KILL_CLIENT "+id); err != nil {
			errs = append(errs, fmt.Errorf("KILL_CLIENT %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (a *Applier) state() *State {
	if a.State == nil {
		return &State{}
	}
	return a.State
}
