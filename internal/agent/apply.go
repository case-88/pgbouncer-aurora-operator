package agent

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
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

// Applier 는 한 번에 한 세대를 적용한다. Apply·Refresh 를 동시에 부르지 않는 것은 호출자 책임이다(Run 의 적용 loop 하나).
type Applier struct {
	Paths   Paths
	Secrets func() (Secrets, error) // 적용마다 다시 읽는다(rotation)
	Dial    Dialer                  // A 연결을 새로 열 때 쓴다
	Acks    AckStore
	Clock   func() time.Time
	Log     Logger
	State   *State
	Marker  Marker   // 기동 때 한 번 읽은 렌더 marker. sidecar 가 파일을 바꾸면 렌더 세대를 지운 값이 된다
	B       *link    // RELOAD·KILL_CLIENT·RESUME 의 장수 연결. Display 와 공유한다
	Display *Display // PAUSE 발행 시각과 RESUME 성공을 알린다

	// group·role 은 Env 의 두 값이다. 게시물의 신원과 각각 견준다.
	group, role string
	dialTimeout time.Duration

	// 아래 넷은 적용 loop 만 만진다. 재시도 상태가 아니라 "외부에 이미 낸 효과" 의 기억이다(§5.14 재시작 표).
	// applied 는 최신 게시물이 이 Pod 가 Ack 한 세대일 때의 그 Desired 다. Refresh 는 이것만 다시 렌더한다.
	// 새 세대가 실패 중이거나 게시물이 없거나 깨졌으면 nil 이다 — 그때 디스크의 파일이 어느 세대의 것인지 Refresh 가 정하지 않는다.
	applied    *contract.Desired
	ackOwed    *contract.Desired // 필수 조각은 끝났고 Ack 저장만 실패한 세대. 같은 tuple 의 재시도는 Ack 만 다시 쓴다
	reloadOwed bool              // 디스크의 두 파일을 PgBouncer 가 아직 RELOAD 하지 않았을 수 있다
	refreshErr string            // 마지막 Refresh 실패 문구. 같은 실패를 주기마다 다시 남기지 않는다

	// storeMu 는 ack annotation 쓰기(세대 Ack 와 selfResumed 기록)를 직렬로 만든다. 네트워크 호출 내내 쥔다.
	storeMu sync.Mutex
	// pendingResume은 이 Agent의 Contract에서 아직 Ack하지 못한 자가 해제 세대다. storeMu가 지킨다.
	pendingResume int64
	// mu 는 아래 두 값만 지킨다. 네트워크 호출 동안 쥐지 않는다 — Display 의 읽기가 Current 로 이 값을 본다.
	mu     sync.Mutex
	ack    contract.Ack // 이 Pod 가 마지막으로 보고한 값
	hasAck bool         // false 면 이 Pod 는 아직 Ack 가 없다(새 Pod)
}

// NewApplier 는 Pod annotation 의 Ack 와 marker 를 한 번 읽는다.
// Ack 가 다른 Contract 이거나 깨졌으면 이 바이너리의 Ack 가 아니므로 새 Pod 처럼 시작한다.
// Ack 를 읽지 못한 것(API 오류)은 오류다 — 새 Pod 로 오판하면 이미 적용한 세대를 처음부터 다시 한다.
// Run 은 이 오류에 기동을 멈추지 않고 다시 시도하며, 그동안 적용하지 않는다.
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
		// marker 의 렌더 세대가 지워져 있으면 앞선 sidecar 가 파일을 바꾼 적이 있다. 그 RELOAD 가 끝났는지 모르므로
		// 첫 기회에 한 번 RELOAD 한다. init 의 렌더 그대로인 Pod(세대가 남아 있다)는 D-49 생략 조건을 그대로 쓴다.
		reloadOwed: m.ContractVersion == 0 && m.DesiredGeneration == 0,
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

func (a *Applier) setAck(ack contract.Ack) {
	a.mu.Lock()
	a.ack, a.hasAck = ack, true
	a.mu.Unlock()
}

// MarkSelfResumed 는 tuple 세대의 Ack 에 selfResumed 를 남긴다. 아직 그 세대의 Ack 가 없으면 저장될 때 붙이도록
// 기억한다. 더 새 세대가 이미 Ack 됐으면 지난 일이므로 버린다 — 다음 세대에 붙이면 그 세대가 스스로 풀린 것처럼 보인다.
func (a *Applier) MarkSelfResumed(ctx context.Context, tuple contract.Ack) error {
	a.storeMu.Lock()
	defer a.storeMu.Unlock()
	cur, has := a.Current()
	if tuple.ContractVersion != contract.Version {
		return nil
	}
	if !has || cur.AppliedGeneration < tuple.AppliedGeneration {
		a.pendingResume = max(a.pendingResume, tuple.AppliedGeneration)
		return nil
	}
	if cur.AppliedGeneration > tuple.AppliedGeneration || cur.SelfResumed {
		return nil
	}
	cur.SelfResumed = true
	if err := a.Acks.Store(ctx, cur); err != nil {
		return err
	}
	a.setAck(cur)
	return nil
}

// Apply 는 §5.14 Apply 표의 순서로 한 세대를 적용한다. raw 는 자기 Contract key 의 바이트다(없으면 nil).
func (a *Applier) Apply(ctx context.Context, raw []byte) Outcome {
	a.applied = nil // 이 게시물이 Ack 한 세대로 확인될 때만(skipped·acked) 다시 채운다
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
		a.applied, a.ackOwed = &d, nil // 재시작한 Agent 는 여기서 Refresh 할 세대를 다시 얻는다
		return OutcomeSkipped
	}
	log := []any{"contract", d.ContractVersion, "generation", d.DesiredGeneration, "mode", string(d.ApplyMode)}
	if o := a.ackOwed; o != nil && o.ContractVersion == d.ContractVersion && o.DesiredGeneration == d.DesiredGeneration {
		// 이 tuple 의 필수 조각은 이미 끝났고 Ack 저장만 실패했다. PAUSE·파일·RELOAD 를 다시 하지 않는다.
		return a.ackGeneration(ctx, d, log)
	}
	a.ackOwed = nil

	if err := a.verifyVersion(ctx); err != nil {
		a.Log.Error("PgBouncer version", err, log...)
		a.state().applyError(err.Error())
		return OutcomeFailed
	}
	files, err := a.render(d)
	if err != nil {
		a.Log.Error("render", err, log...)
		a.state().applyError(err.Error())
		return OutcomeFailed
	}
	if err := a.replaceFiles(files); err != nil {
		a.Log.Error("replace files", err, log...)
		a.state().applyError(err.Error())
		return OutcomeFailed
	}

	if d.ApplyMode == contract.ApplyResume {
		// resume 세대도 파일을 맞춘다. 앞 pause 세대를 적용하지 못한 Pod 가 옛 backend 로 RESUME 하고 Ack 하지 않게
		// 다르면 RELOAD 를 먼저 한다. 새 Pod 도 RESUME 을 보낸다 — PAUSE 뒤 Ack 와 정리 RESUME 이 모두 실패했거나
		// PAUSE 직후 재시작한 Pod 는 Ack 없이 paused 다. 걸린 pause 가 없으면 D-72 의 확인으로 끝난다.
		if a.reloadOwed {
			if err := a.reload(ctx); err != nil {
				a.Log.Error("RELOAD failed", err, log...)
				a.state().applyError("RELOAD: " + err.Error())
				return OutcomeFailed
			}
		}
		if err := a.resume(ctx); err != nil {
			a.Log.Error("RESUME failed", err, log...)
			a.state().applyError("RESUME: " + err.Error())
			return OutcomeFailed
		}
		return a.ackGeneration(ctx, d, log)
	}
	tuple := contract.Ack{ContractVersion: d.ContractVersion, AppliedGeneration: d.DesiredGeneration}

	// 부가: PAUSE 는 RELOAD 보다 먼저 간다. 실패해도 이 세대를 Ack 할 수 있다.
	pauseSent := false
	if d.ApplyMode.Pauses() {
		pauseSent = a.pause(ctx, tuple)
	}

	if !a.skipReload(d, cur, has) {
		if err := a.reload(ctx); err != nil {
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

// Refresh 는 최신 게시물이 이 Pod 가 Ack 한 세대일 때, Secret 을 지금 다시 읽어 그 세대를 렌더하고 디스크와 다르면
// 파일을 바꾸고 RELOAD 만 한다. Secret 교체(password rotation, 사용자 추가·회수)는 새 세대를 만들지 않으므로
// (Desired 에 Secret 이 없다) 이것이 그 변화가 PgBouncer 에 닿는 길이다. PAUSE·sweep·Ack 는 건드리지 않는다.
// 적용 loop 에서만 부른다 — Apply 와 겹치지 않는다.
func (a *Applier) Refresh(ctx context.Context) {
	if a.applied == nil {
		return
	}
	d := *a.applied
	err := a.refresh(ctx, d)
	msg := ""
	if err != nil {
		msg = "refresh: " + err.Error()
	}
	if msg == a.refreshErr {
		return
	}
	a.refreshErr = msg
	if err != nil && ctx.Err() == nil {
		a.Log.Error("refresh", err, "contract", d.ContractVersion, "generation", d.DesiredGeneration)
		a.state().applyError(msg)
	}
}

func (a *Applier) refresh(ctx context.Context, d contract.Desired) error {
	files, err := a.render(d)
	if err != nil {
		return err
	}
	if err := a.replaceFiles(files); err != nil {
		return err
	}
	if !a.reloadOwed {
		return nil
	}
	if err := a.reload(ctx); err != nil {
		return fmt.Errorf("RELOAD: %w", err)
	}
	a.Log.Info("reloaded re-rendered files", "contract", d.ContractVersion, "generation", d.DesiredGeneration)
	return nil
}

// userSecretMissing 은 user Secret mount 에 userlist.txt 가 없을 때 state 에 남기는 경고다.
const userSecretMissing = "user Secret is mounted but has no userlist.txt (Secret missing or key absent); rendering manager accounts only"

// render 는 Secret 을 지금 다시 읽어 d 의 두 파일 바이트를 만들고, user Secret 경고를 state 에 반영한다.
func (a *Applier) render(d contract.Desired) (Files, error) {
	s, err := a.Secrets()
	if err != nil {
		return Files{}, fmt.Errorf("read secrets: %w", err)
	}
	warning := ""
	if s.UserlistMissing {
		warning = userSecretMissing
	}
	if a.state().userSecret(warning) && warning != "" {
		a.Log.Error("user secret", errors.New(warning))
	}
	files, err := Render(d, s)
	if err != nil {
		return Files{}, fmt.Errorf("render: %w", err)
	}
	return files, nil
}

// replaceFiles 는 렌더 결과가 디스크와 다를 때만 두 파일을 바꾼다. 바꾸기 전에 marker 의 렌더 세대를 먼저 지운다 —
// 파일을 바꾼 뒤 지우기 전에 Agent 가 죽으면, 재시작한 Agent 가 "파일 그대로 + marker 일치" 로 RELOAD 를 건너뛴다.
// 지운 marker 는 "이 Pod 의 파일은 init 의 렌더가 아니다" 라는 내구 표시다(socket 좌표는 그대로 둔다).
func (a *Applier) replaceFiles(files Files) error {
	if sameFile(a.Paths.INI, files.INI, fileMode) && sameFile(a.Paths.Userlist, files.Userlist, fileMode) {
		return nil
	}
	if a.Marker.ContractVersion != 0 || a.Marker.DesiredGeneration != 0 {
		m := a.Marker
		m.ContractVersion, m.DesiredGeneration = 0, 0
		if err := WriteMarker(a.Paths.Marker, m); err != nil {
			return fmt.Errorf("clear render marker: %w", err)
		}
		a.Marker = m
	}
	a.reloadOwed = true
	if _, err := WriteAtomic(a.Paths.INI, files.INI); err != nil {
		return fmt.Errorf("write pgbouncer.ini: %w", err)
	}
	if _, err := WriteAtomic(a.Paths.Userlist, files.Userlist); err != nil {
		return fmt.Errorf("write userlist.txt: %w", err)
	}
	return nil
}

// reload 는 B 로 RELOAD 를 보낸다. 성공하면 디스크의 파일을 PgBouncer 가 읽었다. 그 userlist 의 admin 자격이 이제
// 통하는 자격이므로 Dialer 에 알린다(SocketDialer.Reloaded).
func (a *Applier) reload(ctx context.Context) error {
	if err := a.B.exec(ctx, "RELOAD"); err != nil {
		return err
	}
	a.reloadOwed = false
	if r, ok := a.Dial.(reloadObserver); ok {
		r.Reloaded()
	}
	return nil
}

// minPgBouncerMajor·minPgBouncerMinor 는 Ack 할 수 있는 가장 낮은 PgBouncer(1.25.0)다. 1.25.0 부터 RELOAD 가 설정
// 적재 실패를 오류로 돌려준다. 그보다 낮으면 "RELOAD 성공 = 그 설정으로 돈다" 가 서지 않아 Ack 가 거짓이 될 수 있다(D-48).
const minPgBouncerMajor, minPgBouncerMinor = 1, 25

// verifyVersion 은 B 로 SHOW VERSION 을 읽어 1.25.0 이상인지 본다. 새 세대마다 Admin 명령 전에 한 번이다.
// 1.25.0 미만이거나 읽지 못하면 그 세대는 아무것도 하지 않고 Ack 하지 않는다. 읽은 값은 state 에 남는다.
func (a *Applier) verifyVersion(ctx context.Context) error {
	rows, err := a.B.query(ctx, "SHOW VERSION")
	if err != nil {
		return fmt.Errorf("SHOW VERSION: %w", err)
	}
	v := ""
	if len(rows) > 0 {
		v = rows[0]["version"]
	}
	a.state().version(v)
	if !supportedVersion(v) {
		return fmt.Errorf("PgBouncer version %q is below 1.25.0 or unreadable; RELOAD may report success for a config it failed to load (D-48)", v)
	}
	return nil
}

// supportedVersion 은 SHOW VERSION 값("PgBouncer 1.25.2", configure 의 PACKAGE_STRING)이 1.25.0 이상인지다.
func supportedVersion(v string) bool {
	rest, ok := strings.CutPrefix(v, "PgBouncer ")
	if !ok {
		return false
	}
	major, rest, ok := strings.Cut(rest, ".")
	if !ok {
		return false
	}
	minor := rest
	if i := strings.IndexFunc(rest, func(r rune) bool { return r < '0' || r > '9' }); i >= 0 {
		minor = rest[:i]
	}
	ma, err := strconv.Atoi(major)
	if err != nil {
		return false
	}
	mi, err := strconv.Atoi(minor)
	if err != nil {
		return false
	}
	return ma > minPgBouncerMajor || (ma == minPgBouncerMajor && mi >= minPgBouncerMinor)
}

// pause 는 PAUSE 를 A 로 보내고 보내졌는지를 돌려준다. 실패해도 이 세대를 Ack 할 수 있다(부가).
// 자가 RESUME 과 직렬로 만들고, 보낸 뒤에 측정을 시작한다 — 보내기 전에 시작하면 dial 하는 동안 읽기 loop 가
// paused=no 를 보고 측정을 지운다.
func (a *Applier) pause(ctx context.Context, tuple contract.Ack) bool {
	if a.Display != nil {
		a.Display.pauseMu.Lock()
		defer a.Display.pauseMu.Unlock()
	}
	if err := pauseFireAndForget(ctx, a.Dial, a.dialTimeout); err != nil {
		a.state().bestEffortError(err.Error())
		var de *dialError
		if errors.As(err, &de) {
			return false // 연결이 없었으면 PAUSE 는 나가지 않았다. 잴 것도 정리할 것도 없다
		}
	}
	if a.Display != nil {
		a.Display.notePause(a.Clock(), tuple)
	}
	return true
}

// cleanupResume 은 PAUSE 를 보낸 세대가 실패할 때 B 로 RESUME 을 보낸다. A 를 닫는 것만으로는 pause 가 풀리지 않는다.
// 정리의 성패는 실패의 뜻을 바꾸지 않는다. 정확한 "이미 해제됨" 은 정리할 pause 가 없다는 답이므로 실패로 적지 않고
// 측정을 지운다(자가 해제 감시·종료 경로와 같다).
func (a *Applier) cleanupResume(ctx context.Context, pauseSent bool) {
	if !pauseSent {
		return
	}
	if err := a.B.exec(ctx, "RESUME"); err != nil && !alreadyResumed(err) {
		a.state().bestEffortError("cleanup RESUME: " + err.Error())
		return
	}
	if a.Display != nil {
		a.Display.clearPause()
	}
}

// skipReload 는 D-49 의 두 경우다. 둘 다 파일이 그대로이고 RELOAD 할 것이 남아 있지 않을 때만 성립한다.
func (a *Applier) skipReload(d contract.Desired, cur contract.Ack, has bool) bool {
	if a.reloadOwed {
		return false
	}
	if d.SkipReloadAfterGeneration != 0 && has && cur.ContractVersion == d.ContractVersion && cur.AppliedGeneration == d.SkipReloadAfterGeneration {
		return true
	}
	return !has && a.Marker.ContractVersion == d.ContractVersion && a.Marker.DesiredGeneration == d.DesiredGeneration
}

// ackGeneration 은 필수 조각이 전부 성공한 뒤에만 부른다. selfResumed 는 세대마다 false 로 시작한다.
// 저장이 실패하면 그 세대를 ackOwed 로 기억한다 — 같은 tuple 의 재시도는 Ack 저장만 다시 한다.
func (a *Applier) ackGeneration(ctx context.Context, d contract.Desired, log []any) Outcome {
	next := contract.Ack{ContractVersion: d.ContractVersion, AppliedGeneration: d.DesiredGeneration}
	a.storeMu.Lock()
	next.SelfResumed = a.pendingResume == d.DesiredGeneration
	err := a.Acks.Store(ctx, next)
	if err == nil {
		if d.DesiredGeneration >= a.pendingResume {
			a.pendingResume = 0
		}
		a.setAck(next)
	}
	a.storeMu.Unlock()
	if err != nil {
		a.ackOwed = &d
		a.Log.Error("store ack", err, log...)
		a.state().applyError("store ack: " + err.Error())
		return OutcomeFailed
	}
	a.ackOwed, a.applied = nil, &d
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
	err := a.B.do(ctx, func(ctx context.Context, c Admin) error {
		verified = false
		err := c.Exec(ctx, "RESUME")
		if err == nil || !alreadyResumed(err) {
			return err
		}
		rows, qerr := c.Query(ctx, "SHOW STATE")
		if qerr != nil {
			// 연결을 버릴지는 조회 실패가 정한다.
			return fmt.Errorf("%v; verify state: %w", err, qerr)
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
		if err := b.execOnce(ctx, "KILL_CLIENT "+id); err != nil {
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
