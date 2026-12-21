package agent

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// AnnotationStore 는 표시용 state·stats annotation 쓰기다.
type AnnotationStore interface {
	StoreDisplay(ctx context.Context, state, stats string) error
}

// recentLimit 는 실패 목록에 남기는 최근 개수다.
const recentLimit = 5

// State 는 state annotation 에 실을 내용이다. Manager 의 판단 입력이 아니라 사람이 보는 표시다.
type State struct {
	mu sync.Mutex

	applyErrors      []string // 필수 적용 실패. 최근 다섯 개
	bestEffortErrors []string // PAUSE·KILL_CLIENT·정리 RESUME 실패. 최근 다섯 개

	lastContract   int32
	lastGeneration int64
	lastMode       string
	lastAppliedAt  time.Time

	active, paused string    // 마지막 SHOW STATE 의 값
	observedAt     time.Time // 그 관측 시각

	alreadyResumedAt time.Time // RESUME 이 검증된 "이미 해제됨" 으로 끝난 마지막 시각. 실패 목록과 구분해 표시한다(D-72)

	pgbouncerVersion  string // 마지막 SHOW VERSION 값. 1.25.0 미만이면 Ack 하지 않는다(D-48)
	userSecretWarning string // user Secret mount 에 userlist.txt 가 없다는 지금의 경고. 없으면 빈 문자열
	initWaiting       string // init container 가 기다리는 지금의 사유. sidecar 는 쓰지 않는다
}

func appendRecent(list []string, msg string) []string {
	list = append(list, msg)
	if len(list) > recentLimit {
		list = list[len(list)-recentLimit:]
	}
	return list
}

func (s *State) applyError(msg string) {
	s.mu.Lock()
	s.applyErrors = appendRecent(s.applyErrors, msg)
	s.mu.Unlock()
}

func (s *State) bestEffortError(msg string) {
	s.mu.Lock()
	s.bestEffortErrors = appendRecent(s.bestEffortErrors, msg)
	s.mu.Unlock()
}

func (s *State) applied(cv int32, gen int64, mode string, at time.Time) {
	s.mu.Lock()
	s.lastContract, s.lastGeneration, s.lastMode, s.lastAppliedAt = cv, gen, mode, at.UTC()
	s.mu.Unlock()
}

// resumedAlready 는 RESUME 이 검증된 "이미 해제됨" 으로 성공한 것을 표시한다.
func (s *State) resumedAlready(at time.Time) {
	s.mu.Lock()
	s.alreadyResumedAt = at
	s.mu.Unlock()
}

func (s *State) observed(active, paused string, at time.Time) {
	s.mu.Lock()
	s.active, s.paused, s.observedAt = active, paused, at.UTC()
	s.mu.Unlock()
}

func (s *State) version(v string) {
	s.mu.Lock()
	s.pgbouncerVersion = v
	s.mu.Unlock()
}

// userSecret 은 지금의 user Secret 경고를 바꾸고, 바뀌었는지 돌려준다(바뀔 때만 로그한다).
func (s *State) userSecret(warning string) (changed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed = s.userSecretWarning != warning
	s.userSecretWarning = warning
	return changed
}

func (s *State) waiting(reason string) {
	s.mu.Lock()
	s.initWaiting = reason
	s.mu.Unlock()
}

type stateDoc struct {
	InitWaiting       string    `json:"initWaiting,omitempty"`
	Active            string    `json:"active,omitempty"`
	Paused            string    `json:"paused,omitempty"`
	ObservedAt        time.Time `json:"observedAt,omitzero"`
	PgBouncerVersion  string    `json:"pgbouncerVersion,omitempty"`
	LastContract      int32     `json:"lastContract,omitempty"`
	LastGeneration    int64     `json:"lastGeneration,omitempty"`
	LastMode          string    `json:"lastMode,omitempty"`
	LastAppliedAt     time.Time `json:"lastAppliedAt,omitzero"`
	UserSecretWarning string    `json:"userSecretWarning,omitempty"`
	ApplyErrors       []string  `json:"applyErrors,omitempty"`
	BestEffortErrors  []string  `json:"bestEffortErrors,omitempty"`
	AlreadyResumedAt  time.Time `json:"alreadyResumedAt,omitzero"`
}

func (s *State) json() string {
	s.mu.Lock()
	doc := stateDoc{
		InitWaiting: s.initWaiting,
		Active:      s.active, Paused: s.paused, ObservedAt: s.observedAt, PgBouncerVersion: s.pgbouncerVersion,
		LastContract: s.lastContract, LastGeneration: s.lastGeneration, LastMode: s.lastMode, LastAppliedAt: s.lastAppliedAt,
		UserSecretWarning: s.userSecretWarning,
		ApplyErrors:       append([]string(nil), s.applyErrors...),
		BestEffortErrors:  append([]string(nil), s.bestEffortErrors...),
		AlreadyResumedAt:  s.alreadyResumedAt,
	}
	s.mu.Unlock()
	b, _ := json.Marshal(doc)
	return string(b)
}

// statsDoc 은 stats annotation 이다. total_* 은 누적값이라 관측 시각과 함께 둔다. avg_* 는 넣지 않는다.
type statsDoc struct {
	ObservedAt  time.Time        `json:"observedAt,omitzero"`
	Totals      map[string]int64 `json:"totals,omitempty"`
	ServersHost map[string]int   `json:"serversByHost,omitempty"`
}

// Display 는 C 연결 주체다. 표시와 자가 해제 감시만 한다. 판단하지 않는다.
type Display struct {
	C               *link // SHOW * 전용 장수 연결
	B               *link // 안전망 RESUME. Applier 와 같은 연결이다
	Store           AnnotationStore
	State           *State
	Clock           func() time.Time
	Log             Logger
	SelfResumeAfter time.Duration
	// OnSelfResume 은 pause 를 건 세대(tuple)의 Ack 에 selfResumed 를 남긴다. 아직 그 세대의 Ack 가 없으면
	// Applier 가 저장될 때 붙이도록 기억한다. 그 사이 더 새 세대가 Ack 됐으면 남기지 않는다.
	OnSelfResume func(ctx context.Context, tuple contract.Ack) error
	// CurrentAck 는 이 Pod 의 현재 Ack 다. 재시작 경로에서 발견한 pause 를 어느 세대에 묶을지 정한다.
	CurrentAck   func() (contract.Ack, bool)
	ReadEvery    time.Duration
	PublishEvery time.Duration

	// pauseMu 는 PAUSE 발행과 자가 RESUME 을 직렬로 만든다. 자가 RESUME 이 방금 나간 새 세대의 PAUSE 를 풀지 않게 한다.
	pauseMu sync.Mutex

	mu           sync.Mutex
	pausedSince  time.Time      // zero 면 재고 있지 않다
	pausedFor    contract.Ack   // pause 를 건 세대. 같은 세대의 재시도는 시계를 밀지 않는다. zero 면 아직 묶을 세대를 모른다
	pauseSeq     uint64         // notePause 마다 는다. 읽기가 질의 전에 본 값과 다르면 그 사이 PAUSE 가 나간 것이다
	pendingMarks []contract.Ack // 자가 RESUME 뒤 아직 기록하지 못한 selfResumed 의 세대들. 오래된 것부터, 세대마다 하나. zero 값은 세대를 모르는 기록이다
	stats        statsDoc
	lastPublish  time.Time
}

// notePause 는 Applier 가 세대 tuple 의 PAUSE 를 보낸 시각을 알린다. pauseMu 를 잡은 채, PAUSE 를 보낸 뒤에 부른다.
// 같은 세대의 재시도는 측정을 다시 시작하지 않는다 — 재시도마다 밀면 자가 RESUME 이 영원히 오지 않는다.
// 새 세대의 PAUSE 는 Manager 가 살아 있다는 뜻이므로 그 시각부터 다시 잰다.
func (d *Display) notePause(at time.Time, tuple contract.Ack) {
	d.mu.Lock()
	if d.pausedSince.IsZero() || d.pausedFor != tuple {
		d.pausedSince, d.pausedFor = at, tuple
	}
	d.pauseSeq++
	d.mu.Unlock()
}

// clearPause 는 RESUME 성공을 알린다.
func (d *Display) clearPause() {
	d.mu.Lock()
	d.pausedSince = time.Time{}
	d.mu.Unlock()
}

// bindAck 는 Ack 를 읽기 전에 발견한 pause 와, 그동안 한 자가 해제의 기록을 읽은 Ack 세대에 묶는다. Run 이 적용
// loop 를 시작하기 전에 부른다 — 그때의 Ack 가 pause 를 발견한 때의 세대다(재시작 경로와 같은 규칙). Ack 가 없는
// 새 Pod 면 묶을 세대가 없으므로 기록을 버린다.
func (d *Display) bindAck(ack contract.Ack, has bool) {
	t := contract.Ack{ContractVersion: ack.ContractVersion, AppliedGeneration: ack.AppliedGeneration}
	d.mu.Lock()
	defer d.mu.Unlock()
	if has && !d.pausedSince.IsZero() && d.pausedFor == (contract.Ack{}) {
		d.pausedFor = t
	}
	i := slices.Index(d.pendingMarks, contract.Ack{})
	if i < 0 {
		return
	}
	if has && !slices.Contains(d.pendingMarks, t) {
		d.pendingMarks[i] = t
	} else {
		d.pendingMarks = slices.Delete(d.pendingMarks, i, i+1)
	}
}

// Run 은 두 goroutine 이다. 관측(SHOW 읽기와 자가 해제 감시)은 ReadEvery 마다 돌고, Kubernetes API 를 부르는 게시
// (state·stats annotation, selfResumed 기록)는 따로 돈다. API 가 느리거나 멈춰도 자가 해제가 늦지 않게 나눈다.
// 표시 실패는 적용을 막지 않는다.
func (d *Display) Run(ctx context.Context) {
	done := make(chan struct{})
	go func() { defer close(done); d.publishLoop(ctx) }()
	defer func() { <-done }()
	t := time.NewTicker(d.ReadEvery)
	defer t.Stop()
	for {
		d.tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// tick 은 한 회차 읽기·자가 해제다. Kubernetes API 를 부르지 않는다. 테스트는 가짜 시계로 이것을 직접 부른다.
func (d *Display) tick(ctx context.Context) {
	now := d.Clock()
	d.read(ctx, now)
	d.watchdog(ctx, now)
}

// publishLoop 는 ReadEvery 마다 publish 를 부른다. 첫 게시는 첫 관측이 끝난 뒤가 되도록 한 주기 기다린다.
func (d *Display) publishLoop(ctx context.Context) {
	t := time.NewTicker(d.ReadEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		d.publish(ctx)
	}
}

// publish 는 남은 selfResumed 기록을 다시 시도하고, PublishEvery 가 지났으면 state·stats annotation 을 쓴다.
func (d *Display) publish(ctx context.Context) {
	d.retryMark(ctx)
	now := d.Clock()
	d.mu.Lock()
	due := d.lastPublish.IsZero() || now.Sub(d.lastPublish) >= d.PublishEvery
	stats := d.stats
	d.mu.Unlock()
	if !due || d.Store == nil {
		return
	}
	b, _ := json.Marshal(stats)
	if err := d.Store.StoreDisplay(ctx, d.State.json(), string(b)); err != nil {
		if ctx.Err() == nil {
			d.Log.Error("publish display annotations", err)
		}
		return
	}
	d.mu.Lock()
	d.lastPublish = now
	d.mu.Unlock()
}

func (d *Display) read(ctx context.Context, now time.Time) {
	d.mu.Lock()
	seq := d.pauseSeq
	d.mu.Unlock()
	rows, err := d.C.query(ctx, "SHOW STATE")
	if err != nil {
		if ctx.Err() == nil {
			d.Log.Error("SHOW STATE", err)
		}
		return
	}
	st := stateRows(rows)
	paused := st["paused"]
	if paused == "" {
		paused = "no" // 행이 없으면 paused=no 로 읽는다
	}
	d.State.observed(st["active"], paused, now)
	d.mu.Lock()
	switch {
	case paused == "yes":
		if d.pausedSince.IsZero() {
			d.pausedSince = now // 재시작 경로: 실제 시작 시각을 추측하지 않고 발견한 시각부터 잰다
			d.pausedFor = contract.Ack{}
		}
		// 재시작 경로의 pause 는 이 Pod 의 현재 Ack 세대에 묶는다. Ack 를 아직 읽지 못했으면 읽은 뒤의 회차에서 묶는다.
		if d.pausedFor == (contract.Ack{}) && d.CurrentAck != nil {
			if a, ok := d.CurrentAck(); ok {
				d.pausedFor = contract.Ack{ContractVersion: a.ContractVersion, AppliedGeneration: a.AppliedGeneration}
			}
		}
	case d.pauseSeq == seq:
		// 질의 뒤에 새 PAUSE 가 나갔으면 그 측정은 이 관측보다 새롭다. 지우지 않는다.
		d.pausedSince = time.Time{}
	}
	d.mu.Unlock()

	stats := statsDoc{ObservedAt: now.UTC()}
	if rows, err := d.C.query(ctx, "SHOW TOTALS"); err == nil {
		stats.Totals = make(map[string]int64)
		for _, r := range rows {
			if name := r["name"]; strings.HasPrefix(name, "total_") {
				if v, perr := parseInt(r["value"]); perr == nil {
					stats.Totals[name] = v
				}
			}
		}
	} else if ctx.Err() == nil {
		d.Log.Error("SHOW TOTALS", err)
	}
	if rows, err := d.C.query(ctx, "SHOW SERVERS"); err == nil {
		stats.ServersHost = make(map[string]int)
		for _, r := range rows {
			if addr := r["addr"]; addr != "" {
				stats.ServersHost[addr]++
			}
		}
	} else if ctx.Err() == nil {
		d.Log.Error("SHOW SERVERS", err)
	}
	d.mu.Lock()
	d.stats = stats
	d.mu.Unlock()
}

// watchdog 은 pause 가 SelfResumeAfter 를 넘기면 B 로 RESUME 을 보낸다. Manager 부재만 완화한다.
// selfResumed 기록은 Kubernetes API 를 부르므로 여기서 하지 않고 publish 에 넘긴다.
func (d *Display) watchdog(ctx context.Context, now time.Time) {
	d.mu.Lock()
	since, tuple := d.pausedSince, d.pausedFor
	d.mu.Unlock()
	if since.IsZero() || now.Sub(since) < d.SelfResumeAfter {
		return
	}
	// PAUSE 발행과 직렬로 만든 뒤 다시 확인한다. 그 사이 새 세대의 PAUSE 가 나갔으면 그 pause 는 풀지 않는다.
	// 측정을 지우는 것까지 잠금 안에서 한다 — 놓은 뒤에 지우면 그 사이 나간 새 PAUSE 의 측정을 지운다.
	d.pauseMu.Lock()
	defer d.pauseMu.Unlock()
	d.mu.Lock()
	same := d.pausedSince.Equal(since) && d.pausedFor == tuple
	d.mu.Unlock()
	if !same {
		return
	}
	// B 는 끊긴 재사용 연결에서 실패한 RESUME 을 새 연결로 한 번 더 보낸다(link.run). 보낸 횟수를 센다.
	sent := 0
	err := d.B.do(ctx, func(ctx context.Context, c Admin) error {
		sent++
		return c.Exec(ctx, "RESUME")
	})
	already := alreadyResumed(err)
	if already && sent == 1 {
		// 다른 경로가 먼저 풀었다. 이 Agent 가 푼 것이 아니므로 selfResumed 를 남기지 않는다.
		d.clearPause()
		return
	}
	if err != nil && !already {
		if ctx.Err() == nil {
			d.Log.Error("self RESUME", err)
			d.State.bestEffortError("self RESUME: " + err.Error())
		}
		return
	}
	// 다시 보낸 RESUME 이 "이미 해제됨" 을 받은 것도 자가 해제로 적는다. 첫 RESUME 이 PgBouncer 에서 실행되고 응답만 잃었을 수
	// 있고, 그 기록이 빠지면 Manager 는 pause 가 유지된다고 믿는다. 다른 경로(resume 세대·정리 RESUME)가 풀었다면 그 RESUME 이
	// 같은 B 를 방금 썼으므로 첫 시도가 끊긴 연결을 만나지 않는다.
	d.Log.Info("self resumed after pause timeout", "pausedSince", since.UTC())
	// 측정을 지우는 것과 기록을 남기는 것을 한 잠금 구간에서 하고, 세대는 지금의 pausedFor 로 읽는다. RESUME 을 보내는
	// 사이 bindAck 가 세대를 묶었으면 그 세대로 남고, 아직이면 zero 로 남아 뒤에 오는 bindAck 가 묶는다. 구간을 나누거나
	// RESUME 전에 읽은 tuple 을 쓰면 그 사이에 끝난 bindAck 가 이 기록을 보지 못해 세대 없는 기록이 영영 남는다.
	// 앞 세대의 기록이 아직 남아 있어도 덮어쓰지 않고 뒤에 잇는다.
	d.mu.Lock()
	d.pausedSince = time.Time{}
	if !slices.Contains(d.pendingMarks, d.pausedFor) {
		d.pendingMarks = append(d.pendingMarks, d.pausedFor)
	}
	d.mu.Unlock()
}

// exitResumeTimeout 은 종료할 때 남은 pause 를 푸는 RESUME 한 번의 마감이다. 종료 유예 시간 안에 끝나야 한다.
const exitResumeTimeout = 2 * time.Second

// releaseOnExit 는 Agent 가 끝날 때 재고 있던 pause 를 RESUME 한 번으로 푼다. Run 의 ctx 는 이미 끝났으므로 별도 마감을 쓴다.
// Pod 가 지워지는 중이면 PgBouncer 도 SIGTERM 을 받고 client 가 모두 끊길 때까지 기다리며 끝난다(1.25.2 main.c
// handle_sigterm). paused 면 기다리는 client 의 질의가 풀리지 않으므로 종료 유예가 끝날 때까지 끊기지 않을 수 있다.
func (d *Display) releaseOnExit() {
	d.mu.Lock()
	measuring := !d.pausedSince.IsZero()
	d.mu.Unlock()
	if !measuring {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), exitResumeTimeout)
	defer cancel()
	d.pauseMu.Lock()
	defer d.pauseMu.Unlock()
	if err := d.B.exec(ctx, "RESUME"); err != nil && !alreadyResumed(err) {
		d.Log.Error("RESUME on exit", err)
		return
	}
	d.clearPause()
	d.Log.Info("released pause on exit")
}

// retryMark 는 아직 남기지 못한 selfResumed 를 다시 기록한다. 실패하면 다음 게시 회차에 또 시도한다.
// Ack 가 아직 없는 세대는 Applier 가 기억하므로 여기서는 성공으로 보고 지운다.
// 세대를 모르는 기록(Ack 를 읽기 전의 자가 해제)은 bindAck 가 세대를 정할 때까지 기다린다.
func (d *Display) retryMark(ctx context.Context) {
	if d.OnSelfResume == nil {
		return
	}
	d.mu.Lock()
	marks := slices.Clone(d.pendingMarks)
	d.mu.Unlock()
	for _, m := range marks {
		if m == (contract.Ack{}) {
			continue
		}
		if err := d.OnSelfResume(ctx, m); err != nil {
			if ctx.Err() == nil {
				d.Log.Error("record selfResumed", err)
			}
			return
		}
		d.mu.Lock()
		if i := slices.Index(d.pendingMarks, m); i >= 0 {
			d.pendingMarks = slices.Delete(d.pendingMarks, i, i+1)
		}
		d.mu.Unlock()
	}
}
