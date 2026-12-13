package agent

import (
	"context"
	"encoding/json"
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

type stateDoc struct {
	Active           string    `json:"active,omitempty"`
	Paused           string    `json:"paused,omitempty"`
	ObservedAt       time.Time `json:"observedAt,omitzero"`
	LastContract     int32     `json:"lastContract,omitempty"`
	LastGeneration   int64     `json:"lastGeneration,omitempty"`
	LastMode         string    `json:"lastMode,omitempty"`
	LastAppliedAt    time.Time `json:"lastAppliedAt,omitzero"`
	ApplyErrors      []string  `json:"applyErrors,omitempty"`
	BestEffortErrors []string  `json:"bestEffortErrors,omitempty"`
	AlreadyResumedAt time.Time `json:"alreadyResumedAt,omitzero"`
}

func (s *State) json() string {
	s.mu.Lock()
	doc := stateDoc{
		Active: s.active, Paused: s.paused, ObservedAt: s.observedAt,
		LastContract: s.lastContract, LastGeneration: s.lastGeneration, LastMode: s.lastMode, LastAppliedAt: s.lastAppliedAt,
		ApplyErrors:      append([]string(nil), s.applyErrors...),
		BestEffortErrors: append([]string(nil), s.bestEffortErrors...),
		AlreadyResumedAt: s.alreadyResumedAt,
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
	// OnSelfResume 은 pause 를 건 세대(tuple)의 Ack 에 selfResumed 를 남긴다. 그 사이 다른 세대가 Ack 됐으면 남기지 않는다.
	OnSelfResume func(ctx context.Context, tuple contract.Ack) error
	// CurrentAck 는 이 Pod 의 현재 Ack 다. 재시작 경로에서 발견한 pause 를 어느 세대에 묶을지 정한다.
	CurrentAck   func() (contract.Ack, bool)
	ReadEvery    time.Duration
	PublishEvery time.Duration

	// pauseMu 는 PAUSE 발행과 자가 RESUME 을 직렬로 만든다. 자가 RESUME 이 방금 나간 새 세대의 PAUSE 를 풀지 않게 한다.
	pauseMu sync.Mutex

	mu          sync.Mutex
	pausedSince time.Time     // zero 면 재고 있지 않다
	pausedFor   contract.Ack  // pause 를 건 세대. 같은 세대의 재시도는 시계를 밀지 않는다
	pendingMark *contract.Ack // 자가 RESUME 뒤 아직 기록하지 못한 selfResumed 의 세대
	stats       statsDoc
	lastPublish time.Time
}

// notePause 는 Applier 가 세대 tuple 의 PAUSE 를 발행하는 시각을 알린다. pauseMu 를 잡은 채 부른다.
// 같은 세대의 재시도는 측정을 다시 시작하지 않는다 — 재시도마다 밀면 자가 RESUME 이 영원히 오지 않는다.
// 새 세대의 PAUSE 는 Manager 가 살아 있다는 뜻이므로 그 시각부터 다시 잰다.
func (d *Display) notePause(at time.Time, tuple contract.Ack) {
	d.mu.Lock()
	if d.pausedSince.IsZero() || d.pausedFor != tuple {
		d.pausedSince, d.pausedFor = at, tuple
	}
	d.mu.Unlock()
}

// clearPause 는 RESUME 성공을 알린다.
func (d *Display) clearPause() {
	d.mu.Lock()
	d.pausedSince = time.Time{}
	d.mu.Unlock()
}

// Run 은 ReadEvery 마다 읽고 PublishEvery 마다 annotation 을 갱신한다. 표시 실패는 적용을 막지 않는다.
func (d *Display) Run(ctx context.Context) {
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

// tick 은 한 회차 읽기·자가 해제·게시다. 테스트는 가짜 시계로 이것을 직접 부른다.
func (d *Display) tick(ctx context.Context) {
	now := d.Clock()
	d.read(ctx, now)
	d.watchdog(ctx, now)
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
	case paused == "yes" && d.pausedSince.IsZero():
		d.pausedSince = now // 재시작 경로: 실제 시작 시각을 추측하지 않고 발견한 시각부터 잰다
		d.pausedFor = contract.Ack{}
		if d.CurrentAck != nil {
			if a, ok := d.CurrentAck(); ok {
				d.pausedFor = contract.Ack{ContractVersion: a.ContractVersion, AppliedGeneration: a.AppliedGeneration}
			}
		}
	case paused != "yes":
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
func (d *Display) watchdog(ctx context.Context, now time.Time) {
	d.retryMark(ctx)
	d.mu.Lock()
	since, tuple := d.pausedSince, d.pausedFor
	d.mu.Unlock()
	if since.IsZero() || now.Sub(since) < d.SelfResumeAfter {
		return
	}
	// PAUSE 발행과 직렬로 만든 뒤 다시 확인한다. 그 사이 새 세대의 PAUSE 가 나갔으면 그 pause 는 풀지 않는다.
	d.pauseMu.Lock()
	d.mu.Lock()
	same := d.pausedSince.Equal(since) && d.pausedFor == tuple
	d.mu.Unlock()
	if !same {
		d.pauseMu.Unlock()
		return
	}
	err := d.B.exec(ctx, "RESUME")
	d.pauseMu.Unlock()
	if alreadyResumed(err) {
		// 다른 경로가 먼저 풀었다. 이 Agent 가 푼 것이 아니므로 selfResumed 를 남기지 않는다.
		d.clearPause()
		return
	}
	if err != nil {
		if ctx.Err() == nil {
			d.Log.Error("self RESUME", err)
			d.State.bestEffortError("self RESUME: " + err.Error())
		}
		return
	}
	d.clearPause()
	d.Log.Info("self resumed after pause timeout", "pausedSince", since.UTC())
	d.mu.Lock()
	d.pendingMark = &tuple
	d.mu.Unlock()
	d.retryMark(ctx)
}

// retryMark 는 아직 남기지 못한 selfResumed 를 다시 기록한다. 실패하면 다음 tick 에 또 시도한다.
func (d *Display) retryMark(ctx context.Context) {
	d.mu.Lock()
	p := d.pendingMark
	d.mu.Unlock()
	if p == nil || d.OnSelfResume == nil {
		return
	}
	if err := d.OnSelfResume(ctx, *p); err != nil {
		if ctx.Err() == nil {
			d.Log.Error("record selfResumed", err)
		}
		return
	}
	d.mu.Lock()
	if d.pendingMark == p {
		d.pendingMark = nil
	}
	d.mu.Unlock()
}
