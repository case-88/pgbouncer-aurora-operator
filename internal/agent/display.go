// §5.14 · internal/agent · C 연결: 표시와 자가 해제 감시
//
// 10초마다 SHOW STATE·SHOW TOTALS·SHOW SERVERS 를 읽고 1분마다 state·stats annotation 을 갱신한다. 표시일 뿐 판단이 아니다.
// paused 가 selfResumeAfter 를 넘기면 B 연결로 안전망 RESUME 을 보내고 Ack.selfResumed 에 남긴다(Manager 부재만 완화).
package agent

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// AnnotationStore 는 자기 Pod 의 state·stats annotation 쓰기다.
type AnnotationStore interface {
	StoreDisplay(ctx context.Context, state, stats string) error
}

// State 는 state annotation 의 내용이다. 부가 명령 실패와 마지막 적용 표시를 담는다.
type State struct {
	mu sync.Mutex
	v  stateDoc
}

type stateDoc struct {
	Paused      bool       `json:"paused"`
	PausedSince *time.Time `json:"pausedSince,omitempty"`
	LastApplied *applied   `json:"lastApplied,omitempty"`
	// ApplyErrors 는 필수 조각 실패(Ack 없음)의 최근 기록이다.
	ApplyErrors []string `json:"applyErrors,omitempty"`
	// BestEffortFailures 는 PAUSE·KILL_CLIENT 같은 부가 조각의 최근 실패다.
	BestEffortFailures []string  `json:"bestEffortFailures,omitempty"`
	ObservedAt         time.Time `json:"observedAt"`
}

type applied struct {
	ContractVersion   int32     `json:"contractVersion"`
	DesiredGeneration int64     `json:"desiredGeneration"`
	Mode              string    `json:"mode"`
	At                time.Time `json:"at"`
}

const keepFailures = 5

func (s *State) recordApplied(d contract.Desired, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.v.LastApplied = &applied{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration, Mode: string(d.ApplyMode), At: at.UTC()}
	s.v.ApplyErrors = nil
}

func (s *State) recordApplyError(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.v.ApplyErrors = appendCapped(s.v.ApplyErrors, msg)
}

func (s *State) recordBestEffortFailure(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.v.BestEffortFailures = appendCapped(s.v.BestEffortFailures, msg)
}

func appendCapped(list []string, msg string) []string {
	list = append(list, msg)
	if len(list) > keepFailures {
		list = list[len(list)-keepFailures:]
	}
	return list
}

func (s *State) snapshot(paused bool, pausedSince time.Time, now time.Time) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.v
	v.Paused = paused
	v.PausedSince = nil
	if paused && !pausedSince.IsZero() {
		t := pausedSince.UTC()
		v.PausedSince = &t
	}
	v.ObservedAt = now.UTC()
	b, _ := json.Marshal(v)
	return b
}

// statsDoc 은 stats annotation 이다. avg_* 는 넣지 않는다. total_* 와 host 별 연결 수, 관측 시각.
type statsDoc struct {
	Totals     map[string]string `json:"totals,omitempty"`
	Hosts      map[string]int    `json:"hosts,omitempty"`
	ObservedAt time.Time         `json:"observedAt"`
}

// Display 는 C 연결 주체다.
type Display struct {
	C               *link
	B               *link // 안전망 RESUME
	Store           AnnotationStore
	State           *State
	Clock           func() time.Time
	Log             Logger
	SelfResumeAfter time.Duration
	// OnSelfResume 은 Ack.selfResumed 를 남긴다.
	OnSelfResume func(ctx context.Context) error
	// ReadEvery·PublishEvery 는 1차 값(10초·1분)이다. 테스트가 줄인다.
	ReadEvery, PublishEvery time.Duration
	NewTimer                func(d time.Duration) <-chan time.Time

	mu          sync.Mutex
	paused      bool
	pausedSince time.Time
	stats       statsDoc
}

// pauseIssued 는 Applier 가 PAUSE 를 발행한 시각이다. 이 시각부터 selfResumeAfter 를 잰다.
func (d *Display) pauseIssued(at time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.pausedSince.IsZero() {
		d.pausedSince = at
	}
}

// resumed 는 RESUME 이 성공했다는 뜻이다. 측정을 지운다.
func (d *Display) resumed() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pausedSince = time.Time{}
	d.paused = false
}

// Run 은 C 연결 loop 다. ctx 가 끝나면 연결을 닫고 돌아온다.
func (d *Display) Run(ctx context.Context) {
	defer d.C.drop()
	readEvery, publishEvery := d.ReadEvery, d.PublishEvery
	if readEvery <= 0 {
		readEvery = 10 * time.Second
	}
	if publishEvery <= 0 {
		publishEvery = time.Minute
	}
	lastPublish := time.Time{}
	for {
		now := d.Clock()
		d.observe(ctx, now)
		d.watchdog(ctx, now)
		if lastPublish.IsZero() || now.Sub(lastPublish) >= publishEvery {
			d.publish(ctx, now)
			lastPublish = now
		}
		select {
		case <-ctx.Done():
			return
		case <-d.NewTimer(readEvery):
		}
	}
}

// observe 는 SHOW STATE·SHOW TOTALS·SHOW SERVERS 한 회차다. 실패는 표시 실패일 뿐 판단이 아니다.
func (d *Display) observe(ctx context.Context, now time.Time) {
	rows, err := d.C.query(ctx, "SHOW STATE")
	if err != nil {
		d.Log.Error("SHOW STATE 실패", err)
		return
	}
	paused := false
	for _, r := range rows {
		if r["key"] == "paused" {
			paused = r["value"] == "yes"
		}
	}
	d.mu.Lock()
	d.paused = paused
	switch {
	case !paused:
		d.pausedSince = time.Time{}
	case d.pausedSince.IsZero():
		d.pausedSince = now // Agent 재시작 뒤 발견한 시각부터 잰다
	}
	d.mu.Unlock()

	totals, err := d.C.query(ctx, "SHOW TOTALS")
	if err != nil {
		d.Log.Error("SHOW TOTALS 실패", err)
		return
	}
	servers, err := d.C.query(ctx, "SHOW SERVERS")
	if err != nil {
		d.Log.Error("SHOW SERVERS 실패", err)
		return
	}
	st := statsDoc{Totals: map[string]string{}, Hosts: map[string]int{}, ObservedAt: now.UTC()}
	for _, r := range totals {
		if name := r["name"]; len(name) > 6 && name[:6] == "total_" {
			st.Totals[name] = r["value"]
		}
	}
	for _, r := range servers {
		if h := r["addr"]; h != "" {
			st.Hosts[h]++
		}
	}
	d.mu.Lock()
	d.stats = st
	d.mu.Unlock()
}

// watchdog 은 paused 가 selfResumeAfter 를 넘기면 안전망 RESUME 을 보낸다.
func (d *Display) watchdog(ctx context.Context, now time.Time) {
	if d.SelfResumeAfter <= 0 {
		return
	}
	d.mu.Lock()
	since, paused := d.pausedSince, d.paused
	d.mu.Unlock()
	if !paused || since.IsZero() || now.Sub(since) < d.SelfResumeAfter {
		return
	}
	if err := d.B.exec(ctx, "RESUME"); err != nil {
		d.Log.Error("안전망 RESUME 실패", err, "pausedSince", since)
		d.State.recordBestEffortFailure("self RESUME: " + err.Error())
		return
	}
	d.resumed()
	d.Log.Info("Manager 부재로 자가 RESUME 했다", "pausedSince", since, "after", d.SelfResumeAfter.String())
	if d.OnSelfResume != nil {
		if err := d.OnSelfResume(ctx); err != nil {
			d.Log.Error("selfResumed 기록 실패", err)
		}
	}
}

func (d *Display) publish(ctx context.Context, now time.Time) {
	d.mu.Lock()
	paused, since, st := d.paused, d.pausedSince, d.stats
	d.mu.Unlock()
	state := d.State.snapshot(paused, since, now)
	stats, _ := json.Marshal(sortedStats(st))
	if err := d.Store.StoreDisplay(ctx, string(state), string(stats)); err != nil {
		d.Log.Error("state·stats annotation 갱신 실패", err)
	}
}

// sortedStats 는 nil map 을 빈 map 으로 바꾼다. key 정렬은 encoding/json 이 한다.
func sortedStats(s statsDoc) statsDoc {
	if s.Totals == nil {
		s.Totals = map[string]string{}
	}
	if s.Hosts == nil {
		s.Hosts = map[string]int{}
	}
	return s
}
