package runtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

type edges struct {
	mu  sync.Mutex
	got []control.ApprovalEvent
	ch  chan struct{}
}

func newEdges() *edges { return &edges{ch: make(chan struct{}, 16)} }

func (e *edges) deliver(_ observation.CRKey, ev control.ApprovalEvent) {
	e.mu.Lock()
	e.got = append(e.got, ev)
	e.mu.Unlock()
	e.ch <- struct{}{}
}

func (e *edges) ids() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.got))
	for i, ev := range e.got {
		out[i] = ev.ID
	}
	return out
}

func mustSpec(t *testing.T, s string) *cron.SpecSchedule {
	t.Helper()
	sch, err := cron.ParseStandard(s)
	if err != nil {
		t.Fatal(err)
	}
	return sch.(*cron.SpecSchedule)
}

func TestSchedulerOccurrences(t *testing.T) {
	now := time.Date(2026, 8, 31, 3, 30, 0, 0, time.UTC)
	cases := []struct{ spec, next, last string }{
		{"0 3 * * *", "2026-09-01T03:00:00Z", "2026-08-31T03:00:00Z"},
		{"0 0 29 2 *", "2028-02-29T00:00:00Z", "2024-02-29T00:00:00Z"},
		{"@daily", "2026-09-01T00:00:00Z", "2026-08-31T00:00:00Z"},
	}
	for _, c := range cases {
		sch := mustSpec(t, c.spec)
		if got := nextOccurrence(sch, now).Format(time.RFC3339); got != c.next {
			t.Errorf("%s next = %s, want %s", c.spec, got, c.next)
		}
		if got := lastOccurrence(sch, now).Format(time.RFC3339); got != c.last {
			t.Errorf("%s last = %s, want %s", c.spec, got, c.last)
		}
	}
	if got := cronEventID(time.Date(2026, 8, 31, 3, 0, 0, 0, time.UTC)); got != "cron:2026-08-31T03:00:00Z" {
		t.Fatalf("event id = %s", got)
	}
	if n := nextOccurrence(mustSpec(t, "0 0 30 2 *"), now); !n.IsZero() {
		t.Fatalf("a date that never occurs must have no next, got %v", n)
	}
	// 2096-02-29 다음 발생은 2104-02-29 다(2100 은 윤년이 아니다). 5년 검색 한도를 부재로 읽지 않는다.
	if got := nextOccurrence(mustSpec(t, "0 0 29 2 *"), time.Date(2096, 3, 1, 0, 0, 0, 0, time.UTC)); got.Year() != 2104 {
		t.Fatalf("next after 2096-03-01 = %v", got)
	}
}

func TestSchedulerSet(t *testing.T) {
	clock := clocktest.New(time.Date(2026, 8, 31, 3, 30, 0, 0, time.UTC))
	e := newEdges()
	s := NewScheduler(clock, e.deliver)
	key := observation.CRKey{Namespace: "db", Name: "orders"}

	// 창이 지난 뒤 재시작: 처리하지 않은 예정이면 edge 하나를 즉시 전달한다.
	if err := s.Set(key, "0 3 * * *", ""); err != nil {
		t.Fatal(err)
	}
	if ids := e.ids(); len(ids) != 1 || ids[0] != "cron:2026-08-31T03:00:00Z" {
		t.Fatalf("missed edge = %v", ids)
	}
	// 평소 tick: 같은 문자열은 아무것도 하지 않는다.
	if err := s.Set(key, "0 3 * * *", ""); err != nil || len(e.ids()) != 1 {
		t.Fatalf("same spec re-delivered: %v %v", err, e.ids())
	}
	if got := s.entries[key].next.Format(time.RFC3339); got != "2026-09-01T03:00:00Z" {
		t.Fatalf("next = %s", got)
	}
	// 이미 처리한 edge 는 복원하지 않는다.
	s.Remove(key)
	if err := s.Set(key, "0 3 * * *", "cron:2026-08-31T03:00:00Z"); err != nil || len(e.ids()) != 1 {
		t.Fatalf("processed edge re-delivered: %v %v", err, e.ids())
	}
	// 창을 바꾸면 새로 파싱한다.
	if err := s.Set(key, "0 4 * * *", "cron:2026-08-31T03:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if got := s.entries[key].next.Format(time.RFC3339); got != "2026-08-31T04:00:00Z" {
		t.Fatalf("next after change = %s", got)
	}

	// 잘못된 식: error 한 번, 같은 문자열은 다시 파싱하지 않고 같은 error.
	bad := observation.CRKey{Namespace: "db", Name: "bad"}
	err1 := s.Set(bad, "bad", "")
	if err1 == nil {
		t.Fatal("an invalid expression must fail")
	}
	entry := s.entries[bad]
	if err2 := s.Set(bad, "bad", ""); err2 != err1 || s.entries[bad] != entry {
		t.Fatalf("the same invalid string must not be parsed again: %v %v", err1, err2)
	}
	// 상대 일정은 거부한다. @daily 는 받는다.
	if err := s.Set(bad, "@every 90m", ""); err != errRelativeSchedule {
		t.Fatalf("@every = %v", err)
	}
	if err := s.Set(bad, "@daily", "cron:2026-08-31T00:00:00Z"); err != nil {
		t.Fatalf("@daily = %v", err)
	}
	t.Logf("edges=%v", e.ids())
}

func TestSchedulerRun(t *testing.T) {
	clock := clocktest.New(time.Date(2026, 8, 31, 2, 0, 0, 0, time.UTC))
	e := newEdges()
	s := NewScheduler(clock, e.deliver)
	key := observation.CRKey{Namespace: "db", Name: "orders"}
	if err := s.Set(key, "0 3 * * *", "cron:2026-08-30T03:00:00Z"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitPending(t, clock)
	clock.Advance(time.Hour)
	select {
	case <-e.ch:
	case <-time.After(5 * time.Second):
		t.Fatal("edge not delivered at the scheduled time")
	}
	if ids := e.ids(); len(ids) != 1 || ids[0] != "cron:2026-08-31T03:00:00Z" {
		t.Fatalf("edges = %v", ids)
	}

	// 자는 동안 창을 바꾸면(03:00 → 03:30) 새 예정에 깬다. 옛 예정(다음 날 03:00)의 timer 가 남아 있어도
	// 30분 전진으로는 발화하지 않으므로, 도착한 edge 는 새 창의 것이어야 한다.
	waitPending(t, clock)
	if err := s.Set(key, "30 3 * * *", "cron:2026-08-30T03:30:00Z"); err != nil {
		t.Fatal(err)
	}
	if ids := e.ids(); len(ids) != 1 {
		t.Fatalf("an already processed occurrence must not be restored: %v", ids)
	}
	clock.Advance(30 * time.Minute)
	select {
	case <-e.ch:
	case <-time.After(5 * time.Second):
		t.Fatal("changed window did not fire")
	}
	if ids := e.ids(); len(ids) != 2 || ids[1] != "cron:2026-08-31T03:30:00Z" {
		t.Fatalf("after change edges = %v", ids)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func waitPending(t *testing.T, c *clocktest.FakeClock) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for c.Pending() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("scheduler never armed a timer")
		}
		time.Sleep(time.Millisecond)
	}
}
