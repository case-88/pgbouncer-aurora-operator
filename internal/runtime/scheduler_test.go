package runtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/robfig/cron/v3"
	"k8s.io/client-go/tools/record"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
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
	// 창을 바꾸면 새로 파싱한다. 새 식의 지난 발생(08-30 04:00)이 처리한 승인(08-31 03:00)보다 옛 시각이면
	// 복원하지 않는다.
	if err := s.Set(key, "0 4 * * *", "cron:2026-08-31T03:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if ids := e.ids(); len(ids) != 1 {
		t.Fatalf("an occurrence older than the processed approval was restored: %v", ids)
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

func TestSchedulerTimezonePrefixWithoutSchedule(t *testing.T) {
	now := time.Date(2026, 8, 31, 3, 30, 0, 0, time.UTC)
	for _, spec := range []string{"TZ=UTC", "CRON_TZ=Asia/Seoul", "TZ=Asia/Seoul\t0 3 * * *"} {
		t.Run(spec, func(t *testing.T) {
			clock := clocktest.New(now)
			e := newEdges()
			s := NewScheduler(clock, e.deliver)
			bad := observation.CRKey{Namespace: "db", Name: "bad"}
			if err := s.Set(bad, spec, ""); err == nil {
				t.Errorf("Set(%q) = nil, want an error", spec)
			}
			if !s.mu.TryLock() {
				t.Fatal("Set left the scheduler lock held")
			}
			s.mu.Unlock()
			if !s.entries[bad].next.IsZero() {
				t.Fatalf("invalid schedule has a next occurrence: %v", s.entries[bad].next)
			}
			if ids := e.ids(); len(ids) != 0 {
				t.Fatalf("invalid schedule delivered edges: %v", ids)
			}

			// 같은 Scheduler 에 다른 CR 을 정상 등록하고, 제거하고, Run 을 종료할 수 있다.
			good := observation.CRKey{Namespace: "db", Name: "good"}
			if err := s.Set(good, "TZ=UTC 0 3 * * *", "cron:2026-08-30T03:00:00Z"); err != nil {
				t.Fatalf("valid schedule after invalid one: %v", err)
			}
			if got := s.entries[good].next.Format(time.RFC3339); got != "2026-09-01T03:00:00Z" {
				t.Fatalf("next = %s", got)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.Run(ctx) }()
			waitPending(t, clock)
			s.Remove(good)
			if _, ok := s.entries[good]; ok {
				t.Fatal("Remove left the entry")
			}
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Run did not stop")
			}
		})
	}
}

func TestSchedulerValidTimezonePrefix(t *testing.T) {
	now := time.Date(2026, 8, 31, 3, 30, 0, 0, time.UTC)
	for _, spec := range []string{"TZ=Asia/Seoul 0 3 * * *", "CRON_TZ=Asia/Seoul 0 3 * * *"} {
		t.Run(spec, func(t *testing.T) {
			clock := clocktest.New(now)
			e := newEdges()
			s := NewScheduler(clock, e.deliver)
			key := observation.CRKey{Namespace: "db", Name: "orders"}
			if err := s.Set(key, spec, "cron:2026-08-30T18:00:00Z"); err != nil {
				t.Fatalf("Set(%q) = %v", spec, err)
			}
			entry := s.entries[key]
			if got := entry.next.UTC().Format(time.RFC3339); got != "2026-08-31T18:00:00Z" {
				t.Fatalf("next = %s", got)
			}
			if got := lastOccurrence(entry.sch, now).UTC().Format(time.RFC3339); got != "2026-08-30T18:00:00Z" {
				t.Fatalf("last = %s", got)
			}
			if ids := e.ids(); len(ids) != 0 {
				t.Fatalf("processed edge restored: %v", ids)
			}
		})
	}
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

// 잠든 사이 항목의 예정이 바뀌거나 등록이 지워지면 옛 예정의 timer 가 깨워도 edge 를 보내지 않는다.
// fire 는 timer 가 깨운 Run 이 부르는 동기 함수라 직접 불러 확인한다.
func TestSchedulerFireRechecksEntry(t *testing.T) {
	clock := clocktest.New(time.Date(2026, 8, 31, 2, 0, 0, 0, time.UTC))
	e := newEdges()
	s := NewScheduler(clock, e.deliver)
	key := observation.CRKey{Namespace: "db", Name: "orders"}
	if err := s.Set(key, "0 3 * * *", "cron:2026-08-30T03:00:00Z"); err != nil {
		t.Fatal(err)
	}
	stale := time.Date(2026, 8, 31, 3, 0, 0, 0, time.UTC)
	// 양성 대조: 항목의 예정과 같은 시각이면 전달하고 다음 예정(09-01 03:00)으로 넘어간다.
	s.fire(key, stale)
	if ids := e.ids(); len(ids) != 1 || ids[0] != "cron:2026-08-31T03:00:00Z" {
		t.Fatalf("a timer matching the entry must deliver its edge: %v", ids)
	}
	next := s.entries[key].next
	if got := next.Format(time.RFC3339); got != "2026-09-01T03:00:00Z" {
		t.Fatalf("next = %s", got)
	}
	// 같은 key 의 예정이 달라졌다. 옛 예정(08-31 03:00)의 timer 는 버린다.
	s.fire(key, stale)
	if ids := e.ids(); len(ids) != 1 {
		t.Fatalf("a stale timer delivered %v", ids)
	}
	// 등록이 지워졌다. 그 예정의 timer 도 버린다.
	s.Remove(key)
	s.fire(key, next)
	if ids := e.ids(); len(ids) != 1 {
		t.Fatalf("a removed entry delivered %v", ids)
	}
}

// 깨어난 시각이 예정을 여러 번 넘겼으면(시계 점프·늦은 깨움) 지난 예정마다 전달하지 않고 가장 최근 것 하나만 전달한다.
func TestSchedulerRunDeliversOnlyLatestPastOccurrence(t *testing.T) {
	clock := clocktest.New(time.Date(2026, 8, 31, 2, 0, 30, 0, time.UTC))
	e := newEdges()
	s := NewScheduler(clock, e.deliver)
	key := observation.CRKey{Namespace: "db", Name: "orders"}
	if err := s.Set(key, "* * * * *", "cron:2026-08-31T02:00:00Z"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitPending(t, clock)
	// 02:01 의 timer 가 깨울 때 시계는 02:10:30 이다. 02:01~02:10 의 예정 열 개가 지났다.
	clock.Advance(10 * time.Minute)
	select {
	case <-e.ch:
	case <-time.After(5 * time.Second):
		t.Fatal("no edge after the clock jump")
	}
	// Run 이 다음 timer 를 걸었으면 지난 예정 처리를 끝낸 것이다.
	waitPending(t, clock)
	if ids := e.ids(); len(ids) != 1 || ids[0] != "cron:2026-08-31T02:10:00Z" {
		t.Fatalf("edges after the clock jump = %v, want only cron:2026-08-31T02:10:00Z", ids)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := s.entries[key].next.Format(time.RFC3339); got != "2026-08-31T02:11:00Z" {
		t.Fatalf("next = %s", got)
	}
}

func TestNewerThanProcessed(t *testing.T) {
	at := time.Date(2026, 8, 31, 3, 0, 0, 0, time.UTC)
	for id, want := range map[string]bool{
		"": true, "garbage": true, "cron:2026-08-31T03:00:00Z": false, "cron:2026-08-30T03:00:00Z": true,
		"startup:2026-08-31T05:00:00Z": false, "startup:2026-08-31T02:00:00Z": true,
		// startup ID 는 초 아래까지 적는다. 읽지 못하면 "처리한 것이 없다" 로 보아 true 가 된다.
		"startup:2026-08-31T03:00:00.5Z": false, "startup:2026-08-31T02:59:59.999999999Z": true,
	} {
		if got := newerThanProcessed(at, id); got != want {
			t.Errorf("newerThanProcessed(%q) = %v, want %v", id, got, want)
		}
	}
}

// startup ID 는 리더 수명마다 달라야 한다. 같은 초에 시작한 두 리더 수명의 ID 가 같으면 뒤 리더의 edge 가 판정되지 않는다.
func TestStartupEventIDDiffersWithinTheSameSecond(t *testing.T) {
	first := time.Date(2026, 3, 1, 0, 0, 0, 100_000_000, time.UTC)
	second := time.Date(2026, 3, 1, 0, 0, 0, 900_000_000, time.UTC)
	a, b := startupEventID(first), startupEventID(second)
	if a != "startup:2026-03-01T00:00:00.1Z" || b != "startup:2026-03-01T00:00:00.9Z" {
		t.Fatalf("startup ids = %q, %q", a, b)
	}
	// 정각이면 초 아래를 적지 않는다. UTC 가 아닌 시각도 UTC 로 적는다.
	seoul := time.FixedZone("KST", 9*60*60)
	if got := startupEventID(time.Date(2026, 3, 1, 9, 0, 0, 0, seoul)); got != "startup:2026-03-01T00:00:00Z" {
		t.Fatalf("startup id on the second = %q", got)
	}
	// Scheduler 는 이 ID 를 처리한 시각으로 읽는다. 두 시작 시각 사이의 예정은 앞 ID 보다 새롭고 뒤 ID 보다는 새롭지 않다.
	between := time.Date(2026, 3, 1, 0, 0, 0, 500_000_000, time.UTC)
	if !newerThanProcessed(between, a) || newerThanProcessed(between, b) {
		t.Fatalf("newerThanProcessed(%v) = %v for %q, %v for %q", between, newerThanProcessed(between, a), a, newerThanProcessed(between, b), b)
	}
}

func TestLatchKeepsNewestAndConsumesOnlyItsID(t *testing.T) {
	a := newActor(&Manager{}, observation.CRKey{Name: "x"})
	a.setLatch(control.ApprovalEvent{ID: "cron:1"})
	a.setLatch(control.ApprovalEvent{ID: "cron:2"})
	a.consumeLatch("cron:1")
	if l := a.latched(); l == nil || l.ID != "cron:2" {
		t.Fatalf("latch after consuming an older id = %+v", l)
	}
	a.consumeLatch("cron:2")
	if a.latched() != nil {
		t.Fatal("latch not consumed")
	}
}

// Scheduler 의 Set 과 fire 는 잠금 밖에서 전달하므로 옛 예정의 edge 가 새 예정의 edge 보다 늦게 도착할 수 있다.
// 늦게 온 옛 edge 는 이미 든 새 edge 를 덮지 못한다.
func TestLatchKeepsLaterOccurrenceWhenOlderEdgeArrivesLate(t *testing.T) {
	a := newActor(&Manager{}, observation.CRKey{Name: "x"})
	newer := time.Date(2026, 8, 31, 3, 0, 0, 0, time.UTC)
	older := newer.Add(-24 * time.Hour)
	a.setLatch(control.ApprovalEvent{ID: cronEventID(newer), Source: SourceCron, OccurredAt: newer})
	a.setLatch(control.ApprovalEvent{ID: cronEventID(older), Source: SourceCron, OccurredAt: older})
	if l := a.latched(); l == nil || l.ID != "cron:2026-08-31T03:00:00Z" {
		t.Fatalf("latch after an older edge arrived late = %+v, want cron:2026-08-31T03:00:00Z", l)
	}
	// 더 늦은 예정의 edge 는 그대로 덮는다.
	latest := newer.Add(24 * time.Hour)
	a.setLatch(control.ApprovalEvent{ID: cronEventID(latest), Source: SourceCron, OccurredAt: latest})
	if l := a.latched(); l == nil || l.ID != "cron:2026-09-01T03:00:00Z" {
		t.Fatalf("latch after a later edge = %+v, want cron:2026-09-01T03:00:00Z", l)
	}
}

// 잘못된 upgradeWindow 는 문자열마다 Warning event 하나만 남긴다.
func TestInvalidWindowWarnsOncePerString(t *testing.T) {
	rec := record.NewFakeRecorder(10)
	clock := clocktest.New(time.Date(2026, 8, 31, 0, 0, 0, 0, time.UTC))
	m := &Manager{deps: Deps{Recorder: rec, Clock: clock}}
	m.sched = NewScheduler(clock, func(observation.CRKey, control.ApprovalEvent) {})
	a := newActor(m, observation.CRKey{Namespace: "db", Name: "orders"})
	cr := &v1alpha1.PgBouncerAurora{}
	cr.Spec.Agent.UpgradeWindow = "bad"
	for i := 0; i < 3; i++ {
		a.setSchedule(cr, logr.Discard())
	}
	cr.Spec.Agent.UpgradeWindow = "@every 1h"
	a.setSchedule(cr, logr.Discard())
	a.setSchedule(cr, logr.Discard())
	if n := len(rec.Events); n != 2 {
		t.Fatalf("events = %d, want one per invalid string", n)
	}
}
