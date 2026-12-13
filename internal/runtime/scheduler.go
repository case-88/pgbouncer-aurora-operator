// §5.13 · internal/runtime · Agent 교체 시각 관리자(실행 주체 7)
//
// CR 별 spec.agent.upgradeWindow cron 을 파싱하고 다음 발생 시각까지 잠든다. polling 주기가 없다.
// 예정 시각(RFC3339)이 event ID 다. Set 은 같은 문자열을 다시 파싱하지 않고, 기동 때 놓친 가장 최근 예정 하나만 복원한다.
package runtime

import (
	"context"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// SourceCron·SourceStartup 은 ApprovalEvent.Source 값이다.
const (
	SourceCron    = "cron"
	SourceStartup = "startup"
)

type schedEntry struct {
	spec string
	sch  cron.Schedule
	next time.Time
}

// Scheduler 는 리더 수명 하나의 cron 주체다. deliver 는 CR actor 의 latch 로 이어진다.
type Scheduler struct {
	clock   Clock
	deliver func(observation.CRKey, control.ApprovalEvent)

	mu      sync.Mutex
	entries map[observation.CRKey]*schedEntry
	wake    chan struct{}
}

func NewScheduler(clock Clock, deliver func(observation.CRKey, control.ApprovalEvent)) *Scheduler {
	return &Scheduler{clock: clock, deliver: deliver, entries: map[observation.CRKey]*schedEntry{}, wake: make(chan struct{}, 1)}
}

// Set 은 CR 의 cron 을 등록하거나 바꾼다. spec 이 비면 제거다. lastID 는 status.collect.agentApproval.id 다.
// 잘못된 식은 edge 가 아니다. error 를 돌려주고 항목을 지운다.
// 새로 등록할 때 가장 최근 도래한 예정 시각이 lastID 와 다르면 그 edge 를 바로 전달한다(놓친 edge 복원).
func (s *Scheduler) Set(key observation.CRKey, spec string, lastID string) error {
	missed, err := s.set(key, spec, lastID)
	if missed != nil {
		s.deliver(key, *missed)
	}
	return err
}

func (s *Scheduler) set(key observation.CRKey, spec string, lastID string) (*control.ApprovalEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if spec == "" {
		delete(s.entries, key)
		s.kick()
		return nil, nil
	}
	if e, ok := s.entries[key]; ok && e.spec == spec {
		return nil, nil // 같은 문자열은 다시 파싱하지 않는다
	}
	sch, err := cron.ParseStandard(spec)
	if err != nil {
		delete(s.entries, key)
		s.kick()
		return nil, err
	}
	now := s.clock.Now()
	s.entries[key] = &schedEntry{spec: spec, sch: sch, next: sch.Next(now)}
	s.kick()
	if prev, ok := lastOccurrence(sch, now); ok && prev.UTC().Format(time.RFC3339) != lastID {
		return &control.ApprovalEvent{ID: prev.UTC().Format(time.RFC3339), Source: SourceCron, OccurredAt: prev}, nil
	}
	return nil, nil
}

// Remove 는 CR 을 관리에서 뺀다.
func (s *Scheduler) Remove(key observation.CRKey) {
	s.mu.Lock()
	delete(s.entries, key)
	s.mu.Unlock()
	s.kick()
}

func (s *Scheduler) kick() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run 은 가장 이른 예정 시각까지 잠들었다가 edge 를 전달한다. ctx 는 leader-work 다.
func (s *Scheduler) Run(ctx context.Context) {
	for {
		key, at, ok := s.earliest()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
				continue
			}
		}
		wait := at.Sub(s.clock.Now())
		if wait < 0 {
			wait = 0
		}
		t := s.clock.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-s.wake:
			t.Stop()
			continue
		case <-t.C():
		}
		s.mu.Lock()
		e, still := s.entries[key]
		if !still || !e.next.Equal(at) {
			s.mu.Unlock()
			continue
		}
		e.next = e.sch.Next(at)
		s.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		s.deliver(key, control.ApprovalEvent{ID: at.UTC().Format(time.RFC3339), Source: SourceCron, OccurredAt: at})
	}
}

func (s *Scheduler) earliest() (observation.CRKey, time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var (
		bestKey observation.CRKey
		best    time.Time
		found   bool
	)
	for k, e := range s.entries {
		if !found || e.next.Before(best) || (e.next.Equal(best) && k.String() < bestKey.String()) {
			bestKey, best, found = k, e.next, true
		}
	}
	return bestKey, best, found
}

// lastOccurrence 는 now 이하의 가장 최근 예정 시각이다. 뒤로 넓혀 가며 창을 찾고 창 안에서 앞으로 걷는다. 366일 안에 없으면 없음.
func lastOccurrence(sch cron.Schedule, now time.Time) (time.Time, bool) {
	for _, w := range []time.Duration{time.Hour, 24 * time.Hour, 7 * 24 * time.Hour, 31 * 24 * time.Hour, 366 * 24 * time.Hour} {
		t := sch.Next(now.Add(-w))
		if t.IsZero() || t.After(now) {
			continue
		}
		for {
			n := sch.Next(t)
			if n.IsZero() || n.After(now) {
				return t, true
			}
			t = n
		}
	}
	return time.Time{}, false
}
