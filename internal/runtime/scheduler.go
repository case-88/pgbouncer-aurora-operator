package runtime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Scheduler 는 리더 수명 하나의 cron 주체다(실행 주체 7). CR 마다 spec.agent.upgradeWindow 를 파싱해 두고,
// 가장 이른 예정 시각까지 잠들었다가 허가 edge 를 전달한다. polling 주기가 없다.
type Scheduler struct {
	clock   Clock
	deliver func(observation.CRKey, control.ApprovalEvent) // Manager 가 actor latch 로 잇는다

	mu      sync.Mutex
	entries map[observation.CRKey]*schedEntry
	wake    chan struct{} // 용량 1. 등록이 바뀌면 Run 의 잠을 깨운다
}

// schedEntry 는 CR 하나의 cron 상태다. err 이 있으면 그 문자열은 다시 파싱하지 않는다.
type schedEntry struct {
	spec string
	sch  *cron.SpecSchedule // 벽시계 일정. 파싱 실패 또는 상대 일정 거부에서는 nil
	err  error              // 같은 문자열의 다음 Set 에 그대로 돌려준다
	next time.Time          // 다음 예정 시각. zero 면 예정 없음
}

// errRelativeSchedule 은 @every 처럼 넘긴 시각 기준의 상대 일정이다. 예정 시각으로 event ID 를 정할 수 없다(D-79).
var errRelativeSchedule = errors.New("relative schedules (@every) are not supported: the scheduled time must be fixed by the expression")

// NewScheduler 는 값만 만든다.
func NewScheduler(clock Clock, deliver func(observation.CRKey, control.ApprovalEvent)) *Scheduler {
	return &Scheduler{clock: clock, deliver: deliver, entries: make(map[observation.CRKey]*schedEntry), wake: make(chan struct{}, 1)}
}

// cronEventID 는 "cron:<UTC RFC3339>" 다. 같은 예정은 리더가 바뀌어도 같은 ID 다.
func cronEventID(at time.Time) string { return SourceCron + ":" + at.UTC().Format(time.RFC3339) }

// Set 은 tick 마다 불린다. 같은 문자열이면 아무것도 하지 않고(잘못된 문자열이면 기억한 error 만 돌려준다),
// 새 문자열이면 파싱하고 다음 예정을 계산하며, 가장 최근 도래한 예정의 ID 가 lastID 와 다르면 그 edge 를 바로 전달한다.
func (s *Scheduler) Set(key observation.CRKey, spec, lastID string) error {
	if spec == "" {
		s.Remove(key)
		return nil
	}
	missed, err := s.update(key, spec, lastID)
	if missed != nil {
		s.deliver(key, *missed)
	}
	return err
}

// 예약 변경만 잠금 안에서 처리한다. 파싱 중 panic이 나도 다른 CR의 예약은 막지 않는다.
func (s *Scheduler) update(key observation.CRKey, spec, lastID string) (*control.ApprovalEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[key]; ok && e.spec == spec {
		return nil, e.err
	}
	e := &schedEntry{spec: spec}
	var missed *control.ApprovalEvent
	e.sch, e.err = parseWindow(spec)
	if e.err == nil {
		now := s.clock.Now().UTC()
		e.next = nextOccurrence(e.sch, now)
		if last := lastOccurrence(e.sch, now); !last.IsZero() && newerThanProcessed(last, lastID) {
			missed = &control.ApprovalEvent{ID: cronEventID(last), Source: SourceCron, OccurredAt: last}
		}
	}
	s.entries[key] = e
	s.signal()
	return missed, e.err
}

func parseWindow(spec string) (*cron.SpecSchedule, error) {
	// robfig/cron v3.0.1은 시간대 뒤의 첫 공백을 슬라이스 끝으로 쓴다.
	if (strings.HasPrefix(spec, "TZ=") || strings.HasPrefix(spec, "CRON_TZ=")) && !strings.Contains(spec, " ") {
		return nil, errors.New("timezone prefix requires a space-separated cron schedule")
	}
	parsed, err := cron.ParseStandard(spec)
	if err != nil {
		return nil, err
	}
	sch, ok := parsed.(*cron.SpecSchedule)
	if !ok {
		return nil, errRelativeSchedule
	}
	return sch, nil
}

// newerThanProcessed 는 지난 예정 시각이 마지막으로 처리한 edge(lastID = "<source>:<UTC RFC3339>", startup 은 초 아래까지)보다 새로운지다.
// 창을 바꾸거나 처음 넣었을 때 새 식의 지난 발생이 이미 처리한 승인보다 옛 시각이면 복원하지 않는다 — 그 승인
// 뒤에 새로 도래한 예정이 없다. lastID 가 없거나 읽을 수 없으면 처리한 것이 없다고 본다.
func newerThanProcessed(at time.Time, lastID string) bool {
	_, ts, ok := strings.Cut(lastID, ":")
	if !ok {
		return true
	}
	done, err := time.Parse(time.RFC3339, ts)
	if err != nil {
		return true
	}
	return at.After(done)
}

// Remove 는 등록을 해제한다.
func (s *Scheduler) Remove(key observation.CRKey) {
	s.mu.Lock()
	_, ok := s.entries[key]
	delete(s.entries, key)
	s.mu.Unlock()
	if ok {
		s.signal()
	}
}

func (s *Scheduler) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run 은 가장 이른 예정 시각까지 잠들었다가 edge 를 전달한다. ctx 가 끝나면 돌아온다.
func (s *Scheduler) Run(ctx context.Context) error {
	for {
		key, at, ok := s.earliest()
		if ok && !at.After(s.clock.Now()) {
			// 등록이 바뀌는 사이 예정 시각이 이미 지났다. 잠들지 않고 바로 전달한다.
			s.fire(key, at)
			continue
		}
		var fire <-chan time.Time
		var t observation.Timer
		if ok {
			t = s.clock.NewTimer(at.Sub(s.clock.Now()))
			fire = t.C()
		}
		select {
		case <-ctx.Done():
			if t != nil {
				t.Stop()
			}
			return nil
		case <-s.wake:
			if t != nil {
				t.Stop()
			}
		case <-fire:
			s.fire(key, at)
		}
	}
}

// earliest 는 예정이 있는 항목 중 가장 이른 것이다.
func (s *Scheduler) earliest() (observation.CRKey, time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var key observation.CRKey
	var at time.Time
	for k, e := range s.entries {
		if e.next.IsZero() {
			continue
		}
		if at.IsZero() || e.next.Before(at) {
			key, at = k, e.next
		}
	}
	return key, at, !at.IsZero()
}

// fire 는 잠든 사이 항목이 바뀌지 않았을 때만 edge 를 전달하고 다음 예정을 계산한다.
// 확인 없이 전달하면 사용자가 창을 바꾼 뒤 옛 예정의 edge 가 새 창에 도착한다.
// 깨어난 시각이 그다음 예정까지 넘겼으면(시계 점프·늦은 깨움) 지난 예정을 하나씩 전달하지 않고 Set 처럼 가장 최근 것 하나만 전달한다.
func (s *Scheduler) fire(key observation.CRKey, at time.Time) {
	s.mu.Lock()
	e, ok := s.entries[key]
	if !ok || e.sch == nil || !e.next.Equal(at) {
		s.mu.Unlock()
		return
	}
	next := nextOccurrence(e.sch, at)
	if now := s.clock.Now(); !next.IsZero() && !next.After(now) {
		at = lastOccurrence(e.sch, now)
		next = nextOccurrence(e.sch, at)
	}
	e.next = next
	s.mu.Unlock()
	s.deliver(key, control.ApprovalEvent{ID: cronEventID(at), Source: SourceCron, OccurredAt: at})
}

// lastOccurrence 는 now 이하의 마지막 예정 시각을 찾는다. 복원할 날짜가 없으면 zero time 을 돌려준다(§5.13 3단계).
func lastOccurrence(s *cron.SpecSchedule, now time.Time) time.Time {
	floor := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
	end := now.UTC().Truncate(time.Second)
	if now.IsZero() || end.Before(floor) {
		return time.Time{}
	}
	start := end.Add(-time.Hour)
	for {
		if start.Before(floor) {
			start = floor
		}
		lo := start.Add(-time.Second)
		first := s.Next(lo)
		if !first.IsZero() && !first.After(end) {
			answer, hi := first, end
			for hi.Sub(lo) > time.Second {
				mid := lo.Add(hi.Sub(lo) / 2).Truncate(time.Second)
				next := s.Next(mid)
				if !next.IsZero() && !next.After(end) {
					answer, lo = next, mid
				} else {
					hi = mid
				}
			}
			return answer
		}
		if start.Equal(floor) {
			return time.Time{}
		}
		end = start.Add(-time.Second)
		start = end.AddDate(-4, 0, 0)
	}
}

// nextOccurrence 는 Next 한 번의 검색 한도(5년)를 영원한 부재로 오인하지 않는다.
func nextOccurrence(s *cron.SpecSchedule, now time.Time) time.Time {
	ceiling := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	cursor := now.UTC()
	for !cursor.After(ceiling) {
		next := s.Next(cursor)
		if !next.IsZero() {
			if next.After(ceiling) {
				return time.Time{}
			}
			return next
		}
		cursor = cursor.AddDate(4, 0, 0)
	}
	return time.Time{}
}
