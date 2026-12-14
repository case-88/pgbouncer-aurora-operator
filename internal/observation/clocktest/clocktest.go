// §5.6 · 테스트용 가짜 시계. 다른 패키지 테스트가 import 하므로 보통 파일에 둔다

package clocktest

import (
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// FakeClock 은 Advance 로만 시간이 흐르는 시계다. 실제 시간을 기다리지 않는다.
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	mu      *sync.Mutex
	when    time.Time
	stopped bool
	fired   bool
	ch      chan time.Time
}

// New 는 t 에서 시작하는 가짜 시계를 만든다.
func New(t time.Time) *FakeClock {
	return &FakeClock{now: t}
}

func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *FakeClock) NewTimer(d time.Duration) observation.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.newTimerLocked(d)
}

func (c *FakeClock) newTimerLocked(d time.Duration) *fakeTimer {
	t := &fakeTimer{
		mu:   &c.mu,
		when: c.now.Add(d),
		// Advance 가 lock 을 잡은 채 보내므로 buffered 여야 한다.
		ch: make(chan time.Time, 1),
	}
	c.timers = append(c.timers, t)
	return t
}

// Advance 는 시각을 옮기고, 옮긴 시각에 도달한 타이머를 이른 것부터 발화시킨 뒤 돌아온다.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
	for {
		var next *fakeTimer
		for _, t := range c.timers {
			if t.stopped || t.fired || t.when.After(c.now) {
				continue
			}
			// 같은 시각이면 먼저 만든 타이머가 먼저다.
			if next == nil || t.when.Before(next.when) {
				next = t
			}
		}
		if next == nil {
			return
		}
		next.fired = true
		next.ch <- c.now
	}
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	return true
}

// Pending 은 아직 발화하지도 멈추지도 않은 타이머 수다. worker 가 다음 대기를 걸었는지
// 확인한 뒤 Advance 해야 테스트가 회차를 놓치지 않는다.
func (c *FakeClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if !t.stopped && !t.fired {
			n++
		}
	}
	return n
}
