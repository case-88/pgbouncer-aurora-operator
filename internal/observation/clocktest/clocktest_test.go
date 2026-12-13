// §5.6 · 가짜 시계는 도달한 타이머만, 이른 것부터, Stop 뒤에는 발화하지 않는다

package clocktest

import (
	"testing"
	"time"
)

func TestScratchFakeClock(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := New(start)

	t1 := clock.NewTimer(1 * time.Second)
	t2 := clock.NewTimer(2 * time.Second)
	t3 := clock.NewTimer(3 * time.Second)

	clock.Advance(1100 * time.Millisecond)
	at, ok := receive(t, t1, "1s")
	t.Logf("1s timer fired at %s", at.Sub(start))
	if want := 1100 * time.Millisecond; at.Sub(start) != want {
		t.Errorf("1s timer fired at %s, want %s", at.Sub(start), want)
	}
	if !ok {
		t.Fatal("1s 타이머가 울리지 않았다")
	}

	// 아직 도달하지 않은 타이머는 울리지 않는다
	clock.Advance(899 * time.Millisecond)
	select {
	case <-t2.C():
		t.Fatal("2s 타이머가 1.999s 에 울렸다")
	default:
	}

	clock.Advance(1 * time.Millisecond)
	if _, ok := receive(t, t2, "2s"); !ok {
		t.Fatal("2s 타이머가 울리지 않았다")
	}
	clock.Advance(1 * time.Second)
	if _, ok := receive(t, t3, "3s"); !ok {
		t.Fatal("3s 타이머가 울리지 않았다")
	}
}

func TestFakeClockFiresEarliestFirstAndHonorsStop(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := New(start)

	late := clock.NewTimer(2 * time.Second)
	early := clock.NewTimer(1 * time.Second)
	stopped := clock.NewTimer(500 * time.Millisecond)
	stopped.Stop()

	// 이른 마감만 지난 시점에는 이른 타이머만 울린다.
	clock.Advance(1500 * time.Millisecond)
	if _, ok := receive(t, early, "early"); !ok {
		t.Fatal("1s 타이머가 1.5s 에 울리지 않았다")
	}
	select {
	case <-late.C():
		t.Fatal("2s 타이머가 1.5s 에 울렸다")
	default:
	}

	clock.Advance(1500 * time.Millisecond)
	if _, ok := receive(t, late, "late"); !ok {
		t.Fatal("2s 타이머가 3s 에 울리지 않았다")
	}
	select {
	case <-stopped.C():
		t.Fatal("Stop 한 타이머가 울렸다")
	default:
	}

	// 발화한 타이머는 다음 Advance 에서 다시 울리지 않는다
	clock.Advance(10 * time.Second)
	select {
	case <-early.C():
		t.Fatal("발화한 타이머가 다시 울렸다")
	default:
	}
}

func receive(t *testing.T, timer interface{ C() <-chan time.Time }, name string) (time.Time, bool) {
	t.Helper()
	select {
	case at := <-timer.C():
		return at, true
	default:
		t.Errorf("%s 타이머가 울리지 않았다", name)
		return time.Time{}, false
	}
}

func TestPendingCountsArmedTimers(t *testing.T) {
	c := New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	a := c.NewTimer(time.Second)
	if c.Pending() != 1 {
		t.Fatalf("pending = %d, want 1", c.Pending())
	}
	c.Advance(time.Second)
	if c.Pending() != 0 {
		t.Fatal("a fired timer is still pending")
	}
	<-a.C()
	b := c.NewTimer(time.Second)
	b.Stop()
	if c.Pending() != 0 {
		t.Fatal("a stopped timer is still pending")
	}
}
