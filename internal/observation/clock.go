// §5.6 · 시계. 세 패키지가 이 계약 하나를 별칭으로 쓴다

package observation

import "time"

// Clock 은 현재 시각과 타이머를 주는 최소 계약이다. 메서드가 둘뿐이라 가짜를 만들기 쉽다.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// Timer 는 한 번 발화하는 타이머다. C() 로 기다리고 Stop() 으로 취소한다.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// RealClock 은 운영에서 꽂는 구현이다. time 패키지를 그대로 감싼다.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

func (RealClock) NewTimer(d time.Duration) Timer { return realTimer{t: time.NewTimer(d)} }

type realTimer struct {
	t *time.Timer
}

func (r realTimer) C() <-chan time.Time { return r.t.C }

func (r realTimer) Stop() bool { return r.t.Stop() }
