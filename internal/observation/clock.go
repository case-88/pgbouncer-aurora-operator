// §5.6 · internal/observation · 시계 계약 (D-15, D-21)
//
// observe/pg·observe/rds·runtime 이 같은 Clock 을 꽂을 수 있도록 잎 패키지에 둔다. 표준 라이브러리만 쓴다.
package observation

import "time"

// Clock 은 worker·actor 가 읽는 시계다. 테스트가 바꿔 끼운다.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// Timer 는 time.Timer 의 최소 계약이다.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// RealClock 은 time 패키지다.
type RealClock struct{}

func (RealClock) Now() time.Time                 { return time.Now() }
func (RealClock) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop() bool          { return r.t.Stop() }
