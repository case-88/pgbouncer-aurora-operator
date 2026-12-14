package pg

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

type (
	Clock     = observation.Clock     // Now() time.Time · NewTimer(time.Duration) Timer
	Timer     = observation.Timer     // C() <-chan time.Time · Stop() bool
	RealClock = observation.RealClock // 운영에서 꽂는다
)

// DialTarget 은 연결 하나를 여는 재료다. Secret 평문은 여기 담겨 worker 까지만 흐른다.
type DialTarget struct {
	Host     string
	Port     int
	Database string
	SSLMode  string
	Username string
	Password string
}

// SameDial 은 두 target 이 같은 연결인지다. 여섯 field 가 모두 같아야 같다.
func (t DialTarget) SameDial(o DialTarget) bool { return t == o }

// Dialer 는 연결을 여는 방법이다. pgx 설정과 DSN 조립은 이 뒤에 머문다.
type Dialer interface {
	Dial(ctx context.Context, target DialTarget) (Conn, error)
}

// Conn 은 SQL 을 실행할 연결의 최소 계약이다.
type Conn interface {
	Query(ctx context.Context, sql string, args ...any) (Rows, error)
	IsClosed() bool
	Close() error
}

// Rows 는 pgx.Rows 의 부분집합이다. pgx.Rows 가 이 패키지를 몰라도 그대로 만족한다.
type Rows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close()
}

// Resolver 는 Blue/Green discovery 의 같은 회차 DNS 다. *net.Resolver 가 그대로 만족한다.
type Resolver interface {
	LookupHost(ctx context.Context, host string) ([]string, error)
}

// Deps 는 세 worker 가 공유하는 도구다. 회차 주기는 plan 이 주므로 여기 없다.
type Deps struct {
	Dialer   Dialer
	Resolver Resolver
	Clock    Clock
	Rand     func() float64 // [0,1) 의 jitter 원천. 여러 worker 가 동시에 부르므로 동시 호출에 안전해야 한다(운영은 math/rand/v2.Float64)
	Timeout  time.Duration  // --postgres-timeout. 회차 하나 전체(연결 + query + 같은 회차 DNS)
	Lifetime time.Duration  // --postgres-connect-interval. 연결 수명이면서 재연결 backoff 상한
}

// backoffBase 는 재연결 지수 backoff 의 첫 대기다.
const backoffBase = time.Second

// errBackoff 는 재연결 대기 중이라 이번 회차에 Dial 하지 않았다는 뜻이다. 결과에는 문자열로만 남는다.
var errBackoff = errors.New("reconnect backoff")

// backoff 는 fails 번째 연속 Dial 실패 뒤의 대기다. 첫 실패는 같은 회차에서 곧바로 다시 연다.
// 둘째부터 1s·2^(fails-2) 에 0~25% jitter 를 더하고, 기본값과 최종값 모두 limit 을 넘지 않는다.
func backoff(fails int, limit time.Duration, rand func() float64) time.Duration {
	if fails <= 1 {
		return 0
	}
	d := limit
	if shift := fails - 2; shift < 62 {
		if b := backoffBase << shift; b > 0 && b < d {
			d = b
		}
	}
	d += time.Duration(float64(d) * rand() * 0.25)
	if d > limit {
		d = limit
	}
	return d
}

// link 는 연결 하나의 수명 상태다. worker 하나만 만지므로 잠금이 없다.
type link struct {
	target   DialTarget
	conn     Conn
	openedAt time.Time
	expireAt time.Time // openedAt + Lifetime + jitter(10%)
	fails    int
	nextTry  time.Time
	// maxWait 은 재연결 backoff 상한이다. 0 이면 Lifetime 이다. discovery 만 더 짧은 값을 둔다.
	maxWait time.Duration
	// init 은 Dial 직후 한 번 실행하는 source 초기화다. metadata 만 쓴다. nil 이면 없다.
	init func(ctx context.Context, c Conn) error
}

// ensure 는 이번 회차에 쓸 연결을 돌려준다. 만료되거나 닫힌 연결은 버리고, 재연결 대기 중이면 errBackoff 다.
// 첫 실패 뒤에는 backoff 가 0 이라 다음 회차가 기다리지 않고 다시 연다.
func (l *link) ensure(ctx context.Context, deps Deps) (Conn, error) {
	now := deps.Clock.Now()
	if l.conn != nil {
		if !l.conn.IsClosed() && now.Before(l.expireAt) {
			return l.conn, nil
		}
		l.close()
	}
	if now.Before(l.nextTry) {
		return nil, errBackoff
	}
	c, err := l.open(ctx, deps)
	// openedAt·nextTry 는 Dial 이 끝난 시각에서 잰다. Dial 이 timeout 까지 걸리면 그 시간이 backoff 를 먹지 않게 한다.
	done := deps.Clock.Now()
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			// 우리가 끊은 Dial 이다(Stop, 또는 쓰지 않을 reader 질의를 끊음). 대상의 실패로 세지 않는다.
			// 회차 마감(DeadlineExceeded)은 대상이 답하지 못한 것이라 센다.
			return nil, err
		}
		l.fails++
		l.nextTry = done.Add(backoff(l.fails, l.backoffLimit(deps), deps.Rand))
		return nil, err
	}
	l.conn, l.fails, l.openedAt = c, 0, done
	l.expireAt = done.Add(deps.Lifetime + time.Duration(float64(deps.Lifetime)*deps.Rand()*0.1))
	return c, nil
}

func (l *link) backoffLimit(deps Deps) time.Duration {
	if l.maxWait > 0 && l.maxWait < deps.Lifetime {
		return l.maxWait
	}
	return deps.Lifetime
}

func (l *link) open(ctx context.Context, deps Deps) (Conn, error) {
	c, err := deps.Dialer.Dial(ctx, l.target)
	if err != nil {
		return nil, err
	}
	if l.init != nil {
		if err := l.init(ctx, c); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

// close 는 연결을 닫는다. 연결이 없으면 아무것도 하지 않는다. 재연결 상태(fails·nextTry)는 남긴다.
func (l *link) close() {
	if l.conn != nil {
		_ = l.conn.Close()
		l.conn = nil
	}
}

// wait 은 d 가 지나면 true, ctx 가 먼저 끝나면 false 다. 밀린 회차를 줄 세우지 않는다.
func wait(ctx context.Context, clock Clock, d time.Duration) bool {
	t := clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C():
		return true
	}
}

// Runner 는 worker 하나의 goroutine 과 동기 종료다.
type Runner struct {
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once // Stop 을 여러 번 불러도 취소는 한 번이다
}

// Start 는 run 을 goroutine 하나에서 실행한다.
func Start(parent context.Context, run func(ctx context.Context)) *Runner {
	ctx, cancel := context.WithCancel(parent)
	r := &Runner{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		run(ctx)
	}()
	return r
}

// Stop 은 취소하고 run 이 돌아올 때까지 기다린다. 반환 뒤 그 worker 는 sink 에 쓰지 않는다.
func (r *Runner) Stop() {
	r.once.Do(r.cancel)
	<-r.done
}

// Done 은 run 이 돌아오면 닫히는 채널이다.
func (r *Runner) Done() <-chan struct{} { return r.done }
