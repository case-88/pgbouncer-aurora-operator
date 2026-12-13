// §5.7 · internal/observe/pg · PostgreSQL 관측 worker 의 연결·회차·종료 골격
//
// SQL discovery, monitor, Blue/Green metadata 는 "연결(link) → 질문(source) → 결과 저장(sink) → 동기 종료" 라는 같은 경계를 가진다.
// 이 패키지는 그 골격과 세 worker 를 둔다. 결과의 누적(Level·Edge, 연속 부재, generation 번호)은 sink 뒤의 cache 가 하고,
// 여기서는 한 회차의 완료 결과를 만든다. 관측 실패는 error 가 아니라 결과 안의 사실이다.
package pg

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// ─── 시계 (D-15) ─────────────────────────────────────────────────────────────

// Clock·Timer·RealClock 은 observation 의 것이다. worker 시그니처가 같은 이름을 쓰도록 별칭만 둔다.
type (
	Clock     = observation.Clock
	Timer     = observation.Timer
	RealClock = observation.RealClock
)

// ─── 연결 ────────────────────────────────────────────────────────────────────

// DialTarget 은 연결 하나를 여는 재료다. Secret 평문은 여기 담겨 worker 까지만 흐른다. 로그·cache·status 에 쓰지 않는다.
type DialTarget struct {
	Host     string
	Port     int
	Database string
	SSLMode  string
	Username string
	Password string
}

// SameDial 은 두 target 이 같은 연결인지다. 다르면 이전 결과를 새 연결의 근거로 이어 붙이지 않는다.
func (t DialTarget) SameDial(o DialTarget) bool { return t == o }

// Dialer 는 연결을 여는 방법이다. pgx 설정은 이 뒤에 머문다.
type Dialer interface {
	Dial(ctx context.Context, target DialTarget) (Conn, error)
}

// Conn 은 SQL 을 실행할 연결의 최소 계약이다. *pgx.Conn 을 얇게 감싼다.
type Conn interface {
	Query(ctx context.Context, sql string, args ...any) (Rows, error)
	IsClosed() bool
	Close() error
}

// Rows 는 pgx.Rows 의 부분집합이다. pgx.Rows 가 그대로 만족한다.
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

// Deps 는 모든 worker 가 공유하는 의존이다. Rand 는 [0,1) 의 jitter 원천이다.
type Deps struct {
	Dialer   Dialer
	Resolver Resolver
	Clock    Clock
	Rand     func() float64
	// Timeout 은 --postgres-timeout(회차 전체: 연결 + query + 같은 회차 DNS), Lifetime 은 --postgres-connect-interval 이다.
	Timeout  time.Duration
	Lifetime time.Duration
}

// backoffBase 는 재연결 지수 backoff 의 첫 대기다. 상한은 Lifetime 이다.
const backoffBase = time.Second

// link 는 연결 하나의 수명 상태다. worker 하나만 만지므로 잠금이 없다.
type link struct {
	target   DialTarget
	conn     Conn
	openedAt time.Time
	expireAt time.Time // openedAt + Lifetime + jitter
	fails    int
	nextTry  time.Time
	// init 은 Dial 직후 한 번 실행하는 source 초기화다(metadata 의 함수 지원 확인). nil 이면 없다.
	init func(ctx context.Context, c Conn) error
}

// ensure 는 회차마다 연결 상태 전이를 수행하고 쓸 수 있는 Conn 을 돌려준다.
// 없거나 닫혔으면 nextTry 가 지났을 때만 Dial 한다. 수명이 끝났으면 닫고 같은 회차에서 즉시 다시 Dial 한다.
// 실패하면 fails 를 올리고 nextTry 를 미룬다. 첫 실패 뒤에는 즉시 한 번 더 시도한다.
func (l *link) ensure(ctx context.Context, d Deps) (Conn, error) {
	now := d.Clock.Now()
	if l.conn != nil && !l.conn.IsClosed() && now.Before(l.expireAt) {
		return l.conn, nil
	}
	if l.conn != nil {
		_ = l.conn.Close()
		l.conn = nil
	}
	if now.Before(l.nextTry) {
		return nil, errBackoff
	}
	c, err := d.Dialer.Dial(ctx, l.target)
	if err == nil && l.init != nil {
		if err = l.init(ctx, c); err != nil {
			_ = c.Close()
		}
	}
	if err != nil {
		l.fails++
		l.nextTry = now.Add(backoff(l.fails, d))
		return nil, err
	}
	l.conn = c
	l.fails = 0
	l.openedAt = now
	l.expireAt = now.Add(d.Lifetime + jitter(d.Lifetime/10, d.Rand))
	return c, nil
}

// backoff 는 fails 번째 실패 뒤의 대기다. 1 이면 0(즉시 재시도), 그 뒤로 base·2^(n-2) 에 jitter 를 더하되 Lifetime 을 넘지 않는다.
func backoff(fails int, d Deps) time.Duration {
	if fails <= 1 {
		return 0
	}
	wait := time.Duration(float64(backoffBase) * math.Pow(2, float64(fails-2)))
	if wait > d.Lifetime || wait <= 0 {
		wait = d.Lifetime
	}
	wait += jitter(wait/4, d.Rand)
	if wait > d.Lifetime {
		wait = d.Lifetime
	}
	return wait
}

func jitter(max time.Duration, rnd func() float64) time.Duration {
	if rnd == nil || max <= 0 {
		return 0
	}
	return time.Duration(rnd() * float64(max))
}

// close 는 연결을 닫는다. Stop 경로와 회차 실패 뒤 정리에 쓴다.
func (l *link) close() {
	if l.conn != nil {
		_ = l.conn.Close()
		l.conn = nil
	}
}

// errBackoff 는 "지금은 재연결 시도 시각이 아니다" 다. 결과에는 문자열로만 남는다.
type backoffError struct{}

func (backoffError) Error() string { return "reconnect backoff" }

var errBackoff error = backoffError{}

// ─── 반복과 종료 ─────────────────────────────────────────────────────────────

// wait 는 회차 사이의 대기다. 실행 중 예정 시각이 지나도 밀린 회차를 줄 세우지 않는다. ctx 가 끝나면 false 다.
func wait(ctx context.Context, clock Clock, every time.Duration) bool {
	t := clock.NewTimer(every)
	select {
	case <-t.C():
		return true
	case <-ctx.Done():
		t.Stop()
		return false
	}
}

// Runner 는 worker 하나의 goroutine 과 동기 종료다. Stop 은 진행 중 회차를 취소하고 Run 이 연결을 모두 닫은 뒤 반환한다.
type Runner struct {
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

// Start 는 run 을 goroutine 에서 실행한다. run 은 ctx 가 끝나면 연결을 닫고 돌아와야 한다.
func Start(parent context.Context, run func(ctx context.Context)) *Runner {
	ctx, cancel := context.WithCancel(parent)
	r := &Runner{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		run(ctx)
	}()
	return r
}

// Stop 은 취소하고 종료를 기다린다. 여러 번 불러도 한 번만 취소하고 항상 done 을 기다린다.
func (r *Runner) Stop() {
	r.once.Do(r.cancel)
	<-r.done
}

// Done 은 종료 채널이다. Coordinator 가 여러 worker 를 함께 기다릴 때 쓴다.
func (r *Runner) Done() <-chan struct{} { return r.done }
