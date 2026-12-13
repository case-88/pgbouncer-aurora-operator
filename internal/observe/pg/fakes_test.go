// §5.7 · internal/observe/pg · 테스트용 가짜 연결·시계 (D-21: time.Sleep 금지)
package pg

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"
)

// ─── fake clock ──────────────────────────────────────────────────────────────

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	mu    sync.Mutex
	at    time.Time
	ch    chan time.Time
	fired bool
}

func (t *fakeTimer) fire(now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.fired {
		return false
	}
	t.fired = true
	t.ch <- now
	return true
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer 는 deadline 이 이미 지났으면 즉시 발화한다. 테스트가 Advance 를 먼저 불러도 회차가 이어지게 하기 위해서다.
func (c *fakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{at: c.now.Add(d), ch: make(chan time.Time, 1)}
	if !t.at.After(c.now) {
		t.fire(c.now)
	} else {
		c.timers = append(c.timers, t)
	}
	return t
}

// Advance 는 worker 가 timer 를 기다리고 있을 때까지(최대 2초 실시간) 기다린 뒤 시계를 옮기고 지난 timer 를 발화한다.
// 기다리지 않으면 "결과 Put 뒤, 다음 timer 생성 전" 사이에 시계가 먼저 움직여 그 timer 가 영원히 남는다(가짜 시계만의 경쟁).
func (c *fakeClock) Advance(d time.Duration) {
	deadline := time.Now().Add(2 * time.Second)
	for {
		c.mu.Lock()
		pending := 0
		for _, t := range c.timers {
			t.mu.Lock()
			if !t.fired {
				pending++
			}
			t.mu.Unlock()
		}
		c.mu.Unlock()
		if pending > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	c.advance(d)
}

// AdvanceNow 는 기다리지 않고 시계만 옮긴다. worker 없이 시계를 읽는 테스트용.
func (c *fakeClock) AdvanceNow(d time.Duration) { c.advance(d) }

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	var rest []*fakeTimer
	for _, t := range c.timers {
		if !t.at.After(c.now) && t.fire(c.now) {
			continue
		}
		rest = append(rest, t)
	}
	c.timers = rest
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }
func (t *fakeTimer) Stop() bool          { t.mu.Lock(); defer t.mu.Unlock(); return !t.fired }

// ─── fake dialer / conn / rows ───────────────────────────────────────────────

// fakeDialer 는 host 별로 연결 결과를 준다. 순서대로 소비하지 않고 현재 script 를 쓴다.
type fakeDialer struct {
	mu     sync.Mutex
	script map[string]func() (Conn, error) // host → 연결 생성
	dials  map[string]int
}

func newFakeDialer() *fakeDialer {
	return &fakeDialer{script: map[string]func() (Conn, error){}, dials: map[string]int{}}
}

func (d *fakeDialer) Dial(ctx context.Context, t DialTarget) (Conn, error) {
	d.mu.Lock()
	f := d.script[t.Host]
	d.dials[t.Host]++
	d.mu.Unlock()
	if f == nil {
		return nil, fmt.Errorf("no route to %s", t.Host)
	}
	return f()
}

func (d *fakeDialer) count(host string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials[host]
}

func (d *fakeDialer) set(host string, f func() (Conn, error)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.script[host] = f
}

// fakeConn 은 Query 를 함수로 위임한다. 함수는 ctx 를 존중해야 한다.
type fakeConn struct {
	mu     sync.Mutex
	closed bool
	query  func(ctx context.Context, sql string, args ...any) (Rows, error)
}

func (c *fakeConn) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return c.query(ctx, sql, args...)
}

func (c *fakeConn) IsClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakeConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

// rowsOf 는 [][]any 를 Rows 로 만든다. nil 값은 NULL 이다.
func rowsOf(data ...[]any) Rows { return &fakeRows{data: data, i: -1} }

func errRows(err error) Rows { return &fakeRows{err: err, i: -1} }

type fakeRows struct {
	data [][]any
	i    int
	err  error
}

func (r *fakeRows) Next() bool {
	if r.err != nil {
		return false
	}
	r.i++
	return r.i < len(r.data)
}

func (r *fakeRows) Err() error { return r.err }
func (r *fakeRows) Close()     {}

// Scan 은 *T 와 **T(NULL 가능) 를 채운다.
func (r *fakeRows) Scan(dest ...any) error {
	row := r.data[r.i]
	if len(row) != len(dest) {
		return fmt.Errorf("scan: %d columns, %d dests", len(row), len(dest))
	}
	for i, d := range dest {
		dv := reflect.ValueOf(d).Elem()
		if row[i] == nil {
			dv.Set(reflect.Zero(dv.Type()))
			continue
		}
		v := reflect.ValueOf(row[i])
		if dv.Kind() == reflect.Ptr {
			p := reflect.New(dv.Type().Elem())
			p.Elem().Set(v.Convert(dv.Type().Elem()))
			dv.Set(p)
			continue
		}
		dv.Set(v.Convert(dv.Type()))
	}
	return nil
}

// replicaRows 는 discovery 응답이다. (server_id, role, lsn, cpu, ts)
func replicaRows(members ...[2]string) Rows {
	var data [][]any
	for _, m := range members {
		data = append(data, []any{m[0], m[1], int64(100), float64(1.5), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)})
	}
	return rowsOf(data...)
}

// conn 은 sql 접두어별로 응답을 주는 fakeConn 이다. 등록되지 않은 sql 은 오류다.
func conn(handlers map[string]func(args ...any) (Rows, error)) *fakeConn {
	return &fakeConn{query: func(ctx context.Context, sql string, args ...any) (Rows, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for prefix, h := range handlers {
			if len(sql) >= len(prefix) && sql[:len(prefix)] == prefix {
				return h(args...)
			}
		}
		return nil, errors.New("unexpected sql: " + sql)
	}}
}

func okConn(rows func() Rows) func() (Conn, error) {
	return func() (Conn, error) {
		return &fakeConn{query: func(ctx context.Context, sql string, args ...any) (Rows, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return rows(), nil
		}}, nil
	}
}

// fakeResolver 는 host → 주소 목록 또는 오류다.
type fakeResolver struct {
	mu    sync.Mutex
	addrs map[string][]string
	errs  map[string]error
}

func (r *fakeResolver) LookupHost(ctx context.Context, host string) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.errs[host]; err != nil {
		return nil, err
	}
	if a, ok := r.addrs[host]; ok {
		return a, nil
	}
	return nil, errors.New("no such host: " + host)
}

// ─── sinks ───────────────────────────────────────────────────────────────────

type recSink[T any] struct {
	mu     sync.Mutex
	begins []time.Time
	puts   chan T
}

func newRecSink[T any]() *recSink[T] { return &recSink[T]{puts: make(chan T, 64)} }

func (s *recSink[T]) Begin(at time.Time) {
	s.mu.Lock()
	s.begins = append(s.begins, at)
	s.mu.Unlock()
}

func (s *recSink[T]) Put(v T) { s.puts <- v }

func (s *recSink[T]) beginCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.begins)
}

// next 는 Put 하나를 기다린다. 오지 않으면 실패한다(실제 시간 상한은 test 가 멈추지 않게 하는 안전망일 뿐이다).
func next[T any](s *recSink[T]) (T, bool) {
	select {
	case v := <-s.puts:
		return v, true
	case <-time.After(5 * time.Second):
		var zero T
		return zero, false
	}
}

func deps(clock *fakeClock, dialer *fakeDialer, resolver Resolver) Deps {
	return Deps{Dialer: dialer, Resolver: resolver, Clock: clock, Rand: func() float64 { return 0.5 }, Timeout: 1500 * time.Millisecond, Lifetime: 600 * time.Second}
}
