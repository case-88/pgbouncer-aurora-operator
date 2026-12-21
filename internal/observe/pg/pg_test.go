package pg

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

var t0 = time.Date(2026, 10, 20, 10, 0, 0, 0, time.UTC)

// fakeRows 는 미리 정한 행을 돌려준다. err 는 Next 가 끝난 뒤 Err 로 나온다.
type fakeRows struct {
	rows   [][]any
	i      int
	err    error
	closed bool
}

func (r *fakeRows) Next() bool {
	if r.i >= len(r.rows) {
		return false
	}
	r.i++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	row := r.rows[r.i-1]
	if len(dest) != len(row) {
		return fmt.Errorf("scan: %d dest for %d columns", len(dest), len(row))
	}
	for i, d := range dest {
		reflect.ValueOf(d).Elem().Set(reflect.ValueOf(row[i]))
	}
	return nil
}

func (r *fakeRows) Err() error { return r.err }
func (r *fakeRows) Close()     { r.closed = true }

// fakeConn 은 query 가 돌려주는 값을 그대로 낸다.
type fakeConn struct {
	query  func(ctx context.Context, sql string) (Rows, error)
	mu     sync.Mutex
	closed bool
}

func (c *fakeConn) Query(ctx context.Context, sql string, _ ...any) (Rows, error) {
	return c.query(ctx, sql)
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

// fakeDialer 는 host 별로 연결을 만든다. dial 이 nil 을 돌려주면 err 로 실패한다.
type fakeDialer struct {
	mu    sync.Mutex
	dials map[string]int
	dial  func(ctx context.Context, t DialTarget) (Conn, error)
}

func (d *fakeDialer) Dial(ctx context.Context, t DialTarget) (Conn, error) {
	d.mu.Lock()
	if d.dials == nil {
		d.dials = map[string]int{}
	}
	d.dials[t.Host]++
	d.mu.Unlock()
	return d.dial(ctx, t)
}

func (d *fakeDialer) count(host string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials[host]
}

func rowsConn(rows ...[]any) *fakeConn {
	return &fakeConn{query: func(context.Context, string) (Rows, error) {
		return &fakeRows{rows: rows}, nil
	}}
}

func testDeps(clock Clock, d Dialer) Deps {
	return Deps{Dialer: d, Clock: clock, Rand: func() float64 { return 0.5 },
		Timeout: 1500 * time.Millisecond, Lifetime: 10 * time.Minute}
}

func TestLinkBackoff(t *testing.T) {
	clock := clocktest.New(t0)
	fail := true
	d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) {
		if fail {
			return nil, errors.New("connection refused")
		}
		return rowsConn(), nil
	}}
	deps := testDeps(clock, d)
	l := link{target: DialTarget{Host: "h"}}
	ctx := context.Background()

	if _, err := l.ensure(ctx, deps); err == nil || l.fails != 1 || !l.nextTry.Equal(t0) {
		t.Fatalf("first: err=%v fails=%d nextTry=%s", err, l.fails, l.nextTry)
	}
	t.Logf("fails=%d wait=%s", l.fails, l.nextTry.Sub(t0))
	if _, err := l.ensure(ctx, deps); err == nil || l.fails != 2 || l.nextTry.Sub(t0) != 1125*time.Millisecond {
		t.Fatalf("second: err=%v fails=%d wait=%s", err, l.fails, l.nextTry.Sub(t0))
	}
	t.Logf("fails=%d wait=%s", l.fails, l.nextTry.Sub(t0))
	if _, err := l.ensure(ctx, deps); !errors.Is(err, errBackoff) || d.count("h") != 2 {
		t.Fatalf("third: err=%v dials=%d", err, d.count("h"))
	}
	t.Logf("third ensure err=%q dials=%d", errBackoff.Error(), d.count("h"))

	fail = false
	clock.Advance(1125 * time.Millisecond)
	c, err := l.ensure(ctx, deps)
	if err != nil || c == nil || l.fails != 0 || l.expireAt.Sub(l.openedAt) != 10*time.Minute+30*time.Second {
		t.Fatalf("connect: err=%v fails=%d lifetime=%s", err, l.fails, l.expireAt.Sub(l.openedAt))
	}
	t.Logf("connected=true fails=0 lifetime=%s", l.expireAt.Sub(l.openedAt))

	// 만료되면 같은 ensure 안에서 닫고 다시 연다
	clock.Advance(11 * time.Minute)
	c2, err := l.ensure(ctx, deps)
	if err != nil || c2 == c || !c.(*fakeConn).IsClosed() || d.count("h") != 4 {
		t.Fatalf("expire: err=%v same=%v oldClosed=%v dials=%d", err, c2 == c, c.(*fakeConn).IsClosed(), d.count("h"))
	}

	if got := backoff(40, deps.Lifetime, deps.Rand); got != deps.Lifetime {
		t.Fatalf("backoff(40) = %s, want cap %s", got, deps.Lifetime)
	}
	t.Logf("backoff cap=%s", backoff(40, deps.Lifetime, deps.Rand))
}

// discovery link 의 재연결 대기는 30초에서 멈춘다. monitor link 는 Lifetime 까지 늘어난다.
func TestDiscoveryBackoffLimit(t *testing.T) {
	clock := clocktest.New(t0)
	d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) { return nil, errors.New("refused") }}
	deps := testDeps(clock, d)
	disc := NewDiscoveryWorker(discoverySpec(observation.ModeNormal), "postgres", "require", observation.Credentials{}, deps, &discoverySink{})
	mon := NewMonitorWorker(Subscription{ExpectedIdentity: "pg-0", Target: DialTarget{Host: "pg-0.x"}, Every: time.Second}, deps, newProbeSink())
	waits := func(l *link) time.Duration {
		var last time.Duration
		for i := 0; i < 20; i++ {
			if w := l.nextTry.Sub(clock.Now()); w > 0 {
				clock.Advance(w)
			}
			_, _ = l.ensure(context.Background(), deps)
			last = l.nextTry.Sub(clock.Now())
		}
		return last
	}
	dw, mw := waits(&disc.writer), waits(&mon.link)
	t.Logf("after 20 failures: discovery wait=%s monitor wait=%s", dw, mw)
	if dw != discoveryMaxWait || mw != deps.Lifetime {
		t.Fatalf("discovery wait=%s (want %s), monitor wait=%s (want %s)", dw, discoveryMaxWait, mw, deps.Lifetime)
	}
}

// 우리가 취소한 Dial 은 대상의 실패가 아니다. 다음 ensure 가 backoff 없이 다시 연다. 마감은 실패로 센다.
func TestCanceledDialIsNotAFailure(t *testing.T) {
	clock := clocktest.New(t0)
	d := &fakeDialer{dial: func(ctx context.Context, _ DialTarget) (Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	deps := testDeps(clock, d)
	l := link{target: DialTarget{Host: "h"}}
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _ = l.ensure(ctx, deps)
	}
	if l.fails != 0 || !l.nextTry.IsZero() {
		t.Fatalf("canceled dials counted: fails=%d nextTry=%s", l.fails, l.nextTry)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	_, _ = l.ensure(ctx, deps)
	t.Logf("after 3 canceled dials and 1 deadline: fails=%d dials=%d", l.fails, d.count("h"))
	if l.fails != 1 {
		t.Fatalf("a deadline must count: fails=%d", l.fails)
	}
}

func TestRunnerStop(t *testing.T) {
	entered := make(chan struct{})
	returned := make(chan struct{})
	r := Start(context.Background(), func(ctx context.Context) {
		close(entered)
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond) // 반환이 늦어도 Stop 은 기다려야 한다
		close(returned)
	})
	<-entered
	r.Stop()
	select {
	case <-returned:
	default:
		t.Fatal("Stop returned before Run returned")
	}
	select {
	case <-r.Done():
	default:
		t.Fatal("Done not closed after Stop")
	}
	r.Stop() // 두 번째 Stop 도 안전하다
	t.Log("Stop returned only after Run returned; done closed")
}

// probeSink 는 받은 결과를 모은다.
type probeSink struct {
	mu      sync.Mutex
	begins  []time.Time
	results []observation.ProbeResult
	put     chan struct{}
}

func newProbeSink() *probeSink { return &probeSink{put: make(chan struct{}, 16)} }

func (s *probeSink) Begin(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.begins = append(s.begins, at)
}

func (s *probeSink) Put(r observation.ProbeResult) {
	s.mu.Lock()
	s.results = append(s.results, r)
	s.mu.Unlock()
	s.put <- struct{}{}
}

func (s *probeSink) snapshot() ([]time.Time, []observation.ProbeResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.begins...), append([]observation.ProbeResult(nil), s.results...)
}

func TestMonitorRound(t *testing.T) {
	cases := []struct {
		name       string
		conn       *fakeConn
		reachable  bool
		identity   string
		inRecovery bool
		readOnly   bool
		wantErr    bool
		wantClosed bool
	}{
		// 두 행은 pg_is_in_recovery 와 transaction_read_only 를 서로 다르게 둔다. 같으면 두 field 가 뒤바뀌어도 통과한다.
		{"expected identity", rowsConn([]any{false, "pg-0", "on"}), true, "pg-0", false, true, false, false},
		{"other identity", rowsConn([]any{true, "pg-9", "off"}), false, "pg-9", true, false, false, false},
		{"query failure", &fakeConn{query: func(context.Context, string) (Rows, error) {
			return nil, errors.New("connection reset")
		}}, false, "", false, false, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := clocktest.New(t0)
			d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) { return tc.conn, nil }}
			sink := newProbeSink()
			w := NewMonitorWorker(Subscription{ExpectedIdentity: "pg-0", Target: DialTarget{Host: "pg-0.x"}, Every: 10 * time.Second},
				testDeps(clock, d), sink)
			w.round(context.Background())
			begins, res := sink.snapshot()
			if len(begins) != 1 || len(res) != 1 {
				t.Fatalf("begins=%d results=%d", len(begins), len(res))
			}
			r := res[0]
			t.Logf("reachable=%v identity=%q inRecovery=%v readOnly=%v err=%q", r.Reachable, r.Identity, r.InRecovery, r.ReadOnly, r.Err)
			if r.Reachable != tc.reachable || r.Identity != tc.identity || r.InRecovery != tc.inRecovery || r.ReadOnly != tc.readOnly || (r.Err != "") != tc.wantErr {
				t.Fatalf("result = %+v", r)
			}
			if !r.StartedAt.Equal(t0) || !begins[0].Equal(t0) || !r.ObservedAt.Equal(t0) {
				t.Fatalf("times: begin=%s started=%s observed=%s", begins[0], r.StartedAt, r.ObservedAt)
			}
			if tc.conn.IsClosed() != tc.wantClosed {
				t.Fatalf("conn closed=%v, want %v", tc.conn.IsClosed(), tc.wantClosed)
			}
		})
	}
}

func TestMonitorRunOneRoundPerInterval(t *testing.T) {
	clock := clocktest.New(t0)
	conn := rowsConn([]any{false, "pg-0", "off"})
	d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) { return conn, nil }}
	sink := newProbeSink()
	w := NewMonitorWorker(Subscription{ExpectedIdentity: "pg-0", Target: DialTarget{Host: "pg-0.x"}, Every: 10 * time.Second},
		testDeps(clock, d), sink)
	r := Start(context.Background(), w.Run)
	<-sink.put
	for i := 0; i < 2; i++ {
		waitTimer(t, clock)
		// 대기는 정확히 Every 다. 1ns 모자란 시각에는 타이머가 남아 있고 회차가 없다. Every 에 닿아야 다음 회차가 돈다.
		clock.Advance(10*time.Second - time.Nanosecond)
		if n := clock.Pending(); n != 1 {
			t.Fatalf("wait timer fired before Every: pending=%d", n)
		}
		// 남은 타이머가 worker 가 새로 건 것일 수 있다. worker 는 결과를 게시한 뒤에 다음 타이머를 걸므로 그때는 게시가 먼저 와 있다.
		select {
		case <-sink.put:
			t.Fatal("round ran before Every")
		default:
		}
		clock.Advance(time.Nanosecond)
		<-sink.put
	}
	r.Stop()
	_, res := sink.snapshot()
	if len(res) != 3 || !res[2].StartedAt.Equal(t0.Add(20*time.Second)) {
		t.Fatalf("rounds=%d last=%s", len(res), res[len(res)-1].StartedAt)
	}
	if !conn.IsClosed() {
		t.Fatal("Run returned without closing its connection")
	}
}

// waitTimer 는 worker 가 다음 대기 타이머를 만들 때까지 기다린다. 만들기 전에 Advance 하면 그 회차를 놓친다.
func waitTimer(t *testing.T, c *clocktest.FakeClock) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for c.Pending() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("worker did not arm its wait timer")
		}
		time.Sleep(time.Millisecond)
	}
}

// --- discovery ---

type discoverySink struct {
	mu     sync.Mutex
	rounds []DiscoveryRound
}

func (s *discoverySink) Begin(time.Time) {}
func (s *discoverySink) Put(r DiscoveryRound) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rounds = append(s.rounds, r)
}

func replicaRows(rows ...[]any) *fakeConn { return rowsConn(rows...) }

func row(id, role string) []any {
	var lsn *int64
	var cpu *float64
	var at *time.Time
	return []any{id, role, lsn, cpu, at}
}

const testDomain = "abc.example"

func discoverySpec(mode observation.Mode) observation.DiscoverySpec {
	return observation.DiscoverySpec{
		Lane:           observation.LaneSource,
		Writer:         observation.Endpoint{Host: "cluster", Port: 5432},
		Reader:         observation.Endpoint{Host: "cluster-ro", Port: 5432},
		EndpointDomain: testDomain,
		Mode:           mode,
		Every:          3 * time.Second,
	}
}

func discoveryRound(t *testing.T, mode observation.Mode, byHost map[string]*fakeConn, resolver Resolver) DiscoveryRound {
	t.Helper()
	clock := clocktest.New(t0)
	d := &fakeDialer{dial: func(_ context.Context, tg DialTarget) (Conn, error) {
		if c, ok := byHost[tg.Host]; ok {
			return c, nil
		}
		return nil, errors.New(tg.Host + " refused")
	}}
	deps := testDeps(clock, d)
	deps.Resolver = resolver
	sink := &discoverySink{}
	w := NewDiscoveryWorker(discoverySpec(mode), "postgres", "require", observation.Credentials{Username: "u", Password: "p"}, deps, sink)
	w.round(context.Background())
	if len(sink.rounds) != 1 {
		t.Fatalf("rounds = %d", len(sink.rounds))
	}
	return sink.rounds[0]
}

func TestDiscoveryPrefersWriterEndpointAndDerivesTopology(t *testing.T) {
	writer := replicaRows(row("pg-0", "writer"), row("pg-2", "reader"), row("pg-1", "reader"))
	reader := replicaRows(row("pg-0", "writer"))
	r := discoveryRound(t, observation.ModeNormal, map[string]*fakeConn{"cluster": writer, "cluster-ro": reader}, nil)
	s := r.Success
	if s == nil || !r.Attempt.Checked || r.Attempt.Err != "" || s.From != observation.SideWriter {
		t.Fatalf("round = %+v", r)
	}
	top := s.Topology
	t.Logf("from=%s writer=%s readers=%s rows=%d", s.From, top.Writer, strings.Join(top.Readers, ","), len(top.Rows))
	if top.Writer != "pg-0" || top.WriterCount != 1 || !reflect.DeepEqual(top.Readers, []string{"pg-1", "pg-2"}) || top.Port != 5432 {
		t.Fatalf("topology = %+v", top)
	}
	if top.Rows[1].ServerID != "pg-2" {
		t.Fatalf("rows must keep SQL order: %+v", top.Rows)
	}
	if top.Endpoints["pg-1"] != "pg-1."+testDomain || s.MemberIPs != nil {
		t.Fatalf("endpoints=%v ips=%v", top.Endpoints, s.MemberIPs)
	}

	two := discoveryRound(t, observation.ModeNormal, map[string]*fakeConn{
		"cluster": replicaRows(row("pg-0", "writer"), row("pg-1", "writer"), row("pg-2", "reader")),
	}, nil).Success.Topology
	t.Logf("two writers: writer=%q writerCount=%d readers=%v", two.Writer, two.WriterCount, two.Readers)
	if two.Writer != "" || two.WriterCount != 2 || !reflect.DeepEqual(two.Readers, []string{"pg-2"}) || len(two.Endpoints) != 3 {
		t.Fatalf("two writers topology = %+v", two)
	}

	spec := discoverySpec(observation.ModeNormal)
	spec.EndpointDomain = ""
	if eps := topologyOf([]observation.ReplicaRow{{ServerID: "pg-0", Role: observation.RoleWriter}}, spec).Endpoints; eps != nil {
		t.Fatalf("empty domain must give nil endpoints, got %v", eps)
	}
}

func TestDiscoveryFallsBackToReaderThenRecordsFailure(t *testing.T) {
	r := discoveryRound(t, observation.ModeNormal, map[string]*fakeConn{"cluster-ro": replicaRows(row("pg-0", "writer"), row("pg-1", "reader"))}, nil)
	if r.Success == nil || r.Success.From != observation.SideReader || r.Attempt.Err != "" || !r.Attempt.Checked {
		t.Fatalf("reader fallback = %+v", r)
	}

	r = discoveryRound(t, observation.ModeNormal, map[string]*fakeConn{}, nil)
	t.Logf("both failed: checked=%v successNil=%v err=%q", r.Attempt.Checked, r.Success == nil, r.Attempt.Err)
	if r.Success != nil || r.Attempt.Checked || r.Attempt.Err != "cluster refused\ncluster-ro refused" {
		t.Fatalf("both failed = %+v", r)
	}

	// 행을 읽다 실패하면 절반만 읽은 목록을 성공으로 내지 않는다
	broken := &fakeConn{query: func(context.Context, string) (Rows, error) {
		return &fakeRows{rows: [][]any{row("pg-0", "writer")}, err: errors.New("read failed")}, nil
	}}
	r = discoveryRound(t, observation.ModeNormal, map[string]*fakeConn{"cluster": broken}, nil)
	if r.Success != nil || !broken.IsClosed() {
		t.Fatalf("partial read = %+v closed=%v", r, broken.IsClosed())
	}
}

type fakeResolver map[string][]string

func (f fakeResolver) LookupHost(_ context.Context, h string) ([]string, error) {
	if a, ok := f[h]; ok {
		return a, nil
	}
	return nil, errors.New("nxdomain")
}

func TestDiscoveryBlueGreenResolvesSameRound(t *testing.T) {
	r := discoveryRound(t, observation.ModeBlueGreen, map[string]*fakeConn{
		"cluster": replicaRows(row("pg-0", "writer"), row("pg-1", "reader")),
	}, fakeResolver{"pg-0." + testDomain: {"10.0.0.9", "10.0.0.2"}})
	ips := r.Success.MemberIPs
	h0, h1 := "pg-0."+testDomain, "pg-1."+testDomain
	t.Logf("ips: %s=%s err=%q / %s=%s err=%q", h0, ips[h0].Address, ips[h0].Err, h1, ips[h1].Address, ips[h1].Err)
	if ips[h0].Address != "10.0.0.2" || ips[h0].Err != "" || ips[h1].Address != "" || ips[h1].Err != "nxdomain" || ips[h1].ResolvedAt.IsZero() {
		t.Fatalf("member ips = %+v", ips)
	}
	if len(r.Success.Topology.Readers) != 1 {
		t.Fatal("a DNS failure must not remove the member from the topology")
	}
}

func TestCanceledRoundIsNotPut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	conn := &fakeConn{query: func(context.Context, string) (Rows, error) {
		cancel()
		return nil, context.Canceled
	}}
	clock := clocktest.New(t0)
	d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) { return conn, nil }}
	sink := newProbeSink()
	w := NewMonitorWorker(Subscription{ExpectedIdentity: "pg-0", Target: DialTarget{Host: "pg-0.x"}, Every: time.Second}, testDeps(clock, d), sink)
	w.round(ctx)
	if begins, res := sink.snapshot(); len(begins) != 1 || len(res) != 0 {
		t.Fatalf("canceled round: begins=%d results=%d", len(begins), len(res))
	}
}

// ctxResolver 는 net.Resolver 처럼 끝난 ctx 에서는 답하지 않는다.
type ctxResolver map[string][]string

func (f ctxResolver) LookupHost(ctx context.Context, h string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return f[h], nil
}

// Blue/Green 회차에서 reader 질의가 매달려도 writer 가 답했으면 같은 회차 DNS 가 IP 를 채우고, 회차는 마감까지
// 붙들리지 않는다. 끊긴 reader 질의는 Dial 실패로 세지 않는다.
func TestDiscoveryBlueGreenHungReaderKeepsDNS(t *testing.T) {
	clock := clocktest.New(t0)
	entered := make(chan struct{}, 1)
	hung := blockingConn(entered)
	d := &fakeDialer{dial: func(_ context.Context, tg DialTarget) (Conn, error) {
		if tg.Host == "cluster" {
			return &fakeConn{query: func(context.Context, string) (Rows, error) {
				<-entered // reader 질의가 매달린 뒤에 답한다
				return &fakeRows{rows: [][]any{row("pg-0", "writer")}}, nil
			}}, nil
		}
		return hung, nil
	}}
	deps := testDeps(clock, d)
	deps.Timeout = 300 * time.Millisecond
	deps.Resolver = ctxResolver{"pg-0." + testDomain: {"10.0.0.2"}}
	sink := &discoverySink{}
	w := NewDiscoveryWorker(discoverySpec(observation.ModeBlueGreen), "postgres", "require", observation.Credentials{}, deps, sink)

	began := time.Now()
	w.round(context.Background())
	took := time.Since(began)
	r := sink.rounds[0]
	ip := r.Success.MemberIPs["pg-0."+testDomain]
	t.Logf("took=%s from=%s ip=%q err=%q readerClosed=%v readerFails=%d", took, r.Success.From, ip.Address, ip.Err, hung.IsClosed(), w.reader.fails)
	if r.Success.From != observation.SideWriter || ip.Address != "10.0.0.2" || ip.Err != "" {
		t.Fatalf("hung reader must not starve DNS: %+v", r.Success.MemberIPs)
	}
	if took >= deps.Timeout-deps.Timeout/dnsShare || !hung.IsClosed() || w.reader.fails != 0 {
		t.Fatalf("round must cut the reader query: took=%s closed=%v fails=%d", took, hung.IsClosed(), w.reader.fails)
	}
}

// Blue/Green 회차에서 writer 질의가 SQL 마감까지 매달려도, reader 결과로 성공한 회차의 DNS 에는 마감이 남는다.
func TestDiscoveryBlueGreenHungWriterKeepsDNS(t *testing.T) {
	clock := clocktest.New(t0)
	d := &fakeDialer{dial: func(_ context.Context, tg DialTarget) (Conn, error) {
		if tg.Host == "cluster" {
			return blockingConn(nil), nil
		}
		return replicaRows(row("pg-0", "writer")), nil
	}}
	deps := testDeps(clock, d)
	deps.Timeout = 300 * time.Millisecond
	deps.Resolver = ctxResolver{"pg-0." + testDomain: {"10.0.0.2"}}
	sink := &discoverySink{}
	NewDiscoveryWorker(discoverySpec(observation.ModeBlueGreen), "postgres", "require", observation.Credentials{}, deps, sink).round(context.Background())
	r := sink.rounds[0]
	ip := r.Success.MemberIPs["pg-0."+testDomain]
	t.Logf("from=%s ip=%q err=%q attemptErr=%q", r.Success.From, ip.Address, ip.Err, r.Attempt.Err)
	if r.Success.From != observation.SideReader || ip.Address != "10.0.0.2" || ip.Err != "" || r.Attempt.Err != "" {
		t.Fatalf("hung writer must not starve DNS: %+v", r)
	}
}

// blockingConn 은 ctx 가 끝날 때까지 Query 를 붙든다. entered 로 진입을 알린다.
func blockingConn(entered chan<- struct{}) *fakeConn {
	return &fakeConn{query: func(ctx context.Context, _ string) (Rows, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
}

// 회차 timeout 은 완료된 실패다. Put 한다. 부모 취소만 Put 하지 않는다.
func TestTimedOutRoundIsPut(t *testing.T) {
	clock := clocktest.New(t0)
	conn := blockingConn(nil)
	d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) { return conn, nil }}
	deps := testDeps(clock, d)
	deps.Timeout = 5 * time.Millisecond

	sink := newProbeSink()
	NewMonitorWorker(Subscription{ExpectedIdentity: "pg-0", Target: DialTarget{Host: "pg-0.x"}, Every: time.Second}, deps, sink).round(context.Background())
	if _, res := sink.snapshot(); len(res) != 1 || res[0].Reachable || res[0].Err == "" {
		t.Fatalf("monitor timeout round = %+v", res)
	}

	ds := &discoverySink{}
	NewDiscoveryWorker(discoverySpec(observation.ModeNormal), "postgres", "require", observation.Credentials{}, deps, ds).round(context.Background())
	if len(ds.rounds) != 1 || ds.rounds[0].Attempt.Checked || ds.rounds[0].Attempt.Err == "" {
		t.Fatalf("discovery timeout round = %+v", ds.rounds)
	}
}

// 진행 중인 회차에 Stop 하면 결과를 남기지 않고 연결을 닫은 뒤 돌아온다.
func TestStopDuringRound(t *testing.T) {
	entered := make(chan struct{}, 2)
	clock := clocktest.New(t0)
	conns := []*fakeConn{blockingConn(entered), blockingConn(entered)}
	var n int
	var mu sync.Mutex
	d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) {
		mu.Lock()
		defer mu.Unlock()
		c := conns[n]
		n++
		return c, nil
	}}
	deps := testDeps(clock, d)
	deps.Timeout = time.Hour
	ds := &discoverySink{}
	r := Start(context.Background(), NewDiscoveryWorker(discoverySpec(observation.ModeNormal), "postgres", "require", observation.Credentials{}, deps, ds).Run)
	<-entered
	<-entered
	r.Stop()
	if len(ds.rounds) != 0 || !conns[0].IsClosed() || !conns[1].IsClosed() {
		t.Fatalf("after Stop: rounds=%d closed=%v,%v", len(ds.rounds), conns[0].IsClosed(), conns[1].IsClosed())
	}
}

// 시각은 회차 시작과 결과 확정에서 읽는다. NULL 이 아닌 열도 옮긴다.
func TestRoundTimesAndValues(t *testing.T) {
	clock := clocktest.New(t0)
	conn := &fakeConn{query: func(context.Context, string) (Rows, error) {
		clock.Advance(21 * time.Millisecond)
		return &fakeRows{rows: [][]any{{false, "pg-0", "off"}}}, nil
	}}
	d := &fakeDialer{dial: func(context.Context, DialTarget) (Conn, error) { return conn, nil }}
	sink := newProbeSink()
	NewMonitorWorker(Subscription{ExpectedIdentity: "pg-0", Target: DialTarget{Host: "pg-0.x"}, Every: time.Second}, testDeps(clock, d), sink).round(context.Background())
	_, res := sink.snapshot()
	if r := res[0]; !r.StartedAt.Equal(t0) || !r.ObservedAt.Equal(t0.Add(21*time.Millisecond)) || r.Latency != 21*time.Millisecond {
		t.Fatalf("times = %+v", r)
	}

	lsn, cpu, at := int64(42), 3.5, t0.Add(-time.Second)
	rows := replicaRows([]any{"pg-0", "writer", &lsn, &cpu, &at})
	top := discoveryRound(t, observation.ModeNormal, map[string]*fakeConn{"cluster": rows}, nil).Success.Topology
	if r := top.Rows[0]; r.DurableLSN != 42 || r.CPU != 3.5 || !r.LastUpdate.Equal(at) {
		t.Fatalf("row = %+v", r)
	}
}
