package rds

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// fakeAPI 는 페이지 크기 1 로 돌려주고, 호출을 기록하고, 지정한 단계·페이지에서 실패한다.
type fakeAPI struct {
	mu        sync.Mutex
	clusters  []observation.Cluster
	instances []observation.Instance
	deps      []Deployment
	failOn    string // "DescribeDBInstances" 처럼 단계 이름. 두 번째 페이지에서 실패한다
	calls     []string
	block     chan struct{} // nil 이 아니면 첫 호출이 이것을 기다린다
}

func page[T any](items []T, mk string) ([]T, string) {
	i := 0
	if mk != "" {
		i, _ = strconv.Atoi(mk)
	}
	if i >= len(items) {
		return nil, ""
	}
	next := ""
	if i+1 < len(items) {
		next = strconv.Itoa(i + 1)
	}
	return items[i : i+1], next
}

func (f *fakeAPI) record(stage string, ids []string, mk string) error {
	f.mu.Lock()
	f.calls = append(f.calls, fmt.Sprintf("%s%v@%s", stage, ids, mk))
	block := f.block
	f.block = nil
	fail := f.failOn == stage && mk != ""
	f.mu.Unlock()
	if block != nil {
		<-block
	}
	if fail {
		return errors.New("throttled")
	}
	return nil
}

func in(v string, set []string) bool {
	for _, s := range set {
		if s == v {
			return true
		}
	}
	return false
}

func (f *fakeAPI) DescribeDBClusters(_ context.Context, ids []string, mk string) ([]observation.Cluster, string, error) {
	if err := f.record("DescribeDBClusters", ids, mk); err != nil {
		return nil, "", err
	}
	var hit []observation.Cluster
	for _, c := range f.clusters {
		if in(c.Identifier, ids) || in(c.ARN, ids) {
			hit = append(hit, c)
		}
	}
	p, next := page(hit, mk)
	return p, next, nil
}

func (f *fakeAPI) DescribeDBInstances(_ context.Context, ids []string, mk string) ([]observation.Instance, string, error) {
	if err := f.record("DescribeDBInstances", ids, mk); err != nil {
		return nil, "", err
	}
	var hit []observation.Instance
	for _, i := range f.instances {
		if in(i.ClusterIdentifier, ids) {
			hit = append(hit, i)
		}
	}
	p, next := page(hit, mk)
	return p, next, nil
}

func (f *fakeAPI) DescribeBlueGreenDeployments(_ context.Context, src []string, mk string) ([]Deployment, string, error) {
	if err := f.record("DescribeBlueGreenDeployments", src, mk); err != nil {
		return nil, "", err
	}
	var hit []Deployment
	for _, d := range f.deps {
		if in(d.SourceARN, src) {
			hit = append(hit, d)
		}
	}
	p, next := page(hit, mk)
	return p, next, nil
}

type sink struct {
	mu   sync.Mutex
	puts map[observation.CRKey][]observation.RDSRound
}

func (s *sink) Put(cr observation.CRKey, r observation.RDSRound) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.puts == nil {
		s.puts = map[observation.CRKey][]observation.RDSRound{}
	}
	s.puts[cr] = append(s.puts[cr], r)
}

func (s *sink) last(cr observation.CRKey) (observation.RDSRound, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.puts[cr]
	if len(l) == 0 {
		return observation.RDSRound{}, 0
	}
	return l[len(l)-1], len(l)
}

var (
	crA = observation.CRKey{Namespace: "db", Name: "a"}
	crB = observation.CRKey{Namespace: "db", Name: "b"}
)

func region() *fakeAPI {
	return &fakeAPI{
		clusters: []observation.Cluster{
			{ARN: "arn:pg", Identifier: "pg", Endpoint: "pg.cluster", Port: 5432},
			{ARN: "arn:other", Identifier: "other", Port: 5432},
			{ARN: "arn:pg-green", Identifier: "pg-green", Endpoint: "pg-green.cluster", ReaderEndpoint: "pg-green.ro", Port: 5432},
		},
		instances: []observation.Instance{
			{ClusterIdentifier: "pg", Identifier: "pg-1"}, {ClusterIdentifier: "pg", Identifier: "pg-0"},
			{ClusterIdentifier: "other", Identifier: "other-0"},
			{ClusterIdentifier: "pg-green", Identifier: "pg-green-0"},
		},
		deps: []Deployment{
			{Identifier: "bgd-old", SourceARN: "arn:pg", TargetARN: "arn:pg-green", CreateTime: t0.Add(-time.Hour)},
			{Identifier: "bgd-new", SourceARN: "arn:pg", TargetARN: "arn:pg-green", CreateTime: t0,
				Relations: []observation.Relation{{SourceName: "pg-0", TargetName: "pg-green-0"}, {SourceName: "pg-1", TargetName: "pg-green-1"}}},
		},
	}
}

func cfg() Config { return Config{Interval: 30 * time.Second, Timeout: time.Second, PerSecond: 1000} }

func wakes(w *Worker) int { return len(w.wake) }

func TestRegisterAndRefresh(t *testing.T) {
	c := clocktest.New(t0)
	w := New(region(), &sink{}, cfg(), c)
	e1 := w.Register(crA, Registration{Cluster: "pg"})
	e2 := w.Register(crA, Registration{Cluster: "pg"})
	e3 := w.Register(crA, Registration{Cluster: "pg", BlueGreenEnabled: true})
	w.Unregister(crA)
	if _, ok := w.Epoch(crA); ok {
		t.Fatal("unregistered CR must have no epoch")
	}
	e4 := w.Register(crA, Registration{Cluster: "pg", BlueGreenEnabled: true})
	t.Logf("epochs: %d %d %d %d", e1, e2, e3, e4)
	if [4]uint64{e1, e2, e3, e4} != [4]uint64{1, 1, 2, 3} {
		t.Fatalf("epochs = %d %d %d %d", e1, e2, e3, e4)
	}

	// 다섯 번의 Refresh 는 신호 하나와 가장 높은 하한 하나로 합쳐진다.
	<-w.wake
	for i := 20; i <= 24; i++ {
		w.Refresh(crA, t0.Add(time.Duration(i)*time.Second))
	}
	if wakes(w) != 1 || !w.wanted[crA].Equal(t0.Add(24*time.Second)) {
		t.Fatalf("wanted=%v wake=%d", w.wanted[crA], wakes(w))
	}
	w.Refresh(crA, t0) // 하한은 내리지 않는다
	if !w.wanted[crA].Equal(t0.Add(24 * time.Second)) {
		t.Fatal("refresh must not lower the bound")
	}
	t.Logf("refresh: wanted=%s epoch=%d wake=%d", w.wanted[crA].Format("15:04:05"), e4, wakes(w))

	// 관리 중이 아니면 무시, 이미 만족이면 무시, 같은 시각은 만족이 아니다.
	<-w.wake
	w.Refresh(crB, t0)
	w.lastSuccess[crA] = t0.Add(30 * time.Second)
	w.Refresh(crA, t0.Add(29*time.Second))
	if wakes(w) != 0 {
		t.Fatal("unmanaged or satisfied refresh must not wake")
	}
	w.Refresh(crA, t0.Add(30*time.Second))
	if wakes(w) != 1 {
		t.Fatal("a success that started at the bound itself does not satisfy it")
	}
	// 진행 중 회차가 요청보다 늦게 시작했으면 깨우지 않는다.
	<-w.wake
	running := t0.Add(40 * time.Second)
	w.running = &running
	w.Refresh(crA, t0.Add(39*time.Second))
	if wakes(w) != 0 {
		t.Fatal("a running round that started after the bound satisfies it")
	}
	if w.limiter.Limit() != 1000 || w.limiter.Burst() != 1 {
		t.Fatalf("limiter: limit=%v burst=%d", w.limiter.Limit(), w.limiter.Burst())
	}
	t.Logf("limiter: limit=%v burst=%d", w.limiter.Limit(), w.limiter.Burst())
}

func TestRoundSuccessAndBlueGreen(t *testing.T) {
	api, s := region(), &sink{}
	c := clocktest.New(t0)
	w := New(api, s, cfg(), c)
	w.Register(crA, Registration{Cluster: "pg", BlueGreenEnabled: true})
	w.Register(crB, Registration{Cluster: "other"})
	w.Refresh(crA, t0.Add(-time.Second))
	if !w.wanted[crB].Equal(t0) {
		t.Fatal("a new registration must want a round started after it")
	}
	c.Advance(time.Millisecond)
	w.round(context.Background())

	a, _ := s.last(crA)
	if a.Outcome != observation.RDSSuccess || a.Cluster == nil || a.Cluster.Identifier != "pg" || a.FromCache {
		t.Fatalf("A = %+v", a)
	}
	if len(a.Instances) != 2 || a.Instances[0].Identifier != "pg-0" {
		t.Fatalf("A instances = %+v", a.Instances)
	}
	bg := a.BlueGreen
	if !bg.Checked || !bg.Exists || bg.DeploymentIdentifier != "bgd-new" || bg.TargetClusterIdentifier != "pg-green" ||
		bg.TargetWriterEndpoint != "pg-green.cluster" || len(bg.TargetInstances) != 1 || !bg.Partial {
		t.Fatalf("A blue/green = %+v", bg)
	}
	b, _ := s.last(crB)
	if b.Outcome != observation.RDSSuccess || b.BlueGreen.Checked || b.Registration != 2 || !b.StartedAt.Equal(a.StartedAt) {
		t.Fatalf("B = %+v", b)
	}
	if len(w.wanted) != 0 {
		t.Fatalf("a success started after the bound must clear it: %v", w.wanted)
	}
	// 필터는 중복 없이 정렬된다.
	if api.calls[0] != "DescribeDBClusters[other pg]@" {
		t.Fatalf("calls = %v", api.calls)
	}
}

func TestPageFailure(t *testing.T) {
	api, s := region(), &sink{}
	api.failOn = "DescribeDBInstances"
	c := clocktest.New(t0)
	w := New(api, s, cfg(), c)
	w.Register(crA, Registration{Cluster: "pg"})
	w.Refresh(crA, t0.Add(-time.Second))
	w.round(context.Background())
	a, _ := s.last(crA)
	t.Logf("outcome=%s err=%q clusterNil=%v", a.Outcome, a.Err, a.Cluster == nil)
	if a.Outcome != observation.RDSFailed || a.Err != "DescribeDBInstances: throttled" || a.Cluster != nil || a.Instances != nil {
		t.Fatalf("failed round = %+v", a)
	}
	if _, ok := w.wanted[crA]; !ok {
		t.Fatal("a failed round must keep the bound")
	}
	t.Logf("retry after %v", w.retryAt.Sub(t0))
	if w.retryAt.Sub(t0) != time.Second {
		t.Fatalf("retryAt = %v", w.retryAt)
	}
	w.round(context.Background())
	w.round(context.Background())
	if w.failures != 3 || w.retryAt.Sub(t0) != 4*time.Second {
		t.Fatalf("backoff: failures=%d retry=%v", w.failures, w.retryAt.Sub(t0))
	}
	if backoff(40, 30*time.Second) != 30*time.Second {
		t.Fatal("backoff must cap at Interval")
	}
}

func TestRoundSkippedAndUnregistered(t *testing.T) {
	api, s := region(), &sink{}
	w := New(api, s, cfg(), clocktest.New(t0))
	w.Register(crA, Registration{})
	w.round(context.Background())
	if a, _ := s.last(crA); a.Outcome != observation.RDSSkipped || a.Err != "" {
		t.Fatalf("skipped = %+v", a)
	}
	if len(api.calls) != 0 {
		t.Fatalf("an empty filter must not call the API: %v", api.calls)
	}

	// 회차 중 Unregister 된 CR 과 등록이 바뀐 CR 의 결과는 버린다.
	block := make(chan struct{})
	api.block = block
	w.Register(crA, Registration{Cluster: "pg"})
	w.Register(crB, Registration{Cluster: "other"})
	done := make(chan struct{})
	go func() { w.round(context.Background()); close(done) }()
	for {
		w.mu.Lock()
		r := w.running
		w.mu.Unlock()
		if r != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	_, beforeA := s.last(crA)
	w.Unregister(crA)
	w.Register(crB, Registration{Cluster: "other", BlueGreenEnabled: true})
	close(block)
	<-done
	if _, n := s.last(crA); n != beforeA {
		t.Fatal("an unregistered CR got a late result")
	}
	if _, n := s.last(crB); n != 0 {
		t.Fatal("a re-registered CR got the old registration's result")
	}
}

func TestLatestDeploymentWins(t *testing.T) {
	got := latestBySource([]Deployment{
		{Identifier: "a", SourceARN: "s", CreateTime: t0},
		{Identifier: "b", SourceARN: "s", CreateTime: t0.Add(time.Minute)},
		{Identifier: "c", SourceARN: "s", CreateTime: t0.Add(-time.Minute)},
	})
	if got["s"].Identifier != "b" {
		t.Fatalf("latest = %+v", got["s"])
	}
	if !reflect.DeepEqual(sortedUnique([]string{"b", "", "a", "b"}), []string{"a", "b"}) {
		t.Fatal("sortedUnique")
	}
}

// pendingBecomes 는 가짜 시계에 걸린 대기 타이머 수가 n 이 될 때까지 기다린다. 5초 안에 되지 않으면 false 다.
func pendingBecomes(c *clocktest.FakeClock, n int) bool {
	deadline := time.Now().Add(5 * time.Second)
	for c.Pending() != n {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// waitPending 은 대기 타이머 수가 n 이 되지 않으면 테스트를 끝낸다. Run 이 타이머를 걸기 전에 Advance 하면 그 회차를 놓친다.
func waitPending(t *testing.T, c *clocktest.FakeClock, n int) {
	t.Helper()
	if !pendingBecomes(c, n) {
		t.Fatalf("pending timers = %d, want %d", c.Pending(), n)
	}
}

// Run: 시작 즉시 한 회차, wanted 는 1ms 뒤로 앞당긴다.
func TestRunSchedule(t *testing.T) {
	api, s := region(), &sink{}
	c := clocktest.New(t0)
	w := New(api, s, cfg(), c)
	w.Register(crA, Registration{Cluster: "pg"})
	<-w.wake // 등록 신호를 비운다. 남겨 두면 Run 이 첫 타이머를 한 번 다시 걸고, 그 틈의 Advance 가 타이머를 놓친다
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	waitRounds := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, got := s.last(crA); got >= n && c.Pending() > 0 {
				return
			}
			if time.Now().After(deadline) {
				_, got := s.last(crA)
				t.Fatalf("rounds = %d, want %d", got, n)
			}
			time.Sleep(time.Millisecond)
		}
	}
	// 첫 회차는 등록 하한 + 1ms 에 돈다.
	waitPending(t, c, 1)
	c.Advance(time.Millisecond)
	waitRounds(1)
	// 다음 정기 회차 전에 미래 하한 요청이 오면 즉시 돌지 않고 하한 + 1ms 에 돈다.
	// Refresh 가 남기는 하한과 신호를 잠금을 쥔 채 넣는다. Run 은 신호를 받아 정기 타이머를 멈춘 뒤 이 잠금에서 기다리므로,
	// 타이머가 0 이 된 것을 보고 잠금을 풀면 그 뒤에 걸린 타이머는 Run 이 하한을 반영해 다시 건 것이다.
	w.mu.Lock()
	w.wanted[crA] = t0.Add(5 * time.Second)
	w.signal()
	stopped := pendingBecomes(c, 0)
	w.mu.Unlock()
	if !stopped { // 잠금을 쥔 채 Fatal 하면 defer 가 이 잠금을 기다리는 Run 의 종료를 기다려 테스트가 멈춘다
		t.Fatalf("pending timers = %d, want 0", c.Pending())
	}
	waitPending(t, c, 1)
	if _, n := s.last(crA); n != 1 {
		t.Fatalf("a future bound must not start a round now: rounds=%d", n)
	}
	c.Advance(5 * time.Second)
	waitRounds(2)
	r, n := s.last(crA)
	if n != 2 || !r.StartedAt.Equal(t0.Add(5*time.Second+time.Millisecond)) {
		t.Fatalf("pulled round: n=%d started at %v", n, r.StartedAt.Sub(t0))
	}
}

// Run: 실패한 회차 뒤에는 retryAt 전에 다시 시작하지 않는다. 채워지지 않은 wanted 도 그 하한을 넘지 못한다.
func TestRunHoldsUntilRetryAt(t *testing.T) {
	api, s := region(), &sink{}
	api.failOn = "DescribeDBInstances"
	c := clocktest.New(t0)
	w := New(api, s, cfg(), c)
	w.Register(crA, Registration{Cluster: "pg"})
	<-w.wake // 등록 신호를 비운다. 남겨 두면 Run 이 첫 타이머를 한 번 다시 걸고, 그 틈의 Advance 가 타이머를 놓친다
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	// 첫 회차는 t0+1ms 에 돌아 실패한다. 등록이 남긴 wanted 는 그대로라 due 는 지금이지만, Run 은 retryAt(1초 뒤)까지 타이머를 건다.
	waitPending(t, c, 1)
	c.Advance(time.Millisecond)
	waitPending(t, c, 1)
	r, n := s.last(crA)
	if n != 1 || r.Outcome != observation.RDSFailed || !r.StartedAt.Equal(t0.Add(time.Millisecond)) {
		t.Fatalf("first round: n=%d outcome=%s started at %v", n, r.Outcome, r.StartedAt.Sub(t0))
	}
	// retryAt 1ms 전까지는 타이머가 남아 있고 회차가 늘지 않는다. 타이머 수를 먼저 읽는다 — Run 은 회차를 게시한 뒤에 다음
	// 타이머를 걸므로, 남은 타이머가 새로 건 것이면 회차 수가 이미 늘어 있다.
	c.Advance(time.Second - time.Millisecond)
	pending := c.Pending()
	if _, n := s.last(crA); pending != 1 || n != 1 {
		t.Fatalf("a round started before retryAt: rounds=%d pending=%d", n, pending)
	}
	// retryAt 에 닿으면 다음 회차가 돈다.
	c.Advance(time.Millisecond)
	waitPending(t, c, 1)
	r, n = s.last(crA)
	if n != 2 || !r.StartedAt.Equal(t0.Add(time.Second+time.Millisecond)) {
		t.Fatalf("retried round: n=%d started at %v", n, r.StartedAt.Sub(t0))
	}
}

func TestInstanceARN(t *testing.T) {
	for arn, want := range map[string]bool{
		"arn:aws:rds:ap-northeast-2:123456789012:db:orders-1":                    true,
		"arn:aws:rds:ap-northeast-2:123456789012:cluster:orders":                 false,
		"arn:aws:rds:ap-northeast-2:123456789012:cluster-endpoint:orders-custom": false,
		"arn:aws-cn:rds:cn-north-1:123456789012:db:orders-1-green-abcdef":        true,
	} {
		if got := isInstanceARN(arn); got != want {
			t.Fatalf("isInstanceARN(%q) = %v", arn, got)
		}
	}
}

// 같은 내용을 다시 Register 하면 번호가 그대로다. 수명이 바뀐 CR 은 Unregister 를 거쳐야 새 번호를 받는다 —
// runtime 의 resetLifetime 이 이것에 기댄다.
func TestReregisterAfterUnregisterGetsNewEpoch(t *testing.T) {
	w := New(&fakeAPI{}, &sink{}, Config{}, clocktest.New(time.Unix(0, 0)))
	cr := observation.CRKey{Namespace: "db", Name: "orders"}
	reg := Registration{Cluster: "orders"}
	e1 := w.Register(cr, reg)
	if e2 := w.Register(cr, reg); e2 != e1 {
		t.Fatalf("same registration changed epoch: %d -> %d", e1, e2)
	}
	w.Unregister(cr)
	if e3 := w.Register(cr, reg); e3 == e1 {
		t.Fatalf("re-registration after Unregister kept epoch %d", e1)
	}
}

// 빈 Cluster 등록은 회차가 아무것도 묻지 않은 CR 이다. 다른 CR 의 조회가 실패한 회차에서도 Skipped 로 게시하고 하한을 지운다.
func TestPageFailureSkipsEmptyRegistration(t *testing.T) {
	api, s := region(), &sink{}
	api.failOn = "DescribeDBInstances"
	w := New(api, s, cfg(), clocktest.New(t0))
	w.Register(crA, Registration{Cluster: "pg"})
	w.Register(crB, Registration{})
	w.round(context.Background())

	b, n := s.last(crB)
	t.Logf("empty registration: puts=%d outcome=%s err=%q", n, b.Outcome, b.Err)
	if n != 1 || b.Outcome != observation.RDSSkipped || b.Err != "" {
		t.Fatalf("empty registration in a failed round = %+v", b)
	}
	if _, ok := w.wanted[crB]; ok {
		t.Fatal("an empty registration must not keep its bound after a failed round")
	}
	a, _ := s.last(crA)
	if a.Outcome != observation.RDSFailed || a.Err != "DescribeDBInstances: throttled" {
		t.Fatalf("failed round = %+v", a)
	}
	if _, ok := w.wanted[crA]; !ok {
		t.Fatal("a failed round must keep the bound of the CR it asked about")
	}
}

// Run: 미래 하한은 그 시각이 아니라 1ms 뒤에 회차를 당긴다. 하한과 같은 시각에 시작한 회차는 하한을 채우지 못한다.
func TestRunFutureBoundStartsAfterBound(t *testing.T) {
	api, s := region(), &sink{}
	c := clocktest.New(t0)
	w := New(api, s, cfg(), c)
	w.Register(crA, Registration{Cluster: "pg"})
	w.Refresh(crA, t0.Add(5*time.Second))
	<-w.wake // 등록과 Refresh 의 신호를 비운다. 남겨 두면 Run 이 첫 타이머를 한 번 다시 걸고, 그 틈의 Advance 가 타이머를 놓친다
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	// 하한 시각까지 옮겨도 타이머가 남아 있고 회차가 없다. 타이머 수를 먼저 읽는다 — Run 은 회차를 게시한 뒤에 다음 타이머를
	// 걸므로, 남은 타이머가 새로 건 것이면 회차 수가 이미 늘어 있다.
	waitPending(t, c, 1)
	c.Advance(5 * time.Second)
	pending := c.Pending()
	if _, n := s.last(crA); pending != 1 || n != 0 {
		t.Fatalf("a round started at the bound itself: rounds=%d pending=%d", n, pending)
	}
	// 1ms 뒤에 돈 회차는 하한보다 뒤에 시작했으므로 하한을 지운다.
	c.Advance(time.Millisecond)
	waitPending(t, c, 1)
	r, n := s.last(crA)
	if n != 1 || r.Outcome != observation.RDSSuccess || !r.StartedAt.Equal(t0.Add(5*time.Second+time.Millisecond)) {
		t.Fatalf("pulled round: n=%d outcome=%s started at %v", n, r.Outcome, r.StartedAt.Sub(t0))
	}
	w.mu.Lock()
	_, kept := w.wanted[crA]
	w.mu.Unlock()
	if kept {
		t.Fatal("a round started after the bound must clear it")
	}
}
