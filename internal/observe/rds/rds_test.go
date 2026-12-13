// §5.8 · internal/observe/rds · 완료 기준: Register/Refresh 병합, epoch 로 늦은 결과 차단, 페이지 전부 읽은 뒤 한 번 게시, 실패 backoff.
package rds

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// ─── fakes ───────────────────────────────────────────────────────────────────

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

func newClock() *fakeClock { return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} }

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }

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

// Advance 는 worker 가 timer 를 기다릴 때까지(최대 2초 실시간) 기다린 뒤 시계를 옮긴다(가짜 시계만의 경쟁 방지).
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

// fakeAPI 는 페이지 크기 1 로 나눠 준다. calls 는 페이지 호출 수다. fail 이 있으면 그 종류의 호출이 실패한다.
type fakeAPI struct {
	mu          sync.Mutex
	clusters    []observation.Cluster
	instances   []observation.Instance
	deployments []Deployment
	fail        map[string]error
	calls       map[string]int
	seen        map[string][][]string // 호출 종류 → 받은 필터 값
	block       chan struct{}         // nil 이 아니면 호출이 이 채널을 기다린다(취소 테스트)
}

func newAPI() *fakeAPI {
	return &fakeAPI{fail: map[string]error{}, calls: map[string]int{}, seen: map[string][][]string{}}
}

func pageOf[T any](all []T, marker string) ([]T, string) {
	i := 0
	if marker != "" {
		i = int(marker[0] - '0')
	}
	if i >= len(all) {
		return nil, ""
	}
	next := ""
	if i+1 < len(all) {
		next = string(rune('0' + i + 1))
	}
	return all[i : i+1], next
}

func (a *fakeAPI) enter(ctx context.Context, kind string, filters []string) error {
	a.mu.Lock()
	a.calls[kind]++
	a.seen[kind] = append(a.seen[kind], filters)
	block, fail := a.block, a.fail[kind]
	a.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fail
}

func (a *fakeAPI) DescribeDBClusters(ctx context.Context, ids []string, marker string) ([]observation.Cluster, string, error) {
	if err := a.enter(ctx, "clusters", ids); err != nil {
		return nil, "", err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var match []observation.Cluster
	for _, c := range a.clusters {
		for _, id := range ids {
			if c.Identifier == id || c.ARN == id {
				match = append(match, c)
			}
		}
	}
	page, next := pageOf(match, marker)
	return page, next, nil
}

func (a *fakeAPI) DescribeDBInstances(ctx context.Context, ids []string, marker string) ([]observation.Instance, string, error) {
	if err := a.enter(ctx, "instances", ids); err != nil {
		return nil, "", err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var match []observation.Instance
	for _, in := range a.instances {
		for _, id := range ids {
			if in.ClusterIdentifier == id {
				match = append(match, in)
			}
		}
	}
	page, next := pageOf(match, marker)
	return page, next, nil
}

func (a *fakeAPI) DescribeBlueGreenDeployments(ctx context.Context, sourceARNs []string, marker string) ([]Deployment, string, error) {
	if err := a.enter(ctx, "deployments", sourceARNs); err != nil {
		return nil, "", err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var match []Deployment
	for _, d := range a.deployments {
		for _, arn := range sourceARNs {
			if d.SourceARN == arn {
				match = append(match, d)
			}
		}
	}
	page, next := pageOf(match, marker)
	return page, next, nil
}

func (a *fakeAPI) count(kind string) int { a.mu.Lock(); defer a.mu.Unlock(); return a.calls[kind] }

type put struct {
	cr    observation.CRKey
	round observation.RDSRound
}

type fakeSink struct{ ch chan put }

func newSink() *fakeSink { return &fakeSink{ch: make(chan put, 64)} }

func (s *fakeSink) Put(cr observation.CRKey, r observation.RDSRound) { s.ch <- put{cr, r} }

func (s *fakeSink) next(t *testing.T) put {
	t.Helper()
	select {
	case p := <-s.ch:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("게시가 오지 않았다")
		return put{}
	}
}

func (s *fakeSink) none(t *testing.T) {
	t.Helper()
	select {
	case p := <-s.ch:
		t.Fatalf("게시가 없어야 한다: %+v", p)
	default:
	}
}

var (
	orders  = observation.CRKey{Namespace: "db", Name: "orders"}
	billing = observation.CRKey{Namespace: "db", Name: "billing"}
)

func fixture() *fakeAPI {
	api := newAPI()
	api.clusters = []observation.Cluster{
		{ARN: "arn:orders", Identifier: "orders-aurora", Status: "available", Endpoint: "orders.cluster-x", ReaderEndpoint: "orders.cluster-ro-x", Port: 5432},
		{ARN: "arn:billing", Identifier: "billing-aurora", Status: "available", Port: 5432},
		{ARN: "arn:orders-green", Identifier: "orders-aurora-green", Status: "available", Endpoint: "green.cluster-x", ReaderEndpoint: "green.cluster-ro-x", Port: 5433},
	}
	api.instances = []observation.Instance{
		{ClusterIdentifier: "orders-aurora", Identifier: "pg-0", Status: "available"},
		{ClusterIdentifier: "orders-aurora", Identifier: "pg-1", Status: "available"},
		{ClusterIdentifier: "billing-aurora", Identifier: "b-0", Status: "available"},
		{ClusterIdentifier: "orders-aurora-green", Identifier: "pg-0-green", Status: "available"},
	}
	api.deployments = []Deployment{{
		Identifier: "bgd-1", SourceARN: "arn:orders", TargetARN: "arn:orders-green", Status: observation.DeploymentAvailable,
		CreateTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Relations:  []observation.Relation{{SourceName: "pg-0", TargetName: "pg-0-green", Status: observation.RelationAvailable}, {SourceName: "pg-1", TargetName: "pg-1-green", Status: observation.RelationAvailable}},
	}}
	return api
}

func newWorker(api API, sink Sink, clock Clock) *Worker {
	return New(api, sink, Config{Interval: 5 * time.Minute, Timeout: 1500 * time.Millisecond, PerSecond: 1000}, clock)
}

// ─── tests ───────────────────────────────────────────────────────────────────

func TestFirstRoundPublishesPerCRAfterAllPages(t *testing.T) {
	api, sink, clock := fixture(), newSink(), newClock()
	w := newWorker(api, sink, clock)
	e1 := w.Register(orders, Registration{Cluster: "orders-aurora", BlueGreenEnabled: true})
	e2 := w.Register(billing, Registration{Cluster: "billing-aurora"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()

	got := map[observation.CRKey]observation.RDSRound{}
	for range 2 {
		p := sink.next(t)
		got[p.cr] = p.round
	}
	sink.none(t)
	o, b := got[orders], got[billing]
	if o.Err != "" || o.Registration != e1 || o.Cluster == nil || o.Cluster.ARN != "arn:orders" || len(o.Instances) != 2 {
		t.Fatalf("orders: %+v", o)
	}
	if !o.BlueGreen.Checked || !o.BlueGreen.Exists || o.BlueGreen.DeploymentIdentifier != "bgd-1" || o.BlueGreen.TargetClusterIdentifier != "orders-aurora-green" ||
		o.BlueGreen.TargetWriterEndpoint != "green.cluster-x" || o.BlueGreen.TargetPort != 5433 || len(o.BlueGreen.TargetInstances) != 1 {
		t.Fatalf("orders blue/green 사슬: %+v", o.BlueGreen)
	}
	if !o.BlueGreen.Partial {
		t.Errorf("relation 의 pg-1-green 이 target 목록에 없으니 Partial 이어야 한다")
	}
	if b.Registration != e2 || b.Cluster == nil || b.Cluster.Identifier != "billing-aurora" || len(b.Instances) != 1 || b.BlueGreen.Checked {
		t.Fatalf("billing 은 Blue/Green 을 조회하지 않는다: %+v", b)
	}
	// 페이지: clusters(2 매치 → 2 페이지) + instances(3 → 3) + deployments(1) + target clusters(1) + target instances(1)
	if api.count("clusters") != 3 || api.count("instances") != 4 || api.count("deployments") != 1 {
		t.Errorf("페이지 호출 수: clusters=%d instances=%d deployments=%d", api.count("clusters"), api.count("instances"), api.count("deployments"))
	}
	if f := api.seen["clusters"][0]; len(f) != 2 || f[0] != "billing-aurora" || f[1] != "orders-aurora" {
		t.Errorf("첫 조회는 관리 중인 clusterName 전체를 한 필터로: %v", f)
	}
	cancel()
	<-done
}

func TestRegisterEpochRules(t *testing.T) {
	w := newWorker(newAPI(), newSink(), newClock())
	e1 := w.Register(orders, Registration{Cluster: "a"})
	if e := w.Register(orders, Registration{Cluster: "a"}); e != e1 {
		t.Errorf("같은 등록은 번호 유지: %d != %d", e, e1)
	}
	e2 := w.Register(orders, Registration{Cluster: "a", BlueGreenEnabled: true})
	if e2 <= e1 {
		t.Errorf("내용이 바뀌면 증가")
	}
	w.Unregister(orders)
	if _, ok := w.Epoch(orders); ok {
		t.Errorf("해제 뒤 Epoch 없음")
	}
	if e3 := w.Register(orders, Registration{Cluster: "a", BlueGreenEnabled: true}); e3 <= e2 {
		t.Errorf("해제 뒤 같은 값 재등록도 새 번호: %d <= %d", e3, e2)
	}
}

func TestStaleEpochResultIsDroppedButWantedKept(t *testing.T) {
	api, sink, clock := fixture(), newSink(), newClock()
	api.block = make(chan struct{})
	w := newWorker(api, sink, clock)
	w.Register(orders, Registration{Cluster: "orders-aurora"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	// 회차가 API 안에서 멈춘 동안 등록을 바꾼다.
	for api.count("clusters") == 0 {
		time.Sleep(time.Millisecond) // API 진입 대기(실제 시간이 아니라 진행 신호다)
	}
	w.Refresh(orders, clock.Now().Add(-time.Second))
	w.Register(orders, Registration{Cluster: "orders-aurora", BlueGreenEnabled: true})
	close(api.block)
	api.mu.Lock()
	api.block = nil
	api.mu.Unlock()

	// 옛 epoch 의 결과는 버린다. 곧이어 새 등록으로 한 회차가 더 돌아 게시된다(wanted 가 남아 있으므로).
	p := sink.next(t)
	e, _ := w.Epoch(orders)
	if p.round.Registration != e || !p.round.BlueGreen.Checked {
		t.Fatalf("게시된 결과는 현재 등록의 것이어야 한다: reg=%d cur=%d bg=%+v", p.round.Registration, e, p.round.BlueGreen)
	}
	w.mu.Lock()
	pending := len(w.wanted)
	w.mu.Unlock()
	if pending != 0 {
		t.Errorf("새 등록의 성공이 wanted 를 충족해야 한다")
	}
}

func TestRefreshMergesAndIsSatisfiedByStartedAt(t *testing.T) {
	api, sink, clock := fixture(), newSink(), newClock()
	w := newWorker(api, sink, clock)
	w.Register(orders, Registration{Cluster: "orders-aurora"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)
	first := sink.next(t)

	// 이미 first.StartedAt > after 인 성공이 있으면 아무 일도 없다.
	w.Refresh(orders, first.round.StartedAt.Add(-time.Minute))
	sink.none(t)
	w.mu.Lock()
	n := len(w.wanted)
	w.mu.Unlock()
	if n != 0 {
		t.Fatalf("만족된 요청은 하한을 남기지 않는다")
	}

	// after 가 마지막 성공 이후면 하한을 기록하고 즉시 깨운다. 100ms 틱이 여러 번 요청해도 회차는 하나다.
	clock.Advance(10 * time.Second)
	after := clock.Now()
	clock.Advance(time.Millisecond)
	for range 5 {
		w.Refresh(orders, after)
	}
	second := sink.next(t)
	if !second.round.StartedAt.After(after) {
		t.Fatalf("요청 뒤에 시작한 회차여야 한다: %v <= %v", second.round.StartedAt, after)
	}
	sink.none(t)
	if api.count("clusters") != 2 { // 회차마다 orders 하나 = 1 페이지. 첫 회차 + 둘째 회차
		t.Errorf("반복 요청이 회차 하나로 합쳐져야 한다: clusters=%d", api.count("clusters"))
	}
	// 등록되지 않은 CR 의 Refresh 는 무시한다.
	w.Refresh(billing, after)
	sink.none(t)
}

func TestFailureKeepsWantedAndBacksOff(t *testing.T) {
	api, sink, clock := fixture(), newSink(), newClock()
	api.fail["instances"] = errors.New("throttled")
	w := newWorker(api, sink, clock)
	w.Register(orders, Registration{Cluster: "orders-aurora"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	p := sink.next(t)
	if p.round.Err == "" || p.round.Cluster != nil {
		t.Fatalf("실패 회차는 Err 만 있는 시도 기록이다: %+v", p.round)
	}
	w.mu.Lock()
	retry := w.retryAt.Sub(clock.Now())
	w.mu.Unlock()
	if retry != time.Second {
		t.Errorf("첫 실패 뒤 대기 1s: %v", retry)
	}
	// backoff 중의 Refresh 는 하한만 남기고 회차를 시작하지 않는다.
	w.Refresh(orders, clock.Now())
	sink.none(t)
	// backoff 가 지나면 실패가 계속돼도 회차가 돌고 대기가 2배가 된다.
	clock.Advance(time.Second)
	sink.next(t)
	w.mu.Lock()
	retry, pending := w.retryAt.Sub(clock.Now()), len(w.wanted)
	w.mu.Unlock()
	if retry != 2*time.Second || pending != 1 {
		t.Errorf("둘째 실패 뒤 대기 2s, wanted 유지: retry=%v pending=%d", retry, pending)
	}
	// 복구되면 wanted 가 충족되고 backoff 가 풀린다.
	api.mu.Lock()
	delete(api.fail, "instances")
	api.mu.Unlock()
	clock.Advance(2 * time.Second)
	p = sink.next(t)
	w.mu.Lock()
	pending, failures := len(w.wanted), w.failures
	w.mu.Unlock()
	if p.round.Err != "" || pending != 0 || failures != 0 {
		t.Errorf("성공 뒤 wanted 0·failures 0: err=%q pending=%d failures=%d", p.round.Err, pending, failures)
	}
}

func TestRunRepeatsEveryIntervalAndStopsOnCancel(t *testing.T) {
	api, sink, clock := fixture(), newSink(), newClock()
	w := newWorker(api, sink, clock)
	w.Register(orders, Registration{Cluster: "orders-aurora"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	sink.next(t)
	clock.Advance(4 * time.Minute)
	sink.none(t)
	clock.Advance(time.Minute)
	sink.next(t)
	cancel()
	<-done
	clock.Advance(10 * time.Minute)
	sink.none(t)
}

func TestBlueGreenSelection(t *testing.T) {
	older := Deployment{Identifier: "old", SourceARN: "s", TargetARN: "t1", CreateTime: time.Unix(1, 0), Status: observation.DeploymentDeleting}
	newer := Deployment{Identifier: "new", SourceARN: "s", TargetARN: "t2", CreateTime: time.Unix(2, 0), Status: observation.DeploymentAvailable,
		Relations: []observation.Relation{{SourceName: "a", TargetName: "a-green"}}}
	targets := map[string]*observation.Cluster{"t2": {ARN: "t2", Identifier: "green"}}
	bg := blueGreenOf("s", []Deployment{older, newer}, targets, map[string][]observation.Instance{"green": {{Identifier: "a-green"}}})
	if bg.DeploymentIdentifier != "new" || bg.Partial || bg.TargetClusterIdentifier != "green" {
		t.Errorf("가장 최근 배포, 완전한 target: %+v", bg)
	}
	if none := blueGreenOf("other", []Deployment{older}, nil, nil); !none.Checked || none.Exists {
		t.Errorf("배포 없음은 Checked=true Exists=false: %+v", none)
	}
	if noTarget := blueGreenOf("s", []Deployment{newer}, nil, nil); !noTarget.Exists || !noTarget.Partial {
		t.Errorf("target cluster 를 못 찾으면 Partial: %+v", noTarget)
	}
}
