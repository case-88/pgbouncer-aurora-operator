package observe

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

var t0 = time.Date(2026, 10, 20, 10, 0, 9, 0, time.UTC)

func normalPlan() observation.ObservationPlan {
	return observation.ObservationPlan{
		Phase: observation.PhaseNormal,
		Source: observation.DiscoverySpec{
			Lane:           observation.LaneSource,
			Writer:         observation.Endpoint{Host: "cluster.x", Port: 5432},
			Reader:         observation.Endpoint{Host: "cluster-ro.x", Port: 5432},
			EndpointDomain: "x",
			Mode:           observation.ModeNormal,
			Every:          3 * time.Second,
		},
		Monitor:     observation.MonitorPolicy{Every: 10 * time.Second, MissingThreshold: 3, MissingAfter: 30 * time.Second},
		Database:    "postgres",
		SSLMode:     "require",
		Credentials: observation.Credentials{Username: "pgba", Password: "pw"},
	}
}

func generation(ids ...string) *observation.Generation {
	top := observation.Topology{Endpoints: map[string]string{}, Port: 5432}
	for i, id := range ids {
		role := observation.RoleReader
		if i == 0 {
			role = observation.RoleWriter
		}
		top.Rows = append(top.Rows, observation.ReplicaRow{ServerID: id, Role: role})
		top.Endpoints[id] = id + ".x"
	}
	return &observation.Generation{Number: 8, Topology: top}
}

func coords(m map[observation.ProbeKey]pg.Subscription) []string {
	var out []string
	for k, s := range m {
		out = append(out, fmt.Sprintf("%s/%s/%s=%s→%s", k.Lane, k.Member, k.Coordinate.Kind, k.Coordinate.Address, s.ExpectedIdentity))
	}
	sort.Strings(out)
	return out
}

func TestProjectNormal(t *testing.T) {
	src := &observation.Discovery{
		Current: generation("pg-1", "pg-2"),
		Missing: map[string]observation.Missing{"pg-0": {Count: 1, Since: t0.Add(-6 * time.Second)}},
	}
	got := Project(normalPlan(), src, nil, t0)
	lines := coords(got)
	for _, l := range lines {
		t.Log(l)
	}
	want := []string{"source/pg-0/name=pg-0.x→pg-0", "source/pg-1/name=pg-1.x→pg-1", "source/pg-2/name=pg-2.x→pg-2"}
	if !reflect.DeepEqual(lines, want) {
		t.Fatalf("coordinates = %v", lines)
	}
	for _, s := range got {
		if s.Target.Database != "postgres" || s.Target.SSLMode != "require" || s.Target.Username != "pgba" || s.Target.Port != 5432 || s.Every != 10*time.Second {
			t.Fatalf("subscription = %+v", s)
		}
	}

	// 횟수와 시간을 둘 다 넘겨야 끈다
	src.Missing["pg-0"] = observation.Missing{Count: 3, Since: t0.Add(-29 * time.Second)}
	if _, kept := Project(normalPlan(), src, nil, t0)[key("pg-0")]; !kept {
		t.Fatal("count passed but time did not: must keep")
	}
	src.Missing["pg-0"] = observation.Missing{Count: 3, Since: t0.Add(-30 * time.Second)}
	if _, kept := Project(normalPlan(), src, nil, t0)[key("pg-0")]; kept {
		t.Fatal("count and time both passed: must drop")
	}

	// 시간은 넘겼지만 횟수가 모자라면 유지한다
	src.Missing["pg-0"] = observation.Missing{Count: 2, Since: t0.Add(-60 * time.Second)}
	if _, kept := Project(normalPlan(), src, nil, t0)[key("pg-0")]; !kept {
		t.Fatal("time passed but count did not: must keep")
	}

	// 사라진 member 의 주소는 Start 의 endpoint 를 먼저 쓴다
	p0 := normalPlan()
	p0.Source.EndpointDomain = ""
	withStart := &observation.Discovery{Current: src.Current, Start: generation("pg-0"),
		Missing: map[string]observation.Missing{"pg-0": {Count: 1, Since: t0}}}
	if _, kept := Project(p0, withStart, nil, t0)[key("pg-0")]; !kept {
		t.Fatal("missing member must reuse its Start endpoint")
	}

	// 주소를 만들 수 없으면 좌표를 만들지 않는다
	p := normalPlan()
	p.Source.EndpointDomain = ""
	src.Missing["pg-0"] = observation.Missing{Count: 1, Since: t0}
	if _, kept := Project(p, src, nil, t0)[key("pg-0")]; kept {
		t.Fatal("missing member without an address must not get a coordinate")
	}
	if got := Project(normalPlan(), &observation.Discovery{}, nil, t0); len(got) != 0 {
		t.Fatalf("no current generation must give no coordinates: %v", got)
	}
}

func key(id string) observation.ProbeKey {
	return observation.ProbeKey{Lane: observation.LaneSource, Member: id,
		Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: id + ".x"}}
}

// --- lifecycle fakes ---

type rows struct {
	data [][]any
	i    int
}

func (r *rows) Next() bool { r.i++; return r.i <= len(r.data) }
func (r *rows) Scan(dest ...any) error {
	for i, d := range dest {
		reflect.ValueOf(d).Elem().Set(reflect.ValueOf(r.data[r.i-1][i]))
	}
	return nil
}
func (r *rows) Err() error { return nil }
func (r *rows) Close()     {}

type conn struct {
	host   string
	extra  string // 비어 있지 않으면 discovery 가 pg-1·pg-2 뒤에 reader 로 덧붙여 답하는 member
	mu     sync.Mutex
	closed bool
}

func (c *conn) Query(_ context.Context, sql string, _ ...any) (pg.Rows, error) {
	if strings.HasPrefix(sql, "SELECT to_regproc") {
		return &rows{data: [][]any{{true}}}, nil
	}
	if strings.Contains(sql, "BLUE_GREEN_DEPLOYMENT_TARGET") {
		return &rows{data: [][]any{{"green.x", int32(5432), "AVAILABLE"}}}, nil
	}
	if sql == pg.DiscoverySQL {
		var lsn *int64
		var cpu *float64
		var at *time.Time
		data := [][]any{{"pg-1", "writer", lsn, cpu, at}, {"pg-2", "reader", lsn, cpu, at}}
		if c.extra != "" {
			data = append(data, []any{c.extra, "reader", lsn, cpu, at})
		}
		return &rows{data: data}, nil
	}
	id := strings.TrimSuffix(c.host, ".x")
	return &rows{data: [][]any{{false, id, "off"}}}, nil
}
func (c *conn) IsClosed() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.closed }
func (c *conn) Close() error   { c.mu.Lock(); defer c.mu.Unlock(); c.closed = true; return nil }

type dialer struct {
	mu    sync.Mutex
	conns []*conn
	dials map[DialKey]int
	modes map[string]string // host → 마지막 연결의 sslmode
	extra string            // 이 뒤에 여는 연결의 conn.extra
}

type DialKey struct{ host, db string }

func (d *dialer) Dial(_ context.Context, t pg.DialTarget) (pg.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dials == nil {
		d.dials = map[DialKey]int{}
	}
	d.dials[DialKey{t.Host, t.Database}]++
	if d.modes == nil {
		d.modes = map[string]string{}
	}
	d.modes[t.Host] = t.SSLMode
	c := &conn{host: t.Host, extra: d.extra}
	d.conns = append(d.conns, c)
	return c, nil
}

func (d *dialer) setExtra(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.extra = id
}

func (d *dialer) count(host string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for k, v := range d.dials {
		if k.host == host {
			n += v
		}
	}
	return n
}

func (d *dialer) allClosed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		if !c.IsClosed() {
			return false
		}
	}
	return true
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

type fixture struct {
	cr    observation.CRKey
	cache *cache.Cache
	d     *dialer
	c     *Coordinator
}

func start(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{cr: observation.CRKey{Namespace: "db", Name: "orders"}, cache: cache.New(), d: &dialer{}}
	// 가짜 시계는 Advance 하지 않는다. 주기 timer 가 울리지 않아 worker 마다 첫 회차만 돈다.
	deps := pg.Deps{Dialer: f.d, Resolver: stubResolver{}, Clock: clocktest.New(t0), Rand: func() float64 { return 0.5 },
		Timeout: time.Second, Lifetime: 10 * time.Minute}
	f.c = New(f.cr, f.cache, deps)
	f.c.Start(context.Background())
	return f
}

func (f *fixture) probesWithResult() int {
	n := 0
	for _, p := range f.cache.Load(f.cr).Probes {
		if p.Last != nil {
			n++
		}
	}
	return n
}

func TestCoordinatorStop(t *testing.T) {
	f := start(t)
	f.c.Sync(normalPlan())
	eventually(t, "two probes with a first result", func() bool { return f.probesWithResult() == 2 })
	v := f.cache.Load(f.cr)
	t.Logf("running: discovery=%d probes=%d", len(v.Discovery), len(v.Probes))
	for _, p := range v.Probes {
		if !p.Last.Reachable || p.Last.Identity != p.ExpectedIdentity {
			t.Fatalf("probe = %+v", p.Last)
		}
	}

	f.c.Stop()
	v = f.cache.Load(f.cr)
	t.Logf("after Stop: discovery=%d probes=%d allClosed=%v", len(v.Discovery), len(v.Probes), f.d.allClosed())
	if len(v.Discovery) != 0 || len(v.Probes) != 0 || !f.d.allClosed() {
		t.Fatal("Stop left workers or cache entries behind")
	}
	f.c.Stop()             // 두 번째 Stop 도 돌아온다
	f.c.Sync(normalPlan()) // Stop 뒤 Sync 는 아무 일도 하지 않는다
}

func TestCoordinatorRestart(t *testing.T) {
	f := start(t)
	defer f.c.Stop()
	plan := normalPlan()
	f.c.Sync(plan)
	eventually(t, "probes", func() bool { return f.probesWithResult() == 2 })

	// 같은 plan 다음에 주기만 바꾼 plan 을 넘긴다. loop 는 순서대로 처리하므로, 두 번째의 재시작이 보일 때
	// discovery 가 한 번만 열렸다면 첫 번째(같은 plan)는 아무것도 재시작하지 않은 것이다.
	f.c.Sync(plan)
	plan.Monitor.Every = time.Second
	f.c.Sync(plan)
	eventually(t, "monitor restart", func() bool { return f.d.count("pg-1.x") == 2 })
	t.Logf("same plan: discoveryDials=%d reopened=%v", f.d.count("cluster.x"), f.d.count("cluster.x") != 1)
	if f.d.count("cluster.x") != 1 {
		t.Fatalf("same plan restarted discovery: %d", f.d.count("cluster.x"))
	}
	eventually(t, "second probe result", func() bool {
		for k, p := range f.cache.Load(f.cr).Probes {
			if k.Member == "pg-1" {
				return p.Level.Count == 2
			}
		}
		return false
	})
	t.Logf("every changed: monitorDials=%d levelCount=2", f.d.count("pg-1.x"))

	// Database 가 바뀌면 slot 을 초기화한다
	plan.Database = "other"
	f.c.Sync(plan)
	eventually(t, "reset slot", func() bool {
		for k, p := range f.cache.Load(f.cr).Probes {
			if k.Member == "pg-1" {
				return p.Level.Count == 1 && f.d.countKey(DialKey{"pg-1.x", "other"}) == 1
			}
		}
		return false
	})
}

// loop 가 worker 합류에 묶여 있어도 Sync 는 기다리지 않는다.
func TestSyncDoesNotBlock(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	canceled := make(chan struct{}, 1)
	f := &fixture{cr: observation.CRKey{Namespace: "db", Name: "orders"}, cache: cache.New()}
	stuck := stuckDialer{entered: entered, canceled: canceled, release: release}
	f.c = New(f.cr, f.cache, pg.Deps{Dialer: stuck, Clock: clocktest.New(t0), Rand: func() float64 { return 0.5 },
		Timeout: time.Hour, Lifetime: time.Minute})
	f.c.Start(context.Background())
	defer f.c.Stop()
	defer close(release) // Stop 보다 먼저 풀어야 loop 가 worker 합류를 끝낸다
	f.c.Sync(normalPlan())
	<-entered // discovery 가 ctx 를 무시하는 Dial 에 묶였다
	p := normalPlan()
	p.Source.Every = time.Second
	f.c.Sync(p)
	select {
	case <-canceled: // loop 가 이 plan 으로 runner.Stop() 에 들어가 worker 를 취소했다. Dial 이 풀릴 때까지 거기서 기다린다
	case <-time.After(3 * time.Second):
		t.Fatal("loop did not reach runner.Stop")
	}
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			f.c.Sync(normalPlan())
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Sync blocked behind the loop")
	}
}

// Mode·Every 만 바뀐 discovery plan 은 slot 의 부재 누적과 probe 이력을 지킨다.
func TestModeChangeKeepsSlots(t *testing.T) {
	f := start(t)
	defer f.c.Stop()
	source := func() observation.Discovery { return f.cache.Load(f.cr).Discovery[observation.LaneSource] }
	generationIs := func(n int64) func() bool {
		return func() bool { d := source(); return d.Current != nil && d.Current.Number == n }
	}
	// probeCounts 는 세 좌표(pg-1·pg-2·pg-3)가 모두 n 번째 결과까지 쌓았는지다. 횟수는 같은 slot 안에서만 는다.
	probeCounts := func(n int) func() bool {
		return func() bool {
			v := f.cache.Load(f.cr)
			if len(v.Probes) != 3 {
				return false
			}
			for _, p := range v.Probes {
				if p.Level.Count != n {
					return false
				}
			}
			return true
		}
	}

	f.d.setExtra("pg-3")
	plan := normalPlan()
	f.c.Sync(plan)
	eventually(t, "three probes with a first result", probeCounts(1))

	// pg-3 이 목록에서 사라진 뒤 Every 만 바꾼다. 다시 뜬 worker 의 회차가 같은 slot 에 2번 generation 과 부재 1회를 쌓는다.
	f.d.setExtra("")
	plan.Source.Every = time.Second
	f.c.Sync(plan)
	eventually(t, "second generation after the Every change", generationIs(2))
	if m := source().Missing["pg-3"]; m.Count != 1 {
		t.Fatalf("every change reset the missing count: %+v", source().Missing)
	}

	// monitor 주기만 바꿔 좌표마다 두 번째 결과를 쌓아 둔다.
	plan.Monitor.Every = time.Second
	f.c.Sync(plan)
	eventually(t, "second probe result", probeCounts(2))

	plan.Source.Mode = observation.ModeBlueGreen
	f.c.Sync(plan)
	eventually(t, "third generation after the Mode change", generationIs(3))
	if m := source().Missing["pg-3"]; m.Count != 2 {
		t.Fatalf("mode change reset the missing count: %+v", source().Missing)
	}

	// monitor 주기를 한 번 더 바꾼다. loop 는 plan 을 순서대로 처리하므로 이 재시작의 결과가 보이면 Mode 변경의
	// 좌표 정리는 끝난 뒤다. Mode 변경이 probe slot 을 지웠다면 새 slot 의 횟수는 2 에서 멈춘다.
	plan.Monitor.Every = 2 * time.Second
	f.c.Sync(plan)
	eventually(t, "third probe result on the same slots", probeCounts(3))
}

// control 이 실제로 만드는 평상시 → 준비 → 평상시 plan 전이다. source lane 의 배포 ID 가 "" 와 실제 ID 사이에서만
// 바뀌면 slot 을 이어 쓴다 — generation 번호가 이어지고, Start 만 그 구간의 기준으로 바뀐다.
func TestDeploymentAttachKeepsSourceSlot(t *testing.T) {
	f := start(t)
	defer f.c.Stop()
	source := func() observation.Discovery { return f.cache.Load(f.cr).Discovery[observation.LaneSource] }

	f.c.Sync(normalPlan())
	eventually(t, "normal round", func() bool { d := source(); return d.Current != nil })
	if n := source().Current.Number; n != 1 {
		t.Fatalf("first generation = %d", n)
	}

	prepare := bgPlan(observation.PhasePrepare)
	prepare.Source.Mode, prepare.Source.DeploymentIdentifier = observation.ModeBlueGreen, "bgd-1"
	prepare.Target.Mode, prepare.Target.DeploymentIdentifier = observation.ModeBlueGreen, "bgd-1"
	f.c.Sync(prepare)
	eventually(t, "blue/green round on the source lane", func() bool {
		d := source()
		return d.DeploymentIdentifier == "bgd-1" && d.Current != nil && d.Current.MemberIPs != nil
	})
	d := source()
	t.Logf("prepare: generation=%d start=%v", d.Current.Number, d.Start != nil)
	if d.Current.Number != 2 || d.Start == nil || d.Start.Number != 2 {
		t.Fatalf("normal → prepare must keep the slot: current=%d start=%+v", d.Current.Number, d.Start)
	}

	f.c.Sync(normalPlan())
	eventually(t, "normal round after prepare", func() bool {
		d := source()
		return d.DeploymentIdentifier == "" && d.Current != nil && d.Current.MemberIPs == nil
	})
	d = source()
	t.Logf("back to normal: generation=%d start=%v", d.Current.Number, d.Start != nil)
	if d.Current.Number != 3 || d.Start != nil {
		t.Fatalf("prepare → normal must keep the slot and drop Start: current=%d start=%+v", d.Current.Number, d.Start)
	}
}

// 배포 ID 가 붙은 discovery lane 은 verify-* 를 require 로 내려 연결하고, 평상시로 돌아오면 사용자 값으로 다시 연다(D-125).
func TestBlueGreenLanesUseRequire(t *testing.T) {
	f := start(t)
	defer f.c.Stop()
	// dialed 는 hosts 마다 마지막 연결이 want mode 로 열렸는지다. lane 마다 writer·reader endpoint 를 둘 다 본다.
	dialed := func(want string, hosts ...string) func() bool {
		return func() bool {
			f.d.mu.Lock()
			defer f.d.mu.Unlock()
			for _, h := range hosts {
				if f.d.modes[h] != want {
					return false
				}
			}
			return true
		}
	}
	normal := normalPlan()
	normal.SSLMode = "verify-full"
	f.c.Sync(normal)
	eventually(t, "normal dials", dialed("verify-full", "cluster.x", "cluster-ro.x"))

	prepare := bgPlan(observation.PhasePrepare)
	prepare.SSLMode = "verify-full"
	prepare.Source.Mode, prepare.Source.DeploymentIdentifier = observation.ModeBlueGreen, "bgd-1"
	prepare.Target.Mode, prepare.Target.DeploymentIdentifier = observation.ModeBlueGreen, "bgd-1"
	f.c.Sync(prepare)
	eventually(t, "blue/green dials use require", dialed("require", "cluster.x", "cluster-ro.x", "green.x", "green-ro.x"))

	f.c.Sync(normal)
	eventually(t, "normal dials again", dialed("verify-full", "cluster.x", "cluster-ro.x"))
}

// 실제 배포 ID 끼리 바뀌면 다른 배포의 기준이므로 slot 을 새로 만든다.
func TestDeploymentChangeResetsSourceSlot(t *testing.T) {
	f := start(t)
	defer f.c.Stop()
	source := func() observation.Discovery { return f.cache.Load(f.cr).Discovery[observation.LaneSource] }
	plan := func(id string) observation.ObservationPlan {
		p := bgPlan(observation.PhasePrepare)
		p.Source.Mode, p.Source.DeploymentIdentifier = observation.ModeBlueGreen, id
		p.Target.Mode, p.Target.DeploymentIdentifier = observation.ModeBlueGreen, id
		return p
	}
	f.c.Sync(plan("bgd-1"))
	eventually(t, "first deployment", func() bool { d := source(); return d.DeploymentIdentifier == "bgd-1" && d.Current != nil })
	f.c.Sync(plan("bgd-2"))
	eventually(t, "second deployment", func() bool { d := source(); return d.DeploymentIdentifier == "bgd-2" && d.Current != nil })
	if n := source().Current.Number; n != 1 {
		t.Fatalf("a different deployment must start a new slot: generation=%d", n)
	}
}

type stuckDialer struct {
	entered  chan<- struct{}
	canceled chan<- struct{} // Dial 의 ctx 가 취소되면 신호 하나를 넣는다 — runner.Stop 이 그 worker 를 취소했다는 뜻이다
	release  <-chan struct{}
}

func (s stuckDialer) Dial(ctx context.Context, _ pg.DialTarget) (pg.Conn, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		select {
		case s.canceled <- struct{}{}:
		default:
		}
		<-s.release
	case <-s.release:
	}
	return nil, context.Canceled
}

func (d *dialer) countKey(k DialKey) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials[k]
}

type stubResolver struct{}

func (stubResolver) LookupHost(context.Context, string) ([]string, error) {
	return []string{"10.0.0.1"}, nil
}

// bgGeneration 은 이름과 IP 를 함께 가진 generation 이다. ips 는 member 순서대로다.
func bgGeneration(domain string, members []string, ips []string) *observation.Generation {
	g := &observation.Generation{Number: 1, Topology: observation.Topology{Endpoints: map[string]string{}, Port: 5432},
		MemberIPs: map[string]observation.MemberIP{}}
	for i, m := range members {
		role := observation.RoleReader
		if i == 0 {
			role = observation.RoleWriter
		}
		host := m + "." + domain
		g.Topology.Rows = append(g.Topology.Rows, observation.ReplicaRow{ServerID: m, Role: role})
		g.Topology.Endpoints[m] = host
		if ips[i] != "" {
			g.MemberIPs[host] = observation.MemberIP{Address: ips[i]}
		}
	}
	return g
}

func bgPlan(phase observation.Phase) observation.ObservationPlan {
	p := normalPlan()
	p.Phase = phase
	t := p.Source
	t.Lane, t.Writer.Host, t.Reader.Host, t.EndpointDomain = observation.LaneTarget, "green.x", "green-ro.x", "x"
	p.Target = &t
	return p
}

func TestProjectPhases(t *testing.T) {
	blue := []string{"pg-0", "pg-1"}
	green := []string{"pg-0-green", "pg-1-green"}
	source := &observation.Discovery{
		Start:   bgGeneration("x", blue, []string{"10.0.0.1", "10.0.0.2"}),
		Current: bgGeneration("x", blue, []string{"10.0.0.1", "10.0.0.2"}),
	}
	target := &observation.Discovery{Current: bgGeneration("x", green, []string{"10.0.1.1", "10.0.1.2"})}

	normal := Project(normalPlan(), &observation.Discovery{Current: generation(blue...)}, nil, t0)
	prepare := Project(bgPlan(observation.PhasePrepare), source, target, t0)
	sw := Project(bgPlan(observation.PhaseSwitch), source, target, t0)
	// settle: 표준 이름 pg-0.x 가 이제 green pg-0-green 의 IP 로 resolve 된다. pg-1.x 는 아직 blue 다.
	settledSource := &observation.Discovery{Start: source.Start, Current: bgGeneration("x", blue, []string{"10.0.1.1", "10.0.0.2"})}
	settle := Project(bgPlan(observation.PhaseSettle), settledSource, target, t0)
	for _, c := range []struct {
		name string
		m    map[observation.ProbeKey]pg.Subscription
		want int
	}{{"normal", normal, 2}, {"prepare", prepare, 8}, {"switch", sw, 6}, {"settle", settle, 5}} {
		t.Logf("%s: %d %v", c.name, len(c.m), coords(c.m))
		if len(c.m) != c.want {
			t.Fatalf("%s: %d coordinates, want %d", c.name, len(c.m), c.want)
		}
	}
	for k := range sw {
		if k.Lane == observation.LaneSource && k.Coordinate.Kind == observation.CoordinateName {
			t.Fatalf("switch must not keep source name coordinates: %v", k)
		}
	}
	nameKey := observation.ProbeKey{Lane: observation.LaneSource, Member: "pg-0",
		Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: "pg-0.x"}}
	if s, ok := settle[nameKey]; !ok || s.ExpectedIdentity != "pg-0-green" {
		t.Fatalf("settle name coordinate must expect the target member: %+v", s)
	}

	// 같은 IP 에 source 이름 둘이 붙으면 settle 좌표를 만들지 않는다.
	dup := &observation.Discovery{Start: source.Start, Current: bgGeneration("x", blue, []string{"10.0.1.1", "10.0.1.1"})}
	for k := range Project(bgPlan(observation.PhaseSettle), dup, target, t0) {
		if k.Lane == observation.LaneSource {
			t.Fatalf("an ip shared by two source names must not yield a settle coordinate: %v", k)
		}
	}
	// source Current 가 없어도 Start 의 blue IP 좌표는 만든다. 이름 좌표는 만들지 않는다.
	startOnly := &observation.Discovery{Start: source.Start}
	got := coords(Project(bgPlan(observation.PhaseSwitch), startOnly, nil, t0))
	if want := []string{"source/pg-0/ip=10.0.0.1→pg-0", "source/pg-1/ip=10.0.0.2→pg-1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("switch from a restored start = %v, want %v", got, want)
	}
}

// settle 좌표의 후보와 유일성은 source start 의 이름(표준 이름)으로만 센다. 같은 IP 의 green 임시 이름 행이 원래 이름의
// 유일성을 깨지 않고, 임시 이름에는 좌표를 만들지 않는다(D-130).
func TestProjectSettleUsesStartNames(t *testing.T) {
	start := bgGeneration("x", []string{"pg-0", "pg-1"}, []string{"10.0.0.1", "10.0.0.2"})
	// 이름 교체가 끝난 pg-0 과 아직 남은 임시 이름 행 pg-0-green 이 같은 IP 다. pg-1-green 은 아직 임시 이름이다.
	current := bgGeneration("x", []string{"pg-0", "pg-0-green", "pg-1-green"}, []string{"10.0.1.1", "10.0.1.1", "10.0.1.2"})
	target := &observation.Discovery{Current: bgGeneration("x", []string{"pg-0", "pg-1-green"}, []string{"10.0.1.1", "10.0.1.2"})}
	got := Project(bgPlan(observation.PhaseSettle), &observation.Discovery{Start: start, Current: current}, target, t0)
	var src []observation.ProbeKey
	for k, s := range got {
		if k.Lane == observation.LaneSource {
			src = append(src, k)
			if k.Member != "pg-0" || k.Coordinate.Address != "pg-0.x" || s.ExpectedIdentity != "pg-0" {
				t.Fatalf("only the start name pg-0 may get a settle coordinate: %v expect=%s", k, s.ExpectedIdentity)
			}
		}
	}
	if len(src) != 1 {
		t.Fatalf("settle source coordinates = %v, want pg-0.x only", src)
	}
}

// target lane 없이 인계할 때(SettleViaSource)는 target current 가 없어도(재시작 뒤 slot 에는 Start 만 있다) source current
// 의 start 이름 member 마다 이름·IP 좌표를 그 member 신원으로 만든다. start 에 없는 이름에는 만들지 않는다(D-128).
func TestProjectSettleViaSource(t *testing.T) {
	start := bgGeneration("x", []string{"pg-0", "pg-1"}, []string{"10.0.0.1", "10.0.0.2"})
	current := bgGeneration("x", []string{"pg-0", "pg-1", "pg-2-green"}, []string{"10.0.1.1", "10.0.1.2", "10.0.1.3"})
	plan := bgPlan(observation.PhaseSettle)
	plan.SettleViaSource = true
	restarted := &observation.Discovery{Start: bgGeneration("x", []string{"pg-0-green"}, []string{"10.0.1.1"})}
	got := Project(plan, &observation.Discovery{Start: start, Current: current}, restarted, t0)
	want := map[observation.ProbeKey]string{}
	for _, m := range []struct{ id, ip string }{{"pg-0", "10.0.1.1"}, {"pg-1", "10.0.1.2"}} {
		want[observation.ProbeKey{Lane: observation.LaneSource, Member: m.id,
			Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: m.id + ".x"}}] = m.id
		want[observation.ProbeKey{Lane: observation.LaneSource, Member: m.id,
			Coordinate: observation.Coordinate{Kind: observation.CoordinateIP, Address: m.ip}}] = m.id
	}
	t.Logf("%v", coords(got))
	if len(got) != len(want) {
		t.Fatalf("coordinates = %v, want %d source coordinates", coords(got), len(want))
	}
	for k, id := range want {
		if s, ok := got[k]; !ok || s.ExpectedIdentity != id {
			t.Fatalf("missing %v expecting %s: %+v", k, id, s)
		}
	}
}

func TestMetadataSlot(t *testing.T) {
	c := cache.New()
	cr := observation.CRKey{Namespace: "db", Name: "orders"}
	s := c.EnsureMetadata(cr)
	s.Put(observation.Metadata{Checked: true, From: observation.LaneTarget,
		Support: map[observation.Lane]observation.Support{observation.LaneSource: observation.SupportNo, observation.LaneTarget: observation.SupportYes}})
	s.Begin(t0)
	v := c.Load(cr)
	if v.Metadata == nil || !v.Metadata.StartedAt.Equal(t0) || !v.Metadata.Checked {
		t.Fatalf("metadata = %+v", v.Metadata)
	}
	v.Metadata.Support[observation.LaneSource] = observation.SupportYes
	again := c.Load(cr).Metadata
	t.Logf("view source=%s cache source=%s from=%s", v.Metadata.Support[observation.LaneSource], again.Support[observation.LaneSource], again.From)
	if again.Support[observation.LaneSource] != observation.SupportNo {
		t.Fatal("view mutation leaked into the cache")
	}
	c.DeleteCR(cr)
	if c.Load(cr).Metadata != nil {
		t.Fatal("DeleteCR must remove metadata")
	}
}

func TestCoordinatorTargetRemoval(t *testing.T) {
	f := start(t)
	defer f.c.Stop()
	p := bgPlan(observation.PhasePrepare)
	p.Metadata = &observation.MetadataSpec{Function: "rds_tools.show_topology", Every: time.Second,
		Source: observation.Endpoint{Host: "cluster.x", Port: 5432}, Target: &observation.Endpoint{Host: "green.x", Port: 5432}}
	f.c.Sync(p)
	eventually(t, "target lane and metadata", func() bool {
		v := f.cache.Load(f.cr)
		return len(v.Discovery) == 2 && v.Metadata != nil && v.Metadata.Checked
	})
	v := f.cache.Load(f.cr)
	t.Logf("discovery=%d metadata=%v", len(v.Discovery), v.Metadata != nil)

	f.c.Sync(normalPlan())
	eventually(t, "target lane and metadata removed", func() bool {
		v := f.cache.Load(f.cr)
		return len(v.Discovery) == 1 && v.Metadata == nil
	})
	v = f.cache.Load(f.cr)
	t.Logf("discovery=%d metadata=%v", len(v.Discovery), v.Metadata != nil)
	if _, ok := v.Discovery[observation.LaneSource]; !ok {
		t.Fatal("the source lane must stay")
	}
}

// Blue/Green 구간(준비·전환·정리)의 monitor 는 verify-ca·verify-full 을 require 로 내린다. 평상시는 사용자 값 그대로,
// require 보다 낮은 값은 올리지 않는다(D-125).
func TestProjectBlueGreenUsesRequire(t *testing.T) {
	blue := []string{"pg-0", "pg-1"}
	source := &observation.Discovery{
		Start:   bgGeneration("x", blue, []string{"10.0.0.1", "10.0.0.2"}),
		Current: bgGeneration("x", blue, []string{"10.0.0.1", "10.0.0.2"}),
	}
	for _, tc := range []struct {
		phase      observation.Phase
		mode, want string
	}{
		{observation.PhasePrepare, "verify-full", "require"},
		{observation.PhaseSwitch, "verify-ca", "require"},
		{observation.PhaseSettle, "verify-full", "require"},
		{observation.PhasePrepare, "prefer", "prefer"},
		{observation.PhaseNormal, "verify-full", "verify-full"},
	} {
		plan := bgPlan(tc.phase)
		if tc.phase == observation.PhaseNormal {
			plan = normalPlan()
		}
		plan.SSLMode = tc.mode
		subs := Project(plan, source, source, t0)
		if len(subs) == 0 {
			t.Fatalf("%s: fixture yields no coordinate", tc.phase)
		}
		for k, s := range subs {
			if s.Target.SSLMode != tc.want {
				t.Fatalf("%s/%s: %v uses %q, want %q", tc.phase, tc.mode, k, s.Target.SSLMode, tc.want)
			}
		}
	}
}
