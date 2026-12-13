// §5.10 · internal/observe · 완료 기준: plan 변경이 worker 시작·재시작·종료로 이어지고, Stop 뒤 cache 에 그 CR 항목이 없다.
package observe

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

var cr = observation.CRKey{Namespace: "db", Name: "orders"}

func t0(sec int) time.Time { return time.Date(2026, 1, 1, 0, 0, sec, 0, time.UTC) }

// gen 은 generation 하나다. members 의 첫 항목이 writer. ips 는 hostname → IP.
func gen(n int64, port int, ips map[string]string, members ...string) *observation.Generation {
	tp := observation.Topology{Port: port, Endpoints: map[string]string{}}
	for i, m := range members {
		role := observation.RoleReader
		if i == 0 {
			role, tp.Writer, tp.WriterCount = observation.RoleWriter, m, 1
		} else {
			tp.Readers = append(tp.Readers, m)
		}
		tp.Rows = append(tp.Rows, observation.ReplicaRow{ServerID: m, Role: role})
		tp.Endpoints[m] = m + ".x"
	}
	g := &observation.Generation{Number: n, Topology: tp, ObservedAt: t0(int(n))}
	if ips != nil {
		g.MemberIPs = map[string]observation.MemberIP{}
		for h, ip := range ips {
			g.MemberIPs[h] = observation.MemberIP{Address: ip}
		}
	}
	return g
}

func basePlan(phase observation.Phase) observation.ObservationPlan {
	return observation.ObservationPlan{
		Phase:    phase,
		Source:   observation.DiscoverySpec{Lane: observation.LaneSource, Writer: observation.Endpoint{Host: "w", Port: 5432}, Reader: observation.Endpoint{Host: "r", Port: 5432}, EndpointDomain: "x", Mode: observation.ModeNormal, Every: 3 * time.Second},
		Monitor:  observation.MonitorPolicy{Every: 10 * time.Second, MissingThreshold: 3, MissingAfter: 30 * time.Second},
		Database: "postgres", SSLMode: "verify-full", Timeout: 1500 * time.Millisecond, Lifetime: 600 * time.Second,
		Credentials: observation.Credentials{Username: "m", Password: "p"},
	}
}

func keys(m map[observation.ProbeKey]pg.Subscription) []string {
	var out []string
	for k, s := range m {
		out = append(out, fmt.Sprintf("%s/%s/%s=%s→%s:%d", k.Lane, k.Member, k.Coordinate.Kind, k.Coordinate.Address, s.ExpectedIdentity, s.Target.Port))
	}
	sort.Strings(out)
	return out
}

func TestProjectByPhase(t *testing.T) {
	blueIPs := map[string]string{"pg-0.x": "10.0.0.1", "pg-1.x": "10.0.0.2"}
	greenIPs := map[string]string{"pg-0-green.x": "10.0.1.1", "pg-1-green.x": "10.0.1.2"}
	source := &observation.Discovery{Lane: observation.LaneSource, Start: gen(1, 5432, blueIPs, "pg-0", "pg-1"), Current: gen(2, 5432, blueIPs, "pg-0", "pg-1")}
	target := &observation.Discovery{Lane: observation.LaneTarget, Current: gen(1, 5433, greenIPs, "pg-0-green", "pg-1-green")}

	cases := []struct {
		phase observation.Phase
		src   *observation.Discovery
		want  []string
	}{
		{observation.PhaseNormal, source, []string{
			"source/pg-0/name=pg-0.x→pg-0:5432", "source/pg-1/name=pg-1.x→pg-1:5432"}},
		{observation.PhasePrepare, source, []string{
			"source/pg-0/ip=10.0.0.1→pg-0:5432", "source/pg-0/name=pg-0.x→pg-0:5432", "source/pg-1/ip=10.0.0.2→pg-1:5432", "source/pg-1/name=pg-1.x→pg-1:5432",
			"target/pg-0-green/ip=10.0.1.1→pg-0-green:5433", "target/pg-0-green/name=pg-0-green.x→pg-0-green:5433",
			"target/pg-1-green/ip=10.0.1.2→pg-1-green:5433", "target/pg-1-green/name=pg-1-green.x→pg-1-green:5433"}},
		{observation.PhaseSwitch, source, []string{
			"source/pg-0/ip=10.0.0.1→pg-0:5432", "source/pg-1/ip=10.0.0.2→pg-1:5432",
			"target/pg-0-green/ip=10.0.1.1→pg-0-green:5433", "target/pg-0-green/name=pg-0-green.x→pg-0-green:5433",
			"target/pg-1-green/ip=10.0.1.2→pg-1-green:5433", "target/pg-1-green/name=pg-1-green.x→pg-1-green:5433"}},
		// settle: source SQL 이 green 에 다시 붙어 pg-0.x 가 10.0.1.1(pg-0-green) 을 가리키고, pg-1.x 는 아직 blue IP → pg-0 이름 좌표만, identity 는 target member
		{observation.PhaseSettle, &observation.Discovery{Lane: observation.LaneSource, Start: source.Start,
			Current: gen(3, 5432, map[string]string{"pg-0.x": "10.0.1.1", "pg-1.x": "10.0.0.2"}, "pg-0", "pg-1")}, []string{
			"source/pg-0/name=pg-0.x→pg-0-green:5432",
			"target/pg-0-green/ip=10.0.1.1→pg-0-green:5433", "target/pg-0-green/name=pg-0-green.x→pg-0-green:5433",
			"target/pg-1-green/ip=10.0.1.2→pg-1-green:5433", "target/pg-1-green/name=pg-1-green.x→pg-1-green:5433"}},
	}
	for _, c := range cases {
		t.Run(string(c.phase), func(t *testing.T) {
			plan := basePlan(c.phase)
			got := keys(Project(plan, c.src, target, t0(100)))
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("\n got %v\nwant %v", got, c.want)
			}
			for _, s := range Project(plan, c.src, target, t0(100)) {
				if s.Target.Database != "postgres" || s.Target.SSLMode != "verify-full" || s.Target.Username != "m" || s.Every != 10*time.Second {
					t.Fatalf("연결 재료는 plan 에서: %+v", s)
				}
			}
		})
	}
}

func TestProjectSettleRejectsAmbiguousIPs(t *testing.T) {
	// 두 source 이름이 같은 target IP 를 가리키면 conflict → 좌표 없음.
	source := &observation.Discovery{Lane: observation.LaneSource, Current: gen(3, 5432, map[string]string{"pg-0.x": "10.0.1.1", "pg-1.x": "10.0.1.1"}, "pg-0", "pg-1")}
	target := &observation.Discovery{Lane: observation.LaneTarget, Current: gen(1, 5433, map[string]string{"pg-0-green.x": "10.0.1.1"}, "pg-0-green")}
	got := keys(Project(basePlan(observation.PhaseSettle), source, target, t0(0)))
	for _, k := range got {
		if strings.HasPrefix(k, "source/") {
			t.Fatalf("겹치는 IP 는 이름 좌표를 만들지 않는다: %v", got)
		}
	}
}

func TestProjectKeepsMissingMemberWithinGate(t *testing.T) {
	plan := basePlan(observation.PhaseNormal)
	source := &observation.Discovery{Lane: observation.LaneSource, Current: gen(5, 5432, nil, "pg-2"),
		Missing: map[string]observation.Missing{"pg-0": {Count: 2, Since: t0(0)}, "pg-1": {Count: 3, Since: t0(0)}}}
	// pg-0: Count<3 → 유지. pg-1: Count 3 이고 30s 지남 → 삭제.
	got := keys(Project(plan, source, nil, t0(31)))
	want := []string{"source/pg-0/name=pg-0.x→pg-0:5432", "source/pg-2/name=pg-2.x→pg-2:5432"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("\n got %v\nwant %v", got, want)
	}
	// 시간이 아직 안 지났으면 Count 가 넘어도 유지(AND).
	got = keys(Project(plan, source, nil, t0(10)))
	if len(got) != 3 {
		t.Fatalf("두 조건 모두 만족 전에는 유지: %v", got)
	}
}

// ─── lifecycle with fake dialer/clock ────────────────────────────────────────

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) NewTimer(d time.Duration) pg.Timer {
	return blockedTimer{}
}

// blockedTimer 는 절대 발화하지 않는다. lifecycle 테스트는 첫 회차만 본다.
type blockedTimer struct{}

func (blockedTimer) C() <-chan time.Time { return nil }
func (blockedTimer) Stop() bool          { return true }

// scriptDialer 는 host 별 discovery 행과 probe 응답을 준다. 열린 연결과 닫힘을 센다.
type scriptDialer struct {
	mu      sync.Mutex
	members map[string][]string // cluster endpoint host → member server_id 목록(첫 항목 writer)
	opened  map[string]int
	conns   []*scriptConn
}

type scriptConn struct {
	mu     sync.Mutex
	host   string
	closed bool
	rows   func(sql string) (pg.Rows, error)
}

func (c *scriptConn) Query(ctx context.Context, sql string, args ...any) (pg.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.rows(sql)
}
func (c *scriptConn) IsClosed() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.closed }
func (c *scriptConn) Close() error   { c.mu.Lock(); defer c.mu.Unlock(); c.closed = true; return nil }

type sliceRows struct {
	data [][]any
	i    int
}

func (r *sliceRows) Next() bool { r.i++; return r.i <= len(r.data) }
func (r *sliceRows) Err() error { return nil }
func (r *sliceRows) Close()     {}
func (r *sliceRows) Scan(dest ...any) error {
	row := r.data[r.i-1]
	for i, d := range dest {
		switch p := d.(type) {
		case *string:
			*p = row[i].(string)
		case *bool:
			*p = row[i].(bool)
		case **int64, **float64, **time.Time:
			// NULL
		default:
			return fmt.Errorf("unsupported scan dest %T", d)
		}
	}
	return nil
}

func (d *scriptDialer) Dial(ctx context.Context, t pg.DialTarget) (pg.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.opened[t.Host]++
	members, ok := d.members[t.Host]
	c := &scriptConn{host: t.Host}
	c.rows = func(sql string) (pg.Rows, error) {
		switch {
		case strings.HasPrefix(sql, "SELECT server_id"):
			if !ok {
				return nil, errors.New("not a cluster endpoint: " + t.Host)
			}
			var data [][]any
			for i, m := range members {
				role := "reader"
				if i == 0 {
					role = "writer"
				}
				data = append(data, []any{m, role, nil, nil, nil})
			}
			return &sliceRows{data: data}, nil
		case strings.HasPrefix(sql, "SELECT pg_is_in_recovery"):
			// 인스턴스 endpoint <id>.x 는 자기 id 로 답한다
			id := strings.TrimSuffix(t.Host, ".x")
			return &sliceRows{data: [][]any{{false, id, "off"}}}, nil
		}
		return nil, errors.New("unexpected sql")
	}
	d.conns = append(d.conns, c)
	return c, nil
}

func (d *scriptDialer) openedCount(host string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.opened[host]
}

func (d *scriptDialer) allClosed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		if !c.IsClosed() {
			return false
		}
	}
	return true
}

// waitFor 는 조건이 참이 될 때까지 짧게 폴링한다. 실제 시간 흐름이 아니라 goroutine 진행을 기다리는 것이다.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("시간 안에 %s 가 되지 않았다", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCoordinatorStartsMonitorsFromDiscoveryAndStopsCleanly(t *testing.T) {
	dialer := &scriptDialer{members: map[string][]string{"w": {"pg-0", "pg-1"}, "r": {"pg-0", "pg-1"}}, opened: map[string]int{}}
	clock := &fakeClock{now: t0(0)}
	c := cache.New()
	deps := pg.Deps{Dialer: dialer, Clock: clock, Rand: func() float64 { return 0 }, Timeout: time.Second, Lifetime: 600 * time.Second}
	co := New(cr, c, deps)
	co.Start(context.Background())
	co.Sync(basePlan(observation.PhaseNormal))

	// discovery 성공 → 게시 알림 → 두 member 의 이름 monitor 가 뜬다 → 각 probe 가 첫 회차를 끝낸다.
	waitFor(t, "probe 두 개의 첫 결과", func() bool {
		v := c.Load(cr)
		if len(v.Probes) != 2 {
			return false
		}
		for _, p := range v.Probes {
			if p.Last == nil || !p.Last.Reachable {
				return false
			}
		}
		return true
	})
	v := c.Load(cr)
	if v.Discovery[observation.LaneSource].Current == nil || v.Discovery[observation.LaneSource].Current.Topology.Writer != "pg-0" {
		t.Fatalf("discovery: %+v", v.Discovery)
	}
	for k := range v.Probes {
		if k.Lane != observation.LaneSource || k.Coordinate.Kind != observation.CoordinateName {
			t.Fatalf("normal 은 source 이름 좌표뿐: %+v", k)
		}
	}
	if dialer.openedCount("w") != 1 || dialer.openedCount("pg-0.x") != 1 {
		t.Errorf("연결 수: w=%d pg-0.x=%d", dialer.openedCount("w"), dialer.openedCount("pg-0.x"))
	}

	// 같은 plan 을 다시 Sync 해도 재시작하지 않는다.
	co.Sync(basePlan(observation.PhaseNormal))
	time.Sleep(5 * time.Millisecond) // loop 가 처리할 시간(재시작이 없음을 보는 것이라 대기가 짧다)
	if dialer.openedCount("pg-0.x") != 1 {
		t.Errorf("같은 plan 은 재시작하지 않는다: %d", dialer.openedCount("pg-0.x"))
	}

	// monitor 주기만 바뀌면 재시작하되 slot(이력)은 유지한다.
	before := c.Load(cr)
	plan := basePlan(observation.PhaseNormal)
	plan.Monitor.Every = time.Second
	co.Sync(plan)
	waitFor(t, "monitor 재시작", func() bool { return dialer.openedCount("pg-0.x") == 2 })
	after := c.Load(cr)
	for k, p := range before.Probes {
		if after.Probes[k].Level.Count < p.Level.Count {
			t.Errorf("주기 변경은 Level 을 지운다: %+v → %+v", p.Level, after.Probes[k].Level)
		}
	}

	// database 가 바뀌면 slot 을 초기화한다.
	plan.Database = "other"
	co.Sync(plan)
	waitFor(t, "slot 초기화 후 재시작", func() bool {
		v := c.Load(cr)
		p, ok := v.Probes[observation.ProbeKey{Lane: observation.LaneSource, Member: "pg-0", Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: "pg-0.x"}}]
		return ok && dialer.openedCount("pg-0.x") == 3 && p.Level.Count <= 1
	})

	// Stop: worker 전부 종료, 연결 전부 닫힘, CR 의 discovery·probe·metadata 항목 없음.
	co.Stop()
	if !dialer.allClosed() {
		t.Errorf("Stop 뒤 열린 연결이 남아 있다")
	}
	if v := c.Load(cr); len(v.Probes) != 0 || len(v.Discovery) != 0 || v.Metadata != nil {
		t.Errorf("Stop 뒤 cache 항목이 남아 있다: probes=%d discovery=%d", len(v.Probes), len(v.Discovery))
	}
	co.Stop() // 두 번 불러도 막히지 않는다
}

func TestCoordinatorAddsTargetLaneAndMetadataOnBlueGreen(t *testing.T) {
	dialer := &scriptDialer{members: map[string][]string{"w": {"pg-0"}, "r": {"pg-0"}, "gw": {"pg-0-green"}, "gr": {"pg-0-green"}}, opened: map[string]int{}}
	c := cache.New()
	deps := pg.Deps{Dialer: dialer, Resolver: staticResolver{"pg-0.x": "10.0.0.1", "pg-0-green.x": "10.0.1.1"}, Clock: &fakeClock{now: t0(0)}, Rand: func() float64 { return 0 }, Timeout: time.Second, Lifetime: 600 * time.Second}
	co := New(cr, c, deps)
	co.Start(context.Background())
	defer co.Stop()

	plan := basePlan(observation.PhasePrepare)
	plan.Source.Mode = observation.ModeBlueGreen
	plan.Source.DeploymentIdentifier = "bgd-1"
	plan.Target = &observation.DiscoverySpec{Lane: observation.LaneTarget, Writer: observation.Endpoint{Host: "gw", Port: 5433}, Reader: observation.Endpoint{Host: "gr", Port: 5433}, EndpointDomain: "x", Mode: observation.ModeBlueGreen, Every: 3 * time.Second, DeploymentIdentifier: "bgd-1"}
	plan.Metadata = &observation.MetadataSpec{Function: "pg_catalog.f", Every: time.Second, Source: observation.Endpoint{Host: "w", Port: 5432}}
	co.Sync(plan)

	waitFor(t, "두 lane 의 이름+IP 좌표 4개", func() bool { return len(c.Load(cr).Probes) == 4 })
	v := c.Load(cr)
	if v.Discovery[observation.LaneTarget].Current == nil || v.Discovery[observation.LaneSource].Start == nil {
		t.Fatalf("target lane 과 source Start 가 있어야 한다: %+v", v.Discovery)
	}
	if v.Metadata == nil {
		t.Fatalf("metadata slot 이 있어야 한다")
	}
	var got []string
	for k := range v.Probes {
		got = append(got, string(k.Lane)+"/"+string(k.Coordinate.Kind)+"="+k.Coordinate.Address)
	}
	sort.Strings(got)
	want := []string{"source/ip=10.0.0.1", "source/name=pg-0.x", "target/ip=10.0.1.1", "target/name=pg-0-green.x"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("\n got %v\nwant %v", got, want)
	}

	// target 이 사라지면 target lane worker 와 좌표가 없어진다.
	plan.Phase, plan.Target, plan.Metadata = observation.PhaseNormal, nil, nil
	plan.Source.Mode, plan.Source.DeploymentIdentifier = observation.ModeNormal, ""
	co.Sync(plan)
	waitFor(t, "target 정리", func() bool {
		v := c.Load(cr)
		_, hasTarget := v.Discovery[observation.LaneTarget]
		return !hasTarget && len(v.Probes) == 1 && v.Metadata == nil
	})
}

type staticResolver map[string]string

func (r staticResolver) LookupHost(ctx context.Context, host string) ([]string, error) {
	if ip, ok := r[host]; ok {
		return []string{ip}, nil
	}
	return nil, errors.New("no such host: " + host)
}
