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
	mu     sync.Mutex
	closed bool
}

func (c *conn) Query(_ context.Context, sql string, _ ...any) (pg.Rows, error) {
	if sql == pg.DiscoverySQL {
		var lsn *int64
		var cpu *float64
		var at *time.Time
		return &rows{data: [][]any{{"pg-1", "writer", lsn, cpu, at}, {"pg-2", "reader", lsn, cpu, at}}}, nil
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
}

type DialKey struct{ host, db string }

func (d *dialer) Dial(_ context.Context, t pg.DialTarget) (pg.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dials == nil {
		d.dials = map[DialKey]int{}
	}
	d.dials[DialKey{t.Host, t.Database}]++
	c := &conn{host: t.Host}
	d.conns = append(d.conns, c)
	return c, nil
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
	deps := pg.Deps{Dialer: f.d, Clock: clocktest.New(t0), Rand: func() float64 { return 0.5 },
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

	f.c.Sync(plan)
	time.Sleep(20 * time.Millisecond)
	t.Logf("same plan: monitorDials=%d reopened=%v", f.d.count("pg-1.x"), f.d.count("pg-1.x") != 1)
	if f.d.count("pg-1.x") != 1 || f.d.count("cluster.x") != 1 {
		t.Fatalf("same plan restarted workers: monitor=%d discovery=%d", f.d.count("pg-1.x"), f.d.count("cluster.x"))
	}

	plan.Monitor.Every = time.Second
	f.c.Sync(plan)
	eventually(t, "monitor restart", func() bool { return f.d.count("pg-1.x") == 2 })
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

func TestSyncDoesNotBlock(t *testing.T) {
	f := start(t)
	defer f.c.Stop()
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
		t.Fatal("Sync blocked")
	}
}

func (d *dialer) countKey(k DialKey) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials[k]
}
