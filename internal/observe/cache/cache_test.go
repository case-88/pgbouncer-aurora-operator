package cache

import (
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

var t0 = time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC)

const domain = "x"

func success(at time.Duration, ips map[string]string, ids ...string) pg.DiscoveryRound {
	top := observation.Topology{Endpoints: map[string]string{}}
	for i, id := range ids {
		role := observation.RoleReader
		if i == 0 {
			role = observation.RoleWriter
			top.Writer, top.WriterCount = id, 1
		} else {
			top.Readers = append(top.Readers, id)
		}
		top.Rows = append(top.Rows, observation.ReplicaRow{ServerID: id, Role: role})
		top.Endpoints[id] = id + "." + domain
	}
	s := &pg.DiscoverySuccess{Topology: top, From: observation.SideWriter}
	if ips != nil {
		s.MemberIPs = map[string]observation.MemberIP{}
		for host, addr := range ips {
			s.MemberIPs[host] = observation.MemberIP{Address: addr, ResolvedAt: t0.Add(at)}
		}
	}
	return pg.DiscoveryRound{Attempt: observation.Attempt{StartedAt: t0.Add(at), ObservedAt: t0.Add(at), Checked: true}, Success: s}
}

func failure(at time.Duration) pg.DiscoveryRound {
	return pg.DiscoveryRound{Attempt: observation.Attempt{StartedAt: t0.Add(at), ObservedAt: t0.Add(at), Err: "both refused"}}
}

func TestDiscoveryAccumulates(t *testing.T) {
	s := &DiscoverySlot{}
	s.Put(success(1*time.Second, nil, "pg-0", "pg-1", "pg-2"))
	s.Put(success(4*time.Second, nil, "pg-1", "pg-2"))
	s.Put(failure(7 * time.Second))

	d := s.Value()
	if d.Current.Number != 2 || d.LatestAttempt.Err == "" || d.Missing["pg-0"].Count != 1 {
		t.Fatalf("after failure: gen=%d attempt=%+v missing=%v", d.Current.Number, d.LatestAttempt, d.Missing)
	}

	s.Put(success(10*time.Second, nil, "pg-1", "pg-2"))
	d = s.Value()
	m := d.Missing["pg-0"]
	t.Logf("generation=%d missing=%d since=%s", d.Current.Number, m.Count, m.Since.Format("15:04:05"))
	if d.Current.Number != 3 || m.Count != 2 || !m.Since.Equal(t0.Add(4*time.Second)) {
		t.Fatalf("generation=%d missing=%+v", d.Current.Number, m)
	}
	if !d.Current.ObservedAt.Equal(t0.Add(10*time.Second)) || d.Current.Source != observation.GenerationLive {
		t.Fatalf("current = %+v", d.Current)
	}

	s.Put(success(13*time.Second, nil, "pg-0", "pg-1", "pg-2"))
	if d = s.Value(); d.Missing != nil {
		t.Fatalf("a returning member must clear the count: %v", d.Missing)
	}
}

func TestDiscoveryStartOnlyFromCompleteGeneration(t *testing.T) {
	s := &DiscoverySlot{}
	h0, h1 := "pg-0."+domain, "pg-1."+domain
	s.Put(success(1*time.Second, map[string]string{h0: "10.0.0.1"}, "pg-0", "pg-1")) // pg-1 IP 없음
	if s.Value().Start != nil {
		t.Fatal("incomplete IP round became Start")
	}
	s.Put(success(4*time.Second, map[string]string{h0: "10.0.0.1", h1: "10.0.0.2"}, "pg-0", "pg-1"))
	start := s.Value().Start
	if start == nil || start.Number != 2 {
		t.Fatalf("Start = %+v", start)
	}
	s.Put(success(7*time.Second, map[string]string{h0: "10.0.0.1", h1: "10.0.0.3"}, "pg-0", "pg-1"))
	if got := s.Value().Start; got.Number != 2 || got.MemberIPs[h1].Address != "10.0.0.2" {
		t.Fatalf("Start changed after it was set: %+v", got)
	}

	// endpointDomain 이 비어 Endpoints 가 nil 인 회차는 완성이 아니다
	empty := &DiscoverySlot{}
	r := success(1*time.Second, map[string]string{}, "pg-0")
	r.Success.Topology.Endpoints = nil
	empty.Put(r)
	if empty.Value().Start != nil {
		t.Fatal("a round without endpoints became Start")
	}
}

func TestEnsureDiscoveryRestoresStart(t *testing.T) {
	c := New()
	cr := observation.CRKey{Namespace: "db", Name: "orders"}
	start := &observation.Generation{Number: 41, ObservedAt: t0, Source: observation.GenerationLive,
		Topology: observation.Topology{Rows: []observation.ReplicaRow{{ServerID: "pg-0"}}}}
	s := c.EnsureDiscovery(cr, observation.LaneSource, "bgd-1", start)
	start.Topology.Rows[0].ServerID = "changed"
	d := s.Value()
	if d.Start.Source != observation.GenerationCached || d.Start.Topology.Rows[0].ServerID != "pg-0" || d.Current != nil ||
		d.DeploymentIdentifier != "bgd-1" || d.Start.Number != 41 || !d.Start.ObservedAt.Equal(t0) {
		t.Fatalf("restored = %+v start=%+v", d, d.Start)
	}
	s.Put(success(time.Second, nil, "pg-0"))
	if n := s.Value().Current.Number; n != 42 {
		t.Fatalf("first live generation = %d, want 42", n)
	}
	other := &observation.Generation{Number: 99, ObservedAt: t0.Add(time.Hour)}
	if again := c.EnsureDiscovery(cr, observation.LaneSource, "other", other); again != s || s.Value().Start.Number != 41 {
		t.Fatal("Ensure must return the existing slot and keep its Start")
	}
}

func TestProbeLevel(t *testing.T) {
	s := &ProbeSlot{}
	put := func(at time.Duration, ok bool) {
		s.Put(observation.ProbeResult{StartedAt: t0.Add(at), ObservedAt: t0.Add(at), Reachable: ok})
	}
	first := &ProbeSlot{} // 첫 결과가 실패여도 Since 가 채워진다
	first.Put(observation.ProbeResult{ObservedAt: t0, Reachable: false})
	if l := first.Value().Level; l.Count != 1 || !l.Since.Equal(t0) {
		t.Fatalf("first failure level = %+v", l)
	}
	put(1*time.Second, true)
	put(11*time.Second, true)
	put(21*time.Second, false)
	p := s.Value()
	t.Logf("level: reachable=%v count=%d since=%s edges=%d", p.Level.Reachable, p.Level.Count, p.Level.Since.Format("15:04:05"), len(p.Edges))
	if p.Level.Reachable || p.Level.Count != 1 || !p.Level.Since.Equal(t0.Add(21*time.Second)) || len(p.Edges) != 1 {
		t.Fatalf("level = %+v edges=%d", p.Level, len(p.Edges))
	}
	if !p.ObservedAt.Equal(t0.Add(21*time.Second)) || p.Last == nil || p.Last.Reachable {
		t.Fatalf("last = %+v", p.Last)
	}

	// 정확히 60초 차이는 남기고, 그보다 앞선 것만 버린다
	put(71*time.Second, false)
	if e := s.Value().Edges; len(e) != 1 || !e[0].ObservedAt.Equal(t0.Add(11*time.Second)) {
		t.Fatalf("edges after 71s = %+v", e)
	}
	put(72*time.Second, false)
	if e := s.Value().Edges; len(e) != 0 {
		t.Fatalf("edges after 72s = %+v", e)
	}
	if l := s.Value().Level; l.Count != 3 || !l.Since.Equal(t0.Add(21*time.Second)) {
		t.Fatalf("same state must keep Since: %+v", l)
	}
}

// Edges 는 쓰기 상태가 이어진 구간마다 마지막 표본만 남긴다. 구간이 창 밖에서 시작했어도 마지막 표본이 창 안에
// 남아, 그 뒤의 쓰기 가능 → 읽기 전용 변화의 직전 상태가 보인다.
func TestProbeEdgesKeepWriteStateChanges(t *testing.T) {
	s := &ProbeSlot{}
	put := func(at time.Duration, reachable, readOnly bool) {
		s.Put(observation.ProbeResult{ObservedAt: t0.Add(at), Reachable: reachable, ReadOnly: readOnly})
	}
	for at := time.Duration(0); at <= 70*time.Second; at += 100 * time.Millisecond {
		put(at, true, false)
	}
	put(70*time.Second+500*time.Millisecond, false, false) // 응답 없음은 쓰기 상태를 말하지 않는다
	put(71*time.Second, true, true)
	put(72*time.Second, true, true)
	put(73*time.Second, true, true)

	e := s.Value().Edges
	for i, r := range e {
		t.Logf("edge %d at=%s readOnly=%v", i, r.ObservedAt.Sub(t0), r.ReadOnly)
	}
	want := []struct {
		at       time.Duration
		readOnly bool
	}{{70 * time.Second, false}, {73 * time.Second, true}}
	if len(e) != len(want) {
		t.Fatalf("edges = %d, want %d", len(e), len(want))
	}
	for i, w := range want {
		if !e[i].ObservedAt.Equal(t0.Add(w.at)) || e[i].ReadOnly != w.readOnly || !e[i].Reachable {
			t.Fatalf("edge %d = %+v, want at=%s readOnly=%v", i, e[i], w.at, w.readOnly)
		}
	}
	if again := s.Value().Edges; len(again) != len(e) {
		t.Fatal("reading must not shrink Edges")
	}
}

func TestLoadIsADeepCopy(t *testing.T) {
	c := New()
	cr := observation.CRKey{Namespace: "db", Name: "orders"}
	s := c.EnsureDiscovery(cr, observation.LaneSource, "", nil)
	s.Put(success(time.Second, nil, "pg-0", "pg-1"))
	p := c.EnsureProbe(cr, observation.ProbeKey{Lane: observation.LaneSource, Member: "pg-0"}, "pg-0")
	p.Put(observation.ProbeResult{ObservedAt: t0, Reachable: true})

	v := c.Load(cr)
	cur := v.Discovery[observation.LaneSource].Current
	cur.Topology.Writer = "pg-9"
	cur.Topology.Rows[0].ServerID = "pg-9"
	cur.Topology.Endpoints["pg-0"] = "edited"
	for k, pr := range v.Probes {
		pr.Last.Reachable = false
		pr.Edges[0].Reachable = false
		v.Probes[k] = pr
	}

	again := c.Load(cr).Discovery[observation.LaneSource].Current
	t.Logf("after editing view: cache writer=%s endpoint=%s", again.Topology.Writer, again.Topology.Endpoints["pg-0"])
	if again.Topology.Writer != "pg-0" || again.Topology.Rows[0].ServerID != "pg-0" || again.Topology.Endpoints["pg-0"] != "pg-0."+domain {
		t.Fatalf("view edit leaked into cache: %+v", again.Topology)
	}
	for _, pr := range c.Load(cr).Probes {
		if !pr.Last.Reachable || !pr.Edges[0].Reachable {
			t.Fatal("probe view edit leaked into cache")
		}
	}

	s.Put(success(4*time.Second, nil, "pg-0", "pg-1"))
	t.Logf("old view generation=%d, cache generation=%d", cur.Number, s.Value().Current.Number)
	if cur.Number != 1 || s.Value().Current.Number != 2 {
		t.Fatal("a later Put changed an earlier view")
	}

	c.DeleteCR(cr)
	if v := c.Load(cr); v.Discovery == nil || v.Probes == nil || len(v.Discovery)+len(v.Probes) != 0 {
		t.Fatalf("after DeleteCR: %+v", v)
	}
}

func TestConcurrentWriteAndLoad(t *testing.T) {
	c := New()
	cr := observation.CRKey{Namespace: "db", Name: "orders"}
	disc := c.EnsureDiscovery(cr, observation.LaneSource, "", nil)
	var wg sync.WaitGroup
	stop := make(chan struct{})

	wg.Add(1)
	go func() { // discovery worker: 이 slot 의 유일한 writer
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			disc.Begin(t0)
			disc.Put(success(time.Duration(i)*time.Second, nil, "pg-0", "pg-1"))
		}
	}()
	wg.Add(1)
	go func() { // Coordinator: probe slot 을 만들고 쓰고, worker 가 멈춘 뒤에만 지운다
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			key := observation.ProbeKey{Lane: observation.LaneSource, Member: "pg-1", Coordinate: observation.Coordinate{Address: string(rune('a' + i%3))}}
			p := c.EnsureProbe(cr, key, "pg-1")
			p.Put(observation.ProbeResult{ObservedAt: t0.Add(time.Duration(i) * time.Millisecond), Reachable: i%2 == 0})
			c.DeleteProbe(cr, key)
		}
	}()
	for i := 0; i < 2000; i++ {
		v := c.Load(cr)
		if d := v.Discovery[observation.LaneSource]; d.Current != nil {
			d.Current.Topology.Rows[0].ServerID = "mutated"
		}
	}
	close(stop)
	wg.Wait()
	if d := disc.Value(); d.Current != nil && d.Current.Topology.Rows[0].ServerID != "pg-0" {
		t.Fatal("concurrent view mutation leaked")
	}
}

func TestRDSKeepsLastSuccess(t *testing.T) {
	c := New()
	cr := observation.CRKey{Namespace: "db", Name: "orders"}
	if v := c.Load(cr); v.RDS != nil {
		t.Fatal("no slot must load as nil")
	}
	t0 := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	ok := observation.RDSRound{Registration: 1, StartedAt: t0, Outcome: observation.RDSSuccess,
		Cluster:   &observation.Cluster{Identifier: "orders-aurora", Members: []observation.ClusterMember{{Identifier: "i-0"}}},
		Instances: []observation.Instance{{Identifier: "i-0"}}}
	c.Put(cr, ok)
	ok.Cluster.Members[0].Identifier = "mutated" // 게시한 쪽이 뒤에 고쳐도 slot 은 그대로다
	c.Put(cr, observation.RDSRound{Registration: 1, StartedAt: t0.Add(time.Second), Outcome: observation.RDSFailed, Err: "throttled"})
	c.Put(cr, observation.RDSRound{Registration: 1, StartedAt: t0.Add(2 * time.Second), Outcome: observation.RDSSkipped})

	v := c.Load(cr)
	if v.RDS == nil || v.RDS.LatestAttempt.Outcome != observation.RDSSkipped || v.RDS.LastSuccess == nil {
		t.Fatalf("rds = %+v", v.RDS)
	}
	ls := v.RDS.LastSuccess
	t.Logf("latest=%s/%q lastSuccess=%s cluster=%s", v.RDS.LatestAttempt.Outcome, v.RDS.LatestAttempt.Err, ls.StartedAt.Format("15:04:05"), ls.Cluster.Identifier)
	if !ls.StartedAt.Equal(t0) || ls.Cluster.Identifier != "orders-aurora" || ls.Cluster.Members[0].Identifier != "i-0" {
		t.Fatalf("last success = %+v", ls)
	}
	// View 를 고쳐도 다음 Load 는 그대로다.
	v.RDS.LastSuccess.Instances[0].Identifier = "x"
	if c.Load(cr).RDS.LastSuccess.Instances[0].Identifier != "i-0" {
		t.Fatal("view mutation leaked into the cache")
	}
	c.DeleteCR(cr)
	if c.Load(cr).RDS != nil {
		t.Fatal("DeleteCR must remove the RDS slot")
	}
}
