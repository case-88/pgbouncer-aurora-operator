// §5.9 · internal/observe/cache · 완료 기준: -race 에서 두 goroutine 이 쓰고 읽어도 깨지지 않고, Load 는 사본이다.
package cache

import (
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

var cr = observation.CRKey{Namespace: "db", Name: "orders"}

func t0(sec int) time.Time { return time.Date(2026, 1, 1, 0, 0, sec, 0, time.UTC) }

func success(at time.Time, ips map[string]observation.MemberIP, members ...string) pg.DiscoveryRound {
	tp := observation.Topology{Endpoints: map[string]string{}}
	for i, m := range members {
		role := observation.RoleReader
		if i == 0 {
			role = observation.RoleWriter
			tp.Writer, tp.WriterCount = m, 1
		} else {
			tp.Readers = append(tp.Readers, m)
		}
		tp.Rows = append(tp.Rows, observation.ReplicaRow{ServerID: m, Role: role})
		tp.Endpoints[m] = m + ".x"
	}
	return pg.DiscoveryRound{Attempt: observation.Attempt{StartedAt: at.Add(-time.Second), ObservedAt: at, Checked: true},
		Success: &pg.DiscoverySuccess{Topology: tp, From: observation.SideWriter, MemberIPs: ips}}
}

func failure(at time.Time) pg.DiscoveryRound {
	return pg.DiscoveryRound{Attempt: observation.Attempt{StartedAt: at.Add(-time.Second), ObservedAt: at, Checked: true, Err: "both failed"}}
}

func TestDiscoveryAccumulatesMissingAndKeepsSuccessOnFailure(t *testing.T) {
	c := New()
	s := c.EnsureDiscovery(cr, observation.LaneSource, "")
	s.Begin(t0(0))
	if v := s.Value(); !v.LatestAttempt.StartedAt.Equal(t0(0)) || v.Current != nil {
		t.Fatalf("Begin 은 시작 시각만: %+v", v)
	}
	s.Put(success(t0(1), nil, "pg-0", "pg-1", "pg-2"))
	s.Put(success(t0(4), nil, "pg-0", "pg-2")) // pg-1 처음 사라짐
	v := s.Value()
	if v.Current.Number != 2 || v.Missing["pg-1"].Count != 1 || !v.Missing["pg-1"].Since.Equal(t0(4)) {
		t.Fatalf("처음 부재 Count=1 Since=관측 시각: %+v", v.Missing)
	}
	s.Put(failure(t0(7))) // 실패는 부재를 바꾸지 않고 Current 를 지킨다
	v = s.Value()
	if v.Current.Number != 2 || v.Missing["pg-1"].Count != 1 || v.LatestAttempt.Err != "both failed" {
		t.Fatalf("실패 뒤: %+v", v)
	}
	s.Put(success(t0(10), nil, "pg-0", "pg-2")) // 계속 없음
	if v = s.Value(); v.Missing["pg-1"].Count != 2 || !v.Missing["pg-1"].Since.Equal(t0(4)) || v.Current.Number != 3 {
		t.Fatalf("계속 없으면 Count++ Since 유지: %+v", v.Missing)
	}
	s.Put(success(t0(13), nil, "pg-2", "pg-0", "pg-1")) // 다시 나타남
	if v = s.Value(); v.Missing != nil || v.Current.Topology.Writer != "pg-2" {
		t.Fatalf("다시 나타나면 부재 삭제: %+v", v)
	}
	if v.Start != nil {
		t.Errorf("normal mode 에는 Start 가 없다")
	}
}

func TestDiscoveryStartGenerationIsFixedOnceComplete(t *testing.T) {
	c := New()
	s := c.EnsureDiscovery(cr, observation.LaneSource, "bgd-1")
	// pg-1 의 resolve 가 실패한 회차는 start 를 완성하지 못한다.
	s.Put(success(t0(1), map[string]observation.MemberIP{"pg-0.x": {Address: "10.0.0.1"}, "pg-1.x": {Err: "nxdomain"}}, "pg-0", "pg-1"))
	if v := s.Value(); v.Start != nil || v.Current == nil {
		t.Fatalf("불완전한 generation 은 Start 가 아니다: %+v", v)
	}
	s.Put(success(t0(4), map[string]observation.MemberIP{"pg-0.x": {Address: "10.0.0.1"}, "pg-1.x": {Address: "10.0.0.2"}}, "pg-0", "pg-1"))
	v := s.Value()
	if v.Start == nil || v.Start.Number != 2 || v.Start.MemberIPs["pg-1.x"].Address != "10.0.0.2" || v.DeploymentIdentifier != "bgd-1" {
		t.Fatalf("첫 완성 회차가 Start: %+v", v)
	}
	s.Put(success(t0(7), map[string]observation.MemberIP{"pg-0.x": {Address: "10.0.0.9"}, "pg-1.x": {Address: "10.0.0.2"}}, "pg-0", "pg-1"))
	v = s.Value()
	if v.Start.Number != 2 || v.Start.MemberIPs["pg-0.x"].Address != "10.0.0.1" || v.Current.Number != 3 || v.Current.MemberIPs["pg-0.x"].Address != "10.0.0.9" {
		t.Fatalf("Start 는 고정, Current 만 바뀐다: start=%+v current=%+v", v.Start, v.Current)
	}
	if c.EnsureDiscovery(cr, observation.LaneSource, "bgd-1") != s {
		t.Errorf("같은 lane 은 같은 slot 을 이어 쓴다")
	}
	c.DeleteDiscovery(cr, observation.LaneSource)
	if c.EnsureDiscovery(cr, observation.LaneSource, "").Value().Current != nil {
		t.Errorf("삭제 뒤 새 slot 은 비어 있다")
	}
}

func TestProbeLevelAndEdgeWindow(t *testing.T) {
	c := New()
	key := observation.ProbeKey{Lane: observation.LaneSource, Member: "pg-0", Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: "pg-0.x"}}
	s := c.EnsureProbe(cr, key, "pg-0")
	res := func(at time.Time, ok bool) observation.ProbeResult {
		return observation.ProbeResult{StartedAt: at.Add(-100 * time.Millisecond), ObservedAt: at, Reachable: ok, Identity: "pg-0"}
	}
	s.Begin(t0(0))
	if v := s.Value(); !v.StartedAt.Equal(t0(0)) || v.Last != nil || v.ExpectedIdentity != "pg-0" {
		t.Fatalf("Begin: %+v", v)
	}
	s.Put(res(t0(1), true))
	s.Put(res(t0(11), true))
	s.Put(res(t0(21), false))
	v := s.Value()
	if v.Level != (observation.Level{Reachable: false, Count: 1, Since: t0(21)}) || len(v.Edges) != 3 || !v.Last.ObservedAt.Equal(t0(21)) {
		t.Fatalf("상태가 바뀌면 Count=1 Since=관측 시각: level=%+v edges=%d", v.Level, len(v.Edges))
	}
	s.Put(res(t0(31), false))
	s.Put(res(t0(70), false)) // t0(1) 은 60초 창 밖(70-60=10 보다 앞)
	v = s.Value()
	if v.Level.Count != 3 || !v.Level.Since.Equal(t0(21)) || len(v.Edges) != 4 || !v.Edges[0].ObservedAt.Equal(t0(11)) {
		t.Fatalf("같은 상태 Count++, 60초 밖 Edge 제거: level=%+v edges=%d first=%v", v.Level, len(v.Edges), v.Edges[0].ObservedAt)
	}
	// 읽어도 Edge 는 줄지 않는다.
	if len(s.Value().Edges) != 4 || len(c.Load(cr).Probes[key].Edges) != 4 {
		t.Errorf("읽기는 소비가 아니다")
	}
}

func TestRDSKeepsLastSuccessOnFailure(t *testing.T) {
	c := New()
	ok := observation.RDSRound{Registration: 3, StartedAt: t0(1), ObservedAt: t0(2), Cluster: &observation.Cluster{Identifier: "orders-aurora"}}
	c.Put(cr, ok)
	c.Put(cr, observation.RDSRound{Registration: 3, StartedAt: t0(5), ObservedAt: t0(6), Err: "throttled"})
	v := c.Load(cr).RDS
	if v.LatestAttempt.Err != "throttled" || v.LastSuccess == nil || !v.LastSuccess.StartedAt.Equal(t0(1)) || v.LastSuccess.Cluster.Identifier != "orders-aurora" {
		t.Fatalf("실패는 LatestAttempt 만: %+v", v)
	}
}

func TestLoadIsADeepCopyBothWays(t *testing.T) {
	c := New()
	s := c.EnsureDiscovery(cr, observation.LaneSource, "")
	s.Put(success(t0(1), nil, "pg-0", "pg-1"))
	m := c.EnsureMetadata(cr)
	m.Put(observation.Metadata{Checked: true, Support: map[observation.Lane]observation.Support{observation.LaneSource: observation.SupportYes}})
	c.Put(cr, observation.RDSRound{Instances: []observation.Instance{{Identifier: "pg-0"}}, Cluster: &observation.Cluster{Members: []observation.ClusterMember{{Identifier: "pg-0"}}}})

	view := c.Load(cr)
	// 사본을 바꿔도 캐시가 바뀌지 않는다.
	view.Discovery[observation.LaneSource].Current.Topology.Readers[0] = "hacked"
	view.Discovery[observation.LaneSource].Current.Topology.Endpoints["pg-0"] = "hacked"
	view.Metadata.Support[observation.LaneSource] = observation.SupportNo
	view.RDS.LastSuccess.Instances[0].Identifier = "hacked"
	view.RDS.LastSuccess.Cluster.Members[0].Identifier = "hacked"
	if v := s.Value(); v.Current.Topology.Readers[0] != "pg-1" || v.Current.Topology.Endpoints["pg-0"] != "pg-0.x" {
		t.Errorf("Load 사본 변경이 캐시에 샜다: %+v", v.Current.Topology)
	}
	if again := c.Load(cr); again.Metadata.Support[observation.LaneSource] != observation.SupportYes || again.RDS.LastSuccess.Instances[0].Identifier != "pg-0" || again.RDS.LastSuccess.Cluster.Members[0].Identifier != "pg-0" {
		t.Errorf("Load 사본 변경이 캐시에 샜다")
	}
	// 캐시가 바뀌어도 이미 받은 사본은 바뀌지 않는다.
	before := c.Load(cr)
	s.Put(success(t0(4), nil, "pg-1"))
	if before.Discovery[observation.LaneSource].Current.Number != 1 || before.Discovery[observation.LaneSource].Current.Topology.Writer != "pg-0" {
		t.Errorf("틱이 읽은 값은 틱 동안 바뀌지 않는다")
	}
	c.DeleteCR(cr)
	if v := c.Load(cr); len(v.Discovery) != 0 || v.Metadata != nil || v.RDS != nil {
		t.Errorf("DeleteCR 뒤 비어 있어야 한다: %+v", v)
	}
}

// TestConcurrentWriteAndLoad 는 -race 의 대상이다. worker 하나가 쓰고 tick 하나가 읽는다. 항목 추가·삭제도 섞는다.
func TestConcurrentWriteAndLoad(t *testing.T) {
	c := New()
	key := observation.ProbeKey{Lane: observation.LaneSource, Member: "pg-0", Coordinate: observation.Coordinate{Kind: observation.CoordinateIP, Address: "10.0.0.1"}}
	ds := c.EnsureDiscovery(cr, observation.LaneSource, "")
	ps := c.EnsureProbe(cr, key, "pg-0")
	ms := c.EnsureMetadata(cr)
	var wg sync.WaitGroup
	const n = 2000
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range n {
			at := t0(i)
			ds.Begin(at)
			if i%7 == 0 {
				ds.Put(failure(at))
			} else {
				ds.Put(success(at, nil, "pg-0", "pg-1"))
			}
			ps.Begin(at)
			ps.Put(observation.ProbeResult{ObservedAt: at, Reachable: i%3 != 0, Identity: "pg-0"})
			ms.Begin(at)
			ms.Put(observation.Metadata{Checked: true, ObservedAt: at})
			c.Put(cr, observation.RDSRound{StartedAt: at, Instances: []observation.Instance{{Identifier: "pg-0"}}})
		}
	}()
	go func() {
		defer wg.Done()
		for range n {
			v := c.Load(cr)
			if d, ok := v.Discovery[observation.LaneSource]; ok && d.Current != nil && d.Current.Topology.Writer != "pg-0" {
				t.Errorf("중간 상태를 봤다: %+v", d.Current.Topology)
				return
			}
			if p, ok := v.Probes[key]; ok && p.Level.Count > 0 && p.Last == nil {
				t.Errorf("Level 과 Last 가 어긋났다")
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		other := observation.CRKey{Namespace: "db", Name: "billing"}
		for i := range n {
			c.EnsureProbe(other, key, "b")
			if i%2 == 0 {
				c.DeleteProbe(other, key)
			}
			c.EnsureMetadata(other)
			c.DeleteCR(other)
		}
	}()
	wg.Wait()
}
