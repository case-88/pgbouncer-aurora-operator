// §5.9 · internal/observe/cache · 전역 관측 캐시
//
// 캐시는 Manager 에 하나다. CR 은 모든 key 에 들어간다. 항목 집합의 추가·삭제만 잠그고, 항목 값은 소유 worker 하나가
// 완성된 새 값으로 원자 교체한다(atomic.Pointer, D-16). 읽는 쪽(tick 조립)은 참조를 읽어 자기 소유 공간으로 한 번 복사한다.
// 누적(연속 부재, Level·Edge)은 여기서 한다. 임계값과 결론은 여기 없다.
package cache

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// Cache 는 전역 캐시다.
type Cache struct {
	mu        sync.Mutex
	discovery map[observation.CRKey]map[observation.Lane]*DiscoverySlot
	probe     map[observation.CRKey]map[observation.ProbeKey]*ProbeSlot
	metadata  map[observation.CRKey]*MetadataSlot
	rds       map[observation.CRKey]*RDSSlot
}

// New 는 빈 캐시다.
func New() *Cache {
	return &Cache{
		discovery: map[observation.CRKey]map[observation.Lane]*DiscoverySlot{},
		probe:     map[observation.CRKey]map[observation.ProbeKey]*ProbeSlot{},
		metadata:  map[observation.CRKey]*MetadataSlot{},
		rds:       map[observation.CRKey]*RDSSlot{},
	}
}

// ─── 항목 집합 (잠금 아래) ────────────────────────────────────────────────────

// EnsureDiscovery 는 lane slot 을 만들거나 있는 것을 돌려준다. 같은 deployment 에서 mode 만 바뀌면 이 slot 을 이어 쓴다.
func (c *Cache) EnsureDiscovery(cr observation.CRKey, lane observation.Lane, deploymentIdentifier string) *DiscoverySlot {
	c.mu.Lock()
	defer c.mu.Unlock()
	lanes := c.discovery[cr]
	if lanes == nil {
		lanes = map[observation.Lane]*DiscoverySlot{}
		c.discovery[cr] = lanes
	}
	if s := lanes[lane]; s != nil {
		return s
	}
	s := &DiscoverySlot{}
	s.v.Store(&observation.Discovery{Lane: lane, DeploymentIdentifier: deploymentIdentifier})
	lanes[lane] = s
	return s
}

// DeleteDiscovery 는 lane slot 을 지운다. 연결 대상·deployment 가 바뀌어 초기화할 때 Coordinator 가 worker 를 멈춘 뒤 부른다.
func (c *Cache) DeleteDiscovery(cr observation.CRKey, lane observation.Lane) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.discovery[cr], lane)
}

// EnsureProbe 는 probe slot 을 만들거나 있는 것을 돌려준다. worker 는 시작할 때 이 참조를 받아 맵을 다시 조회하지 않는다.
func (c *Cache) EnsureProbe(cr observation.CRKey, key observation.ProbeKey, expectedIdentity string) *ProbeSlot {
	c.mu.Lock()
	defer c.mu.Unlock()
	probes := c.probe[cr]
	if probes == nil {
		probes = map[observation.ProbeKey]*ProbeSlot{}
		c.probe[cr] = probes
	}
	if s := probes[key]; s != nil {
		return s
	}
	s := &ProbeSlot{}
	s.v.Store(&observation.Probe{Key: key, ExpectedIdentity: expectedIdentity})
	probes[key] = s
	return s
}

// DeleteProbe 는 slot 을 지운다. worker 의 동기 종료 뒤에 부른다. 종료 뒤 그 worker 는 다시 쓰지 않는다.
func (c *Cache) DeleteProbe(cr observation.CRKey, key observation.ProbeKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.probe[cr], key)
}

// EnsureMetadata 는 CR 의 metadata slot 이다.
func (c *Cache) EnsureMetadata(cr observation.CRKey) *MetadataSlot {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.metadata[cr]; s != nil {
		return s
	}
	s := &MetadataSlot{}
	s.v.Store(&observation.Metadata{})
	c.metadata[cr] = s
	return s
}

// DeleteMetadata 는 metadata slot 을 지운다.
func (c *Cache) DeleteMetadata(cr observation.CRKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.metadata, cr)
}

// DeleteCR 은 CR 의 항목 전부를 지운다. Coordinator.Stop 이 worker 를 모두 끝낸 뒤, 그리고 RDS Unregister 뒤에 부른다.
func (c *Cache) DeleteCR(cr observation.CRKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.discovery, cr)
	delete(c.probe, cr)
	delete(c.metadata, cr)
	delete(c.rds, cr)
}

// Put 은 rds.Sink 다. 중앙 RDS worker 가 CR 별 회차를 게시한다. slot 이 없으면 만든다(등록 해제는 Unregister 가 먼저 막는다).
func (c *Cache) Put(cr observation.CRKey, round observation.RDSRound) {
	c.mu.Lock()
	s := c.rds[cr]
	if s == nil {
		s = &RDSSlot{}
		s.v.Store(&observation.RDS{})
		c.rds[cr] = s
	}
	c.mu.Unlock()
	s.put(round)
}

// ─── 읽기 (tick 조립) ─────────────────────────────────────────────────────────

// View 는 한 CR 의 관측 값을 tick 소유 공간으로 복사한 것이다. 조립이 끝난 뒤 바뀌지 않는다.
type View struct {
	Discovery map[observation.Lane]observation.Discovery
	Probes    map[observation.ProbeKey]observation.Probe
	Metadata  *observation.Metadata
	RDS       *observation.RDS
}

// Load 는 잠금 아래에서 참조만 모으고, 잠금을 놓은 뒤 각 참조를 깊이 복사한다.
func (c *Cache) Load(cr observation.CRKey) View {
	c.mu.Lock()
	lanes := make(map[observation.Lane]*DiscoverySlot, len(c.discovery[cr]))
	for k, v := range c.discovery[cr] {
		lanes[k] = v
	}
	probes := make(map[observation.ProbeKey]*ProbeSlot, len(c.probe[cr]))
	for k, v := range c.probe[cr] {
		probes[k] = v
	}
	meta, rds := c.metadata[cr], c.rds[cr]
	c.mu.Unlock()

	view := View{Discovery: map[observation.Lane]observation.Discovery{}, Probes: map[observation.ProbeKey]observation.Probe{}}
	for lane, s := range lanes {
		view.Discovery[lane] = cloneDiscovery(s.v.Load())
	}
	for key, s := range probes {
		view.Probes[key] = cloneProbe(s.v.Load())
	}
	if meta != nil {
		m := *meta.v.Load()
		m.Support = cloneMap(m.Support)
		view.Metadata = &m
	}
	if rds != nil {
		r := cloneRDS(rds.v.Load())
		view.RDS = &r
	}
	return view
}

// ─── slot ────────────────────────────────────────────────────────────────────

// DiscoverySlot 은 lane 하나의 discovery 값이다. pg.DiscoverySink 를 만족한다. 쓰는 주체는 그 lane 의 worker 하나다.
type DiscoverySlot struct {
	v   atomic.Pointer[observation.Discovery]
	gen int64
}

// Begin 은 시작 시각만 바꾼 새 값을 게시한다.
func (s *DiscoverySlot) Begin(startedAt time.Time) {
	d := cloneDiscovery(s.v.Load())
	d.LatestAttempt.StartedAt = startedAt
	s.v.Store(&d)
}

// Put 은 회차 결과를 누적한다. 실패는 LatestAttempt 만 바꾸고 Current·Start·Missing 을 지킨다.
// 성공은 generation 번호를 올리고, 직전 성공과 member 를 비교해 연속 부재를 갱신하고, Current 를 통째로 바꾼다.
// Start 는 비어 있고 이번 회차가 member IP 좌표까지 완성했을 때 한 번만 채운다.
func (s *DiscoverySlot) Put(round pg.DiscoveryRound) {
	d := cloneDiscovery(s.v.Load())
	d.LatestAttempt = round.Attempt
	if round.Success != nil {
		s.gen++
		next := &observation.Generation{
			Number: s.gen, Topology: round.Success.Topology, From: round.Success.From,
			ObservedAt: round.Attempt.ObservedAt, MemberIPs: round.Success.MemberIPs,
		}
		d.Missing = accumulateMissing(d.Missing, d.Current, next, round.Attempt.ObservedAt)
		d.Current = next
		if d.Start == nil && complete(next) {
			start := cloneGeneration(next)
			d.Start = &start
		}
	}
	s.v.Store(&d)
}

// Value 는 현재 값의 사본이다. Coordinator 가 generation 을 투영할 때 쓴다.
func (s *DiscoverySlot) Value() observation.Discovery { return cloneDiscovery(s.v.Load()) }

// complete 는 topology 의 모든 endpoint 가 같은 회차에서 resolve 됐는지다. normal mode(IP 없음)는 false.
func complete(g *observation.Generation) bool {
	if g.MemberIPs == nil {
		return false
	}
	for _, host := range g.Topology.Endpoints {
		ip, ok := g.MemberIPs[host]
		if !ok || ip.Address == "" {
			return false
		}
	}
	return true
}

// accumulateMissing 은 직전 성공의 member 중 이번 성공에 없는 것의 연속 부재를 센다. 다시 나타나면 지운다.
func accumulateMissing(prev map[string]observation.Missing, before, now *observation.Generation, at time.Time) map[string]observation.Missing {
	out := map[string]observation.Missing{}
	present := map[string]bool{}
	for _, r := range now.Topology.Rows {
		present[r.ServerID] = true
	}
	// 이미 부재 중인 member: 계속 없으면 Count++, 다시 보이면 삭제
	for id, m := range prev {
		if !present[id] {
			m.Count++
			out[id] = m
		}
	}
	// 직전 성공에는 있었는데 이번에 처음 사라진 member
	if before != nil {
		for _, r := range before.Topology.Rows {
			if !present[r.ServerID] {
				if _, already := out[r.ServerID]; !already {
					out[r.ServerID] = observation.Missing{Count: 1, Since: at}
				}
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ProbeSlot 은 좌표 하나의 probe 값이다. pg.ProbeSink 를 만족한다.
type ProbeSlot struct {
	v atomic.Pointer[observation.Probe]
}

// Begin 은 StartedAt 만 바꾼다.
func (s *ProbeSlot) Begin(startedAt time.Time) {
	p := cloneProbe(s.v.Load())
	p.StartedAt = startedAt
	s.v.Store(&p)
}

// Put 은 완료 결과 하나를 Edge 에 더하고 Level 을 갱신하며 EdgeWindow 보다 오래된 Edge 를 버린다.
func (s *ProbeSlot) Put(r observation.ProbeResult) {
	p := cloneProbe(s.v.Load())
	p.ObservedAt = r.ObservedAt
	last := r
	p.Last = &last
	if p.Level.Count > 0 && p.Level.Reachable == r.Reachable {
		p.Level.Count++
	} else {
		p.Level = observation.Level{Reachable: r.Reachable, Count: 1, Since: r.ObservedAt}
	}
	p.Edges = append(p.Edges, r)
	cut := r.ObservedAt.Add(-observation.EdgeWindow)
	i := 0
	for i < len(p.Edges) && p.Edges[i].ObservedAt.Before(cut) {
		i++
	}
	p.Edges = append([]observation.ProbeResult(nil), p.Edges[i:]...)
	s.v.Store(&p)
}

// Value 는 현재 값의 사본이다.
func (s *ProbeSlot) Value() observation.Probe { return cloneProbe(s.v.Load()) }

// MetadataSlot 은 CR 의 metadata 값이다. pg.MetadataSink 를 만족한다.
type MetadataSlot struct {
	v atomic.Pointer[observation.Metadata]
}

func (s *MetadataSlot) Begin(startedAt time.Time) {
	m := *s.v.Load()
	m.Support = cloneMap(m.Support)
	m.StartedAt = startedAt
	s.v.Store(&m)
}

// Put 은 worker 가 만든 완료 값을 통째로 게시한다.
func (s *MetadataSlot) Put(m observation.Metadata) {
	m.Support = cloneMap(m.Support)
	s.v.Store(&m)
}

// RDSSlot 은 CR 의 RDS 값이다. 성공이면 LatestAttempt 와 LastSuccess 를 함께 바꾸고, 실패면 LatestAttempt 만 바꾼다.
type RDSSlot struct {
	v atomic.Pointer[observation.RDS]
}

func (s *RDSSlot) put(round observation.RDSRound) {
	r := cloneRDS(s.v.Load())
	r.LatestAttempt = cloneRound(round)
	if round.Err == "" {
		ok := cloneRound(round)
		r.LastSuccess = &ok
	}
	s.v.Store(&r)
}

// ─── 깊은 복사 ───────────────────────────────────────────────────────────────

func cloneMap[K comparable, V any](m map[K]V) map[K]V {
	if m == nil {
		return nil
	}
	out := make(map[K]V, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneSlice[T any](s []T) []T {
	if s == nil {
		return nil
	}
	return append([]T(nil), s...)
}

func cloneGeneration(g *observation.Generation) observation.Generation {
	out := *g
	out.Topology.Readers = cloneSlice(g.Topology.Readers)
	out.Topology.Rows = cloneSlice(g.Topology.Rows)
	out.Topology.Endpoints = cloneMap(g.Topology.Endpoints)
	out.MemberIPs = cloneMap(g.MemberIPs)
	return out
}

func cloneDiscovery(d *observation.Discovery) observation.Discovery {
	out := *d
	if d.Start != nil {
		s := cloneGeneration(d.Start)
		out.Start = &s
	}
	if d.Current != nil {
		c := cloneGeneration(d.Current)
		out.Current = &c
	}
	out.Missing = cloneMap(d.Missing)
	return out
}

func cloneProbe(p *observation.Probe) observation.Probe {
	out := *p
	if p.Last != nil {
		l := *p.Last
		out.Last = &l
	}
	out.Edges = cloneSlice(p.Edges)
	return out
}

func cloneRound(r observation.RDSRound) observation.RDSRound {
	out := r
	if r.Cluster != nil {
		c := *r.Cluster
		c.Members = cloneSlice(r.Cluster.Members)
		out.Cluster = &c
	}
	out.Instances = cloneSlice(r.Instances)
	out.BlueGreen.Tasks = cloneSlice(r.BlueGreen.Tasks)
	out.BlueGreen.Relations = cloneSlice(r.BlueGreen.Relations)
	out.BlueGreen.TargetInstances = cloneSlice(r.BlueGreen.TargetInstances)
	return out
}

func cloneRDS(r *observation.RDS) observation.RDS {
	out := observation.RDS{LatestAttempt: cloneRound(r.LatestAttempt)}
	if r.LastSuccess != nil {
		s := cloneRound(*r.LastSuccess)
		out.LastSuccess = &s
	}
	return out
}
