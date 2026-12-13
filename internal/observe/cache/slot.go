package cache

import (
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// EdgeWindow 는 probe 결과를 Edges 에 남기는 시간 창이다. 개수가 아니라 시간 상한이다.
const EdgeWindow = 60 * time.Second

// DiscoverySlot 은 lane 하나의 값이다. pg.DiscoverySink 를 만족한다.
type DiscoverySlot struct {
	v   atomic.Pointer[observation.Discovery]
	gen int64 // 성공 회차마다 는다. 쓰는 goroutine 이 하나라 원자 연산이 필요 없다
}

// Begin 은 회차 시작 시각만 바꾼 사본으로 교체한다.
func (s *DiscoverySlot) Begin(startedAt time.Time) {
	d := s.Value()
	d.LatestAttempt.StartedAt = startedAt
	s.v.Store(&d)
}

// Value 는 현재 값의 깊은 사본이다.
func (s *DiscoverySlot) Value() observation.Discovery {
	if p := s.v.Load(); p != nil {
		return cloneDiscovery(*p)
	}
	return observation.Discovery{}
}

// ProbeSlot 은 좌표 하나의 값이다. pg.ProbeSink 를 만족한다.
type ProbeSlot struct {
	v atomic.Pointer[observation.Probe]
}

// Begin 은 회차 시작 시각만 바꾼 사본으로 교체한다.
func (s *ProbeSlot) Begin(startedAt time.Time) {
	p := s.Value()
	p.StartedAt = startedAt
	s.v.Store(&p)
}

// Value 는 현재 값의 깊은 사본이다.
func (s *ProbeSlot) Value() observation.Probe {
	if p := s.v.Load(); p != nil {
		return cloneProbe(*p)
	}
	return observation.Probe{}
}

func cloneDiscovery(d observation.Discovery) observation.Discovery {
	d.Start = cloneGeneration(d.Start)
	d.Current = cloneGeneration(d.Current)
	d.Missing = maps.Clone(d.Missing)
	return d
}

func cloneGeneration(g *observation.Generation) *observation.Generation {
	if g == nil {
		return nil
	}
	c := *g
	c.Topology.Readers = slices.Clone(g.Topology.Readers)
	c.Topology.Endpoints = maps.Clone(g.Topology.Endpoints)
	c.Topology.Rows = slices.Clone(g.Topology.Rows)
	c.MemberIPs = maps.Clone(g.MemberIPs)
	return &c
}

func cloneProbe(p observation.Probe) observation.Probe {
	if p.Last != nil {
		last := *p.Last
		p.Last = &last
	}
	p.Edges = slices.Clone(p.Edges)
	return p
}
