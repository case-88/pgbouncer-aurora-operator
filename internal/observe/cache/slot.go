package cache

import (
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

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
	d.Start = d.Start.Clone()
	d.Current = d.Current.Clone()
	d.Missing = maps.Clone(d.Missing)
	return d
}

func cloneProbe(p observation.Probe) observation.Probe {
	if p.Last != nil {
		last := *p.Last
		p.Last = &last
	}
	p.Edges = slices.Clone(p.Edges)
	return p
}
