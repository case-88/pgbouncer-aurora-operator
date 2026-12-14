package cache

import (
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// 저장한 값은 교체 뒤 고치지 않는다. 그래서 쓰는 쪽(Begin·Put·Rebase)은 얕은 사본에서 바꾼 field 만 새로 만들고,
// 깊은 사본은 값이 slot 밖으로 나가는 Value 한 곳에서만 만든다.

// DiscoverySlot 은 lane 하나의 값이다. pg.DiscoverySink 를 만족한다.
type DiscoverySlot struct {
	v   atomic.Pointer[observation.Discovery]
	gen int64 // 성공 회차마다 는다. 쓰는 goroutine 이 하나라 원자 연산이 필요 없다
}

// Begin 은 회차 시작 시각만 바꾼 사본으로 교체한다.
func (s *DiscoverySlot) Begin(startedAt time.Time) {
	d := s.load()
	d.LatestAttempt.StartedAt = startedAt
	s.v.Store(&d)
}

// Rebase 는 평상시↔준비 전환에서 slot 을 이어 쓸 때 배포 ID 와 Start 만 바꾼다. Current·Missing·번호는 지킨다.
// 그 slot 의 worker 가 멈춘 동안에만 부른다 — 쓰는 goroutine 이 하나라는 전제를 Coordinator 가 지킨다.
func (s *DiscoverySlot) Rebase(deploymentIdentifier string, start *observation.Generation) {
	d := s.load()
	d.DeploymentIdentifier = deploymentIdentifier
	d.Start = s.seedStart(start)
	s.v.Store(&d)
}

// seedStart 는 plan 이 되살린 Start 를 cached 사본으로 만든다. 다음 성공 번호가 그 번호 뒤에서 이어지게 한다.
func (s *DiscoverySlot) seedStart(start *observation.Generation) *observation.Generation {
	if start == nil {
		return nil
	}
	c := start.Clone()
	c.Source = observation.GenerationCached
	s.gen = max(s.gen, start.Number)
	return c
}

// load 는 현재 값의 얕은 사본이다. 쓰는 쪽만 쓴다.
func (s *DiscoverySlot) load() observation.Discovery {
	if p := s.v.Load(); p != nil {
		return *p
	}
	return observation.Discovery{}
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
	p := s.load()
	p.StartedAt = startedAt
	s.v.Store(&p)
}

// load 는 현재 값의 얕은 사본이다. 쓰는 쪽만 쓴다.
func (s *ProbeSlot) load() observation.Probe {
	if p := s.v.Load(); p != nil {
		return *p
	}
	return observation.Probe{}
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
