package cache

import "github.com/case-88/pgbouncer-aurora-operator/internal/observation"

// Put 은 완료된 probe 결과를 반영한다. 첫 결과는 Level.Count == 0 으로 구분한다.
func (s *ProbeSlot) Put(r observation.ProbeResult) {
	p := s.Value()
	p.ObservedAt = r.ObservedAt
	last := r
	p.Last = &last
	if p.Level.Count > 0 && p.Level.Reachable == r.Reachable {
		p.Level.Count++
	} else {
		p.Level = observation.Level{Reachable: r.Reachable, Count: 1, Since: r.ObservedAt}
	}
	cut := r.ObservedAt.Add(-observation.EdgeWindow)
	i := 0
	for i < len(p.Edges) && p.Edges[i].ObservedAt.Before(cut) {
		i++
	}
	p.Edges = append(p.Edges[i:], r)
	s.v.Store(&p)
}
