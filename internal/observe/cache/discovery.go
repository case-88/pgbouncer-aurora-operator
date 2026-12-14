package cache

import (
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// Put 은 완료된 회차를 반영한다. 실패 회차는 LatestAttempt 만 바꾸고 Current·Start·Missing 을 지킨다.
// 시각은 결과의 ObservedAt 을 그대로 쓴다. cache 는 시계를 보지 않는다.
func (s *DiscoverySlot) Put(round pg.DiscoveryRound) {
	d := s.load()
	d.LatestAttempt = round.Attempt
	if round.Success == nil {
		s.v.Store(&d)
		return
	}
	s.gen++
	// round 는 worker 가 넘긴 뒤 다시 만지지 않고, 저장한 generation 도 고치지 않으므로 그대로 담는다.
	next := &observation.Generation{
		Number:     s.gen,
		Topology:   round.Success.Topology,
		From:       round.Success.From,
		ObservedAt: round.Attempt.ObservedAt,
		MemberIPs:  round.Success.MemberIPs,
		Source:     observation.GenerationLive,
	}
	d.Missing = accumulateMissing(d.Missing, d.Current, next)
	d.Current = next
	if d.Start == nil && complete(next) {
		d.Start = next // 같은 불변 값을 가리킨다. 밖으로 나갈 때 Value 가 따로 복사한다
	}
	s.v.Store(&d)
}

// accumulateMissing 은 직전 성공과 이번 성공의 Rows ServerID 만 비교한다.
func accumulateMissing(prev map[string]observation.Missing, cur, next *observation.Generation) map[string]observation.Missing {
	seen := make(map[string]bool, len(next.Topology.Rows))
	for _, r := range next.Topology.Rows {
		seen[r.ServerID] = true
	}
	out := make(map[string]observation.Missing, len(prev))
	for id, m := range prev {
		if !seen[id] {
			m.Count++
			out[id] = m
		}
	}
	if cur != nil {
		for _, r := range cur.Topology.Rows {
			if _, already := out[r.ServerID]; !seen[r.ServerID] && !already {
				out[r.ServerID] = observation.Missing{Count: 1, Since: next.ObservedAt}
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// complete 는 member 가 하나 이상 있고 그 전부가 이름과 같은 회차 IP 를 가졌는지다.
func complete(g *observation.Generation) bool {
	if g.MemberIPs == nil || len(g.Topology.Rows) == 0 {
		return false
	}
	for _, r := range g.Topology.Rows {
		host, ok := g.Topology.Endpoints[r.ServerID]
		if !ok || g.MemberIPs[host].Address == "" {
			return false
		}
	}
	return true
}
