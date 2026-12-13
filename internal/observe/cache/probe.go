package cache

import "github.com/case-88/pgbouncer-aurora-operator/internal/observation"

// Put 은 완료된 probe 결과를 반영한다. 첫 결과는 Level.Count == 0 으로 구분한다.
func (s *ProbeSlot) Put(r observation.ProbeResult) {
	p := s.load()
	p.ObservedAt = r.ObservedAt
	last := r
	p.Last = &last
	if p.Level.Count > 0 && p.Level.Reachable == r.Reachable {
		p.Level.Count++
	} else {
		p.Level = observation.Level{Reachable: r.Reachable, Count: 1, Since: r.ObservedAt}
	}
	p.Edges = nextEdges(p.Edges, r)
	s.v.Store(&p)
}

// nextEdges 는 창 밖 표본을 버리고 r 을 반영한 Edges 다. 저장된 slice 는 다른 goroutine 이 복사하고 있을 수 있어
// 고치지 않는다 — 바꿀 때는 새 slice 를 만든다.
//
// 남기는 것은 쓰기 상태(ReadOnly 또는 InRecovery)가 이어진 구간마다 마지막 표본 하나다. 응답하지 못한 표본은
// 쓰기 상태를 말하지 않으므로 넣지 않는다. 구간이 창과 겹치면 그 마지막 표본이 창 안에 있으므로, 이웃한 두 표본의
// 쓰기 상태가 다른 곳이 곧 창 안에서 바뀐 곳이다 — 완료 표본 전부를 담았을 때와 같은 답이다.
func nextEdges(edges []observation.ProbeResult, r observation.ProbeResult) []observation.ProbeResult {
	cut := r.ObservedAt.Add(-observation.EdgeWindow)
	i := 0
	for i < len(edges) && edges[i].ObservedAt.Before(cut) {
		i++
	}
	kept := edges[i:] // 앞을 자르기만 한 slice 는 저장된 배열을 고치지 않는다
	if !r.Reachable {
		return kept
	}
	n := len(kept)
	if n >= 1 && writeLocked(kept[n-1]) == writeLocked(r) {
		out := make([]observation.ProbeResult, n)
		copy(out, kept)
		out[n-1] = r // 같은 구간의 마지막 표본을 바꾼다
		return out
	}
	out := make([]observation.ProbeResult, n+1)
	copy(out, kept)
	out[n] = r
	return out
}

func writeLocked(r observation.ProbeResult) bool { return r.ReadOnly || r.InRecovery }
