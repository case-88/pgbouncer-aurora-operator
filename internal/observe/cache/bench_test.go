package cache

import (
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// fastEvery 는 활성 cursor 동안의 monitor 주기다. 60초 창에 표본 600개가 든다.
const fastEvery = 100 * time.Millisecond

func filledProbe(s *ProbeSlot) time.Time {
	at := t0
	for i := 0; i < int(observation.EdgeWindow/fastEvery); i++ {
		s.Begin(at)
		s.Put(observation.ProbeResult{StartedAt: at, ObservedAt: at, Reachable: true})
		at = at.Add(fastEvery)
	}
	return at
}

// BenchmarkProbeRound 는 창이 가득 찬 좌표 하나의 monitor 회차(Begin + Put) 비용이다.
func BenchmarkProbeRound(b *testing.B) {
	s := &ProbeSlot{}
	at := filledProbe(s)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Begin(at)
		s.Put(observation.ProbeResult{StartedAt: at, ObservedAt: at, Reachable: true})
		at = at.Add(fastEvery)
	}
}

// BenchmarkLoadProbes 는 창이 가득 찬 좌표 12개를 가진 CR 한 tick 의 Load 비용이다.
func BenchmarkLoadProbes(b *testing.B) {
	c := New()
	cr := observation.CRKey{Namespace: "db", Name: "orders"}
	for i := 0; i < 12; i++ {
		key := observation.ProbeKey{Lane: observation.LaneSource, Member: string(rune('a' + i))}
		filledProbe(c.EnsureProbe(cr, key, key.Member))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = c.Load(cr)
	}
}
