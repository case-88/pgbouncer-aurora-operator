package cache

import (
	"sync/atomic"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// RDSSlot 은 CR 하나의 RDS 값이다. 공개 Put 이 없다 — 중앙 worker 는 Cache.Put 을 부르고 Cache 가 이 slot 을 채운다.
type RDSSlot struct {
	v atomic.Pointer[observation.RDS]
}

// Value 는 깊은 사본이다.
func (s *RDSSlot) Value() observation.RDS {
	if p := s.v.Load(); p != nil {
		return p.Clone()
	}
	return observation.RDS{}
}

// Put 은 rds.Sink 다. LatestAttempt 는 언제나, LastSuccess 는 Outcome==RDSSuccess 일 때만 바꾼다.
// 실패·생략 회차는 직전 성공을 지우지 않는다(§5.9). 쓰는 쪽은 중앙 worker 하나라 읽고-바꾸고-교체가 경합하지 않는다.
func (c *Cache) Put(cr observation.CRKey, round observation.RDSRound) {
	c.mu.Lock()
	s, ok := c.rds[cr]
	if !ok {
		s = &RDSSlot{}
		c.rds[cr] = s
	}
	c.mu.Unlock()

	next := observation.RDS{LatestAttempt: round.Clone()}
	if prev := s.v.Load(); prev != nil {
		next.LastSuccess = prev.LastSuccess // 바꾸지 않는 값은 같은 불변 사본을 잇는다
	}
	if round.Outcome == observation.RDSSuccess {
		last := round.Clone()
		next.LastSuccess = &last
	}
	s.v.Store(&next)
}
