package cache

import (
	"maps"
	"sync/atomic"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// MetadataSlot 은 CR 하나의 metadata 값이다. 누적이 없다 — worker 가 만든 완료 값을 통째로 바꿔 끼운다.
type MetadataSlot struct {
	v atomic.Pointer[observation.Metadata]
}

// Begin 은 StartedAt 만 바꾼다. 나머지는 직전 완료 값 그대로다.
func (s *MetadataSlot) Begin(startedAt time.Time) {
	next := observation.Metadata{}
	if p := s.v.Load(); p != nil {
		next = *p
	}
	next.StartedAt = startedAt
	s.v.Store(&next)
}

// Put 은 완료 값을 통째로 게시한다. Support map 은 복사한다.
func (s *MetadataSlot) Put(m observation.Metadata) {
	m.Support = maps.Clone(m.Support)
	s.v.Store(&m)
}

// Value 는 깊은 사본이다.
func (s *MetadataSlot) Value() observation.Metadata {
	p := s.v.Load()
	if p == nil {
		return observation.Metadata{}
	}
	m := *p
	m.Support = maps.Clone(p.Support)
	return m
}

// EnsureMetadata 는 CR 의 metadata slot 을 돌려준다. 없으면 만든다.
func (c *Cache) EnsureMetadata(cr observation.CRKey) *MetadataSlot {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.metadata[cr]
	if !ok {
		s = &MetadataSlot{}
		c.metadata[cr] = s
	}
	return s
}

// DeleteMetadata 는 metadata slot 을 지운다. 그 slot 을 쓰던 worker 의 Stop 이 반환된 뒤에만 부른다.
func (c *Cache) DeleteMetadata(cr observation.CRKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.metadata, cr)
}
