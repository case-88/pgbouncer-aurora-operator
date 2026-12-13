package cache

import (
	"sync"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Cache 는 전역 캐시다. CR 은 캐시 본체의 field 가 아니라 모든 key 에 들어간다.
// mu 는 slot 을 담은 map 만 지킨다. slot 안의 값은 원자 교체가 지킨다.
type Cache struct {
	mu        sync.Mutex
	discovery map[observation.CRKey]map[observation.Lane]*DiscoverySlot
	probe     map[observation.CRKey]map[observation.ProbeKey]*ProbeSlot
	rds       map[observation.CRKey]*RDSSlot
	metadata  map[observation.CRKey]*MetadataSlot
}

// New 는 빈 캐시를 만든다.
func New() *Cache {
	return &Cache{
		discovery: map[observation.CRKey]map[observation.Lane]*DiscoverySlot{},
		probe:     map[observation.CRKey]map[observation.ProbeKey]*ProbeSlot{},
		rds:       map[observation.CRKey]*RDSSlot{},
		metadata:  map[observation.CRKey]*MetadataSlot{},
	}
}

// EnsureDiscovery 는 lane slot 을 돌려준다. 없을 때만 만들고, 그때 start 를 깊이 복사해 Start 로 심는다.
// 되살린 Start 는 Source=cached 이고 원래 시각을 유지한다. 성공 번호는 start.Number 부터 잇는다.
// 이미 있는 slot 이면 인자를 쓰지 않는다 — 신원이 바뀌었다면 Coordinator 가 먼저 Delete 한다.
func (c *Cache) EnsureDiscovery(cr observation.CRKey, lane observation.Lane, deploymentIdentifier string, start *observation.Generation) *DiscoverySlot {
	c.mu.Lock()
	defer c.mu.Unlock()
	lanes := c.discovery[cr]
	if lanes == nil {
		lanes = map[observation.Lane]*DiscoverySlot{}
		c.discovery[cr] = lanes
	}
	if s, ok := lanes[lane]; ok {
		return s
	}
	s := &DiscoverySlot{}
	d := observation.Discovery{Lane: lane, DeploymentIdentifier: deploymentIdentifier}
	if start != nil {
		d.Start = start.Clone()
		d.Start.Source = observation.GenerationCached
		s.gen = start.Number
	}
	s.v.Store(&d)
	lanes[lane] = s
	return s
}

// DeleteDiscovery 는 lane slot 을 지운다. 그 slot 을 쓰던 worker 의 Stop 이 반환된 뒤에만 부른다.
func (c *Cache) DeleteDiscovery(cr observation.CRKey, lane observation.Lane) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.discovery[cr], lane)
	if len(c.discovery[cr]) == 0 {
		delete(c.discovery, cr)
	}
}

// EnsureProbe 는 좌표 slot 을 돌려준다. 없을 때만 만든다.
func (c *Cache) EnsureProbe(cr observation.CRKey, key observation.ProbeKey, expectedIdentity string) *ProbeSlot {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := c.probe[cr]
	if keys == nil {
		keys = map[observation.ProbeKey]*ProbeSlot{}
		c.probe[cr] = keys
	}
	if s, ok := keys[key]; ok {
		return s
	}
	s := &ProbeSlot{}
	s.v.Store(&observation.Probe{Key: key, ExpectedIdentity: expectedIdentity})
	keys[key] = s
	return s
}

// DeleteProbe 는 좌표 slot 을 지운다. 그 slot 을 쓰던 worker 의 Stop 이 반환된 뒤에만 부른다.
func (c *Cache) DeleteProbe(cr observation.CRKey, key observation.ProbeKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.probe[cr], key)
	if len(c.probe[cr]) == 0 {
		delete(c.probe, cr)
	}
}

// DeleteCR 은 그 CR 의 항목을 모두 지운다.
func (c *Cache) DeleteCR(cr observation.CRKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.discovery, cr)
	delete(c.probe, cr)
	delete(c.rds, cr)
	delete(c.metadata, cr)
}
