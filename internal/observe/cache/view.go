package cache

import "github.com/case-88/pgbouncer-aurora-operator/internal/observation"

// View 는 한 CR 의 관측 값을 tick 소유 공간으로 복사한 것이다.
type View struct {
	Discovery map[observation.Lane]observation.Discovery
	Probes    map[observation.ProbeKey]observation.Probe
	Metadata  *observation.Metadata // 그 CR 에 metadata slot 이 없으면 nil
	RDS       *observation.RDS      // 그 CR 에 RDS slot 이 없으면 nil
}

// Load 는 잠금 아래에서 slot 참조만 모으고, 잠금을 놓은 뒤 깊이 복사한다.
// 항목이 없어도 빈 map 을 돌려준다.
func (c *Cache) Load(cr observation.CRKey) View {
	c.mu.Lock()
	lanes := make(map[observation.Lane]*DiscoverySlot, len(c.discovery[cr]))
	for l, s := range c.discovery[cr] {
		lanes[l] = s
	}
	probes := make(map[observation.ProbeKey]*ProbeSlot, len(c.probe[cr]))
	for k, s := range c.probe[cr] {
		probes[k] = s
	}
	rds := c.rds[cr]
	meta := c.metadata[cr]
	c.mu.Unlock()

	v := View{
		Discovery: make(map[observation.Lane]observation.Discovery, len(lanes)),
		Probes:    make(map[observation.ProbeKey]observation.Probe, len(probes)),
	}
	for l, s := range lanes {
		v.Discovery[l] = s.Value()
	}
	for k, s := range probes {
		v.Probes[k] = s.Value()
	}
	if rds != nil {
		r := rds.Value()
		v.RDS = &r
	}
	if meta != nil {
		m := meta.Value()
		v.Metadata = &m
	}
	return v
}
