package observe

import (
	"context"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// sameLaneTarget 은 slot 을 이어 써도 되는지다. Mode·Every 와 되살린 StartGeneration 은 비교하지 않는다.
func sameLaneTarget(l *laneWorker, spec observation.DiscoverySpec, cred observation.Credentials, db, tl string) bool {
	a, b := l.spec, spec
	a.Every, b.Every = 0, 0
	a.Mode, b.Mode = "", ""
	a.StartGeneration, b.StartGeneration = nil, nil
	return a == b && l.cred == cred && l.db == db && l.tl == tl
}

// syncDiscovery 는 source lane 하나를 plan 에 맞춘다. 없어진 것을 먼저 끝내고 새 것을 시작한다.
func (c *Coordinator) syncDiscovery(ctx context.Context) {
	p := c.plan
	lane := observation.LaneSource
	want := p.Source.Writer.Host != ""
	cur := c.discovery[lane]
	if cur != nil {
		switch {
		case want && cur.spec.Every == p.Source.Every && cur.spec.Mode == p.Source.Mode &&
			sameLaneTarget(cur, p.Source, p.Credentials, p.Database, p.SSLMode):
			return
		case want && sameLaneTarget(cur, p.Source, p.Credentials, p.Database, p.SSLMode):
			// Mode·Every 만 바뀌었다. worker 만 다시 띄우고 Start 와 부재 누적이 든 slot 은 지킨다.
			cur.runner.Stop()
			cur.spec.Every, cur.spec.Mode = p.Source.Every, p.Source.Mode
			cur.runner = c.startDiscovery(ctx, cur)
			return
		default:
			cur.runner.Stop()
			c.cache.DeleteDiscovery(c.cr, lane)
			delete(c.discovery, lane)
		}
	}
	if !want {
		return
	}
	l := &laneWorker{spec: p.Source, cred: p.Credentials, db: p.Database, tl: p.SSLMode}
	l.slot = c.cache.EnsureDiscovery(c.cr, lane, p.Source.DeploymentIdentifier, p.Source.StartGeneration)
	l.runner = c.startDiscovery(ctx, l)
	c.discovery[lane] = l
}

func (c *Coordinator) startDiscovery(ctx context.Context, l *laneWorker) *pg.Runner {
	w := pg.NewDiscoveryWorker(l.spec, l.db, l.tl, l.cred, c.deps, wakingSink{slot: l.slot, c: c})
	return pg.Start(ctx, w.Run)
}

// syncMonitors 는 Project 결과와 실행 중 monitor 를 맞춘다.
// 연결 대상·기대 신원이 바뀐 좌표는 slot 을 초기화하고, 주기만 바뀐 좌표는 slot 을 지킨다.
func (c *Coordinator) syncMonitors(ctx context.Context) {
	var source *observation.Discovery
	if l := c.discovery[observation.LaneSource]; l != nil {
		d := l.slot.Value()
		source = &d
	}
	want := Project(*c.plan, source, nil, c.deps.Clock.Now())

	for key, m := range c.monitors {
		sub, ok := want[key]
		if ok && m.sub.SameDial(sub) {
			continue
		}
		m.runner.Stop()
		c.cache.DeleteProbe(c.cr, key)
		delete(c.monitors, key)
	}
	for key, sub := range want {
		if m, ok := c.monitors[key]; ok {
			if m.sub.Every != sub.Every {
				m.runner.Stop()
				m.sub = sub
				m.runner = c.startMonitor(ctx, m)
			}
			continue
		}
		m := &monitorWorker{sub: sub, slot: c.cache.EnsureProbe(c.cr, key, sub.ExpectedIdentity)}
		m.runner = c.startMonitor(ctx, m)
		c.monitors[key] = m
	}
}

func (c *Coordinator) startMonitor(ctx context.Context, m *monitorWorker) *pg.Runner {
	return pg.Start(ctx, pg.NewMonitorWorker(m.sub, c.deps, m.slot).Run)
}
