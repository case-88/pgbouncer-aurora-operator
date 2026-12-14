package observe

import (
	"context"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// sameLaneTarget 은 slot 을 이어 써도 되는지다. Mode·Every 와 되살린 StartGeneration 은 비교하지 않는다.
// 배포 ID 는 "" 와 실제 ID 사이에서만 바뀌었으면 같은 lane 으로 본다 — 평상시↔준비 전환은 같은 cluster 를 계속
// 보는 것이고, 평상시 slot 에는 다른 배포의 기준(Start)이 없다. 실제 ID 끼리 바뀌면 다른 배포라 이어 붙이지 않는다.
func sameLaneTarget(l *laneWorker, spec observation.DiscoverySpec, cred observation.Credentials, db, tl string) bool {
	a, b := l.spec, spec
	a.Every, b.Every = 0, 0
	a.Mode, b.Mode = "", ""
	a.StartGeneration, b.StartGeneration = nil, nil
	if a.DeploymentIdentifier == "" || b.DeploymentIdentifier == "" {
		a.DeploymentIdentifier, b.DeploymentIdentifier = "", ""
	}
	return a == b && l.cred == cred && l.db == db && l.tl == tl
}

// syncDiscovery 는 lane 들을 plan 에 맞춘다(§5.10 diff). 없어진 lane 을 먼저 끝내고 새 lane 을 시작한다 —
// target lane 이 사라지는 tick 에 두 worker 가 같은 slot 을 겹쳐 쓰지 않게 하는 순서다.
func (c *Coordinator) syncDiscovery(ctx context.Context) {
	p := c.plan
	want := map[observation.Lane]observation.DiscoverySpec{}
	if p.Source.Writer.Host != "" {
		want[observation.LaneSource] = p.Source
	}
	if p.Target != nil {
		want[observation.LaneTarget] = *p.Target
	}
	for lane, cur := range c.discovery {
		spec, ok := want[lane]
		if ok && sameLaneTarget(cur, spec, p.Credentials, p.Database, p.SSLMode) {
			continue
		}
		cur.runner.Stop()
		c.cache.DeleteDiscovery(c.cr, lane)
		delete(c.discovery, lane)
	}
	for lane, spec := range want {
		if cur := c.discovery[lane]; cur != nil {
			rebase := cur.spec.DeploymentIdentifier != spec.DeploymentIdentifier
			if !rebase && cur.spec.Every == spec.Every && cur.spec.Mode == spec.Mode {
				continue
			}
			// Mode·Every 나 배포 ID 의 붙고 떨어짐만 바뀌었다. worker 만 다시 띄우고 Current 와 부재 누적이 든 slot 은
			// 지킨다. 배포 ID 가 바뀌면 멈춘 사이에 Start 를 plan 의 기준으로 바꾼다(평상시로 돌아가면 nil).
			cur.runner.Stop()
			if rebase {
				cur.slot.Rebase(spec.DeploymentIdentifier, spec.StartGeneration)
			}
			cur.spec = spec
			cur.runner = c.startDiscovery(ctx, cur)
			continue
		}
		l := &laneWorker{spec: spec, cred: p.Credentials, db: p.Database, tl: p.SSLMode}
		l.slot = c.cache.EnsureDiscovery(c.cr, lane, spec.DeploymentIdentifier, spec.StartGeneration)
		l.runner = c.startDiscovery(ctx, l)
		c.discovery[lane] = l
	}
}

// syncMetadata 는 metadata worker 하나를 plan 에 맞춘다. slot 은 누적이 없어 재시작에도 지우지 않는다.
func (c *Coordinator) syncMetadata(ctx context.Context) {
	p := c.plan
	if p.Metadata == nil {
		if c.metadata != nil {
			c.metadata.runner.Stop()
			c.cache.DeleteMetadata(c.cr)
			c.metadata = nil
		}
		return
	}
	want := metaWorker{spec: cloneMeta(*p.Metadata), cred: p.Credentials, db: p.Database, tl: p.SSLMode}
	if m := c.metadata; m != nil {
		if sameMeta(m, &want) {
			return
		}
		m.runner.Stop()
	}
	want.slot = c.cache.EnsureMetadata(c.cr)
	// target 이 있으면 Blue/Green 관측이다(평상시 metadata 는 source writer 만 본다). Target 유무가 바뀌면 sameMeta 가
	// 재시작시키므로 mode 도 함께 바뀐다.
	tl := want.tl
	if want.spec.Target != nil {
		tl = BlueGreenSSLMode(tl)
	}
	w := pg.NewMetadataWorker(want.spec, want.db, tl, want.cred, c.deps, want.slot)
	want.runner = pg.Start(ctx, w.Run)
	c.metadata = &want
}

func sameMeta(a, b *metaWorker) bool {
	if a.spec.Function != b.spec.Function || a.spec.Every != b.spec.Every || a.spec.Source != b.spec.Source ||
		(a.spec.Target == nil) != (b.spec.Target == nil) || a.cred != b.cred || a.db != b.db || a.tl != b.tl {
		return false
	}
	return a.spec.Target == nil || *a.spec.Target == *b.spec.Target
}

func cloneMeta(m observation.MetadataSpec) observation.MetadataSpec {
	if m.Target != nil {
		t := *m.Target
		m.Target = &t
	}
	return m
}

func (c *Coordinator) startDiscovery(ctx context.Context, l *laneWorker) *pg.Runner {
	// l.tl 은 plan 값 그대로 둔다(sameLaneTarget 비교). 배포 ID 가 붙은 lane 은 Blue/Green 관측이라 내린 값으로 연결한다.
	// ""↔ID 전환은 rebase 경로가 worker 를 다시 띄우므로 mode 도 함께 바뀐다.
	tl := l.tl
	if l.spec.DeploymentIdentifier != "" {
		tl = BlueGreenSSLMode(tl)
	}
	w := pg.NewDiscoveryWorker(l.spec, l.db, tl, l.cred, c.deps, wakingSink{slot: l.slot, c: c})
	return pg.Start(ctx, w.Run)
}

// syncMonitors 는 Project 결과와 실행 중 monitor 를 맞춘다.
// 연결 대상·기대 신원이 바뀐 좌표는 slot 을 초기화하고, 주기만 바뀐 좌표는 slot 을 지킨다.
func (c *Coordinator) syncMonitors(ctx context.Context) {
	lane := func(l observation.Lane) *observation.Discovery {
		if w := c.discovery[l]; w != nil {
			d := w.slot.Value()
			return &d
		}
		return nil
	}
	want := Project(*c.plan, lane(observation.LaneSource), lane(observation.LaneTarget), c.deps.Clock.Now())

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
