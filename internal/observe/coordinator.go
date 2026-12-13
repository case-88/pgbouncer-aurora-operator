// §5.10 · internal/observe · Coordinator
//
// CR 하나의 ObservationPlan 을 worker 집합으로 투영한다. 두 입력(status 커밋 뒤의 Sync, discovery 게시 알림)을 한 loop 에서
// 직렬로 처리하므로 worker map 을 여러 goroutine 이 바꾸지 않는다. 시나리오·writer·health 를 판단하지 않는다.
// 중앙 RDS worker 는 여기 속하지 않는다(D-10).
package observe

import (
	"context"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// Coordinator 는 CR 하나의 discovery(lane 별)·metadata·monitor(좌표별) worker 를 소유한다.
type Coordinator struct {
	cr    observation.CRKey
	cache *cache.Cache
	deps  pg.Deps

	mu      sync.Mutex
	pending *observation.ObservationPlan // Sync 가 둔 최신 plan. loop 가 가져간다
	wake    chan struct{}                // 용량 1. Sync 와 discovery 게시가 보낸다

	cancel context.CancelFunc
	done   chan struct{}

	// 아래는 loop goroutine 만 만진다.
	plan      *observation.ObservationPlan
	discovery map[observation.Lane]*laneWorker
	metadata  *metaWorker
	monitors  map[observation.ProbeKey]*monitorWorker
}

type laneWorker struct {
	spec   observation.DiscoverySpec
	cred   observation.Credentials
	db, tl string
	slot   *cache.DiscoverySlot
	runner *pg.Runner
}

type metaWorker struct {
	spec   observation.MetadataSpec
	cred   observation.Credentials
	db, tl string
	runner *pg.Runner
}

type monitorWorker struct {
	sub    pg.Subscription
	slot   *cache.ProbeSlot
	runner *pg.Runner
}

// New 는 아직 아무 worker 도 띄우지 않는다. Start 뒤 첫 Sync 가 띄운다.
func New(cr observation.CRKey, c *cache.Cache, deps pg.Deps) *Coordinator {
	return &Coordinator{
		cr: cr, cache: c, deps: deps,
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		discovery: map[observation.Lane]*laneWorker{},
		monitors:  map[observation.ProbeKey]*monitorWorker{},
	}
}

// Start 는 loop goroutine 을 띄운다. ctx 는 CR actor 의 수명이다.
func (c *Coordinator) Start(ctx context.Context) {
	ctx, c.cancel = context.WithCancel(ctx)
	go c.loop(ctx)
}

// Sync 는 status 커밋이 성공한 뒤 plan 을 넘긴다. 복사해 두고 loop 를 깨운다. 기다리지 않는다. 여러 번 오면 최신 것만 적용한다.
func (c *Coordinator) Sync(plan observation.ObservationPlan) {
	p := clonePlan(plan)
	c.mu.Lock()
	c.pending = &p
	c.mu.Unlock()
	c.signal()
}

// Stop 은 새 update 를 막고 모든 worker 를 동기로 끝낸 뒤 CR 의 discovery·probe·metadata cache 항목을 지우고 반환한다.
// RDS 항목은 runtime 이 rds.Unregister 뒤 cache.DeleteCR 로 지운다.
func (c *Coordinator) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
	<-c.done
}

func (c *Coordinator) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// loop 는 Sync 와 discovery 게시를 직렬로 처리한다.
func (c *Coordinator) loop(ctx context.Context) {
	defer close(c.done)
	defer c.teardown()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.wake:
		}
		c.mu.Lock()
		next := c.pending
		c.pending = nil
		c.mu.Unlock()
		if next != nil {
			c.plan = next
			c.syncDiscovery(ctx)
			c.syncMetadata(ctx)
		}
		if c.plan != nil {
			c.syncMonitors(ctx)
		}
	}
}

// teardown 은 loop 종료 뒤 worker 를 모두 끝내고 cache 항목을 지운다.
func (c *Coordinator) teardown() {
	for key, m := range c.monitors {
		m.runner.Stop()
		c.cache.DeleteProbe(c.cr, key)
		delete(c.monitors, key)
	}
	for lane, l := range c.discovery {
		l.runner.Stop()
		c.cache.DeleteDiscovery(c.cr, lane)
		delete(c.discovery, lane)
	}
	if c.metadata != nil {
		c.metadata.runner.Stop()
		c.cache.DeleteMetadata(c.cr)
		c.metadata = nil
	}
}

// ─── discovery ───────────────────────────────────────────────────────────────

// wakingSink 는 slot 에 쓴 뒤 Coordinator 를 깨운다. 결과가 여러 번 와도 알림은 줄 서지 않는다.
type wakingSink struct {
	slot *cache.DiscoverySlot
	c    *Coordinator
}

func (s wakingSink) Begin(at time.Time)      { s.slot.Begin(at) }
func (s wakingSink) Put(r pg.DiscoveryRound) { s.slot.Put(r); s.c.signal() }

// syncDiscovery 는 plan 의 lane 집합과 실행 중 lane 집합을 맞춘다.
//
//	연결 재료·deployment 가 같고 Mode·Every 만 다름 → 동기 종료 후 같은 slot 으로 재시작
//	연결 재료·deployment 가 다름                  → 동기 종료, slot 초기화 후 재시작
//	plan 에 없음                                  → 동기 종료 후 slot 삭제
func (c *Coordinator) syncDiscovery(ctx context.Context) {
	want := map[observation.Lane]observation.DiscoverySpec{observation.LaneSource: c.plan.Source}
	if c.plan.Target != nil {
		want[observation.LaneTarget] = *c.plan.Target
	}
	for lane, l := range c.discovery {
		spec, ok := want[lane]
		if !ok {
			l.runner.Stop()
			c.cache.DeleteDiscovery(c.cr, lane)
			delete(c.discovery, lane)
			continue
		}
		if l.spec == spec && l.cred == c.plan.Credentials && l.db == c.plan.Database && l.tl == c.plan.SSLMode {
			continue
		}
		l.runner.Stop()
		if !sameDiscoveryDial(l.spec, spec) || l.cred != c.plan.Credentials || l.db != c.plan.Database || l.tl != c.plan.SSLMode {
			c.cache.DeleteDiscovery(c.cr, lane)
		}
		delete(c.discovery, lane)
	}
	for lane, spec := range want {
		if _, running := c.discovery[lane]; running {
			continue
		}
		slot := c.cache.EnsureDiscovery(c.cr, lane, spec.DeploymentIdentifier)
		w := pg.NewDiscoveryWorker(spec, c.plan.Database, c.plan.SSLMode, c.plan.Credentials, c.deps, wakingSink{slot: slot, c: c})
		c.discovery[lane] = &laneWorker{spec: spec, cred: c.plan.Credentials, db: c.plan.Database, tl: c.plan.SSLMode, slot: slot, runner: pg.Start(ctx, w.Run)}
	}
}

// sameDiscoveryDial 은 endpoint·domain·deployment 가 같은지다. Mode·Every 는 보지 않는다.
func sameDiscoveryDial(a, b observation.DiscoverySpec) bool {
	return a.Lane == b.Lane && a.Writer == b.Writer && a.Reader == b.Reader && a.EndpointDomain == b.EndpointDomain && a.DeploymentIdentifier == b.DeploymentIdentifier
}

// ─── metadata ────────────────────────────────────────────────────────────────

// syncMetadata 는 plan.Metadata 유무와 내용에 맞춘다. 내용이 바뀌면 재시작한다. slot 은 하나라 초기화하지 않는다.
func (c *Coordinator) syncMetadata(ctx context.Context) {
	spec := c.plan.Metadata
	if c.metadata != nil {
		if spec != nil && sameMetadata(c.metadata.spec, *spec) && c.metadata.cred == c.plan.Credentials && c.metadata.db == c.plan.Database && c.metadata.tl == c.plan.SSLMode {
			return
		}
		c.metadata.runner.Stop()
		c.metadata = nil
		if spec == nil {
			c.cache.DeleteMetadata(c.cr)
			return
		}
	}
	if spec == nil {
		return
	}
	slot := c.cache.EnsureMetadata(c.cr)
	w := pg.NewMetadataWorker(*spec, c.plan.Database, c.plan.SSLMode, c.plan.Credentials, c.deps, slot)
	c.metadata = &metaWorker{spec: *spec, cred: c.plan.Credentials, db: c.plan.Database, tl: c.plan.SSLMode, runner: pg.Start(ctx, w.Run)}
}

func sameMetadata(a, b observation.MetadataSpec) bool {
	if a.Function != b.Function || a.Every != b.Every || a.Source != b.Source {
		return false
	}
	if (a.Target == nil) != (b.Target == nil) {
		return false
	}
	return a.Target == nil || *a.Target == *b.Target
}

// ─── monitor ─────────────────────────────────────────────────────────────────

// syncMonitors 는 두 lane 의 generation 을 Phase 규칙으로 투영해 subscription 집합을 만들고 실행 집합과 diff 한다.
//
//	desired 에만 있음                       새 probe slot + worker 시작
//	둘 다 있고 dial 이 같음                  유지
//	둘 다 있고 Every 만 다름                 동기 종료 후 같은 slot 로 재시작
//	둘 다 있고 port·database·TLS·auth 가 다름 동기 종료, slot 초기화 후 재시작
//	실행 집합에만 있음                       동기 종료 후 slot 삭제
func (c *Coordinator) syncMonitors(ctx context.Context) {
	var source, target *observation.Discovery
	if l := c.discovery[observation.LaneSource]; l != nil {
		v := l.slot.Value()
		source = &v
	}
	if l := c.discovery[observation.LaneTarget]; l != nil {
		v := l.slot.Value()
		target = &v
	}
	want := Project(*c.plan, source, target, c.deps.Clock.Now())

	for key, m := range c.monitors {
		sub, ok := want[key]
		if !ok {
			m.runner.Stop()
			c.cache.DeleteProbe(c.cr, key)
			delete(c.monitors, key)
			continue
		}
		if m.sub == sub {
			continue
		}
		m.runner.Stop()
		if !m.sub.SameDial(sub) {
			c.cache.DeleteProbe(c.cr, key)
		}
		delete(c.monitors, key)
	}
	for key, sub := range want {
		if _, running := c.monitors[key]; running {
			continue
		}
		slot := c.cache.EnsureProbe(c.cr, key, sub.ExpectedIdentity)
		w := pg.NewMonitorWorker(sub, c.deps, slot)
		c.monitors[key] = &monitorWorker{sub: sub, slot: slot, runner: pg.Start(ctx, w.Run)}
	}
}

// Project 는 plan 과 두 lane 의 discovery 값에서 monitor subscription 집합을 만든다. 순수 함수다.
// member 이름·IP·ExpectedIdentity 는 여기서 generation 으로부터 나온다. plan 에는 없다.
func Project(plan observation.ObservationPlan, source, target *observation.Discovery, now time.Time) map[observation.ProbeKey]pg.Subscription {
	out := map[observation.ProbeKey]pg.Subscription{}
	add := func(lane observation.Lane, member string, kind observation.CoordinateKind, address string, port int, identity string) {
		if address == "" || identity == "" {
			return
		}
		key := observation.ProbeKey{Lane: lane, Member: member, Coordinate: observation.Coordinate{Kind: kind, Address: address}}
		out[key] = pg.Subscription{
			Key: key, ExpectedIdentity: identity, Every: plan.Monitor.Every,
			Target: pg.DialTarget{Host: address, Port: port, Database: plan.Database, SSLMode: plan.SSLMode, Username: plan.Credentials.Username, Password: plan.Credentials.Password},
		}
	}
	// names 는 generation 의 member 이름 좌표다. keepMissing 이면 부재 게이트 안의 사라진 member 도 유지한다.
	names := func(lane observation.Lane, d *observation.Discovery, keepMissing bool) {
		if d == nil || d.Current == nil {
			return
		}
		tp := d.Current.Topology
		for _, r := range tp.Rows {
			add(lane, r.ServerID, observation.CoordinateName, tp.Endpoints[r.ServerID], tp.Port, r.ServerID)
		}
		if !keepMissing {
			return
		}
		for id, m := range d.Missing {
			if m.Count < plan.Monitor.MissingThreshold || now.Sub(m.Since) < plan.Monitor.MissingAfter {
				add(lane, id, observation.CoordinateName, endpointFor(d, id), tp.Port, id)
			}
		}
	}
	// ips 는 generation 의 member IP 좌표다.
	ips := func(lane observation.Lane, g *observation.Generation) {
		if g == nil {
			return
		}
		for id, host := range g.Topology.Endpoints {
			if ip, ok := g.MemberIPs[host]; ok && ip.Address != "" {
				add(lane, id, observation.CoordinateIP, ip.Address, g.Topology.Port, id)
			}
		}
	}

	switch plan.Phase {
	case observation.PhasePrepare:
		names(observation.LaneSource, source, true)
		if source != nil {
			ips(observation.LaneSource, source.Start)
		}
		names(observation.LaneTarget, target, false)
		if target != nil {
			ips(observation.LaneTarget, target.Current)
		}
	case observation.PhaseSwitch:
		if source != nil {
			ips(observation.LaneSource, source.Start)
		}
		names(observation.LaneTarget, target, false)
		if target != nil {
			ips(observation.LaneTarget, target.Current)
		}
	case observation.PhaseSettle:
		settleNames(plan, source, target, add)
		names(observation.LaneTarget, target, false)
		if target != nil {
			ips(observation.LaneTarget, target.Current)
		}
	default:
		names(observation.LaneSource, source, true)
	}
	return out
}

// settleNames 는 source current 이름 중 현재 IP 가 target current member IP 와 유일하게 같은 것만 이름 좌표로 만든다.
// ExpectedIdentity 는 그 IP 의 target member 다. 겹치거나 resolve 가 없으면 좌표를 만들지 않는다(conflict·stale).
func settleNames(plan observation.ObservationPlan, source, target *observation.Discovery, add func(observation.Lane, string, observation.CoordinateKind, string, int, string)) {
	if source == nil || source.Current == nil || target == nil || target.Current == nil {
		return
	}
	targetByIP := map[string][]string{}
	for id, host := range target.Current.Topology.Endpoints {
		if ip, ok := target.Current.MemberIPs[host]; ok && ip.Address != "" {
			targetByIP[ip.Address] = append(targetByIP[ip.Address], id)
		}
	}
	sourceByIP := map[string]int{}
	for _, host := range source.Current.Topology.Endpoints {
		if ip, ok := source.Current.MemberIPs[host]; ok && ip.Address != "" {
			sourceByIP[ip.Address]++
		}
	}
	tp := source.Current.Topology
	for id, host := range tp.Endpoints {
		ip, ok := source.Current.MemberIPs[host]
		if !ok || ip.Address == "" {
			continue
		}
		targets := targetByIP[ip.Address]
		if len(targets) != 1 || sourceByIP[ip.Address] != 1 {
			continue
		}
		add(observation.LaneSource, id, observation.CoordinateName, host, tp.Port, targets[0])
	}
}

// endpointFor 는 사라진 member 의 endpoint 이름이다. current 에는 없으므로 start 나 domain 규칙에서 찾는다.
func endpointFor(d *observation.Discovery, id string) string {
	if d.Start != nil {
		if host, ok := d.Start.Topology.Endpoints[id]; ok {
			return host
		}
	}
	if d.Current != nil {
		for _, host := range d.Current.Topology.Endpoints {
			// <server_id>.<domain> 규칙: 아무 endpoint 에서 domain 을 떼어 붙인다
			if i := indexDot(host); i > 0 {
				return id + host[i:]
			}
		}
	}
	return ""
}

func indexDot(s string) int {
	for i := range len(s) {
		if s[i] == '.' {
			return i
		}
	}
	return -1
}

func clonePlan(p observation.ObservationPlan) observation.ObservationPlan {
	out := p
	if p.Target != nil {
		t := *p.Target
		out.Target = &t
	}
	if p.Metadata != nil {
		m := *p.Metadata
		if m.Target != nil {
			t := *m.Target
			m.Target = &t
		}
		out.Metadata = &m
	}
	return out
}
