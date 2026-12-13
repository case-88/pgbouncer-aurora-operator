package observe

import (
	"context"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// Coordinator 는 CR 하나의 관측 worker 집합을 소유한다.
type Coordinator struct {
	cr    observation.CRKey
	cache *cache.Cache
	deps  pg.Deps

	// loop 밖에서 만지는 것은 이 둘뿐이다.
	mu      sync.Mutex
	pending *observation.ObservationPlan // Sync 가 둔 최신 plan. loop 가 가져간다
	stopped bool
	wake    chan struct{} // 용량 1. Sync 와 discovery 게시가 보낸다

	cancel context.CancelFunc
	done   chan struct{}

	// 아래는 loop goroutine 만 만진다. 그래서 잠금이 없다.
	plan      *observation.ObservationPlan
	discovery map[observation.Lane]*laneWorker
	monitors  map[observation.ProbeKey]*monitorWorker
	metadata  *metaWorker
}

type laneWorker struct {
	spec   observation.DiscoverySpec
	cred   observation.Credentials
	db, tl string // plan.Database, plan.SSLMode
	slot   *cache.DiscoverySlot
	runner *pg.Runner
}

type metaWorker struct {
	spec   observation.MetadataSpec
	cred   observation.Credentials
	db, tl string
	slot   *cache.MetadataSlot
	runner *pg.Runner
}

type monitorWorker struct {
	sub    pg.Subscription
	slot   *cache.ProbeSlot
	runner *pg.Runner
}

// wakingSink 는 discovery 게시가 monitor 좌표 갱신을 깨우게 한다.
type wakingSink struct {
	slot *cache.DiscoverySlot
	c    *Coordinator
}

func (s wakingSink) Begin(at time.Time)      { s.slot.Begin(at) }
func (s wakingSink) Put(r pg.DiscoveryRound) { s.slot.Put(r); s.c.signal() }

// New 는 worker 를 띄우지 않는다. Start 가 loop 를 띄운다.
func New(cr observation.CRKey, c *cache.Cache, deps pg.Deps) *Coordinator {
	return &Coordinator{
		cr: cr, cache: c, deps: deps,
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		discovery: map[observation.Lane]*laneWorker{},
		monitors:  map[observation.ProbeKey]*monitorWorker{},
	}
}

// Start 는 loop goroutine 하나를 띄운다. 한 번만 부른다.
func (c *Coordinator) Start(ctx context.Context) {
	ctx, c.cancel = context.WithCancel(ctx)
	go c.loop(ctx)
}

// Sync 는 plan 을 복사해 두고 loop 를 깨운다. 기다리지 않는다. 여러 번 오면 마지막 것만 남는다.
func (c *Coordinator) Sync(plan observation.ObservationPlan) {
	p := clonePlan(plan)
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.pending = &p
	c.mu.Unlock()
	c.signal()
}

// Stop 은 취소하고 loop 가 worker 합류와 cache 정리를 끝낼 때까지 기다린다. Start 뒤에만 부른다.
func (c *Coordinator) Stop() {
	c.mu.Lock()
	c.stopped = true
	c.pending = nil
	c.mu.Unlock()
	c.cancel()
	<-c.done
}

func (c *Coordinator) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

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
		if p := c.pending; p != nil {
			c.plan, c.pending = p, nil
		}
		c.mu.Unlock()
		if c.plan == nil {
			continue
		}
		c.syncDiscovery(ctx)
		c.syncMetadata(ctx)
		c.syncMonitors(ctx)
	}
}

// teardown 은 monitor·discovery 순서로 worker 합류 뒤 cache 항목을 지운다.
// 합류 전에 지우면 취소된 회차의 늦은 Put 이 지운 slot 을 되살린다.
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

func clonePlan(p observation.ObservationPlan) observation.ObservationPlan {
	p.Source.StartGeneration = p.Source.StartGeneration.Clone()
	if p.Target != nil {
		t := *p.Target
		t.StartGeneration = t.StartGeneration.Clone()
		p.Target = &t
	}
	if p.Metadata != nil {
		m := *p.Metadata
		if m.Target != nil {
			e := *m.Target
			m.Target = &e
		}
		p.Metadata = &m
	}
	return p
}
