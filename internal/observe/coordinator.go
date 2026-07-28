package observe

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

const (
	coordinatorTickInterval  = 10 * time.Millisecond
	maintenanceEventInterval = time.Second
)

// CoordinatorOptions supplies executor limits, cadence, clocks, and testable I/O seams.
type CoordinatorOptions struct {
	MaxWorkers int

	MonitorInterval              time.Duration
	MonitorTimeout               time.Duration
	DiscoveryInterval            time.Duration
	DiscoveryTimeout             time.Duration
	MetadataFuncPreparedInterval time.Duration
	MetadataFuncWindowInterval   time.Duration
	MetadataFuncIdleInterval     time.Duration
	MetadataFuncTimeout          time.Duration

	Clock     func() time.Time
	EventSink func(types.NamespacedName) bool
	Hosts     *HostChecks
	SQL       *SQLDiscovery

	DirectExecutor          func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck
	SourceDiscoveryExecutor func(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation
	TargetDiscoveryExecutor func(context.Context, *v1alpha1.PgBouncerAurora, TargetDiscoveryTarget) DiscoveryObservation
	MetadataFuncExecutor    func(context.Context, *v1alpha1.PgBouncerAurora) *MetadataFuncCheck
}

// ObservationPlan is one CR UID's revision-fenced direct and fresh-SQL work.
type ObservationPlan struct {
	Revision uint64
	Direct   []DirectSubscription

	SourceDiscovery bool
	TargetDiscovery *TargetDiscoveryTarget
	MetadataFunc    bool
	MetadataCadence time.Duration
}

// DirectSubscriptionKey identifies a semantic lane independently from its wire.
type DirectSubscriptionKey struct {
	Lane       string
	Member     string
	Coordinate string
}

const (
	// DirectLaneSource observes the durable source/core instance set.
	DirectLaneSource = "source"
	// DirectLaneTarget observes durable Blue/Green target coordinates.
	DirectLaneTarget = "target"
	// DirectLaneHandoff observes canonical cluster endpoint handoff.
	DirectLaneHandoff = "handoff"
)

// DirectSubscription binds one semantic key to one physical probe target.
type DirectSubscription struct {
	Key              DirectSubscriptionKey
	Endpoint         string
	Port             int32
	ExpectedIdentity string
	Cadence          time.Duration
	Priority         int
	Revision         uint64
}

// DirectSample is one completed raw probe result in coordinator sequence order.
type DirectSample struct {
	Key              DirectSubscriptionKey
	Endpoint         string
	Port             int32
	ExpectedIdentity string
	Sequence         uint64
	Revision         uint64
	StartedAt        time.Time
	ObservedAt       time.Time
	Check            HostCheck
}

// ProjectedCheck applies the subscription's semantic identity contract while
// preserving the raw sample itself for diagnostics and alternate reducers.
func (s DirectSample) ProjectedCheck() HostCheck {
	return projectHostCheck(s.ExpectedIdentity, s.Check)
}

// DirectLevelView contains only fresh samples from the current plan revision.
type DirectLevelView struct {
	Revision uint64
	Samples  map[DirectSubscriptionKey]DirectSample
}

// Sample returns one exact current-revision semantic subscription result.
func (v DirectLevelView) Sample(lane, member, coordinate string) (DirectSample, bool) {
	sample, ok := v.Samples[DirectSubscriptionKey{Lane: lane, Member: member, Coordinate: coordinate}]
	return sample, ok && sample.Revision == v.Revision
}

// Projected returns the exact level after applying its semantic identity contract.
func (v DirectLevelView) Projected(lane, member, coordinate string) (HostCheck, DirectSample, bool) {
	sample, ok := v.Sample(lane, member, coordinate)
	if !ok {
		return HostCheck{}, DirectSample{}, false
	}
	return sample.ProjectedCheck(), sample, true
}

// ObservationCapture is an immutable view of completed direct and SQL facts.
type ObservationCapture struct {
	DirectEdges     []DirectSample
	DirectLevels    DirectLevelView
	Discovery       *DiscoveryObservation
	TargetDiscovery *DiscoveryObservation
	MetadataFunc    *MetadataFuncCheck
	Token           ObservationToken
}

// ObservationToken identifies exactly which captured facts reached a checkpoint.
type ObservationToken struct {
	DirectHighWatermark    uint64
	DiscoveryAttempt       uint64
	TargetDiscoveryAttempt uint64
	MetadataFuncAttempt    uint64
}

type coordinatorDirectState struct {
	subscription DirectSubscription
	queued       bool
	inFlight     bool
	attempt      uint64
	lastStarted  time.Time
	cancel       context.CancelFunc
}

type coordinatorDirectTask struct {
	uid           types.UID
	revision      uint64
	attempt       uint64
	cr            *v1alpha1.PgBouncerAurora
	subscriptions []DirectSubscription
}

// coordinatorPhysicalKey deduplicates semantic subscriptions sharing one wire.
type coordinatorPhysicalKey struct {
	endpoint string
	port     int32
}

type coordinatorSQLLane uint8

const (
	coordinatorSQLSource coordinatorSQLLane = iota + 1
	coordinatorSQLTarget
	coordinatorSQLMetadata
)

type coordinatorSQLState struct {
	queued      bool
	inFlight    bool
	attempt     uint64
	lastStarted time.Time
	cancel      context.CancelFunc
}

type coordinatorSQLTask struct {
	uid      types.UID
	revision uint64
	attempt  uint64
	lane     coordinatorSQLLane
	cr       *v1alpha1.PgBouncerAurora
	target   TargetDiscoveryTarget
}

type coordinatorSQLResult struct {
	discovery *DiscoveryObservation
	metadata  *MetadataFuncCheck
}

type coordinatorWorkKind uint8

const (
	coordinatorWorkDirect coordinatorWorkKind = iota + 1
	coordinatorWorkSQL
)

type coordinatorWork struct {
	kind    coordinatorWorkKind
	direct  coordinatorDirectTask
	sql     coordinatorSQLTask
	ctx     context.Context
	cancel  context.CancelFunc
	started time.Time
}

type coordinatorDiscoveryPending struct {
	attempt uint64
	result  DiscoveryObservation
}

type coordinatorMetadataPending struct {
	attempt uint64
	result  MetadataFuncCheck
}

type coordinatorState struct {
	key       types.NamespacedName
	cr        *v1alpha1.PgBouncerAurora
	plan      ObservationPlan
	revision  uint64
	suspended bool
	armed     ObservationRequest

	direct map[DirectSubscriptionKey]*coordinatorDirectState
	levels map[DirectSubscriptionKey]DirectSample
	edges  []DirectSample
	sql    map[coordinatorSQLLane]*coordinatorSQLState

	discovery       *coordinatorDiscoveryPending
	targetDiscovery *coordinatorDiscoveryPending
	metadata        *coordinatorMetadataPending

	nextAttempt    uint64
	nextSequence   uint64
	eventVersion   uint64
	pendingEvent   uint64
	pendingUrgent  bool
	eventNotBefore time.Time
	lastEventAt    time.Time
	eventOffering  bool
}

// ObservationCoordinator owns process-local observation work and captured results.
type ObservationCoordinator struct {
	mu            sync.Mutex
	queueMu       sync.Mutex
	options       CoordinatorOptions
	states        map[types.UID]*coordinatorState
	keys          map[types.NamespacedName]types.UID
	activeWorkers int

	directCritical      map[types.UID][]coordinatorDirectTask
	directCriticalOrder []types.UID
	directNormal        map[types.UID][]coordinatorDirectTask
	directNormalOrder   []types.UID
	sqlQueue            []coordinatorSQLTask
	workWake            chan struct{}
}

// NewObservationCoordinator creates a dormant coordinator and binds an optional raw monitor executor.
func NewObservationCoordinator(options CoordinatorOptions) *ObservationCoordinator {
	if options.Clock == nil {
		options.Clock = time.Now
	}
	if options.DiscoveryInterval <= 0 {
		options.DiscoveryInterval = 3 * time.Second
	}
	if options.DiscoveryTimeout <= 0 {
		options.DiscoveryTimeout = 3 * time.Second
	}
	if options.MetadataFuncPreparedInterval <= 0 {
		options.MetadataFuncPreparedInterval = DefaultMetadataFuncPreparedInterval
	}
	if options.MetadataFuncWindowInterval <= 0 {
		options.MetadataFuncWindowInterval = DefaultMetadataFuncWindowInterval
	}
	if options.MetadataFuncIdleInterval <= 0 {
		options.MetadataFuncIdleInterval = DefaultMetadataFuncIdleInterval
	}
	if options.MetadataFuncTimeout <= 0 {
		options.MetadataFuncTimeout = DefaultMetadataFuncTimeout
	}
	if options.DirectExecutor == nil && options.Hosts != nil {
		hosts := options.Hosts
		options.DirectExecutor = func(ctx context.Context, cr *v1alpha1.PgBouncerAurora, subscription DirectSubscription) HostCheck {
			username, password, err := managerCredentials(hosts.Client, ctx, cr)
			if err != nil {
				return HostCheck{Err: err.Error()}
			}
			timeout := hosts.Timeout
			if timeout <= 0 {
				timeout = 3 * time.Second
			}
			return hosts.checkTargetRaw(ctx, cr, subscription.Endpoint, subscription.Port, username, password, timeout)
		}
	}
	if options.SQL != nil {
		if options.SourceDiscoveryExecutor == nil {
			options.SourceDiscoveryExecutor = options.SQL.ObserveSourceTopology
		}
		if options.TargetDiscoveryExecutor == nil {
			options.TargetDiscoveryExecutor = options.SQL.ObserveTargetTopology
		}
		if options.MetadataFuncExecutor == nil {
			options.MetadataFuncExecutor = options.SQL.ObserveMetadataFunc
		}
	}
	return &ObservationCoordinator{
		options:        options,
		states:         map[types.UID]*coordinatorState{},
		keys:           map[types.NamespacedName]types.UID{},
		directCritical: map[types.UID][]coordinatorDirectTask{},
		directNormal:   map[types.UID][]coordinatorDirectTask{},
		workWake:       make(chan struct{}, 1),
	}
}

// NeedLeaderElection keeps observation workers on the elected manager only.
func (*ObservationCoordinator) NeedLeaderElection() bool {
	return true
}

// Start dispatches registered work until the manager context stops.
func (c *ObservationCoordinator) Start(ctx context.Context) error {
	maxWorkers := c.options.MaxWorkers
	if maxWorkers <= 0 {
		maxWorkers = 1
	}
	var workers sync.WaitGroup

	ticker := time.NewTicker(coordinatorTickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			c.mu.Lock()
			for _, state := range c.states {
				for _, direct := range state.direct {
					if direct.cancel != nil {
						direct.cancel()
					}
				}
				for _, lane := range state.sql {
					if lane.cancel != nil {
						lane.cancel()
					}
				}
			}
			c.mu.Unlock()
			workers.Wait()
			return nil
		case <-c.workWake:
			c.startReadyWorkers(ctx, maxWorkers, &workers)
		case <-ticker.C:
			c.mu.Lock()
			uids := make([]types.UID, 0, len(c.states))
			for uid := range c.states {
				uids = append(uids, uid)
			}
			c.mu.Unlock()
			for _, uid := range uids {
				c.enqueue(uid, true, true)
			}
			c.retryPendingEvents()
			c.startReadyWorkers(ctx, maxWorkers, &workers)
		}
	}
}

// startReadyWorkers spends the process-wide limit only for work already queued.
func (c *ObservationCoordinator) startReadyWorkers(ctx context.Context, maxWorkers int, workers *sync.WaitGroup) {
	for {
		work, ok := c.claimWork(ctx, maxWorkers)
		if !ok {
			return
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			c.runWork(work)
		}()
	}
}

// wakeWorkers coalesces dispatch notifications without allocating idle workers.
func (c *ObservationCoordinator) wakeWorkers() {
	select {
	case c.workWake <- struct{}{}:
	default:
	}
}

// enqueue makes all due lanes visible before a worker can claim this batch.
func (c *ObservationCoordinator) enqueue(uid types.UID, direct, sql bool) {
	c.queueMu.Lock()
	queued := false
	if direct {
		queued = c.enqueueDirect(uid) || queued
	}
	if sql {
		queued = c.enqueueSQL(uid) || queued
	}
	c.queueMu.Unlock()
	if queued {
		c.wakeWorkers()
	}
}

// Sync registers or replaces one UID's revision-fenced observation plan.
func (c *ObservationCoordinator) Sync(cr *v1alpha1.PgBouncerAurora, plan ObservationPlan) {
	if cr == nil || cr.UID == "" {
		return
	}
	if plan.MetadataFunc {
		switch phase := cr.Status.BlueGreen.Phase; {
		case phase == "" || phase == v1alpha1.BlueGreenPrepared || phase == v1alpha1.BlueGreenCompleted:
			if cr.Status.BlueGreen.DeploymentIdentifier == "" {
				plan.MetadataCadence = c.options.MetadataFuncIdleInterval
			} else {
				plan.MetadataCadence = c.options.MetadataFuncPreparedInterval
			}
		default:
			plan.MetadataCadence = c.options.MetadataFuncWindowInterval
		}
	}
	c.syncPlan(cr, plan)
	if c.options.Hosts != nil && c.options.Hosts.Pool != nil {
		c.mu.Lock()
		currentPlan := ObservationPlan{}
		if state := c.states[cr.UID]; state != nil {
			currentPlan = state.plan
			currentPlan.Direct = append([]DirectSubscription(nil), state.plan.Direct...)
		}
		c.mu.Unlock()
		retained := make(map[ProbeTarget]bool, len(currentPlan.Direct))
		for _, subscription := range currentPlan.Direct {
			if subscription.Endpoint != "" && subscription.Port > 0 {
				retained[ProbeTarget{Endpoint: subscription.Endpoint, Port: subscription.Port}] = true
			}
		}
		c.options.Hosts.Pool.prune(cr.UID, retained)
	}
	c.enqueue(cr.UID, true, true)
}

// Arm merges future non-RDS lane requests into an existing plan.
func (c *ObservationCoordinator) Arm(uid types.UID, request ObservationRequest) {
	c.mu.Lock()
	state := c.states[uid]
	if state == nil {
		c.mu.Unlock()
		return
	}
	if state.armed.Discovery.NotBefore.IsZero() ||
		(!request.Discovery.NotBefore.IsZero() && request.Discovery.NotBefore.Before(state.armed.Discovery.NotBefore)) {
		state.armed.Discovery = request.Discovery
	}
	if state.armed.TargetDiscovery.NotBefore.IsZero() ||
		(!request.TargetDiscovery.NotBefore.IsZero() && request.TargetDiscovery.NotBefore.Before(state.armed.TargetDiscovery.NotBefore)) {
		state.armed.TargetDiscovery = request.TargetDiscovery
	}
	if state.armed.Monitor.NotBefore.IsZero() ||
		(!request.Monitor.NotBefore.IsZero() && request.Monitor.NotBefore.Before(state.armed.Monitor.NotBefore)) {
		state.armed.Monitor.ObservationLaneRequest = request.Monitor.ObservationLaneRequest
	}
	if !request.Monitor.NotBefore.IsZero() {
		if state.armed.Monitor.Scope == "" {
			state.armed.Monitor.Scope = request.Monitor.Scope
		} else if state.armed.Monitor.Scope != MonitorScopeTargetsOnly || request.Monitor.Scope != MonitorScopeTargetsOnly {
			state.armed.Monitor.Scope = MonitorScopeFull
		}
	}
	if len(request.Monitor.Targets) > 0 {
		if state.armed.Monitor.Targets == nil {
			state.armed.Monitor.Targets = map[string]string{}
		}
		for name, endpoint := range request.Monitor.Targets {
			state.armed.Monitor.Targets[name] = endpoint
		}
	}
	if request.Monitor.FirstTarget != "" {
		state.armed.Monitor.FirstTarget = request.Monitor.FirstTarget
	}
	port := state.cr.Spec.Discovery.Port
	if port <= 0 {
		port = 5432
	}
	cadence := c.options.MonitorInterval
	if cadence <= 0 {
		cadence = 10 * time.Second
	}
	for member, endpoint := range request.Monitor.Targets {
		key := DirectSubscriptionKey{Lane: DirectLaneSource, Member: member, Coordinate: "requested"}
		expectedIdentity := member
		if strings.HasPrefix(member, "cluster:") {
			expectedIdentity = ""
		}
		subscription := DirectSubscription{
			Key: key, Endpoint: endpoint, Port: port, ExpectedIdentity: expectedIdentity,
			Cadence: cadence, Priority: 1, Revision: state.revision,
		}
		if current := state.direct[key]; current != nil && current.subscription.Endpoint == endpoint && current.subscription.Port == port {
			current.subscription = subscription
			continue
		}
		if current := state.direct[key]; current != nil && current.cancel != nil {
			current.cancel()
		}
		delete(state.levels, key)
		state.direct[key] = &coordinatorDirectState{subscription: subscription}
		replaced := false
		for index := range state.plan.Direct {
			if state.plan.Direct[index].Key == key {
				state.plan.Direct[index] = subscription
				replaced = true
				break
			}
		}
		if !replaced {
			state.plan.Direct = append(state.plan.Direct, subscription)
		}
	}
	c.mu.Unlock()
	c.enqueue(uid, true, true)
}

// Capture copies completed current-revision facts without waiting for I/O.
func (c *ObservationCoordinator) Capture(uid types.UID, now time.Time) ObservationCapture {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.captureLocked(uid, now)
}

// Ack removes only facts included in a successfully checkpointed capture.
func (c *ObservationCoordinator) Ack(uid types.UID, token ObservationToken) {
	c.mu.Lock()
	c.ackLocked(uid, token)
	c.mu.Unlock()
	c.enqueue(uid, false, true)
}

// Forget removes one UID's plan, work, cache, and pending results.
func (c *ObservationCoordinator) Forget(uid types.UID) {
	c.mu.Lock()
	state := c.states[uid]
	if state != nil {
		for _, direct := range state.direct {
			if direct.cancel != nil {
				direct.cancel()
			}
		}
		for _, lane := range state.sql {
			if lane.cancel != nil {
				lane.cancel()
			}
		}
		if c.keys[state.key] == uid {
			delete(c.keys, state.key)
		}
		delete(c.states, uid)
	}
	delete(c.directCritical, uid)
	c.directCriticalOrder = slices.DeleteFunc(c.directCriticalOrder, func(queued types.UID) bool { return queued == uid })
	delete(c.directNormal, uid)
	c.directNormalOrder = slices.DeleteFunc(c.directNormalOrder, func(queued types.UID) bool { return queued == uid })
	c.sqlQueue = slices.DeleteFunc(c.sqlQueue, func(task coordinatorSQLTask) bool { return task.uid == uid })
	c.mu.Unlock()
	if c.options.Hosts != nil && c.options.Hosts.Pool != nil {
		c.options.Hosts.Pool.Forget(uid)
	}
}

// ForgetKey resolves the current UID before applying the destructive cleanup boundary.
func (c *ObservationCoordinator) ForgetKey(key types.NamespacedName) {
	c.mu.Lock()
	uid := c.keys[key]
	c.mu.Unlock()
	if uid != "" {
		c.Forget(uid)
	}
}

// Retain removes only UIDs confirmed absent from the current API list.
func (c *ObservationCoordinator) Retain(current map[types.UID]bool) {
	c.mu.Lock()
	forgotten := make([]types.UID, 0)
	for uid := range c.states {
		if !current[uid] {
			forgotten = append(forgotten, uid)
		}
	}
	c.mu.Unlock()
	for _, uid := range forgotten {
		c.Forget(uid)
	}
}

// Suspend cancels queued and in-flight work while preserving captured state.
func (c *ObservationCoordinator) Suspend(uid types.UID) {
	c.mu.Lock()
	state := c.states[uid]
	if state != nil && !state.suspended {
		state.suspended = true
		for _, direct := range state.direct {
			state.nextAttempt++
			direct.attempt = state.nextAttempt
			direct.queued = false
			direct.inFlight = false
			if direct.cancel != nil {
				direct.cancel()
			}
			direct.cancel = nil
		}
		for _, lane := range state.sql {
			state.nextAttempt++
			lane.attempt = state.nextAttempt
			lane.queued = false
			lane.inFlight = false
			if lane.cancel != nil {
				lane.cancel()
			}
			lane.cancel = nil
		}
		delete(c.directCritical, uid)
		c.directCriticalOrder = slices.DeleteFunc(c.directCriticalOrder, func(queued types.UID) bool { return queued == uid })
		delete(c.directNormal, uid)
		c.directNormalOrder = slices.DeleteFunc(c.directNormalOrder, func(queued types.UID) bool { return queued == uid })
		c.sqlQueue = slices.DeleteFunc(c.sqlQueue, func(task coordinatorSQLTask) bool { return task.uid == uid })
	}
	c.mu.Unlock()
}

// Resume makes the preserved plan immediately eligible after claim recovery.
func (c *ObservationCoordinator) Resume(uid types.UID) {
	c.mu.Lock()
	state := c.states[uid]
	if state != nil && state.suspended {
		state.suspended = false
		for _, direct := range state.direct {
			direct.lastStarted = time.Time{}
		}
		for _, lane := range state.sql {
			lane.lastStarted = time.Time{}
		}
	}
	c.mu.Unlock()
	c.enqueue(uid, true, true)
}

// syncPlan replaces stale revision state and preserves matching current tasks.
func (c *ObservationCoordinator) syncPlan(cr *v1alpha1.PgBouncerAurora, plan ObservationPlan) {
	uid := cr.UID
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	var replacedUID types.UID
	c.mu.Lock()
	if oldUID := c.keys[key]; oldUID != "" && oldUID != uid {
		replacedUID = oldUID
		if old := c.states[oldUID]; old != nil {
			for _, direct := range old.direct {
				if direct.cancel != nil {
					direct.cancel()
				}
			}
			for _, lane := range old.sql {
				if lane.cancel != nil {
					lane.cancel()
				}
			}
			delete(c.states, oldUID)
		}
		delete(c.directCritical, oldUID)
		c.directCriticalOrder = slices.DeleteFunc(c.directCriticalOrder, func(queued types.UID) bool { return queued == oldUID })
		delete(c.directNormal, oldUID)
		c.directNormalOrder = slices.DeleteFunc(c.directNormalOrder, func(queued types.UID) bool { return queued == oldUID })
		c.sqlQueue = slices.DeleteFunc(c.sqlQueue, func(task coordinatorSQLTask) bool { return task.uid == oldUID })
	}
	state := c.states[uid]
	if state == nil {
		state = &coordinatorState{
			key: key, direct: map[DirectSubscriptionKey]*coordinatorDirectState{},
			levels: map[DirectSubscriptionKey]DirectSample{}, sql: map[coordinatorSQLLane]*coordinatorSQLState{},
		}
		c.states[uid] = state
	}
	sameRevision := state.revision == plan.Revision
	if !sameRevision {
		for _, direct := range state.direct {
			if direct.cancel != nil {
				direct.cancel()
			}
		}
		for _, lane := range state.sql {
			if lane.cancel != nil {
				lane.cancel()
			}
		}
		state.direct = map[DirectSubscriptionKey]*coordinatorDirectState{}
		state.levels = map[DirectSubscriptionKey]DirectSample{}
		state.edges = nil
		state.sql = map[coordinatorSQLLane]*coordinatorSQLState{}
		state.discovery = nil
		state.targetDiscovery = nil
		state.metadata = nil
		state.pendingEvent = 0
		state.pendingUrgent = false
		state.eventOffering = false
	}
	state.key = key
	state.cr = cr.DeepCopy()
	state.plan = plan
	state.plan.Direct = append([]DirectSubscription(nil), plan.Direct...)
	if plan.TargetDiscovery != nil {
		target := *plan.TargetDiscovery
		state.plan.TargetDiscovery = &target
	}
	state.revision = plan.Revision
	c.keys[key] = uid

	next := make(map[DirectSubscriptionKey]*coordinatorDirectState, len(plan.Direct))
	for _, subscription := range plan.Direct {
		if subscription.Revision == 0 {
			subscription.Revision = plan.Revision
		}
		current := state.direct[subscription.Key]
		if current != nil && current.subscription.Endpoint == subscription.Endpoint &&
			current.subscription.Port == subscription.Port && current.subscription.Revision == subscription.Revision {
			current.subscription = subscription
			next[subscription.Key] = current
			continue
		}
		if current != nil && current.cancel != nil {
			current.cancel()
		}
		delete(state.levels, subscription.Key)
		next[subscription.Key] = &coordinatorDirectState{subscription: subscription}
	}
	for key, current := range state.direct {
		if next[key] == nil {
			dnsKey := key
			dnsKey.Coordinate = "dns"
			if sameRevision && key.Coordinate == "discovered" && next[dnsKey] != nil {
				next[key] = current
				state.plan.Direct = append(state.plan.Direct, current.subscription)
				continue
			}
			if sameRevision && key.Coordinate == "requested" {
				next[key] = current
				state.plan.Direct = append(state.plan.Direct, current.subscription)
				continue
			}
			if current.cancel != nil {
				current.cancel()
			}
			delete(state.levels, key)
		}
	}
	state.direct = next
	for _, lane := range []coordinatorSQLLane{coordinatorSQLSource, coordinatorSQLTarget, coordinatorSQLMetadata} {
		if state.sql[lane] == nil {
			state.sql[lane] = &coordinatorSQLState{}
		}
	}
	c.mu.Unlock()
	if replacedUID != "" && c.options.Hosts != nil && c.options.Hosts.Pool != nil {
		c.options.Hosts.Pool.Forget(replacedUID)
	}
}

// enqueueDirect queues each due semantic subscription without fabricating a result.
func (c *ObservationCoordinator) enqueueDirect(uid types.UID) bool {
	now := c.options.Clock()
	criticalQueued := 0
	normalQueued := 0
	c.mu.Lock()
	state := c.states[uid]
	if state == nil || state.suspended {
		c.mu.Unlock()
		return false
	}
	force := !state.armed.Monitor.NotBefore.IsZero() && !state.armed.Monitor.NotBefore.After(now)
	busy := map[coordinatorPhysicalKey]bool{}
	for _, direct := range state.direct {
		if direct.queued || direct.inFlight {
			busy[coordinatorPhysicalKey{endpoint: direct.subscription.Endpoint, port: direct.subscription.Port}] = true
		}
	}
	groups := map[coordinatorPhysicalKey][]DirectSubscription{}
	groupOrder := make([]coordinatorPhysicalKey, 0, len(state.plan.Direct))
	for _, planned := range state.plan.Direct {
		direct := state.direct[planned.Key]
		if direct == nil {
			continue
		}
		physical := coordinatorPhysicalKey{endpoint: direct.subscription.Endpoint, port: direct.subscription.Port}
		if busy[physical] {
			continue
		}
		cadence := direct.subscription.Cadence
		if !force && !direct.lastStarted.IsZero() && (cadence <= 0 || now.Sub(direct.lastStarted) < cadence) {
			continue
		}
		if len(groups[physical]) == 0 {
			groupOrder = append(groupOrder, physical)
		}
		groups[physical] = append(groups[physical], direct.subscription)
	}
	for _, physical := range groupOrder {
		subscriptions := groups[physical]
		state.nextAttempt++
		attempt := state.nextAttempt
		priority := 0
		for _, subscription := range subscriptions {
			direct := state.direct[subscription.Key]
			direct.attempt = attempt
			direct.queued = true
			if subscription.Priority > priority {
				priority = subscription.Priority
			}
		}
		task := coordinatorDirectTask{
			uid: uid, revision: state.revision, attempt: attempt,
			cr: state.cr.DeepCopy(), subscriptions: append([]DirectSubscription(nil), subscriptions...),
		}
		if priority > 0 {
			if len(c.directCritical[uid]) == 0 {
				c.directCriticalOrder = append(c.directCriticalOrder, uid)
			}
			c.directCritical[uid] = append(c.directCritical[uid], task)
			criticalQueued++
		} else {
			if len(c.directNormal[uid]) == 0 {
				c.directNormalOrder = append(c.directNormalOrder, uid)
			}
			c.directNormal[uid] = append(c.directNormal[uid], task)
			normalQueued++
		}
	}
	if force && criticalQueued+normalQueued > 0 {
		state.armed.Monitor = MonitorLaneRequest{}
	}
	c.mu.Unlock()
	return criticalQueued+normalQueued > 0
}

// enqueueSQL queues one due attempt per enabled SQL lane.
func (c *ObservationCoordinator) enqueueSQL(uid types.UID) bool {
	now := c.options.Clock()
	queued := 0
	queuedSource := false
	queuedTarget := false
	c.mu.Lock()
	state := c.states[uid]
	if state == nil || state.suspended {
		c.mu.Unlock()
		return false
	}
	for _, lane := range []coordinatorSQLLane{coordinatorSQLSource, coordinatorSQLTarget, coordinatorSQLMetadata} {
		sql := state.sql[lane]
		if sql == nil || sql.queued || sql.inFlight {
			continue
		}
		enabled := false
		cadence := c.options.DiscoveryInterval
		forced := false
		switch lane {
		case coordinatorSQLSource:
			enabled = state.plan.SourceDiscovery && c.options.SourceDiscoveryExecutor != nil && state.discovery == nil
			forced = !state.armed.Discovery.NotBefore.IsZero() && !state.armed.Discovery.NotBefore.After(now)
		case coordinatorSQLTarget:
			enabled = state.plan.TargetDiscovery != nil && c.options.TargetDiscoveryExecutor != nil && state.targetDiscovery == nil
			forced = !state.armed.TargetDiscovery.NotBefore.IsZero() && !state.armed.TargetDiscovery.NotBefore.After(now)
		case coordinatorSQLMetadata:
			enabled = state.plan.MetadataFunc && c.options.MetadataFuncExecutor != nil && state.metadata == nil
			cadence = state.plan.MetadataCadence
		}
		if !enabled || (!forced && !sql.lastStarted.IsZero() && (cadence <= 0 || now.Sub(sql.lastStarted) < cadence)) {
			continue
		}
		state.nextAttempt++
		sql.attempt = state.nextAttempt
		sql.queued = true
		task := coordinatorSQLTask{uid: uid, revision: state.revision, attempt: sql.attempt, lane: lane, cr: state.cr.DeepCopy()}
		if state.plan.TargetDiscovery != nil {
			task.target = *state.plan.TargetDiscovery
		}
		c.sqlQueue = append(c.sqlQueue, task)
		queued++
		queuedSource = queuedSource || lane == coordinatorSQLSource
		queuedTarget = queuedTarget || lane == coordinatorSQLTarget
	}
	if queuedSource && !state.armed.Discovery.NotBefore.IsZero() && !state.armed.Discovery.NotBefore.After(now) {
		state.armed.Discovery = ObservationLaneRequest{}
	}
	if queuedTarget && !state.armed.TargetDiscovery.NotBefore.IsZero() && !state.armed.TargetDiscovery.NotBefore.After(now) {
		state.armed.TargetDiscovery = ObservationLaneRequest{}
	}
	c.mu.Unlock()
	return queued > 0
}

// claimWork reserves one queued task under the global limit. Queued critical
// evidence outranks fresh SQL, and maintenance direct checks run last.
func (c *ObservationCoordinator) claimWork(ctx context.Context, maxWorkers int) (coordinatorWork, bool) {
	c.queueMu.Lock()
	defer c.queueMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeWorkers >= maxWorkers {
		return coordinatorWork{}, false
	}
	for {
		if len(c.directCriticalOrder) > 0 || len(c.directNormalOrder) > 0 {
			critical := len(c.directCriticalOrder) > 0
			if !critical && len(c.sqlQueue) > 0 {
				// Fresh topology facts outrank maintenance direct checks.
				goto claimSQL
			}
			task, ok := c.popDirectLocked(critical)
			if !ok {
				continue
			}
			state := c.states[task.uid]
			if state == nil || state.suspended || state.revision != task.revision {
				continue
			}
			started := c.options.Clock()
			runCtx, cancel := context.WithCancel(ctx)
			valid := task.subscriptions[:0]
			for _, subscription := range task.subscriptions {
				direct := state.direct[subscription.Key]
				if direct == nil || direct.attempt != task.attempt || !direct.queued {
					continue
				}
				direct.queued = false
				direct.inFlight = true
				direct.lastStarted = started
				direct.cancel = cancel
				valid = append(valid, subscription)
			}
			if len(valid) == 0 {
				cancel()
				continue
			}
			task.subscriptions = valid
			c.activeWorkers++
			return coordinatorWork{
				kind: coordinatorWorkDirect, direct: task,
				ctx: runCtx, cancel: cancel, started: started,
			}, true
		}
		if len(c.sqlQueue) == 0 {
			return coordinatorWork{}, false
		}

	claimSQL:
		task := c.sqlQueue[0]
		c.sqlQueue = c.sqlQueue[1:]
		state := c.states[task.uid]
		var lane *coordinatorSQLState
		if state != nil {
			lane = state.sql[task.lane]
		}
		if state == nil || state.suspended || state.revision != task.revision || lane == nil ||
			lane.attempt != task.attempt || !lane.queued {
			continue
		}
		lane.queued = false
		lane.inFlight = true
		lane.lastStarted = c.options.Clock()
		runCtx, cancel := context.WithCancel(ctx)
		lane.cancel = cancel
		c.activeWorkers++
		return coordinatorWork{kind: coordinatorWorkSQL, sql: task, ctx: runCtx, cancel: cancel}, true
	}
}

// popDirectLocked dequeues one UID fairly within the selected priority class.
func (c *ObservationCoordinator) popDirectLocked(critical bool) (coordinatorDirectTask, bool) {
	tasksByUID := c.directNormal
	order := &c.directNormalOrder
	if critical {
		tasksByUID = c.directCritical
		order = &c.directCriticalOrder
	}
	if len(*order) == 0 {
		return coordinatorDirectTask{}, false
	}
	uid := (*order)[0]
	tasks := tasksByUID[uid]
	task := tasks[0]
	if len(tasks) == 1 {
		delete(tasksByUID, uid)
		*order = (*order)[1:]
	} else {
		tasksByUID[uid] = tasks[1:]
		*order = append((*order)[1:], uid)
	}
	return task, true
}

// runWork executes one claimed observation with its lane-specific timeout.
func (c *ObservationCoordinator) runWork(work coordinatorWork) {
	defer c.finishWork()
	switch work.kind {
	case coordinatorWorkDirect:
		executor := c.options.DirectExecutor
		if executor == nil {
			work.cancel()
			c.mu.Lock()
			if state := c.states[work.direct.uid]; state != nil && state.revision == work.direct.revision {
				for _, subscription := range work.direct.subscriptions {
					if direct := state.direct[subscription.Key]; direct != nil && direct.attempt == work.direct.attempt {
						direct.inFlight = false
						direct.cancel = nil
					}
				}
			}
			c.mu.Unlock()
			return
		}
		runCtx := work.ctx
		timeoutCancel := func() {}
		if c.options.MonitorTimeout > 0 {
			runCtx, timeoutCancel = context.WithTimeout(runCtx, c.options.MonitorTimeout)
		}
		check := executor(runCtx, work.direct.cr, work.direct.subscriptions[0])
		timeoutCancel()
		work.cancel()
		c.storeDirect(work.direct, check, work.started, c.options.Clock())
	case coordinatorWorkSQL:
		timeout := c.options.DiscoveryTimeout
		if work.sql.lane == coordinatorSQLMetadata {
			timeout = c.options.MetadataFuncTimeout
		}
		runCtx := work.ctx
		timeoutCancel := func() {}
		if timeout > 0 {
			runCtx, timeoutCancel = context.WithTimeout(runCtx, timeout)
		}
		result := coordinatorSQLResult{}
		switch work.sql.lane {
		case coordinatorSQLSource:
			if c.options.SourceDiscoveryExecutor != nil {
				observed := c.options.SourceDiscoveryExecutor(runCtx, work.sql.cr)
				result.discovery = &observed
			}
		case coordinatorSQLTarget:
			if c.options.TargetDiscoveryExecutor != nil {
				observed := c.options.TargetDiscoveryExecutor(runCtx, work.sql.cr, work.sql.target)
				result.discovery = &observed
			}
		case coordinatorSQLMetadata:
			if c.options.MetadataFuncExecutor != nil {
				result.metadata = c.options.MetadataFuncExecutor(runCtx, work.sql.cr)
			}
		}
		timeoutCancel()
		work.cancel()
		c.storeSQL(work.sql, result)
	}
}

// finishWork releases one global slot and dispatches the next queued task.
func (c *ObservationCoordinator) finishWork() {
	c.mu.Lock()
	if c.activeWorkers > 0 {
		c.activeWorkers--
	}
	c.mu.Unlock()
	c.wakeWorkers()
}

// storeDirect appends one accepted sample to both edge and latest-level views.
func (c *ObservationCoordinator) storeDirect(task coordinatorDirectTask, check HostCheck, startedAt, observedAt time.Time) {
	c.mu.Lock()
	state := c.states[task.uid]
	if state == nil || state.revision != task.revision {
		c.mu.Unlock()
		return
	}
	stored := false
	critical := false
	discovered := false
	for _, subscription := range task.subscriptions {
		direct := state.direct[subscription.Key]
		if direct == nil || direct.attempt != task.attempt || !direct.inFlight {
			continue
		}
		direct.inFlight = false
		direct.cancel = nil
		state.nextSequence++
		sample := DirectSample{
			Key: subscription.Key, Endpoint: subscription.Endpoint, Port: subscription.Port, ExpectedIdentity: subscription.ExpectedIdentity,
			Sequence: state.nextSequence, Revision: task.revision, StartedAt: startedAt, ObservedAt: observedAt, Check: check,
		}
		state.edges = append(state.edges, sample)
		state.levels[sample.Key] = sample
		stored = true
		critical = critical || subscription.Priority > 0
		if subscription.Key.Coordinate != "dns" || !check.Reachable || check.Address == "" || check.Address == subscription.Endpoint {
			continue
		}
		known := false
		priority := subscription.Priority
		for _, current := range state.direct {
			if current.subscription.Key.Lane != subscription.Key.Lane || current.subscription.Key.Member != subscription.Key.Member {
				continue
			}
			if current.subscription.Endpoint == check.Address {
				known = true
			}
			if current.subscription.Priority > priority {
				priority = current.subscription.Priority
			}
		}
		if known {
			continue
		}
		key := subscription.Key
		key.Coordinate = "discovered"
		if prior := state.direct[key]; prior != nil && prior.cancel != nil {
			prior.cancel()
		}
		delete(state.levels, key)
		candidate := DirectSubscription{
			Key: key, Endpoint: check.Address, Port: subscription.Port,
			ExpectedIdentity: subscription.ExpectedIdentity, Cadence: subscription.Cadence,
			Priority: priority, Revision: task.revision,
		}
		state.direct[key] = &coordinatorDirectState{subscription: candidate}
		replaced := false
		for index := range state.plan.Direct {
			if state.plan.Direct[index].Key == key {
				state.plan.Direct[index] = candidate
				replaced = true
				break
			}
		}
		if !replaced {
			state.plan.Direct = append(state.plan.Direct, candidate)
		}
		discovered = true
	}
	if stored {
		state.eventVersion++
		state.pendingEvent = state.eventVersion
		state.pendingUrgent = state.pendingUrgent || critical
		if state.pendingUrgent {
			state.eventNotBefore = time.Time{}
		} else if state.eventNotBefore.IsZero() {
			state.eventNotBefore = state.lastEventAt.Add(maintenanceEventInterval)
			if !state.eventNotBefore.After(observedAt) {
				state.eventNotBefore = time.Time{}
			}
		}
	}
	c.mu.Unlock()
	if discovered {
		c.enqueue(task.uid, true, false)
	}
	if stored {
		c.offerEvent(task.uid)
	}
}

// storeSQL retains one typed result until its checkpoint token is acknowledged.
func (c *ObservationCoordinator) storeSQL(task coordinatorSQLTask, result coordinatorSQLResult) {
	observedAt := c.options.Clock()
	c.mu.Lock()
	state := c.states[task.uid]
	if state == nil || state.revision != task.revision {
		c.mu.Unlock()
		return
	}
	lane := state.sql[task.lane]
	if lane == nil || lane.attempt != task.attempt || !lane.inFlight {
		c.mu.Unlock()
		return
	}
	lane.inFlight = false
	lane.cancel = nil
	stored := false
	if result.discovery != nil {
		result.discovery.Source = DiscoverySourceLive
		if result.discovery.Err == "" {
			result.discovery.ObservedAt = observedAt
		}
		pending := &coordinatorDiscoveryPending{attempt: task.attempt, result: *result.discovery}
		if task.lane == coordinatorSQLSource {
			state.discovery = pending
		} else {
			state.targetDiscovery = pending
		}
		stored = true
	}
	if result.metadata != nil {
		state.metadata = &coordinatorMetadataPending{attempt: task.attempt, result: *result.metadata}
		stored = true
	}
	if stored {
		state.eventVersion++
		state.pendingEvent = state.eventVersion
		state.pendingUrgent = true
		state.eventNotBefore = time.Time{}
	}
	c.mu.Unlock()
	if stored {
		c.offerEvent(task.uid)
	}
}

// offerEvent clears a pending wake only when the sink accepts that exact version.
func (c *ObservationCoordinator) offerEvent(uid types.UID) {
	c.mu.Lock()
	state := c.states[uid]
	if state == nil || state.pendingEvent == 0 || state.eventOffering {
		c.mu.Unlock()
		return
	}
	if !state.eventNotBefore.IsZero() && c.options.Clock().Before(state.eventNotBefore) {
		c.mu.Unlock()
		return
	}
	version := state.pendingEvent
	urgent := state.pendingUrgent
	state.pendingUrgent = false
	key := state.key
	sink := c.options.EventSink
	if sink == nil {
		state.pendingEvent = 0
		state.eventNotBefore = time.Time{}
		c.mu.Unlock()
		return
	}
	state.eventOffering = true
	c.mu.Unlock()
	accepted := sink(key)
	c.mu.Lock()
	if state := c.states[uid]; state != nil {
		state.eventOffering = false
		if !accepted {
			state.pendingUrgent = state.pendingUrgent || urgent
		} else {
			acceptedAt := c.options.Clock()
			state.lastEventAt = acceptedAt
			if state.pendingEvent == version {
				state.pendingEvent = 0
				state.pendingUrgent = false
				state.eventNotBefore = time.Time{}
			} else if state.pendingUrgent {
				state.eventNotBefore = time.Time{}
			} else {
				state.eventNotBefore = acceptedAt.Add(maintenanceEventInterval)
			}
		}
	}
	c.mu.Unlock()
}

// retryPendingEvents reoffers urgent results after backpressure and releases
// coalesced maintenance results when their per-CR interval has elapsed.
func (c *ObservationCoordinator) retryPendingEvents() {
	c.mu.Lock()
	uids := make([]types.UID, 0)
	for uid, state := range c.states {
		if state.pendingEvent != 0 && !state.eventOffering {
			uids = append(uids, uid)
		}
	}
	c.mu.Unlock()
	for _, uid := range uids {
		c.offerEvent(uid)
	}
}

// captureLocked copies a high-watermark-bounded immutable view under the coordinator lock.
func (c *ObservationCoordinator) captureLocked(uid types.UID, now time.Time) ObservationCapture {
	state := c.states[uid]
	if state == nil {
		return ObservationCapture{DirectLevels: DirectLevelView{Samples: map[DirectSubscriptionKey]DirectSample{}}}
	}
	capture := ObservationCapture{
		DirectEdges:  append([]DirectSample(nil), state.edges...),
		DirectLevels: DirectLevelView{Revision: state.revision, Samples: map[DirectSubscriptionKey]DirectSample{}},
	}
	for key, sample := range state.levels {
		direct := state.direct[key]
		if direct == nil || sample.Revision != state.revision {
			continue
		}
		freshFor := 3 * direct.subscription.Cadence
		if freshFor <= 0 || (c.options.MonitorInterval > 0 && c.options.MonitorInterval < freshFor) {
			freshFor = c.options.MonitorInterval
		}
		if freshFor > 0 && now.After(sample.ObservedAt) && now.Sub(sample.ObservedAt) >= freshFor {
			continue
		}
		capture.DirectLevels.Samples[key] = sample
	}
	if len(capture.DirectEdges) > 0 {
		capture.Token.DirectHighWatermark = capture.DirectEdges[len(capture.DirectEdges)-1].Sequence
	}
	if state.discovery != nil {
		result := state.discovery.result
		result.Readers = append([]string(nil), result.Readers...)
		result.Endpoints = copyStringMap(result.Endpoints)
		capture.Discovery = &result
		capture.Token.DiscoveryAttempt = state.discovery.attempt
	}
	if state.targetDiscovery != nil {
		result := state.targetDiscovery.result
		result.Readers = append([]string(nil), result.Readers...)
		result.Endpoints = copyStringMap(result.Endpoints)
		capture.TargetDiscovery = &result
		capture.Token.TargetDiscoveryAttempt = state.targetDiscovery.attempt
	}
	if state.metadata != nil {
		result := state.metadata.result
		if result.SourceSupported != nil {
			supported := *result.SourceSupported
			result.SourceSupported = &supported
		}
		capture.MetadataFunc = &result
		capture.Token.MetadataFuncAttempt = state.metadata.attempt
	}
	return capture
}

// ackLocked advances direct and typed-result high-watermarks after checkpoint success.
func (c *ObservationCoordinator) ackLocked(uid types.UID, token ObservationToken) {
	state := c.states[uid]
	if state == nil {
		return
	}
	if token.DirectHighWatermark != 0 {
		kept := state.edges[:0]
		for _, sample := range state.edges {
			if sample.Sequence > token.DirectHighWatermark {
				kept = append(kept, sample)
			}
		}
		state.edges = kept
	}
	if state.discovery != nil && state.discovery.attempt == token.DiscoveryAttempt {
		state.discovery = nil
	}
	if state.targetDiscovery != nil && state.targetDiscovery.attempt == token.TargetDiscoveryAttempt {
		state.targetDiscovery = nil
	}
	if state.metadata != nil && state.metadata.attempt == token.MetadataFuncAttempt {
		state.metadata = nil
	}
}
