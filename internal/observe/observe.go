// The single assembly point for one reconcile pass's facts. Only this
// package builds Snapshot; control never receives hand-copied fields.
// Adding a Snapshot field and filling it here is one and the same batch.
package observe

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// SQLDiscoverer, HostMonitor, and RDS observers are the injected external
// observation sources. Fakes satisfy them in tests; the real
// implementations live in sql.go, monitor.go, and rds.go.
type SQLDiscoverer interface {
	Discover(ctx context.Context, cr *v1alpha1.PgBouncerAurora) DiscoveryObservation
}

// TargetSQLDiscoverer is the independent target-cluster SQL lane. It reuses
// the SQL implementation but deliberately excludes metadataFunc, which belongs
// only to the source connection.
type TargetSQLDiscoverer interface {
	DiscoverTarget(ctx context.Context, cr *v1alpha1.PgBouncerAurora, target TargetDiscoveryTarget) DiscoveryObservation
}

// TargetDiscoveryTarget is the slow RDS inventory needed to bootstrap fast
// target SQL discovery. SQL remains the role and membership authority.
type TargetDiscoveryTarget struct {
	DeploymentIdentifier string
	ClusterIdentifier    string
	WriterEndpoint       string
	ReaderEndpoint       string
	Port                 int32
}

// TargetDiscoveryGate coalesces repeated 100ms/1s permissions while one query
// for the same CR is already in flight.
type TargetDiscoveryGate struct {
	mu       sync.Mutex
	inFlight map[types.NamespacedName]bool
}

// NewTargetDiscoveryGate returns a process-scoped target SQL concurrency gate.
func NewTargetDiscoveryGate() *TargetDiscoveryGate {
	return &TargetDiscoveryGate{inFlight: map[types.NamespacedName]bool{}}
}

// start consumes one execution slot for a CR; false means another query owns
// the slot and this permission is coalesced rather than queued.
func (g *TargetDiscoveryGate) start(key types.NamespacedName) bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.inFlight == nil {
		g.inFlight = map[types.NamespacedName]bool{}
	}
	if g.inFlight[key] {
		return false
	}
	g.inFlight[key] = true
	return true
}

// done releases the CR slot after the target query returns or fails.
func (g *TargetDiscoveryGate) done(key types.NamespacedName) {
	if g == nil {
		return
	}
	g.mu.Lock()
	delete(g.inFlight, key)
	g.mu.Unlock()
}

// HostMonitor checks the given instance endpoints directly and owns the
// probe-wire maintenance duties Observe drives once per pass. All four are
// compile-time contract: an implementation cannot silently miss the metadata
// production, the pass-wide prune, or the CR-deletion cleanup — the drops
// behind the 2026-07-23 metadata delivery incident. Fakes embed
// NoopProbeMaintenance to opt out explicitly.
type HostMonitor interface {
	Check(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoints map[string]string, port int32) MonitorObservation
	// CheckMetadataFunc produces the paced fast-switchover metadata answer,
	// or nil when the cadence has not elapsed.
	CheckMetadataFunc(ctx context.Context, cr *v1alpha1.PgBouncerAurora) *MetadataFuncCheck
	// PruneProbes applies the pass-wide retained wire set.
	PruneProbes(cr *v1alpha1.PgBouncerAurora, retained map[ProbeTarget]bool)
	// ForgetProbes closes everything a deleted CR owned.
	ForgetProbes(namespace, name string)
}

// NoopProbeMaintenance is the explicit opt-out for HostMonitor fakes that
// only probe: metadata, pruning, and deletion cleanup do nothing.
type NoopProbeMaintenance struct{}

func (NoopProbeMaintenance) CheckMetadataFunc(context.Context, *v1alpha1.PgBouncerAurora) *MetadataFuncCheck {
	return nil
}
func (NoopProbeMaintenance) PruneProbes(*v1alpha1.PgBouncerAurora, map[ProbeTarget]bool) {}
func (NoopProbeMaintenance) ForgetProbes(string, string)                                 {}

// ImmediateRDSObserver supplies the one bounded RDS observation requested by
// control. Periodic RDS reads still belong to runtime's central worker.
type ImmediateRDSObserver interface {
	ObserveImmediate(ctx context.Context, cr *v1alpha1.PgBouncerAurora, scope RDSImmediateScope) RDSObservation
}

// RDSPeriodicObserver is the central worker's dependency. Splitting the two
// interfaces makes an ordinary reconcile unable to start a periodic AWS call.
type RDSPeriodicObserver interface {
	ObservePeriodic(ctx context.Context, cr *v1alpha1.PgBouncerAurora) RDSObservation
}

// RDSBatchPeriodicObserver is the optional central-worker path. A batch is
// already scoped to one operator region, so the implementation may combine
// due CRs into one source/target describe set without changing the per-CR
// status projection at the caller.
type RDSBatchPeriodicObserver interface {
	ObservePeriodicBatch(ctx context.Context, crs []v1alpha1.PgBouncerAurora) map[types.NamespacedName]RDSObservation
}

// RDSPeriodicDueChecker lets the central worker cheaply prefilter its cached
// CR list without duplicating cadence rules outside observe. The observer
// still rechecks due state after the worker's uncached read before any API call.
type RDSPeriodicDueChecker interface {
	PeriodicDue(cr *v1alpha1.PgBouncerAurora) bool
}

// UpgradeTriggerKind is the scheduler-owned authorization kind for a new
// agent-image campaign. Ordinary Kubernetes watches and topology ticks never
// create one.
type UpgradeTriggerKind string

const (
	UpgradeTriggerNone         UpgradeTriggerKind = ""
	UpgradeTriggerStartupCheck UpgradeTriggerKind = "StartupCheck"
	UpgradeTriggerStartup      UpgradeTriggerKind = "Startup"
	UpgradeTriggerCron         UpgradeTriggerKind = "Cron"
)

// UpgradeTrigger is an authorization fact, not merely an event label. The
// scheduler captures manager self-readiness once on the leader and attaches it
// to the authorization so control never reads Kubernetes or reinterprets the
// manager lifecycle.
type UpgradeTrigger struct {
	Kind    UpgradeTriggerKind
	Manager ManagerSelfObservation
}

// AllowsStart reports whether this is one of the two explicit campaign start
// authorities.
func (t UpgradeTrigger) AllowsStart() bool {
	return t.Kind == UpgradeTriggerStartup || t.Kind == UpgradeTriggerCron
}

// AllowsCheck reports whether the scheduler explicitly authorized an agent
// compatibility/image-drift check. StartupCheck deliberately does not permit
// a campaign: a CR with upgradeWindow waits for cron before changing an
// existing Deployment.
func (t UpgradeTrigger) AllowsCheck() bool {
	return t.Kind == UpgradeTriggerStartupCheck || t.AllowsStart()
}

// UpgradeTriggerSource transfers the scheduler's process-local trigger to the
// one Snapshot assembled for a reconcile. The source owns clock/cron state;
// observe only stamps the resulting fact.
type UpgradeTriggerSource interface {
	TakeUpgradeTrigger(types.NamespacedName) UpgradeTrigger
}

// MonitorScope controls whether a monitor pass checks the complete durable
// topology or only the transient targets selected by control.
type MonitorScope string

const (
	MonitorScopeFull        MonitorScope = "Full"
	MonitorScopeTargetsOnly MonitorScope = "TargetsOnly"
)

// ObservationTrigger is the scheduler-owned permission to spend one SQL
// discovery and/or direct-monitor pass. MonitorTargets are transient observed
// coordinates forwarded by a pure control request for corroboration; no
// topology phase or scenario name crosses the runtime/observe boundary.
type ObservationTrigger struct {
	DiscoveryDue       bool
	TargetDiscoveryDue bool
	MonitorDue         bool
	RDSImmediate       RDSImmediateScope
	MonitorScope       MonitorScope
	MonitorTargets     map[string]string
}

// ObservationLaneRequest schedules one observation lane no earlier than the
// given control timestamp. A zero timestamp means no request.
type ObservationLaneRequest struct {
	NotBefore time.Time
}

// MonitorLaneRequest adds the scope and transient coordinates needed by the
// direct-monitor lane. Timing remains independent from every SQL/RDS lane.
type MonitorLaneRequest struct {
	ObservationLaneRequest
	Scope   MonitorScope
	Targets map[string]string
}

// RDSImmediateScope selects the API set for the single immediate RDS lane.
type RDSImmediateScope uint8

const (
	RDSImmediateNone RDSImmediateScope = iota
	RDSImmediateCore
	RDSImmediateBlueGreen
)

// String names the scope for logs so one line tells which caller paid.
func (s RDSImmediateScope) String() string {
	switch s {
	case RDSImmediateCore:
		return "core"
	case RDSImmediateBlueGreen:
		return "blueGreen"
	default:
		return "none"
	}
}

// RDSImmediateLaneRequest adds API scope to the single immediate RDS lane.
type RDSImmediateLaneRequest struct {
	ObservationLaneRequest
	Scope RDSImmediateScope
}

// Merge keeps the earliest due time and the broadest requested API scope.
func (r RDSImmediateLaneRequest) Merge(candidate RDSImmediateLaneRequest) RDSImmediateLaneRequest {
	if r.NotBefore.IsZero() || (!candidate.NotBefore.IsZero() && candidate.NotBefore.Before(r.NotBefore)) {
		r.NotBefore = candidate.NotBefore
	}
	if candidate.Scope > r.Scope {
		r.Scope = candidate.Scope
	}
	return r
}

// ObservationRequest is control's lane-by-lane schedule. Runtime may coalesce
// repeated requests for the same lane, but it must never let an earlier lane
// consume a later lane.
type ObservationRequest struct {
	Discovery       ObservationLaneRequest
	TargetDiscovery ObservationLaneRequest
	Monitor         MonitorLaneRequest
	RDSImmediate    RDSImmediateLaneRequest
}

func (r ObservationRequest) Any() bool {
	return !r.Discovery.NotBefore.IsZero() ||
		!r.TargetDiscovery.NotBefore.IsZero() ||
		!r.Monitor.NotBefore.IsZero() ||
		!r.RDSImmediate.NotBefore.IsZero()
}

// DiscoverySource identifies how the SQL topology facts in a Snapshot were
// obtained. Cached facts can preserve an already accepted topology, but they
// cannot create a new metadataFunc or reader-admission fact.
type DiscoverySource string

const (
	DiscoverySourceNone   DiscoverySource = "None"
	DiscoverySourceLive   DiscoverySource = "Live"
	DiscoverySourceCached DiscoverySource = "Cached"
)

// ObservationTriggerSource transfers the scheduler's one-shot monitor due
// fact to the snapshot assembled for a reconcile. A nil source keeps direct
// observer tests self-contained by monitoring every call.
type ObservationTriggerSource interface {
	TakeObservationTrigger(types.NamespacedName, time.Time) ObservationTrigger
}

// ManagerSelfReader observes the leader manager Pod's own runtime identity.
// It is separate from per-CR workload observation because it belongs to the
// operator process, not the managed data plane.
type ManagerSelfReader interface {
	ObserveSelf(context.Context) ManagerSelfObservation
}

// Observer is the one assembler of Snapshot. Every source it needs is a
// field here — adding a Snapshot field means wiring its producer here in
// the same change.
type Observer struct {
	Client client.Client
	SQL    SQLDiscoverer
	Hosts  HostMonitor
	RDS    ImmediateRDSObserver
	Now    func() time.Time
	// TargetDiscoveryGate is shared by every reconcile handled by this manager
	// and prevents overlapping target SQL queries for one CR.
	TargetDiscoveryGate *TargetDiscoveryGate
	// UpgradeTriggers supplies startup checks and startup/cron campaign
	// authorizations. It is absent in unit tests and ordinary reconciles,
	// which then carry no trigger.
	UpgradeTriggers UpgradeTriggerSource
	// ObservationTriggers supplies the normal or control-requested monitor
	// cadence. It is absent in direct unit tests, where each Observe call is a
	// deliberate monitor pass.
	ObservationTriggers ObservationTriggerSource
	// ManagerSelf supplies the actual leader Pod image and revision facts.
	// Observe calls it only when a campaign may start/continue or a missing
	// role needs the default agent image, never on ordinary steady passes.
	ManagerSelf ManagerSelfReader
	// DiscoveryInterval is stamped onto every Snapshot (see the field there).
	DiscoveryInterval time.Duration
	// MonitorInterval is the normal direct-probe cadence. Control uses it to
	// decide whether a durable health fact is still Fresh on a watch-only pass.
	MonitorInterval time.Duration
	// BlueGreenSwitchTimeout is the hard ceiling measured from the actual
	// Green writer publish. Zero keeps control's default.
	BlueGreenSwitchTimeout time.Duration
	// BlueGreenSwitchResumeTimeout bounds how long an acked writer hold waits
	// for the Green writer to open. Zero keeps control's default.
	BlueGreenSwitchResumeTimeout time.Duration
	// RDSRefreshInterval / RDSBlueGreenInterval are the status.rds cache
	// freshness windows (same flags as the RDS worker's cadence): cache
	// data older than its window is not trusted as a current fact — the
	// pass abstains instead. Zero means the default.
	RDSRefreshInterval   time.Duration
	RDSBlueGreenInterval time.Duration
}

// Observe collects every fact for one pass. Reads only; failures land in
// the snapshot as facts, never abort the pass.
func (o Observer) Observe(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (Snapshot, error) {
	s := Snapshot{
		Now:                          o.Now(),
		Resource:                     cr,
		DiscoveryInterval:            o.DiscoveryInterval,
		MonitorInterval:              o.MonitorInterval,
		BlueGreenSwitchTimeout:       o.BlueGreenSwitchTimeout,
		BlueGreenSwitchResumeTimeout: o.BlueGreenSwitchResumeTimeout,
	}
	trigger := o.observationTrigger(cr, s.Now)
	s.Trigger = trigger
	if o.UpgradeTriggers != nil {
		s.UpgradeTrigger = o.UpgradeTriggers.TakeUpgradeTrigger(types.NamespacedName{
			Namespace: cr.Namespace,
			Name:      cr.Name,
		})
		if s.UpgradeTrigger.Manager.Observed {
			s.Manager = s.UpgradeTrigger.Manager
		}
	}
	// The durable RDS cache is available before any network lane starts. This
	// lets an already-known green target begin its direct probe in parallel
	// with SQL discovery and a bounded immediate RDS call.
	s.RDS = o.mergeRDSCache(cr, RDSObservation{Outcome: RDSOutcomeSkipped}, s.Now)
	// SQL discovery and direct monitoring are independent read lanes. Monitor
	// consumes the durable member cache from status, never this pass's discovery
	// result, so a slow cluster endpoint cannot delay direct checks of every
	// known instance. Ordinary RDS data is also read from that durable cache;
	// only an already-open window can add one inline immediate observation.
	discoveryDone := make(chan DiscoveryObservation, 1)
	if o.SQL != nil && trigger.DiscoveryDue {
		go func() { discoveryDone <- o.SQL.Discover(ctx, cr) }()
	}
	targetDiscoveryDone := make(chan DiscoveryObservation, 1)
	targetDiscoveryStarted := false
	target, targetAvailable := o.targetDiscoveryTarget(cr, s.RDS)
	if o.SQL != nil && trigger.TargetDiscoveryDue && targetAvailable {
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if o.TargetDiscoveryGate.start(key) {
			targetDiscoveryStarted = true
			go func() {
				defer o.TargetDiscoveryGate.done(key)
				discoverer, ok := o.SQL.(TargetSQLDiscoverer)
				if !ok {
					targetDiscoveryDone <- DiscoveryObservation{
						Ran:                  true,
						DeploymentIdentifier: target.DeploymentIdentifier,
						Err:                  "target SQL discovery is not supported",
					}
					return
				}
				targetDiscoveryDone <- discoverer.DiscoverTarget(ctx, cr, target)
			}()
		}
	}
	monitorDone := make(chan MonitorObservation, 1)
	if o.Hosts != nil && trigger.MonitorDue {
		go func() { monitorDone <- o.monitor(ctx, cr, trigger.MonitorScope, trigger.MonitorTargets) }()
	}
	// One green plan per pass: probeGreen and the retained-wire set below
	// must see the same targets, or pruning would close planned wires.
	greenPlan := planGreenProbes(cr, trigger.MonitorScope)
	greenDone := make(chan greenProbeResult, 1)
	greenStarted := false
	if o.Hosts != nil && trigger.MonitorDue {
		if len(greenPlan.probes) > 0 {
			greenStarted = true
			go func() { greenDone <- o.probeGreen(ctx, cr, greenPlan) }()
		}
	}
	if o.SQL != nil && trigger.DiscoveryDue {
		s.Discovery = <-discoveryDone
		s.Discovery.Source = DiscoverySourceLive
		if s.Discovery.Err == "" {
			s.Discovery.ObservedAt = s.Now
		}
	}
	if o.SQL == nil || !trigger.DiscoveryDue {
		s.Discovery = o.mergeDiscoveryCache(cr, s.Discovery, s.Now)
	}
	if targetDiscoveryStarted {
		s.BlueGreenTargetDiscovery = <-targetDiscoveryDone
		s.BlueGreenTargetDiscovery.Source = DiscoverySourceLive
		if s.BlueGreenTargetDiscovery.DeploymentIdentifier == "" {
			s.BlueGreenTargetDiscovery.DeploymentIdentifier = target.DeploymentIdentifier
		}
		if s.BlueGreenTargetDiscovery.Err == "" {
			s.BlueGreenTargetDiscovery.ObservedAt = s.Now
		}
	} else {
		s.BlueGreenTargetDiscovery = o.mergeTargetDiscoveryCache(
			cr,
			s.BlueGreenTargetDiscovery,
			targetDiscoveryIdentifier(cr, s.RDS),
		)
	}
	// The synchronous RDS lane runs only from control's one-shot request.
	// Merely having an open window never spends AWS calls.
	if o.RDS != nil && trigger.RDSImmediate != RDSImmediateNone {
		s.RDS = o.mergeImmediateRDS(cr, o.RDS.ObserveImmediate(ctx, cr, trigger.RDSImmediate), s.Now)
	}
	if o.Hosts != nil && trigger.MonitorDue {
		s.SourceMonitor = <-monitorDone
		var green greenProbeResult
		if greenStarted {
			green = <-greenDone
		} else if late := planGreenProbes(cr, trigger.MonitorScope); len(late.probes) > 0 {
			// A first immediate observation may supply green coordinates that did
			// not exist when the parallel lanes started.
			greenPlan = late
			green = o.probeGreen(ctx, cr, late)
		}
		s.BlueGreenTargetMonitor = green.Monitor
		s.BlueGreenCoordinateMonitor = green.Coordinates
		// The paced metadata check is produced exactly once per pass, on the
		// source lane, after the source round released its pooled wires.
		s.SourceMonitor.MetadataFunc = o.Hosts.CheckMetadataFunc(ctx, cr)
		s.Monitor = copyMonitorObservation(s.SourceMonitor)
		mergeMonitorObservation(&s.Monitor, s.BlueGreenTargetMonitor)
		o.Hosts.PruneProbes(cr, retainedProbeTargets(cr, greenPlan, green, o.rdsCacheFresh(cr, s.Now)))
	}
	if o.Client != nil {
		// Reader admission compares a candidate with the published host list,
		// so this read precedes its optional RDS observation. A read error is a
		// fact: it suppresses the urgency request rather than guessing.
		if published, err := o.readPublished(ctx, cr); err != nil {
			s.Published.Err = err.Error()
		} else {
			s.Published = published
		}
	}
	o.observeReaderAdmissionRDS(ctx, cr, &s)
	if o.Client != nil {
		// Kubernetes read failures are facts, not aborts: the
		// error lands on the observation and control holds unsafe mutations.
		if workloads, err := o.readWorkloads(ctx, cr); err != nil {
			s.Workloads.Err = err.Error()
		} else {
			s.Workloads = workloads
		}
	}
	if shouldObserveManagerSelf(&s) && !s.Manager.Observed && o.ManagerSelf != nil {
		s.Manager = o.ManagerSelf.ObserveSelf(ctx)
	}
	return s, nil
}

func (o Observer) observationTrigger(cr *v1alpha1.PgBouncerAurora, now time.Time) ObservationTrigger {
	if o.ObservationTriggers == nil {
		return ObservationTrigger{DiscoveryDue: true, MonitorDue: true}
	}
	return o.ObservationTriggers.TakeObservationTrigger(types.NamespacedName{
		Namespace: cr.Namespace,
		Name:      cr.Name,
	}, now)
}

// mergeDiscoveryCache carries the last accepted SQL topology across a pass
// that did not run discovery. A live failure remains a failure fact and is
// never papered over with the checkpoint.
func (o Observer) mergeDiscoveryCache(cr *v1alpha1.PgBouncerAurora, live DiscoveryObservation, now time.Time) DiscoveryObservation {
	if live.Source == DiscoverySourceLive || live.Ran {
		return live
	}
	if cr == nil || cr.Status.Topology.LastDiscovery.ObservedAt == nil {
		return live
	}
	interval := o.DiscoveryInterval
	if interval <= 0 {
		interval = 3 * time.Second
	}
	if now.Sub(cr.Status.Topology.LastDiscovery.ObservedAt.Time) >= 3*interval {
		return live
	}
	checkpoint := cr.Status.Topology.LastDiscovery
	return DiscoveryObservation{
		Ran:       true,
		Source:    DiscoverySourceCached,
		Writer:    checkpoint.Writer,
		Readers:   append([]string(nil), checkpoint.Readers...),
		Endpoints: copyStringMap(checkpoint.Endpoints),
		Port:      checkpoint.Port,
	}
}

func copyStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

// targetDiscoveryTarget selects only connection bootstrap facts from RDS.
// A Fresh cache may start Prepared discovery; once a durable window exists,
// the same deployment's stored endpoints keep discovery alive across restart
// even when the periodic RDS cache has aged out.
func (o Observer) targetDiscoveryTarget(cr *v1alpha1.PgBouncerAurora, rds RDSObservation) (TargetDiscoveryTarget, bool) {
	if target, ok := targetDiscoveryTargetFromMetadataFunc(cr); ok {
		return target, true
	}
	if target, ok := targetDiscoveryTargetFromRDS(rds.BlueGreen); ok {
		return target, true
	}
	if cr == nil || !hasDurableBlueGreenWindow(cr.Status.BlueGreen) {
		return TargetDiscoveryTarget{}, false
	}
	cache := cr.Status.RDS.BlueGreen
	if cache.DeploymentIdentifier == "" || cache.DeploymentIdentifier != cr.Status.BlueGreen.DeploymentIdentifier {
		return TargetDiscoveryTarget{}, false
	}
	return targetDiscoveryTargetFromCache(cache)
}

// targetDiscoveryTargetFromMetadataFunc reads the green cluster endpoint the
// switchover metadata function reported on the source connection. It is the
// primary bootstrap: the function answers over SQL, so it keeps working when
// the RDS API fails, and the RDS facts stay the fallback for Aurora versions
// without the function. The deployment identity itself still comes from the
// durable window record — the function does not know it.
func targetDiscoveryTargetFromMetadataFunc(cr *v1alpha1.PgBouncerAurora) (TargetDiscoveryTarget, bool) {
	if cr == nil || cr.Status.BlueGreen.MetadataFunc == nil {
		return TargetDiscoveryTarget{}, false
	}
	metadata := cr.Status.BlueGreen.MetadataFunc
	deployment := cr.Status.BlueGreen.DeploymentIdentifier
	if deployment == "" || metadata.TargetEndpoint == "" ||
		(metadata.DeploymentIdentifier != "" && metadata.DeploymentIdentifier != deployment) {
		return TargetDiscoveryTarget{}, false
	}
	return TargetDiscoveryTarget{
		DeploymentIdentifier: deployment,
		WriterEndpoint:       metadata.TargetEndpoint,
		Port:                 metadata.TargetPort,
	}, true
}

func targetDiscoveryTargetFromRDS(view BlueGreenObservation) (TargetDiscoveryTarget, bool) {
	target := TargetDiscoveryTarget{
		DeploymentIdentifier: view.DeploymentIdentifier,
		ClusterIdentifier:    view.TargetClusterIdentifier,
		WriterEndpoint:       view.TargetWriterEndpoint,
		ReaderEndpoint:       view.TargetReaderEndpoint,
		Port:                 view.TargetPort,
	}
	return target, target.DeploymentIdentifier != "" && (target.WriterEndpoint != "" || target.ReaderEndpoint != "")
}

func targetDiscoveryTargetFromCache(cache v1alpha1.RDSCacheBlueGreenStatus) (TargetDiscoveryTarget, bool) {
	target := TargetDiscoveryTarget{
		DeploymentIdentifier: cache.DeploymentIdentifier,
		ClusterIdentifier:    cache.TargetClusterIdentifier,
		WriterEndpoint:       cache.TargetWriterEndpoint,
		ReaderEndpoint:       cache.TargetReaderEndpoint,
		Port:                 cache.TargetPort,
	}
	return target, target.DeploymentIdentifier != "" && (target.WriterEndpoint != "" || target.ReaderEndpoint != "")
}

func hasDurableBlueGreenWindow(status v1alpha1.BlueGreenStatus) bool {
	return status.Source != "" || status.ConfirmedAt != nil || status.CommittedCoordinate != "" ||
		status.SwitchedAt != nil || status.ImmediateAttempt != nil
}

func targetDiscoveryIdentifier(cr *v1alpha1.PgBouncerAurora, rds RDSObservation) string {
	if rds.BlueGreen.DeploymentIdentifier != "" {
		return rds.BlueGreen.DeploymentIdentifier
	}
	if cr != nil {
		return cr.Status.BlueGreen.DeploymentIdentifier
	}
	return ""
}

// mergeTargetDiscoveryCache provides continuity only for the same deployment.
// A live failure remains visible and is never replaced by the checkpoint.
func (o Observer) mergeTargetDiscoveryCache(cr *v1alpha1.PgBouncerAurora, live DiscoveryObservation, deploymentIdentifier string) DiscoveryObservation {
	if live.Source == DiscoverySourceLive || live.Ran || cr == nil || deploymentIdentifier == "" {
		return live
	}
	checkpoint := cr.Status.BlueGreen.TargetDiscovery
	if checkpoint == nil || checkpoint.DeploymentIdentifier != deploymentIdentifier || checkpoint.ObservedAt == nil {
		return live
	}
	return DiscoveryObservation{
		Ran:                  true,
		Source:               DiscoverySourceCached,
		ObservedAt:           checkpoint.ObservedAt.Time,
		DeploymentIdentifier: checkpoint.DeploymentIdentifier,
		Writer:               checkpoint.Writer,
		Readers:              append([]string(nil), checkpoint.Readers...),
		Endpoints:            copyStringMap(checkpoint.Endpoints),
		Port:                 checkpoint.Port,
	}
}

// observeReaderAdmissionRDS asks for one immediate control-plane view only after
// discovery and monitor observed a healthy, not-yet-published reader. Observe
// owns this bounded read; control receives only the resulting fact.
func (o Observer) observeReaderAdmissionRDS(ctx context.Context, cr *v1alpha1.PgBouncerAurora, s *Snapshot) {
	if o.Client == nil || !readerAdmissionNeedsImmediate(*s) {
		return
	}
	if o.RDS == nil {
		return
	}
	result := o.RDS.ObserveImmediate(ctx, cr, RDSImmediateCore)
	result.Immediate = false
	result.ReaderAdmission = true
	s.RDS = o.mergeRDSCache(cr, result, s.Now)
}

// readerAdmissionNeedsImmediate is an observation scheduling fact, deliberately
// narrower than control's membership predicate. It identifies a new healthy
// discovery member only; control still decides whether it may join.
func readerAdmissionNeedsImmediate(s Snapshot) bool {
	if s.Published.Err != "" || !s.Discovery.DiscoveryLive() || !s.Monitor.Ran {
		return false
	}
	if s.RDS.Outcome != RDSOutcomeBusy && s.RDS.Outcome != RDSOutcomeSkipped {
		// Success is fresh already. Timeout/Failed deliberately do not get a
		// second same-pass call; the failed fact reaches control unchanged.
		return false
	}
	published := make(map[string]bool, len(s.Published.Reader.Desired.BackendHosts))
	for _, host := range s.Published.Reader.Desired.BackendHosts {
		name, _, _ := strings.Cut(host, ".")
		published[name] = true
	}
	for _, name := range s.Discovery.Readers {
		if published[name] || s.Discovery.Endpoints[name] == "" {
			continue
		}
		check, ok := s.Monitor.Hosts[name]
		if ok && check.Reachable && (check.ReadOnly || check.InRecovery) {
			return true
		}
	}
	return false
}

func shouldObserveManagerSelf(s *Snapshot) bool {
	if s.Resource == nil {
		return false
	}
	if s.UpgradeTrigger.AllowsCheck() || activeAgentUpgrade(s.Resource.Status.AgentUpgrade) {
		return true
	}
	return strings.TrimSpace(s.Resource.Spec.Agent.Image) == "" &&
		(!s.Workloads.Writer.DeploymentExists || !s.Workloads.Reader.DeploymentExists)
}

func activeAgentUpgrade(status v1alpha1.AgentUpgradeStatus) bool {
	if status.TargetImage == "" {
		return false
	}
	switch status.Phase {
	case v1alpha1.AgentUpgradePhaseRollout,
		v1alpha1.AgentUpgradePhaseUpgrading,
		v1alpha1.AgentUpgradePhaseWaitingForConvergence,
		v1alpha1.AgentUpgradePhaseBlocked:
		return true
	default:
		return false
	}
}

// mergeRDSCache fills the pass's RDS view from the durable status.rds
// cache when the live call did not run this pass. Only a
// cadence denial (Busy/Skipped) is answered from the cache, and only
// while the cache is Fresh — a stale cache abstains, and a Timeout or
// Failed live call keeps its failure fact rather than being papered over.
func (o Observer) mergeRDSCache(cr *v1alpha1.PgBouncerAurora, live RDSObservation, now time.Time) RDSObservation {
	return o.mergeRDS(cr, live, now, true)
}

// mergeImmediateRDS deliberately refuses periodic core-cache fallback. A
// requested transition check needs a current answer or explicit abstention.
func (o Observer) mergeImmediateRDS(cr *v1alpha1.PgBouncerAurora, live RDSObservation, now time.Time) RDSObservation {
	return o.mergeRDS(cr, live, now, false)
}

func (o Observer) mergeRDS(cr *v1alpha1.PgBouncerAurora, live RDSObservation, now time.Time, allowCache bool) RDSObservation {
	if live.Outcome == RDSOutcomeSuccess {
		// A steady refresh skips the B/G lookup between its longer cadence
		// (Checked=false means "not looked") — a fresh
		// B/G cache still answers exists/status. A B/G describe ERROR is
		// not backfilled: the inconclusive fact stands.
		if !live.BlueGreen.Checked && live.BlueGreen.Err == "" {
			if bg, ok := o.cachedBlueGreen(cr, now); ok {
				live.BlueGreen = bg
			}
		}
		return live
	}
	if !allowCache || (live.Outcome != RDSOutcomeBusy && live.Outcome != RDSOutcomeSkipped) {
		return live
	}
	cache := cr.Status.RDS
	coreFresh := o.rdsCacheFresh(cr, now)
	bg, bgFresh := o.cachedBlueGreen(cr, now)
	if !coreFresh && !bgFresh {
		return live
	}
	out := RDSObservation{
		Outcome:         RDSOutcomeSuccess,
		FromCache:       true,
		ReaderAdmission: live.ReaderAdmission,
	}
	if coreFresh {
		out.ObservedAt = cache.RefreshedAt.Time
		out.Writer = cache.ClusterWriter
		out.Instances = instancesFromCache(cache.Instances)
	}
	if bgFresh {
		out.BlueGreen = bg
	}
	return out
}

// rdsCacheFresh is the sole freshness rule for core RDS cache facts. It is
// shared by snapshot composition and monitor target rendering so an expired
// endpoint can neither influence control nor replace composed instance DNS.
func (o Observer) rdsCacheFresh(cr *v1alpha1.PgBouncerAurora, now time.Time) bool {
	if cr == nil || cr.Status.RDS.RefreshedAt == nil {
		return false
	}
	window := o.RDSRefreshInterval
	if window <= 0 {
		window = DefaultRDSRefreshInterval
	}
	return now.Sub(cr.Status.RDS.RefreshedAt.Time) < window
}

// cachedBlueGreen answers the complete raw B/G view from the durable cache
// while it is Fresh. This keeps Prepared mappings available between periodic
// describes without promoting monitor-derived facts into RDS evidence.
func (o Observer) cachedBlueGreen(cr *v1alpha1.PgBouncerAurora, now time.Time) (BlueGreenObservation, bool) {
	cache := cr.Status.RDS
	if cache.BluegreenRefreshedAt == nil {
		return BlueGreenObservation{}, false
	}
	window := o.RDSBlueGreenInterval
	if window <= 0 {
		window = DefaultRDSBlueGreenInterval
	}
	if now.Sub(cache.BluegreenRefreshedAt.Time) >= window {
		return BlueGreenObservation{}, false
	}
	view := BlueGreenObservation{
		Checked:                 true,
		DeploymentIdentifier:    cache.BlueGreen.DeploymentIdentifier,
		TargetClusterIdentifier: cache.BlueGreen.TargetClusterIdentifier,
		TargetWriterEndpoint:    cache.BlueGreen.TargetWriterEndpoint,
		TargetReaderEndpoint:    cache.BlueGreen.TargetReaderEndpoint,
		TargetPort:              cache.BlueGreen.TargetPort,
		FromCache:               true,
		FromImmediateCache:      cache.BlueGreen.Immediate,
		Exists:                  cache.BlueGreen.Exists,
		Status:                  cache.BlueGreen.Status,
		Partial:                 cache.BlueGreen.Partial,
	}
	for _, relation := range cache.BlueGreen.Relations {
		view.Relations = append(view.Relations, BlueGreenRelation{
			SourceName: relation.SourceName,
			TargetName: relation.TargetName,
			Status:     relation.Status,
		})
	}
	for name, metadata := range cache.BlueGreen.TargetInventory {
		if view.TargetMembers == nil {
			view.TargetMembers = map[string]RDSInstance{}
		}
		view.TargetMembers[name] = RDSInstance{
			Status: metadata.Status, AZ: metadata.AZ, DBI: metadata.DBI,
		}
	}
	return view, true
}

// CacheFromObservation folds one RDS observation into the durable
// status.rds cache: a LIVE Success re-stamps the cache (refreshedAt = the
// observation time; the B/G side only when the B/G lookup actually ran),
// everything else — denials, failures, and cache-synthesized results —
// carries the prior cache forward unchanged. Shared by the central RDS
// worker and the reconcile's status projection so the two writers can
// never disagree about what the cache means.
func CacheFromObservation(prior v1alpha1.RDSCacheStatus, obs RDSObservation, now time.Time) v1alpha1.RDSCacheStatus {
	if obs.Outcome != RDSOutcomeSuccess || obs.FromCache {
		return prior
	}
	observedAt := obs.ObservedAt
	if observedAt.IsZero() {
		observedAt = now
	}
	next := v1alpha1.RDSCacheStatus{
		ClusterWriter:        obs.Writer,
		RefreshedAt:          &metav1.Time{Time: observedAt},
		Instances:            cacheInstances(obs.Instances),
		BlueGreen:            prior.BlueGreen,
		BluegreenRefreshedAt: prior.BluegreenRefreshedAt,
	}
	if obs.BlueGreen.Checked && !obs.BlueGreen.FromCache {
		blueGreen := obs.BlueGreen
		next.BlueGreen = v1alpha1.RDSCacheBlueGreenStatus{
			DeploymentIdentifier:    blueGreen.DeploymentIdentifier,
			TargetClusterIdentifier: blueGreen.TargetClusterIdentifier,
			TargetWriterEndpoint:    blueGreen.TargetWriterEndpoint,
			TargetReaderEndpoint:    blueGreen.TargetReaderEndpoint,
			TargetPort:              blueGreen.TargetPort,
			Immediate:               obs.Immediate,
			Exists:                  blueGreen.Exists,
			Status:                  blueGreen.Status,
			Partial:                 blueGreen.Partial,
			Relations:               cacheBlueGreenRelations(blueGreen.Relations),
			TargetInventory:         cacheBlueGreenTargetInventory(blueGreen),
		}
		next.BluegreenRefreshedAt = &metav1.Time{Time: observedAt}
	}
	return next
}

// RDSCallEvents reports one LIVE RDS call as exactly one log line (plan
// 7-12): an immediate call always logs its start and duration; a steady refresh
// logs only what it newly established (a refresh that merely confirms the
// cache is a debug line); a failed call logs its error. Denials, cache
// syntheses, and reader-admission calls produce nothing here — the admission
// path owns its own line. Shared by the reconcile's inline path (via control)
// and the central worker so both describe a call identically.
func RDSCallEvents(prior v1alpha1.RDSCacheStatus, obs RDSObservation, next v1alpha1.RDSCacheStatus) []logging.Event {
	if obs.FromCache || obs.ReaderAdmission {
		return nil
	}
	live := obs.Outcome == RDSOutcomeSuccess ||
		obs.Outcome == RDSOutcomeTimeout ||
		obs.Outcome == RDSOutcomeFailed
	if !live {
		return nil
	}
	attrs := []any{
		"outcome", obs.Outcome,
		"startedAt", obs.ObservedAt.Format(time.RFC3339),
		"duration", obs.Duration.String(),
	}
	source := logging.SourceRDSPeriodic
	if obs.Immediate {
		source = logging.SourceRDSImmediate
		attrs = append(attrs, "scope", obs.ImmediateScope.String())
	}
	if obs.Err != "" {
		return []logging.Event{{
			Source:  source,
			Summary: "observation failed",
			Detail:  "The bounded RDS describe did not complete.",
			Attrs:   attrs,
			Err:     errors.New(obs.Err),
		}}
	}
	if obs.Immediate {
		return []logging.Event{{
			Source:  source,
			Summary: "observation completed",
			Detail:  "One requesting scenario paid for one immediate control-plane read.",
			Attrs:   attrs,
		}}
	}
	changes := CacheChanges(prior, next)
	if len(changes) == 0 {
		return []logging.Event{{
			Source:  source,
			Summary: "refresh confirmed cache",
			Detail:  "The steady refresh found nothing new.",
			Attrs:   attrs,
			Debug:   true,
		}}
	}
	return []logging.Event{{
		Source:  source,
		Summary: "refresh found changes",
		Detail:  "The steady refresh established new control-plane facts.",
		Attrs:   append(attrs, "changes", strings.Join(changes, "; ")),
	}}
}

// CacheChanges lists what a folded RDS refresh newly established compared to
// the prior durable cache — the "new facts" a refresh log reports.
// Each entry is one plain factual sentence fragment; an empty result means
// the refresh confirmed what the cache already said. Shared by the central
// worker and control so both describe a refresh identically.
func CacheChanges(prior, next v1alpha1.RDSCacheStatus) []string {
	var changes []string
	if prior.ClusterWriter != next.ClusterWriter {
		changes = append(changes, "cluster writer "+valueOrNone(prior.ClusterWriter)+" -> "+valueOrNone(next.ClusterWriter))
	}
	for name, instance := range next.Instances {
		before, existed := prior.Instances[name]
		switch {
		case !existed:
			changes = append(changes, "instance "+name+" appeared ("+instance.Status+")")
		case before.Status != instance.Status:
			changes = append(changes, "instance "+name+" status "+valueOrNone(before.Status)+" -> "+valueOrNone(instance.Status))
		case before.DBI != instance.DBI && before.DBI != "" && instance.DBI != "":
			changes = append(changes, "instance "+name+" replaced (dbi "+before.DBI+" -> "+instance.DBI+")")
		}
	}
	for name := range prior.Instances {
		if _, still := next.Instances[name]; !still {
			changes = append(changes, "instance "+name+" gone")
		}
	}
	if !reflect.DeepEqual(prior.BlueGreen, next.BlueGreen) {
		changes = append(changes, "blue/green exists="+boolWord(next.BlueGreen.Exists)+" status="+valueOrNone(next.BlueGreen.Status))
	}
	return changes
}

func valueOrNone(value string) string {
	if value == "" {
		return "(none)"
	}
	return value
}

func boolWord(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func cacheInstances(instances map[string]RDSInstance) map[string]v1alpha1.RDSInstanceStatus {
	if len(instances) == 0 {
		return nil
	}
	out := make(map[string]v1alpha1.RDSInstanceStatus, len(instances))
	for name, instance := range instances {
		out[name] = v1alpha1.RDSInstanceStatus{
			Status:   instance.Status,
			Endpoint: instance.Endpoint,
			Port:     instance.Port,
			AZ:       instance.AZ,
			DBI:      instance.DBI,
		}
	}
	return out
}

func cacheBlueGreenRelations(relations []BlueGreenRelation) []v1alpha1.BlueGreenRelationStatus {
	if len(relations) == 0 {
		return nil
	}
	out := make([]v1alpha1.BlueGreenRelationStatus, 0, len(relations))
	for _, relation := range relations {
		out = append(out, v1alpha1.BlueGreenRelationStatus{
			SourceName: relation.SourceName,
			TargetName: relation.TargetName,
			Status:     relation.Status,
		})
	}
	return out
}

func cacheBlueGreenTargetInventory(view BlueGreenObservation) map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus {
	if len(view.TargetMembers) == 0 {
		return nil
	}
	out := make(map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus, len(view.TargetMembers))
	for name, instance := range view.TargetMembers {
		out[name] = v1alpha1.RDSBlueGreenTargetMetadataStatus{
			Status: instance.Status, AZ: instance.AZ, DBI: instance.DBI,
		}
	}
	return out
}

func instancesFromCache(cached map[string]v1alpha1.RDSInstanceStatus) map[string]RDSInstance {
	if len(cached) == 0 {
		return nil
	}
	out := make(map[string]RDSInstance, len(cached))
	for name, instance := range cached {
		out[name] = RDSInstance{
			Status:   instance.Status,
			Endpoint: instance.Endpoint,
			Port:     instance.Port,
			AZ:       instance.AZ,
			DBI:      instance.DBI,
		}
	}
	return out
}

// monitorEndpoints is the durable member cache to probe directly. Discovery
// projects status.topology; this function deliberately does not read the
// current discovery result, so the monitor lane can run independently. RDS
// may replace a cache member's DNS endpoint, but never introduces an
// RDS-only member into the monitor set.
func monitorEndpoints(cr *v1alpha1.PgBouncerAurora) (map[string]string, int32) {
	return monitorEndpointsWithTargets(cr, MonitorScopeFull, nil, true)
}

// monitorEndpointsWithTargets builds either the complete durable monitor set
// or a transient control-selected subset. Targets accelerate verification but
// never promote a member into durable topology.
func monitorEndpointsWithTargets(cr *v1alpha1.PgBouncerAurora, scope MonitorScope, targets map[string]string, rdsFresh bool) (map[string]string, int32) {
	endpoints := map[string]string{}
	port := cr.Spec.Discovery.Port
	if port <= 0 {
		port = 5432
	}
	addComposed := func(name string) {
		if name == "" {
			return
		}
		endpoints[name] = instanceEndpoint(name, cr.Spec.Discovery.EndpointDomain)
	}
	if scope != MonitorScopeTargetsOnly {
		addComposed(cr.Status.Topology.Writer)
		for _, name := range cr.Status.Topology.Readers {
			addComposed(name)
		}
		for name := range cr.Status.Topology.PendingReaders {
			addComposed(name)
		}
		// A failover window retains its former writer as an explicit monitor
		// target until the window settles. It was a discovered member before the
		// role change, even if the current SQL result no longer lists it.
		addComposed(cr.Status.Failover.OldWriter)
		addComposed(cr.Status.Failover.NewWriter)
		// RDS may enhance a known monitor target only while its core cache is
		// Fresh. Once stale, composed instance DNS is safer than an old endpoint.
		if rdsFresh {
			for name, instance := range cr.Status.RDS.Instances {
				if _, known := endpoints[name]; !known || instance.Endpoint == "" {
					continue
				}
				endpoints[name] = instance.Endpoint
				if instance.Port > 0 {
					port = instance.Port
				}
			}
		}
	}
	for name, endpoint := range targets {
		if name != "" && endpoint != "" {
			endpoints[name] = endpoint
		}
	}
	return endpoints, port
}

// retainedProbeTargets is the one pass-wide answer to "which pooled wires
// stay alive": every source monitor target, the whole green plan (active,
// candidate, and DNS coordinates — even rounds skipped this pass), the IPs
// the DNS round just revealed, and the metadata endpoint, which must survive
// ordinary passes between its paced checks.
func retainedProbeTargets(cr *v1alpha1.PgBouncerAurora, plan greenProbePlan, green greenProbeResult, rdsFresh bool) map[ProbeTarget]bool {
	retained := map[ProbeTarget]bool{}
	sourceEndpoints, sourcePort := monitorEndpointsWithTargets(cr, MonitorScopeFull, nil, rdsFresh)
	for _, endpoint := range sourceEndpoints {
		retained[ProbeTarget{Endpoint: endpoint, Port: sourcePort}] = true
	}
	for _, coords := range plan.probes {
		for _, endpoint := range []string{coords.ip, coords.candidate, coords.dns} {
			if endpoint != "" {
				retained[ProbeTarget{Endpoint: endpoint, Port: plan.port}] = true
			}
		}
	}
	for _, address := range green.VerifiedIPs {
		retained[ProbeTarget{Endpoint: address, Port: plan.port}] = true
	}
	spec := cr.Spec.Discovery
	if endpoint := ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain); endpoint != "" {
		port := spec.Port
		if port <= 0 {
			port = 5432
		}
		retained[ProbeTarget{Endpoint: endpoint, Port: port}] = true
	}
	return retained
}

// monitor runs the independent direct-probe lane over either the durable
// member cache or a control-selected target subset. Observe owns the separate
// green-coordinate lane and merges both results before control runs.
func (o Observer) monitor(ctx context.Context, cr *v1alpha1.PgBouncerAurora, scope MonitorScope, targets map[string]string) MonitorObservation {
	endpoints, port := monitorEndpointsWithTargets(cr, scope, targets, o.rdsCacheFresh(cr, o.Now()))
	return o.Hosts.Check(ctx, cr, endpoints, port)
}

// greenProbeCoords carries both coordinates for one green member: the cached
// verified IP (empty until first discovered via a DNS probe) and the DNS
// endpoint. The two are probed independently so that either one reaching the
// backend keeps the member healthy — a DNS name that flaps during a rename
// never drops a member whose IP still answers, and a relocated IP is
// rediscovered through the DNS probe.
type greenProbeCoords struct {
	ip        string
	candidate string
	dns       string
}

type greenProbePlan struct {
	probes map[string]greenProbeCoords
	port   int32
}

// planGreenProbes pairs each green member's cached verified IP with its DNS
// endpoint. SQL target discovery is the only membership and role source. The
// lifecycle coordinate supplies active/candidate IPs for the same deployment
// and target lane; the legacy name-keyed projection is only a G7 migration
// fallback. A new alias therefore starts at DNS and control joins it back to a
// prior physical coordinate only after identity and role verification.
func planGreenProbes(cr *v1alpha1.PgBouncerAurora, scope MonitorScope) greenProbePlan {
	plan := greenProbePlan{probes: map[string]greenProbeCoords{}}
	instances, writer, ok := targetDiscoveryMembers(cr)
	if !ok {
		return plan
	}
	current := make(map[string]v1alpha1.BlueGreenMemberCoordinateStatus)
	if coordinates := cr.Status.BlueGreen.Coordinates; coordinates != nil {
		for _, coordinate := range coordinates.Members {
			if coordinate.DeploymentIdentifier == cr.Status.BlueGreen.DeploymentIdentifier &&
				coordinate.Lane == v1alpha1.BlueGreenLaneTarget {
				current[coordinate.ObservedLabel] = coordinate
			}
		}
	}
	// A live SQL omission never deletes a probe target: a silent replica
	// status row is not evidence of death, so every durable coordinate stays
	// observed and health alone decides serving.
	for name, coordinate := range current {
		if _, discovered := instances[name]; discovered || coordinate.Endpoint == "" {
			continue
		}
		instances[name] = RDSInstance{Endpoint: coordinate.Endpoint, Port: coordinate.Port}
	}
	// Every Blue/Green cadence probes the complete target SQL role set. Reader
	// membership, health, and IP/DNS movement are transition facts too; limiting
	// a fast pass to the writer leaves the published reader list stale.
	probeAll := true
	plan.port = instances[writer].Port
	for name, instance := range instances {
		if instance.Endpoint == "" || (!probeAll && name != writer) {
			continue
		}
		coords := greenProbeCoords{dns: instance.Endpoint}
		if coordinate, ok := current[name]; ok {
			if coordinate.CoordinatePhase == v1alpha1.BlueGreenCoordinateIPVerified &&
				coordinate.Address != "" && coordinate.ActiveCoordinate == coordinate.Address {
				coords.ip = coordinate.Address
			}
			if coordinate.Candidate != nil && coordinate.Candidate.Address != "" && coordinate.Candidate.Address != coords.ip {
				coords.candidate = coordinate.Candidate.Address
			}
		}
		// Only a verified IP is dialed first. A DNSFallback/DNSUnverified member
		// re-discovers its IP through the DNS probe each pass, so it does not
		// keep redialing an IP that already failed.
		plan.probes[name] = coords
	}
	return plan
}

// targetDiscoveryMembers builds the probe inventory from one deployment-
// scoped SQL checkpoint. RDS joins only optional metadata for already-known
// names and never changes the resulting member set or writer.
func targetDiscoveryMembers(cr *v1alpha1.PgBouncerAurora) (map[string]RDSInstance, string, bool) {
	if cr == nil || cr.Status.BlueGreen.TargetDiscovery == nil {
		return nil, "", false
	}
	checkpoint := cr.Status.BlueGreen.TargetDiscovery
	if checkpoint.DeploymentIdentifier == "" || checkpoint.DeploymentIdentifier != cr.Status.BlueGreen.DeploymentIdentifier ||
		checkpoint.Writer == "" || checkpoint.ObservedAt == nil {
		return nil, "", false
	}
	port := checkpoint.Port
	if port <= 0 {
		port = cr.Spec.Discovery.Port
	}
	if port <= 0 {
		port = 5432
	}
	metadata := map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus{}
	if cr.Status.RDS.BlueGreen.DeploymentIdentifier == checkpoint.DeploymentIdentifier {
		metadata = cr.Status.RDS.BlueGreen.TargetInventory
	}
	names := append([]string{checkpoint.Writer}, checkpoint.Readers...)
	instances := make(map[string]RDSInstance, len(names))
	for _, name := range names {
		endpoint := checkpoint.Endpoints[name]
		if name == "" || endpoint == "" {
			continue
		}
		instance := RDSInstance{Endpoint: endpoint, Port: port}
		if extra, found := metadata[name]; found {
			instance.Status = extra.Status
			instance.AZ = extra.AZ
			instance.DBI = extra.DBI
		}
		instances[name] = instance
	}
	if _, found := instances[checkpoint.Writer]; !found {
		return nil, "", false
	}
	return instances, checkpoint.Writer, true
}

// probeGreen runs one ordered dual-coordinate check per green member. A cached
// verified IP is tried first; DNS is touched only when that IP is absent or
// fails, and a DNS-revealed address gets one direct verification attempt. The
// merged HostCheck is reachable when either coordinate answers. This separates
// "which coordinate is live" from "is the member alive" without paying for a
// DNS probe on every healthy-IP pass.
type greenProbeResult struct {
	Monitor     MonitorObservation
	Coordinates BlueGreenCoordinateMonitorObservation
	// VerifiedIPs are the addresses the DNS round revealed and this pass
	// dialed to verify; the retained-wire set keeps them pooled.
	VerifiedIPs []string
}

func (o Observer) probeGreen(ctx context.Context, cr *v1alpha1.PgBouncerAurora, plan greenProbePlan) greenProbeResult {
	if len(plan.probes) == 0 {
		return greenProbeResult{}
	}

	// Round 1: every cached verified IP, probed together for concurrency.
	ipTargets := map[string]string{}
	for name, coords := range plan.probes {
		if coords.ip != "" {
			ipTargets[name] = coords.ip
		}
	}
	var ipResults MonitorObservation
	if len(ipTargets) > 0 {
		ipResults = o.Hosts.Check(ctx, cr, ipTargets, plan.port)
	}

	// A persisted replacement candidate is checked independently from the active
	// IP. This keeps both realities observable until control atomically commits or
	// drops the candidate; one merged HostCheck cannot represent that overlap.
	candidateTargets := map[string]string{}
	for name, coords := range plan.probes {
		if coords.candidate != "" {
			candidateTargets[name] = coords.candidate
		}
	}
	var candidateResults MonitorObservation
	if len(candidateTargets) > 0 {
		candidateResults = o.Hosts.Check(ctx, cr, candidateTargets, plan.port)
	}

	// Round 2: the DNS endpoint for every member whose cached IP was absent or
	// failed. Its inet_server_addr reveals the member's current IP.
	dnsTargets := map[string]string{}
	for name, coords := range plan.probes {
		// A candidate remains a proposal only while the SQL-derived DNS endpoint
		// still points at it. Keep sampling DNS during the overlap even when both
		// direct coordinates answer, so old/new DNS alternation resets continuity.
		if coords.candidate != "" {
			if coords.dns != "" {
				dnsTargets[name] = coords.dns
			}
			continue
		}
		if ip, ok := ipResults.Hosts[name]; ok && directCoordinateVerified(name, coords.ip, plan.port, ip) {
			continue
		}
		if candidate, ok := candidateResults.Hosts[name]; ok && directCoordinateVerified(name, coords.candidate, plan.port, candidate) {
			continue
		}
		if coords.dns != "" {
			dnsTargets[name] = coords.dns
		}
	}
	var dnsResults MonitorObservation
	if len(dnsTargets) > 0 {
		dnsResults = o.Hosts.Check(ctx, cr, dnsTargets, plan.port)
	}

	// Round 3: verify the IP that the DNS probe just revealed, so a freshly
	// discovered or relocated member can promote to a directly-verified IP in
	// this same pass rather than waiting a pass to try the new IP.
	verifyTargets := map[string]string{}
	for name := range plan.probes {
		coords := plan.probes[name]
		if dns, ok := dnsResults.Hosts[name]; ok && dns.Reachable && dns.Address != "" {
			if ip, found := ipResults.Hosts[name]; found && dns.Address == coords.ip && directCoordinateVerified(name, coords.ip, plan.port, ip) {
				continue
			}
			if candidate, found := candidateResults.Hosts[name]; found && dns.Address == coords.candidate && directCoordinateVerified(name, coords.candidate, plan.port, candidate) {
				continue
			}
			verifyTargets[name] = dns.Address
		}
	}
	var verifyResults MonitorObservation
	verifiedIPs := make([]string, 0, len(verifyTargets))
	for _, address := range verifyTargets {
		verifiedIPs = append(verifiedIPs, address)
	}
	if len(verifyTargets) > 0 {
		verifyResults = o.Hosts.Check(ctx, cr, verifyTargets, plan.port)
	}

	// Merge: a reachable IP (cached or freshly verified) is the verified primary
	// wire; only the DNS name reachable is a DNS fallback carrying the observed
	// IP for next pass; neither reachable is left to the health verdict.
	out := MonitorObservation{Ran: true, Hosts: map[string]HostCheck{}}
	coordinates := BlueGreenCoordinateMonitorObservation{
		Ran:   true,
		Hosts: map[string]BlueGreenMemberCoordinateObservation{},
	}
	for name := range plan.probes {
		coords := plan.probes[name]
		ipCheck, ipOK := ipResults.Hosts[name]
		candidateCheck, candidateOK := candidateResults.Hosts[name]
		dnsCheck, dnsOK := dnsResults.Hosts[name]
		verifiedCheck, verifiedOK := verifyResults.Hosts[name]
		activeVerified := ipOK && directCoordinateVerified(name, coords.ip, plan.port, ipCheck)
		candidateVerified := candidateOK && directCoordinateVerified(name, coords.candidate, plan.port, candidateCheck)
		discoveredCheck, discoveredOK := verifiedCheck, verifiedOK
		if dnsOK && dnsCheck.Reachable {
			switch {
			case dnsCheck.Address == coords.ip && activeVerified:
				discoveredCheck, discoveredOK = ipCheck, true
			case dnsCheck.Address == coords.candidate && candidateVerified:
				discoveredCheck, discoveredOK = candidateCheck, true
			}
		}
		discoveredVerified := discoveredOK && directCoordinateVerified(name, dnsCheck.Address, plan.port, discoveredCheck)
		coordinate := BlueGreenMemberCoordinateObservation{
			Active:     coordinateProbeObservation(coords.ip, ipCheck, ipOK),
			Candidate:  coordinateProbeObservation(coords.candidate, candidateCheck, candidateOK),
			DNS:        coordinateProbeObservation(coords.dns, dnsCheck, dnsOK),
			Discovered: coordinateProbeObservation(dnsCheck.Address, discoveredCheck, discoveredOK),
		}
		if activeVerified {
			ipCheck.AddressVerified = true
			out.Hosts[name] = ipCheck
		} else if candidateVerified {
			candidateCheck.AddressVerified = true
			out.Hosts[name] = candidateCheck
		} else if dnsOK && dnsCheck.Reachable {
			if discoveredVerified {
				verifiedCheck.AddressVerified = true
				out.Hosts[name] = verifiedCheck
			} else {
				dnsCheck.AddressVerified = false
				out.Hosts[name] = dnsCheck
			}
		} else if ipOK {
			ipCheck.AddressVerified = false
			out.Hosts[name] = ipCheck
		} else if candidateOK {
			candidateCheck.AddressVerified = false
			out.Hosts[name] = candidateCheck
		} else if dnsOK {
			dnsCheck.AddressVerified = false
			out.Hosts[name] = dnsCheck
		}
		coordinate.Active.Check.AddressVerified = activeVerified
		coordinate.Candidate.Check.AddressVerified = candidateVerified
		coordinate.Discovered.Check.AddressVerified = discoveredVerified
		coordinates.Hosts[name] = coordinate
	}
	return greenProbeResult{Monitor: out, Coordinates: coordinates, VerifiedIPs: verifiedIPs}
}

func coordinateProbeObservation(dialed string, check HostCheck, checked bool) BlueGreenCoordinateProbeObservation {
	return BlueGreenCoordinateProbeObservation{Checked: checked, Dialed: dialed, Check: check}
}

func directCoordinateVerified(identity, dialed string, port int32, check HostCheck) bool {
	return identity != "" && dialed != "" && check.Err == "" && check.Reachable && check.Identity == identity && check.Address == dialed &&
		check.Port > 0 && (port <= 0 || check.Port == port)
}

// mergeMonitorObservation overlays the independent Green lane onto the base
// monitor result without changing either lane's scheduling decision.
func mergeMonitorObservation(base *MonitorObservation, extra MonitorObservation) {
	if !extra.Ran {
		return
	}
	base.Ran = true
	if base.Hosts == nil {
		base.Hosts = map[string]HostCheck{}
	}
	for name, check := range extra.Hosts {
		base.Hosts[name] = check
	}
}

// copyMonitorObservation gives the compatibility overlay its own map so a
// target member with the same label cannot overwrite the source raw lane.
func copyMonitorObservation(in MonitorObservation) MonitorObservation {
	out := MonitorObservation{Ran: in.Ran}
	if in.MetadataFunc != nil {
		check := *in.MetadataFunc
		out.MetadataFunc = &check
	}
	if in.Hosts == nil {
		return out
	}
	out.Hosts = make(map[string]HostCheck, len(in.Hosts))
	for name, check := range in.Hosts {
		out.Hosts[name] = check
	}
	return out
}

// Snapshot is everything one pass observed. Facts only — no judgment.
// Failures are facts too: a failed source arrives as its zero value plus
// an error string, never as a skipped control call.
type Snapshot struct {
	Now      time.Time
	Resource *v1alpha1.PgBouncerAurora
	// DiscoveryInterval is the operator's steady observation cadence
	// (--discovery-interval, common to every CR) — carried as a fact so
	// control stays a pure function of the snapshot. Zero means default.
	DiscoveryInterval time.Duration
	// MonitorInterval is the normal direct-probe cadence. When Monitor.Ran is
	// false, control compares durable health timestamps to this value instead
	// of treating an old monitor result as current.
	MonitorInterval time.Duration
	// BlueGreenSwitchTimeout is the hard ceiling measured from the actual
	// Green writer publish. Zero means the control default.
	BlueGreenSwitchTimeout time.Duration
	// BlueGreenSwitchResumeTimeout bounds how long an acked writer hold waits
	// for the Green writer to open. Zero means the control default.
	BlueGreenSwitchResumeTimeout time.Duration
	// UpgradeTrigger is set only by the runtime scheduler's startup or cron
	// path. It is a fact, not a topology verdict.
	UpgradeTrigger UpgradeTrigger
	// Trigger preserves which observation lanes this pass was authorized to
	// spend. Control does not interpret it; reports use it to explain the
	// provenance of a topology change.
	Trigger ObservationTrigger
	// Manager is the leader manager Pod fact used only for agent-image
	// defaulting and campaign safety. It is never a topology input.
	Manager ManagerSelfObservation

	Discovery DiscoveryObservation
	// BlueGreenTargetDiscovery is independent of the source Discovery. Its
	// metadataFunc is always empty and its deployment identity is mandatory.
	BlueGreenTargetDiscovery DiscoveryObservation
	// SourceMonitor and BlueGreenTargetMonitor retain lane-scoped raw facts
	// even when the same observed label exists on both clusters. Blue/Green
	// control reads these fields; Monitor remains the ordinary compatibility
	// overlay until the G7 cleanup removes its legacy target projection.
	SourceMonitor          MonitorObservation
	BlueGreenTargetMonitor MonitorObservation
	// BlueGreenCoordinateMonitor retains the separate active-IP, pending-IP,
	// DNS, and DNS-discovered direct checks that the merged target monitor cannot
	// represent. Control uses it only for the coordinate lifecycle.
	BlueGreenCoordinateMonitor BlueGreenCoordinateMonitorObservation
	Monitor                    MonitorObservation
	RDS                        RDSObservation
	Workloads                  WorkloadObservation
	Published                  PublishedObservation
}

// ManagerSelfObservation describes the leader manager Pod that currently owns
// this process. Image is the image reference from the actual running Pod's
// manager container, not the Deployment template desired value.
type ManagerSelfObservation struct {
	Observed       bool
	Ready          bool
	LatestRevision bool
	Image          string
	Err            string
}

// CanAuthorizeUpgrade is the pure gate used by control. An old or unready
// leader may still observe and project status, but cannot begin or advance an
// agent-image campaign.
func (m ManagerSelfObservation) CanAuthorizeUpgrade() bool {
	return m.Observed && m.Err == "" && m.Ready && m.LatestRevision && m.Image != ""
}

// DiscoveryObservation is the SQL discovery result: what one server said
// the topology is, plus who answered (a first success is never promoted
// to absolute truth without the answering identity).
type DiscoveryObservation struct {
	Ran        bool
	Err        string
	Source     DiscoverySource
	ObservedAt time.Time
	// DeploymentIdentifier is set only for target-cluster discovery and fences
	// its durable checkpoint to one Blue/Green deployment.
	DeploymentIdentifier string
	// Endpoint is the address discovery connected to; ServerIdentity is
	// the answering server's self-reported identity.
	Endpoint       string
	ServerIdentity string
	Writer         string
	Readers        []string
	// Endpoints maps instance names to their connectable endpoints, and
	// Port is the backend port — control builds desired hosts from these,
	// never from bare instance names.
	Endpoints map[string]string
	Port      int32
}

// DiscoveryAvailable reports whether this pass has an accepted SQL topology
// fact, whether from live discovery or a fresh durable checkpoint.
func (d DiscoveryObservation) DiscoveryAvailable() bool {
	if d.Err != "" || d.Writer == "" {
		return false
	}
	return d.Source == DiscoverySourceLive || d.Source == DiscoverySourceCached || (d.Source == "" && d.Ran)
}

// DiscoveryLive reports whether this pass actually ran SQL successfully.
// Only a live answer may admit new members or advance topology facts; a
// cached checkpoint preserves continuity but proves nothing new.
func (d DiscoveryObservation) DiscoveryLive() bool {
	return d.Err == "" && d.Writer != "" && d.DiscoveryAttemptedLive()
}

// DiscoveryAttemptedLive reports that the SQL lane ran this pass, even when
// its result was empty or failed — a live attempt as opposed to a cached or
// unscheduled pass. Blue/Green gates the immediate RDS suspicion budget on
// it, and DiscoveryLive layers the success conditions on top.
func (d DiscoveryObservation) DiscoveryAttemptedLive() bool {
	return d.Source == DiscoverySourceLive || (d.Source == "" && d.Ran)
}

// MetadataFuncCheck is the blue/green fast-switchover metadata function
// result. Capable is false when the function does not exist on this
// Aurora version (a to_regproc existence check, never a version branch).
// Status carries the role=TARGET record's status; empty means no row,
// not capable, or not checked.
type MetadataFuncCheck struct {
	Checked bool
	Capable bool
	Status  string
	Err     string
	// TargetEndpoint and TargetPort come from the TARGET row: the green
	// cluster endpoint, the primary bootstrap for target SQL discovery.
	TargetEndpoint string
	TargetPort     int32
}

// MonitorObservation is the per-host direct check result.
type MonitorObservation struct {
	Ran   bool
	Hosts map[string]HostCheck
	// MetadataFunc is the fast-switchover metadata check when this pass's
	// paced source-wire run executed it; nil means not due this pass.
	MetadataFunc *MetadataFuncCheck
}

// BlueGreenCoordinateMonitorObservation is the unmerged dual-coordinate view
// for target members. A replacement may have a reachable old active IP and a
// separately verified candidate in the same pass, so both facts must survive.
type BlueGreenCoordinateMonitorObservation struct {
	Ran   bool
	Hosts map[string]BlueGreenMemberCoordinateObservation
}

type BlueGreenMemberCoordinateObservation struct {
	Active     BlueGreenCoordinateProbeObservation
	Candidate  BlueGreenCoordinateProbeObservation
	DNS        BlueGreenCoordinateProbeObservation
	Discovered BlueGreenCoordinateProbeObservation
}

// BlueGreenCoordinateProbeObservation identifies both the dialed coordinate
// and the SQL/identity result returned by that exact dial.
type BlueGreenCoordinateProbeObservation struct {
	Checked bool
	Dialed  string
	Check   HostCheck
}

// HostCheck is one host's health facts.
type HostCheck struct {
	Reachable     bool
	ReadOnly      bool
	InRecovery    bool
	Identity      string
	LatencyMillis int64
	Err           string
	// Address is the server's own IP (host(inet_server_addr())) — the
	// green switch coordinate. AddressVerified means a second dial went
	// straight to that IP and answered: only then is the IP trusted as a
	// coordinate (two-step monitor.6).
	Address         string
	Port            int32
	AddressVerified bool
}

// RDS observation outcomes.
const (
	RDSOutcomeSuccess = "Success"
	RDSOutcomeBusy    = "Busy"
	RDSOutcomeSkipped = "Skipped"
	RDSOutcomeTimeout = "Timeout"
	RDSOutcomeFailed  = "Failed"
)

// RDSObservation is the RDS API view of the cluster. Outcome tells what
// this pass's call did (empty means the source is absent); data fields are
// meaningful only on Success, whether from a live describe or a Fresh durable
// status.rds cache (FromCache=true). A stale cache is never promoted.
type RDSObservation struct {
	Outcome    string
	ObservedAt time.Time
	Duration   time.Duration
	// ReaderAdmission marks the one bounded immediate RDS attempt made after a
	// healthy new reader was observed without Fresh metadata. It is a pass fact
	// used for its one admission log, never a retry/state-machine input.
	ReaderAdmission bool
	// Immediate marks a call paced by the immediate floor (an open blue/green or
	// failover window said fresh answers are needed now). A log fact only.
	Immediate bool
	// ImmediateScope records which API set the immediate caller asked for
	// (core or blueGreen). A log fact only, never a control input.
	ImmediateScope RDSImmediateScope
	// Err carries the failure text on Timeout/Failed — a fact, not an error.
	Err string
	// FromCache marks a Success synthesized from the durable status.rds
	// cache (a live call did not run this pass but the cache is Fresh).
	// Consumers treat it like any Success; buildReport must NOT re-stamp
	// refreshedAt from it — only a live observation advances the clock,
	// else a stale cache would keep itself fresh forever.
	FromCache bool

	Writer    string
	Instances map[string]RDSInstance
	BlueGreen BlueGreenObservation
}

// RDSInstance is one instance's control-plane facts.
type RDSInstance struct {
	Status   string
	Endpoint string
	Port     int32
	AZ       string
	// DBI is the immutable DbiResourceId — the physical identity.
	DBI string
}

// BlueGreenObservation is the blue/green deployment view.
//
// Checked separates "the deployment lookup ran conclusively" from "a
// deployment exists": a transient DescribeBlueGreenDeployments
// error leaves Checked=false with Err set, and Exists=false then means
// "unknown", NOT "vanished". Exists=false is only a fact — the switchover
// is truly gone — when Checked=true (both source and target sides answered).
type BlueGreenObservation struct {
	Checked              bool
	DeploymentIdentifier string
	// Target cluster endpoints are RDS bootstrap coordinates for the separate
	// SQL discovery lane. They never determine target roles or membership.
	TargetClusterIdentifier string
	TargetWriterEndpoint    string
	TargetReaderEndpoint    string
	TargetPort              int32
	// FromCache marks a view answered by the durable status.rds cache
	// rather than a live describe — consumers treat it like any Checked
	// view, but buildReport must not re-stamp bluegreenRefreshedAt from
	// it (only a live lookup advances the freshness clock).
	FromCache bool
	// FromImmediateCache marks a Fresh durable view written by this deployment's
	// one-shot immediate observation. Control may use only a same-identifier view
	// to continue an already-open switch.
	FromImmediateCache bool
	Err                string
	Exists             bool
	Status             string
	// Partial means the deployment was found but one or more target cluster
	// or target instance facts were missing from the same response set. The
	// pair metadata remains intact for status, but control must not switch on
	// an incomplete coordinate set.
	Partial bool
	// Relations preserves every AWS SwitchoverDetails row. It is an audit fact,
	// never a routing input; empty source/target values remain meaningful.
	Relations []BlueGreenRelation
	// TargetMembers is the complete target-cluster membership keyed by name.
	// TargetWriter is the independent current role from DBClusterMembers.
	TargetMembers map[string]RDSInstance
	TargetWriter  string
}

// BlueGreenRelation is one raw AWS SwitchoverDetails row.
type BlueGreenRelation struct {
	SourceName string
	TargetName string
	Status     string
}

// WorkloadObservation is the two Deployments and their Pods. Err carries a
// Kubernetes read failure as a fact: the pass
// still reaches control, which holds unsafe mutations rather than aborting.
type WorkloadObservation struct {
	Err    string
	Writer RoleWorkload
	Reader RoleWorkload
}

// RoleWorkload is one role's workload facts.
type RoleWorkload struct {
	DeploymentExists     bool
	DesiredReplicas      int32
	ReadyReplicas        int32
	UpdatedReplicas      int32
	AvailableReplicas    int32
	DeploymentGeneration int64
	ObservedGeneration   int64
	// AgentInitImage and AgentSidecarImage come from the current Deployment
	// template. Control preserves these exact values without a trigger, so a
	// spec image change alone cannot roll an existing role.
	AgentInitImage    string
	AgentSidecarImage string
	Pods              []PodFact
}

// PodFact is one Pod's readiness and ack.
type PodFact struct {
	Name string
	// UID is the Pod's unique identity. T2 reclaim deletes with a UID
	// precondition so a Pod already replaced by a same-name Pod is never
	// mistakenly torn down.
	UID      string
	Ready    bool
	Deleting bool
	// CreatedAt is the Pod's creation time — control excludes a Pod younger
	// than the reclaim timeout so a just-replaced Pod is not deleted again.
	CreatedAt time.Time
	HasAck    bool
	Ack       contract.Ack
}

// PublishedObservation is the currently published desired state per role,
// read back from the role ConfigMaps (durable, restart-safe). Err carries
// a Kubernetes read failure as a fact.
type PublishedObservation struct {
	Err    string
	Writer RolePublished
	Reader RolePublished
}

// RolePublished is one role's published payload, if any.
type RolePublished struct {
	Exists  bool
	Desired contract.Desired
	// PublishedAt is when the current generation was published (from the
	// ConfigMap annotation). Zero when the ConfigMap predates the annotation;
	// the T2 reclaim then falls back to Pod age.
	PublishedAt time.Time
}
