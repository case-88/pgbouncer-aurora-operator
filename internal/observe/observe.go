// The single assembly point for one reconcile pass's facts. Only this
// package builds Snapshot; control never receives hand-copied fields.
// Adding a Snapshot field and filling it here is one and the same batch.
package observe

import (
	"context"
	"errors"
	"hash/fnv"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// TargetDiscoveryTarget is the slow RDS inventory needed to bootstrap fast
// target SQL discovery. SQL remains the role and membership authority.
type TargetDiscoveryTarget struct {
	DeploymentIdentifier string
	ClusterIdentifier    string
	WriterEndpoint       string
	ReaderEndpoint       string
	Port                 int32
}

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

// ObservationTrigger carries the scheduler-owned due RDS immediate fact.
type ObservationTrigger struct {
	RDSImmediate       RDSImmediateScope
	RDSImmediateReason RDSImmediateReason
	RDSImmediateTarget string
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
	Scope       MonitorScope
	Targets     map[string]string
	FirstTarget string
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
		return "Core"
	case RDSImmediateBlueGreen:
		return "BlueGreen"
	default:
		return "None"
	}
}

// RDSImmediateReason names the event that made one supplemental RDS read due.
type RDSImmediateReason string

const (
	RDSImmediateReaderAdmission         RDSImmediateReason = "readerAdmission"
	RDSImmediateFailoverWriter          RDSImmediateReason = "failoverOldWriter"
	RDSImmediateBlueGreenSuspectedStart RDSImmediateReason = "blueGreenSuspectedStart"
	RDSImmediateBlueGreenTerminal       RDSImmediateReason = "blueGreenTerminal"
)

// RDSImmediateLaneRequest adds API scope to the single immediate RDS lane.
type RDSImmediateLaneRequest struct {
	ObservationLaneRequest
	Scope  RDSImmediateScope
	Reason RDSImmediateReason
	Target string
}

// Merge keeps the earliest due time and the broadest requested API scope.
func (r RDSImmediateLaneRequest) Merge(candidate RDSImmediateLaneRequest) RDSImmediateLaneRequest {
	if r.NotBefore.IsZero() || (!candidate.NotBefore.IsZero() && candidate.NotBefore.Before(r.NotBefore)) {
		r.NotBefore = candidate.NotBefore
		r.Reason = candidate.Reason
		r.Target = candidate.Target
	}
	if candidate.Scope > r.Scope {
		r.Scope = candidate.Scope
		r.Reason = candidate.Reason
		r.Target = candidate.Target
	}
	if r.Reason == "" {
		r.Reason = candidate.Reason
		r.Target = candidate.Target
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

// ImmediateTriggerSource transfers only the scheduler-owned due RDS request.
// Direct and fresh-SQL cadence belongs to ObservationCoordinator.
type ImmediateTriggerSource interface {
	TakeImmediateTrigger(types.NamespacedName, time.Time) ObservationTrigger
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
	RDS    ImmediateRDSObserver
	Now    func() time.Time
	// Coordinator owns every direct and fresh-SQL task outside Reconcile.
	Coordinator *ObservationCoordinator
	// ImmediateTriggers is the only scheduler observation input left in a
	// reconcile pass; it carries due RDS immediate provenance only.
	ImmediateTriggers ImmediateTriggerSource
	// UpgradeTriggers supplies startup checks and startup/cron campaign
	// authorizations. It is absent in unit tests and ordinary reconciles,
	// which then carry no trigger.
	UpgradeTriggers UpgradeTriggerSource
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

// Forget releases process-local observation state for a deleted CR.
func (o Observer) Forget(namespace, name string) {
	if o.Coordinator != nil {
		o.Coordinator.ForgetKey(types.NamespacedName{Namespace: namespace, Name: name})
	}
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
	trigger := o.immediateTrigger(cr, s.Now)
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
	// The durable RDS cache is an input to the coordinator plan and to control.
	// RDS immediate remains a later, explicitly requested same-pass exception.
	s.RDS = o.mergeRDSCache(cr, RDSObservation{Outcome: RDSOutcomeSkipped}, s.Now)
	if o.Coordinator != nil {
		plan := o.buildObservationPlan(cr, s.Now)
		o.Coordinator.Sync(cr, plan)
		capture := o.Coordinator.Capture(cr.UID, s.Now)
		s.DirectEdges = capture.DirectEdges
		s.DirectLevels = capture.DirectLevels
		s.ObservationToken = capture.Token
		s.MetadataFunc = capture.MetadataFunc
		if capture.Discovery != nil {
			s.Discovery = *capture.Discovery
		}
		if capture.TargetDiscovery != nil {
			s.BlueGreenTargetDiscovery = *capture.TargetDiscovery
		}
	}
	if s.Discovery.Source != DiscoverySourceLive {
		s.Discovery = o.mergeDiscoveryCache(cr, s.Discovery, s.Now)
	}
	if s.BlueGreenTargetDiscovery.Source != DiscoverySourceLive {
		s.BlueGreenTargetDiscovery = o.mergeTargetDiscoveryCache(
			cr,
			s.BlueGreenTargetDiscovery,
			targetDiscoveryIdentifier(cr, s.RDS),
		)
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
	if o.Client != nil {
		s.ReaderAdmissionDue = readerAdmissionNeedsImmediate(s)
		if s.ReaderAdmissionDue && s.RDS.Immediate {
			s.RDS.ReaderAdmission = true
		}
	}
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

// Ack releases only capture facts already protected by a durable checkpoint.
func (o Observer) Ack(uid types.UID, token ObservationToken) {
	if o.Coordinator != nil {
		o.Coordinator.Ack(uid, token)
	}
}

// Arm gives future direct/discovery work back to the coordinator.
func (o Observer) Arm(uid types.UID, request ObservationRequest) {
	if o.Coordinator != nil {
		o.Coordinator.Arm(uid, request)
	}
}

// ObserveImmediate coalesces a due control request with reader admission and
// adds at most one ticketed RDS answer to the current pass.
func (o Observer) ObserveImmediate(
	ctx context.Context,
	cr *v1alpha1.PgBouncerAurora,
	s Snapshot,
	control RDSImmediateLaneRequest,
) (Snapshot, bool) {
	if s.RDS.Immediate {
		return s, false
	}
	controlDue := !control.NotBefore.IsZero() && !control.NotBefore.After(s.Now)
	request := RDSImmediateLaneRequest{}
	if s.Trigger.RDSImmediate != RDSImmediateNone {
		request = RDSImmediateLaneRequest{
			ObservationLaneRequest: ObservationLaneRequest{NotBefore: s.Now},
			Scope:                  s.Trigger.RDSImmediate,
			Reason:                 s.Trigger.RDSImmediateReason,
			Target:                 s.Trigger.RDSImmediateTarget,
		}
	}
	if controlDue {
		request = request.Merge(control)
	}
	if s.ReaderAdmissionDue {
		request = request.Merge(RDSImmediateLaneRequest{
			ObservationLaneRequest: ObservationLaneRequest{NotBefore: s.Now},
			Scope:                  RDSImmediateCore,
			Reason:                 RDSImmediateReaderAdmission,
		})
	}
	if o.RDS == nil || request.Scope == RDSImmediateNone ||
		request.NotBefore.IsZero() || request.NotBefore.After(s.Now) {
		return s, false
	}
	s.Trigger.RDSImmediate = request.Scope
	s.Trigger.RDSImmediateReason = request.Reason
	s.Trigger.RDSImmediateTarget = request.Target
	result := o.RDS.ObserveImmediate(ctx, cr, request.Scope)
	result.Immediate = true
	result.ImmediateScope = request.Scope
	result.ImmediateReason = request.Reason
	result.ImmediateTarget = request.Target
	s.RDS = o.mergeImmediateRDS(cr, result, s.Now)
	if s.ReaderAdmissionDue {
		s.RDS.ReaderAdmission = true
	}
	return s, true
}

func (o Observer) immediateTrigger(cr *v1alpha1.PgBouncerAurora, now time.Time) ObservationTrigger {
	if o.ImmediateTriggers == nil {
		return ObservationTrigger{}
	}
	return o.ImmediateTriggers.TakeImmediateTrigger(types.NamespacedName{
		Namespace: cr.Namespace,
		Name:      cr.Name,
	}, now)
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

// readerAdmissionNeedsImmediate is an observation scheduling fact, deliberately
// narrower than control's membership predicate. It identifies a new healthy
// discovery member only; runtime merges it with any control request before one
// shared current-pass call.
func readerAdmissionNeedsImmediate(s Snapshot) bool {
	if s.Published.Err != "" || !s.Discovery.DiscoveryLive() {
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
		check, _, ok := s.DirectLevels.Projected(DirectLaneSource, name, "instance")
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

// RDSCallEvents reports one RDS call as exactly one log line. Immediate calls
// include denials because their event and ticket outcome are operational facts;
// periodic cache confirmations remain debug-only.
func RDSCallEvents(prior v1alpha1.RDSCacheStatus, obs RDSObservation, next v1alpha1.RDSCacheStatus, nextRequest RDSImmediateLaneRequest) []logging.Event {
	if obs.FromCache {
		return nil
	}
	if obs.Immediate {
		return immediateRDSCallEvent(prior, obs, next, nextRequest)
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
	if obs.Err != "" {
		return []logging.Event{{
			Source:  logging.SourceRDSPeriodic,
			Summary: "observation failed",
			Attrs:   attrs,
			Err:     errors.New(obs.Err),
		}}
	}
	changes := CacheChanges(prior, next)
	if len(changes) == 0 {
		return []logging.Event{{
			Source:  logging.SourceRDSPeriodic,
			Summary: "refresh confirmed cache",
			Attrs:   attrs,
			Debug:   true,
		}}
	}
	return []logging.Event{{
		Source:  logging.SourceRDSPeriodic,
		Summary: "refresh found changes",
		Attrs:   append(attrs, "changes", strings.Join(changes, "; ")),
	}}
}

func immediateRDSCallEvent(prior v1alpha1.RDSCacheStatus, obs RDSObservation, next v1alpha1.RDSCacheStatus, nextRequest RDSImmediateLaneRequest) []logging.Event {
	apiCalled := obs.Outcome != RDSOutcomeBusy && obs.Outcome != RDSOutcomeSkipped
	attrs := []any{
		"scope", obs.ImmediateScope.String(),
		"reason", string(obs.ImmediateReason),
		"outcome", obs.Outcome,
		"apiCalled", apiCalled,
		"duration", obs.Duration.String(),
		"startedAt", obs.ObservedAt.Format(time.RFC3339),
	}
	if obs.Outcome == RDSOutcomeSuccess {
		if obs.ImmediateScope == RDSImmediateBlueGreen {
			status := obs.BlueGreen.Status
			if status == "" {
				status = "(none)"
			}
			attrs = append(attrs, "deploymentStatus", status)
		}
		if obs.ImmediateReason == RDSImmediateFailoverWriter {
			status := "(missing)"
			if instance, ok := obs.Instances[obs.ImmediateTarget]; ok {
				status = instance.Status
			}
			attrs = append(attrs,
				"oldWriterStatus", status,
				"oldWriterDeleting", strings.Contains(strings.ToLower(status), "delet"),
			)
		}
		if changes := CacheChanges(prior, next); len(changes) > 0 {
			attrs = append(attrs, "changes", strings.Join(changes, "; "))
		}
	}
	if obs.ImmediateReason == RDSImmediateBlueGreenTerminal &&
		nextRequest.Reason == RDSImmediateBlueGreenTerminal &&
		!nextRequest.NotBefore.IsZero() {
		attrs = append(attrs, "nextDue", nextRequest.NotBefore.Format(time.RFC3339))
	}
	event := logging.Event{
		Source:  logging.SourceRDSImmediate,
		Summary: "observation completed",
		Attrs:   attrs,
	}
	if obs.Outcome == RDSOutcomeTimeout || obs.Outcome == RDSOutcomeFailed {
		event.Summary = "observation failed"
		message := obs.Err
		if message == "" {
			message = "RDS immediate " + strings.ToLower(obs.Outcome)
		}
		event.Err = errors.New(message)
	}
	return []logging.Event{event}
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

// buildObservationPlan projects only durable CR facts into coordinator work;
// it never starts I/O or interprets a probe result.
func (o Observer) buildObservationPlan(cr *v1alpha1.PgBouncerAurora, now time.Time) ObservationPlan {
	plan := ObservationPlan{}
	if cr == nil {
		return plan
	}
	spec := cr.Spec.Discovery
	plan.SourceDiscovery = ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain) != ""
	plan.MetadataFunc = plan.SourceDiscovery
	rds := o.mergeRDSCache(cr, RDSObservation{Outcome: RDSOutcomeSkipped}, now)
	if target, ok := o.targetDiscoveryTarget(cr, rds); ok {
		plan.TargetDiscovery = &target
	}
	cadence := o.MonitorInterval
	if cadence <= 0 {
		cadence = 10 * time.Second
	}
	blueGreenTracking := cr.Status.BlueGreen.Phase != "" &&
		cr.Status.BlueGreen.Phase != v1alpha1.BlueGreenSettled &&
		cr.Status.BlueGreen.Phase != v1alpha1.BlueGreenCompleted
	terminalReturn := cr.Status.BlueGreen.ReturnMode != ""
	blueGreenWindowOpen := blueGreenTracking && cr.Status.BlueGreen.Phase != v1alpha1.BlueGreenPrepared
	failoverOpen := cr.Status.Failover.Phase != v1alpha1.FailoverSettled &&
		((cr.Status.Failover.Phase != "" && cr.Status.Failover.Phase != v1alpha1.FailoverStable) ||
			(cr.Status.Failover.OldWriter != "" && cr.Status.Failover.NewWriter != "" && cr.Status.Failover.SwitchedAt != nil))
	switch {
	case blueGreenWindowOpen || failoverOpen:
		cadence = time.Second / 10
	case cr.Status.BlueGreen.Phase == v1alpha1.BlueGreenPrepared:
		cadence = time.Second
	}
	add := func(lane, member, coordinate, endpoint string, port int32, priority int) {
		if member == "" || endpoint == "" {
			return
		}
		expectedIdentity := member
		if strings.HasPrefix(member, "cluster:") {
			expectedIdentity = ""
		}
		plan.Direct = append(plan.Direct, DirectSubscription{
			Key:              DirectSubscriptionKey{Lane: lane, Member: member, Coordinate: coordinate},
			Endpoint:         endpoint,
			Port:             port,
			ExpectedIdentity: expectedIdentity,
			Cadence:          cadence,
			Priority:         priority,
		})
	}

	source, sourcePort := monitorEndpointsWithTargets(cr, MonitorScopeFull, nil, o.rdsCacheFresh(cr, now))
	for member, endpoint := range source {
		priority := 0
		if member == cr.Status.Topology.Writer &&
			(cr.Status.BlueGreen.Phase == v1alpha1.BlueGreenPrepared ||
				cr.Status.BlueGreen.Phase == v1alpha1.BlueGreenSuspected) {
			priority = 1
		}
		if cr.Status.BlueGreen.Phase == v1alpha1.BlueGreenSettling || terminalReturn {
			priority = 1
		}
		if failoverOpen && (member == cr.Status.Failover.OldWriter || member == cr.Status.Failover.NewWriter) {
			priority = 1
		}
		add(DirectLaneSource, member, "instance", endpoint, sourcePort, priority)
	}

	green := planGreenProbes(cr, MonitorScopeFull)
	_, writer, _ := targetDiscoveryMembers(cr)
	for member, coordinates := range green.probes {
		priority := 0
		if member == writer && blueGreenTracking {
			priority = 1
		}
		add(DirectLaneTarget, member, "active", coordinates.ip, green.port, priority)
		add(DirectLaneTarget, member, "candidate", coordinates.candidate, green.port, priority)
		add(DirectLaneTarget, member, "dns", coordinates.dns, green.port, priority)
	}

	if cr.Status.BlueGreen.Phase == v1alpha1.BlueGreenSettling || terminalReturn {
		port := spec.Port
		if port <= 0 {
			port = 5432
		}
		add(DirectLaneHandoff, "cluster:writer", "cluster", ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain), port, 1)
		add(DirectLaneHandoff, "cluster:reader", "cluster-ro", ClusterEndpoint(spec.ClusterName, "cluster-ro", spec.EndpointDomain), port, 1)
	}

	sort.Slice(plan.Direct, func(i, j int) bool {
		a, b := plan.Direct[i], plan.Direct[j]
		if a.Key.Lane != b.Key.Lane {
			return a.Key.Lane < b.Key.Lane
		}
		if a.Key.Member != b.Key.Member {
			return a.Key.Member < b.Key.Member
		}
		return a.Key.Coordinate < b.Key.Coordinate
	})
	hash := fnv.New64a()
	write := func(value string) {
		_, _ = hash.Write([]byte(value))
		_, _ = hash.Write([]byte{0})
	}
	observationPhase := string(cr.Status.BlueGreen.Phase)
	if terminalReturn && (cr.Status.BlueGreen.Phase == v1alpha1.BlueGreenWaiting ||
		cr.Status.BlueGreen.Phase == v1alpha1.BlueGreenSettling) {
		// Waiting was emitted by older operators for an incomplete Jump 2
		// snapshot. Keep it in the same observation revision as Settling so an
		// upgrade cannot discard the remaining cluster endpoint results.
		observationPhase = "terminal-return"
	}
	write(observationPhase)
	write(cr.Status.BlueGreen.DeploymentIdentifier)
	write(cr.Status.BlueGreen.CompletionSource)
	write(cr.Status.BlueGreen.CommittedCoordinate)
	write(string(cr.Status.BlueGreen.ReturnMode))
	write(string(cr.Status.Failover.Phase))
	write(cr.Status.Failover.OldWriter)
	write(cr.Status.Failover.NewWriter)
	write(spec.ClusterName)
	write(spec.EndpointDomain)
	write(strconv.FormatInt(int64(spec.Port), 10))
	write(spec.Database)
	write(spec.SSLMode)
	write(cr.Spec.Secrets.Manager)
	write(strconv.FormatBool(plan.SourceDiscovery))
	write(strconv.FormatBool(plan.MetadataFunc))
	if plan.TargetDiscovery != nil {
		write(plan.TargetDiscovery.DeploymentIdentifier)
		write(plan.TargetDiscovery.ClusterIdentifier)
		write(plan.TargetDiscovery.WriterEndpoint)
		write(plan.TargetDiscovery.ReaderEndpoint)
		write(strconv.FormatInt(int64(plan.TargetDiscovery.Port), 10))
	}
	terminalAt := time.Time{}
	if metadata := cr.Status.BlueGreen.MetadataFunc; metadata != nil &&
		metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted && metadata.ObservedAt != nil {
		terminalAt = metadata.ObservedAt.Time
	} else if cr.Status.BlueGreen.CompletionSource != "" && cr.Status.RDS.BluegreenRefreshedAt != nil {
		terminalAt = cr.Status.RDS.BluegreenRefreshedAt.Time
	}
	if discovered := cr.Status.Topology.LastDiscovery.ObservedAt; !terminalAt.IsZero() && discovered != nil && discovered.Time.After(terminalAt) {
		write("source-after-terminal")
	}
	for _, subscription := range plan.Direct {
		write(subscription.Key.Lane)
		write(subscription.Key.Member)
		write(subscription.Key.Coordinate)
		write(subscription.Endpoint)
		write(strconv.FormatInt(int64(subscription.Port), 10))
		write(subscription.ExpectedIdentity)
		write(strconv.FormatInt(int64(subscription.Cadence), 10))
		write(strconv.Itoa(subscription.Priority))
	}
	plan.Revision = hash.Sum64()
	if plan.Revision == 0 {
		plan.Revision = 1
	}
	for index := range plan.Direct {
		plan.Direct[index].Revision = plan.Revision
	}
	return plan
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
	first  string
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
	// MonitorInterval is the normal direct-probe cadence. Control compares
	// durable health timestamps to this value when no fresh direct level exists.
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
	// Trigger preserves the due RDS immediate provenance for this pass.
	Trigger ObservationTrigger
	// Manager is the leader manager Pod fact used only for agent-image
	// defaulting and campaign safety. It is never a topology input.
	Manager ManagerSelfObservation

	// DirectEdges advance bounded counters exactly once; DirectLevels answer
	// current-state predicates. ObservationToken is acknowledged only after
	// SaveControlCheckpoint succeeds.
	DirectEdges      []DirectSample
	DirectLevels     DirectLevelView
	ObservationToken ObservationToken
	// MetadataFunc is the independent fresh-SQL result. It is not coupled to
	// whether any direct-monitor sample completed in this capture.
	MetadataFunc *MetadataFuncCheck

	Discovery DiscoveryObservation
	// BlueGreenTargetDiscovery is independent of the source Discovery. Its
	// metadataFunc is always empty and its deployment identity is mandatory.
	BlueGreenTargetDiscovery DiscoveryObservation
	RDS                      RDSObservation
	// ReaderAdmissionDue adds Core metadata to this pass's single immediate
	// request. It is an ephemeral observation fact, never durable status.
	ReaderAdmissionDue bool
	Workloads          WorkloadObservation
	Published          PublishedObservation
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
	// SourceSupported is known only after the source capability query ran.
	// False allows later passes in the same deployment to use Green directly.
	SourceSupported *bool
	// GreenRetry and SourceErr are pass-local observability facts. They are
	// never projected into CR status.
	GreenRetry bool
	SourceErr  string
	// TargetEndpoint and TargetPort come from the TARGET row: the green
	// cluster endpoint, the primary bootstrap for target SQL discovery.
	TargetEndpoint string
	TargetPort     int32
}

// MonitorObservation is a compatibility projection assembled from captured
// direct samples for coordinate reduction; it never owns probe execution.
type MonitorObservation struct {
	Ran   bool
	Hosts map[string]HostCheck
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
	// ImmediateReason and ImmediateTarget explain the event and optional
	// instance that caused the call. They are pass-local log facts.
	ImmediateReason RDSImmediateReason
	ImmediateTarget string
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
