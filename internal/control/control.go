// The single decision entrypoint and the only place scenario priority
// lives. Decide takes one Snapshot and returns one complete Decision.
//
// Decide is an arbiter, not a scenario: every scenario
// file evaluates its own entry conditions and returns a verdict; Decide
// reads verdict fields only, merges by priority, and composes the
// Decision. Scenario conditions and target assembly never live here.
//
// Priority: blue/green confirmed > failover > reader fallback >
// reader delete > reader add > steady state. A lower-priority scenario is
// not lost — it is recomputed from the same facts once the higher one ends.
package control

import (
	"sort"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Phase vocabularies are defined in the API package, the persisted source
// of truth. Control aliases them so a scenario
// verdict and the CR status share exactly one type per scenario.
type (
	FailoverPhase  = v1alpha1.FailoverPhase
	BlueGreenPhase = v1alpha1.BlueGreenPhase
	ReaderSetPhase = v1alpha1.ReaderSetPhase
)

const (
	FailoverStable     = v1alpha1.FailoverStable
	FailoverDetected   = v1alpha1.FailoverDetected
	FailoverSwitching  = v1alpha1.FailoverSwitching
	FailoverWaiting    = v1alpha1.FailoverWaiting
	FailoverSettling   = v1alpha1.FailoverSettling
	FailoverSettled    = v1alpha1.FailoverSettled
	FailoverHeld       = v1alpha1.FailoverHeld
	FailoverPublishing = v1alpha1.FailoverPublishing

	BlueGreenPrepared  = v1alpha1.BlueGreenPrepared
	BlueGreenSuspected = v1alpha1.BlueGreenSuspected
	BlueGreenConfirmed = v1alpha1.BlueGreenConfirmed
	BlueGreenSwitching = v1alpha1.BlueGreenSwitching
	BlueGreenHolding   = v1alpha1.BlueGreenHolding
	BlueGreenResuming  = v1alpha1.BlueGreenResuming
	BlueGreenWaiting   = v1alpha1.BlueGreenWaiting
	BlueGreenSettling  = v1alpha1.BlueGreenSettling
	BlueGreenCompleted = v1alpha1.BlueGreenCompleted

	ReaderSetStable     = v1alpha1.ReaderSetStable
	ReaderSetVerifying  = v1alpha1.ReaderSetVerifying
	ReaderSetPublishing = v1alpha1.ReaderSetPublishing
	ReaderSetActive     = v1alpha1.ReaderSetActive
	ReaderSetRemoved    = v1alpha1.ReaderSetRemoved
)

// RoleTarget is one role's complete outcome: whether to publish and the
// full payload (without a generation — apply owns that bookkeeping).
type RoleTarget struct {
	Publish bool
	Desired contract.Desired
}

// MonitorRequest is control's complete request for one direct-probe pass.
// Next asks runtime to arm the next requeue; Targets are transient candidate
// coordinates that are not members of the durable topology cache yet. They
// accelerate corroboration only and never become desired routing by themselves.
type MonitorRequest struct {
	Next    bool
	Targets map[string]string
}

// Decision is the complete verdict of one pass: role targets, the status
// projection, and the requeue pace. apply and runtime execute it without
// recomputing any of it.
type Decision struct {
	Evidence EvidenceVerdict
	Writer   RoleTarget
	Reader   RoleTarget
	// Contract is the safety gate for wire mutations. It is a pure judgment
	// over observed Pod lifecycle/ack facts, never a Kubernetes read here.
	Contract AgentContractVerdict
	// Upgrade owns agent image policy and its durable campaign state.
	Upgrade AgentUpgradeVerdict
	// Workloads is apply's exact render input for the two fixed Deployments
	// and Services. No apply code re-interprets upgrade policy or topology.
	Workloads WorkloadPlan
	// Status is the full projection to copy onto the CR. apply stamps the
	// published generations on top (they are apply's bookkeeping facts).
	Status v1alpha1.PgBouncerAuroraStatus
	// Events is the log-on-change data control derived from the same snapshot.
	// runtime emits it only after apply succeeds; no control code imports a
	// logger or performs a side effect.
	Events []logging.Event
	// ReclaimPods lists the Pods to delete this pass — agents that have not
	// converged on the published generation within the reclaim timeout (T2).
	// Each carries a UID so apply can delete safely.
	ReclaimPods []ReclaimTarget
	// Now is the reconcile clock reading (the snapshot's time). apply stamps
	// it on a newly published generation so the operator's T2 reclaim can
	// measure from publish time, not Pod age.
	Now time.Time
	// Monitor requests one direct monitor fact on the next generic fast
	// requeue. It is already collapsed from scenario verdicts, so runtime does
	// not inspect topology state or name a scenario.
	Monitor      MonitorRequest
	RequeueAfter time.Duration
}

// Decide calls each scenario and merges. Pure: no clients, no clock
// reads, no side effects — and no scenario logic of its own.
func Decide(s observe.Snapshot) Decision {
	d := Decision{
		Now:          s.Now,
		RequeueAfter: requeueAfter(s),
	}
	if s.Resource == nil {
		return d
	}
	health := DecideHealth(s)
	d.Contract = DecideAgentContract(s)
	d.Upgrade = DecideAgentUpgrade(s, d.Contract)
	d.Workloads = d.Upgrade.Workloads
	d.Events = agentUpgradeEvents(s, d.Contract, d.Upgrade)

	// One call per scenario, in priority order. A new scenario adds ONE
	// call here and nothing else — its entry conditions live in its own
	// file, and cross-scenario facts travel as verdict fields, carried
	// but never interpreted by this function.
	d.Evidence = DecideEvidence(s)
	blueGreen := DecideBlueGreen(s, d.Evidence)
	writer := decideWriter(s, d.Evidence, blueGreen, health)
	// Writer payload owner, one per pass: blue/green confirmed > failover
	// > steady. The merge reads verdict fields only.
	if blueGreen.OwnsWriter && !blueGreen.Suspected {
		d.Writer = blueGreen.Target
	} else {
		// A suspected window yields the writer to the failover verdict: an
		// unconfirmed failover holds the last-known-good (empty target), a
		// confirmed one fires the switch.
		d.Writer = writer.Target
	}
	readers := decideReaders(s, d.Evidence, d.Writer, writer, health)
	var readerEvents []logging.Event
	// Reader payload owner: the blue/green jump outranks the
	// failover window's swap, which outranks the reader machine.
	switch {
	case blueGreen.OwnsReader && blueGreen.Reader.Publish:
		d.Reader = blueGreen.Reader
	case writer.Reader.Publish:
		d.Reader = writer.Reader
	default:
		d.Reader = readers.Target
		readerEvents = append(readerMembershipEvents(readers), readerAdmissionEvents(s, readers)...)
	}
	// Contract selection is one CR-global control verdict. Writer and reader
	// always publish the same dialect; apply only serializes this chosen fact.
	if d.Contract.ActiveVersion > 0 {
		d.Writer.Desired.ContractVersion = d.Contract.ActiveVersion
		d.Reader.Desired.ContractVersion = d.Contract.ActiveVersion
	}
	// Serving Pods that never acked the published generation past T2 are
	// reclaimed. Computed from the same observed facts, then
	// suppressed below when the Kubernetes read is incomplete — an unread Pod
	// list must not be mistaken for a stuck agent.
	reclaim, reclaimTick := decideReclaim(s)
	d.ReclaimPods = reclaim
	// Kubernetes facts incomplete (a Pod/Deployment/ConfigMap read failed):
	// publish nothing this pass. Without the published payload
	// the generation bookkeeping could regress, and without the Pod acks the
	// one-shot ack-gating cannot be trusted — so the last-known-good stays
	// on the wire while the topology observation is still projected to
	// status. This runs BEFORE projectStatus so the status desired hosts and
	// generation reflect the suppressed (last-known-good) state, never a host
	// that was decided but never published.
	if s.Published.Err != "" || s.Workloads.Err != "" {
		d.Writer.Publish = false
		d.Reader.Publish = false
		d.ReclaimPods = nil
		d.Workloads.Manage = false
		d.Workloads.AgentOnly = false
		reclaimTick = 0
	}
	// An incompatible or unknown serving agent cannot safely understand a new
	// wire payload. Observe/status continue, but normal mutation waits for an
	// explicit later upgrade trigger rather than self-starting one here.
	if d.Contract.Freeze {
		d.Writer.Publish = false
		d.Reader.Publish = false
		d.ReclaimPods = nil
		d.Workloads.Manage = false
		// A scheduled image campaign is the only mutation that may proceed
		// during a contract freeze, and only as a narrow patch of the two
		// agent image fields on already observed Deployments. This lets an
		// authorized Rollout/Smart campaign repair a bad agent without
		// letting an ordinary reconcile mutate topology/configuration.
		if s.Workloads.Err == "" {
			d.Workloads.AgentOnly = workloadPlanChangesAgentImages(s.Workloads, d.Workloads)
		}
		reclaimTick = 0
	}
	if d.Reader.Publish {
		d.Events = append(d.Events, readerEvents...)
	}
	d.Status = projectStatus(s, d, writer, readers, blueGreen, health)
	// Every durable state change this pass produced becomes one log-on-change
	// event; the projection is compared against what the pass read, so a
	// change logs exactly once — after apply commits it, the next pass sees
	// no delta (plan 7-12, §3.8).
	d.Events = append(d.Events, statusChangeEvents(s, d.Status)...)
	d.Events = append(d.Events, rdsCallEvents(s, d.Status.RDS)...)
	d.Events = append(d.Events, passDebugEvents(s, d)...)
	d.Monitor = MonitorRequest{
		Next:    writer.Tick > 0 || blueGreen.Tick > 0,
		Targets: copyMonitorTargets(writer.MonitorTargets),
	}
	// Pace is a control output too: the fastest scenario tick wins over
	// the steady cadence.
	d.RequeueAfter = fastestTick(d.RequeueAfter, writer.Tick, blueGreen.Tick, reclaimTick)
	return d
}

func copyMonitorTargets(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for name, endpoint := range in {
		out[name] = endpoint
	}
	return out
}

// fastestTick picks the shortest positive duration.
func fastestTick(base time.Duration, ticks ...time.Duration) time.Duration {
	fastest := base
	for _, tick := range ticks {
		if tick > 0 && tick < fastest {
			fastest = tick
		}
	}
	return fastest
}

// endpointOf resolves an instance name to its connectable endpoint —
// shared payload-assembly lookup for the scenario files, not judgment.
func endpointOf(s observe.Snapshot, name string) (string, bool) {
	if name == "" {
		return "", false
	}
	if endpoint, ok := s.Discovery.Endpoints[name]; ok && endpoint != "" {
		return endpoint, true
	}
	if instance, ok := s.RDS.Instances[name]; ok && instance.Endpoint != "" {
		return instance.Endpoint, true
	}
	return "", false
}

func backendPort(s observe.Snapshot) int32 {
	if s.Discovery.Port > 0 {
		return s.Discovery.Port
	}
	if s.Resource.Spec.Discovery.Port > 0 {
		return s.Resource.Spec.Discovery.Port
	}
	return 5432
}

// mergedSettings merges the [pgbouncer] section common -> role override
// . Auth defaults and the admin_users/stats_users merge are
// the agent's render concern (it reads the manager Secret), not the operator's.
func mergedSettings(cr *v1alpha1.PgBouncerAurora, role string) map[string]string {
	return cr.Spec.PgBouncer.ConfigForRole(role).PgBouncer
}

// mergedDatabase merges the wildcard database options common -> role.
func mergedDatabase(cr *v1alpha1.PgBouncerAurora, role string) map[string]string {
	return cr.Spec.PgBouncer.ConfigForRole(role).Database
}

// projectStatus composes the status projection from the snapshot and the
// scenario verdicts. Copy-only downstream: apply stamps the generations.
// statusChangeEvents compares the durable status this pass read with the
// status it projects and reports every state change as one log-on-change
// event (plan 7-12, §3.8): topology established/changed, per-instance health
// verdict flips (with the streak/threshold that produced them), and the
// failover, blue/green, and reader-fallback phase movements. It reads
// projections only — every judgment already happened in the verdicts.
func statusChangeEvents(s observe.Snapshot, next v1alpha1.PgBouncerAuroraStatus) []logging.Event {
	prior := s.Resource.Status
	var events []logging.Event

	if prior.Topology.Writer == "" && next.Topology.Writer != "" {
		events = append(events, logging.Event{
			Summary: "topology established",
			Detail:  "SQL discovery produced the first arbitrated topology for this cluster.",
			Attrs: []any{
				"writer", next.Topology.Writer,
				"readers", strings.Join(next.Topology.Readers, ","),
				"confidence", next.Topology.Confidence,
			},
		})
	} else {
		if prior.Topology.Writer != next.Topology.Writer && next.Topology.Writer != "" {
			events = append(events, logging.Event{
				Summary: "observed writer changed",
				Detail:  "The arbitrated topology reports a different writer than the durable member cache held.",
				Attrs:   []any{"from", prior.Topology.Writer, "to", next.Topology.Writer, "confidence", next.Topology.Confidence},
			})
		}
		if !equalStringSlices(prior.Topology.Readers, next.Topology.Readers) {
			events = append(events, logging.Event{
				Summary: "observed readers changed",
				Detail:  "The arbitrated reader membership differs from the durable member cache.",
				Attrs: []any{
					"from", strings.Join(prior.Topology.Readers, ","),
					"to", strings.Join(next.Topology.Readers, ","),
				},
			})
		}
	}

	failureThreshold, recoveryThreshold := healthPolicy(s)
	for _, name := range sortedHealthNames(next.Topology.Health) {
		instance := next.Topology.Health[name]
		before := prior.Topology.Health[name]
		if before.Phase == instance.Phase {
			continue
		}
		events = append(events, logging.Event{
			Summary: "instance health changed",
			Detail:  "The direct-monitor streak crossed its threshold and the durable health verdict moved.",
			Attrs: []any{
				"instance", name,
				"from", string(healthPhaseOrUnknown(before.Phase)),
				"to", string(healthPhaseOrUnknown(instance.Phase)),
				"failureStreak", instance.FailureStreak,
				"recoveryStreak", instance.RecoveryStreak,
				"failureThreshold", failureThreshold,
				"recoveryThreshold", recoveryThreshold,
			},
		})
	}

	if phaseOrStable(prior.Failover.Phase) != phaseOrStable(next.Failover.Phase) {
		events = append(events, logging.Event{
			Summary: "failover phase changed",
			Detail:  "The failover scenario moved to a new phase.",
			Attrs: []any{
				"from", string(phaseOrStable(prior.Failover.Phase)),
				"to", string(phaseOrStable(next.Failover.Phase)),
				"oldWriter", next.Failover.OldWriter,
				"newWriter", next.Failover.NewWriter,
			},
		})
	}
	if prior.BlueGreen.Phase != next.BlueGreen.Phase {
		events = append(events, logging.Event{
			Summary: "blue/green phase changed",
			Detail:  "The blue/green scenario moved to a new phase.",
			Attrs: []any{
				"from", string(prior.BlueGreen.Phase),
				"to", string(next.BlueGreen.Phase),
				"source", next.BlueGreen.Source,
				"target", next.BlueGreen.PhysicalTarget,
				"committed", next.BlueGreen.CommittedCoordinate,
			},
		})
	}
	if fallbackPhaseOrInactive(prior.Fallback.Phase) != fallbackPhaseOrInactive(next.Fallback.Phase) {
		events = append(events, logging.Event{
			Summary: "reader fallback phase changed",
			Detail:  "The reader list's writer-fallback state moved.",
			Attrs: []any{
				"from", string(fallbackPhaseOrInactive(prior.Fallback.Phase)),
				"to", string(fallbackPhaseOrInactive(next.Fallback.Phase)),
				"targetWriter", next.Fallback.TargetWriter,
			},
		})
	}
	return events
}

// rdsCallEvents reports this pass's LIVE inline RDS call, one line per call
// (plan 7-12). The shared observe.RDSCallEvents shapes the line; the central
// worker logs its own calls the same way in schedule.go.
func rdsCallEvents(s observe.Snapshot, nextCache v1alpha1.RDSCacheStatus) []logging.Event {
	return observe.RDSCallEvents(s.Resource.Status.RDS, s.RDS, nextCache)
}

// passDebugEvents is the dense issue-tracing trail (plan 7-12): one verbose
// line per pass summarizing what each read lane produced and what the pass
// decided. Debug level, so the change-only INFO discipline stays intact.
func passDebugEvents(s observe.Snapshot, d Decision) []logging.Event {
	attrs := []any{
		"confidence", d.Evidence.Confidence,
		"writer", d.Evidence.Writer,
		"readers", strings.Join(d.Evidence.Readers, ","),
		"discoveryRan", s.Discovery.Ran,
		"monitorRan", s.Monitor.Ran,
		"rdsOutcome", s.RDS.Outcome,
		"rdsFromCache", s.RDS.FromCache,
		"publishWriter", d.Writer.Publish,
		"publishReader", d.Reader.Publish,
		"requeueAfter", d.RequeueAfter.String(),
	}
	if s.Discovery.Err != "" {
		attrs = append(attrs, "discoveryErr", s.Discovery.Err)
	}
	if len(d.Evidence.Conflicts) > 0 {
		attrs = append(attrs, "conflicts", strings.Join(d.Evidence.Conflicts, ","))
	}
	return []logging.Event{{
		Summary: "pass evaluated",
		Detail:  "One reconcile pass finished its judgment.",
		Attrs:   attrs,
		Debug:   true,
	}}
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sortedHealthNames(health map[string]v1alpha1.InstanceHealthStatus) []string {
	names := make([]string, 0, len(health))
	for name := range health {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func healthPhaseOrUnknown(phase v1alpha1.HealthPhase) v1alpha1.HealthPhase {
	if phase == "" {
		return v1alpha1.HealthUnknown
	}
	return phase
}

func phaseOrStable(phase v1alpha1.FailoverPhase) v1alpha1.FailoverPhase {
	if phase == "" {
		return v1alpha1.FailoverStable
	}
	return phase
}

func fallbackPhaseOrInactive(phase v1alpha1.FallbackPhase) v1alpha1.FallbackPhase {
	if phase == "" {
		return v1alpha1.FallbackInactive
	}
	return phase
}

func projectStatus(s observe.Snapshot, d Decision, writer WriterVerdict, readers ReaderVerdict, blueGreen BlueGreenVerdict, health HealthVerdict) v1alpha1.PgBouncerAuroraStatus {
	fallback := readerFallbackStatus(s, d.Reader, d.Writer, writer, blueGreen)
	cachedWriter, cachedReaders := projectedTopologyCache(s, d.Evidence)
	return v1alpha1.PgBouncerAuroraStatus{
		ObservedGeneration: s.Resource.Generation,
		Topology: v1alpha1.TopologyStatus{
			Confidence: d.Evidence.Confidence,
			Writer:     cachedWriter,
			Readers:    cachedReaders,
			Conflicts:  append([]string(nil), d.Evidence.Conflicts...),
			Health:     healthForTopology(health, cachedWriter, cachedReaders, writer),
			Streaks:    readers.Streaks,
		},
		Failover:  failoverStatus(writer),
		BlueGreen: blueGreenStatus(s, blueGreen),
		RDS:       projectRDSCache(s),
		ReaderSet: v1alpha1.ReaderSetStatus{
			Phase:   readers.Phase,
			Added:   readers.Added,
			Removed: readers.Removed,
		},
		Transition: transitionStatus(s, writer, readers, blueGreen, fallback),
		Fallback:   fallback,
		Desired: v1alpha1.RolePairStatus{
			Writer: v1alpha1.RoleDesiredStatus{Hosts: desiredHosts(d.Writer, s.Published.Writer, s.Resource.Status.Desired.Writer.Hosts)},
			Reader: v1alpha1.RoleDesiredStatus{Hosts: desiredHosts(d.Reader, s.Published.Reader, s.Resource.Status.Desired.Reader.Hosts)},
		},
		Applied: v1alpha1.AppliedPairStatus{
			Writer: appliedFor(s.Workloads.Writer, s.Published.Writer),
			Reader: appliedFor(s.Workloads.Reader, s.Published.Reader),
		},
		RDSObservation: rdsOutcomeStatus(s),
		AgentUpgrade:   projectAgentUpgrade(s, d.Upgrade),
		Conditions:     statusConditions(s, d.Evidence, fallback, d.Contract),
	}
}

// projectedTopologyCache updates the durable monitor input only with a safe
// topology verdict. A monitor-only or untrusted pass still reports its current
// confidence/conflicts, but it must never erase the last member set that the
// independent monitor worker needs on its next due tick.
func projectedTopologyCache(s observe.Snapshot, evidence EvidenceVerdict) (string, []string) {
	if proceedable(evidence) {
		return evidence.Writer, append([]string(nil), evidence.Readers...)
	}
	return s.Resource.Status.Topology.Writer, append([]string(nil), s.Resource.Status.Topology.Readers...)
}

// healthForTopology keeps direct-monitor facts only for durable monitor
// targets. An active failover window additionally retains its old/new writer
// coordinates until settlement, so monitor can verify the old writer's return
// even while discovery has not listed it as a reader yet.
func healthForTopology(health HealthVerdict, writer string, readers []string, failover WriterVerdict) map[string]v1alpha1.InstanceHealthStatus {
	names := map[string]bool{}
	if writer != "" {
		names[writer] = true
	}
	for _, name := range readers {
		if name != "" {
			names[name] = true
		}
	}
	if failover.WindowOpen {
		if failover.OldWriter != "" {
			names[failover.OldWriter] = true
		}
		if failover.NewWriter != "" {
			names[failover.NewWriter] = true
		}
	}
	if len(names) == 0 {
		return nil
	}
	result := map[string]v1alpha1.InstanceHealthStatus{}
	for name := range names {
		status, ok := health.Status[name]
		if !ok {
			continue
		}
		if status.LastObservedAt != nil {
			status.LastObservedAt = status.LastObservedAt.DeepCopy()
		}
		result[name] = status
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func projectAgentUpgrade(s observe.Snapshot, verdict AgentUpgradeVerdict) v1alpha1.AgentUpgradeStatus {
	prior := s.Resource.Status.AgentUpgrade
	if verdict.Started || activeAgentUpgrade(prior) {
		return v1alpha1.AgentUpgradeStatus{
			Policy:        verdict.Policy,
			TargetImage:   verdict.TargetImage,
			Phase:         verdict.Phase,
			Current:       verdict.Current,
			BlockedReason: verdict.BlockedReason,
		}
	}
	if prior.TargetImage != "" {
		// A completed/None campaign remains an audit record. Crucially, a
		// later spec image change cannot rewrite its target outside a trigger.
		return prior
	}
	return v1alpha1.AgentUpgradeStatus{
		Policy: effectiveAgentUpgradePolicy(s.Resource.Spec.Agent.UpgradePolicy),
		Phase:  v1alpha1.AgentUpgradePhaseNone,
	}
}

// transitionStatus turns the scenario verdicts into exactly one headline.
// It repeats Decide's documented priority for display only: no caller reads
// this status back to choose a target. A durable window timestamp wins for
// failover and blue/green; reader verification uses its durable missing-since
// fact. Other display-only phases retain their prior timestamp when unchanged
// solely to avoid a status write on every reconcile. At-rest BlueGreenPrepared
// remains visible in status.blueGreen but does not hide an actual failover.
func transitionStatus(s observe.Snapshot, writer WriterVerdict, readers ReaderVerdict, blueGreen BlueGreenVerdict, fallback v1alpha1.FallbackStatus) v1alpha1.TransitionStatus {
	var (
		scenario v1alpha1.TransitionScenario
		phase    string
		reason   string
		since    time.Time
	)

	switch {
	case blueGreen.OwnsWriter && !blueGreen.Suspected:
		scenario = v1alpha1.TransitionBlueGreen
		phase = string(blueGreen.Phase)
		reason = blueGreenTransitionReason(blueGreen.Phase)
		since = blueGreen.SwitchedAt
	case writer.Phase != FailoverStable:
		scenario = v1alpha1.TransitionFailover
		phase = string(writer.Phase)
		reason = failoverTransitionReason(writer.Phase)
		since = writer.SwitchedAt
	case blueGreen.Suspected:
		scenario = v1alpha1.TransitionBlueGreen
		phase = string(blueGreen.Phase)
		reason = blueGreenTransitionReason(blueGreen.Phase)
		since = blueGreen.SwitchedAt
	case fallback.Phase != v1alpha1.FallbackInactive:
		scenario = v1alpha1.TransitionReaderFallback
		phase = string(fallback.Phase)
		reason = fallbackTransitionReason(fallback.Phase)
	case readers.Phase != ReaderSetStable:
		scenario = v1alpha1.TransitionReaderSet
		phase = string(readers.Phase)
		reason = readerSetTransitionReason(readers.Phase)
		if readers.Phase == ReaderSetVerifying {
			since = earliestMissingSince(readers.Streaks.ReaderMissingSince)
		}
	default:
		return v1alpha1.TransitionStatus{
			Scenario: v1alpha1.TransitionNone,
			Phase:    string(v1alpha1.ReaderSetStable),
		}
	}

	if since.IsZero() {
		prior := s.Resource.Status.Transition
		if prior.Scenario == scenario && prior.Phase == phase && prior.Reason == reason && prior.Since != nil {
			// The old timestamp is display/dedup bookkeeping only. Control did
			// not consult it to select this scenario or target.
			since = prior.Since.Time
		} else {
			since = s.Now
		}
	}
	status := v1alpha1.TransitionStatus{Scenario: scenario, Phase: phase, Reason: reason}
	if !since.IsZero() {
		at := metav1.NewTime(since)
		status.Since = &at
	}
	return status
}

func earliestMissingSince(missing map[string]metav1.Time) time.Time {
	var earliest time.Time
	for _, since := range missing {
		if since.Time.IsZero() || (!earliest.IsZero() && !since.Time.Before(earliest)) {
			continue
		}
		earliest = since.Time
	}
	return earliest
}

func blueGreenTransitionReason(phase BlueGreenPhase) string {
	switch phase {
	case BlueGreenPrepared:
		return "blue/green deployment is prepared"
	case BlueGreenSuspected:
		return "blue/green switch is suspected"
	case BlueGreenConfirmed:
		return "blue/green switch is confirmed"
	case BlueGreenSwitching:
		return "blue/green backends are switching"
	case BlueGreenHolding:
		return "blue/green writer is held"
	case BlueGreenResuming:
		return "blue/green writer is resuming"
	case BlueGreenWaiting:
		return "blue/green waits for the source writer"
	case BlueGreenSettling:
		return "blue/green coordinates are settling"
	case BlueGreenCompleted:
		return "blue/green switch completed"
	default:
		return "blue/green transition is active"
	}
}

func failoverTransitionReason(phase FailoverPhase) string {
	switch phase {
	case FailoverDetected:
		return "writer change awaits corroboration"
	case FailoverSwitching:
		return "writer failover is switching"
	case FailoverWaiting:
		return "writer failover waits for recovery"
	case FailoverSettling:
		return "writer failover is settling"
	case FailoverSettled:
		return "writer failover is settled"
	case FailoverHeld:
		return "writer routing is held"
	case FailoverPublishing:
		return "writer backend is publishing"
	default:
		return "writer failover is active"
	}
}

func fallbackTransitionReason(phase v1alpha1.FallbackPhase) string {
	switch phase {
	case v1alpha1.FallbackEntering:
		return "reader fallback is entering"
	case v1alpha1.FallbackActive:
		return "reader fallback routes to the writer"
	case v1alpha1.FallbackExiting:
		return "reader fallback is exiting"
	default:
		return "reader fallback is active"
	}
}

func readerSetTransitionReason(phase ReaderSetPhase) string {
	switch phase {
	case ReaderSetVerifying:
		return "reader removal debounce is in progress"
	case ReaderSetPublishing:
		return "reader backend list is publishing"
	case ReaderSetActive:
		return "reader backend list changed"
	case ReaderSetRemoved:
		return "reader backend was removed"
	default:
		return "reader set transition is active"
	}
}

// statusConditions exposes only explicit safety checkpoints. The conditions
// mirror verdict facts; they are never read by control as decision input.
func statusConditions(s observe.Snapshot, evidence EvidenceVerdict, fallback v1alpha1.FallbackStatus, contractVerdict AgentContractVerdict) []metav1.Condition {
	evidenceStatus := metav1.ConditionFalse
	evidenceReason := "EvidenceConfirmed"
	evidenceMessage := "topology evidence is usable"
	switch evidence.Confidence {
	case ConfidenceConflict:
		evidenceStatus = metav1.ConditionTrue
		evidenceReason = "EvidenceConflict"
		evidenceMessage = strings.Join(evidence.Conflicts, "; ")
		if evidenceMessage == "" {
			evidenceMessage = "topology evidence conflicts"
		}
	case ConfidenceUnknown:
		evidenceStatus = metav1.ConditionUnknown
		evidenceReason = "EvidenceUnknown"
		evidenceMessage = "topology evidence is insufficient; last known-good routing is retained"
	case ConfidenceProbable:
		evidenceReason = "EvidenceProbable"
	}

	fallbackStatus := metav1.ConditionFalse
	fallbackReason := "FallbackInactive"
	fallbackMessage := "reader fallback is inactive"
	switch fallback.Phase {
	case v1alpha1.FallbackEntering:
		fallbackStatus = metav1.ConditionTrue
		fallbackReason = "FallbackEntering"
		fallbackMessage = "reader fallback is publishing the writer backend"
	case v1alpha1.FallbackActive:
		fallbackStatus = metav1.ConditionTrue
		fallbackReason = "FallbackActive"
		fallbackMessage = "reader fallback routes to the writer backend"
	case v1alpha1.FallbackExiting:
		fallbackReason = "FallbackExiting"
		fallbackMessage = "reader fallback is restoring reader backends"
	}

	contractStatus := metav1.ConditionTrue
	contractReason := "Compatible"
	contractMessage := contractVerdict.Message
	switch contractVerdict.Phase {
	case AgentContractBootstrap:
		contractStatus = metav1.ConditionUnknown
		contractReason = "Bootstrap"
	case AgentContractPendingAck:
		contractStatus = metav1.ConditionUnknown
		contractReason = "PendingAck"
	case AgentContractServingUnknown:
		contractStatus = metav1.ConditionFalse
		contractReason = "ServingUnknown"
	case AgentContractNoCommon:
		contractStatus = metav1.ConditionFalse
		contractReason = "NoCommonContract"
	}

	return []metav1.Condition{
		projectedCondition(s, v1alpha1.ConditionEvidenceConflict, evidenceStatus, evidenceReason, evidenceMessage),
		projectedCondition(s, v1alpha1.ConditionReaderFallback, fallbackStatus, fallbackReason, fallbackMessage),
		projectedCondition(s, v1alpha1.ConditionAgentContract, contractStatus, contractReason, contractMessage),
	}
}

// projectedCondition preserves LastTransitionTime only for an identical
// display value. The previous condition is not a control input; reusing its
// timestamp prevents a pure steady pass from causing a status-only write.
func projectedCondition(s observe.Snapshot, conditionType v1alpha1.StatusConditionType, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	condition := metav1.Condition{
		Type:               string(conditionType),
		Status:             status,
		ObservedGeneration: s.Resource.Generation,
		LastTransitionTime: metav1.NewTime(s.Now),
		Reason:             reason,
		Message:            message,
	}
	for _, prior := range s.Resource.Status.Conditions {
		if prior.Type == condition.Type && prior.Status == condition.Status && prior.Reason == condition.Reason && prior.Message == condition.Message {
			condition.LastTransitionTime = prior.LastTransitionTime
			break
		}
	}
	return condition
}

// desiredHosts is the status view of a role's desired hosts: this pass's
// target when it publishes, otherwise the last-known-good published payload
// so a no-publish pass (Conflict/Unknown) does not blank the status while
// the ConfigMap keeps serving.
func desiredHosts(target RoleTarget, published observe.RolePublished, priorStatus []string) []string {
	if target.Publish {
		return append([]string(nil), target.Desired.BackendHosts...)
	}
	if published.Exists {
		return append([]string(nil), published.Desired.BackendHosts...)
	}
	// Published state unreadable (a kube read failure): keep the
	// last-known-good already on status rather than blanking it.
	return append([]string(nil), priorStatus...)
}

// projectRDSCache records a LIVE RDS Success into the durable status.rds
// cache and carries the existing cache forward on every other pass — so
// the reconcile's full-status write never wipes what the central worker
// filled. The fold itself is observe.CacheFromObservation, shared with
// the worker so the two writers can never disagree.
func projectRDSCache(s observe.Snapshot) v1alpha1.RDSCacheStatus {
	return observe.CacheFromObservation(s.Resource.Status.RDS, s.RDS, s.Now)
}

// failoverStatus projects the failover verdict; OldWriter/SwitchedAt
// double as the durable window record.
func failoverStatus(writer WriterVerdict) v1alpha1.FailoverStatus {
	status := v1alpha1.FailoverStatus{
		Phase:     writer.Phase,
		OldWriter: writer.OldWriter,
		NewWriter: writer.NewWriter,
	}
	if !writer.SwitchedAt.IsZero() {
		switchedAt := metav1.NewTime(writer.SwitchedAt)
		status.SwitchedAt = &switchedAt
	}
	return status
}

// blueGreenStatus projects the blue/green verdict; the coordinate fields
// and SwitchedAt double as the durable window record.
func blueGreenStatus(s observe.Snapshot, bg BlueGreenVerdict) v1alpha1.BlueGreenStatus {
	status := v1alpha1.BlueGreenStatus{
		Phase:               bg.Phase,
		Source:              bg.Source,
		PhysicalTarget:      bg.PhysicalTarget,
		CommittedCoordinate: bg.Committed,
		Green:               projectGreen(s),
		WritableGreenWriter: projectWritableGreenWriter(s, bg),
	}
	if !bg.SwitchedAt.IsZero() {
		switchedAt := metav1.NewTime(bg.SwitchedAt)
		status.SwitchedAt = &switchedAt
	}
	return status
}

// rdsOutcomeStatus projects the RDS observation outcome — Success, Busy,
// Skipped, Timeout, and Failed stay distinguishable on the CR.
func rdsOutcomeStatus(s observe.Snapshot) v1alpha1.RDSOutcomeStatus {
	status := v1alpha1.RDSOutcomeStatus{
		Outcome:  s.RDS.Outcome,
		Duration: metav1.Duration{Duration: s.RDS.Duration},
	}
	if !s.RDS.ObservedAt.IsZero() {
		observedAt := metav1.NewTime(s.RDS.ObservedAt)
		status.ObservedAt = &observedAt
	}
	return status
}

func appliedFor(workload observe.RoleWorkload, published observe.RolePublished) v1alpha1.RoleAppliedStatus {
	applied := v1alpha1.RoleAppliedStatus{ReadyPods: workload.ReadyReplicas}
	for _, pod := range workload.Pods {
		if pod.Deleting || !pod.HasAck {
			continue
		}
		if published.Exists && pod.Ack.AppliedGeneration == published.Desired.DesiredGeneration {
			applied.AcknowledgedPods++
		}
	}
	return applied
}

// defaultPodReclaim is T2: how long after a publish a serving Pod has to
// converge before the operator deletes it (spec.agent.podReclaimTimeout).
const defaultPodReclaim = 30 * time.Second

// decideReclaim names the Pods to delete: a serving (non-deleting) Pod that
// has NOT acked the published generation for its role (no ack, an older
// generation, or an error ack), once T2 has elapsed since BOTH the Pod was
// created AND the generation was published. A stuck pause phase shows up here
// as non-convergence; a holding ack IS convergence and is left alone.
//
// T2 runs from the later of Pod creation and generation-publish time:
// measuring from Pod age alone would reclaim an hour-old,
// still-serving Pod the instant a new generation is published — before the
// agent could poll and apply it. The publish-time gate gives every Pod T2 to
// converge on a freshly published generation; the creation-time gate still
// gives a just-replaced Pod its boot grace. A missing publish timestamp (a
// ConfigMap predating the annotation) falls back to Pod age alone.
//
// ReclaimTarget identifies a Pod to delete for T2 reclaim. The UID makes the
// delete safe against a same-name replacement: apply deletes only if the UID
// still matches, so a Pod already replaced is never mistakenly torn down.
type ReclaimTarget struct {
	Name string
	UID  string
	Role string
}

// decideReclaim returns the Pods to delete this pass and the soonest time
// until an unconverged Pod crosses T2 (0 = none pending), so control can
// requeue right after the deadline even when the discovery interval is longer.
//
// T2 reclaim is a destructive action, so it is deliberately conservative:
//   - fail-closed: a role with no known publish time is skipped entirely — the
//     T2 clock cannot be trusted, so nothing is reclaimed.
//   - availability: at least one Ready Pod is kept serving per role, so a
//     common failure (every agent stuck) never tears the whole role down.
func decideReclaim(s observe.Snapshot) ([]ReclaimTarget, time.Duration) {
	t2 := s.Resource.Spec.Agent.PodReclaimTimeout.Duration
	if t2 <= 0 {
		t2 = defaultPodReclaim
	}
	var reclaim []ReclaimTarget
	var nextDeadline time.Duration
	roles := []struct {
		name      string
		published observe.RolePublished
		workload  observe.RoleWorkload
	}{
		{contract.RoleWriter, s.Published.Writer, s.Workloads.Writer},
		{contract.RoleReader, s.Published.Reader, s.Workloads.Reader},
	}
	for _, role := range roles {
		if !role.published.Exists {
			continue
		}
		// Fail-closed: without a publish time the destructive T2 gate cannot be
		// trusted, so nothing in this role is reclaimed.
		if role.published.PublishedAt.IsZero() {
			continue
		}
		generation := role.published.Desired.DesiredGeneration
		// Count the Ready, non-deleting Pods so removing a stuck one never
		// drops the role to zero Ready.
		readyRemaining := 0
		for _, pod := range role.workload.Pods {
			if pod.Ready && !pod.Deleting {
				readyRemaining++
			}
		}
		for _, pod := range role.workload.Pods {
			if pod.Deleting {
				continue
			}
			converged := pod.HasAck &&
				pod.Ack.AppliedGeneration == generation &&
				pod.Ack.State != contract.AckStateError
			if converged {
				continue
			}
			// Grace runs from the later of creation and publish.
			grace := laterOf(pod.CreatedAt, role.published.PublishedAt)
			if elapsed := s.Now.Sub(grace); elapsed < t2 {
				// Not yet expired: remember when it will, so control requeues
				// right after the deadline.
				if remaining := t2 - elapsed; nextDeadline == 0 || remaining < nextDeadline {
					nextDeadline = remaining
				}
				continue
			}
			// Expired and stuck. Keep the last Ready Pod: deleting a serving
			// Pod with no healthy sibling would drop the role to zero Ready.
			if pod.Ready && readyRemaining <= 1 {
				continue
			}
			if pod.Ready {
				readyRemaining--
			}
			reclaim = append(reclaim, ReclaimTarget{Name: pod.Name, UID: pod.UID, Role: role.name})
		}
	}
	return reclaim, nextDeadline
}

// laterOf returns the later of two times; a zero time loses to any set time.
func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func requeueAfter(s observe.Snapshot) time.Duration {
	if s.DiscoveryInterval > 0 {
		return s.DiscoveryInterval
	}
	return 3 * time.Second
}
