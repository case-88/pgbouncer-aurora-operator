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
	FailoverStable    = v1alpha1.FailoverStable
	FailoverDetected  = v1alpha1.FailoverDetected
	FailoverSwitching = v1alpha1.FailoverSwitching
	FailoverWaiting   = v1alpha1.FailoverWaiting
	FailoverSettling  = v1alpha1.FailoverSettling
	FailoverSettled   = v1alpha1.FailoverSettled
	FailoverHeld      = v1alpha1.FailoverHeld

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

// MutationMode is the one cross-scenario write permission for a pass.
// Scenario verdicts stay intact; this gate only decides which classes of
// mutation may leave control after all facts have been judged.
type MutationMode string

const (
	MutationFull       MutationMode = "Full"
	MutationAgentOnly  MutationMode = "AgentOnly"
	MutationSuppressed MutationMode = "Suppressed"
)

// MutationVerdict combines the two cross-scenario safety gates once. The
// fact fields make the reason inspectable without free-text parsing.
type MutationVerdict struct {
	Mode                    MutationMode
	PublishedReadIncomplete bool
	WorkloadReadIncomplete  bool
	ContractFreeze          bool
}

// TopologyControlVerdict is the single cross-scenario topology headline.
// Status is projected to the CR; InProgress is the same judgment expressed as
// a control fact for other control machines. No consumer re-parses phase text.
type TopologyControlVerdict struct {
	Status     v1alpha1.TransitionStatus
	InProgress bool
}

// Decision is the complete verdict of one pass: role targets, the status
// projection, and the requeue pace. apply and runtime execute it without
// recomputing any of it.
type Decision struct {
	Evidence EvidenceVerdict
	// Topology is the single cross-scenario transition verdict. Status and
	// other control machines consume this object rather than reconstructing
	// activity from scenario phases.
	Topology TopologyControlVerdict
	Writer   RoleTarget
	Reader   RoleTarget
	// ReaderSetSelected records that the ordinary reader state machine, rather
	// than failover or Blue/Green, owns the final reader payload for this pass.
	// Status projection uses it to avoid reporting an add/remove that was never
	// selected for execution.
	ReaderSetSelected bool
	// Contract is the safety gate for wire mutations. It is a pure judgment
	// over observed Pod lifecycle/ack facts, never a Kubernetes read here.
	Contract AgentContractVerdict
	// Upgrade owns agent image policy and its durable campaign state.
	Upgrade AgentUpgradeVerdict
	// Workloads is apply's exact render input for the two fixed Deployments
	// and Services. No apply code re-interprets upgrade policy or topology.
	Workloads WorkloadPlan
	// Mutation is the common permission applied to wire publication, reclaim,
	// and workload writes after every scenario has produced its verdict.
	Mutation MutationVerdict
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
		Mutation:     MutationVerdict{Mode: MutationSuppressed},
		RequeueAfter: requeueAfter(s),
	}
	if s.Resource == nil {
		return d
	}
	health := DecideHealth(s)
	d.Contract = DecideAgentContract(s)

	// One call per scenario, in priority order. A new scenario adds ONE
	// call here and nothing else — its entry conditions live in its own
	// file, and cross-scenario facts travel as verdict fields, carried
	// but never interpreted by this function.
	d.Evidence = DecideEvidence(s)
	blueGreen := DecideBlueGreen(s, d.Evidence, health)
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
	case blueGreen.OwnsReader:
		// The window owns the readers for its whole life (batch F): even a
		// non-publishing verdict is a deliberate FREEZE, never a fall-through
		// to the ordinary reader machine.
		d.Reader = blueGreen.Reader
	case writer.Reader.Publish:
		d.Reader = writer.Reader
	default:
		d.Reader = readers.Target
		d.ReaderSetSelected = true
		readerEvents = append(readerMembershipEvents(readers), readerAdmissionEvents(s, readers)...)
	}
	// Upgrade receives only one composed fact from topology control. It never
	// inspects failover/BlueGreen/reader phases itself, and topology mutation is
	// never blocked by an image campaign. An authorized campaign remains
	// durable but defers its next unstarted image change until this transition
	// settles.
	fallback := readerFallbackStatus(s, d.Reader, d.Writer, writer, blueGreen)
	projectedReaderSet := readerSetStatus(readers, d.ReaderSetSelected && d.Reader.Publish)
	d.Topology = decideTopologyControl(s, writer, readers, projectedReaderSet, blueGreen, fallback)
	d.Upgrade = decideAgentUpgrade(s, d.Contract, AgentUpgradeGate{
		TopologyTransitionInProgress: d.Topology.InProgress,
	})
	d.Workloads = d.Upgrade.Workloads
	d.Events = agentUpgradeEvents(s, d.Contract, d.Upgrade)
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
	// Kubernetes-read safety and contract safety are cross-scenario gates, not
	// scenarios. Judge them once and apply the resulting permission once before
	// status projection, so status never advertises a target that was suppressed.
	d.Mutation = decideMutation(s, d.Contract, d.Workloads)
	if applyMutationVerdict(&d, d.Mutation) {
		reclaimTick = 0
		// The status projection describes executed intent. Suppression clears
		// role publishes, so only this exceptional path needs a new fallback
		// projection after the gate calculation above.
		fallback = readerFallbackStatus(s, d.Reader, d.Writer, writer, blueGreen)
		projectedReaderSet = readerSetStatus(readers, false)
		d.Topology = decideTopologyControl(s, writer, readers, projectedReaderSet, blueGreen, fallback)
	}
	if d.Reader.Publish {
		d.Events = append(d.Events, readerEvents...)
	}
	d.Status = projectStatus(s, d, writer, readers, blueGreen, health, fallback, projectedReaderSet)
	// Every durable state change this pass produced becomes one log-on-change
	// event; the projection is compared against what the pass read, so a
	// change logs exactly once — after apply commits it, the next pass sees
	// no delta.
	d.Events = append(d.Events, statusChangeEvents(s, d.Status)...)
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

func decideMutation(s observe.Snapshot, contractVerdict AgentContractVerdict, workloads WorkloadPlan) MutationVerdict {
	verdict := MutationVerdict{
		Mode:                    MutationFull,
		PublishedReadIncomplete: s.Published.Err != "",
		WorkloadReadIncomplete:  s.Workloads.Err != "",
		ContractFreeze:          contractVerdict.Freeze,
	}
	switch {
	case verdict.WorkloadReadIncomplete:
		// Agent image repair also needs a complete Deployment/Pod observation.
		verdict.Mode = MutationSuppressed
	case verdict.ContractFreeze && workloadPlanChangesAgentImages(s.Workloads, workloads):
		// A startup/cron-authorized campaign may repair only agent image fields.
		// A failed ConfigMap read does not invalidate the complete workload facts
		// this narrow patch uses.
		verdict.Mode = MutationAgentOnly
	case verdict.PublishedReadIncomplete || verdict.ContractFreeze:
		verdict.Mode = MutationSuppressed
	}
	return verdict
}

// applyMutationVerdict is the single suppression point. It returns whether
// reclaim pacing must be disabled with the suppressed reclaim targets.
func applyMutationVerdict(d *Decision, verdict MutationVerdict) bool {
	if verdict.Mode == MutationFull {
		return false
	}
	d.Writer.Publish = false
	d.Reader.Publish = false
	d.ReclaimPods = nil
	d.Workloads.Manage = false
	d.Workloads.AgentOnly = verdict.Mode == MutationAgentOnly
	return true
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

// desiredForRole wraps a control-selected role target with the CR's pure
// common -> role config merge. Runtime defaults and protected-key validation
// belong to contract/apply; control only assembles the complete desired fact.
func desiredForRole(s observe.Snapshot, role string, hosts []string, mode string) contract.Desired {
	config := s.Resource.Spec.PgBouncer.ConfigForRole(role)
	if len(config.Databases) == 0 {
		config.Databases = map[string]map[string]string{"*": {}}
	}
	return contract.Desired{
		Role:         role,
		BackendHosts: append([]string(nil), hosts...),
		BackendPort:  backendPort(s),
		ApplyMode:    mode,
		Settings:     config.PgBouncer,
		Databases:    config.Databases,
		Users:        config.Users,
		Peers:        config.Peers,
	}
}

// projectStatus composes the status projection from the snapshot and the
// scenario verdicts. Copy-only downstream: apply stamps the generations.
// statusChangeEvents compares the durable status this pass read with the
// status it projects and reports every state change as one log-on-change
// event: topology established/changed, per-instance health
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
				Summary: "durable reader members changed",
				Detail:  "SQL discovery or an explicit removal gate changed the direct-monitor reader member cache.",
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
		from := string(healthPhaseOrUnknown(before.Phase))
		to := string(healthPhaseOrUnknown(instance.Phase))
		events = append(events, logging.Event{
			Summary: "instance health changed: " + name + " " + from + " -> " + to,
			Detail:  "The direct-monitor streak crossed its threshold and the durable health verdict moved.",
			Attrs: []any{
				"failureStreak", instance.FailureStreak,
				"recoveryStreak", instance.RecoveryStreak,
				"failureThreshold", failureThreshold,
				"recoveryThreshold", recoveryThreshold,
			},
		})
	}

	if phaseOrStable(prior.Failover.Phase) != phaseOrStable(next.Failover.Phase) {
		from := string(phaseOrStable(prior.Failover.Phase))
		to := string(phaseOrStable(next.Failover.Phase))
		events = append(events, logging.Event{
			Summary: "failover phase changed: " + from + " -> " + to,
			Detail:  "The failover scenario moved to a new phase.",
			Attrs: []any{
				"oldWriter", next.Failover.OldWriter,
				"newWriter", next.Failover.NewWriter,
			},
		})
	}
	if prior.BlueGreen.Phase != next.BlueGreen.Phase {
		from := phaseLabel(string(prior.BlueGreen.Phase), "None")
		to := phaseLabel(string(next.BlueGreen.Phase), "None")
		events = append(events, logging.Event{
			Summary: "blue/green phase changed: " + from + " -> " + to,
			Detail:  "The blue/green scenario moved to a new phase.",
			Attrs: []any{
				"source", next.BlueGreen.Source,
				"target", next.BlueGreen.PhysicalTarget,
				"committed", next.BlueGreen.CommittedCoordinate,
			},
		})
	}
	if fallbackPhaseOrInactive(prior.Fallback.Phase) != fallbackPhaseOrInactive(next.Fallback.Phase) {
		from := string(fallbackPhaseOrInactive(prior.Fallback.Phase))
		to := string(fallbackPhaseOrInactive(next.Fallback.Phase))
		events = append(events, logging.Event{
			Summary: "reader fallback phase changed: " + from + " -> " + to,
			Detail:  "The reader list's writer-fallback state moved.",
			Attrs: []any{
				"targetWriter", next.Fallback.TargetWriter,
			},
		})
	}
	if readerSetPhaseOrStable(prior.ReaderSet.Phase) != readerSetPhaseOrStable(next.ReaderSet.Phase) &&
		len(next.ReaderSet.Added) == 0 && len(next.ReaderSet.Removed) == 0 {
		from := string(readerSetPhaseOrStable(prior.ReaderSet.Phase))
		to := string(readerSetPhaseOrStable(next.ReaderSet.Phase))
		events = append(events, logging.Event{
			Summary: "reader set phase changed: " + from + " -> " + to,
			Detail:  "The reader membership scenario moved without publishing an add or removal in this pass.",
		})
	}
	return events
}

// passDebugEvents is the dense issue-tracing trail: one verbose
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

func readerSetPhaseOrStable(phase v1alpha1.ReaderSetPhase) v1alpha1.ReaderSetPhase {
	if phase == "" {
		return v1alpha1.ReaderSetStable
	}
	return phase
}

func phaseLabel(phase, fallback string) string {
	if phase == "" {
		return fallback
	}
	return phase
}

func projectStatus(s observe.Snapshot, d Decision, writer WriterVerdict, readers ReaderVerdict, blueGreen BlueGreenVerdict, health HealthVerdict, fallback v1alpha1.FallbackStatus, projectedReaderSet v1alpha1.ReaderSetStatus) v1alpha1.PgBouncerAuroraStatus {
	cachedWriter, cachedReaders := projectedTopologyCache(s, d.Evidence, readers)
	projectedBlueGreen := blueGreenStatus(s, blueGreen)
	return v1alpha1.PgBouncerAuroraStatus{
		ObservedGeneration: s.Resource.Generation,
		Topology: v1alpha1.TopologyStatus{
			Confidence: d.Evidence.Confidence,
			Writer:     cachedWriter,
			Readers:    cachedReaders,
			Conflicts:  append([]string(nil), d.Evidence.Conflicts...),
			Health:     healthForTopology(health, cachedWriter, cachedReaders, writer, projectedBlueGreen),
			Streaks:    readers.Streaks,
		},
		Failover:   failoverStatus(writer),
		BlueGreen:  projectedBlueGreen,
		ReaderSet:  projectedReaderSet,
		Transition: d.Topology.Status,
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

func readerSetStatus(readers ReaderVerdict, executed bool) v1alpha1.ReaderSetStatus {
	// Verifying is an observation state backed by durable missing streaks. It
	// remains visible even while another scenario owns the reader payload.
	if readers.Phase == ReaderSetVerifying {
		return v1alpha1.ReaderSetStatus{Phase: ReaderSetVerifying}
	}
	// Action phases describe a selected write, not a discarded raw verdict.
	if !executed {
		return v1alpha1.ReaderSetStatus{Phase: ReaderSetStable}
	}
	return v1alpha1.ReaderSetStatus{
		Phase:   readers.Phase,
		Added:   append([]string(nil), readers.Added...),
		Removed: append([]string(nil), readers.Removed...),
	}
}

// projectedTopologyCache updates the durable monitor input only with a safe
// topology verdict. A monitor-only or untrusted pass still reports its current
// confidence/conflicts, but it must never erase the last member set that the
// independent monitor worker needs on its next due tick.
func projectedTopologyCache(s observe.Snapshot, evidence EvidenceVerdict, readers ReaderVerdict) (string, []string) {
	writer := s.Resource.Status.Topology.Writer
	if proceedable(evidence) {
		writer = evidence.Writer
	}
	return writer, append([]string(nil), readers.Members...)
}

// healthForTopology keeps direct-monitor facts only for durable monitor
// targets. Active transition coordinates remain durable until their owning
// scenario settles: failover keeps both writers, while Blue/Green keeps every
// projected green instance. Without the latter, removing an Unhealthy green
// reader from the backend list would also erase its health verdict and let the
// next pass admit it again as Unknown.
func healthForTopology(health HealthVerdict, writer string, readers []string, failover WriterVerdict, blueGreen v1alpha1.BlueGreenStatus) map[string]v1alpha1.InstanceHealthStatus {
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
	for _, green := range blueGreen.Green {
		if green.Name != "" {
			names[green.Name] = true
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
		status = copyHealthStatus(status)
		result[name] = status
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func copyHealthStatus(status v1alpha1.InstanceHealthStatus) v1alpha1.InstanceHealthStatus {
	if status.FailingSince != nil {
		status.FailingSince = status.FailingSince.DeepCopy()
	}
	if status.RecoveringSince != nil {
		status.RecoveringSince = status.RecoveringSince.DeepCopy()
	}
	if status.LastObservedAt != nil {
		status.LastObservedAt = status.LastObservedAt.DeepCopy()
	}
	return status
}

// decideTopologyControl turns the scenario verdicts into exactly one
// first-class headline and one in-progress fact.
// It applies Decide's documented priority once. Status remains display-only
// and is never read back to choose a target; InProgress is the typed fact other
// control machines may consume. A durable window timestamp wins for failover
// and blue/green; reader verification uses its durable missing-since fact.
// Other display-only phases retain their prior timestamp when unchanged solely
// to avoid a status write on every reconcile. At-rest BlueGreenPrepared remains
// visible in status.blueGreen but does not hide an actual failover.
func decideTopologyControl(s observe.Snapshot, writer WriterVerdict, readers ReaderVerdict, readerSet v1alpha1.ReaderSetStatus, blueGreen BlueGreenVerdict, fallback v1alpha1.FallbackStatus) TopologyControlVerdict {
	var (
		scenario v1alpha1.TransitionScenario
		phase    string
		reason   string
		since    time.Time
		active   bool
	)

	switch {
	case blueGreen.OwnsWriter && !blueGreen.Suspected:
		scenario = v1alpha1.TransitionBlueGreen
		phase = string(blueGreen.Phase)
		reason = blueGreenTransitionReason(blueGreen.Phase)
		since = blueGreen.SwitchedAt
		active = true
	case writer.Phase != FailoverStable:
		scenario = v1alpha1.TransitionFailover
		phase = string(writer.Phase)
		reason = failoverTransitionReason(writer.Phase)
		since = writer.SwitchedAt
		active = true
	case blueGreen.Suspected:
		scenario = v1alpha1.TransitionBlueGreen
		phase = string(blueGreen.Phase)
		reason = blueGreenTransitionReason(blueGreen.Phase)
		since = blueGreen.SwitchedAt
		active = true
	case fallback.Phase != v1alpha1.FallbackInactive:
		scenario = v1alpha1.TransitionReaderFallback
		phase = string(fallback.Phase)
		reason = fallbackTransitionReason(fallback.Phase)
		active = fallback.Phase == v1alpha1.FallbackEntering || fallback.Phase == v1alpha1.FallbackExiting
	case readerSet.Phase != ReaderSetStable:
		scenario = v1alpha1.TransitionReaderSet
		phase = string(readerSet.Phase)
		reason = readerSetTransitionReason(readerSet.Phase)
		if readerSet.Phase == ReaderSetVerifying {
			since = earliestMissingSince(readers.Streaks.ReaderMissingSince)
		}
		active = true
	default:
		return TopologyControlVerdict{
			Status: v1alpha1.TransitionStatus{
				Scenario: v1alpha1.TransitionNone,
				Phase:    string(v1alpha1.ReaderSetStable),
			},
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
	return TopologyControlVerdict{Status: status, InProgress: active}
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

func requeueAfter(s observe.Snapshot) time.Duration {
	if s.DiscoveryInterval > 0 {
		return s.DiscoveryInterval
	}
	return 3 * time.Second
}
