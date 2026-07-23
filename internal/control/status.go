package control

import (
	"errors"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// ControlCheckpoint is the durable decision input that must survive before
// apply performs any child-resource side effect. Display-only phases and
// published generations deliberately stay in Report.
type ControlCheckpoint struct {
	LastDiscovery v1alpha1.DiscoveryStatus
	Health        map[string]v1alpha1.InstanceHealthStatus
	Failover      v1alpha1.FailoverStatus
	BlueGreen     v1alpha1.BlueGreenStatus
	AgentUpgrade  v1alpha1.AgentUpgradeStatus
}

// buildReport composes the complete CR status from already-decided verdicts.
// apply only stamps published generations on top of this projection.
func buildReport(s observe.Snapshot, d Decision, writer WriterVerdict, readers ReaderVerdict, blueGreen BlueGreenVerdict, health HealthVerdict, fallback v1alpha1.FallbackStatus, readerSet v1alpha1.ReaderSetStatus) v1alpha1.PgBouncerAuroraStatus {
	cachedWriter, cachedReaders := reportTopologyCache(s, d.Evidence, readers)
	reportedEvidence := d.Evidence
	reportedBlueGreen := reportBlueGreen(s, blueGreen)
	return v1alpha1.PgBouncerAuroraStatus{
		ObservedGeneration: s.Resource.Generation,
		Topology: v1alpha1.TopologyStatus{
			Confidence:     reportedEvidence.Confidence,
			Writer:         cachedWriter,
			Readers:        cachedReaders,
			PendingReaders: readers.Pending,
			Conflicts:      append([]string(nil), reportedEvidence.Conflicts...),
			LastDiscovery:  reportDiscoveryCheckpoint(s),
			Health:         reportTopologyHealth(health, cachedWriter, cachedReaders, writer, reportedBlueGreen, blueGreen),
		},
		Failover:   failoverStatus(writer),
		BlueGreen:  reportedBlueGreen,
		ReaderSet:  readerSet,
		Transition: reportTransition(s, d.Topology),
		Fallback:   fallback,
		Desired: v1alpha1.RolePairStatus{
			Writer: v1alpha1.RoleDesiredStatus{Hosts: reportDesiredHosts(d.Writer, s.Published.Writer, s.Resource.Status.Desired.Writer.Hosts)},
			Reader: v1alpha1.RoleDesiredStatus{Hosts: reportDesiredHosts(d.Reader, s.Published.Reader, s.Resource.Status.Desired.Reader.Hosts)},
		},
		Applied: v1alpha1.AppliedPairStatus{
			Writer: reportApplied(s.Workloads.Writer, s.Published.Writer),
			Reader: reportApplied(s.Workloads.Reader, s.Published.Reader),
		},
		RDSObservation: reportRDSOutcome(s),
		AgentUpgrade:   projectAgentUpgrade(s, d.Upgrade),
		Conditions:     reportConditions(s, reportedEvidence, fallback, d.Contract),
	}
}

// buildControlCheckpoint selects only control-owned durable inputs from the
// complete report. apply/save.go owns their persistence contract.
func buildControlCheckpoint(report v1alpha1.PgBouncerAuroraStatus) ControlCheckpoint {
	var copied v1alpha1.PgBouncerAuroraStatus
	report.DeepCopyInto(&copied)
	return ControlCheckpoint{
		LastDiscovery: copied.Topology.LastDiscovery,
		Health:        copied.Topology.Health,
		Failover:      copied.Failover,
		BlueGreen:     copied.BlueGreen,
		AgentUpgrade:  copied.AgentUpgrade,
	}
}

// reportDiscoveryCheckpoint advances source SQL truth only from a complete
// live discovery pass. Cached, skipped, failed, and timestamp-less passes keep
// the prior checkpoint unchanged.
func reportDiscoveryCheckpoint(s observe.Snapshot) v1alpha1.DiscoveryStatus {
	prior := s.Resource.Status.Topology.LastDiscovery
	if s.Discovery.Source != observe.DiscoverySourceLive || s.Discovery.Err != "" ||
		s.Discovery.Writer == "" || s.Discovery.ObservedAt.IsZero() {
		return prior
	}
	observedAt := metav1.NewTime(s.Discovery.ObservedAt)
	return v1alpha1.DiscoveryStatus{
		Writer:     s.Discovery.Writer,
		Readers:    append([]string(nil), s.Discovery.Readers...),
		Endpoints:  copyNameMap(s.Discovery.Endpoints),
		Port:       s.Discovery.Port,
		ObservedAt: &observedAt,
	}
}

// reportBlueGreen projects the decided scenario and its durable facts without
// reinterpreting RDS inventory, SQL roles, or monitor coordinates.
func reportBlueGreen(s observe.Snapshot, bg BlueGreenVerdict) v1alpha1.BlueGreenStatus {
	status := v1alpha1.BlueGreenStatus{
		Phase:                             bg.Phase,
		DeploymentIdentifier:              bg.DeploymentIdentifier,
		LastCompletedDeploymentIdentifier: bg.LastCompletedDeploymentIdentifier,
		CompletionSource:                  bg.CompletionSource,
		Source:                            bg.Source,
		CommittedCoordinate:               bg.Committed,
		ReturnMode:                        bg.ReturnMode,
		BlockedReason:                     bg.BlockedReason,
		Coordinates:                       copyCoordinateSet(bg.Coordinates),
		ImmediateAttempt:                  bg.ImmediateAttempt,
		MetadataFunc:                      reportMetadataFunc(s),
	}
	if !terminalBlueGreenCompleted(bg) {
		status.TargetDiscovery = reportTargetDiscovery(s, bg.DeploymentIdentifier)
	}
	if !bg.ConfirmedAt.IsZero() {
		confirmedAt := metav1.NewTime(bg.ConfirmedAt)
		status.ConfirmedAt = &confirmedAt
	}
	if !bg.SwitchedAt.IsZero() {
		switchedAt := metav1.NewTime(bg.SwitchedAt)
		status.SwitchedAt = &switchedAt
	}
	return status
}

func copyCoordinateSet(input *v1alpha1.BlueGreenCoordinateSetStatus) *v1alpha1.BlueGreenCoordinateSetStatus {
	if input == nil {
		return nil
	}
	out := &v1alpha1.BlueGreenCoordinateSetStatus{Members: make([]v1alpha1.BlueGreenMemberCoordinateStatus, len(input.Members))}
	for i := range input.Members {
		out.Members[i] = copyBlueGreenMemberCoordinate(input.Members[i])
	}
	return out
}

// reportTargetDiscovery advances target SQL truth only from a complete live
// observation scoped to the current deployment epoch.
func reportTargetDiscovery(s observe.Snapshot, deploymentID string) *v1alpha1.BlueGreenTargetDiscoveryStatus {
	var prior *v1alpha1.BlueGreenTargetDiscoveryStatus
	if current := s.Resource.Status.BlueGreen.TargetDiscovery; current != nil &&
		current.DeploymentIdentifier == deploymentID {
		prior = copyTargetDiscoveryStatus(current)
	}
	observation := s.BlueGreenTargetDiscovery
	if observation.Source != observe.DiscoverySourceLive || observation.Err != "" ||
		observation.Writer == "" || observation.ObservedAt.IsZero() ||
		observation.DeploymentIdentifier == "" || observation.DeploymentIdentifier != deploymentID {
		return prior
	}
	observedAt := metav1.NewTime(observation.ObservedAt)
	return &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: observation.DeploymentIdentifier,
		Writer:               observation.Writer,
		Readers:              append([]string(nil), observation.Readers...),
		Endpoints:            copyNameMap(observation.Endpoints),
		Port:                 observation.Port,
		ObservedAt:           &observedAt,
	}
}

func copyTargetDiscoveryStatus(current *v1alpha1.BlueGreenTargetDiscoveryStatus) *v1alpha1.BlueGreenTargetDiscoveryStatus {
	if current == nil {
		return nil
	}
	copied := *current
	copied.Readers = append([]string(nil), current.Readers...)
	copied.Endpoints = copyNameMap(current.Endpoints)
	if current.ObservedAt != nil {
		copied.ObservedAt = current.ObservedAt.DeepCopy()
	}
	return &copied
}

// reportMetadataFunc advances the durable metadata function state only from
// this pass's paced monitor metadata answer and preserves the prior state on
// every other pass.
func reportMetadataFunc(s observe.Snapshot) *v1alpha1.BlueGreenMetadataFuncStatus {
	deploymentID := greenView(s).DeploymentIdentifier
	var prior *v1alpha1.BlueGreenMetadataFuncStatus
	if s.Resource != nil && s.Resource.Status.BlueGreen.MetadataFunc != nil {
		value := *s.Resource.Status.BlueGreen.MetadataFunc
		if value.ObservedAt != nil {
			observed := *value.ObservedAt
			value.ObservedAt = &observed
		}
		if value.DeploymentIdentifier == "" || value.DeploymentIdentifier == deploymentID {
			prior = &value
		}
	}
	check, _, live := liveMetadataFuncCheck(s)
	if !live {
		return prior
	}
	next := &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: deploymentID,
		State:                classifyMetadataFunc(check),
		RawStatus:            check.Status,
		Error:                check.Err,
		TargetEndpoint:       check.TargetEndpoint,
		TargetPort:           check.TargetPort,
	}
	if check.Capable {
		supported := true
		next.Supported = &supported
	} else if check.Err == "" {
		supported := false
		next.Supported = &supported
	}
	if next.State == v1alpha1.BlueGreenMetadataFuncCompleted &&
		!metadataFuncCompletionBelongsTo(s, deploymentID) {
		return prior
	}
	if prior != nil && prior.State == v1alpha1.BlueGreenMetadataFuncCompleted &&
		sameMetadataFuncDeployment(s) && next.State != v1alpha1.BlueGreenMetadataFuncCompleted {
		return prior
	}
	if prior != nil && sameMetadataFuncStatus(*prior, *next) {
		next.ObservedAt = prior.ObservedAt
	} else if !s.Now.IsZero() {
		observed := metav1.NewTime(s.Now)
		next.ObservedAt = &observed
	}
	return next
}

func sameMetadataFuncDeployment(s observe.Snapshot) bool {
	if s.Resource == nil || s.Resource.Status.BlueGreen.DeploymentIdentifier == "" {
		return false
	}
	current := greenView(s).DeploymentIdentifier
	return current == "" || current == s.Resource.Status.BlueGreen.DeploymentIdentifier
}

// sameMetadataFuncStatus compares semantic metadata function output while
// deliberately ignoring its observation timestamp.
func sameMetadataFuncStatus(a, b v1alpha1.BlueGreenMetadataFuncStatus) bool {
	if a.State == v1alpha1.BlueGreenMetadataFuncUnsupported {
		supported := false
		a.Supported = &supported
		a.State = ""
	}
	if b.State == v1alpha1.BlueGreenMetadataFuncUnsupported {
		supported := false
		b.Supported = &supported
		b.State = ""
	}
	return a.DeploymentIdentifier == b.DeploymentIdentifier &&
		(a.Supported == nil && b.Supported == nil ||
			a.Supported != nil && b.Supported != nil && *a.Supported == *b.Supported) &&
		a.State == b.State &&
		a.RawStatus == b.RawStatus && a.Error == b.Error &&
		a.TargetEndpoint == b.TargetEndpoint && a.TargetPort == b.TargetPort
}

func reportTransition(s observe.Snapshot, transition TopologyTransition) v1alpha1.TransitionStatus {
	status := v1alpha1.TransitionStatus{
		Scenario: transition.Scenario,
		Phase:    transition.Phase,
		Reason:   transition.Reason,
	}
	if transition.Scenario == v1alpha1.TransitionNone {
		return status
	}

	since := transition.StartedAt
	if since.IsZero() {
		prior := s.Resource.Status.Transition
		if prior.Scenario == transition.Scenario && prior.Phase == transition.Phase && prior.Reason == transition.Reason && prior.Since != nil {
			since = prior.Since.Time
		} else {
			since = s.Now
		}
	}
	if !since.IsZero() {
		at := metav1.NewTime(since)
		status.Since = &at
	}
	return status
}

func reportReaderSet(readers ReaderVerdict, executed bool) v1alpha1.ReaderSetStatus {
	// Verifying is an observation state backed by durable missing streaks. It
	// remains visible even while another scenario owns the reader payload.
	if readers.Phase == v1alpha1.ReaderSetVerifying {
		return v1alpha1.ReaderSetStatus{Phase: v1alpha1.ReaderSetVerifying}
	}
	// Action phases describe a selected write, not a discarded raw verdict.
	if !executed {
		return v1alpha1.ReaderSetStatus{Phase: v1alpha1.ReaderSetStable}
	}
	return v1alpha1.ReaderSetStatus{
		Phase:   readers.Phase,
		Added:   append([]string(nil), readers.Added...),
		Removed: append([]string(nil), readers.Removed...),
	}
}

// reportChangeEvents compares the durable status read by this pass with the
// report it projects. A committed state change therefore logs exactly once.
func reportChangeEvents(s observe.Snapshot, next v1alpha1.PgBouncerAuroraStatus, failoverSuppressed bool) []logging.Event {
	prior := s.Resource.Status
	var events []logging.Event

	if prior.Topology.Writer == "" && next.Topology.Writer != "" {
		events = append(events, logging.Event{
			Source:  logging.SourceTopology,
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
				Source:  logging.SourceTopology,
				Summary: "observed writer changed",
				Detail:  "The arbitrated topology reports a different writer than the durable member cache held.",
				Attrs:   []any{"from", prior.Topology.Writer, "to", next.Topology.Writer, "confidence", next.Topology.Confidence},
			})
		}
		if !equalStringSlices(prior.Topology.Readers, next.Topology.Readers) {
			attrs := []any{
				"from", strings.Join(prior.Topology.Readers, ","),
				"to", strings.Join(next.Topology.Readers, ","),
				"discoverySource", s.Discovery.Source,
				"discoveryDue", s.Trigger.DiscoveryDue,
				"monitorDue", s.Trigger.MonitorDue,
			}
			if !s.Discovery.ObservedAt.IsZero() {
				attrs = append(attrs, "discoveryObservedAt", s.Discovery.ObservedAt)
			}
			events = append(events, logging.Event{
				Source:  logging.SourceReaders,
				Summary: "durable reader members changed",
				Detail:  "SQL discovery or an explicit removal gate changed the direct-monitor reader member cache.",
				Attrs:   attrs,
			})
		}
	}

	if !equalStringSlices(prior.Topology.Conflicts, next.Topology.Conflicts) {
		if len(next.Topology.Conflicts) > 0 {
			events = append(events, logging.Event{
				Source:  logging.SourceTopology,
				Summary: "topology source disagreement detected",
				Detail:  "Topology observations disagree; control applied the explicit source precedence and safety veto rules.",
				Attrs: []any{
					"sqlWriter", s.Discovery.Writer,
					"rdsWriter", s.RDS.Writer,
					"confidence", next.Topology.Confidence,
					"conflicts", strings.Join(next.Topology.Conflicts, "; "),
				},
			})
		} else {
			events = append(events, logging.Event{
				Source:  logging.SourceTopology,
				Summary: "topology source disagreement resolved",
				Detail:  "Topology observations no longer disagree.",
				Attrs: []any{
					"writer", next.Topology.Writer,
					"previousConflicts", strings.Join(prior.Topology.Conflicts, "; "),
				},
			})
		}
	}

	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	for _, name := range sortedHealthNames(next.Topology.Health) {
		instance := next.Topology.Health[name]
		before := prior.Topology.Health[name]
		beforePhase := healthPhaseOrUnknown(before.Phase)
		nextPhase := healthPhaseOrUnknown(instance.Phase)
		if beforePhase == nextPhase {
			continue
		}
		events = append(events, logging.Event{
			Source:  logging.SourceHealth,
			Summary: "instance changed: " + name + " " + string(beforePhase) + " -> " + string(nextPhase),
			Detail:  "The direct-monitor streak crossed its threshold and the durable health verdict moved.",
			Attrs: []any{
				"failureStreak", instance.FailureStreak,
				"recoveryStreak", instance.RecoveryStreak,
				"unhealthyThreshold", unhealthyThreshold,
				"healthyThreshold", healthyThreshold,
			},
		})
	}

	if !failoverSuppressed && failoverPhaseOrStable(prior.Failover.Phase) != failoverPhaseOrStable(next.Failover.Phase) {
		from := string(failoverPhaseOrStable(prior.Failover.Phase))
		to := string(failoverPhaseOrStable(next.Failover.Phase))
		events = append(events, logging.Event{
			Source:  logging.SourceFailover,
			Summary: "phase changed: " + from + " -> " + to,
			Detail:  "The failover scenario moved to a new phase.",
			Attrs: []any{
				"oldWriter", next.Failover.OldWriter,
				"newWriter", next.Failover.NewWriter,
				"observedWriter", next.Topology.Writer,
			},
		})
	}
	if !failoverSuppressed && !prior.Failover.OldWriterDeleting && next.Failover.OldWriterDeleting {
		events = append(events, logging.Event{
			Source:  logging.SourceFailover,
			Summary: "old writer deleting confirmed",
			Detail:  "The control plane reported the old writer deleting; its reader return stays blocked for this window.",
			Attrs:   []any{"oldWriter", next.Failover.OldWriter},
		})
	}
	if prior.BlueGreen.Phase != next.BlueGreen.Phase {
		from := phaseLabel(string(prior.BlueGreen.Phase), "None")
		to := phaseLabel(string(next.BlueGreen.Phase), "None")
		events = append(events, logging.Event{
			Source:  logging.SourceBlueGreen,
			Summary: "phase changed: " + from + " -> " + to,
			Detail:  "The blue/green scenario moved to a new phase.",
			Attrs: []any{
				"source", next.BlueGreen.Source,
				"committed", next.BlueGreen.CommittedCoordinate,
			},
		})
	}
	if prior.BlueGreen.BlockedReason != next.BlueGreen.BlockedReason {
		event := logging.Event{
			Source:  logging.SourceBlueGreen,
			Summary: "blocked reason changed",
			Detail:  "The blue/green safety gate changed its durable hold reason.",
			Attrs:   []any{"from", prior.BlueGreen.BlockedReason, "to", next.BlueGreen.BlockedReason},
		}
		if next.BlueGreen.BlockedReason == blueGreenBlockedSplitBrain {
			event.Err = errors.New(next.BlueGreen.BlockedReason)
		}
		events = append(events, event)
	}
	if !metadataFuncStatusEqual(prior.BlueGreen.MetadataFunc, next.BlueGreen.MetadataFunc) && next.BlueGreen.MetadataFunc != nil {
		from := metadataFuncStateLabel(prior.BlueGreen.MetadataFunc)
		to := metadataFuncStateLabel(next.BlueGreen.MetadataFunc)
		event := logging.Event{
			Source:  logging.SourceBlueGreen,
			Summary: "metadataFunc state changed: " + from + " -> " + to,
			Detail:  "The live SQL metadata function returned a different switchover state.",
			Attrs:   []any{"rawStatus", next.BlueGreen.MetadataFunc.RawStatus},
		}
		// A metadata error matters only while a deployment is known: after
		// the deployment is deleted, Aurora clears the switchover metadata
		// and the function errors on every call — a normal steady state, so
		// the transition stays an INFO line instead of an ERROR.
		if next.BlueGreen.MetadataFunc.State == v1alpha1.BlueGreenMetadataFuncError &&
			next.BlueGreen.DeploymentIdentifier != "" {
			event.Err = errors.New(next.BlueGreen.MetadataFunc.Error)
		}
		events = append(events, event)
	}
	if fallbackPhaseOrInactive(prior.Fallback.Phase) != fallbackPhaseOrInactive(next.Fallback.Phase) {
		from := string(fallbackPhaseOrInactive(prior.Fallback.Phase))
		to := string(fallbackPhaseOrInactive(next.Fallback.Phase))
		events = append(events, logging.Event{
			Source:  logging.SourceFallback,
			Summary: "phase changed: " + from + " -> " + to,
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
			Source:  logging.SourceReaders,
			Summary: "set phase changed: " + from + " -> " + to,
			Detail:  "The reader membership scenario moved without publishing an add or removal in this pass.",
		})
	}
	return events
}

// metadataFuncStatusEqual compares optional durable status values without
// treating timestamp-only differences as a new state.
func metadataFuncStatusEqual(a, b *v1alpha1.BlueGreenMetadataFuncStatus) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return sameMetadataFuncStatus(*a, *b)
}

// metadataFuncStateLabel supplies the change-event label for an absent or typed state.
func metadataFuncStateLabel(status *v1alpha1.BlueGreenMetadataFuncStatus) string {
	if status == nil {
		return "Unobserved"
	}
	if status.State == v1alpha1.BlueGreenMetadataFuncUnsupported ||
		status.Supported != nil && !*status.Supported {
		return "Unsupported"
	}
	if status.State == "" {
		return "Unobserved"
	}
	return string(status.State)
}

// reportDebugEvents is the dense issue-tracing trail: one verbose line per
// pass. It stays Debug so the change-only INFO discipline remains intact.
func reportDebugEvents(s observe.Snapshot, d Decision) []logging.Event {
	attrs := []any{
		"confidence", d.Evidence.Confidence,
		"writer", d.Evidence.Writer,
		"readers", strings.Join(d.Evidence.Readers, ","),
		"discoveryRan", s.Discovery.Ran,
		"discoverySource", s.Discovery.Source,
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

func reportTopologyCache(s observe.Snapshot, evidence EvidenceVerdict, readers ReaderVerdict) (string, []string) {
	writer := s.Resource.Status.Topology.Writer
	if proceedable(evidence) {
		writer = evidence.Writer
	}
	return writer, append([]string(nil), readers.Members...)
}

func reportTopologyHealth(health HealthVerdict, writer string, readers []string, failover WriterVerdict, blueGreen v1alpha1.BlueGreenStatus, verdict BlueGreenVerdict) map[string]v1alpha1.InstanceHealthStatus {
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
	for _, group := range []BlueGreenRoleGroup{
		verdict.RoleGroups.Writer, verdict.RoleGroups.Reader,
	} {
		for _, name := range group.Blue {
			if name != "" {
				names[name] = true
			}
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
		result[name] = copyHealthStatus(status)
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

func reportConditions(s observe.Snapshot, evidence EvidenceVerdict, fallback v1alpha1.FallbackStatus, contractVerdict AgentContractVerdict) []metav1.Condition {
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
		reportCondition(s, v1alpha1.ConditionEvidenceConflict, evidenceStatus, evidenceReason, evidenceMessage),
		reportCondition(s, v1alpha1.ConditionReaderFallback, fallbackStatus, fallbackReason, fallbackMessage),
		reportCondition(s, v1alpha1.ConditionAgentContract, contractStatus, contractReason, contractMessage),
	}
}

func reportCondition(s observe.Snapshot, conditionType v1alpha1.StatusConditionType, status metav1.ConditionStatus, reason, message string) metav1.Condition {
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

func reportDesiredHosts(target RoleTarget, published observe.RolePublished, prior []string) []string {
	if target.Publish {
		return append([]string(nil), target.Desired.BackendHosts...)
	}
	if published.Exists {
		return append([]string(nil), published.Desired.BackendHosts...)
	}
	return append([]string(nil), prior...)
}

func reportRDSOutcome(s observe.Snapshot) v1alpha1.RDSOutcomeStatus {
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

func reportApplied(workload observe.RoleWorkload, published observe.RolePublished) v1alpha1.RoleAppliedStatus {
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

func failoverPhaseOrStable(phase v1alpha1.FailoverPhase) v1alpha1.FailoverPhase {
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
