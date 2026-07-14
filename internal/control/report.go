package control

import (
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// buildReport composes the complete CR status from already-decided verdicts.
// apply only stamps published generations on top of this projection.
func buildReport(s observe.Snapshot, d Decision, writer WriterVerdict, readers ReaderVerdict, blueGreen BlueGreenVerdict, health HealthVerdict, fallback v1alpha1.FallbackStatus, readerSet v1alpha1.ReaderSetStatus) v1alpha1.PgBouncerAuroraStatus {
	cachedWriter, cachedReaders := reportTopologyCache(s, d.Evidence, readers)
	reportedEvidence := reportTopologyEvidence(s, d.Evidence)
	projectedBlueGreen := blueGreenStatus(s, blueGreen)
	return v1alpha1.PgBouncerAuroraStatus{
		ObservedGeneration: s.Resource.Generation,
		Topology: v1alpha1.TopologyStatus{
			Confidence: reportedEvidence.Confidence,
			Writer:     cachedWriter,
			Readers:    cachedReaders,
			Conflicts:  append([]string(nil), reportedEvidence.Conflicts...),
			Health:     reportTopologyHealth(health, cachedWriter, cachedReaders, writer, projectedBlueGreen),
			Streaks:    readers.Streaks,
		},
		Failover:   failoverStatus(writer),
		BlueGreen:  projectedBlueGreen,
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

// reportTopologyEvidence preserves the last committed topology assessment on
// a pass where SQL discovery did not run and auxiliary RDS evidence was not
// accepted. "Not scheduled" is not a failed discovery and must not turn a
// monitor/watch pass into Unknown or replace a prior disagreement record.
func reportTopologyEvidence(s observe.Snapshot, evidence EvidenceVerdict) EvidenceVerdict {
	if s.Discovery.Ran || proceedable(evidence) || s.Resource == nil {
		return evidence
	}
	reported := evidence
	if prior := s.Resource.Status.Topology.Confidence; prior != "" {
		reported.Confidence = prior
	}
	reported.Conflicts = append([]string(nil), s.Resource.Status.Topology.Conflicts...)
	return reported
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
func reportChangeEvents(s observe.Snapshot, next v1alpha1.PgBouncerAuroraStatus) []logging.Event {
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

	if !equalStringSlices(prior.Topology.Conflicts, next.Topology.Conflicts) {
		if len(next.Topology.Conflicts) > 0 {
			events = append(events, logging.Event{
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
				Summary: "topology source disagreement resolved",
				Detail:  "Topology observations no longer disagree.",
				Attrs: []any{
					"writer", next.Topology.Writer,
					"previousConflicts", strings.Join(prior.Topology.Conflicts, "; "),
				},
			})
		}
	}

	failureThreshold, recoveryThreshold := healthPolicy(s)
	for _, name := range sortedHealthNames(next.Topology.Health) {
		instance := next.Topology.Health[name]
		before := prior.Topology.Health[name]
		beforePhase := healthPhaseOrUnknown(before.Phase)
		nextPhase := healthPhaseOrUnknown(instance.Phase)
		if beforePhase == nextPhase {
			continue
		}
		events = append(events, logging.Event{
			Summary: "instance health changed: " + name + " " + string(beforePhase) + " -> " + string(nextPhase),
			Detail:  "The direct-monitor streak crossed its threshold and the durable health verdict moved.",
			Attrs: []any{
				"failureStreak", instance.FailureStreak,
				"recoveryStreak", instance.RecoveryStreak,
				"failureThreshold", failureThreshold,
				"recoveryThreshold", recoveryThreshold,
			},
		})
	}

	if failoverPhaseOrStable(prior.Failover.Phase) != failoverPhaseOrStable(next.Failover.Phase) {
		from := string(failoverPhaseOrStable(prior.Failover.Phase))
		to := string(failoverPhaseOrStable(next.Failover.Phase))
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

// reportDebugEvents is the dense issue-tracing trail: one verbose line per
// pass. It stays Debug so the change-only INFO discipline remains intact.
func reportDebugEvents(s observe.Snapshot, d Decision) []logging.Event {
	attrs := []any{
		"confidence", d.Evidence.Confidence,
		"writer", d.Evidence.Writer,
		"candidateWriter", d.Evidence.CandidateWriter,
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

func reportTopologyHealth(health HealthVerdict, writer string, readers []string, failover WriterVerdict, blueGreen v1alpha1.BlueGreenStatus) map[string]v1alpha1.InstanceHealthStatus {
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
