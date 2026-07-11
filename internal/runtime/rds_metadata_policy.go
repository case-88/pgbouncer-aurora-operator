package runtime

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

const rdsMetadataQueueRetry = time.Second

// advanceReaderMetadataGates runs after SQL/RDS observation and before control.
// It mutates only the working status projection; updateStatus persists it last.
func (r *PgBouncerAuroraReconciler) advanceReaderMetadataGates(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, now metav1.Time, log logr.Logger) {
	if resource == nil || !discovery.Trusted {
		return
	}
	missing := make(map[string]v1alpha1.MissingInstanceStatus, len(resource.Status.MissingInstances))
	for _, item := range resource.Status.MissingInstances {
		if name := strings.TrimSpace(item.InstanceName); name != "" {
			missing[name] = item
		}
	}
	existing := rdsMetadataGateMap(resource.Status.RDSMetadataGates)
	next := keepNonReaderMetadataGates(resource.Status.RDSMetadataGates)
	for _, instance := range discovery.Instances {
		if instance.Role != domain.RoleReader || strings.TrimSpace(instance.Name) == "" {
			continue
		}
		key := rdsMetadataGateKey(v1alpha1.RDSMetadataGateReaderReappearance, instance.Name)
		gate, hadGate := existing[key]
		previous, hadMissing := missing[instance.Name]
		if !hadMissing && !hadGate {
			continue
		}
		previousDbi := strings.TrimSpace(previous.DbiResourceId)
		trigger := missingTrigger(previous)
		if !hadMissing {
			previousDbi = strings.TrimSpace(gate.PreviousDbiResourceId)
			trigger = gate.TriggerId
		}
		if previousDbi == "" {
			continue
		}
		decision := control.DecideRDSMetadataGate(control.RDSMetadataGateInput{
			Scenario:                 v1alpha1.RDSMetadataGateReaderReappearance,
			Target:                   instance.Name,
			TriggerID:                trigger,
			PreviousDbiResourceId:    previousDbi,
			Existing:                 gate,
			Config:                   control.EffectiveRDSMetadataGateConfig(resource, v1alpha1.RDSMetadataGateReaderReappearance),
			MetadataRefreshStartedAt: discovery.RDSMetadataRefreshStartedAt,
			Metadata:                 discovery.RDSMetadata,
			Attempt:                  r.metadataAttemptObservation(gate.LastRequestId),
			Now:                      now,
		})
		before := gate
		decision.Status = r.enqueueMetadataGateAttempt(resource, decision, now, rdsMetadataRefreshReasonReaderAdd)
		logRDSMetadataGateTransition(log, before, decision.Status)
		next = append(next, decision.Status)
	}
	sortRDSMetadataGates(next)
	resource.Status.RDSMetadataGates = next
}

// advanceBlueGreenSource1Gate starts only while source 1's suspicion window is
// open. Its Prefer budget is observable but never blocks condition 3. The
// window predicate includes expiry so a lapsed suspicion window that the state
// machine has not cleared yet cannot keep advancing the gate.
func (r *PgBouncerAuroraReconciler) advanceBlueGreenSource1Gate(resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) {
	if resource == nil || !domain.BlueGreenSuspicionWindowActive(resource, now) || resource.Status.BlueGreenWindow.StartedAt == nil {
		return
	}
	target := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	if target == "" {
		return
	}
	trigger := metadataGateTriggerTime(resource.Status.BlueGreenWindow.StartedAt.Time)
	existing, _ := control.RDSMetadataGateStatusFor(resource, v1alpha1.RDSMetadataGateBlueGreenSource1, target)
	attempt := r.metadataAttemptObservation(existing.LastRequestId)
	decision := control.DecideRDSMetadataGate(control.RDSMetadataGateInput{
		Scenario:  v1alpha1.RDSMetadataGateBlueGreenSource1,
		Target:    target,
		TriggerID: trigger,
		Existing:  existing,
		Config:    control.EffectiveRDSMetadataGateConfig(resource, v1alpha1.RDSMetadataGateBlueGreenSource1),
		Attempt:   attempt,
		Now:       now,
	})
	before := existing
	decision.Status = r.enqueueMetadataGateAttempt(resource, decision, now, rdsMetadataRefreshReasonBlueGreenSwitch)
	setRDSMetadataGate(resource, decision.Status)
	logRDSMetadataGateTransition(log, before, decision.Status)
}

func (r *PgBouncerAuroraReconciler) enqueueMetadataGateAttempt(resource *v1alpha1.PgBouncerAurora, decision control.RDSMetadataGateDecision, now metav1.Time, reason metadataRefreshReason) v1alpha1.RDSMetadataGateStatus {
	status := decision.Status
	if !decision.Request || r.RDSMetadataRequests == nil || resource == nil {
		return status
	}
	requestID := metadataGateRequestID(resource, status)
	request := RDSMetadataRefreshRequest{
		ClusterName:      strings.TrimSpace(resource.Spec.Discovery.ClusterName),
		CRName:           resource.Name,
		Reason:           string(reason),
		RequestID:        requestID,
		RefreshBlueGreen: status.Scenario == v1alpha1.RDSMetadataGateBlueGreenSource1,
		RequestedAt:      now.Time,
		Dispatch:         status.Dispatch,
	}
	if r.MetadataCompletions.Tracked(requestID) {
		return control.RecordRDSMetadataAttemptAccepted(status, requestID, now)
	}
	select {
	case r.RDSMetadataRequests <- request:
		r.MetadataCompletions.MarkAccepted(requestID, now.Time)
		return control.RecordRDSMetadataAttemptAccepted(status, requestID, now)
	default:
		if status.Scenario == v1alpha1.RDSMetadataGateBlueGreenSource1 && r.BlueGreenCache != nil {
			r.BlueGreenCache.MarkRefreshFailed(request.ClusterName)
		}
		return control.RecordRDSMetadataEnqueueFailure(status, now)
	}
}

func (r *PgBouncerAuroraReconciler) metadataAttemptObservation(requestID string) control.RDSMetadataAttemptObservation {
	tracked := r.MetadataCompletions.Tracked(requestID)
	result, ok := r.MetadataCompletions.Attempt(requestID)
	if !ok {
		return control.RDSMetadataAttemptObservation{Tracked: tracked}
	}
	return control.RDSMetadataAttemptObservation{
		Tracked:     true,
		Found:       true,
		Success:     result.Success,
		Status:      result.Status,
		CompletedAt: metav1.NewTime(result.CompletedAt),
	}
}

func metadataGateRequestID(resource *v1alpha1.PgBouncerAurora, status v1alpha1.RDSMetadataGateStatus) string {
	identity := string(resource.UID)
	if identity == "" {
		identity = resource.Namespace + "/" + resource.Name
	}
	return fmt.Sprintf("%s|%s|%s|%s|%d", identity, status.Scenario, status.Target, status.TriggerId, status.Attempts+1)
}

func missingTrigger(missing v1alpha1.MissingInstanceStatus) string {
	if missing.FirstMissingTime == nil {
		return "missing-without-timestamp"
	}
	return metadataGateTriggerTime(missing.FirstMissingTime.Time)
}

func metadataGateTriggerTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Truncate(time.Second).Format(time.RFC3339)
}

func rdsMetadataGateMap(items []v1alpha1.RDSMetadataGateStatus) map[string]v1alpha1.RDSMetadataGateStatus {
	out := make(map[string]v1alpha1.RDSMetadataGateStatus, len(items))
	for _, item := range items {
		out[rdsMetadataGateKey(item.Scenario, item.Target)] = item
	}
	return out
}

func rdsMetadataGateKey(scenario v1alpha1.RDSMetadataGateScenario, target string) string {
	return string(scenario) + "|" + strings.TrimSpace(target)
}

func keepNonReaderMetadataGates(items []v1alpha1.RDSMetadataGateStatus) []v1alpha1.RDSMetadataGateStatus {
	out := make([]v1alpha1.RDSMetadataGateStatus, 0, len(items))
	for _, item := range items {
		if item.Scenario != v1alpha1.RDSMetadataGateReaderReappearance {
			out = append(out, item)
		}
	}
	return out
}

func setRDSMetadataGate(resource *v1alpha1.PgBouncerAurora, status v1alpha1.RDSMetadataGateStatus) {
	items := resource.Status.RDSMetadataGates
	key := rdsMetadataGateKey(status.Scenario, status.Target)
	for i := range items {
		if rdsMetadataGateKey(items[i].Scenario, items[i].Target) == key {
			items[i] = status
			resource.Status.RDSMetadataGates = items
			return
		}
	}
	resource.Status.RDSMetadataGates = append(items, status)
	sortRDSMetadataGates(resource.Status.RDSMetadataGates)
}

func sortRDSMetadataGates(items []v1alpha1.RDSMetadataGateStatus) {
	sort.Slice(items, func(i, j int) bool {
		return rdsMetadataGateKey(items[i].Scenario, items[i].Target) < rdsMetadataGateKey(items[j].Scenario, items[j].Target)
	})
}

func rdsMetadataGateRequeueAfter(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if resource == nil {
		return 0
	}
	var earliest time.Duration
	for _, gate := range resource.Status.RDSMetadataGates {
		if gate.Phase == v1alpha1.RDSMetadataGateSatisfied || gate.Phase == v1alpha1.RDSMetadataGateExhausted {
			continue
		}
		candidate := rdsMetadataQueueRetry
		if gate.Phase == v1alpha1.RDSMetadataGateWaiting && gate.Deadline != nil {
			remaining := gate.Deadline.Sub(now.Time)
			if remaining <= 0 {
				candidate = time.Millisecond
			} else if remaining < candidate {
				candidate = remaining
			}
		}
		if earliest == 0 || candidate < earliest {
			earliest = candidate
		}
	}
	return earliest
}

func logRDSMetadataGateTransition(log logr.Logger, before, after v1alpha1.RDSMetadataGateStatus) {
	if reflect.DeepEqual(before, after) {
		return
	}
	if before.Phase == after.Phase && before.LastOutcome == after.LastOutcome && before.Attempts == after.Attempts {
		return
	}
	logging.Info(log, logging.Event{
		Summary: "rds metadata evidence gate changed",
		Detail:  after.Message,
		Attrs: []any{
			"scenario", after.Scenario,
			"target", after.Target,
			"dispatch", after.Dispatch,
			"dependency", after.Policy,
			"scope", after.Scope,
			"phase", after.Phase,
			"attempts", after.Attempts,
			"maxAttempts", after.MaxAttempts,
			"maxWait", after.MaxWait.Duration.String(),
			"enqueueFailures", after.EnqueueFailures,
			"outcome", after.LastOutcome,
			"deadline", metadataGateDeadline(after),
			"observedDbiResourceId", valueOrNone(after.ObservedDbiResourceId),
			"identityResult", valueOrNone(string(after.IdentityResult)),
			"evidenceRefreshedAt", metadataGateEvidenceRefreshedAt(after),
		},
	})
}

func metadataGateDeadline(status v1alpha1.RDSMetadataGateStatus) string {
	if status.Deadline == nil {
		return "none"
	}
	return status.Deadline.Time.Format(time.RFC3339Nano)
}

func metadataGateEvidenceRefreshedAt(status v1alpha1.RDSMetadataGateStatus) string {
	if status.EvidenceRefreshedAt == nil {
		return "none"
	}
	return status.EvidenceRefreshedAt.Time.Format(time.RFC3339Nano)
}

func valueOrNone(value string) string {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return "none"
}
