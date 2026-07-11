package control

import (
	"reflect"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

const (
	defaultReaderReappearanceMetadataWait     = 10 * time.Second
	defaultReaderReappearanceMetadataAttempts = int32(3)
	defaultBlueGreenSource1MetadataWait       = 1500 * time.Millisecond
	defaultBlueGreenSource1MetadataAttempts   = int32(1)
)

type MetadataScenario string

const (
	MetadataScenarioBaseEnrichment          MetadataScenario = "BaseEnrichment"
	MetadataScenarioFailoverDetection       MetadataScenario = "FailoverDetection"
	MetadataScenarioFailoverWindowExpiry    MetadataScenario = "FailoverWindowExpiry"
	MetadataScenarioFormerWriterDemotion    MetadataScenario = "FormerWriterDemotion"
	MetadataScenarioReaderAdd               MetadataScenario = "ReaderAdd"
	MetadataScenarioReaderReappearance      MetadataScenario = "ReaderReappearance"
	MetadataScenarioReaderRemoval           MetadataScenario = "ReaderRemoval"
	MetadataScenarioReaderFallback          MetadataScenario = "ReaderFallback"
	MetadataScenarioBlueGreenPreload        MetadataScenario = "BlueGreenPreload"
	MetadataScenarioBlueGreenRoleMapping    MetadataScenario = "BlueGreenRoleMapping"
	MetadataScenarioBlueGreenAlias          MetadataScenario = "BlueGreenAlias"
	MetadataScenarioBlueGreenSource1        MetadataScenario = "BlueGreenSource1"
	MetadataScenarioBlueGreenBackendJump    MetadataScenario = "BlueGreenBackendJump"
	MetadataScenarioBlueGreenWindowExtend   MetadataScenario = "BlueGreenWindowExtension"
	MetadataScenarioBlueGreenSettle         MetadataScenario = "BlueGreenSettle"
	MetadataScenarioReaderPlacement         MetadataScenario = "ReaderPlacement"
	MetadataScenarioReaderWorkloadAdmission MetadataScenario = "ReaderWorkloadAdmission"
)

// MetadataScenarioPolicy is the complete, pure policy for one RDS metadata
// use. Runtime only dispatches it; it must not reconstruct policy from reasons.
type MetadataScenarioPolicy struct {
	Dispatch   v1alpha1.RDSMetadataDispatch
	Dependency v1alpha1.RDSMetadataDependencyPolicy
	Scope      v1alpha1.RDSMetadataScope
	MaxWait    time.Duration
	Attempts   int32
}

// MetadataPolicyForScenario resolves one scenario without I/O. Dispatch and
// scope are fixed domain semantics. Only dependency and budgets exposed by the
// CR may vary; source 1 always remains Prefer because condition 3 is independent.
func MetadataPolicyForScenario(resource *v1alpha1.PgBouncerAurora, scenario MetadataScenario) MetadataScenarioPolicy {
	global := v1alpha1.RDSMetadataPrefer
	if resource != nil {
		if resource.Spec.TopologyPolicy.RDSMetadata.DefaultPolicy != "" {
			global = resource.Spec.TopologyPolicy.RDSMetadata.DefaultPolicy
		}
	}

	switch scenario {
	case MetadataScenarioBaseEnrichment:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchPeriodic, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	case MetadataScenarioFailoverDetection:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchCoalesced, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeFailoverWindowOpen)
	case MetadataScenarioFailoverWindowExpiry, MetadataScenarioFormerWriterDemotion, MetadataScenarioReaderFallback:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchNone, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	case MetadataScenarioReaderAdd:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchCoalesced, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	case MetadataScenarioReaderReappearance:
		policy := MetadataScenarioPolicy{
			Dispatch:   v1alpha1.RDSMetadataDispatchUrgent,
			Dependency: global,
			Scope:      v1alpha1.RDSMetadataScopeReaderIdentityReconcile,
			MaxWait:    defaultReaderReappearanceMetadataWait,
			Attempts:   defaultReaderReappearanceMetadataAttempts,
		}
		if resource != nil {
			applyMetadataScenarioOverride(&policy, resource.Spec.TopologyPolicy.RDSMetadata.ReaderReappearance, true)
		}
		return policy
	case MetadataScenarioReaderRemoval:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchCoalesced, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeReaderRemovalDebounce)
	case MetadataScenarioBlueGreenPreload:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchPeriodic, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	case MetadataScenarioBlueGreenRoleMapping:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchPeriodic, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	case MetadataScenarioBlueGreenAlias:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchUrgent, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	case MetadataScenarioBlueGreenSource1:
		policy := MetadataScenarioPolicy{
			Dispatch:   v1alpha1.RDSMetadataDispatchUrgent,
			Dependency: v1alpha1.RDSMetadataPrefer,
			Scope:      v1alpha1.RDSMetadataScopeBlueGreenSource1,
			MaxWait:    defaultBlueGreenSource1MetadataWait,
			Attempts:   defaultBlueGreenSource1MetadataAttempts,
		}
		if resource != nil {
			applyMetadataScenarioOverride(&policy, resource.Spec.TopologyPolicy.RDSMetadata.BlueGreenSource1, false)
		}
		return policy
	case MetadataScenarioBlueGreenBackendJump:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchUrgent, v1alpha1.RDSMetadataRequire, v1alpha1.RDSMetadataScopeBlueGreenBackendJump)
	case MetadataScenarioBlueGreenWindowExtend:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchUrgent, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeBlueGreenWindowExtend)
	case MetadataScenarioBlueGreenSettle:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchUrgent, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	case MetadataScenarioReaderPlacement:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchUrgent, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeReaderPlacement)
	case MetadataScenarioReaderWorkloadAdmission:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchUrgent, v1alpha1.RDSMetadataRequire, v1alpha1.RDSMetadataScopeReaderWorkloadAdmission)
	default:
		return metadataPolicy(v1alpha1.RDSMetadataDispatchNone, v1alpha1.RDSMetadataPrefer, v1alpha1.RDSMetadataScopeNone)
	}
}

func metadataPolicy(dispatch v1alpha1.RDSMetadataDispatch, dependency v1alpha1.RDSMetadataDependencyPolicy, scope v1alpha1.RDSMetadataScope) MetadataScenarioPolicy {
	return MetadataScenarioPolicy{Dispatch: dispatch, Dependency: dependency, Scope: scope}
}

func applyMetadataScenarioOverride(policy *MetadataScenarioPolicy, configured v1alpha1.RDSMetadataScenarioPolicySpec, allowDependency bool) {
	if policy == nil {
		return
	}
	if allowDependency && configured.Policy != "" {
		policy.Dependency = configured.Policy
	}
	if configured.MaxWait.Duration > 0 {
		policy.MaxWait = configured.MaxWait.Duration
	}
	if configured.MaxAttempts > 0 {
		policy.Attempts = configured.MaxAttempts
	}
}

// EffectiveRDSMetadataGateConfig maps persisted gate names to the scenario
// policy. It remains as the narrow adapter used by the reconcile pump.
func EffectiveRDSMetadataGateConfig(resource *v1alpha1.PgBouncerAurora, scenario v1alpha1.RDSMetadataGateScenario) MetadataScenarioPolicy {
	switch scenario {
	case v1alpha1.RDSMetadataGateReaderReappearance:
		return MetadataPolicyForScenario(resource, MetadataScenarioReaderReappearance)
	case v1alpha1.RDSMetadataGateBlueGreenSource1:
		return MetadataPolicyForScenario(resource, MetadataScenarioBlueGreenSource1)
	default:
		return MetadataScenarioPolicy{}
	}
}

type RDSMetadataAttemptObservation struct {
	Tracked     bool
	Found       bool
	Success     bool
	Status      string
	CompletedAt metav1.Time
}

type RDSMetadataGateInput struct {
	Scenario              v1alpha1.RDSMetadataGateScenario
	Target                string
	TriggerID             string
	PreviousDbiResourceId string
	Existing              v1alpha1.RDSMetadataGateStatus
	Config                MetadataScenarioPolicy
	// MetadataRefreshStartedAt is the refresh's start-of-snapshot stamp (a
	// freshness lower bound), not its completion time.
	MetadataRefreshStartedAt time.Time
	Metadata                 []domain.RDSMetadataObservation
	Attempt                  RDSMetadataAttemptObservation
	Now                      metav1.Time
}

type RDSMetadataGateDecision struct {
	Status  v1alpha1.RDSMetadataGateStatus
	Request bool
	Changed bool
}

// DecideRDSMetadataGate advances one bounded evidence gate. Attempts are not
// counted here: runtime records one only after the worker queue accepts it.
func DecideRDSMetadataGate(input RDSMetadataGateInput) RDSMetadataGateDecision {
	before := input.Existing
	status := before
	if sameRDSMetadataGate(status, input) {
		// A terminal result belongs to one trigger and cannot be rewritten by a
		// late worker completion or a later periodic metadata snapshot.
		if status.Phase == v1alpha1.RDSMetadataGateSatisfied || status.Phase == v1alpha1.RDSMetadataGateExhausted {
			return rdsMetadataGateDecision(before, status, false)
		}
	} else {
		status = newRDSMetadataGate(input)
	}
	if input.Attempt.Found && attemptCompletionIsNew(status, input.Attempt.CompletedAt) {
		completed := input.Attempt.CompletedAt
		status.LastCompletedAt = completed.DeepCopy()
		status.LastOutcome = strings.TrimSpace(input.Attempt.Status)
		if status.LastOutcome == "" {
			if input.Attempt.Success {
				status.LastOutcome = "refresh-completed"
			} else {
				status.LastOutcome = "refresh-failed"
			}
		}
		status.Phase = v1alpha1.RDSMetadataGatePending
		status.Message = "RDS metadata refresh completed without satisfying the evidence gate"
	}

	if evidence := rdsMetadataEvidence(status, input); evidence.Satisfied {
		status.Phase = v1alpha1.RDSMetadataGateSatisfied
		status.LastOutcome = evidence.Outcome
		status.Message = evidence.Message
		status.ObservedDbiResourceId = evidence.ObservedDbiResourceId
		status.IdentityResult = evidence.IdentityResult
		if !input.MetadataRefreshStartedAt.IsZero() {
			refreshedAt := metav1.NewTime(input.MetadataRefreshStartedAt)
			status.EvidenceRefreshedAt = &refreshedAt
		}
		return rdsMetadataGateDecision(before, status, false)
	}
	inFlight := rdsMetadataAttemptInFlight(status, input.Attempt)
	deadlineReached := status.Deadline != nil && !input.Now.Time.IsZero() && !input.Now.Before(status.Deadline)
	attemptsExhausted := input.Config.Attempts > 0 && status.Attempts >= input.Config.Attempts && !inFlight
	if deadlineReached || attemptsExhausted {
		status = exhaustRDSMetadataGate(status, input, deadlineReached)
		return rdsMetadataGateDecision(before, status, false)
	}

	request := !inFlight && status.Attempts < input.Config.Attempts
	if inFlight {
		status.Phase = v1alpha1.RDSMetadataGateWaiting
		status.Message = "waiting for the accepted RDS metadata refresh attempt"
	} else {
		status.Phase = v1alpha1.RDSMetadataGatePending
		status.Message = "RDS metadata evidence is missing; a refresh attempt is due"
	}
	return rdsMetadataGateDecision(before, status, request)
}

type rdsMetadataEvidenceResult struct {
	Satisfied             bool
	Outcome               string
	Message               string
	ObservedDbiResourceId string
	IdentityResult        v1alpha1.RDSMetadataIdentityResult
}

func rdsMetadataEvidence(status v1alpha1.RDSMetadataGateStatus, input RDSMetadataGateInput) rdsMetadataEvidenceResult {
	switch input.Scenario {
	case v1alpha1.RDSMetadataGateReaderReappearance:
		if status.StartedAt == nil || input.MetadataRefreshStartedAt.IsZero() || !input.MetadataRefreshStartedAt.After(status.StartedAt.Time) {
			return rdsMetadataEvidenceResult{}
		}
		for _, item := range input.Metadata {
			if strings.TrimSpace(item.InstanceName) != strings.TrimSpace(input.Target) ||
				!strings.EqualFold(strings.TrimSpace(item.Status), "available") {
				continue
			}
			currentDbi := strings.TrimSpace(item.DbiResourceId)
			if currentDbi == "" {
				return rdsMetadataEvidenceResult{}
			}
			result := v1alpha1.RDSMetadataIdentityReplacement
			outcome := "replacement-instance-confirmed"
			message := "fresh RDS metadata confirmed a replacement physical instance"
			if currentDbi == strings.TrimSpace(input.PreviousDbiResourceId) {
				result = v1alpha1.RDSMetadataIdentitySame
				outcome = "same-instance-confirmed"
				message = "fresh RDS metadata confirmed the same physical instance returned"
			}
			return rdsMetadataEvidenceResult{
				Satisfied:             true,
				Outcome:               outcome,
				Message:               message,
				ObservedDbiResourceId: currentDbi,
				IdentityResult:        result,
			}
		}
	case v1alpha1.RDSMetadataGateBlueGreenSource1:
		if input.Attempt.Found && input.Attempt.Success {
			return rdsMetadataEvidenceResult{
				Satisfied: true,
				Outcome:   "refresh-succeeded",
				Message:   "source-1 RDS metadata refresh completed",
			}
		}
	}
	return rdsMetadataEvidenceResult{}
}

func RecordRDSMetadataAttemptAccepted(status v1alpha1.RDSMetadataGateStatus, requestID string, now metav1.Time) v1alpha1.RDSMetadataGateStatus {
	status.Attempts++
	status.LastRequestId = requestID
	status.LastAttemptAt = now.DeepCopy()
	status.Phase = v1alpha1.RDSMetadataGateWaiting
	status.LastOutcome = "request-accepted"
	status.Message = "RDS metadata worker accepted the refresh request"
	return status
}

func RecordRDSMetadataEnqueueFailure(status v1alpha1.RDSMetadataGateStatus, now metav1.Time) v1alpha1.RDSMetadataGateStatus {
	status.EnqueueFailures++
	status.LastEnqueueFailureAt = now.DeepCopy()
	status.Phase = v1alpha1.RDSMetadataGatePending
	status.LastOutcome = "queue-full"
	status.Message = "RDS metadata worker queue was full; the attempt was not counted"
	return status
}

// RDSMetadataScopeHeld reports whether a Require gate is holding exactly the
// named domain decision. It can never freeze the whole reconcile.
func RDSMetadataScopeHeld(resource *v1alpha1.PgBouncerAurora, scope v1alpha1.RDSMetadataScope, target string) bool {
	if resource == nil || scope == "" || scope == v1alpha1.RDSMetadataScopeNone {
		return false
	}
	target = strings.TrimSpace(target)
	for _, status := range resource.Status.RDSMetadataGates {
		if status.Scope == scope && strings.TrimSpace(status.Target) == target &&
			status.Policy == v1alpha1.RDSMetadataRequire && status.Phase != v1alpha1.RDSMetadataGateSatisfied {
			return true
		}
	}
	return false
}

func RDSMetadataGateStatusFor(resource *v1alpha1.PgBouncerAurora, scenario v1alpha1.RDSMetadataGateScenario, target string) (v1alpha1.RDSMetadataGateStatus, bool) {
	if resource == nil {
		return v1alpha1.RDSMetadataGateStatus{}, false
	}
	target = strings.TrimSpace(target)
	for _, status := range resource.Status.RDSMetadataGates {
		if status.Scenario == scenario && strings.TrimSpace(status.Target) == target {
			return status, true
		}
	}
	return v1alpha1.RDSMetadataGateStatus{}, false
}

func sameRDSMetadataGate(status v1alpha1.RDSMetadataGateStatus, input RDSMetadataGateInput) bool {
	if status.Scenario != input.Scenario || strings.TrimSpace(status.Target) != strings.TrimSpace(input.Target) {
		return false
	}
	if strings.TrimSpace(status.TriggerId) != strings.TrimSpace(input.TriggerID) {
		return false
	}
	if status.Policy != input.Config.Dependency || status.Dispatch != input.Config.Dispatch || status.Scope != input.Config.Scope ||
		status.MaxWait.Duration != input.Config.MaxWait || status.MaxAttempts != input.Config.Attempts {
		return false
	}
	if input.Scenario == v1alpha1.RDSMetadataGateReaderReappearance {
		return strings.TrimSpace(status.PreviousDbiResourceId) == strings.TrimSpace(input.PreviousDbiResourceId)
	}
	return true
}

func newRDSMetadataGate(input RDSMetadataGateInput) v1alpha1.RDSMetadataGateStatus {
	status := v1alpha1.RDSMetadataGateStatus{
		Scenario:              input.Scenario,
		Target:                strings.TrimSpace(input.Target),
		TriggerId:             strings.TrimSpace(input.TriggerID),
		Policy:                input.Config.Dependency,
		Dispatch:              input.Config.Dispatch,
		Scope:                 input.Config.Scope,
		MaxWait:               metav1.Duration{Duration: input.Config.MaxWait},
		MaxAttempts:           input.Config.Attempts,
		Phase:                 v1alpha1.RDSMetadataGatePending,
		PreviousDbiResourceId: strings.TrimSpace(input.PreviousDbiResourceId),
		StartedAt:             input.Now.DeepCopy(),
		Message:               "RDS metadata evidence gate started",
	}
	if input.Config.MaxWait > 0 && !input.Now.Time.IsZero() {
		deadline := metav1.NewTime(input.Now.Add(input.Config.MaxWait))
		status.Deadline = &deadline
	}
	return status
}

func attemptCompletionIsNew(status v1alpha1.RDSMetadataGateStatus, completedAt metav1.Time) bool {
	if completedAt.Time.IsZero() {
		return false
	}
	return status.LastCompletedAt == nil || completedAt.After(status.LastCompletedAt.Time)
}

func rdsMetadataAttemptInFlight(status v1alpha1.RDSMetadataGateStatus, attempt RDSMetadataAttemptObservation) bool {
	if status.LastRequestId == "" || status.LastAttemptAt == nil {
		return false
	}
	if status.LastCompletedAt != nil && !status.LastCompletedAt.Before(status.LastAttemptAt) {
		return false
	}
	return attempt.Tracked
}

func exhaustRDSMetadataGate(status v1alpha1.RDSMetadataGateStatus, input RDSMetadataGateInput, deadlineReached bool) v1alpha1.RDSMetadataGateStatus {
	status.Phase = v1alpha1.RDSMetadataGateExhausted
	cause := "attempts-exhausted"
	if deadlineReached {
		cause = "deadline-exhausted"
	}
	if input.Scenario == v1alpha1.RDSMetadataGateReaderReappearance && input.Config.Dependency == v1alpha1.RDSMetadataPrefer {
		status.IdentityResult = v1alpha1.RDSMetadataIdentityReplacement
		status.LastOutcome = "replacement-assumed-after-" + cause
		status.Message = "RDS metadata evidence was unavailable; assuming a replacement reader for one workload rollout"
		return status
	}
	status.LastOutcome = cause
	if input.Config.Dependency == v1alpha1.RDSMetadataRequire {
		status.Message = "metadata attempt budget exhausted; only the scoped action remains held"
	} else {
		status.Message = "metadata attempt budget exhausted; the scoped action continues without this evidence"
	}
	return status
}

func rdsMetadataGateDecision(before, status v1alpha1.RDSMetadataGateStatus, request bool) RDSMetadataGateDecision {
	return RDSMetadataGateDecision{
		Status:  status,
		Request: request,
		Changed: !reflect.DeepEqual(before, status),
	}
}
