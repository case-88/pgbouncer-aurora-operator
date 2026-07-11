package control

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestEffectiveRDSMetadataGateConfigDefaultsAndOverrides(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	reader := EffectiveRDSMetadataGateConfig(resource, v1alpha1.RDSMetadataGateReaderReappearance)
	if reader.Dispatch != v1alpha1.RDSMetadataDispatchUrgent ||
		reader.Dependency != v1alpha1.RDSMetadataPrefer ||
		reader.Scope != v1alpha1.RDSMetadataScopeReaderIdentityReconcile ||
		reader.MaxWait != 10*time.Second || reader.Attempts != 3 {
		t.Fatalf("reader defaults = %+v", reader)
	}
	blueGreen := EffectiveRDSMetadataGateConfig(resource, v1alpha1.RDSMetadataGateBlueGreenSource1)
	if blueGreen.Dispatch != v1alpha1.RDSMetadataDispatchUrgent ||
		blueGreen.Dependency != v1alpha1.RDSMetadataPrefer ||
		blueGreen.Scope != v1alpha1.RDSMetadataScopeBlueGreenSource1 ||
		blueGreen.MaxWait != 1500*time.Millisecond || blueGreen.Attempts != 1 {
		t.Fatalf("blue/green defaults = %+v", blueGreen)
	}

	resource.Spec.TopologyPolicy.RDSMetadata.DefaultPolicy = v1alpha1.RDSMetadataRequire
	resource.Spec.TopologyPolicy.RDSMetadata.ReaderReappearance = v1alpha1.RDSMetadataScenarioPolicySpec{
		Policy:      v1alpha1.RDSMetadataPrefer,
		MaxWait:     metav1.Duration{Duration: 4 * time.Second},
		MaxAttempts: 2,
	}
	reader = EffectiveRDSMetadataGateConfig(resource, v1alpha1.RDSMetadataGateReaderReappearance)
	if reader.Dependency != v1alpha1.RDSMetadataPrefer || reader.MaxWait != 4*time.Second || reader.Attempts != 2 {
		t.Fatalf("reader override = %+v", reader)
	}

	resource.Spec.TopologyPolicy.RDSMetadata.BlueGreenSource1 = v1alpha1.RDSMetadataScenarioPolicySpec{
		Policy:      v1alpha1.RDSMetadataRequire,
		MaxWait:     metav1.Duration{Duration: 2 * time.Second},
		MaxAttempts: 2,
	}
	blueGreen = EffectiveRDSMetadataGateConfig(resource, v1alpha1.RDSMetadataGateBlueGreenSource1)
	if blueGreen.Dependency != v1alpha1.RDSMetadataPrefer || blueGreen.MaxWait != 2*time.Second || blueGreen.Attempts != 2 {
		t.Fatalf("source 1 must stay Prefer while allowing budget overrides: %+v", blueGreen)
	}

	backendJump := MetadataPolicyForScenario(resource, MetadataScenarioBlueGreenBackendJump)
	if backendJump.Dispatch != v1alpha1.RDSMetadataDispatchUrgent || backendJump.Dependency != v1alpha1.RDSMetadataRequire ||
		backendJump.Scope != v1alpha1.RDSMetadataScopeBlueGreenBackendJump {
		t.Fatalf("backend jump policy = %+v", backendJump)
	}
}

func TestMetadataScenarioPoliciesNeverUseGlobalRequireScope(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	scenarios := []MetadataScenario{
		MetadataScenarioBaseEnrichment,
		MetadataScenarioFailoverDetection,
		MetadataScenarioFailoverWindowExpiry,
		MetadataScenarioFormerWriterDemotion,
		MetadataScenarioReaderAdd,
		MetadataScenarioReaderReappearance,
		MetadataScenarioReaderRemoval,
		MetadataScenarioReaderFallback,
		MetadataScenarioBlueGreenPreload,
		MetadataScenarioBlueGreenRoleMapping,
		MetadataScenarioBlueGreenAlias,
		MetadataScenarioBlueGreenSource1,
		MetadataScenarioBlueGreenBackendJump,
		MetadataScenarioBlueGreenWindowExtend,
		MetadataScenarioBlueGreenSettle,
		MetadataScenarioReaderPlacement,
		MetadataScenarioReaderWorkloadAdmission,
	}
	for _, scenario := range scenarios {
		policy := MetadataPolicyForScenario(resource, scenario)
		if policy.Dependency == v1alpha1.RDSMetadataRequire && policy.Scope == v1alpha1.RDSMetadataScopeNone {
			t.Fatalf("Require scenario %s has no narrow scope: %+v", scenario, policy)
		}
	}
	for _, scenario := range []MetadataScenario{
		MetadataScenarioFailoverWindowExpiry,
		MetadataScenarioFormerWriterDemotion,
		MetadataScenarioReaderFallback,
	} {
		if policy := MetadataPolicyForScenario(resource, scenario); policy.Dispatch != v1alpha1.RDSMetadataDispatchNone {
			t.Fatalf("RDS-independent scenario %s dispatches metadata: %+v", scenario, policy)
		}
	}
}

func TestDecideRDSMetadataGateReaderRequireExhaustsThreeAttemptsAndHoldsOnlyItsScope(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	config := MetadataScenarioPolicy{Dispatch: v1alpha1.RDSMetadataDispatchUrgent, Dependency: v1alpha1.RDSMetadataRequire, Scope: v1alpha1.RDSMetadataScopeReaderIdentityReconcile, MaxWait: 10 * time.Second, Attempts: 3}
	input := RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config:                config,
		Now:                   now,
	}

	decision := DecideRDSMetadataGate(input)
	if !decision.Request || decision.Status.Phase != v1alpha1.RDSMetadataGatePending {
		t.Fatalf("initial decision = %+v", decision)
	}
	for attempt := int32(1); attempt <= 3; attempt++ {
		acceptedAt := metav1.NewTime(now.Add(time.Duration(attempt) * time.Second))
		status := RecordRDSMetadataAttemptAccepted(decision.Status, "request", acceptedAt)
		completedAt := metav1.NewTime(acceptedAt.Add(100 * time.Millisecond))
		input.Existing = status
		input.Now = completedAt
		input.Attempt = RDSMetadataAttemptObservation{Found: true, Status: "refresh-failed", CompletedAt: completedAt}
		decision = DecideRDSMetadataGate(input)
		if attempt < 3 && !decision.Request {
			t.Fatalf("attempt %d should schedule the next refresh: %+v", attempt, decision)
		}
	}
	if decision.Request || decision.Status.Phase != v1alpha1.RDSMetadataGateExhausted || decision.Status.Attempts != 3 || decision.Status.IdentityResult != "" {
		t.Fatalf("exhausted reader decision = %+v", decision)
	}
	resource := &v1alpha1.PgBouncerAurora{Status: v1alpha1.PgBouncerAuroraStatus{RDSMetadataGates: []v1alpha1.RDSMetadataGateStatus{decision.Status}}}
	if !RDSMetadataScopeHeld(resource, v1alpha1.RDSMetadataScopeReaderIdentityReconcile, "pg-0") ||
		RDSMetadataScopeHeld(resource, v1alpha1.RDSMetadataScopeBlueGreenBackendJump, "pg-0") {
		t.Fatalf("Require must hold only its declared scope: %+v", decision.Status)
	}
}

func TestDecideRDSMetadataGateReaderPreferAssumesReplacementAndKeepsTerminalResult(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	config := MetadataScenarioPolicy{
		Dispatch:   v1alpha1.RDSMetadataDispatchUrgent,
		Dependency: v1alpha1.RDSMetadataPrefer,
		Scope:      v1alpha1.RDSMetadataScopeReaderIdentityReconcile,
		MaxWait:    10 * time.Second,
		Attempts:   3,
	}
	initial := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config:                config,
		Now:                   started,
	}).Status

	exhausted := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              initial.Scenario,
		Target:                initial.Target,
		TriggerID:             initial.TriggerId,
		PreviousDbiResourceId: initial.PreviousDbiResourceId,
		Existing:              initial,
		Config:                config,
		Now:                   metav1.NewTime(started.Add(11 * time.Second)),
	}).Status
	if exhausted.Phase != v1alpha1.RDSMetadataGateExhausted || exhausted.IdentityResult != v1alpha1.RDSMetadataIdentityReplacement {
		t.Fatalf("Prefer exhaustion must assume replacement: %+v", exhausted)
	}

	lateRefresh := started.Add(12 * time.Second)
	stable := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:                 exhausted.Scenario,
		Target:                   exhausted.Target,
		TriggerID:                exhausted.TriggerId,
		PreviousDbiResourceId:    exhausted.PreviousDbiResourceId,
		Existing:                 exhausted,
		Config:                   config,
		MetadataRefreshStartedAt: lateRefresh,
		Metadata: []domain.RDSMetadataObservation{{
			InstanceName: "pg-0", DbiResourceId: "dbi-old", Status: "available",
		}},
		Now: metav1.NewTime(lateRefresh),
	}).Status
	if stable.Phase != v1alpha1.RDSMetadataGateExhausted || stable.IdentityResult != v1alpha1.RDSMetadataIdentityReplacement || stable.LastOutcome != exhausted.LastOutcome {
		t.Fatalf("late evidence must not rewrite a terminal trigger: before=%+v after=%+v", exhausted, stable)
	}
}

func TestDecideRDSMetadataGateDeadlineWinsWhileAttemptIsInFlight(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	config := MetadataScenarioPolicy{Dispatch: v1alpha1.RDSMetadataDispatchUrgent, Dependency: v1alpha1.RDSMetadataRequire, Scope: v1alpha1.RDSMetadataScopeReaderIdentityReconcile, MaxWait: 10 * time.Second, Attempts: 3}
	decision := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config:                config,
		Now:                   now,
	})
	status := RecordRDSMetadataAttemptAccepted(decision.Status, "request-1", now)
	decision = DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              status.Scenario,
		Target:                status.Target,
		TriggerID:             status.TriggerId,
		PreviousDbiResourceId: status.PreviousDbiResourceId,
		Existing:              status,
		Config:                config,
		Now:                   metav1.NewTime(now.Add(11 * time.Second)),
	})
	if decision.Status.Phase != v1alpha1.RDSMetadataGateExhausted || decision.Request {
		t.Fatalf("deadline decision = %+v", decision)
	}
}

func TestDecideRDSMetadataGateRetriesOnlyOrphanedAcceptedRequest(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	config := MetadataScenarioPolicy{Dispatch: v1alpha1.RDSMetadataDispatchUrgent, Dependency: v1alpha1.RDSMetadataRequire, Scope: v1alpha1.RDSMetadataScopeReaderIdentityReconcile, MaxWait: 10 * time.Second, Attempts: 3}
	initial := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config:                config,
		Now:                   now,
	}).Status
	accepted := RecordRDSMetadataAttemptAccepted(initial, "request-1", now)
	input := RDSMetadataGateInput{
		Scenario:              accepted.Scenario,
		Target:                accepted.Target,
		TriggerID:             accepted.TriggerId,
		PreviousDbiResourceId: accepted.PreviousDbiResourceId,
		Existing:              accepted,
		Config:                config,
		Now:                   metav1.NewTime(now.Add(time.Second)),
	}

	input.Attempt = RDSMetadataAttemptObservation{Tracked: true}
	tracked := DecideRDSMetadataGate(input)
	if tracked.Request || tracked.Status.Phase != v1alpha1.RDSMetadataGateWaiting {
		t.Fatalf("tracked request must remain in flight: %+v", tracked)
	}

	input.Attempt = RDSMetadataAttemptObservation{}
	orphaned := DecideRDSMetadataGate(input)
	if !orphaned.Request || orphaned.Status.Phase != v1alpha1.RDSMetadataGatePending || orphaned.Status.Attempts != 1 {
		t.Fatalf("orphaned request must use the remaining retry budget: %+v", orphaned)
	}
}

func TestRDSMetadataGateRestartPreservesAttemptBudget(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	config := MetadataScenarioPolicy{
		Dispatch:   v1alpha1.RDSMetadataDispatchUrgent,
		Dependency: v1alpha1.RDSMetadataRequire,
		Scope:      v1alpha1.RDSMetadataScopeReaderIdentityReconcile,
		MaxWait:    10 * time.Second,
		Attempts:   3,
	}
	initial := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config:                config,
		Now:                   now,
	}).Status
	accepted := RecordRDSMetadataAttemptAccepted(initial, "request-1", now)

	// A restarted operator has the serialized gate status but no in-memory
	// completion record. It may spend the next attempt, not reset to zero.
	restartedResource := &v1alpha1.PgBouncerAurora{}
	restartedResource.Status.RDSMetadataGates = []v1alpha1.RDSMetadataGateStatus{accepted}
	existing := restartedResource.Status.RDSMetadataGates[0]
	decision := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              accepted.Scenario,
		Target:                accepted.Target,
		TriggerID:             accepted.TriggerId,
		PreviousDbiResourceId: accepted.PreviousDbiResourceId,
		Existing:              existing,
		Config:                config,
		Now:                   metav1.NewTime(now.Add(time.Second)),
		Attempt:               RDSMetadataAttemptObservation{},
	})
	if !decision.Request || decision.Status.Attempts != 1 || decision.Status.Phase != v1alpha1.RDSMetadataGatePending {
		t.Fatalf("restart orphan retry = %+v", decision)
	}

	for attempt := int32(2); attempt <= 3; attempt++ {
		acceptedAt := metav1.NewTime(now.Add(time.Duration(attempt) * time.Second))
		accepted = RecordRDSMetadataAttemptAccepted(decision.Status, "request", acceptedAt)
		decision = DecideRDSMetadataGate(RDSMetadataGateInput{
			Scenario:              accepted.Scenario,
			Target:                accepted.Target,
			TriggerID:             accepted.TriggerId,
			PreviousDbiResourceId: accepted.PreviousDbiResourceId,
			Existing:              accepted,
			Config:                config,
			Now:                   acceptedAt,
			Attempt:               RDSMetadataAttemptObservation{Found: true, Status: "refresh-failed", CompletedAt: acceptedAt},
		})
	}
	if decision.Request || decision.Status.Attempts != 3 || decision.Status.Phase != v1alpha1.RDSMetadataGateExhausted {
		t.Fatalf("restart must preserve and exhaust the budget: %+v", decision)
	}
}

func TestDecideRDSMetadataGatePreferExhaustionDoesNotBlock(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	config := MetadataScenarioPolicy{Dispatch: v1alpha1.RDSMetadataDispatchUrgent, Dependency: v1alpha1.RDSMetadataPrefer, Scope: v1alpha1.RDSMetadataScopeBlueGreenSource1, MaxWait: 1500 * time.Millisecond, Attempts: 1}
	decision := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:  v1alpha1.RDSMetadataGateBlueGreenSource1,
		Target:    "pg-poc",
		TriggerID: "window-1",
		Config:    config,
		Now:       now,
	})
	status := RecordRDSMetadataAttemptAccepted(decision.Status, "request-1", now)
	completedAt := metav1.NewTime(now.Add(time.Second))
	decision = DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:  status.Scenario,
		Target:    status.Target,
		TriggerID: status.TriggerId,
		Existing:  status,
		Config:    config,
		Attempt:   RDSMetadataAttemptObservation{Found: true, Status: "refresh-failed", CompletedAt: completedAt},
		Now:       completedAt,
	})
	if decision.Status.Phase != v1alpha1.RDSMetadataGateExhausted || decision.Request {
		t.Fatalf("Prefer exhaustion = %+v", decision)
	}
}

func TestDecideRDSMetadataGateFreshEvidenceSatisfiesRequire(t *testing.T) {
	started := metav1.Now()
	config := MetadataScenarioPolicy{Dispatch: v1alpha1.RDSMetadataDispatchUrgent, Dependency: v1alpha1.RDSMetadataRequire, Scope: v1alpha1.RDSMetadataScopeReaderIdentityReconcile, MaxWait: 10 * time.Second, Attempts: 3}
	initial := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config:                config,
		Now:                   started,
	}).Status

	for _, tt := range []struct {
		name       string
		currentDbi string
		want       v1alpha1.RDSMetadataIdentityResult
	}{
		{name: "same physical instance", currentDbi: "dbi-old", want: v1alpha1.RDSMetadataIdentitySame},
		{name: "replacement physical instance", currentDbi: "dbi-new", want: v1alpha1.RDSMetadataIdentityReplacement},
	} {
		t.Run(tt.name, func(t *testing.T) {
			refreshedAt := started.Add(time.Second)
			decision := DecideRDSMetadataGate(RDSMetadataGateInput{
				Scenario:                 v1alpha1.RDSMetadataGateReaderReappearance,
				Target:                   "pg-0",
				TriggerID:                "missing-1",
				PreviousDbiResourceId:    "dbi-old",
				Existing:                 initial,
				Config:                   config,
				MetadataRefreshStartedAt: refreshedAt,
				Metadata: []domain.RDSMetadataObservation{{
					InstanceName: "pg-0", DbiResourceId: tt.currentDbi, Status: "available",
				}},
				Now: metav1.NewTime(refreshedAt),
			})
			if decision.Status.Phase != v1alpha1.RDSMetadataGateSatisfied || decision.Request {
				t.Fatalf("satisfied decision = %+v", decision)
			}
			if decision.Status.IdentityResult != tt.want || decision.Status.ObservedDbiResourceId != tt.currentDbi {
				t.Fatalf("identity result = %+v", decision.Status)
			}
		})
	}
}

func TestDecideRDSMetadataGateRejectsSnapshotOlderThanGate(t *testing.T) {
	started := metav1.Now()
	config := MetadataScenarioPolicy{Dispatch: v1alpha1.RDSMetadataDispatchUrgent, Dependency: v1alpha1.RDSMetadataRequire, Scope: v1alpha1.RDSMetadataScopeReaderIdentityReconcile, MaxWait: 10 * time.Second, Attempts: 3}
	initial := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:              v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                "pg-0",
		TriggerID:             "missing-1",
		PreviousDbiResourceId: "dbi-old",
		Config:                config,
		Now:                   started,
	}).Status
	decision := DecideRDSMetadataGate(RDSMetadataGateInput{
		Scenario:                 v1alpha1.RDSMetadataGateReaderReappearance,
		Target:                   "pg-0",
		TriggerID:                "missing-1",
		PreviousDbiResourceId:    "dbi-old",
		Existing:                 initial,
		Config:                   config,
		MetadataRefreshStartedAt: started.Add(-time.Second),
		Metadata: []domain.RDSMetadataObservation{{
			InstanceName: "pg-0", DbiResourceId: "dbi-old", Status: "available",
		}},
		Now: metav1.NewTime(started.Add(time.Second)),
	})
	if decision.Status.Phase == v1alpha1.RDSMetadataGateSatisfied {
		t.Fatalf("stale snapshot must not satisfy gate: %+v", decision)
	}
}
