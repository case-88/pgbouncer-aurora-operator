package runtime

import (
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

func TestDecideAgentUpgradeTrigger(t *testing.T) {
	now := time.Date(2026, time.July, 11, 5, 0, 0, 0, time.UTC)
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	resource := sampleResource()
	resource.Generation = 7
	resource.Status.ObservedGeneration = 7
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		TargetImage: "agent:new",
		Phase:       v1alpha1.AgentUpgradePhaseComplete,
	}
	resource.Status.AgentCompatibility = v1alpha1.AgentCompatibilityStatus{
		Phase:                   v1alpha1.AgentCompatibilityPhaseCompatible,
		OperatorContractVersion: 1,
	}
	reconciler := &PgBouncerAuroraReconciler{}

	startup := reconciler.decideAgentUpgradeTrigger(key, resource, "agent:new", resource.Status.AgentCompatibility, now)
	if !startup.Observe || !slices.Contains(startup.Reasons, agentUpgradeTriggerStartup) {
		t.Fatalf("startup trigger = %#v", startup)
	}
	reconciler.markAgentUpgradeObserved(key)
	if idle := reconciler.decideAgentUpgradeTrigger(key, resource, "agent:new", resource.Status.AgentCompatibility, now); idle.Observe {
		t.Fatalf("idle reconcile must not observe upgrades: %#v", idle)
	}

	tests := []struct {
		name   string
		mutate func(*v1alpha1.PgBouncerAurora) v1alpha1.AgentCompatibilityStatus
		reason agentUpgradeTriggerReason
	}{
		{
			name: "spec change",
			mutate: func(item *v1alpha1.PgBouncerAurora) v1alpha1.AgentCompatibilityStatus {
				item.Generation++
				return item.Status.AgentCompatibility
			},
			reason: agentUpgradeTriggerSpecChange,
		},
		{
			name: "target image change",
			mutate: func(item *v1alpha1.PgBouncerAurora) v1alpha1.AgentCompatibilityStatus {
				item.Status.AgentUpgrade.TargetImage = "agent:old"
				return item.Status.AgentCompatibility
			},
			reason: agentUpgradeTriggerTargetChange,
		},
		{
			name: "policy change",
			mutate: func(item *v1alpha1.PgBouncerAurora) v1alpha1.AgentCompatibilityStatus {
				item.Status.AgentUpgrade.Policy = v1alpha1.AgentUpgradeNone
				return item.Status.AgentCompatibility
			},
			reason: agentUpgradeTriggerPolicyChange,
		},
		{
			name: "active smart rollout",
			mutate: func(item *v1alpha1.PgBouncerAurora) v1alpha1.AgentCompatibilityStatus {
				item.Status.AgentUpgrade.Phase = v1alpha1.AgentUpgradePhaseWaitingForConvergence
				return item.Status.AgentCompatibility
			},
			reason: agentUpgradeTriggerActiveRollout,
		},
		{
			name: "contract became unknown",
			mutate: func(item *v1alpha1.PgBouncerAurora) v1alpha1.AgentCompatibilityStatus {
				compatibility := item.Status.AgentCompatibility
				compatibility.Phase = v1alpha1.AgentCompatibilityPhaseUnknown
				compatibility.UnacknowledgedPods = []string{"sample-writer-0"}
				return compatibility
			},
			reason: agentUpgradeTriggerCompatibility,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := resource.DeepCopy()
			compatibility := tt.mutate(item)
			trigger := reconciler.decideAgentUpgradeTrigger(key, item, "agent:new", compatibility, now)
			if !trigger.Observe || !slices.Contains(trigger.Reasons, tt.reason) {
				t.Fatalf("trigger = %#v, want reason %q", trigger, tt.reason)
			}
		})
	}
}

func TestAgentUpgradeWindowTriggersOnlyWhenDue(t *testing.T) {
	now := time.Date(2026, time.July, 11, 5, 0, 0, 0, time.UTC)
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	resource := sampleResource()
	resource.Generation = 1
	resource.Status.ObservedGeneration = 1
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	next := metav1.NewTime(now.Add(time.Hour))
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:         v1alpha1.AgentUpgradeSmart,
		TargetImage:    "agent:new",
		Phase:          v1alpha1.AgentUpgradePhaseWaitingForWindow,
		NextWindowTime: &next,
	}
	compatibility := v1alpha1.AgentCompatibilityStatus{Phase: v1alpha1.AgentCompatibilityPhaseCompatible}
	resource.Status.AgentCompatibility = compatibility
	reconciler := &PgBouncerAuroraReconciler{}
	reconciler.markAgentUpgradeObserved(key)

	if early := reconciler.decideAgentUpgradeTrigger(key, resource, "agent:new", compatibility, now); early.Observe {
		t.Fatalf("closed window must stay idle before due time: %#v", early)
	}
	if got := agentUpgradeStatusRequeueAfter(resource.Status.AgentUpgrade, now); got != time.Hour {
		t.Fatalf("window requeue = %s, want 1h", got)
	}
	due := reconciler.decideAgentUpgradeTrigger(key, resource, "agent:new", compatibility, next.Time)
	if !due.Observe || !slices.Contains(due.Reasons, agentUpgradeTriggerWindow) {
		t.Fatalf("due window trigger = %#v", due)
	}
}

func TestAgentCompatibilityStatusKeepsEmptyListsStableAcrossAPIRoundTrip(t *testing.T) {
	current := agentCompatibilityStatus(control.AgentCompatibilityDecision{
		Phase:                   v1alpha1.AgentCompatibilityPhaseCompatible,
		OperatorContractVersion: 1,
		ObservedPods:            4,
		AcknowledgedPods:        4,
		Message:                 "all 4 agent pods report contract 1",
	})
	if current.IncompatiblePods != nil || current.UnacknowledgedPods != nil {
		t.Fatalf("empty compatibility lists must remain nil for stable API round trips: %#v", current)
	}
	previous := current
	previous.IncompatiblePods = nil
	previous.UnacknowledgedPods = nil
	if agentCompatibilityLogStateChanged(previous, current) {
		t.Fatalf("equal compatible status must not emit another transition: previous=%#v current=%#v", previous, current)
	}
}
