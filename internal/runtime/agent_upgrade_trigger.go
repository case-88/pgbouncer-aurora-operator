package runtime

import (
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

type agentUpgradeTriggerReason string

const (
	agentUpgradeTriggerStartup       agentUpgradeTriggerReason = "operator-startup"
	agentUpgradeTriggerSpecChange    agentUpgradeTriggerReason = "spec-change"
	agentUpgradeTriggerTargetChange  agentUpgradeTriggerReason = "target-change"
	agentUpgradeTriggerPolicyChange  agentUpgradeTriggerReason = "policy-change"
	agentUpgradeTriggerActiveRollout agentUpgradeTriggerReason = "active-rollout"
	agentUpgradeTriggerWindow        agentUpgradeTriggerReason = "maintenance-window"
	agentUpgradeTriggerCompatibility agentUpgradeTriggerReason = "compatibility-change"
)

type agentUpgradeTrigger struct {
	Observe bool
	Reasons []agentUpgradeTriggerReason
}

func (r *PgBouncerAuroraReconciler) decideAgentUpgradeTrigger(
	key types.NamespacedName,
	resource *v1alpha1.PgBouncerAurora,
	targetImage string,
	compatibility v1alpha1.AgentCompatibilityStatus,
	now time.Time,
) agentUpgradeTrigger {
	trigger := agentUpgradeTrigger{}
	add := func(reason agentUpgradeTriggerReason) {
		trigger.Observe = true
		trigger.Reasons = append(trigger.Reasons, reason)
	}
	if !r.agentUpgradeObservedSinceStartup(key) {
		add(agentUpgradeTriggerStartup)
	}
	if resource.Generation != resource.Status.ObservedGeneration {
		add(agentUpgradeTriggerSpecChange)
	}
	if resource.Status.AgentUpgrade.TargetImage != targetImage {
		add(agentUpgradeTriggerTargetChange)
	}
	if resource.Status.AgentUpgrade.Policy != control.EffectiveAgentUpgradePolicy(resource.Spec.Agent.UpgradePolicy) {
		add(agentUpgradeTriggerPolicyChange)
	}
	switch resource.Status.AgentUpgrade.Phase {
	case v1alpha1.AgentUpgradePhasePending,
		v1alpha1.AgentUpgradePhaseUpgrading,
		v1alpha1.AgentUpgradePhaseWaitingForConvergence,
		v1alpha1.AgentUpgradePhaseWaitingForTopology:
		add(agentUpgradeTriggerActiveRollout)
	case v1alpha1.AgentUpgradePhaseWaitingForWindow:
		if resource.Status.AgentUpgrade.NextWindowTime == nil || !now.Before(resource.Status.AgentUpgrade.NextWindowTime.Time) {
			add(agentUpgradeTriggerWindow)
		}
	}
	if agentCompatibilityLogStateChanged(resource.Status.AgentCompatibility, compatibility) &&
		compatibility.Phase != v1alpha1.AgentCompatibilityPhaseCompatible &&
		compatibility.Phase != v1alpha1.AgentCompatibilityPhaseBootstrap {
		add(agentUpgradeTriggerCompatibility)
	}
	return trigger
}

func (r *PgBouncerAuroraReconciler) agentUpgradeObservedSinceStartup(key types.NamespacedName) bool {
	r.agentUpgradeObservationMu.Lock()
	defer r.agentUpgradeObservationMu.Unlock()
	return r.agentUpgradeObserved != nil && r.agentUpgradeObserved[key]
}

func (r *PgBouncerAuroraReconciler) markAgentUpgradeObserved(key types.NamespacedName) {
	r.agentUpgradeObservationMu.Lock()
	defer r.agentUpgradeObservationMu.Unlock()
	if r.agentUpgradeObserved == nil {
		r.agentUpgradeObserved = map[types.NamespacedName]bool{}
	}
	r.agentUpgradeObserved[key] = true
}

func (r *PgBouncerAuroraReconciler) forgetAgentUpgradeObservation(key types.NamespacedName) {
	r.agentUpgradeObservationMu.Lock()
	defer r.agentUpgradeObservationMu.Unlock()
	delete(r.agentUpgradeObserved, key)
}

func agentUpgradeStatusRequeueAfter(status v1alpha1.AgentUpgradeStatus, now time.Time) time.Duration {
	if status.Phase != v1alpha1.AgentUpgradePhaseWaitingForWindow || status.NextWindowTime == nil {
		return 0
	}
	delay := status.NextWindowTime.Sub(now)
	if delay <= 0 {
		return time.Second
	}
	return delay
}
