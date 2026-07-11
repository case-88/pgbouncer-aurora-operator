package control

import (
	"sort"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// AgentDeploymentState is the observed state needed to plan an agent image
// upgrade. Callers provide resource names so this package stays render-agnostic.
type AgentDeploymentState struct {
	Name               string
	InstanceName       string
	Writer             bool
	Exists             bool
	CurrentImage       string
	CurrentConfigHash  string
	DesiredConfigHash  string
	Healthy            bool
	Converged          bool
	ContractCompatible bool
	FailureReason      string
}

// AgentUpgradeInput contains only observed values and injected scheduling gates.
type AgentUpgradeInput struct {
	Policy       v1alpha1.AgentUpgradePolicy
	DesiredImage string
	WindowOpen   bool
	Hold         bool
	HoldReason   string
	// RolloutActive identifies a Deployment selected by an earlier pass.
	// Health and convergence are gates for that active rollout, not triggers
	// for a new one.
	RolloutActive        bool
	InProgressDeployment string
	Deployments          []AgentDeploymentState
	// DetachedDeployments are live traffic=none reader Deployments that still
	// participate in an active Smart rollout before normal retention deletes
	// them. Their lifecycle is decided outside the upgrade subsystem.
	DetachedDeployments []string
}

// AgentUpgradePlan fixes the image each deployment may receive in this pass.
// Apply consumes Images without interpreting the upgrade policy.
type AgentUpgradePlan struct {
	Policy               v1alpha1.AgentUpgradePolicy
	Images               map[string]string
	ConfigHashes         map[string]string
	ApplyConfig          map[string]bool
	SelectedDeployment   string
	InProgressDeployment string
	PendingDeployments   []string
	CompletedDeployments []string
	DetachedDeployments  []string
	Complete             bool
	WaitingForWindow     bool
	Held                 bool
	BlockedReason        string
	FailureReason        string
	// Reasons explains the selected action or hold for the reconcile pump's
	// transition-only INFO log; control itself never writes logs.
	Reasons []string
}

// ImageFor returns the image selected for a deployment. The desired image is
// the safe default for newly created or otherwise unobserved deployments.
func (p AgentUpgradePlan) ImageFor(deploymentName, desiredImage string) string {
	if image, ok := p.Images[deploymentName]; ok && image != "" {
		return image
	}
	return desiredImage
}

// ConfigHashFor returns the agent configuration fingerprint selected for a
// Deployment. Empty is meaningful for an existing Deployment that an upgrade
// policy intentionally leaves untouched.
func (p AgentUpgradePlan) ConfigHashFor(deploymentName, desiredConfigHash string) string {
	if hash, ok := p.ConfigHashes[deploymentName]; ok {
		return hash
	}
	return desiredConfigHash
}

// ShouldApplyConfig reports whether this reconcile may replace the live agent
// init/sidecar configuration for a Deployment. A selected fingerprint alone is
// not enough: None and an unselected Smart target must preserve the live
// container configuration exactly.
func (p AgentUpgradePlan) ShouldApplyConfig(deploymentName string) bool {
	return p.ApplyConfig[deploymentName]
}

// DecideAgentUpgrade is the pure policy boundary for agent image changes.
func DecideAgentUpgrade(in AgentUpgradeInput) AgentUpgradePlan {
	states := append([]AgentDeploymentState(nil), in.Deployments...)
	sort.Slice(states, func(i, j int) bool {
		if states[i].Writer != states[j].Writer {
			return !states[i].Writer
		}
		if states[i].InstanceName != states[j].InstanceName {
			return states[i].InstanceName < states[j].InstanceName
		}
		return states[i].Name < states[j].Name
	})

	plan := AgentUpgradePlan{
		Policy:              EffectiveAgentUpgradePolicy(in.Policy),
		Images:              make(map[string]string, len(states)),
		ConfigHashes:        make(map[string]string, len(states)),
		ApplyConfig:         make(map[string]bool, len(states)),
		DetachedDeployments: sortedDeploymentNames(in.DetachedDeployments),
	}
	switch plan.Policy {
	case v1alpha1.AgentUpgradeNone:
		for _, state := range states {
			plan.Images[state.Name] = imageForExisting(state, in.DesiredImage)
			plan.ConfigHashes[state.Name] = configHashForExisting(state)
			plan.ApplyConfig[state.Name] = !state.Exists
		}
		if agentUpgradePending(states, in.DesiredImage) {
			plan.Reasons = append(plan.Reasons, "agent change applies to new deployments only")
		}
		plan.Complete = true
		return plan
	case v1alpha1.AgentUpgradeRollout:
		for _, state := range states {
			plan.Images[state.Name] = in.DesiredImage
			plan.ConfigHashes[state.Name] = state.DesiredConfigHash
			plan.ApplyConfig[state.Name] = true
		}
		if agentUpgradePending(states, in.DesiredImage) {
			plan.Reasons = append(plan.Reasons, "rolling all active deployments")
		}
		plan.Complete = true
		return plan
	}
	for _, state := range states {
		plan.Images[state.Name] = imageForExisting(state, in.DesiredImage)
		plan.ConfigHashes[state.Name] = configHashForExisting(state)
		plan.ApplyConfig[state.Name] = !state.Exists
	}

	// A persisted selection owns the rollout until that exact Deployment has
	// converged. New topology or configuration drift must not replace it merely
	// because readers sort before the active writer.
	if in.RolloutActive {
		if active, ok := agentDeploymentState(states, in.InProgressDeployment); ok {
			plan.InProgressDeployment = active.Name
			plan.PendingDeployments = pendingAgentDeployments(states, in.DesiredImage)
			switch {
			case !active.Exists:
				plan.BlockedReason = "deployment has not been created"
				plan.Reasons = append(plan.Reasons, "waiting for deployment creation: "+active.Name)
				return plan
			case agentUpgradeNeeded(active, in.DesiredImage):
				if in.Hold {
					plan.Held = true
					plan.BlockedReason = in.HoldReason
					plan.Reasons = append(plan.Reasons, "rollout held: "+in.HoldReason)
					return plan
				}
				if !in.WindowOpen {
					plan.WaitingForWindow = true
					plan.BlockedReason = "maintenance window is closed"
					plan.Reasons = append(plan.Reasons, "waiting for maintenance window")
					return plan
				}
				plan.SelectedDeployment = active.Name
				plan.Images[active.Name] = in.DesiredImage
				plan.ConfigHashes[active.Name] = active.DesiredConfigHash
				plan.ApplyConfig[active.Name] = true
				plan.Reasons = append(plan.Reasons, "resuming selected deployment: "+active.Name)
				return plan
			case active.FailureReason != "" || !active.Healthy || !active.Converged || !active.ContractCompatible:
				plan.BlockedReason = agentUpgradeBlockedReason(active)
				if active.FailureReason != "" {
					plan.FailureReason = active.FailureReason
				}
				plan.Reasons = append(plan.Reasons, "waiting for "+active.Name+": "+plan.BlockedReason)
				return plan
			}
			plan.InProgressDeployment = ""
		}
	}

	rolloutPending := agentUpgradePending(states, in.DesiredImage)
	for index, state := range states {
		if !state.Exists {
			if !rolloutPending {
				continue
			}
			plan.InProgressDeployment = state.Name
			plan.PendingDeployments = pendingAgentDeployments(states[index:], in.DesiredImage)
			plan.BlockedReason = "deployment has not been created"
			plan.Reasons = append(plan.Reasons, "waiting for deployment creation: "+state.Name)
			return plan
		}
		if agentUpgradeNeeded(state, in.DesiredImage) {
			plan.PendingDeployments = pendingAgentDeployments(states[index:], in.DesiredImage)
			if in.Hold {
				plan.Held = true
				plan.BlockedReason = in.HoldReason
				plan.Reasons = append(plan.Reasons, "rollout held: "+in.HoldReason)
				return plan
			}
			if !in.WindowOpen {
				plan.WaitingForWindow = true
				plan.BlockedReason = "maintenance window is closed"
				plan.Reasons = append(plan.Reasons, "waiting for maintenance window")
				return plan
			}
			plan.SelectedDeployment = state.Name
			plan.InProgressDeployment = state.Name
			plan.Images[state.Name] = in.DesiredImage
			plan.ConfigHashes[state.Name] = state.DesiredConfigHash
			plan.ApplyConfig[state.Name] = true
			plan.Reasons = append(plan.Reasons, "selected deployment: "+state.Name)
			return plan
		}
		plan.CompletedDeployments = append(plan.CompletedDeployments, state.Name)
	}

	plan.Complete = true
	if in.RolloutActive {
		plan.Reasons = append(plan.Reasons, "rollout complete")
	}
	return plan
}

func agentDeploymentState(states []AgentDeploymentState, name string) (AgentDeploymentState, bool) {
	for _, state := range states {
		if state.Name == name {
			return state, true
		}
	}
	return AgentDeploymentState{}, false
}

func agentUpgradePending(states []AgentDeploymentState, desiredImage string) bool {
	for _, state := range states {
		if state.Exists && agentUpgradeNeeded(state, desiredImage) {
			return true
		}
	}
	return false
}

func agentUpgradeNeeded(state AgentDeploymentState, desiredImage string) bool {
	return state.CurrentImage != desiredImage || state.CurrentConfigHash != state.DesiredConfigHash
}

// EffectiveAgentUpgradePolicy normalizes the empty API default and protects
// callers from an unknown value that escaped schema validation.
func EffectiveAgentUpgradePolicy(policy v1alpha1.AgentUpgradePolicy) v1alpha1.AgentUpgradePolicy {
	switch policy {
	case v1alpha1.AgentUpgradeNone, v1alpha1.AgentUpgradeSmart:
		return policy
	case "", v1alpha1.AgentUpgradeRollout:
		return v1alpha1.AgentUpgradeRollout
	default:
		return v1alpha1.AgentUpgradeRollout
	}
}

func imageForExisting(state AgentDeploymentState, desiredImage string) string {
	if !state.Exists || state.CurrentImage == "" {
		return desiredImage
	}
	return state.CurrentImage
}

func configHashForExisting(state AgentDeploymentState) string {
	if !state.Exists {
		return state.DesiredConfigHash
	}
	return state.CurrentConfigHash
}

func pendingAgentDeployments(states []AgentDeploymentState, desiredImage string) []string {
	pending := make([]string, 0, len(states))
	for _, state := range states {
		if !state.Exists || agentUpgradeNeeded(state, desiredImage) {
			pending = append(pending, state.Name)
		}
	}
	return pending
}

func sortedDeploymentNames(names []string) []string {
	if len(names) == 0 {
		return nil
	}
	out := append([]string(nil), names...)
	sort.Strings(out)
	return out
}

func agentUpgradeBlockedReason(state AgentDeploymentState) string {
	switch {
	case state.FailureReason != "":
		return state.FailureReason
	case !state.Healthy:
		return "previous deployment is not healthy"
	case !state.Converged:
		return "previous deployment has not acknowledged the desired generation"
	case !state.ContractCompatible:
		return "previous deployment agent contract is not supported"
	default:
		return "previous deployment has not converged"
	}
}
