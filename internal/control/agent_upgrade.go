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
	Healthy            bool
	Converged          bool
	ContractCompatible bool
}

// AgentUpgradeInput contains only observed values and injected scheduling gates.
type AgentUpgradeInput struct {
	Policy       v1alpha1.AgentUpgradePolicy
	DesiredImage string
	WindowOpen   bool
	Hold         bool
	HoldReason   string
	Deployments  []AgentDeploymentState
}

// AgentUpgradePlan fixes the image each deployment may receive in this pass.
// Apply consumes Images without interpreting the upgrade policy.
type AgentUpgradePlan struct {
	Policy               v1alpha1.AgentUpgradePolicy
	Images               map[string]string
	SelectedDeployment   string
	InProgressDeployment string
	PendingDeployments   []string
	CompletedDeployments []string
	Complete             bool
	WaitingForWindow     bool
	Held                 bool
	BlockedReason        string
}

// ImageFor returns the image selected for a deployment. The desired image is
// the safe default for newly created or otherwise unobserved deployments.
func (p AgentUpgradePlan) ImageFor(deploymentName, desiredImage string) string {
	if image, ok := p.Images[deploymentName]; ok && image != "" {
		return image
	}
	return desiredImage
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
		Policy: effectiveAgentUpgradePolicy(in.Policy),
		Images: make(map[string]string, len(states)),
	}
	switch plan.Policy {
	case v1alpha1.AgentUpgradeNone:
		for _, state := range states {
			plan.Images[state.Name] = imageForExisting(state, in.DesiredImage)
		}
		plan.Complete = true
		return plan
	case v1alpha1.AgentUpgradeRollout:
		for _, state := range states {
			plan.Images[state.Name] = in.DesiredImage
		}
		plan.Complete = true
		return plan
	}

	for _, state := range states {
		plan.Images[state.Name] = imageForExisting(state, in.DesiredImage)
	}

	for index, state := range states {
		if !state.Exists {
			continue
		}
		if state.CurrentImage != in.DesiredImage {
			plan.PendingDeployments = pendingAgentDeployments(states[index:], in.DesiredImage)
			if in.Hold {
				plan.Held = true
				plan.BlockedReason = in.HoldReason
				return plan
			}
			if !in.WindowOpen {
				plan.WaitingForWindow = true
				plan.BlockedReason = "maintenance window is closed"
				return plan
			}
			plan.SelectedDeployment = state.Name
			plan.InProgressDeployment = state.Name
			plan.Images[state.Name] = in.DesiredImage
			return plan
		}
		if !state.Healthy || !state.Converged || !state.ContractCompatible {
			plan.InProgressDeployment = state.Name
			plan.PendingDeployments = pendingAgentDeployments(states[index+1:], in.DesiredImage)
			plan.BlockedReason = agentUpgradeBlockedReason(state)
			return plan
		}
		plan.CompletedDeployments = append(plan.CompletedDeployments, state.Name)
	}

	plan.Complete = true
	return plan
}

func effectiveAgentUpgradePolicy(policy v1alpha1.AgentUpgradePolicy) v1alpha1.AgentUpgradePolicy {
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

func pendingAgentDeployments(states []AgentDeploymentState, desiredImage string) []string {
	pending := make([]string, 0, len(states))
	for _, state := range states {
		if state.Exists && state.CurrentImage != desiredImage {
			pending = append(pending, state.Name)
		}
	}
	return pending
}

func agentUpgradeBlockedReason(state AgentDeploymentState) string {
	switch {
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
