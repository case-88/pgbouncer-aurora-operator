package control

import (
	"fmt"
	"sort"
	"strings"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// AgentContractObservation is one Pod's observed wire-contract report. The
// runtime layer builds these values from Pod annotations; compatibility policy
// remains pure and independent of Kubernetes reads.
type AgentContractObservation struct {
	Pod                      string
	Instance                 string
	HasAck                   bool
	SupportedContractVersion int
}

type AgentCompatibilityInput struct {
	OperatorContractVersion int
	Pods                    []AgentContractObservation
}

// AgentCompatibilityDecision protects normal CR mutation independently from
// the configured image-upgrade policy. Rollout and Smart may use their own
// narrow remediation path while Freeze is true; None leaves the CR frozen.
type AgentCompatibilityDecision struct {
	Phase                   v1alpha1.AgentCompatibilityPhase
	OperatorContractVersion int
	ObservedPods            int
	AcknowledgedPods        int
	IncompatiblePods        []AgentContractObservation
	UnacknowledgedPods      []string
	Freeze                  bool
	Message                 string
}

// DecideAgentCompatibility requires an exact contract match. A higher agent
// contract is not assumed backward-compatible: both binaries must explicitly
// agree on the one wire contract this operator will publish.
func DecideAgentCompatibility(in AgentCompatibilityInput) AgentCompatibilityDecision {
	decision := AgentCompatibilityDecision{
		OperatorContractVersion: in.OperatorContractVersion,
		ObservedPods:            len(in.Pods),
	}
	if len(in.Pods) == 0 {
		decision.Phase = v1alpha1.AgentCompatibilityPhaseBootstrap
		decision.Message = "no agent pods exist yet; bootstrap mutation remains enabled"
		return decision
	}

	pods := append([]AgentContractObservation(nil), in.Pods...)
	sort.Slice(pods, func(i, j int) bool {
		if pods[i].Pod != pods[j].Pod {
			return pods[i].Pod < pods[j].Pod
		}
		return pods[i].Instance < pods[j].Instance
	})
	for _, pod := range pods {
		if !pod.HasAck {
			decision.UnacknowledgedPods = append(decision.UnacknowledgedPods, pod.Pod)
			continue
		}
		decision.AcknowledgedPods++
		if pod.SupportedContractVersion != in.OperatorContractVersion {
			decision.IncompatiblePods = append(decision.IncompatiblePods, pod)
		}
	}

	switch {
	case len(decision.IncompatiblePods) > 0:
		decision.Phase = v1alpha1.AgentCompatibilityPhaseMismatch
		decision.Freeze = true
		decision.Message = fmt.Sprintf(
			"agent contract mismatch: operator=%d agents=%s",
			in.OperatorContractVersion,
			formatAgentContractObservations(decision.IncompatiblePods),
		)
	case len(decision.UnacknowledgedPods) > 0:
		decision.Phase = v1alpha1.AgentCompatibilityPhaseUnknown
		decision.Freeze = true
		decision.Message = "agent contract is not acknowledged by pods: " + strings.Join(decision.UnacknowledgedPods, ",")
	default:
		decision.Phase = v1alpha1.AgentCompatibilityPhaseCompatible
		decision.Message = fmt.Sprintf("all %d agent pods report contract %d", decision.ObservedPods, in.OperatorContractVersion)
	}
	return decision
}

// EnforceAgentCompatibility overlays only the safety freeze. It does not
// rewrite topology membership, so the last known-good plan remains available
// for status and for the narrow agent-only remediation path.
func EnforceAgentCompatibility(plan Output, compatibility AgentCompatibilityDecision) Output {
	if !compatibility.Freeze {
		return plan
	}
	out := plan
	out.Frozen = true
	out.Reasons = append(append([]string(nil), plan.Reasons...), compatibility.Message)
	return out
}

func formatAgentContractObservations(pods []AgentContractObservation) string {
	items := make([]string, 0, len(pods))
	for _, pod := range pods {
		items = append(items, fmt.Sprintf("%s=%d", pod.Pod, pod.SupportedContractVersion))
	}
	return strings.Join(items, ",")
}
