package control

import (
	"fmt"
	"sort"
	"strings"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// AgentContractObservation is one Pod's observed wire-contract report plus
// the lifecycle facts needed to judge whether the Pod can matter for safety.
// The runtime layer builds these values from Pod metadata and annotations;
// compatibility policy remains pure and independent of Kubernetes reads.
type AgentContractObservation struct {
	Pod                      string
	Instance                 string
	HasAck                   bool
	SupportedContractVersion int
	// Deleting marks a Pod with a deletionTimestamp: it is on its way out
	// and can never re-enter traffic, so it must not drive a freeze.
	Deleting bool
	// Serving means the Pod's live traffic label is true: the role Services
	// select it right now.
	Serving bool
	// Detached means the Pod's live traffic label is none: deliberately and
	// durably excluded from routing (retired or demoted workloads).
	Detached bool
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
	// UnacknowledgedPods lists every live Pod without an ack, pending and
	// serving alike, for status visibility.
	UnacknowledgedPods []string
	// PendingAckPods are new, not-yet-serving Pods of a rollout: a transition
	// state that holds only their own Deployment's promotion.
	PendingAckPods []string
	// PendingAckInstances maps pending Pods to their managed instance so the
	// reader lifecycle verdict can withhold only the affected reader workload.
	PendingAckInstances []string
	// ServingUnknownPods are routable right now without any ack — the
	// operator cannot guarantee control over them.
	ServingUnknownPods []string
	// RetiredPods counts deleting or detached Pods excluded from the safety
	// judgment because they can no longer serve.
	RetiredPods int
	Freeze      bool
	Message     string
}

// DecideAgentCompatibility requires an exact contract match on every Pod that
// can serve traffic. A higher agent contract is not assumed
// backward-compatible: both binaries must explicitly agree on the one wire
// contract this operator will publish.
//
// The judgment is lifecycle-aware so the operator does not freeze itself with
// rollouts it deliberately started (template traffic transitions roll Pods by
// design): deleting and detached Pods never freeze, a new unacked Pod only
// holds its own Deployment (PendingAck), and the global freeze is reserved
// for an acknowledged version mismatch or a serving Pod without any ack.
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
		if pod.Deleting || pod.Detached {
			decision.RetiredPods++
			if pod.HasAck {
				decision.AcknowledgedPods++
			}
			continue
		}
		if !pod.HasAck {
			decision.UnacknowledgedPods = append(decision.UnacknowledgedPods, pod.Pod)
			if pod.Serving {
				decision.ServingUnknownPods = append(decision.ServingUnknownPods, pod.Pod)
			} else {
				decision.PendingAckPods = append(decision.PendingAckPods, pod.Pod)
				if pod.Instance != "" {
					decision.PendingAckInstances = append(decision.PendingAckInstances, pod.Instance)
				}
			}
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
	case len(decision.ServingUnknownPods) > 0:
		decision.Phase = v1alpha1.AgentCompatibilityPhaseServingUnknown
		decision.Freeze = true
		decision.Message = "pods are serving traffic without an agent ack: " + strings.Join(decision.ServingUnknownPods, ",")
	case len(decision.PendingAckPods) > 0:
		decision.Phase = v1alpha1.AgentCompatibilityPhasePendingAck
		decision.Message = "new pods have not posted their first ack yet; holding only their own deployments: " + strings.Join(decision.PendingAckPods, ",")
	default:
		decision.Phase = v1alpha1.AgentCompatibilityPhaseCompatible
		decision.Message = fmt.Sprintf("all %d agent pods report contract %d", decision.AcknowledgedPods, in.OperatorContractVersion)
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
