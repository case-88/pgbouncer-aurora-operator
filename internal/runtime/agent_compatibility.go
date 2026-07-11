package runtime

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/go-logr/logr"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func observedAgentCompatibility(acks []observe.PodAck) control.AgentCompatibilityDecision {
	pods := make([]control.AgentContractObservation, 0, len(acks))
	for _, ack := range acks {
		pods = append(pods, control.AgentContractObservation{
			Pod:                      ack.Pod,
			Instance:                 ack.Instance,
			HasAck:                   ack.HasAck,
			SupportedContractVersion: ack.Ack.SupportedContractVersion,
			Deleting:                 ack.Deleting,
			Serving:                  ack.Ready && ack.TrafficLabel == render.TrafficTrueValue,
			Detached:                 ack.TrafficLabel == render.TrafficNoneValue,
		})
	}
	return control.DecideAgentCompatibility(control.AgentCompatibilityInput{
		OperatorContractVersion: contract.CurrentContractVersion,
		Pods:                    pods,
	})
}

func agentCompatibilityStatus(decision control.AgentCompatibilityDecision) v1alpha1.AgentCompatibilityStatus {
	status := v1alpha1.AgentCompatibilityStatus{
		Phase:                   decision.Phase,
		OperatorContractVersion: int32(decision.OperatorContractVersion),
		ObservedPods:            int32(decision.ObservedPods),
		AcknowledgedPods:        int32(decision.AcknowledgedPods),
		UnacknowledgedPods:      append([]string(nil), decision.UnacknowledgedPods...),
		Message:                 decision.Message,
	}
	if len(decision.IncompatiblePods) > 0 {
		status.IncompatiblePods = make([]v1alpha1.AgentContractPodStatus, 0, len(decision.IncompatiblePods))
		for _, pod := range decision.IncompatiblePods {
			status.IncompatiblePods = append(status.IncompatiblePods, v1alpha1.AgentContractPodStatus{
				Pod:                      pod.Pod,
				Instance:                 pod.Instance,
				SupportedContractVersion: int32(pod.SupportedContractVersion),
			})
		}
	}
	return status
}

// agentContractExactlyCompatible gates one deployment's rollout progression.
// Deleting Pods are skipped: an old-ReplicaSet Pod on its way out must not
// stall its own replacement's convergence check.
func agentContractExactlyCompatible(acks []observe.PodAck) bool {
	observed := 0
	for _, ack := range acks {
		if ack.Deleting {
			continue
		}
		observed++
		if !ack.HasAck || ack.Ack.SupportedContractVersion != contract.CurrentContractVersion {
			return false
		}
	}
	return observed > 0
}

func logAgentCompatibilityTransition(log logr.Logger, previous, current v1alpha1.AgentCompatibilityStatus) {
	if !agentCompatibilityLogStateChanged(previous, current) {
		return
	}
	attrs := []any{
		"phase", current.Phase,
		"operatorContract", current.OperatorContractVersion,
		"observedPods", current.ObservedPods,
		"acknowledgedPods", current.AcknowledgedPods,
	}
	if incompatible := formatIncompatibleAgentPods(current.IncompatiblePods); incompatible != "" {
		attrs = append(attrs, "incompatiblePods", incompatible)
	}
	if len(current.UnacknowledgedPods) > 0 {
		attrs = append(attrs, "unacknowledgedPods", strings.Join(current.UnacknowledgedPods, ","))
	}
	switch current.Phase {
	case v1alpha1.AgentCompatibilityPhaseMismatch, v1alpha1.AgentCompatibilityPhaseServingUnknown, v1alpha1.AgentCompatibilityPhaseUnknown:
		logging.Error(log, logging.Event{
			Summary: "agent contract incompatible",
			Detail:  current.Message + "; normal CR mutation is frozen while the configured upgrade policy may remediate agent deployments",
			Attrs:   attrs,
			Err:     errors.New(current.Message),
		})
	case v1alpha1.AgentCompatibilityPhasePendingAck,
		v1alpha1.AgentCompatibilityPhaseCompatible,
		v1alpha1.AgentCompatibilityPhaseBootstrap:
		return
	}
}

func agentCompatibilityLogStateChanged(previous, current v1alpha1.AgentCompatibilityStatus) bool {
	return contractProblemFingerprint(previous) != contractProblemFingerprint(current)
}

func contractProblemFingerprint(status v1alpha1.AgentCompatibilityStatus) string {
	switch status.Phase {
	case v1alpha1.AgentCompatibilityPhaseMismatch,
		v1alpha1.AgentCompatibilityPhaseServingUnknown,
		v1alpha1.AgentCompatibilityPhaseUnknown:
		versions := make([]string, 0, len(status.IncompatiblePods))
		for _, pod := range status.IncompatiblePods {
			versions = append(versions, fmt.Sprintf("%d", pod.SupportedContractVersion))
		}
		sort.Strings(versions)
		return fmt.Sprintf("%s|%d|%d|%d|%s", status.Phase, status.OperatorContractVersion, status.ObservedPods, status.AcknowledgedPods, strings.Join(versions, ","))
	default:
		return ""
	}
}

func formatIncompatibleAgentPods(pods []v1alpha1.AgentContractPodStatus) string {
	items := make([]string, 0, len(pods))
	for _, pod := range pods {
		items = append(items, fmt.Sprintf("%s=%d", pod.Pod, pod.SupportedContractVersion))
	}
	sort.Strings(items)
	return strings.Join(items, ",")
}
