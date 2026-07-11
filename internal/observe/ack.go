// Package ack observes the agents' progress reports: it reads the JSON ack
// each agent publishes on its own Pod annotation and turns the escalation
// ladder into a pure judgment. Observation never mutates anything; the
// reconcile loop executes whatever escalation this package judges due.
package observe

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// DefaultEscalationT2 is how long the operator tolerates a non-converging or
// stuck-paused agent before reclaiming its Pod (the escalation ladder's T2).
const DefaultEscalationT2 = 30 * time.Second

// PodAck is one agent's report tied to the Pod that published it.
type PodAck struct {
	Pod string
	// Instance is the pod's instance label: the writer's fixed name or
	// a reader's instance name. Lets callers group acks per deployment.
	Instance string
	Ack      contract.AgentAck
	// HasAck is false when the Pod carries no (or an unparsable) ack yet —
	// normal for a Pod that just started.
	HasAck bool
	// StartedAt is the Pod's creation time; escalation never judges a Pod
	// younger than T2, or a replacement Pod would be deleted again before it
	// had any chance to converge.
	StartedAt time.Time
	// Deleting is true when the Pod carries a deletionTimestamp: it is on
	// its way out and can never re-enter traffic.
	Deleting bool
	// Ready mirrors the Pod's Ready condition — whether Kubernetes would
	// route Service traffic to it right now.
	Ready bool
	// TrafficLabel is the Pod's live traffic label value ("true", "false",
	// "none", or empty). It is the routing switch the role Services select
	// on, and lets pure policy tell a serving Pod from a detached one.
	TrafficLabel string
	// AgentFailure is a current init/sidecar image-pull failure, if any.
	AgentFailure string
}

// ClusterAgentAcks lists every agent-carrying Pod of the CR (writer and
// readers alike) and parses their acks.
func ClusterAgentAcks(ctx context.Context, reader client.Reader, owner *v1alpha1.PgBouncerAurora) ([]PodAck, error) {
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(owner.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(owner.Name),
	}); err != nil {
		return nil, err
	}
	acks := make([]PodAck, 0, len(pods.Items))
	for _, pod := range pods.Items {
		item := PodAck{
			Pod:          pod.Name,
			Instance:     pod.Labels[render.LabelInstance],
			StartedAt:    pod.CreationTimestamp.Time,
			Deleting:     pod.DeletionTimestamp != nil,
			Ready:        isPodReady(&pod),
			TrafficLabel: pod.Labels[render.LabelTraffic],
		}
		if reason := agentImagePullFailureReason(pod.Status.InitContainerStatuses); reason != "" {
			item.AgentFailure = fmt.Sprintf("%s: %s", pod.Name, reason)
		} else if reason := agentImagePullFailureReason(pod.Status.ContainerStatuses); reason != "" {
			item.AgentFailure = fmt.Sprintf("%s: %s", pod.Name, reason)
		}
		if raw, ok := pod.Annotations[contract.AckAnnotationKey]; ok {
			if parsed, err := contract.ParseAgentAck([]byte(raw)); err == nil {
				item.Ack = parsed
				item.HasAck = true
			}
		}
		acks = append(acks, item)
	}
	return acks, nil
}

// ForInstance filters acks down to one deployment's pods.
func ForInstance(acks []PodAck, instance string) []PodAck {
	filtered := make([]PodAck, 0, len(acks))
	for _, item := range acks {
		if item.Instance == instance {
			filtered = append(filtered, item)
		}
	}
	return filtered
}

// AgentFailureForInstance returns the first observed agent init/sidecar pull
// failure from an already grouped cluster-wide Pod observation.
func AgentFailureForInstance(acks []PodAck) string {
	for _, item := range acks {
		if item.AgentFailure != "" {
			return item.AgentFailure
		}
	}
	return ""
}

func agentImagePullFailureReason(statuses []corev1.ContainerStatus) string {
	for _, status := range statuses {
		if status.Name != "agent" && status.Name != "agent-init" {
			continue
		}
		waiting := status.State.Waiting
		if waiting == nil || (waiting.Reason != "ErrImagePull" && waiting.Reason != "ImagePullBackOff") {
			continue
		}
		if waiting.Message != "" {
			return fmt.Sprintf("%s: %s: %s", status.Name, waiting.Reason, waiting.Message)
		}
		return fmt.Sprintf("%s: %s", status.Name, waiting.Reason)
	}
	return ""
}

// MinSupportedContractVersion returns the lowest contract version any of the
// given agents supports, so the operator can publish a mode every one of them
// understands. A Pod with no parseable ack yet is treated as speaking the
// baseline v1 (conservative: never assume an unconfirmed agent is newer). With
// no Pods at all it also returns v1.
func MinSupportedContractVersion(acks []PodAck) int {
	minVersion := 0
	for _, item := range acks {
		version := contract.ContractVersionV1
		if item.HasAck && item.Ack.SupportedContractVersion > 0 {
			version = item.Ack.SupportedContractVersion
		}
		if minVersion == 0 || version < minVersion {
			minVersion = version
		}
	}
	if minVersion == 0 {
		return contract.ContractVersionV1
	}
	return minVersion
}

// Escalation is the judged action for one Pod.
type Escalation struct {
	Pod    string
	Reason string
}

// EscalationsDue applies the T2 ladder to the observed acks:
//
//   - stuck paused: the agent has held PAUSE longer than T2, so clients have
//     been waiting past the tolerated window;
//   - not converging: a desired generation was published more than T2 ago and
//     the agent still has not applied it (including agents that never
//     reported at all).
//
// Deleting the Pod is the recovery: a replacement starts from init with the
// current desired state, and its empty ack correctly reports nothing applied.
func EscalationsDue(acks []PodAck, desiredGeneration int64, publishedAt time.Time, now time.Time, t2 time.Duration) []Escalation {
	if t2 <= 0 {
		t2 = DefaultEscalationT2
	}
	var due []Escalation
	publishLagged := !publishedAt.IsZero() && now.Sub(publishedAt) > t2
	for _, item := range acks {
		// A Pod younger than T2 gets its full window before any judgment;
		// without this guard an escalation replacement would be deleted in a
		// loop before it could converge.
		if !item.StartedAt.IsZero() && now.Sub(item.StartedAt) <= t2 {
			continue
		}
		switch {
		case item.HasAck && item.Ack.PausedAt != nil && now.Sub(*item.Ack.PausedAt) > t2:
			due = append(due, Escalation{Pod: item.Pod, Reason: fmt.Sprintf("paused for %s (T2 %s)", now.Sub(*item.Ack.PausedAt).Round(time.Second), t2)})
		case publishLagged && desiredGeneration > 0 && (!item.HasAck || item.Ack.AppliedGeneration < desiredGeneration):
			due = append(due, Escalation{Pod: item.Pod, Reason: fmt.Sprintf("generation %d unapplied %s after publish (T2 %s)", desiredGeneration, now.Sub(publishedAt).Round(time.Second), t2)})
		}
	}
	return due
}

// Converged reports whether every observed agent has applied the desired
// generation. False when no ack has been seen yet.
func Converged(acks []PodAck, desiredGeneration int64) bool {
	if desiredGeneration <= 0 || len(acks) == 0 {
		return false
	}
	for _, item := range acks {
		if !item.HasAck || item.Ack.AppliedGeneration < desiredGeneration {
			return false
		}
	}
	return true
}
