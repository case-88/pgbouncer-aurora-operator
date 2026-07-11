package observe

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func podAck(pod string, applied int64, pausedFor time.Duration, now time.Time) PodAck {
	item := PodAck{Pod: pod, HasAck: true, Ack: contract.AgentAck{
		DesiredGeneration: applied + 1,
		AppliedGeneration: applied,
	}}
	if pausedFor > 0 {
		paused := now.Add(-pausedFor)
		item.Ack.PausedAt = &paused
	}
	return item
}

func TestEscalationsDueOnStuckPause(t *testing.T) {
	now := time.Now()
	due := EscalationsDue([]PodAck{podAck("w-1", 1, 45*time.Second, now)}, 2, now.Add(-5*time.Second), now, 30*time.Second)
	if len(due) != 1 || due[0].Pod != "w-1" || !strings.Contains(due[0].Reason, "paused") {
		t.Fatalf("due = %+v", due)
	}
}

func TestEscalationsDueOnUnconvergedPastT2(t *testing.T) {
	now := time.Now()
	acks := []PodAck{
		podAck("w-1", 1, 0, now), // applied 1, desired 2 → lagging
		{Pod: "w-2"},             // never reported at all
		podAck("w-3", 2, 0, now), // converged
	}
	due := EscalationsDue(acks, 2, now.Add(-40*time.Second), now, 30*time.Second)
	if len(due) != 2 {
		t.Fatalf("due = %+v", due)
	}
}

func TestNoEscalationInsideT2(t *testing.T) {
	now := time.Now()
	acks := []PodAck{podAck("w-1", 1, 5*time.Second, now)}
	if due := EscalationsDue(acks, 2, now.Add(-5*time.Second), now, 30*time.Second); len(due) != 0 {
		t.Fatalf("no escalation expected inside T2, got %+v", due)
	}
}

func TestNoEscalationWithoutPublishTimestamp(t *testing.T) {
	now := time.Now()
	acks := []PodAck{{Pod: "w-1"}}
	// A pre-annotation ConfigMap has no publish time; convergence lag cannot
	// be judged, so nothing escalates on that rule.
	if due := EscalationsDue(acks, 2, time.Time{}, now, 30*time.Second); len(due) != 0 {
		t.Fatalf("no escalation expected without publishedAt, got %+v", due)
	}
}

func TestConverged(t *testing.T) {
	now := time.Now()
	if Converged(nil, 1) {
		t.Fatal("no acks must not count as converged")
	}
	if Converged([]PodAck{{Pod: "w-1"}}, 1) {
		t.Fatal("ackless pod must not count as converged")
	}
	if !Converged([]PodAck{podAck("w-1", 2, 0, now)}, 2) {
		t.Fatal("applied generation must count as converged")
	}
}

func TestMinSupportedContractVersionUsesLowestAck(t *testing.T) {
	acks := []PodAck{
		{Pod: "reader-1", HasAck: true, Ack: contract.AgentAck{SupportedContractVersion: 2}},
		{Pod: "reader-2", HasAck: true, Ack: contract.AgentAck{SupportedContractVersion: 1}},
	}
	if got := MinSupportedContractVersion(acks); got != 1 {
		t.Fatalf("minimum supported contract version = %d, want 1", got)
	}
}

func TestAgentFailureForInstanceReportsAgentContainer(t *testing.T) {
	reason := agentImagePullFailureReason([]corev1.ContainerStatus{{
		Name:  "agent-init",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
	}})
	got := AgentFailureForInstance([]PodAck{{Pod: "reader-pod", AgentFailure: "reader-pod: " + reason}})
	if got != "reader-pod: agent-init: ImagePullBackOff" {
		t.Fatalf("failure reason = %q", got)
	}
}

func TestAgentImagePullFailureIgnoresPgBouncerContainer(t *testing.T) {
	got := agentImagePullFailureReason([]corev1.ContainerStatus{{
		Name:  "pgbouncer",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
	}})
	if got != "" {
		t.Fatalf("failure reason = %q, want empty", got)
	}
}
