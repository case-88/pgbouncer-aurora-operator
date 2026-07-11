package control

import (
	"reflect"
	"slices"
	"testing"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestDecideAgentCompatibility(t *testing.T) {
	tests := []struct {
		name               string
		pods               []AgentContractObservation
		phase              v1alpha1.AgentCompatibilityPhase
		freeze             bool
		incompatiblePods   []string
		unacknowledgedPods []string
	}{
		{
			name:  "bootstrap without pods remains mutable",
			phase: v1alpha1.AgentCompatibilityPhaseBootstrap,
		},
		{
			name: "all pods exactly match",
			pods: []AgentContractObservation{
				{Pod: "writer-0", HasAck: true, SupportedContractVersion: 1},
				{Pod: "reader-0", HasAck: true, SupportedContractVersion: 1},
			},
			phase: v1alpha1.AgentCompatibilityPhaseCompatible,
		},
		{
			name: "higher contract is not assumed compatible",
			pods: []AgentContractObservation{
				{Pod: "writer-0", HasAck: true, SupportedContractVersion: 2},
				{Pod: "reader-0", HasAck: true, SupportedContractVersion: 1},
			},
			phase:            v1alpha1.AgentCompatibilityPhaseMismatch,
			freeze:           true,
			incompatiblePods: []string{"writer-0"},
		},
		{
			name: "new pod without ack is a scoped pending transition, not a global freeze",
			pods: []AgentContractObservation{
				{Pod: "writer-0"},
				{Pod: "reader-0", HasAck: true, SupportedContractVersion: 1},
			},
			phase:              v1alpha1.AgentCompatibilityPhasePendingAck,
			freeze:             false,
			unacknowledgedPods: []string{"writer-0"},
		},
		{
			name: "serving pod without ack freezes",
			pods: []AgentContractObservation{
				{Pod: "reader-0-x", Serving: true},
				{Pod: "reader-1-y", HasAck: true, SupportedContractVersion: 1},
			},
			phase:              v1alpha1.AgentCompatibilityPhaseServingUnknown,
			freeze:             true,
			unacknowledgedPods: []string{"reader-0-x"},
		},
		{
			name: "retired and deleting pods never freeze",
			pods: []AgentContractObservation{
				{Pod: "old-writer-reader-a", Detached: true},
				{Pod: "old-rs-pod-b", Deleting: true},
				{Pod: "reader-0", HasAck: true, SupportedContractVersion: 1},
			},
			phase: v1alpha1.AgentCompatibilityPhaseCompatible,
		},
		{
			name: "mismatch on a retired pod does not freeze",
			pods: []AgentContractObservation{
				{Pod: "old-writer-reader-a", Detached: true, HasAck: true, SupportedContractVersion: 2},
				{Pod: "reader-0", HasAck: true, SupportedContractVersion: 1},
			},
			phase: v1alpha1.AgentCompatibilityPhaseCompatible,
		},
		{
			name: "acknowledged mismatch on a live pod still freezes even during a rollout",
			pods: []AgentContractObservation{
				{Pod: "writer-0", HasAck: true, SupportedContractVersion: 2},
				{Pod: "reader-0-surge"},
			},
			phase:              v1alpha1.AgentCompatibilityPhaseMismatch,
			freeze:             true,
			incompatiblePods:   []string{"writer-0"},
			unacknowledgedPods: []string{"reader-0-surge"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			decision := DecideAgentCompatibility(AgentCompatibilityInput{
				OperatorContractVersion: 1,
				Pods:                    tt.pods,
			})
			if decision.Phase != tt.phase || decision.Freeze != tt.freeze {
				t.Fatalf("decision = %#v, want phase=%q freeze=%v", decision, tt.phase, tt.freeze)
			}
			gotIncompatible := make([]string, 0, len(decision.IncompatiblePods))
			for _, pod := range decision.IncompatiblePods {
				gotIncompatible = append(gotIncompatible, pod.Pod)
			}
			if !slices.Equal(gotIncompatible, tt.incompatiblePods) {
				t.Fatalf("incompatible pods = %#v, want %#v", gotIncompatible, tt.incompatiblePods)
			}
			if !slices.Equal(decision.UnacknowledgedPods, tt.unacknowledgedPods) {
				t.Fatalf("unacknowledged pods = %#v, want %#v", decision.UnacknowledgedPods, tt.unacknowledgedPods)
			}
		})
	}
}

func TestPendingAckReaderIsRemovedFromTrafficPlan(t *testing.T) {
	out := Output{
		Membership: domain.ServiceMembership{Reader: []string{"reader-0", "reader-1"}},
	}
	applyPendingAckTrafficGate(&out, AgentCompatibilityDecision{PendingAckInstances: []string{"reader-0"}})
	if !slices.Equal(out.Membership.Reader, []string{"reader-1"}) {
		t.Fatalf("pending reader must be withheld from membership: %#v", out.Membership.Reader)
	}
	if !slices.Equal(out.TrafficForceNone, []string{"reader-0"}) {
		t.Fatalf("pending reader must be forced out of traffic: %#v", out.TrafficForceNone)
	}
}

func TestEnforceAgentCompatibilityFreezesWithoutReplacingTopology(t *testing.T) {
	plan := Output{
		Membership: domain.ServiceMembership{Reader: []string{"reader-0"}},
		Reasons:    []string{"topology reason"},
	}
	decision := AgentCompatibilityDecision{Freeze: true, Message: "contract mismatch"}

	got := EnforceAgentCompatibility(plan, decision)
	if !got.Frozen || !reflect.DeepEqual(got.Membership, plan.Membership) {
		t.Fatalf("frozen plan = %#v", got)
	}
	if !reflect.DeepEqual(got.Reasons, []string{"topology reason", "contract mismatch"}) {
		t.Fatalf("reasons = %#v", got.Reasons)
	}
	if plan.Frozen || !reflect.DeepEqual(plan.Reasons, []string{"topology reason"}) {
		t.Fatalf("input plan was mutated: %#v", plan)
	}
}
