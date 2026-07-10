package control

import (
	"reflect"
	"testing"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

func TestDecideAgentUpgradeSmartOrdersReadersBeforeWriter(t *testing.T) {
	input := smartUpgradeInput()
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-writer", "writer", true, "agent:old"),
		readyAgentDeployment("sample-reader-db-b", "db-b", false, "agent:old"),
		readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:old"),
	}

	plan := DecideAgentUpgrade(input)

	if plan.SelectedDeployment != "sample-reader-db-a" {
		t.Fatalf("selected deployment = %q, want first sorted reader", plan.SelectedDeployment)
	}
	if got := plan.Images["sample-reader-db-a"]; got != "agent:new" {
		t.Fatalf("selected image = %q, want agent:new", got)
	}
	if got := plan.Images["sample-reader-db-b"]; got != "agent:old" {
		t.Fatalf("second reader image = %q, want agent:old", got)
	}
	if got := plan.Images["sample-writer"]; got != "agent:old" {
		t.Fatalf("writer image = %q, want agent:old", got)
	}
	wantPending := []string{"sample-reader-db-a", "sample-reader-db-b", "sample-writer"}
	if !reflect.DeepEqual(plan.PendingDeployments, wantPending) {
		t.Fatalf("pending = %#v, want %#v", plan.PendingDeployments, wantPending)
	}
}

func TestDecideAgentUpgradeSmartWaitsForPreviousDeployment(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*AgentDeploymentState)
	}{
		{name: "health", mutate: func(state *AgentDeploymentState) { state.Healthy = false }},
		{name: "ack", mutate: func(state *AgentDeploymentState) { state.Converged = false }},
		{name: "contract", mutate: func(state *AgentDeploymentState) { state.ContractCompatible = false }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first := readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:new")
			tt.mutate(&first)
			input := smartUpgradeInput()
			input.Deployments = []AgentDeploymentState{
				readyAgentDeployment("sample-reader-db-b", "db-b", false, "agent:old"),
				first,
				readyAgentDeployment("sample-writer", "writer", true, "agent:old"),
			}

			plan := DecideAgentUpgrade(input)

			if plan.SelectedDeployment != "" {
				t.Fatalf("selected deployment = %q, want none", plan.SelectedDeployment)
			}
			if plan.InProgressDeployment != "sample-reader-db-a" {
				t.Fatalf("in-progress deployment = %q, want first reader", plan.InProgressDeployment)
			}
			if got := plan.Images["sample-reader-db-b"]; got != "agent:old" {
				t.Fatalf("next reader image = %q, want agent:old", got)
			}
		})
	}
}

func TestDecideAgentUpgradeSmartSelectsWriterLast(t *testing.T) {
	input := smartUpgradeInput()
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-reader-db-b", "db-b", false, "agent:new"),
		readyAgentDeployment("sample-writer", "writer", true, "agent:old"),
		readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:new"),
	}

	plan := DecideAgentUpgrade(input)

	if plan.SelectedDeployment != "sample-writer" {
		t.Fatalf("selected deployment = %q, want writer", plan.SelectedDeployment)
	}
	wantCompleted := []string{"sample-reader-db-a", "sample-reader-db-b"}
	if !reflect.DeepEqual(plan.CompletedDeployments, wantCompleted) {
		t.Fatalf("completed = %#v, want %#v", plan.CompletedDeployments, wantCompleted)
	}
}

func TestDecideAgentUpgradeSmartHonorsWindow(t *testing.T) {
	input := smartUpgradeInput()
	input.WindowOpen = false
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:old"),
		readyAgentDeployment("sample-writer", "writer", true, "agent:old"),
	}

	plan := DecideAgentUpgrade(input)

	if plan.SelectedDeployment != "" || !plan.WaitingForWindow {
		t.Fatalf("closed-window plan = %#v", plan)
	}
	if got := plan.Images["sample-reader-db-a"]; got != "agent:old" {
		t.Fatalf("reader image = %q, want agent:old", got)
	}

	input.WindowOpen = true // Empty upgradeWindow is injected as open by runtime.
	plan = DecideAgentUpgrade(input)
	if plan.SelectedDeployment != "sample-reader-db-a" {
		t.Fatalf("open-window selected deployment = %q", plan.SelectedDeployment)
	}
}

func TestDecideAgentUpgradeSmartHonorsSafetyHold(t *testing.T) {
	input := smartUpgradeInput()
	input.Hold = true
	input.HoldReason = "topology plan is frozen"
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:old"),
	}

	plan := DecideAgentUpgrade(input)

	if plan.SelectedDeployment != "" || !plan.Held || plan.BlockedReason != input.HoldReason {
		t.Fatalf("held plan = %#v", plan)
	}
	if got := plan.Images["sample-reader-db-a"]; got != "agent:old" {
		t.Fatalf("held reader image = %q, want agent:old", got)
	}
}

func TestDecideAgentUpgradePreservesNoneAndRollout(t *testing.T) {
	states := []AgentDeploymentState{
		readyAgentDeployment("existing", "db-a", false, "agent:old"),
		{Name: "new", InstanceName: "db-b", Exists: false},
	}

	none := DecideAgentUpgrade(AgentUpgradeInput{
		Policy:       v1alpha1.AgentUpgradeNone,
		DesiredImage: "agent:new",
		WindowOpen:   true,
		Deployments:  states,
	})
	if none.Images["existing"] != "agent:old" || none.Images["new"] != "agent:new" {
		t.Fatalf("None images = %#v", none.Images)
	}

	for _, policy := range []v1alpha1.AgentUpgradePolicy{"", v1alpha1.AgentUpgradeRollout} {
		rollout := DecideAgentUpgrade(AgentUpgradeInput{
			Policy:       policy,
			DesiredImage: "agent:new",
			WindowOpen:   false,
			Deployments:  states,
		})
		if rollout.Images["existing"] != "agent:new" || rollout.Images["new"] != "agent:new" {
			t.Fatalf("Rollout images for policy %q = %#v", policy, rollout.Images)
		}
	}
}

func smartUpgradeInput() AgentUpgradeInput {
	return AgentUpgradeInput{
		Policy:       v1alpha1.AgentUpgradeSmart,
		DesiredImage: "agent:new",
		WindowOpen:   true,
	}
}

func readyAgentDeployment(name, instance string, writer bool, image string) AgentDeploymentState {
	return AgentDeploymentState{
		Name:               name,
		InstanceName:       instance,
		Writer:             writer,
		Exists:             true,
		CurrentImage:       image,
		Healthy:            true,
		Converged:          true,
		ContractCompatible: true,
	}
}
