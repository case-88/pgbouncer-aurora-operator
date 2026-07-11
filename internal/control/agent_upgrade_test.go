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
	if !reflect.DeepEqual(plan.Reasons, []string{"selected deployment: sample-reader-db-a"}) {
		t.Fatalf("selection reasons = %#v", plan.Reasons)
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
		name        string
		mutate      func(*AgentDeploymentState)
		wantFailure bool
	}{
		{name: "health", mutate: func(state *AgentDeploymentState) { state.Healthy = false }},
		{name: "ack", mutate: func(state *AgentDeploymentState) { state.Converged = false }},
		{name: "contract", mutate: func(state *AgentDeploymentState) { state.ContractCompatible = false }},
		{name: "image pull", mutate: func(state *AgentDeploymentState) { state.FailureReason = "pod-1: agent-init: ImagePullBackOff" }, wantFailure: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first := readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:new")
			tt.mutate(&first)
			input := smartUpgradeInput()
			input.RolloutActive = true
			input.InProgressDeployment = first.Name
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
			if (plan.FailureReason != "") != tt.wantFailure {
				t.Fatalf("failure reason = %q, want failure=%v", plan.FailureReason, tt.wantFailure)
			}
		})
	}
}

func TestDecideAgentUpgradeSmartKeepsPersistedWriterSelection(t *testing.T) {
	input := smartUpgradeInput()
	input.RolloutActive = true
	input.InProgressDeployment = "sample-writer"
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:old"),
		{Name: "sample-reader-db-new", InstanceName: "db-new"},
		readyAgentDeployment("sample-writer", "writer", true, "agent:old"),
	}

	plan := DecideAgentUpgrade(input)
	if plan.SelectedDeployment != "sample-writer" || plan.InProgressDeployment != "sample-writer" {
		t.Fatalf("persisted writer selection was replaced: %#v", plan)
	}
	if got := plan.Images["sample-reader-db-a"]; got != "agent:old" {
		t.Fatalf("earlier reader image = %q, want preserved old image", got)
	}
	if got := plan.Images["sample-writer"]; got != "agent:new" {
		t.Fatalf("persisted writer image = %q, want target image", got)
	}
}

func TestDecideAgentUpgradeSmartWaitsForPersistedWriterBeforeNewReader(t *testing.T) {
	input := smartUpgradeInput()
	input.RolloutActive = true
	input.InProgressDeployment = "sample-writer"
	writer := readyAgentDeployment("sample-writer", "writer", true, "agent:new")
	writer.Healthy = false
	input.Deployments = []AgentDeploymentState{
		{Name: "sample-reader-db-new", InstanceName: "db-new"},
		writer,
	}

	plan := DecideAgentUpgrade(input)
	if plan.SelectedDeployment != "" || plan.InProgressDeployment != "sample-writer" || plan.BlockedReason != "previous deployment is not healthy" {
		t.Fatalf("active writer convergence must win over new reader creation: %#v", plan)
	}
}

func TestDecideAgentUpgradeSmartClearsCurrentDeploymentOnCompletion(t *testing.T) {
	input := smartUpgradeInput()
	input.RolloutActive = true
	input.InProgressDeployment = "sample-writer"
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-writer", "writer", true, "agent:new"),
	}

	plan := DecideAgentUpgrade(input)
	if !plan.Complete || plan.InProgressDeployment != "" {
		t.Fatalf("completed rollout retained current deployment: %#v", plan)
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

func TestDecideAgentUpgradeSmartSelectsMissingAgentConfigurationRecord(t *testing.T) {
	input := smartUpgradeInput()
	reader := readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:new")
	reader.CurrentConfigHash = ""
	reader.DesiredConfigHash = "agent-config:new"
	input.Deployments = []AgentDeploymentState{
		reader,
		readyAgentDeployment("sample-writer", "writer", true, "agent:new"),
	}

	plan := DecideAgentUpgrade(input)
	if plan.SelectedDeployment != "sample-reader-db-a" {
		t.Fatalf("selected deployment = %q, want reader with missing config record", plan.SelectedDeployment)
	}
	if got := plan.Images[reader.Name]; got != "agent:new" {
		t.Fatalf("selected image = %q, want unchanged image", got)
	}
	if got := plan.ConfigHashFor(reader.Name, ""); got != "agent-config:new" {
		t.Fatalf("selected config hash = %q, want target record", got)
	}
}

func TestDecideAgentUpgradeSmartSelectsDetachedReaderBeforeActiveReaderAndWriter(t *testing.T) {
	input := smartUpgradeInput()
	input.DetachedDeployments = []string{"sample-reader-db-old"}
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-writer", "writer", true, "agent:new"),
		readyAgentDeployment("sample-reader-db-active", "db-active", false, "agent:new"),
		readyAgentDeployment("sample-reader-db-old", "db-old", false, "agent:old"),
	}

	plan := DecideAgentUpgrade(input)
	if plan.SelectedDeployment != "sample-reader-db-old" {
		t.Fatalf("selected deployment = %q, want detached reader first", plan.SelectedDeployment)
	}
	if !reflect.DeepEqual(plan.PendingDeployments, []string{"sample-reader-db-old"}) {
		t.Fatalf("pending deployments = %#v", plan.PendingDeployments)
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
	if !reflect.DeepEqual(plan.Reasons, []string{"waiting for maintenance window"}) {
		t.Fatalf("window reasons = %#v", plan.Reasons)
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

func TestDecideAgentUpgradeSmartDetachedInventoryDoesNotCreateWork(t *testing.T) {
	input := smartUpgradeInput()
	input.Deployments = []AgentDeploymentState{
		readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:new"),
		readyAgentDeployment("sample-writer", "writer", true, "agent:new"),
	}
	input.DetachedDeployments = []string{"sample-reader-db-old"}

	plan := DecideAgentUpgrade(input)
	if !plan.Complete {
		t.Fatalf("detached inventory must not block agent completion: %#v", plan)
	}
	if !reflect.DeepEqual(plan.CompletedDeployments, []string{"sample-reader-db-a", "sample-writer"}) {
		t.Fatalf("active deployments should still complete first: %#v", plan.CompletedDeployments)
	}
	if len(plan.Reasons) != 0 {
		t.Fatalf("detached inventory must not create an upgrade reason: %#v", plan.Reasons)
	}
}

func TestDecideAgentUpgradeSmartIgnoresHealthWithoutActiveRollout(t *testing.T) {
	input := smartUpgradeInput()
	reader := readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:new")
	reader.Healthy = false
	input.Deployments = []AgentDeploymentState{
		reader,
		readyAgentDeployment("sample-writer", "writer", true, "agent:new"),
	}

	plan := DecideAgentUpgrade(input)
	if !plan.Complete || plan.InProgressDeployment != "" || len(plan.Reasons) != 0 {
		t.Fatalf("unrelated health must not create upgrade work: %#v", plan)
	}
}

func TestDecideAgentUpgradeSmartWaitsForNewDeployment(t *testing.T) {
	input := smartUpgradeInput()
	input.Deployments = []AgentDeploymentState{
		{Name: "sample-reader-db-a", InstanceName: "db-a"},
		readyAgentDeployment("sample-writer", "writer", true, "agent:old"),
	}

	plan := DecideAgentUpgrade(input)
	if plan.InProgressDeployment != "sample-reader-db-a" || plan.Complete {
		t.Fatalf("new deployment must converge before advancing: %#v", plan)
	}
	if !reflect.DeepEqual(plan.PendingDeployments, []string{"sample-reader-db-a", "sample-writer"}) {
		t.Fatalf("pending deployments = %#v", plan.PendingDeployments)
	}
}

func TestDecideAgentUpgradeSmartIgnoresNewDeploymentWithoutUpgradePending(t *testing.T) {
	input := smartUpgradeInput()
	input.Deployments = []AgentDeploymentState{
		{Name: "sample-reader-db-a", InstanceName: "db-a"},
		readyAgentDeployment("sample-writer", "writer", true, "agent:new"),
	}

	plan := DecideAgentUpgrade(input)
	if !plan.Complete || plan.InProgressDeployment != "" || len(plan.Reasons) != 0 {
		t.Fatalf("topology-owned deployment creation must not become agent upgrade work: %#v", plan)
	}
	if got := plan.ImageFor("sample-reader-db-a", "agent:new"); got != "agent:new" {
		t.Fatalf("new deployment image = %q, want target image", got)
	}
	if !plan.ShouldApplyConfig("sample-reader-db-a") {
		t.Fatal("new deployment must still receive the target agent configuration")
	}
}

func TestDecideAgentUpgradePreservesNoneAndRollout(t *testing.T) {
	states := []AgentDeploymentState{
		readyAgentDeployment("existing", "db-a", false, "agent:old"),
		{Name: "new", InstanceName: "db-b", Exists: false},
	}

	none := DecideAgentUpgrade(AgentUpgradeInput{
		Policy:              v1alpha1.AgentUpgradeNone,
		DesiredImage:        "agent:new",
		WindowOpen:          true,
		Deployments:         states,
		DetachedDeployments: []string{"sample-reader-db-writer"},
	})
	if none.Images["existing"] != "agent:old" || none.Images["new"] != "agent:new" {
		t.Fatalf("None images = %#v", none.Images)
	}
	if none.ShouldApplyConfig("existing") || !none.ShouldApplyConfig("new") {
		t.Fatalf("None apply config = %#v", none.ApplyConfig)
	}
	if !none.Complete {
		t.Fatalf("None policy changed by lifecycle metadata: %#v", none)
	}

	for _, policy := range []v1alpha1.AgentUpgradePolicy{"", v1alpha1.AgentUpgradeRollout} {
		rollout := DecideAgentUpgrade(AgentUpgradeInput{
			Policy:              policy,
			DesiredImage:        "agent:new",
			WindowOpen:          false,
			Deployments:         states,
			DetachedDeployments: []string{"sample-reader-db-writer"},
		})
		if rollout.Images["existing"] != "agent:new" || rollout.Images["new"] != "agent:new" {
			t.Fatalf("Rollout images for policy %q = %#v", policy, rollout.Images)
		}
		if !rollout.ShouldApplyConfig("existing") || !rollout.ShouldApplyConfig("new") {
			t.Fatalf("Rollout apply config for policy %q = %#v", policy, rollout.ApplyConfig)
		}
		if !rollout.Complete {
			t.Fatalf("Rollout policy %q changed by lifecycle metadata: %#v", policy, rollout)
		}
	}
}

func TestDecideAgentUpgradeImageChangePolicyMatrix(t *testing.T) {
	baseStates := []AgentDeploymentState{
		readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:old"),
		readyAgentDeployment("sample-writer", "writer", true, "agent:old"),
	}
	tests := []struct {
		name              string
		policy            v1alpha1.AgentUpgradePolicy
		wantSelected      string
		wantComplete      bool
		wantExistingImg   string
		wantWriterImg     string
		wantExistingApply bool
		wantWriterApply   bool
	}{
		{
			name:              "none keeps existing image",
			policy:            v1alpha1.AgentUpgradeNone,
			wantComplete:      true,
			wantExistingImg:   "agent:old",
			wantWriterImg:     "agent:old",
			wantExistingApply: false,
			wantWriterApply:   false,
		},
		{
			name:              "rollout changes every image",
			policy:            v1alpha1.AgentUpgradeRollout,
			wantComplete:      true,
			wantExistingImg:   "agent:new",
			wantWriterImg:     "agent:new",
			wantExistingApply: true,
			wantWriterApply:   true,
		},
		{
			name:              "smart changes one reader",
			policy:            v1alpha1.AgentUpgradeSmart,
			wantSelected:      "sample-reader-db-a",
			wantExistingImg:   "agent:new",
			wantWriterImg:     "agent:old",
			wantExistingApply: true,
			wantWriterApply:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := AgentUpgradeInput{
				Policy:       tt.policy,
				DesiredImage: "agent:new",
				WindowOpen:   true,
				Deployments:  append([]AgentDeploymentState(nil), baseStates...),
			}
			plan := DecideAgentUpgrade(input)
			if plan.SelectedDeployment != tt.wantSelected {
				t.Fatalf("selected deployment = %q, want %q", plan.SelectedDeployment, tt.wantSelected)
			}
			if plan.Complete != tt.wantComplete {
				t.Fatalf("complete = %v, want %v", plan.Complete, tt.wantComplete)
			}
			if got := plan.Images["sample-reader-db-a"]; got != tt.wantExistingImg {
				t.Fatalf("reader image = %q, want %q", got, tt.wantExistingImg)
			}
			if got := plan.Images["sample-writer"]; got != tt.wantWriterImg {
				t.Fatalf("writer image = %q, want %q", got, tt.wantWriterImg)
			}
			if got := plan.ShouldApplyConfig("sample-reader-db-a"); got != tt.wantExistingApply {
				t.Fatalf("reader apply = %v, want %v", got, tt.wantExistingApply)
			}
			if got := plan.ShouldApplyConfig("sample-writer"); got != tt.wantWriterApply {
				t.Fatalf("writer apply = %v, want %v", got, tt.wantWriterApply)
			}
		})
	}
}

func TestDecideAgentUpgradeNoDriftIsQuietForEveryPolicy(t *testing.T) {
	for _, policy := range []v1alpha1.AgentUpgradePolicy{
		v1alpha1.AgentUpgradeNone,
		v1alpha1.AgentUpgradeRollout,
		v1alpha1.AgentUpgradeSmart,
	} {
		t.Run(string(policy), func(t *testing.T) {
			reader := readyAgentDeployment("sample-reader-db-a", "db-a", false, "agent:new")
			reader.Healthy = false
			plan := DecideAgentUpgrade(AgentUpgradeInput{
				Policy:       policy,
				DesiredImage: "agent:new",
				WindowOpen:   true,
				Deployments: []AgentDeploymentState{
					reader,
					readyAgentDeployment("sample-writer", "writer", true, "agent:new"),
				},
			})
			if plan.SelectedDeployment != "" || len(plan.Reasons) != 0 || !plan.Complete {
				t.Fatalf("matching target created upgrade work: %#v", plan)
			}
		})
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
		CurrentConfigHash:  "config:" + image,
		DesiredConfigHash:  "config:agent:new",
		Healthy:            true,
		Converged:          true,
		ContractCompatible: true,
	}
}
