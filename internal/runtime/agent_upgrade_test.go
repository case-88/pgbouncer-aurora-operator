package runtime

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestEvaluateAgentUpgradeWindow(t *testing.T) {
	tests := []struct {
		name       string
		policy     v1alpha1.AgentUpgradePolicy
		expression string
		now        time.Time
		configured bool
		open       bool
		wantErr    bool
	}{
		{
			name:   "empty smart window is always open",
			policy: v1alpha1.AgentUpgradeSmart,
			now:    time.Date(2026, time.July, 10, 2, 30, 45, 0, time.UTC),
			open:   true,
		},
		{
			name:       "matching minute is open",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "30 2 * * *",
			now:        time.Date(2026, time.July, 10, 2, 30, 45, 0, time.UTC),
			configured: true,
			open:       true,
		},
		{
			name:       "minute after match is closed",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "30 2 * * *",
			now:        time.Date(2026, time.July, 10, 2, 31, 0, 0, time.UTC),
			configured: true,
		},
		{
			name:       "IANA timezone is honored",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "CRON_TZ=Asia/Seoul 30 11 * * *",
			now:        time.Date(2026, time.July, 10, 2, 30, 10, 0, time.UTC),
			configured: true,
			open:       true,
		},
		{
			name:       "invalid expression is reported",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "not a cron",
			now:        time.Date(2026, time.July, 10, 2, 30, 0, 0, time.UTC),
			configured: true,
			wantErr:    true,
		},
		{
			name:       "non-smart policy ignores window",
			policy:     v1alpha1.AgentUpgradeRollout,
			expression: "not a cron",
			now:        time.Date(2026, time.July, 10, 2, 30, 0, 0, time.UTC),
			open:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := evaluateAgentUpgradeWindow(tt.policy, tt.expression, tt.now)
			if got.Configured != tt.configured || got.Open != tt.open || (got.Err != nil) != tt.wantErr {
				t.Fatalf("window = %#v, want configured=%v open=%v err=%v", got, tt.configured, tt.open, tt.wantErr)
			}
			if tt.configured && !tt.wantErr && got.Next.IsZero() {
				t.Fatalf("next window must be populated")
			}
		})
	}
}

func TestAgentUpgradeRequeueAfterUsesNextClosedWindow(t *testing.T) {
	now := time.Date(2026, time.July, 10, 2, 31, 0, 0, time.UTC)
	next := now.Add(23*time.Hour + 59*time.Minute)
	plan := control.AgentUpgradePlan{
		Policy:           v1alpha1.AgentUpgradeSmart,
		WaitingForWindow: true,
	}

	if got := agentUpgradeRequeueAfter(plan, agentUpgradeWindowState{Next: next}, now); got != 23*time.Hour+59*time.Minute {
		t.Fatalf("requeue = %s", got)
	}
	if got := soonerRequeueAfter(48*time.Hour, 23*time.Hour+59*time.Minute); got != 23*time.Hour+59*time.Minute {
		t.Fatalf("sooner requeue = %s", got)
	}
}

func TestPlannedWriterHealthyDoesNotRequirePerInstanceWriterPods(t *testing.T) {
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-writer", Role: v1alpha1.RoleWriter},
		Healthy:             true,
		Replicas:            1,
		ReadyReplicas:       0,
	}}}

	if !plannedWriterHealthy(plan) {
		t.Fatalf("writer health must use backend health; its Deployment readiness is observed separately")
	}
}

func TestAgentUpgradeStatusWaitsForRetiredReaderCleanup(t *testing.T) {
	plan := control.AgentUpgradePlan{
		Policy:              v1alpha1.AgentUpgradeSmart,
		ObsoleteDeployments: []string{"sample-reader-db-writer"},
	}
	status := agentUpgradeStatus(plan, "agent:new", agentUpgradeWindowState{Open: true})
	if status.Phase != agentUpgradePhaseWaitingForRetiredReader || status.CurrentDeployment != "" {
		t.Fatalf("retention status = %#v", status)
	}

	plan.CleanupDeployment = "sample-reader-db-writer"
	status = agentUpgradeStatus(plan, "agent:new", agentUpgradeWindowState{Open: true})
	if status.Phase != agentUpgradePhaseCleaningRetiredReader || status.CurrentDeployment != "sample-reader-db-writer" {
		t.Fatalf("cleanup status = %#v", status)
	}
}

func TestPlanAgentUpgradePreservesRetirementWithoutWriterPath(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.RetiredReaderResources = []v1alpha1.RetiredReaderStatus{{
		InstanceName: "db-writer",
		RetiredAt:    &now,
	}}

	projection, err := (&PgBouncerAuroraReconciler{}).planAgentUpgrade(context.Background(), resource, control.Output{}, nil, now)
	if err != nil {
		t.Fatalf("plan agent upgrade: %v", err)
	}
	if len(projection.RetiredReaders.Statuses) != 1 || projection.RetiredReaders.Statuses[0].InstanceName != "db-writer" {
		t.Fatalf("retirement status was cleared without writer path: %#v", projection.RetiredReaders)
	}
}

func TestAgentUpgradeLogStateChanged(t *testing.T) {
	now := metav1.Now()
	base := v1alpha1.AgentUpgradeStatus{
		Policy:             v1alpha1.AgentUpgradeSmart,
		TargetImage:        "agent:new",
		Phase:              agentUpgradePhaseWaitingForAgent,
		CurrentDeployment:  "sample-reader-db-a",
		PendingDeployments: []string{"sample-writer"},
		NextWindowTime:     &now,
		Message:            "previous deployment has not acknowledged the desired generation",
	}
	if agentUpgradeLogStateChanged(base, base) {
		t.Fatal("identical status must not log again")
	}

	nextWindow := metav1.NewTime(now.Add(time.Hour))
	withNextWindow := base
	withNextWindow.NextWindowTime = &nextWindow
	if agentUpgradeLogStateChanged(base, withNextWindow) {
		t.Fatal("next window refresh alone must not log again")
	}

	next := base
	next.Phase = agentUpgradePhaseUpgrading
	if !agentUpgradeLogStateChanged(base, next) {
		t.Fatal("phase transition must log")
	}

	next = base
	next.ObsoleteDeployments = []string{"sample-reader-db-writer"}
	if !agentUpgradeLogStateChanged(base, next) {
		t.Fatal("obsolete lifecycle transition must log")
	}
}
