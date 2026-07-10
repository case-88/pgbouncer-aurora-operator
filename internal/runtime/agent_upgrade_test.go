package runtime

import (
	"testing"
	"time"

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
		t.Fatalf("fixed writer health must use backend health; its Deployment readiness is observed separately")
	}
}
