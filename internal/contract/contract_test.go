package contract

import (
	"strings"
	"testing"
	"time"
)

func TestParseDesiredConfigMap(t *testing.T) {
	config, err := ParseDesiredConfigMap(map[string]string{
		DesiredConfigMapPGBouncerINIKey: "[pgbouncer]\npool_mode = transaction\n",
		DesiredConfigMapDesiredKey: `
desiredGeneration: 7
applyMode: pause-kill-reload-resume
timeoutSeconds: 30
poolMode: transaction
killPolicy: active
expectedBackendHost: pg-poc.cluster-abc.ap-northeast-2.rds.amazonaws.com
`,
	})
	if err != nil {
		t.Fatalf("ParseDesiredConfigMap() error = %v", err)
	}
	if config.Desired.DesiredGeneration != 7 {
		t.Fatalf("desired generation = %d, want 7", config.Desired.DesiredGeneration)
	}
	if config.Desired.ApplyMode != ApplyModePauseKillReloadResume {
		t.Fatalf("apply mode = %q", config.Desired.ApplyMode)
	}
	if !strings.HasSuffix(config.PGBouncerINI, "\n") {
		t.Fatalf("pgbouncer.ini must keep trailing newline")
	}
}

func TestParseDesiredConfigRejectsUnknownEnum(t *testing.T) {
	_, err := ParseDesiredConfig([]byte(`
desiredGeneration: 1
applyMode: switch-over
timeoutSeconds: 30
poolMode: transaction
killPolicy: active
expectedBackendHost: backend
`))
	if err == nil || !strings.Contains(err.Error(), "applyMode") {
		t.Fatalf("expected applyMode validation error, got %v", err)
	}
}

func TestParseInternalControlSecretRejectsConflictingDuplicatePassword(t *testing.T) {
	_, err := ParseInternalControlSecret([]byte(`
admin_users:
  - username: pgb_admin
    password: first
stats_users:
  - username: pgb_admin
    password: second
`))
	if err == nil || !strings.Contains(err.Error(), "reuses a different password") {
		t.Fatalf("expected duplicate password error, got %v", err)
	}
}

func TestInternalControlSecretAllUsersDeduplicatesStableEntries(t *testing.T) {
	secret, err := ParseInternalControlSecret([]byte(`
admin_users:
  - username: pgb_admin
    password: first
stats_users:
  - username: pgb_admin
    password: first
  - username: pgb_stats
    password: second
`))
	if err != nil {
		t.Fatalf("ParseInternalControlSecret() error = %v", err)
	}
	users := secret.AllUsers()
	if len(users) != 2 {
		t.Fatalf("AllUsers() len = %d, want 2", len(users))
	}
	if users[0].Username != "pgb_admin" || users[1].Username != "pgb_stats" {
		t.Fatalf("AllUsers() usernames = %#v", users)
	}
}

func TestParseAuroraAuthSecretRequiresUsernamePassword(t *testing.T) {
	_, err := ParseAuroraAuthSecret([]byte(`
user: legacy
password: pw
`))
	if err == nil || !strings.Contains(err.Error(), "username") {
		t.Fatalf("expected username validation error, got %v", err)
	}
}

func TestAgentAckRequiresPhaseWhenStepIsPresent(t *testing.T) {
	_, err := ParseAgentAck([]byte(`
desiredGeneration: 2
currentStep: reload
currentBackendState: connected
`))
	if err == nil || !strings.Contains(err.Error(), "currentStep requires currentPhase") {
		t.Fatalf("expected currentPhase validation error, got %v", err)
	}
}

func TestAgentAckAcceptsCurrentAndLastFields(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	ack, err := ParseAgentAck([]byte(`
desiredGeneration: 5
appliedGeneration: 4
currentPhase: apply
currentStep: reload
currentBackendHost: pg-poc-writer
currentBackendState: connected
currentUpdatedAt: ` + now.Format(time.RFC3339) + `
pausedAt: ` + now.Format(time.RFC3339) + `
lastSuccessAt: ` + now.Format(time.RFC3339) + `
lastError: previous reload timed out
`))
	if err != nil {
		t.Fatalf("ParseAgentAck() error = %v", err)
	}
	if ack.AppliedGeneration != 4 {
		t.Fatalf("appliedGeneration = %d, want 4", ack.AppliedGeneration)
	}
	if ack.LastSuccessAt == nil || !ack.LastSuccessAt.Equal(now) {
		t.Fatalf("lastSuccessAt = %v, want %v", ack.LastSuccessAt, now)
	}
	if ack.PausedAt == nil || !ack.PausedAt.Equal(now) {
		t.Fatalf("pausedAt = %v, want %v", ack.PausedAt, now)
	}
}

func TestParseDesiredConfigRejectsNegativePausePhaseTimeout(t *testing.T) {
	_, err := ParseDesiredConfig([]byte(`
desiredGeneration: 1
applyMode: pause-kill-reload-resume
timeoutSeconds: 30
poolMode: transaction
killPolicy: active
pausePhaseTimeoutMillis: -1
expectedBackendHost: backend
`))
	if err == nil || !strings.Contains(err.Error(), "pausePhaseTimeoutMillis") {
		t.Fatalf("expected pausePhaseTimeoutMillis validation error, got %v", err)
	}
}
