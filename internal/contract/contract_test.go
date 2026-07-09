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

func TestParseManagerSecretRequiresDiscoveryAndAdmin(t *testing.T) {
	_, err := ParseManagerSecret(map[string]string{
		ManagerKeyDiscoveryUsername: "mon",
		ManagerKeyDiscoveryPassword: "pw",
	})
	if err == nil || !strings.Contains(err.Error(), "admin_username") {
		t.Fatalf("expected admin_username validation error, got %v", err)
	}
}

func TestParseManagerSecretMonitorFallsBackToDiscovery(t *testing.T) {
	s, err := ParseManagerSecret(map[string]string{
		ManagerKeyDiscoveryUsername: "disc",
		ManagerKeyDiscoveryPassword: "dpw",
		ManagerKeyAdminUsername:     "adm",
		ManagerKeyAdminPassword:     "apw",
	})
	if err != nil {
		t.Fatalf("ParseManagerSecret() error = %v", err)
	}
	if s.MonitorUsername != "disc" || s.MonitorPassword != "dpw" {
		t.Fatalf("monitor should fall back to discovery, got %q/%q", s.MonitorUsername, s.MonitorPassword)
	}
}

func TestManagerSecretUserlistUsersAreAdminAndStatsOnly(t *testing.T) {
	s, err := ParseManagerSecret(map[string]string{
		ManagerKeyDiscoveryUsername: "disc",
		ManagerKeyDiscoveryPassword: "dpw",
		ManagerKeyAdminUsername:     "adm",
		ManagerKeyAdminPassword:     "apw",
		ManagerKeyStatsUsername:     "st",
		ManagerKeyStatsPassword:     "spw",
	})
	if err != nil {
		t.Fatalf("ParseManagerSecret() error = %v", err)
	}
	users := s.UserlistUsers()
	if len(users) != 2 || users[0].Username != "adm" || users[1].Username != "st" {
		t.Fatalf("UserlistUsers() = %#v", users)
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

func TestParseDesiredConfigDefaultsContractVersionToOne(t *testing.T) {
	desired, err := ParseDesiredConfig([]byte(`
desiredGeneration: 1
applyMode: reload
timeoutSeconds: 30
poolMode: transaction
killPolicy: none
expectedBackendHost: backend
`))
	if err != nil {
		t.Fatalf("ParseDesiredConfig() error = %v", err)
	}
	if desired.ContractVersion != ContractVersionV1 {
		t.Fatalf("missing contractVersion must default to %d, got %d", ContractVersionV1, desired.ContractVersion)
	}
}

func TestApplyModeSupportedAt(t *testing.T) {
	if !ApplyModeSupportedAt(ContractVersionV1, ApplyModePauseKillReloadHold) {
		t.Fatalf("v1 must support the hold mode")
	}
	if ApplyModeSupportedAt(ContractVersionV1, ApplyMode("future-mode")) {
		t.Fatalf("an unknown mode must not be reported as supported")
	}
}

func TestParseAgentAckDefaultsContractVersionToOne(t *testing.T) {
	ack, err := ParseAgentAck([]byte(`
desiredGeneration: 3
appliedGeneration: 2
`))
	if err != nil {
		t.Fatalf("ParseAgentAck() error = %v", err)
	}
	if ack.SupportedContractVersion != ContractVersionV1 {
		t.Fatalf("missing supportedContractVersion must default to %d, got %d", ContractVersionV1, ack.SupportedContractVersion)
	}
}

func TestNegotiateApplyMode(t *testing.T) {
	// A supported mode passes through unchanged.
	if got := NegotiateApplyMode(ApplyModePauseKillReloadResume, CurrentContractVersion); got != ApplyModePauseKillReloadResume {
		t.Fatalf("supported mode must pass through, got %q", got)
	}
	// An agent too old for the mode (version below the mode's introduced
	// version) degrades to reload rather than an unknown mode it would reject.
	if got := NegotiateApplyMode(ApplyModePauseKillReloadResume, ContractVersionV1-1); got != ApplyModeReload {
		t.Fatalf("mode unsupported at old version must degrade to reload, got %q", got)
	}
	// reload is understood by every version at or above its introduction.
	if got := NegotiateApplyMode(ApplyModeReload, CurrentContractVersion); got != ApplyModeReload {
		t.Fatalf("reload must pass through, got %q", got)
	}
}
