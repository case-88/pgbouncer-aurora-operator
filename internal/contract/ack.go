package contract

import (
	"fmt"
	"strings"
	"time"

	"sigs.k8s.io/yaml"
)

// AckAnnotationKey is where the agent publishes its AgentAck, JSON-encoded,
// on its own Pod. The Pod is the natural owner of this state: a replaced Pod
// starts with no applied generation, and deleting a stuck Pod removes its
// stale ack along with it.
const AckAnnotationKey = "pgbouncer-aurora.io/agent-ack"

// AgentPhase is intentionally a simple token. The operator needs a stable wire
// contract, but the concrete step machine should stay in the agent/runtime
// package rather than leak scenario logic into the shared schema package.
type AgentPhase string

// AgentStep is the finer-grained apply position inside a broader phase.
type AgentStep string

// BackendState summarizes what the agent currently believes about the backend
// connection state for the deployment it manages.
type BackendState string

// AgentAck is the runtime progress report the sidecar sends back after reading
// desired config and moving PgBouncer toward that target.
//
// CurrentUpdatedAt and PausedAt form the time axis the operator needs for its
// escalation ladder: a stale CurrentUpdatedAt means the agent stopped making
// progress, and PausedAt bounds how long clients have been held behind PAUSE.
type AgentAck struct {
	DesiredGeneration        int64        `json:"desiredGeneration" yaml:"desiredGeneration"`
	SupportedContractVersion int          `json:"supportedContractVersion,omitempty" yaml:"supportedContractVersion,omitempty"`
	AppliedGeneration        int64        `json:"appliedGeneration,omitempty" yaml:"appliedGeneration,omitempty"`
	CurrentPhase             AgentPhase   `json:"currentPhase,omitempty" yaml:"currentPhase,omitempty"`
	CurrentStep              AgentStep    `json:"currentStep,omitempty" yaml:"currentStep,omitempty"`
	CurrentBackendHost       string       `json:"currentBackendHost,omitempty" yaml:"currentBackendHost,omitempty"`
	CurrentBackendState      BackendState `json:"currentBackendState,omitempty" yaml:"currentBackendState,omitempty"`
	CurrentUpdatedAt         *time.Time   `json:"currentUpdatedAt,omitempty" yaml:"currentUpdatedAt,omitempty"`
	PausedAt                 *time.Time   `json:"pausedAt,omitempty" yaml:"pausedAt,omitempty"`
	LastSuccessAt            *time.Time   `json:"lastSuccessAt,omitempty" yaml:"lastSuccessAt,omitempty"`
	LastError                string       `json:"lastError,omitempty" yaml:"lastError,omitempty"`
	// HostConnections is the agent's periodic SHOW DATABASES roll-up, one entry
	// per distinct backend host, summed across that host's [databases] entries.
	// It lets the operator surface live connection load per backend without
	// querying PgBouncer itself.
	HostConnections []HostConnStat `json:"hostConnections,omitempty" yaml:"hostConnections,omitempty"`
}

// HostConnStat is the summed connection counts for one backend host, taken
// from SHOW DATABASES (current_connections = server side, current_client_
// connections = client side).
type HostConnStat struct {
	Host                     string `json:"host" yaml:"host"`
	Port                     int    `json:"port,omitempty" yaml:"port,omitempty"`
	CurrentConnections       int    `json:"currentConnections" yaml:"currentConnections"`
	CurrentClientConnections int    `json:"currentClientConnections" yaml:"currentClientConnections"`
}

// ParseAgentAck accepts JSON or YAML and validates the shared status shape
// before the operator trusts it.
func ParseAgentAck(data []byte) (AgentAck, error) {
	var ack AgentAck
	if err := yaml.Unmarshal(data, &ack); err != nil {
		return AgentAck{}, fmt.Errorf("parse agent ack: %w", err)
	}
	if ack.SupportedContractVersion == 0 {
		ack.SupportedContractVersion = ContractVersionV1
	}
	if err := ack.Validate(); err != nil {
		return AgentAck{}, err
	}
	return ack, nil
}

// EncodeAgentAck gives tests and future writers a single place to serialize the
// status contract.
func EncodeAgentAck(ack AgentAck) ([]byte, error) {
	if ack.SupportedContractVersion == 0 {
		ack.SupportedContractVersion = CurrentContractVersion
	}
	if err := ack.Validate(); err != nil {
		return nil, err
	}
	data, err := yaml.Marshal(ack)
	if err != nil {
		return nil, fmt.Errorf("marshal agent ack: %w", err)
	}
	return data, nil
}

// Validate stays deliberately conservative. The shared schema should reject
// clearly broken payloads without hard-coding every future phase or step name.
func (a AgentAck) Validate() error {
	var problems []string
	if a.DesiredGeneration <= 0 {
		problems = append(problems, "desiredGeneration must be greater than 0")
	}
	if a.AppliedGeneration < 0 {
		problems = append(problems, "appliedGeneration must not be negative")
	}
	if a.SupportedContractVersion < 1 {
		problems = append(problems, "supportedContractVersion must be at least 1")
	}
	if a.AppliedGeneration > a.DesiredGeneration {
		problems = append(problems, "appliedGeneration must not exceed desiredGeneration")
	}
	if a.CurrentStep != "" && a.CurrentPhase == "" {
		problems = append(problems, "currentStep requires currentPhase")
	}
	if a.CurrentPhase != "" && !isLowerToken(string(a.CurrentPhase)) {
		problems = append(problems, "currentPhase must use lowercase tokens with hyphen separators")
	}
	if a.CurrentStep != "" && !isLowerToken(string(a.CurrentStep)) {
		problems = append(problems, "currentStep must use lowercase tokens with hyphen separators")
	}
	if a.CurrentBackendState != "" && !isLowerToken(string(a.CurrentBackendState)) {
		problems = append(problems, "currentBackendState must use lowercase tokens with hyphen separators")
	}
	if a.CurrentUpdatedAt != nil && a.CurrentUpdatedAt.IsZero() {
		problems = append(problems, "currentUpdatedAt must not be zero")
	}
	if a.PausedAt != nil && a.PausedAt.IsZero() {
		problems = append(problems, "pausedAt must not be zero")
	}
	if a.LastSuccessAt != nil && a.LastSuccessAt.IsZero() {
		problems = append(problems, "lastSuccessAt must not be zero")
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid agent ack: %s", strings.Join(problems, "; "))
	}
	return nil
}

func isLowerToken(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= '0' && r <= '9':
		case r == '-':
		default:
			return false
		}
	}
	return true
}
