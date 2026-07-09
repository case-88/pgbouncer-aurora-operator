// Package contract defines operator/agent shared schemas.
package contract

import (
	"fmt"
	"sort"
	"strings"

	"sigs.k8s.io/yaml"
)

const (
	DesiredConfigMapPGBouncerINIKey = "pgbouncer.ini"
	DesiredConfigMapDesiredKey      = "pgbouncer.desired.yaml"
	AppUserlistSecretKey            = "userlist.txt"
)

// Contract version of the operator<->agent wire. It increments by one whenever
// the DesiredConfig/AgentAck shape, an enum's meaning, or the generation/HOLD
// semantics change. The operator stamps CurrentContractVersion on every desired
// config; the agent reports the highest version it understands in its ack. A
// missing version on the wire is read as version 1 (the v0.3 baseline).
const (
	ContractVersionV1      = 1
	CurrentContractVersion = ContractVersionV1
)

// ApplyMode tells the agent which PgBouncer control flow it should run for the
// current desired generation.
type ApplyMode string

const (
	ApplyModeReload                ApplyMode = "reload"
	ApplyModePauseReloadResume     ApplyMode = "pause-reload-resume"
	ApplyModePauseKillReloadResume ApplyMode = "pause-kill-reload-resume"
	// ApplyModePauseKillReloadHold runs the standard pause procedure but
	// deliberately leaves the pooler paused: the operator resumes it with a
	// follow-up resume generation once its gate condition (for blue/green,
	// the green writer answering read-write) is observed. The agent never
	// decides the gate — it only holds.
	ApplyModePauseKillReloadHold ApplyMode = "pause-kill-reload-hold"
	// ApplyModeResume releases a previous hold. It issues RESUME only — no
	// config write, no reload — so it can never disturb backend connections.
	ApplyModeResume ApplyMode = "resume"
)

// PoolMode mirrors the PgBouncer pool_mode value that shapes later admin
// behavior such as which clients may be killed during a forced switch.
type PoolMode string

const (
	PoolModeSession     PoolMode = "session"
	PoolModeTransaction PoolMode = "transaction"
	PoolModeStatement   PoolMode = "statement"
)

// KillPolicy keeps the contract explicit about whether the agent may actively
// terminate client sessions while applying a backend switch.
type KillPolicy string

const (
	KillPolicyNone   KillPolicy = "none"
	KillPolicyActive KillPolicy = "active"
	KillPolicyAll    KillPolicy = "all"
)

// DesiredConfig is the small operator-to-agent control contract that sits next
// to pgbouncer.ini in the per-deployment desired ConfigMap.
//
// DrainMillis is the natural-drain window between issuing PAUSE and the first
// client kill sweep: a short grace (default 1500ms) that lets in-flight
// transactions finish on their own before the agent starts killing the ones
// still blocking PAUSE. It is agent-handled timing (a context deadline), not a
// PostgreSQL-side timeout. Set it near zero to kill almost immediately.
//
// PausePhaseTimeoutMillis (T1) bounds the whole pause phase (drain + kill).
// T1 is how long the agent waits for PAUSE to finish; once it elapses the agent
// stops waiting and forces completion with a bare KILL (drops every non-admin
// connection at once, which excludes the agent's own admin sessions), then
// reloads. Both live in the contract because the operator sizes them per CR;
// sweep tuning (worker count, interval) stays agent-local. Ignored by modes
// that never kill.
type DesiredConfig struct {
	DesiredGeneration       int64      `json:"desiredGeneration" yaml:"desiredGeneration"`
	ContractVersion         int        `json:"contractVersion,omitempty" yaml:"contractVersion,omitempty"`
	ApplyMode               ApplyMode  `json:"applyMode" yaml:"applyMode"`
	TimeoutSeconds          int        `json:"timeoutSeconds" yaml:"timeoutSeconds"`
	PoolMode                PoolMode   `json:"poolMode" yaml:"poolMode"`
	KillPolicy              KillPolicy `json:"killPolicy" yaml:"killPolicy"`
	DrainMillis             int        `json:"drainMillis,omitempty" yaml:"drainMillis,omitempty"`
	PausePhaseTimeoutMillis int        `json:"pausePhaseTimeoutMillis,omitempty" yaml:"pausePhaseTimeoutMillis,omitempty"`
	ExpectedBackendHost     string     `json:"expectedBackendHost" yaml:"expectedBackendHost"`
}

// DesiredConfigMap bundles the two files the sidecar consumes as one external
// contract: rendered pgbouncer.ini plus the apply metadata that explains how to
// move to the next backend state.
type DesiredConfigMap struct {
	PGBouncerINI string
	Desired      DesiredConfig
}

// ParseDesiredConfigMap validates the on-disk ConfigMap layout that the agent
// watches. The agent should never need to merge multiple objects to understand
// a deployment's desired state.
func ParseDesiredConfigMap(data map[string]string) (DesiredConfigMap, error) {
	ini := strings.TrimSpace(data[DesiredConfigMapPGBouncerINIKey])
	if ini == "" {
		return DesiredConfigMap{}, fmt.Errorf("configmap missing %q", DesiredConfigMapPGBouncerINIKey)
	}
	desiredRaw := strings.TrimSpace(data[DesiredConfigMapDesiredKey])
	if desiredRaw == "" {
		return DesiredConfigMap{}, fmt.Errorf("configmap missing %q", DesiredConfigMapDesiredKey)
	}
	desired, err := ParseDesiredConfig([]byte(desiredRaw))
	if err != nil {
		return DesiredConfigMap{}, err
	}
	return DesiredConfigMap{
		PGBouncerINI: ini + "\n",
		Desired:      desired,
	}, nil
}

// ParseDesiredConfig decodes the apply metadata file. YAML is used on disk, but
// the parser also accepts JSON because the same shape may flow through tests or
// tooling that prefers JSON payloads.
func ParseDesiredConfig(data []byte) (DesiredConfig, error) {
	var desired DesiredConfig
	if err := yaml.Unmarshal(data, &desired); err != nil {
		return DesiredConfig{}, fmt.Errorf("parse desired config: %w", err)
	}
	if desired.ContractVersion == 0 {
		desired.ContractVersion = ContractVersionV1
	}
	if err := desired.Validate(); err != nil {
		return DesiredConfig{}, err
	}
	return desired, nil
}

// EncodeDesiredConfig writes the desired file back in a stable YAML form so
// tests and future writers can share the same contract package.
func EncodeDesiredConfig(desired DesiredConfig) ([]byte, error) {
	if desired.ContractVersion == 0 {
		desired.ContractVersion = CurrentContractVersion
	}
	if err := desired.Validate(); err != nil {
		return nil, err
	}
	data, err := yaml.Marshal(desired)
	if err != nil {
		return nil, fmt.Errorf("marshal desired config: %w", err)
	}
	return data, nil
}

// Validate keeps the on-disk contract small and explicit. This is the narrow
// surface the agent relies on during failover and routine backend switches, so
// silent defaults would make debugging much harder later.
func (d DesiredConfig) Validate() error {
	var problems []string
	if d.DesiredGeneration <= 0 {
		problems = append(problems, "desiredGeneration must be greater than 0")
	}
	if d.ContractVersion < 1 {
		problems = append(problems, "contractVersion must be at least 1")
	}
	if !allowedApplyModes[d.ApplyMode] {
		problems = append(problems, fmt.Sprintf("applyMode must be one of %s", joinSortedKeys(allowedApplyModes)))
	}
	if d.TimeoutSeconds <= 0 {
		problems = append(problems, "timeoutSeconds must be greater than 0")
	}
	if !allowedPoolModes[d.PoolMode] {
		problems = append(problems, fmt.Sprintf("poolMode must be one of %s", joinSortedKeys(allowedPoolModes)))
	}
	if !allowedKillPolicies[d.KillPolicy] {
		problems = append(problems, fmt.Sprintf("killPolicy must be one of %s", joinSortedKeys(allowedKillPolicies)))
	}
	if d.DrainMillis < 0 {
		problems = append(problems, "drainMillis must not be negative")
	}
	if d.PausePhaseTimeoutMillis < 0 {
		problems = append(problems, "pausePhaseTimeoutMillis must not be negative")
	}
	if strings.TrimSpace(d.ExpectedBackendHost) == "" {
		problems = append(problems, "expectedBackendHost must not be empty")
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid desired config: %s", strings.Join(problems, "; "))
	}
	return nil
}

var allowedApplyModes = map[ApplyMode]bool{
	ApplyModeReload:                true,
	ApplyModePauseReloadResume:     true,
	ApplyModePauseKillReloadResume: true,
	ApplyModePauseKillReloadHold:   true,
	ApplyModeResume:                true,
}

// applyModeIntroducedAt records the contract version each apply mode first
// appeared in. The operator uses ApplyModeSupportedAt to avoid emitting a mode
// an older agent cannot understand. New modes are added here with the version
// that introduces them; the set only ever grows.
var applyModeIntroducedAt = map[ApplyMode]int{
	ApplyModeReload:                ContractVersionV1,
	ApplyModePauseReloadResume:     ContractVersionV1,
	ApplyModePauseKillReloadResume: ContractVersionV1,
	ApplyModePauseKillReloadHold:   ContractVersionV1,
	ApplyModeResume:                ContractVersionV1,
}

// ApplyModeSupportedAt reports whether an agent speaking contract version
// `version` understands apply mode `mode`.
func ApplyModeSupportedAt(version int, mode ApplyMode) bool {
	introduced, ok := applyModeIntroducedAt[mode]
	return ok && introduced <= version
}

// NegotiateApplyMode clamps a desired apply mode to what an agent speaking
// contract version `agentVersion` can understand. If the agent is too old for
// the mode, it degrades to reload (introduced at v1, understood by every agent)
// instead of publishing an unknown mode the agent would reject — which would
// stall that deployment's convergence, worst of all during a failover or
// blue/green switch. Every mode is v1 today, so this never clamps yet; it wires
// the forward-compatibility guarantee the version scheme exists for.
func NegotiateApplyMode(mode ApplyMode, agentVersion int) ApplyMode {
	if ApplyModeSupportedAt(agentVersion, mode) {
		return mode
	}
	return ApplyModeReload
}

var allowedPoolModes = map[PoolMode]bool{
	PoolModeSession:     true,
	PoolModeTransaction: true,
	PoolModeStatement:   true,
}

var allowedKillPolicies = map[KillPolicy]bool{
	KillPolicyNone:   true,
	KillPolicyActive: true,
	KillPolicyAll:    true,
}

func joinSortedKeys[T ~string](values map[T]bool) string {
	keys := make([]string, 0, len(values))
	for value := range values {
		keys = append(keys, string(value))
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}
