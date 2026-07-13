// The operator<->agent wire contract: the desired payload the operator
// publishes per role and the ack the agent posts on its own Pod. Both
// binaries import only this package to speak to each other.
//
// The wire format is JSON on both sides (standard library only). The agent
// renders pgbouncer.ini from the structured fields; the operator never
// ships a pre-rendered ini, so rendering stays one pure, testable place.
package contract

import (
	"encoding/json"
	"fmt"
)

// Version is the current contract version. It increments whenever wire
// compatibility or the apply-mode semantics change. Optional operator-owned
// Desired metadata that old agents safely ignore does not require a bump. A
// missing version on the wire reads as version 1.
const Version = 1

const (
	// DesiredKey is the ConfigMap data key carrying the JSON Desired payload.
	DesiredKey = "desired.json"
	// AckKey is the Pod annotation where the agent posts its JSON Ack.
	AckKey = "pgbouncer-aurora.io/ack"
	// GenerationPublishedAtAnnotation records when the current generation was
	// published (RFC3339Nano), on the role ConfigMap. The operator's T2
	// reclaim measures from this, not from Pod age, so publishing a new
	// generation does not instantly delete the still-serving Pods that acked
	// the previous one (codex re-review P0). apply stamps it only on a real
	// bump; observe reads it back.
	GenerationPublishedAtAnnotation = "pgbouncer-aurora.io/generation-published-at"
)

// Manager Secret (spec.secrets.manager) keys for the PgBouncer admin/stats
// accounts (the discovery/monitor keys live in observe). The sidecar logs in
// to the admin database with admin_*, and the agent folds admin_* and stats_*
// into the rendered userlist; the operator merges the usernames into
// admin_users/stats_users. admin_* is required, stats_* optional (plan
// "Secret 계약"). These live here so apply/workload and the agent can both
// reference them without importing observe.
const (
	SecretKeyAdminUsername = "admin_username"
	SecretKeyAdminPassword = "admin_password"
	SecretKeyStatsUsername = "stats_username"
	SecretKeyStatsPassword = "stats_password"
)

// Secret mount paths: the operator mounts the two Secrets at these paths and
// the agent reads the flat-key files from them (kubelet syncs rotations, so
// there is no per-Pod Secret API load). The user Secret's userlist.txt is a
// file at SecretMountUser/userlist.txt.
const (
	SecretMountManager = "/etc/secrets/manager"
	SecretMountUser    = "/etc/secrets/user"
)

// SocketDir is the shared emptyDir where PgBouncer opens its Unix admin socket
// (unix_socket_dir) and the agent connects through it — no TCP. The operator
// mounts the volume here on the pgbouncer and agent containers, and the agent
// renders unix_socket_dir to this path.
const SocketDir = "/var/run/pgbouncer"

// The two PgBouncer roles. Fixed: there is exactly one Deployment per role.
const (
	RoleWriter = "writer"
	RoleReader = "reader"
)

// The four apply modes (plan section 5.5).
const (
	// ApplyModeReload swaps the config file and RELOADs. Client connections
	// are untouched: reader host list changes, blue/green name cleanup.
	ApplyModeReload = "reload"
	// ApplyModeSwitch physically moves the backend: PAUSE, drain, KILL the
	// remaining work unconditionally, swap, RELOAD, RESUME.
	ApplyModeSwitch = "pause-kill-reload-resume"
	// ApplyModeHold is the blue/green jump: like the switch but WITHOUT the
	// final RESUME — waiting clients keep their TCP connections while the
	// green side opens for writes. Only a later resume generation releases it.
	ApplyModeHold = "pause-kill-reload-hold"
	// ApplyModeResume releases a hold: RESUME only, config untouched. The
	// operator publishes it once its monitor observes the green writer
	// accepting writes (the resume gate belongs to the operator).
	ApplyModeResume = "resume"
)

// Agent-reported states in the ack.
const (
	AckStateReady    = "ready"
	AckStateApplying = "applying"
	// AckStateHolding: the hold applied and PgBouncer is intentionally
	// paused — the durable trace that a resume generation is owed.
	AckStateHolding = "holding"
	AckStateError   = "error"
)

// Desired is one role's complete desired state, JSON-encoded into the role
// ConfigMap under DesiredKey. BackendHosts is an ordered list the control
// layer already normalized (trimmed, deduplicated, identity-sorted); the
// agent joins it with commas when rendering the ini.
type Desired struct {
	ContractVersion   int      `json:"contractVersion"`
	DesiredGeneration int64    `json:"desiredGeneration"`
	Role              string   `json:"role"`
	BackendHosts      []string `json:"backendHosts"`
	// BackendIdentities maps a reader instance name to its immutable RDS DBI.
	// It is operator-owned diff metadata: the agent deliberately ignores it
	// when rendering, while a physical replacement under the same hostname
	// still produces one Reload generation.
	BackendIdentities map[string]string `json:"backendIdentities,omitempty"`
	BackendPort       int32             `json:"backendPort"`
	ApplyMode         string            `json:"applyMode"`

	// Settings is the [pgbouncer] section, already merged by the operator
	// (common -> role override). Rendered sorted by key.
	Settings map[string]string `json:"settings,omitempty"`
	// Database is the option set for the wildcard [databases] entry
	// (load_balance_hosts, server_login_retry, ...). Host and port come
	// from BackendHosts/BackendPort, never from here.
	Database map[string]string `json:"database,omitempty"`

	// Switch timings, used only by ApplyModeSwitch.
	DrainMillis             int `json:"drainMillis,omitempty"`
	PausePhaseTimeoutMillis int `json:"pausePhaseTimeoutMillis,omitempty"`
	// TimeoutSeconds bounds one whole apply attempt in the agent.
	TimeoutSeconds int `json:"timeoutSeconds,omitempty"`
}

// Ack is the agent's applied-state report, JSON-encoded on its own Pod
// annotation under AckKey. The Pod owns this state: a replaced Pod starts
// with no ack and a deleted Pod takes its stale ack with it.
type Ack struct {
	SupportedContractVersion int      `json:"supportedContractVersion,omitempty"`
	AppliedGeneration        int64    `json:"appliedGeneration,omitempty"`
	CurrentBackendHosts      []string `json:"currentBackendHosts,omitempty"`
	State                    string   `json:"state,omitempty"`
	LastError                string   `json:"lastError,omitempty"`

	// HostConnections is the agent's periodic SHOW DATABASES roll-up, one
	// entry per distinct backend host, summed across that host's [databases]
	// entries. It lets the operator surface live per-host connection load
	// without connecting to PgBouncer itself. It is telemetry, never routing
	// input — the operator reads it for the status page, not for decisions.
	HostConnections []HostConnStat `json:"hostConnections,omitempty"`
}

// HostConnStat is the summed connection counts for one backend host, rolled
// up from SHOW DATABASES: CurrentConnections is the server side,
// CurrentClientConnections the client side.
type HostConnStat struct {
	Host                     string `json:"host"`
	Port                     int    `json:"port,omitempty"`
	CurrentConnections       int    `json:"currentConnections"`
	CurrentClientConnections int    `json:"currentClientConnections"`
}

// Validate reports the first contract violation in a Desired payload.
func (d Desired) Validate() error {
	if d.ContractVersion != Version {
		return fmt.Errorf("unsupported contract version %d", d.ContractVersion)
	}
	if d.DesiredGeneration <= 0 {
		return fmt.Errorf("desired generation must be positive, got %d", d.DesiredGeneration)
	}
	switch d.Role {
	case RoleWriter:
		if len(d.BackendHosts) != 1 {
			return fmt.Errorf("writer takes exactly one backend host, got %d", len(d.BackendHosts))
		}
	case RoleReader:
		if len(d.BackendHosts) == 0 {
			return fmt.Errorf("reader takes at least one backend host")
		}
	default:
		return fmt.Errorf("unknown role %q", d.Role)
	}
	for _, host := range d.BackendHosts {
		if host == "" {
			return fmt.Errorf("empty backend host")
		}
	}
	for name, identity := range d.BackendIdentities {
		if name == "" {
			return fmt.Errorf("empty backend identity name")
		}
		if identity == "" {
			return fmt.Errorf("empty backend identity for %q", name)
		}
	}
	if d.BackendPort <= 0 {
		return fmt.Errorf("backend port must be positive, got %d", d.BackendPort)
	}
	switch d.ApplyMode {
	case ApplyModeReload, ApplyModeSwitch, ApplyModeHold, ApplyModeResume:
	default:
		return fmt.Errorf("unknown apply mode %q", d.ApplyMode)
	}
	return nil
}

// EncodeDesired validates and serializes a Desired payload. A zero
// ContractVersion is stamped with the current version first.
func EncodeDesired(d Desired) ([]byte, error) {
	if d.ContractVersion == 0 {
		d.ContractVersion = Version
	}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(d)
}

// ParseDesired reads a Desired payload. A missing version reads as
// version 1; the result is validated before being returned.
func ParseDesired(data []byte) (Desired, error) {
	var d Desired
	if err := json.Unmarshal(data, &d); err != nil {
		return Desired{}, fmt.Errorf("parse desired: %w", err)
	}
	if d.ContractVersion == 0 {
		d.ContractVersion = 1
	}
	if err := d.Validate(); err != nil {
		return Desired{}, err
	}
	return d, nil
}

// EncodeAck serializes an Ack. A zero SupportedContractVersion is stamped
// with the current version first.
func EncodeAck(a Ack) ([]byte, error) {
	if a.SupportedContractVersion == 0 {
		a.SupportedContractVersion = Version
	}
	return json.Marshal(a)
}

// ParseAck reads an Ack. A missing version reads as version 1. An
// unparsable ack is an error — the caller treats the Pod as not acked.
func ParseAck(data []byte) (Ack, error) {
	var a Ack
	if err := json.Unmarshal(data, &a); err != nil {
		return Ack{}, fmt.Errorf("parse ack: %w", err)
	}
	if a.SupportedContractVersion == 0 {
		a.SupportedContractVersion = 1
	}
	return a, nil
}
