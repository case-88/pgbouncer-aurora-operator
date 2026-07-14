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
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// Contract versions are wire dialects, not release versions. A binary keeps a
// bounded contiguous range so a newer agent can still execute an older
// Desired dialect during a staged rollout. A missing wire version is v1 for
// backward compatibility with the first release.
const (
	MinSupportedVersion = 1
	MaxSupportedVersion = 1
	// Version remains the current dialect shorthand for callers that construct
	// a fresh Desired. New compatibility decisions use VersionRange instead.
	Version = MaxSupportedVersion
)

// VersionRange is one binary's contiguous supported contract range.
type VersionRange struct {
	Min int
	Max int
}

// CurrentVersionRange is the operator/agent binary range compiled into this
// release. Future releases retain at most the documented bounded history.
func CurrentVersionRange() VersionRange {
	return VersionRange{Min: MinSupportedVersion, Max: MaxSupportedVersion}
}

// Valid reports whether the range is a non-empty positive interval.
func (r VersionRange) Valid() bool {
	return r.Min > 0 && r.Max >= r.Min
}

// Supports reports whether one wire dialect is inside the range.
func (r VersionRange) Supports(version int) bool {
	return r.Valid() && version >= r.Min && version <= r.Max
}

// HighestCommonVersion returns the newest dialect every supplied range can
// understand. An empty input keeps the operator's newest dialect.
func HighestCommonVersion(ranges ...VersionRange) (int, bool) {
	common := CurrentVersionRange()
	for _, candidate := range ranges {
		if !candidate.Valid() {
			return 0, false
		}
		if candidate.Min > common.Min {
			common.Min = candidate.Min
		}
		if candidate.Max < common.Max {
			common.Max = candidate.Max
		}
		if !common.Valid() {
			return 0, false
		}
	}
	return common.Max, true
}

const (
	// DesiredKey is the ConfigMap data key carrying the JSON Desired payload.
	DesiredKey = "desired.json"
	// AckKey is the Pod annotation where the agent posts its JSON Ack.
	AckKey = "pgbouncer-aurora.io/ack"
	// GenerationPublishedAtAnnotation records when the current generation was
	// published (RFC3339Nano), on the role ConfigMap. The operator's T2
	// reclaim measures from this, not from Pod age, so publishing a new
	// generation does not instantly delete the still-serving Pods that acked
	// the previous one. apply stamps it only on a real
	// bump; observe reads it back.
	GenerationPublishedAtAnnotation = "pgbouncer-aurora.io/generation-published-at"
)

// Manager Secret (spec.secrets.manager) keys for the PgBouncer admin/stats
// accounts (the discovery/monitor keys live in observe). The sidecar logs in
// to the admin database with admin_*, and the agent folds admin_* and stats_*
// into the rendered userlist; the operator merges the usernames into
// admin_users/stats_users. admin_* is required and stats_* is optional.
// These live here so apply/workload and the agent can both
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

// PgBouncer runtime defaults and operator-owned file paths. These are contract
// values because the operator-rendered Pod and the in-Pod agent must resolve
// exactly the same port, socket, and auth-file locations.
const (
	DefaultListenAddress = "0.0.0.0"
	DefaultListenPort    = int32(6432)
	DefaultSocketDir     = "/var/run/pgbouncer"
	DefaultSocketMode    = "0777"
	DefaultAuthType      = "scram-sha-256"
	AuthFilePath         = "/etc/pgbouncer/userlist.txt"

	// SocketDir remains the standalone agent default. Workload rendering uses
	// ResolveRuntimeSettings so a user override changes the mount and agent
	// connection together.
	SocketDir = DefaultSocketDir
)

// RuntimeSettings is the effective PgBouncer process surface shared by the
// rendered ini, container port/probes, socket volume, and agent admin client.
type RuntimeSettings struct {
	ListenAddress string
	ListenPort    int32
	SocketDir     string
	SocketMode    string
}

// ResolveRuntimeSettings applies the v1 defaults and validates the settings
// that must be understood identically by the operator and agent.
func ResolveRuntimeSettings(settings map[string]string) (RuntimeSettings, error) {
	if err := validateOptions("pgbouncer", settings); err != nil {
		return RuntimeSettings{}, err
	}
	if _, found := optionValue(settings, "auth_file"); found {
		return RuntimeSettings{}, fmt.Errorf("pgbouncer.auth_file is operator-owned and cannot be configured")
	}
	if value, found := optionValue(settings, "auth_type"); found && strings.TrimSpace(value) == "" {
		return RuntimeSettings{}, fmt.Errorf("pgbouncer.auth_type must not be empty")
	}

	out := RuntimeSettings{
		ListenAddress: DefaultListenAddress,
		ListenPort:    DefaultListenPort,
		SocketDir:     DefaultSocketDir,
		SocketMode:    DefaultSocketMode,
	}
	if value, found := optionValue(settings, "listen_addr"); found {
		value = strings.TrimSpace(value)
		if value == "" {
			return RuntimeSettings{}, fmt.Errorf("pgbouncer.listen_addr must not be empty")
		}
		out.ListenAddress = value
	}
	if value, found := optionValue(settings, "listen_port"); found {
		value = strings.TrimSpace(value)
		port, err := strconv.ParseInt(value, 10, 32)
		if err != nil || port < 1 || port > 65535 {
			return RuntimeSettings{}, fmt.Errorf("pgbouncer.listen_port=%q must be an integer from 1 to 65535", value)
		}
		out.ListenPort = int32(port)
	}
	if value, found := optionValue(settings, "unix_socket_dir"); found {
		value = strings.TrimSpace(value)
		if !path.IsAbs(value) || value == "/" {
			return RuntimeSettings{}, fmt.Errorf("pgbouncer.unix_socket_dir=%q must be an absolute non-root path", value)
		}
		out.SocketDir = path.Clean(value)
	}
	if value, found := optionValue(settings, "unix_socket_mode"); found {
		value = strings.TrimSpace(value)
		if len(value) != 4 || value[0] != '0' {
			return RuntimeSettings{}, fmt.Errorf("pgbouncer.unix_socket_mode=%q must be four octal digits such as 0777", value)
		}
		if _, err := strconv.ParseUint(value, 8, 12); err != nil {
			return RuntimeSettings{}, fmt.Errorf("pgbouncer.unix_socket_mode=%q must be four octal digits such as 0777", value)
		}
		out.SocketMode = value
	}
	return out, nil
}

// The two PgBouncer roles. Fixed: there is exactly one Deployment per role.
const (
	RoleWriter = "writer"
	RoleReader = "reader"
)

// The four apply modes.
const (
	// ApplyModeReload swaps the config file and RELOADs. Client connections
	// are untouched: reader host list changes, blue/green name cleanup. The
	// optional predecessor hint permits only an already-applied one-shot
	// normalization with byte-identical files to skip the admin command.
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
	BackendPort       int32    `json:"backendPort"`
	ApplyMode         string   `json:"applyMode"`
	// SkipReloadAfterGeneration is an optional v1-compatible optimization
	// hint. It is set only on the plain-reload generation that normalizes an
	// acked one-shot. An agent may skip the admin RELOAD only when this Pod
	// applied that exact predecessor and both rendered files are unchanged.
	SkipReloadAfterGeneration int64 `json:"skipReloadAfterGeneration,omitempty"`

	// Settings is the [pgbouncer] section, already merged by the operator
	// (common -> role override). Rendered sorted by key.
	Settings map[string]string `json:"settings,omitempty"`
	// Databases is the complete [databases] section. Every entry receives the
	// same control-selected BackendHosts and BackendPort; host and port are
	// therefore forbidden in these user options.
	Databases map[string]map[string]string `json:"databases,omitempty"`
	// Users and Peers are optional pass-through sections rendered by the agent.
	Users map[string]map[string]string `json:"users,omitempty"`
	Peers map[string]map[string]string `json:"peers,omitempty"`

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
	// SupportedContractVersion is the v1 compatibility field. New agents set
	// it to MinSupportedContract so an old v1 operator never mistakes an agent
	// that dropped v1 support for a compatible one.
	SupportedContractVersion int `json:"supportedContractVersion,omitempty"`
	// MinSupportedContract and MaxSupportedContract describe the full
	// contiguous dialect range this agent binary can execute.
	MinSupportedContract int `json:"minSupportedContract,omitempty"`
	MaxSupportedContract int `json:"maxSupportedContract,omitempty"`
	// AppliedContractVersion is the dialect of the Desired payload that
	// produced AppliedGeneration. It is distinct from capability during a
	// mixed-image rollout.
	AppliedContractVersion int      `json:"appliedContractVersion,omitempty"`
	AppliedGeneration      int64    `json:"appliedGeneration,omitempty"`
	CurrentBackendHosts    []string `json:"currentBackendHosts,omitempty"`
	State                  string   `json:"state,omitempty"`
	LastError              string   `json:"lastError,omitempty"`

	// HostConnections is the agent's periodic SHOW DATABASES roll-up, one
	// entry per distinct backend host, summed across that host's [databases]
	// entries. It lets the operator surface live per-host connection load
	// without connecting to PgBouncer itself. It is telemetry, never routing
	// input — the operator reads it for the status page, not for decisions.
	HostConnections []HostConnStat `json:"hostConnections,omitempty"`
}

// NewAck creates an acknowledgement with this binary's capability range.
// Agent call sites fill lifecycle and applied-state fields afterwards.
func NewAck() Ack {
	supported := CurrentVersionRange()
	return Ack{
		SupportedContractVersion: supported.Min,
		MinSupportedContract:     supported.Min,
		MaxSupportedContract:     supported.Max,
	}
}

// SupportedRange returns the normalized range carried by this ack.
func (a Ack) SupportedRange() VersionRange {
	// A v1 agent emitted only SupportedContractVersion. Keep direct in-memory
	// callers compatible as well as JSON parsed payloads, which are normalized
	// by ParseAck before reaching control.
	if a.MinSupportedContract == 0 && a.MaxSupportedContract == 0 {
		version := a.SupportedContractVersion
		if version == 0 {
			version = 1
		}
		return VersionRange{Min: version, Max: version}
	}
	return VersionRange{Min: a.MinSupportedContract, Max: a.MaxSupportedContract}
}

// SupportsContract reports whether this agent can execute a Desired dialect.
func (a Ack) SupportsContract(version int) bool {
	return a.SupportedRange().Supports(version)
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
	if !CurrentVersionRange().Supports(d.ContractVersion) {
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
	if d.BackendPort <= 0 || d.BackendPort > 65535 {
		return fmt.Errorf("backend port must be from 1 to 65535, got %d", d.BackendPort)
	}
	switch d.ApplyMode {
	case ApplyModeReload, ApplyModeSwitch, ApplyModeHold, ApplyModeResume:
	default:
		return fmt.Errorf("unknown apply mode %q", d.ApplyMode)
	}
	if d.SkipReloadAfterGeneration != 0 {
		if d.ApplyMode != ApplyModeReload {
			return fmt.Errorf("skip reload hint requires reload apply mode")
		}
		if d.SkipReloadAfterGeneration != d.DesiredGeneration-1 {
			return fmt.Errorf("skip reload predecessor must be generation %d, got %d",
				d.DesiredGeneration-1, d.SkipReloadAfterGeneration)
		}
	}
	return d.ValidateConfig()
}

// ValidateConfig checks only the structured PgBouncer configuration. It is
// separate from Validate so the pure renderer can be tested without inventing
// a generation or apply mode.
func (d Desired) ValidateConfig() error {
	if _, err := ResolveRuntimeSettings(d.Settings); err != nil {
		return err
	}
	if err := validateSection("databases", d.Databases, map[string]bool{"host": true, "port": true}); err != nil {
		return err
	}
	if err := validateSection("users", d.Users, nil); err != nil {
		return err
	}
	return validateSection("peers", d.Peers, nil)
}

func validateSection(section string, entries map[string]map[string]string, forbidden map[string]bool) error {
	seen := make(map[string]string, len(entries))
	for entry, options := range entries {
		if err := validateToken(section+" entry", entry); err != nil {
			return err
		}
		folded := strings.ToLower(entry)
		if prior, found := seen[folded]; found {
			return fmt.Errorf("%s entries %q and %q differ only by case", section, prior, entry)
		}
		seen[folded] = entry
		if err := validateOptions(section+"."+entry, options); err != nil {
			return err
		}
		for key := range options {
			if forbidden[strings.ToLower(key)] {
				return fmt.Errorf("%s.%s is operator-owned and cannot be configured", section, key)
			}
		}
	}
	return nil
}

func validateOptions(scope string, options map[string]string) error {
	seen := make(map[string]string, len(options))
	for key, value := range options {
		if err := validateToken(scope+" option", key); err != nil {
			return err
		}
		folded := strings.ToLower(key)
		if prior, found := seen[folded]; found {
			return fmt.Errorf("%s options %q and %q differ only by case", scope, prior, key)
		}
		seen[folded] = key
		if strings.IndexFunc(value, unicode.IsControl) >= 0 {
			return fmt.Errorf("%s.%s contains a control character", scope, key)
		}
	}
	return nil
}

func validateToken(kind, value string) error {
	if value == "" || strings.TrimSpace(value) != value || strings.IndexFunc(value, unicode.IsSpace) >= 0 || strings.ContainsAny(value, "=[];#") {
		return fmt.Errorf("invalid %s %q", kind, value)
	}
	return nil
}

func optionValue(options map[string]string, wanted string) (string, bool) {
	for key, value := range options {
		if strings.EqualFold(key, wanted) {
			return value, true
		}
	}
	return "", false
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

// EncodeAck serializes an Ack. A legacy single-version ack remains accepted
// as input, while newly constructed acks receive this binary's full range.
func EncodeAck(a Ack) ([]byte, error) {
	normalizeAckForEncode(&a)
	if err := a.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(a)
}

// ParseAck reads an Ack. Old v1 acks with only supportedContractVersion (or
// no version at all) normalize to the v1 range. An unparsable ack is an error
// — the caller treats the Pod as not acked.
func ParseAck(data []byte) (Ack, error) {
	var a Ack
	if err := json.Unmarshal(data, &a); err != nil {
		return Ack{}, fmt.Errorf("parse ack: %w", err)
	}
	normalizeAckForParse(&a)
	if err := a.Validate(); err != nil {
		return Ack{}, err
	}
	return a, nil
}

func normalizeAckForEncode(a *Ack) {
	if a.MinSupportedContract == 0 && a.MaxSupportedContract == 0 {
		if a.SupportedContractVersion > 0 {
			a.MinSupportedContract = a.SupportedContractVersion
			a.MaxSupportedContract = a.SupportedContractVersion
		} else {
			supported := CurrentVersionRange()
			a.MinSupportedContract = supported.Min
			a.MaxSupportedContract = supported.Max
		}
	}
	if a.SupportedContractVersion == 0 {
		a.SupportedContractVersion = a.MinSupportedContract
	}
}

func normalizeAckForParse(a *Ack) {
	legacy := a.MinSupportedContract == 0 && a.MaxSupportedContract == 0
	if legacy {
		version := a.SupportedContractVersion
		if version == 0 {
			version = 1
		}
		a.MinSupportedContract = version
		a.MaxSupportedContract = version
		if a.AppliedContractVersion == 0 && a.AppliedGeneration > 0 {
			a.AppliedContractVersion = version
		}
	}
	if a.SupportedContractVersion == 0 {
		a.SupportedContractVersion = a.MinSupportedContract
	}
}

// Validate checks the structural contract of an Ack. A ready zero-generation
// stats ack is valid but is not convergence: ConvergedFor additionally checks
// a concrete Desired payload below.
func (a Ack) Validate() error {
	supported := a.SupportedRange()
	if !supported.Valid() {
		return fmt.Errorf("invalid supported contract range %d..%d", supported.Min, supported.Max)
	}
	if a.SupportedContractVersion != supported.Min {
		return fmt.Errorf("legacy supported contract version %d must equal range minimum %d", a.SupportedContractVersion, supported.Min)
	}
	if a.AppliedGeneration < 0 {
		return fmt.Errorf("applied generation must not be negative, got %d", a.AppliedGeneration)
	}
	if a.AppliedContractVersion != 0 && !supported.Supports(a.AppliedContractVersion) {
		return fmt.Errorf("applied contract version %d is outside supported range %d..%d", a.AppliedContractVersion, supported.Min, supported.Max)
	}
	switch a.State {
	case AckStateReady, AckStateApplying, AckStateHolding, AckStateError:
	default:
		return fmt.Errorf("unknown ack state %q", a.State)
	}
	for _, host := range a.CurrentBackendHosts {
		if host == "" {
			return fmt.Errorf("empty current backend host")
		}
	}
	return nil
}

// ConvergedFor reports whether this ack proves that the agent applied the
// exact desired generation and backend coordinates. Hold is intentionally the
// one terminal state that reports holding; every other desired mode must end
// ready. A matching generation alone is never enough.
func (a Ack) ConvergedFor(d Desired) bool {
	version := d.ContractVersion
	if version == 0 {
		version = Version
	}
	appliedVersion := a.AppliedContractVersion
	if appliedVersion == 0 && a.MinSupportedContract == 0 && a.MaxSupportedContract == 0 && a.AppliedGeneration > 0 {
		// Old v1 acknowledgements did not carry the applied dialect. Their
		// only advertised version is necessarily the payload they applied.
		appliedVersion = a.SupportedRange().Min
	}
	if appliedVersion != version || a.AppliedGeneration != d.DesiredGeneration {
		return false
	}
	if !slices.Equal(a.CurrentBackendHosts, d.BackendHosts) {
		return false
	}
	if d.ApplyMode == ApplyModeHold {
		return a.State == AckStateHolding
	}
	return a.State == AckStateReady
}
