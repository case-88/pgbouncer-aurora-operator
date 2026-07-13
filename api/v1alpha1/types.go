// CRD types: PgBouncerAurora spec and status. Status is a projection —
// every phase written here must be recomputable from durable facts
// (plan sections 4.2 and 4.4 own the field meanings).
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

// GroupVersion identifies the CRD group. Same Kind and group as the old
// operator on purpose: the old schema is deleted at cutover, never run
// side by side.
var GroupVersion = schema.GroupVersion{Group: "pgbouncer-aurora.io", Version: "v1alpha1"}

var (
	// SchemeBuilder registers the CRD types with a scheme.
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}
	// AddToScheme adds the types in this group-version to the given scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

func init() {
	SchemeBuilder.Register(&PgBouncerAurora{}, &PgBouncerAuroraList{})
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// PgBouncerAurora manages exactly two PgBouncer data planes (writer and
// reader) in front of one Aurora PostgreSQL cluster. Topology changes move
// PgBouncer backend hosts, never Kubernetes routing.
type PgBouncerAurora struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PgBouncerAuroraSpec   `json:"spec,omitempty"`
	Status PgBouncerAuroraStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PgBouncerAuroraList is the list type for PgBouncerAurora.
type PgBouncerAuroraList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PgBouncerAurora `json:"items"`
}

// PgBouncerAuroraSpec is the desired state (plan section 4.2). Cadences,
// timeouts, and debounce thresholds that apply to every CR alike are
// operator flags, not CR fields — the spec keeps only what genuinely
// differs per cluster.
type PgBouncerAuroraSpec struct {
	Secrets        SecretsSpec        `json:"secrets"`
	Discovery      DiscoverySpec      `json:"discovery"`
	RDS            RDSSpec            `json:"rds,omitempty"`
	Agent          AgentSpec          `json:"agent"`
	PgBouncer      PgBouncerSpec      `json:"pgbouncer"`
	Services       ServicesSpec       `json:"services,omitempty"`
	TopologyPolicy TopologyPolicySpec `json:"topologyPolicy,omitempty"`
}

// SecretsSpec names the two input Secrets.
type SecretsSpec struct {
	// Manager carries the machine accounts (discovery/monitor DB login and
	// the PgBouncer admin/stats accounts).
	Manager string `json:"manager"`
	// User carries the PgBouncer userlist.
	User string `json:"user"`
}

// DiscoverySpec configures SQL discovery against the Aurora cluster.
// The discovery cadence and timeout are operator flags (--discovery-interval,
// --discovery-timeout), common to every CR.
type DiscoverySpec struct {
	ClusterName    string `json:"clusterName"`
	WriterEndpoint string `json:"writerEndpoint"`
	ReaderEndpoint string `json:"readerEndpoint,omitempty"`
	Port           int32  `json:"port,omitempty"`
	Database       string `json:"database,omitempty"`
	SSLMode        string `json:"sslMode,omitempty"`
}

// RDSSpec configures the RDS API observation (plan section 5.1). The
// refresh and urgent intervals are operator-wide flags, not CR fields.
type RDSSpec struct {
	Enabled bool            `json:"enabled,omitempty"`
	Region  string          `json:"region,omitempty"`
	Timeout metav1.Duration `json:"timeout,omitempty"`
}

// AgentSpec configures the config-agent and its upgrade policy.
type AgentSpec struct {
	Image string `json:"image,omitempty"`
	// +kubebuilder:default=Rollout
	// +kubebuilder:validation:Enum=None;Rollout;Smart
	UpgradePolicy AgentUpgradePolicy `json:"upgradePolicy,omitempty"`
	// UpgradeWindow is an optional standard cron expression (including an
	// optional CRON_TZ IANA prefix). Each occurrence authorizes a new image
	// campaign; it does not interrupt an already authorized campaign that is
	// waiting for role convergence. Empty means process-start authorization
	// only.
	UpgradeWindow     string          `json:"upgradeWindow,omitempty"`
	Drain             metav1.Duration `json:"drain,omitempty"`
	PausePhaseTimeout metav1.Duration `json:"pausePhaseTimeout,omitempty"`
	PodReclaimTimeout metav1.Duration `json:"podReclaimTimeout,omitempty"`
}

// AgentUpgradePolicy controls how an authorized agent-image campaign changes
// the two fixed Deployments. The authorization itself is a runtime trigger
// (startup once or cron occurrence), never a topology event.
type AgentUpgradePolicy string

const (
	AgentUpgradeNone    AgentUpgradePolicy = "None"
	AgentUpgradeRollout AgentUpgradePolicy = "Rollout"
	AgentUpgradeSmart   AgentUpgradePolicy = "Smart"
)

// PgBouncerSpec is the common PgBouncer workload config with per-role
// overrides (merge order: common -> writer/reader; plan section 4.3).
type PgBouncerSpec struct {
	Image                         string              `json:"image"`
	Replicas                      *int32              `json:"replicas,omitempty"`
	TerminationGracePeriodSeconds *int64              `json:"terminationGracePeriodSeconds,omitempty"`
	ServiceAccountName            string              `json:"serviceAccountName,omitempty"`
	Config                        PgBouncerConfigSpec `json:"config,omitempty"`
	Writer                        RoleOverrideSpec    `json:"writer,omitempty"`
	Reader                        RoleOverrideSpec    `json:"reader,omitempty"`
}

// PgBouncerConfigSpec is the structured pgbouncer configuration.
type PgBouncerConfigSpec struct {
	// PgBouncer is the [pgbouncer] section.
	PgBouncer map[string]string `json:"pgbouncer,omitempty"`
	// Database is the option set for the wildcard [databases] entry.
	Database map[string]string `json:"database,omitempty"`
}

// RoleOverrideSpec overrides the common workload/config for one role.
type RoleOverrideSpec struct {
	Replicas *int32              `json:"replicas,omitempty"`
	Config   PgBouncerConfigSpec `json:"config,omitempty"`
}

// ServicesSpec configures the two fixed Services.
type ServicesSpec struct {
	Writer ServiceSpec `json:"writer,omitempty"`
	Reader ServiceSpec `json:"reader,omitempty"`
}

// ServiceSpec is one fixed Service's shape.
type ServiceSpec struct {
	Type string `json:"type,omitempty"`
}

// TopologyPolicySpec holds the normal reader-removal debounce. Both fields
// must be satisfied before a missing reader leaves the host list. RDS
// deleting is a separate immediate-removal path. The writer-change debounce
// is an internal constant (one confirmed pass), reader add joins immediately
// on a monitor-healthy confirmation, and the reader-to-writer fallback is
// always on — none of those are tunable (plan §4.2/§7.4).
type TopologyPolicySpec struct {
	RemoveAfterMissingCount   int32 `json:"removeAfterMissingCount,omitempty"`
	RemoveAfterMissingSeconds int32 `json:"removeAfterMissingSeconds,omitempty"`
}

// PgBouncerAuroraStatus is the observation-only projection (plan section
// 4.4). Restart rule: wiping every phase here must not change the next
// decision — the streaks counters are the one durable exception.
type PgBouncerAuroraStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	Topology       TopologyStatus     `json:"topology,omitempty"`
	Desired        RolePairStatus     `json:"desired,omitempty"`
	Applied        AppliedPairStatus  `json:"applied,omitempty"`
	Transition     TransitionStatus   `json:"transition,omitempty"`
	Failover       FailoverStatus     `json:"failover,omitempty"`
	BlueGreen      BlueGreenStatus    `json:"blueGreen,omitempty"`
	ReaderSet      ReaderSetStatus    `json:"readerSet,omitempty"`
	Fallback       FallbackStatus     `json:"fallback,omitempty"`
	RDSObservation RDSOutcomeStatus   `json:"rdsObservation,omitempty"`
	RDS            RDSCacheStatus     `json:"rds,omitempty"`
	AgentUpgrade   AgentUpgradeStatus `json:"agentUpgrade,omitempty"`

	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// TopologyStatus is the arbitrated topology view.
type TopologyStatus struct {
	Confidence string        `json:"confidence,omitempty"`
	Writer     string        `json:"writer,omitempty"`
	Readers    []string      `json:"readers,omitempty"`
	Conflicts  []string      `json:"conflicts,omitempty"`
	Streaks    StreaksStatus `json:"streaks,omitempty"`
}

// StreaksStatus holds the threshold counters. They persist here so a
// restart does not reset debounce progress — the one explicit exception
// to "phase is never a decision input" (a counter is a durable fact).
// (Reader ADD and writer change have no counters: a monitor-confirmed
// reader joins immediately and a corroborated writer change switches on
// its first pass, plan §4.2/§7.3.)
type StreaksStatus struct {
	// ReaderMissing counts consecutive passes a current reader was gone
	// or unreachable.
	ReaderMissing map[string]int32 `json:"readerMissing,omitempty"`
	// ReaderMissingSince records the first missing observation for each
	// reader. Together with ReaderMissing it makes the normal removal gate
	// durable across an operator restart.
	ReaderMissingSince map[string]metav1.Time `json:"readerMissingSince,omitempty"`
}

// RolePairStatus is the published desired state per role.
type RolePairStatus struct {
	Writer RoleDesiredStatus `json:"writer,omitempty"`
	Reader RoleDesiredStatus `json:"reader,omitempty"`
}

// RoleDesiredStatus mirrors one role's published generation and hosts.
type RoleDesiredStatus struct {
	Generation int64    `json:"generation,omitempty"`
	Hosts      []string `json:"hosts,omitempty"`
}

// AppliedPairStatus is the ack/readiness convergence per role.
type AppliedPairStatus struct {
	Writer RoleAppliedStatus `json:"writer,omitempty"`
	Reader RoleAppliedStatus `json:"reader,omitempty"`
}

// RoleAppliedStatus counts one role's pods against the desired state.
type RoleAppliedStatus struct {
	ReadyPods        int32 `json:"readyPods,omitempty"`
	AcknowledgedPods int32 `json:"acknowledgedPods,omitempty"`
}

// TransitionScenario is the cross-scenario headline vocabulary. Unlike a
// scenario phase it can name exactly one winner of control priority.
// +kubebuilder:validation:Enum=None;BlueGreen;Failover;ReaderFallback;ReaderSet
type TransitionScenario string

const (
	TransitionNone           TransitionScenario = "None"
	TransitionBlueGreen      TransitionScenario = "BlueGreen"
	TransitionFailover       TransitionScenario = "Failover"
	TransitionReaderFallback TransitionScenario = "ReaderFallback"
	TransitionReaderSet      TransitionScenario = "ReaderSet"
)

// StatusConditionType names the condition checkpoints that control projects.
// They are observability output only; no decision reads them back.
type StatusConditionType string

const (
	ConditionEvidenceConflict StatusConditionType = "EvidenceConflict"
	ConditionReaderFallback   StatusConditionType = "ReaderFallback"
	ConditionAgentContract    StatusConditionType = "AgentContractCompatible"
)

// TransitionStatus is the one-line headline of the current scenario.
type TransitionStatus struct {
	Scenario TransitionScenario `json:"scenario,omitempty"`
	Phase    string             `json:"phase,omitempty"`
	Since    *metav1.Time       `json:"since,omitempty"`
	Reason   string             `json:"reason,omitempty"`
}

// Scenario phases are named string enums, one vocabulary per scenario
// (never a single generic Phase): the control verdict and the CR status
// share the type, so a phase is a first-class value, not a loose literal.
// Each is display-only — invariant 6 forbids reading a phase back as a
// decision input.

// FailoverPhase is the failover scenario's display vocabulary (plan 7.2).
// Detected = a writer-change signal is visible but the corroboration gate
// has not passed, so nothing moved. (No Verifying: a corroborated change
// switches on its first pass — there is no counting stage, plan §4.2.)
// +kubebuilder:validation:Enum=Stable;Detected;Switching;Waiting;Settling;Settled;Held;Publishing
type FailoverPhase string

const (
	FailoverStable     FailoverPhase = "Stable"
	FailoverDetected   FailoverPhase = "Detected"
	FailoverSwitching  FailoverPhase = "Switching"
	FailoverWaiting    FailoverPhase = "Waiting"
	FailoverSettling   FailoverPhase = "Settling"
	FailoverSettled    FailoverPhase = "Settled"
	FailoverHeld       FailoverPhase = "Held"
	FailoverPublishing FailoverPhase = "Publishing"
)

// BlueGreenPhase is the blue/green scenario's display vocabulary (plan 7.6).
// +kubebuilder:validation:Enum=Prepared;Suspected;Confirmed;Switching;Holding;Resuming;Waiting;Settling;Completed
type BlueGreenPhase string

const (
	BlueGreenPrepared  BlueGreenPhase = "Prepared"
	BlueGreenSuspected BlueGreenPhase = "Suspected"
	BlueGreenConfirmed BlueGreenPhase = "Confirmed"
	BlueGreenSwitching BlueGreenPhase = "Switching"
	BlueGreenHolding   BlueGreenPhase = "Holding"
	BlueGreenResuming  BlueGreenPhase = "Resuming"
	BlueGreenWaiting   BlueGreenPhase = "Waiting"
	BlueGreenSettling  BlueGreenPhase = "Settling"
	BlueGreenCompleted BlueGreenPhase = "Completed"
)

// ReaderSetPhase is the reader-set scenario's display vocabulary (plan 7.3/7.4).
// +kubebuilder:validation:Enum=Stable;Verifying;Publishing;Active;Removed
type ReaderSetPhase string

const (
	ReaderSetStable     ReaderSetPhase = "Stable"
	ReaderSetVerifying  ReaderSetPhase = "Verifying"
	ReaderSetPublishing ReaderSetPhase = "Publishing"
	ReaderSetActive     ReaderSetPhase = "Active"
	ReaderSetRemoved    ReaderSetPhase = "Removed"
)

// FallbackPhase is the reader-fallback display vocabulary (plan 7.5).
// +kubebuilder:validation:Enum=Inactive;Entering;Active;Exiting
type FallbackPhase string

const (
	FallbackInactive FallbackPhase = "Inactive"
	FallbackEntering FallbackPhase = "Entering"
	FallbackActive   FallbackPhase = "Active"
	FallbackExiting  FallbackPhase = "Exiting"
)

// AgentUpgradePhase is the durable vocabulary of a campaign over the two
// fixed role Deployments. Contract safety is projected separately as a
// condition; it can block a campaign but is not itself an image policy.
// +kubebuilder:validation:Enum=None;Rollout;Upgrading;WaitingForConvergence;Complete;Blocked
type AgentUpgradePhase string

const (
	AgentUpgradePhaseNone                  AgentUpgradePhase = "None"
	AgentUpgradePhaseRollout               AgentUpgradePhase = "Rollout"
	AgentUpgradePhaseUpgrading             AgentUpgradePhase = "Upgrading"
	AgentUpgradePhaseWaitingForConvergence AgentUpgradePhase = "WaitingForConvergence"
	AgentUpgradePhaseComplete              AgentUpgradePhase = "Complete"
	AgentUpgradePhaseBlocked               AgentUpgradePhase = "Blocked"
)

// TransitionStatus.Phase stays raw by design: it is a CROSS-scenario
// headline that holds the active scenario's own typed phase. Its Scenario is
// typed above; no generic phase enum can describe all scenarios honestly.

// FailoverStatus projects the failover scenario. OldWriter and SwitchedAt
// double as the durable window record (coordinate and time facts, the
// same status exception the streaks use — the phase stays display-only):
// the window is 30 seconds from SwitchedAt and expires naturally.
type FailoverStatus struct {
	Phase      FailoverPhase `json:"phase,omitempty"`
	OldWriter  string        `json:"oldWriter,omitempty"`
	NewWriter  string        `json:"newWriter,omitempty"`
	SwitchedAt *metav1.Time  `json:"switchedAt,omitempty"`
}

// BlueGreenStatus projects the blue/green scenario. Source, PhysicalTarget,
// CommittedCoordinate, and SwitchedAt double as the durable window record
// (the status exception the streaks use — phase stays display-only):
// SwitchedAt clocks the 30s RESUME give-up (plan 7.6).
type BlueGreenStatus struct {
	Phase               BlueGreenPhase `json:"phase,omitempty"`
	Source              string         `json:"source,omitempty"`
	PhysicalTarget      string         `json:"physicalTarget,omitempty"`
	CommittedCoordinate string         `json:"committedCoordinate,omitempty"`
	SwitchedAt          *metav1.Time   `json:"switchedAt,omitempty"`
	// Green is the durable green-coordinate record: the endpoints, ports,
	// and physical identities of the green instances, recorded on a fresh
	// RDS pass so the monitor can re-probe them EVERY pass (source 2 at the
	// fast tick, not only when a fresh describe lands) and a restart can
	// recover them without waiting for the next refresh (plan 5.1 no-cache
	// stays: these are durable observation facts, not a stale topology).
	Green []GreenInstanceStatus `json:"green,omitempty"`
}

// GreenInstanceStatus is one green instance's durable coordinate.
type GreenInstanceStatus struct {
	Name     string `json:"name"`
	Endpoint string `json:"endpoint,omitempty"`
	Port     int32  `json:"port,omitempty"`
	DBI      string `json:"dbi,omitempty"`
	Writer   bool   `json:"writer,omitempty"`
}

// ReaderSetStatus projects reader add/delete progress.
type ReaderSetStatus struct {
	Phase   ReaderSetPhase `json:"phase,omitempty"`
	Added   []string       `json:"added,omitempty"`
	Removed []string       `json:"removed,omitempty"`
}

// FallbackStatus projects the reader-to-writer fallback.
type FallbackStatus struct {
	Phase        FallbackPhase `json:"phase,omitempty"`
	TargetWriter string        `json:"targetWriter,omitempty"`
}

// RDSOutcomeStatus records the last RDS observation outcome
// (Success/Busy/Skipped/Timeout/Failed) with its timing.
type RDSOutcomeStatus struct {
	Outcome    string          `json:"outcome,omitempty"`
	ObservedAt *metav1.Time    `json:"observedAt,omitempty"`
	Duration   metav1.Duration `json:"duration,omitempty"`
}

// RDSCacheStatus is the durable RDS cache the central worker fills (plan
// §5.1/§4.4). It is a status fact of the same tier as the streak counters and
// window coordinates — NOT an in-memory registry. A per-CR reconcile reads it
// and judges freshness by RefreshedAt (Blue/Green by BluegreenRefreshedAt);
// data older than the refresh interval is not trusted as a current fact.
type RDSCacheStatus struct {
	ClusterWriter string `json:"clusterWriter,omitempty"`
	// RefreshedAt is when the cluster/instance describe last landed — the
	// freshness window for the cluster writer and the instance facts.
	RefreshedAt *metav1.Time `json:"refreshedAt,omitempty"`
	// BluegreenRefreshedAt is the separate, typically longer, freshness window
	// for the Blue/Green describe.
	BluegreenRefreshedAt *metav1.Time                 `json:"bluegreenRefreshedAt,omitempty"`
	Instances            map[string]RDSInstanceStatus `json:"instances,omitempty"`
	BlueGreen            RDSCacheBlueGreenStatus      `json:"blueGreen,omitempty"`
}

// RDSInstanceStatus is one instance's durable RDS coordinate. DBI is the
// physical resource id retained for observability and Blue/Green mapping. A
// same-named replacement does not by itself change a reader host list or
// force a ConfigMap generation when its hostname is unchanged.
type RDSInstanceStatus struct {
	Status   string `json:"status,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	Port     int32  `json:"port,omitempty"`
	AZ       string `json:"az,omitempty"`
	DBI      string `json:"dbi,omitempty"`
}

// RDSCacheBlueGreenStatus carries only Blue/Green existence and status; the
// green instance coordinates stay in BlueGreenStatus.Green (plan §7.6).
type RDSCacheBlueGreenStatus struct {
	Exists bool   `json:"exists,omitempty"`
	Status string `json:"status,omitempty"`
}

// AgentUpgradeStatus projects the upgrade scenario.
type AgentUpgradeStatus struct {
	Policy AgentUpgradePolicy `json:"policy,omitempty"`
	// TargetImage is the image of the authorized campaign. It is deliberately
	// not updated merely because spec.agent.image changed: a new campaign can
	// begin only at process startup or a scheduler cron occurrence.
	TargetImage   string            `json:"targetImage,omitempty"`
	Phase         AgentUpgradePhase `json:"phase,omitempty"`
	Current       string            `json:"current,omitempty"`
	BlockedReason string            `json:"blockedReason,omitempty"`
}
