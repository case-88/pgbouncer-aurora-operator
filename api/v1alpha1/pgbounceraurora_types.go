package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type Role string

const (
	RoleWriter Role = "writer"
	RoleReader Role = "reader"
)

type PgBouncerAuroraSpec struct {
	// +kubebuilder:validation:Required
	Discovery DiscoverySpec `json:"discovery,omitempty"`
	Monitor   MonitorSpec   `json:"monitor,omitempty"`
	// +kubebuilder:validation:Required
	PgBouncer      PgBouncerSpec      `json:"pgbouncer,omitempty"`
	Services       ServicesSpec       `json:"services,omitempty"`
	TopologyPolicy TopologyPolicySpec `json:"topologyPolicy,omitempty"`
	Agent          AgentSpec          `json:"agent,omitempty"`
	// Secrets names the two secrets shared by the operator and agent. It
	// replaces the former discovery.authSecretRef and pgbouncer.authFileSecretRef.
	// +kubebuilder:validation:Required
	Secrets SecretsSpec `json:"secrets,omitempty"`
}

// SecretsSpec names the two secrets shared by the operator and agent.
type SecretsSpec struct {
	// Manager holds the machine accounts as flat keys: discovery_username/
	// discovery_password (required), monitor_username/monitor_password
	// (optional, falls back to discovery_*), admin_username/admin_password
	// (required), and stats_username/stats_password (optional).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Manager string `json:"manager,omitempty"`
	// User holds userlist.txt (application/service accounts). The agent merges
	// the manager secret's admin/stats accounts into the final userlist.txt.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	User string `json:"user,omitempty"`
}

// AgentSpec tunes the sidecar's pause-kill switch timing. All fields are
// optional; unset values take documented defaults (drain 1500ms, pausePhase
// 15s, podReclaim 30s). Zero-valued durations are read as "use the default",
// so set a small non-zero drain (e.g. 1ms) for a near-immediate kill.
type AgentSpec struct {
	// Image pins the agent (init + sidecar) image for this CR. When set, an
	// operator upgrade does not change it, so the operator can be upgraded
	// without rolling this CR's PgBouncer pods; the agent is upgraded only when
	// this value changes. When empty, the operator's own default image is used
	// (which follows the operator on upgrade).
	Image string `json:"image,omitempty"`
	// UpgradePolicy controls how the agent image on EXISTING deployments is
	// updated when the target image changes. None keeps existing pods on their
	// current image (only newly created deployments get the target image);
	// Rollout (default) lets Kubernetes roll every deployment immediately;
	// Smart upgrades one healthy, converged deployment at a time, readers first.
	// +kubebuilder:validation:Enum=None;Rollout;Smart
	UpgradePolicy AgentUpgradePolicy `json:"upgradePolicy,omitempty"`
	// UpgradeWindow limits Smart rollout advances to matching cron minutes.
	// Standard five-field cron expressions and CRON_TZ IANA locations are
	// accepted. Empty means Smart may advance at any time.
	UpgradeWindow string `json:"upgradeWindow,omitempty"`
	// Drain is the natural-drain grace between PAUSE and the first kill sweep.
	Drain metav1.Duration `json:"drain,omitempty"`
	// SoftDrain, when non-zero, is a longer natural-drain grace used for a
	// blue/green host switch (the writer's jump to green and each reader's), so
	// long-running transactions can finish before a kill. Failover keeps using
	// the shorter Drain above. Zero (default) keeps the existing switch behavior.
	SoftDrain metav1.Duration `json:"softDrain,omitempty"`
	// PausePhaseTimeout (T1) bounds the whole pause phase; on expiry the agent
	// forces completion with a bare KILL and reloads.
	PausePhaseTimeout metav1.Duration `json:"pausePhaseTimeout,omitempty"`
	// PodReclaimTimeout (T2) is how long the operator tolerates a
	// non-converging or stuck-paused agent before deleting its Pod.
	PodReclaimTimeout metav1.Duration `json:"podReclaimTimeout,omitempty"`
}

// AgentUpgradePolicy controls how the operator updates the agent image on
// existing PgBouncer deployments when the target image changes.
type AgentUpgradePolicy string

const (
	// AgentUpgradeRollout (default) lets Kubernetes roll every deployment as
	// soon as the target agent image changes.
	AgentUpgradeRollout AgentUpgradePolicy = "Rollout"
	// AgentUpgradeNone never changes an existing deployment's agent image; only
	// newly created deployments get the target image.
	AgentUpgradeNone AgentUpgradePolicy = "None"
	// AgentUpgradeSmart upgrades one deployment at a time in deterministic
	// reader-first order and waits for health and agent convergence between steps.
	AgentUpgradeSmart AgentUpgradePolicy = "Smart"
)

type DiscoverySpec struct {
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	ClusterName string `json:"clusterName,omitempty"`
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	DomainName string `json:"domainName,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port             int32                         `json:"port,omitempty"`
	ClusterEndpoints DiscoveryClusterEndpointsSpec `json:"clusterEndpoints,omitempty"`
	Database         string                        `json:"database,omitempty"`
	// +kubebuilder:default=require
	// +kubebuilder:validation:Enum=disable;allow;prefer;require;verify-ca;verify-full
	SSLMode  string          `json:"sslMode,omitempty"`
	Interval metav1.Duration `json:"interval,omitempty"`
	Timeout  metav1.Duration `json:"timeout,omitempty"`
	// +kubebuilder:validation:Minimum=1
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
}

type DiscoveryClusterEndpointsSpec struct {
	Writer DiscoveryEndpointSpec `json:"writer,omitempty"`
	Reader DiscoveryEndpointSpec `json:"reader,omitempty"`
}

type DiscoveryEndpointSpec struct {
	// +kubebuilder:validation:MinLength=1
	Host string `json:"host,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
}

type MonitorSpec struct {
	Interval          metav1.Duration `json:"interval,omitempty"`
	Timeout           metav1.Duration `json:"timeout,omitempty"`
	FailureThreshold  int32           `json:"failureThreshold,omitempty"`
	RecoveryThreshold int32           `json:"recoveryThreshold,omitempty"`
}

type PgBouncerSpec struct {
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`
	// Config is the writer/reader common PgBouncer config base.
	Config PgBouncerConfigSpec `json:"config,omitempty"`
	// Writer overrides the common config and deployment options for the fixed
	// writer (<cr>-writer).
	Writer WriterOverrideSpec `json:"writer,omitempty"`
	// Reader overrides the common config and deployment options for reader
	// instances, and carries the optional per-reader instanceOverrides.
	Reader ReaderOverrideSpec `json:"reader,omitempty"`
	// AuthFileSecretRef is used only by the legacy (non-fixed-writer) render
	// path; the production fixed-writer path takes the userlist from
	// spec.secrets.user instead. Optional and superseded — do not mark required.
	AuthFileSecretRef corev1.LocalObjectReference `json:"authFileSecretRef,omitempty"`
	// PgBouncerWorkloadSpec is the common Deployment/Pod configuration. Each of
	// writer/reader/reader.instanceOverrides carries the same fields and
	// overrides these per field.
	PgBouncerWorkloadSpec `json:",inline"`
}

// PgBouncerWorkloadSpec is the per-Deployment configuration applied to every
// PgBouncer Pod. It is the common base on spec.pgbouncer and appears again on
// writer/reader/reader.instanceOverrides, where a set field overrides the
// common value: maps (labels/annotations/nodeSelector) merge by key, slices
// (tolerations/sidecars/volumes/...) replace when non-empty, and everything
// else replaces when set (non-nil pointer / non-zero value).
type PgBouncerWorkloadSpec struct {
	// +kubebuilder:validation:Minimum=1
	Replicas *int32 `json:"replicas,omitempty"`
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	TerminationGracePeriodSeconds *int64                            `json:"terminationGracePeriodSeconds,omitempty"`
	Labels                        map[string]string                 `json:"labels,omitempty"`
	Annotations                   map[string]string                 `json:"annotations,omitempty"`
	Resources                     corev1.ResourceRequirements       `json:"resources,omitempty"`
	ServiceAccountName            string                            `json:"serviceAccountName,omitempty"`
	NodeSelector                  map[string]string                 `json:"nodeSelector,omitempty"`
	Affinity                      *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations                   []corev1.Toleration               `json:"tolerations,omitempty"`
	PriorityClassName             string                            `json:"priorityClassName,omitempty"`
	RuntimeClassName              string                            `json:"runtimeClassName,omitempty"`
	PodSecurityContext            *corev1.PodSecurityContext        `json:"podSecurityContext,omitempty"`
	ContainerSecurityContext      *corev1.SecurityContext           `json:"containerSecurityContext,omitempty"`
	LivenessProbe                 *corev1.Probe                     `json:"livenessProbe,omitempty"`
	ReadinessProbe                *corev1.Probe                     `json:"readinessProbe,omitempty"`
	Sidecars                      []corev1.Container                `json:"sidecars,omitempty"`
	Volumes                       []corev1.Volume                   `json:"volumes,omitempty"`
	VolumeMounts                  []corev1.VolumeMount              `json:"volumeMounts,omitempty"`
	ImagePullSecrets              []corev1.LocalObjectReference     `json:"imagePullSecrets,omitempty"`
	TopologySpreadConstraints     []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
}

type PgBouncerConfigSpec struct {
	PgBouncer map[string]string            `json:"pgbouncer,omitempty"`
	Databases map[string]map[string]string `json:"databases,omitempty"`
	Users     map[string]map[string]string `json:"users,omitempty"`
	Peers     map[string]map[string]string `json:"peers,omitempty"`
}

// WriterOverrideSpec overrides the common config and deployment options for the
// fixed writer. The writer is a single <cr>-writer deployment, so it has no
// per-instance overrides.
type WriterOverrideSpec struct {
	Config                PgBouncerConfigSpec `json:"config,omitempty"`
	PgBouncerWorkloadSpec `json:",inline"`
}

// ReaderOverrideSpec overrides the common config and deployment options for
// reader instances. Config/workload apply to every reader; InstanceOverrides
// tune (or disable) individual readers by server_id from
// aurora_replica_status().
type ReaderOverrideSpec struct {
	Config                PgBouncerConfigSpec    `json:"config,omitempty"`
	InstanceOverrides     []InstanceOverrideSpec `json:"instanceOverrides,omitempty"`
	PgBouncerWorkloadSpec `json:",inline"`
}

type InstanceOverrideSpec struct {
	// +kubebuilder:validation:MinLength=1
	Name                  string              `json:"name,omitempty"`
	Enabled               *bool               `json:"enabled,omitempty"`
	Config                PgBouncerConfigSpec `json:"config,omitempty"`
	PgBouncerWorkloadSpec `json:",inline"`
}

type ServicesSpec struct {
	Writer       ServiceRoleSpec        `json:"writer,omitempty"`
	Reader       ReaderServiceSpec      `json:"reader,omitempty"`
	PerInstances PerInstanceServiceSpec `json:"perInstances,omitempty"`
}

type ServiceRoleSpec struct {
	Name        string             `json:"name,omitempty"`
	Type        corev1.ServiceType `json:"type,omitempty"`
	Annotations map[string]string  `json:"annotations,omitempty"`
}

type ReaderServiceSpec struct {
	ServiceRoleSpec `json:",inline"`
}

type PerInstanceServiceSpec struct {
	Type        corev1.ServiceType `json:"type,omitempty"`
	Annotations map[string]string  `json:"annotations,omitempty"`
}

type TopologyPolicySpec struct {
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	RemoveAfterMissingCount int32 `json:"removeAfterMissingCount,omitempty"`
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=1
	RemoveAfterMissingSeconds int32           `json:"removeAfterMissingSeconds,omitempty"`
	RemovedInstanceRetention  metav1.Duration `json:"removedInstanceRetention,omitempty"`
	// RDSMetadata defines how topology scenarios use the assisting RDS API
	// evidence. SQL discovery remains the topology truth.
	RDSMetadata RDSMetadataPolicySpec `json:"rdsMetadata,omitempty"`
}

// RDSMetadataDependencyPolicy controls whether missing RDS evidence may block
// the scenario-specific action. Prefer observes best-effort; Require keeps that
// action closed after its attempt budget is exhausted.
type RDSMetadataDependencyPolicy string

const (
	RDSMetadataPrefer  RDSMetadataDependencyPolicy = "Prefer"
	RDSMetadataRequire RDSMetadataDependencyPolicy = "Require"
)

// RDSMetadataDispatch controls when an asynchronous metadata request is sent.
// Urgent skips the worker coalesce window; it never waits inside reconcile.
type RDSMetadataDispatch string

const (
	RDSMetadataDispatchNone      RDSMetadataDispatch = "None"
	RDSMetadataDispatchPeriodic  RDSMetadataDispatch = "Periodic"
	RDSMetadataDispatchCoalesced RDSMetadataDispatch = "Coalesced"
	RDSMetadataDispatchUrgent    RDSMetadataDispatch = "Urgent"
)

// RDSMetadataScope names the single domain decision that metadata evidence may
// influence. There is deliberately no global reconcile scope.
type RDSMetadataScope string

const (
	RDSMetadataScopeNone                    RDSMetadataScope = "None"
	RDSMetadataScopeFailoverWindowOpen      RDSMetadataScope = "FailoverWindowOpen"
	RDSMetadataScopeReaderIdentityReconcile RDSMetadataScope = "ReaderIdentityReconcile"
	RDSMetadataScopeReaderRemovalDebounce   RDSMetadataScope = "ReaderRemovalDebounce"
	RDSMetadataScopeBlueGreenSource1        RDSMetadataScope = "BlueGreenSource1Evidence"
	RDSMetadataScopeBlueGreenBackendJump    RDSMetadataScope = "BlueGreenBackendJump"
	RDSMetadataScopeBlueGreenWindowExtend   RDSMetadataScope = "BlueGreenWindowExtension"
	RDSMetadataScopeReaderPlacement         RDSMetadataScope = "ReaderPlacement"
	RDSMetadataScopeReaderWorkloadAdmission RDSMetadataScope = "ReaderWorkloadAdmission"
)

// RDSMetadataPolicySpec holds the global posture and the scenarios that need a
// stricter budget or exhausted action.
type RDSMetadataPolicySpec struct {
	// +kubebuilder:default=Prefer
	// +kubebuilder:validation:Enum=Prefer;Require
	DefaultPolicy RDSMetadataDependencyPolicy `json:"defaultPolicy,omitempty"`
	// ReaderReappearance reconciles the physical identity behind a rediscovered
	// reader name. Traffic remains governed by monitor health and all-Pod
	// readiness, independently of this evidence budget.
	ReaderReappearance RDSMetadataScenarioPolicySpec `json:"readerReappearance,omitempty"`
	// BlueGreenSource1 requests one control-plane observation after source 1
	// opens the suspicion window. It never blocks source 1 condition 3.
	BlueGreenSource1 RDSMetadataScenarioPolicySpec `json:"blueGreenSource1,omitempty"`
}

type RDSMetadataScenarioPolicySpec struct {
	// +kubebuilder:validation:Enum=Prefer;Require
	Policy RDSMetadataDependencyPolicy `json:"policy,omitempty"`
	// MaxWait bounds the active refresh attempt budget. Require may hold only the
	// scenario's named scope; the rest of reconcile continues.
	MaxWait metav1.Duration `json:"maxWait,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxAttempts int32 `json:"maxAttempts,omitempty"`
}

type RDSMetadataGateScenario string

const (
	RDSMetadataGateReaderReappearance RDSMetadataGateScenario = "ReaderReappearance"
	RDSMetadataGateBlueGreenSource1   RDSMetadataGateScenario = "BlueGreenSource1"
)

type RDSMetadataGatePhase string

const (
	RDSMetadataGatePending   RDSMetadataGatePhase = "Pending"
	RDSMetadataGateWaiting   RDSMetadataGatePhase = "Waiting"
	RDSMetadataGateSatisfied RDSMetadataGatePhase = "Satisfied"
	RDSMetadataGateExhausted RDSMetadataGatePhase = "Exhausted"
)

type RDSMetadataIdentityResult string

const (
	RDSMetadataIdentitySame        RDSMetadataIdentityResult = "Same"
	RDSMetadataIdentityReplacement RDSMetadataIdentityResult = "Replacement"
)

type PgBouncerAuroraStatus struct {
	ObservedGeneration           int64                    `json:"observedGeneration,omitempty"`
	TopologyHash                 string                   `json:"topologyHash,omitempty"`
	MembershipHash               string                   `json:"membershipHash,omitempty"`
	OperatorClaim                OperatorClaimStatus      `json:"operatorClaim,omitempty"`
	ConsecutiveDiscoveryFailures int32                    `json:"consecutiveDiscoveryFailures,omitempty"`
	LastDiscoveryTime            *metav1.Time             `json:"lastDiscoveryTime,omitempty"`
	LastMonitorTime              *metav1.Time             `json:"lastMonitorTime,omitempty"`
	LastAppliedTime              *metav1.Time             `json:"lastAppliedTime,omitempty"`
	LastKnownTopology            TopologyStatus           `json:"lastKnownTopology,omitempty"`
	LastAppliedMembership        MembershipStatus         `json:"lastAppliedMembership,omitempty"`
	FailoverWindow               FailoverWindowStatus     `json:"failoverWindow,omitempty"`
	BlueGreenWindow              BlueGreenWindowStatus    `json:"blueGreenWindow,omitempty"`
	RDSMetadataGates             []RDSMetadataGateStatus  `json:"rdsMetadataGates,omitempty"`
	AgentCompatibility           AgentCompatibilityStatus `json:"agentCompatibility,omitempty"`
	AgentUpgrade                 AgentUpgradeStatus       `json:"agentUpgrade,omitempty"`
	ServiceSummary               ServiceSummaryStatus     `json:"serviceSummary,omitempty"`
	MissingInstances             []MissingInstanceStatus  `json:"missingInstances,omitempty"`
	RetiredReaderResources       []RetiredReaderStatus    `json:"retiredReaderResources,omitempty"`
	Instances                    []InstanceStatus         `json:"instances,omitempty"`
	Conditions                   []metav1.Condition       `json:"conditions,omitempty"`
}

// RDSMetadataGateStatus makes each bounded RDS evidence attempt observable and
// stable across reconciles and operator restarts.
type RDSMetadataGateStatus struct {
	Scenario              RDSMetadataGateScenario     `json:"scenario,omitempty"`
	Target                string                      `json:"target,omitempty"`
	TriggerId             string                      `json:"triggerId,omitempty"`
	Policy                RDSMetadataDependencyPolicy `json:"policy,omitempty"`
	Dispatch              RDSMetadataDispatch         `json:"dispatch,omitempty"`
	Scope                 RDSMetadataScope            `json:"scope,omitempty"`
	MaxWait               metav1.Duration             `json:"maxWait,omitempty"`
	MaxAttempts           int32                       `json:"maxAttempts,omitempty"`
	Phase                 RDSMetadataGatePhase        `json:"phase,omitempty"`
	PreviousDbiResourceId string                      `json:"previousDbiResourceId,omitempty"`
	ObservedDbiResourceId string                      `json:"observedDbiResourceId,omitempty"`
	IdentityResult        RDSMetadataIdentityResult   `json:"identityResult,omitempty"`
	EvidenceRefreshedAt   *metav1.Time                `json:"evidenceRefreshedAt,omitempty"`
	StartedAt             *metav1.Time                `json:"startedAt,omitempty"`
	Deadline              *metav1.Time                `json:"deadline,omitempty"`
	Attempts              int32                       `json:"attempts,omitempty"`
	LastRequestId         string                      `json:"lastRequestId,omitempty"`
	LastAttemptAt         *metav1.Time                `json:"lastAttemptAt,omitempty"`
	LastCompletedAt       *metav1.Time                `json:"lastCompletedAt,omitempty"`
	EnqueueFailures       int32                       `json:"enqueueFailures,omitempty"`
	LastEnqueueFailureAt  *metav1.Time                `json:"lastEnqueueFailureAt,omitempty"`
	LastOutcome           string                      `json:"lastOutcome,omitempty"`
	Message               string                      `json:"message,omitempty"`
}

// AgentCompatibilityPhase is the operator's current judgment of the agent
// wire contract. Only Mismatch and ServingUnknown freeze normal CR mutation:
// PendingAck is the expected transition state of a rollout the operator
// itself started, and retired or deleting Pods can never serve traffic.
type AgentCompatibilityPhase string

const (
	AgentCompatibilityPhaseBootstrap  AgentCompatibilityPhase = "Bootstrap"
	AgentCompatibilityPhaseCompatible AgentCompatibilityPhase = "Compatible"
	// AgentCompatibilityPhaseUnknown is retained for status objects written
	// before lifecycle-aware classification; current decisions produce
	// PendingAck or ServingUnknown instead.
	AgentCompatibilityPhaseUnknown AgentCompatibilityPhase = "Unknown"
	// AgentCompatibilityPhasePendingAck marks new Pods of an in-progress
	// rollout that have not posted their first ack yet. Scoped: only their
	// own Deployment's promotion waits; normal CR mutation continues.
	AgentCompatibilityPhasePendingAck AgentCompatibilityPhase = "PendingAck"
	// AgentCompatibilityPhaseServingUnknown marks a Pod that is routable
	// (live traffic=true) without any ack — the operator cannot guarantee
	// control over a serving backend, so mutation freezes.
	AgentCompatibilityPhaseServingUnknown AgentCompatibilityPhase = "ServingUnknown"
	AgentCompatibilityPhaseMismatch       AgentCompatibilityPhase = "Mismatch"
)

// AgentContractPodStatus identifies an agent Pod whose reported contract does
// not exactly match the operator contract.
type AgentContractPodStatus struct {
	Pod                      string `json:"pod,omitempty"`
	Instance                 string `json:"instance,omitempty"`
	SupportedContractVersion int32  `json:"supportedContractVersion,omitempty"`
}

// AgentCompatibilityStatus is separate from rollout progress: compatibility
// protects every operator mutation, while AgentUpgradeStatus only describes
// how a configured policy remediates an image/configuration change.
type AgentCompatibilityStatus struct {
	// +kubebuilder:validation:Enum=Bootstrap;Compatible;Unknown;PendingAck;ServingUnknown;Mismatch
	Phase                   AgentCompatibilityPhase  `json:"phase,omitempty"`
	OperatorContractVersion int32                    `json:"operatorContractVersion,omitempty"`
	ObservedPods            int32                    `json:"observedPods,omitempty"`
	AcknowledgedPods        int32                    `json:"acknowledgedPods,omitempty"`
	IncompatiblePods        []AgentContractPodStatus `json:"incompatiblePods,omitempty"`
	UnacknowledgedPods      []string                 `json:"unacknowledgedPods,omitempty"`
	Message                 string                   `json:"message,omitempty"`
}

type AgentUpgradePhase string

const (
	AgentUpgradePhaseNone                  AgentUpgradePhase = "None"
	AgentUpgradePhaseRollout               AgentUpgradePhase = "Rollout"
	AgentUpgradePhasePending               AgentUpgradePhase = "Pending"
	AgentUpgradePhaseUpgrading             AgentUpgradePhase = "Upgrading"
	AgentUpgradePhaseWaitingForConvergence AgentUpgradePhase = "WaitingForConvergence"
	AgentUpgradePhaseWaitingForWindow      AgentUpgradePhase = "WaitingForWindow"
	AgentUpgradePhaseWaitingForTopology    AgentUpgradePhase = "WaitingForTopology"
	AgentUpgradePhaseComplete              AgentUpgradePhase = "Complete"
	AgentUpgradePhaseInvalidWindow         AgentUpgradePhase = "InvalidWindow"
)

// AgentUpgradeStatus exposes rollout progress rebuilt only by the startup or
// scheduled upgrade runner. Topology reconciles retain this projection.
type AgentUpgradeStatus struct {
	Policy      AgentUpgradePolicy `json:"policy,omitempty"`
	TargetImage string             `json:"targetImage,omitempty"`
	// +kubebuilder:validation:Enum=None;Rollout;Pending;Upgrading;WaitingForConvergence;WaitingForWindow;WaitingForTopology;Complete;InvalidWindow
	Phase                AgentUpgradePhase `json:"phase,omitempty"`
	CurrentDeployment    string            `json:"currentDeployment,omitempty"`
	PendingDeployments   []string          `json:"pendingDeployments,omitempty"`
	CompletedDeployments []string          `json:"completedDeployments,omitempty"`
	WindowOpen           bool              `json:"windowOpen,omitempty"`
	NextWindowTime       *metav1.Time      `json:"nextWindowTime,omitempty"`
	Message              string            `json:"message,omitempty"`
}

// RetiredReaderStatus records a per-instance reader workload that belongs to
// an Aurora instance now serving the fixed writer role. It is retained out of
// Service traffic until the configured cleanup window expires.
type RetiredReaderStatus struct {
	InstanceName string       `json:"instanceName,omitempty"`
	RetiredAt    *metav1.Time `json:"retiredAt,omitempty"`
}

type OperatorClaimStatus struct {
	OperatorID    string       `json:"operatorId,omitempty"`
	LeaseName     string       `json:"leaseName,omitempty"`
	LastClaimTime *metav1.Time `json:"lastClaimTime,omitempty"`
}

type TopologyStatus struct {
	Instances []InstanceTopologyStatus `json:"instances,omitempty"`
}

type InstanceTopologyStatus struct {
	InstanceName     string `json:"instanceName,omitempty"`
	Endpoint         string `json:"endpoint,omitempty"`
	Port             int32  `json:"port,omitempty"`
	Role             Role   `json:"role,omitempty"`
	AvailabilityZone string `json:"availabilityZone,omitempty"`
	DbiResourceId    string `json:"dbiResourceId,omitempty"`
}

type MembershipStatus struct {
	Writer []string `json:"writer,omitempty"`
	Reader []string `json:"reader,omitempty"`
}

type FailoverWindowStatus struct {
	OldWriter string       `json:"oldWriter,omitempty"`
	NewWriter string       `json:"newWriter,omitempty"`
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	ExpiresAt *metav1.Time `json:"expiresAt,omitempty"`
}

// BlueGreenWindowStatus marks the special-handling window of a confirmed
// blue/green switchover. While it is open the failover window must not open:
// one topology disturbance is handled by exactly one scenario.
type BlueGreenWindowStatus struct {
	Reason    string       `json:"reason,omitempty"`
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	ExpiresAt *metav1.Time `json:"expiresAt,omitempty"`
	// CommittedPhysicalTarget is the role-aware green member identity after the
	// switch has published a green coordinate. It survives a transient
	// canonical-DNS observation so control cannot forget the green ridge.
	CommittedPhysicalTarget string `json:"committedPhysicalTarget,omitempty"`
	CommittedCoordinate     string `json:"committedCoordinate,omitempty"`
	CommittedCoordinateKind string `json:"committedCoordinateKind,omitempty"`
	// Suspected marks the early-opened suspicion phase: source 1 condition 1
	// (blue writer write-locked) opened the window before the switch is
	// confirmed. While suspected the settle logic is skipped (nothing has moved
	// to green yet) and the green config is only staged, not activated. A
	// confirming signal clears this and the window becomes a normal switch
	// window; expiry closes it and reverts the staging.
	Suspected bool `json:"suspected,omitempty"`
	// SettledTicks counts consecutive reconcile passes in which the settle
	// conditions held (canonical-only roster, every deployment back on its
	// canonical endpoint). The window closes once the required streak is
	// reached; any unsettled pass resets it. Kept in status so a restarted
	// operator continues the same count.
	SettledTicks int32 `json:"settledTicks,omitempty"`
}

const MissingInstanceReasonRDSDeleting = "rds-deleting"

type MissingInstanceStatus struct {
	InstanceName     string       `json:"instanceName,omitempty"`
	Endpoint         string       `json:"endpoint,omitempty"`
	Port             int32        `json:"port,omitempty"`
	Role             Role         `json:"role,omitempty"`
	AvailabilityZone string       `json:"availabilityZone,omitempty"`
	DbiResourceId    string       `json:"dbiResourceId,omitempty"`
	ReplacementToken string       `json:"replacementToken,omitempty"`
	Reason           string       `json:"reason,omitempty"`
	MissingCount     int32        `json:"missingCount,omitempty"`
	FirstMissingTime *metav1.Time `json:"firstMissingTime,omitempty"`
	LastMissingTime  *metav1.Time `json:"lastMissingTime,omitempty"`
}

type ServiceSummaryStatus struct {
	Writer RoleServiceSummaryStatus `json:"writer,omitempty"`
	Reader RoleServiceSummaryStatus `json:"reader,omitempty"`
}

type RoleServiceSummaryStatus struct {
	ServiceName        string `json:"serviceName,omitempty"`
	DesiredRole        Role   `json:"desiredRole,omitempty"`
	TotalCandidates    int32  `json:"totalCandidates,omitempty"`
	Healthy            int32  `json:"healthy,omitempty"`
	Unhealthy          int32  `json:"unhealthy,omitempty"`
	Members            int32  `json:"members,omitempty"`
	ReadyMembers       int32  `json:"readyMembers,omitempty"`
	FallbackFromWriter bool   `json:"fallbackFromWriter,omitempty"`
}

type InstanceStatus struct {
	InstanceName         string `json:"instanceName,omitempty"`
	Endpoint             string `json:"endpoint,omitempty"`
	Port                 int32  `json:"port,omitempty"`
	Role                 Role   `json:"role,omitempty"`
	AvailabilityZone     string `json:"availabilityZone,omitempty"`
	DbiResourceId        string `json:"dbiResourceId,omitempty"`
	ReplacementToken     string `json:"replacementToken,omitempty"`
	Disabled             bool   `json:"disabled,omitempty"`
	Healthy              bool   `json:"healthy,omitempty"`
	ReadOnly             bool   `json:"readOnly,omitempty"`
	ReadOnlyKnown        bool   `json:"readOnlyKnown,omitempty"`
	DesiredReplicas      int32  `json:"desiredReplicas,omitempty"`
	ReadyReplicas        int32  `json:"readyReplicas,omitempty"`
	ConsecutiveFailures  int32  `json:"consecutiveFailures,omitempty"`
	ConsecutiveSuccesses int32  `json:"consecutiveSuccesses,omitempty"`
	FailureKind          string `json:"failureKind,omitempty"`
	Reason               string `json:"reason,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
type PgBouncerAurora struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PgBouncerAuroraSpec   `json:"spec,omitempty"`
	Status PgBouncerAuroraStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type PgBouncerAuroraList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PgBouncerAurora `json:"items"`
}

func (in *PgBouncerAurora) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *PgBouncerAuroraList) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *PgBouncerAurora) DeepCopy() *PgBouncerAurora {
	if in == nil {
		return nil
	}
	out := new(PgBouncerAurora)
	*out = *in
	out.ObjectMeta = *in.ObjectMeta.DeepCopy()
	out.Spec = deepCopySpec(in.Spec)
	out.Status = deepCopyStatus(in.Status)
	return out
}

func (in *PgBouncerAuroraList) DeepCopy() *PgBouncerAuroraList {
	if in == nil {
		return nil
	}
	out := new(PgBouncerAuroraList)
	*out = *in
	out.ListMeta = *in.ListMeta.DeepCopy()
	if in.Items != nil {
		out.Items = make([]PgBouncerAurora, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return out
}

func deepCopySpec(in PgBouncerAuroraSpec) PgBouncerAuroraSpec {
	out := in
	out.PgBouncer.Config = deepCopyPgBouncerConfigSpec(in.PgBouncer.Config)
	out.PgBouncer.PgBouncerWorkloadSpec = deepCopyWorkload(in.PgBouncer.PgBouncerWorkloadSpec)
	out.PgBouncer.Writer.Config = deepCopyPgBouncerConfigSpec(in.PgBouncer.Writer.Config)
	out.PgBouncer.Writer.PgBouncerWorkloadSpec = deepCopyWorkload(in.PgBouncer.Writer.PgBouncerWorkloadSpec)
	out.PgBouncer.Reader.Config = deepCopyPgBouncerConfigSpec(in.PgBouncer.Reader.Config)
	out.PgBouncer.Reader.PgBouncerWorkloadSpec = deepCopyWorkload(in.PgBouncer.Reader.PgBouncerWorkloadSpec)
	if in.PgBouncer.Reader.InstanceOverrides != nil {
		out.PgBouncer.Reader.InstanceOverrides = make([]InstanceOverrideSpec, len(in.PgBouncer.Reader.InstanceOverrides))
		for i := range in.PgBouncer.Reader.InstanceOverrides {
			src := in.PgBouncer.Reader.InstanceOverrides[i]
			dst := src
			if src.Enabled != nil {
				dst.Enabled = new(bool)
				*dst.Enabled = *src.Enabled
			}
			dst.Config = deepCopyPgBouncerConfigSpec(src.Config)
			dst.PgBouncerWorkloadSpec = deepCopyWorkload(src.PgBouncerWorkloadSpec)
			out.PgBouncer.Reader.InstanceOverrides[i] = dst
		}
	}
	out.Services.Writer.Annotations = cloneStringMap(in.Services.Writer.Annotations)
	out.Services.Reader.Annotations = cloneStringMap(in.Services.Reader.Annotations)
	out.Services.PerInstances.Annotations = cloneStringMap(in.Services.PerInstances.Annotations)
	return out
}

func deepCopyWorkload(in PgBouncerWorkloadSpec) PgBouncerWorkloadSpec {
	out := in
	if in.Replicas != nil {
		out.Replicas = new(int32)
		*out.Replicas = *in.Replicas
	}
	out.TerminationGracePeriodSeconds = cloneInt64Ptr(in.TerminationGracePeriodSeconds)
	out.Resources = *in.Resources.DeepCopy()
	out.Labels = cloneStringMap(in.Labels)
	out.Annotations = cloneStringMap(in.Annotations)
	out.NodeSelector = cloneStringMap(in.NodeSelector)
	if in.Affinity != nil {
		out.Affinity = in.Affinity.DeepCopy()
	}
	if in.Tolerations != nil {
		out.Tolerations = make([]corev1.Toleration, len(in.Tolerations))
		for i := range in.Tolerations {
			out.Tolerations[i] = *in.Tolerations[i].DeepCopy()
		}
	}
	if in.PodSecurityContext != nil {
		out.PodSecurityContext = in.PodSecurityContext.DeepCopy()
	}
	if in.ContainerSecurityContext != nil {
		out.ContainerSecurityContext = in.ContainerSecurityContext.DeepCopy()
	}
	if in.LivenessProbe != nil {
		out.LivenessProbe = in.LivenessProbe.DeepCopy()
	}
	if in.ReadinessProbe != nil {
		out.ReadinessProbe = in.ReadinessProbe.DeepCopy()
	}
	if in.Sidecars != nil {
		out.Sidecars = make([]corev1.Container, len(in.Sidecars))
		for i := range in.Sidecars {
			out.Sidecars[i] = *in.Sidecars[i].DeepCopy()
		}
	}
	if in.Volumes != nil {
		out.Volumes = make([]corev1.Volume, len(in.Volumes))
		for i := range in.Volumes {
			out.Volumes[i] = *in.Volumes[i].DeepCopy()
		}
	}
	if in.VolumeMounts != nil {
		out.VolumeMounts = make([]corev1.VolumeMount, len(in.VolumeMounts))
		for i := range in.VolumeMounts {
			out.VolumeMounts[i] = *in.VolumeMounts[i].DeepCopy()
		}
	}
	if in.ImagePullSecrets != nil {
		out.ImagePullSecrets = make([]corev1.LocalObjectReference, len(in.ImagePullSecrets))
		copy(out.ImagePullSecrets, in.ImagePullSecrets)
	}
	if in.TopologySpreadConstraints != nil {
		out.TopologySpreadConstraints = make([]corev1.TopologySpreadConstraint, len(in.TopologySpreadConstraints))
		for i := range in.TopologySpreadConstraints {
			out.TopologySpreadConstraints[i] = *in.TopologySpreadConstraints[i].DeepCopy()
		}
	}
	return out
}

func deepCopyPgBouncerConfigSpec(in PgBouncerConfigSpec) PgBouncerConfigSpec {
	out := in
	out.PgBouncer = cloneStringMap(in.PgBouncer)
	out.Databases = cloneStringMapMap(in.Databases)
	out.Users = cloneStringMapMap(in.Users)
	out.Peers = cloneStringMapMap(in.Peers)
	return out
}

func deepCopyStatus(in PgBouncerAuroraStatus) PgBouncerAuroraStatus {
	out := in
	if in.OperatorClaim.LastClaimTime != nil {
		out.OperatorClaim.LastClaimTime = in.OperatorClaim.LastClaimTime.DeepCopy()
	}
	if in.LastDiscoveryTime != nil {
		out.LastDiscoveryTime = in.LastDiscoveryTime.DeepCopy()
	}
	if in.LastMonitorTime != nil {
		out.LastMonitorTime = in.LastMonitorTime.DeepCopy()
	}
	if in.LastAppliedTime != nil {
		out.LastAppliedTime = in.LastAppliedTime.DeepCopy()
	}
	out.LastKnownTopology.Instances = cloneTopologyStatuses(in.LastKnownTopology.Instances)
	out.LastAppliedMembership.Writer = cloneStringSlice(in.LastAppliedMembership.Writer)
	out.LastAppliedMembership.Reader = cloneStringSlice(in.LastAppliedMembership.Reader)
	out.FailoverWindow = cloneFailoverWindowStatus(in.FailoverWindow)
	out.BlueGreenWindow = cloneBlueGreenWindowStatus(in.BlueGreenWindow)
	out.RDSMetadataGates = cloneRDSMetadataGateStatuses(in.RDSMetadataGates)
	out.AgentCompatibility = cloneAgentCompatibilityStatus(in.AgentCompatibility)
	out.AgentUpgrade = cloneAgentUpgradeStatus(in.AgentUpgrade)
	out.MissingInstances = cloneMissingInstanceStatuses(in.MissingInstances)
	out.RetiredReaderResources = cloneRetiredReaderStatuses(in.RetiredReaderResources)
	out.Instances = cloneInstanceStatuses(in.Instances)
	out.Conditions = cloneConditions(in.Conditions)
	return out
}

func cloneRDSMetadataGateStatuses(in []RDSMetadataGateStatus) []RDSMetadataGateStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]RDSMetadataGateStatus, len(in))
	for i := range in {
		out[i] = in[i]
		if in[i].StartedAt != nil {
			out[i].StartedAt = in[i].StartedAt.DeepCopy()
		}
		if in[i].EvidenceRefreshedAt != nil {
			out[i].EvidenceRefreshedAt = in[i].EvidenceRefreshedAt.DeepCopy()
		}
		if in[i].Deadline != nil {
			out[i].Deadline = in[i].Deadline.DeepCopy()
		}
		if in[i].LastAttemptAt != nil {
			out[i].LastAttemptAt = in[i].LastAttemptAt.DeepCopy()
		}
		if in[i].LastCompletedAt != nil {
			out[i].LastCompletedAt = in[i].LastCompletedAt.DeepCopy()
		}
		if in[i].LastEnqueueFailureAt != nil {
			out[i].LastEnqueueFailureAt = in[i].LastEnqueueFailureAt.DeepCopy()
		}
	}
	return out
}

func cloneAgentCompatibilityStatus(in AgentCompatibilityStatus) AgentCompatibilityStatus {
	out := in
	if in.IncompatiblePods != nil {
		out.IncompatiblePods = make([]AgentContractPodStatus, len(in.IncompatiblePods))
		copy(out.IncompatiblePods, in.IncompatiblePods)
	}
	out.UnacknowledgedPods = cloneStringSlice(in.UnacknowledgedPods)
	return out
}

func cloneAgentUpgradeStatus(in AgentUpgradeStatus) AgentUpgradeStatus {
	out := in
	out.PendingDeployments = cloneStringSlice(in.PendingDeployments)
	out.CompletedDeployments = cloneStringSlice(in.CompletedDeployments)
	if in.NextWindowTime != nil {
		out.NextWindowTime = in.NextWindowTime.DeepCopy()
	}
	return out
}

func cloneRetiredReaderStatuses(in []RetiredReaderStatus) []RetiredReaderStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]RetiredReaderStatus, len(in))
	for i := range in {
		out[i] = in[i]
		if in[i].RetiredAt != nil {
			out[i].RetiredAt = in[i].RetiredAt.DeepCopy()
		}
	}
	return out
}

func cloneFailoverWindowStatus(in FailoverWindowStatus) FailoverWindowStatus {
	out := in
	if in.StartedAt != nil {
		out.StartedAt = in.StartedAt.DeepCopy()
	}
	if in.ExpiresAt != nil {
		out.ExpiresAt = in.ExpiresAt.DeepCopy()
	}
	return out
}

func cloneBlueGreenWindowStatus(in BlueGreenWindowStatus) BlueGreenWindowStatus {
	out := in
	if in.StartedAt != nil {
		out.StartedAt = in.StartedAt.DeepCopy()
	}
	if in.ExpiresAt != nil {
		out.ExpiresAt = in.ExpiresAt.DeepCopy()
	}
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneStringMapMap(in map[string]map[string]string) map[string]map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]map[string]string, len(in))
	for key, value := range in {
		out[key] = cloneStringMap(value)
	}
	return out
}

func cloneStringSlice(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cloneInt64Ptr(in *int64) *int64 {
	if in == nil {
		return nil
	}
	out := new(int64)
	*out = *in
	return out
}

func cloneTopologyStatuses(in []InstanceTopologyStatus) []InstanceTopologyStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]InstanceTopologyStatus, len(in))
	copy(out, in)
	return out
}

func cloneInstanceStatuses(in []InstanceStatus) []InstanceStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]InstanceStatus, len(in))
	copy(out, in)
	return out
}

func cloneMissingInstanceStatuses(in []MissingInstanceStatus) []MissingInstanceStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]MissingInstanceStatus, len(in))
	for i := range in {
		out[i] = in[i]
		if in[i].FirstMissingTime != nil {
			out[i].FirstMissingTime = in[i].FirstMissingTime.DeepCopy()
		}
		if in[i].LastMissingTime != nil {
			out[i].LastMissingTime = in[i].LastMissingTime.DeepCopy()
		}
	}
	return out
}

func cloneConditions(in []metav1.Condition) []metav1.Condition {
	if len(in) == 0 {
		return nil
	}
	out := make([]metav1.Condition, len(in))
	copy(out, in)
	return out
}
