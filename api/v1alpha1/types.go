// CRD types: PgBouncerAurora spec and status. Status is a projection: every
// phase written here must be recomputable from durable facts.
// +groupName=pgbouncer-aurora.io
// +versionName=v1alpha1
package v1alpha1

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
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
// +kubebuilder:resource:shortName=pgba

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

// PgBouncerAuroraSpec is the desired state. Cadences,
// timeouts, and debounce thresholds that apply to every CR alike are
// operator flags, not CR fields — the spec keeps only what genuinely
// differs per cluster.
type PgBouncerAuroraSpec struct {
	Secrets        SecretsSpec        `json:"secrets"`
	Discovery      DiscoverySpec      `json:"discovery"`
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
	// ClusterName is both the Aurora DB cluster identifier used by the RDS
	// API and the first DNS label of its cluster endpoints.
	// +kubebuilder:validation:MinLength=1
	ClusterName string `json:"clusterName"`
	// EndpointDomain is the Aurora endpoint suffix without the cluster
	// prefix, for example "abcdefghijk.ap-northeast-2.rds.amazonaws.com".
	// The operator composes writer, reader, and instance endpoint names from
	// this stable suffix instead of accepting independently drifting URLs.
	// +kubebuilder:validation:MinLength=1
	EndpointDomain string `json:"endpointDomain"`
	Port           int32  `json:"port,omitempty"`
	Database       string `json:"database,omitempty"`
	SSLMode        string `json:"sslMode,omitempty"`
}

// AgentSpec configures the config-agent and its upgrade policy.
type AgentSpec struct {
	Image string `json:"image,omitempty"`
	// ImagePullPolicy applies to both operator-owned agent containers. The
	// init and running containers are an implementation detail, not separate
	// user workloads.
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// Resources applies to both operator-owned agent containers.
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// LogFormat controls both agent-init and sidecar output. Plain is the
	// human-facing single-line format; json emits one structured object.
	// +kubebuilder:default=plain
	// +kubebuilder:validation:Enum=plain;json
	LogFormat AgentLogFormat `json:"logFormat,omitempty"`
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

// AgentLogFormat is the public agent process log format.
type AgentLogFormat string

const (
	AgentLogFormatPlain AgentLogFormat = "plain"
	AgentLogFormatJSON  AgentLogFormat = "json"
)

// AgentUpgradePolicy controls how an authorized agent-image campaign changes
// the two fixed Deployments. The authorization itself is a runtime trigger
// (startup once or cron occurrence), never a topology event.
type AgentUpgradePolicy string

const (
	AgentUpgradeNone    AgentUpgradePolicy = "None"
	AgentUpgradeRollout AgentUpgradePolicy = "Rollout"
	AgentUpgradeSmart   AgentUpgradePolicy = "Smart"
)

// PgBouncerSpec is the common PgBouncer Deployment config with per-role
// overrides. Workload fields are inline so the public CR matches Kubernetes'
// usual flat Deployment template shape. The merge order is common ->
// writer/reader.
type PgBouncerSpec struct {
	Image        string              `json:"image"`
	Config       PgBouncerConfigSpec `json:"config,omitempty"`
	WorkloadSpec `json:",inline"`
	Writer       RoleOverrideSpec `json:"writer,omitempty"`
	Reader       RoleOverrideSpec `json:"reader,omitempty"`
}

// PgBouncerConfigSpec is the structured pgbouncer configuration.
type PgBouncerConfigSpec struct {
	// PgBouncer is the [pgbouncer] section.
	PgBouncer map[string]string `json:"pgbouncer,omitempty"`
	// Databases is the [databases] section keyed by database entry name.
	Databases map[string]map[string]string `json:"databases,omitempty"`
	// Users is the optional [users] section keyed by user name.
	Users map[string]map[string]string `json:"users,omitempty"`
	// Peers is the optional [peers] section keyed by peer ID.
	Peers map[string]map[string]string `json:"peers,omitempty"`
}

// ConfigForRole returns the common config overlaid by one fixed role's
// override. It is a value-only helper shared by control's desired payload and
// apply's Service target-port rendering, so the two cannot drift.
func (in PgBouncerSpec) ConfigForRole(role string) PgBouncerConfigSpec {
	override := in.Writer.Config
	if role == "reader" {
		override = in.Reader.Config
	}
	return PgBouncerConfigSpec{
		PgBouncer: mergeConfigMap(in.Config.PgBouncer, override.PgBouncer),
		Databases: mergeConfigSection(in.Config.Databases, override.Databases),
		Users:     mergeConfigSection(in.Config.Users, override.Users),
		Peers:     mergeConfigSection(in.Config.Peers, override.Peers),
	}
}

func mergeConfigMap(common, override map[string]string) map[string]string {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(common)+len(override))
	for key, value := range common {
		out[key] = value
	}
	for key, value := range override {
		out[key] = value
	}
	return out
}

func mergeConfigSection(common, override map[string]map[string]string) map[string]map[string]string {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]map[string]string, len(common)+len(override))
	for name, options := range common {
		out[name] = mergeConfigMap(options, nil)
	}
	for name, options := range override {
		out[name] = mergeConfigMap(out[name], options)
	}
	return out
}

// RoleOverrideSpec contains only fields that commonly need to differ between
// the fixed writer and reader Deployments. The complete workload surface stays
// on PgBouncerSpec so Kubernetes' large Pod schema is emitted only once in the
// CRD.
type RoleOverrideSpec struct {
	Config PgBouncerConfigSpec `json:"config,omitempty"`

	Replicas           *int32               `json:"replicas,omitempty"`
	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	PodMetadata        TemplateMetadataSpec `json:"podMetadata,omitempty"`

	NodeSelector              map[string]string                 `json:"nodeSelector,omitempty"`
	Affinity                  *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations               []corev1.Toleration               `json:"tolerations,omitempty"`
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	Resources                 corev1.ResourceRequirements       `json:"resources,omitempty"`
	PodDisruptionBudget       *PodDisruptionBudgetSpec          `json:"podDisruptionBudget,omitempty"`
}

// WorkloadSpec is the complete safe Deployment and Pod template surface shared
// by both roles. It is embedded inline in PgBouncerSpec, so it never creates a
// public "workload" JSON level. RoleOverrideSpec intentionally exposes only
// the small subset that reasonably differs by role. The operator always owns
// the selector, role labels, restart policy,
// PgBouncer/agent containers, agent environment, and the config/secret/socket
// volumes. Common and role fields merge as documented in apply: metadata and
// node selector maps merge by key, while resources and ordered placement lists
// replace when a role value is present.
type WorkloadSpec struct {
	// Replicas defaults to one when neither the common nor role field is set.
	Replicas *int32 `json:"replicas,omitempty"`

	DeploymentMetadata TemplateMetadataSpec `json:"deploymentMetadata,omitempty"`
	PodMetadata        TemplateMetadataSpec `json:"podMetadata,omitempty"`

	// Strategy accepts only RollingUpdate. Recreate is rejected because it
	// breaks the fixed data plane and agent convergence guarantee.
	Strategy                *appsv1.DeploymentStrategy `json:"strategy,omitempty"`
	MinReadySeconds         *int32                     `json:"minReadySeconds,omitempty"`
	RevisionHistoryLimit    *int32                     `json:"revisionHistoryLimit,omitempty"`
	ProgressDeadlineSeconds *int32                     `json:"progressDeadlineSeconds,omitempty"`

	TerminationGracePeriodSeconds *int64                            `json:"terminationGracePeriodSeconds,omitempty"`
	ServiceAccountName            string                            `json:"serviceAccountName,omitempty"`
	ImagePullSecrets              []corev1.LocalObjectReference     `json:"imagePullSecrets,omitempty"`
	NodeSelector                  map[string]string                 `json:"nodeSelector,omitempty"`
	Affinity                      *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations                   []corev1.Toleration               `json:"tolerations,omitempty"`
	TopologySpreadConstraints     []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	PriorityClassName             string                            `json:"priorityClassName,omitempty"`
	PreemptionPolicy              *corev1.PreemptionPolicy          `json:"preemptionPolicy,omitempty"`
	RuntimeClassName              *string                           `json:"runtimeClassName,omitempty"`
	SchedulerName                 string                            `json:"schedulerName,omitempty"`
	HostAliases                   []corev1.HostAlias                `json:"hostAliases,omitempty"`
	DNSPolicy                     corev1.DNSPolicy                  `json:"dnsPolicy,omitempty"`
	DNSConfig                     *corev1.PodDNSConfig              `json:"dnsConfig,omitempty"`
	Hostname                      string                            `json:"hostname,omitempty"`
	Subdomain                     string                            `json:"subdomain,omitempty"`
	ReadinessGates                []corev1.PodReadinessGate         `json:"readinessGates,omitempty"`
	EnableServiceLinks            *bool                             `json:"enableServiceLinks,omitempty"`
	PodSecurityContext            *corev1.PodSecurityContext        `json:"podSecurityContext,omitempty"`

	// The following standard container fields apply to the operator-owned
	// PgBouncer container. Its image and required config/socket mounts remain
	// operator-owned.
	ImagePullPolicy          corev1.PullPolicy           `json:"imagePullPolicy,omitempty"`
	Command                  []string                    `json:"command,omitempty"`
	Args                     []string                    `json:"args,omitempty"`
	WorkingDir               string                      `json:"workingDir,omitempty"`
	Env                      []corev1.EnvVar             `json:"env,omitempty"`
	EnvFrom                  []corev1.EnvFromSource      `json:"envFrom,omitempty"`
	Resources                corev1.ResourceRequirements `json:"resources,omitempty"`
	ContainerSecurityContext *corev1.SecurityContext     `json:"containerSecurityContext,omitempty"`
	Lifecycle                *corev1.Lifecycle           `json:"lifecycle,omitempty"`
	LivenessProbe            *corev1.Probe               `json:"livenessProbe,omitempty"`
	ReadinessProbe           *corev1.Probe               `json:"readinessProbe,omitempty"`
	StartupProbe             *corev1.Probe               `json:"startupProbe,omitempty"`
	VolumeMounts             []corev1.VolumeMount        `json:"volumeMounts,omitempty"`

	ExtraInitContainers []corev1.Container       `json:"extraInitContainers,omitempty"`
	Sidecars            []corev1.Container       `json:"sidecars,omitempty"`
	Volumes             []corev1.Volume          `json:"volumes,omitempty"`
	PodDisruptionBudget *PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
}

// TemplateMetadataSpec holds caller-owned labels and annotations. The
// operator's cluster/role labels are added separately and cannot be replaced.
type TemplateMetadataSpec struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// PodDisruptionBudgetSpec protects one fixed role Deployment. Exactly one of
// MinAvailable or MaxUnavailable must be set when this block is present.
type PodDisruptionBudgetSpec struct {
	MinAvailable               *intstr.IntOrString                      `json:"minAvailable,omitempty"`
	MaxUnavailable             *intstr.IntOrString                      `json:"maxUnavailable,omitempty"`
	UnhealthyPodEvictionPolicy *policyv1.UnhealthyPodEvictionPolicyType `json:"unhealthyPodEvictionPolicy,omitempty"`
}

// ServicesSpec configures the two fixed Services.
type ServicesSpec struct {
	Writer ServiceSpec `json:"writer,omitempty"`
	Reader ServiceSpec `json:"reader,omitempty"`
}

// ServiceSpec is one fixed Service's caller-owned surface. The role selector,
// cluster IP allocation, and target port stay operator-owned.
type ServiceSpec struct {
	Labels                        map[string]string                    `json:"labels,omitempty"`
	Annotations                   map[string]string                    `json:"annotations,omitempty"`
	Type                          corev1.ServiceType                   `json:"type,omitempty"`
	Port                          *int32                               `json:"port,omitempty"`
	Protocol                      corev1.Protocol                      `json:"protocol,omitempty"`
	AppProtocol                   *string                              `json:"appProtocol,omitempty"`
	NodePort                      *int32                               `json:"nodePort,omitempty"`
	SessionAffinity               corev1.ServiceAffinity               `json:"sessionAffinity,omitempty"`
	SessionAffinityConfig         *corev1.SessionAffinityConfig        `json:"sessionAffinityConfig,omitempty"`
	InternalTrafficPolicy         *corev1.ServiceInternalTrafficPolicy `json:"internalTrafficPolicy,omitempty"`
	ExternalTrafficPolicy         corev1.ServiceExternalTrafficPolicy  `json:"externalTrafficPolicy,omitempty"`
	LoadBalancerClass             *string                              `json:"loadBalancerClass,omitempty"`
	LoadBalancerSourceRanges      []string                             `json:"loadBalancerSourceRanges,omitempty"`
	AllocateLoadBalancerNodePorts *bool                                `json:"allocateLoadBalancerNodePorts,omitempty"`
	HealthCheckNodePort           *int32                               `json:"healthCheckNodePort,omitempty"`
	ExternalIPs                   []string                             `json:"externalIPs,omitempty"`
	IPFamilyPolicy                *corev1.IPFamilyPolicy               `json:"ipFamilyPolicy,omitempty"`
	IPFamilies                    []corev1.IPFamily                    `json:"ipFamilies,omitempty"`
	ExternalDNS                   *ExternalDNSSpec                     `json:"externalDNS,omitempty"`
}

// ExternalDNSSpec renders the provider-neutral external-dns annotations.
// Provider-specific annotations remain available through ServiceSpec.Annotations.
type ExternalDNSSpec struct {
	Hostnames []string `json:"hostnames,omitempty"`
	Target    string   `json:"target,omitempty"`
	TTL       *int64   `json:"ttl,omitempty"`
}

// TopologyPolicySpec holds the reader health and disappearance thresholds.
// Failure and recovery count direct monitor observations; the missing gates
// apply only when discovery no longer lists a current reader. RDS deleting is
// a separate immediate-removal path. Writer change and reader fallback remain
// internal behavior rather than user-tunable policy.
type TopologyPolicySpec struct {
	// FailureThreshold is the number of consecutive failed direct checks before
	// a host becomes Unhealthy. Zero keeps the operator default of three.
	// +kubebuilder:validation:Minimum=1
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
	// UnhealthyAfterSeconds is the demotion time floor: an instance becomes
	// Unhealthy only when the failure streak reached FailureThreshold AND the
	// first failure of that streak is at least this many seconds old. On the
	// normal monitor cadence the count alone is already slower, so behavior
	// is unchanged for the default threshold; inside a 100ms fast window this
	// floor absorbs the brief probe dips Aurora shows during switches. Recovery
	// has its own symmetric floor below. Zero means the default (5).
	// +kubebuilder:validation:Minimum=0
	UnhealthyAfterSeconds int32 `json:"unhealthyAfterSeconds,omitempty"`
	// HealthyAfterSeconds is the recovery time floor, symmetric to
	// UnhealthyAfterSeconds: an instance returns to Healthy only when the
	// recovery streak reached RecoveryThreshold AND the first success of
	// that streak is at least this many seconds old. A deleting Aurora
	// instance can briefly answer probes while terminating; the floor keeps
	// that flicker from re-admitting it. Zero means the default (5).
	// +kubebuilder:validation:Minimum=0
	HealthyAfterSeconds int32 `json:"healthyAfterSeconds,omitempty"`
	// RecoveryThreshold is the number of consecutive successful direct checks
	// before an Unknown or Unhealthy host becomes Healthy. Zero keeps the
	// operator default of two.
	// +kubebuilder:validation:Minimum=1
	RecoveryThreshold int32 `json:"recoveryThreshold,omitempty"`
	// RemoveAfterMissingCount is the number of consecutive successful discovery
	// passes that must omit a reader before removal. It is combined with
	// RemoveAfterMissingSeconds; zero means the operator default (2).
	RemoveAfterMissingCount int32 `json:"removeAfterMissingCount,omitempty"`
	// RemoveAfterMissingSeconds is the minimum time since the first missing
	// discovery observation before removal. It is combined with
	// RemoveAfterMissingCount; zero means the operator default (3).
	RemoveAfterMissingSeconds int32 `json:"removeAfterMissingSeconds,omitempty"`
}

// PgBouncerAuroraStatus is the observation-only projection. Restart rule:
// wiping every phase here must not change the next decision — the streaks
// counters are the one durable exception.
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
	// OperatorClaim is the human-visible record of the last runtime
	// ownership acquire/takeover. The claim Lease is the source of truth;
	// this field is never a decision input, and heartbeat renewals do not
	// touch it.
	OperatorClaim OperatorClaimStatus `json:"operatorClaim,omitempty"`

	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// OperatorClaimStatus records which operator Deployment last acquired or
// took over this CR's runtime ownership claim.
type OperatorClaimStatus struct {
	// OperatorID is the claiming Deployment's identity
	// (<pod namespace>/<deployment name>).
	OperatorID string `json:"operatorID,omitempty"`
	// LeaseName is the claim Lease in the CR's namespace.
	LeaseName string `json:"leaseName,omitempty"`
	// ClaimedAt is when this operator acquired or took over the claim.
	ClaimedAt *metav1.Time `json:"claimedAt,omitempty"`
}

// TopologyStatus combines the arbitrated writer view with durable monitor
// membership. Readers are SQL-discovered reader names retained until an
// explicit removal gate wins; they are not the published PgBouncer reader
// backend list, which lives in status.desired.reader.hosts.
type TopologyStatus struct {
	Confidence string   `json:"confidence,omitempty"`
	Writer     string   `json:"writer,omitempty"`
	Readers    []string `json:"readers,omitempty"`
	// PendingReaders are SQL-discovered candidates being directly monitored.
	// They are not serving members until the health state reaches Healthy.
	PendingReaders map[string]metav1.Time `json:"pendingReaders,omitempty"`
	Conflicts      []string               `json:"conflicts,omitempty"`
	// LastDiscovery is the most recent successful SQL topology observation.
	// It is the only durable source for carrying SQL truth across a pass that
	// did not run discovery; RDS metadata never populates or refreshes it.
	LastDiscovery DiscoveryStatus `json:"lastDiscovery,omitempty"`
	// Health contains the durable direct-monitor state for each observed
	// instance. Its counters are the explicit decision-input exception to the
	// status projection rule, so a restart does not reset a threshold.
	Health  map[string]InstanceHealthStatus `json:"health,omitempty"`
	Streaks StreaksStatus                   `json:"streaks,omitempty"`
}

// DiscoveryStatus is the durable checkpoint of a successful SQL discovery.
// ObservedAt is the live SQL observation time and is never restamped when
// this value is reused from status.
type DiscoveryStatus struct {
	Writer     string            `json:"writer,omitempty"`
	Readers    []string          `json:"readers,omitempty"`
	Endpoints  map[string]string `json:"endpoints,omitempty"`
	Port       int32             `json:"port,omitempty"`
	ObservedAt *metav1.Time      `json:"observedAt,omitempty"`
}

// HealthPhase is the direct-monitor health vocabulary. It is projected for
// observability; failure/recovery counters and last observation are the
// durable facts control uses to re-derive the phase.
// +kubebuilder:validation:Enum=Unknown;Healthy;Unhealthy
type HealthPhase string

const (
	HealthUnknown   HealthPhase = "Unknown"
	HealthHealthy   HealthPhase = "Healthy"
	HealthUnhealthy HealthPhase = "Unhealthy"
)

// InstanceHealthStatus is one host's bounded, durable monitor state. The
// timestamp records the latest persisted direct observation; fast probes only
// refresh it when the state changes or the normal monitor interval elapsed,
// so a 100ms transition window cannot create status-write churn.
type InstanceHealthStatus struct {
	Phase          HealthPhase `json:"phase,omitempty"`
	FailureStreak  int32       `json:"failureStreak,omitempty"`
	RecoveryStreak int32       `json:"recoveryStreak,omitempty"`
	// FailingSince is when the current failure streak began — the durable
	// input of the demotion time floor (unhealthyAfterSeconds). Cleared on
	// any successful check.
	FailingSince *metav1.Time `json:"failingSince,omitempty"`
	// RecoveringSince is when the current recovery streak began — the
	// durable input of the recovery time floor (healthyAfterSeconds).
	// Cleared on any failed check.
	RecoveringSince *metav1.Time `json:"recoveringSince,omitempty"`
	LastObservedAt  *metav1.Time `json:"lastObservedAt,omitempty"`
}

// StreaksStatus holds the threshold counters. They persist here so a
// restart does not reset debounce progress — the one explicit exception
// to "phase is never a decision input" (a counter is a durable fact).
// (Reader disappearance uses a separate counter. Reader admission uses the
// health state above; writer change switches on its first corroborated pass.)
type StreaksStatus struct {
	// ReaderMissing counts consecutive discovery passes a current reader was
	// absent. Direct monitor failures use TopologyStatus.Health instead.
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
// Each is display-only — control never reads a phase back as a decision input.

// FailoverPhase is the failover scenario's display vocabulary.
// Detected = a writer-change signal is visible but the corroboration gate
// has not passed, so nothing moved. (No Verifying: a corroborated change
// switches on its first pass — there is no counting stage.)
// +kubebuilder:validation:Enum=Stable;Detected;Switching;Waiting;Settling;Settled;Held
type FailoverPhase string

const (
	FailoverStable    FailoverPhase = "Stable"
	FailoverDetected  FailoverPhase = "Detected"
	FailoverSwitching FailoverPhase = "Switching"
	FailoverWaiting   FailoverPhase = "Waiting"
	FailoverSettling  FailoverPhase = "Settling"
	FailoverSettled   FailoverPhase = "Settled"
	FailoverHeld      FailoverPhase = "Held"
)

// BlueGreenPhase is the blue/green scenario's display vocabulary.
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

// BlueGreenReturnMode is the durable command that survives between deciding
// to return to the canonical source coordinate and every writer Pod acking
// that return. Reload is the post-completion name cleanup; Switch is the
// physical FAILED-path return that must drain and replace connections.
// +kubebuilder:validation:Enum=Reload;Switch
type BlueGreenReturnMode string

const (
	BlueGreenReturnReload BlueGreenReturnMode = "Reload"
	BlueGreenReturnSwitch BlueGreenReturnMode = "Switch"
)

// BlueGreenCoordinatePhase is the durable active-coordinate state for one
// member. DNSUnverified awaits a verified direct coordinate, IPVerified keeps
// the committed IP primary, and DNSFallback bridges through the SQL-derived
// endpoint until monitor recovery or a replacement candidate is confirmed.
// +kubebuilder:validation:Enum=DNSUnverified;IPVerified;DNSFallback
type BlueGreenCoordinatePhase string

const (
	BlueGreenCoordinateDNSUnverified BlueGreenCoordinatePhase = "DNSUnverified"
	BlueGreenCoordinateIPVerified    BlueGreenCoordinatePhase = "IPVerified"
	BlueGreenCoordinateDNSFallback   BlueGreenCoordinatePhase = "DNSFallback"
)

// BlueGreenLane scopes SQL and monitor facts that may use the same observed
// member label on the source and target clusters.
// +kubebuilder:validation:Enum=Source;Target
type BlueGreenLane string

const (
	BlueGreenLaneSource BlueGreenLane = "Source"
	BlueGreenLaneTarget BlueGreenLane = "Target"
)

// BlueGreenSnapshotState describes the lifecycle of the deployment's single
// start snapshot. Mutable is the latest complete Prepared observation,
// Tentative is held from the first Suspected evidence, and Frozen is immutable
// after a decisive switchover observation.
// +kubebuilder:validation:Enum=Mutable;Tentative;Frozen
type BlueGreenSnapshotState string

const (
	BlueGreenSnapshotMutable   BlueGreenSnapshotState = "Mutable"
	BlueGreenSnapshotTentative BlueGreenSnapshotState = "Tentative"
	BlueGreenSnapshotFrozen    BlueGreenSnapshotState = "Frozen"
)

// BlueGreenSQLRole is the role observed by SQL discovery in a start snapshot.
// Current target roles remain owned by TargetDiscovery rather than coordinates.
// +kubebuilder:validation:Enum=Writer;Reader
type BlueGreenSQLRole string

const (
	BlueGreenSQLRoleWriter BlueGreenSQLRole = "Writer"
	BlueGreenSQLRoleReader BlueGreenSQLRole = "Reader"
)

// BlueGreenMetadataFuncState is the typed result of
// get_blue_green_fast_switchover_metadata on a live SQL discovery pass.
// Absence of MetadataFunc means no live check has been recorded yet.
// +kubebuilder:validation:Enum=Empty;Initiated;InProgress;PostProcessing;Completed;Failed;Unsupported;Error;Other
type BlueGreenMetadataFuncState string

const (
	BlueGreenMetadataFuncEmpty       BlueGreenMetadataFuncState = "Empty"
	BlueGreenMetadataFuncInitiated   BlueGreenMetadataFuncState = "Initiated"
	BlueGreenMetadataFuncInProgress  BlueGreenMetadataFuncState = "InProgress"
	BlueGreenMetadataFuncPostProcess BlueGreenMetadataFuncState = "PostProcessing"
	BlueGreenMetadataFuncCompleted   BlueGreenMetadataFuncState = "Completed"
	BlueGreenMetadataFuncFailed      BlueGreenMetadataFuncState = "Failed"
	BlueGreenMetadataFuncUnsupported BlueGreenMetadataFuncState = "Unsupported"
	BlueGreenMetadataFuncError       BlueGreenMetadataFuncState = "Error"
	BlueGreenMetadataFuncOther       BlueGreenMetadataFuncState = "Other"
)

// BlueGreenImmediateReason identifies why control spent the scenario's single
// synchronous RDS observation. The attempt belongs to one deployment and is
// never reset by a reconcile or process restart.
// +kubebuilder:validation:Enum=MetadataFuncAbstained;CoordinatesMissing
type BlueGreenImmediateReason string

const (
	BlueGreenImmediateMetadataFuncAbstained BlueGreenImmediateReason = "MetadataFuncAbstained"
	BlueGreenImmediateCoordinatesMissing    BlueGreenImmediateReason = "CoordinatesMissing"
)

// BlueGreenImmediateOutcome is the durable outcome of the one-shot RDS attempt.
// Requested is checkpointed before runtime may dispatch the call; every
// terminal result consumes the same budget.
// +kubebuilder:validation:Enum=Requested;Success;Busy;Skipped;Timeout;Failed
type BlueGreenImmediateOutcome string

const (
	BlueGreenImmediateRequested BlueGreenImmediateOutcome = "Requested"
	BlueGreenImmediateSuccess   BlueGreenImmediateOutcome = "Success"
	BlueGreenImmediateBusy      BlueGreenImmediateOutcome = "Busy"
	BlueGreenImmediateSkipped   BlueGreenImmediateOutcome = "Skipped"
	BlueGreenImmediateTimeout   BlueGreenImmediateOutcome = "Timeout"
	BlueGreenImmediateFailed    BlueGreenImmediateOutcome = "Failed"
)

// ReaderSetPhase is the reader-set scenario's display vocabulary.
// +kubebuilder:validation:Enum=Stable;Verifying;Publishing;Active;Removed
type ReaderSetPhase string

const (
	ReaderSetStable     ReaderSetPhase = "Stable"
	ReaderSetVerifying  ReaderSetPhase = "Verifying"
	ReaderSetPublishing ReaderSetPhase = "Publishing"
	ReaderSetActive     ReaderSetPhase = "Active"
	ReaderSetRemoved    ReaderSetPhase = "Removed"
)

// FallbackPhase is the reader-fallback display vocabulary.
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

// FailoverStatus projects the failover scenario. NewWriter without SwitchedAt
// is the detected candidate record. OldWriter/NewWriter with SwitchedAt are
// the committed window record. Phase remains display-only.
type FailoverStatus struct {
	Phase      FailoverPhase `json:"phase,omitempty"`
	OldWriter  string        `json:"oldWriter,omitempty"`
	NewWriter  string        `json:"newWriter,omitempty"`
	SwitchedAt *metav1.Time  `json:"switchedAt,omitempty"`
	// OldWriterDeleting is a terminal fact scoped to this committed window.
	OldWriterDeleting bool `json:"oldWriterDeleting,omitempty"`
	// OldWriterCheckPending survives restart until the one best-effort core RDS
	// check after writer convergence is consumed.
	OldWriterCheckPending bool `json:"oldWriterCheckPending,omitempty"`
}

// BlueGreenStatus projects the blue/green scenario. Source, ConfirmedAt,
// CommittedCoordinate, ReturnMode, and SwitchedAt double as the durable window record
// (the status exception the streaks use — phase stays display-only):
// SwitchedAt clocks the 30s RESUME give-up.
type BlueGreenStatus struct {
	Phase                             BlueGreenPhase `json:"phase,omitempty"`
	DeploymentIdentifier              string         `json:"deploymentIdentifier,omitempty"`
	LastCompletedDeploymentIdentifier string         `json:"lastCompletedDeploymentIdentifier,omitempty"`
	// CompletionSource records which deployment-scoped evidence closed the
	// epoch. It is audit-only and never drives a later decision.
	CompletionSource    string              `json:"completionSource,omitempty"`
	Source              string              `json:"source,omitempty"`
	ConfirmedAt         *metav1.Time        `json:"confirmedAt,omitempty"`
	CommittedCoordinate string              `json:"committedCoordinate,omitempty"`
	ReturnMode          BlueGreenReturnMode `json:"returnMode,omitempty"`
	SwitchedAt          *metav1.Time        `json:"switchedAt,omitempty"`
	// StartSnapshot is the one deployment-scoped baseline. State changes its
	// mutability; the snapshot is not copied into three parallel projections.
	StartSnapshot *BlueGreenStartSnapshotStatus `json:"startSnapshot,omitempty"`
	// SnapshotIncomplete is set when a switchover is already decisive but no
	// complete pre-switch snapshot can be recovered. Current facts must not be
	// copied backward to fabricate that baseline.
	SnapshotIncomplete bool `json:"snapshotIncomplete,omitempty"`
	// BlockedReason explains a safety hold that the display phase alone cannot.
	BlockedReason string `json:"blockedReason,omitempty"`
	// Coordinates holds source/target member routing state keyed logically by
	// deployment, lane, verified IP, and port. Observed labels are aliases and
	// SQL roles are joined from discovery rather than copied into this state.
	// The status payload is controller-owned and strongly typed in Go; keeping
	// this nested reducer state schemaless avoids duplicating its entire schema
	// into an already size-constrained CRD while preserving unknown fields.
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	// +kubebuilder:pruning:PreserveUnknownFields
	Coordinates *BlueGreenCoordinateSetStatus `json:"coordinates,omitempty"`
	// TargetCoordinates is the pre-lifecycle compatibility projection. Its
	// legacy identity is name+endpoint+port; new control must use Coordinates.
	TargetCoordinates []BlueGreenTargetCoordinateStatus `json:"targetCoordinates,omitempty"`
	ImmediateAttempt  *BlueGreenImmediateAttemptStatus  `json:"immediateAttempt,omitempty"`
	MetadataFunc      *BlueGreenMetadataFuncStatus      `json:"metadataFunc,omitempty"`
	// TargetDiscovery is the deployment-scoped SQL topology checkpoint for
	// the target cluster. Unlike status.rds, its writer and readers come only
	// from aurora_replica_status().
	TargetDiscovery *BlueGreenTargetDiscoveryStatus `json:"targetDiscovery,omitempty"`
}

// BlueGreenStartSnapshotStatus is the prepared topology/IP baseline for one
// deployment epoch. FrozenAt records when mutable collection stopped; a
// Tentative snapshot keeps that same instant when later promoted to Frozen.
type BlueGreenStartSnapshotStatus struct {
	DeploymentIdentifier string                        `json:"deploymentIdentifier"`
	State                BlueGreenSnapshotState        `json:"state"`
	ObservedAt           *metav1.Time                  `json:"observedAt,omitempty"`
	FrozenAt             *metav1.Time                  `json:"frozenAt,omitempty"`
	Lanes                []BlueGreenLaneSnapshotStatus `json:"lanes,omitempty"`
}

// BlueGreenLaneSnapshotStatus is one complete or partial SQL/monitor lane in
// the start snapshot. A snapshot may be frozen only from the latest complete
// source and target observations; partial lanes remain diagnostic only.
type BlueGreenLaneSnapshotStatus struct {
	Lane       BlueGreenLane                   `json:"lane"`
	Complete   bool                            `json:"complete,omitempty"`
	ObservedAt *metav1.Time                    `json:"observedAt,omitempty"`
	Members    []BlueGreenSnapshotMemberStatus `json:"members,omitempty"`
}

// BlueGreenSnapshotMemberStatus records the role and verified connection fact
// seen before the switch. DBI and AWS source/target relations are deliberately
// absent because they are metadata, not control identity.
type BlueGreenSnapshotMemberStatus struct {
	ObservedLabel    string           `json:"observedLabel"`
	Endpoint         string           `json:"endpoint,omitempty"`
	Address          string           `json:"address,omitempty"`
	Port             int32            `json:"port,omitempty"`
	Role             BlueGreenSQLRole `json:"role"`
	Reachable        bool             `json:"reachable,omitempty"`
	IdentityVerified bool             `json:"identityVerified,omitempty"`
	AddressVerified  bool             `json:"addressVerified,omitempty"`
	ReadOnly         bool             `json:"readOnly,omitempty"`
	InRecovery       bool             `json:"inRecovery,omitempty"`
}

// BlueGreenTargetDiscoveryStatus is the last successful target-cluster SQL
// topology observation. DeploymentIdentifier prevents a previous deployment's
// topology from being reused by a later Blue/Green deployment.
type BlueGreenTargetDiscoveryStatus struct {
	DeploymentIdentifier string            `json:"deploymentIdentifier,omitempty"`
	Writer               string            `json:"writer,omitempty"`
	Readers              []string          `json:"readers,omitempty"`
	Endpoints            map[string]string `json:"endpoints,omitempty"`
	Port                 int32             `json:"port,omitempty"`
	ObservedAt           *metav1.Time      `json:"observedAt,omitempty"`
}

// BlueGreenMetadataFuncStatus is the durable, change-only projection of the
// SQL metadata function. RawStatus preserves an unrecognized Aurora value;
// Error is populated only for the Error state.
type BlueGreenMetadataFuncStatus struct {
	// DeploymentIdentifier binds this identity-less SQL result to the RDS
	// deployment epoch in which it was observed.
	DeploymentIdentifier string                     `json:"deploymentIdentifier,omitempty"`
	State                BlueGreenMetadataFuncState `json:"state"`
	RawStatus            string                     `json:"rawStatus,omitempty"`
	Error                string                     `json:"error,omitempty"`
	ObservedAt           *metav1.Time               `json:"observedAt,omitempty"`
}

// BlueGreenImmediateAttemptStatus is the durable one-shot budget record for one
// Blue/Green deployment. RequestedAt is set before runtime receives the
// trigger, so a process crash can skip an observation but cannot repeat it.
type BlueGreenImmediateAttemptStatus struct {
	DeploymentIdentifier string                    `json:"deploymentIdentifier"`
	Reason               BlueGreenImmediateReason  `json:"reason"`
	Outcome              BlueGreenImmediateOutcome `json:"outcome"`
	RequestedAt          metav1.Time               `json:"requestedAt"`
}

// BlueGreenTargetCoordinateStatus is one target member's durable connection
// coordinate. Address is the SQL-observed server IP; ActiveCoordinate is the
// single IP or DNS coordinate currently selected for probing and routing.
type BlueGreenTargetCoordinateStatus struct {
	Name             string                   `json:"name"`
	Endpoint         string                   `json:"endpoint,omitempty"`
	Address          string                   `json:"address,omitempty"`
	Port             int32                    `json:"port,omitempty"`
	DBI              string                   `json:"dbi,omitempty"`
	Role             string                   `json:"role,omitempty"`
	ActiveCoordinate string                   `json:"activeCoordinate,omitempty"`
	CoordinatePhase  BlueGreenCoordinatePhase `json:"coordinatePhase,omitempty"`
	CoordinateSource string                   `json:"coordinateSource,omitempty"`
	Reachable        bool                     `json:"reachable,omitempty"`
	AddressVerified  bool                     `json:"addressVerified,omitempty"`
	ObservedAt       *metav1.Time             `json:"observedAt,omitempty"`
	// AddressHealth is the IP-coordinate gate: a demotion/recovery streak on
	// IP-only reachability, independent of member health (which is IP OR DNS).
	// It absorbs momentary IP dips so the wire does not flap between the IP
	// address and the DNS name — the wire drops to the DNS endpoint only once
	// the IP failure streak crosses the demotion floor, and returns to the IP
	// only once the IP recovery streak crosses the recovery floor.
	AddressHealth InstanceHealthStatus `json:"addressHealth,omitempty"`
}

// BlueGreenCoordinateSetStatus groups the controller-owned coordinate reducer
// state behind one CRD pruning boundary. Members remain strongly typed in Go
// and are covered by DeepCopy, JSON round-trip, and reducer contract tests.
type BlueGreenCoordinateSetStatus struct {
	Members []BlueGreenMemberCoordinateStatus `json:"members,omitempty"`
}

// BlueGreenMemberCoordinateStatus is one deployment/lane-scoped member's
// durable active routing state. Address is the verified IP identity within the
// epoch; ObservedLabel and Endpoint are mutable aliases and DNS fallback facts.
type BlueGreenMemberCoordinateStatus struct {
	DeploymentIdentifier string                   `json:"deploymentIdentifier"`
	Lane                 BlueGreenLane            `json:"lane"`
	ObservedLabel        string                   `json:"observedLabel"`
	Endpoint             string                   `json:"endpoint,omitempty"`
	Address              string                   `json:"address,omitempty"`
	Port                 int32                    `json:"port,omitempty"`
	ActiveCoordinate     string                   `json:"activeCoordinate,omitempty"`
	CoordinatePhase      BlueGreenCoordinatePhase `json:"coordinatePhase,omitempty"`
	Reachable            bool                     `json:"reachable,omitempty"`
	IdentityVerified     bool                     `json:"identityVerified,omitempty"`
	AddressVerified      bool                     `json:"addressVerified,omitempty"`
	ReadOnly             bool                     `json:"readOnly,omitempty"`
	InRecovery           bool                     `json:"inRecovery,omitempty"`
	ObservedAt           *metav1.Time             `json:"observedAt,omitempty"`
	// MemberHealth gates member admission/removal; AddressHealth gates only
	// IP-to-DNS coordinate demotion and recovery.
	MemberHealth   InstanceHealthStatus                `json:"memberHealth,omitempty"`
	AddressHealth  InstanceHealthStatus                `json:"addressHealth,omitempty"`
	Candidate      *BlueGreenCoordinateCandidateStatus `json:"candidate,omitempty"`
	Missing        *BlueGreenMissingStatus             `json:"missing,omitempty"`
	WriterRoleGate BlueGreenWriterRoleGateStatus       `json:"writerRoleGate,omitempty"`
}

// BlueGreenCoordinateCandidateStatus is a newly verified IP proposal while an
// existing active coordinate remains authoritative. The gate survives process
// restart so a replacement can never be mistaken for a cold start.
type BlueGreenCoordinateCandidateStatus struct {
	ObservedLabel    string                       `json:"observedLabel"`
	Endpoint         string                       `json:"endpoint,omitempty"`
	Address          string                       `json:"address"`
	Port             int32                        `json:"port"`
	FirstObservedAt  metav1.Time                  `json:"firstObservedAt"`
	ObservedAt       *metav1.Time                 `json:"observedAt,omitempty"`
	Reachable        bool                         `json:"reachable,omitempty"`
	IdentityVerified bool                         `json:"identityVerified,omitempty"`
	RoleVerified     bool                         `json:"roleVerified,omitempty"`
	ReadOnly         bool                         `json:"readOnly,omitempty"`
	InRecovery       bool                         `json:"inRecovery,omitempty"`
	Gate             BlueGreenCandidateGateStatus `json:"gate,omitempty"`
}

// BlueGreenCandidateGateStatus is the count-and-duration admission state for
// one candidate coordinate.
type BlueGreenCandidateGateStatus struct {
	SuccessStreak   int32        `json:"successStreak,omitempty"`
	FailureStreak   int32        `json:"failureStreak,omitempty"`
	SucceedingSince *metav1.Time `json:"succeedingSince,omitempty"`
	FailingSince    *metav1.Time `json:"failingSince,omitempty"`
	LastObservedAt  *metav1.Time `json:"lastObservedAt,omitempty"`
}

// BlueGreenMissingStatus is the durable successful-discovery omission gate.
// Its presence never removes ActiveCoordinate by itself.
type BlueGreenMissingStatus struct {
	Count     int32       `json:"count,omitempty"`
	Since     metav1.Time `json:"since"`
	Confirmed bool        `json:"confirmed,omitempty"`
}

// BlueGreenWriterRoleGateStatus separates physical health from writer role.
// A reachable read-only former writer can be healthy while NonWritableStreak
// advances, allowing a target-side writer handoff without waiting for failure.
type BlueGreenWriterRoleGateStatus struct {
	WritableStreak    int32        `json:"writableStreak,omitempty"`
	NonWritableStreak int32        `json:"nonWritableStreak,omitempty"`
	WritableSince     *metav1.Time `json:"writableSince,omitempty"`
	NonWritableSince  *metav1.Time `json:"nonWritableSince,omitempty"`
	LastObservedAt    *metav1.Time `json:"lastObservedAt,omitempty"`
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

// RDSCacheStatus is the durable RDS cache the central worker fills. It is a
// status fact of the same tier as streak counters and window coordinates — not
// an in-memory registry. A per-CR reconcile judges freshness by RefreshedAt
// (Blue/Green by BluegreenRefreshedAt); older data is not a current fact.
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
	Name     string `json:"name,omitempty"`
	Status   string `json:"status,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	Port     int32  `json:"port,omitempty"`
	AZ       string `json:"az,omitempty"`
	DBI      string `json:"dbi,omitempty"`
}

// RDSCacheBlueGreenStatus carries the raw Blue/Green describe facts. Relations
// preserve AWS identity rows for audit only; control derives routing from the
// complete target membership and current target writer instead of instance
// pairs.
type RDSCacheBlueGreenStatus struct {
	DeploymentIdentifier    string                    `json:"deploymentIdentifier,omitempty"`
	TargetClusterIdentifier string                    `json:"targetClusterIdentifier,omitempty"`
	TargetWriterEndpoint    string                    `json:"targetWriterEndpoint,omitempty"`
	TargetReaderEndpoint    string                    `json:"targetReaderEndpoint,omitempty"`
	TargetPort              int32                     `json:"targetPort,omitempty"`
	Immediate               bool                      `json:"immediate,omitempty"`
	Exists                  bool                      `json:"exists,omitempty"`
	Status                  string                    `json:"status,omitempty"`
	Partial                 bool                      `json:"partial,omitempty"`
	Relations               []BlueGreenRelationStatus `json:"relations,omitempty"`
	// TargetInventory is the compact metadata-only target map. SQL discovery
	// owns membership, roles, member endpoints, and routing coordinates.
	TargetInventory map[string]RDSBlueGreenTargetMetadataStatus `json:"targetInventory,omitempty"`
	TargetMembers   []RDSBlueGreenTargetMember                  `json:"targetMembers,omitempty"`
	TargetWriter    string                                      `json:"targetWriter,omitempty"`
}

// BlueGreenRelationStatus is one unmodified AWS SwitchoverDetails row. Empty
// source or target members are meaningful MISSING_SOURCE/MISSING_TARGET facts.
type BlueGreenRelationStatus struct {
	SourceMember string `json:"sourceMember,omitempty"`
	TargetMember string `json:"targetMember,omitempty"`
	SourceName   string `json:"sourceName,omitempty"`
	TargetName   string `json:"targetName,omitempty"`
	Status       string `json:"status,omitempty"`
}

// RDSBlueGreenTargetMetadataStatus is target instance metadata for audit and
// display. It deliberately has no SQL role, endpoint, or routing coordinate.
type RDSBlueGreenTargetMetadataStatus struct {
	Status string `json:"status,omitempty"`
	AZ     string `json:"az,omitempty"`
	DBI    string `json:"dbi,omitempty"`
}

// RDSBlueGreenTargetMember is one member of the target cluster. Writer is the
// current target-cluster role reported by DescribeDBClusters, independent of
// any SwitchoverDetails relation.
type RDSBlueGreenTargetMember struct {
	Name     string `json:"name"`
	Status   string `json:"status,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	Port     int32  `json:"port,omitempty"`
	AZ       string `json:"az,omitempty"`
	DBI      string `json:"dbi,omitempty"`
	Writer   bool   `json:"writer,omitempty"`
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
