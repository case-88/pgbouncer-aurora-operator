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
}

// AgentSpec tunes the sidecar's pause-kill switch timing. All fields are
// optional; unset values take documented defaults (drain 1500ms, pausePhase
// 15s, podReclaim 30s). Zero-valued durations are read as "use the default",
// so set a small non-zero drain (e.g. 1ms) for a near-immediate kill.
type AgentSpec struct {
	// Drain is the natural-drain grace between PAUSE and the first kill sweep.
	Drain metav1.Duration `json:"drain,omitempty"`
	// PausePhaseTimeout (T1) bounds the whole pause phase; on expiry the agent
	// forces completion with a bare KILL and reloads.
	PausePhaseTimeout metav1.Duration `json:"pausePhaseTimeout,omitempty"`
	// PodReclaimTimeout (T2) is how long the operator tolerates a
	// non-converging or stuck-paused agent before deleting its Pod.
	PodReclaimTimeout metav1.Duration `json:"podReclaimTimeout,omitempty"`
}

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
	SSLMode string `json:"sslMode,omitempty"`
	// +kubebuilder:validation:Required
	AuthSecretRef corev1.LocalObjectReference `json:"authSecretRef,omitempty"`
	Interval      metav1.Duration             `json:"interval,omitempty"`
	Timeout       metav1.Duration             `json:"timeout,omitempty"`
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
	Image    string `json:"image,omitempty"`
	Replicas *int32 `json:"replicas,omitempty"`
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// Config is the writer/reader common PgBouncer config base.
	Config PgBouncerConfigSpec `json:"config,omitempty"`
	// Writer overrides the common config for the fixed writer (<cr>-writer).
	Writer WriterOverrideSpec `json:"writer,omitempty"`
	// Reader overrides the common config for reader instances, and carries the
	// optional per-reader instanceOverrides (config/replicas/enabled).
	Reader ReaderOverrideSpec `json:"reader,omitempty"`
	// +kubebuilder:validation:Required
	AuthFileSecretRef         corev1.LocalObjectReference       `json:"authFileSecretRef,omitempty"`
	Labels                    map[string]string                 `json:"labels,omitempty"`
	Annotations               map[string]string                 `json:"annotations,omitempty"`
	Resources                 corev1.ResourceRequirements       `json:"resources,omitempty"`
	ServiceAccountName        string                            `json:"serviceAccountName,omitempty"`
	NodeSelector              map[string]string                 `json:"nodeSelector,omitempty"`
	Affinity                  *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations               []corev1.Toleration               `json:"tolerations,omitempty"`
	PriorityClassName         string                            `json:"priorityClassName,omitempty"`
	RuntimeClassName          string                            `json:"runtimeClassName,omitempty"`
	PodSecurityContext        *corev1.PodSecurityContext        `json:"podSecurityContext,omitempty"`
	ContainerSecurityContext  *corev1.SecurityContext           `json:"containerSecurityContext,omitempty"`
	LivenessProbe             *corev1.Probe                     `json:"livenessProbe,omitempty"`
	ReadinessProbe            *corev1.Probe                     `json:"readinessProbe,omitempty"`
	Sidecars                  []corev1.Container                `json:"sidecars,omitempty"`
	Volumes                   []corev1.Volume                   `json:"volumes,omitempty"`
	VolumeMounts              []corev1.VolumeMount              `json:"volumeMounts,omitempty"`
	ImagePullSecrets          []corev1.LocalObjectReference     `json:"imagePullSecrets,omitempty"`
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
}

type PgBouncerConfigSpec struct {
	PgBouncer map[string]string            `json:"pgbouncer,omitempty"`
	Databases map[string]map[string]string `json:"databases,omitempty"`
	Users     map[string]map[string]string `json:"users,omitempty"`
	Peers     map[string]map[string]string `json:"peers,omitempty"`
}

// WriterOverrideSpec overrides the common PgBouncer config for the fixed
// writer. The writer is a single <cr>-writer deployment, so it has no
// per-instance overrides.
type WriterOverrideSpec struct {
	Config PgBouncerConfigSpec `json:"config,omitempty"`
}

// ReaderOverrideSpec overrides the common PgBouncer config for reader
// instances. Config applies to every reader; InstanceOverrides tune (or
// disable) individual readers by server_id from aurora_replica_status().
type ReaderOverrideSpec struct {
	Config            PgBouncerConfigSpec    `json:"config,omitempty"`
	InstanceOverrides []InstanceOverrideSpec `json:"instanceOverrides,omitempty"`
}

type InstanceOverrideSpec struct {
	// +kubebuilder:validation:MinLength=1
	Name     string              `json:"name,omitempty"`
	Enabled  *bool               `json:"enabled,omitempty"`
	Replicas int32               `json:"replicas,omitempty"`
	Config   PgBouncerConfigSpec `json:"config,omitempty"`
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
}

type PgBouncerAuroraStatus struct {
	ObservedGeneration           int64                   `json:"observedGeneration,omitempty"`
	TopologyHash                 string                  `json:"topologyHash,omitempty"`
	MembershipHash               string                  `json:"membershipHash,omitempty"`
	OperatorClaim                OperatorClaimStatus     `json:"operatorClaim,omitempty"`
	ConsecutiveDiscoveryFailures int32                   `json:"consecutiveDiscoveryFailures,omitempty"`
	LastDiscoveryTime            *metav1.Time            `json:"lastDiscoveryTime,omitempty"`
	LastMonitorTime              *metav1.Time            `json:"lastMonitorTime,omitempty"`
	LastAppliedTime              *metav1.Time            `json:"lastAppliedTime,omitempty"`
	LastKnownTopology            TopologyStatus          `json:"lastKnownTopology,omitempty"`
	LastAppliedMembership        MembershipStatus        `json:"lastAppliedMembership,omitempty"`
	FailoverWindow               FailoverWindowStatus    `json:"failoverWindow,omitempty"`
	BlueGreenWindow              BlueGreenWindowStatus   `json:"blueGreenWindow,omitempty"`
	ServiceSummary               ServiceSummaryStatus    `json:"serviceSummary,omitempty"`
	MissingInstances             []MissingInstanceStatus `json:"missingInstances,omitempty"`
	Instances                    []InstanceStatus        `json:"instances,omitempty"`
	Conditions                   []metav1.Condition      `json:"conditions,omitempty"`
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
	Disabled             bool   `json:"disabled,omitempty"`
	Healthy              bool   `json:"healthy,omitempty"`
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
	if in.PgBouncer.Replicas != nil {
		out.PgBouncer.Replicas = new(int32)
		*out.PgBouncer.Replicas = *in.PgBouncer.Replicas
	}
	out.PgBouncer.TerminationGracePeriodSeconds = cloneInt64Ptr(in.PgBouncer.TerminationGracePeriodSeconds)
	out.PgBouncer.Config = deepCopyPgBouncerConfigSpec(in.PgBouncer.Config)
	out.PgBouncer.Writer.Config = deepCopyPgBouncerConfigSpec(in.PgBouncer.Writer.Config)
	out.PgBouncer.Reader.Config = deepCopyPgBouncerConfigSpec(in.PgBouncer.Reader.Config)
	if in.PgBouncer.Reader.InstanceOverrides != nil {
		out.PgBouncer.Reader.InstanceOverrides = make([]InstanceOverrideSpec, len(in.PgBouncer.Reader.InstanceOverrides))
		for i := range in.PgBouncer.Reader.InstanceOverrides {
			out.PgBouncer.Reader.InstanceOverrides[i] = in.PgBouncer.Reader.InstanceOverrides[i]
			if in.PgBouncer.Reader.InstanceOverrides[i].Enabled != nil {
				out.PgBouncer.Reader.InstanceOverrides[i].Enabled = new(bool)
				*out.PgBouncer.Reader.InstanceOverrides[i].Enabled = *in.PgBouncer.Reader.InstanceOverrides[i].Enabled
			}
			out.PgBouncer.Reader.InstanceOverrides[i].Config = deepCopyPgBouncerConfigSpec(in.PgBouncer.Reader.InstanceOverrides[i].Config)
		}
	}
	out.PgBouncer.Resources = *in.PgBouncer.Resources.DeepCopy()
	out.PgBouncer.Labels = cloneStringMap(in.PgBouncer.Labels)
	out.PgBouncer.Annotations = cloneStringMap(in.PgBouncer.Annotations)
	out.PgBouncer.NodeSelector = cloneStringMap(in.PgBouncer.NodeSelector)
	if in.PgBouncer.Affinity != nil {
		out.PgBouncer.Affinity = in.PgBouncer.Affinity.DeepCopy()
	}
	if in.PgBouncer.Tolerations != nil {
		out.PgBouncer.Tolerations = make([]corev1.Toleration, len(in.PgBouncer.Tolerations))
		for i := range in.PgBouncer.Tolerations {
			out.PgBouncer.Tolerations[i] = *in.PgBouncer.Tolerations[i].DeepCopy()
		}
	}
	if in.PgBouncer.PodSecurityContext != nil {
		out.PgBouncer.PodSecurityContext = in.PgBouncer.PodSecurityContext.DeepCopy()
	}
	if in.PgBouncer.ContainerSecurityContext != nil {
		out.PgBouncer.ContainerSecurityContext = in.PgBouncer.ContainerSecurityContext.DeepCopy()
	}
	if in.PgBouncer.LivenessProbe != nil {
		out.PgBouncer.LivenessProbe = in.PgBouncer.LivenessProbe.DeepCopy()
	}
	if in.PgBouncer.ReadinessProbe != nil {
		out.PgBouncer.ReadinessProbe = in.PgBouncer.ReadinessProbe.DeepCopy()
	}
	if in.PgBouncer.Sidecars != nil {
		out.PgBouncer.Sidecars = make([]corev1.Container, len(in.PgBouncer.Sidecars))
		for i := range in.PgBouncer.Sidecars {
			out.PgBouncer.Sidecars[i] = *in.PgBouncer.Sidecars[i].DeepCopy()
		}
	}
	if in.PgBouncer.Volumes != nil {
		out.PgBouncer.Volumes = make([]corev1.Volume, len(in.PgBouncer.Volumes))
		for i := range in.PgBouncer.Volumes {
			out.PgBouncer.Volumes[i] = *in.PgBouncer.Volumes[i].DeepCopy()
		}
	}
	if in.PgBouncer.VolumeMounts != nil {
		out.PgBouncer.VolumeMounts = make([]corev1.VolumeMount, len(in.PgBouncer.VolumeMounts))
		for i := range in.PgBouncer.VolumeMounts {
			out.PgBouncer.VolumeMounts[i] = *in.PgBouncer.VolumeMounts[i].DeepCopy()
		}
	}
	if in.PgBouncer.ImagePullSecrets != nil {
		out.PgBouncer.ImagePullSecrets = make([]corev1.LocalObjectReference, len(in.PgBouncer.ImagePullSecrets))
		copy(out.PgBouncer.ImagePullSecrets, in.PgBouncer.ImagePullSecrets)
	}
	if in.PgBouncer.TopologySpreadConstraints != nil {
		out.PgBouncer.TopologySpreadConstraints = make([]corev1.TopologySpreadConstraint, len(in.PgBouncer.TopologySpreadConstraints))
		for i := range in.PgBouncer.TopologySpreadConstraints {
			out.PgBouncer.TopologySpreadConstraints[i] = *in.PgBouncer.TopologySpreadConstraints[i].DeepCopy()
		}
	}
	out.Services.Writer.Annotations = cloneStringMap(in.Services.Writer.Annotations)
	out.Services.Reader.Annotations = cloneStringMap(in.Services.Reader.Annotations)
	out.Services.PerInstances.Annotations = cloneStringMap(in.Services.PerInstances.Annotations)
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
	out.MissingInstances = cloneMissingInstanceStatuses(in.MissingInstances)
	out.Instances = cloneInstanceStatuses(in.Instances)
	out.Conditions = cloneConditions(in.Conditions)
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
