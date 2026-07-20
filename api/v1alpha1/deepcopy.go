// Manual DeepCopy implementations for the CRD types. Kept by hand so the
// file list stays fixed; update together with types.go in the same batch.
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// DeepCopyObject implements runtime.Object.
func (in *PgBouncerAurora) DeepCopyObject() runtime.Object {
	out := new(PgBouncerAurora)
	in.DeepCopyInto(out)
	return out
}

// DeepCopy returns a deep copy of the resource.
func (in *PgBouncerAurora) DeepCopy() *PgBouncerAurora {
	out := new(PgBouncerAurora)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver into out.
func (in *PgBouncerAurora) DeepCopyInto(out *PgBouncerAurora) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	in.Status.DeepCopyInto(&out.Status)
}

// DeepCopyObject implements runtime.Object.
func (in *PgBouncerAuroraList) DeepCopyObject() runtime.Object {
	out := new(PgBouncerAuroraList)
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]PgBouncerAurora, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
	return out
}

// DeepCopyInto copies the spec into out.
func (in *PgBouncerAuroraSpec) DeepCopyInto(out *PgBouncerAuroraSpec) {
	*out = *in
	in.Agent.DeepCopyInto(&out.Agent)
	in.PgBouncer.DeepCopyInto(&out.PgBouncer)
	in.Services.DeepCopyInto(&out.Services)
}

// DeepCopyInto copies the pgbouncer spec into out.
func (in *PgBouncerSpec) DeepCopyInto(out *PgBouncerSpec) {
	*out = *in
	in.Config.DeepCopyInto(&out.Config)
	in.WorkloadSpec.DeepCopyInto(&out.WorkloadSpec)
	in.Writer.DeepCopyInto(&out.Writer)
	in.Reader.DeepCopyInto(&out.Reader)
}

// DeepCopyInto copies the agent spec into out.
func (in *AgentSpec) DeepCopyInto(out *AgentSpec) {
	*out = *in
	in.Resources.DeepCopyInto(&out.Resources)
}

// DeepCopyInto copies the config into out.
func (in *PgBouncerConfigSpec) DeepCopyInto(out *PgBouncerConfigSpec) {
	out.PgBouncer = copyStringMap(in.PgBouncer)
	out.Databases = copyStringMapMap(in.Databases)
	out.Users = copyStringMapMap(in.Users)
	out.Peers = copyStringMapMap(in.Peers)
}

// DeepCopyInto copies the role override into out.
func (in *RoleOverrideSpec) DeepCopyInto(out *RoleOverrideSpec) {
	*out = *in
	in.Config.DeepCopyInto(&out.Config)
	if in.Replicas != nil {
		value := *in.Replicas
		out.Replicas = &value
	}
	in.DeploymentMetadata.DeepCopyInto(&out.DeploymentMetadata)
	in.PodMetadata.DeepCopyInto(&out.PodMetadata)
	out.NodeSelector = copyStringMap(in.NodeSelector)
	if in.Affinity != nil {
		out.Affinity = in.Affinity.DeepCopy()
	}
	if in.Tolerations != nil {
		out.Tolerations = make([]corev1.Toleration, len(in.Tolerations))
		for i := range in.Tolerations {
			in.Tolerations[i].DeepCopyInto(&out.Tolerations[i])
		}
	}
	if in.TopologySpreadConstraints != nil {
		out.TopologySpreadConstraints = make([]corev1.TopologySpreadConstraint, len(in.TopologySpreadConstraints))
		for i := range in.TopologySpreadConstraints {
			in.TopologySpreadConstraints[i].DeepCopyInto(&out.TopologySpreadConstraints[i])
		}
	}
	in.Resources.DeepCopyInto(&out.Resources)
	if in.PodDisruptionBudget != nil {
		out.PodDisruptionBudget = new(PodDisruptionBudgetSpec)
		in.PodDisruptionBudget.DeepCopyInto(out.PodDisruptionBudget)
	}
}

// DeepCopyInto copies workload configuration into out.
func (in *WorkloadSpec) DeepCopyInto(out *WorkloadSpec) {
	*out = *in
	if in.Replicas != nil {
		value := *in.Replicas
		out.Replicas = &value
	}
	in.DeploymentMetadata.DeepCopyInto(&out.DeploymentMetadata)
	in.PodMetadata.DeepCopyInto(&out.PodMetadata)
	if in.Strategy != nil {
		out.Strategy = in.Strategy.DeepCopy()
	}
	if in.MinReadySeconds != nil {
		value := *in.MinReadySeconds
		out.MinReadySeconds = &value
	}
	if in.RevisionHistoryLimit != nil {
		value := *in.RevisionHistoryLimit
		out.RevisionHistoryLimit = &value
	}
	if in.ProgressDeadlineSeconds != nil {
		value := *in.ProgressDeadlineSeconds
		out.ProgressDeadlineSeconds = &value
	}
	if in.TerminationGracePeriodSeconds != nil {
		value := *in.TerminationGracePeriodSeconds
		out.TerminationGracePeriodSeconds = &value
	}
	if in.ImagePullSecrets != nil {
		out.ImagePullSecrets = append([]corev1.LocalObjectReference(nil), in.ImagePullSecrets...)
	}
	out.NodeSelector = copyStringMap(in.NodeSelector)
	if in.Affinity != nil {
		out.Affinity = in.Affinity.DeepCopy()
	}
	if in.Tolerations != nil {
		out.Tolerations = make([]corev1.Toleration, len(in.Tolerations))
		for i := range in.Tolerations {
			in.Tolerations[i].DeepCopyInto(&out.Tolerations[i])
		}
	}
	if in.TopologySpreadConstraints != nil {
		out.TopologySpreadConstraints = make([]corev1.TopologySpreadConstraint, len(in.TopologySpreadConstraints))
		for i := range in.TopologySpreadConstraints {
			in.TopologySpreadConstraints[i].DeepCopyInto(&out.TopologySpreadConstraints[i])
		}
	}
	if in.PreemptionPolicy != nil {
		value := *in.PreemptionPolicy
		out.PreemptionPolicy = &value
	}
	if in.RuntimeClassName != nil {
		value := *in.RuntimeClassName
		out.RuntimeClassName = &value
	}
	if in.HostAliases != nil {
		out.HostAliases = make([]corev1.HostAlias, len(in.HostAliases))
		for i := range in.HostAliases {
			in.HostAliases[i].DeepCopyInto(&out.HostAliases[i])
		}
	}
	if in.DNSConfig != nil {
		out.DNSConfig = in.DNSConfig.DeepCopy()
	}
	if in.ReadinessGates != nil {
		out.ReadinessGates = append([]corev1.PodReadinessGate(nil), in.ReadinessGates...)
	}
	if in.EnableServiceLinks != nil {
		value := *in.EnableServiceLinks
		out.EnableServiceLinks = &value
	}
	if in.PodSecurityContext != nil {
		out.PodSecurityContext = in.PodSecurityContext.DeepCopy()
	}
	out.Command = copyStringSlice(in.Command)
	out.Args = copyStringSlice(in.Args)
	if in.Env != nil {
		out.Env = make([]corev1.EnvVar, len(in.Env))
		for i := range in.Env {
			in.Env[i].DeepCopyInto(&out.Env[i])
		}
	}
	if in.EnvFrom != nil {
		out.EnvFrom = make([]corev1.EnvFromSource, len(in.EnvFrom))
		for i := range in.EnvFrom {
			in.EnvFrom[i].DeepCopyInto(&out.EnvFrom[i])
		}
	}
	in.Resources.DeepCopyInto(&out.Resources)
	if in.ContainerSecurityContext != nil {
		out.ContainerSecurityContext = in.ContainerSecurityContext.DeepCopy()
	}
	if in.Lifecycle != nil {
		out.Lifecycle = in.Lifecycle.DeepCopy()
	}
	if in.LivenessProbe != nil {
		out.LivenessProbe = in.LivenessProbe.DeepCopy()
	}
	if in.ReadinessProbe != nil {
		out.ReadinessProbe = in.ReadinessProbe.DeepCopy()
	}
	if in.StartupProbe != nil {
		out.StartupProbe = in.StartupProbe.DeepCopy()
	}
	if in.VolumeMounts != nil {
		out.VolumeMounts = make([]corev1.VolumeMount, len(in.VolumeMounts))
		for i := range in.VolumeMounts {
			in.VolumeMounts[i].DeepCopyInto(&out.VolumeMounts[i])
		}
	}
	if in.ExtraInitContainers != nil {
		out.ExtraInitContainers = copyContainers(in.ExtraInitContainers)
	}
	if in.Sidecars != nil {
		out.Sidecars = copyContainers(in.Sidecars)
	}
	if in.Volumes != nil {
		out.Volumes = copyVolumes(in.Volumes)
	}
	if in.PodDisruptionBudget != nil {
		out.PodDisruptionBudget = new(PodDisruptionBudgetSpec)
		in.PodDisruptionBudget.DeepCopyInto(out.PodDisruptionBudget)
	}
}

// DeepCopyInto copies caller-owned template metadata into out.
func (in *TemplateMetadataSpec) DeepCopyInto(out *TemplateMetadataSpec) {
	*out = *in
	out.Labels = copyStringMap(in.Labels)
	out.Annotations = copyStringMap(in.Annotations)
}

// DeepCopyInto copies the PDB template into out.
func (in *PodDisruptionBudgetSpec) DeepCopyInto(out *PodDisruptionBudgetSpec) {
	*out = *in
	if in.MinAvailable != nil {
		value := *in.MinAvailable
		out.MinAvailable = &value
	}
	if in.MaxUnavailable != nil {
		value := *in.MaxUnavailable
		out.MaxUnavailable = &value
	}
	if in.UnhealthyPodEvictionPolicy != nil {
		value := *in.UnhealthyPodEvictionPolicy
		out.UnhealthyPodEvictionPolicy = &value
	}
}

// DeepCopyInto copies service templates into out.
func (in *ServicesSpec) DeepCopyInto(out *ServicesSpec) {
	*out = *in
	in.Writer.DeepCopyInto(&out.Writer)
	in.Reader.DeepCopyInto(&out.Reader)
}

// DeepCopyInto copies one service template into out.
func (in *ServiceSpec) DeepCopyInto(out *ServiceSpec) {
	*out = *in
	out.Labels = copyStringMap(in.Labels)
	out.Annotations = copyStringMap(in.Annotations)
	if in.Port != nil {
		value := *in.Port
		out.Port = &value
	}
	if in.AppProtocol != nil {
		value := *in.AppProtocol
		out.AppProtocol = &value
	}
	if in.NodePort != nil {
		value := *in.NodePort
		out.NodePort = &value
	}
	if in.SessionAffinityConfig != nil {
		out.SessionAffinityConfig = in.SessionAffinityConfig.DeepCopy()
	}
	if in.InternalTrafficPolicy != nil {
		value := *in.InternalTrafficPolicy
		out.InternalTrafficPolicy = &value
	}
	if in.LoadBalancerClass != nil {
		value := *in.LoadBalancerClass
		out.LoadBalancerClass = &value
	}
	out.LoadBalancerSourceRanges = copyStringSlice(in.LoadBalancerSourceRanges)
	if in.AllocateLoadBalancerNodePorts != nil {
		value := *in.AllocateLoadBalancerNodePorts
		out.AllocateLoadBalancerNodePorts = &value
	}
	if in.HealthCheckNodePort != nil {
		value := *in.HealthCheckNodePort
		out.HealthCheckNodePort = &value
	}
	out.ExternalIPs = copyStringSlice(in.ExternalIPs)
	if in.IPFamilyPolicy != nil {
		value := *in.IPFamilyPolicy
		out.IPFamilyPolicy = &value
	}
	if in.IPFamilies != nil {
		out.IPFamilies = append([]corev1.IPFamily(nil), in.IPFamilies...)
	}
	if in.ExternalDNS != nil {
		out.ExternalDNS = new(ExternalDNSSpec)
		in.ExternalDNS.DeepCopyInto(out.ExternalDNS)
	}
}

// DeepCopyInto copies the external-dns template into out.
func (in *ExternalDNSSpec) DeepCopyInto(out *ExternalDNSSpec) {
	*out = *in
	out.Hostnames = copyStringSlice(in.Hostnames)
	if in.TTL != nil {
		value := *in.TTL
		out.TTL = &value
	}
}

func copyContainers(in []corev1.Container) []corev1.Container {
	out := make([]corev1.Container, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func copyVolumes(in []corev1.Volume) []corev1.Volume {
	out := make([]corev1.Volume, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

// DeepCopyInto copies the status into out.
func (in *PgBouncerAuroraStatus) DeepCopyInto(out *PgBouncerAuroraStatus) {
	*out = *in
	out.Topology.Readers = copyStringSlice(in.Topology.Readers)
	out.Topology.Conflicts = copyStringSlice(in.Topology.Conflicts)
	out.Topology.PendingReaders = copyTimeMap(in.Topology.PendingReaders)
	out.Topology.LastDiscovery.Readers = copyStringSlice(in.Topology.LastDiscovery.Readers)
	out.Topology.LastDiscovery.Endpoints = copyStringMap(in.Topology.LastDiscovery.Endpoints)
	if in.Topology.LastDiscovery.ObservedAt != nil {
		out.Topology.LastDiscovery.ObservedAt = in.Topology.LastDiscovery.ObservedAt.DeepCopy()
	}
	out.Topology.Health = copyHealthMap(in.Topology.Health)
	out.Topology.Streaks.ReaderMissing = copyInt32Map(in.Topology.Streaks.ReaderMissing)
	out.Topology.Streaks.ReaderMissingSince = copyTimeMap(in.Topology.Streaks.ReaderMissingSince)
	out.Desired.Writer.Hosts = copyStringSlice(in.Desired.Writer.Hosts)
	out.Desired.Reader.Hosts = copyStringSlice(in.Desired.Reader.Hosts)
	if in.Transition.Since != nil {
		out.Transition.Since = in.Transition.Since.DeepCopy()
	}
	if in.Failover.SwitchedAt != nil {
		out.Failover.SwitchedAt = in.Failover.SwitchedAt.DeepCopy()
	}
	if in.BlueGreen.SwitchedAt != nil {
		out.BlueGreen.SwitchedAt = in.BlueGreen.SwitchedAt.DeepCopy()
	}
	if in.BlueGreen.ConfirmedAt != nil {
		out.BlueGreen.ConfirmedAt = in.BlueGreen.ConfirmedAt.DeepCopy()
	}
	if in.BlueGreen.StartSnapshot != nil {
		value := *in.BlueGreen.StartSnapshot
		out.BlueGreen.StartSnapshot = &value
		if in.BlueGreen.StartSnapshot.ObservedAt != nil {
			out.BlueGreen.StartSnapshot.ObservedAt = in.BlueGreen.StartSnapshot.ObservedAt.DeepCopy()
		}
		if in.BlueGreen.StartSnapshot.FrozenAt != nil {
			out.BlueGreen.StartSnapshot.FrozenAt = in.BlueGreen.StartSnapshot.FrozenAt.DeepCopy()
		}
		if in.BlueGreen.StartSnapshot.Lanes != nil {
			out.BlueGreen.StartSnapshot.Lanes = make([]BlueGreenLaneSnapshotStatus, len(in.BlueGreen.StartSnapshot.Lanes))
			copy(out.BlueGreen.StartSnapshot.Lanes, in.BlueGreen.StartSnapshot.Lanes)
			for i := range out.BlueGreen.StartSnapshot.Lanes {
				if in.BlueGreen.StartSnapshot.Lanes[i].ObservedAt != nil {
					out.BlueGreen.StartSnapshot.Lanes[i].ObservedAt = in.BlueGreen.StartSnapshot.Lanes[i].ObservedAt.DeepCopy()
				}
				if in.BlueGreen.StartSnapshot.Lanes[i].Members != nil {
					out.BlueGreen.StartSnapshot.Lanes[i].Members = append([]BlueGreenSnapshotMemberStatus(nil), in.BlueGreen.StartSnapshot.Lanes[i].Members...)
				}
			}
		}
	}
	if in.BlueGreen.Coordinates != nil {
		out.BlueGreen.Coordinates = &BlueGreenCoordinateSetStatus{}
		out.BlueGreen.Coordinates.Members = make([]BlueGreenMemberCoordinateStatus, len(in.BlueGreen.Coordinates.Members))
		copy(out.BlueGreen.Coordinates.Members, in.BlueGreen.Coordinates.Members)
		for i := range out.BlueGreen.Coordinates.Members {
			input := &in.BlueGreen.Coordinates.Members[i]
			output := &out.BlueGreen.Coordinates.Members[i]
			if input.ObservedAt != nil {
				output.ObservedAt = input.ObservedAt.DeepCopy()
			}
			output.MemberHealth = copyHealthStatus(input.MemberHealth)
			output.AddressHealth = copyHealthStatus(input.AddressHealth)
			if input.Candidate != nil {
				candidate := *input.Candidate
				output.Candidate = &candidate
				if input.Candidate.ObservedAt != nil {
					output.Candidate.ObservedAt = input.Candidate.ObservedAt.DeepCopy()
				}
				output.Candidate.Gate = copyCandidateGate(input.Candidate.Gate)
			}
			if input.Missing != nil {
				missing := *input.Missing
				output.Missing = &missing
			}
			output.WriterRoleGate = copyWriterRoleGate(input.WriterRoleGate)
		}
	}
	if in.BlueGreen.TargetCoordinates != nil {
		out.BlueGreen.TargetCoordinates = make([]BlueGreenTargetCoordinateStatus, len(in.BlueGreen.TargetCoordinates))
		copy(out.BlueGreen.TargetCoordinates, in.BlueGreen.TargetCoordinates)
		for i := range out.BlueGreen.TargetCoordinates {
			if in.BlueGreen.TargetCoordinates[i].ObservedAt != nil {
				value := *in.BlueGreen.TargetCoordinates[i].ObservedAt
				out.BlueGreen.TargetCoordinates[i].ObservedAt = &value
			}
			if in.BlueGreen.TargetCoordinates[i].AddressHealth.FailingSince != nil {
				out.BlueGreen.TargetCoordinates[i].AddressHealth.FailingSince = in.BlueGreen.TargetCoordinates[i].AddressHealth.FailingSince.DeepCopy()
			}
			if in.BlueGreen.TargetCoordinates[i].AddressHealth.RecoveringSince != nil {
				out.BlueGreen.TargetCoordinates[i].AddressHealth.RecoveringSince = in.BlueGreen.TargetCoordinates[i].AddressHealth.RecoveringSince.DeepCopy()
			}
			if in.BlueGreen.TargetCoordinates[i].AddressHealth.LastObservedAt != nil {
				out.BlueGreen.TargetCoordinates[i].AddressHealth.LastObservedAt = in.BlueGreen.TargetCoordinates[i].AddressHealth.LastObservedAt.DeepCopy()
			}
		}
	}
	if in.BlueGreen.ImmediateAttempt != nil {
		value := *in.BlueGreen.ImmediateAttempt
		out.BlueGreen.ImmediateAttempt = &value
	}
	if in.BlueGreen.MetadataFunc != nil {
		value := *in.BlueGreen.MetadataFunc
		out.BlueGreen.MetadataFunc = &value
		if in.BlueGreen.MetadataFunc.ObservedAt != nil {
			out.BlueGreen.MetadataFunc.ObservedAt = in.BlueGreen.MetadataFunc.ObservedAt.DeepCopy()
		}
	}
	if in.BlueGreen.TargetDiscovery != nil {
		value := *in.BlueGreen.TargetDiscovery
		out.BlueGreen.TargetDiscovery = &value
		out.BlueGreen.TargetDiscovery.Readers = copyStringSlice(in.BlueGreen.TargetDiscovery.Readers)
		out.BlueGreen.TargetDiscovery.Endpoints = copyStringMap(in.BlueGreen.TargetDiscovery.Endpoints)
		if in.BlueGreen.TargetDiscovery.ObservedAt != nil {
			out.BlueGreen.TargetDiscovery.ObservedAt = in.BlueGreen.TargetDiscovery.ObservedAt.DeepCopy()
		}
	}
	out.ReaderSet.Added = copyStringSlice(in.ReaderSet.Added)
	out.ReaderSet.Removed = copyStringSlice(in.ReaderSet.Removed)
	if in.RDSObservation.ObservedAt != nil {
		out.RDSObservation.ObservedAt = in.RDSObservation.ObservedAt.DeepCopy()
	}
	if in.RDS.RefreshedAt != nil {
		out.RDS.RefreshedAt = in.RDS.RefreshedAt.DeepCopy()
	}
	if in.RDS.BluegreenRefreshedAt != nil {
		out.RDS.BluegreenRefreshedAt = in.RDS.BluegreenRefreshedAt.DeepCopy()
	}
	if in.RDS.Instances != nil {
		out.RDS.Instances = make(map[string]RDSInstanceStatus, len(in.RDS.Instances))
		for k, v := range in.RDS.Instances {
			out.RDS.Instances[k] = v
		}
	}
	if in.RDS.BlueGreen.Relations != nil {
		out.RDS.BlueGreen.Relations = make([]BlueGreenRelationStatus, len(in.RDS.BlueGreen.Relations))
		copy(out.RDS.BlueGreen.Relations, in.RDS.BlueGreen.Relations)
	}
	if in.RDS.BlueGreen.TargetMembers != nil {
		out.RDS.BlueGreen.TargetMembers = make([]RDSBlueGreenTargetMember, len(in.RDS.BlueGreen.TargetMembers))
		copy(out.RDS.BlueGreen.TargetMembers, in.RDS.BlueGreen.TargetMembers)
	}
	if in.RDS.BlueGreen.TargetInventory != nil {
		out.RDS.BlueGreen.TargetInventory = make(map[string]RDSBlueGreenTargetMetadataStatus, len(in.RDS.BlueGreen.TargetInventory))
		for key, value := range in.RDS.BlueGreen.TargetInventory {
			out.RDS.BlueGreen.TargetInventory[key] = value
		}
	}
	if in.OperatorClaim.ClaimedAt != nil {
		out.OperatorClaim.ClaimedAt = in.OperatorClaim.ClaimedAt.DeepCopy()
	}
	if in.Conditions != nil {
		out.Conditions = make([]metav1.Condition, len(in.Conditions))
		for i := range in.Conditions {
			in.Conditions[i].DeepCopyInto(&out.Conditions[i])
		}
	}
}

func copyStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyStringMapMap(in map[string]map[string]string) map[string]map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]map[string]string, len(in))
	for key, value := range in {
		out[key] = copyStringMap(value)
	}
	return out
}

func copyInt32Map(in map[string]int32) map[string]int32 {
	if in == nil {
		return nil
	}
	out := make(map[string]int32, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyTimeMap(in map[string]metav1.Time) map[string]metav1.Time {
	if in == nil {
		return nil
	}
	out := make(map[string]metav1.Time, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyHealthMap(in map[string]InstanceHealthStatus) map[string]InstanceHealthStatus {
	if in == nil {
		return nil
	}
	out := make(map[string]InstanceHealthStatus, len(in))
	for key, value := range in {
		out[key] = copyHealthStatus(value)
	}
	return out
}

func copyHealthStatus(in InstanceHealthStatus) InstanceHealthStatus {
	out := in
	if in.FailingSince != nil {
		out.FailingSince = in.FailingSince.DeepCopy()
	}
	if in.RecoveringSince != nil {
		out.RecoveringSince = in.RecoveringSince.DeepCopy()
	}
	if in.LastObservedAt != nil {
		out.LastObservedAt = in.LastObservedAt.DeepCopy()
	}
	return out
}

func copyCandidateGate(in BlueGreenCandidateGateStatus) BlueGreenCandidateGateStatus {
	out := in
	if in.SucceedingSince != nil {
		out.SucceedingSince = in.SucceedingSince.DeepCopy()
	}
	if in.FailingSince != nil {
		out.FailingSince = in.FailingSince.DeepCopy()
	}
	if in.LastObservedAt != nil {
		out.LastObservedAt = in.LastObservedAt.DeepCopy()
	}
	return out
}

func copyWriterRoleGate(in BlueGreenWriterRoleGateStatus) BlueGreenWriterRoleGateStatus {
	out := in
	if in.WritableSince != nil {
		out.WritableSince = in.WritableSince.DeepCopy()
	}
	if in.NonWritableSince != nil {
		out.NonWritableSince = in.NonWritableSince.DeepCopy()
	}
	if in.LastObservedAt != nil {
		out.LastObservedAt = in.LastObservedAt.DeepCopy()
	}
	return out
}

func copyStringSlice(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
