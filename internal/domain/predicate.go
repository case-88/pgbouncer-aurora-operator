package domain

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// This file holds topology/lifecycle predicates shared by the planner (decide
// layer) and the controller (apply layer). Before it existed each side kept
// its own copy because the planner cannot import the controller. Everything
// here must stay free of Kubernetes client dependencies so both layers can
// use it.

const (
	// Defaults backing spec.topologyPolicy.removeAfterMissingCount /
	// removeAfterMissingSeconds / removedInstanceRetention when unset.
	defaultMissingDebounceCount     int32 = 3
	defaultMissingDebounceDuration        = 10 * time.Second
	defaultRemovedInstanceRetention       = time.Hour
)

// SingleDiscoveredWriter returns the writer name only when discovery observed
// exactly one writer. Zero or multiple writers return "" — an ambiguous
// topology must never be treated as a writer change.
func SingleDiscoveredWriter(instances []InstanceObservation) string {
	writer := ""
	for _, instance := range instances {
		if instance.Role != RoleWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = instance.Name
	}
	return writer
}

// RDSMetadataStatus looks up the RDS instance status (e.g. "deleting") for an
// instance name in the cached metadata observations.
func RDSMetadataStatus(items []RDSMetadataObservation, instanceName string) (string, bool) {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item.Status, true
		}
	}
	return "", false
}

// InstanceAllPodsReady reports whether every desired pod of the instance's
// Deployment is Ready. Zero desired replicas count as ready.
func InstanceAllPodsReady(instance InstancePlan) bool {
	return instance.Replicas <= 0 || instance.ReadyReplicas >= instance.Replicas
}

// FailoverWindowActive reports whether the CR status carries a failover window
// that has not expired yet. A zero now is treated as inactive.
func FailoverWindowActive(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time)
}

// BlueGreenWindowActive reports whether a confirmed blue/green switchover's
// special-handling window is open. A suspected window is intentionally not
// included: suspicion only accelerates observation and never suppresses
// failover.
func BlueGreenWindowActive(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		!resource.Status.BlueGreenWindow.Suspected &&
		resource.Status.BlueGreenWindow.ExpiresAt != nil &&
		resource.Status.BlueGreenWindow.ExpiresAt.After(now.Time)
}

// BlueGreenSuspicionWindowActive reports whether the early source-1 window is
// open. It drives fast cadence only; it is not an ownership window.
func BlueGreenSuspicionWindowActive(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		resource.Status.BlueGreenWindow.Suspected &&
		resource.Status.BlueGreenWindow.ExpiresAt != nil &&
		resource.Status.BlueGreenWindow.ExpiresAt.After(now.Time)
}

// FastModeWindowActive reports whether any special-handling window that
// demands the fast (100ms) discovery/monitor cadence is open: a failover
// window or a blue/green window. Both track sub-second topology movement.
func FastModeWindowActive(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return FailoverWindowActive(resource, now) || BlueGreenWindowActive(resource, now) || BlueGreenSuspicionWindowActive(resource, now)
}

// RemoveAfterMissingCount returns spec.topologyPolicy.removeAfterMissingCount
// or the default debounce count.
func RemoveAfterMissingCount(resource *v1alpha1.PgBouncerAurora) int32 {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingCount > 0 {
		return resource.Spec.TopologyPolicy.RemoveAfterMissingCount
	}
	return defaultMissingDebounceCount
}

// RemoveAfterMissingDuration returns spec.topologyPolicy.removeAfterMissingSeconds
// as a duration, or the default debounce window.
func RemoveAfterMissingDuration(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds > 0 {
		return time.Duration(resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds) * time.Second
	}
	return defaultMissingDebounceDuration
}

// MissingRemovalReady reports whether a missing instance cleared the debounce:
// seen missing at least removeAfterMissingCount times AND missing for at least
// removeAfterMissingSeconds. Both are required so a brief flap neither
// detaches traffic nor schedules deletion.
func MissingRemovalReady(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.InstanceName == "" || missing.MissingCount < RemoveAfterMissingCount(resource) || missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	return now.Sub(missing.FirstMissingTime.Time) >= RemoveAfterMissingDuration(resource)
}

// RemovedInstanceRetention returns spec.topologyPolicy.removedInstanceRetention
// or the default retention for resources of a removed instance.
func RemovedInstanceRetention(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource != nil && resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration > 0 {
		return resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration
	}
	return defaultRemovedInstanceRetention
}

// MissingRetentionExpired reports whether a missing instance has been gone
// longer than the removed-instance retention.
func MissingRetentionExpired(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	return now.Sub(missing.FirstMissingTime.Time) >= RemovedInstanceRetention(resource)
}

// MissingInstanceReason returns the recorded missing reason for an instance
// name, or "" when the instance is not in the missing list.
func MissingInstanceReason(items []v1alpha1.MissingInstanceStatus, instanceName string) string {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item.Reason
		}
	}
	return ""
}

// InstanceDisabled reports whether the operator user disabled this instance
// via spec.pgbouncer.reader.instanceOverrides.
func InstanceDisabled(spec v1alpha1.PgBouncerSpec, instanceName string) bool {
	for _, override := range spec.Reader.InstanceOverrides {
		if override.Name == instanceName && override.Enabled != nil && !*override.Enabled {
			return true
		}
	}
	return false
}

// DesiredReplicas resolves the desired PgBouncer replica count for a reader
// instance from the effective (common -> reader -> per-reader) workload,
// defaulting to 1.
func DesiredReplicas(spec v1alpha1.PgBouncerSpec, instanceName string) int32 {
	if r := EffectiveWorkload(spec, instanceName, false).Replicas; r != nil && *r > 0 {
		return *r
	}
	return 1
}

// EffectiveWorkload resolves the Deployment/Pod configuration for one instance
// by layering, most-specific-wins, the role and per-reader overrides over the
// common base: the writer takes spec.pgbouncer + spec.pgbouncer.writer; every
// reader takes spec.pgbouncer + spec.pgbouncer.reader + its matching
// reader.instanceOverrides entry. A set field overrides the base (maps merge by
// key, slices replace when non-empty, everything else replaces when set).
func EffectiveWorkload(spec v1alpha1.PgBouncerSpec, instanceName string, writer bool) v1alpha1.PgBouncerWorkloadSpec {
	out := spec.PgBouncerWorkloadSpec
	if writer {
		return mergeWorkload(out, spec.Writer.PgBouncerWorkloadSpec)
	}
	out = mergeWorkload(out, spec.Reader.PgBouncerWorkloadSpec)
	for _, override := range spec.Reader.InstanceOverrides {
		if override.Name == instanceName {
			out = mergeWorkload(out, override.PgBouncerWorkloadSpec)
		}
	}
	return out
}

func mergeWorkload(base, override v1alpha1.PgBouncerWorkloadSpec) v1alpha1.PgBouncerWorkloadSpec {
	out := base
	if override.Replicas != nil {
		out.Replicas = override.Replicas
	}
	if override.TerminationGracePeriodSeconds != nil {
		out.TerminationGracePeriodSeconds = override.TerminationGracePeriodSeconds
	}
	if resourcesSet(override.Resources) {
		out.Resources = override.Resources
	}
	out.Labels = mergeStringMap(out.Labels, override.Labels)
	out.Annotations = mergeStringMap(out.Annotations, override.Annotations)
	out.NodeSelector = mergeStringMap(out.NodeSelector, override.NodeSelector)
	if override.ServiceAccountName != "" {
		out.ServiceAccountName = override.ServiceAccountName
	}
	if override.Affinity != nil {
		out.Affinity = override.Affinity
	}
	if len(override.Tolerations) > 0 {
		out.Tolerations = override.Tolerations
	}
	if override.PriorityClassName != "" {
		out.PriorityClassName = override.PriorityClassName
	}
	if override.RuntimeClassName != "" {
		out.RuntimeClassName = override.RuntimeClassName
	}
	if override.PodSecurityContext != nil {
		out.PodSecurityContext = override.PodSecurityContext
	}
	if override.ContainerSecurityContext != nil {
		out.ContainerSecurityContext = override.ContainerSecurityContext
	}
	if override.LivenessProbe != nil {
		out.LivenessProbe = override.LivenessProbe
	}
	if override.ReadinessProbe != nil {
		out.ReadinessProbe = override.ReadinessProbe
	}
	if len(override.Sidecars) > 0 {
		out.Sidecars = override.Sidecars
	}
	if len(override.Volumes) > 0 {
		out.Volumes = override.Volumes
	}
	if len(override.VolumeMounts) > 0 {
		out.VolumeMounts = override.VolumeMounts
	}
	if len(override.ImagePullSecrets) > 0 {
		out.ImagePullSecrets = override.ImagePullSecrets
	}
	if len(override.TopologySpreadConstraints) > 0 {
		out.TopologySpreadConstraints = override.TopologySpreadConstraints
	}
	return out
}

func resourcesSet(r corev1.ResourceRequirements) bool {
	return len(r.Requests) > 0 || len(r.Limits) > 0 || len(r.Claims) > 0
}

// mergeStringMap returns base with override's keys applied on top; a nil result
// stays nil so callers treat "no map" and "empty map" alike.
func mergeStringMap(base, override map[string]string) map[string]string {
	if len(override) == 0 {
		return base
	}
	out := make(map[string]string, len(base)+len(override))
	for key, value := range base {
		out[key] = value
	}
	for key, value := range override {
		out[key] = value
	}
	return out
}

// DiscoveredInstanceSet builds a name set of the discovered instances.
func DiscoveredInstanceSet(instances []InstanceObservation) map[string]bool {
	out := make(map[string]bool, len(instances))
	for _, instance := range instances {
		if instance.Name != "" {
			out[instance.Name] = true
		}
	}
	return out
}

// RemovedInstanceReadyForDelete reports the final, hardest gate: an instance
// is only deleted once it has both passed the missing-removal debounce AND
// then outlived removedInstanceRetention. Retention preserves the resources
// (and the operator's ability to observe them) well past the point traffic
// was detached.
func RemovedInstanceReadyForDelete(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	return MissingRemovalReady(resource, missing, now) && MissingRetentionExpired(resource, missing, now)
}

// SingleTopologyWriter returns the writer name only when the recorded
// topology carries exactly one writer, mirroring SingleDiscoveredWriter for
// status snapshots.
func SingleTopologyWriter(instances []v1alpha1.InstanceTopologyStatus) string {
	writer := ""
	for _, instance := range instances {
		if instance.Role != v1alpha1.RoleWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = instance.InstanceName
	}
	return writer
}
