package domain

import (
	"time"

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

// StringSet builds a membership set from a string slice.
func StringSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

// FailoverWindowActive reports whether the CR status carries a failover window
// that has not expired yet. A zero now is treated as inactive.
func FailoverWindowActive(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time)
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
// via spec.pgbouncer.instanceOverrides.
func InstanceDisabled(spec v1alpha1.PgBouncerSpec, instanceName string) bool {
	for _, override := range spec.InstanceOverrides {
		if override.Name == instanceName && override.Enabled != nil && !*override.Enabled {
			return true
		}
	}
	return false
}

// DesiredReplicas resolves the desired PgBouncer replica count for an
// instance: per-instance override first, then spec.pgbouncer.replicas,
// defaulting to 1.
func DesiredReplicas(spec v1alpha1.PgBouncerSpec, instanceName string) int32 {
	replicas := int32(1)
	if spec.Replicas != nil && *spec.Replicas > 0 {
		replicas = *spec.Replicas
	}
	for _, override := range spec.InstanceOverrides {
		if override.Name == instanceName && override.Replicas > 0 {
			return override.Replicas
		}
	}
	return replicas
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

// CloneMissingInstances deep-copies a missing-instance list, including the
// time pointers, so callers can mutate their copy without corrupting status.
func CloneMissingInstances(in []v1alpha1.MissingInstanceStatus) []v1alpha1.MissingInstanceStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]v1alpha1.MissingInstanceStatus, len(in))
	copy(out, in)
	for i := range out {
		out[i].FirstMissingTime = CloneTimePtr(in[i].FirstMissingTime)
		out[i].LastMissingTime = CloneTimePtr(in[i].LastMissingTime)
	}
	return out
}

// CloneTime copies a time value into a fresh pointer.
func CloneTime(value metav1.Time) *metav1.Time {
	out := value
	return &out
}

// CloneTimePtr copies an optional time pointer.
func CloneTimePtr(value *metav1.Time) *metav1.Time {
	if value == nil {
		return nil
	}
	out := *value
	return &out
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

// CloneStrings copies a string slice; nil stays nil.
func CloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
