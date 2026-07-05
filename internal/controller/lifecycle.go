package controller

import (
	"context"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func (r *PgBouncerAuroraReconciler) cleanupRemovedInstanceResources(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	plan planner.Output,
	discoveryRan bool,
	missingInstances []v1alpha1.MissingInstanceStatus,
	now metav1.Time,
) ([]v1alpha1.MissingInstanceStatus, error) {
	_ = discoveryRan
	// Never delete anything off untrusted topology; a discovery blip must not be
	// read as an instance removal.
	if !discovery.Trusted {
		return missingInstances, nil
	}
	lifecycle := instanceLifecycleStateFor(resource, plan, missingInstances, now)
	current := discoveredInstanceSet(discovery.Instances)
	remaining := make([]v1alpha1.MissingInstanceStatus, 0, len(missingInstances))
	for _, missing := range missingInstances {
		// Keep tracking anything that reappeared or whose retention has not expired;
		// only actually-due removals fall through to resource deletion.
		if current[missing.InstanceName] || !lifecycle.DeletionDue[missing.InstanceName] {
			remaining = append(remaining, missing)
			continue
		}
		if err := r.deleteInstanceResources(ctx, resource, missing.InstanceName); err != nil {
			return nil, err
		}
	}
	return remaining, nil
}

// removedInstanceReadyForDelete reports the final, hardest gate: an instance is
// only deleted once it has both passed the missing-removal debounce AND then
// outlived removedInstanceRetention. Retention preserves the resources (and the
// operator's ability to observe them) well past the point traffic was detached.
func removedInstanceReadyForDelete(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if !missingRemovalReady(resource, missing, now) {
		return false
	}
	return now.Sub(missing.FirstMissingTime.Time) >= removedInstanceRetention(resource)
}

// missingRemovalReady reports whether a missing instance cleared the debounce:
// seen missing at least removeAfterMissingCount times AND missing for at least
// removeAfterMissingSeconds. Both are required so a brief flap neither detaches
// traffic nor schedules deletion.
func missingRemovalReady(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.InstanceName == "" || missing.MissingCount < missingDebounceThreshold(resource) || missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	return now.Sub(missing.FirstMissingTime.Time) >= missingDebounceWindow(resource)
}

func missingDebounceThreshold(resource *v1alpha1.PgBouncerAurora) int32 {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingCount > 0 {
		return resource.Spec.TopologyPolicy.RemoveAfterMissingCount
	}
	return missingDebounceCount
}

func missingDebounceWindow(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds > 0 {
		return time.Duration(resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds) * time.Second
	}
	return missingDebounceDuration
}

func removedInstanceRetention(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration > 0 {
		return resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration
	}
	return time.Hour
}

type instanceLifecycleState struct {
	Active           map[string]bool
	Disabled         map[string]bool
	MissingPreserved map[string]bool
	TrafficDetached  map[string]bool
	DeletionDue      map[string]bool
}

// instanceLifecycleStateFor classifies every instance into the buckets the rest
// of the reconcile keys off: Active (in the plan), Disabled, MissingPreserved
// (missing but still inside debounce or under failover protection - keep as-is),
// TrafficDetached (crossed the debounce, drop from Service traffic but retain
// resources), and DeletionDue (retention also expired, delete). It is the single
// source of these decisions so drift/apply/detach paths all agree.
func instanceLifecycleStateFor(resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) instanceLifecycleState {
	state := instanceLifecycleState{
		Active:           map[string]bool{},
		Disabled:         map[string]bool{},
		MissingPreserved: map[string]bool{},
		TrafficDetached:  map[string]bool{},
		DeletionDue:      map[string]bool{},
	}
	for _, instance := range plan.Instances {
		if instance.Name == "" {
			continue
		}
		state.Active[instance.Name] = true
		if instance.Disabled {
			state.Disabled[instance.Name] = true
		}
	}
	for _, missing := range missingInstances {
		if missing.InstanceName == "" || state.Active[missing.InstanceName] {
			continue
		}
		// Still debouncing, or the missing instance is the failover-protected old
		// writer: preserve it untouched until the window/debounce clears.
		if !missingRemovalReady(resource, missing, now) || failoverWindowProtectsMissingWriter(resource, missing, now) {
			state.MissingPreserved[missing.InstanceName] = true
			continue
		}
		// Past debounce and past retention: detach traffic and mark for deletion.
		if removedInstanceReadyForDelete(resource, missing, now) {
			state.TrafficDetached[missing.InstanceName] = true
			state.DeletionDue[missing.InstanceName] = true
			continue
		}
		// Past debounce but inside retention: stop serving traffic, keep resources.
		state.TrafficDetached[missing.InstanceName] = true
	}
	return state
}

func (s instanceLifecycleState) DeletionDueAny() bool {
	return len(s.DeletionDue) > 0
}

// failoverWindowProtectsMissingWriter shields the old writer from removal
// bookkeeping while its failover window is open, even if it has gone missing
// from discovery: during the window the old writer may still recover and rejoin
// as a reader, so it must not be detached or deleted early.
func failoverWindowProtectsMissingWriter(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		missing.InstanceName != "" &&
		missing.InstanceName == resource.Status.FailoverWindow.OldWriter &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time) &&
		!removedInstanceReadyForDelete(resource, missing, now)
}

func (r *PgBouncerAuroraReconciler) deleteInstanceResources(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceName string) error {
	name := render.InstanceResourceName(resource.Name, instanceName)
	objects := []client.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
	}
	for _, object := range objects {
		if err := r.Delete(ctx, object); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// missingInstancesFor recomputes the missing-instance debounce records for this
// tick: it drops entries that reappeared (unless retained as RDS-deleting),
// carries forward existing counters, and adds newly-vanished topology members.
// Each candidate's MissingCount and first/last timestamps advance here; a fresh
// RDS "deleting" signal fast-forwards the count to the threshold so the debounce
// is bypassed. It only advances on a fresh trusted discovery.
func missingInstancesFor(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, discoveryRan bool, now metav1.Time) []v1alpha1.MissingInstanceStatus {
	if !discovery.Trusted || !discoveryRan {
		return cloneMissingInstances(resource.Status.MissingInstances)
	}
	current := discoveredInstanceSet(discovery.Instances)
	currentTopology := discoveredTopologyStatus(discovery.Instances)
	currentRDSDeleting := discoveredRDSDeletingReaders(discovery)
	existing := map[string]v1alpha1.MissingInstanceStatus{}
	candidates := map[string]bool{}
	previous := map[string]v1alpha1.InstanceTopologyStatus{}
	for _, topology := range resource.Status.LastKnownTopology.Instances {
		if topology.InstanceName != "" {
			previous[topology.InstanceName] = topology
		}
	}
	for _, missing := range resource.Status.MissingInstances {
		if missing.InstanceName == "" {
			continue
		}
		if current[missing.InstanceName] && !retainCurrentMissingInstance(resource, discovery, missing, currentRDSDeleting[missing.InstanceName]) {
			continue
		}
		existing[missing.InstanceName] = missing
		candidates[missing.InstanceName] = true
	}
	for name := range currentRDSDeleting {
		candidates[name] = true
	}
	for _, topology := range resource.Status.LastKnownTopology.Instances {
		if topology.InstanceName == "" || current[topology.InstanceName] {
			continue
		}
		candidates[topology.InstanceName] = true
	}

	names := make([]string, 0, len(candidates))
	for name := range candidates {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]v1alpha1.MissingInstanceStatus, 0, len(names))
	for _, name := range names {
		item := existing[name]
		item.InstanceName = name
		if topology, ok := currentTopology[name]; ok {
			item = mergeMissingInstanceTopology(item, topology)
		} else if topology, ok := previous[name]; ok {
			item = mergeMissingInstanceTopology(item, topology)
		}
		item.MissingCount++
		// Fresh RDS metadata explicitly reporting the reader as "deleting" is a hard
		// signal: jump the count to the threshold to skip the SQL-discovery debounce
		// and let it be detached/removed this tick.
		if currentRDSDeleting[name] {
			item.Reason = v1alpha1.MissingInstanceReasonRDSDeleting
			if item.MissingCount < missingDebounceThreshold(resource) {
				item.MissingCount = missingDebounceThreshold(resource)
			}
		}
		if shouldBypassMissingDebounceWithRDSMetadata(discovery, previous[name]) && item.MissingCount < missingDebounceThreshold(resource) {
			item.MissingCount = missingDebounceThreshold(resource)
		}
		if item.FirstMissingTime == nil {
			item.FirstMissingTime = cloneTime(now)
		}
		item.LastMissingTime = cloneTime(now)
		out = append(out, item)
	}
	return out
}

func discoveredRDSDeletingReaders(discovery domain.DiscoveryResult) map[string]bool {
	out := map[string]bool{}
	if !discovery.RDSMetadataFresh {
		return out
	}
	for _, instance := range discovery.Instances {
		if instance.Name == "" || instance.Role != domain.RoleReader {
			continue
		}
		status, found := rdsMetadataStatus(discovery.RDSMetadata, instance.Name)
		if found && strings.EqualFold(strings.TrimSpace(status), "deleting") {
			out[instance.Name] = true
		}
	}
	return out
}

// retainCurrentMissingInstance keeps a reader flagged as RDS-deleting on the
// missing list even though SQL discovery sees it again, so a database in the
// middle of deletion is not repeatedly re-added to traffic. It is only released
// once fresh metadata affirmatively shows the instance is no longer "deleting".
func retainCurrentMissingInstance(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, missing v1alpha1.MissingInstanceStatus, currentRDSDeleting bool) bool {
	if missing.Reason != v1alpha1.MissingInstanceReasonRDSDeleting || missing.MissingCount < missingDebounceThreshold(resource) {
		return false
	}
	if currentRDSDeleting {
		return true
	}
	// Without fresh metadata (or with no record for it) we cannot confirm the
	// deletion was cancelled, so err on the side of keeping it retained.
	if !discovery.RDSMetadataFresh {
		return true
	}
	status, found := rdsMetadataStatus(discovery.RDSMetadata, missing.InstanceName)
	if !found {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(status), "deleting")
}

// shouldBypassMissingDebounceWithRDSMetadata reports whether fresh metadata lets
// a reader skip the SQL-discovery debounce. A confirmed "deleting" status does;
// so does the metadata simply not listing the reader anymore (no longer a
// cluster member), both being authoritative removal signals.
func shouldBypassMissingDebounceWithRDSMetadata(discovery domain.DiscoveryResult, topology v1alpha1.InstanceTopologyStatus) bool {
	if topology.InstanceName == "" || topology.Role != v1alpha1.RoleReader || !discovery.RDSMetadataFresh {
		return false
	}
	status, found := rdsMetadataStatus(discovery.RDSMetadata, topology.InstanceName)
	if !found {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(status), "deleting")
}

func rdsMetadataStatus(items []domain.RDSMetadataObservation, instanceName string) (string, bool) {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item.Status, true
		}
	}
	return "", false
}

func mergeMissingInstanceTopology(item v1alpha1.MissingInstanceStatus, topology v1alpha1.InstanceTopologyStatus) v1alpha1.MissingInstanceStatus {
	if item.Endpoint == "" {
		item.Endpoint = topology.Endpoint
	}
	if item.Port == 0 {
		item.Port = topology.Port
	}
	if item.Role == "" {
		item.Role = topology.Role
	}
	if item.AvailabilityZone == "" {
		item.AvailabilityZone = topology.AvailabilityZone
	}
	if item.DbiResourceId == "" {
		item.DbiResourceId = topology.DbiResourceId
	}
	return item
}
