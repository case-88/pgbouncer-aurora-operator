// reader.go decides a reader's traffic across its lifecycle:
//   - admission: a rediscovered reader name may be a physically different
//     instance (DbiResourceId), so traffic waits for fresh RDS metadata;
//   - removal: the missing-instance debounce, the fresh RDS "deleting" fast path
//     to traffic=none, and the lifecycle classification (preserved -> detached ->
//     deletion due) the apply layer executes.
package topology

import (
	"sort"
	"strings"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func readerTrafficSuppressed(input Input, observed domain.InstanceObservation) bool {
	if observed.Name == "" || observed.Role != domain.RoleReader {
		return false
	}
	if input.RDSMetadataFresh {
		status, found := domain.RDSMetadataStatus(input.RDSMetadata, observed.Name)
		if found && strings.EqualFold(strings.TrimSpace(status), "deleting") {
			return true
		}
	}
	return domain.MissingInstanceReason(input.MissingInstances, observed.Name) == v1alpha1.MissingInstanceReasonRDSDeleting
}

func previousMissingReaderBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	return filterEnabledInstances(resource.Spec.PgBouncer, previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Reader, missingInstances, now))
}

func preserveMissingReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if len(missingInstances) == 0 || len(resource.Status.LastAppliedMembership.Reader) == 0 {
		return
	}
	previousReader := domain.StringSet(resource.Status.LastAppliedMembership.Reader)
	currentReader := domain.StringSet(out.Membership.Reader)
	for _, missing := range missingInstances {
		if missing.InstanceName == "" || missing.Reason == v1alpha1.MissingInstanceReasonRDSDeleting || domain.MissingRemovalReady(resource, missing, now) || !previousReader[missing.InstanceName] || currentReader[missing.InstanceName] || domain.InstanceDisabled(resource.Spec.PgBouncer, missing.InstanceName) {
			continue
		}
		out.Membership.Reader = append(out.Membership.Reader, missing.InstanceName)
		out.Reasons = append(out.Reasons, "missing reader membership preserved")
	}
	sort.Strings(out.Membership.Reader)
}

// MissingInstancesFor recomputes the missing-instance debounce records for this
// tick: it drops entries that reappeared (unless retained as RDS-deleting),
// carries forward existing counters, and adds newly-vanished topology members.
// Each candidate's MissingCount and first/last timestamps advance here; a fresh
// RDS "deleting" signal fast-forwards the count to the threshold so the debounce
// is bypassed. It only advances on a fresh trusted discovery.
func MissingInstancesFor(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, discoveryRan bool, now metav1.Time) []v1alpha1.MissingInstanceStatus {
	if !discovery.Trusted || !discoveryRan {
		return domain.CloneMissingInstances(resource.Status.MissingInstances)
	}
	current := domain.DiscoveredInstanceSet(discovery.Instances)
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
			if item.MissingCount < domain.RemoveAfterMissingCount(resource) {
				item.MissingCount = domain.RemoveAfterMissingCount(resource)
			}
		}
		if shouldBypassMissingDebounceWithRDSMetadata(discovery, previous[name]) && item.MissingCount < domain.RemoveAfterMissingCount(resource) {
			item.MissingCount = domain.RemoveAfterMissingCount(resource)
		}
		if item.FirstMissingTime == nil {
			item.FirstMissingTime = domain.CloneTime(now)
		}
		item.LastMissingTime = domain.CloneTime(now)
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
		status, found := domain.RDSMetadataStatus(discovery.RDSMetadata, instance.Name)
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
	if missing.Reason != v1alpha1.MissingInstanceReasonRDSDeleting || missing.MissingCount < domain.RemoveAfterMissingCount(resource) {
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
	status, found := domain.RDSMetadataStatus(discovery.RDSMetadata, missing.InstanceName)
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
	status, found := domain.RDSMetadataStatus(discovery.RDSMetadata, topology.InstanceName)
	if !found {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(status), "deleting")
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

type InstanceLifecycleState struct {
	Active           map[string]bool
	Disabled         map[string]bool
	MissingPreserved map[string]bool
	TrafficDetached  map[string]bool
	DeletionDue      map[string]bool
}

// InstanceLifecycleStateFor classifies every instance into the buckets the rest
// of the reconcile keys off: Active (in the plan), Disabled, MissingPreserved
// (missing but still inside debounce or under failover protection - keep as-is),
// TrafficDetached (crossed the debounce, drop from Service traffic but retain
// resources), and DeletionDue (retention also expired, delete). It is the single
// source of these decisions so drift/apply/detach paths all agree.
func InstanceLifecycleStateFor(resource *v1alpha1.PgBouncerAurora, plan Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) InstanceLifecycleState {
	state := InstanceLifecycleState{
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
		if !domain.MissingRemovalReady(resource, missing, now) || failoverWindowProtectsMissingWriter(resource, missing, now) {
			state.MissingPreserved[missing.InstanceName] = true
			continue
		}
		// Past debounce and past retention: detach traffic and mark for deletion.
		if domain.RemovedInstanceReadyForDelete(resource, missing, now) {
			state.TrafficDetached[missing.InstanceName] = true
			state.DeletionDue[missing.InstanceName] = true
			continue
		}
		// Past debounce but inside retention: stop serving traffic, keep resources.
		state.TrafficDetached[missing.InstanceName] = true
	}
	return state
}

func (s InstanceLifecycleState) DeletionDueAny() bool {
	return len(s.DeletionDue) > 0
}

func discoveredTopologyStatus(instances []domain.InstanceObservation) map[string]v1alpha1.InstanceTopologyStatus {
	out := make(map[string]v1alpha1.InstanceTopologyStatus, len(instances))
	for _, instance := range instances {
		if instance.Name == "" {
			continue
		}
		out[instance.Name] = v1alpha1.InstanceTopologyStatus{
			InstanceName:     instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
		}
	}
	return out
}

// ── ADMISSION ────────────────────────────────────────────────────────────────

const rdsMetadataDecisionWait = 10 * time.Second

// readerPhysicalIdentityPending holds a rediscovered reader's traffic while its
// physical identity is uncertain: the same name reappeared but might be a
// different instance (DbiResourceId), so traffic waits for fresh RDS metadata to
// confirm it before trusting the reader again.
func readerPhysicalIdentityPending(input Input, observed domain.InstanceObservation, now metav1.Time) bool {
	if observed.Name == "" || observed.Role != domain.RoleReader {
		return false
	}
	missing, ok := missingInstance(input.MissingInstances, observed.Name)
	if !ok {
		return false
	}
	previousDbi := strings.TrimSpace(missing.DbiResourceId)
	if previousDbi == "" {
		return false
	}
	if rdsMetadataDecisionWaitExpired(missing, now) {
		return false
	}
	currentDbi := strings.TrimSpace(observed.DbiResourceId)
	return !input.RDSMetadataFresh || currentDbi == "" || currentDbi == previousDbi
}

func rdsMetadataDecisionWaitExpired(missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	return !now.Time.Before(missing.FirstMissingTime.Add(rdsMetadataDecisionWait))
}

func missingInstance(items []v1alpha1.MissingInstanceStatus, instanceName string) (v1alpha1.MissingInstanceStatus, bool) {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item, true
		}
	}
	return v1alpha1.MissingInstanceStatus{}, false
}
