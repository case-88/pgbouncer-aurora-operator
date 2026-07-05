package planner

import (
	"fmt"
	"sort"
	"strings"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	missingDebounceCount    int32 = 3
	missingDebounceDuration       = 10 * time.Second
	rdsMetadataDecisionWait       = 10 * time.Second
)

type Input struct {
	Resource         *v1alpha1.PgBouncerAurora
	DiscoveryTrusted bool
	Discovered       []domain.InstanceObservation
	Health           map[string]domain.HealthStatus
	CachedHealth     bool
	MissingInstances []v1alpha1.MissingInstanceStatus
	RDSMetadataFresh bool
	RDSMetadata      []domain.RDSMetadataObservation
	Now              metav1.Time
}

type Output struct {
	Instances         []domain.InstancePlan
	Membership        domain.ServiceMembership
	ReaderServiceMode ReaderServiceMode
	TrafficForceTrue  []string
	TrafficForceFalse []string
	TrafficForceNone  []string
	Frozen            bool
	Reasons           []string

	ReaderFallbackSuppressed       bool
	ReaderFallbackSuppressedReason string
}

type ReaderServiceMode string

const (
	ReaderServiceModeNormal      ReaderServiceMode = "normal"
	ReaderServiceModeFallbackAny ReaderServiceMode = "fallback-any"
)

func Plan(input Input) Output {
	out := Output{ReaderServiceMode: ReaderServiceModeNormal}
	if input.Resource == nil {
		out.Frozen = true
		out.Reasons = append(out.Reasons, "missing resource")
		return out
	}
	if !input.DiscoveryTrusted {
		out.Frozen = true
		out.Reasons = append(out.Reasons, "discovery untrusted")
		out.Instances = instancePlansFromStatus(input.Resource.Status.Instances)
		out.Membership = domain.ServiceMembership{
			Writer: cloneStrings(input.Resource.Status.LastAppliedMembership.Writer),
			Reader: cloneStrings(input.Resource.Status.LastAppliedMembership.Reader),
		}
		out.ReaderServiceMode = readerServiceModeFromStatus(input.Resource)
		return out
	}

	previous := previousInstanceStatus(input.Resource.Status.Instances)
	discoveredWriter := singleDiscoveredWriter(input.Discovered)
	discoveredReaderCount := 0
	disabledDiscoveredReaderCount := 0
	enabledDiscoveredReaderCount := 0
	for _, observed := range input.Discovered {
		previousStatus, hadPrevious := previous[observed.Name]
		if physicalIdentityChanged(observed.DbiResourceId, previousStatus.DbiResourceId) {
			previousStatus = v1alpha1.InstanceStatus{}
			hadPrevious = false
		}
		plan := domain.InstancePlan{
			InstanceObservation: observed,
			Healthy:             false,
			Reason:              "monitor unknown",
			Replicas:            replicasFor(input.Resource.Spec.PgBouncer, observed.Name),
		}
		if instanceDisabled(input.Resource.Spec.PgBouncer, observed.Name) {
			if observed.Role == domain.RoleReader {
				discoveredReaderCount++
				disabledDiscoveredReaderCount++
			}
			plan.Disabled = true
			plan.Replicas = 0
			plan.Reason = "disabled by spec.pgbouncer.instanceOverrides"
			out.Instances = append(out.Instances, plan)
			continue
		}
		if observed.Role == domain.RoleReader {
			discoveredReaderCount++
			enabledDiscoveredReaderCount++
		}
		if input.CachedHealth {
			plan = applyCachedHealth(plan, previousStatus)
		} else if health, ok := input.Health[observed.Name]; ok {
			plan.ProbeObserved = true
			plan.RawHealthy = health.Healthy
			plan.Healthy = health.Healthy
			plan.FailureKind = health.FailureKind
			plan.Reason = health.Reason
			plan.ReadyReplicas = health.ReadyReplicas
			if plan.Healthy && plan.Reason == "" {
				plan.Reason = "healthy"
			}
		}
		if !input.CachedHealth {
			plan = applyMonitorThresholds(input.Resource, plan, previousStatus, hadPrevious)
		}
		if readerPhysicalIdentityPending(input, observed, input.Now) {
			plan.Healthy = false
			plan.RawHealthy = false
			plan.Reason = "pending fresh RDS metadata"
			if !containsString(out.TrafficForceFalse, observed.Name) {
				out.TrafficForceFalse = append(out.TrafficForceFalse, observed.Name)
			}
			out.Reasons = append(out.Reasons, "reader traffic waiting for fresh RDS metadata")
		}
		out.Instances = append(out.Instances, plan)
		if readerTrafficSuppressed(input, observed) {
			out.TrafficForceNone = append(out.TrafficForceNone, observed.Name)
			out.Reasons = append(out.Reasons, "reader traffic disabled by lifecycle")
			continue
		}
		switch observed.Role {
		case domain.RoleWriter:
			out.Membership.Writer = append(out.Membership.Writer, observed.Name)
		case domain.RoleReader:
			out.Membership.Reader = append(out.Membership.Reader, observed.Name)
		}
	}

	sortInstancePlans(out.Instances)
	sort.Strings(out.Membership.Writer)
	sort.Strings(out.Membership.Reader)
	sort.Strings(out.TrafficForceFalse)
	sort.Strings(out.TrafficForceNone)

	if discoveredReaderCount > 0 && enabledDiscoveredReaderCount == 0 && disabledDiscoveredReaderCount == discoveredReaderCount {
		out.ReaderFallbackSuppressed = true
		out.ReaderFallbackSuppressedReason = "AllDiscoveredReadersDisabledByOverride"
	}

	stabilizeWriterMembership(input.Resource, &out, input.MissingInstances, input.Now)
	preserveWriterTransitionReaderMembership(input.Resource, &out, discoveredWriter, input.MissingInstances, input.Now)
	preserveMissingReaderMembership(input.Resource, &out, input.MissingInstances, input.Now)
	applyReaderRecoveryFastPath(input.Resource, &out)
	stabilizeReaderMembership(input.Resource, &out, input.MissingInstances, input.CachedHealth, input.Now)
	return out
}

func readerTrafficSuppressed(input Input, observed domain.InstanceObservation) bool {
	if observed.Name == "" || observed.Role != domain.RoleReader {
		return false
	}
	if input.RDSMetadataFresh {
		status, found := rdsMetadataStatus(input.RDSMetadata, observed.Name)
		if found && strings.EqualFold(strings.TrimSpace(status), "deleting") {
			return true
		}
	}
	return missingInstanceReason(input.MissingInstances, observed.Name) == v1alpha1.MissingInstanceReasonRDSDeleting
}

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

func rdsMetadataStatus(items []domain.RDSMetadataObservation, instanceName string) (string, bool) {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item.Status, true
		}
	}
	return "", false
}

func instancePlansFromStatus(items []v1alpha1.InstanceStatus) []domain.InstancePlan {
	out := make([]domain.InstancePlan, 0, len(items))
	for _, item := range items {
		if item.InstanceName == "" {
			continue
		}
		out = append(out, domain.InstancePlan{
			InstanceObservation: domain.InstanceObservation{
				Name:             item.InstanceName,
				Endpoint:         item.Endpoint,
				Port:             item.Port,
				Role:             item.Role,
				AvailabilityZone: item.AvailabilityZone,
				DbiResourceId:    item.DbiResourceId,
			},
			Healthy:              item.Healthy,
			Disabled:             item.Disabled,
			FailureKind:          item.FailureKind,
			Reason:               item.Reason,
			Replicas:             item.DesiredReplicas,
			ReadyReplicas:        item.ReadyReplicas,
			ConsecutiveFailures:  item.ConsecutiveFailures,
			ConsecutiveSuccesses: item.ConsecutiveSuccesses,
		})
	}
	sortInstancePlans(out)
	return out
}

func physicalIdentityChanged(current, previous string) bool {
	return current != "" && previous != "" && current != previous
}

func singleDiscoveredWriter(instances []domain.InstanceObservation) string {
	writer := ""
	for _, instance := range instances {
		if instance.Role != domain.RoleWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = instance.Name
	}
	return writer
}

func singleTopologyWriter(instances []v1alpha1.InstanceTopologyStatus) string {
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

func applyCachedHealth(plan domain.InstancePlan, previous v1alpha1.InstanceStatus) domain.InstancePlan {
	if previous.InstanceName == "" {
		return plan
	}
	plan.Healthy = previous.Healthy
	plan.FailureKind = previous.FailureKind
	plan.Reason = previous.Reason
	plan.ConsecutiveFailures = previous.ConsecutiveFailures
	plan.ConsecutiveSuccesses = previous.ConsecutiveSuccesses
	plan.ReadyReplicas = previous.ReadyReplicas
	return plan
}

func previousInstanceStatus(items []v1alpha1.InstanceStatus) map[string]v1alpha1.InstanceStatus {
	out := make(map[string]v1alpha1.InstanceStatus, len(items))
	for _, item := range items {
		if item.InstanceName != "" {
			out[item.InstanceName] = item
		}
	}
	return out
}

func applyMonitorThresholds(resource *v1alpha1.PgBouncerAurora, plan domain.InstancePlan, previous v1alpha1.InstanceStatus, hadPrevious bool) domain.InstancePlan {
	failureThreshold := defaultInt32(resource.Spec.Monitor.FailureThreshold, 3)
	recoveryThreshold := defaultInt32(resource.Spec.Monitor.RecoveryThreshold, 2)
	rawHealthy := plan.Healthy
	rawReason := plan.Reason

	if rawHealthy {
		plan.ConsecutiveSuccesses = previous.ConsecutiveSuccesses + 1
		plan.ConsecutiveFailures = 0
		if hadPrevious && !previous.Healthy && plan.ConsecutiveSuccesses < recoveryThreshold {
			plan.Healthy = false
			plan.FailureKind = previous.FailureKind
			plan.Reason = fmt.Sprintf("recovering %d/%d: %s", plan.ConsecutiveSuccesses, recoveryThreshold, rawReason)
		}
		return plan
	}

	plan.ConsecutiveFailures = previous.ConsecutiveFailures + 1
	plan.ConsecutiveSuccesses = 0
	if previous.Healthy && plan.ConsecutiveFailures < failureThreshold {
		plan.Healthy = true
		plan.Reason = fmt.Sprintf("preserved until failureThreshold %d/%d: %s", plan.ConsecutiveFailures, failureThreshold, rawReason)
	}
	return plan
}

func stabilizeWriterMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if len(out.Membership.Writer) == 1 {
		return
	}
	if len(out.Membership.Writer) > 1 {
		previous := previousCurrentMembership(resource.Status.LastAppliedMembership.Writer, out.Membership.Writer)
		if len(previous) == 1 {
			out.Membership.Writer = previous
			out.Reasons = append(out.Reasons, "writer membership preserved")
			return
		}
		out.Membership.Writer = nil
		out.Reasons = append(out.Reasons, "writer membership ambiguous")
		return
	}
	previous := previousMissingWriterBeforeRemoveThreshold(resource, missingInstances, now)
	if len(previous) > 0 {
		out.Membership.Writer = previous
		out.Reasons = append(out.Reasons, "writer membership preserved")
		return
	}
}

func previousMissingWriterBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	return filterEnabledInstances(resource.Spec.PgBouncer, previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Writer, missingInstances, now))
}

func preserveWriterTransitionReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, discoveredWriter string, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if resource == nil || out == nil || len(resource.Status.LastAppliedMembership.Writer) == 0 {
		return
	}
	transitionWriters := stringSet(resource.Status.LastAppliedMembership.Writer)
	writerTransition := len(out.Membership.Writer) > 0 && !sameMembership(resource.Status.LastAppliedMembership.Writer, out.Membership.Writer)
	for _, name := range out.Membership.Writer {
		transitionWriters[name] = true
	}
	previousTopologyWriter := singleTopologyWriter(resource.Status.LastKnownTopology.Instances)
	if previousTopologyWriter != "" && discoveredWriter != "" && previousTopologyWriter != discoveredWriter && transitionWriters[previousTopologyWriter] {
		writerTransition = true
	}
	if failoverWindowActiveForPlanner(resource, now) && transitionWriters[resource.Status.FailoverWindow.NewWriter] {
		writerTransition = true
	}
	if failoverWindowActiveForPlanner(resource, now) {
		oldWriter := strings.TrimSpace(resource.Status.FailoverWindow.OldWriter)
		newWriter := strings.TrimSpace(resource.Status.FailoverWindow.NewWriter)
		if oldWriter != "" {
			transitionWriters[oldWriter] = true
			writerTransition = true
		}
		if newWriter != "" {
			transitionWriters[newWriter] = true
			writerTransition = true
		}
	}
	if !writerTransition {
		return
	}
	reader := stringSet(out.Membership.Reader)
	changed := false
	trafficChanged := false
	for _, name := range writerTransitionMissingReaders(resource, missingInstances, now) {
		if name == "" || instanceDisabled(resource.Spec.PgBouncer, name) {
			continue
		}
		if !containsString(out.TrafficForceFalse, name) {
			out.TrafficForceFalse = append(out.TrafficForceFalse, name)
			trafficChanged = true
		}
		if !reader[name] {
			out.Membership.Reader = append(out.Membership.Reader, name)
			reader[name] = true
			changed = true
		}
	}
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader || !transitionWriters[instance.Name] {
			continue
		}
		if !instanceTrafficRecovered(instance) && !containsString(out.TrafficForceFalse, instance.Name) {
			out.TrafficForceFalse = append(out.TrafficForceFalse, instance.Name)
			trafficChanged = true
		}
		if !reader[instance.Name] {
			out.Membership.Reader = append(out.Membership.Reader, instance.Name)
			reader[instance.Name] = true
			changed = true
		}
	}
	if !changed && !trafficChanged {
		return
	}
	sort.Strings(out.Membership.Reader)
	sort.Strings(out.TrafficForceFalse)
	out.Reasons = append(out.Reasons, "reader membership preserved for writer transition")
}

func instanceTrafficRecovered(instance domain.InstancePlan) bool {
	return !instance.Disabled && instance.ReadyReplicas > 0 && (instance.Healthy || (instance.ProbeObserved && instance.RawHealthy))
}

func writerTransitionMissingReaders(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	out := previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Writer, missingInstances, now)
	if !failoverWindowActiveForPlanner(resource, now) {
		return out
	}
	oldWriter := strings.TrimSpace(resource.Status.FailoverWindow.OldWriter)
	if oldWriter == "" || containsString(out, oldWriter) {
		return out
	}
	for _, missing := range missingInstances {
		if missing.InstanceName == oldWriter && !missingRetentionExpiredForPlanner(resource, missing, now) {
			return append(out, oldWriter)
		}
	}
	return out
}

func failoverWindowActiveForPlanner(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time)
}

func missingRetentionExpiredForPlanner(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	retention := time.Hour
	if resource != nil && resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration > 0 {
		retention = resource.Spec.TopologyPolicy.RemovedInstanceRetention.Duration
	}
	return now.Sub(missing.FirstMissingTime.Time) >= retention
}

func stabilizeReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, cachedHealth bool, now metav1.Time) {
	if cachedHealth {
		if !out.ReaderFallbackSuppressed && len(out.Membership.Writer) > 0 && !cachedConfirmedReaderAvailable(out) {
			if readerFallbackActiveInStatus(resource) {
				enableReaderFallback(out, "reader fallback carried: cached health")
			} else if cachedConfirmedReaderFallbackRequired(resource, out) {
				enableReaderFallback(out, "reader fallback to writer: cached confirmed unhealthy reader")
			} else if hasTrafficSuppressedReader(out) {
				enableReaderFallback(out, "reader fallback to writer: traffic-suppressed reader")
			}
		}
	} else if confirmedReaderFallbackRequired(out) {
		if out.ReaderFallbackSuppressed {
			out.Reasons = append(out.Reasons, "reader fallback suppressed: "+out.ReaderFallbackSuppressedReason)
			return
		}
		if len(out.Membership.Writer) > 0 {
			enableReaderFallback(out, "reader fallback to writer: no confirmed reader")
			return
		}
	}
	if cachedHealth {
		return
	}
	if len(out.Membership.Reader) > 0 {
		return
	}
	if out.ReaderFallbackSuppressed {
		out.Reasons = append(out.Reasons, "reader fallback suppressed: "+out.ReaderFallbackSuppressedReason)
		return
	}
	if len(out.Membership.Writer) > 0 {
		enableReaderFallback(out, "reader fallback to writer")
		return
	}
	previous := previousMissingReaderBeforeRemoveThreshold(resource, missingInstances, now)
	if len(previous) > 0 {
		out.Membership.Reader = previous
		out.Reasons = append(out.Reasons, "reader membership preserved")
	}
}

func enableReaderFallback(out *Output, reason string) {
	if out == nil {
		return
	}
	out.ReaderServiceMode = ReaderServiceModeFallbackAny
	if reason != "" {
		out.Reasons = append(out.Reasons, reason)
	}
}

func readerServiceModeFromStatus(resource *v1alpha1.PgBouncerAurora) ReaderServiceMode {
	if readerFallbackActiveInStatus(resource) {
		return ReaderServiceModeFallbackAny
	}
	return ReaderServiceModeNormal
}

func readerFallbackActiveInStatus(resource *v1alpha1.PgBouncerAurora) bool {
	return resource != nil && resource.Status.ServiceSummary.Reader.FallbackFromWriter
}

// cachedConfirmedReaderAvailable is only used to decide whether cached-health
// reconciles may carry an already-active writer fallback forward. It
// intentionally does not use ProbeObserved; live monitor results are handled by
// confirmedReaderFallbackRequired. If the confirmed reader is outside the
// computed reader membership, the later empty-reader fallback block still keeps
// the Reader Service from going empty.
func cachedConfirmedReaderAvailable(out *Output) bool {
	forceFalse := stringSet(out.TrafficForceFalse)
	forceNone := stringSet(out.TrafficForceNone)
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader || !instance.Healthy || instance.ReadyReplicas == 0 {
			continue
		}
		if forceFalse[instance.Name] {
			continue
		}
		if forceNone[instance.Name] {
			continue
		}
		if instance.ConsecutiveFailures > 0 {
			continue
		}
		return true
	}
	return false
}

// cachedConfirmedReaderFallbackRequired reports whether a cached-health
// reconcile must introduce a new writer fallback: at least one enabled reader
// in the cached status crossed the monitor failureThreshold (confirmed
// unhealthy by a fresh monitor job before it was recorded) and no reader is
// healthy. Readers that were never probed ("monitor unknown", zero recorded
// failures) do not trigger the fallback, so newly discovered readers cannot
// force it. Without this, scheduled reconciles could never introduce the
// confirmed-reader fallback because fresh plans only update status.
func cachedConfirmedReaderFallbackRequired(resource *v1alpha1.PgBouncerAurora, out *Output) bool {
	failureThreshold := defaultInt32(resource.Spec.Monitor.FailureThreshold, 3)
	forceFalse := stringSet(out.TrafficForceFalse)
	forceNone := stringSet(out.TrafficForceNone)
	confirmed := false
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader {
			continue
		}
		if forceFalse[instance.Name] {
			continue
		}
		if forceNone[instance.Name] {
			continue
		}
		if instance.Healthy {
			return false
		}
		if instance.ConsecutiveFailures >= failureThreshold {
			confirmed = true
		}
	}
	return confirmed
}

func confirmedReaderFallbackRequired(out *Output) bool {
	hasReaderMembership := len(out.Membership.Reader) > 0
	observedReaderProbe := false
	forceFalse := stringSet(out.TrafficForceFalse)
	forceNone := stringSet(out.TrafficForceNone)
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader || !instance.ProbeObserved {
			continue
		}
		if forceFalse[instance.Name] {
			continue
		}
		if forceNone[instance.Name] {
			continue
		}
		observedReaderProbe = true
		if instance.RawHealthy {
			return false
		}
	}
	return hasReaderMembership || observedReaderProbe
}

func applyReaderRecoveryFastPath(resource *v1alpha1.PgBouncerAurora, out *Output) {
	if resource == nil || out == nil || out.ReaderFallbackSuppressed || len(out.Membership.Writer) == 0 {
		return
	}
	if out.ReaderServiceMode != ReaderServiceModeFallbackAny && !readerFallbackActiveInStatus(resource) &&
		!membershipContainsAny(resource.Status.LastAppliedMembership.Reader, out.Membership.Writer) {
		return
	}
	writerSet := stringSet(out.Membership.Writer)
	forceFalse := stringSet(out.TrafficForceFalse)
	forceNone := stringSet(out.TrafficForceNone)
	reader := removeMembership(out.Membership.Reader, writerSet)
	changed := false
	for i := range out.Instances {
		instance := &out.Instances[i]
		if instance.Disabled || instance.Role != domain.RoleReader || !instance.ProbeObserved || !instance.RawHealthy || instance.ReadyReplicas == 0 {
			continue
		}
		if forceFalse[instance.Name] {
			continue
		}
		if forceNone[instance.Name] {
			continue
		}
		if !containsString(reader, instance.Name) {
			reader = append(reader, instance.Name)
		}
		instance.Healthy = true
		if instance.Reason == "" || instance.Reason == "healthy" {
			instance.Reason = "reader recovery fast path"
		} else {
			instance.Reason = "reader recovery fast path: " + instance.Reason
		}
		changed = true
	}
	if !changed {
		return
	}
	sort.Strings(reader)
	out.Membership.Reader = reader
	out.Reasons = append(out.Reasons, "reader recovery fast path")
}

func hasTrafficSuppressedReader(out *Output) bool {
	forceFalse := stringSet(out.TrafficForceFalse)
	forceNone := stringSet(out.TrafficForceNone)
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader {
			continue
		}
		if forceFalse[instance.Name] {
			return true
		}
		if forceNone[instance.Name] {
			return true
		}
	}
	return false
}

func missingInstanceReason(items []v1alpha1.MissingInstanceStatus, instanceName string) string {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item.Reason
		}
	}
	return ""
}

func membershipContainsAny(values []string, candidates []string) bool {
	if len(values) == 0 || len(candidates) == 0 {
		return false
	}
	candidateSet := stringSet(candidates)
	for _, value := range values {
		if candidateSet[value] {
			return true
		}
	}
	return false
}

func intersectMembership(left []string, right []string) []string {
	if len(left) == 0 || len(right) == 0 {
		return nil
	}
	rightSet := stringSet(right)
	out := make([]string, 0, len(left))
	for _, value := range left {
		if rightSet[value] {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

func mergeMembership(base []string, additions []string) []string {
	seen := stringSet(base)
	out := cloneStrings(base)
	for _, value := range additions {
		if !seen[value] {
			out = append(out, value)
			seen[value] = true
		}
	}
	sort.Strings(out)
	return out
}

func removeMembership(values []string, remove map[string]bool) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !remove[value] {
			out = append(out, value)
		}
	}
	return out
}

func containsString(values []string, needle string) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}

func previousMissingReaderBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	return filterEnabledInstances(resource.Spec.PgBouncer, previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Reader, missingInstances, now))
}

func previousMissingMembershipBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, previous []string, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	if len(previous) == 0 {
		return nil
	}
	activeMissing := map[string]bool{}
	for _, missing := range missingInstances {
		if missing.InstanceName != "" && !missingRemovalReadyForPlanner(resource, missing, now) {
			activeMissing[missing.InstanceName] = true
		}
	}
	out := make([]string, 0, len(previous))
	for _, name := range previous {
		if activeMissing[name] {
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func missingRemovalReadyForPlanner(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.InstanceName == "" || missing.MissingCount < removeAfterMissingCount(resource) || missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	return now.Sub(missing.FirstMissingTime.Time) >= removeAfterMissingDuration(resource)
}

func removeAfterMissingCount(resource *v1alpha1.PgBouncerAurora) int32 {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingCount > 0 {
		return resource.Spec.TopologyPolicy.RemoveAfterMissingCount
	}
	return missingDebounceCount
}

func removeAfterMissingDuration(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource != nil && resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds > 0 {
		return time.Duration(resource.Spec.TopologyPolicy.RemoveAfterMissingSeconds) * time.Second
	}
	return missingDebounceDuration
}

func previousCurrentMembership(previous []string, current []string) []string {
	if len(previous) == 0 || len(current) == 0 {
		return nil
	}
	currentSet := stringSet(current)
	out := make([]string, 0, len(previous))
	for _, name := range previous {
		if currentSet[name] {
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sameMembership(left []string, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	leftSet := stringSet(left)
	for _, value := range right {
		if !leftSet[value] {
			return false
		}
	}
	return true
}

func preserveMissingReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if len(missingInstances) == 0 || len(resource.Status.LastAppliedMembership.Reader) == 0 {
		return
	}
	previousReader := stringSet(resource.Status.LastAppliedMembership.Reader)
	currentReader := stringSet(out.Membership.Reader)
	for _, missing := range missingInstances {
		if missing.InstanceName == "" || missing.Reason == v1alpha1.MissingInstanceReasonRDSDeleting || missingRemovalReadyForPlanner(resource, missing, now) || !previousReader[missing.InstanceName] || currentReader[missing.InstanceName] || instanceDisabled(resource.Spec.PgBouncer, missing.InstanceName) {
			continue
		}
		out.Membership.Reader = append(out.Membership.Reader, missing.InstanceName)
		out.Reasons = append(out.Reasons, "missing reader membership preserved")
	}
	sort.Strings(out.Membership.Reader)
}

func stringSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

func replicasFor(spec v1alpha1.PgBouncerSpec, instanceName string) int32 {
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

func instanceDisabled(spec v1alpha1.PgBouncerSpec, instanceName string) bool {
	for _, override := range spec.InstanceOverrides {
		if override.Name == instanceName && override.Enabled != nil && !*override.Enabled {
			return true
		}
	}
	return false
}

func filterEnabledInstances(spec v1alpha1.PgBouncerSpec, values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !instanceDisabled(spec, value) {
			out = append(out, value)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func defaultInt32(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}

func enabledDefaultTrue(value *bool) bool {
	return value == nil || *value
}

func sortInstancePlans(items []domain.InstancePlan) {
	sort.Slice(items, func(i, j int) bool {
		return items[i].Name < items[j].Name
	})
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
