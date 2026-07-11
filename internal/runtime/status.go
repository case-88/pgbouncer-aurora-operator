package runtime

import (
	"context"
	"fmt"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// updateStatus writes the projection of this reconcile into CR status. Status is
// a description of the latest decision, not live traffic truth (that lives in Pod
// labels and Service selectors), so it is written last and guarded: it re-reads a
// fresh object, refuses to clobber a newer discovery/monitor timestamp from a
// concurrent writer (e.g. the monitor job in schedule-driven mode), and skips the
// write entirely when the computed status is byte-identical to what is stored.
func (r *PgBouncerAuroraReconciler) updateStatus(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	plan control.Output,
	agentUpgrade v1alpha1.AgentUpgradeStatus,
	missingInstances []v1alpha1.MissingInstanceStatus,
	discoveryRan bool,
	discoveryFailed bool,
	monitorRan bool,
	monitorErr string,
	now metav1.Time,
	decision control.Decision,
	retiredReaders ...[]v1alpha1.RetiredReaderStatus,
) error {
	retiredReaderStatuses := []v1alpha1.RetiredReaderStatus(nil)
	if len(retiredReaders) > 0 {
		retiredReaderStatuses = retiredReaders[0]
	}
	key := types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}
	var healthDiff healthLogDiff
	var fallbackMessage string
	updated := false
	writer := r.observeWriterReady(ctx, resource)
	// The plan's Membership.Writer is the apply-only projection (empty in
	// writer mode); logs about routing must speak with the semantic writer.
	semanticWriter, writerKnown := writerMembershipForComparison(plan, r.writerEnabled())
	if !writerKnown {
		semanticWriter = plan.Membership.Writer
	}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		updated = false
		healthDiff = healthLogDiff{}
		fallbackMessage = ""
		fresh := &v1alpha1.PgBouncerAurora{}
		if err := r.getFreshResource(ctx, key, fresh); err != nil {
			return err
		}
		beforeStatus := domain.HashObject(fresh.Status)
		previousConditions := fresh.Status.Conditions
		fresh.Status.ObservedGeneration = resource.Generation
		discoveryStatusIsNewer := fresh.Status.LastDiscoveryTime != nil && fresh.Status.LastDiscoveryTime.After(now.Time)
		monitorStatusIsNewer := fresh.Status.LastMonitorTime != nil && fresh.Status.LastMonitorTime.After(now.Time)
		if discoveryRan && !discoveryStatusIsNewer {
			fresh.Status.LastDiscoveryTime = &now
			if discoveryFailed {
				fresh.Status.ConsecutiveDiscoveryFailures = resource.Status.ConsecutiveDiscoveryFailures + 1
			} else {
				fresh.Status.ConsecutiveDiscoveryFailures = 0
			}
		}
		if monitorRan && !monitorStatusIsNewer {
			fresh.Status.LastMonitorTime = &now
		}
		if discovery.Trusted && discoveryRan && !discoveryStatusIsNewer {
			fresh.Status.LastKnownTopology.Instances = topologyStatus(discovery.Instances)
			fresh.Status.MissingInstances = missingInstances
			fresh.Status.TopologyHash = domain.HashObject(fresh.Status.LastKnownTopology.Instances)
		}
		if discovery.Trusted && !discoveryRan && domain.HashObject(fresh.Status.MissingInstances) != domain.HashObject(missingInstances) {
			fresh.Status.MissingInstances = missingInstances
		}
		fresh.Status.RetiredReaderResources = retiredReaderStatuses
		// The window is a control verdict. Status only projects the decision that
		// drove this pass; it must not re-run the window state machine.
		fresh.Status.FailoverWindow = decision.FailoverWindow
		// The blue/green window is maintained on the working copy by the
		// writer pass; project it as-is (open, extended, or cleared).
		fresh.Status.BlueGreenWindow = resource.Status.BlueGreenWindow
		fresh.Status.RDSMetadataGates = append([]v1alpha1.RDSMetadataGateStatus(nil), resource.Status.RDSMetadataGates...)
		fresh.Status.AgentCompatibility = resource.Status.AgentCompatibility
		fresh.Status.AgentUpgrade = agentUpgrade
		// A frozen plan means the health view is untrustworthy; keep the last
		// projected instance status rather than overwriting it with frozen data.
		if !plan.Frozen && ((monitorRan && !monitorStatusIsNewer) || len(fresh.Status.Instances) == 0) {
			// Diff against the status being replaced so the transition is logged
			// by whichever write actually records it, exactly once.
			healthDiff = healthDiffForLog(fresh.Status.Instances, plan.Instances)
			fresh.Status.Instances = instanceStatus(plan.Instances)
		}
		if !monitorStatusIsNewer {
			fallbackBefore := fresh.Status.ServiceSummary.Reader.FallbackFromWriter
			fresh.Status.ServiceSummary = serviceSummaryStatus(resource, plan, writer)
			fallbackMessage = fallbackTransitionMessage(fallbackBefore, fresh.Status.ServiceSummary.Reader.FallbackFromWriter, plan, semanticWriter)
		}
		// LastAppliedMembership is the baseline future failover/topology diffs are
		// measured against, so only record it from a non-frozen (actually applied) plan.
		if !plan.Frozen {
			appliedWriter := plan.Membership.Writer
			// Writer mode strips per-instance writer membership before workload
			// apply. Keep the trusted discovered writer as the failover baseline
			// instead of persisting an empty writer and losing the next diff.
			if r.writerEnabled() && discovery.Trusted {
				if discoveredWriter := domain.SingleDiscoveredWriter(discovery.Instances); discoveredWriter != "" {
					appliedWriter = []string{discoveredWriter}
				}
			}
			membersChanged := membershipChanged(fresh.Status.LastAppliedMembership.Writer, appliedWriter) ||
				membershipChanged(fresh.Status.LastAppliedMembership.Reader, plan.Membership.Reader)
			if membersChanged || fresh.Status.LastAppliedTime == nil {
				fresh.Status.LastAppliedTime = &now
			}
			if membersChanged {
				fresh.Status.LastAppliedMembership.Writer = domain.CloneStrings(appliedWriter)
				fresh.Status.LastAppliedMembership.Reader = domain.CloneStrings(plan.Membership.Reader)
			}
		}
		fresh.Status.MembershipHash = domain.HashObject(fresh.Status.LastAppliedMembership)
		// The monitor job owns the MonitorSucceeded condition in
		// schedule-driven mode. A reconcile that did not run the monitor must
		// not overwrite a recorded failure with monitorErr=="" - carry the
		// recorded failure into the recomputation so MonitorSucceeded and the
		// monitor contribution to Degraded stay consistent until the monitor
		// job itself records a success.
		effectiveMonitorErr := monitorErr
		if !monitorRan {
			if recorded := recordedMonitorError(previousConditions); recorded != "" {
				effectiveMonitorErr = recorded
			}
		}
		fresh.Status.Conditions = conditionsFor(resource, previousConditions, discovery, plan, effectiveMonitorErr, now, writer)
		if beforeStatus == domain.HashObject(fresh.Status) {
			return nil
		}
		updated = true
		return r.Status().Update(ctx, fresh)
	})
	if err == nil && updated {
		// Health transitions speak with the health voice regardless of which
		// pass recorded them; the fallback flip is a routing decision and keeps
		// the reconciler voice from the pass logger.
		monitorLog := ctrl.Log.WithName("observe.health").WithValues("namespace", resource.Namespace, "cr", resource.Name)
		logHealthTransitions(monitorLog, plan.Instances, healthDiff)
		if fallbackMessage != "" {
			fallbackAttrs := []any{"backendInstance", noneIfEmpty(formatMemberList(semanticWriter))}
			if r.writerEnabled() {
				fallbackAttrs = append([]any{"deployment", render.WriterName(resource)}, fallbackAttrs...)
			}
			logging.Info(ctrl.LoggerFrom(ctx), logging.Event{
				Summary: "reader fallback changed",
				Detail:  fallbackMessage,
				Attrs:   fallbackAttrs,
			})
		}
	}
	return err
}

// recordedMonitorError returns the failure message recorded by the monitor
// job in the MonitorSucceeded condition, or "" when the last recorded
// monitor run succeeded.
func recordedMonitorError(conditions []metav1.Condition) string {
	for _, condition := range conditions {
		if condition.Type != "MonitorSucceeded" {
			continue
		}
		if condition.Status != metav1.ConditionFalse {
			return ""
		}
		if condition.Message != "" {
			return condition.Message
		}
		return condition.Reason
	}
	return ""
}

func instanceStatus(instances []domain.InstancePlan) []v1alpha1.InstanceStatus {
	out := make([]v1alpha1.InstanceStatus, 0, len(instances))
	for _, instance := range instances {
		out = append(out, v1alpha1.InstanceStatus{
			InstanceName:         instance.Name,
			Endpoint:             instance.Endpoint,
			Port:                 instance.Port,
			Role:                 instance.Role,
			AvailabilityZone:     instance.AvailabilityZone,
			DbiResourceId:        instance.DbiResourceId,
			ReplacementToken:     instance.ReplacementToken,
			Disabled:             instance.Disabled,
			Healthy:              instance.Healthy,
			ReadOnly:             instance.ReadOnly,
			ReadOnlyKnown:        instance.ReadOnlyKnown,
			DesiredReplicas:      instance.Replicas,
			ReadyReplicas:        instance.ReadyReplicas,
			ConsecutiveFailures:  instance.ConsecutiveFailures,
			ConsecutiveSuccesses: instance.ConsecutiveSuccesses,
			FailureKind:          instance.FailureKind,
			Reason:               instance.Reason,
		})
	}
	return out
}

// writerReadiness is the pump's observation of the writer deployment,
// passed into the pure status projection so it can report the writer Service
// from the writer — which never appears in the per-instance membership
// plan (per-instance writer membership is stripped in writer mode).
type writerReadiness struct {
	Enabled       bool
	ReadyReplicas int32
}

// observeWriterReady reads the writer deployment's ready replica
// count. It is a pump-level observation (a single Get) kept out of the pure
// status functions so those stay free of Kubernetes access.
func (r *PgBouncerAuroraReconciler) observeWriterReady(ctx context.Context, resource *v1alpha1.PgBouncerAurora) writerReadiness {
	if !r.writerEnabled() {
		return writerReadiness{}
	}
	var deployment appsv1.Deployment
	key := types.NamespacedName{Namespace: resource.Namespace, Name: render.WriterName(resource)}
	if err := r.Get(ctx, key, &deployment); err != nil {
		return writerReadiness{Enabled: true}
	}
	return writerReadiness{Enabled: true, ReadyReplicas: deployment.Status.ReadyReplicas}
}

func serviceSummaryStatus(resource *v1alpha1.PgBouncerAurora, plan control.Output, writerReady writerReadiness) v1alpha1.ServiceSummaryStatus {
	activeInstances := activePlanInstances(plan.Instances)
	traffic := trafficIntentSet(plan)
	writer := roleServiceSummary(resource, activeInstances, plan.Membership.Writer, traffic, v1alpha1.RoleWriter)
	if writerReady.Enabled {
		// The writer is the single writer path; per-instance membership
		// does not describe it, so summarize its deployment directly.
		writer = writerServiceSummary(resource, writerReady)
	}
	return v1alpha1.ServiceSummaryStatus{
		Writer: writer,
		Reader: roleServiceSummary(resource, activeInstances, readerServiceMembers(plan, activeInstances, traffic), traffic, v1alpha1.RoleReader),
	}
}

func writerServiceSummary(resource *v1alpha1.PgBouncerAurora, writer writerReadiness) v1alpha1.RoleServiceSummaryStatus {
	ready := int32(0)
	if writer.ReadyReplicas > 0 {
		ready = 1
	}
	return v1alpha1.RoleServiceSummaryStatus{
		ServiceName:     serviceNameForRole(resource, v1alpha1.RoleWriter),
		DesiredRole:     v1alpha1.RoleWriter,
		TotalCandidates: 1,
		Healthy:         ready,
		Members:         1,
		ReadyMembers:    ready,
	}
}

// readerServiceMembers returns who the Reader Service actually routes to. In
// normal mode that is the planned reader membership; in Reader Fallback mode the
// selector switches to member-any, so effective membership becomes every
// traffic-eligible instance (which is how the writer gets pulled in as a reader).
func readerServiceMembers(plan control.Output, instances []domain.InstancePlan, traffic map[string]string) []string {
	if plan.ReaderServiceMode != control.ReaderServiceModeFallbackAny {
		return domain.CloneStrings(plan.Membership.Reader)
	}
	out := make([]string, 0, len(instances))
	for _, instance := range instances {
		if instance.Name == "" || !trafficEligibleForService(traffic[instance.Name]) {
			continue
		}
		out = append(out, instance.Name)
	}
	sort.Strings(out)
	return out
}

func roleServiceSummary(resource *v1alpha1.PgBouncerAurora, instances []domain.InstancePlan, members []string, traffic map[string]string, role v1alpha1.Role) v1alpha1.RoleServiceSummaryStatus {
	summary := v1alpha1.RoleServiceSummaryStatus{
		ServiceName: serviceNameForRole(resource, role),
		DesiredRole: role,
	}
	byName := make(map[string]domain.InstancePlan, len(instances))
	countedCandidates := make(map[string]struct{}, len(instances))
	for _, instance := range instances {
		byName[instance.Name] = instance
		if instance.Role != role {
			continue
		}
		countedCandidates[instance.Name] = struct{}{}
		summary.TotalCandidates++
		if instance.Healthy {
			summary.Healthy++
		} else {
			summary.Unhealthy++
		}
	}
	for _, member := range members {
		if !trafficEligibleForService(traffic[member]) {
			continue
		}
		summary.Members++
		instance, ok := byName[member]
		if !ok {
			continue
		}
		if instance.ReadyReplicas > 0 {
			summary.ReadyMembers++
		}
		if role == v1alpha1.RoleReader && instance.Role == v1alpha1.RoleWriter {
			summary.FallbackFromWriter = true
			if _, counted := countedCandidates[member]; counted {
				continue
			}
			countedCandidates[member] = struct{}{}
			summary.TotalCandidates++
			if instance.Healthy {
				summary.Healthy++
			} else {
				summary.Unhealthy++
			}
		}
	}
	return summary
}

// trafficEligibleForService treats an empty traffic value as eligible: a Pod with
// no explicit traffic label defaults to receiving traffic, same as traffic=true.
// Only explicit false/none exclude it from the Service.
func trafficEligibleForService(value string) bool {
	return value == "" || value == render.TrafficTrueValue
}

func serviceNameForRole(resource *v1alpha1.PgBouncerAurora, role v1alpha1.Role) string {
	spec := resource.Spec.Services.Writer
	defaultName := "writer"
	if role == v1alpha1.RoleReader {
		spec = resource.Spec.Services.Reader.ServiceRoleSpec
		defaultName = "reader"
	}
	name := spec.Name
	if name == "" {
		name = defaultName
	}
	return render.RoleServiceName(resource.Name, name)
}

// conditionsFor builds the full condition set that summarizes the CR's state for
// operators and tooling. The conditions, in short: DiscoveryTrusted (topology is
// reliable), MonitorSucceeded (probes ran clean), AgentContractCompatible
// (operator and agent wire contract agree), Reconciled/Frozen (whether we
// applied or held last-known routing), BackendHealthy (all backends passing),
// WriterReady/ReaderReady (each role Service has a ready member),
// ReaderFallback/ReaderFallbackSuppressed (writer is standing in for readers, or
// that fallback is intentionally suppressed), RoleMismatch (a backend reports the
// wrong role), TrafficTransitioning (some instance is still converging), and
// Degraded (roll-up of anything wrong). Transitions are preserved via
// conditionWithTransition so LastTransitionTime only moves on real changes.
func conditionsFor(resource *v1alpha1.PgBouncerAurora, previous []metav1.Condition, discovery domain.DiscoveryResult, plan control.Output, monitorErr string, now metav1.Time, writer writerReadiness) []metav1.Condition {
	discoveryStatus := metav1.ConditionFalse
	discoveryReason := "DiscoveryUntrusted"
	if discovery.Trusted {
		discoveryStatus = metav1.ConditionTrue
		discoveryReason = "DiscoveryTrusted"
	}
	monitorStatus := metav1.ConditionTrue
	monitorReason := "MonitorSucceeded"
	if monitorErr != "" {
		monitorStatus = metav1.ConditionFalse
		monitorReason = "MonitorFailed"
	}
	reconcileStatus := metav1.ConditionTrue
	reconcileReason := "Applied"
	if plan.Frozen {
		reconcileStatus = metav1.ConditionFalse
		reconcileReason = "Frozen"
	}
	frozenStatus := metav1.ConditionFalse
	frozenReason := "NotFrozen"
	frozenMessage := ""
	if plan.Frozen {
		frozenStatus = metav1.ConditionTrue
		frozenReason = "Frozen"
		frozenMessage = strings.Join(plan.Reasons, "; ")
	}
	backendHealthyStatus, backendHealthyReason, backendHealthyMessage := backendHealthyCondition(plan)
	writerReadyStatus, writerReadyReason, writerReadyMessage := roleReadyCondition(resource, plan, v1alpha1.RoleWriter, writer)
	readerReadyStatus, readerReadyReason, readerReadyMessage := roleReadyCondition(resource, plan, v1alpha1.RoleReader, writer)
	fallbackStatus := metav1.ConditionFalse
	fallbackReason := "ReaderNormal"
	if readerFallbackFromWriter(plan) {
		fallbackStatus = metav1.ConditionTrue
		fallbackReason = "FallbackFromWriter"
	} else if plan.ReaderFallbackSuppressed {
		fallbackReason = "SuppressedByDisabledReaders"
	}
	fallbackSuppressedStatus := metav1.ConditionFalse
	fallbackSuppressedReason := "NotSuppressed"
	if plan.ReaderFallbackSuppressed {
		fallbackSuppressedStatus = metav1.ConditionTrue
		fallbackSuppressedReason = plan.ReaderFallbackSuppressedReason
	}
	roleMismatchStatus := metav1.ConditionFalse
	roleMismatchReason := "NoRoleMismatch"
	roleMismatchMessage := roleMismatchMessage(plan)
	if roleMismatchMessage != "" {
		roleMismatchStatus = metav1.ConditionTrue
		roleMismatchReason = "RoleMismatch"
	}
	trafficTransitionStatus, trafficTransitionReason, trafficTransitionMessage := trafficTransitionCondition(discovery, plan)
	degradedStatus, degradedReason, degradedMessage := degradedCondition(
		discovery,
		plan,
		monitorErr,
		backendHealthyStatus,
		backendHealthyMessage,
		writerReadyStatus,
		writerReadyMessage,
		readerReadyStatus,
		readerReadyMessage,
		roleMismatchMessage,
	)
	conditions := []metav1.Condition{
		conditionWithTransition(previous, "DiscoveryTrusted", discoveryStatus, discoveryReason, discovery.Reason, now),
		conditionWithTransition(previous, "MonitorSucceeded", monitorStatus, monitorReason, monitorErr, now),
		conditionWithTransition(previous, "Reconciled", reconcileStatus, reconcileReason, "", now),
		conditionWithTransition(previous, "Frozen", frozenStatus, frozenReason, frozenMessage, now),
		conditionWithTransition(previous, "BackendHealthy", backendHealthyStatus, backendHealthyReason, backendHealthyMessage, now),
		conditionWithTransition(previous, "WriterReady", writerReadyStatus, writerReadyReason, writerReadyMessage, now),
		conditionWithTransition(previous, "ReaderReady", readerReadyStatus, readerReadyReason, readerReadyMessage, now),
		conditionWithTransition(previous, "ReaderFallback", fallbackStatus, fallbackReason, "", now),
		conditionWithTransition(previous, "ReaderFallbackSuppressed", fallbackSuppressedStatus, fallbackSuppressedReason, "", now),
		conditionWithTransition(previous, "RoleMismatch", roleMismatchStatus, roleMismatchReason, roleMismatchMessage, now),
		conditionWithTransition(previous, "TrafficTransitioning", trafficTransitionStatus, trafficTransitionReason, trafficTransitionMessage, now),
		conditionWithTransition(previous, "Degraded", degradedStatus, degradedReason, degradedMessage, now),
	}
	if resource.Status.AgentCompatibility.Phase != "" {
		status, reason, message := agentContractCompatibilityCondition(resource.Status.AgentCompatibility)
		conditions = append(conditions, conditionWithTransition(previous, "AgentContractCompatible", status, reason, message, now))
	}
	return conditions
}

func agentContractCompatibilityCondition(status v1alpha1.AgentCompatibilityStatus) (metav1.ConditionStatus, string, string) {
	switch status.Phase {
	case v1alpha1.AgentCompatibilityPhaseCompatible:
		return metav1.ConditionTrue, "ContractCompatible", status.Message
	case v1alpha1.AgentCompatibilityPhaseMismatch:
		return metav1.ConditionFalse, "ContractMismatch", status.Message
	case v1alpha1.AgentCompatibilityPhaseServingUnknown:
		return metav1.ConditionFalse, "ServingUnknown", status.Message
	case v1alpha1.AgentCompatibilityPhasePendingAck:
		return metav1.ConditionUnknown, "ContractPendingAck", status.Message
	case v1alpha1.AgentCompatibilityPhaseUnknown:
		return metav1.ConditionUnknown, "ContractUnacknowledged", status.Message
	case v1alpha1.AgentCompatibilityPhaseBootstrap:
		return metav1.ConditionUnknown, "AgentBootstrap", status.Message
	default:
		return metav1.ConditionUnknown, "ContractNotObserved", status.Message
	}
}

func trafficTransitionCondition(discovery domain.DiscoveryResult, plan control.Output) (metav1.ConditionStatus, string, string) {
	messages := make([]string, 0)
	members := make(map[string]struct{}, len(plan.Membership.Writer)+len(plan.Membership.Reader))
	for _, name := range plan.Membership.Writer {
		members[name] = struct{}{}
	}
	for _, name := range plan.Membership.Reader {
		members[name] = struct{}{}
	}
	pending := make([]string, 0)
	for _, instance := range activePlanInstances(plan.Instances) {
		if _, ok := members[instance.Name]; ok {
			continue
		}
		if instance.Healthy && instance.ReadyReplicas > 0 {
			continue
		}
		reason := instance.Reason
		if reason == "" {
			reason = "waiting for health/readiness"
		}
		pending = append(pending, fmt.Sprintf("%s:%s", instance.Name, reason))
	}
	if len(pending) > 0 {
		sort.Strings(pending)
		messages = append(messages, fmt.Sprintf("pendingMembership=%s", strings.Join(pending, ",")))
	}
	if len(messages) == 0 {
		return metav1.ConditionFalse, "TrafficStable", ""
	}
	return metav1.ConditionTrue, "TrafficTransitioning", strings.Join(messages, "; ")
}

func backendHealthyCondition(plan control.Output) (metav1.ConditionStatus, string, string) {
	instances := activePlanInstances(plan.Instances)
	if len(instances) == 0 {
		return metav1.ConditionFalse, "NoBackends", "no backend instances"
	}
	unhealthy := make([]string, 0)
	for _, instance := range instances {
		if instance.Healthy {
			continue
		}
		message := instance.Name
		if instance.Reason != "" {
			message = fmt.Sprintf("%s: %s", instance.Name, instance.Reason)
		}
		unhealthy = append(unhealthy, message)
	}
	if len(unhealthy) > 0 {
		return metav1.ConditionFalse, "BackendUnhealthy", strings.Join(unhealthy, "; ")
	}
	return metav1.ConditionTrue, "AllBackendsHealthy", ""
}

// roleReadyCondition is True as soon as at least one member of the role Service
// has a ready replica; a role with members but none ready is reported False with
// a per-member readiness breakdown. A Reader role with no members but fallback
// suppressed is distinguished from simply having no members.
func roleReadyCondition(resource *v1alpha1.PgBouncerAurora, plan control.Output, role v1alpha1.Role, writer writerReadiness) (metav1.ConditionStatus, string, string) {
	if role == v1alpha1.RoleWriter && writer.Enabled {
		// The writer serves the writer Service directly; its readiness is
		// the writer's readiness, not any per-instance membership.
		if writer.ReadyReplicas > 0 {
			return metav1.ConditionTrue, "WriterReady", ""
		}
		return metav1.ConditionFalse, "WriterPodsNotReady", fmt.Sprintf("writer readyReplicas=%d", writer.ReadyReplicas)
	}
	members := plan.Membership.Writer
	roleName := "Writer"
	if role == v1alpha1.RoleReader {
		members = readerServiceMembers(plan, activePlanInstances(plan.Instances), trafficIntentSet(plan))
		roleName = "Reader"
	}
	if len(members) == 0 {
		if role == v1alpha1.RoleReader && plan.ReaderFallbackSuppressed {
			return metav1.ConditionFalse, "ReaderMembersDisabledByOverride", plan.ReaderFallbackSuppressedReason
		}
		return metav1.ConditionFalse, fmt.Sprintf("No%sMembers", roleName), ""
	}
	activeInstances := activePlanInstances(plan.Instances)
	instances := make(map[string]domain.InstancePlan, len(activeInstances))
	for _, instance := range activeInstances {
		instances[instance.Name] = instance
	}
	notReady := make([]string, 0)
	for _, member := range members {
		instance, ok := instances[member]
		if ok && instance.ReadyReplicas > 0 {
			return metav1.ConditionTrue, fmt.Sprintf("%sReady", roleName), ""
		}
		if ok {
			notReady = append(notReady, fmt.Sprintf("%s readyReplicas=%d", member, instance.ReadyReplicas))
			continue
		}
		notReady = append(notReady, fmt.Sprintf("%s missing from plan", member))
	}
	return metav1.ConditionFalse, fmt.Sprintf("%sPodsNotReady", roleName), strings.Join(notReady, "; ")
}

func degradedCondition(
	discovery domain.DiscoveryResult,
	plan control.Output,
	monitorErr string,
	backendHealthyStatus metav1.ConditionStatus,
	backendHealthyMessage string,
	writerReadyStatus metav1.ConditionStatus,
	writerReadyMessage string,
	readerReadyStatus metav1.ConditionStatus,
	readerReadyMessage string,
	roleMismatchMessage string,
) (metav1.ConditionStatus, string, string) {
	reasons := make([]string, 0)
	if !discovery.Trusted {
		reason := "discovery untrusted"
		if discovery.Reason != "" {
			reason = fmt.Sprintf("%s: %s", reason, discovery.Reason)
		}
		reasons = append(reasons, reason)
	}
	if monitorErr != "" {
		reasons = append(reasons, fmt.Sprintf("monitor failed: %s", monitorErr))
	}
	if plan.Frozen {
		reasons = append(reasons, "plan frozen")
	}
	if backendHealthyStatus != metav1.ConditionTrue {
		reason := "backend unhealthy"
		if backendHealthyMessage != "" {
			reason = fmt.Sprintf("%s: %s", reason, backendHealthyMessage)
		}
		reasons = append(reasons, reason)
	}
	if writerReadyStatus != metav1.ConditionTrue {
		reason := "writer not ready"
		if writerReadyMessage != "" {
			reason = fmt.Sprintf("%s: %s", reason, writerReadyMessage)
		}
		reasons = append(reasons, reason)
	}
	if readerReadyStatus != metav1.ConditionTrue {
		reason := "reader not ready"
		if readerReadyMessage != "" {
			reason = fmt.Sprintf("%s: %s", reason, readerReadyMessage)
		}
		reasons = append(reasons, reason)
	}
	if roleMismatchMessage != "" {
		reasons = append(reasons, fmt.Sprintf("role mismatch: %s", roleMismatchMessage))
	}
	reasons = append(reasons, degradedPlanReasons(plan.Reasons)...)
	if len(reasons) == 0 {
		return metav1.ConditionFalse, "Healthy", ""
	}
	return metav1.ConditionTrue, "Degraded", strings.Join(reasons, "; ")
}

// degradedPlanReasons filters plan reasons before they feed the Degraded roll-up.
// Reader Fallback is the designed availability behavior, not a degradation, so
// its reasons are excluded to avoid flagging a healthy fallback as Degraded.
func degradedPlanReasons(planReasons []string) []string {
	reasons := make([]string, 0, len(planReasons))
	for _, reason := range planReasons {
		// Reader-fallback reasons are normal operation, not a degraded signal.
		if strings.HasPrefix(reason, "reader fallback to writer") || strings.HasPrefix(reason, "reader fallback carried") {
			continue
		}
		reasons = append(reasons, reason)
	}
	return reasons
}

func roleMismatchMessage(plan control.Output) string {
	messages := make([]string, 0)
	for _, instance := range activePlanInstances(plan.Instances) {
		if !strings.Contains(instance.Reason, "role mismatch") {
			continue
		}
		messages = append(messages, fmt.Sprintf("%s: %s", instance.Name, instance.Reason))
	}
	return strings.Join(messages, "; ")
}

func readerFallbackFromWriter(plan control.Output) bool {
	if plan.ReaderServiceMode != control.ReaderServiceModeFallbackAny {
		return false
	}
	activeInstances := activePlanInstances(plan.Instances)
	instances := make(map[string]domain.InstancePlan, len(activeInstances))
	for _, instance := range activeInstances {
		instances[instance.Name] = instance
	}
	traffic := trafficIntentSet(plan)
	for _, member := range readerServiceMembers(plan, activeInstances, traffic) {
		if instances[member].Role == v1alpha1.RoleWriter {
			return true
		}
	}
	return false
}

// conditionWithTransition carries forward the previous LastTransitionTime when
// status/reason/message are unchanged, so the timestamp reflects the last real
// state change rather than the last reconcile.
func conditionWithTransition(previous []metav1.Condition, conditionType string, status metav1.ConditionStatus, reason string, message string, now metav1.Time) metav1.Condition {
	condition := metav1.Condition{Type: conditionType, Status: status, Reason: reason, Message: message, LastTransitionTime: now}
	for _, old := range previous {
		if old.Type != conditionType {
			continue
		}
		if old.Status == status && old.Reason == reason && old.Message == message {
			condition.LastTransitionTime = old.LastTransitionTime
		}
		return condition
	}
	return condition
}
