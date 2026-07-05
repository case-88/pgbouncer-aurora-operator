package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func (r *PgBouncerAuroraReconciler) updateStatus(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	plan planner.Output,
	missingInstances []v1alpha1.MissingInstanceStatus,
	discoveryRan bool,
	discoveryFailed bool,
	monitorRan bool,
	monitorErr string,
	now metav1.Time,
) error {
	key := types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		fresh := &v1alpha1.PgBouncerAurora{}
		if err := r.getFreshResource(ctx, key, fresh); err != nil {
			return err
		}
		beforeStatus := hashObject(fresh.Status)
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
			fresh.Status.TopologyHash = hashObject(fresh.Status.LastKnownTopology.Instances)
		}
		if discovery.Trusted && !discoveryRan && hashObject(fresh.Status.MissingInstances) != hashObject(missingInstances) {
			fresh.Status.MissingInstances = missingInstances
		}
		fresh.Status.FailoverWindow = effectiveFailoverWindowStatus(fresh.Status.FailoverWindow, resource, discovery, plan, missingInstances, now)
		if !plan.Frozen && ((monitorRan && !monitorStatusIsNewer) || len(fresh.Status.Instances) == 0) {
			fresh.Status.Instances = instanceStatus(plan.Instances)
		}
		if !monitorStatusIsNewer {
			fresh.Status.ServiceSummary = serviceSummaryStatus(resource, plan)
		}
		if !plan.Frozen {
			membersChanged := membershipChanged(fresh.Status.LastAppliedMembership.Writer, plan.Membership.Writer) ||
				membershipChanged(fresh.Status.LastAppliedMembership.Reader, plan.Membership.Reader)
			if membersChanged || fresh.Status.LastAppliedTime == nil {
				fresh.Status.LastAppliedTime = &now
			}
			if membersChanged {
				fresh.Status.LastAppliedMembership.Writer = cloneStrings(plan.Membership.Writer)
				fresh.Status.LastAppliedMembership.Reader = cloneStrings(plan.Membership.Reader)
			}
		}
		fresh.Status.MembershipHash = hashObject(fresh.Status.LastAppliedMembership)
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
		fresh.Status.Conditions = conditionsFor(resource, previousConditions, discovery, plan, effectiveMonitorErr, now)
		if beforeStatus == hashObject(fresh.Status) {
			return nil
		}
		return r.Status().Update(ctx, fresh)
	})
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
			Disabled:             instance.Disabled,
			Healthy:              instance.Healthy,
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

func serviceSummaryStatus(resource *v1alpha1.PgBouncerAurora, plan planner.Output) v1alpha1.ServiceSummaryStatus {
	activeInstances := activePlanInstances(plan.Instances)
	traffic := trafficIntentSet(plan)
	return v1alpha1.ServiceSummaryStatus{
		Writer: roleServiceSummary(resource, activeInstances, plan.Membership.Writer, traffic, v1alpha1.RoleWriter),
		Reader: roleServiceSummary(resource, activeInstances, readerServiceMembers(plan, activeInstances, traffic), traffic, v1alpha1.RoleReader),
	}
}

func readerServiceMembers(plan planner.Output, instances []domain.InstancePlan, traffic map[string]string) []string {
	if plan.ReaderServiceMode != planner.ReaderServiceModeFallbackAny {
		return cloneStrings(plan.Membership.Reader)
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

func conditionsFor(resource *v1alpha1.PgBouncerAurora, previous []metav1.Condition, discovery domain.DiscoveryResult, plan planner.Output, monitorErr string, now metav1.Time) []metav1.Condition {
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
	writerReadyStatus, writerReadyReason, writerReadyMessage := roleReadyCondition(resource, plan, v1alpha1.RoleWriter)
	readerReadyStatus, readerReadyReason, readerReadyMessage := roleReadyCondition(resource, plan, v1alpha1.RoleReader)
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
	return []metav1.Condition{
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
}

func trafficTransitionCondition(discovery domain.DiscoveryResult, plan planner.Output) (metav1.ConditionStatus, string, string) {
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

func backendHealthyCondition(plan planner.Output) (metav1.ConditionStatus, string, string) {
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

func roleReadyCondition(resource *v1alpha1.PgBouncerAurora, plan planner.Output, role v1alpha1.Role) (metav1.ConditionStatus, string, string) {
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
	plan planner.Output,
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

func degradedPlanReasons(planReasons []string) []string {
	reasons := make([]string, 0, len(planReasons))
	for _, reason := range planReasons {
		if strings.HasPrefix(reason, "reader fallback to writer") || strings.HasPrefix(reason, "reader fallback carried") {
			continue
		}
		reasons = append(reasons, reason)
	}
	return reasons
}

func roleMismatchMessage(plan planner.Output) string {
	messages := make([]string, 0)
	for _, instance := range activePlanInstances(plan.Instances) {
		if !strings.Contains(instance.Reason, "role mismatch") {
			continue
		}
		messages = append(messages, fmt.Sprintf("%s: %s", instance.Name, instance.Reason))
	}
	return strings.Join(messages, "; ")
}

func readerFallbackFromWriter(plan planner.Output) bool {
	if plan.ReaderServiceMode != planner.ReaderServiceModeFallbackAny {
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
