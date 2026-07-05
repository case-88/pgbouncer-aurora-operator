package controller

import (
	"context"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func (r *PgBouncerAuroraReconciler) applyWriterFailoverFastPath(ctx context.Context, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan *planner.Output) error {
	if resource == nil || plan == nil || plan.Frozen || !discovery.Trusted {
		return nil
	}
	newWriter := singleDiscoveredWriter(discovery.Instances)
	if newWriter == "" || sameStringSet(resource.Status.LastAppliedMembership.Writer, []string{newWriter}) || len(resource.Status.LastAppliedMembership.Writer) == 0 {
		return nil
	}
	if instanceDisabled(resource.Spec.PgBouncer, newWriter) {
		return nil
	}
	if sameStringSet(plan.Membership.Writer, []string{newWriter}) {
		return nil
	}
	readyCounts, err := r.readyPodCounts(ctx, resource)
	if err != nil {
		return err
	}
	if readyCounts[newWriter] == 0 {
		return nil
	}
	plan.Membership.Writer = []string{newWriter}
	for i := range plan.Instances {
		if plan.Instances[i].Name == newWriter && plan.Instances[i].ReadyReplicas < readyCounts[newWriter] {
			plan.Instances[i].ReadyReplicas = readyCounts[newWriter]
		}
	}
	plan.Reasons = append(plan.Reasons, "writer failover fast path")
	return nil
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

func sameStringSet(left []string, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	seen := stringSet(left)
	for _, value := range right {
		if !seen[value] {
			return false
		}
	}
	return true
}

type topologyEventLog struct {
	Event          string
	OldWriter      string
	NewWriter      string
	AddedReaders   []string
	RemovedReaders []string
}

func topologyEventReport(resource *v1alpha1.PgBouncerAurora, plan planner.Output) topologyEventLog {
	previousWriter := singleString(resource.Status.LastAppliedMembership.Writer)
	nextWriter := singleString(plan.Membership.Writer)
	addedReaders := stringSetDiff(plan.Membership.Reader, resource.Status.LastAppliedMembership.Reader)
	removedReaders := stringSetDiff(resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader)
	report := topologyEventLog{
		OldWriter:      previousWriter,
		NewWriter:      nextWriter,
		AddedReaders:   addedReaders,
		RemovedReaders: removedReaders,
	}
	if previousWriter != "" && nextWriter != "" && previousWriter != nextWriter {
		report.Event = "failover"
		return report
	}
	if len(addedReaders) > 0 && len(removedReaders) > 0 {
		report.Event = "reader_membership_changed"
		return report
	}
	if len(addedReaders) > 0 {
		report.Event = "reader_added"
		return report
	}
	if len(removedReaders) > 0 {
		report.Event = "reader_removed"
		return report
	}
	return report
}

func failoverWindowActive(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource != nil &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time)
}

func failoverWindowStatus(current v1alpha1.FailoverWindowStatus, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan planner.Output, now metav1.Time) v1alpha1.FailoverWindowStatus {
	if current.ExpiresAt != nil && !current.ExpiresAt.After(now.Time) {
		current = v1alpha1.FailoverWindowStatus{}
	}
	if failoverWindowStatusActive(current, now) {
		return fillActiveFailoverWindowNewWriter(current, discovery)
	}
	if resource == nil {
		return current
	}
	oldWriter := singleString(resource.Status.LastAppliedMembership.Writer)
	if oldWriter == "" {
		return current
	}
	if discovery.Trusted {
		newWriter := singleDiscoveredWriter(discovery.Instances)
		if newWriter != "" && oldWriter != newWriter {
			return newFailoverWindowStatus(oldWriter, newWriter, now)
		}
	}
	if newWriter := singleFreshRDSMetadataWriter(discovery); newWriter != "" && oldWriter != newWriter {
		return newFailoverWindowStatus(oldWriter, newWriter, now)
	}
	if appliedWriterRoleMismatchAtThreshold(resource, plan) {
		return newFailoverWindowStatus(oldWriter, current.NewWriter, now)
	}
	return current
}

func fillActiveFailoverWindowNewWriter(current v1alpha1.FailoverWindowStatus, discovery domain.DiscoveryResult) v1alpha1.FailoverWindowStatus {
	if strings.TrimSpace(current.NewWriter) != "" {
		return current
	}
	newWriter := ""
	if discovery.Trusted {
		newWriter = singleDiscoveredWriter(discovery.Instances)
	}
	if newWriter == "" {
		newWriter = singleFreshRDSMetadataWriter(discovery)
	}
	if newWriter == "" || newWriter == current.OldWriter {
		return current
	}
	current.NewWriter = newWriter
	return current
}

func effectiveFailoverWindowStatus(current v1alpha1.FailoverWindowStatus, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) v1alpha1.FailoverWindowStatus {
	window := failoverWindowStatus(current, resource, discovery, plan, now)
	if failoverWindowStatusActive(window, now) {
		return window
	}
	if reconstructed := reconstructFailoverWindowFromMissingOldWriter(resource, plan, missingInstances, now); failoverWindowStatusActive(reconstructed, now) {
		return reconstructed
	}
	return window
}

func failoverWindowStatusActive(window v1alpha1.FailoverWindowStatus, now metav1.Time) bool {
	return !now.Time.IsZero() &&
		window.ExpiresAt != nil &&
		window.ExpiresAt.After(now.Time)
}

func reconstructFailoverWindowFromMissingOldWriter(resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) v1alpha1.FailoverWindowStatus {
	if resource == nil || now.Time.IsZero() {
		return v1alpha1.FailoverWindowStatus{}
	}
	newWriter := singleString(plan.Membership.Writer)
	if newWriter == "" {
		return v1alpha1.FailoverWindowStatus{}
	}
	appliedReaders := stringSet(resource.Status.LastAppliedMembership.Reader)
	for _, missing := range missingInstances {
		if missing.InstanceName == "" ||
			missing.InstanceName == newWriter ||
			missing.Role != v1alpha1.RoleWriter ||
			!appliedReaders[missing.InstanceName] ||
			removedInstanceReadyForDelete(resource, missing, now) {
			continue
		}
		startedAt := missing.FirstMissingTime
		if startedAt == nil {
			startedAt = missing.LastMissingTime
		}
		if startedAt == nil {
			startedAt = &now
		}
		expiresAt := metav1.NewTime(startedAt.Add(defaultFailoverWindow))
		return v1alpha1.FailoverWindowStatus{
			OldWriter: missing.InstanceName,
			NewWriter: newWriter,
			StartedAt: cloneTimePtr(startedAt),
			ExpiresAt: &expiresAt,
		}
	}
	return v1alpha1.FailoverWindowStatus{}
}

func newFailoverWindowStatus(oldWriter string, newWriter string, now metav1.Time) v1alpha1.FailoverWindowStatus {
	startedAt := now.DeepCopy()
	expiresAt := metav1.NewTime(now.Add(defaultFailoverWindow))
	return v1alpha1.FailoverWindowStatus{
		OldWriter: oldWriter,
		NewWriter: newWriter,
		StartedAt: startedAt,
		ExpiresAt: &expiresAt,
	}
}

func singleFreshRDSMetadataWriter(discovery domain.DiscoveryResult) string {
	if !discovery.RDSMetadataFresh {
		return ""
	}
	writer := ""
	for _, item := range discovery.RDSMetadata {
		if !item.ClusterWriterKnown || !item.IsClusterWriter || strings.TrimSpace(item.InstanceName) == "" {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = strings.TrimSpace(item.InstanceName)
	}
	return writer
}

func appliedWriterRoleMismatchAtThreshold(resource *v1alpha1.PgBouncerAurora, plan planner.Output) bool {
	writer := singleString(resource.Status.LastAppliedMembership.Writer)
	if writer == "" {
		return false
	}
	threshold := defaultInt32Value(resource.Spec.Monitor.FailureThreshold, 3)
	for _, instance := range plan.Instances {
		if instance.Name != writer || instance.Role != domain.RoleWriter {
			continue
		}
		return !instance.RawHealthy &&
			instance.ConsecutiveFailures >= threshold &&
			strings.Contains(instance.Reason, "role mismatch")
	}
	return false
}

func (r *PgBouncerAuroraReconciler) patchMissingPreviousWriterTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) error {
	if resource == nil || !membershipChanged(resource.Status.LastAppliedMembership.Writer, plan.Membership.Writer) {
		return nil
	}
	desiredWriters := stringSet(plan.Membership.Writer)
	activeRoles := instanceRoleSet(activePlanInstances(plan.Instances))
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	for _, instanceName := range resource.Status.LastAppliedMembership.Writer {
		if instanceName == "" || desiredWriters[instanceName] || activeRoles[instanceName] != "" || detached[instanceName] || instanceDisabled(resource.Spec.PgBouncer, instanceName) {
			continue
		}
		traffic := render.TrafficTrueValue
		if failoverWindowOldWriter(resource, instanceName, now) {
			traffic = render.TrafficFalseValue
		}
		if err := r.patchDeploymentTemplateRole(ctx, resource, instanceName, v1alpha1.RoleReader, traffic); err != nil {
			return err
		}
	}
	return nil
}

// detachRetainedInstanceTemplates strips Writer/Reader Service membership
// labels and marks traffic=none on Deployments of instances that satisfied
// removeAfterMissingCount and removeAfterMissingSeconds.
// removedInstanceRetention preserves the resources, not traffic membership:
// the resulting rollout replaces pods with ones that never match the role
// Service selectors, draining stale client connections gracefully. The role
// label is kept as last observed role for observability.
func (r *PgBouncerAuroraReconciler) detachRetainedInstanceTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) error {
	for instanceName := range trafficDetachedInstancesAt(resource, plan, missingInstances, now) {
		key := types.NamespacedName{Name: render.InstanceResourceName(resource.Name, instanceName), Namespace: resource.Namespace}
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			deployment := &appsv1.Deployment{}
			if err := r.Get(ctx, key, deployment); err != nil {
				return client.IgnoreNotFound(err)
			}
			if !deploymentHasTrafficMembershipLabels(deployment) {
				return nil
			}
			patched := deployment.DeepCopy()
			if patched.Labels == nil {
				patched.Labels = map[string]string{}
			}
			if patched.Spec.Template.Labels == nil {
				patched.Spec.Template.Labels = map[string]string{}
			}
			delete(patched.Labels, render.LabelWriter)
			delete(patched.Labels, render.LabelReader)
			patched.Labels[render.LabelTraffic] = render.TrafficNoneValue
			delete(patched.Spec.Template.Labels, render.LabelWriter)
			delete(patched.Spec.Template.Labels, render.LabelReader)
			patched.Spec.Template.Labels[render.LabelTraffic] = render.TrafficNoneValue
			return r.Patch(ctx, patched, client.MergeFrom(deployment))
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) patchDeploymentTemplateRole(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceName string, role v1alpha1.Role, traffic string) error {
	key := types.NamespacedName{Name: render.InstanceResourceName(resource.Name, instanceName), Namespace: resource.Namespace}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		deployment := &appsv1.Deployment{}
		if err := r.Get(ctx, key, deployment); err != nil {
			return client.IgnoreNotFound(err)
		}
		if deployment.Labels == nil {
			deployment.Labels = map[string]string{}
		}
		if deployment.Spec.Template.Labels == nil {
			deployment.Spec.Template.Labels = map[string]string{}
		}
		if traffic == "" {
			traffic = render.TrafficTrueValue
		}
		if roleTemplateLabelsExact(deployment.Labels, deployment.Spec.Template.Labels, role, traffic) {
			return nil
		}
		patched := deployment.DeepCopy()
		if patched.Labels == nil {
			patched.Labels = map[string]string{}
		}
		if patched.Spec.Template.Labels == nil {
			patched.Spec.Template.Labels = map[string]string{}
		}
		render.ApplyRoleTemplateLabels(patched.Labels, patched.Spec.Template.Labels, role, traffic)
		return r.Patch(ctx, patched, client.MergeFrom(deployment))
	})
}

func failoverWindowOldWriter(resource *v1alpha1.PgBouncerAurora, instanceName string, now metav1.Time) bool {
	if resource == nil || strings.TrimSpace(instanceName) == "" || !failoverWindowStatusActive(resource.Status.FailoverWindow, now) {
		return false
	}
	return strings.TrimSpace(resource.Status.FailoverWindow.OldWriter) == strings.TrimSpace(instanceName)
}

func roleTemplateLabelsExact(deploymentLabels map[string]string, templateLabels map[string]string, role v1alpha1.Role, traffic string) bool {
	return roleMembershipLabelExact(deploymentLabels, role) &&
		roleMembershipLabelExact(templateLabels, role) &&
		boolMembershipLabelExact(templateLabels, render.LabelWriter, role == v1alpha1.RoleWriter) &&
		boolMembershipLabelExact(templateLabels, render.LabelReader, role == v1alpha1.RoleReader) &&
		boolMembershipLabelExact(templateLabels, render.LabelAny, role != "") &&
		trafficLabelExact(templateLabels, traffic)
}
