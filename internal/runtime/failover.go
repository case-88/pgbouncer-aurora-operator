package runtime

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

type topologyEventLog struct {
	Event          string
	OldWriter      string
	NewWriter      string
	AddedReaders   []string
	RemovedReaders []string
}

// topologyEventReport classifies what the operator-facing change is this tick by
// diffing last-applied membership against the plan, so a single event
// (failover / reader_added / reader_removed / reader_membership_changed) can be
// logged instead of a raw label churn. A writer swap takes priority over reader diffs.
func topologyEventReport(resource *v1alpha1.PgBouncerAurora, plan control.Output) topologyEventLog {
	return topologyEventReportForMode(resource, plan, false)
}

func topologyEventReportForMode(resource *v1alpha1.PgBouncerAurora, plan control.Output, writerMode bool) topologyEventLog {
	previousWriter := domain.SingleString(resource.Status.LastAppliedMembership.Writer)
	nextWriter := previousWriter
	if desiredWriter, known := writerMembershipForComparison(plan, writerMode); known {
		nextWriter = domain.SingleString(desiredWriter)
	}
	addedReaders := domain.StringSetDiff(plan.Membership.Reader, resource.Status.LastAppliedMembership.Reader)
	removedReaders := domain.StringSetDiff(resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader)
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

// patchMissingPreviousWriterTemplates handles the old writer that was demoted
// during a failover but is no longer visible in discovery (so the normal
// active-plan template apply skips it). It flips such a Deployment's template to
// reader so a rollout drains its old writer connections. During an active
// failover window the old writer is set traffic=false (protected: it can recover
// and rejoin as a reader) rather than immediately serving.
func (r *PgBouncerAuroraReconciler) patchMissingPreviousWriterTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) error {
	desiredWriter, known := writerMembershipForComparison(plan, r.writerEnabled())
	if !known {
		return nil
	}
	if resource == nil || !membershipChanged(resource.Status.LastAppliedMembership.Writer, desiredWriter) {
		return nil
	}
	desiredWriters := domain.StringSet(desiredWriter)
	activeRoles := instanceRoleSet(activePlanInstances(plan.Instances))
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	for _, instanceName := range resource.Status.LastAppliedMembership.Writer {
		// Skip anyone still an active/desired writer, already handled elsewhere
		// (active plan, detached retention), or disabled — only stranded former
		// writers need this catch-up template flip.
		if instanceName == "" || desiredWriters[instanceName] || activeRoles[instanceName] != "" || detached[instanceName] || domain.InstanceDisabled(resource.Spec.PgBouncer, instanceName) {
			continue
		}
		// A demoted old writer rejoins as a reader born closed (traffic=false):
		// the template flip to reader still rolls its pods to drain old writer
		// connections, and the monitor opens it by live-patching the Pod to
		// traffic=true once it is confirmed healthy as a reader. This is the same
		// born-closed rule templateTrafficSet applies to every reader, so the
		// failover window no longer needs a special template value.
		if err := r.patchDeploymentTemplateRole(ctx, resource, instanceName, v1alpha1.RoleReader, render.TrafficFalseValue); err != nil {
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
func (r *PgBouncerAuroraReconciler) detachRetainedInstanceTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) error {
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

// patchDeploymentTemplateRole rewrites one instance Deployment's role/traffic
// membership labels (both the Deployment and the pod template), triggering a
// rollout that re-selects it into or out of the role Services. It is a no-op
// when the labels already encode the target role and traffic.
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

// roleTemplateLabelsExact reports whether a Deployment's labels and pod-template
// labels already encode exactly the given role and traffic, so
// patchDeploymentTemplateRole can skip a no-op write.
func roleTemplateLabelsExact(deploymentLabels map[string]string, templateLabels map[string]string, role v1alpha1.Role, traffic string) bool {
	return roleMembershipLabelExact(deploymentLabels, role) &&
		roleMembershipLabelExact(templateLabels, role) &&
		boolMembershipLabelExact(templateLabels, render.LabelWriter, role == v1alpha1.RoleWriter) &&
		boolMembershipLabelExact(templateLabels, render.LabelReader, role == v1alpha1.RoleReader) &&
		boolMembershipLabelExact(templateLabels, render.LabelAny, role != "") &&
		trafficLabelExact(templateLabels, traffic)
}
