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

// applyWriterFailoverFastPath overrides the plan's Writer membership to a newly
// discovered single writer the moment its Pod is Ready, instead of waiting for
// the planner's usual health convergence. This closes the writer-recovery window
// fast during a failover. It only acts on trusted discovery, a genuine writer
// change (differs from last applied), a non-disabled instance, and a Ready pod;
// any of those missing leaves the planner's decision untouched.
func (r *PgBouncerAuroraReconciler) applyWriterFailoverFastPath(ctx context.Context, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan *planner.Output) error {
	// A frozen plan or untrusted discovery means we cannot trust a writer change;
	// never fast-path routing off unreliable topology.
	if resource == nil || plan == nil || plan.Frozen || !discovery.Trusted {
		return nil
	}
	newWriter := domain.SingleDiscoveredWriter(discovery.Instances)
	// Require a single, actually-new writer. No prior applied writer means this is
	// initial bring-up, not a failover, so let the normal planner path handle it.
	if newWriter == "" || sameStringSet(resource.Status.LastAppliedMembership.Writer, []string{newWriter}) || len(resource.Status.LastAppliedMembership.Writer) == 0 {
		return nil
	}
	if domain.InstanceDisabled(resource.Spec.PgBouncer, newWriter) {
		return nil
	}
	// Planner already routes to this writer; nothing to accelerate.
	if sameStringSet(plan.Membership.Writer, []string{newWriter}) {
		return nil
	}
	readyCounts, err := r.readyPodCounts(ctx, resource)
	if err != nil {
		return err
	}
	// Do not send writer traffic to a pod that has no Ready replica yet.
	if readyCounts[newWriter] == 0 {
		return nil
	}
	plan.Membership.Writer = []string{newWriter}
	for i := range plan.Instances {
		if plan.Instances[i].Name == newWriter && plan.Instances[i].ReadyReplicas < readyCounts[newWriter] {
			plan.Instances[i].ReadyReplicas = readyCounts[newWriter]
			plan.Instances[i].PodsReady = domain.InstanceAllPodsReady(plan.Instances[i])
		}
	}
	plan.Reasons = append(plan.Reasons, "writer failover fast path")
	return nil
}

func sameStringSet(left []string, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	seen := domain.StringSet(left)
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

// topologyEventReport classifies what the operator-facing change is this tick by
// diffing last-applied membership against the plan, so a single event
// (failover / reader_added / reader_removed / reader_membership_changed) can be
// logged instead of a raw label churn. A writer swap takes priority over reader diffs.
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

// failoverWindowStatus is the window state machine. An expired window is cleared
// first. An already-open window stays open (only backfilling the new writer once
// known) — it is a fixed protection window, not extended by fresh signals. When
// no window is open, it opens one if any of the three failover triggers fires:
// a writer change in trusted SQL discovery, a writer change in fresh RDS
// metadata, or the applied writer hitting role-mismatch at the failure threshold.
func failoverWindowStatus(current v1alpha1.FailoverWindowStatus, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan planner.Output, now metav1.Time) v1alpha1.FailoverWindowStatus {
	// Drop a window whose deadline already passed so we fall through to possibly
	// opening a fresh one rather than resurrecting the old.
	if current.ExpiresAt != nil && !current.ExpiresAt.After(now.Time) {
		current = v1alpha1.FailoverWindowStatus{}
	}
	// While active, never restart the timer; just learn the new writer if it was
	// not yet known when the window opened.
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
	// Trigger 1: trusted SQL discovery shows a different single writer.
	sqlWriter := ""
	if discovery.Trusted {
		sqlWriter = domain.SingleDiscoveredWriter(discovery.Instances)
		if sqlWriter != "" && oldWriter != sqlWriter {
			return newFailoverWindowStatus(oldWriter, sqlWriter, now)
		}
	}
	// Trigger 2: fresh RDS metadata reports a different cluster writer.
	if newWriter := singleFreshRDSMetadataWriter(discovery); sqlWriter == "" && newWriter != "" && oldWriter != newWriter {
		return newFailoverWindowStatus(oldWriter, newWriter, now)
	}
	// Trigger 3: our current writer keeps failing role sanity (read-only), a
	// failover suspicion even before discovery confirms the new writer.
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
		newWriter = domain.SingleDiscoveredWriter(discovery.Instances)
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

// effectiveFailoverWindowStatus is the value the rest of the reconcile uses. It
// takes the normal state-machine result, but if that yields no active window it
// tries to reconstruct one from a missing old writer. That covers the failover
// case where the old writer vanished from discovery entirely (so trigger 1 never
// fires) yet its protection window should still be honored idempotently across
// operator restarts, computed from persisted missing-instance timestamps.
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

// reconstructFailoverWindowFromMissingOldWriter rebuilds a failover window when
// the old writer disappeared from discovery but was demoted into the Reader
// membership (the normal failover step-3 outcome) and has not yet aged out for
// deletion. The window is derived from the instance's persisted first/last
// missing timestamps so the same window is recomputed deterministically even
// after an operator restart, without needing in-memory state.
func reconstructFailoverWindowFromMissingOldWriter(resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) v1alpha1.FailoverWindowStatus {
	if resource == nil || now.Time.IsZero() {
		return v1alpha1.FailoverWindowStatus{}
	}
	newWriter := singleString(plan.Membership.Writer)
	if newWriter == "" {
		return v1alpha1.FailoverWindowStatus{}
	}
	appliedReaders := domain.StringSet(resource.Status.LastAppliedMembership.Reader)
	for _, missing := range missingInstances {
		// Only a former writer, now carried as a reader and not yet ready for
		// deletion, qualifies as the protected old writer to rebuild the window from.
		if missing.InstanceName == "" ||
			missing.InstanceName == newWriter ||
			missing.Role != v1alpha1.RoleWriter ||
			!appliedReaders[missing.InstanceName] ||
			domain.RemovedInstanceReadyForDelete(resource, missing, now) {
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
			StartedAt: domain.CloneTimePtr(startedAt),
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

// appliedWriterRoleMismatchAtThreshold reports whether the current writer has
// been reporting the wrong role (read-only) past the failure threshold. Per the
// spec a Writer's role mismatch is treated as failover suspicion, not as a
// reason to detach writer traffic, so this only opens a failover window and does
// not itself change membership.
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

// patchMissingPreviousWriterTemplates handles the old writer that was demoted
// during a failover but is no longer visible in discovery (so the normal
// active-plan template apply skips it). It flips such a Deployment's template to
// reader so a rollout drains its old writer connections. During an active
// failover window the old writer is set traffic=false (protected: it can recover
// and rejoin as a reader) rather than immediately serving.
func (r *PgBouncerAuroraReconciler) patchMissingPreviousWriterTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan planner.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) error {
	if resource == nil || !membershipChanged(resource.Status.LastAppliedMembership.Writer, plan.Membership.Writer) {
		return nil
	}
	desiredWriters := domain.StringSet(plan.Membership.Writer)
	activeRoles := instanceRoleSet(activePlanInstances(plan.Instances))
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	for _, instanceName := range resource.Status.LastAppliedMembership.Writer {
		// Skip anyone still an active/desired writer, already handled elsewhere
		// (active plan, detached retention), or disabled — only stranded former
		// writers need this catch-up template flip.
		if instanceName == "" || desiredWriters[instanceName] || activeRoles[instanceName] != "" || detached[instanceName] || domain.InstanceDisabled(resource.Spec.PgBouncer, instanceName) {
			continue
		}
		traffic := render.TrafficTrueValue
		// Old writer inside its protection window: hold traffic=false so it only
		// serves once the monitor confirms it healthy as a reader.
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

// planFromObservation feeds one observation snapshot into the planner.
func (r *PgBouncerAuroraReconciler) planFromObservation(resource *v1alpha1.PgBouncerAurora, obs observation, now metav1.Time) planner.Output {
	return planner.Plan(planner.Input{
		Resource:         resource,
		DiscoveryTrusted: obs.discovery.Trusted,
		Discovered:       obs.discovery.Instances,
		Health:           obs.health,
		CachedHealth:     obs.cachedHealth,
		MissingInstances: obs.missing,
		RDSMetadataFresh: obs.discovery.RDSMetadataFresh,
		RDSMetadata:      obs.discovery.RDSMetadata,
		Now:              now,
	})
}

// planWithFailoverWindow computes the plan against a working copy of the
// resource whose failover window has been (re)computed. The window and the
// plan feed each other: a bare writer change can open the window before
// planning, and the plan (including the fast-path writer) can reveal a
// failover the seed pass missed — in that case the window is recomputed and
// the plan runs once more so old/new-writer protection lands in the same
// apply. Returns the effective resource copy the rest of the pass must use.
func (r *PgBouncerAuroraReconciler) planWithFailoverWindow(ctx context.Context, resource *v1alpha1.PgBouncerAurora, obs observation, now metav1.Time) (*v1alpha1.PgBouncerAurora, planner.Output, error) {
	effectiveResource := resource.DeepCopy()
	// Seed the window from discovery/missing state before planning. A plan-less
	// pass here catches windows we can open from a bare writer change; the plan
	// itself may reveal more (fast-path new writer), handled by the recompute below.
	effectiveResource.Status.FailoverWindow = effectiveFailoverWindowStatus(effectiveResource.Status.FailoverWindow, effectiveResource, obs.discovery, planner.Output{}, obs.missing, now)
	plan := r.planFromObservation(effectiveResource, obs, now)
	// Promote a confirmed new writer into the plan immediately instead of waiting
	// for the planner's normal health gating, so writer traffic follows a failover
	// within the same tick once the new writer's pod is Ready.
	if err := r.applyWriterFailoverFastPath(ctx, effectiveResource, obs.discovery, &plan); err != nil {
		return nil, planner.Output{}, err
	}
	finalWindow := effectiveFailoverWindowStatus(effectiveResource.Status.FailoverWindow, effectiveResource, obs.discovery, plan, obs.missing, now)
	if hashObject(finalWindow) != hashObject(effectiveResource.Status.FailoverWindow) {
		effectiveResource.Status.FailoverWindow = finalWindow
		plan = r.planFromObservation(effectiveResource, obs, now)
		if err := r.applyWriterFailoverFastPath(ctx, effectiveResource, obs.discovery, &plan); err != nil {
			return nil, planner.Output{}, err
		}
	}
	return effectiveResource, plan, nil
}

func defaultInt32Value(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}
