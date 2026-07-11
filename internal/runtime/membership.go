package runtime

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func membershipChanged(a, b []string) bool {
	if len(a) != len(b) {
		return true
	}
	left := domain.StringSet(a)
	for _, value := range b {
		if !left[value] {
			return true
		}
	}
	return false
}

// writerMembershipForComparison returns the logical writer membership used by
// status/drift/event comparisons. Writer mode intentionally strips the
// per-instance writer Service membership before apply because the writer
// Deployment owns that Service; comparisons still need the plan's actual
// writer instance so a stable pass is not mistaken for a change to nil. The
// bool is false when the plan does not identify exactly one writer, so callers
// can hold the previous comparison baseline instead of inventing a transition.
func writerMembershipForComparison(plan control.Output, writerMode bool) ([]string, bool) {
	if !writerMode {
		return domain.CloneStrings(plan.Membership.Writer), true
	}
	writer := ""
	for _, instance := range plan.Instances {
		if instance.Disabled || instance.Role != v1alpha1.RoleWriter {
			continue
		}
		if writer != "" {
			return nil, false
		}
		writer = instance.Name
	}
	if writer == "" {
		return nil, false
	}
	return []string{writer}, true
}

// patchPodMembership reconciles live Pod labels to the plan in two passes:
// first an additions-only pass that grants membership/traffic without ever
// removing a label, then an exact pass that converges the full set (including
// removals). Adding first means a Pod gains Service traffic as soon as possible
// and we never transiently strip a still-valid membership between the passes.
// Only Pods that survived the additions pass (still present) are reconciled exactly.
func (r *PgBouncerAuroraReconciler) patchPodMembership(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus, nowValues ...metav1.Time) error {
	now := metav1.Time{}
	if len(nowValues) > 0 {
		now = nowValues[0]
	}
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	return r.patchPodMembershipWithDetached(ctx, resource, plan, detached)
}

// patchPodMembershipForLifecycle executes the same label mechanism with the
// lifecycle verdict already calculated by control. The compatibility wrapper
// above remains for focused tests and callers that do not have a Decision.
func (r *PgBouncerAuroraReconciler) patchPodMembershipForLifecycle(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, lifecycle control.ReaderLifecycleVerdict) error {
	return r.patchPodMembershipWithDetached(ctx, resource, plan, lifecycle.State.TrafficDetached)
}

func (r *PgBouncerAuroraReconciler) patchPodMembershipWithDetached(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, detached map[string]bool) error {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return err
	}
	writer := domain.StringSet(plan.Membership.Writer)
	reader := domain.StringSet(plan.Membership.Reader)
	roles := instanceRoleSet(activePlanInstances(plan.Instances))
	traffic := trafficIntentSet(plan)
	// A per-instance Deployment demoted to traffic=none (the former reader
	// deployment of an instance that is now the writer, drained after the
	// ack-gated demote) must have its live pods follow the template to none —
	// otherwise trafficIntentSet keeps them traffic=true (writer role) and they
	// re-enter the Reader Service via member-any during reader fallback. Reading
	// the template respects the existing ack-gating: it is only none once the
	// switch is confirmed.
	demoted, err := r.demotedInstanceTemplates(ctx, resource)
	if err != nil {
		return err
	}
	for name := range demoted {
		detached[name] = true
	}
	livePods := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		// The writer's membership is static (member-writer + traffic=true,
		// set in its own deployment template); it is not a per-instance pod, so
		// the dynamic per-instance patch must leave it alone. See
		// render.IsWriterInstance.
		if render.IsWriterInstance(pods.Items[i].Labels[render.LabelInstance]) {
			continue
		}
		updated, err := r.patchPodMembershipAdditions(ctx, &pods.Items[i], writer, reader, roles, traffic, detached)
		if err != nil {
			return err
		}
		if updated != nil {
			livePods = append(livePods, *updated)
		}
	}
	for i := range livePods {
		if err := r.patchPodMembershipExact(ctx, &livePods[i], writer, reader, roles, traffic, detached); err != nil {
			return err
		}
	}
	return nil
}

// patchPodMembershipAdditions performs the additive half of the two-pass patch:
// it only ever sets member/role/traffic labels toward the intent and never
// deletes one, so it is safe to run first and grants traffic quickly. It returns
// the observed Pod (or nil if it vanished) for the exact pass to finish.
func (r *PgBouncerAuroraReconciler) patchPodMembershipAdditions(
	ctx context.Context,
	pod *corev1.Pod,
	writer map[string]bool,
	reader map[string]bool,
	roles map[string]v1alpha1.Role,
	traffic map[string]string,
	detached map[string]bool,
) (*corev1.Pod, error) {
	var updated *corev1.Pod
	key := types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &corev1.Pod{}
		if err := r.Get(ctx, key, current); err != nil {
			if apierrors.IsNotFound(err) {
				updated = nil
				return nil
			}
			return err
		}
		instanceName := current.Labels[render.LabelInstance]
		intent := desiredPodMembershipIntent(current.Labels, instanceName, writer, reader, roles, traffic, detached)
		if (!intent.Writer || current.Labels[render.LabelWriter] == "true") &&
			(!intent.Reader || current.Labels[render.LabelReader] == "true") &&
			(!intent.Any || current.Labels[render.LabelAny] == "true") &&
			(intent.Role == "" || current.Labels[render.LabelRole] == string(intent.Role)) &&
			(intent.Traffic == "" || current.Labels[render.LabelTraffic] == intent.Traffic) {
			updated = current
			return nil
		}
		patched := current.DeepCopy()
		if patched.Labels == nil {
			patched.Labels = map[string]string{}
		}
		if intent.Writer {
			patched.Labels[render.LabelWriter] = "true"
		}
		if intent.Reader {
			patched.Labels[render.LabelReader] = "true"
		}
		if intent.Any {
			patched.Labels[render.LabelAny] = "true"
		}
		if intent.Role != "" {
			patched.Labels[render.LabelRole] = string(intent.Role)
		}
		if intent.Traffic != "" {
			patched.Labels[render.LabelTraffic] = intent.Traffic
		}
		if err := r.Patch(ctx, patched, client.MergeFrom(current)); err != nil {
			updated = nil
			return client.IgnoreNotFound(err)
		}
		updated = patched
		return nil
	})
	return updated, err
}

// patchPodMembershipExact performs the convergent half of the two-pass patch:
// it sets labels to exactly the intent, deleting any that should no longer be
// present (e.g. removing member-writer from a demoted old writer). Running it
// after the additions pass keeps membership from ever being transiently empty.
func (r *PgBouncerAuroraReconciler) patchPodMembershipExact(
	ctx context.Context,
	pod *corev1.Pod,
	writer map[string]bool,
	reader map[string]bool,
	roles map[string]v1alpha1.Role,
	traffic map[string]string,
	detached map[string]bool,
) error {
	key := types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &corev1.Pod{}
		if err := r.Get(ctx, key, current); err != nil {
			return client.IgnoreNotFound(err)
		}
		instanceName := current.Labels[render.LabelInstance]
		intent := desiredPodMembershipIntent(current.Labels, instanceName, writer, reader, roles, traffic, detached)
		if membershipLabelsExact(current.Labels, intent) {
			return nil
		}
		patched := current.DeepCopy()
		if patched.Labels == nil {
			patched.Labels = map[string]string{}
		}
		setBoolLabel(patched.Labels, render.LabelWriter, intent.Writer)
		setBoolLabel(patched.Labels, render.LabelReader, intent.Reader)
		setBoolLabel(patched.Labels, render.LabelAny, intent.Any)
		if intent.Role != "" {
			patched.Labels[render.LabelRole] = string(intent.Role)
		} else {
			delete(patched.Labels, render.LabelRole)
		}
		setTrafficLabel(patched.Labels, intent.Traffic)
		return client.IgnoreNotFound(r.Patch(ctx, patched, client.MergeFrom(current)))
	})
}

type podMembershipIntent struct {
	Writer  bool
	Reader  bool
	Any     bool
	Role    v1alpha1.Role
	Traffic string
}

// desiredPodMembershipIntent computes the target labels for one Pod. It keeps
// the two meanings separate on purpose: member-writer/member-reader are
// role/topology membership decided by the planner, while traffic is whether the
// Pod may currently receive Service traffic. member-any defaults on for every
// managed Pod (it is the Reader Fallback selector). role is the declared
// topology label and is preserved for observability even when membership is off.
func desiredPodMembershipIntent(labels map[string]string, instanceName string, writer map[string]bool, reader map[string]bool, roles map[string]v1alpha1.Role, traffic map[string]string, detached map[string]bool) podMembershipIntent {
	intent := podMembershipIntent{
		Writer: writer[instanceName],
		Reader: reader[instanceName],
		Role:   roles[instanceName],
	}
	if instanceName != "" {
		intent.Any = true
		intent.Traffic = render.TrafficFalseValue
	}
	if value := traffic[instanceName]; value != "" {
		intent.Traffic = value
	}
	currentRole := v1alpha1.Role(labels[render.LabelRole])
	if detached[instanceName] {
		// The instance satisfied the missing removal policy and is only
		// retained for resource cleanup. Keep the last observed role label
		// for observability but never revive Service membership from it.
		intent.Writer = false
		intent.Reader = false
		intent.Traffic = render.TrafficNoneValue
		if currentRole == v1alpha1.RoleReader || currentRole == v1alpha1.RoleWriter {
			intent.Role = currentRole
		}
		return intent
	}
	switch intent.Role {
	case v1alpha1.RoleReader:
		// role=reader is the declared topology/rollout label. member-reader is
		// traffic membership and must come from the planner, not from role alone.
	case v1alpha1.RoleWriter:
		// A writer pod only carries member-reader when Reader fallback adds
		// a temporary writer-as-reader exception.
	default:
		// Missing previous writers can have their Deployment template flipped to
		// reader before discovery returns them. Preserve that declared role label,
		// but do not revive Service membership from it.
		if currentRole == v1alpha1.RoleReader {
			intent.Role = v1alpha1.RoleReader
		}
		if currentRole == v1alpha1.RoleWriter && intent.Writer {
			intent.Role = v1alpha1.RoleWriter
		}
	}
	return intent
}

// demotedInstanceTemplates returns the set of per-instance instances whose
// Deployment pod template is traffic=none — the drained, demoted state a former
// reader deployment reaches after its instance became the writer (set ack-gated
// by demoteFormerReaderOfWriter). Their live pods must follow the template to
// none instead of trafficIntentSet's writer=true, so a leftover writer-instance
// deployment cannot serve reads through member-any during reader fallback. The
// writer is excluded: its static membership is handled elsewhere.
func (r *PgBouncerAuroraReconciler) demotedInstanceTemplates(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (map[string]bool, error) {
	deployments := &appsv1.DeploymentList{}
	if err := r.List(ctx, deployments, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		instanceName := deployment.Labels[render.LabelInstance]
		if instanceName == "" || render.IsWriterInstance(instanceName) {
			continue
		}
		if deployment.Spec.Template.Labels[render.LabelTraffic] == render.TrafficNoneValue {
			out[instanceName] = true
		}
	}
	return out, nil
}

// templateTrafficSet resolves each active instance's traffic label for the
// Deployment pod template. Unlike trafficIntentSet (which drives the live Pod
// label off momentary monitor health), the template value is structural and
// stable: a reader is born traffic=false (closed) and the monitor opens it by
// live-patching the Pod to traffic=true once it is healthy and Ready; a writer
// is born traffic=true; a detached/deleting instance is traffic=none. Keeping
// health out of the template is deliberate — a health flap must never rewrite
// the template, because that would trigger a Deployment rollout ("open traffic,
// then roll it again"). Genuine role/removal transitions still change the
// template (writer->reader flips true->false, detach flips to none), so their
// rollout still drains stale client connections.
func templateTrafficSet(plan control.Output) map[string]string {
	out := make(map[string]string, len(plan.Instances))
	forceNone := domain.StringSet(plan.TrafficForceNone)
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Name == "" {
			continue
		}
		switch {
		case forceNone[instance.Name]:
			out[instance.Name] = render.TrafficNoneValue
		case instance.Role == v1alpha1.RoleWriter:
			// A writer serves immediately; it is born open.
			out[instance.Name] = render.TrafficTrueValue
		default:
			// A reader is born closed; the monitor opens it via the live Pod
			// patch once it is confirmed healthy and Ready.
			out[instance.Name] = render.TrafficFalseValue
		}
	}
	for name := range forceNone {
		if name != "" {
			out[name] = render.TrafficNoneValue
		}
	}
	return out
}

func membershipLabelsExact(labels map[string]string, intent podMembershipIntent) bool {
	return boolMembershipLabelExact(labels, render.LabelWriter, intent.Writer) &&
		boolMembershipLabelExact(labels, render.LabelReader, intent.Reader) &&
		boolMembershipLabelExact(labels, render.LabelAny, intent.Any) &&
		roleMembershipLabelExact(labels, intent.Role) &&
		trafficLabelExact(labels, intent.Traffic)
}

func boolMembershipLabelExact(labels map[string]string, key string, desired bool) bool {
	value, exists := labels[key]
	if desired {
		return exists && value == "true"
	}
	return !exists
}

func roleMembershipLabelExact(labels map[string]string, desired v1alpha1.Role) bool {
	value, exists := labels[render.LabelRole]
	if desired != "" {
		return exists && value == string(desired)
	}
	return !exists
}

func trafficLabelExact(labels map[string]string, desired string) bool {
	value, exists := labels[render.LabelTraffic]
	if desired != "" {
		return exists && value == desired
	}
	return !exists
}

func instanceRoleSet(instances []domain.InstancePlan) map[string]v1alpha1.Role {
	out := make(map[string]v1alpha1.Role, len(instances))
	for _, instance := range instances {
		if instance.Name != "" {
			out[instance.Name] = instance.Role
		}
	}
	return out
}

// trafficIntentSet resolves each active instance's traffic label. traffic=none is
// a deliberate hold the monitor must never wake. Absent that, a Writer always
// serves traffic (it is not detached on monitor failure), while a Reader only
// serves when it is both healthy and has all desired Pods Ready.
func trafficIntentSet(plan control.Output) map[string]string {
	out := make(map[string]string, len(plan.Instances))
	forceTrue := domain.StringSet(plan.TrafficForceTrue)
	forceNone := domain.StringSet(plan.TrafficForceNone)
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Name == "" {
			continue
		}
		// traffic=none is intentional (delete/disable/retention) and takes
		// precedence over every health-derived value.
		if forceNone[instance.Name] {
			out[instance.Name] = render.TrafficNoneValue
			continue
		}
		switch instance.Role {
		case v1alpha1.RoleWriter:
			// Writer keeps traffic=true regardless of probe failures; a Writer is
			// never detached on monitor failure, only on a trusted topology change.
			out[instance.Name] = render.TrafficTrueValue
		case v1alpha1.RoleReader:
			// Reader serves only when actually healthy and Ready (or force-true after
			// clearing recoveryThreshold); otherwise it is held out of traffic.
			if forceTrue[instance.Name] || (instance.Healthy && instance.PodsReady) {
				out[instance.Name] = render.TrafficTrueValue
			} else {
				out[instance.Name] = render.TrafficFalseValue
			}
		}
	}
	for name := range forceNone {
		if name != "" {
			out[name] = render.TrafficNoneValue
		}
	}
	return out
}

// activePlanInstances forwards to control.ActivePlanInstances so the "which
// instances are active" judgment lives in exactly one place.
func activePlanInstances(instances []domain.InstancePlan) []domain.InstancePlan {
	return control.ActivePlanInstances(instances)
}

// trafficDetachedInstancesAt returns instances that satisfied the missing
// removal policy and are only retained for resource cleanup.
// removedInstanceRetention preserves resources, not traffic membership, so
// these instances must not hold Writer/Reader Service membership labels.
// Instances present in the current plan are excluded so a reappeared
// instance regains membership through the regular active-plan path.
// missingInstances must be the slice computed by the current reconcile (not
// resource.Status.MissingInstances) so detachment applies in the same
// reconcile that crosses the threshold.
func trafficDetachedInstancesAt(resource *v1alpha1.PgBouncerAurora, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) map[string]bool {
	return control.InstanceLifecycleStateFor(resource, plan, missingInstances, now).TrafficDetached
}

func setBoolLabel(labels map[string]string, key string, value bool) {
	if value {
		labels[key] = "true"
		return
	}
	delete(labels, key)
}

func setTrafficLabel(labels map[string]string, value string) {
	if value == "" {
		delete(labels, render.LabelTraffic)
		return
	}
	labels[render.LabelTraffic] = value
}

func (r *PgBouncerAuroraReconciler) planRetiredReaders(
	resource *v1alpha1.PgBouncerAurora,
	plan control.Output,
	fwCtx *writerContext,
	compatibility control.AgentCompatibilityDecision,
	deployments *appsv1.DeploymentList,
	now metav1.Time,
) control.RetiredReaderPlan {
	previous := control.RetiredReaderPlan{Statuses: resource.Status.RetiredReaderResources}
	if plan.Frozen || compatibility.Freeze || fwCtx == nil || deployments == nil {
		return previous
	}

	writerName := render.WriterName(resource)
	var writerDeployment *appsv1.Deployment
	for i := range deployments.Items {
		if deployments.Items[i].Name == writerName {
			writerDeployment = &deployments.Items[i]
			break
		}
	}
	writerAcks := observe.ForInstance(fwCtx.acks, render.WriterInstanceName)
	writerReady := plannedWriterHealthy(plan) &&
		deploymentRolloutHealthy(writerDeployment) &&
		observe.Converged(writerAcks, fwCtx.published.Generation) &&
		agentContractExactlyCompatible(writerAcks)

	return control.DecideRetiredReaders(control.RetiredReaderInput{
		ActiveReaderInstances:   plannedReaderInstances(plan),
		RetainedReaderInstances: missingReaderInstances(resource.Status.MissingInstances),
		WriterInstance:          plannedWriterInstance(plan),
		Workloads:               observedReaderWorkloads(resource, deployments),
		Previous:                resource.Status.RetiredReaderResources,
		Retention:               domain.RemovedInstanceRetention(resource),
		WriterReady:             writerReady,
		Now:                     now,
	})
}

func plannedReaderInstances(plan control.Output) []string {
	out := make([]string, 0, len(plan.Instances))
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleReader {
			out = append(out, instance.Name)
		}
	}
	return out
}

func missingReaderInstances(missing []v1alpha1.MissingInstanceStatus) []string {
	out := make([]string, 0, len(missing))
	for _, instance := range missing {
		if instance.Role == v1alpha1.RoleReader {
			out = append(out, instance.InstanceName)
		}
	}
	return out
}

func plannedWriterInstance(plan control.Output) string {
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			return instance.Name
		}
	}
	return ""
}

func observedReaderWorkloads(resource *v1alpha1.PgBouncerAurora, deployments *appsv1.DeploymentList) []control.ReaderWorkloadObservation {
	out := make([]control.ReaderWorkloadObservation, 0, len(deployments.Items))
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		instanceName := deployment.Labels[render.LabelInstance]
		if instanceName == "" || render.IsWriterInstance(instanceName) {
			continue
		}
		if deployment.Name != render.InstanceResourceName(resource.Name, instanceName) {
			continue
		}
		out = append(out, control.ReaderWorkloadObservation{
			Name:         deployment.Name,
			InstanceName: instanceName,
			TrafficNone:  deployment.Spec.Template.Labels[render.LabelTraffic] == render.TrafficNoneValue,
		})
	}
	return out
}

func plannedWriterHealthy(plan control.Output) bool {
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			return instance.Healthy
		}
	}
	return false
}

func deploymentRolloutHealthy(deployment *appsv1.Deployment) bool {
	if deployment == nil || deployment.Status.ObservedGeneration < deployment.Generation {
		return false
	}
	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}
	return deployment.Status.UpdatedReplicas >= desired &&
		deployment.Status.ReadyReplicas >= desired &&
		deployment.Status.AvailableReplicas >= desired &&
		deployment.Status.UnavailableReplicas == 0
}
