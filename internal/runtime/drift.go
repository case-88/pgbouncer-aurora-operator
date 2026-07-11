package runtime

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// applyReason* are the causes shouldApplyPlan/cachedPlanNeedsApply return to
// explain why a reconcile applied (or skipped) desired state. They are logged
// verbatim as the apply "cause", so keep the string values readable and stable.
// Each comment states the condition that produces the cause.
const (
	// applyReasonFrozen: the plan is frozen because discovery/health is not
	// trustworthy; nothing is applied and the last known-good routing is kept.
	applyReasonFrozen = "frozen"
	// applyReasonGenerationOrNeverApplied: the CR spec generation changed since
	// the last apply, or the CR has never been applied yet.
	applyReasonGenerationOrNeverApplied = "spec-applied"
	// applyReasonDesiredStateChanged: a fresh discovery/monitor run produced a
	// desired state (membership/topology) that differs from what is applied.
	applyReasonDesiredStateChanged = "routing-changed"
	// applyReasonRemovedInstanceRetentionExpired: a removed instance's retention
	// window elapsed, so its retained resources are due for cleanup.
	applyReasonRemovedInstanceRetentionExpired = "retained-instance-cleanup"
	// applyReasonRetiredReaderDetected: a demoted per-instance reader now
	// belongs to the fixed writer and has entered its independent retention.
	applyReasonRetiredReaderDetected = "retired-reader-detected"
	// applyReasonRetiredReaderRetentionExpired: a retired reader's retention
	// elapsed after the fixed writer returned to a healthy, acknowledged state.
	applyReasonRetiredReaderRetentionExpired = "retired-reader-cleanup"
	// applyReasonConfigMapUpdated: a managed ConfigMap no longer matches the
	// desired PgBouncer configuration render.
	applyReasonConfigMapUpdated = "config-updated"
	// applyReasonDeploymentTemplateUpdated: a managed PgBouncer Deployment's pod
	// template must change, usually because role/traffic labels changed.
	applyReasonDeploymentTemplateUpdated = "deployment-template-updated"
	// applyReasonAgentUpgrade: Smart selected exactly one Deployment whose agent
	// configuration fingerprint must be recorded in its Pod template.
	applyReasonAgentUpgrade = "agent-upgrade"
	// applyReasonRetainedInstanceDetached: a retained missing instance still has
	// role Service membership labels and must be detached from traffic.
	applyReasonRetainedInstanceDetached = "retained-instance-detached"
	// applyReasonStaleRoleServiceExists: a role Service exists that is no longer
	// expected and must be cleaned up.
	applyReasonStaleRoleServiceExists = "stale-service-cleanup"
	// applyReasonServiceUpdated: a managed Service spec must change.
	applyReasonServiceUpdated = "service-updated"
	// applyReasonPodLabelsUpdated: a live Pod's role/traffic labels must be
	// re-synced to match the current routing plan.
	applyReasonPodLabelsUpdated = "pod-labels-updated"
	// applyReasonNoChange: everything already matches desired state; nothing to apply.
	applyReasonNoChange = "no-change"
	// applyReasonMissingSuffix builds "<kind>-missing:<name>" (kind = configmap,
	// deployment, or service) when an expected managed resource is absent and
	// must be created.
	applyReasonMissingSuffix = "-missing:"
	// trafficDetachCauseMissingThreshold: a missing instance satisfied both
	// removeAfterMissingCount and removeAfterMissingSeconds, so retained
	// PgBouncer resources stay around but stop serving role Service traffic.
	trafficDetachCauseMissingThreshold = "missing-threshold-reached"
)

// shouldApplyPlan decides whether this tick mutates cluster state, and returns
// the cause string logged as the apply reason. Checks are ordered cheapest and
// most decisive first: a frozen plan never applies; a spec generation bump or a
// never-applied CR always does; then a changed desired state (only trusted when
// discovery/monitor actually ran this tick); then retention-expiry cleanup; and
// finally the expensive live-object drift scan. The first match wins so we do
// no more API reads than needed to justify (or skip) an apply.
func (r *PgBouncerAuroraReconciler) shouldApplyPlan(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, readerLifecycle control.ReaderLifecycleVerdict, agentUpgrade control.AgentUpgradePlan, missingInstances []v1alpha1.MissingInstanceStatus, discoveryRan bool, monitorRan bool, now metav1.Time, retiredReaders ...control.RetiredReaderPlan) (bool, string, string, error) {
	retiredReaderPlan := control.RetiredReaderPlan{}
	if len(retiredReaders) > 0 {
		retiredReaderPlan = retiredReaders[0]
	}
	// A frozen plan is a deliberate safety hold: keep last known routing, apply nothing.
	if plan.Frozen {
		return false, applyReasonFrozen, "", nil
	}
	if resource.Generation != resource.Status.ObservedGeneration ||
		resource.Status.LastAppliedTime == nil {
		return true, applyReasonGenerationOrNeverApplied, "", nil
	}
	// Only trust a "routing changed" signal when fresh data produced it; a cached
	// tick must not flip membership off stale health/control.
	if discoveryRan || monitorRan {
		if planDesiredStateChanged(resource, plan, r.writerEnabled()) {
			return true, applyReasonDesiredStateChanged, "", nil
		}
	}
	// A retained instance whose retention window expired is due for deletion even
	// if nothing else changed this tick.
	if readerLifecycle.State.DeletionDueAny() {
		return true, applyReasonRemovedInstanceRetentionExpired, "", nil
	}
	if retiredReaderPlan.NewRetirements {
		return true, applyReasonRetiredReaderDetected, "", nil
	}
	if retiredReaderPlan.CleanupDue() {
		return true, applyReasonRetiredReaderRetentionExpired, "", nil
	}
	if agentUpgrade.SelectedDeployment != "" {
		return true, applyReasonAgentUpgrade, agentUpgrade.SelectedDeployment, nil
	}
	// Nothing in the plan changed; fall back to scanning live objects for drift
	// (missing resources, template/label divergence) that needs re-converging.
	needsApply, reason, detail, err := r.cachedPlanNeedsApply(ctx, resource, plan, readerLifecycle, agentUpgrade, missingInstances, now)
	if err != nil {
		return false, "", "", err
	}
	return needsApply, reason, detail, nil
}

func planDesiredStateChanged(resource *v1alpha1.PgBouncerAurora, plan control.Output, writerMode bool) bool {
	writerChanged := false
	if desiredWriter, known := writerMembershipForComparison(plan, writerMode); known {
		writerChanged = membershipChanged(resource.Status.LastAppliedMembership.Writer, desiredWriter)
	}
	return writerChanged ||
		membershipChanged(resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader) ||
		domain.HashObject(instanceApplyShapeFromStatus(resource.Status.Instances)) != domain.HashObject(instanceApplyShapeFromPlan(plan.Instances))
}

// cachedPlanNeedsApply scans the live managed objects (ConfigMaps, Deployments,
// Services, then Pods) for any drift from what the plan expects and returns the
// first divergence found as the apply cause. This is the fallback path used when
// the plan itself is unchanged, so it catches out-of-band edits, missing
// resources, and label/template skew that still require re-convergence.
func (r *PgBouncerAuroraReconciler) cachedPlanNeedsApply(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, readerLifecycle control.ReaderLifecycleVerdict, agentUpgrade control.AgentUpgradePlan, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) (bool, string, string, error) {
	expectedNames := expectedManagedResourceNames(resource, plan, r.writerEnabled())
	for _, list := range []struct {
		items client.ObjectList
		kind  string
	}{
		{items: &corev1.ConfigMapList{}, kind: "configmap"},
		{items: &appsv1.DeploymentList{}, kind: "deployment"},
		{items: &corev1.ServiceList{}, kind: "service"},
	} {
		if err := r.List(ctx, list.items, client.InNamespace(resource.Namespace), client.MatchingLabels{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   render.ClusterLabelValue(resource.Name),
		}); err != nil {
			return false, "", "", err
		}
		missing, missingName, err := missingExpectedNames(list.items, expectedNames[list.kind])
		if err != nil {
			return false, "", "", err
		}
		if missing {
			return true, list.kind + applyReasonMissingSuffix + missingName, "", nil
		}
		// In slot mode the per-instance ConfigMaps are agent desired configs
		// whose convergence (generation bumps on real change only) is owned by
		// the writer pass every tick, so the byte-compare against the
		// classic render does not apply.
		if list.kind == "configmap" && !r.writerEnabled() && configMapNeedsUpdate(resource, plan, list.items.(*corev1.ConfigMapList)) {
			return true, applyReasonConfigMapUpdated, "", nil
		}
		if list.kind == "deployment" {
			deployments, ok := list.items.(*appsv1.DeploymentList)
			if !ok {
				return false, "", "", fmt.Errorf("unexpected list type for deployment kind: %T", list.items)
			}
			needsUpdate, detail, err := r.deploymentTemplateNeedsUpdate(ctx, resource, plan, agentUpgrade, deployments)
			if err != nil {
				return false, "", "", err
			}
			if needsUpdate {
				return true, applyReasonDeploymentTemplateUpdated, detail, nil
			}
			if retainedTemplateMembershipNeedsUpdate(resource, plan, deployments, missingInstances, now) {
				return true, applyReasonRetainedInstanceDetached, "", nil
			}
		}
		if list.kind == "service" {
			services := list.items.(*corev1.ServiceList)
			if staleRoleServiceExists(resource, services, expectedNames[list.kind]) {
				return true, applyReasonStaleRoleServiceExists, "", nil
			}
			if serviceNeedsUpdate(resource, plan, services) {
				return true, applyReasonServiceUpdated, "", nil
			}
		}
	}
	needsUpdate, err := r.podMembershipLabelsNeedUpdateForLifecycle(ctx, resource, plan, readerLifecycle)
	if err != nil {
		return false, "", "", err
	}
	if needsUpdate {
		return true, applyReasonPodLabelsUpdated, "", nil
	}
	return false, applyReasonNoChange, "", nil
}

// configMapNeedsUpdate reports whether any existing instance ConfigMap's data
// diverged from a fresh render of the desired PgBouncer configuration. Absent
// ConfigMaps are handled by the missing-name check, not here.
func configMapNeedsUpdate(resource *v1alpha1.PgBouncerAurora, plan control.Output, configMaps *corev1.ConfigMapList) bool {
	byName := make(map[string]*corev1.ConfigMap, len(configMaps.Items))
	for i := range configMaps.Items {
		configMap := &configMaps.Items[i]
		byName[configMap.Name] = configMap
	}
	for _, instance := range activePlanInstances(plan.Instances) {
		expected := render.ConfigMap(resource, instance.InstanceObservation)
		existing := byName[expected.Name]
		if existing == nil {
			continue
		}
		if !reflect.DeepEqual(existing.Data, expected.Data) || !reflect.DeepEqual(existing.BinaryData, expected.BinaryData) {
			return true
		}
	}
	return false
}

// serviceNeedsUpdate reports whether any per-instance Service or either role
// Service (Writer/Reader) drifted from desired. The Reader role Service is
// rendered with the fallback-any selector when the plan is in Reader Fallback
// mode, so a change in fallback state shows up here as a selector diff.
func serviceNeedsUpdate(resource *v1alpha1.PgBouncerAurora, plan control.Output, services *corev1.ServiceList) bool {
	byName := make(map[string]*corev1.Service, len(services.Items))
	for i := range services.Items {
		service := &services.Items[i]
		byName[service.Name] = service
	}
	for _, instance := range activePlanInstances(plan.Instances) {
		expected := render.InstanceService(resource, instance)
		existing := byName[expected.Name]
		if existing != nil && serviceSpecNeedsUpdate(existing, expected) {
			return true
		}
	}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		expected := render.RoleService(resource, role, plan.ReaderServiceMode == control.ReaderServiceModeFallbackAny)
		if expected == nil {
			continue
		}
		existing := byName[expected.Name]
		if existing != nil && serviceSpecNeedsUpdate(existing, expected) {
			return true
		}
	}
	return false
}

func serviceSpecNeedsUpdate(existing *corev1.Service, expected *corev1.Service) bool {
	return existing.Spec.Type != expected.Spec.Type ||
		!reflect.DeepEqual(existing.Spec.Selector, expected.Spec.Selector) ||
		!servicePortsEqualIgnoringAllocated(existing.Spec.Ports, expected.Spec.Ports) ||
		!reflect.DeepEqual(existing.Annotations, expected.Annotations)
}

// servicePortsEqualIgnoringAllocated compares ports while ignoring NodePort,
// which the API server allocates. Comparing it would report perpetual drift and
// cause needless updates, so only the declared fields are matched here.
func servicePortsEqualIgnoringAllocated(left []corev1.ServicePort, right []corev1.ServicePort) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].Name != right[i].Name ||
			left[i].Protocol != right[i].Protocol ||
			left[i].Port != right[i].Port ||
			left[i].TargetPort != right[i].TargetPort ||
			left[i].AppProtocol == nil && right[i].AppProtocol != nil ||
			left[i].AppProtocol != nil && right[i].AppProtocol == nil {
			return false
		}
		if left[i].AppProtocol != nil && right[i].AppProtocol != nil && *left[i].AppProtocol != *right[i].AppProtocol {
			return false
		}
	}
	return true
}

// deploymentTemplateNeedsUpdate reports whether any instance Deployment's pod
// template diverged from desired: DBI identity/backfill, replica count, strategy,
// or the pod template itself (which carries the role/traffic membership labels).
// A template change here is what triggers the rollout that drains stale client
// connections during role transitions.
func (r *PgBouncerAuroraReconciler) deploymentTemplateNeedsUpdate(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, agentUpgrade control.AgentUpgradePlan, deployments *appsv1.DeploymentList) (bool, string, error) {
	if len(activePlanInstances(plan.Instances)) == 0 {
		return false, "", nil
	}
	byName := make(map[string]*appsv1.Deployment, len(deployments.Items))
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		byName[deployment.Name] = deployment
	}
	authFileHash := apply.AuthFileHash(ctx, r.Client, resource)
	traffic := templateTrafficSet(plan)
	for _, instance := range activePlanInstances(plan.Instances) {
		input := render.InstanceRenderInput{Owner: resource, Instance: instance, AuthFileHash: authFileHash, Traffic: traffic[instance.Name]}
		var expected *appsv1.Deployment
		if r.writerEnabled() {
			if instance.Role == v1alpha1.RoleWriter {
				// The writer deployment converges through its own
				// hash-annotation path, not the per-instance scan.
				continue
			}
			name := render.InstanceResourceName(resource.Name, instance.Name)
			image := agentUpgrade.ImageFor(name, r.Writer.EffectiveAgentImage(resource))
			configHash := agentUpgrade.ConfigHashFor(name, render.AgentConfigurationHash(resource, r.Writer.EffectiveAgentImage(resource), name))
			expected = render.ReaderAgentDeployment(input, image, configHash)
		} else {
			expected = render.InstanceDeployment(input)
		}
		existing := byName[expected.Name]
		if existing == nil {
			continue
		}
		if r.writerEnabled() && !agentUpgrade.ShouldApplyConfig(expected.Name) {
			render.PreserveAgentConfiguration(expected, existing)
		}
		// Summarize which aspect diverged so the apply log can say what a
		// routine template sync actually changed.
		aspects := make([]string, 0, 3)
		if deploymentDbiMetadataNeedsUpdate(existing, expected) {
			aspects = append(aspects, "dbi identity")
		}
		if int32Value(existing.Spec.Replicas) != int32Value(expected.Spec.Replicas) {
			aspects = append(aspects, "replicas")
		}
		if existing.Spec.Strategy.Type != expected.Spec.Strategy.Type {
			aspects = append(aspects, "strategy")
		}
		if !podTemplateSemanticallyEqual(existing.Spec.Template, expected.Spec.Template) {
			aspects = append(aspects, "pod template")
		}
		if len(aspects) > 0 {
			return true, fmt.Sprintf("%s (%s)", instance.Name, strings.Join(aspects, ", ")), nil
		}
	}
	return false, "", nil
}

// deploymentDbiMetadataNeedsUpdate covers the two DBI-label cases worth a write:
// backfilling a newly-known DbiResourceId onto a Deployment that lacked it, and
// a genuine identity change (same instance name, different physical DBI) which
// signals a re-created backend that must be re-rolled.
func deploymentDbiMetadataNeedsUpdate(existing *appsv1.Deployment, expected *appsv1.Deployment) bool {
	return deploymentDbiLabelBackfillNeeded(existing, expected) || deploymentDbiIdentityChanged(existing, expected)
}

func deploymentDbiLabelBackfillNeeded(existing *appsv1.Deployment, expected *appsv1.Deployment) bool {
	existingValue := deploymentDbiLabel(existing)
	expectedValue := deploymentDbiLabel(expected)
	return existingValue == "" && expectedValue != ""
}

func deploymentDbiIdentityChanged(existing *appsv1.Deployment, expected *appsv1.Deployment) bool {
	existingValue := deploymentDbiLabel(existing)
	expectedValue := deploymentDbiLabel(expected)
	return existingValue != "" && expectedValue != "" && existingValue != expectedValue
}

func deploymentDbiLabel(deployment *appsv1.Deployment) string {
	if deployment == nil || deployment.Labels == nil {
		return ""
	}
	return strings.TrimSpace(deployment.Labels[render.LabelDbiResourceID])
}

// podTemplateSemanticallyEqual compares pod templates after normalizing away
// server-defaulted fields (DNS policy, scheduler name, probe defaults, TCP
// protocol, etc.). Without this, the API server's defaults on the stored object
// would never match our render and every reconcile would report false drift.
func podTemplateSemanticallyEqual(existing corev1.PodTemplateSpec, expected corev1.PodTemplateSpec) bool {
	normalizePodTemplateForComparison(&existing)
	normalizePodTemplateForComparison(&expected)
	return apiequality.Semantic.DeepEqual(existing, expected)
}

func normalizePodTemplateForComparison(template *corev1.PodTemplateSpec) {
	if len(template.Labels) == 0 {
		template.Labels = nil
	}
	if template.Spec.DNSPolicy == corev1.DNSClusterFirst {
		template.Spec.DNSPolicy = ""
	}
	if template.Spec.SchedulerName == corev1.DefaultSchedulerName {
		template.Spec.SchedulerName = ""
	}
	if template.Spec.DeprecatedServiceAccount != "" && template.Spec.DeprecatedServiceAccount == template.Spec.ServiceAccountName {
		template.Spec.DeprecatedServiceAccount = ""
	}
	if template.Spec.SecurityContext != nil && reflect.DeepEqual(template.Spec.SecurityContext, &corev1.PodSecurityContext{}) {
		template.Spec.SecurityContext = nil
	}
	if template.Spec.EnableServiceLinks != nil && *template.Spec.EnableServiceLinks {
		template.Spec.EnableServiceLinks = nil
	}
	for i := range template.Spec.Volumes {
		normalizeVolumeForComparison(&template.Spec.Volumes[i])
	}
	for i := range template.Spec.Containers {
		normalizeContainerForComparison(&template.Spec.Containers[i])
	}
	for i := range template.Spec.InitContainers {
		normalizeContainerForComparison(&template.Spec.InitContainers[i])
	}
}

func normalizeContainerForComparison(container *corev1.Container) {
	if container.TerminationMessagePath == "/dev/termination-log" {
		container.TerminationMessagePath = ""
	}
	if container.TerminationMessagePolicy == corev1.TerminationMessageReadFile {
		container.TerminationMessagePolicy = ""
	}
	if container.SecurityContext != nil && reflect.DeepEqual(container.SecurityContext, &corev1.SecurityContext{}) {
		container.SecurityContext = nil
	}
	normalizeProbeForComparison(container.ReadinessProbe)
	normalizeProbeForComparison(container.LivenessProbe)
	normalizeProbeForComparison(container.StartupProbe)
	for i := range container.Ports {
		if container.Ports[i].Protocol == corev1.ProtocolTCP {
			container.Ports[i].Protocol = ""
		}
	}
	// The API server defaults a downward-API fieldRef's apiVersion to v1; the
	// renderer leaves it unset. Without this the rendered and live templates
	// never compare equal, which drives an endless template-update loop.
	for i := range container.Env {
		if ref := container.Env[i].ValueFrom; ref != nil && ref.FieldRef != nil && ref.FieldRef.APIVersion == "v1" {
			ref.FieldRef.APIVersion = ""
		}
	}
}

func normalizeProbeForComparison(probe *corev1.Probe) {
	if probe == nil {
		return
	}
	if probe.SuccessThreshold == 1 {
		probe.SuccessThreshold = 0
	}
	if probe.FailureThreshold == 3 {
		probe.FailureThreshold = 0
	}
	// The API server defaults an HTTPGet probe's scheme to HTTP; the renderer
	// leaves it unset. Without this the rendered and live templates never
	// compare equal, which drives an endless template-update loop.
	if probe.HTTPGet != nil && probe.HTTPGet.Scheme == corev1.URISchemeHTTP {
		probe.HTTPGet.Scheme = ""
	}
}

func normalizeVolumeForComparison(volume *corev1.Volume) {
	if volume.ConfigMap != nil && volume.ConfigMap.DefaultMode != nil && *volume.ConfigMap.DefaultMode == 420 {
		volume.ConfigMap.DefaultMode = nil
	}
	if volume.Secret != nil && volume.Secret.DefaultMode != nil && *volume.Secret.DefaultMode == 420 {
		volume.Secret.DefaultMode = nil
	}
}

func int32Value(value *int32) int32 {
	if value == nil {
		return 0
	}
	return *value
}

func expectedManagedResourceNames(resource *v1alpha1.PgBouncerAurora, plan control.Output, writer bool) map[string]map[string]bool {
	out := map[string]map[string]bool{
		"configmap":  {},
		"deployment": {},
		"service":    {},
	}
	for _, instance := range activePlanInstances(plan.Instances) {
		// In writer mode the writer instance has no per-instance
		// workload: the fixed <cr>-writer deployment owns that role.
		if writer && instance.Role == v1alpha1.RoleWriter {
			continue
		}
		name := render.InstanceResourceName(resource.Name, instance.Name)
		out["configmap"][name] = true
		out["deployment"][name] = true
		out["service"][name] = true
	}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		if service := render.RoleService(resource, role); service != nil {
			out["service"][service.Name] = true
		}
	}
	return out
}

func missingExpectedNames(list client.ObjectList, expected map[string]bool) (bool, string, error) {
	if len(expected) == 0 {
		return false, "", nil
	}
	seen := map[string]bool{}
	items, err := listItems(list)
	if err != nil {
		return false, "", err
	}
	for _, item := range items {
		seen[item.GetName()] = true
	}
	for name := range expected {
		if !seen[name] {
			return true, name, nil
		}
	}
	return false, "", nil
}

// staleRoleServiceExists reports whether a role Service survives that the plan
// no longer wants (e.g. after the configured Service name changed), so it can be
// cleaned up. Per-instance Services and non-role Services are skipped.
func staleRoleServiceExists(resource *v1alpha1.PgBouncerAurora, services *corev1.ServiceList, desiredNames map[string]bool) bool {
	for i := range services.Items {
		service := &services.Items[i]
		// Per-instance Services carry LabelInstance; only cluster-wide role
		// Services are candidates for stale-role cleanup.
		if service.Labels[render.LabelInstance] != "" {
			continue
		}
		if service.Labels[render.LabelServiceRole] == "" && !isLegacyRoleService(resource, service) {
			continue
		}
		if desiredNames[service.Name] {
			continue
		}
		return true
	}
	return false
}

func listItems(list client.ObjectList) ([]client.Object, error) {
	switch typed := list.(type) {
	case *corev1.ConfigMapList:
		out := make([]client.Object, 0, len(typed.Items))
		for i := range typed.Items {
			out = append(out, &typed.Items[i])
		}
		return out, nil
	case *appsv1.DeploymentList:
		out := make([]client.Object, 0, len(typed.Items))
		for i := range typed.Items {
			out = append(out, &typed.Items[i])
		}
		return out, nil
	case *corev1.ServiceList:
		out := make([]client.Object, 0, len(typed.Items))
		for i := range typed.Items {
			out = append(out, &typed.Items[i])
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported list type %T", list)
	}
}

// podMembershipLabelsNeedUpdate reports whether any live Pod's membership/traffic
// labels differ from the plan's intent. This is the last drift check because
// live Pod labels are the actual traffic truth (Service selectors match them),
// so they must be reconciled even when templates already look correct.
func (r *PgBouncerAuroraReconciler) podMembershipLabelsNeedUpdate(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) (bool, error) {
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	return r.podMembershipLabelsNeedUpdateWithDetached(ctx, resource, plan, detached)
}

func (r *PgBouncerAuroraReconciler) podMembershipLabelsNeedUpdateForLifecycle(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, lifecycle control.ReaderLifecycleVerdict) (bool, error) {
	return r.podMembershipLabelsNeedUpdateWithDetached(ctx, resource, plan, lifecycle.State.TrafficDetached)
}

func (r *PgBouncerAuroraReconciler) podMembershipLabelsNeedUpdateWithDetached(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, detached map[string]bool) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return false, err
	}
	writer := domain.StringSet(plan.Membership.Writer)
	reader := domain.StringSet(plan.Membership.Reader)
	roles := instanceRoleSet(activePlanInstances(plan.Instances))
	traffic := trafficIntentSet(plan)
	// Mirror patchPodMembership: a per-instance Deployment demoted to
	// traffic=none must drive its live pods to none, so this detector triggers
	// an apply while their labels still say traffic=true.
	demoted, err := r.demotedInstanceTemplates(ctx, resource)
	if err != nil {
		return false, err
	}
	for name := range demoted {
		detached[name] = true
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		instanceName := pod.Labels[render.LabelInstance]
		// The writer's membership is static; it is not a per-instance pod.
		// Mirror patchPodMembership (see render.IsWriterInstance) — otherwise
		// its labels never match the per-instance intent and this detector reports
		// "needs update" on every reconcile.
		if instanceName == "" || render.IsWriterInstance(instanceName) {
			continue
		}
		intent := desiredPodMembershipIntent(pod.Labels, instanceName, writer, reader, roles, traffic, detached)
		if !membershipLabelsExact(pod.Labels, intent) {
			return true, nil
		}
	}
	return false, nil
}

func deploymentHasTrafficMembershipLabels(deployment *appsv1.Deployment) bool {
	for _, labels := range []map[string]string{deployment.Labels, deployment.Spec.Template.Labels} {
		if labels[render.LabelWriter] != "" ||
			labels[render.LabelReader] != "" ||
			labels[render.LabelTraffic] != render.TrafficNoneValue {
			return true
		}
	}
	return false
}

// retainedTemplateMembershipNeedsUpdate reports whether a retained Deployment of a
// traffic-detached instance still carries membership labels, so cached
// reconciles trigger an apply to strip them even when live pods are clean.
func retainedTemplateMembershipNeedsUpdate(resource *v1alpha1.PgBouncerAurora, plan control.Output, deployments *appsv1.DeploymentList, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	if len(detached) == 0 {
		return false
	}
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		if !detached[deployment.Labels[render.LabelInstance]] {
			continue
		}
		if deploymentHasTrafficMembershipLabels(deployment) {
			return true
		}
	}
	return false
}

// instanceApplyShape is the subset of instance fields that actually drive an
// apply. Plan and status are both projected into this shape and hashed so
// desired-state comparison ignores health/counter fields that change every tick
// but do not require re-applying workloads.
type instanceApplyShape struct {
	Name             string        `json:"name,omitempty"`
	Endpoint         string        `json:"endpoint,omitempty"`
	Port             int32         `json:"port,omitempty"`
	Role             v1alpha1.Role `json:"role,omitempty"`
	AvailabilityZone string        `json:"availabilityZone,omitempty"`
	DbiResourceId    string        `json:"dbiResourceId,omitempty"`
	ReplacementToken string        `json:"replacementToken,omitempty"`
	Disabled         bool          `json:"disabled,omitempty"`
	Replicas         int32         `json:"replicas,omitempty"`
}

func instanceApplyShapeFromPlan(instances []domain.InstancePlan) []instanceApplyShape {
	out := make([]instanceApplyShape, 0, len(instances))
	for _, instance := range instances {
		out = append(out, instanceApplyShape{
			Name:             instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
			ReplacementToken: instance.ReplacementToken,
			Disabled:         instance.Disabled,
			Replicas:         instance.Replicas,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func instanceApplyShapeFromStatus(instances []v1alpha1.InstanceStatus) []instanceApplyShape {
	out := make([]instanceApplyShape, 0, len(instances))
	for _, instance := range instances {
		out = append(out, instanceApplyShape{
			Name:             instance.InstanceName,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
			ReplacementToken: instance.ReplacementToken,
			Disabled:         instance.Disabled,
			Replicas:         instance.DesiredReplicas,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
