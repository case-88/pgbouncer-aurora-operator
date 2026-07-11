package runtime

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ctrl "sigs.k8s.io/controller-runtime"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func (r *PgBouncerAuroraReconciler) applyDesired(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, fwCtx *writerContext, upgrades ...control.AgentUpgradePlan) error {
	agentUpgrade := control.AgentUpgradePlan{}
	if len(upgrades) > 0 {
		agentUpgrade = upgrades[0]
	}
	if shouldApplyRoleServicesBeforeWorkloads(plan) {
		if err := r.applyReaderRoleService(ctx, resource, plan); err != nil {
			return err
		}
	}
	if err := r.applyDesiredWorkloads(ctx, resource, plan, fwCtx, agentUpgrade); err != nil {
		return err
	}
	return r.applyRoleServices(ctx, resource, plan)
}

func shouldApplyRoleServicesBeforeWorkloads(plan control.Output) bool {
	return plan.ReaderServiceMode == control.ReaderServiceModeFallbackAny
}

func (r *PgBouncerAuroraReconciler) applyDesiredWorkloads(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, fwCtx *writerContext, agentUpgrade control.AgentUpgradePlan) error {
	authFileHash := ""
	activeInstances := activePlanInstances(plan.Instances)
	if len(activeInstances) > 0 {
		authFileHash = apply.AuthFileHash(ctx, r.Client, resource)
	}
	traffic := templateTrafficSet(plan)
	for _, instance := range activeInstances {
		// Writer mode: the writer role is served by the fixed
		// <cr>-writer deployment, so no per-instance workload is rendered
		// for the writer instance. Its reader-side resources appear through
		// the normal reader-add path once it demotes.
		if r.writerEnabled() && instance.Role == v1alpha1.RoleWriter {
			continue
		}
		input := render.InstanceRenderInput{Owner: resource, Instance: instance, AuthFileHash: authFileHash, Traffic: traffic[instance.Name]}
		objects := make([]client.Object, 0, 3)
		if r.writerEnabled() && fwCtx != nil {
			// Agent-managed reader: the desired ConfigMap must exist before
			// the pod's init container runs, so publish it ahead of the
			// deployment. Config changes and blue/green coordinate swaps
			// flow through the agent's RELOAD, never through a rollout.
			if err := r.ensureReaderDesiredConfig(ctx, resource, instance, fwCtx, ctrl.LoggerFrom(ctx)); err != nil {
				return err
			}
			name := render.InstanceResourceName(resource.Name, instance.Name)
			image := agentUpgrade.ImageFor(name, r.Writer.EffectiveAgentImage(resource))
			configHash := agentUpgrade.ConfigHashFor(name, render.AgentConfigurationHash(resource, r.Writer.EffectiveAgentImage(resource), name))
			deployment := render.ReaderAgentDeployment(input, image, configHash)
			if !agentUpgrade.ShouldApplyConfig(name) {
				if err := r.preserveExistingAgentConfiguration(ctx, deployment); err != nil {
					return err
				}
			}
			objects = append(objects, deployment)
		} else {
			objects = append(objects,
				render.ConfigMap(resource, instance.InstanceObservation),
				render.InstanceDeployment(input))
		}
		objects = append(objects, render.InstanceService(resource, instance))
		for _, object := range objects {
			if err := apply.SetOwner(resource, object, r.Scheme); err != nil {
				return err
			}
			if err := apply.Object(ctx, r.Client, object); err != nil {
				return err
			}
		}
	}
	if err := r.cleanupDisabledInstanceResources(ctx, resource, plan); err != nil {
		return err
	}
	if err := r.applyDetachedAgentUpgrades(ctx, resource, agentUpgrade); err != nil {
		return err
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) preserveExistingAgentConfiguration(ctx context.Context, desired *appsv1.Deployment) error {
	existing := &appsv1.Deployment{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(desired), existing); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	render.PreserveAgentConfiguration(desired, existing)
	return nil
}

// applyDetachedAgentUpgrades consumes only values explicitly planned by
// control. Smart therefore changes one selected reader, Rollout changes every
// detached reader, and None preserves the live configuration.
func (r *PgBouncerAuroraReconciler) applyDetachedAgentUpgrades(ctx context.Context, resource *v1alpha1.PgBouncerAurora, upgrade control.AgentUpgradePlan) error {
	return r.applyPlannedAgentConfigurations(ctx, resource, upgrade, upgrade.DetachedDeployments)
}

// applyAgentUpgradeOnly is the sole write path allowed during an agent
// compatibility freeze. It executes an already scheduled image/configuration
// rollout only; compatibility itself never starts one. It never creates
// topology resources or changes routing labels.
func (r *PgBouncerAuroraReconciler) applyAgentUpgradeOnly(ctx context.Context, resource *v1alpha1.PgBouncerAurora, upgrade control.AgentUpgradePlan) error {
	names := make([]string, 0, len(upgrade.ApplyConfig))
	for name, applyConfig := range upgrade.ApplyConfig {
		if applyConfig {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return r.applyPlannedAgentConfigurations(ctx, resource, upgrade, names)
}

func (r *PgBouncerAuroraReconciler) applyPlannedAgentConfigurations(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	upgrade control.AgentUpgradePlan,
	names []string,
) error {
	if len(names) > 0 && r.Writer == nil {
		return fmt.Errorf("writer applier is required for agent configuration updates")
	}
	for _, name := range names {
		if !upgrade.ShouldApplyConfig(name) {
			continue
		}
		image, imagePlanned := upgrade.Images[name]
		configHash, configPlanned := upgrade.ConfigHashes[name]
		if !imagePlanned || !configPlanned {
			continue
		}
		if _, err := r.Writer.ApplyAgentConfiguration(ctx, resource, name, image, configHash); err != nil {
			return err
		}
	}
	return nil
}

// applyRoleServices reconciles the Writer and Reader role Services. When the plan
// is in Reader Fallback mode the Reader Service is rendered with the member-any
// selector, which lets the writer receive reader traffic without a rollout.
func (r *PgBouncerAuroraReconciler) applyRoleServices(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plans ...control.Output) error {
	readerFallbackAny := false
	if len(plans) > 0 {
		readerFallbackAny = plans[0].ReaderServiceMode == control.ReaderServiceModeFallbackAny
	}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		if err := r.applyRoleService(ctx, resource, role, readerFallbackAny); err != nil {
			return err
		}
	}
	if err := r.cleanupStaleRoleServices(ctx, resource); err != nil {
		return err
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) applyReaderRoleService(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output) error {
	return r.applyRoleService(ctx, resource, v1alpha1.RoleReader, plan.ReaderServiceMode == control.ReaderServiceModeFallbackAny)
}

func (r *PgBouncerAuroraReconciler) applyRoleService(ctx context.Context, resource *v1alpha1.PgBouncerAurora, role v1alpha1.Role, readerFallbackAny bool) error {
	service := render.RoleService(resource, role, readerFallbackAny)
	if service == nil {
		return nil
	}
	if err := apply.SetOwner(resource, service, r.Scheme); err != nil {
		return err
	}
	return apply.Object(ctx, r.Client, service)
}

func (r *PgBouncerAuroraReconciler) cleanupDisabledInstanceResources(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output) error {
	for _, instance := range plan.Instances {
		if !instance.Disabled {
			continue
		}
		if err := r.deleteInstanceResources(ctx, resource, instance.Name); err != nil {
			return err
		}
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) cleanupStaleRoleServices(ctx context.Context, resource *v1alpha1.PgBouncerAurora) error {
	desiredNames := map[string]bool{}
	for _, role := range []v1alpha1.Role{v1alpha1.RoleWriter, v1alpha1.RoleReader} {
		if service := render.RoleService(resource, role); service != nil {
			desiredNames[service.Name] = true
		}
	}
	services := &corev1.ServiceList{}
	if err := r.List(ctx, services, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return err
	}
	for i := range services.Items {
		service := &services.Items[i]
		if service.Labels[render.LabelInstance] != "" {
			continue
		}
		if service.Labels[render.LabelServiceRole] == "" && !isLegacyRoleService(resource, service) {
			continue
		}
		if desiredNames[service.Name] {
			continue
		}
		if err := r.Delete(ctx, service); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// isLegacyRoleService recognizes role Services created before the LabelServiceRole
// marker existed, by their selector or their conventional name, so cleanup and
// drift logic still treat them as managed role Services rather than strangers.
func isLegacyRoleService(resource *v1alpha1.PgBouncerAurora, service *corev1.Service) bool {
	if service == nil || service.Labels[render.LabelInstance] != "" {
		return false
	}
	return service.Spec.Selector[render.LabelWriter] == "true" ||
		service.Spec.Selector[render.LabelReader] == "true" ||
		service.Name == serviceNameForRole(resource, v1alpha1.RoleWriter) ||
		service.Name == serviceNameForRole(resource, v1alpha1.RoleReader)
}

// applyPlan executes one apply pass. The ordering rules live here and nowhere
// else:
//  1. re-verify claim ownership right before mutating,
//  2. when entering reader fallback, switch the Reader Service selector to
//     member-any first so it never briefly matches nothing,
//  3. patch live Pod labels so Service membership converges immediately,
//  4. reconcile Deployment templates to make the change durable,
//  5. stage missing previous writers and detach retained instances,
//  6. clean up removed and retired reader resources,
//  7. apply role Services last.
//
// It returns the missing-instance set, updated if cleanup removed entries.
func (r *PgBouncerAuroraReconciler) applyPlan(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.Output, readerLifecycle control.ReaderLifecycleVerdict, obs observation, fwCtx *writerContext, agentUpgrade control.AgentUpgradePlan, eventReport topologyEventLog, applyReason string, applyDetail string, now metav1.Time, log logr.Logger, retiredReaders ...control.RetiredReaderPlan) ([]v1alpha1.MissingInstanceStatus, error) {
	missingInstances := obs.missing
	retiredReaderPlan := control.RetiredReaderPlan{}
	if len(retiredReaders) > 0 {
		retiredReaderPlan = retiredReaders[0]
	}
	// Re-verify ownership right before mutating: the claim may have moved to
	// another operator since the pass began, and only the owner may write.
	if err := r.ensureClaimOwner(ctx, resource, metav1.Now(), log); err != nil {
		return missingInstances, err
	}
	// Breadcrumb before the mutating apply so a mid-apply failure still shows
	// what was being attempted. V(1) keeps it out of normal production output;
	// the "apply completed" / event line below is the one logged on success.
	if eventReport.Event != "" {
		logging.Debug(log, logging.Event{
			Summary: "apply initiated",
			Detail:  "recording what is about to be applied: " + topologyEventMessage(eventReport),
		})
	}
	applyStarted := time.Now()
	applyMissingInstances := domain.CloneMissingInstances(missingInstances)
	// When entering reader fallback, switch the Reader Service selector to
	// member-any before changing Pod membership labels. Otherwise the normal
	// member-reader selector can briefly match nothing between the live label
	// patch and the later Service apply.
	if shouldApplyRoleServicesBeforeWorkloads(plan) {
		if err := r.applyReaderRoleService(ctx, resource, plan); err != nil {
			logging.Error(log, logging.Event{
				Summary: "reader role service apply failed",
				Detail:  "failed to switch the Reader Service selector to member-any first when entering reader fallback",
				Err:     err,
			})
			return missingInstances, err
		}
	}
	// Patch live Pod labels first so Service membership converges immediately,
	// then reconcile the Deployment templates. The live patch is the fast,
	// rollout-free path; the template apply below is what makes the change
	// durable across pod restarts.
	if err := r.patchPodMembershipForLifecycle(ctx, resource, plan, readerLifecycle); err != nil {
		logging.Error(log, logging.Event{
			Summary: "pod membership patch failed",
			Detail:  "failed to patch live Pod labels to converge Service membership immediately",
			Err:     err,
		})
		return missingInstances, err
	}
	if err := r.applyDesiredWorkloads(ctx, resource, plan, fwCtx, agentUpgrade); err != nil {
		logging.Error(log, logging.Event{
			Summary: "desired workloads apply failed",
			Detail:  "failed to apply the desired workloads (Deployment, ConfigMap, Service)",
			Err:     err,
		})
		return missingInstances, err
	}
	if err := r.patchMissingPreviousWriterTemplates(ctx, resource, plan, readerLifecycle); err != nil {
		logging.Error(log, logging.Event{
			Summary: "missing writer template patch failed",
			Detail:  "failed to patch templates staging a previous writer that vanished from discovery as a reader",
			Err:     err,
		})
		return missingInstances, err
	}
	if err := r.detachRetainedInstanceTemplates(ctx, resource, readerLifecycle); err != nil {
		logging.Error(log, logging.Event{
			Summary: "retained instance detach failed",
			Detail:  "failed to patch templates detaching a retained instance from traffic",
			Err:     err,
		})
		return missingInstances, err
	}
	updatedMissing, err := r.cleanupRemovedInstanceResources(ctx, resource, obs.discovery, readerLifecycle.State, obs.discoveryRan, missingInstances)
	if err != nil {
		logging.Error(log, logging.Event{
			Summary: "removed instance cleanup failed",
			Detail:  "failed to clean up resources for an instance removed from the topology",
			Err:     err,
		})
		return missingInstances, err
	}
	missingInstances = updatedMissing
	if err := r.cleanupRetiredReaderResources(ctx, resource, retiredReaderPlan); err != nil {
		logging.Error(log, logging.Event{
			Summary: "retired reader cleanup failed",
			Err:     err,
		})
		return missingInstances, err
	}
	if err := r.ensureClaimOwnerMidApply(ctx, resource, applyStarted, log); err != nil {
		return missingInstances, err
	}
	if err := r.applyRoleServices(ctx, resource, plan); err != nil {
		logging.Error(log, logging.Event{
			Summary: "role services apply failed",
			Err:     err,
		})
		return missingInstances, err
	}
	// One apply line. cause is the raw apply reason from shouldApplyPlan.
	// The message states the operator-facing event; fields include the
	// target membership so routine label/template syncs are still readable.
	applyFields := []any{"duration", logging.FormatSeconds(time.Since(applyStarted))}
	desiredWriter, writerKnown := writerMembershipForComparison(plan, r.writerEnabled())
	if !writerKnown {
		desiredWriter = resource.Status.LastAppliedMembership.Writer
	}
	applyFields = append(applyFields, membershipTransitionFields(
		resource.Status.LastAppliedMembership.Writer, desiredWriter,
		resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader)...)
	applyFields = append(applyFields, applyTargetFields(plan, desiredWriter)...)
	applyFields = append(applyFields, trafficDetachFieldsForLifecycle(resource, plan, applyMissingInstances, now, readerLifecycle)...)
	if eventReport.Event != "" {
		applyFields = append(applyFields, "cause", applyReason)
		logging.Info(log, logging.Event{
			Summary: "topology change applied",
			Detail:  topologyEventMessageForPlan(eventReport, plan, applyMissingInstances),
			Attrs:   applyFields,
		})
	} else {
		logging.Info(log, logging.Event{
			Summary: "apply completed",
			Detail:  applyLogMessageForPlan(resource, plan, applyReason, applyDetail),
			Attrs:   applyFields,
		})
	}
	return missingInstances, nil
}
