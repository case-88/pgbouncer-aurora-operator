package runtime

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

const (
	agentUpgradePhaseNone             = "None"
	agentUpgradePhaseRollout          = "Rollout"
	agentUpgradePhasePending          = "Pending"
	agentUpgradePhaseUpgrading        = "Upgrading"
	agentUpgradePhaseWaitingForAgent  = "WaitingForConvergence"
	agentUpgradePhaseWaitingForWindow = "WaitingForWindow"
	agentUpgradePhaseWaitingForSafety = "WaitingForTopology"
	agentUpgradePhaseComplete         = "Complete"
	agentUpgradePhaseInvalidWindow    = "InvalidWindow"
)

type agentUpgradeWindowState struct {
	Configured bool
	Open       bool
	Next       time.Time
	Err        error
}

// evaluateAgentUpgradeWindow keeps clock and cron parsing in runtime. A cron
// occurrence opens its matching wall-clock minute; empty means always open.
func evaluateAgentUpgradeWindow(policy v1alpha1.AgentUpgradePolicy, expression string, now time.Time) agentUpgradeWindowState {
	expression = strings.TrimSpace(expression)
	if policy != v1alpha1.AgentUpgradeSmart || expression == "" {
		return agentUpgradeWindowState{Open: true}
	}
	schedule, err := parseAgentUpgradeSchedule(expression)
	if err != nil {
		return agentUpgradeWindowState{Configured: true, Err: err}
	}
	minute := now.Truncate(time.Minute)
	matchingOccurrence := schedule.Next(minute.Add(-time.Nanosecond))
	return agentUpgradeWindowState{
		Configured: true,
		Open:       matchingOccurrence.Equal(minute),
		Next:       schedule.Next(now),
	}
}

func parseAgentUpgradeSchedule(expression string) (schedule cron.Schedule, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("parse agent upgrade window: %v", recovered)
		}
	}()
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	schedule, err = parser.Parse(expression)
	if err != nil {
		return nil, fmt.Errorf("parse agent upgrade window: %w", err)
	}
	return schedule, nil
}

func (r *PgBouncerAuroraReconciler) planAgentUpgrade(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	plan control.Output,
	fwCtx *fixedWriterContext,
	now metav1.Time,
) (control.AgentUpgradePlan, v1alpha1.AgentUpgradeStatus, time.Duration, error) {
	if !r.fixedWriterEnabled() || fwCtx == nil {
		return control.AgentUpgradePlan{}, v1alpha1.AgentUpgradeStatus{}, 0, nil
	}

	window := evaluateAgentUpgradeWindow(resource.Spec.Agent.UpgradePolicy, resource.Spec.Agent.UpgradeWindow, now.Time)
	deployments := &appsv1.DeploymentList{}
	if err := r.List(ctx, deployments, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return control.AgentUpgradePlan{}, v1alpha1.AgentUpgradeStatus{}, 0, err
	}
	byName := make(map[string]*appsv1.Deployment, len(deployments.Items))
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		byName[deployment.Name] = deployment
	}

	states := make([]control.AgentDeploymentState, 0, len(plan.Instances)+1)
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			continue
		}
		name := render.InstanceResourceName(resource.Name, instance.Name)
		published, err := r.FixedWriter.PublishedFor(ctx, resource, name)
		if err != nil {
			return control.AgentUpgradePlan{}, v1alpha1.AgentUpgradeStatus{}, 0, err
		}
		acks := observe.ForInstance(fwCtx.acks, instance.Name)
		states = append(states, observedAgentDeployment(
			name,
			instance.Name,
			false,
			byName[name],
			instance.Healthy && domain.InstanceAllPodsReady(instance),
			acks,
			published.Generation,
		))
	}

	writerName := render.FixedWriterName(resource)
	writerAcks := observe.ForInstance(fwCtx.acks, render.FixedWriterInstanceName)
	states = append(states, observedAgentDeployment(
		writerName,
		render.FixedWriterInstanceName,
		true,
		byName[writerName],
		plannedWriterHealthy(plan),
		writerAcks,
		fwCtx.published.Generation,
	))

	upgradePlan := control.DecideAgentUpgrade(control.AgentUpgradeInput{
		Policy:       resource.Spec.Agent.UpgradePolicy,
		DesiredImage: r.FixedWriter.EffectiveAgentImage(resource),
		WindowOpen:   window.Open && window.Err == nil,
		Hold:         plan.Frozen,
		HoldReason:   "topology plan is frozen",
		Deployments:  states,
	})
	status := agentUpgradeStatus(upgradePlan, r.FixedWriter.EffectiveAgentImage(resource), window)
	return upgradePlan, status, agentUpgradeRequeueAfter(upgradePlan, window, now.Time), nil
}

func observedAgentDeployment(
	name string,
	instanceName string,
	writer bool,
	deployment *appsv1.Deployment,
	backendHealthy bool,
	acks []observe.PodAck,
	desiredGeneration int64,
) control.AgentDeploymentState {
	return control.AgentDeploymentState{
		Name:               name,
		InstanceName:       instanceName,
		Writer:             writer,
		Exists:             deployment != nil,
		CurrentImage:       render.AgentContainerImage(deployment),
		Healthy:            backendHealthy && deploymentRolloutHealthy(deployment),
		Converged:          observe.Converged(acks, desiredGeneration),
		ContractCompatible: observe.MinSupportedContractVersion(acks) >= contract.CurrentContractVersion,
	}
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

func plannedWriterHealthy(plan control.Output) bool {
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			return instance.Healthy
		}
	}
	return false
}

func agentUpgradeStatus(plan control.AgentUpgradePlan, targetImage string, window agentUpgradeWindowState) v1alpha1.AgentUpgradeStatus {
	status := v1alpha1.AgentUpgradeStatus{
		Policy:               plan.Policy,
		TargetImage:          targetImage,
		CurrentDeployment:    plan.InProgressDeployment,
		PendingDeployments:   domain.CloneStrings(plan.PendingDeployments),
		CompletedDeployments: domain.CloneStrings(plan.CompletedDeployments),
		WindowOpen:           plan.Policy == v1alpha1.AgentUpgradeSmart && window.Open && window.Err == nil,
		Message:              plan.BlockedReason,
	}
	if window.Configured && !window.Next.IsZero() {
		next := metav1.NewTime(window.Next)
		status.NextWindowTime = &next
	}
	if window.Err != nil {
		status.Phase = agentUpgradePhaseInvalidWindow
		status.Message = window.Err.Error()
		return status
	}
	switch plan.Policy {
	case v1alpha1.AgentUpgradeNone:
		status.Phase = agentUpgradePhaseNone
	case v1alpha1.AgentUpgradeRollout:
		status.Phase = agentUpgradePhaseRollout
	case v1alpha1.AgentUpgradeSmart:
		switch {
		case plan.Complete:
			status.Phase = agentUpgradePhaseComplete
		case plan.WaitingForWindow:
			status.Phase = agentUpgradePhaseWaitingForWindow
		case plan.Held:
			status.Phase = agentUpgradePhaseWaitingForSafety
		case plan.SelectedDeployment != "":
			status.Phase = agentUpgradePhaseUpgrading
		case plan.InProgressDeployment != "":
			status.Phase = agentUpgradePhaseWaitingForAgent
		default:
			status.Phase = agentUpgradePhasePending
		}
	}
	return status
}

func agentUpgradeRequeueAfter(plan control.AgentUpgradePlan, window agentUpgradeWindowState, now time.Time) time.Duration {
	if plan.Policy != v1alpha1.AgentUpgradeSmart || !plan.WaitingForWindow || window.Next.IsZero() {
		return 0
	}
	delay := window.Next.Sub(now)
	if delay <= 0 {
		return time.Second
	}
	return delay
}

func soonerRequeueAfter(current, candidate time.Duration) time.Duration {
	if candidate <= 0 || current > 0 && current <= candidate {
		return current
	}
	return candidate
}
