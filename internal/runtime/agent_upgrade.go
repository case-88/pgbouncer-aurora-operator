package runtime

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

type agentUpgradeProjection struct {
	Plan   control.AgentUpgradePlan
	Status v1alpha1.AgentUpgradeStatus
}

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
	fwCtx *writerContext,
	deployments *appsv1.DeploymentList,
	retiredReaders control.RetiredReaderPlan,
	now metav1.Time,
) (agentUpgradeProjection, error) {
	if !r.writerEnabled() || fwCtx == nil {
		return agentUpgradeProjection{Status: resource.Status.AgentUpgrade}, nil
	}
	if deployments == nil {
		return agentUpgradeProjection{}, fmt.Errorf("managed deployments are required for an agent upgrade run")
	}
	byName := make(map[string]*appsv1.Deployment, len(deployments.Items))
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		byName[deployment.Name] = deployment
	}

	targetImage := r.Writer.EffectiveAgentImage(resource)
	writerName := render.WriterName(resource)
	writerAcks := observe.ForInstance(fwCtx.acks, render.WriterInstanceName)
	window := evaluateAgentUpgradeWindow(resource.Spec.Agent.UpgradePolicy, resource.Spec.Agent.UpgradeWindow, now.Time)
	inProgressDeployment := activeAgentUpgradeDeployment(resource.Status.AgentUpgrade, targetImage)
	states := make([]control.AgentDeploymentState, 0, len(plan.Instances)+1)
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			continue
		}
		name := render.InstanceResourceName(resource.Name, instance.Name)
		published, err := r.Writer.PublishedFor(ctx, resource, name)
		if err != nil {
			return agentUpgradeProjection{}, err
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
			render.AgentConfigurationHash(resource, targetImage, name),
			observe.AgentFailureForInstance(acks),
		))
	}

	writerState := observedAgentDeployment(
		writerName,
		render.WriterInstanceName,
		true,
		byName[writerName],
		plannedWriterHealthy(plan),
		writerAcks,
		fwCtx.published.Generation,
		render.AgentConfigurationHash(resource, targetImage, writerName),
		observe.AgentFailureForInstance(writerAcks),
	)
	states = append(states, writerState)
	// A detached reader remains a live Deployment throughout retention. Keep it
	// in Smart's reader-first sequence until it is due for deletion; otherwise a
	// reader left behind by a writer promotion can never receive the agent update.
	for _, name := range retiredReaders.ObsoleteDeployments {
		if name == retiredReaders.CleanupDeployment || agentDeploymentStateExists(states, name) {
			continue
		}
		deployment := byName[name]
		if deployment == nil {
			continue
		}
		instanceName := deployment.Labels[render.LabelInstance]
		if instanceName == "" {
			continue
		}
		published, err := r.Writer.PublishedFor(ctx, resource, name)
		if err != nil {
			return agentUpgradeProjection{}, err
		}
		acks := observe.ForInstance(fwCtx.acks, instanceName)
		states = append(states, observedAgentDeployment(
			name,
			instanceName,
			false,
			deployment,
			retiredReaderHealthy(plan, instanceName),
			acks,
			published.Generation,
			render.AgentConfigurationHash(resource, targetImage, name),
			observe.AgentFailureForInstance(acks),
		))
	}

	upgradePlan := control.DecideAgentUpgrade(control.AgentUpgradeInput{
		Policy:               resource.Spec.Agent.UpgradePolicy,
		DesiredImage:         targetImage,
		WindowOpen:           window.Open && window.Err == nil,
		Hold:                 plan.Frozen,
		HoldReason:           "topology plan is frozen",
		RolloutActive:        inProgressDeployment != "",
		InProgressDeployment: inProgressDeployment,
		Deployments:          states,
		DetachedDeployments:  retiredReaders.ObsoleteDeployments,
	})
	if window.Err != nil {
		upgradePlan.Reasons = []string{"invalid maintenance window: " + window.Err.Error()}
		upgradePlan.FailureReason = window.Err.Error()
	}
	status := agentUpgradeStatus(upgradePlan, targetImage, window)
	return agentUpgradeProjection{
		Plan:   upgradePlan,
		Status: status,
	}, nil
}

// activeAgentUpgradeDeployment restores only a rollout that actually selected
// a Deployment in an earlier pass. A completed plan or retired-reader
// retention must not turn unrelated health changes into an agent upgrade.
func activeAgentUpgradeDeployment(status v1alpha1.AgentUpgradeStatus, targetImage string) string {
	if status.TargetImage != targetImage || status.CurrentDeployment == "" {
		return ""
	}
	switch status.Phase {
	case v1alpha1.AgentUpgradePhaseUpgrading, v1alpha1.AgentUpgradePhaseWaitingForConvergence, v1alpha1.AgentUpgradePhaseWaitingForTopology:
		return status.CurrentDeployment
	default:
		return ""
	}
}

func agentDeploymentStateExists(states []control.AgentDeploymentState, name string) bool {
	for _, state := range states {
		if state.Name == name {
			return true
		}
	}
	return false
}

func observedAgentDeployment(
	name string,
	instanceName string,
	writer bool,
	deployment *appsv1.Deployment,
	backendHealthy bool,
	acks []observe.PodAck,
	desiredGeneration int64,
	desiredConfigHash string,
	failureReason string,
) control.AgentDeploymentState {
	return control.AgentDeploymentState{
		Name:               name,
		InstanceName:       instanceName,
		Writer:             writer,
		Exists:             deployment != nil,
		CurrentImage:       render.AgentContainerImage(deployment),
		CurrentConfigHash:  agentConfigurationHash(deployment),
		DesiredConfigHash:  desiredConfigHash,
		Healthy:            backendHealthy && deploymentRolloutHealthy(deployment),
		Converged:          observe.Converged(acks, desiredGeneration),
		ContractCompatible: agentContractExactlyCompatible(acks),
		FailureReason:      failureReason,
	}
}

func agentConfigurationHash(deployment *appsv1.Deployment) string {
	if deployment == nil {
		return ""
	}
	hash := deployment.Spec.Template.Annotations[render.AnnotationAgentConfigHash]
	if hash == "" || deployment.Annotations[render.AnnotationAgentConfigHash] != hash {
		return ""
	}
	return hash
}

func retiredReaderHealthy(plan control.Output, instanceName string) bool {
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Name == instanceName {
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
		status.Phase = v1alpha1.AgentUpgradePhaseInvalidWindow
		status.Message = window.Err.Error()
		return status
	}
	switch plan.Policy {
	case v1alpha1.AgentUpgradeNone:
		status.Phase = v1alpha1.AgentUpgradePhaseNone
	case v1alpha1.AgentUpgradeRollout:
		status.Phase = v1alpha1.AgentUpgradePhaseRollout
	case v1alpha1.AgentUpgradeSmart:
		switch {
		case plan.Complete:
			status.Phase = v1alpha1.AgentUpgradePhaseComplete
		case plan.WaitingForWindow:
			status.Phase = v1alpha1.AgentUpgradePhaseWaitingForWindow
		case plan.Held:
			status.Phase = v1alpha1.AgentUpgradePhaseWaitingForTopology
		case plan.SelectedDeployment != "":
			status.Phase = v1alpha1.AgentUpgradePhaseUpgrading
		case plan.InProgressDeployment != "":
			status.Phase = v1alpha1.AgentUpgradePhaseWaitingForConvergence
		default:
			status.Phase = v1alpha1.AgentUpgradePhasePending
		}
	}
	return status
}

func agentUpgradeLogStateChanged(previous, current v1alpha1.AgentUpgradeStatus) bool {
	return previous.Policy != current.Policy ||
		previous.TargetImage != current.TargetImage ||
		previous.Phase != current.Phase ||
		previous.CurrentDeployment != current.CurrentDeployment ||
		previous.WindowOpen != current.WindowOpen ||
		previous.Message != current.Message ||
		domain.HashObject(previous.PendingDeployments) != domain.HashObject(current.PendingDeployments) ||
		domain.HashObject(previous.CompletedDeployments) != domain.HashObject(current.CompletedDeployments)
}

func agentUpgradeLogFields(status v1alpha1.AgentUpgradeStatus) []any {
	// Always-present context; member and window fields are added only when they
	// carry signal.
	fields := []any{
		"phase", status.Phase,
		"policy", string(status.Policy),
		"targetImage", status.TargetImage,
	}
	if status.CurrentDeployment != "" {
		fields = append(fields, "deployment", status.CurrentDeployment)
	}
	if len(status.PendingDeployments) > 0 {
		fields = append(fields, "pending", formatMemberList(status.PendingDeployments))
	}
	if len(status.CompletedDeployments) > 0 {
		fields = append(fields, "completed", formatMemberList(status.CompletedDeployments))
	}
	if status.NextWindowTime != nil {
		fields = append(fields, "windowOpen", status.WindowOpen)
		fields = append(fields, "nextWindow", status.NextWindowTime.UTC().Format(time.RFC3339))
	}
	return fields
}

// persistAgentUpgradeIntent makes Smart selection durable before the selected
// Deployment is mutated. If the operator stops after the workload write, the
// next pass still knows which rollout must converge before another can start.
func (r *PgBouncerAuroraReconciler) persistAgentUpgradeIntent(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	intent v1alpha1.AgentUpgradeStatus,
) error {
	if r == nil || resource == nil || intent.Policy != v1alpha1.AgentUpgradeSmart ||
		intent.Phase != v1alpha1.AgentUpgradePhaseUpgrading || intent.CurrentDeployment == "" {
		return nil
	}
	key := types.NamespacedName{Namespace: resource.Namespace, Name: resource.Name}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		fresh := &v1alpha1.PgBouncerAurora{}
		if err := r.getFreshResource(ctx, key, fresh); err != nil {
			return err
		}
		if reflect.DeepEqual(fresh.Status.AgentUpgrade, intent) {
			return nil
		}
		fresh.Status.AgentUpgrade = intent
		return r.Status().Update(ctx, fresh)
	}); err != nil {
		return err
	}
	resource.Status.AgentUpgrade = intent
	return nil
}
