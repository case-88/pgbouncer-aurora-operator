package runtime

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

type agentUpgradeProjection struct {
	Plan           control.AgentUpgradePlan
	Status         v1alpha1.AgentUpgradeStatus
	RetiredReaders control.RetiredReaderPlan
	RequeueAfter   time.Duration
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
	now metav1.Time,
) (agentUpgradeProjection, error) {
	if !r.writerEnabled() || fwCtx == nil {
		return agentUpgradeProjection{RetiredReaders: control.RetiredReaderPlan{
			Statuses: resource.Status.RetiredReaderResources,
		}}, nil
	}

	window := evaluateAgentUpgradeWindow(resource.Spec.Agent.UpgradePolicy, resource.Spec.Agent.UpgradeWindow, now.Time)
	deployments, err := observe.ManagedDeployments(ctx, r.Client, resource)
	if err != nil {
		return agentUpgradeProjection{}, err
	}
	byName := make(map[string]*appsv1.Deployment, len(deployments.Items))
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		byName[deployment.Name] = deployment
	}

	targetImage := r.Writer.EffectiveAgentImage(resource)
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
		failureReason, err := observe.AgentImagePullFailure(ctx, r.Client, byName[name])
		if err != nil {
			return agentUpgradeProjection{}, err
		}
		states = append(states, observedAgentDeployment(
			name,
			instance.Name,
			false,
			byName[name],
			instance.Healthy && domain.InstanceAllPodsReady(instance),
			acks,
			published.Generation,
			render.AgentConfigurationHash(resource, targetImage, name),
			failureReason,
		))
	}

	writerName := render.WriterName(resource)
	writerAcks := observe.ForInstance(fwCtx.acks, render.WriterInstanceName)
	writerFailureReason, err := observe.AgentImagePullFailure(ctx, r.Client, byName[writerName])
	if err != nil {
		return agentUpgradeProjection{}, err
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
		writerFailureReason,
	)
	states = append(states, writerState)

	retiredReaders := control.RetiredReaderPlan{Statuses: resource.Status.RetiredReaderResources}
	if !plan.Frozen {
		retiredReaders = control.DecideRetiredReaders(control.RetiredReaderInput{
			ActiveReaderInstances:   plannedReaderInstances(plan),
			RetainedReaderInstances: missingReaderInstances(resource.Status.MissingInstances),
			WriterInstance:          plannedWriterInstance(plan),
			Workloads:               observedReaderWorkloads(resource, deployments),
			Previous:                resource.Status.RetiredReaderResources,
			Retention:               domain.RemovedInstanceRetention(resource),
			WriterReady:             agentDeploymentReady(writerState),
			Now:                     now,
		})
	}
	// An obsolete reader remains a live Deployment throughout retention. Keep it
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
		failureReason, err := observe.AgentImagePullFailure(ctx, r.Client, deployment)
		if err != nil {
			return agentUpgradeProjection{}, err
		}
		states = append(states, observedAgentDeployment(
			name,
			instanceName,
			false,
			deployment,
			retiredReaderHealthy(plan, instanceName),
			observe.ForInstance(fwCtx.acks, instanceName),
			published.Generation,
			render.AgentConfigurationHash(resource, targetImage, name),
			failureReason,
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
		RetainedDeployments:  retiredReaders.RetainedDeployments,
		ObsoleteDeployments:  retiredReaders.ObsoleteDeployments,
		CleanupDeployment:    retiredReaders.CleanupDeployment,
	})
	if window.Err != nil {
		upgradePlan.Reasons = []string{"invalid maintenance window: " + window.Err.Error()}
	}
	status := agentUpgradeStatus(upgradePlan, targetImage, window)
	return agentUpgradeProjection{
		Plan:           upgradePlan,
		Status:         status,
		RetiredReaders: retiredReaders,
		RequeueAfter:   agentUpgradeRequeueAfter(upgradePlan, window, now.Time),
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
	case agentUpgradePhaseUpgrading, agentUpgradePhaseWaitingForAgent, agentUpgradePhaseWaitingForSafety:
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

func agentDeploymentReady(state control.AgentDeploymentState) bool {
	return state.Exists && state.Healthy && state.Converged && state.ContractCompatible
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
		ContractCompatible: observe.MinSupportedContractVersion(acks) >= contract.CurrentContractVersion,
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
		RetainedDeployments:  domain.CloneStrings(plan.RetainedDeployments),
		ObsoleteDeployments:  domain.CloneStrings(plan.ObsoleteDeployments),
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

func agentUpgradeLogStateChanged(previous, current v1alpha1.AgentUpgradeStatus) bool {
	return previous.Policy != current.Policy ||
		previous.TargetImage != current.TargetImage ||
		previous.Phase != current.Phase ||
		previous.CurrentDeployment != current.CurrentDeployment ||
		previous.WindowOpen != current.WindowOpen ||
		previous.Message != current.Message ||
		domain.HashObject(previous.PendingDeployments) != domain.HashObject(current.PendingDeployments) ||
		domain.HashObject(previous.CompletedDeployments) != domain.HashObject(current.CompletedDeployments) ||
		domain.HashObject(previous.RetainedDeployments) != domain.HashObject(current.RetainedDeployments) ||
		domain.HashObject(previous.ObsoleteDeployments) != domain.HashObject(current.ObsoleteDeployments)
}

func agentUpgradeLogFields(status v1alpha1.AgentUpgradeStatus) []any {
	// Always-present context; the member lists and window fields are added only
	// when they carry signal, so a routine state change is not buried under
	// four mostly-empty lists.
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
	if len(status.ObsoleteDeployments) > 0 {
		fields = append(fields, "obsolete", formatMemberList(status.ObsoleteDeployments))
	}
	if status.WindowOpen {
		fields = append(fields, "windowOpen", true)
	}
	if status.NextWindowTime != nil {
		fields = append(fields, "nextWindow", status.NextWindowTime.UTC().Format(time.RFC3339))
	}
	return fields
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
