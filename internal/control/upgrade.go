// The agent-upgrade scenario and its contract-safety gate. Both are pure:
// runtime supplies only startup/cron trigger facts, control chooses the two
// role image intents, and apply executes them without policy interpretation.
package control

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// AgentContractPhase is control's safety judgment. It is projected through
// AgentContractCompatible condition rather than persisted as a decision input.
type AgentContractPhase string

const (
	AgentContractBootstrap      AgentContractPhase = "Bootstrap"
	AgentContractCompatible     AgentContractPhase = "Compatible"
	AgentContractPendingAck     AgentContractPhase = "PendingAck"
	AgentContractServingUnknown AgentContractPhase = "ServingUnknown"
	AgentContractNoCommon       AgentContractPhase = "NoCommonContract"
)

// AgentContractVerdict separates an unsafe, global mutation freeze from an
// expected new-Pod ack wait. Pending is role-scoped so Smart can hold only the
// active role while normal topology control continues.
type AgentContractVerdict struct {
	Phase         AgentContractPhase
	Freeze        bool
	ActiveVersion int
	Pending       map[string]bool
	// Unsafe marks a serving role whose acknowledgement is missing or has an
	// incompatible contract. Freeze remains global for normal wire mutation,
	// while Smart uses this role fact to advance from a healthy reader to a
	// writer that is the remaining repair target.
	Unsafe  map[string]bool
	Message string
}

// RoleWorkloadIntent carries the image pair used to create a missing role and
// explicit write authority for an existing role. Observed image values provide
// continuity only; they never authorize apply to overwrite a newer Deployment.
type RoleWorkloadIntent struct {
	AgentInitImage    string
	AgentSidecarImage string
	// SetAgentImages is explicit write authority from the upgrade machine.
	// Observed images alone are continuity facts and must never authorize a
	// normal workload reconcile to overwrite a newer Deployment image.
	SetAgentImages bool
}

// WorkloadPlan is apply's complete render input for the fixed writer/reader
// Deployments. The boolean gates ordinary workload convergence only; image
// selection remains a pure control result.
type WorkloadPlan struct {
	// Manage permits normal full Deployment/Service convergence.
	Manage bool
	// AgentOnly permits only the two agent image fields to change on an
	// existing Deployment. It is the narrow recovery path for a startup/cron
	// authorized upgrade while contract safety freezes normal mutation.
	AgentOnly bool
	Writer    RoleWorkloadIntent
	Reader    RoleWorkloadIntent
}

// AgentUpgradeVerdict is the complete pure campaign decision. Started means a
// startup/cron authorization was consumed to establish a new durable campaign;
// continuation never sets it, even when it advances Smart from reader to
// writer.
type AgentUpgradeVerdict struct {
	Policy        v1alpha1.AgentUpgradePolicy
	TargetImage   string
	Phase         v1alpha1.AgentUpgradePhase
	Current       string
	Started       bool
	BlockedReason string
	Workloads     WorkloadPlan
}

// AgentUpgradeGate is the one cross-scenario fact the upgrade machine needs.
// Topology scenarios keep full ownership of their own phases; upgrade only
// learns whether starting another image rollout would overlap one of them.
type AgentUpgradeGate struct {
	TopologyTransitionInProgress bool
}

const topologyTransitionUpgradeBlockReason = "topology transition is active; the next agent image stage is deferred"

// DecideAgentContract classifies only live non-deleting Pods. A Ready Pod is
// service-permitted under the fixed role Service selector, so a missing ack or
// mismatched contract there freezes wire mutation. A non-ready new Pod is only
// a scoped PendingAck gate for its own role.
func DecideAgentContract(s observe.Snapshot) AgentContractVerdict {
	verdict := AgentContractVerdict{Pending: map[string]bool{}, Unsafe: map[string]bool{}}
	common := contract.CurrentVersionRange()
	var (
		observed        bool
		commonAvailable = true
		ackRanges       []string
		servingUnknown  []string
		pending         []string
	)
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		workload := workloadForRole(s.Workloads, role)
		for _, pod := range workload.Pods {
			if pod.Deleting {
				continue
			}
			observed = true
			if !pod.HasAck {
				if pod.Ready {
					verdict.Unsafe[role] = true
					servingUnknown = append(servingUnknown, pod.Name)
				} else {
					verdict.Pending[role] = true
					pending = append(pending, pod.Name)
				}
				continue
			}

			supported := pod.Ack.SupportedRange()
			ackRanges = append(ackRanges, fmt.Sprintf("%s=%d..%d", pod.Name, supported.Min, supported.Max))
			if commonAvailable {
				candidate := contract.VersionRange{Min: common.Min, Max: common.Max}
				if supported.Min > candidate.Min {
					candidate.Min = supported.Min
				}
				if supported.Max < candidate.Max {
					candidate.Max = supported.Max
				}
				if !candidate.Valid() {
					commonAvailable = false
					verdict.Unsafe[role] = true
					continue
				}
				common = candidate
			}
		}
	}
	sort.Strings(ackRanges)
	sort.Strings(servingUnknown)
	sort.Strings(pending)
	switch {
	case !commonAvailable:
		verdict.Phase = AgentContractNoCommon
		verdict.Freeze = true
		verdict.Message = "live agent contract ranges have no common version: " + strings.Join(ackRanges, ",")
	case len(servingUnknown) > 0:
		verdict.Phase = AgentContractServingUnknown
		verdict.Freeze = true
		verdict.Message = "serving pods have no valid agent acknowledgement: " + strings.Join(servingUnknown, ",")
	case len(pending) > 0:
		verdict.Phase = AgentContractPendingAck
		verdict.ActiveVersion = common.Max
		verdict.Message = "new pods are waiting for their first compatible agent acknowledgement: " + strings.Join(pending, ",")
	case observed:
		verdict.Phase = AgentContractCompatible
		verdict.ActiveVersion = common.Max
		verdict.Message = fmt.Sprintf("all observed agents share contract version %d", common.Max)
	default:
		verdict.Phase = AgentContractBootstrap
		verdict.ActiveVersion = common.Max
		verdict.Message = "no agent pods are observed yet"
	}
	return verdict
}

// DecideAgentUpgrade returns the only agent image changes apply may make this
// pass. No trigger means no new campaign: existing image pairs remain exactly
// as observed. An active campaign is durable in status and may continue on a
// normal reconcile once its current role converges.
func DecideAgentUpgrade(s observe.Snapshot, compatibility AgentContractVerdict) AgentUpgradeVerdict {
	return decideAgentUpgrade(s, compatibility, AgentUpgradeGate{})
}

func decideAgentUpgrade(s observe.Snapshot, compatibility AgentContractVerdict, gate AgentUpgradeGate) AgentUpgradeVerdict {
	if s.Resource == nil {
		return AgentUpgradeVerdict{Phase: v1alpha1.AgentUpgradePhaseNone}
	}
	target := agentTargetImage(s)
	baseline := observedWorkloadPlan(s, target)
	prior := s.Resource.Status.AgentUpgrade
	if activeAgentUpgrade(prior) && !(restartableBlockedUpgrade(prior) && upgradeTriggerAllowsStart(s.UpgradeTrigger)) {
		if s.Workloads.Err != "" {
			return pausedAgentUpgrade(prior, baseline, "workload observation is incomplete: "+s.Workloads.Err)
		}
		if !s.Manager.CanAuthorizeUpgrade() {
			return pausedAgentUpgrade(prior, baseline, managerUpgradeBlockReason(s.Manager))
		}
		return continueAgentUpgrade(s, prior, compatibility, baseline, gate)
	}

	policy := effectiveAgentUpgradePolicy(s.Resource.Spec.Agent.UpgradePolicy)
	verdict := AgentUpgradeVerdict{
		Policy:      policy,
		Phase:       v1alpha1.AgentUpgradePhaseNone,
		Workloads:   baseline,
		TargetImage: prior.TargetImage,
	}
	// A windowed None CR receives StartupCheck so it can report a pinned or
	// implicit target-image mismatch at process start. The check never becomes
	// a campaign authority, so existing Deployment images remain unchanged.
	if s.UpgradeTrigger.AllowsCheck() && policy == v1alpha1.AgentUpgradeNone && target != "" {
		verdict.TargetImage = target
	}
	if !upgradeTriggerAllowsStart(s.UpgradeTrigger) || target == "" {
		return verdict
	}
	if s.Workloads.Err != "" {
		verdict.BlockedReason = "workload observation is incomplete: " + s.Workloads.Err
		return verdict
	}
	if !s.Manager.CanAuthorizeUpgrade() {
		verdict.BlockedReason = managerUpgradeBlockReason(s.Manager)
		return verdict
	}

	verdict.Started = true
	verdict.TargetImage = target
	switch policy {
	case v1alpha1.AgentUpgradeNone:
		// Existing templates stay verbatim. Missing roles were already assigned
		// target in observedWorkloadPlan, which is creation rather than rollout.
		return verdict
	case v1alpha1.AgentUpgradeRollout:
		if roleUsesImage(s.Workloads.Writer, target) && roleUsesImage(s.Workloads.Reader, target) {
			verdict.Phase = v1alpha1.AgentUpgradePhaseComplete
			return verdict
		}
		verdict.Phase = v1alpha1.AgentUpgradePhaseRollout
		if !agentImageChangeAllowed(gate, compatibility) {
			verdict.BlockedReason = topologyTransitionUpgradeBlockReason
			return verdict
		}
		setRoleTarget(&verdict.Workloads, contract.RoleWriter, target)
		setRoleTarget(&verdict.Workloads, contract.RoleReader, target)
		return verdict
	case v1alpha1.AgentUpgradeSmart:
		if !roleUsesImage(s.Workloads.Reader, target) {
			return startSmartRole(verdict, contract.RoleReader, agentImageChangeAllowed(gate, compatibility))
		}
		if !roleUsesImage(s.Workloads.Writer, target) {
			return startSmartRole(verdict, contract.RoleWriter, agentImageChangeAllowed(gate, compatibility))
		}
		verdict.Phase = v1alpha1.AgentUpgradePhaseComplete
		return verdict
	default:
		return verdict
	}
}

func agentTargetImage(s observe.Snapshot) string {
	if explicit := strings.TrimSpace(s.Resource.Spec.Agent.Image); explicit != "" {
		return explicit
	}
	if s.Manager.CanAuthorizeUpgrade() {
		return strings.TrimSpace(s.Manager.Image)
	}
	return ""
}

func pausedAgentUpgrade(prior v1alpha1.AgentUpgradeStatus, baseline WorkloadPlan, reason string) AgentUpgradeVerdict {
	return AgentUpgradeVerdict{
		Policy:        effectiveAgentUpgradePolicy(prior.Policy),
		TargetImage:   prior.TargetImage,
		Phase:         prior.Phase,
		Current:       prior.Current,
		BlockedReason: reason,
		Workloads:     baseline,
	}
}

func managerUpgradeBlockReason(manager observe.ManagerSelfObservation) string {
	if manager.Err != "" {
		return "manager self-readiness is unavailable: " + manager.Err
	}
	if !manager.Observed {
		return "manager self-readiness was not observed"
	}
	if !manager.Ready {
		return "manager Pod is not Ready"
	}
	if !manager.LatestRevision {
		return "manager Pod is not on the latest Deployment revision"
	}
	if strings.TrimSpace(manager.Image) == "" {
		return "manager Pod has no manager container image"
	}
	return "manager self-readiness is unavailable"
}

func continueAgentUpgrade(s observe.Snapshot, prior v1alpha1.AgentUpgradeStatus, compatibility AgentContractVerdict, baseline WorkloadPlan, gate AgentUpgradeGate) AgentUpgradeVerdict {
	policy := effectiveAgentUpgradePolicy(prior.Policy)
	verdict := AgentUpgradeVerdict{
		Policy:      policy,
		TargetImage: prior.TargetImage,
		Phase:       prior.Phase,
		Current:     prior.Current,
		Workloads:   baseline,
	}
	switch policy {
	case v1alpha1.AgentUpgradeRollout:
		if !agentImageChangeAllowed(gate, compatibility) {
			verdict.BlockedReason = topologyTransitionUpgradeBlockReason
			return verdict
		}
		setRoleTarget(&verdict.Workloads, contract.RoleWriter, prior.TargetImage)
		setRoleTarget(&verdict.Workloads, contract.RoleReader, prior.TargetImage)
		if compatibility.Freeze {
			verdict.BlockedReason = compatibility.Message
			return verdict
		}
		if roleUpgradeComplete(s, contract.RoleWriter, prior.TargetImage, compatibility) &&
			roleUpgradeComplete(s, contract.RoleReader, prior.TargetImage, compatibility) {
			verdict.Phase = v1alpha1.AgentUpgradePhaseComplete
		}
		return verdict
	case v1alpha1.AgentUpgradeSmart:
		return continueSmartUpgrade(s, verdict, compatibility, gate)
	default:
		return verdict
	}
}

func startSmartRole(verdict AgentUpgradeVerdict, role string, allowImageChange bool) AgentUpgradeVerdict {
	verdict.Current = role
	verdict.Phase = v1alpha1.AgentUpgradePhaseUpgrading
	if !allowImageChange {
		verdict.BlockedReason = topologyTransitionUpgradeBlockReason
		return verdict
	}
	setRoleTarget(&verdict.Workloads, role, verdict.TargetImage)
	return verdict
}

func continueSmartUpgrade(s observe.Snapshot, verdict AgentUpgradeVerdict, compatibility AgentContractVerdict, gate AgentUpgradeGate) AgentUpgradeVerdict {
	if verdict.Current == "" {
		// A malformed old status must not create a new campaign from a normal
		// reconcile. It remains visible and awaits a later authorized trigger.
		verdict.Phase = v1alpha1.AgentUpgradePhaseBlocked
		verdict.BlockedReason = "active Smart upgrade has no current role"
		return verdict
	}
	currentWorkload := workloadForRole(s.Workloads, verdict.Current)
	if !roleUsesImage(currentWorkload, verdict.TargetImage) {
		if !agentImageChangeAllowed(gate, compatibility) {
			verdict.Phase = v1alpha1.AgentUpgradePhaseUpgrading
			verdict.BlockedReason = topologyTransitionUpgradeBlockReason
			return verdict
		}
		setRoleTarget(&verdict.Workloads, verdict.Current, verdict.TargetImage)
	}
	if compatibility.Unsafe[verdict.Current] {
		// The campaign was already authorized by startup/cron. Keep selecting
		// only its current role so apply can replace an incompatible agent,
		// while control still freezes every normal wire/config mutation.
		verdict.BlockedReason = compatibility.Message
		return verdict
	}
	if compatibility.Pending[verdict.Current] {
		verdict.Phase = v1alpha1.AgentUpgradePhaseWaitingForConvergence
		verdict.BlockedReason = verdict.Current + " is waiting for the first compatible agent acknowledgement"
		return verdict
	}
	if !roleUpgradeComplete(s, verdict.Current, verdict.TargetImage, compatibility) {
		if roleUsesImage(currentWorkload, verdict.TargetImage) {
			verdict.Phase = v1alpha1.AgentUpgradePhaseWaitingForConvergence
			verdict.BlockedReason = verdict.Current + " deployment is not healthy and converged"
		} else {
			verdict.Phase = v1alpha1.AgentUpgradePhaseUpgrading
		}
		return verdict
	}
	if verdict.Current == contract.RoleReader {
		if gate.TopologyTransitionInProgress && !compatibility.Freeze {
			verdict.Phase = v1alpha1.AgentUpgradePhaseWaitingForConvergence
			verdict.BlockedReason = topologyTransitionUpgradeBlockReason
			return verdict
		}
		verdict.Current = contract.RoleWriter
		setRoleTarget(&verdict.Workloads, contract.RoleWriter, verdict.TargetImage)
		verdict.Phase = v1alpha1.AgentUpgradePhaseUpgrading
		verdict.BlockedReason = ""
		return verdict
	}
	verdict.Current = ""
	verdict.Phase = v1alpha1.AgentUpgradePhaseComplete
	verdict.BlockedReason = ""
	return verdict
}

func agentImageChangeAllowed(gate AgentUpgradeGate, compatibility AgentContractVerdict) bool {
	// Contract repair is the deliberate exception: normal topology mutation is
	// already frozen, so withholding the authorized image change would deadlock
	// the only recovery path.
	return !gate.TopologyTransitionInProgress || compatibility.Freeze
}

func observedWorkloadPlan(s observe.Snapshot, target string) WorkloadPlan {
	plan := WorkloadPlan{
		Manage: true,
		Writer: observedRoleIntent(s.Workloads.Writer, target),
		Reader: observedRoleIntent(s.Workloads.Reader, target),
	}
	if target == "" && (!s.Workloads.Writer.DeploymentExists || !s.Workloads.Reader.DeploymentExists) {
		// Do not create a Pod template with an empty agent image while the
		// implicit manager-image source is unverified. A later scheduler tick
		// or ordinary reconcile with a healthy manager will supply the target.
		plan.Manage = false
	}
	return plan
}

func observedRoleIntent(workload observe.RoleWorkload, target string) RoleWorkloadIntent {
	if !workload.DeploymentExists {
		return RoleWorkloadIntent{
			AgentInitImage:    target,
			AgentSidecarImage: target,
			SetAgentImages:    true,
		}
	}
	return RoleWorkloadIntent{
		AgentInitImage:    workload.AgentInitImage,
		AgentSidecarImage: workload.AgentSidecarImage,
	}
}

func workloadPlanChangesAgentImages(workloads observe.WorkloadObservation, plan WorkloadPlan) bool {
	return roleAgentImagesDiffer(workloads.Writer, plan.Writer) ||
		roleAgentImagesDiffer(workloads.Reader, plan.Reader)
}

func roleAgentImagesDiffer(workload observe.RoleWorkload, intent RoleWorkloadIntent) bool {
	return intent.SetAgentImages && workload.DeploymentExists &&
		(workload.AgentInitImage != intent.AgentInitImage || workload.AgentSidecarImage != intent.AgentSidecarImage)
}

func setRoleTarget(plan *WorkloadPlan, role, image string) {
	intent := RoleWorkloadIntent{
		AgentInitImage:    image,
		AgentSidecarImage: image,
		SetAgentImages:    true,
	}
	if role == contract.RoleWriter {
		plan.Writer = intent
		return
	}
	plan.Reader = intent
}

func workloadForRole(workloads observe.WorkloadObservation, role string) observe.RoleWorkload {
	if role == contract.RoleWriter {
		return workloads.Writer
	}
	return workloads.Reader
}

func roleUsesImage(workload observe.RoleWorkload, target string) bool {
	return workload.DeploymentExists && workload.AgentInitImage == target && workload.AgentSidecarImage == target
}

func roleUpgradeComplete(s observe.Snapshot, role, target string, compatibility AgentContractVerdict) bool {
	if compatibility.Unsafe[role] || compatibility.Pending[role] {
		return false
	}
	workload := workloadForRole(s.Workloads, role)
	if !roleUsesImage(workload, target) {
		return false
	}
	published := s.Published.Reader
	if role == contract.RoleWriter {
		published = s.Published.Writer
	}
	return roleWorkloadConverged(published, workload)
}

// roleWorkloadConverged is the shared completion contract for one-shot config
// commands and staged image rollouts. Exact replica and Pod counts reject the
// transient maxSurge state; every live Pod must be Ready and acknowledge the
// complete published payload, not merely its generation number.
func roleWorkloadConverged(published observe.RolePublished, workload observe.RoleWorkload) bool {
	if !published.Exists || !workload.DeploymentExists || workload.ObservedGeneration < workload.DeploymentGeneration {
		return false
	}
	desired := workload.DesiredReplicas
	if desired <= 0 || workload.UpdatedReplicas != desired ||
		workload.ReadyReplicas != desired || workload.AvailableReplicas != desired {
		return false
	}
	live := int32(0)
	for _, pod := range workload.Pods {
		if pod.Deleting {
			continue
		}
		live++
		if !pod.Ready || !pod.HasAck || !pod.Ack.ConvergedFor(published.Desired) {
			return false
		}
	}
	return live == desired
}

func activeAgentUpgrade(status v1alpha1.AgentUpgradeStatus) bool {
	if status.TargetImage == "" {
		return false
	}
	switch status.Phase {
	case v1alpha1.AgentUpgradePhaseRollout,
		v1alpha1.AgentUpgradePhaseUpgrading,
		v1alpha1.AgentUpgradePhaseWaitingForConvergence,
		v1alpha1.AgentUpgradePhaseBlocked:
		return true
	default:
		return false
	}
}

// agentUpgradeEvents turns pure contract and upgrade verdicts into the small
// operator event stream. The previous status is consulted only to suppress
// repeats; it never participates in the control decision itself.
func agentUpgradeEvents(s observe.Snapshot, compatibility AgentContractVerdict, upgrade AgentUpgradeVerdict) []logging.Event {
	if s.Resource == nil {
		return nil
	}
	attrs := []any{"policy", string(upgrade.Policy), "targetImage", upgrade.TargetImage}
	var events []logging.Event
	if compatibility.Freeze && contractProblemChanged(s, compatibility.Phase) {
		events = append(events, logging.Event{
			Source:  logging.SourceContract,
			Summary: "incompatible: " + string(compatibility.Phase),
			Detail:  "No safe contract dialect is available, so normal control mutation is frozen.",
			Attrs:   attrs,
			Err:     errors.New(compatibility.Message),
		})
	}

	prior := s.Resource.Status.AgentUpgrade
	if s.UpgradeTrigger.AllowsCheck() && upgrade.Policy == v1alpha1.AgentUpgradeNone {
		if roles := agentImageDriftRoles(s.Workloads, upgrade.TargetImage); len(roles) > 0 {
			events = append(events, logging.Event{
				Source:  logging.SourceUpgrade,
				Summary: "image drift observed",
				Detail:  "The None policy keeps existing deployment images unchanged.",
				Attrs: append(attrs,
					"severity", "warning",
					"deployments", strings.Join(roles, ","),
				),
			})
		}
	}

	next := projectAgentUpgrade(s, upgrade)
	from := upgradePhaseOrNone(prior.Phase)
	to := upgradePhaseOrNone(next.Phase)
	if from != to && (upgrade.Started || activeAgentUpgrade(prior) || activeAgentUpgrade(next)) {
		detail := "The authorized image campaign moved to a new phase."
		switch to {
		case v1alpha1.AgentUpgradePhaseComplete:
			detail = "The authorized image campaign converged on both fixed deployments."
		case v1alpha1.AgentUpgradePhaseWaitingForConvergence:
			detail = "The selected deployment is waiting for Ready Pods and compatible generation acknowledgements."
		case v1alpha1.AgentUpgradePhaseBlocked:
			detail = "The authorized image campaign cannot advance safely."
		}
		events = append(events, logging.Event{
			Source:  logging.SourceUpgrade,
			Summary: "phase changed: " + string(from) + " -> " + string(to),
			Detail:  detail,
			Attrs: append(attrs,
				"current", next.Current,
				"blockedReason", next.BlockedReason,
			),
		})
	}
	return events
}

func upgradePhaseOrNone(phase v1alpha1.AgentUpgradePhase) v1alpha1.AgentUpgradePhase {
	if phase == "" {
		return v1alpha1.AgentUpgradePhaseNone
	}
	return phase
}

func contractProblemChanged(s observe.Snapshot, phase AgentContractPhase) bool {
	for _, condition := range s.Resource.Status.Conditions {
		if condition.Type == string(v1alpha1.ConditionAgentContract) {
			return condition.Reason != string(phase)
		}
	}
	return true
}

func agentImageDriftRoles(workloads observe.WorkloadObservation, target string) []string {
	if target == "" {
		return nil
	}
	var roles []string
	for _, role := range []string{contract.RoleReader, contract.RoleWriter} {
		workload := workloadForRole(workloads, role)
		if workload.DeploymentExists && !roleUsesImage(workload, target) {
			roles = append(roles, role)
		}
	}
	return roles
}

// restartableBlockedUpgrade identifies only a malformed campaign with no role
// to continue. A valid active campaign keeps its durable target even when a
// later cron occurs; a new authorization may repair this otherwise-stuck form.
func restartableBlockedUpgrade(status v1alpha1.AgentUpgradeStatus) bool {
	return status.Phase == v1alpha1.AgentUpgradePhaseBlocked && status.Current == ""
}

func effectiveAgentUpgradePolicy(policy v1alpha1.AgentUpgradePolicy) v1alpha1.AgentUpgradePolicy {
	switch policy {
	case v1alpha1.AgentUpgradeNone, v1alpha1.AgentUpgradeSmart:
		return policy
	case v1alpha1.AgentUpgradeRollout, "":
		return v1alpha1.AgentUpgradeRollout
	default:
		// API validation rejects this at admission. Keep the pure function
		// fail-safe for tests/old objects: do not invent a new rollout mode.
		return v1alpha1.AgentUpgradeNone
	}
}

func upgradeTriggerAllowsStart(trigger observe.UpgradeTrigger) bool {
	return trigger.AllowsStart()
}

func projectAgentUpgrade(s observe.Snapshot, verdict AgentUpgradeVerdict) v1alpha1.AgentUpgradeStatus {
	prior := s.Resource.Status.AgentUpgrade
	if verdict.Started || activeAgentUpgrade(prior) {
		return v1alpha1.AgentUpgradeStatus{
			Policy:        verdict.Policy,
			TargetImage:   verdict.TargetImage,
			Phase:         verdict.Phase,
			Current:       verdict.Current,
			BlockedReason: verdict.BlockedReason,
		}
	}
	if prior.TargetImage != "" {
		// A completed/None campaign remains an audit record. Crucially, a
		// later spec image change cannot rewrite its target outside a trigger.
		return prior
	}
	return v1alpha1.AgentUpgradeStatus{
		Policy: effectiveAgentUpgradePolicy(s.Resource.Spec.Agent.UpgradePolicy),
		Phase:  v1alpha1.AgentUpgradePhaseNone,
	}
}

// defaultPodReclaim is T2: how long after a publish a serving Pod has to
// converge before the operator deletes it (spec.agent.podReclaimTimeout).
const defaultPodReclaim = 30 * time.Second

// decideReclaim names the Pods to delete: a serving (non-deleting) Pod that
// has NOT acked the published generation for its role (no ack, an older
// generation, or an error ack), once T2 has elapsed since BOTH the Pod was
// created AND the generation was published. A stuck pause phase shows up here
// as non-convergence; a holding ack IS convergence and is left alone.
//
// T2 runs from the later of Pod creation and generation-publish time:
// measuring from Pod age alone would reclaim an hour-old,
// still-serving Pod the instant a new generation is published — before the
// agent could poll and apply it. The publish-time gate gives every Pod T2 to
// converge on a freshly published generation; the creation-time gate still
// gives a just-replaced Pod its boot grace. A missing publish timestamp (a
// ConfigMap predating the annotation) falls back to Pod age alone.
//
// ReclaimTarget identifies a Pod to delete for T2 reclaim. The UID makes the
// delete safe against a same-name replacement: apply deletes only if the UID
// still matches, so a Pod already replaced is never mistakenly torn down.
type ReclaimTarget struct {
	Name string
	UID  string
	Role string
}

// decideReclaim returns the Pods to delete this pass and the soonest time
// until an unconverged Pod crosses T2 (0 = none pending), so control can
// requeue right after the deadline even when the discovery interval is longer.
//
// T2 reclaim is a destructive action, so it is deliberately conservative:
//   - fail-closed: a role with no known publish time is skipped entirely — the
//     T2 clock cannot be trusted, so nothing is reclaimed.
//   - availability: at least one Ready Pod is kept serving per role, so a
//     common failure (every agent stuck) never tears the whole role down.
func decideReclaim(s observe.Snapshot) ([]ReclaimTarget, time.Duration) {
	t2 := s.Resource.Spec.Agent.PodReclaimTimeout.Duration
	if t2 <= 0 {
		t2 = defaultPodReclaim
	}
	var reclaim []ReclaimTarget
	var nextDeadline time.Duration
	roles := []struct {
		name      string
		published observe.RolePublished
		workload  observe.RoleWorkload
	}{
		{contract.RoleWriter, s.Published.Writer, s.Workloads.Writer},
		{contract.RoleReader, s.Published.Reader, s.Workloads.Reader},
	}
	for _, role := range roles {
		if !role.published.Exists {
			continue
		}
		// Fail-closed: without a publish time the destructive T2 gate cannot be
		// trusted, so nothing in this role is reclaimed.
		if role.published.PublishedAt.IsZero() {
			continue
		}
		generation := role.published.Desired.DesiredGeneration
		// Count the Ready, non-deleting Pods so removing a stuck one never
		// drops the role to zero Ready.
		readyRemaining := 0
		for _, pod := range role.workload.Pods {
			if pod.Ready && !pod.Deleting {
				readyRemaining++
			}
		}
		for _, pod := range role.workload.Pods {
			if pod.Deleting {
				continue
			}
			converged := pod.HasAck &&
				pod.Ack.AppliedGeneration == generation &&
				pod.Ack.State != contract.AckStateError
			if converged {
				continue
			}
			// Grace runs from the later of creation and publish.
			grace := laterOf(pod.CreatedAt, role.published.PublishedAt)
			if elapsed := s.Now.Sub(grace); elapsed < t2 {
				// Not yet expired: remember when it will, so control requeues
				// right after the deadline.
				if remaining := t2 - elapsed; nextDeadline == 0 || remaining < nextDeadline {
					nextDeadline = remaining
				}
				continue
			}
			// Expired and stuck. Keep the last Ready Pod: deleting a serving
			// Pod with no healthy sibling would drop the role to zero Ready.
			if pod.Ready && readyRemaining <= 1 {
				continue
			}
			if pod.Ready {
				readyRemaining--
			}
			reclaim = append(reclaim, ReclaimTarget{Name: pod.Name, UID: pod.UID, Role: role.name})
		}
	}
	return reclaim, nextDeadline
}

// laterOf returns the later of two times; a zero time loses to any set time.
func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
