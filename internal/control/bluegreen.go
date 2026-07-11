package control

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DecideReaderBackend decides one reader deployment's desired backend: its
// canonical instance endpoint normally, its green counterpart during a
// confirmed blue/green switch. ApplyMode semantics mirror the writer's: a
// coordinate change is the standard pause procedure (the blue side is dying),
// the settle back to the canonical name inside the window is a plain reload,
// and an unchanged host publishes nothing at all. This is the reader mirror of
// the writer switch decision (Decide / DecideWriterHost) and lives here, in
// topology, with it.
func DecideReaderBackend(instance domain.InstancePlan, sw BlueGreenSwitch, tuning AgentTuning, windowActive bool, currentHost string) WriterTarget {
	target := instance.Endpoint
	targetPort := instance.Port
	jumpingToGreen := false
	if sw.Confirmed {
		if gt, ok := sw.Targets[instance.Name]; ok {
			// Resolve the green coordinate from this reader's current backend
			// host so the ridge freeze holds it on the green IP once jumped.
			if host, port := ResolveGreenCoordinate(gt, currentHost); host != "" {
				target = host
				jumpingToGreen = true
				if port > 0 {
					targetPort = port
				}
			}
		}
	}
	defaults := tuning.WithDefaults()
	slot := WriterTarget{
		Known:                   true,
		Host:                    target,
		Port:                    targetPort,
		ApplyMode:               contract.ApplyModeReload,
		KillPolicy:              contract.KillPolicyActive,
		DrainMillis:             defaults.DrainMillis,
		PausePhaseTimeoutMillis: defaults.PausePhaseTimeoutMillis,
		TimeoutSeconds:          30,
	}
	if currentHost != "" && currentHost != target {
		if jumpingToGreen && defaults.SoftDrainMillis > 0 {
			// Reader blue/green jump: actively drain long-running reader
			// transactions with the longer soft drain before killing, instead of
			// a plain reload that waits for them to end on their own.
			slot.ApplyMode = contract.ApplyModePauseKillReloadResume
			slot.DrainMillis = defaults.SoftDrainMillis
		} else if !windowActive {
			slot.ApplyMode = contract.ApplyModePauseKillReloadResume
		}
	}
	return slot
}

// BlueGreenSwitchDesired confirms a blue/green switchover and produces the
// bulk backend move: every deployment jumps to its green counterpart's
// coordinate (IP when the prepared-mode map is warm, green endpoint name as
// the degraded path).
//
// Confirmation is layered exactly as the planning doc fixes it:
//
//   - New-engine path: the blue/green metadata function already reported the
//     switchover in progress. That alone confirms.
//   - Old-engine path: a blue/green deployment must be known in advance AND
//     blue writer and readers must be failing together AND green must still
//     answer. The simultaneity opens suspicion only; it never confirms or
//     suppresses failover because an ordinary failover can produce the same
//     observation vector.
//
// Without a usable green coordinate map the switch cannot be executed even
// when detected; the decision reports Confirmed with empty Targets so the
// composer can surface the degraded condition instead of guessing targets.
func BlueGreenSwitchDesired(snapshot Snapshot) BlueGreenSwitch {
	return blueGreenSwitchDesired(snapshot, false)
}

// DecideBlueGreen returns the complete blue/green verdict. The failover writer
// is an input to arbitration, not an intermediate Decision that blue/green
// logic must inspect and overwrite.
func DecideBlueGreen(snapshot Snapshot, failoverWriter WriterTarget, failoverOwned bool) BlueGreenVerdict {
	switchDecision := blueGreenSwitchDesired(snapshot, failoverOwned)
	writer := decideBlueGreenWriter(snapshot, failoverWriter, switchDecision, failoverOwned)
	return BlueGreenVerdict{
		Switch:        switchDecision,
		Writer:        writer,
		FailoverOwned: failoverOwned,
	}
}

func blueGreenSwitchDesired(snapshot Snapshot, failoverOwned bool) BlueGreenSwitch {
	bg := snapshot.BlueGreen
	if !bg.DeploymentKnown {
		return BlueGreenSwitch{}
	}
	if bg.SwitchoverFailed {
		return BlueGreenSwitch{}
	}
	switch {
	case bg.SwitchoverInProgress:
		return confirmedSwitch(snapshot.Resource, bg, "blue/green metadata reports switchover in progress")
	case bg.GreenWriterReadWrite:
		// Source 1 condition 3: the green writer opened read-write, which only
		// happens once the switch is underway. It doubles as the resume gate, so
		// a hold released against it releases immediately.
		return confirmedSwitch(snapshot.Resource, bg, "green writer opened read-write")
	case bg.BlueWriterFailing && bg.BlueReadersFailing && bg.GreenWriterProbeOK:
		if failoverOwned || !sameBlueWriter(snapshot) {
			return BlueGreenSwitch{}
		}
		return suspectedSwitch(snapshot.Resource, "coordinated blue outage with green still answering")
	default:
		return BlueGreenSwitch{}
	}
}

func suspectedSwitch(resource *v1alpha1.PgBouncerAurora, reason string) BlueGreenSwitch {
	return BlueGreenSwitch{
		Suspected:      true,
		Reason:         reason,
		MetadataPolicy: MetadataPolicyForScenario(resource, MetadataScenarioBlueGreenSource1),
	}
}

func sameBlueWriter(snapshot Snapshot) bool {
	if snapshot.Resource == nil || !snapshot.DiscoveryTrusted {
		return false
	}
	current := domain.SingleDiscoveredWriter(snapshot.Discovered)
	baseline := failoverBaselineWriter(snapshot.Resource)
	return current != "" && baseline != "" && current == baseline &&
		!discoveryWriterChanged(snapshot.Resource, snapshot.DiscoveryTrusted, snapshot.Discovered)
}

// confirmedSwitch builds the confirmed decision: map every blue instance to its
// green counterpart's raw coordinate signals (IP, IP reachability, endpoint
// name, port) for the bulk backend jump. The consumer resolves the host to
// publish via ResolveGreenCoordinate. When no green coordinate is warm yet
// (cold cache: no pairs known) it still confirms but with empty targets,
// tagging the reason so the caller can surface the degraded state.
func confirmedSwitch(resource *v1alpha1.PgBouncerAurora, bg observe.BlueGreenObservation, reason string) BlueGreenSwitch {
	targets := map[string]GreenTarget{}
	for blue, name := range bg.GreenName {
		gt := GreenTarget{
			PhysicalIdentity: bg.GreenInstance[blue],
			IP:               bg.GreenIP[blue],
			IPReachable:      bg.GreenIPReachable[blue],
			Name:             name,
			Port:             bg.GreenEndpointPorts[blue],
		}
		if gt.IP == "" && gt.Name == "" {
			continue
		}
		targets[blue] = gt
	}
	if len(targets) == 0 {
		reason = fmt.Sprintf("%s (no usable green coordinates yet)", reason)
	}
	return BlueGreenSwitch{
		Confirmed:      true,
		Reason:         reason,
		Targets:        targets,
		MetadataPolicy: MetadataPolicyForScenario(resource, MetadataScenarioBlueGreenBackendJump),
	}
}

// ResolveGreenCoordinate picks the host+port to publish for a blue instance's
// green counterpart from its raw signals, applying the ridge model.
// currentHost is the deployment's currently-published backend host.
//
//   - Freeze (part-1 ridge crossed): once the deployment already points at the
//     green IP, never flap back to the green DNS name — hold the IP. Only the
//     part-2 settle to the canonical name (decided elsewhere, latest-wins)
//     moves off it. This is what stops the IP<->green-name oscillation that a
//     single transient IP-probe miss would otherwise cause in 100ms fast mode.
//   - Otherwise prefer the IP when it answered a direct probe this pass, and
//     fall back to the green endpoint name when it did not (the degraded path,
//     valid before the IP is confirmed / when the IP is only reachable by name).
func ResolveGreenCoordinate(t GreenTarget, currentHost string) (string, int32) {
	resolved := resolveGreenCoordinate(t, currentHost)
	return resolved.Host, resolved.Port
}

type resolvedGreenCoordinate struct {
	Host           string
	Port           int32
	Kind           CoordinateKind
	PhysicalTarget string
}

func resolveGreenCoordinate(t GreenTarget, currentHost string) resolvedGreenCoordinate {
	if t.IP != "" && currentHost == t.IP {
		return resolvedGreenCoordinate{Host: t.IP, Port: t.Port, Kind: CoordinateDirectIP, PhysicalTarget: t.PhysicalIdentity}
	}
	if t.IP != "" && t.IPReachable {
		return resolvedGreenCoordinate{Host: t.IP, Port: t.Port, Kind: CoordinateDirectIP, PhysicalTarget: t.PhysicalIdentity}
	}
	return resolvedGreenCoordinate{Host: t.Name, Port: t.Port, Kind: CoordinateDNS, PhysicalTarget: t.PhysicalIdentity}
}

// decideBlueGreenWriter completes the blue/green verdict for the failover-decided
// writer target. A confirmed switch jumps the writer straight to the green
// coordinate under a pause-kill-reload-HOLD: the switch window is short and blue
// is already gone, and clients released before the green writer opens read-write
// would only collect errors, so the writer is held paused. The resume gate then
// turns that hold into a resume once the green writer is observed read-write
// (until then the decision is "keep holding"). The whole switch-vs-failover
// priority lives here so bluegreen.go owns the entire blue/green story.
func decideBlueGreenWriter(snapshot Snapshot, writer WriterTarget, switchDecision BlueGreenSwitch, failoverOwned bool) WriterTarget {
	if switchDecision.Confirmed && !failoverOwned {
		if gt, ok := blueGreenWriterTarget(snapshot, switchDecision, writer); ok {
			// Resolve from the writer's current backend host so the ridge freeze
			// holds it on the green IP once jumped (never flapping to green-DNS).
			resolved := resolveGreenCoordinate(gt, snapshot.CurrentWriterBackendHost)
			if resolved.Host != "" {
				tuning := snapshot.AgentTuning.WithDefaults()
				timeoutSeconds := writer.TimeoutSeconds
				if timeoutSeconds == 0 {
					timeoutSeconds = 30
				}
				backendPort := writer.Port
				if resolved.Port > 0 {
					backendPort = resolved.Port
				}
				// The writer's jump to green drains long write transactions with
				// the soft drain when set, so they finish before a kill; failover
				// keeps the shorter drain.
				drainMillis := tuning.DrainMillis
				if tuning.SoftDrainMillis > 0 {
					drainMillis = tuning.SoftDrainMillis
				}
				writer = WriterTarget{
					Known:                   true,
					Host:                    resolved.Host,
					Port:                    backendPort,
					ApplyMode:               contract.ApplyModePauseKillReloadHold,
					KillPolicy:              contract.KillPolicyActive,
					DrainMillis:             drainMillis,
					PausePhaseTimeoutMillis: tuning.PausePhaseTimeoutMillis,
					TimeoutSeconds:          timeoutSeconds,
					CommittedPhysicalTarget: resolved.PhysicalTarget,
					CommittedCoordinate:     resolved.Host,
					CoordinateKind:          resolved.Kind,
					ReturnToSourceAllowed:   snapshot.BlueGreen.ReturnToSourceAllowed,
				}
			}
		}
	}
	// Resume gate: while a hold is published, nothing else may replace it. The
	// observed green writer opening read-write releases the hold with a resume
	// generation. If the switch window closes while still holding and green never
	// opened read-write, the switch aborted or expired: release the hold instead
	// of holding forever. Re-point to the real writer from trusted discovery when
	// known, otherwise resume in place, so the writer is never frozen indefinitely.
	if snapshot.CurrentWriterApplyMode == contract.ApplyModePauseKillReloadHold {
		if snapshot.BlueGreen.GreenWriterReadWrite {
			return WriterTarget{
				Known:          true,
				Host:           snapshot.CurrentWriterBackendHost,
				ApplyMode:      contract.ApplyModeResume,
				KillPolicy:     contract.KillPolicyNone,
				TimeoutSeconds: 30,
			}
		}
		if snapshot.BlueGreenWindowActive && !failoverOwned {
			return WriterTarget{}
		}
		if writer.Known {
			tuning := snapshot.AgentTuning.WithDefaults()
			timeoutSeconds := writer.TimeoutSeconds
			if timeoutSeconds == 0 {
				timeoutSeconds = 30
			}
			return WriterTarget{
				Known:                   true,
				Host:                    writer.Host,
				Port:                    writer.Port,
				ApplyMode:               contract.ApplyModePauseKillReloadResume,
				KillPolicy:              contract.KillPolicyActive,
				DrainMillis:             tuning.DrainMillis,
				PausePhaseTimeoutMillis: tuning.PausePhaseTimeoutMillis,
				TimeoutSeconds:          timeoutSeconds,
			}
		}
		return WriterTarget{
			Known:          true,
			Host:           snapshot.CurrentWriterBackendHost,
			ApplyMode:      contract.ApplyModeResume,
			KillPolicy:     contract.KillPolicyNone,
			TimeoutSeconds: 30,
		}
	}
	if snapshot.BlueGreenWindowActive && !failoverOwned && !switchDecision.Confirmed &&
		greenCoordinateCommitted(snapshot) && !snapshot.BlueGreen.ReturnToSourceAllowed {
		// The source endpoint is not a safe target while either source-0 or the
		// RDS mapping still says the switch is active. Keep the current green
		// coordinate and avoid a second pause/kill during the same switch.
		return WriterTarget{}
	}
	return writer
}

func greenCoordinateCommitted(snapshot Snapshot) bool {
	if snapshot.Resource != nil && snapshot.Resource.Status.BlueGreenWindow.CommittedPhysicalTarget != "" {
		return true
	}
	current := strings.TrimSpace(snapshot.CurrentWriterBackendHost)
	if current == "" {
		return false
	}
	for blue, ip := range snapshot.BlueGreen.GreenIP {
		if snapshot.BlueGreen.GreenInstance[blue] != "" && (current == ip || current == snapshot.BlueGreen.GreenName[blue]) {
			return true
		}
	}
	for _, name := range snapshot.BlueGreen.GreenName {
		if current == name {
			return true
		}
	}
	return false
}

// blueGreenWriterTarget resolves the green target for the current writer:
// prefer the mapping keyed by the trusted writer instance, fall back to the
// currently published backend's mapping when topology is already unreadable.
// Returns the matched green target's raw signals and whether one was found; the
// caller resolves the host+port via ResolveGreenCoordinate.
func blueGreenWriterTarget(snapshot Snapshot, switchDecision BlueGreenSwitch, writer WriterTarget) (GreenTarget, bool) {
	if len(switchDecision.Targets) == 0 {
		return GreenTarget{}, false
	}
	if writer.Known {
		for _, instance := range snapshot.Discovered {
			if instance.Endpoint == writer.Host {
				if gt, ok := switchDecision.Targets[instance.Name]; ok {
					return gt, true
				}
			}
		}
	}
	// Targets are keyed by blue instance name while the published backend is an
	// instance endpoint, so match on the endpoint's leading label. Collect the
	// matches and pick the sorted-first so the result never depends on map
	// iteration order (label uniqueness makes this at most one match today).
	if snapshot.CurrentWriterBackendHost != "" &&
		(!snapshot.DiscoveryTrusted || domain.SingleDiscoveredWriter(snapshot.Discovered) == "") {
		matchedBlues := make([]string, 0, 1)
		for blue := range switchDecision.Targets {
			if strings.HasPrefix(snapshot.CurrentWriterBackendHost, blue+".") {
				matchedBlues = append(matchedBlues, blue)
			}
		}
		if len(matchedBlues) > 0 {
			sort.Strings(matchedBlues)
			return switchDecision.Targets[matchedBlues[0]], true
		}
	}
	// A single-entry fallback is safe only when discovery cannot name a trusted
	// writer. A trusted unmatched writer is precisely the failover overlap case;
	// routing it to the old green target would resurrect the false positive.
	if len(switchDecision.Targets) == 1 &&
		(!snapshot.DiscoveryTrusted || domain.SingleDiscoveredWriter(snapshot.Discovered) == "") {
		for _, gt := range switchDecision.Targets {
			return gt, true
		}
	}
	return GreenTarget{}, false
}

// ── SWITCH CONDUCTING (decision) ─────────────────────────────────────────────
// The writer switch (failover backend + blue/green window) is decided here as
// pure data and executed by apply. SwitchObservation is the observed state the
// decision reads (gathered by the caller); SwitchActions is the list apply runs.
// No Kubernetes client, ports, or side effect lives in this decision.

// SwitchObservation is the observed state the switch decision reads: the fixed
// writer's and each reader's published desired state, the agent acks, whether
// the switchover is still running (source 0 / describe), and the reclaim
// deadline. The caller gathers it before deciding.
type SwitchObservation struct {
	Published         Published
	ReaderPublished   map[string]Published
	Acks              []observe.PodAck
	SwitchInProgress  bool
	SwitchFailed      bool
	PodReclaimTimeout time.Duration
}

// SwitchActions is the fully-decided desired outcome of the writer switch that
// apply executes verbatim — no judgment in apply.
type SwitchActions struct {
	// NextBlueGreenWindow is the window status to persist; WindowChanged is
	// whether it differs from the current one, WindowLog the transition reason.
	NextBlueGreenWindow v1alpha1.BlueGreenWindowStatus
	WindowChanged       bool
	WindowLog           string
	// RequestMetadataRefresh asks the RDS metadata worker for a fresh describe.
	RequestMetadataRefresh bool
	// EnsureWriterBackend is the writer target the writer deployment must
	// converge onto; nil when there is nothing to converge (last-known-good).
	EnsureWriterBackend *WriterTarget
	// DeletePods are agent pods past their reclaim deadline to delete so a fresh
	// agent restarts from the current desired state.
	DeletePods []string
	// DemoteFormerWriterReader closes the new writer's former reader deployment,
	// gated on the writer generation being acked.
	DemoteFormerWriterReader bool
}

// DecideSwitchActions is the pure writer-switch decision. It runs the blue/green
// window state machine, then — unless there is nothing to converge — decides the
// backend to ensure, the pods to escalate, and whether to demote the new
// writer's former reader.
func DecideSwitchActions(resource *v1alpha1.PgBouncerAurora, in ConductInput, obs SwitchObservation, now metav1.Time) SwitchActions {
	current := resource.Status.BlueGreenWindow
	settled := blueGreenSettled(in, obs)
	next, refresh, windowLog := nextBlueGreenWindow(current, in, obs.SwitchInProgress, obs.SwitchFailed, settled, now)
	actions := SwitchActions{
		NextBlueGreenWindow:    next,
		WindowChanged:          !reflect.DeepEqual(next, current),
		WindowLog:              windowLog,
		RequestMetadataRefresh: refresh,
	}
	// Last-known-good with nothing published yet: only the window bookkeeping runs.
	if !in.Decision.Writer.Known && obs.Published.BackendHost == "" {
		return actions
	}
	writer := in.Decision.Writer
	actions.EnsureWriterBackend = &writer
	actions.DeletePods = escalationDeletes(in, obs, now)
	// Demote the former writer's reader only once the writer has acked the
	// published generation, so reader capacity is not reduced mid-switch.
	if observe.Converged(observe.ForInstance(obs.Acks, render.WriterInstanceName), obs.Published.Generation) {
		actions.DemoteFormerWriterReader = true
	}
	return actions
}

// nextBlueGreenWindow is the blue/green window state machine as a pure
// transition: given the current window, the switch decision, whether the
// switchover is still running, and whether the situation has settled, it returns
// the next window status, whether a metadata refresh should fire, and a log line
// describing the transition ("" when nothing changed). The window drives the
// 100ms fast mode, so it opens on confirmation/suspicion and closes on settle or
// expiry — the bound being a floor that a still-running switchover pushes out.
func nextBlueGreenWindow(current v1alpha1.BlueGreenWindowStatus, in ConductInput, switchInProgress, switchFailed bool, settled bool, now metav1.Time) (v1alpha1.BlueGreenWindowStatus, bool, string) {
	window := current
	if switchFailed {
		if window.ExpiresAt != nil {
			return v1alpha1.BlueGreenWindowStatus{}, true, "blue/green switchover failed; returning ownership to failover"
		}
		return window, false, ""
	}
	if in.Decision.FailoverOwned && !in.Decision.BlueGreen.Confirmed && window.ExpiresAt != nil {
		return v1alpha1.BlueGreenWindowStatus{}, true, "failover superseded blue/green window"
	}
	// Push expiry out while the switchover is still running, before deciding to
	// close: the bound is a floor. Applies to both the suspicion and the
	// confirmed window.
	if window.ExpiresAt != nil && window.ExpiresAt.Time.Sub(now.Time) <= blueGreenWindowNearExpiry && switchInProgress {
		extended := metav1.NewTime(now.Add(blueGreenWindowExtension))
		window.ExpiresAt = &extended
		return window, false, "blue/green window extended: switchover still in progress"
	}
	if window.ExpiresAt != nil && !window.ExpiresAt.After(now.Time) {
		return v1alpha1.BlueGreenWindowStatus{}, false, "blue/green window expired; resuming normal policy"
	}
	if window.ExpiresAt != nil && window.ExpiresAt.After(now.Time) {
		if window.Suspected {
			// Suspicion phase: nothing has moved to green (only staged). Wait for a
			// confirming signal (or expiry). Once BlueGreen.Confirmed, promote the
			// suspicion window to a full switch window.
			if in.Decision.BlueGreen.Confirmed {
				expires := metav1.NewTime(now.Add(defaultBlueGreenWindow))
				window.Suspected = false
				window.Reason = in.Decision.BlueGreen.Reason
				window.ExpiresAt = &expires
				window.SettledTicks = 0
				return window, true, "blue/green suspicion confirmed; switch window active"
			}
			return window, false, ""
		}
		if settled {
			window.SettledTicks++
			if window.SettledTicks >= blueGreenSettleStableTicks {
				return v1alpha1.BlueGreenWindowStatus{}, true, "blue/green switchover settled; closing window"
			}
			return window, false, ""
		}
		if window.SettledTicks > 0 {
			// The streak must be consecutive: any unsettled pass starts over.
			window.SettledTicks = 0
		}
		return window, false, ""
	}
	// Window not open: decide whether to open one.
	if in.Decision.BlueGreen.Confirmed {
		expires := metav1.NewTime(now.Add(defaultBlueGreenWindow))
		return v1alpha1.BlueGreenWindowStatus{
			Reason:    in.Decision.BlueGreen.Reason,
			StartedAt: now.DeepCopy(),
			ExpiresAt: &expires,
		}, true, "blue/green window opened"
	}
	if !in.Decision.FailoverOwned && (in.Decision.BlueGreen.Suspected || source1SuspicionAllowed(
		in.BlueGreen.Source0Usable,
		in.BlueGreen.BlueWriterWriteLocked,
		false,
	)) {
		// Source 1 condition 1: open the suspicion window early so discovery/monitor
		// go fast and the green config is staged; a short bound reverts it if no
		// confirmation arrives.
		expires := metav1.NewTime(now.Add(defaultBlueGreenSuspicionWindow))
		return v1alpha1.BlueGreenWindowStatus{
			Reason:    "suspected: blue writer write-locked (source1 cond1)",
			StartedAt: now.DeepCopy(),
			ExpiresAt: &expires,
			Suspected: true,
		}, true, "blue/green suspicion window opened"
	}
	return window, false, ""
}

// blueGreenSettled is the end-of-situation judgment: trusted discovery returns
// only canonical names, and every deployment — the writer and each active
// reader — is back on its canonical endpoint with its agents converged on the
// published generation. Pure: it reads the pre-gathered published state.
func blueGreenSettled(in ConductInput, obs SwitchObservation) bool {
	if !in.DiscoveryTrusted || in.BlueGreenAliasDetected {
		return false
	}
	if !in.Decision.Writer.Known || obs.Published.BackendHost == "" || obs.Published.BackendHost != in.Decision.Writer.Host {
		return false
	}
	if !observe.Converged(observe.ForInstance(obs.Acks, render.WriterInstanceName), obs.Published.Generation) {
		return false
	}
	for _, instance := range ActivePlanInstances(in.Plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			continue
		}
		readerPublished := obs.ReaderPublished[instance.Name]
		if readerPublished.BackendHost == "" || readerPublished.BackendHost != instance.Endpoint {
			return false
		}
		if !observe.Converged(observe.ForInstance(obs.Acks, instance.Name), readerPublished.Generation) {
			return false
		}
	}
	return true
}

// escalationDeletes computes the agent pods to delete across the writer and
// each active reader: those past their T2 reclaim deadline for the published
// generation. Pure.
func escalationDeletes(in ConductInput, obs SwitchObservation, now metav1.Time) []string {
	var pods []string
	pods = append(pods, escalationsForInstance(render.WriterInstanceName, obs.Published, obs.Acks, obs.PodReclaimTimeout, now)...)
	for _, instance := range ActivePlanInstances(in.Plan.Instances) {
		if instance.Role == v1alpha1.RoleWriter {
			continue
		}
		readerPublished := obs.ReaderPublished[instance.Name]
		pods = append(pods, escalationsForInstance(instance.Name, readerPublished, obs.Acks, obs.PodReclaimTimeout, now)...)
	}
	return pods
}

func escalationsForInstance(instance string, published Published, acks []observe.PodAck, reclaim time.Duration, now metav1.Time) []string {
	due := observe.EscalationsDue(observe.ForInstance(acks, instance), published.Generation, published.PublishedAt, now.Time, reclaim)
	pods := make([]string, 0, len(due))
	for _, escalation := range due {
		pods = append(pods, escalation.Pod)
	}
	return pods
}

// Blue/green window bounds. The window drives the 100ms fast mode, so it opens
// on confirmation/suspicion and closes on settle or expiry; the bound is a floor
// a still-running switchover pushes out (see nextBlueGreenWindow).
const defaultBlueGreenWindow = 2 * time.Minute
const defaultBlueGreenSuspicionWindow = 30 * time.Second

const (
	blueGreenWindowNearExpiry = 10 * time.Second
	blueGreenWindowExtension  = 30 * time.Second
)
const blueGreenSettleStableTicks = 3

func source1SuspicionAllowed(source0Usable, source1WriteLocked, allowSource1WhenSource0Usable bool) bool {
	return source1WriteLocked && (!source0Usable || allowSource1WhenSource0Usable)
}

// Published is the minimal view of a deployment's published desired state the
// switch decision reads.
type Published struct {
	BackendHost string
	Generation  int64
	PublishedAt time.Time
}

// ConductInput is the topology-side state one pass feeds into the switch
// decision: the composed decision, the raw blue/green observation, the reader
// plan, and the two discovery bits the settle judgment reads.
type ConductInput struct {
	Decision               Decision
	BlueGreen              observe.BlueGreenObservation
	Plan                   Output
	DiscoveryTrusted       bool
	BlueGreenAliasDetected bool
}

// WindowNearExpiry reports whether the blue/green window is within the
// near-expiry band, where the executor should probe whether the switchover is
// still running before deciding to extend.
func WindowNearExpiry(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	w := resource.Status.BlueGreenWindow
	return w.ExpiresAt != nil && w.ExpiresAt.Time.Sub(now.Time) <= blueGreenWindowNearExpiry
}
