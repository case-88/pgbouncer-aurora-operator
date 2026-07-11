// failover.go — the Aurora writer-failover response, told as one story.
//
// Open this file to follow the whole failover flow. It has two entry points and
// they read top to bottom:
//
//   - FailoverWindowStatus / EffectiveFailoverWindowStatus — DETECTION. Notices a
//     writer change and opens (or reconstructs) the bounded protection window
//     that the rest of the failover behavior keys off. Called by status
//     projection each pass.
//   - applyFailover — MEMBERSHIP. Keeps exactly one writer and stages the old
//     writer as a closed reader across the switch. Called by Decide().
//
// Where the flow hands off to another layer, a comment says where it continues:
// the shared switch harness (conduct.go) repoints the writer backend, the
// monitor traffic-open verdict (observe) reopens traffic, and reader_add returns
// the recovered old writer to service.
package control

import (
	"sort"
	"strings"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DefaultFailoverWindow bounds the failover protection window: the fixed span an
// old→new writer transition is shielded before normal removal bookkeeping
// resumes.
const DefaultFailoverWindow = 30 * time.Second

// ── DETECTION & WINDOW ──────────────────────────────────────────────────────

// FailoverWindowStatus is the window state machine. An expired window is cleared
// first. An already-open window stays open (only backfilling the new writer once
// known) — it is a fixed protection window, not extended by fresh signals. When
// no window is open, it opens one if any of the three failover triggers fires:
// a writer change in trusted SQL discovery, a writer change in fresh RDS
// metadata, or the applied writer hitting role-mismatch at the failure threshold.
func FailoverWindowStatus(current v1alpha1.FailoverWindowStatus, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan Output, now metav1.Time) v1alpha1.FailoverWindowStatus {
	// Drop a window whose deadline already passed so we fall through to possibly
	// opening a fresh one rather than resurrecting the old.
	if current.ExpiresAt != nil && !current.ExpiresAt.After(now.Time) {
		current = v1alpha1.FailoverWindowStatus{}
	}
	// While active, never restart the timer; just learn the new writer if it was
	// not yet known when the window opened.
	if FailoverWindowStatusActive(current, now) {
		return fillActiveFailoverWindowNewWriter(current, discovery)
	}
	if resource == nil {
		return current
	}
	// A confirmed blue/green switchover owns this disturbance while the trusted
	// writer identity is unchanged. A different trusted writer is the one
	// exception: it is a real failover overlapping HOLD, so failover must take
	// ownership even while the blue/green window is still open.
	if domain.BlueGreenWindowActive(resource, now) && !discoveryWriterChanged(resource, discovery.Trusted, discovery.Instances) {
		return current
	}
	oldWriter := failoverBaselineWriter(resource)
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

// failoverBaselineWriter returns the writer identity from the last applied
// membership. Writer mode strips per-instance writer membership before apply,
// so the last-known topology is a conservative fallback for older status
// objects that have no applied writer recorded.
func failoverBaselineWriter(resource *v1alpha1.PgBouncerAurora) string {
	if resource == nil {
		return ""
	}
	if writer := domain.SingleString(resource.Status.LastAppliedMembership.Writer); writer != "" {
		return writer
	}
	return domain.SingleTopologyWriter(resource.Status.LastKnownTopology.Instances)
}

// discoveryWriterChanged is deliberately strict: only a trusted, unique
// writer can hand ownership to failover. Missing or ambiguous discovery is an
// unknown state, never a reason to veto blue/green.
func discoveryWriterChanged(resource *v1alpha1.PgBouncerAurora, trusted bool, instances []domain.InstanceObservation) bool {
	if resource == nil || !trusted {
		return false
	}
	oldWriter := failoverBaselineWriter(resource)
	newWriter := domain.SingleDiscoveredWriter(instances)
	if oldWriter == "" || newWriter == "" {
		return false
	}
	if oldWriter != newWriter {
		return true
	}
	oldInstance := baselineWriterObservation(resource, oldWriter)
	newInstance := discoveredWriterObservation(instances, newWriter)
	return oldInstance.DbiResourceId != "" && newInstance.DbiResourceId != "" &&
		oldInstance.DbiResourceId != newInstance.DbiResourceId
}

func baselineWriterObservation(resource *v1alpha1.PgBouncerAurora, writerName string) domain.InstanceObservation {
	if resource == nil {
		return domain.InstanceObservation{}
	}
	for _, instance := range resource.Status.LastKnownTopology.Instances {
		if instance.InstanceName == writerName {
			return domain.InstanceObservation{Name: instance.InstanceName, DbiResourceId: instance.DbiResourceId}
		}
	}
	return domain.InstanceObservation{Name: writerName}
}

func discoveredWriterObservation(instances []domain.InstanceObservation, writerName string) domain.InstanceObservation {
	for _, instance := range instances {
		if instance.Name == writerName {
			return instance
		}
	}
	return domain.InstanceObservation{}
}

// fillActiveFailoverWindowNewWriter backfills an open window's NewWriter once
// discovery (or fresh RDS metadata) reveals who took over, without restarting
// the window's deadline.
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

// EffectiveFailoverWindowStatus is the value the rest of the reconcile uses. It
// takes the normal state-machine result, but if that yields no active window it
// tries to reconstruct one from a missing old writer. That covers the failover
// case where the old writer vanished from discovery entirely (so trigger 1 never
// fires) yet its protection window should still be honored idempotently across
// operator restarts, computed from persisted missing-instance timestamps.
func EffectiveFailoverWindowStatus(current v1alpha1.FailoverWindowStatus, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) v1alpha1.FailoverWindowStatus {
	window := FailoverWindowStatus(current, resource, discovery, plan, now)
	if FailoverWindowStatusActive(window, now) {
		return window
	}
	if reconstructed := reconstructFailoverWindowFromMissingOldWriter(resource, plan, missingInstances, now); FailoverWindowStatusActive(reconstructed, now) {
		return reconstructed
	}
	return window
}

// FailoverWindowStatusActive reports whether a failover window is currently open
// (has a deadline that has not yet passed).
func FailoverWindowStatusActive(window v1alpha1.FailoverWindowStatus, now metav1.Time) bool {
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
func reconstructFailoverWindowFromMissingOldWriter(resource *v1alpha1.PgBouncerAurora, plan Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) v1alpha1.FailoverWindowStatus {
	if resource == nil || now.Time.IsZero() {
		return v1alpha1.FailoverWindowStatus{}
	}
	newWriter := domain.SingleString(plan.Membership.Writer)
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
		expiresAt := metav1.NewTime(startedAt.Add(DefaultFailoverWindow))
		return v1alpha1.FailoverWindowStatus{
			OldWriter: missing.InstanceName,
			NewWriter: newWriter,
			StartedAt: domain.CloneTimePtr(startedAt),
			ExpiresAt: &expiresAt,
		}
	}
	return v1alpha1.FailoverWindowStatus{}
}

// newFailoverWindowStatus opens a fresh failover protection window for an
// old→new writer transition, bounded by DefaultFailoverWindow.
func newFailoverWindowStatus(oldWriter string, newWriter string, now metav1.Time) v1alpha1.FailoverWindowStatus {
	startedAt := now.DeepCopy()
	expiresAt := metav1.NewTime(now.Add(DefaultFailoverWindow))
	return v1alpha1.FailoverWindowStatus{
		OldWriter: oldWriter,
		NewWriter: newWriter,
		StartedAt: startedAt,
		ExpiresAt: &expiresAt,
	}
}

// singleFreshRDSMetadataWriter returns the cluster writer named by fresh RDS
// metadata, or empty if the metadata is stale or names anything other than
// exactly one writer.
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
func appliedWriterRoleMismatchAtThreshold(resource *v1alpha1.PgBouncerAurora, plan Output) bool {
	writer := domain.SingleString(resource.Status.LastAppliedMembership.Writer)
	if writer == "" {
		return false
	}
	threshold := defaultInt32(resource.Spec.Monitor.FailureThreshold, 3)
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

// ── MEMBERSHIP STAGING ──────────────────────────────────────────────────────

// applyFailover conducts the membership side of failover over the plan Decide()
// has assembled from discovery. The story, step by step:
//
//  1. Detect. Failover shows up as the discovered writer identity changing (or
//     the old writer briefly vanishing). Detection and the protection window are
//     handled by FailoverWindowStatus above; here we react to the changed
//     membership Decide() already built.
//
//  2. Keep exactly one writer. The Writer Service must never route to two writer
//     paths. If discovery transiently reports zero or many writers, hold the
//     last-applied single writer until it settles.  -> stabilizeWriterMembership
//
//  3. Switch the writer backend. The <cr>-writer deployment stays put;
//     only its backend host is repointed at the new writer. That is NOT done
//     here — DecideWriterHost (writer.go) chooses the host and the shared switch
//     switch executor applies it (finishWriter runs DecideSwitchActions
//     in bluegreen.go, then Ensure).
//
//  4. Stage the old writer as a closed reader. The old writer, and anyone caught
//     in the transition, is placed into reader membership so its reader traffic
//     is not dropped mid-failover — but traffic does NOT open here. It opens only
//     after monitor passes probe + readiness and yields traffic-open (observe),
//     and reader_add returns the instance to service once it regains health.
//     -> preserveWriterTransitionReaderMembership
//
//  5. Protect the old writer during its window. While the window is open the old
//     writer may still recover and rejoin as a reader, so removal bookkeeping
//     must not detach or delete it early. This is consulted by the reader-removal
//     path.  -> failoverWindowProtectsMissingWriter (reader_delete.go)
func applyFailover(resource *v1alpha1.PgBouncerAurora, out *Output, discoveredWriter string, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	// Step 2 — enforce the one-writer invariant on the freshly discovered set.
	stabilizeWriterMembership(resource, out, missingInstances, now)
	// Step 4 — carry the old writer and transition members as closed readers.
	// (Step 3, the actual backend repoint, runs in the shared switch harness in
	// conduct.go; step 5's protection is read by the reader-removal path.)
	preserveWriterTransitionReaderMembership(resource, out, discoveredWriter, missingInstances, now)
}

// stabilizeWriterMembership enforces the one-writer invariant on the computed
// membership: collapse a >1 writer set back to the previously-applied single
// writer (or clear it as ambiguous), and hold the last-applied writer while it
// is only transiently missing from discovery.
func stabilizeWriterMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if len(out.Membership.Writer) == 1 {
		return
	}
	if len(out.Membership.Writer) > 1 {
		previous := previousCurrentMembership(resource.Status.LastAppliedMembership.Writer, out.Membership.Writer)
		if len(previous) == 1 {
			out.Membership.Writer = previous
			out.Reasons = append(out.Reasons, "writer membership preserved")
			return
		}
		out.Membership.Writer = nil
		out.Reasons = append(out.Reasons, "writer membership ambiguous")
		return
	}
	previous := previousMissingWriterBeforeRemoveThreshold(resource, missingInstances, now)
	if len(previous) > 0 {
		sort.Strings(previous)
		out.Membership.Writer = previous
		out.Reasons = append(out.Reasons, "writer membership preserved")
		return
	}
}

// previousMissingWriterBeforeRemoveThreshold returns the last-applied writer(s)
// that are still within the missing-retention threshold, filtered to enabled
// instances — the writer to keep serving while a transient disappearance settles.
func previousMissingWriterBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	return filterEnabledInstances(resource.Spec.PgBouncer, previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Writer, missingInstances, now))
}

// preserveWriterTransitionReaderMembership keeps the old writer (and any members
// caught in the transition) in reader membership across a writer switch, so
// their reader traffic is not dropped mid-failover.
func preserveWriterTransitionReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, discoveredWriter string, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if resource == nil || out == nil || len(resource.Status.LastAppliedMembership.Writer) == 0 {
		return
	}
	transitionWriters := domain.StringSet(resource.Status.LastAppliedMembership.Writer)
	writerTransition := len(out.Membership.Writer) > 0 && !sameMembership(resource.Status.LastAppliedMembership.Writer, out.Membership.Writer)
	for _, name := range out.Membership.Writer {
		transitionWriters[name] = true
	}
	previousTopologyWriter := domain.SingleTopologyWriter(resource.Status.LastKnownTopology.Instances)
	if previousTopologyWriter != "" && discoveredWriter != "" && previousTopologyWriter != discoveredWriter && transitionWriters[previousTopologyWriter] {
		writerTransition = true
	}
	if domain.FailoverWindowActive(resource, now) && transitionWriters[resource.Status.FailoverWindow.NewWriter] {
		writerTransition = true
	}
	if domain.FailoverWindowActive(resource, now) {
		oldWriter := strings.TrimSpace(resource.Status.FailoverWindow.OldWriter)
		newWriter := strings.TrimSpace(resource.Status.FailoverWindow.NewWriter)
		if oldWriter != "" {
			transitionWriters[oldWriter] = true
			writerTransition = true
		}
		if newWriter != "" {
			transitionWriters[newWriter] = true
			writerTransition = true
		}
	}
	if !writerTransition {
		return
	}
	// From here: members caught in the transition are only placed into reader
	// membership; traffic is not opened here. Traffic opens only after monitor
	// passes probe/ready and yields traffic-open, and the reader_add path takes
	// over to put them into service (the old writer must regain health first).
	reader := domain.StringSet(out.Membership.Reader)
	changed := false
	for _, name := range writerTransitionMissingReaders(resource, missingInstances, now) {
		if name == "" || domain.InstanceDisabled(resource.Spec.PgBouncer, name) {
			continue
		}
		if !reader[name] {
			out.Membership.Reader = append(out.Membership.Reader, name)
			reader[name] = true
			changed = true
		}
	}
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader || !transitionWriters[instance.Name] {
			continue
		}
		if !reader[instance.Name] {
			out.Membership.Reader = append(out.Membership.Reader, instance.Name)
			reader[instance.Name] = true
			changed = true
		}
	}
	if !changed {
		return
	}
	sort.Strings(out.Membership.Reader)
	out.Reasons = append(out.Reasons, "reader membership preserved for writer transition")
}

// writerTransitionMissingReaders is the reader set to preserve across a writer
// transition: the last-applied writers still within retention, plus the failover
// window's old writer while it is missing but not yet retention-expired.
func writerTransitionMissingReaders(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	out := previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Writer, missingInstances, now)
	if !domain.FailoverWindowActive(resource, now) {
		return out
	}
	oldWriter := strings.TrimSpace(resource.Status.FailoverWindow.OldWriter)
	if oldWriter == "" || containsString(out, oldWriter) {
		return out
	}
	for _, missing := range missingInstances {
		if missing.InstanceName == oldWriter && !domain.MissingRetentionExpired(resource, missing, now) {
			return append(out, oldWriter)
		}
	}
	return out
}

// failoverWindowProtectsMissingWriter shields the old writer from removal
// bookkeeping while its failover window is open, even if it has gone missing
// from discovery: during the window the old writer may still recover and rejoin
// as a reader, so it must not be detached or deleted early.
func failoverWindowProtectsMissingWriter(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		missing.InstanceName != "" &&
		missing.InstanceName == resource.Status.FailoverWindow.OldWriter &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time) &&
		!domain.RemovedInstanceReadyForDelete(resource, missing, now)
}

// ApplyWriterFailoverFastPath promotes a newly discovered single writer into the
// plan's Writer membership the moment its pod is Ready, instead of waiting for
// the normal health convergence — closing the writer-recovery window fast during
// a failover. readyCounts is the observed ready-pod count per instance (from the
// observe layer). It no-ops on a frozen plan, untrusted discovery, a non-change,
// a disabled instance, or a writer whose pod is not Ready yet.
func ApplyWriterFailoverFastPath(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan *Output, readyCounts map[string]int32) {
	// A frozen plan or untrusted discovery means we cannot trust a writer change;
	// never fast-path routing off unreliable topology.
	if resource == nil || plan == nil || plan.Frozen || !discovery.Trusted {
		return
	}
	newWriter := domain.SingleDiscoveredWriter(discovery.Instances)
	// Require a single, actually-new writer. No prior applied writer means this is
	// initial bring-up, not a failover, so let the normal path handle it.
	if newWriter == "" || sameStringSet(resource.Status.LastAppliedMembership.Writer, []string{newWriter}) || len(resource.Status.LastAppliedMembership.Writer) == 0 {
		return
	}
	if domain.InstanceDisabled(resource.Spec.PgBouncer, newWriter) {
		return
	}
	// The plan already routes to this writer; nothing to accelerate.
	if sameStringSet(plan.Membership.Writer, []string{newWriter}) {
		return
	}
	// Do not send writer traffic to a pod that has no Ready replica yet.
	if readyCounts[newWriter] == 0 {
		return
	}
	plan.Membership.Writer = []string{newWriter}
	for i := range plan.Instances {
		if plan.Instances[i].Name == newWriter && plan.Instances[i].ReadyReplicas < readyCounts[newWriter] {
			plan.Instances[i].ReadyReplicas = readyCounts[newWriter]
			plan.Instances[i].PodsReady = domain.InstanceAllPodsReady(plan.Instances[i])
		}
	}
	plan.Reasons = append(plan.Reasons, "writer failover fast path")
}

// sameStringSet reports whether two slices contain the same set of values,
// ignoring order and duplicates.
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

// ── WRITER TARGET ───────────────────────────────────────────────────────────

// Writer-switch apply defaults. Scenario semantics live in the desired
// contract, so these become the published values the agent executes.
const defaultWriterTimeoutSeconds = 30

// DecideWriterHost decides what the fixed <cr>-writer deployment's backend
// must be. The rules are small and deliberate:
//
//   - Only trusted topology with exactly one writer names a backend; anything
//     else keeps the last published config (Known=false), matching the
//     last-known-good policy.
//   - The backend is always the writer instance endpoint, never the cluster
//     endpoint: measurements showed the cluster endpoint lags both failover
//     and blue/green switches.
//   - Changing hosts is a client-visible switch, so it ships as
//     pause-kill-reload-resume — except inside a blue/green window, where a
//     host change is the settle step onto the canonical name of the same
//     physical database and applies as a plain reload.
//   - An unchanged host never publishes anything: the ApplyMode below only
//     matters when the config content actually changed, so routine
//     reconciles cause no reload and no backend reconnection.
func DecideWriterHost(snapshot Snapshot) WriterTarget {
	if !snapshot.DiscoveryTrusted {
		return WriterTarget{}
	}
	writerName := domain.SingleDiscoveredWriter(snapshot.Discovered)
	if writerName == "" {
		return WriterTarget{}
	}
	var writer domain.InstanceObservation
	for _, instance := range snapshot.Discovered {
		if instance.Name == writerName {
			writer = instance
			break
		}
	}
	if writer.Endpoint == "" {
		return WriterTarget{}
	}

	tuning := snapshot.AgentTuning.WithDefaults()
	slot := WriterTarget{
		Known:                   true,
		Host:                    writer.Endpoint,
		Port:                    writer.Port,
		ApplyMode:               contract.ApplyModeReload,
		KillPolicy:              contract.KillPolicyActive,
		DrainMillis:             tuning.DrainMillis,
		PausePhaseTimeoutMillis: tuning.PausePhaseTimeoutMillis,
		TimeoutSeconds:          defaultWriterTimeoutSeconds,
		CommittedPhysicalTarget: writer.DbiResourceId,
		CommittedCoordinate:     writer.Endpoint,
		CoordinateKind:          CoordinateCanonical,
		ReturnToSourceAllowed:   true,
	}
	if snapshot.CurrentWriterBackendHost != "" && snapshot.CurrentWriterBackendHost != writer.Endpoint {
		if snapshot.BlueGreenWindowActive {
			// Settle: the published backend is the green coordinate and the
			// canonical instance endpoint now points at the same physical
			// database, so this is a name change only — reload without pause.
			slot.ApplyMode = contract.ApplyModeReload
		} else {
			// Failover: clients pinned to the old backend must be paused and
			// the stuck actives killed, because the old writer is read-only
			// or gone.
			slot.ApplyMode = contract.ApplyModePauseKillReloadResume
		}
	}
	return slot
}

// Default agent tuning applied when the CR leaves a field unset (zero).
const (
	DefaultDrainMillis             = 1500
	DefaultPausePhaseTimeoutMillis = 15000
)

// WithDefaults fills unset (zero) AgentTuning fields with their defaults.
func (t AgentTuning) WithDefaults() AgentTuning {
	if t.DrainMillis == 0 {
		t.DrainMillis = DefaultDrainMillis
	}
	if t.PausePhaseTimeoutMillis == 0 {
		t.PausePhaseTimeoutMillis = DefaultPausePhaseTimeoutMillis
	}
	return t
}
