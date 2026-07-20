// The reader-set scenario: add, delete, and fallback for the single reader
// Deployment's backend host list. PgBouncer never skips an unavailable
// host on its own, so confirmed-unreachable removal outranks retention.
// Fallback points the reader backend at the writer when no reader remains.
//
// The whole flow lives here, top to bottom: entry
// conditions, the streak counters, add/remove thresholds, fallback, and
// the final host list. The streaks persist in status — the one durable
// exception — so a restart continues counting instead of starting over.
package control

import (
	"sort"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Default normal-removal and direct-monitor health gates. The CR may override
// them, while zero keeps these stable defaults for older resources.
const (
	defaultRemoveAfterMissingCount   = 2
	defaultRemoveAfterMissingSeconds = 3
	defaultFailureThreshold          = 3
	defaultRecoveryThreshold         = 2
	// defaultUnhealthyAfter / defaultHealthyAfter are the demotion and
	// recovery time floors: each phase transition needs its count AND this
	// duration together. Under the normal 10s monitor cadence the counts
	// are already slower (unchanged behavior); only a 100ms fast window
	// feels these floors. The recovery floor also keeps a deleting
	// instance that briefly answers probes from being re-admitted.
	defaultUnhealthyAfter       = 5 * time.Second
	defaultHealthyAfter         = 5 * time.Second
	defaultPendingReaderTimeout = 2 * time.Minute
)

// HealthVerdict is the direct-monitor state machine shared by the writer and
// reader scenarios in one Decide pass. It is pure: raw HostCheck facts enter,
// durable counters/timestamps leave for status checkpointing.
type HealthVerdict struct {
	Status map[string]v1alpha1.InstanceHealthStatus
}

// DecideHealth advances only hosts that this pass directly checked. An absent
// raw check is not a failed check: watch-only passes keep the durable fact and
// freshness expires naturally. Counters cap at their threshold, which prevents
// a long outage or 100ms fast window from creating status-write churn.
func DecideHealth(s observe.Snapshot) HealthVerdict {
	prior := map[string]v1alpha1.InstanceHealthStatus{}
	if s.Resource != nil {
		for name, status := range s.Resource.Status.Topology.Health {
			prior[name] = status
		}
	}
	verdict := HealthVerdict{Status: prior}
	if !s.Monitor.Ran {
		return verdict
	}

	failureThreshold, recoveryThreshold := healthPolicy(s)
	demotionFloor := unhealthyAfter(s)
	recoveryFloor := healthyAfter(s)
	for name, check := range s.Monitor.Hosts {
		previous := prior[name]
		next := advanceHealth(previous, check.Reachable, failureThreshold, recoveryThreshold, demotionFloor, recoveryFloor, s.Now)
		if healthStateChanged(previous, next) || shouldRefreshHealthTimestamp(previous.LastObservedAt, s.Now, s.MonitorInterval) {
			observedAt := metav1.NewTime(s.Now)
			next.LastObservedAt = &observedAt
		}
		verdict.Status[name] = next
	}
	return verdict
}

func healthPolicy(s observe.Snapshot) (int32, int32) {
	failureThreshold, recoveryThreshold := int32(defaultFailureThreshold), int32(defaultRecoveryThreshold)
	if s.Resource == nil {
		return failureThreshold, recoveryThreshold
	}
	if configured := s.Resource.Spec.TopologyPolicy.FailureThreshold; configured > 0 {
		failureThreshold = configured
	}
	if configured := s.Resource.Spec.TopologyPolicy.RecoveryThreshold; configured > 0 {
		recoveryThreshold = configured
	}
	return failureThreshold, recoveryThreshold
}

// advanceHealth moves one instance's durable monitor state. BOTH phase
// transitions need their COUNT and a DURATION floor together: on the normal
// cadence the count is already the slower gate (unchanged behavior), but
// inside a 100ms fast window the count alone would confirm in ~300ms.
// Demotion needs the floor because Aurora shows brief probe dips during
// switches; recovery needs it because a DELETING instance can briefly keep
// answering probes while terminating — a count-only recovery would re-admit
// that flicker.
func advanceHealth(previous v1alpha1.InstanceHealthStatus, reachable bool, failureThreshold, recoveryThreshold int32, demotionFloor, recoveryFloor time.Duration, now time.Time) v1alpha1.InstanceHealthStatus {
	next := previous
	if next.Phase == "" {
		next.Phase = v1alpha1.HealthUnknown
	}
	if reachable {
		next.FailureStreak = 0
		next.FailingSince = nil
		if next.RecoveringSince == nil {
			recoveringSince := metav1.NewTime(now)
			next.RecoveringSince = &recoveringSince
		}
		next.RecoveryStreak = cappedIncrement(next.RecoveryStreak, recoveryThreshold)
		if next.RecoveryStreak >= recoveryThreshold && now.Sub(next.RecoveringSince.Time) >= recoveryFloor {
			next.Phase = v1alpha1.HealthHealthy
		}
		return next
	}
	next.RecoveryStreak = 0
	next.RecoveringSince = nil
	if next.FailingSince == nil {
		failingSince := metav1.NewTime(now)
		next.FailingSince = &failingSince
	}
	next.FailureStreak = cappedIncrement(next.FailureStreak, failureThreshold)
	if next.FailureStreak >= failureThreshold && now.Sub(next.FailingSince.Time) >= demotionFloor {
		next.Phase = v1alpha1.HealthUnhealthy
	}
	return next
}

// unhealthyAfter is the demotion time floor (spec.topologyPolicy
// .unhealthyAfterSeconds; zero means the 5s default).
func unhealthyAfter(s observe.Snapshot) time.Duration {
	if s.Resource != nil && s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds > 0 {
		return time.Duration(s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds) * time.Second
	}
	return defaultUnhealthyAfter
}

// healthyAfter is the recovery time floor (spec.topologyPolicy
// .healthyAfterSeconds; zero means the 5s default).
func healthyAfter(s observe.Snapshot) time.Duration {
	if s.Resource != nil && s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds > 0 {
		return time.Duration(s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds) * time.Second
	}
	return defaultHealthyAfter
}

func cappedIncrement(value, limit int32) int32 {
	if value >= limit {
		return limit
	}
	return value + 1
}

func healthStateChanged(previous, next v1alpha1.InstanceHealthStatus) bool {
	return previous.Phase != next.Phase ||
		previous.FailureStreak != next.FailureStreak ||
		previous.RecoveryStreak != next.RecoveryStreak
}

func shouldRefreshHealthTimestamp(previous *metav1.Time, now time.Time, interval time.Duration) bool {
	if previous == nil {
		return true
	}
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return !now.Before(previous.Time) && now.Sub(previous.Time) >= interval
}

func (v HealthVerdict) Healthy(s observe.Snapshot, name string) bool {
	status, ok := v.Status[name]
	return ok && status.Phase == v1alpha1.HealthHealthy && healthFresh(s, status.LastObservedAt)
}

func (v HealthVerdict) Unhealthy(s observe.Snapshot, name string) bool {
	status, ok := v.Status[name]
	return ok && status.Phase == v1alpha1.HealthUnhealthy && healthFresh(s, status.LastObservedAt)
}

func healthFresh(s observe.Snapshot, observedAt *metav1.Time) bool {
	if observedAt == nil || observedAt.Time.IsZero() {
		return false
	}
	interval := s.MonitorInterval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return !s.Now.Before(observedAt.Time) && s.Now.Sub(observedAt.Time) <= interval
}

// ReaderVerdict is the reader scenario's complete outcome: the role
// target, the advanced streak counters to persist, and the add/remove
// progress for status.
type ReaderVerdict struct {
	Target RoleTarget
	// Members is the durable direct-monitor set. It is intentionally separate
	// from Target: a discovered reader stays probeable while health recovery or
	// metadata policy keeps it out of PgBouncer's published backend list.
	Members []string
	Streaks v1alpha1.StreaksStatus
	Phase   v1alpha1.ReaderSetPhase
	Pending map[string]metav1.Time
	Added   []string
	Removed []string
}

// holdOrdinaryReaders copies the durable ordinary reader state without
// advancing membership while Blue/Green owns the reader payload.
func holdOrdinaryReaders(s observe.Snapshot) ReaderVerdict {
	verdict := ReaderVerdict{Phase: v1alpha1.ReaderSetStable}
	if s.Resource == nil {
		return verdict
	}
	verdict.Members = append([]string(nil), s.Resource.Status.Topology.Readers...)
	if len(s.Resource.Status.Topology.PendingReaders) > 0 {
		verdict.Pending = make(map[string]metav1.Time, len(s.Resource.Status.Topology.PendingReaders))
		for name, since := range s.Resource.Status.Topology.PendingReaders {
			verdict.Pending[name] = since
		}
	}
	if len(s.Resource.Status.Topology.Streaks.ReaderMissing) > 0 {
		verdict.Streaks.ReaderMissing = make(map[string]int32, len(s.Resource.Status.Topology.Streaks.ReaderMissing))
		for name, count := range s.Resource.Status.Topology.Streaks.ReaderMissing {
			verdict.Streaks.ReaderMissing[name] = count
		}
	}
	if len(s.Resource.Status.Topology.Streaks.ReaderMissingSince) > 0 {
		verdict.Streaks.ReaderMissingSince = make(map[string]metav1.Time, len(s.Resource.Status.Topology.Streaks.ReaderMissingSince))
		for name, since := range s.Resource.Status.Topology.Streaks.ReaderMissingSince {
			verdict.Streaks.ReaderMissingSince[name] = since
		}
	}
	return verdict
}

// freezeOrdinaryReaderHealth preserves ordinary reader health checkpoints but
// leaves non-ordinary targets, including Green probes, free to advance.
func freezeOrdinaryReaderHealth(s observe.Snapshot, health HealthVerdict) HealthVerdict {
	if s.Resource == nil {
		return health
	}
	frozen := make(map[string]v1alpha1.InstanceHealthStatus, len(health.Status))
	for name, status := range health.Status {
		frozen[name] = status
	}
	ordinary := map[string]bool{}
	for _, name := range s.Resource.Status.Topology.Readers {
		ordinary[name] = true
	}
	for name := range s.Resource.Status.Topology.PendingReaders {
		ordinary[name] = true
	}
	for name := range ordinary {
		if prior, ok := s.Resource.Status.Topology.Health[name]; ok {
			frozen[name] = prior
		} else {
			delete(frozen, name)
		}
	}
	return HealthVerdict{Status: frozen}
}

// DecideReaders evaluates the reader scenario for one pass.
//
// Traffic membership baseline is the published reader payload. Separately,
// the pass keeps durable monitor members from SQL discovery. Against the
// published list, the pass judges:
//   - joining: an evidence reader not yet in the list joins after its durable
//     health verdict is Healthy and this pass still sees reader role facts;
//   - missing: a listed reader absent from discovery leaves only after both
//     count and duration gates pass; a fresh Unhealthy verdict or RDS deleting
//     fact removes it immediately.
//
// A reader present and reachable resets its missing facts. With nothing
// published yet, the evidence list bootstraps immediately (the gates
// exists to debounce removals, not to delay the first list).
func DecideReaders(s observe.Snapshot, evidence EvidenceVerdict, writer RoleTarget, failover WriterVerdict) ReaderVerdict {
	return decideReaders(s, evidence, writer, failover, DecideHealth(s))
}

func decideReaders(s observe.Snapshot, evidence EvidenceVerdict, writer RoleTarget, failover WriterVerdict, health HealthVerdict) ReaderVerdict {
	verdict := ReaderVerdict{Phase: v1alpha1.ReaderSetStable}
	// Membership is always based on the published payload: it is the reader
	// host list PgBouncer actually serves and survives an operator restart.
	current := map[string]string{} // name -> published endpoint
	if s.Published.Reader.Exists {
		for _, host := range s.Published.Reader.Desired.BackendHosts {
			current[instanceNameOf(host)] = host
		}
	}
	members := decideReaderMembers(s, current, failover, health)
	verdict.Members = members.Members
	verdict.Pending = members.Pending
	verdict.Streaks = members.Streaks
	deleting := rdsDeletingCurrentReaders(s, current)

	// Gate: only Confirmed/Probable evidence may move desired state.
	// On Conflict/Unknown the pass returns no target (apply publishes
	// nothing, the last known good stays on the wire) AND the normal
	// debounce facts come back untouched — a pass that cannot tell what the
	// topology is has no business claiming a reader went missing. The one
	// exception is a fresh/cache RDS deleting fact or a fresh direct
	// Unhealthy verdict. Both are precise enough to bypass the normal gate. If
	// it was the last reader and no safe writer fallback is available, keep the
	// last known-good payload instead of publishing an empty host list.
	if !proceedable(evidence) {
		immediate := immediateReaderRemoval(s, current, deleting, failover, health)
		if len(immediate) == 0 {
			return verdict
		}
		next, removed := withoutRemovedReaders(current, immediate)
		target := readerTargetFromHosts(s, sortedHosts(next), writer)
		if !target.Publish {
			return verdict
		}
		verdict.Target = target
		verdict.Phase = v1alpha1.ReaderSetRemoved
		verdict.Removed = removed
		return verdict
	}

	// Bootstrap: nothing published yet, so there is no membership to
	// debounce against. The evidence list goes out as-is — thresholds
	// exist to slow membership CHANGES down, not to delay the first
	// list of a fresh CR by N passes.
	if !s.Published.Reader.Exists {
		// Even the first list requires monitor confirmation:
		// publishing an unchecked host — e.g. an RDS-reported reader when
		// SQL discovery failed — routes reads at a server we never probed.
		// Unconfirmed candidates simply wait; the empty list falls back to
		// the writer until they are confirmed.
		confirmed := make([]string, 0, len(evidence.Readers))
		for _, name := range evidence.Readers {
			if readerAdmissionAllowed(s, name, failover, health) {
				confirmed = append(confirmed, name)
			}
		}
		verdict.Target = readerTargetFromHosts(s, evidenceHosts(s, confirmed), writer)
		verdict.Phase = v1alpha1.ReaderSetPublishing
		return verdict
	}

	joining := map[string]bool{}

	// Joining side. A candidate must clear two bars: (1) evidence lists
	// it as a reader, and (2) the durable health verdict is Healthy while the
	// current monitor still saw it reachable AND read-only this pass.
	// It is also why a candidate cannot ride in on topology alone —
	// PgBouncer would start opening connections to it the moment it lands
	// in the list, so an unverified host in the list is an outage we
	// created ourselves. A writable "reader" is deliberately excluded
	// too: that is a writer identity question and belongs to the
	// failover scenario.
	if s.Discovery.DiscoveryLive() {
		for _, name := range evidence.Readers {
			if _, listed := current[name]; listed {
				continue
			}
			if !readerAdmissionAllowed(s, name, failover, health) {
				continue
			}
			joining[name] = true
		}
	}

	// Build the next membership. Removal first, then joins, so a pass
	// that both removes the last old reader and admits a new one lands
	// as a single publish of the final list — never an intermediate
	// empty list.
	var added, removed []string
	next := map[string]string{}
	for name, host := range current {
		protectedByFailover := failover.WindowOpen && name == failover.NewWriter
		waitingForOldWriter := failover.WindowOpen && name == failover.OldWriter &&
			(failover.OldWriterDeleting || !readerConfirmed(s, failover.OldWriter, health))
		if waitingForOldWriter {
			// The old writer is not a reader fallback until its direct
			// monitor evidence is Healthy. The failover window owns this
			// temporary routing decision; discovery still reports it as the
			// writer it observed.
			continue
		}
		// A writer carried by ordinary fallback is not reader membership.
		// Drop it from the normal reader target as soon as real readers are
		// available; readerTargetFromHosts restores the same writer when the
		// resulting list is empty. An open failover window owns its promoted
		// writer explicitly and therefore keeps it until the combined swap.
		if !protectedByFailover && name == evidence.Writer {
			continue
		}
		if deleting[name] || members.Removed[name] || (!protectedByFailover && health.Unhealthy(s, name)) {
			removed = append(removed, name)
			continue
		}
		// Kept members keep their PUBLISHED endpoint string verbatim:
		// re-resolving names on every pass could flap the payload on a
		// transient endpoint-map hiccup and republish for nothing.
		next[name] = host
	}
	if failover.WindowOpen && (failover.OldWriterDeleting || !readerConfirmed(s, failover.OldWriter, health)) {
		// Keep the promoted writer available for reads while the former
		// writer is recovering. This is a routing-only exception owned by
		// the failover window, not a topology reader admission.
		if endpoint, ok := endpointOf(s, failover.NewWriter); ok {
			next[failover.NewWriter] = endpoint
		}
	}
	for name := range joining {
		if endpoint, ok := endpointOf(s, name); ok {
			next[name] = endpoint
			added = append(added, name)
		}
		// No endpoint resolvable yet: nothing to remember — the candidate
		// re-qualifies on any later pass that can name the host.
	}

	// Deterministic order (sorted by instance name) so the same set can
	// never appear as a "changed" payload and trigger a republish.
	hosts := sortedHosts(next)
	sort.Strings(added)
	sort.Strings(removed)

	verdict.Target = readerTargetFromHosts(s, hosts, writer)
	verdict.Added = added
	verdict.Removed = removed
	// The phase is display only: recomputed here every pass,
	// never read back as an input.
	switch {
	case len(removed) > 0:
		verdict.Phase = v1alpha1.ReaderSetRemoved
	case len(added) > 0:
		verdict.Phase = v1alpha1.ReaderSetActive
	case len(verdict.Streaks.ReaderMissing) > 0:
		verdict.Phase = v1alpha1.ReaderSetVerifying
	}
	return verdict
}

// readerMemberVerdict is the durable reader monitor-cache outcome. It does
// not choose PgBouncer backends: the published list remains the reader
// scenario's separate traffic decision.
type readerMemberVerdict struct {
	Members []string
	// Removed preserves an explicit durable-cache removal for the separate
	// traffic decision below. The cache must drop the stale member and the
	// published backend in the same pass when that member was serving.
	Removed map[string]bool
	Streaks v1alpha1.StreaksStatus
	Pending map[string]metav1.Time
}

// decideReaderMembers keeps every SQL-discovered reader probeable until one
// of the explicit removal gates wins. A monitor-only pass, an RDS cache that
// does not list the candidate, or a below-threshold first health observation
// must never erase that member before the next direct probe can decide it.
func decideReaderMembers(s observe.Snapshot, current map[string]string, failover WriterVerdict, health HealthVerdict) readerMemberVerdict {
	prior := s.Resource.Status.Topology.Streaks
	discoveryLive := s.Discovery.DiscoveryLive()
	members := map[string]bool{}
	pending := map[string]metav1.Time{}
	for name, since := range s.Resource.Status.Topology.PendingReaders {
		pending[name] = since
	}
	for _, name := range s.Resource.Status.Topology.Readers {
		if name != "" {
			members[name] = true
		}
	}
	if discoveryLive {
		// A published reader may predate this status field. Fold it in only
		// while a successful SQL discovery is available: an agent-only or
		// monitor-only pass must not manufacture durable members from the
		// wire payload and create unrelated status churn.
		writer := currentTopologyWriter(s)
		for name := range current {
			if name != "" && name != writer {
				members[name] = true
			}
		}
	}

	discovered := map[string]bool{}
	pendingExpired := map[string]bool{}
	if discoveryLive {
		for _, name := range s.Discovery.Readers {
			if name == "" || name == s.Discovery.Writer ||
				(greenClonePattern.MatchString(name) && !greenCloneAdmissionAllowed(s, name)) {
				continue
			}
			discovered[name] = true
			members[name] = true
			if _, serving := current[name]; !serving && !containsString(s.Resource.Status.Topology.Readers, name) {
				if _, ok := pending[name]; !ok {
					pending[name] = metav1.NewTime(s.Now)
				}
			}
		}
	}
	for name, since := range pending {
		if _, serving := current[name]; serving {
			delete(pending, name)
			continue
		}
		if discoveryLive && !discovered[name] {
			delete(pending, name)
			continue
		}
		if s.Now.Sub(since.Time) >= pendingReaderTimeout(s) {
			delete(pending, name)
			pendingExpired[name] = true
		}
	}

	removeCount, removeAfter := readerRemovalPolicy(s.Resource.Spec.TopologyPolicy)
	removed := map[string]bool{}
	missing := map[string]int32{}
	missingSince := map[string]metav1.Time{}
	for name := range members {
		if pendingExpired[name] {
			delete(members, name)
			continue
		}
		// A fresh RDS deleting fact outranks every ordinary retention rule,
		// including an unpublished candidate and a failover window.
		if rdsInstanceDeleting(s, name) || failoverDeletingOldWriter(failover, name) {
			delete(members, name)
			removed[name] = true
			continue
		}
		protectedByFailover := failover.WindowOpen && name == failover.NewWriter
		_, isPending := pending[name]
		if !protectedByFailover && health.Unhealthy(s, name) && !isPending {
			delete(members, name)
			removed[name] = true
			continue
		}
		if !discoveryLive || protectedByFailover {
			if count := prior.ReaderMissing[name]; count > 0 {
				missing[name] = count
			}
			if since, ok := prior.ReaderMissingSince[name]; ok {
				missingSince[name] = since
			}
			continue
		}
		if discovered[name] {
			continue
		}
		count := prior.ReaderMissing[name] + 1
		since := firstMissingAt(prior, name, s.Now)
		if count >= removeCount && missingLongEnough(since, s.Now, removeAfter) {
			delete(members, name)
			removed[name] = true
			continue
		}
		missing[name] = count
		missingSince[name] = since
	}
	for name := range pending {
		if readerAdmissionAllowed(s, name, failover, health) {
			delete(pending, name)
		}
	}

	return readerMemberVerdict{
		Members: sortedMemberNames(members),
		Removed: emptyBoolAsNil(removed),
		Streaks: v1alpha1.StreaksStatus{
			ReaderMissing:      emptyAsNil(missing),
			ReaderMissingSince: emptyTimeAsNil(missingSince),
		},
		Pending: emptyTimeAsNil(pending),
	}
}

// pendingReaderTimeout is derived from the active monitor policy rather than
// exposed as another tuning knob. It leaves enough time for the configured
// recovery streak plus one discovery interval and the recovery floor.
func pendingReaderTimeout(s observe.Snapshot) time.Duration {
	_, recovery := healthPolicy(s)
	monitor := s.MonitorInterval
	if monitor <= 0 {
		monitor = 10 * time.Second
	}
	discovery := s.DiscoveryInterval
	if discovery <= 0 {
		discovery = 3 * time.Second
	}
	timeout := time.Duration(recovery)*monitor + discovery + healthyAfter(s) + monitor
	if timeout < defaultPendingReaderTimeout {
		return defaultPendingReaderTimeout
	}
	return timeout
}

func currentTopologyWriter(s observe.Snapshot) string {
	if s.Discovery.DiscoveryAvailable() && s.Discovery.Writer != "" {
		return s.Discovery.Writer
	}
	if s.Resource != nil && s.Resource.Status.Topology.Writer != "" {
		return s.Resource.Status.Topology.Writer
	}
	return ""
}

func containsString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func sortedMemberNames(members map[string]bool) []string {
	names := make([]string, 0, len(members))
	for name := range members {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func emptyBoolAsNil(values map[string]bool) map[string]bool {
	if len(values) == 0 {
		return nil
	}
	return values
}

// readerRemovalPolicy returns the two normal-removal gates. Zero values use
// the defaults: two missing observations spanning at least three seconds.
func readerRemovalPolicy(policy v1alpha1.TopologyPolicySpec) (int32, time.Duration) {
	count := policy.RemoveAfterMissingCount
	if count <= 0 {
		count = defaultRemoveAfterMissingCount
	}
	seconds := policy.RemoveAfterMissingSeconds
	if seconds <= 0 {
		seconds = defaultRemoveAfterMissingSeconds
	}
	return count, time.Duration(seconds) * time.Second
}

// rdsDeletingCurrentReaders returns only published members that fresh RDS
// metadata says are leaving. RDS Success includes a fresh status.rds cache;
// stale, failed, or skipped metadata never takes this immediate path.
func rdsDeletingCurrentReaders(s observe.Snapshot, current map[string]string) map[string]bool {
	deleting := map[string]bool{}
	for name := range current {
		if rdsInstanceDeleting(s, name) {
			deleting[name] = true
		}
	}
	return deleting
}

func rdsInstanceDeleting(s observe.Snapshot, name string) bool {
	if s.RDS.Outcome != observe.RDSOutcomeSuccess {
		return false
	}
	instance, ok := s.RDS.Instances[name]
	return ok && rdsInstanceLeaving(instance.Status)
}

func failoverDeletingOldWriter(failover WriterVerdict, name string) bool {
	return failover.WindowOpen && failover.OldWriterDeleting && name == failover.OldWriter
}

// readerAdmissionAllowed is the reader machine's one pure admission
// predicate. Prefer is deliberate: unavailable RDS metadata never blocks a
// healthy reader admission. A future zone/tag Require policy belongs here;
// observe only obtains the metadata fact.
func readerAdmissionAllowed(s observe.Snapshot, name string, failover WriterVerdict, health HealthVerdict) bool {
	if rdsInstanceDeleting(s, name) {
		return false
	}
	// Transient blue/green clone names (`*-green-xxxxxx`) appear in discovery
	// mid-switchover. Blue/green owns their deliberate coordinates.
	if greenClonePattern.MatchString(name) && !greenCloneAdmissionAllowed(s, name) {
		return false
	}
	// The open failover window owns its old writer's return, so the general
	// reader machine must not race the window's combined edit.
	if failover.WindowOpen && name == failover.OldWriter {
		return false
	}
	return readerConfirmed(s, name, health)
}

// greenCloneAdmissionAllowed prevents a transient or historical target name
// from becoming canonical reader state. RDS supplies identity inventory only;
// live SQL and monitor evidence still decide reader role and health.
func greenCloneAdmissionAllowed(s observe.Snapshot, name string) bool {
	if s.Resource == nil || s.Resource.Status.BlueGreen.Source != "" || s.RDS.Outcome != observe.RDSOutcomeSuccess {
		return false
	}
	instance, ok := s.RDS.Instances[name]
	return ok && instance.Endpoint != "" && !rdsInstanceLeaving(instance.Status)
}

// readerMembershipEvents reports the reader list edits this pass decided —
// one event per direction, only when membership actually changed.
// Emitted only when the reader payload publishes, so the log always describes
// an edit that went to the wire.
func readerMembershipEvents(verdict ReaderVerdict) []logging.Event {
	var events []logging.Event
	if len(verdict.Added) > 0 {
		events = append(events, logging.Event{
			Source:  logging.SourceReaders,
			Summary: string(verdict.Phase) + ": readers added",
			Detail:  "Monitor-confirmed readers joined the published list.",
			Attrs:   []any{"readers", strings.Join(verdict.Added, ",")},
		})
	}
	if len(verdict.Removed) > 0 {
		events = append(events, logging.Event{
			Source:  logging.SourceReaders,
			Summary: string(verdict.Phase) + ": readers removed",
			Detail:  "Readers left the published list after their removal gates were met.",
			Attrs:   []any{"readers", strings.Join(verdict.Removed, ",")},
		})
	}
	return events
}

// readerAdmissionEvents records the result of the one bounded immediate metadata
// observation only when that reader was actually selected for publication.
// A request event would be duplicate noise because request and result occur in
// the same pass; Dispatch identifies the immediate path on the result instead.
func readerAdmissionEvents(s observe.Snapshot, verdict ReaderVerdict) []logging.Event {
	if len(verdict.Added) == 0 || !s.RDS.ReaderAdmission {
		return nil
	}
	attrs := []any{
		"dispatch", "reader-admission-immediate",
		"outcome", s.RDS.Outcome,
		"fromCache", s.RDS.FromCache,
		"readers", strings.Join(verdict.Added, ","),
	}
	if s.RDS.Outcome == observe.RDSOutcomeSuccess && !s.RDS.FromCache {
		return []logging.Event{{
			Source:  logging.SourceReaders,
			Summary: "admission metadata refreshed",
			Detail:  "A bounded RDS observation completed before the healthy reader was admitted.",
			Attrs:   attrs,
		}}
	}
	if s.RDS.Outcome == observe.RDSOutcomeSuccess {
		return []logging.Event{{
			Source:  logging.SourceReaders,
			Summary: "admission used fresh metadata",
			Detail:  "A Fresh durable RDS observation was available before the healthy reader was admitted.",
			Attrs:   attrs,
		}}
	}
	return []logging.Event{{
		Source:  logging.SourceReaders,
		Summary: "admitted with RDS metadata unavailable",
		Detail:  "Prefer admitted the healthy reader after its bounded RDS observation produced no fresh metadata.",
		Attrs:   attrs,
	}}
}

// immediateReaderRemoval identifies facts that remain decisive even when
// discovery/RDS cannot produce a proceedable topology. It never treats a
// missing raw check as a failure: only a fresh thresholded health verdict or
// an explicit RDS deleting record belongs here.
func immediateReaderRemoval(s observe.Snapshot, current map[string]string, deleting map[string]bool, failover WriterVerdict, health HealthVerdict) map[string]bool {
	removed := make(map[string]bool, len(deleting))
	for name := range deleting {
		removed[name] = true
	}
	for name := range current {
		if !(failover.WindowOpen && name == failover.NewWriter) && health.Unhealthy(s, name) {
			removed[name] = true
		}
	}
	return removed
}

// withoutRemovedReaders builds immediate-removal membership without mutating
// the published baseline. It is used on non-proceedable evidence too, where
// normal discovery-missing counters must stay frozen.
func withoutRemovedReaders(current map[string]string, removedByName map[string]bool) (map[string]string, []string) {
	next := make(map[string]string, len(current))
	removed := make([]string, 0, len(removedByName))
	for name, host := range current {
		if removedByName[name] {
			removed = append(removed, name)
			continue
		}
		next[name] = host
	}
	sort.Strings(removed)
	return next, removed
}

func firstMissingAt(prior v1alpha1.StreaksStatus, name string, now time.Time) metav1.Time {
	if since, ok := prior.ReaderMissingSince[name]; ok && !since.Time.IsZero() {
		return since
	}
	return metav1.NewTime(now)
}

func missingLongEnough(since metav1.Time, now time.Time, required time.Duration) bool {
	return !since.Time.IsZero() && !now.Before(since.Time) && now.Sub(since.Time) >= required
}

// sortedHosts flattens a name->host map ordered by instance name — the
// deterministic order both the reader machine and the failover window's
// combined edit publish in.
func sortedHosts(byName map[string]string) []string {
	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)
	hosts := make([]string, 0, len(byName))
	for _, name := range names {
		hosts = append(hosts, byName[name])
	}
	return hosts
}

// readerTargetFromHosts wraps a final host list as the reader target,
// falling back to the writer when the list is empty. The fallback is
// always on: an empty reader list with a known writer must
// route reads at the writer, never at nothing.
func readerTargetFromHosts(s observe.Snapshot, hosts []string, writer RoleTarget) RoleTarget {
	if len(hosts) == 0 {
		if !writer.Publish {
			return RoleTarget{}
		}
		hosts = append(hosts, writer.Desired.BackendHosts...)
	}
	return RoleTarget{
		Publish: true,
		Desired: desiredForRole(s, contract.RoleReader, hosts, contract.ApplyModeReload),
	}
}

// readerFallbackStatus projects only the ordinary reader machine's fallback.
// A failover window deliberately retains its promoted writer in the reader
// list, and a blue/green jump can use its green writer when no green reader
// exists; neither is the normal reader-to-writer fallback described by
// FallbackStatus. The selected role targets are facts from this Decide pass,
// so this helper never re-runs membership or topology judgment.
func readerFallbackStatus(s observe.Snapshot, reader, writer RoleTarget, failover WriterVerdict, blueGreen BlueGreenVerdict) v1alpha1.FallbackStatus {
	if failover.WindowOpen || blueGreen.OwnsReader {
		return v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackInactive}
	}

	writerHost := ""
	if writer.Publish && len(writer.Desired.BackendHosts) == 1 {
		writerHost = writer.Desired.BackendHosts[0]
	}
	if writerHost == "" {
		writerHost = publishedWriterHost(s)
	}
	if writerHost == "" {
		return v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackInactive}
	}

	targetHasWriter := false
	for _, host := range reader.Desired.BackendHosts {
		if host == writerHost {
			targetHasWriter = true
			break
		}
	}
	publishedHasWriter := false
	for _, host := range s.Published.Reader.Desired.BackendHosts {
		if host == writerHost {
			publishedHasWriter = true
			break
		}
	}
	targetFallback := reader.Publish && len(reader.Desired.BackendHosts) == 1 && targetHasWriter
	publishedFallback := s.Published.Reader.Exists && len(s.Published.Reader.Desired.BackendHosts) == 1 && publishedHasWriter

	status := v1alpha1.FallbackStatus{}
	switch {
	case targetFallback && !publishedFallback:
		status.Phase = v1alpha1.FallbackEntering
	case targetFallback:
		status.Phase = v1alpha1.FallbackActive
	case publishedHasWriter && reader.Publish && !targetHasWriter:
		status.Phase = v1alpha1.FallbackExiting
	case publishedHasWriter:
		status.Phase = v1alpha1.FallbackActive
	default:
		status.Phase = v1alpha1.FallbackInactive
	}
	if status.Phase != v1alpha1.FallbackInactive {
		status.TargetWriter = instanceNameOf(writerHost)
	}
	return status
}

// readerConfirmed is the add safety check: durable health reached Healthy and
// this monitor pass saw the candidate reachable and read-only (or in recovery
// — an Aurora reader reports both). Without a current monitor pass nothing
// joins; adds can wait.
func readerConfirmed(s observe.Snapshot, name string, health HealthVerdict) bool {
	if !s.Monitor.Ran {
		return false
	}
	check, ok := s.Monitor.Hosts[name]
	return health.Healthy(s, name) && ok && check.Reachable && (check.ReadOnly || check.InRecovery)
}

func evidenceHosts(s observe.Snapshot, names []string) []string {
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	hosts := make([]string, 0, len(sorted))
	for _, name := range sorted {
		if endpoint, ok := endpointOf(s, name); ok {
			hosts = append(hosts, endpoint)
		}
	}
	return hosts
}

// instanceNameOf maps a published endpoint back to its instance name —
// the first DNS label. Aurora instance endpoints are always
// <instance-name>.<domain>.
func instanceNameOf(host string) string {
	if i := strings.IndexByte(host, '.'); i > 0 {
		return host[:i]
	}
	return host
}

func emptyAsNil(m map[string]int32) map[string]int32 {
	if len(m) == 0 {
		return nil
	}
	return m
}

func emptyTimeAsNil(m map[string]metav1.Time) map[string]metav1.Time {
	if len(m) == 0 {
		return nil
	}
	return m
}

func earliestMissingSince(missing map[string]metav1.Time) time.Time {
	var earliest time.Time
	for _, since := range missing {
		if since.Time.IsZero() || (!earliest.IsZero() && !since.Time.Before(earliest)) {
			continue
		}
		earliest = since.Time
	}
	return earliest
}

func fallbackTransitionReason(phase v1alpha1.FallbackPhase) string {
	switch phase {
	case v1alpha1.FallbackEntering:
		return "reader fallback is entering"
	case v1alpha1.FallbackActive:
		return "reader fallback routes to the writer"
	case v1alpha1.FallbackExiting:
		return "reader fallback is exiting"
	default:
		return "reader fallback is active"
	}
}

func readerSetTransitionReason(phase v1alpha1.ReaderSetPhase) string {
	switch phase {
	case v1alpha1.ReaderSetVerifying:
		return "reader removal debounce is in progress"
	case v1alpha1.ReaderSetPublishing:
		return "reader backend list is publishing"
	case v1alpha1.ReaderSetActive:
		return "reader backend list changed"
	case v1alpha1.ReaderSetRemoved:
		return "reader backend was removed"
	default:
		return "reader set transition is active"
	}
}
