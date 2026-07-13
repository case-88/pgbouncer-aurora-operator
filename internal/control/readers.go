// The reader-set scenario: add, delete, and fallback for the single reader
// Deployment's backend host list. PgBouncer never skips an unavailable
// host on its own, so confirmed-unreachable removal outranks retention.
// Fallback points the reader backend at the writer when no reader remains.
//
// The whole flow lives here, top to bottom (invariant 10): entry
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

// Default normal-removal gate (spec.topologyPolicy overrides both values).
// Reader ADD has no threshold: a monitor-confirmed reader joins immediately —
// the monitor's healthy verdict IS the gate (plan §4.2/§7.3).
const (
	defaultRemoveAfterMissingCount   = 3
	defaultRemoveAfterMissingSeconds = 30
)

// ReaderVerdict is the reader scenario's complete outcome: the role
// target, the advanced streak counters to persist, and the add/remove
// progress for status.
type ReaderVerdict struct {
	Target  RoleTarget
	Streaks v1alpha1.StreaksStatus
	Phase   ReaderSetPhase
	Added   []string
	Removed []string
}

// DecideReaders evaluates the reader scenario for one pass.
//
// Membership baseline is the published reader payload (durable). Against
// it, the pass judges:
//   - joining: an evidence reader not yet in the list, confirmed
//     reachable and read-only by the monitor, joins IMMEDIATELY — the
//     monitor confirmation is the gate, not a pass count (plan §7.3);
//   - missing: a listed reader that is gone from evidence or directly
//     unreachable leaves only after both count and duration gates pass;
//     an RDS-confirmed deleting instance leaves immediately.
//
// A reader present and reachable resets its missing facts. With nothing
// published yet, the evidence list bootstraps immediately (the gates
// exists to debounce removals, not to delay the first list).
func DecideReaders(s observe.Snapshot, evidence EvidenceVerdict, writer RoleTarget, failover WriterVerdict) ReaderVerdict {
	verdict := ReaderVerdict{Phase: ReaderSetStable}
	// Prior streaks are durable facts. The first missing time is just as
	// material to the debounce as the count, so both survive a restart.
	prior := s.Resource.Status.Topology.Streaks
	// Membership is always based on the published payload: it is the reader
	// host list PgBouncer actually serves and survives an operator restart.
	current := map[string]string{} // name -> published endpoint
	if s.Published.Reader.Exists {
		for _, host := range s.Published.Reader.Desired.BackendHosts {
			current[instanceNameOf(host)] = host
		}
	}
	deleting := rdsDeletingCurrentReaders(s, current)

	// Gate: only Confirmed/Probable evidence may move desired state.
	// On Conflict/Unknown the pass returns no target (apply publishes
	// nothing, the last known good stays on the wire) AND the normal
	// debounce facts come back untouched — a pass that cannot tell what the
	// topology is has no business claiming a reader went missing. The one
	// exception is a fresh/cache RDS deleting fact: AWS has confirmed the
	// current member is leaving, so it can bypass the normal gate. If it was
	// the last reader and no safe writer fallback is available, keep the
	// last known-good payload instead of publishing an empty host list.
	if !proceedable(evidence) {
		if len(deleting) == 0 {
			verdict.Streaks = prior
			return verdict
		}
		next, removed := withoutDeletedReaders(current, deleting)
		target := readerTargetFromHosts(s, sortedHosts(next), writer)
		if !target.Publish {
			verdict.Streaks = prior
			return verdict
		}
		verdict.Target = target
		verdict.Streaks = streaksWithoutReaders(prior, deleting)
		verdict.Phase = ReaderSetRemoved
		verdict.Removed = removed
		return verdict
	}

	evidenceSet := map[string]bool{}
	for _, name := range evidence.Readers {
		evidenceSet[name] = true
	}
	// Bootstrap: nothing published yet, so there is no membership to
	// debounce against. The evidence list goes out as-is — thresholds
	// exist to slow membership CHANGES down, not to delay the first
	// list of a fresh CR by N passes.
	if !s.Published.Reader.Exists {
		// Even the first list requires monitor confirmation (codex P1-4):
		// publishing an unchecked host — e.g. an RDS-reported reader when
		// SQL discovery failed — routes reads at a server we never probed.
		// Unconfirmed candidates simply wait; the empty list falls back to
		// the writer until they are confirmed.
		confirmed := make([]string, 0, len(evidence.Readers))
		for _, name := range evidence.Readers {
			if readerAdmissionAllowed(s, name, failover) {
				confirmed = append(confirmed, name)
			}
		}
		verdict.Target = readerTargetFromHosts(s, evidenceHosts(s, confirmed), writer)
		verdict.Phase = ReaderSetPublishing
		return verdict
	}

	removeCount, removeAfter := readerRemovalPolicy(s.Resource.Spec.TopologyPolicy)

	// The missing counter is rebuilt from scratch every pass: a name only
	// carries a count while its condition is CURRENTLY true, so anything
	// that recovered (reappeared, became reachable) resets to zero by
	// simply not being counted again. No explicit reset code needed.
	joining := map[string]bool{}
	missing := map[string]int32{}
	missingSince := map[string]metav1.Time{}

	// Joining side. A candidate must clear two bars: (1) evidence lists
	// it as a reader, and (2) the monitor saw it reachable AND read-only
	// this pass. The second bar is the WHOLE gate — a confirmed reader
	// joins this same pass, no consecutive-pass count (plan §4.2/§7.3).
	// It is also why a candidate cannot ride in on topology alone —
	// PgBouncer would start opening connections to it the moment it lands
	// in the list, so an unverified host in the list is an outage we
	// created ourselves. A writable "reader" is deliberately excluded
	// too: that is a writer identity question and belongs to the
	// failover scenario.
	for _, name := range evidence.Readers {
		if _, listed := current[name]; listed {
			continue
		}
		if !readerAdmissionAllowed(s, name, failover) {
			continue
		}
		joining[name] = true
	}

	// Missing side. Two different signals feed one counter (plan 7.4):
	// gone from the topology view, OR still listed by topology but
	// failing its direct check. The second matters most: PgBouncer never
	// skips an unreachable host in a comma list, so every pass a dead
	// host stays listed is real client pain. That is why removal runs on
	// a short threshold and never waits for any retention.
	for name := range current {
		// A fresh/cache RDS deleting fact is definitive enough to bypass the
		// normal count+duration gate, including during a failover window.
		if deleting[name] {
			continue
		}
		// The promoted new writer STAYS in the list while the failover
		// window runs (plan 7.2): it is gone from the evidence readers by
		// definition (it is the writer now), but reads must keep flowing
		// to it until the old writer's return swaps it out — or until the
		// window expires and this counter resumes.
		if failover.WindowOpen && name == failover.NewWriter {
			continue
		}
		gone := !evidenceSet[name]
		unreachable := false
		if check, ok := s.Monitor.Hosts[name]; s.Monitor.Ran && ok {
			unreachable = !check.Reachable
		}
		if gone || unreachable {
			missing[name] = prior.ReaderMissing[name] + 1
			missingSince[name] = firstMissingAt(prior, name, s.Now)
		}
	}

	// Build the next membership. Removal first, then joins, so a pass
	// that both removes the last old reader and admits a new one lands
	// as a single publish of the final list — never an intermediate
	// empty list.
	var added, removed []string
	next := map[string]string{}
	for name, host := range current {
		if deleting[name] || (missing[name] >= removeCount && missingLongEnough(missingSince[name], s.Now, removeAfter)) {
			removed = append(removed, name)
			// The debounce facts' job is done; dropping them keeps a removed
			// name from being pre-counted if it ever comes back.
			delete(missing, name)
			delete(missingSince, name)
			continue
		}
		// Kept members keep their PUBLISHED endpoint string verbatim:
		// re-resolving names on every pass could flap the payload on a
		// transient endpoint-map hiccup and republish for nothing.
		next[name] = host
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
	// The advanced counter rides back on the verdict; Decide projects it
	// into status where the next pass (or the next process) reads it as
	// prior.
	verdict.Streaks = v1alpha1.StreaksStatus{
		ReaderMissing:      emptyAsNil(missing),
		ReaderMissingSince: emptyTimeAsNil(missingSince),
	}
	verdict.Added = added
	verdict.Removed = removed
	// The phase is display only (plan 1.5): recomputed here every pass,
	// never read back as an input.
	switch {
	case len(removed) > 0:
		verdict.Phase = ReaderSetRemoved
	case len(added) > 0:
		verdict.Phase = ReaderSetActive
	case len(missing) > 0:
		verdict.Phase = ReaderSetVerifying
	}
	return verdict
}

// readerRemovalPolicy returns the two normal-removal gates. Zero values are
// defaults, so an older CR without the new fields keeps the safe
// three-pass/30-second behavior.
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

// readerAdmissionAllowed is the reader machine's one pure admission
// predicate. Prefer is deliberate: unavailable RDS metadata never blocks a
// healthy reader admission. A future zone/tag Require policy belongs here;
// observe only obtains the metadata fact.
func readerAdmissionAllowed(s observe.Snapshot, name string, failover WriterVerdict) bool {
	if rdsInstanceDeleting(s, name) {
		return false
	}
	// Transient blue/green clone names (`*-green-xxxxxx`) appear in discovery
	// mid-switchover. Blue/green owns their deliberate coordinates.
	if greenClonePattern.MatchString(name) {
		return false
	}
	// The open failover window owns its old writer's return, so the general
	// reader machine must not race the window's combined edit.
	if failover.WindowOpen && name == failover.OldWriter {
		return false
	}
	return readerConfirmed(s, name)
}

// readerAdmissionEvents records the result of the one bounded urgent metadata
// observation only when that reader was actually selected for publication.
// A request event would be duplicate noise because request and result occur in
// the same pass; Dispatch identifies the urgent path on the result instead.
func readerAdmissionEvents(s observe.Snapshot, verdict ReaderVerdict) []logging.Event {
	if len(verdict.Added) == 0 || !s.RDS.ReaderAdmission {
		return nil
	}
	attrs := []any{
		"dispatch", "reader-admission-urgent",
		"outcome", s.RDS.Outcome,
		"fromCache", s.RDS.FromCache,
		"readers", strings.Join(verdict.Added, ","),
	}
	if s.RDS.Outcome == observe.RDSOutcomeSuccess && !s.RDS.FromCache {
		return []logging.Event{{
			Summary: "reader admission metadata refreshed",
			Detail:  "A bounded RDS observation completed before the healthy reader was admitted.",
			Attrs:   attrs,
		}}
	}
	if s.RDS.Outcome == observe.RDSOutcomeSuccess {
		return []logging.Event{{
			Summary: "reader admission used fresh metadata",
			Detail:  "A Fresh durable RDS observation was available before the healthy reader was admitted.",
			Attrs:   attrs,
		}}
	}
	return []logging.Event{{
		Summary: "reader admitted with RDS metadata unavailable",
		Detail:  "Prefer admitted the healthy reader after its bounded RDS observation produced no fresh metadata.",
		Attrs:   attrs,
	}}
}

// withoutDeletedReaders builds immediate-deletion membership without
// mutating the published baseline. It is used on non-proceedable evidence
// too, where normal missing counters must stay frozen.
func withoutDeletedReaders(current map[string]string, deleting map[string]bool) (map[string]string, []string) {
	next := make(map[string]string, len(current))
	removed := make([]string, 0, len(deleting))
	for name, host := range current {
		if deleting[name] {
			removed = append(removed, name)
			continue
		}
		next[name] = host
	}
	sort.Strings(removed)
	return next, removed
}

// streaksWithoutReaders removes only the members definitely leaving while
// preserving every other normal debounce fact during an untrusted pass.
func streaksWithoutReaders(prior v1alpha1.StreaksStatus, deleting map[string]bool) v1alpha1.StreaksStatus {
	missing := map[string]int32{}
	for name, count := range prior.ReaderMissing {
		if !deleting[name] {
			missing[name] = count
		}
	}
	missingSince := map[string]metav1.Time{}
	for name, since := range prior.ReaderMissingSince {
		if !deleting[name] {
			missingSince[name] = since
		}
	}
	return v1alpha1.StreaksStatus{
		ReaderMissing:      emptyAsNil(missing),
		ReaderMissingSince: emptyTimeAsNil(missingSince),
	}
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
// always on (plan §4.2): an empty reader list with a known writer must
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
		Desired: contract.Desired{
			Role:         contract.RoleReader,
			BackendHosts: hosts,
			BackendPort:  backendPort(s),
			ApplyMode:    contract.ApplyModeReload,
			Settings:     mergedSettings(s.Resource, contract.RoleReader),
			Database:     mergedDatabase(s.Resource, contract.RoleReader),
		},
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

	targetFallback := reader.Publish && len(reader.Desired.BackendHosts) == 1 && reader.Desired.BackendHosts[0] == writerHost
	publishedFallback := s.Published.Reader.Exists && len(s.Published.Reader.Desired.BackendHosts) == 1 && s.Published.Reader.Desired.BackendHosts[0] == writerHost

	status := v1alpha1.FallbackStatus{}
	switch {
	case targetFallback && !publishedFallback:
		status.Phase = v1alpha1.FallbackEntering
	case targetFallback:
		status.Phase = v1alpha1.FallbackActive
	case publishedFallback && reader.Publish:
		status.Phase = v1alpha1.FallbackExiting
	case publishedFallback:
		status.Phase = v1alpha1.FallbackActive
	default:
		status.Phase = v1alpha1.FallbackInactive
	}
	if status.Phase != v1alpha1.FallbackInactive {
		status.TargetWriter = instanceNameOf(writerHost)
	}
	return status
}

// readerConfirmed is the add safety check: the monitor saw the candidate
// reachable and read-only (or in recovery — an Aurora reader reports
// both). Without a monitor pass nothing joins; adds can wait.
func readerConfirmed(s observe.Snapshot, name string) bool {
	if !s.Monitor.Ran {
		return false
	}
	check, ok := s.Monitor.Hosts[name]
	return ok && check.Reachable && (check.ReadOnly || check.InRecovery)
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
