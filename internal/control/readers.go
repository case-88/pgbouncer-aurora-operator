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

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Default thresholds (spec.topologyPolicy overrides them).
const (
	defaultReaderAddThreshold    = 2
	defaultReaderRemoveThreshold = 3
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
// it, the pass counts:
//   - joining: an evidence reader not yet in the list, confirmed
//     reachable and read-only by the monitor, joins after the add
//     threshold of consecutive passes;
//   - missing: a listed reader that is gone from evidence or directly
//     unreachable leaves after the remove threshold — PgBouncer cannot
//     skip a dead host on its own, so removal never waits on retention.
//
// A reader present and reachable resets its counters. With nothing
// published yet, the evidence list bootstraps immediately (thresholds
// exist to debounce changes, not to delay the first list).
func DecideReaders(s observe.Snapshot, evidence EvidenceVerdict, writer RoleTarget, failover WriterVerdict) ReaderVerdict {
	verdict := ReaderVerdict{Phase: ReaderSetStable}

	// Gate: only Confirmed/Probable evidence may move desired state.
	// On Conflict/Unknown the pass returns no target (apply publishes
	// nothing, the last known good stays on the wire) AND the counters
	// come back untouched — a pass that cannot tell what the topology is
	// has no business claiming a reader went missing. Counting here would
	// let one flaky discovery outage walk readers toward removal.
	if !proceedable(evidence) {
		verdict.Streaks = s.Resource.Status.Topology.Streaks
		return verdict
	}

	evidenceSet := map[string]bool{}
	for _, name := range evidence.Readers {
		evidenceSet[name] = true
	}
	// prior is last pass's counters, read back from status — the one
	// durable exception (plan 4.4): a counter is a fact about how many
	// consecutive passes agreed, so a restart must not reset it.
	prior := s.Resource.Status.Topology.Streaks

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
			if readerConfirmed(s, name) {
				confirmed = append(confirmed, name)
			}
		}
		verdict.Target = readerTargetFromHosts(s, evidenceHosts(s, confirmed), writer)
		verdict.Phase = ReaderSetPublishing
		return verdict
	}

	// The membership baseline is the PUBLISHED payload, not status and
	// not memory: it is what PgBouncer actually routes to right now, it
	// survives restarts, and diffing against it makes this whole pass
	// idempotent (same facts -> same diff -> same list -> no republish).
	// Names are recovered from the endpoints' first DNS label.
	current := map[string]string{} // name -> published endpoint
	for _, host := range s.Published.Reader.Desired.BackendHosts {
		current[instanceNameOf(host)] = host
	}

	addThreshold := thresholdOr(s.Resource.Spec.TopologyPolicy.ReaderAddThreshold, defaultReaderAddThreshold)
	removeThreshold := thresholdOr(s.Resource.Spec.TopologyPolicy.ReaderRemoveThreshold, defaultReaderRemoveThreshold)

	// The next counters are rebuilt from scratch every pass: a name only
	// carries a count while its condition is CURRENTLY true, so anything
	// that recovered (reappeared, became reachable) resets to zero by
	// simply not being counted again. No explicit reset code needed.
	joining := map[string]int32{}
	missing := map[string]int32{}

	// Joining side. A candidate must clear two bars before it even
	// counts: (1) evidence lists it as a reader, and (2) the monitor saw
	// it reachable AND read-only this pass. The second bar is why a
	// candidate cannot ride in on topology alone — PgBouncer would start
	// opening connections to it the moment it lands in the list, so an
	// unverified host in the list is an outage we created ourselves.
	// A writable "reader" is deliberately excluded too: that is a writer
	// identity question and belongs to the failover scenario.
	for _, name := range evidence.Readers {
		if _, listed := current[name]; listed {
			continue
		}
		// Transient blue/green clone names (`*-green-xxxxxx`) appear in
		// discovery for a moment mid-switchover. They are never reader
		// candidates — the blue/green scenario jumps to green coordinates
		// deliberately; letting one ride in as an add would route reads at
		// it before the switch (plan 7.3/7.6). Regex-based, so it holds
		// even when the RDS pair view is unavailable.
		if greenClonePattern.MatchString(name) {
			continue
		}
		// The open failover window owns its old writer's return (it joins
		// the moment it answers healthy, no threshold) — counting it here
		// would race the window's own combined edit.
		if failover.WindowOpen && name == failover.OldWriter {
			continue
		}
		if !readerConfirmed(s, name) {
			continue
		}
		joining[name] = prior.ReaderJoining[name] + 1
	}

	// Missing side. Two different signals feed one counter (plan 7.4):
	// gone from the topology view, OR still listed by topology but
	// failing its direct check. The second matters most: PgBouncer never
	// skips an unreachable host in a comma list, so every pass a dead
	// host stays listed is real client pain. That is why removal runs on
	// a short threshold and never waits for any retention.
	for name := range current {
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
		}
	}

	// Build the next membership. Removal first, then joins, so a pass
	// that both removes the last old reader and admits a new one lands
	// as a single publish of the final list — never an intermediate
	// empty list.
	var added, removed []string
	next := map[string]string{}
	for name, host := range current {
		if missing[name] >= removeThreshold {
			removed = append(removed, name)
			// The counter's job is done; dropping it keeps a removed
			// name from being "pre-counted" if it ever comes back.
			delete(missing, name)
			continue
		}
		// Kept members keep their PUBLISHED endpoint string verbatim:
		// re-resolving names on every pass could flap the payload on a
		// transient endpoint-map hiccup and republish for nothing.
		next[name] = host
	}
	for name, count := range joining {
		if count >= addThreshold {
			if endpoint, ok := endpointOf(s, name); ok {
				next[name] = endpoint
				added = append(added, name)
				delete(joining, name)
			}
			// No endpoint resolvable yet: the streak stays, the join
			// simply waits for a pass that can name the host.
		}
	}

	// Deterministic order (sorted by instance name) so the same set can
	// never appear as a "changed" payload and trigger a republish.
	hosts := sortedHosts(next)
	sort.Strings(added)
	sort.Strings(removed)

	verdict.Target = readerTargetFromHosts(s, hosts, writer)
	// The advanced counters ride back on the verdict; Decide projects
	// them into status where the next pass (or the next process) reads
	// them as prior. WriterChange passes through untouched — it belongs
	// to the failover scenario.
	verdict.Streaks = v1alpha1.StreaksStatus{
		WriterChange:  prior.WriterChange,
		ReaderJoining: emptyAsNil(joining),
		ReaderMissing: emptyAsNil(missing),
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
	case len(joining) > 0 || len(missing) > 0:
		verdict.Phase = ReaderSetVerifying
	}
	return verdict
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
// falling back to the writer when the list is empty and fallback is on.
func readerTargetFromHosts(s observe.Snapshot, hosts []string, writer RoleTarget) RoleTarget {
	if len(hosts) == 0 {
		if !fallbackEnabled(s.Resource) || !writer.Publish {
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

func fallbackEnabled(cr *v1alpha1.PgBouncerAurora) bool {
	if cr.Spec.TopologyPolicy.ReaderFallbackToWriter == nil {
		return true
	}
	return *cr.Spec.TopologyPolicy.ReaderFallbackToWriter
}

func thresholdOr(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}

func emptyAsNil(m map[string]int32) map[string]int32 {
	if len(m) == 0 {
		return nil
	}
	return m
}
