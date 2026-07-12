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
	Phase   string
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
func DecideReaders(s observe.Snapshot, evidence EvidenceVerdict, writer RoleTarget) ReaderVerdict {
	verdict := ReaderVerdict{Phase: "Stable"}
	if !proceedable(evidence) {
		// Keep the last known good; the counters do not advance on
		// untrusted passes (a conflict is not a missing reader).
		verdict.Streaks = s.Resource.Status.Topology.Streaks
		return verdict
	}

	evidenceSet := map[string]bool{}
	for _, name := range evidence.Readers {
		evidenceSet[name] = true
	}
	prior := s.Resource.Status.Topology.Streaks

	// Bootstrap: nothing published yet — take the evidence list as-is.
	if !s.Published.Reader.Exists {
		verdict.Target = readerTargetFromHosts(s, evidenceHosts(s, evidence.Readers), writer)
		verdict.Phase = "Publishing"
		return verdict
	}

	current := map[string]string{} // name -> published endpoint
	for _, host := range s.Published.Reader.Desired.BackendHosts {
		current[instanceNameOf(host)] = host
	}

	addThreshold := thresholdOr(s.Resource.Spec.TopologyPolicy.ReaderAddThreshold, defaultReaderAddThreshold)
	removeThreshold := thresholdOr(s.Resource.Spec.TopologyPolicy.ReaderRemoveThreshold, defaultReaderRemoveThreshold)

	joining := map[string]int32{}
	missing := map[string]int32{}

	// Candidates: evidence readers not in the current list, confirmed by
	// the monitor (reachable and read-only — a writable "reader" is the
	// failover scenario's business, never a silent reader add).
	for _, name := range evidence.Readers {
		if _, listed := current[name]; listed {
			continue
		}
		if !readerConfirmed(s, name) {
			continue
		}
		joining[name] = prior.ReaderJoining[name] + 1
	}

	// Missing: listed readers gone from evidence or directly unreachable.
	for name := range current {
		gone := !evidenceSet[name]
		unreachable := false
		if check, ok := s.Monitor.Hosts[name]; s.Monitor.Ran && ok {
			unreachable = !check.Reachable
		}
		if gone || unreachable {
			missing[name] = prior.ReaderMissing[name] + 1
		}
	}

	var added, removed []string
	next := map[string]string{}
	for name, host := range current {
		if missing[name] >= removeThreshold {
			removed = append(removed, name)
			delete(missing, name)
			continue
		}
		next[name] = host
	}
	for name, count := range joining {
		if count >= addThreshold {
			if endpoint, ok := endpointOf(s, name); ok {
				next[name] = endpoint
				added = append(added, name)
				delete(joining, name)
			}
		}
	}

	hosts := make([]string, 0, len(next))
	names := make([]string, 0, len(next))
	for name := range next {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		hosts = append(hosts, next[name])
	}
	sort.Strings(added)
	sort.Strings(removed)

	verdict.Target = readerTargetFromHosts(s, hosts, writer)
	verdict.Streaks = v1alpha1.StreaksStatus{
		WriterChange:  prior.WriterChange,
		ReaderJoining: emptyAsNil(joining),
		ReaderMissing: emptyAsNil(missing),
	}
	verdict.Added = added
	verdict.Removed = removed
	switch {
	case len(removed) > 0:
		verdict.Phase = "Removed"
	case len(added) > 0:
		verdict.Phase = "Active"
	case len(joining) > 0 || len(missing) > 0:
		verdict.Phase = "Verifying"
	}
	return verdict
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
