// The reader-set scenario: add, delete, and fallback for the single reader
// Deployment's backend host list. PgBouncer never skips an unavailable
// host on its own, so confirmed-unreachable removal outranks retention.
// Fallback points the reader backend at the writer when no reader remains.
//
// Phase 1 scope: the steady-state reader list (evidence readers in name
// order) plus the writer fallback. The add/delete state machines with
// their streaks and thresholds grow in this file in Phase 2.
package control

import (
	"sort"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// DecideReaders evaluates the reader scenario for one pass and returns
// the reader role target. The writer target is an input fact for the
// fallback (never recomputed here).
func DecideReaders(s observe.Snapshot, evidence EvidenceVerdict, writer RoleTarget) RoleTarget {
	if !proceedable(evidence) {
		return RoleTarget{}
	}
	names := append([]string(nil), evidence.Readers...)
	sort.Strings(names)
	hosts := make([]string, 0, len(names))
	for _, name := range names {
		if endpoint, ok := endpointOf(s, name); ok {
			hosts = append(hosts, endpoint)
		}
	}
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

func fallbackEnabled(cr *v1alpha1.PgBouncerAurora) bool {
	if cr.Spec.TopologyPolicy.ReaderFallbackToWriter == nil {
		return true
	}
	return *cr.Spec.TopologyPolicy.ReaderFallbackToWriter
}
