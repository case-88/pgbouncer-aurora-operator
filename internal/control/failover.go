// The failover scenario, readable top to bottom: writer-change signal,
// evidence checks, new writer selection, apply mode, the old writer's
// re-entry into the reader list, and ack-based completion.
//
// Phase 1 scope: the steady-state writer target only — proceedable
// evidence points the writer payload at the evidence writer as a plain
// reload. The failover state machine (Detected -> Verifying -> Switching
// with pause-kill-reload-resume -> Waiting -> Settled) grows in this
// file in Phase 3 and replaces the plain reload on a writer change.
package control

import (
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// DecideWriter evaluates the writer scenario for one pass and returns the
// writer role target. It owns its own entry conditions: Decide never
// pre-filters what this function sees.
func DecideWriter(s observe.Snapshot, evidence EvidenceVerdict) RoleTarget {
	if !proceedable(evidence) {
		// Conflict/Unknown: keep the last known good — publish nothing.
		return RoleTarget{}
	}
	host, ok := endpointOf(s, evidence.Writer)
	if !ok {
		return RoleTarget{}
	}
	return RoleTarget{
		Publish: true,
		Desired: contract.Desired{
			Role:         contract.RoleWriter,
			BackendHosts: []string{host},
			BackendPort:  backendPort(s),
			ApplyMode:    contract.ApplyModeReload,
			Settings:     mergedSettings(s.Resource, contract.RoleWriter),
			Database:     mergedDatabase(s.Resource, contract.RoleWriter),
		},
	}
}

// proceedable is the shared safety line: only Confirmed and Probable
// evidence may move desired state (plan section 7.1).
func proceedable(evidence EvidenceVerdict) bool {
	return evidence.Confidence == ConfidenceConfirmed || evidence.Confidence == ConfidenceProbable
}
