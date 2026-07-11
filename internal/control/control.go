// The single decision entrypoint and the only place scenario priority
// lives. Decide takes one Snapshot and returns one complete Decision;
// scenario files never read or override each other's results.
//
// Priority: blue/green confirmed > failover > reader fallback >
// reader delete > reader add > steady state. A lower-priority scenario is
// not lost — it is recomputed from the same facts once the higher one ends.
package control

import "github.com/case-88/pgbouncer-aurora-operator/internal/observe"

// Decision is the complete verdict of one pass: role targets, transition
// states, apply modes, ordered actions, and the status projection. apply
// and runtime execute it without recomputing any of it.
type Decision struct {
	// TODO: Evidence, Writer, Reader, Failover, BlueGreen, ReaderSet,
	// Fallback, Upgrade, Status, RequeueAfter — planning document 5.2.
}

// Decide is pure: no clients, no clock reads, no side effects.
func Decide(snapshot observe.Snapshot) Decision {
	// TODO: evidence -> scenario verdicts -> priority merge.
	_ = snapshot
	return Decision{}
}
