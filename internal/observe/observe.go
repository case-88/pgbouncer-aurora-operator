// The single assembly point for one reconcile pass's facts. Only this
// package builds Snapshot; control never receives hand-copied fields.
// Adding a Snapshot field and filling it here is one and the same batch.
package observe

import "time"

// Snapshot is everything one pass observed. Facts only — no judgment.
type Snapshot struct {
	Now time.Time
	// TODO: Discovery, Monitor, RDS, Workloads, Published, AgentAcks —
	// see the planning document, section 5.1.
}

// Observe collects every fact for one pass. Reads only; no writes.
func Observe() (Snapshot, error) {
	// TODO: sql -> monitor -> rds -> kube, each bounded by its own timeout.
	return Snapshot{}, nil
}
