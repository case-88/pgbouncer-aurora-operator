// CRD types: PgBouncerAurora spec and status. Status is a projection —
// every phase written here must be recomputable from durable facts.
package v1alpha1

// PgBouncerAuroraSpec is the desired state: discovery targets, the two
// PgBouncer roles (writer/reader), agent policy, and topology thresholds.
type PgBouncerAuroraSpec struct {
	// TODO: secrets, discovery, rds, monitor, agent, pgbouncer, services,
	// topologyPolicy — see the planning document, section 4.
}

// PgBouncerAuroraStatus is the observation-only projection: topology
// confidence, desired/applied per role, and transition states.
type PgBouncerAuroraStatus struct {
	// TODO: topology, desired, applied, transition, failover, blueGreen,
	// readerSet, fallback, conditions — see the planning document, section 4.
}
