// Package agent runs inside the PgBouncer pod and performs side effects
// there: render config, drive the admin console, swap files, publish an ack.
//
// It knows only the contract. It cannot see observation or decision types,
// which is what keeps it from forming an opinion about topology. The operator
// says what the desired state is; the agent carries it out and reports back.
//
// Boundary: docs/spec/boundaries.md
package agent
