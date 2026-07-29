// Package control decides. It is the only place policy lives.
//
// It exports exactly three things once implemented: Decide, Snapshot and
// Decision. Everything else stays unexported so that no other package can
// reach a scenario verdict directly.
//
// Nothing here reads the clock, the network, the filesystem or a Kubernetes
// or AWS client. Every non-deterministic value arrives as an argument, which
// is why Decide takes `now`. internal/guard fails the build if that slips.
//
// Boundary: docs/spec/boundaries.md
package control
