// Package observe collects facts. It never decides what they mean.
//
// It holds the per-source workers, the cache they write into, and the
// assembly step that copies that cache plus the CR into one Snapshot at the
// start of every control tick. Assembly has no cadence of its own; giving it
// one would make control wait for it.
//
// The Snapshot is a value copy, never a reference into the cache. Workers
// keep writing while control is deciding.
//
// Boundary: docs/spec/boundaries.md
package observe
