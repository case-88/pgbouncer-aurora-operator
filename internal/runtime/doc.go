// Package runtime owns call order and process lifetime. It owns no policy.
//
// The tick is self-scheduling: it runs assemble, Decide, apply, then sleeps
// for the interval the Decision handed back. It does not know why that
// interval is 100ms rather than 1s.
//
// Every execution subject registered here must appear in the ledger in
// docs/runtime/concurrency.md. One that cannot fill the ledger's columns has
// no business existing.
//
// Boundary: docs/spec/boundaries.md
package runtime
