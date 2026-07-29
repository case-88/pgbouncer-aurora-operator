// Package apply executes a Decision. It is the only writer of the CR and of
// the role ConfigMaps.
//
// It does not re-pick hosts, re-derive an apply mode or reorder anything. A
// Decision carries a desired end state, not a sequence: when order matters
// the scenario owes another step, not this package a sort.
//
// Boundary: docs/spec/boundaries.md
package apply
