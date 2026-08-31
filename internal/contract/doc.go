// Package contract is the wire schema between operator and agent: desired
// state going out, ack coming back.
//
// Both sides depend on it and it depends on neither. Its shape is pinned by a
// golden fixture rather than by prose, because a wire format that drifts
// silently is worse than one that never existed.
//
// Boundary: .docs/agent-contract.md
package contract
