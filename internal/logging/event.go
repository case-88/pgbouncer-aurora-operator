package logging

import "github.com/go-logr/logr"

// Event is the operator's one log shape: call sites fill it and emit it, they
// never assemble log strings themselves. Summary is a short stable-verb sentence
// (initiated/completed/switched/converged/added/removed/skipped/held/failed) with
// no data interpolated; Detail is an operator-facing explanation of what happened
// and, when useful, why; Attrs are the key-value numbers and identifiers
// (duration, generation, hosts, counts). ts/level/source/cr come from the logger,
// not the Event.
//
// The encoders render one meaning in two formats: Summary as the message, Detail
// as "— <detail>" right after it (text) or a "detail" field (json), and Attrs as
// trailing fields.
type Event struct {
	Summary string
	Detail  string
	Attrs   []any
	Err     error
}

// Info emits e at INFO, for a meaningful state change or event.
func Info(log logr.Logger, e Event) { log.Info(e.Summary, e.fields()...) }

// Debug emits e at V(1), for repetition, no-change, cache hits, or detailed
// diagnostics that stay quiet unless --zap-devel is set.
func Debug(log logr.Logger, e Event) { log.V(1).Info(e.Summary, e.fields()...) }

// Error emits e at ERROR with its Err attached.
func Error(log logr.Logger, e Event) { log.Error(e.Err, e.Summary, e.fields()...) }

// fields renders Detail (when set) and Attrs as logr key-values. Detail rides a
// well-known "detail" key that both encoders special-case; Attrs follow verbatim.
func (e Event) fields() []any {
	if e.Detail == "" {
		return e.Attrs
	}
	fields := make([]any, 0, 2+len(e.Attrs))
	fields = append(fields, "detail", e.Detail)
	return append(fields, e.Attrs...)
}
