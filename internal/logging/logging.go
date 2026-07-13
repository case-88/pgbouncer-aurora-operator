// Package logging owns the one structured event contract shared by operator
// layers. Control constructs facts only; runtime invokes Emit after apply has
// succeeded, so logs describe committed work rather than a speculative plan.
package logging

import "github.com/go-logr/logr"

// Event is a log-on-change record. Summary is a stable short action, Detail
// explains the observed fact, Attrs carries structured values, and Err marks
// an error-level event. Debug routes the event to verbosity 1 — the dense
// issue-tracing trail that may repeat every pass, unlike INFO which fires
// only when state changes. The type deliberately has no Kubernetes
// dependency.
type Event struct {
	Summary string
	Detail  string
	Attrs   []any
	Err     error
	Debug   bool
}

// Emit writes events through the caller's configured structured logger. It is
// generic execution plumbing: control decides which events exist, while a
// runtime or agent caller emits only after its corresponding work succeeds.
func Emit(logger logr.Logger, events []Event) {
	for _, event := range events {
		attrs := make([]any, 0, len(event.Attrs)+2)
		if event.Detail != "" {
			attrs = append(attrs, "detail", event.Detail)
		}
		attrs = append(attrs, event.Attrs...)
		if event.Err != nil {
			logger.Error(event.Err, event.Summary, attrs...)
			continue
		}
		if event.Debug {
			logger.V(1).Info(event.Summary, attrs...)
			continue
		}
		logger.Info(event.Summary, attrs...)
	}
}
