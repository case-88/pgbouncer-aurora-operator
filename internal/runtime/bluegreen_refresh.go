package runtime

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// blueGreenRefreshGate suppresses duplicate urgent attempts for the same
// window phase while one is in flight or has already succeeded. A phase whose
// attempt completed WITHOUT success is released for one replacement attempt,
// so a transient worker failure does not forfeit the phase for the rest of
// the window. Retry pace stays bounded by actual worker completions.
type blueGreenRefreshGate struct {
	mu      sync.Mutex
	byScope map[string]blueGreenRefreshWindow
}

type blueGreenRefreshWindow struct {
	key      string
	phases   map[string]string
	attempts map[string]int
}

const blueGreenRefreshMaxAttempts = 3

// tryStart admits the attempt and records its requestID unless the same
// window phase already holds one. The held attempt is replaced only when
// attemptFailed reports that its request completed without success.
func (g *blueGreenRefreshGate) tryStart(scope, window, phase, requestID string, maxAttempts int, attemptFailed func(requestID string) bool) bool {
	if scope == "" || window == "" || phase == "" {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.byScope == nil {
		g.byScope = map[string]blueGreenRefreshWindow{}
	}
	entry := g.byScope[scope]
	if entry.key != window {
		entry = blueGreenRefreshWindow{key: window, phases: map[string]string{}, attempts: map[string]int{}}
	}
	if maxAttempts <= 0 {
		maxAttempts = blueGreenRefreshMaxAttempts
	}
	if entry.attempts[phase] >= maxAttempts {
		return false
	}
	if held, ok := entry.phases[phase]; ok {
		if attemptFailed == nil || !attemptFailed(held) {
			return false
		}
	}
	entry.phases[phase] = requestID
	entry.attempts[phase]++
	g.byScope[scope] = entry
	return true
}

func (g *blueGreenRefreshGate) release(scope, window, phase string) {
	if scope == "" || window == "" || phase == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	entry, ok := g.byScope[scope]
	if !ok || entry.key != window {
		return
	}
	delete(entry.phases, phase)
	if len(entry.phases) == 0 && len(entry.attempts) == 0 {
		delete(g.byScope, scope)
		return
	}
	g.byScope[scope] = entry
}

// cancel returns a queue-rejected attempt to the budget. A queue-full event is
// not a worker attempt and must not consume the window's retry limit.
func (g *blueGreenRefreshGate) cancel(scope, window, phase string) {
	if scope == "" || window == "" || phase == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	entry, ok := g.byScope[scope]
	if !ok || entry.key != window {
		return
	}
	delete(entry.phases, phase)
	if entry.attempts[phase] > 0 {
		entry.attempts[phase]--
	}
	if entry.attempts[phase] == 0 {
		delete(entry.attempts, phase)
	}
	if len(entry.phases) == 0 && len(entry.attempts) == 0 {
		delete(g.byScope, scope)
		return
	}
	g.byScope[scope] = entry
}

func (r *PgBouncerAuroraReconciler) requestBlueGreenRefresh(resource *v1alpha1.PgBouncerAurora, phase string, log logr.Logger) {
	if r.RDSMetadataRequests == nil || resource == nil {
		return
	}
	cluster := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	if cluster == "" {
		return
	}
	scope := cluster
	window := blueGreenRefreshWindowKey(resource)
	requestID := blueGreenRefreshRequestID(window, phase, time.Now())
	attemptFailed := func(heldRequestID string) bool {
		result, ok := r.MetadataCompletions.Attempt(heldRequestID)
		return ok && !result.Success
	}
	if !r.urgentBlueGreenRefreshGate.tryStart(scope, window, phase, requestID, blueGreenRefreshMaxAttempts, attemptFailed) {
		logging.Debug(log, logging.Event{
			Summary: "rds metadata refresh skipped",
			Detail:  "A high-priority refresh for the same window phase is in flight or already succeeded, so skipped the duplicate request",
			Attrs:   []any{"cluster", cluster, "phase", phase},
		})
		return
	}
	if !requestRDSMetadataRefreshForBlueGreenSwitch(r.RDSMetadataRequests, resource, r.BlueGreenCache, requestID, r.MetadataCompletions, log) {
		r.urgentBlueGreenRefreshGate.cancel(scope, window, phase)
	}
}

func blueGreenRefreshRequestID(window, phase string, now time.Time) string {
	return fmt.Sprintf("bluegreen-refresh|%s|%s|%d", window, phase, now.UnixNano())
}

func blueGreenRefreshWindowKey(resource *v1alpha1.PgBouncerAurora) string {
	started := "no-window"
	if resource != nil && resource.Status.BlueGreenWindow.StartedAt != nil {
		started = metadataGateTriggerTime(resource.Status.BlueGreenWindow.StartedAt.Time)
	}
	return fmt.Sprintf("%s|%s", started, strings.TrimSpace(resource.Spec.Discovery.ClusterName))
}
