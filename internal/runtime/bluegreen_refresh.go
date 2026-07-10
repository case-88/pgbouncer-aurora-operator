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

// blueGreenRefreshGate suppresses only duplicate urgent attempts for the same
// window phase. It does not add a delay to the first request and resets when a
// new phase or window key is observed.
type blueGreenRefreshGate struct {
	mu      sync.Mutex
	byScope map[string]blueGreenRefreshWindow
}

type blueGreenRefreshWindow struct {
	key    string
	phases map[string]struct{}
}

func (g *blueGreenRefreshGate) tryStart(scope, window, phase string) bool {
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
		entry = blueGreenRefreshWindow{key: window, phases: map[string]struct{}{}}
	}
	if _, ok := entry.phases[phase]; ok {
		return false
	}
	entry.phases[phase] = struct{}{}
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
	if len(entry.phases) == 0 {
		delete(g.byScope, scope)
		return
	}
	g.byScope[scope] = entry
}

func (r *PgBouncerAuroraReconciler) requestBlueGreenHardRefresh(resource *v1alpha1.PgBouncerAurora, phase string, log logr.Logger) {
	if r.RDSMetadataRequests == nil || resource == nil {
		return
	}
	cluster := strings.TrimSpace(resource.Spec.Discovery.ClusterName)
	if cluster == "" {
		return
	}
	scope := cluster
	window := blueGreenRefreshWindowKey(resource)
	if !r.urgentBlueGreenRefreshGate.tryStart(scope, window, phase) {
		logging.Debug(log, logging.Event{
			Summary: "rds metadata hard refresh skipped",
			Detail:  "An urgent refresh was already requested for the same window phase, so skipped the duplicate request",
			Attrs:   []any{"cluster", cluster, "phase", phase},
		})
		return
	}
	if !requestRDSMetadataRefreshForBlueGreenSwitch(r.RDSMetadataRequests, resource, r.BlueGreenCache, log) {
		r.urgentBlueGreenRefreshGate.release(scope, window, phase)
	}
}

func blueGreenRefreshWindowKey(resource *v1alpha1.PgBouncerAurora) string {
	started := "no-window"
	if resource != nil && resource.Status.BlueGreenWindow.StartedAt != nil {
		started = resource.Status.BlueGreenWindow.StartedAt.Time.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("%s|%s", started, strings.TrimSpace(resource.Spec.Discovery.ClusterName))
}
