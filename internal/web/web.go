// Package web serves a read-only view over the durable CR status. It never
// reads workloads, calls Aurora, or reconstructs a control decision.
package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

const (
	// StatusPath is the human-readable status page on the metrics listener.
	StatusPath = "/status"
	// StatusJSONPath is the machine-readable snapshot consumed by StatusPath.
	StatusJSONPath = "/status.json"

	// DefaultRefreshInterval keeps the page current without competing with the
	// controller's watches. The only Kubernetes read is one CR list per tick.
	DefaultRefreshInterval = 5 * time.Second
)

// Options configures the read-only status snapshotter.
type Options struct {
	Reader          client.Reader
	WatchNames      []string
	RefreshInterval time.Duration
	Now             func() time.Time
}

// Server is a manager runnable and the HTTP handler source. It runs on every
// manager Pod: serving an observed status snapshot does not require leadership.
type Server struct {
	reader          client.Reader
	allowedNames    map[string]struct{}
	refreshInterval time.Duration
	now             func() time.Time

	mu       sync.RWMutex
	snapshot Snapshot
}

// Snapshot is the complete payload returned by /status.json.
type Snapshot struct {
	GeneratedAt            time.Time        `json:"generatedAt"`
	RefreshedAt            time.Time        `json:"refreshedAt,omitempty"`
	RefreshIntervalSeconds int64            `json:"refreshIntervalSeconds"`
	Error                  string           `json:"error,omitempty"`
	Summary                Summary          `json:"summary"`
	Resources              []ResourceStatus `json:"resources"`
}

// Summary is presentation-only aggregation of the status records below.
type Summary struct {
	Clusters    int `json:"clusters"`
	Transitions int `json:"transitions"`
	Fallbacks   int `json:"fallbacks"`
	Attention   int `json:"attention"`
}

// ResourceStatus deliberately exposes only metadata plus the CR status. The
// page is an observer of the projection, not a second status calculator.
type ResourceStatus struct {
	Namespace          string                         `json:"namespace"`
	Name               string                         `json:"name"`
	Generation         int64                          `json:"generation"`
	ObservedGeneration int64                          `json:"observedGeneration"`
	Status             v1alpha1.PgBouncerAuroraStatus `json:"status"`
}

// NewServer constructs a snapshotter. A nil Reader is represented as an HTTP
// snapshot error rather than allowing the optional diagnostics page to crash
// the manager.
func NewServer(options Options) *Server {
	interval := options.RefreshInterval
	if interval <= 0 {
		interval = DefaultRefreshInterval
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	allowed := make(map[string]struct{}, len(options.WatchNames))
	for _, name := range options.WatchNames {
		if name != "" {
			allowed[name] = struct{}{}
		}
	}
	return &Server{
		reader:          options.Reader,
		allowedNames:    allowed,
		refreshInterval: interval,
		now:             now,
		snapshot: Snapshot{
			RefreshIntervalSeconds: int64(interval.Seconds()),
			Resources:              []ResourceStatus{},
		},
	}
}

// NeedLeaderElection keeps the page available from every manager replica.
func (*Server) NeedLeaderElection() bool {
	return false
}

// Start refreshes immediately, then maintains an immutable last-known-good
// snapshot. A page refresh failure must never stop reconciliation.
func (s *Server) Start(ctx context.Context) error {
	_ = s.Refresh(ctx)
	ticker := time.NewTicker(s.refreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			_ = s.Refresh(ctx)
		}
	}
}

// ExtraHandlers returns the routes registered on controller-runtime's metrics
// server. The status page shares its existing listener; web owns only handler
// bodies and never binds a second port.
func (s *Server) ExtraHandlers() map[string]http.Handler {
	html := s.HTMLHandler()
	return map[string]http.Handler{
		StatusPath:       html,
		StatusPath + "/": html,
		StatusJSONPath:   s.JSONHandler(),
	}
}

// Snapshot returns the most recently completed snapshot. Refresh replaces the
// whole value, so callers never observe a partially rebuilt status page.
func (s *Server) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot
}

// Refresh lists PgBouncerAurora objects once and copies their existing status.
// It intentionally does not list Deployments, Pods, Services, or EndpointSlices.
func (s *Server) Refresh(ctx context.Context) error {
	now := s.now().UTC()
	if s.reader == nil {
		err := errors.New("status reader is not configured")
		s.recordError(now, err)
		return err
	}

	list := &v1alpha1.PgBouncerAuroraList{}
	if err := s.reader.List(ctx, list); err != nil {
		s.recordError(now, err)
		return err
	}

	snapshot := Snapshot{
		GeneratedAt:            now,
		RefreshedAt:            now,
		RefreshIntervalSeconds: int64(s.refreshInterval.Seconds()),
		Resources:              make([]ResourceStatus, 0, len(list.Items)),
	}
	for i := range list.Items {
		resource := &list.Items[i]
		if !s.includesName(resource.Name) {
			continue
		}
		copy := resource.DeepCopy()
		item := ResourceStatus{
			Namespace:          copy.Namespace,
			Name:               copy.Name,
			Generation:         copy.Generation,
			ObservedGeneration: copy.Status.ObservedGeneration,
			Status:             copy.Status,
		}
		snapshot.Resources = append(snapshot.Resources, item)
		addSummary(&snapshot.Summary, item.Status)
	}
	sort.Slice(snapshot.Resources, func(i, j int) bool {
		left := snapshot.Resources[i].Namespace + "/" + snapshot.Resources[i].Name
		right := snapshot.Resources[j].Namespace + "/" + snapshot.Resources[j].Name
		return left < right
	})
	snapshot.Summary.Clusters = len(snapshot.Resources)

	s.mu.Lock()
	s.snapshot = snapshot
	s.mu.Unlock()
	return nil
}

func (s *Server) includesName(name string) bool {
	if len(s.allowedNames) == 0 {
		return true
	}
	_, ok := s.allowedNames[name]
	return ok
}

func (s *Server) recordError(now time.Time, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.snapshot
	next.GeneratedAt = now
	next.RefreshIntervalSeconds = int64(s.refreshInterval.Seconds())
	next.Error = err.Error()
	s.snapshot = next
}

func addSummary(summary *Summary, status v1alpha1.PgBouncerAuroraStatus) {
	if status.Transition.Scenario != "" && status.Transition.Scenario != v1alpha1.TransitionNone {
		summary.Transitions++
	}
	if status.Fallback.Phase != "" && status.Fallback.Phase != v1alpha1.FallbackInactive {
		summary.Fallbacks++
	}
	if needsAttention(status.Conditions) {
		summary.Attention++
	}
}

func needsAttention(conditions []metav1.Condition) bool {
	for _, condition := range conditions {
		switch v1alpha1.StatusConditionType(condition.Type) {
		case v1alpha1.ConditionEvidenceConflict:
			if condition.Status == metav1.ConditionTrue {
				return true
			}
		case v1alpha1.ConditionAgentContract:
			if condition.Status != metav1.ConditionTrue {
				return true
			}
		}
	}
	return false
}

// HTMLHandler serves the static dashboard shell. Dynamic values are fetched
// from /status.json and escaped in the browser before rendering.
func (s *Server) HTMLHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte(statusHTML))
	})
}

// JSONHandler serves the immutable snapshot used by the dashboard and by
// lightweight external diagnostics.
func (s *Server) JSONHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(s.Snapshot())
	})
}

const statusHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>PgBouncer Aurora Operator Status</title>
  <script>
    (function () {
      var themes = ["light", "dark", "blue", "black"];
      var saved = localStorage.getItem("pgbouncer-status-theme");
      var initial = themes.indexOf(saved) >= 0 ? saved :
        (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
      document.documentElement.dataset.theme = initial;
    }());
  </script>
  <style>
    :root {
      color-scheme: light;
      --canvas: #edf3f0;
      --glow: #c7eadf;
      --paper: #f7faf8;
      --panel: #ffffff;
      --ink: #17241f;
      --muted: #66756d;
      --line: #d8e3dd;
      --accent: #0b7662;
      --accent-soft: #ddf3ea;
      --good: #177a4f;
      --good-soft: #e3f6eb;
      --warn: #96650a;
      --warn-soft: #fdf0d1;
      --bad: #b93a2e;
      --bad-soft: #fdeae7;
      --info: #2b6cb0;
      --info-soft: #e8f1fb;
      --shadow: 0 14px 36px rgba(26, 58, 44, .08);
    }
    :root[data-theme="dark"] {
      color-scheme: dark;
      --canvas: #0e1d17;
      --glow: #175243;
      --paper: #122820;
      --panel: #163026;
      --ink: #e4f1e9;
      --muted: #9db3a8;
      --line: #28483b;
      --accent: #5ed5b4;
      --accent-soft: #173d32;
      --good: #71e1a6;
      --good-soft: #153b29;
      --warn: #f3c365;
      --warn-soft: #463512;
      --bad: #ffaaa3;
      --bad-soft: #4a2020;
      --info: #9bc7ff;
      --info-soft: #183b63;
      --shadow: none;
    }
    :root[data-theme="blue"] {
      color-scheme: dark;
      --canvas: #0c1424;
      --glow: #1c3f70;
      --paper: #101c31;
      --panel: #152238;
      --ink: #e4ecf8;
      --muted: #94a6c3;
      --line: #263a5e;
      --accent: #7fb1ff;
      --accent-soft: #182c50;
      --good: #6fe0a8;
      --good-soft: #123527;
      --warn: #f2c469;
      --warn-soft: #3d3113;
      --bad: #ff9f96;
      --bad-soft: #46201d;
      --info: #8ec2ff;
      --info-soft: #17335c;
      --shadow: none;
    }
    :root[data-theme="black"] {
      color-scheme: dark;
      --canvas: #09090b;
      --glow: #1f2023;
      --paper: #0f0f11;
      --panel: #141416;
      --ink: #e9ebee;
      --muted: #9aa1a9;
      --line: #242529;
      --accent: #6fdfb2;
      --accent-soft: #14261f;
      --good: #6fdfb2;
      --good-soft: #122a20;
      --warn: #f0c26a;
      --warn-soft: #2f2712;
      --bad: #ff9d94;
      --bad-soft: #331b18;
      --info: #92bfff;
      --info-soft: #182839;
      --shadow: none;
    }
    * { box-sizing: border-box; }
    body {
      min-width: 320px;
      margin: 0;
      color: var(--ink);
      background: radial-gradient(circle at 84% -12%, var(--glow) 0, transparent 30rem), var(--canvas);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
      line-height: 1.45;
    }
    body, .panel, .metric, .card, .role, .condition, .cluster, button { transition: background-color .2s ease, border-color .2s ease, color .2s ease; }
    @media (prefers-reduced-motion: reduce) { body, .panel, .metric, .card, .role, .condition, .cluster, button { transition: none; } }
    .shell { width: min(1440px, 100%); margin: 0 auto; padding: 28px 22px 44px; }
    header { display: flex; gap: 18px; align-items: flex-start; justify-content: space-between; margin-bottom: 22px; }
    h1, h2, h3, p { margin: 0; }
    h1 { font-size: clamp(25px, 4vw, 34px); letter-spacing: -.045em; line-height: 1.04; }
    h2 { font-size: 19px; letter-spacing: -.015em; }
    h3 { display: flex; align-items: center; gap: 8px; margin-bottom: 10px; color: var(--muted); font-size: 12px; font-weight: 700; letter-spacing: .09em; text-transform: uppercase; }
    h3::before { content: ""; width: 14px; height: 2px; border-radius: 1px; background: var(--accent); }
    h4 { margin: 14px 0 8px; color: var(--muted); font-size: 12px; font-weight: 700; letter-spacing: .09em; text-transform: uppercase; }
    .subtitle { margin-top: 8px; color: var(--muted); font-size: 14px; }
    .toolbar { display: flex; align-items: center; gap: 9px; flex-wrap: wrap; justify-content: flex-end; }
    button { border: 1px solid var(--line); border-radius: 999px; padding: 8px 12px; background: var(--panel); color: var(--ink); cursor: pointer; font: 600 13px inherit; }
    button:hover { border-color: var(--accent); color: var(--accent); }
    button:active { transform: translateY(1px); }
    button:focus-visible, .cluster:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
    .connection { display: inline-flex; gap: 8px; align-items: center; padding: 8px 11px; border: 1px solid var(--line); border-radius: 999px; background: var(--panel); color: var(--muted); font-size: 13px; }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; }
    .connection.ok { color: var(--good); }
    .connection.bad { color: var(--bad); }
    .summary { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 11px; margin-bottom: 14px; }
    .metric, .panel { border: 1px solid var(--line); background: var(--panel); box-shadow: var(--shadow); }
    .metric { min-height: 93px; padding: 15px; border-radius: 14px; }
    .metric .label { color: var(--muted); font-size: 12px; font-weight: 600; letter-spacing: .07em; text-transform: uppercase; }
    .metric .value { margin-top: 8px; font-size: 30px; font-weight: 700; letter-spacing: -.04em; font-variant-numeric: tabular-nums; color: var(--ink); }
    .metric .value.v-info { color: var(--accent); }
    .metric .value.v-good { color: var(--good); }
    .metric .value.v-warn { color: var(--warn); }
    .metric .value.v-bad { color: var(--bad); }
    .metric .hint { margin-top: 2px; color: var(--muted); font-size: 12px; }
    .panel { border-radius: 16px; overflow: hidden; }
    .cluster-strip { display: grid; grid-template-columns: repeat(auto-fill, minmax(300px, 1fr)); gap: 10px; padding: 2px 2px 4px; margin-bottom: 14px; }
    .cluster { min-width: 0; border: 1px solid var(--line); border-radius: 14px; padding: 13px 14px; background: var(--panel); box-shadow: var(--shadow); color: var(--ink); text-align: left; cursor: pointer; font: inherit; }
    .cluster:hover { border-color: color-mix(in srgb, var(--accent) 45%, var(--line)); }
    .cluster.selected { border-color: var(--accent); box-shadow: inset 0 3px 0 var(--accent), var(--shadow); }
    .cluster-top { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
    .cluster-name { overflow: hidden; font-size: 15px; font-weight: 700; text-overflow: ellipsis; white-space: nowrap; }
    .cluster-namespace { margin-top: 2px; color: var(--muted); font-size: 12px; }
    .cluster-facts { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 8px; margin-top: 11px; }
    .cluster-facts .fact span { display: block; color: var(--muted); font-size: 11px; font-weight: 600; letter-spacing: .05em; text-transform: uppercase; }
    .cluster-facts .fact b { display: block; margin-top: 2px; overflow: hidden; font-size: 13px; font-weight: 700; text-overflow: ellipsis; white-space: nowrap; font-variant-numeric: tabular-nums; }
    .cluster-subline { margin-top: 10px; padding-top: 9px; border-top: 1px solid var(--line); color: var(--muted); font-size: 12px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-variant-numeric: tabular-nums; }
    .pill { display: inline-flex; align-items: center; min-height: 24px; border: 1px solid transparent; border-radius: 999px; padding: 4px 9px; font-size: 12px; font-weight: 700; line-height: 1; white-space: nowrap; }
    .good { color: var(--good); background: var(--good-soft); border-color: color-mix(in srgb, var(--good) 28%, transparent); }
    .warn { color: var(--warn); background: var(--warn-soft); border-color: color-mix(in srgb, var(--warn) 28%, transparent); }
    .bad { color: var(--bad); background: var(--bad-soft); border-color: color-mix(in srgb, var(--bad) 28%, transparent); }
    .info { color: var(--info); background: var(--info-soft); border-color: color-mix(in srgb, var(--info) 28%, transparent); }
    .muted { color: var(--muted); background: color-mix(in srgb, var(--line) 36%, var(--panel)); border-color: var(--line); }
    .detail { min-width: 0; padding: 20px; }
    .detail-head { display: flex; justify-content: space-between; gap: 14px; align-items: flex-start; margin-bottom: 20px; }
    .detail-meta { margin-top: 5px; color: var(--muted); font-size: 13px; }
    .section { margin-top: 20px; padding-top: 18px; border-top: 1px solid var(--line); }
    .section:first-of-type { margin-top: 0; padding-top: 0; border-top: 0; }
    .cards { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 9px; }
    .card { min-width: 0; padding: 12px; border: 1px solid var(--line); border-radius: 11px; background: var(--paper); }
    .card-label { color: var(--muted); font-size: 12px; font-weight: 600; }
    .card-value { margin-top: 5px; overflow-wrap: anywhere; font-family: ui-monospace, "SFMono-Regular", Menlo, monospace; font-size: 14px; font-weight: 500; }
    .card-value.large { font-weight: 700; }
    .section h4 { margin: 16px 0 6px; color: var(--muted); font-size: 11px; font-weight: 600; letter-spacing: .06em; text-transform: uppercase; }
    .cards + table { margin-top: 12px; }
    .topo { display: flex; align-items: stretch; gap: 0; margin-top: 14px; }
    .topo-tier { display: flex; flex-direction: column; justify-content: center; gap: 10px; min-width: 0; }
    .topo-tier.pgb { flex: 0 0 auto; }
    .topo-tier.nodes { flex: 1 1 auto; }
    .topo-box { border: 1px solid var(--line); border-radius: 12px; background: var(--paper); padding: 10px 14px; min-width: 0; }
    .topo-box .topo-kind { color: var(--muted); font-size: 11px; font-weight: 600; letter-spacing: .06em; text-transform: uppercase; }
    .topo-box .topo-name { margin-top: 3px; font-family: ui-monospace, "SFMono-Regular", Menlo, monospace; font-size: 13px; font-weight: 600; overflow-wrap: anywhere; }
    .topo-box.writer { border-color: color-mix(in srgb, var(--accent) 55%, var(--line)); box-shadow: inset 3px 0 0 var(--accent); }
    .topo-box.down { border-color: color-mix(in srgb, var(--bad) 45%, var(--line)); box-shadow: inset 3px 0 0 var(--bad); }
    .topo-link { flex: 0 0 34px; display: flex; flex-direction: column; justify-content: center; }
    .topo-link span { display: block; height: 1px; background: var(--line); position: relative; }
    .topo-link span::after { content: ""; position: absolute; right: -1px; top: -3px; border: 4px solid transparent; border-left-color: var(--line); }
    .topo-dot { display: inline-block; width: 8px; height: 8px; margin-right: 6px; border-radius: 50%; background: var(--muted); vertical-align: baseline; }
    .topo-dot.ok { background: var(--good); }
    .topo-dot.bad { background: var(--bad); }
    .role-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
    .role { padding: 13px; border: 1px solid var(--line); border-radius: 12px; background: var(--paper); }
    .role-top { display: flex; justify-content: space-between; gap: 8px; align-items: center; }
    .role-title { font-size: 15px; font-weight: 700; }
    .hosts { margin-top: 10px; color: var(--muted); font: 13px/1.6 ui-monospace, "SFMono-Regular", Menlo, monospace; overflow-wrap: anywhere; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; font-variant-numeric: tabular-nums; }
    th, td { padding: 9px 8px; border-bottom: 1px solid var(--line); text-align: left; vertical-align: top; }
    th { color: var(--muted); font-size: 11px; letter-spacing: .06em; text-transform: uppercase; }
    td { overflow-wrap: anywhere; }
    tbody tr:hover td { background: color-mix(in srgb, var(--accent) 6%, transparent); }
    .conditions { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 9px; }
    .condition { padding: 12px; border: 1px solid var(--line); border-radius: 11px; background: var(--paper); }
    .condition-top { display: flex; justify-content: space-between; gap: 8px; align-items: center; }
    .condition-type { font-size: 13px; font-weight: 700; }
    .condition-reason, .condition-message { margin-top: 5px; color: var(--muted); font-size: 12px; overflow-wrap: anywhere; }
    .empty { padding: 30px 16px; color: var(--muted); text-align: center; }
    .error-banner { margin-bottom: 14px; padding: 11px 13px; border: 1px solid color-mix(in srgb, var(--bad) 32%, transparent); border-radius: 11px; color: var(--bad); background: var(--bad-soft); font-size: 13px; }
    @media (max-width: 900px) { .summary, .cards { grid-template-columns: repeat(2, minmax(0, 1fr)); } .cluster-strip { grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); } }
    @media (max-width: 620px) { .shell { padding: 19px 13px 32px; } header { display: block; } .toolbar { justify-content: flex-start; margin-top: 14px; } .summary, .cards, .role-grid, .conditions, .cluster-strip { grid-template-columns: 1fr; } .detail { padding: 15px; } .detail-head { display: block; } .detail-head > .pill { margin-top: 10px; } table { display: block; overflow-x: auto; white-space: nowrap; } }
  </style>
</head>
<body>
  <main class="shell">
    <header>
      <div>
        <h1>PgBouncer Aurora Status</h1>
        <p class="subtitle">Read-only view of the operator's durable CR status.</p>
      </div>
      <div class="toolbar">
        <span id="connection" class="connection"><span class="dot"></span><span>loading status</span></span>
        <button id="refresh" type="button">Refresh now</button>
        <button id="theme" type="button">Theme</button>
      </div>
    </header>
    <div id="error"></div>
    <section id="summary" class="summary"></section>
    <section id="resources" class="cluster-strip"></section>
    <section class="panel detail" id="detail"></section>
  </main>
  <script>
    (function () {
      var state = { snapshot: null, selected: "", timer: null };
      var connection = document.getElementById("connection");

      function value(input, fallback) { return input === undefined || input === null || input === "" ? (fallback || "-") : String(input); }
      function array(input) { return Array.isArray(input) ? input : []; }
      function object(input) { return input && typeof input === "object" ? input : {}; }
      function escapeHTML(input) { return value(input).replace(/[&<>'"]/g, function (char) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", "'": "&#39;", '"': "&quot;" }[char]; }); }
      function pad(number) { return (number < 10 ? "0" : "") + number; }
      function formatTime(input) {
        if (!input) return "-";
        var date = new Date(input);
        if (isNaN(date.getTime())) return value(input);
        var offset = -date.getTimezoneOffset();
        var sign = offset >= 0 ? "+" : "-";
        var magnitude = Math.abs(offset);
        return date.getFullYear() + "-" + pad(date.getMonth() + 1) + "-" + pad(date.getDate()) +
          " " + pad(date.getHours()) + ":" + pad(date.getMinutes()) + ":" + pad(date.getSeconds()) +
          " " + sign + pad(Math.floor(magnitude / 60)) + ":" + pad(magnitude % 60);
      }
      function hosts(input) { var values = array(input); return values.length ? values.map(escapeHTML).join("<br>") : "-"; }
      // subline hides itself entirely when there is nothing to say: an empty
      // "- to -" row is noise, not information.
      function subline(text) { return text ? '<br><span class="detail-meta">' + text + '</span>' : ''; }
      function joinPair(a, b, sep) {
        if (!a && !b) return '';
        return escapeHTML(value(a)) + sep + escapeHTML(value(b));
      }
      function listLine(label, input) {
        var values = array(input);
        if (!values.length) return '';
        return label + ' ' + values.map(escapeHTML).join(', ');
      }
      function statusPath() { var path = window.location.pathname.replace(/\/+$/, ""); return path.endsWith("/status") ? path + ".json" : "/status.json"; }

      function conditionByType(status, name) { return array(status.conditions).find(function (condition) { return condition.type === name; }); }
      function attention(status) {
        var evidence = conditionByType(status, "EvidenceConflict");
        var contract = conditionByType(status, "AgentContractCompatible");
        return Boolean((evidence && evidence.status === "True") || (contract && contract.status !== "True"));
      }
      function isFallback(status) { var phase = value(object(status.fallback).phase, ""); return phase && phase !== "Inactive" && phase !== "-"; }
      function isTransition(status) { var scenario = value(object(status.transition).scenario, ""); return scenario && scenario !== "None" && scenario !== "-"; }
      function resourceState(status) {
        if (attention(status)) return { label: "attention", kind: "bad" };
        if (isTransition(status) || isFallback(status)) return { label: "changing", kind: "warn" };
        return { label: "stable", kind: "good" };
      }
      function conditionKind(condition) {
        if (condition.type === "EvidenceConflict") return condition.status === "True" ? "bad" : "good";
        if (condition.type === "AgentContractCompatible") return condition.status === "True" ? "good" : "bad";
        if (condition.type === "ReaderFallback") return condition.status === "True" ? "warn" : "good";
        if (condition.status === "True") return "good";
        if (condition.status === "Unknown") return "warn";
        return "muted";
      }
      function card(label, content, extraClass) {
        return '<div class="card"><div class="card-label">' + escapeHTML(label) + '</div><div class="card-value ' + (extraClass || "") + '">' + content + '</div></div>';
      }
      function summaryMetric(label, valueText, hint, kind) {
        return '<div class="metric"><div class="label">' + escapeHTML(label) + '</div><div class="value v-' + escapeHTML(kind || "info") + '">' + escapeHTML(valueText) + '</div><div class="hint">' + escapeHTML(hint) + '</div></div>';
      }

      function renderSummary() {
        var summary = object(state.snapshot.summary);
        document.getElementById("summary").innerHTML =
          summaryMetric("Managed clusters", value(summary.clusters, "0"), "CR status snapshots", "info") +
          summaryMetric("Active transitions", value(summary.transitions, "0"), "control scenario in progress", summary.transitions ? "warn" : "good") +
          summaryMetric("Reader fallback", value(summary.fallbacks, "0"), "reader route currently uses writer", summary.fallbacks ? "warn" : "good") +
          summaryMetric("Needs attention", value(summary.attention, "0"), "evidence or agent contract condition", summary.attention ? "bad" : "good");
      }

      function resourceKey(item) { return item.namespace + "/" + item.name; }
      function renderResources() {
        var resources = array(state.snapshot.resources);
        if (!resources.length) {
          document.getElementById("resources").innerHTML = '<div class="empty">No managed PgBouncerAurora status is visible.</div>';
          return;
        }
        if (!resources.some(function (item) { return resourceKey(item) === state.selected; })) state.selected = resourceKey(resources[0]);
        document.getElementById("resources").innerHTML = resources.map(function (item) {
          var status = object(item.status);
          var stateInfo = resourceState(status);
          var transition = object(status.transition);
          var topology = object(status.topology);
          var desired = object(status.desired);
          var blueGreen = object(status.blueGreen);
          var fallback = object(status.fallback);
          var readers = array(topology.readers);
          var fact = function (label, text) {
            return '<div class="fact"><span>' + escapeHTML(label) + '</span><b title="' + escapeHTML(text) + '">' + escapeHTML(text) + '</b></div>';
          };
          var parts = [];
          if (isTransition(status)) parts.push(value(transition.scenario) + " " + value(transition.phase));
          if (isFallback(status)) parts.push("fallback " + value(fallback.phase));
          if (blueGreen.phase && blueGreen.phase !== "Completed") parts.push("b/g " + value(blueGreen.phase));
          parts.push("gen W" + value(object(desired.writer).generation, "0") + " / R" + value(object(desired.reader).generation, "0"));
          return '<button type="button" class="cluster ' + (resourceKey(item) === state.selected ? "selected" : "") + '" data-key="' + escapeHTML(resourceKey(item)) + '">' +
            '<div class="cluster-top"><span class="cluster-name">' + escapeHTML(item.name) + '</span><span class="pill ' + stateInfo.kind + '">' + escapeHTML(stateInfo.label) + '</span></div>' +
            '<div class="cluster-namespace">' + escapeHTML(item.namespace) + '</div>' +
            '<div class="cluster-facts">' +
              fact("Writer", value(topology.writer)) +
              fact("Readers", readers.length ? readers.length + " (" + readers.join(", ") + ")" : "0") +
              fact("Confidence", value(topology.confidence)) +
            '</div>' +
            '<div class="cluster-subline">' + escapeHTML(parts.join("  ·  ")) + '</div></button>';
        }).join("");
        Array.prototype.forEach.call(document.querySelectorAll(".cluster[data-key]"), function (button) {
          button.addEventListener("click", function () { state.selected = button.dataset.key; renderResources(); renderDetail(); });
        });
      }

      function renderRole(role, desired, applied) {
        desired = object(desired); applied = object(applied);
        return '<div class="role"><div class="role-top"><span class="role-title">' + escapeHTML(role) + '</span><span class="pill info">generation ' + escapeHTML(value(desired.generation, "0")) + '</span></div>' +
          '<div class="hosts">' + hosts(desired.hosts) + '</div>' +
          '<div class="detail-meta">ready ' + escapeHTML(value(applied.readyPods, "0")) + ' / acknowledged ' + escapeHTML(value(applied.acknowledgedPods, "0")) + '</div></div>';
      }

      function healthDot(health, name) {
        var phase = value(object(object(health)[name]).phase, "");
        if (phase === "Healthy") return '<span class="topo-dot ok"></span>';
        if (phase === "Unhealthy") return '<span class="topo-dot bad"></span>';
        return '<span class="topo-dot"></span>';
      }

      // renderTopologyDiagram draws the live wiring: the two PgBouncer pools
      // on the left, each pointing at the backends it currently serves, with
      // the durable health of every instance as a dot.
      function renderTopologyDiagram(status) {
        status = object(status);
        var topology = object(status.topology);
        var desired = object(status.desired);
        var health = object(topology.health);
        var writerHosts = array(object(desired.writer).hosts);
        var readerHosts = array(object(desired.reader).hosts);
        if (!writerHosts.length && !readerHosts.length) return '';
        var nameOf = function (host) { return String(host).split('.')[0]; };
        var lane = function (kind, hostsList, boxClass) {
          if (!hostsList.length) return '';
          var nodes = hostsList.map(function (host) {
            var name = nameOf(host);
            return '<div class="topo-box ' + boxClass + '">' + healthDot(health, name) +
              '<span class="topo-kind">' + escapeHTML(name === topology.writer ? 'writer' : 'backend') + '</span>' +
              '<div class="topo-name">' + escapeHTML(host) + '</div></div>';
          }).join('');
          return '<div class="topo">' +
            '<div class="topo-tier pgb"><div class="topo-box"><span class="topo-kind">PgBouncer</span><div class="topo-name">' + escapeHTML(kind) + ' pool</div></div></div>' +
            '<div class="topo-link"><span></span></div>' +
            '<div class="topo-tier nodes">' + nodes + '</div></div>';
        };
        return lane('writer', writerHosts, 'writer') + lane('reader', readerHosts, '');
      }

      function renderConditions(conditions) {
        conditions = array(conditions);
        if (!conditions.length) return '<div class="empty">No projected conditions.</div>';
        return '<div class="conditions">' + conditions.map(function (condition) {
          return '<div class="condition"><div class="condition-top"><span class="condition-type">' + escapeHTML(condition.type) + '</span><span class="pill ' + conditionKind(condition) + '">' + escapeHTML(value(condition.status)) + '</span></div>' +
            '<div class="condition-reason">' + escapeHTML(value(condition.reason)) + '</div><div class="condition-message">' + escapeHTML(value(condition.message, formatTime(condition.lastTransitionTime))) + '</div></div>';
        }).join("") + '</div>';
      }

      function renderRDS(rds, observation) {
        rds = object(rds); observation = object(observation);
        var instances = object(rds.instances);
        var names = Object.keys(instances).sort();
        var rows = names.length ? names.map(function (name) {
          var instance = object(instances[name]);
          return '<tr><td>' + escapeHTML(name) + '</td><td>' + escapeHTML(value(instance.status)) + '</td><td>' + escapeHTML(value(instance.endpoint)) + '</td><td>' + escapeHTML(value(instance.port)) + '</td><td>' + escapeHTML(value(instance.az)) + '</td><td>' + escapeHTML(value(instance.dbi)) + '</td></tr>';
        }).join("") : '<tr><td colspan="6" class="detail-meta">No RDS instance cache is available.</td></tr>';
        return '<section class="section"><h3>RDS observation and cache</h3><div class="cards">' +
          card("Last outcome", escapeHTML(value(observation.outcome)), "large") +
          card("Observed", escapeHTML(formatTime(observation.observedAt))) +
          card("Cluster writer", escapeHTML(value(rds.clusterWriter)), "large") +
          card("Cache refreshed", escapeHTML(formatTime(rds.refreshedAt))) +
          card("Blue/green refreshed", escapeHTML(formatTime(rds.bluegreenRefreshedAt))) +
          card("Blue/green", escapeHTML(value(object(rds.blueGreen).status, object(rds.blueGreen).exists ? "present" : "none")), "large") +
          '</div><div class="section"><table><thead><tr><th>Instance</th><th>Status</th><th>Endpoint</th><th>Port</th><th>AZ</th><th>DBI</th></tr></thead><tbody>' + rows + '</tbody></table></div></section>';
      }

      function renderBlueGreenInventory(rdsBlueGreen) {
        rdsBlueGreen = object(rdsBlueGreen);
        var inventory = object(rdsBlueGreen.targetInventory);
        var names = Object.keys(inventory).sort();
        var memberRows = names.length ? names.map(function (name) {
          var member = object(inventory[name]);
          return '<tr><td>' + escapeHTML(name) + '</td><td>' + escapeHTML(value(member.status)) + '</td><td>' + escapeHTML(value(member.az)) + '</td><td>' + escapeHTML(value(member.dbi)) + '</td></tr>';
        }).join('') : '<tr><td colspan="4" class="detail-meta">No AWS target inventory is available.</td></tr>';
        var relations = array(rdsBlueGreen.relations);
        var relationRows = relations.length ? relations.map(function (relation) {
          return '<tr><td>' + escapeHTML(value(relation.sourceName)) + '</td><td>' + escapeHTML(value(relation.targetName)) + '</td><td>' + escapeHTML(value(relation.status)) + '</td></tr>';
        }).join('') : '<tr><td colspan="3" class="detail-meta">No AWS switchover relation is available.</td></tr>';
        return '<div class="section"><h3>RDS Blue/Green inventory (AWS, slow)</h3><div class="cards">' +
          card("Deployment", escapeHTML(value(rdsBlueGreen.deploymentIdentifier))) +
          card("Target cluster", escapeHTML(value(rdsBlueGreen.targetClusterIdentifier))) +
          card("Status", escapeHTML(value(rdsBlueGreen.status)) + ' / immediate ' + (rdsBlueGreen.immediate ? 'yes' : 'no'), "large") +
          card("Target writer endpoint", escapeHTML(hostCoordinate(rdsBlueGreen.targetWriterEndpoint, rdsBlueGreen.targetPort))) +
          card("Target reader endpoint", escapeHTML(hostCoordinate(rdsBlueGreen.targetReaderEndpoint, rdsBlueGreen.targetPort))) +
          '</div>' +
          '<h4>Target inventory (metadata only)</h4><table><thead><tr><th>Target member</th><th>Status</th><th>AZ</th><th>DBI</th></tr></thead><tbody>' + memberRows + '</tbody></table>' +
          '<h4>AWS switchover relations</h4><table><thead><tr><th>Source</th><th>Target</th><th>Status</th></tr></thead><tbody>' + relationRows + '</tbody></table></div>';
      }

      function renderTargetSQLTopology(discovery) {
        discovery = object(discovery);
        var rows = [];
        if (discovery.writer) rows.push({ role: 'writer', name: discovery.writer });
        array(discovery.readers).forEach(function (name) { rows.push({ role: 'reader', name: name }); });
        var endpoints = object(discovery.endpoints);
        var body = rows.length ? rows.map(function (row) {
          return '<tr><td>' + escapeHTML(row.role) + '</td><td>' + escapeHTML(row.name) + '</td><td>' + escapeHTML(value(endpoints[row.name])) + '</td><td>' + escapeHTML(value(discovery.port)) + '</td></tr>';
        }).join('') : '<tr><td colspan="4" class="detail-meta">No target SQL checkpoint is available.</td></tr>';
        return '<div class="section"><h3>Blue/Green target SQL topology (fast)</h3><div class="cards">' +
          card("Deployment", escapeHTML(value(discovery.deploymentIdentifier))) +
          '</div><table><thead><tr><th>SQL role</th><th>Member</th><th>Endpoint</th><th>Port</th></tr></thead><tbody>' + body + '</tbody></table></div>';
      }

      function sqlRole(discovery, label) {
        discovery = object(discovery);
        if (label && discovery.writer === label) return 'writer';
        return array(discovery.readers).indexOf(label) >= 0 ? 'reader' : '-';
      }

      function coordinateState(coordinate) {
        var parts = [value(coordinate.coordinatePhase)];
        if (coordinate.candidate) parts.push('candidate');
        return parts.join(' / ');
      }

      function hostCoordinate(host, port) {
        if (!host) return '-';
        return host + (port ? ':' + port : '');
      }

      function renderMonitorCoordinates(status) {
        status = object(status);
        var topology = object(status.topology);
        var blueGreen = object(status.blueGreen);
        var members = array(object(blueGreen.coordinates).members);
        var sourceDiscovery = object(topology.lastDiscovery);
        var targetDiscovery = object(blueGreen.targetDiscovery);
        var rows = members.length ? members.map(function (coordinate) {
          var discovery = coordinate.lane === 'Target' ? targetDiscovery : sourceDiscovery;
          var health = value(object(coordinate.memberHealth).phase) + ' / ' + value(object(coordinate.addressHealth).phase);
          return '<tr><td>' + escapeHTML(value(coordinate.lane)) + '</td><td>' + escapeHTML(value(coordinate.observedLabel)) + '</td><td>' + escapeHTML(sqlRole(discovery, coordinate.observedLabel)) + '</td><td>' + escapeHTML(hostCoordinate(coordinate.endpoint, coordinate.port)) + '</td><td>' + escapeHTML(hostCoordinate(coordinate.activeCoordinate, coordinate.port)) + '</td><td>' + escapeHTML(coordinateState(coordinate)) + '</td><td>' + escapeHTML(health) + '</td><td>' + escapeHTML(coordinate.reachable ? 'yes' : 'no') + '</td><td>' + escapeHTML(formatTime(coordinate.observedAt)) + '</td></tr>';
        }).join('') : '<tr><td colspan="9" class="detail-meta">No monitor coordinate is available.</td></tr>';
        return '<section class="section"><h3>Blue/Green monitor coordinates</h3><div class="detail-meta">Health shows member / address.</div><table><thead><tr><th>Lane</th><th>Member</th><th>SQL role</th><th>DNS coordinate</th><th>Active coordinate</th><th>State</th><th>Health</th><th>Reachable</th><th>Observed</th></tr></thead><tbody>' + rows + '</tbody></table></section>';
      }


      function renderBlueGreenControl(status) {
        status = object(status);
        var topology = object(status.topology);
        var blueGreen = object(status.blueGreen);
        var metadataFunc = object(blueGreen.metadataFunc);
		    var metadataSupported = metadataFunc.supported === true ? 'yes' : (metadataFunc.supported === false ? 'no' : '-');
        return '<section class="section"><h3>Blue/Green evidence and control</h3><div class="cards">' +
		      card("Metadata function supported", metadataSupported) +
          card("Metadata function", escapeHTML(value(metadataFunc.state)) + ' (' + escapeHTML(value(metadataFunc.rawStatus)) + ')', "large") +
          card("Confirmed at", escapeHTML(formatTime(blueGreen.confirmedAt))) +
          card("Target SQL observed", escapeHTML(formatTime(object(blueGreen.targetDiscovery).observedAt))) +
          card("Metadata function observed", escapeHTML(formatTime(metadataFunc.observedAt))) +
          card("Source SQL observed", escapeHTML(formatTime(object(topology.lastDiscovery).observedAt))) +
          card("Completion source", escapeHTML(value(blueGreen.completionSource))) +
          card("Blocked reason", escapeHTML(value(blueGreen.blockedReason))) +
          card("Metadata target coordinate", escapeHTML(hostCoordinate(metadataFunc.targetEndpoint, metadataFunc.targetPort))) +
          card("Metadata error", escapeHTML(value(metadataFunc.error))) +
          '</div></section>';
      }

      function renderDetail() {
        var item = array(state.snapshot.resources).find(function (candidate) { return resourceKey(candidate) === state.selected; });
        var target = document.getElementById("detail");
        if (!item) { target.innerHTML = '<div class="empty">Select a cluster to inspect its projected status.</div>'; return; }
        var status = object(item.status);
        var topology = object(status.topology);
        var desired = object(status.desired);
        var applied = object(status.applied);
        var transition = object(status.transition);
        var failover = object(status.failover);
        var blueGreen = object(status.blueGreen);
        var readerSet = object(status.readerSet);
        var fallback = object(status.fallback);
        var upgrade = object(status.agentUpgrade);
        var stateInfo = resourceState(status);
        var conflicts = array(topology.conflicts);
        var blueGreenObserved = Boolean(blueGreen.phase) || Boolean(object(object(status.rds).blueGreen).exists);
        target.innerHTML = '<div class="detail-head"><div><h2>' + escapeHTML(item.name) + '</h2><div class="detail-meta">' + escapeHTML(item.namespace) + ' / spec generation ' + escapeHTML(value(item.generation, "0")) + ' / observed ' + escapeHTML(value(item.observedGeneration, "0")) + '</div></div><span class="pill ' + stateInfo.kind + '">' + escapeHTML(stateInfo.label) + '</span></div>' +
          '<section class="section"><h3>Topology and active transition</h3><div class="cards">' +
            card("Confidence", escapeHTML(value(topology.confidence)), "large") +
            card("Writer", escapeHTML(value(topology.writer)), "large") +
            card("Readers", hosts(topology.readers)) +
            card("Scenario", escapeHTML(value(transition.scenario)), "large") +
            card("Phase", escapeHTML(value(transition.phase)), "large") +
            card("Since", escapeHTML(formatTime(transition.since))) +
            card("Reason", escapeHTML(value(transition.reason))) +
            card("Evidence conflicts", conflicts.length ? conflicts.map(escapeHTML).join("<br>") : "-") +
            card("Reader fallback", escapeHTML(value(fallback.phase)) + (fallback.targetWriter ? " to " + escapeHTML(fallback.targetWriter) : ""), "large") +
          '</div>' + renderTopologyDiagram(status) + '</section>' +
          '<section class="section"><h3>Published desired state and convergence</h3><div class="role-grid">' +
            renderRole("Writer", desired.writer, applied.writer) + renderRole("Reader", desired.reader, applied.reader) +
          '</div></section>' +
          '<section class="section"><h3>Conditions</h3>' + renderConditions(status.conditions) + '</section>' +
          '<section class="section"><h3>Scenario records</h3><div class="cards">' +
            card("Failover", escapeHTML(value(failover.phase)) + subline(joinPair(failover.oldWriter, failover.newWriter, " → ")), "large") +
            card("Blue/green", escapeHTML(value(blueGreen.phase)) + subline(joinPair(blueGreen.source, blueGreen.committedCoordinate, " → ")), "large") +
            card("Reader set", escapeHTML(value(readerSet.phase)) + subline(listLine("added", readerSet.added)) + subline(listLine("removed", readerSet.removed)), "large") +
            card("Agent upgrade", escapeHTML(value(upgrade.phase)) + '<br><span class="detail-meta">' + escapeHTML(value(upgrade.policy)) + '</span>', "large") +
            card("Upgrade target", escapeHTML(value(upgrade.targetImage))) +
            card("Upgrade block", escapeHTML(value(upgrade.blockedReason))) +
          '</div></section>' +
          renderRDS(status.rds, status.rdsObservation) +
          (blueGreenObserved ? renderBlueGreenControl(status) +
            renderMonitorCoordinates(status) +
            renderTargetSQLTopology(blueGreen.targetDiscovery) +
            renderBlueGreenInventory(object(object(status.rds).blueGreen)) : '');
      }

      function render() {
        var error = document.getElementById("error");
        error.innerHTML = state.snapshot.error ? '<div class="error-banner">Status refresh failed. Showing the last successful snapshot when available: ' + escapeHTML(state.snapshot.error) + '</div>' : "";
        renderSummary(); renderResources(); renderDetail();
        connection.className = "connection " + (state.snapshot.error ? "bad" : "ok");
        connection.innerHTML = '<span class="dot"></span><span>' + (state.snapshot.error ? "refresh error" : "updated " + escapeHTML(formatTime(state.snapshot.refreshedAt || state.snapshot.generatedAt))) + '</span>';
      }

      function scheduleNext() {
        window.clearTimeout(state.timer);
        var seconds = Number(object(state.snapshot).refreshIntervalSeconds || 5);
        state.timer = window.setTimeout(load, Math.max(1000, seconds * 1000));
      }
      function load() {
        fetch(statusPath(), { cache: "no-store" }).then(function (response) {
          if (!response.ok) throw new Error("HTTP " + response.status);
          return response.json();
        }).then(function (snapshot) {
          state.snapshot = snapshot; render(); scheduleNext();
        }).catch(function (error) {
          connection.className = "connection bad";
          connection.innerHTML = '<span class="dot"></span><span>status endpoint unavailable: ' + escapeHTML(error.message) + '</span>';
          state.timer = window.setTimeout(load, 5000);
        });
      }
      document.getElementById("refresh").addEventListener("click", load);
      var themes = ["light", "dark", "blue", "black"];
      function applyTheme(name) {
        if (themes.indexOf(name) < 0) name = themes[0];
        document.documentElement.dataset.theme = name;
        document.getElementById("theme").textContent = "Theme · " + name.charAt(0).toUpperCase() + name.slice(1);
      }
      document.getElementById("theme").addEventListener("click", function () {
        var next = themes[(themes.indexOf(document.documentElement.dataset.theme) + 1) % themes.length];
        applyTheme(next);
        localStorage.setItem("pgbouncer-status-theme", next);
      });
      applyTheme(document.documentElement.dataset.theme);
      load();
    }());
  </script>
</body>
</html>`
