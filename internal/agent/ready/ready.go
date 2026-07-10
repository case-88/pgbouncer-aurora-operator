// Package ready decides and serves the agent's readiness. Ready means the
// admin control plane is usable: sessions are established or immediately
// re-establishable and answer a ping. A single missed ping does not flip the
// agent to NotReady; losing the ability to re-acquire control does.
package ready

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"

	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// Pinger is the readiness probe target, satisfied by the admin client.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Tracker polls the admin control plane and remembers the outcome.
type Tracker struct {
	Admin    Pinger
	Interval time.Duration
	Log      logr.Logger

	// FailureThreshold is how many consecutive ping failures flip the agent
	// to NotReady. The admin client already retries a broken connection once
	// per ping, so two failed rounds mean re-acquisition genuinely failed.
	FailureThreshold int

	ready    atomic.Bool
	failures int
}

// Run polls until ctx ends. The first successful ping marks the agent Ready.
func (t *Tracker) Run(ctx context.Context) {
	interval := t.Interval
	if interval <= 0 {
		interval = 3 * time.Second
	}
	threshold := t.FailureThreshold
	if threshold <= 0 {
		threshold = 2
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := t.Admin.Ping(ctx); err != nil {
			t.failures++
			if t.failures >= threshold && t.ready.Swap(false) {
				logging.Info(t.Log, logging.Event{
					Summary: "control plane lost",
					Detail:  "consecutive ping failures hit the threshold; the admin control plane is unusable, flipping the agent to NotReady",
					Attrs:   []any{"error", err.Error()},
				})
			}
		} else {
			t.failures = 0
			if !t.ready.Swap(true) {
				logging.Info(t.Log, logging.Event{
					Summary: "control plane recovered",
				})
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Ready reports the latest readiness decision.
func (t *Tracker) Ready() bool {
	return t.ready.Load()
}

// Serve exposes /readyz (503 until Ready) and /healthz (process liveness) on
// addr until ctx ends.
func Serve(ctx context.Context, addr string, tracker *Tracker, log logr.Logger) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if tracker.Ready() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("admin control plane not usable"))
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	err := server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
