// The config-agent entrypoint (init container and sidecar): flag parsing
// and the top-level run loop. All in-pod logic lives in internal/agent.
// The init container is not a separate binary or file — it is this same
// binary run with --init: render the first config, write the marker, exit.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
)

func main() {
	var cfg agent.Config
	var initMode bool
	var pollInterval, statsInterval time.Duration
	flag.BoolVar(&initMode, "init", false,
		"render the first config and generation marker, then exit (init container)")
	flag.StringVar(&cfg.ConfigMapName, "configmap", "",
		"role ConfigMap carrying the desired payload (<cr>-writer / <cr>-reader)")
	flag.StringVar(&cfg.ConfigPath, "config-path", "/etc/pgbouncer/pgbouncer.ini",
		"where the rendered ini is written for PgBouncer")
	flag.StringVar(&cfg.MarkerPath, "marker-path", "/var/run/pgbouncer-aurora/generation",
		"generation marker the init container writes and the sidecar seeds from")
	flag.StringVar(&cfg.AdminHost, "admin-host", "127.0.0.1", "PgBouncer admin host (same-pod localhost)")
	flag.IntVar(&cfg.AdminPort, "admin-port", 6432, "PgBouncer admin port")
	flag.StringVar(&cfg.AdminUser, "admin-user", "pgbouncer", "PgBouncer admin user")
	flag.StringVar(&cfg.AdminDatabase, "admin-database", "pgbouncer", "PgBouncer admin pseudo-database")
	flag.IntVar(&cfg.AdminConnections, "admin-connections", 2, "admin pool size (forced up to 2)")
	flag.DurationVar(&pollInterval, "poll-interval", 2*time.Second, "desired ConfigMap poll cadence")
	flag.DurationVar(&statsInterval, "stats-interval", 15*time.Second, "SHOW DATABASES load-report cadence")
	flag.Parse()

	cfg.Namespace = os.Getenv("POD_NAMESPACE")
	cfg.PodName = os.Getenv("POD_NAME")
	cfg.AdminPassword = os.Getenv("PGBOUNCER_ADMIN_PASSWORD")

	clientset, err := newClientset()
	if err != nil {
		log.Fatalf("kubernetes client: %v", err)
	}
	io := agent.KubeIO{
		Client:        clientset,
		Namespace:     cfg.Namespace,
		ConfigMapName: cfg.ConfigMapName,
		PodName:       cfg.PodName,
	}

	ctx := ctrl.SetupSignalHandler()

	// Init container: render the first config from the current published
	// payload and record its generation, then exit so PgBouncer boots on it.
	if initMode {
		if err := agent.RenderInitConfig(ctx, io, cfg.ConfigPath, cfg.MarkerPath); err != nil {
			log.Fatalf("init render: %v", err)
		}
		return
	}

	if err := run(ctx, cfg, io, pollInterval, statsInterval); err != nil {
		log.Fatalf("agent: %v", err)
	}
}

// run is the sidecar loop: dial the admin pool, seed the applied generation
// from the init marker (so a fresh Pod does not re-apply what init wrote),
// then apply each newer generation the operator publishes and periodically
// report per-host connection load, until signalled. A per-pass apply error
// is logged and retried on the next tick — the operator's T2 reclaim catches
// a Pod that never converges.
func run(ctx context.Context, cfg agent.Config, io agent.KubeIO, poll, stats time.Duration) error {
	pool, killClient, closePool, err := agent.DialPool(ctx, cfg)
	if err != nil {
		return err
	}
	defer closePool()

	runner := &agent.Runner{
		Applier: agent.Applier{
			Console:     agent.AdminConsole{Pool: pool, KillClientSupported: func() bool { return killClient }},
			WriteConfig: agent.WriteConfigFile(cfg.ConfigPath),
			Sleep:       time.Sleep,
			Now:         time.Now,
		},
		ReadDesired: io.ReadDesired,
		PostAck:     io.PostAck,
	}
	seed, err := agent.ReadMarker(cfg.MarkerPath)
	if err != nil {
		return fmt.Errorf("read generation marker: %w", err)
	}
	runner.SeedApplied(seed)

	pollTick := time.NewTicker(poll)
	defer pollTick.Stop()
	statsTick := time.NewTicker(stats)
	defer statsTick.Stop()
	for {
		if err := runner.Step(ctx); err != nil {
			log.Printf("apply step: %v", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-pollTick.C:
		case <-statsTick.C:
			if err := runner.ReportStats(ctx); err != nil {
				log.Printf("stats sample: %v", err)
			}
		}
	}
}

// newClientset builds the in-cluster typed client the sidecar uses to read
// its role ConfigMap and patch the ack onto its own Pod.
func newClientset() (*kubernetes.Clientset, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(config)
}
