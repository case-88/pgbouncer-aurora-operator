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
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func main() {
	var cfg agent.Config
	var initMode bool
	var pollInterval, statsInterval, statsTimeout time.Duration
	flag.BoolVar(&initMode, "init", false,
		"render the first config and generation marker, then exit (init container)")
	flag.StringVar(&cfg.ConfigMapName, "configmap", "",
		"role ConfigMap (local-run fallback; in-cluster the DESIRED_CONFIGMAP env wins)")
	flag.StringVar(&cfg.ConfigPath, "config-path", "/etc/pgbouncer/pgbouncer.ini",
		"where the rendered ini is written for PgBouncer")
	flag.StringVar(&cfg.UserlistPath, "userlist-path", "/etc/pgbouncer/userlist.txt",
		"fallback userlist path (used until the desired payload sets auth_file)")
	// The marker must live on the volume shared by the init and sidecar
	// containers (the config emptyDir at /etc/pgbouncer) so the sidecar can
	// read the generation the init wrote; a dotfile so PgBouncer ignores it.
	flag.StringVar(&cfg.MarkerPath, "marker-path", "/etc/pgbouncer/.generation",
		"generation marker the init container writes and the sidecar seeds from")
	flag.StringVar(&cfg.AdminSocketDir, "admin-socket-dir", contract.SocketDir,
		"PgBouncer Unix admin socket directory (the agent connects here; no TCP)")
	flag.StringVar(&cfg.AdminHost, "admin-host", "127.0.0.1", "TCP admin host (local-run fallback when no socket dir)")
	flag.IntVar(&cfg.AdminPort, "admin-port", 6432, "PgBouncer admin port")
	flag.StringVar(&cfg.AdminUser, "admin-user", "pgbouncer", "PgBouncer admin user")
	flag.StringVar(&cfg.AdminDatabase, "admin-database", "pgbouncer", "PgBouncer admin pseudo-database")
	flag.IntVar(&cfg.AdminConnections, "admin-connections", 3, "admin pool size (forced up to 3: PAUSE + sweep + checks)")
	flag.StringVar(&cfg.ManagerSecretDir, "manager-secret-dir", contract.SecretMountManager, "mounted manager Secret directory")
	flag.StringVar(&cfg.UserSecretDir, "user-secret-dir", contract.SecretMountUser, "mounted user Secret directory")
	flag.DurationVar(&pollInterval, "poll-interval", 2*time.Second, "desired ConfigMap poll cadence")
	flag.DurationVar(&statsInterval, "stats-interval", 15*time.Second, "SHOW DATABASES load-report cadence")
	flag.DurationVar(&statsTimeout, "stats-timeout", 5*time.Second,
		"per-sample deadline for SHOW DATABASES so a hung query never stalls the desired poll")
	flag.Parse()

	cfg.Namespace = os.Getenv("POD_NAMESPACE")
	cfg.PodName = os.Getenv("POD_NAME")
	// The operator's renderer sets DESIRED_CONFIGMAP on both containers; it is
	// the in-cluster source of truth for which role ConfigMap to read.
	if name := os.Getenv("DESIRED_CONFIGMAP"); name != "" {
		cfg.ConfigMapName = name
	}

	// The Secrets are MOUNTED (files), not read via the API: the agent reads
	// the userlist and the admin password from the mounted directories.
	secrets := agent.MountedSecrets{ManagerDir: cfg.ManagerSecretDir, UserDir: cfg.UserSecretDir}
	cfg.AdminPassword = secrets.AdminPassword()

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

	// Init container: render the first config + userlist from the current
	// state and record the generation, then exit so PgBouncer boots on it.
	if initMode {
		if err := agent.RenderInitConfig(ctx, io, secrets, cfg.ConfigPath, cfg.MarkerPath, cfg.UserlistPath); err != nil {
			log.Fatalf("init render: %v", err)
		}
		return
	}

	if err := run(ctx, cfg, io, secrets, pollInterval, statsInterval, statsTimeout); err != nil {
		log.Fatalf("agent: %v", err)
	}
}

// run is the sidecar loop: dial the admin pool over the Unix socket, seed the
// applied generation from the init marker (so a fresh Pod does not re-apply
// what init wrote), then apply each newer generation the operator publishes
// and periodically report per-host connection load, until signalled. Each
// apply re-renders the userlist from the mounted Secrets so a RELOAD picks up
// rotations. A per-pass apply error is logged and retried on the next tick.
func run(ctx context.Context, cfg agent.Config, io agent.KubeIO, secrets agent.MountedSecrets, poll, stats, statsTimeout time.Duration) error {
	pool, killClient, closePool, err := agent.DialPool(ctx, cfg)
	if err != nil {
		return err
	}
	defer closePool()

	runner := &agent.Runner{
		Applier: agent.Applier{
			Console:      agent.AdminConsole{Pool: pool, KillClientSupported: func() bool { return killClient }},
			WriteConfig:  agent.WriteConfigFile(cfg.ConfigPath),
			Sleep:        time.Sleep,
			Now:          time.Now,
			Secrets:      secrets,
			UserlistPath: cfg.UserlistPath,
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
			// A bounded, independent deadline: a hung SHOW DATABASES must not
			// stall the desired poll (and thus a pending switch/reload).
			statsCtx, cancel := context.WithTimeout(ctx, statsTimeout)
			err := runner.ReportStats(statsCtx)
			cancel()
			if err != nil {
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
