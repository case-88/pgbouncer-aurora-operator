// The config-agent entrypoint (init container and sidecar): flag parsing
// and the top-level run loop. All in-pod logic lives in internal/agent.
// The init container is not a separate binary or file — it is this same
// binary run with --init: render the first config, write the marker, exit.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

func main() {
	var cfg agent.Config
	var initMode bool
	var logFormat string
	var resyncInterval, statsInterval, statsTimeout time.Duration
	cfg.UserlistPath = contract.AuthFilePath
	flag.BoolVar(&initMode, "init", false,
		"render the first config and generation marker, then exit (init container)")
	flag.StringVar(&cfg.ConfigMapName, "configmap", "",
		"role ConfigMap (local-run fallback; in-cluster the DESIRED_CONFIGMAP env wins)")
	flag.StringVar(&cfg.ConfigPath, "config-path", "/etc/pgbouncer/pgbouncer.ini",
		"where the rendered ini is written for PgBouncer")
	// The marker must live on the volume shared by the init and sidecar
	// containers (the config emptyDir at /etc/pgbouncer) so the sidecar can
	// read the generation the init wrote; a dotfile so PgBouncer ignores it.
	flag.StringVar(&cfg.MarkerPath, "marker-path", "/etc/pgbouncer/.generation",
		"generation marker the init container writes and the sidecar seeds from")
	flag.StringVar(&cfg.AdminSocketDir, "admin-socket-dir", contract.SocketDir,
		"PgBouncer Unix admin socket directory (the agent connects here; no TCP)")
	flag.StringVar(&cfg.AdminHost, "admin-host", "127.0.0.1", "TCP admin host (local-run fallback when no socket dir)")
	flag.IntVar(&cfg.AdminPort, "admin-port", int(contract.DefaultListenPort), "PgBouncer admin port")
	flag.StringVar(&cfg.AdminUser, "admin-user", "pgbouncer", "PgBouncer admin user")
	flag.StringVar(&cfg.AdminDatabase, "admin-database", "pgbouncer", "PgBouncer admin pseudo-database")
	flag.IntVar(&cfg.AdminConnections, "admin-connections", 3, "admin pool size (forced up to 3: PAUSE + sweep + checks)")
	flag.StringVar(&cfg.ManagerSecretDir, "manager-secret-dir", contract.SecretMountManager, "mounted manager Secret directory")
	flag.StringVar(&cfg.UserSecretDir, "user-secret-dir", contract.SecretMountUser, "mounted user Secret directory")
	flag.DurationVar(&resyncInterval, "resync-interval", 30*time.Second,
		"backstop re-apply cadence in case a desired ConfigMap watch event is missed (the watch does the fast path)")
	flag.DurationVar(&statsInterval, "stats-interval", 30*time.Second, "SHOW DATABASES load-report cadence (published to the Pod ack annotation)")
	flag.DurationVar(&statsTimeout, "stats-timeout", 2*time.Second,
		"per-sample deadline for SHOW DATABASES; a stats sample delays a concurrent desired apply by at most this budget (kept well under a failover's tolerance), never indefinitely")
	flag.StringVar(&logFormat, "log-format", string(logging.FormatPlain),
		"log output format: plain or json")
	flag.Parse()
	format, err := logging.ParseFormat(logFormat)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --log-format: %v\n", err)
		os.Exit(2)
	}

	cfg.Namespace = os.Getenv("POD_NAMESPACE")
	cfg.PodName = os.Getenv("POD_NAME")
	// The operator's renderer sets DESIRED_CONFIGMAP on both containers; it is
	// the in-cluster source of truth for which role ConfigMap to read.
	if name := os.Getenv("DESIRED_CONFIGMAP"); name != "" {
		cfg.ConfigMapName = name
	}
	logger := logging.New(format, false).WithName("agent").WithValues(
		"namespace", cfg.Namespace,
		"pod", cfg.PodName,
	)

	// The Secrets are MOUNTED (files), not read via the API: the agent reads
	// the userlist and the admin password from the mounted directories.
	secrets := agent.MountedSecrets{ManagerDir: cfg.ManagerSecretDir, UserDir: cfg.UserSecretDir}
	cfg.AdminPassword = secrets.AdminPassword()
	// The admin account name comes from the manager Secret too — the console
	// must log in as whatever account it defines, not a hardcoded default.
	if u := secrets.AdminUsername(); u != "" {
		cfg.AdminUser = u
	}

	clientset, err := newClientset()
	if err != nil {
		logger.Error(err, "kubernetes client initialization failed")
		os.Exit(1)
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
		initLog := logger.WithName("init")
		initLog.Info("initial config render started",
			"configMap", cfg.ConfigMapName,
			"configPath", cfg.ConfigPath,
			"markerPath", cfg.MarkerPath,
			"userlistPath", cfg.UserlistPath,
		)
		if err := agent.RenderInitConfig(ctx, io, secrets, cfg.ConfigPath, cfg.MarkerPath, cfg.UserlistPath); err != nil {
			initLog.Error(err, "initial config render failed")
			os.Exit(1)
		}
		generation, err := agent.ReadMarker(cfg.MarkerPath)
		if err != nil {
			initLog.Error(err, "initial generation marker read failed")
			os.Exit(1)
		}
		initLog.Info("initial config render completed", "generation", generation)
		return
	}

	logger.Info("sidecar starting",
		"configMap", cfg.ConfigMapName,
		"resyncInterval", resyncInterval,
		"statsInterval", statsInterval,
	)
	if err := run(ctx, cfg, io, secrets, resyncInterval, statsInterval, statsTimeout, logger); err != nil {
		logger.Error(err, "sidecar stopped")
		os.Exit(1)
	}
}

// run is the sidecar loop: dial the admin pool over the Unix socket, seed the
// applied generation from the init marker (so a fresh Pod does not re-apply
// what init wrote), apply the current desired state once, then react to a
// WATCH on the role ConfigMap (a resync ticker re-applies as a backstop for a
// missed event). It also periodically reports per-host connection load. Each
// apply re-renders the userlist from the mounted Secrets so a RELOAD picks up
// rotations. A per-pass apply error is logged and retried.
func run(ctx context.Context, cfg agent.Config, io agent.KubeIO, secrets agent.MountedSecrets, resync, stats, statsTimeout time.Duration, logger logr.Logger) error {
	pool, killClient, closePool, err := agent.DialPool(ctx, cfg)
	if err != nil {
		return err
	}
	defer closePool()
	logger.WithName("admin").Info("admin connection pool ready",
		"socketDir", cfg.AdminSocketDir,
		"port", cfg.AdminPort,
		"connections", cfg.AdminConnections,
		"killClientSupported", killClient,
	)

	runner := &agent.Runner{
		Applier: agent.Applier{
			Console: agent.AdminConsole{
				Pool:                pool,
				KillClientSupported: func() bool { return killClient },
				Log:                 logger,
			},
			WriteConfig:  agent.WriteConfigFile(cfg.ConfigPath),
			Sleep:        time.Sleep,
			Now:          time.Now,
			Log:          logger,
			Secrets:      secrets,
			UserlistPath: cfg.UserlistPath,
		},
		ReadDesired: io.ReadDesired,
		PostAck:     io.PostAck,
		LogError:    func(err error) { logger.Error(err, "ack delivery failed") },
	}
	seed, err := agent.ReadMarker(cfg.MarkerPath)
	if err != nil {
		return fmt.Errorf("read generation marker: %w", err)
	}
	runner.SeedApplied(seed)
	logger.Info("applied generation seeded", "generation", seed)

	// Apply the current published state once (the watch only delivers changes).
	if err := step(ctx, runner); err != nil {
		logger.Error(err, "initial desired reconcile failed")
	} else {
		logger.Info("initial desired reconcile completed", "generation", runner.Applied())
	}

	statsTick := time.NewTicker(stats)
	defer statsTick.Stop()
	resyncTick := time.NewTicker(resync)
	defer resyncTick.Stop()

	for {
		w, werr := io.Watch(ctx)
		if werr != nil {
			// Watch could not be established: fall back to the resync cadence
			// until it recovers.
			logger.Error(werr, "desired ConfigMap watch failed")
			select {
			case <-ctx.Done():
				return nil
			case <-resyncTick.C:
				logStepError(logger, step(ctx, runner))
			case <-statsTick.C:
				reportStats(ctx, runner, statsTimeout, logger)
			}
			continue
		}
		if consumeWatch(ctx, w, runner, statsTick, resyncTick, statsTimeout, logger) {
			return nil
		}
		// The watch channel closed (server timeout, etc.): re-establish.
	}
}

// consumeWatch applies on each ConfigMap change and services the stats/resync
// tickers until the watch channel closes (returns false, re-establish) or the
// context ends (returns true).
func consumeWatch(ctx context.Context, w watch.Interface, runner *agent.Runner, statsTick, resyncTick *time.Ticker, statsTimeout time.Duration, logger logr.Logger) bool {
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return true
		case ev, ok := <-w.ResultChan():
			if !ok {
				return false
			}
			if ev.Type == watch.Added || ev.Type == watch.Modified {
				logStepError(logger, step(ctx, runner))
			}
		case <-resyncTick.C:
			logStepError(logger, step(ctx, runner))
		case <-statsTick.C:
			reportStats(ctx, runner, statsTimeout, logger)
		}
	}
}

func step(ctx context.Context, runner *agent.Runner) error {
	return runner.Step(ctx)
}

func logStepError(logger logr.Logger, err error) {
	if err != nil {
		logger.Error(err, "desired apply step failed")
	}
}

// reportStats samples under a bounded, independent deadline. It runs in the
// same select loop as apply, so a sample delays a concurrent ConfigMap event's
// apply by at most statsTimeout — bounded, never indefinite.
func reportStats(ctx context.Context, runner *agent.Runner, statsTimeout time.Duration, logger logr.Logger) {
	statsCtx, cancel := context.WithTimeout(ctx, statsTimeout)
	err := runner.ReportStats(statsCtx)
	cancel()
	if err != nil {
		logger.Error(err, "stats sample failed")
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
