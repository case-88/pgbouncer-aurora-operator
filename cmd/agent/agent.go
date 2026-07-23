// Agent dependency wiring and the top-level init or sidecar run loop.
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// start resolves runtime dependencies and selects init or sidecar execution.
func start(cfg Config) error {
	agentCfg := cfg.Agent
	logger := logging.New(cfg.LogFormat, false).WithName("agent").WithValues(
		"namespace", agentCfg.Namespace,
		"pod", agentCfg.PodName,
	)

	// Secrets are mounted files, never Kubernetes API reads.
	secrets := agent.MountedSecrets{
		ManagerDir: agentCfg.ManagerSecretDir,
		UserDir:    agentCfg.UserSecretDir,
	}
	agentCfg.AdminPassword = secrets.AdminPassword()
	if user := secrets.AdminUsername(); user != "" {
		agentCfg.AdminUser = user
	}

	clientset, err := newClientset()
	if err != nil {
		logger.Error(err, "kubernetes client initialization failed")
		return err
	}
	io := agent.KubeIO{
		Client:        clientset,
		Namespace:     agentCfg.Namespace,
		ConfigMapName: agentCfg.ConfigMapName,
		PodName:       agentCfg.PodName,
	}
	ctx := ctrl.SetupSignalHandler()

	if cfg.Init {
		return runInit(ctx, agentCfg, io, secrets, logger)
	}

	logger.Info("sidecar starting",
		"configMap", agentCfg.ConfigMapName,
		"resyncInterval", cfg.ResyncInterval,
		"statsInterval", cfg.StatsInterval,
	)
	if err := run(ctx, agentCfg, io, secrets, cfg.ResyncInterval, cfg.StatsInterval, cfg.StatsTimeout, logger); err != nil {
		logger.Error(err, "sidecar stopped")
		return err
	}
	return nil
}

// runInit renders the initial files and records the applied generation.
func runInit(ctx context.Context, cfg agent.Config, io agent.KubeIO, secrets agent.MountedSecrets, logger logr.Logger) error {
	logger = logger.WithName("init")
	logger.Info("initial config render started",
		"configMap", cfg.ConfigMapName,
		"configPath", cfg.ConfigPath,
		"markerPath", cfg.MarkerPath,
		"userlistPath", cfg.UserlistPath,
	)
	if err := agent.RenderInitConfig(ctx, io, secrets, cfg.ConfigPath, cfg.MarkerPath, cfg.UserlistPath); err != nil {
		logger.Error(err, "initial config render failed")
		return err
	}
	generation, err := agent.ReadMarker(cfg.MarkerPath)
	if err != nil {
		logger.Error(err, "initial generation marker read failed")
		return err
	}
	logger.Info("initial config render completed", "generation", generation)
	return nil
}

// run seeds the init generation, then serves desired changes and stats.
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

	// The watch only delivers changes, so apply the current state once first.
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
		w, watchErr := io.Watch(ctx)
		if watchErr != nil {
			logger.Error(watchErr, "desired ConfigMap watch failed")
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
		// A closed server watch is re-established by the next loop.
	}
}

// consumeWatch applies changes and services periodic work until watch closure.
func consumeWatch(ctx context.Context, w watch.Interface, runner *agent.Runner, statsTick, resyncTick *time.Ticker, statsTimeout time.Duration, logger logr.Logger) bool {
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return true
		case event, ok := <-w.ResultChan():
			if !ok {
				return false
			}
			if event.Type == watch.Added || event.Type == watch.Modified {
				logStepError(logger, step(ctx, runner))
			}
		case <-resyncTick.C:
			logStepError(logger, step(ctx, runner))
		case <-statsTick.C:
			reportStats(ctx, runner, statsTimeout, logger)
		}
	}
}

// step applies the latest desired generation once.
func step(ctx context.Context, runner *agent.Runner) error {
	return runner.Step(ctx)
}

// logStepError records a failed desired-state apply without stopping the loop.
func logStepError(logger logr.Logger, err error) {
	if err != nil {
		logger.Error(err, "desired apply step failed")
	}
}

// reportStats samples connection load under an independent bounded deadline.
func reportStats(ctx context.Context, runner *agent.Runner, statsTimeout time.Duration, logger logr.Logger) {
	statsCtx, cancel := context.WithTimeout(ctx, statsTimeout)
	err := runner.ReportStats(statsCtx)
	cancel()
	if err != nil {
		logger.Error(err, "stats sample failed")
	}
}

// newClientset builds the in-cluster client used for desired state and ack I/O.
func newClientset() (*kubernetes.Clientset, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(config)
}
