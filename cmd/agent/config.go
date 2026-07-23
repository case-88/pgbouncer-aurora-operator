// Agent command-line and environment configuration.
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// Config holds the shared agent settings and command run mode.
type Config struct {
	Agent          agent.Config
	Init           bool
	ResyncInterval time.Duration
	StatsInterval  time.Duration
	StatsTimeout   time.Duration
	LogFormat      logging.Format
}

// LoadConfig parses flags and resolves the Pod-provided environment.
func LoadConfig() (Config, error) {
	var cfg Config
	var logFormat string
	agentCfg := &cfg.Agent

	agentCfg.UserlistPath = contract.AuthFilePath
	flag.BoolVar(&cfg.Init, "init", false,
		"render the first config and generation marker, then exit (init container)")
	flag.StringVar(&agentCfg.ConfigMapName, "configmap", "",
		"role ConfigMap (local-run fallback; in-cluster the DESIRED_CONFIGMAP env wins)")
	flag.StringVar(&agentCfg.ConfigPath, "config-path", "/etc/pgbouncer/pgbouncer.ini",
		"where the rendered ini is written for PgBouncer")
	// The marker lives on the config volume shared by the init and sidecar.
	flag.StringVar(&agentCfg.MarkerPath, "marker-path", "/etc/pgbouncer/.generation",
		"generation marker the init container writes and the sidecar seeds from")
	flag.StringVar(&agentCfg.AdminSocketDir, "admin-socket-dir", contract.SocketDir,
		"PgBouncer Unix admin socket directory (the agent connects here; no TCP)")
	flag.StringVar(&agentCfg.AdminHost, "admin-host", "127.0.0.1", "TCP admin host (local-run fallback when no socket dir)")
	flag.IntVar(&agentCfg.AdminPort, "admin-port", int(contract.DefaultListenPort), "PgBouncer admin port")
	flag.StringVar(&agentCfg.AdminUser, "admin-user", "pgbouncer", "PgBouncer admin user")
	flag.StringVar(&agentCfg.AdminDatabase, "admin-database", "pgbouncer", "PgBouncer admin pseudo-database")
	flag.IntVar(&agentCfg.AdminConnections, "admin-connections", 3, "admin pool size (forced up to 3: PAUSE + sweep + checks)")
	flag.StringVar(&agentCfg.ManagerSecretDir, "manager-secret-dir", contract.SecretMountManager, "mounted manager Secret directory")
	flag.StringVar(&agentCfg.UserSecretDir, "user-secret-dir", contract.SecretMountUser, "mounted user Secret directory")
	flag.DurationVar(&cfg.ResyncInterval, "resync-interval", 30*time.Second,
		"backstop re-apply cadence in case a desired ConfigMap watch event is missed (the watch does the fast path)")
	flag.DurationVar(&cfg.StatsInterval, "stats-interval", 30*time.Second,
		"SHOW DATABASES load-report cadence (published to the Pod ack annotation)")
	flag.DurationVar(&cfg.StatsTimeout, "stats-timeout", 2*time.Second,
		"per-sample deadline for SHOW DATABASES; a stats sample delays a concurrent desired apply by at most this budget (kept well under a failover's tolerance), never indefinitely")
	flag.StringVar(&logFormat, "log-format", string(logging.FormatPlain),
		"log output format: plain or json")
	flag.Parse()

	format, err := logging.ParseFormat(logFormat)
	if err != nil {
		return Config{}, fmt.Errorf("invalid --log-format: %w", err)
	}
	cfg.LogFormat = format

	agentCfg.Namespace = os.Getenv("POD_NAMESPACE")
	agentCfg.PodName = os.Getenv("POD_NAME")
	// The renderer-provided name is the in-cluster source of truth.
	if name := os.Getenv("DESIRED_CONFIGMAP"); name != "" {
		agentCfg.ConfigMapName = name
	}
	return cfg, nil
}
