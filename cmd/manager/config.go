// Operator command-line configuration.
package main

import (
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	appruntime "github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
	"github.com/case-88/pgbouncer-aurora-operator/internal/web"
)

type Config struct {
	MetricsAddr                           string
	ProbeAddr                             string
	EnableLeaderElection                  bool
	BaseInterval                          time.Duration
	DiscoveryInterval                     time.Duration
	DiscoveryTimeout                      time.Duration
	MonitorTimeout                        time.Duration
	MonitorInterval                       time.Duration
	StatusRefreshInterval                 time.Duration
	MaxWorkers                            int
	MonitorConnReuse                      int
	MonitorConnLifetime                   time.Duration
	BlueGreenMetadataFuncTimeout          time.Duration
	BlueGreenMetadataFuncPreparedInterval time.Duration
	BlueGreenMetadataFuncWindowInterval   time.Duration
	BlueGreenMetadataFuncIdleInterval     time.Duration
	BlueGreenSwitchTimeout                time.Duration
	BlueGreenSwitchResumeTimeout          time.Duration
	Workers                               int
	WatchNamespace                        string
	WatchNames                            string
	OperatorID                            string
	LeaderElectionID                      string
	ClaimTTL                              time.Duration
	ClaimRenew                            time.Duration
	RDSRatePerSecond                      int
	RDSAPIRegion                          string
	RDSAPITimeout                         time.Duration
	RDSRefreshInterval                    time.Duration
	RDSBlueGreenInterval                  time.Duration
	RDSImmediatePerSecond                 int
	RDSImmediateTimeout                   time.Duration
	LogFormat                             logging.Format
	LogDevelopment                        bool
}

func LoadConfig() (Config, error) {
	var cfg Config
	var logFormat string

	flag.StringVar(&cfg.MetricsAddr, "metrics-bind-address", ":8080", "metrics endpoint address")
	flag.StringVar(&cfg.ProbeAddr, "health-probe-bind-address", ":8081", "health probe endpoint address")
	flag.BoolVar(&cfg.EnableLeaderElection, "leader-elect", true, "enable leader election")
	// Cadences/timeouts common to every CR are operator flags, never CR fields.
	flag.DurationVar(&cfg.BaseInterval, "base-interval", time.Second,
		"central scheduler and RDS worker tick: the fixed rate for due CR enqueue and worker cadence")
	flag.DurationVar(&cfg.DiscoveryInterval, "discovery-interval", 3*time.Second,
		"steady SQL discovery cadence (per-CR reconcile pace)")
	flag.DurationVar(&cfg.DiscoveryTimeout, "discovery-timeout", 3*time.Second,
		"per-attempt SQL discovery timeout")
	flag.DurationVar(&cfg.MonitorTimeout, "monitor-timeout", 3*time.Second,
		"per-host direct check timeout")
	flag.DurationVar(&cfg.MonitorInterval, "monitor-interval", 10*time.Second,
		"steady per-CR direct monitor cadence; fast control windows request extra probes")
	flag.DurationVar(&cfg.StatusRefreshInterval, "status-refresh-interval", web.DefaultRefreshInterval,
		"status page snapshot cadence: one CR list per tick, also served to the browser as its poll interval")
	flag.IntVar(&cfg.MaxWorkers, "max-workers", observe.DefaultMaxWorkers,
		"worker count for each isolated observation executor")
	flag.IntVar(&cfg.MonitorConnReuse, "monitor-conn-reuse", observe.DefaultMonitorConnReuse,
		"probes served by one pooled monitor connection before it reconnects")
	flag.DurationVar(&cfg.MonitorConnLifetime, "monitor-conn-lifetime", observe.DefaultMonitorConnLifetime,
		"maximum age of a pooled monitor connection before it reconnects")
	flag.DurationVar(&cfg.BlueGreenMetadataFuncTimeout, "bluegreen-metadata-func-timeout", observe.DefaultMetadataFuncTimeout,
		"whole-call timeout for one source/Green metadata function observation")
	flag.DurationVar(&cfg.BlueGreenMetadataFuncPreparedInterval, "bluegreen-metadata-func-prepared-interval", observe.DefaultMetadataFuncPreparedInterval,
		"fast-switchover metadata check cadence while a blue/green deployment is prepared")
	flag.DurationVar(&cfg.BlueGreenMetadataFuncWindowInterval, "bluegreen-metadata-func-window-interval", observe.DefaultMetadataFuncWindowInterval,
		"fast-switchover metadata check cadence while a blue/green window is open")
	flag.DurationVar(&cfg.BlueGreenMetadataFuncIdleInterval, "bluegreen-metadata-func-idle-interval", observe.DefaultMetadataFuncIdleInterval,
		"fast-switchover metadata check cadence with no blue/green deployment")
	flag.DurationVar(&cfg.BlueGreenSwitchTimeout, "bluegreen-switch-timeout", control.DefaultBlueGreenSwitchTimeout,
		"hard ceiling measured from the actual Green writer publish")
	flag.DurationVar(&cfg.BlueGreenSwitchResumeTimeout, "bluegreen-switch-resume-timeout", control.DefaultBlueGreenSwitchResumeTimeout,
		"maximum time an acknowledged writer hold waits for the Green writer to open")
	flag.IntVar(&cfg.Workers, "workers", 4,
		"per-CR reconcile concurrency (MaxConcurrentReconciles)")
	flag.StringVar(&cfg.WatchNamespace, "watch-namespace", "",
		"restrict the operator to one namespace (empty = all namespaces)")
	flag.StringVar(&cfg.WatchNames, "watch-names", "",
		"comma-separated CR names to manage (empty = every PgBouncerAurora)")
	// Runtime ownership identity: identity auto-derives from the Pod ->
	// ReplicaSet -> Deployment owner chain; both overrides are required
	// together only when that chain is unreadable (e.g. running off-cluster).
	flag.StringVar(&cfg.OperatorID, "operator-id", "",
		"explicit operator Deployment identity (<namespace>/<deployment>); required together with --leader-election-id when the owner chain is unreadable")
	flag.StringVar(&cfg.LeaderElectionID, "leader-election-id", "",
		"explicit leader-election Lease name; required together with --operator-id when the owner chain is unreadable")
	flag.DurationVar(&cfg.ClaimTTL, "claim-ttl", appruntime.DefaultClaimTTL,
		"per-CR runtime ownership claim Lease TTL (minimum 10s)")
	flag.DurationVar(&cfg.ClaimRenew, "claim-renew", appruntime.DefaultClaimRenew,
		"claim heartbeat cadence (minimum 1s, clamped to half the TTL)")
	flag.IntVar(&cfg.RDSRatePerSecond, "rds-api-per-second", observe.DefaultRDSRatePerSecond,
		"operator-wide ceiling on synchronous RDS API observations per second")
	flag.StringVar(&cfg.RDSAPIRegion, "rds-api-region", "",
		"AWS region for all RDS API calls (empty uses the AWS SDK default region chain)")
	flag.DurationVar(&cfg.RDSAPITimeout, "rds-api-timeout", observe.DefaultRDSTimeout,
		"per-attempt timeout for all RDS API observations")
	flag.DurationVar(&cfg.RDSRefreshInterval, "rds-api-interval", observe.DefaultRDSRefreshInterval,
		"steady per-cluster RDS observation cadence (also the status.rds cache freshness window)")
	flag.DurationVar(&cfg.RDSBlueGreenInterval, "rds-api-bluegreen-interval", observe.DefaultRDSBlueGreenInterval,
		"separate blue/green describe cadence (and its cache freshness window)")
	flag.IntVar(&cfg.RDSImmediatePerSecond, "rds-api-immediate-per-second", observe.DefaultRDSImmediatePerSecond,
		"maximum immediate RDS tickets granted per cluster per second")
	flag.DurationVar(&cfg.RDSImmediateTimeout, "rds-api-immediate-timeout", observe.DefaultRDSImmediateTimeout,
		"whole-call timeout for one immediate RDS observation")
	flag.StringVar(&logFormat, "log-format", string(logging.FormatPlain),
		"log output format: plain or json")
	flag.BoolVar(&cfg.LogDevelopment, "log-development", false,
		"enable V(1) diagnostic logs")
	flag.Parse()

	format, err := logging.ParseFormat(logFormat)
	if err != nil {
		return Config{}, fmt.Errorf("invalid --log-format: %w", err)
	}
	if cfg.RDSImmediatePerSecond <= 0 {
		return Config{}, fmt.Errorf("--rds-api-immediate-per-second must be greater than zero")
	}
	if cfg.RDSImmediateTimeout <= 0 {
		return Config{}, fmt.Errorf("--rds-api-immediate-timeout must be greater than zero")
	}
	if cfg.BlueGreenMetadataFuncTimeout <= 0 {
		return Config{}, fmt.Errorf("--bluegreen-metadata-func-timeout must be greater than zero")
	}
	if cfg.MaxWorkers <= 0 {
		return Config{}, fmt.Errorf("--max-workers must be greater than zero")
	}
	cfg.LogFormat = format
	return cfg, nil
}

// splitNames parses the comma-separated --watch-names value.
func splitNames(raw string) []string {
	if raw == "" {
		return nil
	}
	var names []string
	for _, name := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			names = append(names, trimmed)
		}
	}
	return names
}
