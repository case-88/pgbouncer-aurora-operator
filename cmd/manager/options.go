package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	oplogging "github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	oprt "github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
	"github.com/case-88/pgbouncer-aurora-operator/internal/statuspage"
)

// Option defaults and clamps for the operator process.
const (
	defaultMaxConcurrentReconciles  = 64
	defaultAWSAPIQPS                = 1
	defaultAWSAPIBurst              = 1
	defaultWorkersPerCR             = 10
	defaultRDSMetadataRefresh       = time.Minute
	defaultBlueGreenMetadataRefresh = 5 * time.Minute
	defaultKubernetesAPITimeout     = 10 * time.Second
	defaultLeaderElectionID         = "pgbouncer-aurora-operator.pgbouncer-aurora.io"
	minRDSMetadataCacheTTL          = 5 * time.Minute
	minRDSMetadataRefresh           = 10 * time.Second
)

// rawOptions holds flag values exactly as given on the command line, before
// environment fallbacks and clamping are applied.
type rawOptions struct {
	metricsAddr                      string
	probeAddr                        string
	enableLeaderElection             bool
	leaderElectionID                 string
	operatorID                       string
	awsRegion                        string
	watchNamespace                   string
	watchNames                       watchNameListFlag
	maxConcurrentReconciles          int
	rdsMetadataRefreshInterval       time.Duration
	blueGreenMetadataRefreshInterval time.Duration
	resyncPeriod                     time.Duration
	reconcileMinInterval             time.Duration
	awsAPIQPS                        float64
	awsAPIBurst                      int
	schedulerTick                    time.Duration
	workersPerCR                     int
	statusRefreshMinInterval         time.Duration
	statusRecentWindow               time.Duration
	kubernetesAPITimeout             time.Duration
	operatorClaimTTL                 time.Duration
	operatorClaimRenewInterval       time.Duration
	agentImage                       string
	logFormat                        string
	zapDevel                         bool
}

// options is the fully resolved runtime configuration: flags first, then
// environment variables, then defaults, with clamps applied.
type options struct {
	metricsAddr                      string
	probeAddr                        string
	enableLeaderElection             bool
	leaderElectionIDFlag             string
	operatorIDFlag                   string
	awsRegion                        string
	watchNamespace                   string
	watchTarget                      string
	maxConcurrentReconciles          int
	rdsMetadataRefreshInterval       time.Duration
	blueGreenMetadataRefreshInterval time.Duration
	resyncPeriod                     time.Duration
	reconcileMinInterval             time.Duration
	awsAPIQPS                        float64
	awsAPIBurst                      int
	schedulerTick                    time.Duration
	workersPerCR                     int
	statusRefreshMinInterval         time.Duration
	statusRecentWindow               time.Duration
	kubernetesAPITimeout             time.Duration
	operatorClaimTTL                 time.Duration
	operatorClaimRenewInterval       time.Duration
	agentImage                       string
	logFormat                        string
	zapDevel                         bool
}

// parseFlags declares and parses the operator's command line.
func parseFlags() rawOptions {
	var raw rawOptions
	flag.StringVar(&raw.metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&raw.probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&raw.enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	flag.StringVar(&raw.leaderElectionID, "leader-election-id", "", "Leader election lease ID. Defaults to LEADER_ELECTION_ID, detected Deployment identity, or the built-in stable ID.")
	flag.StringVar(&raw.operatorID, "operator-id", "", "Stable operator identity for PgBouncerAurora ownership claims. Defaults to OPERATOR_ID, detected Deployment identity, or the leader election ID.")
	flag.StringVar(&raw.awsRegion, "aws-region", "", "AWS region for RDS metadata lookups.")
	flag.StringVar(&raw.watchNamespace, "watch-namespace", "", "Namespace to watch. Defaults to WATCH_NAMESPACE. Empty is invalid.")
	flag.Var(&raw.watchNames, "watch-names", "Comma-separated PgBouncerAurora resource names to watch. Can be repeated. Defaults to WATCH_NAMES. Empty or * watches all resources in the namespace.")
	flag.IntVar(&raw.maxConcurrentReconciles, "max-concurrent-reconciles", defaultMaxConcurrentReconciles, "Advanced: maximum number of concurrent PgBouncerAurora reconciles.")
	flag.DurationVar(&raw.rdsMetadataRefreshInterval, "rds-metadata-refresh-interval", 0, "Shared RDS metadata refresh interval. Defaults to RDS_METADATA_REFRESH_INTERVAL or 1m; values below 10s are clamped.")
	flag.DurationVar(&raw.blueGreenMetadataRefreshInterval, "blue-green-metadata-refresh-interval", 0, "Independent Blue/Green deployment metadata refresh interval. Defaults to BLUE_GREEN_METADATA_REFRESH_INTERVAL or 5m; values below 10s are clamped.")
	flag.DurationVar(&raw.resyncPeriod, "resync-period", 0, "Controller cache resync period. Defaults to RESYNC_PERIOD or 60s.")
	flag.DurationVar(&raw.reconcileMinInterval, "reconcile-min-interval", 0, "Minimum interval between heavy reconciles for the same PgBouncerAurora CR. Defaults to RECONCILE_MIN_INTERVAL or 1s.")
	flag.Float64Var(&raw.awsAPIQPS, "aws-api-qps", 0, "Defensive AWS API rate limit QPS. Defaults to AWS_API_QPS or 1.")
	flag.IntVar(&raw.awsAPIBurst, "aws-api-burst", 0, "Defensive AWS API rate limit burst. Defaults to AWS_API_BURST or 1.")
	flag.DurationVar(&raw.schedulerTick, "scheduler-tick", 0, "Discovery/monitor scheduler tick. Defaults to SCHEDULER_TICK or 1s.")
	flag.IntVar(&raw.workersPerCR, "workers-per-cr", 0, "Maximum concurrent backend monitor probes per PgBouncerAurora CR. Defaults to WORKERS_PER_CR or 10.")
	flag.DurationVar(&raw.statusRefreshMinInterval, "status-refresh-min-interval", 0, "Minimum interval for refreshing the cached /status snapshot. Defaults to STATUS_REFRESH_MIN_INTERVAL or 5s.")
	flag.DurationVar(&raw.statusRecentWindow, "status-recent-window", 0, "Window for highlighting recently changed /status items. Defaults to STATUS_RECENT_WINDOW or 1m; clamped to 1m..24h.")
	flag.DurationVar(&raw.kubernetesAPITimeout, "k8s-api-timeout", 0, "Kubernetes API request timeout. Defaults to K8S_API_TIMEOUT or 10s.")
	flag.DurationVar(&raw.operatorClaimTTL, "operator-claim-ttl", 0, "Lease duration for PgBouncerAurora ownership claims. Defaults to OPERATOR_CLAIM_TTL or 60s.")
	flag.DurationVar(&raw.operatorClaimRenewInterval, "operator-claim-renew-interval", 0, "Renew interval for PgBouncerAurora ownership claims. Defaults to OPERATOR_CLAIM_RENEW_INTERVAL or 10s.")
	flag.StringVar(&raw.agentImage, "agent-image", "", "Image the writer's config-agent containers run (normally the operator's own image). Defaults to AGENT_IMAGE, then to the operator's own container image detected from its Pod.")
	flag.StringVar(&raw.logFormat, "log-format", "", "Log encoder: pretty (human-readable single line, default) or json (structured, for log pipelines). Defaults to LOG_FORMAT or pretty.")
	flag.BoolVar(&raw.zapDevel, "zap-devel", false, "Enable development-mode logging (lowers level so V(1) trace lines are shown).")
	flag.Parse()
	return raw
}

// resolveOptions applies environment fallbacks, defaults, clamps, and
// validation. It performs no I/O and no logging so option handling stays
// testable and separate from process wiring.
func resolveOptions(raw rawOptions) (options, error) {
	opts := options{
		metricsAddr:             raw.metricsAddr,
		probeAddr:               raw.probeAddr,
		enableLeaderElection:    raw.enableLeaderElection,
		leaderElectionIDFlag:    raw.leaderElectionID,
		operatorIDFlag:          raw.operatorID,
		awsRegion:               raw.awsRegion,
		maxConcurrentReconciles: raw.maxConcurrentReconciles,
		agentImage:              effectiveString(raw.agentImage, "AGENT_IMAGE"),
		logFormat:               effectiveLogFormat(raw.logFormat),
		zapDevel:                raw.zapDevel,
	}
	opts.watchNamespace = effectiveWatchNamespace(raw.watchNamespace)
	opts.watchTarget = effectiveWatchNames(raw.watchNames.String(), raw.watchNames.IsSet())
	if err := validateWatchNamespace(opts.watchNamespace); err != nil {
		return options{}, fmt.Errorf("invalid watch namespace: %w", err)
	}
	var err error
	if opts.resyncPeriod, err = effectiveDuration(raw.resyncPeriod, "RESYNC_PERIOD", time.Minute); err != nil {
		return options{}, fmt.Errorf("invalid resync period: %w", err)
	}
	if opts.rdsMetadataRefreshInterval, err = effectiveRDSMetadataRefreshInterval(raw.rdsMetadataRefreshInterval); err != nil {
		return options{}, fmt.Errorf("invalid RDS metadata refresh interval: %w", err)
	}
	if opts.blueGreenMetadataRefreshInterval, err = effectiveBlueGreenMetadataRefreshInterval(raw.blueGreenMetadataRefreshInterval); err != nil {
		return options{}, fmt.Errorf("invalid Blue/Green metadata refresh interval: %w", err)
	}
	if opts.reconcileMinInterval, err = effectiveDuration(raw.reconcileMinInterval, "RECONCILE_MIN_INTERVAL", time.Second); err != nil {
		return options{}, fmt.Errorf("invalid reconcile minimum interval: %w", err)
	}
	if opts.awsAPIQPS, err = effectiveFloat(raw.awsAPIQPS, "AWS_API_QPS", defaultAWSAPIQPS); err != nil {
		return options{}, fmt.Errorf("invalid AWS API QPS: %w", err)
	}
	if opts.awsAPIBurst, err = effectiveInt(raw.awsAPIBurst, "AWS_API_BURST", defaultAWSAPIBurst); err != nil {
		return options{}, fmt.Errorf("invalid AWS API burst: %w", err)
	}
	if opts.schedulerTick, err = effectiveDuration(raw.schedulerTick, "SCHEDULER_TICK", time.Second); err != nil {
		return options{}, fmt.Errorf("invalid scheduler tick: %w", err)
	}
	if opts.workersPerCR, err = effectiveInt(raw.workersPerCR, "WORKERS_PER_CR", defaultWorkersPerCR); err != nil {
		return options{}, fmt.Errorf("invalid workers per CR: %w", err)
	}
	if opts.statusRefreshMinInterval, err = effectiveStatusRefreshMinInterval(raw.statusRefreshMinInterval); err != nil {
		return options{}, fmt.Errorf("invalid status refresh minimum interval: %w", err)
	}
	if opts.statusRecentWindow, err = effectiveStatusRecentWindow(raw.statusRecentWindow); err != nil {
		return options{}, fmt.Errorf("invalid status recent window: %w", err)
	}
	if opts.kubernetesAPITimeout, err = effectiveDuration(raw.kubernetesAPITimeout, "K8S_API_TIMEOUT", defaultKubernetesAPITimeout); err != nil {
		return options{}, fmt.Errorf("invalid Kubernetes API timeout: %w", err)
	}
	if opts.operatorClaimTTL, err = effectiveOperatorClaimTTL(raw.operatorClaimTTL); err != nil {
		return options{}, fmt.Errorf("invalid operator claim TTL: %w", err)
	}
	if opts.operatorClaimRenewInterval, err = effectiveOperatorClaimRenewInterval(raw.operatorClaimRenewInterval, opts.operatorClaimTTL); err != nil {
		return options{}, fmt.Errorf("invalid operator claim renew interval: %w", err)
	}
	return opts, nil
}

func effectiveString(flagValue, envName string) string {
	if value := strings.TrimSpace(flagValue); value != "" {
		return value
	}
	return strings.TrimSpace(os.Getenv(envName))
}

func effectiveLogFormat(flagValue string) string {
	if value := strings.TrimSpace(flagValue); value != "" {
		return oplogging.Normalize(value)
	}
	return oplogging.Normalize(os.Getenv("LOG_FORMAT"))
}

func effectiveWatchNamespace(flagValue string) string {
	if namespace := strings.TrimSpace(flagValue); namespace != "" {
		return namespace
	}
	return strings.TrimSpace(os.Getenv("WATCH_NAMESPACE"))
}

func effectiveWatchNames(flagValue string, flagSet bool) string {
	if flagSet {
		if names := normalizeWatchNames(flagValue); names != "" {
			return names
		}
		return "*"
	}
	if names := normalizeWatchNames(os.Getenv("WATCH_NAMES")); names != "" {
		return names
	}
	return "*"
}

func effectiveLeaderElectionID(flagValue string, detected deploymentIdentity) (string, string) {
	if value := strings.TrimSpace(flagValue); value != "" {
		return value, "flag"
	}
	if value := strings.TrimSpace(os.Getenv("LEADER_ELECTION_ID")); value != "" {
		return value, "env"
	}
	if value := strings.TrimSpace(detected.LeaderElectionID); value != "" {
		return value, "deployment"
	}
	return defaultLeaderElectionID, "fallback"
}

func effectiveOperatorID(flagValue string, detected deploymentIdentity, leaderElectionID string) (string, string) {
	if value := strings.TrimSpace(flagValue); value != "" {
		return value, "flag"
	}
	if value := strings.TrimSpace(os.Getenv("OPERATOR_ID")); value != "" {
		return value, "env"
	}
	if value := strings.TrimSpace(detected.OperatorID); value != "" {
		return value, "deployment"
	}
	if value := strings.TrimSpace(leaderElectionID); value != "" {
		return value, "leader-election-id"
	}
	return defaultLeaderElectionID, "fallback"
}

type watchNameListFlag struct {
	values []string
	set    bool
}

func (f *watchNameListFlag) String() string {
	return normalizeWatchNames(strings.Join(f.values, ","))
}

func (f *watchNameListFlag) IsSet() bool {
	return f.set
}

func (f *watchNameListFlag) Set(value string) error {
	f.set = true
	merged := normalizeWatchNames(strings.Join([]string{f.String(), value}, ","))
	if merged == "" {
		f.values = nil
		return nil
	}
	f.values = strings.Split(merged, ",")
	return nil
}

func normalizeWatchNames(value string) string {
	parts := strings.Split(value, ",")
	names := make([]string, 0, len(parts))
	seen := map[string]struct{}{}
	for _, part := range parts {
		name := strings.TrimSpace(part)
		if name == "" {
			continue
		}
		if name == "*" {
			return "*"
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	return strings.Join(names, ",")
}

func validateWatchNamespace(namespace string) error {
	if namespace == "" {
		return fmt.Errorf("WATCH_NAMESPACE or --watch-namespace must be set")
	}
	if namespace == metav1.NamespaceAll {
		return fmt.Errorf("cluster-wide watch is not supported")
	}
	if strings.Contains(namespace, ",") {
		return fmt.Errorf("multi-namespace watch is not supported: %q", namespace)
	}
	return nil
}

func effectiveDuration(flagValue time.Duration, envName string, defaultValue time.Duration) (time.Duration, error) {
	if flagValue > 0 {
		return flagValue, nil
	}
	value := strings.TrimSpace(os.Getenv(envName))
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", envName, value, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be positive: %s", envName, value)
	}
	return parsed, nil
}

func effectiveStatusRefreshMinInterval(flagValue time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "STATUS_REFRESH_MIN_INTERVAL", statuspage.DefaultRefreshMinInterval)
	if err != nil {
		return 0, err
	}
	return statuspage.ClampRefreshMinInterval(value), nil
}

func effectiveRDSMetadataRefreshInterval(flagValue time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "RDS_METADATA_REFRESH_INTERVAL", defaultRDSMetadataRefresh)
	if err != nil {
		return 0, err
	}
	if value < minRDSMetadataRefresh {
		return minRDSMetadataRefresh, nil
	}
	return value, nil
}

func effectiveBlueGreenMetadataRefreshInterval(flagValue time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "BLUE_GREEN_METADATA_REFRESH_INTERVAL", defaultBlueGreenMetadataRefresh)
	if err != nil {
		return 0, err
	}
	if value < minRDSMetadataRefresh {
		return minRDSMetadataRefresh, nil
	}
	return value, nil
}

func rdsMetadataCacheTTL(refreshInterval time.Duration) time.Duration {
	ttl := 3 * refreshInterval
	if ttl < minRDSMetadataCacheTTL {
		return minRDSMetadataCacheTTL
	}
	return ttl
}

func effectiveOperatorClaimTTL(flagValue time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "OPERATOR_CLAIM_TTL", oprt.DefaultOperatorClaimDuration)
	if err != nil {
		return 0, err
	}
	return oprt.NormalizeOperatorClaimDuration(value), nil
}

func effectiveOperatorClaimRenewInterval(flagValue time.Duration, ttl time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "OPERATOR_CLAIM_RENEW_INTERVAL", oprt.DefaultOperatorClaimRenew)
	if err != nil {
		return 0, err
	}
	return oprt.NormalizeOperatorClaimRenewInterval(value, ttl), nil
}

func effectiveStatusRecentWindow(flagValue time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "STATUS_RECENT_WINDOW", statuspage.DefaultRecentWindow)
	if err != nil {
		return 0, err
	}
	return statuspage.ClampRecentWindow(value), nil
}

func effectiveFloat(flagValue float64, envName string, defaultValue float64) (float64, error) {
	if flagValue > 0 {
		return flagValue, nil
	}
	value := strings.TrimSpace(os.Getenv(envName))
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", envName, value, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be positive: %s", envName, value)
	}
	return parsed, nil
}

func effectiveInt(flagValue int, envName string, defaultValue int) (int, error) {
	if flagValue > 0 {
		return flagValue, nil
	}
	value := strings.TrimSpace(os.Getenv(envName))
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", envName, value, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be positive: %s", envName, value)
	}
	return parsed, nil
}
