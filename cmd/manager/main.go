package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/time/rate"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/controller"
	auroradiscovery "github.com/case-88/pgbouncer-aurora-operator/internal/discovery"
	oplogging "github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	pgmonitor "github.com/case-88/pgbouncer-aurora-operator/internal/monitor"
	"github.com/case-88/pgbouncer-aurora-operator/internal/postgres"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	"github.com/case-88/pgbouncer-aurora-operator/internal/statuspage"
)

var scheme = runtime.NewScheme()

const (
	defaultMaxConcurrentReconciles = 64
	defaultAWSAPIQPS               = 1
	defaultAWSAPIBurst             = 1
	defaultWorkersPerCR            = 10
	defaultRDSMetadataRefresh      = time.Minute
	defaultKubernetesAPITimeout    = 10 * time.Second
	defaultLeaderElectionID        = "pgbouncer-aurora-operator.pgbouncer-aurora.io"
	minRDSMetadataCacheTTL         = 5 * time.Minute
	minRDSMetadataRefresh          = 10 * time.Second
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(appsv1.AddToScheme(scheme))
	utilruntime.Must(coordinationv1.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var probeAddr string
	var enableLeaderElection bool
	var leaderElectionID string
	var operatorID string
	var awsRegion string
	var watchNamespace string
	var watchNames watchNameListFlag
	var maxConcurrentReconciles int
	var rdsMetadataRefreshInterval time.Duration
	var resyncPeriod time.Duration
	var reconcileMinInterval time.Duration
	var awsAPIQPS float64
	var awsAPIBurst int
	var schedulerTick time.Duration
	var workersPerCR int
	var statusRefreshMinInterval time.Duration
	var statusRecentWindow time.Duration
	var kubernetesAPITimeout time.Duration
	var operatorClaimTTL time.Duration
	var operatorClaimRenewInterval time.Duration
	var logFormat string
	var zapDevel bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	flag.StringVar(&leaderElectionID, "leader-election-id", "", "Leader election lease ID. Defaults to LEADER_ELECTION_ID, detected Deployment identity, or the built-in stable ID.")
	flag.StringVar(&operatorID, "operator-id", "", "Stable operator identity for PgBouncerAurora ownership claims. Defaults to OPERATOR_ID, detected Deployment identity, or the leader election ID.")
	flag.StringVar(&awsRegion, "aws-region", "", "AWS region for RDS metadata lookups.")
	flag.StringVar(&watchNamespace, "watch-namespace", "", "Namespace to watch. Defaults to WATCH_NAMESPACE. Empty is invalid.")
	flag.Var(&watchNames, "watch-names", "Comma-separated PgBouncerAurora resource names to watch. Can be repeated. Defaults to WATCH_NAMES. Empty or * watches all resources in the namespace.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", defaultMaxConcurrentReconciles, "Advanced: maximum number of concurrent PgBouncerAurora reconciles.")
	flag.DurationVar(&rdsMetadataRefreshInterval, "rds-metadata-refresh-interval", 0, "Shared RDS metadata refresh interval. Defaults to RDS_METADATA_REFRESH_INTERVAL or 1m; values below 10s are clamped.")
	flag.DurationVar(&resyncPeriod, "resync-period", 0, "Controller cache resync period. Defaults to RESYNC_PERIOD or 60s.")
	flag.DurationVar(&reconcileMinInterval, "reconcile-min-interval", 0, "Minimum interval between heavy reconciles for the same PgBouncerAurora CR. Defaults to RECONCILE_MIN_INTERVAL or 1s.")
	flag.Float64Var(&awsAPIQPS, "aws-api-qps", 0, "Defensive AWS API rate limit QPS. Defaults to AWS_API_QPS or 1.")
	flag.IntVar(&awsAPIBurst, "aws-api-burst", 0, "Defensive AWS API rate limit burst. Defaults to AWS_API_BURST or 1.")
	flag.DurationVar(&schedulerTick, "scheduler-tick", 0, "Discovery/monitor scheduler tick. Defaults to SCHEDULER_TICK or 1s.")
	flag.IntVar(&workersPerCR, "workers-per-cr", 0, "Maximum concurrent backend monitor probes per PgBouncerAurora CR. Defaults to WORKERS_PER_CR or 10.")
	flag.DurationVar(&statusRefreshMinInterval, "status-refresh-min-interval", 0, "Minimum interval for refreshing the cached /status snapshot. Defaults to STATUS_REFRESH_MIN_INTERVAL or 5s.")
	flag.DurationVar(&statusRecentWindow, "status-recent-window", 0, "Window for highlighting recently changed /status items. Defaults to STATUS_RECENT_WINDOW or 1m; clamped to 1m..24h.")
	flag.DurationVar(&kubernetesAPITimeout, "k8s-api-timeout", 0, "Kubernetes API request timeout. Defaults to K8S_API_TIMEOUT or 10s.")
	flag.DurationVar(&operatorClaimTTL, "operator-claim-ttl", 0, "Lease duration for PgBouncerAurora ownership claims. Defaults to OPERATOR_CLAIM_TTL or 60s.")
	flag.DurationVar(&operatorClaimRenewInterval, "operator-claim-renew-interval", 0, "Renew interval for PgBouncerAurora ownership claims. Defaults to OPERATOR_CLAIM_RENEW_INTERVAL or 10s.")
	flag.StringVar(&logFormat, "log-format", "", "Log encoder: pretty (human-readable single line, default) or json (structured, for log pipelines). Defaults to LOG_FORMAT or pretty.")
	flag.BoolVar(&zapDevel, "zap-devel", false, "Enable development-mode logging (lowers level so V(1) trace lines are shown).")
	flag.Parse()

	logFormat = effectiveLogFormat(logFormat)
	rootLogger := oplogging.New(logFormat, zapDevel)
	ctrl.SetLogger(rootLogger)
	// Route klog (client-go leader election, etc.) through the same logger so
	// those lines share our format instead of klog's native "I0705 ..." text.
	klog.SetLogger(rootLogger)
	watchNamespace = effectiveWatchNamespace(watchNamespace)
	watchTarget := effectiveWatchNames(watchNames.String(), watchNames.IsSet())
	if err := validateWatchNamespace(watchNamespace); err != nil {
		ctrl.Log.Error(err, "invalid watch namespace")
		os.Exit(1)
	}
	// The operator is namespace-scoped, so the namespace is stated once here (in
	// the message, since per-line namespace fields are suppressed by the pretty
	// encoder) instead of repeated on every reconcile/scheduler line.
	ctrl.Log.Info(fmt.Sprintf("operator starting in namespace %q", watchNamespace),
		"watchName", watchTarget,
		"logFormat", logFormat,
	)
	resyncPeriod, err := effectiveDuration(resyncPeriod, "RESYNC_PERIOD", time.Minute)
	if err != nil {
		ctrl.Log.Error(err, "invalid resync period")
		os.Exit(1)
	}
	rdsMetadataRefreshInterval, err = effectiveRDSMetadataRefreshInterval(rdsMetadataRefreshInterval)
	if err != nil {
		ctrl.Log.Error(err, "invalid RDS metadata refresh interval")
		os.Exit(1)
	}
	reconcileMinInterval, err = effectiveDuration(reconcileMinInterval, "RECONCILE_MIN_INTERVAL", time.Second)
	if err != nil {
		ctrl.Log.Error(err, "invalid reconcile minimum interval")
		os.Exit(1)
	}
	awsAPIQPS, err = effectiveFloat(awsAPIQPS, "AWS_API_QPS", defaultAWSAPIQPS)
	if err != nil {
		ctrl.Log.Error(err, "invalid AWS API QPS")
		os.Exit(1)
	}
	awsAPIBurst, err = effectiveInt(awsAPIBurst, "AWS_API_BURST", defaultAWSAPIBurst)
	if err != nil {
		ctrl.Log.Error(err, "invalid AWS API burst")
		os.Exit(1)
	}
	schedulerTick, err = effectiveDuration(schedulerTick, "SCHEDULER_TICK", time.Second)
	if err != nil {
		ctrl.Log.Error(err, "invalid scheduler tick")
		os.Exit(1)
	}
	workersPerCR, err = effectiveInt(workersPerCR, "WORKERS_PER_CR", defaultWorkersPerCR)
	if err != nil {
		ctrl.Log.Error(err, "invalid workers per CR")
		os.Exit(1)
	}
	statusRefreshMinInterval, err = effectiveStatusRefreshMinInterval(statusRefreshMinInterval)
	if err != nil {
		ctrl.Log.Error(err, "invalid status refresh minimum interval")
		os.Exit(1)
	}
	statusRecentWindow, err = effectiveStatusRecentWindow(statusRecentWindow)
	if err != nil {
		ctrl.Log.Error(err, "invalid status recent window")
		os.Exit(1)
	}
	kubernetesAPITimeout, err = effectiveDuration(kubernetesAPITimeout, "K8S_API_TIMEOUT", defaultKubernetesAPITimeout)
	if err != nil {
		ctrl.Log.Error(err, "invalid Kubernetes API timeout")
		os.Exit(1)
	}
	operatorClaimTTL, err = effectiveOperatorClaimTTL(operatorClaimTTL)
	if err != nil {
		ctrl.Log.Error(err, "invalid operator claim TTL")
		os.Exit(1)
	}
	operatorClaimRenewInterval, err = effectiveOperatorClaimRenewInterval(operatorClaimRenewInterval, operatorClaimTTL)
	if err != nil {
		ctrl.Log.Error(err, "invalid operator claim renew interval")
		os.Exit(1)
	}
	cacheOptions := managerCacheOptions(watchNamespace, resyncPeriod)
	statusServer := statuspage.NewServer(statuspage.Options{
		Namespace:          watchNamespace,
		WatchName:          watchTarget,
		RefreshMinInterval: statusRefreshMinInterval,
		RecentWindow:       statusRecentWindow,
		Log:                ctrl.Log.WithName("status"),
	})
	kubernetesConfig := ctrl.GetConfigOrDie()
	identityReader, err := newKubernetesAPIReader(kubernetesConfig, client.Options{
		Scheme: scheme,
	}, kubernetesAPITimeout)
	if err != nil {
		ctrl.Log.Error(err, "unable to create identity reader; operator identity will use fallback")
	}
	detectedIdentity := deploymentIdentity{}
	if identityReader != nil {
		detectedIdentity, err = detectDeploymentIdentity(context.Background(), identityReader, os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME"))
		if err != nil {
			ctrl.Log.Error(err, "unable to detect Deployment identity; operator identity will use fallback")
		}
	}
	leaderElectionID, leaderElectionSource := effectiveLeaderElectionID(leaderElectionID, detectedIdentity)
	operatorID, operatorIDSource := effectiveOperatorID(operatorID, detectedIdentity, leaderElectionID)
	if operatorIDSource == "fallback" || leaderElectionSource == "fallback" {
		ctrl.Log.Error(fmt.Errorf("operator identity fallback in use"), "operator ownership claim protection or leader election may be ineffective for multiple operator Deployments; set --operator-id and --leader-election-id or enable Deployment identity detection",
			"operatorID", operatorID,
			"operatorIDSource", operatorIDSource,
			"leaderElectionIDSource", leaderElectionSource,
		)
	}
	ctrl.Log.Info("operator identity configured",
		"operatorID", operatorID,
		"operatorIDSource", operatorIDSource,
		"leaderElectionID", leaderElectionID,
		"leaderElectionIDSource", leaderElectionSource,
		"claimTTL", operatorClaimTTL.String(),
		"claimRenewInterval", operatorClaimRenewInterval.String(),
	)

	mgr, err := ctrl.NewManager(kubernetesConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr, ExtraHandlers: statusServer.ExtraHandlers()},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       leaderElectionID,
		Cache:                  cacheOptions,
		Client: client.Options{Cache: &client.CacheOptions{
			DisableFor: []client.Object{&corev1.Secret{}},
		}},
		NewClient: newKubernetesAPIClientFunc(kubernetesAPITimeout),
	})
	if err != nil {
		ctrl.Log.Error(err, "unable to start manager")
		os.Exit(1)
	}
	statusServer.SetReader(mgr.GetClient())
	kubernetesAPIReader, err := newKubernetesAPIReader(kubernetesConfig, client.Options{
		Scheme: mgr.GetScheme(),
		Mapper: mgr.GetRESTMapper(),
	}, kubernetesAPITimeout)
	if err != nil {
		ctrl.Log.Error(err, "unable to create Kubernetes API reader")
		os.Exit(1)
	}

	metadataResolver, err := auroradiscovery.NewRDSMetadataResolver(context.Background(), awsRegion)
	if err != nil {
		ctrl.Log.Error(err, "unable to initialize RDS metadata resolver; zone-aware AZ enrichment will be unavailable")
	} else {
		metadataResolver.CacheTTL = rdsMetadataCacheTTL(rdsMetadataRefreshInterval)
		metadataResolver.CachedOnly = true
	}
	if metadataResolver != nil && awsAPIQPS > 0 && awsAPIBurst > 0 {
		// The metadata worker is already bounded by its refresh interval and cluster de-duplication.
		// Keep this low limiter only as a defensive circuit breaker against accidental hot-loop bugs.
		metadataResolver.RateLimiter = rate.NewLimiter(rate.Limit(awsAPIQPS), awsAPIBurst)
	}
	dbFactory := postgres.SQLDBFactory{}
	scheduleEvents := make(chan event.GenericEvent, 1024)
	rdsMetadataRequests := make(chan controller.RDSMetadataRefreshRequest, 1024)
	rdsMetadataCompletions := controller.NewRDSMetadataCompletions()
	recorder := mgr.GetEventRecorder("pgbouncer-aurora-operator")
	ownership := &controller.OwnershipManager{
		Client:        mgr.GetClient(),
		LeaseReader:   kubernetesAPIReader,
		OperatorID:    operatorID,
		LeaseDuration: operatorClaimTTL,
		RenewInterval: operatorClaimRenewInterval,
		Recorder:      recorder,
		Log:           ctrl.Log.WithName("ownership"),
	}
	reconciler := &controller.PgBouncerAuroraReconciler{
		Client:    mgr.GetClient(),
		APIReader: kubernetesAPIReader,
		Scheme:    mgr.GetScheme(),
		Discovery: auroradiscovery.Provider{
			Rows:     auroradiscovery.KubernetesRowSource{Client: mgr.GetClient(), DBFactory: dbFactory},
			Metadata: metadataResolver,
		},
		Monitor:                 pgmonitor.ProbeMonitor{Client: mgr.GetClient(), DBFactory: dbFactory, WorkersPerCR: workersPerCR},
		Recorder:                recorder,
		MaxConcurrentReconciles: maxConcurrentReconciles,
		WatchName:               watchTarget,
		ReconcileMinInterval:    reconcileMinInterval,
		ScheduleEvents:          scheduleEvents,
		RDSMetadataRequests:     rdsMetadataRequests,
		MetadataCompletions:     rdsMetadataCompletions,
		Ownership:               ownership,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller")
		os.Exit(1)
	}
	if err := mgr.Add(&controller.Scheduler{
		Client:              mgr.GetClient(),
		APIReader:           kubernetesAPIReader,
		Discovery:           reconciler.Discovery,
		Monitor:             reconciler.Monitor,
		Events:              scheduleEvents,
		RDSMetadataRequests: rdsMetadataRequests,
		MetadataCompletions: rdsMetadataCompletions,
		Namespace:           watchNamespace,
		WatchName:           watchTarget,
		Tick:                schedulerTick,
		Log:                 ctrl.Log.WithName("scheduler"),
		Ownership:           ownership,
	}); err != nil {
		ctrl.Log.Error(err, "unable to add scheduler")
		os.Exit(1)
	}
	if metadataResolver != nil {
		if err := mgr.Add(&controller.RDSMetadataWorker{
			Client:      mgr.GetClient(),
			Refresher:   metadataResolver,
			Requests:    rdsMetadataRequests,
			Events:      scheduleEvents,
			Namespace:   watchNamespace,
			WatchName:   watchTarget,
			Interval:    rdsMetadataRefreshInterval,
			Log:         ctrl.Log.WithName("rds-metadata"),
			Completions: rdsMetadataCompletions,
			Ownership:   ownership,
		}); err != nil {
			ctrl.Log.Error(err, "unable to add RDS metadata worker")
			os.Exit(1)
		}
	}
	if err := mgr.Add(statusServer); err != nil {
		ctrl.Log.Error(err, "unable to add status snapshotter")
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	ctrl.Log.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func managerCacheOptions(watchNamespace string, resyncPeriod time.Duration) cache.Options {
	options := cache.Options{ByObject: map[client.Object]cache.ByObject{
		&corev1.Pod{}: {
			Label: labels.SelectorFromSet(labels.Set{render.LabelManagedBy: render.ManagedByValue}),
		},
	}}
	namespace := strings.TrimSpace(watchNamespace)
	options.DefaultNamespaces = map[string]cache.Config{namespace: {}}
	if resyncPeriod > 0 {
		options.SyncPeriod = &resyncPeriod
	}
	return options
}

func newKubernetesAPIClientFunc(timeout time.Duration) client.NewClientFunc {
	return func(config *rest.Config, options client.Options) (client.Client, error) {
		config, options, err := clientOptionsWithKubernetesAPITimeout(config, options, timeout)
		if err != nil {
			return nil, err
		}
		return client.New(config, options)
	}
}

func newKubernetesAPIReader(config *rest.Config, options client.Options, timeout time.Duration) (client.Reader, error) {
	return newKubernetesAPIClientFunc(timeout)(config, options)
}

func clientOptionsWithKubernetesAPITimeout(config *rest.Config, options client.Options, timeout time.Duration) (*rest.Config, client.Options, error) {
	config = kubernetesAPITimeoutConfig(config, timeout)
	if timeout <= 0 {
		return config, options, nil
	}
	httpClient, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, options, err
	}
	options.HTTPClient = httpClient
	return config, options, nil
}

func kubernetesAPITimeoutConfig(config *rest.Config, timeout time.Duration) *rest.Config {
	if config == nil || timeout <= 0 {
		return config
	}
	copied := rest.CopyConfig(config)
	copied.Timeout = timeout
	return copied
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

func rdsMetadataCacheTTL(refreshInterval time.Duration) time.Duration {
	ttl := 3 * refreshInterval
	if ttl < minRDSMetadataCacheTTL {
		return minRDSMetadataCacheTTL
	}
	return ttl
}

func effectiveOperatorClaimTTL(flagValue time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "OPERATOR_CLAIM_TTL", controller.DefaultOperatorClaimDuration)
	if err != nil {
		return 0, err
	}
	return controller.NormalizeOperatorClaimDuration(value), nil
}

func effectiveOperatorClaimRenewInterval(flagValue time.Duration, ttl time.Duration) (time.Duration, error) {
	value, err := effectiveDuration(flagValue, "OPERATOR_CLAIM_RENEW_INTERVAL", controller.DefaultOperatorClaimRenew)
	if err != nil {
		return 0, err
	}
	return controller.NormalizeOperatorClaimRenewInterval(value, ttl), nil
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
