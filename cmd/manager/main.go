// The operator entrypoint: flag parsing, dependency wiring, leader election,
// and the top-level run loop. No scenario logic lives here.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	appruntime "github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
	"github.com/case-88/pgbouncer-aurora-operator/internal/web"
)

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

func main() {
	var metricsAddr, probeAddr string
	var enableLeaderElection bool
	var rdsRatePerSecond, workers, monitorWorkersPerCR, monitorConnReuse int
	var monitorConnLifetime time.Duration
	var metadataFuncPreparedInterval, metadataFuncWindowInterval, metadataFuncIdleInterval time.Duration
	var rdsRefreshInterval, rdsBlueGreenInterval, rdsImmediateInterval, rdsAPITimeout time.Duration
	var baseInterval, discoveryInterval, discoveryTimeout, monitorInterval, monitorTimeout time.Duration
	var blueGreenSwitchTimeout, blueGreenSwitchResumeTimeout time.Duration
	var statusRefreshInterval time.Duration
	var watchNamespace, watchNames, rdsAPIRegion, logFormat string
	var operatorID, leaderElectionID string
	var logDevelopment bool
	var claimTTL, claimRenew time.Duration
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "metrics endpoint address")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "health probe endpoint address")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "enable leader election")
	// Cadences/timeouts common to every CR are operator flags, never CR fields.
	flag.DurationVar(&baseInterval, "base-interval", time.Second,
		"central scheduler and RDS worker tick: the fixed rate for due CR enqueue and worker cadence")
	flag.DurationVar(&discoveryInterval, "discovery-interval", 3*time.Second,
		"steady SQL discovery cadence (per-CR reconcile pace)")
	flag.DurationVar(&discoveryTimeout, "discovery-timeout", 3*time.Second,
		"per-attempt SQL discovery timeout")
	flag.DurationVar(&monitorTimeout, "monitor-timeout", 3*time.Second,
		"per-host direct check timeout")
	flag.DurationVar(&monitorInterval, "monitor-interval", 10*time.Second,
		"steady per-CR direct monitor cadence; fast control windows request extra probes")
	flag.DurationVar(&statusRefreshInterval, "status-refresh-interval", web.DefaultRefreshInterval,
		"status page snapshot cadence: one CR list per tick, also served to the browser as its poll interval")
	flag.IntVar(&monitorWorkersPerCR, "monitor-workers-per-cr", observe.DefaultMonitorWorkersPerCR,
		"maximum concurrent direct monitor checks within one CR lane")
	flag.IntVar(&monitorConnReuse, "monitor-conn-reuse", observe.DefaultMonitorConnReuse,
		"probes served by one pooled monitor connection before it reconnects")
	flag.DurationVar(&monitorConnLifetime, "monitor-conn-lifetime", observe.DefaultMonitorConnLifetime,
		"maximum age of a pooled monitor connection before it reconnects")
	flag.DurationVar(&metadataFuncPreparedInterval, "metadata-func-prepared-interval", observe.DefaultMetadataFuncPreparedInterval,
		"fast-switchover metadata check cadence while a blue/green deployment is prepared")
	flag.DurationVar(&metadataFuncWindowInterval, "metadata-func-window-interval", observe.DefaultMetadataFuncWindowInterval,
		"fast-switchover metadata check cadence while a blue/green window is open")
	flag.DurationVar(&metadataFuncIdleInterval, "metadata-func-idle-interval", observe.DefaultMetadataFuncIdleInterval,
		"fast-switchover metadata check cadence with no blue/green deployment")
	flag.DurationVar(&blueGreenSwitchTimeout, "bluegreen-switch-timeout", control.DefaultBlueGreenSwitchTimeout,
		"hard ceiling measured from the actual Green writer publish")
	flag.DurationVar(&blueGreenSwitchResumeTimeout, "bluegreen-switch-resume-timeout", control.DefaultBlueGreenSwitchResumeTimeout,
		"maximum time an acknowledged writer hold waits for the Green writer to open")
	flag.IntVar(&workers, "workers", 4,
		"per-CR reconcile concurrency (MaxConcurrentReconciles)")
	flag.StringVar(&watchNamespace, "watch-namespace", "",
		"restrict the operator to one namespace (empty = all namespaces)")
	flag.StringVar(&watchNames, "watch-names", "",
		"comma-separated CR names to manage (empty = every PgBouncerAurora)")
	// Runtime ownership: identity auto-derives from the Pod ->
	// ReplicaSet -> Deployment owner chain; both overrides are required
	// together only when that chain is unreadable (e.g. running off-cluster).
	flag.StringVar(&operatorID, "operator-id", "",
		"explicit operator Deployment identity (<namespace>/<deployment>); required together with --leader-election-id when the owner chain is unreadable")
	flag.StringVar(&leaderElectionID, "leader-election-id", "",
		"explicit leader-election Lease name; required together with --operator-id when the owner chain is unreadable")
	flag.DurationVar(&claimTTL, "claim-ttl", appruntime.DefaultClaimTTL,
		"per-CR runtime ownership claim Lease TTL (minimum 10s)")
	flag.DurationVar(&claimRenew, "claim-renew", appruntime.DefaultClaimRenew,
		"claim heartbeat cadence (minimum 1s, clamped to half the TTL)")
	flag.IntVar(&rdsRatePerSecond, "rds-api-per-second", observe.DefaultRDSRatePerSecond,
		"operator-wide ceiling on synchronous RDS API observations per second")
	flag.StringVar(&rdsAPIRegion, "rds-api-region", "",
		"AWS region for all RDS API calls (empty uses the AWS SDK default region chain)")
	flag.DurationVar(&rdsAPITimeout, "rds-api-timeout", observe.DefaultRDSTimeout,
		"per-attempt timeout for all RDS API observations")
	flag.DurationVar(&rdsRefreshInterval, "rds-api-interval", observe.DefaultRDSRefreshInterval,
		"steady per-cluster RDS observation cadence (also the status.rds cache freshness window)")
	flag.DurationVar(&rdsBlueGreenInterval, "rds-api-bluegreen-interval", observe.DefaultRDSBlueGreenInterval,
		"separate blue/green describe cadence (and its cache freshness window)")
	flag.DurationVar(&rdsImmediateInterval, "rds-api-immediate-interval", observe.DefaultRDSImmediateInterval,
		"per-cluster floor for bounded reader-admission or blue/green RDS observations")
	flag.StringVar(&logFormat, "log-format", string(logging.FormatPlain),
		"log output format: plain or json")
	flag.BoolVar(&logDevelopment, "log-development", false,
		"enable V(1) diagnostic logs")
	flag.Parse()

	format, err := logging.ParseFormat(logFormat)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --log-format: %v\n", err)
		os.Exit(2)
	}
	ctrl.SetLogger(logging.New(format, logDevelopment))
	klog.SetLogger(ctrl.Log)
	setupLog := ctrl.Log.WithName("setup")

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		setupLog.Error(err, "core scheme")
		os.Exit(1)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		setupLog.Error(err, "crd scheme")
		os.Exit(1)
	}

	// Runtime ownership identity: the operator is its Deployment,
	// not its Pod — rolling-update Pods share one identity so claims survive
	// updates without handoff. Different Deployments get different
	// leader-election Leases (each boots normally); the per-CR claim Lease
	// then picks the actual manager. An unreadable owner chain never falls
	// back to a shared identity: both overrides or exit.
	if !enableLeaderElection {
		setupLog.Error(nil, "--leader-elect=false is incompatible with runtime ownership claims")
		os.Exit(1)
	}
	restConfig := ctrl.GetConfigOrDie()
	directClient, err := crclient.New(restConfig, crclient.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "direct client")
		os.Exit(1)
	}
	resolvedOperatorID, resolvedElectionID, identityErr := appruntime.ResolveOperatorIdentity(
		context.Background(), directClient, os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME"))
	if operatorID != "" {
		resolvedOperatorID = operatorID
	}
	if leaderElectionID != "" {
		resolvedElectionID = leaderElectionID
	}
	if resolvedOperatorID == "" || resolvedElectionID == "" {
		setupLog.Error(identityErr, "operator identity unresolved: set both --operator-id and --leader-election-id")
		os.Exit(1)
	}
	setupLog.Info("operator identity resolved", "operatorID", resolvedOperatorID, "leaderElectionID", resolvedElectionID)

	managerOptions := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: metricsAddr},
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        resolvedElectionID,
		HealthProbeBindAddress:  probeAddr,
		LeaderElectionNamespace: os.Getenv("POD_NAMESPACE"),
	}
	// --watch-namespace scopes the cache (and thus every watch/list) to one
	// namespace; empty keeps the cluster-wide default.
	if watchNamespace != "" {
		managerOptions.Cache = cache.Options{
			DefaultNamespaces: map[string]cache.Config{watchNamespace: {}},
		}
	}
	manager, err := ctrl.NewManager(restConfig, managerOptions)
	if err != nil {
		setupLog.Error(err, "manager")
		os.Exit(1)
	}

	// One ticket authority and one RDSDiscovery serve the whole operator. The
	// per-second ceiling and per-cluster cadence cover central and immediate calls.
	rdsDiscovery := &observe.RDSDiscovery{
		Tickets: &observe.RDSTickets{
			Now:    time.Now,
			MinGap: time.Second / time.Duration(max(rdsRatePerSecond, 1)),
		},
		Now:               time.Now,
		Region:            rdsAPIRegion,
		Timeout:           rdsAPITimeout,
		RefreshInterval:   rdsRefreshInterval,
		BlueGreenInterval: rdsBlueGreenInterval,
		ImmediateInterval: rdsImmediateInterval,
	}
	managedNames := splitNames(watchNames)
	managerSelf := observe.KubeManagerSelf{
		Client:    manager.GetClient(),
		Namespace: os.Getenv("POD_NAMESPACE"),
		PodName:   os.Getenv("POD_NAME"),
	}
	// The claim manager reads Leases with the uncached client — holder and
	// expiry judgments on a stale read could run two writers concurrently.
	claims := &appruntime.OperatorClaims{
		Client:     directClient,
		OperatorID: resolvedOperatorID,
		Now:        time.Now,
		TTL:        claimTTL,
		Renew:      claimRenew,
	}
	rdsWorker := &appruntime.RDSWorker{
		Client:           directClient,
		Reader:           manager.GetClient(),
		RDS:              rdsDiscovery,
		Claims:           claims,
		Namespace:        watchNamespace,
		WatchNames:       managedNames,
		Interval:         baseInterval,
		WaitForCacheSync: manager.GetCache().WaitForCacheSync,
	}
	scheduler := &appruntime.Scheduler{
		Client:            manager.GetClient(),
		ManagerSelf:       managerSelf,
		Claims:            claims,
		Now:               time.Now,
		BaseInterval:      baseInterval,
		DiscoveryInterval: discoveryInterval,
		MonitorInterval:   monitorInterval,
		WatchNames:        managedNames,
	}
	reconciler := &appruntime.Reconciler{
		Client:                manager.GetClient(),
		ApplyClient:           directClient,
		Workers:               workers,
		WatchNames:            managedNames,
		Claims:                claims,
		StatusRefreshInterval: statusRefreshInterval,
		Observer: observe.Observer{
			Client:              directClient,
			SQL:                 observe.SQLDiscovery{Client: manager.GetClient(), Timeout: discoveryTimeout},
			TargetDiscoveryGate: observe.NewTargetDiscoveryGate(),
			Hosts: observe.HostChecks{
				Client:                       manager.GetClient(),
				Timeout:                      monitorTimeout,
				Workers:                      monitorWorkersPerCR,
				ReuseCount:                   monitorConnReuse,
				MaxLifetime:                  monitorConnLifetime,
				MetadataFuncPreparedInterval: metadataFuncPreparedInterval,
				MetadataFuncWindowInterval:   metadataFuncWindowInterval,
				MetadataFuncIdleInterval:     metadataFuncIdleInterval,
				Pool:                         observe.NewProbePool(),
			},
			RDS:                          rdsDiscovery,
			Now:                          time.Now,
			DiscoveryInterval:            discoveryInterval,
			MonitorInterval:              monitorInterval,
			BlueGreenSwitchTimeout:       blueGreenSwitchTimeout,
			BlueGreenSwitchResumeTimeout: blueGreenSwitchResumeTimeout,
			RDSRefreshInterval:           rdsRefreshInterval,
			RDSBlueGreenInterval:         rdsBlueGreenInterval,
			UpgradeTriggers:              scheduler,
			ObservationTriggers:          scheduler,
			ManagerSelf:                  managerSelf,
		},
		Scheduler: scheduler,
		RDSWorker: rdsWorker,
	}
	// Registration lives in runtime; main only wires dependencies and calls it.
	if err := reconciler.SetupWithManager(manager); err != nil {
		setupLog.Error(err, "controller")
		os.Exit(1)
	}

	if err := manager.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "healthz")
		os.Exit(1)
	}
	if err := manager.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "readyz")
		os.Exit(1)
	}

	setupLog.Info("starting operator")
	if err := manager.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "run")
		os.Exit(1)
	}
}
