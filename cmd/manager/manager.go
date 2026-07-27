// Operator dependency wiring, leader election, and top-level run loop.
package main

import (
	"context"
	"errors"
	"os"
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
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	appruntime "github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
)

func run(cfg Config) error {
	ctrl.SetLogger(logging.New(cfg.LogFormat, cfg.LogDevelopment))
	klog.SetLogger(ctrl.Log)
	setupLog := ctrl.Log.WithName("setup")

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		setupLog.Error(err, "core scheme")
		return err
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		setupLog.Error(err, "crd scheme")
		return err
	}

	// Runtime ownership identity: the operator is its Deployment,
	// not its Pod — rolling-update Pods share one identity so claims survive
	// updates without handoff. Different Deployments get different
	// leader-election Leases (each boots normally); the per-CR claim Lease
	// then picks the actual manager. An unreadable owner chain never falls
	// back to a shared identity: both overrides or exit.
	if !cfg.EnableLeaderElection {
		err := errors.New("--leader-elect=false is incompatible with runtime ownership claims")
		setupLog.Error(nil, err.Error())
		return err
	}
	restConfig := ctrl.GetConfigOrDie()
	directClient, err := crclient.New(restConfig, crclient.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "direct client")
		return err
	}
	resolvedOperatorID, resolvedElectionID, identityErr := appruntime.ResolveOperatorIdentity(
		context.Background(), directClient, os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME"))
	if cfg.OperatorID != "" {
		resolvedOperatorID = cfg.OperatorID
	}
	if cfg.LeaderElectionID != "" {
		resolvedElectionID = cfg.LeaderElectionID
	}
	if resolvedOperatorID == "" || resolvedElectionID == "" {
		setupLog.Error(identityErr, "operator identity unresolved: set both --operator-id and --leader-election-id")
		if identityErr != nil {
			return identityErr
		}
		return errors.New("operator identity unresolved")
	}
	setupLog.Info("operator identity resolved", "operatorID", resolvedOperatorID, "leaderElectionID", resolvedElectionID)

	managerOptions := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: cfg.MetricsAddr},
		LeaderElection:          cfg.EnableLeaderElection,
		LeaderElectionID:        resolvedElectionID,
		HealthProbeBindAddress:  cfg.ProbeAddr,
		LeaderElectionNamespace: os.Getenv("POD_NAMESPACE"),
	}
	// --watch-namespace scopes the cache (and thus every watch/list) to one
	// namespace; empty keeps the cluster-wide default.
	if cfg.WatchNamespace != "" {
		managerOptions.Cache = cache.Options{
			DefaultNamespaces: map[string]cache.Config{cfg.WatchNamespace: {}},
		}
	}
	manager, err := ctrl.NewManager(restConfig, managerOptions)
	if err != nil {
		setupLog.Error(err, "manager")
		return err
	}

	// One ticket authority and one RDSDiscovery serve the whole operator. The
	// per-second ceiling and per-cluster cadence cover central and immediate calls.
	rdsDiscovery := &observe.RDSDiscovery{
		Tickets: &observe.RDSTickets{
			Now:    time.Now,
			MinGap: time.Second / time.Duration(max(cfg.RDSRatePerSecond, 1)),
		},
		Now:                time.Now,
		Region:             cfg.RDSAPIRegion,
		Timeout:            cfg.RDSAPITimeout,
		RefreshInterval:    cfg.RDSRefreshInterval,
		BlueGreenInterval:  cfg.RDSBlueGreenInterval,
		ImmediatePerSecond: cfg.RDSImmediatePerSecond,
		ImmediateTimeout:   cfg.RDSImmediateTimeout,
	}
	managedNames := splitNames(cfg.WatchNames)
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
		TTL:        cfg.ClaimTTL,
		Renew:      cfg.ClaimRenew,
	}
	rdsWorker := &appruntime.RDSWorker{
		Client:           directClient,
		Reader:           manager.GetClient(),
		RDS:              rdsDiscovery,
		Claims:           claims,
		Namespace:        cfg.WatchNamespace,
		WatchNames:       managedNames,
		Interval:         cfg.BaseInterval,
		WaitForCacheSync: manager.GetCache().WaitForCacheSync,
	}
	scheduler := &appruntime.Scheduler{
		Client:            manager.GetClient(),
		ManagerSelf:       managerSelf,
		Claims:            claims,
		Now:               time.Now,
		BaseInterval:      cfg.BaseInterval,
		DiscoveryInterval: cfg.DiscoveryInterval,
		MonitorInterval:   cfg.MonitorInterval,
		WatchNames:        managedNames,
	}
	probePool := observe.NewProbePool(cfg.MonitorConnReuse, cfg.MonitorConnLifetime)
	hosts := &observe.HostChecks{
		Client:  manager.GetClient(),
		Timeout: cfg.MonitorTimeout,
		Workers: cfg.MonitorWorkersPerCR,
		Pool:    probePool,
	}
	sqlDiscovery := &observe.SQLDiscovery{
		Client:                       manager.GetClient(),
		Timeout:                      cfg.DiscoveryTimeout,
		MetadataTimeout:              cfg.MetadataFuncTimeout,
		MetadataFuncPreparedInterval: cfg.MetadataFuncPreparedInterval,
		MetadataFuncWindowInterval:   cfg.MetadataFuncWindowInterval,
		MetadataFuncIdleInterval:     cfg.MetadataFuncIdleInterval,
	}
	coordinator := observe.NewObservationCoordinator(observe.CoordinatorOptions{
		DirectWorkers:                cfg.MonitorWorkersPerCR,
		SQLWorkers:                   1,
		MonitorInterval:              cfg.MonitorInterval,
		MonitorTimeout:               cfg.MonitorTimeout,
		DiscoveryInterval:            cfg.DiscoveryInterval,
		DiscoveryTimeout:             cfg.DiscoveryTimeout,
		MetadataFuncPreparedInterval: cfg.MetadataFuncPreparedInterval,
		MetadataFuncWindowInterval:   cfg.MetadataFuncWindowInterval,
		MetadataFuncIdleInterval:     cfg.MetadataFuncIdleInterval,
		MetadataFuncTimeout:          cfg.MetadataFuncTimeout,
		Clock:                        time.Now,
		EventSink:                    scheduler.OfferObservation,
		Hosts:                        hosts,
		SQL:                          sqlDiscovery,
	})
	scheduler.Coordinator = coordinator
	reconciler := &appruntime.Reconciler{
		Client:                manager.GetClient(),
		ApplyClient:           directClient,
		Workers:               cfg.Workers,
		WatchNames:            managedNames,
		Claims:                claims,
		StatusRefreshInterval: cfg.StatusRefreshInterval,
		Observer: observe.Observer{
			Client:                       directClient,
			SQL:                          sqlDiscovery,
			Hosts:                        hosts,
			RDS:                          rdsDiscovery,
			Coordinator:                  coordinator,
			Now:                          time.Now,
			DiscoveryInterval:            cfg.DiscoveryInterval,
			MonitorInterval:              cfg.MonitorInterval,
			BlueGreenSwitchTimeout:       cfg.BlueGreenSwitchTimeout,
			BlueGreenSwitchResumeTimeout: cfg.BlueGreenSwitchResumeTimeout,
			RDSRefreshInterval:           cfg.RDSRefreshInterval,
			RDSBlueGreenInterval:         cfg.RDSBlueGreenInterval,
			UpgradeTriggers:              scheduler,
			ImmediateTriggers:            scheduler,
			ManagerSelf:                  managerSelf,
		},
		Scheduler: scheduler,
		RDSWorker: rdsWorker,
	}
	// Registration lives in runtime; manager only wires dependencies and calls it.
	if err := reconciler.SetupWithManager(manager); err != nil {
		setupLog.Error(err, "controller")
		return err
	}
	if err := manager.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "healthz")
		return err
	}
	if err := manager.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "readyz")
		return err
	}

	setupLog.Info("starting operator")
	if err := manager.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "run")
		return err
	}
	return nil
}
