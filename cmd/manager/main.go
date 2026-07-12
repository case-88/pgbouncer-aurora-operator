// The operator entrypoint: flag parsing, dependency wiring, leader election,
// and the top-level run loop. No scenario logic lives here.
package main

import (
	"flag"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	appruntime "github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
)

func main() {
	var metricsAddr, probeAddr string
	var enableLeaderElection bool
	var rdsRatePerSecond int
	var rdsRefreshInterval, rdsUrgentInterval time.Duration
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "metrics endpoint address")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "health probe endpoint address")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "enable leader election")
	flag.IntVar(&rdsRatePerSecond, "rds-rate-per-second", observe.DefaultRDSRatePerSecond,
		"operator-wide ceiling on synchronous RDS API observations per second")
	flag.DurationVar(&rdsRefreshInterval, "rds-refresh-interval", observe.DefaultRDSRefreshInterval,
		"steady per-cluster RDS observation cadence")
	flag.DurationVar(&rdsUrgentInterval, "rds-urgent-interval", observe.DefaultRDSUrgentInterval,
		"per-cluster floor between RDS observations while a blue/green window is open")
	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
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

	manager, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                  scheme,
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        "pgbouncer-aurora-operator",
		HealthProbeBindAddress:  probeAddr,
		LeaderElectionNamespace: os.Getenv("POD_NAMESPACE"),
	})
	if err != nil {
		setupLog.Error(err, "manager")
		os.Exit(1)
	}

	reconciler := &appruntime.Reconciler{
		Client: manager.GetClient(),
		Observer: observe.Observer{
			Client: manager.GetClient(),
			SQL:    observe.SQLDiscovery{Client: manager.GetClient()},
			Hosts:  observe.HostChecks{Client: manager.GetClient()},
			// One ticket authority for the whole operator: the per-second
			// rate ceiling holds across every CR worker (plan section 5.1).
			RDS: &observe.RDSDiscovery{
				Tickets: &observe.RDSTickets{
					Now:    time.Now,
					MinGap: time.Second / time.Duration(max(rdsRatePerSecond, 1)),
				},
				Now:             time.Now,
				RefreshInterval: rdsRefreshInterval,
				UrgentInterval:  rdsUrgentInterval,
			},
			Now: time.Now,
		},
	}
	// Registration lives in runtime (plan 3.5): main wires and calls.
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
