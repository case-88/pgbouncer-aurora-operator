package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/time/rate"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	oplogging "github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/postgres"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	oprt "github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
	"github.com/case-88/pgbouncer-aurora-operator/internal/statuspage"
)

var scheme = runtime.NewScheme()

// setupLog names the operator's startup and lifecycle logs (identity, manager
// wiring, component registration). Per-CR reconcile logs use their own named
// loggers; these are operator-scoped so they carry no cr.
var setupLog = ctrl.Log.WithName("setup")

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(appsv1.AddToScheme(scheme))
	utilruntime.Must(coordinationv1.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
}

// run assembles and starts the operator: logging, identity, manager,
// controller, scheduler, RDS metadata worker, and the status server. Errors
// are logged here and returned so main stays a bare exit-code translator.
func run(raw rawOptions) error {
	rootLogger := oplogging.New(effectiveLogFormat(raw.logFormat), raw.zapDevel)
	ctrl.SetLogger(rootLogger)
	// Route klog (client-go leader election, etc.) through the same logger so
	// those lines share our format instead of klog's native "I0705 ..." text.
	klog.SetLogger(rootLogger)

	opts, err := resolveOptions(raw)
	if err != nil {
		setupLog.Error(err, "invalid options")
		return err
	}
	// The operator is namespace-scoped, so the namespace is stated once here (in
	// the message, since per-line namespace fields are suppressed by the pretty
	// encoder) instead of repeated on every reconcile/scheduler line.
	setupLog.Info(fmt.Sprintf("operator starting in namespace %q", opts.watchNamespace),
		"watchName", opts.watchTarget,
		"logFormat", opts.logFormat,
	)

	kubernetesConfig := ctrl.GetConfigOrDie()
	leaderElectionID, operatorID := resolveOperatorIdentity(kubernetesConfig, opts)

	mgr, err := buildManager(kubernetesConfig, opts, leaderElectionID)
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		return err
	}
	kubernetesAPIReader, err := newKubernetesAPIReader(kubernetesConfig, client.Options{
		Scheme: mgr.GetScheme(),
		Mapper: mgr.GetRESTMapper(),
	}, opts.kubernetesAPITimeout)
	if err != nil {
		setupLog.Error(err, "unable to create Kubernetes API reader")
		return err
	}
	if err := registerComponents(mgr, kubernetesAPIReader, opts, operatorID); err != nil {
		return err
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		return err
	}
	return nil
}

// resolveOperatorIdentity detects the Deployment identity and settles the
// leader election ID and per-CR ownership claim ID, logging which source won.
func resolveOperatorIdentity(kubernetesConfig *rest.Config, opts options) (leaderElectionID, operatorID string) {
	detectedIdentity := deploymentIdentity{}
	identityReader, err := newKubernetesAPIReader(kubernetesConfig, client.Options{Scheme: scheme}, opts.kubernetesAPITimeout)
	if err != nil {
		setupLog.Error(err, "unable to create identity reader; operator identity will use fallback")
	} else {
		detectedIdentity, err = detectDeploymentIdentity(context.Background(), identityReader, os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME"))
		if err != nil {
			setupLog.Error(err, "unable to detect Deployment identity; operator identity will use fallback")
		}
	}
	leaderElectionID, leaderElectionSource := effectiveLeaderElectionID(opts.leaderElectionIDFlag, detectedIdentity)
	operatorID, operatorIDSource := effectiveOperatorID(opts.operatorIDFlag, detectedIdentity, leaderElectionID)
	if operatorIDSource == "fallback" || leaderElectionSource == "fallback" {
		setupLog.Error(fmt.Errorf("operator identity fallback in use"), "operator ownership claim protection or leader election may be ineffective for multiple operator Deployments; set --operator-id and --leader-election-id or enable Deployment identity detection",
			"operatorID", operatorID,
			"operatorIDSource", operatorIDSource,
			"leaderElectionIDSource", leaderElectionSource,
		)
	}
	setupLog.Info("operator identity configured",
		"operatorID", operatorID,
		"operatorIDSource", operatorIDSource,
		"leaderElectionID", leaderElectionID,
		"leaderElectionIDSource", leaderElectionSource,
		"claimTTL", opts.operatorClaimTTL.String(),
		"claimRenewInterval", opts.operatorClaimRenewInterval.String(),
	)
	return leaderElectionID, operatorID
}

func buildManager(kubernetesConfig *rest.Config, opts options, leaderElectionID string) (ctrl.Manager, error) {
	statusServer := newStatusServer(opts)
	mgr, err := ctrl.NewManager(kubernetesConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: opts.metricsAddr, ExtraHandlers: statusServer.ExtraHandlers()},
		HealthProbeBindAddress: opts.probeAddr,
		LeaderElection:         opts.enableLeaderElection,
		LeaderElectionID:       leaderElectionID,
		Cache:                  managerCacheOptions(opts.watchNamespace, opts.resyncPeriod),
		Client: client.Options{Cache: &client.CacheOptions{
			DisableFor: []client.Object{&corev1.Secret{}},
		}},
		NewClient: newKubernetesAPIClientFunc(opts.kubernetesAPITimeout),
	})
	if err != nil {
		return nil, err
	}
	statusServer.SetReader(mgr.GetClient())
	if err := mgr.Add(statusServer); err != nil {
		return nil, fmt.Errorf("add status snapshotter: %w", err)
	}
	return mgr, nil
}

func newStatusServer(opts options) *statuspage.Server {
	return statuspage.NewServer(statuspage.Options{
		Namespace:          opts.watchNamespace,
		WatchName:          opts.watchTarget,
		RefreshMinInterval: opts.statusRefreshMinInterval,
		RecentWindow:       opts.statusRecentWindow,
		Log:                ctrl.Log.WithName("statuspage"),
	})
}

// registerComponents wires the reconciler, scheduler, RDS metadata worker,
// and health checks onto the manager in their startup order.
func registerComponents(mgr ctrl.Manager, kubernetesAPIReader client.Reader, opts options, operatorID string) error {
	metadataResolver := buildMetadataResolver(opts)
	blueGreenCache := observe.NewBlueGreenCache()
	dbFactory := postgres.SQLDBFactory{}
	scheduleEvents := make(chan event.GenericEvent, 1024)
	rdsMetadataRequests := make(chan oprt.RDSMetadataRefreshRequest, 1024)
	rdsMetadataCompletions := observe.NewRDSMetadataCompletions()
	recorder := mgr.GetEventRecorder("pgbouncer-aurora-operator")
	ownership := &oprt.OwnershipManager{
		Client:        mgr.GetClient(),
		LeaseReader:   kubernetesAPIReader,
		OperatorID:    operatorID,
		LeaseDuration: opts.operatorClaimTTL,
		RenewInterval: opts.operatorClaimRenewInterval,
		Recorder:      recorder,
		Log:           ctrl.Log.WithName("runtime.ownership"),
	}
	// The writer is the only writer path in v0.3; only the agent
	// image needs resolving (flag/env first, own container image otherwise).
	agentImage, err := resolveAgentImage(kubernetesAPIReader, opts)
	if err != nil {
		setupLog.Error(err, "unable to resolve the config-agent image; set --agent-image or AGENT_IMAGE")
		return err
	}
	writer := &apply.WriterApplier{
		Client:     mgr.GetClient(),
		AgentImage: agentImage,
		SetOwner: func(owner *v1alpha1.PgBouncerAurora, object client.Object) error {
			return ctrl.SetControllerReference(owner, object, mgr.GetScheme())
		},
		Log: ctrl.Log.WithName("apply.writer"),
	}
	setupLog.Info("writer active", "agentImage", agentImage)
	fastModeWindows := oprt.NewFastModeWindowRegistry(ctrl.Log.WithName("runtime.schedule"))
	reconciler := &oprt.PgBouncerAuroraReconciler{
		Client:         mgr.GetClient(),
		APIReader:      kubernetesAPIReader,
		Scheme:         mgr.GetScheme(),
		Writer:         writer,
		BlueGreenCache: blueGreenCache,
		Discovery: observe.Provider{
			Rows:     observe.KubernetesRowSource{Client: mgr.GetClient(), DBFactory: dbFactory},
			Metadata: metadataResolver,
		},
		Monitor:                 observe.ProbeMonitor{Client: mgr.GetClient(), DBFactory: dbFactory, WorkersPerCR: opts.workersPerCR},
		Recorder:                recorder,
		MaxConcurrentReconciles: opts.maxConcurrentReconciles,
		WatchName:               opts.watchTarget,
		ReconcileMinInterval:    opts.reconcileMinInterval,
		ScheduleEvents:          scheduleEvents,
		RDSMetadataRequests:     rdsMetadataRequests,
		MetadataCompletions:     rdsMetadataCompletions,
		Ownership:               ownership,
		FastModeWindows:         fastModeWindows,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller")
		return err
	}
	if err := mgr.Add(&oprt.Scheduler{
		Client:              mgr.GetClient(),
		APIReader:           kubernetesAPIReader,
		Events:              scheduleEvents,
		MetadataCompletions: rdsMetadataCompletions,
		Namespace:           opts.watchNamespace,
		WatchName:           opts.watchTarget,
		Tick:                opts.schedulerTick,
		Log:                 ctrl.Log.WithName("runtime.schedule"),
		Ownership:           ownership,
		FastModeWindows:     fastModeWindows,
	}); err != nil {
		setupLog.Error(err, "unable to add scheduler")
		return err
	}
	if metadataResolver != nil {
		if err := mgr.Add(&oprt.RDSMetadataWorker{
			Client:      mgr.GetClient(),
			Refresher:   metadataResolver,
			BlueGreen:   blueGreenCache,
			Requests:    rdsMetadataRequests,
			Events:      scheduleEvents,
			Namespace:   opts.watchNamespace,
			WatchName:   opts.watchTarget,
			Interval:    opts.rdsMetadataRefreshInterval,
			Log:         ctrl.Log.WithName("observe.rds"),
			Completions: rdsMetadataCompletions,
			Ownership:   ownership,
		}); err != nil {
			setupLog.Error(err, "unable to add RDS metadata worker")
			return err
		}
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		return err
	}
	return nil
}

// resolveAgentImage decides which image the writer's agent containers
// run: the explicit flag/env wins, otherwise the operator's own container
// image is detected from its Pod (dual binaries, single image). Failing both
// is a startup error — the writer cannot exist without an agent.
func resolveAgentImage(reader client.Reader, opts options) (string, error) {
	if opts.agentImage != "" {
		return opts.agentImage, nil
	}
	podNamespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
	podName := strings.TrimSpace(os.Getenv("POD_NAME"))
	if reader == nil || podNamespace == "" || podName == "" {
		return "", fmt.Errorf("no --agent-image/AGENT_IMAGE and POD_NAMESPACE/POD_NAME are unset")
	}
	var pod corev1.Pod
	if err := reader.Get(context.Background(), types.NamespacedName{Namespace: podNamespace, Name: podName}, &pod); err != nil {
		return "", fmt.Errorf("read own pod %s/%s: %w", podNamespace, podName, err)
	}
	for _, container := range pod.Spec.Containers {
		if container.Name == "manager" {
			return container.Image, nil
		}
	}
	if len(pod.Spec.Containers) > 0 {
		return pod.Spec.Containers[0].Image, nil
	}
	return "", fmt.Errorf("own pod %s/%s has no containers", podNamespace, podName)
}

func buildMetadataResolver(opts options) *observe.RDSMetadataResolver {
	metadataResolver, err := observe.NewRDSMetadataResolver(context.Background(), opts.awsRegion)
	if err != nil {
		setupLog.Error(err, "unable to initialize RDS metadata resolver; zone-aware AZ enrichment will be unavailable")
		return nil
	}
	metadataResolver.CacheTTL = rdsMetadataCacheTTL(opts.rdsMetadataRefreshInterval)
	metadataResolver.CachedOnly = true
	if opts.awsAPIQPS > 0 && opts.awsAPIBurst > 0 {
		// The metadata worker is already bounded by its refresh interval and cluster de-duplication.
		// Keep this low limiter only as a defensive circuit breaker against accidental hot-loop bugs.
		metadataResolver.RateLimiter = rate.NewLimiter(rate.Limit(opts.awsAPIQPS), opts.awsAPIBurst)
	}
	return metadataResolver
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
