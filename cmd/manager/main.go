// §5.15 · Manager 기동 배선. option 을 읽고 의존을 만들어 runtime 에 넘긴 뒤 controller-runtime 을 시작한다.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"time"

	"go.uber.org/zap/zapcore"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/rds"
	"github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
)

const defaultLeaderElectionID = "pgbouncer-aurora-operator"

func main() {
	opt, err := config.ParseManager(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		// 사용법은 flag 집합이 이미 stderr 에 찍었다. 사용법을 물은 것은 실패가 아니다.
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := run(opt); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(opt config.Manager) error {
	ctrl.SetLogger(zap.New(zap.UseDevMode(opt.LogDevelopment), func(o *zap.Options) {
		if opt.LogFormat == config.LogFormatJSON {
			o.Encoder = zapcore.NewJSONEncoder(zapcore.EncoderConfig{
				TimeKey: "ts", LevelKey: "level", NameKey: "logger", MessageKey: "msg", StacktraceKey: "stacktrace",
				EncodeTime: zapcore.ISO8601TimeEncoder, EncodeLevel: zapcore.LowercaseLevelEncoder, EncodeDuration: zapcore.StringDurationEncoder,
			})
		} else {
			o.Encoder = zapcore.NewConsoleEncoder(zapcore.EncoderConfig{
				TimeKey: "ts", LevelKey: "level", NameKey: "logger", MessageKey: "msg", StacktraceKey: "stacktrace",
				EncodeTime: zapcore.ISO8601TimeEncoder, EncodeLevel: zapcore.CapitalLevelEncoder, EncodeDuration: zapcore.StringDurationEncoder,
			})
		}
	}))
	log := ctrl.Log.WithName("manager")

	podName, podNamespace := os.Getenv("POD_NAME"), os.Getenv("POD_NAMESPACE")
	if podName == "" || podNamespace == "" {
		return errors.New("POD_NAME and POD_NAMESPACE must be set (downward API)")
	}
	leaderID := os.Getenv("LEADER_ELECTION_ID")
	if leaderID == "" {
		leaderID = defaultLeaderElectionID
	}

	scheme := k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return err
	}

	cacheOpts := cacheOptions(opt.WatchNamespace)
	// 상태 화면은 모든 복제본이 metrics 주소의 /status 로 낸다. Service·Ingress 를 만들지 않는다(§5.15).
	refresher := &runtime.Refresher{Namespace: opt.WatchNamespace, Interval: opt.StatusRefreshInterval, Clock: observation.RealClock{}}
	if len(opt.WatchNames) > 0 {
		refresher.Names = make(map[string]bool, len(opt.WatchNames))
		for _, n := range opt.WatchNames {
			refresher.Names[n] = true
		}
	}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Cache:  cacheOpts,
		Metrics: metricsserver.Options{BindAddress: opt.MetricsBindAddress,
			ExtraHandlers: map[string]http.Handler{"/status": runtime.StatusHandler(refresher)}},
		HealthProbeBindAddress:        opt.HealthProbeBindAddress,
		LeaderElection:                opt.LeaderElect,
		LeaderElectionID:              leaderID,
		LeaderElectionNamespace:       podNamespace,
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       ptr.To(-1 * time.Second), // 합류에 시간 제한을 두지 않는다
	})
	if err != nil {
		return fmt.Errorf("create controller manager: %w", err)
	}

	refresher.Reader = mgr.GetClient()
	if err := mgr.Add(refresher); err != nil {
		return err
	}
	synced := &syncedFlag{ch: make(chan struct{})}
	if err := mgr.Add(synced); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", synced.check); err != nil {
		return err
	}

	clock := observation.RealClock{}
	facts := &managerFacts{reader: mgr.GetAPIReader(), clock: clock, namespace: podNamespace, name: podName}
	ctx := ctrl.SetupSignalHandler()
	api, err := rds.NewAWSAPI(ctx, opt.RDSAPIRegion)
	if err != nil {
		return fmt.Errorf("load aws config: %w", err)
	}
	obs := cache.New()
	rt := runtime.New(runtime.Deps{
		Client: mgr.GetClient(),
		Cache:  obs,
		RDS: rds.New(api, obs, rds.Config{
			Interval: opt.RDSAPIInterval, Timeout: opt.RDSAPITimeout, PerSecond: opt.RDSAPIPerSecond,
		}, clock),
		PG: pg.Deps{
			Dialer: pg.PgxDialer{}, Resolver: net.DefaultResolver, Clock: clock, Rand: rand.Float64,
			Timeout: opt.PostgresTimeout, Lifetime: opt.PostgresConnectInterval,
		},
		Clock:        clock,
		Options:      opt,
		ManagerFacts: facts.get,
		Log:          ctrl.Log.WithName("runtime"),
		Recorder:     mgr.GetEventRecorderFor("pgbouncer-aurora-operator"),
	})
	if err := runtime.SetupWithManager(mgr, rt); err != nil {
		return fmt.Errorf("set up watches: %w", err)
	}
	if err := mgr.Add(rt); err != nil {
		return err
	}
	// /healthz 는 리더 반복(actor tick·Scheduler)이 살아 있는지 본다. 응답한다는 것이 곧 프로세스가 살아 있다는 뜻이다.
	// 리더가 아니면 반복이 없으므로 통과한다.
	if err := mgr.AddHealthzCheck("loops", rt.Healthy); err != nil {
		return err
	}
	log.Info("starting", "leaderElection", opt.LeaderElect, "watchNamespace", opt.WatchNamespace)
	return mgr.Start(ctx)
}

// syncedFlag 는 informer 첫 동기화 뒤에 Start 되는 Runnable 이다. 모든 복제본에서 돈다.
type syncedFlag struct{ ch chan struct{} }

func (s *syncedFlag) Start(ctx context.Context) error {
	close(s.ch)
	<-ctx.Done()
	return nil
}

func (s *syncedFlag) NeedLeaderElection() bool { return false }

func (s *syncedFlag) check(_ *http.Request) error {
	select {
	case <-s.ch:
		return nil
	default:
		return errors.New("informer cache not synced")
	}
}

// cacheOptions 는 informer 가 담는 범위를 좁힌다. 지정하지 않으면 cluster 의 Pod·ReplicaSet·ConfigMap·Deployment·
// Service·PDB·Secret 이 전부 managedFields 째 메모리에 오른다. 우리가 만든 객체는 모두 app.kubernetes.io/name 을
// 갖고(apply.GroupLabels, ReplicaSet 은 template label 을 잇는다), 이 객체들을 읽는 List 는 모두 그 label 로 고른다.
// Secret 은 사용자가 만들어 label 이 없으므로 고르지 못하고 managedFields 만 뺀다.
// 같은 이름의 남의 객체는 cache 에서 보이지 않으므로 Get 은 NotFound, Create 는 AlreadyExists 로 드러난다.
func cacheOptions(watchNamespace string) ctrlcache.Options {
	ours := labels.SelectorFromSet(labels.Set{apply.LabelName: apply.AppName})
	o := ctrlcache.Options{
		DefaultTransform: ctrlcache.TransformStripManagedFields(),
		ByObject: map[client.Object]ctrlcache.ByObject{
			&corev1.Pod{}:                   {Label: ours},
			&appsv1.ReplicaSet{}:            {Label: ours},
			&appsv1.Deployment{}:            {Label: ours},
			&corev1.ConfigMap{}:             {Label: ours},
			&corev1.Service{}:               {Label: ours},
			&policyv1.PodDisruptionBudget{}: {Label: ours},
		},
	}
	if watchNamespace != "" {
		o.DefaultNamespaces = map[string]ctrlcache.Config{watchNamespace: {}}
	}
	return o
}
