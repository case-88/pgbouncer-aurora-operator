// §5.15 · cmd/manager · Manager 프로세스
//
// 기동 순서(1차): option 검증 → HTTP(/healthz /readyz /metrics /status) → informer → 첫 동기화(readyz) → 읽기 전용 주체 → Lease → 리더 주체.
// Lease namespace 는 Pod 의 namespace 다(D-51). Lease ID 는 설치별로 주입할 수 있어
// 같은 namespace 에 여러 operator 를 배치해도 서로 리더 경쟁을 하지 않는다.
// 합류에 timeout 을 두지 않는다(GracefulShutdownTimeout < 0).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	ocache "github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/rds"
	"github.com/case-88/pgbouncer-aurora-operator/internal/runtime"
)

// leaseName 은 같은 감시 범위의 복제본이 경쟁하는 Lease 이름이다(D-51).
const leaseName = "pgbouncer-aurora-operator"

// Pod 신원 환경 변수. 배포 manifest 가 downward API 로 준다. Manager image·revision 근거(agent-upgrade.md)에 쓴다.
const (
	envPodName       = "POD_NAME"
	envPodNamespace  = "POD_NAMESPACE"
	envLeaderLeaseID = "LEADER_ELECTION_ID"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintln(os.Stderr, "manager:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	opts, err := config.ParseManager(args)
	if err != nil {
		return err
	}
	if err := opts.Validate(); err != nil {
		return err
	}
	log := zap.New(zap.UseDevMode(opts.LogDevelopment), zap.ConsoleEncoder(), zapEncoder(opts.LogFormat))
	ctrl.SetLogger(log)

	podName, podNS := os.Getenv(envPodName), os.Getenv(envPodNamespace)
	if podName == "" || podNS == "" {
		return fmt.Errorf("%s·%s 환경 변수가 필요하다(Lease namespace 와 Manager image 근거)", envPodName, envPodNamespace)
	}
	leaderLeaseID := os.Getenv(envLeaderLeaseID)
	if leaderLeaseID == "" {
		leaderLeaseID = leaseName
	}

	scheme := k8sruntime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		return err
	}
	cacheOpts := cache.Options{}
	if opts.WatchNamespace != "" {
		cacheOpts.DefaultNamespaces = map[string]cache.Config{opts.WatchNamespace: {}}
	}
	refresher := &runtime.Refresher{Namespace: opts.WatchNamespace, Interval: opts.StatusRefreshInterval, Clock: runtime.RealClock{}}
	if len(opts.WatchNames) > 0 {
		refresher.Names = map[string]bool{}
		for _, n := range opts.WatchNames {
			refresher.Names[n] = true
		}
	}
	noTimeout := -time.Second
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme, Cache: cacheOpts,
		Metrics:                metricsserver.Options{BindAddress: opts.MetricsBindAddress, ExtraHandlers: map[string]http.Handler{"/status": statusHandler(refresher)}},
		HealthProbeBindAddress: opts.HealthProbeBindAddress,
		LeaderElection:         opts.LeaderElect, LeaderElectionID: leaderLeaseID, LeaderElectionNamespace: podNS,
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       &noTimeout,
	})
	if err != nil {
		return err
	}
	refresher.Reader = mgr.GetClient()

	synced := &syncedFlag{}
	if err := errors.Join(
		mgr.AddHealthzCheck("healthz", healthz.Ping),
		mgr.AddReadyzCheck("readyz", synced.check),
		mgr.Add(synced),    // informer 첫 동기화 뒤에 시작되므로 readyz 의 근거다
		mgr.Add(refresher), // 모든 복제본
	); err != nil {
		return err
	}

	api, err := rds.NewAWSAPI(context.Background(), opts.RDSAPIRegion)
	if err != nil {
		return fmt.Errorf("rds api: %w", err)
	}
	obs := ocache.New()
	clock := observation.RealClock{}
	rdsWorker := rds.New(api, obs, rds.Config{Interval: opts.RDSAPIInterval, Timeout: opts.RDSAPITimeout, PerSecond: opts.RDSAPIPerSecond}, clock)
	facts := &managerFacts{reader: mgr.GetAPIReader(), namespace: podNS, name: podName, log: log.WithName("manager-facts")}
	rt := runtime.New(runtime.Deps{
		Client: mgr.GetClient(), Cache: obs, RDS: rdsWorker, Clock: clock, Options: opts,
		PG:           pg.Deps{Dialer: pg.PgxDialer{}, Resolver: net.DefaultResolver, Clock: clock, Rand: rand.Float64, Timeout: opts.PostgresTimeout, Lifetime: opts.PostgresConnectInterval},
		ManagerFacts: facts.get,
		Log:          log.WithName("runtime"), Recorder: mgr.GetEventRecorderFor("pgbouncer-aurora-operator"),
	})
	if err := runtime.SetupWithManager(mgr, rt); err != nil {
		return err
	}
	if err := mgr.Add(rt); err != nil {
		return err
	}
	log.Info("Manager 기동", "watchNamespace", opts.WatchNamespace, "watchNames", opts.WatchNames, "leaderElect", opts.LeaderElect, "lease", leaderLeaseID+"/"+podNS)
	return mgr.Start(ctrl.SetupSignalHandler())
}

func zapEncoder(f config.LogFormat) zap.Opts {
	if f == config.LogFormatJSON {
		return zap.JSONEncoder()
	}
	return zap.ConsoleEncoder()
}

// syncedFlag 는 informer 첫 동기화 뒤에 Start 되는 Runnable 이다. readyz 는 이것을 본다(리더 여부는 보지 않는다).
type syncedFlag struct {
	mu sync.Mutex
	ok bool
}

func (s *syncedFlag) Start(ctx context.Context) error {
	s.mu.Lock()
	s.ok = true
	s.mu.Unlock()
	<-ctx.Done()
	return nil
}

func (s *syncedFlag) NeedLeaderElection() bool { return false }

func (s *syncedFlag) check(*http.Request) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ok {
		return errors.New("informer cache not synced")
	}
	return nil
}

// statusHandler 는 상태 화면이다: refresher 의 불변 snapshot 을 JSON 으로 낸다. 해석하지 않는다.
func statusHandler(r *runtime.Refresher) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		snap := r.Snapshot()
		w.Header().Set("Content-Type", "application/json")
		if snap == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"snapshot not ready"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(snap)
	})
}

// managerFacts 는 이 Manager Pod 의 image 와 "최신 revision·Ready·리더" 근거다. API 를 직접 읽고 잠시 cache 한다.
type managerFacts struct {
	reader    client.Reader
	namespace string
	name      string
	log       logr.Logger

	mu     sync.Mutex
	at     time.Time
	cached control.ManagerFacts
}

const managerFactsTTL = 10 * time.Second

func (m *managerFacts) get(ctx context.Context) control.ManagerFacts {
	now := time.Now()
	m.mu.Lock()
	if !m.at.IsZero() && now.Sub(m.at) < managerFactsTTL {
		f := m.cached
		m.mu.Unlock()
		return f
	}
	m.mu.Unlock()
	f, err := m.read(ctx)
	if err != nil {
		m.log.Error(err, "Manager Pod 근거를 읽지 못했다. Manager image 를 목표로 쓰지 않는다")
		f = control.ManagerFacts{}
	}
	m.mu.Lock()
	m.at, m.cached = now, f
	m.mu.Unlock()
	return f
}

func (m *managerFacts) read(ctx context.Context) (control.ManagerFacts, error) {
	pod := &corev1.Pod{}
	if err := m.reader.Get(ctx, types.NamespacedName{Namespace: m.namespace, Name: m.name}, pod); err != nil {
		return control.ManagerFacts{}, err
	}
	image := ""
	for _, c := range pod.Spec.Containers {
		if c.Name == "manager" || image == "" {
			image = c.Image
		}
	}
	ready := false
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			ready = true
		}
	}
	// 소유 ReplicaSet → Deployment → 최신 ReplicaSet 의 pod-template-hash 와 비교
	latest := false
	for _, ref := range pod.OwnerReferences {
		if ref.Kind != "ReplicaSet" {
			continue
		}
		rs := &appsv1.ReplicaSet{}
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: m.namespace, Name: ref.Name}, rs); err != nil {
			return control.ManagerFacts{}, err
		}
		for _, dref := range rs.OwnerReferences {
			if dref.Kind != "Deployment" {
				continue
			}
			dp := &appsv1.Deployment{}
			if err := m.reader.Get(ctx, types.NamespacedName{Namespace: m.namespace, Name: dref.Name}, dp); err != nil {
				return control.ManagerFacts{}, err
			}
			list := &appsv1.ReplicaSetList{}
			if err := m.reader.List(ctx, list, client.InNamespace(m.namespace), client.MatchingLabels(dp.Spec.Selector.MatchLabels)); err != nil {
				return control.ManagerFacts{}, err
			}
			var best *appsv1.ReplicaSet
			bestRev := int64(-1)
			for i := range list.Items {
				cand := &list.Items[i]
				if !ownedBy(cand.OwnerReferences, dp.UID) {
					continue
				}
				rev, _ := strconv.ParseInt(cand.Annotations["deployment.kubernetes.io/revision"], 10, 64)
				if rev > bestRev {
					best, bestRev = cand, rev
				}
			}
			latest = best != nil && best.UID == rs.UID
		}
	}
	return control.ManagerFacts{Image: image, ReadyLatestLeader: ready && latest}, nil
}

func ownedBy(refs []metav1.OwnerReference, uid types.UID) bool {
	for _, r := range refs {
		if r.UID == uid {
			return true
		}
	}
	return false
}
