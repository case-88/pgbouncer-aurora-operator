package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent/ack"
	"github.com/case-88/pgbouncer-aurora-operator/internal/agent/admin"
	"github.com/case-88/pgbouncer-aurora-operator/internal/agent/ready"
	agentruntime "github.com/case-88/pgbouncer-aurora-operator/internal/agent/runtime"
	"github.com/case-88/pgbouncer-aurora-operator/internal/agent/watch"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render/userlist"
)

// Run executes the selected agent mode and blocks until ctx ends (run mode)
// or the preparation work finishes (init mode).
func Run(ctx context.Context, opts Options) error {
	log := logging.New(opts.LogFormat, false).WithName("agent")
	if opts.Mode == ModeInit {
		return runInit(ctx, opts, log)
	}
	return runSidecar(ctx, opts, log)
}

// runInit prepares the files PgBouncer needs before its first start: the
// rendered pgbouncer.ini from the current desired state and the merged
// userlist. It runs as an init container so PgBouncer never boots without a
// valid config in place.
func runInit(ctx context.Context, opts Options, log logr.Logger) error {
	desired, err := loadDesiredOnce(ctx, opts)
	if err != nil {
		return fmt.Errorf("load desired state: %w", err)
	}
	if err := writeFileAtomic(opts.PGBouncerINIPath, desired.PGBouncerINI); err != nil {
		return fmt.Errorf("write pgbouncer.ini: %w", err)
	}
	log.Info("initialized pgbouncer.ini", "path", opts.PGBouncerINIPath,
		"generation", desired.Desired.DesiredGeneration, "backendHost", desired.Desired.ExpectedBackendHost)

	if opts.InternalControlSecretFile != "" {
		content, err := renderUserlist(opts)
		if err != nil {
			return fmt.Errorf("render userlist: %w", err)
		}
		if err := writeFileAtomic(opts.UserlistPath, content); err != nil {
			return fmt.Errorf("write userlist: %w", err)
		}
		log.Info("initialized userlist", "path", opts.UserlistPath)
	}
	return nil
}

// runSidecar is the converge loop: watch desired state, apply through the
// admin console, report acks, and expose readiness.
func runSidecar(ctx context.Context, opts Options, log logr.Logger) error {
	adminUser, adminPassword, err := resolveAdminCredentials(opts)
	if err != nil {
		return err
	}
	adminClient := admin.New(admin.Config{
		SocketDir: opts.AdminSocketDir,
		Host:      opts.AdminHost,
		Port:      opts.AdminPort,
		User:      adminUser,
		Password:  adminPassword,
	})
	defer adminClient.Close()

	// One shared client covers both consumers (desired watch, ack patching);
	// building it is skipped entirely in file-source + log-ack PoC runs.
	var kube kubernetes.Interface
	if opts.DesiredDir == "" || opts.AckMode == AckPodAnnotation {
		if kube, err = kubeClient(opts); err != nil {
			return err
		}
	}
	reporter, reporterRun := buildReporter(opts, kube, log)
	source := buildDesiredSource(opts, kube, log)

	applier := &agentruntime.Applier{
		Admin:             adminClient,
		WriteConfig:       func(ini string) error { return writeFileAtomic(opts.PGBouncerINIPath, ini) },
		Report:            reporter.Report,
		Log:               log.WithName("apply"),
		KillSweepInterval: opts.KillSweepInterval,
	}
	tracker := &ready.Tracker{Admin: adminClient, Log: log.WithName("ready")}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	desiredCh := make(chan contract.DesiredConfigMap, 4)
	errCh := make(chan error, 3)

	go func() { errCh <- source(runCtx, desiredCh) }()
	go func() { errCh <- ready.Serve(runCtx, opts.ReadyAddr, tracker, log.WithName("ready")) }()
	go tracker.Run(runCtx)
	if reporterRun != nil {
		go reporterRun(runCtx)
	}
	go func() {
		applier.Run(runCtx, desiredCh)
		errCh <- nil
	}()

	log.Info("agent started", "mode", ModeRun,
		"desiredSource", desiredSourceName(opts), "ack", opts.AckMode, "readyAddr", opts.ReadyAddr)

	select {
	case <-runCtx.Done():
		return nil
	case err := <-errCh:
		if err != nil && runCtx.Err() == nil {
			return fmt.Errorf("agent component failed: %w", err)
		}
		return nil
	}
}

// buildDesiredSource picks the desired-state source: the Kubernetes ConfigMap
// watch in real deployments, the file poller for local PoC runs.
func buildDesiredSource(opts Options, kube kubernetes.Interface, log logr.Logger) func(context.Context, chan contract.DesiredConfigMap) error {
	if opts.DesiredDir != "" {
		src := &watch.FileSource{Dir: opts.DesiredDir, Log: log.WithName("watch")}
		return src.Run
	}
	src := &watch.ConfigMapSource{
		Client:    kube,
		Namespace: opts.Namespace,
		Name:      opts.DesiredConfigMap,
		Log:       log.WithName("watch"),
	}
	return src.Run
}

func buildReporter(opts Options, kube kubernetes.Interface, log logr.Logger) (ack.Reporter, func(context.Context)) {
	if opts.AckMode == AckLog {
		return ack.LogReporter{Log: log.WithName("ack")}, nil
	}
	reporter := ack.NewPodAnnotationReporter(kube, opts.Namespace, opts.PodName, log.WithName("ack"))
	return reporter, reporter.Run
}

// loadDesiredOnce fetches the current desired snapshot for init mode: from
// the file directory when configured, otherwise a single ConfigMap read.
func loadDesiredOnce(ctx context.Context, opts Options) (contract.DesiredConfigMap, error) {
	if opts.DesiredDir != "" {
		data := map[string]string{}
		for _, key := range []string{contract.DesiredConfigMapPGBouncerINIKey, contract.DesiredConfigMapDesiredKey} {
			content, err := os.ReadFile(filepath.Join(opts.DesiredDir, key))
			if err != nil {
				return contract.DesiredConfigMap{}, err
			}
			data[key] = string(content)
		}
		return contract.ParseDesiredConfigMap(data)
	}
	client, err := kubeClient(opts)
	if err != nil {
		return contract.DesiredConfigMap{}, err
	}
	cm, err := client.CoreV1().ConfigMaps(opts.Namespace).Get(ctx, opts.DesiredConfigMap, metav1.GetOptions{})
	if err != nil {
		return contract.DesiredConfigMap{}, err
	}
	return contract.ParseDesiredConfigMap(cm.Data)
}

func renderUserlist(opts Options) (string, error) {
	secretData, err := os.ReadFile(opts.InternalControlSecretFile)
	if err != nil {
		return "", err
	}
	internal, err := contract.ParseInternalControlSecret(secretData)
	if err != nil {
		return "", err
	}
	appContent := ""
	if opts.AppUserlistFile != "" {
		raw, err := os.ReadFile(opts.AppUserlistFile)
		if err != nil {
			return "", err
		}
		appContent = string(raw)
	}
	return userlist.Render(appContent, internal)
}

// resolveAdminCredentials prefers explicit flags, then falls back to the
// first admin account of the internal control secret.
func resolveAdminCredentials(opts Options) (string, string, error) {
	if opts.AdminUser != "" {
		return opts.AdminUser, opts.AdminPassword, nil
	}
	secretData, err := os.ReadFile(opts.InternalControlSecretFile)
	if err != nil {
		return "", "", fmt.Errorf("read internal control secret: %w", err)
	}
	internal, err := contract.ParseInternalControlSecret(secretData)
	if err != nil {
		return "", "", err
	}
	first := internal.AdminUsers[0]
	return first.Username, first.Password, nil
}

func kubeClient(opts Options) (kubernetes.Interface, error) {
	var cfg *rest.Config
	var err error
	if opts.Kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", opts.Kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("build kubernetes config: %w", err)
	}
	return kubernetes.NewForConfig(cfg)
}

func desiredSourceName(opts Options) string {
	if opts.DesiredDir != "" {
		return "file:" + opts.DesiredDir
	}
	return "configmap:" + opts.Namespace + "/" + opts.DesiredConfigMap
}

// writeFileAtomic replaces path via a same-directory temp file and rename, so
// PgBouncer can never observe a half-written config at RELOAD time.
func writeFileAtomic(path, content string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
