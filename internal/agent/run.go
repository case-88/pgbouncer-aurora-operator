package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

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
	// A booted PgBouncer is equivalent to the final state of every apply mode
	// except hold. Hold must execute PAUSE in the sidecar before it can be acked.
	if startupGenerationCanBeSeeded(desired.Desired.ApplyMode) {
		// Best-effort: a write failure only costs one harmless startup reload.
		if err := writeFileAtomic(generationMarkerPath(opts), strconv.FormatInt(desired.Desired.DesiredGeneration, 10)); err != nil {
			logging.Info(log, logging.Event{
				Summary: "marker write failed",
				Detail:  "failed to record the generation marker the init container materialized (best-effort); the sidecar will apply the boot generation once",
				Attrs:   []any{"error", err.Error()},
			})
		}
	}
	logging.Info(log, logging.Event{
		Summary: "pgbouncer.ini initialized",
		Attrs: []any{
			"path", opts.PGBouncerINIPath,
			"generation", desired.Desired.DesiredGeneration, "backendHost", desired.Desired.ExpectedBackendHost,
		},
	})

	if opts.ManagerSecretDir != "" {
		content, err := renderUserlist(opts)
		if err != nil {
			return fmt.Errorf("render userlist: %w", err)
		}
		if err := writeFileAtomic(opts.UserlistPath, content); err != nil {
			return fmt.Errorf("write userlist: %w", err)
		}
		logging.Info(log, logging.Event{
			Summary: "userlist initialized",
			Attrs:   []any{"path", opts.UserlistPath},
		})
	}
	return nil
}

// generationMarkerPath is where the init container records the desired
// generation it materialized into pgbouncer.ini, alongside the ini in the shared
// config volume. It is per-pod (ephemeral with the volume): every pod's init
// writes it fresh before the sidecar starts, so it never needs to survive a
// reschedule.
func generationMarkerPath(opts Options) string {
	return filepath.Join(filepath.Dir(opts.PGBouncerINIPath), ".applied-generation")
}

// startupGenerationCanBeSeeded reports whether booting with the rendered INI
// already reaches the apply mode's final state. Hold is excluded because its
// final state is paused, which only the runtime sidecar can establish.
func startupGenerationCanBeSeeded(mode contract.ApplyMode) bool {
	return mode != contract.ApplyModePauseKillReloadHold
}

// readInitialGeneration reads the generation the init container recorded so the
// sidecar can seed its applied generation and skip a redundant startup RELOAD. A
// missing or unparsable marker yields 0, which applies the first generation as
// before (no optimization, still correct).
func readInitialGeneration(opts Options) int64 {
	content, err := os.ReadFile(generationMarkerPath(opts))
	if err != nil {
		return 0
	}
	gen, err := strconv.ParseInt(strings.TrimSpace(string(content)), 10, 64)
	if err != nil || gen < 0 {
		return 0
	}
	return gen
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
		Admin: adminClient,
		WriteConfig: func(ini string) error {
			if err := writeFileAtomic(opts.PGBouncerINIPath, ini); err != nil {
				return err
			}
			// Re-render the merged userlist from the (possibly rotated) mounted
			// secrets on every apply, so a RELOAD picks up user/credential
			// changes instead of re-reading the stale init-time auth_file. init
			// renders it once; without this the sidecar never refreshed it and a
			// user add/remove or admin/stats rotation needed a pod restart.
			if opts.ManagerSecretDir != "" {
				content, err := renderUserlist(opts)
				if err != nil {
					return fmt.Errorf("render userlist: %w", err)
				}
				if err := writeFileAtomic(opts.UserlistPath, content); err != nil {
					return fmt.Errorf("write userlist: %w", err)
				}
			}
			return nil
		},
		Report:            reporter.Report,
		Log:               log.WithName("apply"),
		KillSweepInterval: opts.KillSweepInterval,
		// Seeded from the init container's marker: skips a redundant startup
		// RELOAD when the first desired still matches the generation init
		// materialized (a generation compare, no ini diff).
		InitialGeneration: readInitialGeneration(opts),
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

	logging.Info(log, logging.Event{
		Summary: "agent started",
		Attrs: []any{
			"mode", ModeRun,
			"desiredSource", desiredSourceName(opts), "ack", opts.AckMode, "readyAddr", opts.ReadyAddr,
		},
	})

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
	manager, err := readManagerSecretDir(opts.ManagerSecretDir)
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
	return userlist.Render(appContent, manager.UserlistUsers())
}

// readManagerSecretDir reads the manager secret's flat keys from its mounted
// directory (each key is a file). Absent optional keys are skipped;
// ParseManagerSecret enforces the required ones.
func readManagerSecretDir(dir string) (contract.ManagerSecret, error) {
	keys := []string{
		contract.ManagerKeyDiscoveryUsername, contract.ManagerKeyDiscoveryPassword,
		contract.ManagerKeyMonitorUsername, contract.ManagerKeyMonitorPassword,
		contract.ManagerKeyAdminUsername, contract.ManagerKeyAdminPassword,
		contract.ManagerKeyStatsUsername, contract.ManagerKeyStatsPassword,
	}
	data := map[string]string{}
	for _, key := range keys {
		content, err := os.ReadFile(filepath.Join(dir, key))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return contract.ManagerSecret{}, err
		}
		data[key] = string(content)
	}
	return contract.ParseManagerSecret(data)
}

// resolveAdminCredentials prefers explicit flags, then falls back to the
// manager secret's admin account.
func resolveAdminCredentials(opts Options) (string, string, error) {
	if opts.AdminUser != "" {
		return opts.AdminUser, opts.AdminPassword, nil
	}
	manager, err := readManagerSecretDir(opts.ManagerSecretDir)
	if err != nil {
		return "", "", fmt.Errorf("read manager secret: %w", err)
	}
	return manager.AdminUsername, manager.AdminPassword, nil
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
