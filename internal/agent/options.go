// Package agent wires the config-agent process together: option parsing,
// dependency assembly, and the init/sidecar run modes. cmd/agent stays a thin
// entrypoint on top of this package.
package agent

import (
	"flag"
	"fmt"
	"os"
	"time"
)

// Run modes. Init prepares files before PgBouncer starts; run is the sidecar
// that watches desired state and converges PgBouncer onto it.
const (
	ModeInit = "init"
	ModeRun  = "run"
)

// Ack transport selection.
const (
	AckPodAnnotation = "pod-annotation"
	AckLog           = "log"
)

// Options carries every knob the agent process accepts. Scenario semantics
// (apply mode, kill policy, drain grace) arrive through the desired contract
// instead; only agent-local wiring and tuning belong here.
type Options struct {
	Mode      string
	LogFormat string

	// Desired-state source: a directory for local PoC runs, otherwise the
	// deployment's desired ConfigMap through the Kubernetes API.
	DesiredDir       string
	DesiredConfigMap string
	Namespace        string
	PodName          string
	Kubeconfig       string

	// Rendered file targets shared with the PgBouncer container.
	PGBouncerINIPath string
	UserlistPath     string

	// Inputs for userlist rendering and admin credentials.
	AppUserlistFile           string
	InternalControlSecretFile string
	AdminUser                 string
	AdminPassword             string

	// Admin console endpoint.
	AdminSocketDir string
	AdminHost      string
	AdminPort      int

	ReadyAddr         string
	AckMode           string
	KillSweepInterval time.Duration
}

// ParseOptions reads flags (with environment fallbacks for pod identity) and
// validates the combination before any dependency is built.
func ParseOptions(args []string) (Options, error) {
	var opts Options
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.StringVar(&opts.Mode, "mode", ModeRun, "init: prepare files before PgBouncer starts; run: sidecar converge loop")
	fs.StringVar(&opts.LogFormat, "log-format", "pretty", "log output format: pretty or json")
	fs.StringVar(&opts.DesiredDir, "desired-dir", "", "directory holding pgbouncer.ini and pgbouncer.desired.yaml; enables the file source instead of the Kubernetes watch")
	fs.StringVar(&opts.DesiredConfigMap, "desired-configmap", "", "name of the desired ConfigMap to watch")
	fs.StringVar(&opts.Namespace, "namespace", os.Getenv("POD_NAMESPACE"), "namespace of the desired ConfigMap and this pod (default POD_NAMESPACE)")
	fs.StringVar(&opts.PodName, "pod-name", os.Getenv("POD_NAME"), "this pod's name for ack annotation patching (default POD_NAME)")
	fs.StringVar(&opts.Kubeconfig, "kubeconfig", "", "kubeconfig path for out-of-cluster runs; in-cluster config is used when empty")
	fs.StringVar(&opts.PGBouncerINIPath, "pgbouncer-ini", "/etc/pgbouncer/generated/pgbouncer.ini", "where the rendered pgbouncer.ini is written")
	fs.StringVar(&opts.UserlistPath, "userlist", "/etc/pgbouncer/generated/userlist.txt", "where the merged userlist.txt is written")
	fs.StringVar(&opts.AppUserlistFile, "app-userlist-file", "", "mounted application userlist.txt; merged into the rendered userlist when set")
	fs.StringVar(&opts.InternalControlSecretFile, "internal-control-secret-file", "", "mounted internal control secret (JSON with admin_users/stats_users)")
	fs.StringVar(&opts.AdminUser, "admin-user", "", "admin console user; defaults to the first admin_users entry of the internal control secret")
	fs.StringVar(&opts.AdminPassword, "admin-password", "", "admin console password; defaults to the matching internal control secret entry")
	fs.StringVar(&opts.AdminSocketDir, "admin-socket-dir", "/var/run/pgbouncer", "PgBouncer unix socket directory; preferred over TCP when set")
	fs.StringVar(&opts.AdminHost, "admin-host", "127.0.0.1", "admin console TCP host used when no socket directory is set")
	fs.IntVar(&opts.AdminPort, "admin-port", 6432, "admin console port")
	fs.StringVar(&opts.ReadyAddr, "ready-addr", ":8093", "listen address for /readyz and /healthz")
	fs.StringVar(&opts.AckMode, "ack", AckPodAnnotation, "ack transport: pod-annotation or log")
	fs.DurationVar(&opts.KillSweepInterval, "kill-sweep-interval", 500*time.Millisecond, "interval between kill sweeps while waiting for PAUSE to complete")
	if err := fs.Parse(args); err != nil {
		return Options{}, err
	}
	if err := opts.validate(); err != nil {
		return Options{}, err
	}
	return opts, nil
}

func (o Options) validate() error {
	if o.Mode != ModeInit && o.Mode != ModeRun {
		return fmt.Errorf("--mode must be %q or %q", ModeInit, ModeRun)
	}
	if o.DesiredDir == "" {
		if o.DesiredConfigMap == "" {
			return fmt.Errorf("either --desired-dir or --desired-configmap is required")
		}
		if o.Namespace == "" {
			return fmt.Errorf("--namespace (or POD_NAMESPACE) is required with --desired-configmap")
		}
	}
	if o.AckMode != AckPodAnnotation && o.AckMode != AckLog {
		return fmt.Errorf("--ack must be %q or %q", AckPodAnnotation, AckLog)
	}
	if o.Mode == ModeRun && o.AckMode == AckPodAnnotation && o.PodName == "" {
		return fmt.Errorf("--pod-name (or POD_NAME) is required with --ack=pod-annotation")
	}
	if o.InternalControlSecretFile == "" && o.AdminUser == "" && o.Mode == ModeRun {
		return fmt.Errorf("admin credentials required: set --internal-control-secret-file or --admin-user/--admin-password")
	}
	return nil
}
