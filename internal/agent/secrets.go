// Mounted Secret access and agent runtime configuration.
package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Config is the in-pod agent's runtime configuration, assembled by cmd/agent
// from flags and the downward API. It is transport-facing only — no topology
// judgment lives here.
type Config struct {
	Namespace     string // POD_NAMESPACE: the ConfigMap and Pod live here.
	PodName       string // POD_NAME: the sidecar patches its ack onto this Pod.
	ConfigMapName string // the role ConfigMap: <cr>-writer / <cr>-reader.
	ConfigPath    string // where the rendered ini is written for PgBouncer.
	MarkerPath    string // generation marker the init container writes.
	UserlistPath  string // operator-owned auth_file path.

	AdminSocketDir   string // PgBouncer Unix admin socket dir (preferred).
	AdminHost        string // TCP host, local-run fallback when no socket dir.
	AdminPort        int
	AdminUser        string
	AdminPassword    string
	AdminDatabase    string // PgBouncer's admin pseudo-database.
	AdminConnections int    // pool size; DialPool forces it up to three.

	ManagerSecretDir string // mounted manager Secret (admin/stats flat keys).
	UserSecretDir    string // mounted user Secret (userlist.txt).
}

// ManagerAccounts are the PgBouncer console accounts from the manager Secret
// that the init container folds into the rendered userlist. Stats is optional
// (empty username is skipped).
type ManagerAccounts struct {
	Admin UserlistAccount
	Stats UserlistAccount
}

// SecretReader reads the mounted Secrets (files) for the init render and the
// sidecar's per-apply userlist refresh. MountedSecrets implements it against
// the mounted directories; tests fake it.
type SecretReader interface {
	ReadUserlist(ctx context.Context) (string, error)
	ReadManagerAccounts(ctx context.Context) (ManagerAccounts, error)
}

// MountedSecrets reads the manager and user Secrets from their mounted
// directories — Kubernetes projects each Secret key as a file. Reading
// locally means no per-Pod Secret API load; kubelet syncs rotations, and the
// sidecar re-reads on every apply so a RELOAD picks them up.
type MountedSecrets struct {
	ManagerDir string
	UserDir    string
}

// ReadUserlist returns the app userlist.txt from the mounted user Secret.
// A missing file is an empty list (the manager accounts still render).
func (m MountedSecrets) ReadUserlist(context.Context) (string, error) {
	data, err := os.ReadFile(filepath.Join(m.UserDir, "userlist.txt"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// ReadManagerAccounts returns the admin (required) and stats (optional)
// console accounts from the mounted manager Secret.
func (m MountedSecrets) ReadManagerAccounts(context.Context) (ManagerAccounts, error) {
	return ManagerAccounts{
		Admin: UserlistAccount{Username: strings.TrimSpace(m.file(contract.SecretKeyAdminUsername)), Password: m.file(contract.SecretKeyAdminPassword)},
		Stats: UserlistAccount{Username: strings.TrimSpace(m.file(contract.SecretKeyStatsUsername)), Password: m.file(contract.SecretKeyStatsPassword)},
	}, nil
}

// AdminPassword is the mounted admin password for the pgx admin login.
func (m MountedSecrets) AdminPassword() string { return m.file(contract.SecretKeyAdminPassword) }

// AdminUsername returns the admin account name from the mounted manager
// Secret, or "" when the key is absent so the caller keeps its default. The
// admin console must log in as whatever account the manager Secret defines,
// not a hardcoded name.
func (m MountedSecrets) AdminUsername() string {
	return strings.TrimSpace(m.file(contract.SecretKeyAdminUsername))
}

// file reads one flat-key file verbatim (a missing key is ""). Passwords are
// returned as stored; usernames are trimmed by the caller.
func (m MountedSecrets) file(key string) string {
	data, err := os.ReadFile(filepath.Join(m.ManagerDir, key))
	if err != nil {
		return ""
	}
	return string(data)
}
