// Init-container rendering orchestration.
package agent

import (
	"context"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// RenderInitConfig is the init container's whole job: render the first
// pgbouncer.ini from the current published payload and record its generation,
// then exit so PgBouncer boots on it. The sidecar seeds its applied
// generation from the marker and skips a redundant startup RELOAD. A
// ConfigMap with no desired payload yet writes marker 0 and leaves the
// baked-in config in place — the sidecar applies the first generation when it
// appears. It is a few lines over RenderINI; the init container is the same
// binary run with --init, not a separate file.
func RenderInitConfig(ctx context.Context, desired DesiredReader, secrets SecretReader, configPath, markerPath, userlistFallback string) error {
	d, ok, err := desired.ReadDesired(ctx)
	if err != nil {
		return err
	}
	// auth_file is operator-owned. The explicit path remains an injection point
	// for tests and standalone agent use, not a Desired payload override.
	userlistPath := userlistFallback
	if userlistPath == "" {
		userlistPath = contract.AuthFilePath
	}
	// Render the userlist from the two Secrets, independent of the desired
	// payload — PgBouncer must accept the sidecar's admin login even before a
	// generation is published. Returns the manager accounts for the ini too.
	accounts, _, err := WriteUserlist(ctx, secrets, userlistPath)
	if err != nil {
		return err
	}

	if !ok {
		return WriteMarker(markerPath, 0)
	}
	ini, err := RenderINI(d, accounts)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(configPath, ini); err != nil {
		return err
	}
	return WriteMarker(markerPath, d.DesiredGeneration)
}

// WriteUserlist renders the final userlist from the mounted Secrets (app
// userlist.txt + manager admin/stats) and atomically writes it (0644) to path.
// PgBouncer runs as a different UID from the agent and must be able to read the
// file. Shared by init and sidecar apply paths.
func WriteUserlist(ctx context.Context, secrets SecretReader, path string) (ManagerAccounts, bool, error) {
	userlist, err := secrets.ReadUserlist(ctx)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	accounts, err := secrets.ReadManagerAccounts(ctx)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	content, err := RenderUserlist(userlist, accounts.Admin, accounts.Stats)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	changed, err := writeFileAtomicIfChanged(path, content)
	if err != nil {
		return ManagerAccounts{}, false, err
	}
	return accounts, changed, nil
}
