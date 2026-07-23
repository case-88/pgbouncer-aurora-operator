// Pure deterministic ini and userlist rendering.
package agent

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// RenderINI builds the complete pgbouncer.ini for one Desired payload. It is
// pure and deterministic: map sections render sorted by key, and the backend
// hosts keep the exact order control decided. The [pgbouncer] section applies
// the agent-owned auth defaults and folds the manager console usernames into
// admin_users/stats_users (accounts). This is the only place an ini is
// rendered — init and sidecar both call it with the same accounts.
func RenderINI(d contract.Desired, accounts ManagerAccounts) (string, error) {
	if err := d.ValidateConfig(); err != nil {
		return "", err
	}
	runtime, err := contract.ResolveRuntimeSettings(d.Settings)
	if err != nil {
		return "", err
	}

	var b strings.Builder
	settings := pgbouncerSettings(d.Settings, accounts, runtime)
	databases := d.Databases
	if len(databases) == 0 {
		databases = map[string]map[string]string{"*": {}}
	}

	b.WriteString("[databases]\n")
	for _, name := range sortedKeys(databases) {
		fmt.Fprintf(&b, "%s = host=%s port=%d", name, strings.Join(d.BackendHosts, ","), d.BackendPort)
		options := databases[name]
		for _, key := range sortedKeys(options) {
			fmt.Fprintf(&b, " %s=%s", key, options[key])
		}
		b.WriteByte('\n')
	}
	b.WriteString("\n[pgbouncer]\n")
	for _, key := range sortedKeys(settings) {
		fmt.Fprintf(&b, "%s = %s\n", key, settings[key])
	}
	renderOptionSection(&b, "users", d.Users)
	renderOptionSection(&b, "peers", d.Peers)
	return b.String(), nil
}

// pgbouncerSettings applies the [pgbouncer] auth config the agent owns because
// it — not the operator — reads the manager Secret: the auth_type/auth_file
// defaults (user config wins), and the manager console usernames folded into
// admin_users/stats_users. Without admin_users the sidecar cannot run admin
// commands, so the accounts are always appended (after any user value,
// deduped). This mirrors the old render/config.go.
func pgbouncerSettings(user map[string]string, accounts ManagerAccounts, runtime contract.RuntimeSettings) map[string]string {
	settings := normalizedManagedSettings(user)
	if _, found := settings["auth_type"]; !found {
		settings["auth_type"] = contract.DefaultAuthType
	}
	settings["auth_file"] = contract.AuthFilePath
	settings["listen_addr"] = runtime.ListenAddress
	settings["listen_port"] = strconv.FormatInt(int64(runtime.ListenPort), 10)
	settings["unix_socket_dir"] = runtime.SocketDir
	settings["unix_socket_mode"] = runtime.SocketMode
	settings["admin_users"] = appendCSV(settings["admin_users"], accounts.Admin.Username)
	settings["stats_users"] = appendCSV(settings["stats_users"], accounts.Stats.Username)
	if settings["admin_users"] == "" {
		delete(settings, "admin_users")
	}
	if settings["stats_users"] == "" {
		delete(settings, "stats_users")
	}
	return settings
}

func renderOptionSection(b *strings.Builder, name string, entries map[string]map[string]string) {
	if len(entries) == 0 {
		return
	}
	fmt.Fprintf(b, "\n[%s]\n", name)
	for _, entry := range sortedKeys(entries) {
		fmt.Fprintf(b, "%s =", entry)
		options := entries[entry]
		for _, key := range sortedKeys(options) {
			fmt.Fprintf(b, " %s=%s", key, options[key])
		}
		b.WriteByte('\n')
	}
}

func normalizedManagedSettings(options map[string]string) map[string]string {
	out := make(map[string]string, len(options))
	for key, value := range options {
		lowered := strings.ToLower(key)
		switch lowered {
		case "auth_type", "admin_users", "stats_users", "listen_addr", "listen_port", "unix_socket_dir", "unix_socket_mode":
			out[lowered] = value
		default:
			out[key] = value
		}
	}
	return out
}

// appendCSV appends account to a comma-separated value, skipping an empty
// account and dropping duplicates; the user's entries keep their order first.
func appendCSV(value, account string) string {
	if account == "" {
		return value
	}
	for _, existing := range strings.Split(value, ",") {
		if strings.TrimSpace(existing) == account {
			return value
		}
	}
	if strings.TrimSpace(value) == "" {
		return account
	}
	return value + "," + account
}

// UserlistAccount is one "user" "password" entry for the rendered userlist.
type UserlistAccount struct {
	Username string
	Password string
}

// RenderUserlist builds the final PgBouncer userlist from the user Secret's
// userlist.txt plus the manager Secret's admin/stats accounts, so the sidecar
// can actually log in to the admin console. Entries are
// deduplicated by username; the same username with two different passwords is
// a hard error (the operator/user must not collide). The result keeps the
// user's lines first, then the appended accounts, each as `"user" "password"`.
func RenderUserlist(userUserlist string, accounts ...UserlistAccount) (string, error) {
	var order []string
	byUser := map[string]string{}
	add := func(user, password string) error {
		if user == "" {
			return nil
		}
		if existing, ok := byUser[user]; ok {
			if existing != password {
				return fmt.Errorf("userlist conflict: user %q has two different passwords", user)
			}
			return nil // identical duplicate: drop
		}
		byUser[user] = password
		order = append(order, user)
		return nil
	}

	for _, line := range strings.Split(userUserlist, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		user, password, ok := userlistFields(line)
		if !ok {
			continue // ignore comments / malformed lines
		}
		if err := add(user, password); err != nil {
			return "", err
		}
	}
	for _, account := range accounts {
		if err := add(account.Username, account.Password); err != nil {
			return "", err
		}
	}

	var b strings.Builder
	for _, user := range order {
		fmt.Fprintf(&b, "%q %q\n", user, byUser[user])
	}
	return b.String(), nil
}

// userlistFields pulls the first two double-quoted fields (user, password)
// out of a PgBouncer userlist line. Extra fields are ignored.
func userlistFields(line string) (user, password string, ok bool) {
	var fields []string
	var cur strings.Builder
	inQuote := false
	for _, r := range line {
		switch {
		case r == '"':
			if inQuote {
				fields = append(fields, cur.String())
				cur.Reset()
			}
			inQuote = !inQuote
		case inQuote:
			cur.WriteRune(r)
		}
	}
	if len(fields) < 2 {
		return "", "", false
	}
	return fields[0], fields[1], true
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
