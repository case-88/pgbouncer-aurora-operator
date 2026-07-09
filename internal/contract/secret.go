package contract

import (
	"fmt"
	"strings"
)

// SecretUser is a username/password pair used for userlist rendering and the
// manager secret's admin/stats accounts.
type SecretUser struct {
	Username string
	Password string
}

// Manager secret flat keys. The manager secret carries the machine accounts
// shared by the operator and agent: the discovery/monitor DB login and the
// PgBouncer admin/stats accounts.
const (
	ManagerKeyDiscoveryUsername = "discovery_username"
	ManagerKeyDiscoveryPassword = "discovery_password"
	ManagerKeyMonitorUsername   = "monitor_username"
	ManagerKeyMonitorPassword   = "monitor_password"
	ManagerKeyAdminUsername     = "admin_username"
	ManagerKeyAdminPassword     = "admin_password"
	ManagerKeyStatsUsername     = "stats_username"
	ManagerKeyStatsPassword     = "stats_password"
)

// ManagerSecret is the parsed manager secret. discovery_* and admin_* are
// required; monitor_* falls back to discovery_* when unset; stats_* is optional.
type ManagerSecret struct {
	DiscoveryUsername string
	DiscoveryPassword string
	MonitorUsername   string
	MonitorPassword   string
	AdminUsername     string
	AdminPassword     string
	StatsUsername     string
	StatsPassword     string
}

// ParseManagerSecret reads the flat keys from a secret's data map: the operator
// passes the Secret's stringified Data, the agent passes the key files read
// from the mounted secret directory. monitor_* falls back to discovery_* when
// empty.
func ParseManagerSecret(data map[string]string) (ManagerSecret, error) {
	s := ManagerSecret{
		DiscoveryUsername: strings.TrimSpace(data[ManagerKeyDiscoveryUsername]),
		DiscoveryPassword: data[ManagerKeyDiscoveryPassword],
		MonitorUsername:   strings.TrimSpace(data[ManagerKeyMonitorUsername]),
		MonitorPassword:   data[ManagerKeyMonitorPassword],
		AdminUsername:     strings.TrimSpace(data[ManagerKeyAdminUsername]),
		AdminPassword:     data[ManagerKeyAdminPassword],
		StatsUsername:     strings.TrimSpace(data[ManagerKeyStatsUsername]),
		StatsPassword:     data[ManagerKeyStatsPassword],
	}
	if s.MonitorUsername == "" {
		s.MonitorUsername = s.DiscoveryUsername
		s.MonitorPassword = s.DiscoveryPassword
	}
	if err := s.Validate(); err != nil {
		return ManagerSecret{}, err
	}
	return s, nil
}

// Validate checks the required accounts are present and consistent.
func (s ManagerSecret) Validate() error {
	var problems []string
	if s.DiscoveryUsername == "" {
		problems = append(problems, ManagerKeyDiscoveryUsername+" must not be empty")
	}
	if strings.TrimSpace(s.DiscoveryPassword) == "" {
		problems = append(problems, ManagerKeyDiscoveryPassword+" must not be empty")
	}
	if s.AdminUsername == "" {
		problems = append(problems, ManagerKeyAdminUsername+" must not be empty")
	}
	if strings.TrimSpace(s.AdminPassword) == "" {
		problems = append(problems, ManagerKeyAdminPassword+" must not be empty")
	}
	if s.MonitorUsername != "" && strings.TrimSpace(s.MonitorPassword) == "" {
		problems = append(problems, ManagerKeyMonitorPassword+" must not be empty when "+ManagerKeyMonitorUsername+" is set")
	}
	if s.StatsUsername != "" && strings.TrimSpace(s.StatsPassword) == "" {
		problems = append(problems, ManagerKeyStatsPassword+" must not be empty when "+ManagerKeyStatsUsername+" is set")
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid manager secret: %s", strings.Join(problems, "; "))
	}
	return nil
}

// DiscoveryUser is the account the operator uses for Aurora discovery.
func (s ManagerSecret) DiscoveryUser() SecretUser {
	return SecretUser{Username: s.DiscoveryUsername, Password: s.DiscoveryPassword}
}

// MonitorUser is the account the operator uses for direct monitor probes; it
// falls back to the discovery account (resolved in ParseManagerSecret).
func (s ManagerSecret) MonitorUser() SecretUser {
	return SecretUser{Username: s.MonitorUsername, Password: s.MonitorPassword}
}

// UserlistUsers are the accounts merged into the final userlist.txt: the admin
// and stats accounts only (never discovery/monitor). Deduped by username.
func (s ManagerSecret) UserlistUsers() []SecretUser {
	candidates := []SecretUser{{Username: s.AdminUsername, Password: s.AdminPassword}}
	if s.StatsUsername != "" {
		candidates = append(candidates, SecretUser{Username: s.StatsUsername, Password: s.StatsPassword})
	}
	seen := map[string]bool{}
	out := make([]SecretUser, 0, len(candidates))
	for _, u := range candidates {
		if u.Username == "" || seen[u.Username] {
			continue
		}
		seen[u.Username] = true
		out = append(out, u)
	}
	return out
}

// AdminUsernames returns the admin usernames to merge into
// config.pgbouncer.admin_users (a single account from the manager secret).
func (s ManagerSecret) AdminUsernames() []string {
	if s.AdminUsername == "" {
		return nil
	}
	return []string{s.AdminUsername}
}

// StatsUsernames returns the stats usernames to merge into
// config.pgbouncer.stats_users (optional).
func (s ManagerSecret) StatsUsernames() []string {
	if s.StatsUsername == "" {
		return nil
	}
	return []string{s.StatsUsername}
}
