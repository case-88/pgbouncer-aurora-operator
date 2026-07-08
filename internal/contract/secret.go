package contract

import (
	"fmt"
	"sort"
	"strings"

	"sigs.k8s.io/yaml"
)

// SecretUser is the minimal username/password entry shared by the internal
// control secret and later userlist rendering helpers.
type SecretUser struct {
	Username string `json:"username" yaml:"username"`
	Password string `json:"password" yaml:"password"`
}

// InternalControlSecret carries the local PgBouncer admin and stats accounts
// that the operator/agent own together.
type InternalControlSecret struct {
	AdminUsers []SecretUser `json:"admin_users" yaml:"admin_users"`
	StatsUsers []SecretUser `json:"stats_users,omitempty" yaml:"stats_users,omitempty"`
}

// AuroraAuthSecret is the direct backend credential used by discovery and
// monitor. The schema intentionally stays small and consistent with other
// machine-owned secrets.
type AuroraAuthSecret struct {
	Username string `json:"username" yaml:"username"`
	Password string `json:"password" yaml:"password"`
}

// ParseInternalControlSecret decodes the operator-owned admin credential
// bundle. YAML is accepted for tooling convenience, but the intended payload is
// still the JSON shape documented in v0.3 planning.
func ParseInternalControlSecret(data []byte) (InternalControlSecret, error) {
	var secret InternalControlSecret
	if err := yaml.Unmarshal(data, &secret); err != nil {
		return InternalControlSecret{}, fmt.Errorf("parse internal control secret: %w", err)
	}
	if err := secret.Validate(); err != nil {
		return InternalControlSecret{}, err
	}
	return secret, nil
}

// ParseAuroraAuthSecret decodes the single-account discovery/monitor secret.
func ParseAuroraAuthSecret(data []byte) (AuroraAuthSecret, error) {
	var secret AuroraAuthSecret
	if err := yaml.Unmarshal(data, &secret); err != nil {
		return AuroraAuthSecret{}, fmt.Errorf("parse aurora auth secret: %w", err)
	}
	if err := secret.Validate(); err != nil {
		return AuroraAuthSecret{}, err
	}
	return secret, nil
}

// Validate keeps the secret schema narrow without importing PgBouncer policy
// semantics. The contract only cares that the payload is renderable and
// unambiguous.
func (s InternalControlSecret) Validate() error {
	var problems []string
	if len(s.AdminUsers) == 0 {
		problems = append(problems, "admin_users must contain at least one entry")
	}
	passwordsByUser := map[string]string{}
	validateSecretUsers := func(field string, users []SecretUser) {
		for i, user := range users {
			prefix := fmt.Sprintf("%s[%d]", field, i)
			if strings.TrimSpace(user.Username) == "" {
				problems = append(problems, prefix+".username must not be empty")
			}
			if strings.TrimSpace(user.Password) == "" {
				problems = append(problems, prefix+".password must not be empty")
			}
			if user.Username == "" || user.Password == "" {
				continue
			}
			if previous, ok := passwordsByUser[user.Username]; ok && previous != user.Password {
				problems = append(problems, fmt.Sprintf("%s.username %q reuses a different password", prefix, user.Username))
				continue
			}
			passwordsByUser[user.Username] = user.Password
		}
	}
	validateSecretUsers("admin_users", s.AdminUsers)
	validateSecretUsers("stats_users", s.StatsUsers)
	if len(problems) > 0 {
		return fmt.Errorf("invalid internal control secret: %s", strings.Join(problems, "; "))
	}
	return nil
}

// AllUsers returns a stable merged view for userlist rendering. Exact duplicate
// entries collapse naturally, while conflicting duplicates are already rejected
// by Validate.
func (s InternalControlSecret) AllUsers() []SecretUser {
	ordered := map[string]SecretUser{}
	for _, user := range append(append([]SecretUser{}, s.AdminUsers...), s.StatsUsers...) {
		if _, exists := ordered[user.Username]; exists {
			continue
		}
		ordered[user.Username] = user
	}
	names := make([]string, 0, len(ordered))
	for name := range ordered {
		names = append(names, name)
	}
	sort.Strings(names)
	merged := make([]SecretUser, 0, len(names))
	for _, name := range names {
		merged = append(merged, ordered[name])
	}
	return merged
}

// Validate keeps the direct backend auth secret aligned with the documented
// username/password shape instead of carrying legacy aliases.
func (s AuroraAuthSecret) Validate() error {
	var problems []string
	if strings.TrimSpace(s.Username) == "" {
		problems = append(problems, "username must not be empty")
	}
	if strings.TrimSpace(s.Password) == "" {
		problems = append(problems, "password must not be empty")
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid aurora auth secret: %s", strings.Join(problems, "; "))
	}
	return nil
}
