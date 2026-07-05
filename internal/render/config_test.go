package render

import (
	"strings"
	"testing"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestPgBouncerINIConfigSectionsAndInstanceOverride(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.Discovery.Port = 5432
	spec.PgBouncer.Config = v1alpha1.PgBouncerConfigSpec{
		PgBouncer: map[string]string{"default_pool_size": "300", "listen_port": "16432", "pool_mode": "transaction"},
		Databases: map[string]map[string]string{
			"*":     {"pool_size": "300", "user": "svc"},
			"admin": {"user": "admin"},
		},
		Users: map[string]map[string]string{"svc": {"pool_size": "20"}},
		Peers: map[string]map[string]string{"peer-1": {"host": "pgbouncer-1", "port": "6432"}},
	}
	spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{
		Name: "db-1",
		Config: v1alpha1.PgBouncerConfigSpec{
			PgBouncer: map[string]string{"default_pool_size": "100"},
			Databases: map[string]map[string]string{
				"*": {"pool_size": "100"},
			},
		},
	}}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example", Port: 5432})
	for _, expected := range []string{
		"* = host=db-1.example port=5432 pool_size=100 user=svc",
		"admin = host=db-1.example port=5432 user=admin",
		"auth_file = /etc/pgbouncer/userlist.txt",
		"listen_port = 16432",
		"pool_mode = transaction",
		"default_pool_size = 100",
		"server_login_retry = 10",
		"[users]\nsvc = pool_size=20",
		"[peers]\npeer-1 = host=pgbouncer-1 port=6432",
	} {
		if !strings.Contains(ini, expected) {
			t.Fatalf("missing %q in:\n%s", expected, ini)
		}
	}
}

func TestPgBouncerINIDatabaseSectionProtectsManagedKeys(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.Discovery.Port = 5432
	spec.PgBouncer.Config.Databases = map[string]map[string]string{
		"*": {
			"host": "evil.example",
			"port": "15432",
			"user": "svc",
		},
	}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example"})
	for _, expected := range []string{
		"* = host=db-1.example port=5432 user=svc",
	} {
		if !strings.Contains(ini, expected) {
			t.Fatalf("missing %q in:\n%s", expected, ini)
		}
	}
	for _, unexpected := range []string{
		"host=evil.example",
		"port=15432",
	} {
		if strings.Contains(ini, unexpected) {
			t.Fatalf("unexpected %q in:\n%s", unexpected, ini)
		}
	}
}

func TestPgBouncerINIRendersCustomDatabaseNameAsUserConfig(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.Discovery.Port = 5432
	spec.Discovery.Database = "appdb"
	spec.PgBouncer.Config.Databases = map[string]map[string]string{
		"app": {
			"dbname": "appdb",
			"user":   "svc",
		},
		"analytics": {
			"dbname": "evil",
			"user":   "svc",
		},
	}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example"})
	expected := "analytics = host=db-1.example port=5432 dbname=evil user=svc"
	if !strings.Contains(ini, expected) {
		t.Fatalf("missing %q in:\n%s", expected, ini)
	}
}

func TestPgBouncerINIProtectsManagedKeysButAllowsConfigurableListenAddrAuthFileAndPidfile(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.PgBouncer.Config.PgBouncer = map[string]string{
		"listen_addr": "127.0.0.1",
		"listen_port": "15432",
		"auth_file":   "/tmp/userlist.txt",
		"auth_type":   "scram-sha-256",
		"pidfile":     "/tmp/pgbouncer.pid",
	}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example"})
	for _, expected := range []string{
		"listen_addr = 127.0.0.1",
		"listen_port = 15432",
		"auth_file = /tmp/userlist.txt",
		"auth_type = scram-sha-256",
		"pidfile = /tmp/pgbouncer.pid",
	} {
		if !strings.Contains(ini, expected) {
			t.Fatalf("missing %q in:\n%s", expected, ini)
		}
	}
	for _, unexpected := range []string{
		"listen_addr = 0.0.0.0",
		"auth_file = /etc/pgbouncer/userlist.txt",
	} {
		if strings.Contains(ini, unexpected) {
			t.Fatalf("unexpected %q in:\n%s", unexpected, ini)
		}
	}
}

func TestPgBouncerINIInstanceOverrideIgnoresGlobalOnlyPgBouncerKeys(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.PgBouncer.Config.PgBouncer = map[string]string{
		"auth_file":         "/base/userlist.txt",
		"default_pool_size": "300",
		"listen_addr":       "0.0.0.0",
		"listen_port":       "16432",
		"pidfile":           "/tmp/base.pid",
	}
	spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{
		Name: "db-1",
		Config: v1alpha1.PgBouncerConfigSpec{
			PgBouncer: map[string]string{
				"AUTH_FILE":         "/override/userlist.txt",
				"default_pool_size": "100",
				"Listen_Addr":       "127.0.0.1",
				"Listen_Port":       "25432",
				"PIDFILE":           "/tmp/override.pid",
			},
			Databases: map[string]map[string]string{
				"*": {
					"host": "override.example",
					"port": "15432",
					"user": "svc",
				},
			},
		},
	}}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example"})
	for _, expected := range []string{
		"auth_file = /base/userlist.txt",
		"default_pool_size = 100",
		"listen_addr = 0.0.0.0",
		"listen_port = 16432",
		"pidfile = /tmp/base.pid",
	} {
		if !strings.Contains(ini, expected) {
			t.Fatalf("missing %q in:\n%s", expected, ini)
		}
	}
	for _, unexpected := range []string{
		"AUTH_FILE = /override/userlist.txt",
		"Listen_Addr = 127.0.0.1",
		"Listen_Port = 25432",
		"PIDFILE = /tmp/override.pid",
		"host=override.example",
		"port=15432",
	} {
		if strings.Contains(ini, unexpected) {
			t.Fatalf("unexpected %q in:\n%s", unexpected, ini)
		}
	}

	if got := AuthFilePath(spec, "db-1"); got != "/base/userlist.txt" {
		t.Fatalf("instance override must not change auth file path: %q", got)
	}

	ignored := IgnoredInstanceOverridePgBouncerKeys(spec)
	for _, expected := range []string{
		"db-1.AUTH_FILE",
		"db-1.Listen_Addr",
		"db-1.Listen_Port",
		"db-1.PIDFILE",
		"db-1.databases.*.host",
		"db-1.databases.*.port",
	} {
		if !containsString(ignored, expected) {
			t.Fatalf("ignored keys missing %q in %#v", expected, ignored)
		}
	}
}

func TestPgBouncerINIRendersArbitraryConfigKeysWithoutValidation(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.PgBouncer.Config.PgBouncer = map[string]string{
		"future_unknown_option": "enabled",
		"pool_mode":             "transaction",
	}
	spec.PgBouncer.Config.Databases = map[string]map[string]string{
		"*": {"custom_db_option": "value", "user": "svc"},
	}
	spec.PgBouncer.Config.Users = map[string]map[string]string{
		"svc": {"custom_user_option": "value"},
	}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example", Port: 5432})
	for _, expected := range []string{
		"future_unknown_option = enabled",
		"* = host=db-1.example port=5432 custom_db_option=value user=svc",
		"svc = custom_user_option=value",
	} {
		if !strings.Contains(ini, expected) {
			t.Fatalf("missing %q in:\n%s", expected, ini)
		}
	}
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func TestPgBouncerINISanitizesControlCharacters(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.PgBouncer.Config.PgBouncer = map[string]string{
		"pool_mode": "transaction\nadmin_users = attacker",
	}
	spec.PgBouncer.Config.Databases = map[string]map[string]string{
		"app\ninjected": {"user": "svc\r\nadmin_users = attacker2"},
	}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example", Port: 5432})

	for _, line := range strings.Split(ini, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "admin_users") {
			t.Fatalf("newline in CR config value must not inject an ini directive: %q", line)
		}
		if strings.HasPrefix(strings.TrimSpace(line), "injected") {
			t.Fatalf("newline in database name must not inject an ini entry: %q", line)
		}
	}
	if strings.Contains(ini, "\r") {
		t.Fatalf("carriage returns must be stripped: %q", ini)
	}
}

func TestPgBouncerINIQuotesWhitespaceInSingleLineValues(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.PgBouncer.Config.Databases = map[string]map[string]string{
		"app":   {"user": "svc pool_size=1000"},
		"my db": {"po ol": "x"},
	}
	spec.PgBouncer.Config.Users = map[string]map[string]string{
		"svc": {"pool_mode": "transaction max_user_connections=999"},
	}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example", Port: 5432})

	if strings.Contains(ini, "user=svc pool_size=1000") {
		t.Fatalf("whitespace in value must not inject an extra token: %q", ini)
	}
	if !strings.Contains(ini, "user='svc pool_size=1000'") {
		t.Fatalf("whitespace value should be single-quoted: %q", ini)
	}
	if strings.Contains(ini, "pool_mode=transaction max_user_connections=999") {
		t.Fatalf("users section value must not inject an extra token: %q", ini)
	}
	if !strings.Contains(ini, "pool_mode='transaction max_user_connections=999'") {
		t.Fatalf("users section whitespace value should be single-quoted: %q", ini)
	}
	if strings.Contains(ini, "my db =") || strings.Contains(ini, "po ol=") {
		t.Fatalf("whitespace in names/keys must be stripped: %q", ini)
	}
}

func TestPgBouncerINIEscapesSingleQuotesInQuotedValues(t *testing.T) {
	spec := v1alpha1.PgBouncerAuroraSpec{}
	spec.PgBouncer.Config.Users = map[string]map[string]string{
		"svc": {"auth_query": "SELECT passwd FROM pg_shadow WHERE usename='$1'"},
	}

	ini := PgBouncerINI(spec, domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example", Port: 5432})

	want := `auth_query='SELECT passwd FROM pg_shadow WHERE usename=''$1'''`
	if !strings.Contains(ini, want) {
		t.Fatalf("embedded single quotes should be doubled inside quoted value, not stripped: %q", ini)
	}
}
