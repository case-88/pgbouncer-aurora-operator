// §5.5 · internal/pgbouncer · 완료 기준: 같은 입력에서 같은 바이트가 나온다. operator 소유 항목을 사용자가 덮으면 거부된다.
package pgbouncer

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestMergeIsKeyLevelForSettingsAndEntryLevelForDatabases(t *testing.T) {
	common := Config{
		Settings:  Section{"pool_mode": "transaction", "listen_port": "6432", "max_client_conn": "100"},
		Databases: map[string]Section{"*": {"dbname": "postgres"}, "app": {"dbname": "app", "pool_size": "5"}},
		Users:     map[string]Section{"alice": {"pool_mode": "session"}},
	}
	override := Config{
		Settings:  Section{"max_client_conn": "500", "default_pool_size": "20"},
		Databases: map[string]Section{"app": {"dbname": "app_ro"}},
	}
	got := Merge(common, override)

	if got.Settings["max_client_conn"] != "500" || got.Settings["default_pool_size"] != "20" || got.Settings["pool_mode"] != "transaction" {
		t.Errorf("[pgbouncer] 는 key 단위로 덮여야 한다: %v", got.Settings)
	}
	if !reflect.DeepEqual(got.Databases["app"], Section{"dbname": "app_ro"}) {
		t.Errorf("[databases] 항목은 통째로 바뀌어야 한다(pool_size 가 남으면 안 된다): %v", got.Databases["app"])
	}
	if !reflect.DeepEqual(got.Databases["*"], Section{"dbname": "postgres"}) || !reflect.DeepEqual(got.Users, common.Users) {
		t.Errorf("override 에 없는 항목은 그대로여야 한다")
	}
	if common.Settings["max_client_conn"] != "100" || common.Databases["app"]["pool_size"] != "5" {
		t.Errorf("Merge 가 입력을 바꿨다")
	}
	got.Users["alice"]["pool_mode"] = "changed"
	if common.Users["alice"]["pool_mode"] != "session" {
		t.Errorf("결과가 입력과 map 을 공유한다")
	}
	if empty := Merge(common, Config{}); !reflect.DeepEqual(empty, common) {
		t.Errorf("빈 override 는 복사본이어야 한다")
	}
}

func TestOverrideCannotTouchCommonOnlyKeys(t *testing.T) {
	for _, k := range commonOnlyKeys {
		if err := ValidateOverride(Config{Settings: Section{k: "x"}}); err == nil || !strings.Contains(err.Error(), k) {
			t.Errorf("override 의 %s 는 거부돼야 한다: %v", k, err)
		}
	}
	if err := ValidateOverride(Config{Settings: Section{"max_client_conn": "10"}}); err != nil {
		t.Errorf("공통 전용이 아닌 key 는 허용: %v", err)
	}
}

func TestValidateRejectsOwnershipAndFormat(t *testing.T) {
	reserved := []string{"/etc/pgbouncer", "/etc/pgbouncer/secrets"}
	cases := []struct {
		name string
		c    Config
		want string
	}{
		{"auth_file", Config{Settings: Section{"auth_file": "/x"}}, "auth_file 은 operator 소유"},
		{"server_round_robin", Config{Settings: Section{"server_round_robin": "0"}}, "server_round_robin 은 operator 소유"},
		{"load_balance_hosts in [pgbouncer]", Config{Settings: Section{"load_balance_hosts": "round-robin"}}, "load_balance_hosts 은 operator 소유"},
		{"databases 비어 있음", Config{Settings: Section{"pool_mode": "transaction"}}, "[databases] 항목이 하나 이상"},
		{"databases host", Config{Databases: map[string]Section{"*": {"host": "h"}}}, "[databases] * 의 host 는 operator"},
		{"databases port", Config{Databases: map[string]Section{"*": {"port": "1"}}}, "[databases] * 의 port 는 operator"},
		{"databases load_balance_hosts", Config{Databases: map[string]Section{"*": {"load_balance_hosts": "disable"}}}, "[databases] * 의 load_balance_hosts 는 operator"},
		{"listen_addr 빈 값", Config{Settings: Section{"listen_addr": " "}}, "listen_addr 는 비어"},
		{"listen_port 범위", Config{Settings: Section{"listen_port": "0"}}, "listen_port 는 1~65535"},
		{"listen_port 문자", Config{Settings: Section{"listen_port": "abc"}}, "listen_port 는 1~65535"},
		{"socket dir 빈 값", Config{Settings: Section{"unix_socket_dir": ""}}, "unix_socket_dir 는 비어"},
		{"socket dir 상대", Config{Settings: Section{"unix_socket_dir": "run/pgbouncer"}}, "절대 경로"},
		{"socket dir root", Config{Settings: Section{"unix_socket_dir": "/"}}, "root"},
		{"socket dir 예약 경로와 같음", Config{Settings: Section{"unix_socket_dir": "/etc/pgbouncer"}}, "겹친다"},
		{"socket dir 예약 경로 아래", Config{Settings: Section{"unix_socket_dir": "/etc/pgbouncer/sock"}}, "겹친다"},
		{"socket dir 예약 경로의 부모", Config{Settings: Section{"unix_socket_dir": "/etc"}}, "겹친다"},
		{"socket mode 세 자리", Config{Settings: Section{"unix_socket_mode": "777"}}, "네 자리 8진수"},
		{"socket mode 8", Config{Settings: Section{"unix_socket_mode": "0778"}}, "네 자리 8진수"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := Validate(c.c, reserved)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("거부 사유에 %q 가 없다: %v", c.want, err)
			}
		})
	}
	ok := Normalize(Config{Settings: Section{"pool_mode": "transaction"}, Databases: map[string]Section{"*": {}}})
	if err := Validate(ok, reserved); err != nil {
		t.Errorf("정상 설정이 거부됐다: %v", err)
	}
	many := Config{Settings: Section{"auth_file": "x", "listen_port": "0", "unix_socket_mode": "1"}}
	err := Validate(many, reserved)
	for _, want := range []string{"auth_file", "listen_port", "unix_socket_mode"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("모든 위반을 한 번에 모아야 한다. %s 가 빠졌다: %v", want, err)
		}
	}
}

func TestNormalizeFillsOnlyMissing(t *testing.T) {
	got := Normalize(Config{Settings: Section{"listen_port": "5433"}})
	want := Section{"listen_addr": "*", "listen_port": "5433", "unix_socket_dir": "/var/run/pgbouncer", "unix_socket_mode": "0777"}
	if !reflect.DeepEqual(got.Settings, want) {
		t.Errorf("Normalize = %v, want %v", got.Settings, want)
	}
	if ListenPort(got) != 5433 {
		t.Errorf("ListenPort = %d", ListenPort(got))
	}
	if ListenPort(Normalize(Config{})) != 6432 {
		t.Errorf("기본 listen_port 는 6432 여야 한다")
	}
}

func TestFinalizeInjectsFixedValuesAndBackends(t *testing.T) {
	user := Normalize(Config{
		Settings:  Section{"pool_mode": "transaction", "admin_users": "ops, admin ,ops", "auth_type": "scram-sha-256"},
		Databases: map[string]Section{"*": {}, "app": {"dbname": "app"}},
	})
	f := Final{BackendHosts: []string{"b.example", "a.example"}, BackendPort: 5432, AuthFile: "/etc/pgbouncer/userlist.txt", AdminUser: "admin", StatsUser: "stats"}
	got := Finalize(user, f)

	checks := map[string]string{
		"server_round_robin": "1",
		"auth_file":          "/etc/pgbouncer/userlist.txt",
		"auth_type":          "scram-sha-256", // 사용자 값이 이긴다
		"admin_users":        "ops,admin",     // 공백 제거·중복 제거·manager 계정은 이미 있음
		"stats_users":        "stats",
		"pool_mode":          "transaction",
	}
	for k, want := range checks {
		if got.Settings[k] != want {
			t.Errorf("Settings[%s] = %q, want %q", k, got.Settings[k], want)
		}
	}
	if _, ok := got.Settings["load_balance_hosts"]; ok {
		t.Errorf("load_balance_hosts 는 [pgbouncer] 가 아니라 [databases] 항목 key 다")
	}
	for name, db := range got.Databases {
		if db["host"] != "b.example,a.example" || db["port"] != "5432" || db["load_balance_hosts"] != "round-robin" {
			t.Errorf("[databases] %s 에 backend 가 순서대로, load_balance_hosts=round-robin 과 함께 들어가야 한다: %v", name, db)
		}
	}
	if got.Databases["app"]["dbname"] != "app" {
		t.Errorf("사용자 항목 값이 사라졌다")
	}
	if user.Settings["auth_file"] != "" || user.Databases["*"]["host"] != "" {
		t.Errorf("Finalize 가 입력을 바꿨다")
	}
	if noAuth := Finalize(Normalize(Config{}), f); noAuth.Settings["auth_type"] != DefaultAuthType {
		t.Errorf("auth_type 기본값 = %q", noAuth.Settings["auth_type"])
	}
}

func TestINIIsDeterministicAndKeepsHostOrder(t *testing.T) {
	build := func() Config {
		return Finalize(Normalize(Config{
			Settings:  Section{"pool_mode": "transaction", "server_tls_sslmode": "verify-full", "listen_port": "6432"},
			Databases: map[string]Section{"*": {}, "app": {"dbname": "app", "pool_size": "5"}},
			Users:     map[string]Section{"alice": {"pool_mode": "session"}, "bob": {"max_user_connections": "3"}},
		}), Final{BackendHosts: []string{"w.example", "r2.example", "r1.example"}, BackendPort: 5432, AuthFile: "/etc/pgbouncer/userlist.txt", AdminUser: "admin", StatsUser: "stats"})
	}
	want := `[databases]
* = host=w.example,r2.example,r1.example load_balance_hosts=round-robin port=5432
app = dbname=app host=w.example,r2.example,r1.example load_balance_hosts=round-robin pool_size=5 port=5432

[users]
alice = pool_mode=session
bob = max_user_connections=3

[pgbouncer]
admin_users = admin
auth_file = /etc/pgbouncer/userlist.txt
auth_type = md5
listen_addr = *
listen_port = 6432
pool_mode = transaction
server_round_robin = 1
server_tls_sslmode = verify-full
stats_users = stats
unix_socket_dir = /var/run/pgbouncer
unix_socket_mode = 0777
`
	first := INI(build())
	if string(first) != want {
		t.Fatalf("INI 가 기대와 다르다:\n%s", first)
	}
	for i := range 50 {
		if again := INI(build()); !bytes.Equal(first, again) {
			t.Fatalf("같은 입력에서 다른 바이트가 나왔다 (%d번째)", i)
		}
	}
}

func TestINIQuotesValuesWithSpaces(t *testing.T) {
	got := INI(Config{Databases: map[string]Section{"app": {"application_name": "my app", "dbname": "a'b", "empty": ""}}})
	if !strings.Contains(string(got), "app = application_name='my app' dbname='a''b' empty=''") {
		t.Errorf("공백·따옴표·빈 값은 작은따옴표로 감싸야 한다:\n%s", got)
	}
	if strings.Contains(string(got), "[users]") {
		t.Errorf("비어 있는 [users] 는 쓰지 않는다")
	}
}
