// §5.5 · 설정 모델의 테스트

package pgbouncer

import (
	"bytes"
	"strings"
	"testing"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// mustINI 는 직렬화 경계를 지키는 입력에 쓴다.
func mustINI(t *testing.T, c Config) []byte {
	t.Helper()
	b, err := INI(c)
	if err != nil {
		t.Fatalf("INI: %v", err)
	}
	return b
}

func TestMergeIsKeyLevelForSettingsAndEntryLevelForDatabases(t *testing.T) {
	common := Config{
		Settings:  Section{"pool_mode": "transaction", "max_client_conn": "1000"},
		Databases: map[string]Section{"app": {"dbname": "app", "pool_size": "20"}},
	}
	override := Config{
		Settings:  Section{"pool_mode": "session"},
		Databases: map[string]Section{"app": {"dbname": "app"}},
	}

	got := Merge(common, override)

	// [pgbouncer] 는 key 단위: pool_mode 만 바뀌고 max_client_conn 은 남는다
	if got.Settings["pool_mode"] != "session" {
		t.Errorf("pool_mode = %q, want session", got.Settings["pool_mode"])
	}
	if got.Settings["max_client_conn"] != "1000" {
		t.Errorf("max_client_conn 이 사라졌다: %q", got.Settings["max_client_conn"])
	}

	// [databases] 는 항목 단위: app 항목이 통째로 바뀌므로 pool_size 는 없다
	if _, ok := got.Databases["app"]["pool_size"]; ok {
		t.Error("app 항목이 통째로 교체되지 않았다. pool_size 가 남아 있다")
	}

	// 불변식: 입력을 바꾸지 않는다
	if common.Settings["pool_mode"] != "transaction" {
		t.Error("common 을 고쳤다")
	}
	if _, ok := common.Databases["app"]["pool_size"]; !ok {
		t.Error("common 의 app 항목을 고쳤다")
	}

	// 빈 override 는 복사본을 돌려준다
	copyOnly := Merge(common, Config{})
	copyOnly.Settings["pool_mode"] = "손댐"
	if common.Settings["pool_mode"] != "transaction" {
		t.Error("돌려준 값을 고치면 common 이 함께 바뀐다. 사본이 아니다")
	}
}

func TestOverrideCannotTouchCommonOnlyKeys(t *testing.T) {
	override := Config{
		Settings: Section{
			"listen_addr":      "127.0.0.1",
			"listen_port":      "7000",
			"unix_socket_dir":  "/tmp/sock",
			"unix_socket_mode": "0700",
			"auth_file":        "/tmp/auth.txt",
		},
	}

	err := ValidateOverride(override)
	if err == nil {
		t.Fatal("공통 전용 key 다섯을 모두 건드렸는데 통과했다")
	}
	// 구현의 목록이 아니라 명세의 다섯 key 를 글자로 확인한다.
	for _, key := range []string{"listen_addr", "listen_port", "unix_socket_dir", "unix_socket_mode", "auth_file"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("위반 목록에 %q 가 없다: %v", key, err)
		}
	}

	// 이 다섯은 [pgbouncer] key 다. [databases] 항목 안의 같은 이름은 검사 대상이 아니다.
	if err := ValidateOverride(Config{Databases: map[string]Section{"app": override.Settings}}); err != nil {
		t.Errorf("[databases] 항목 안의 같은 이름이 거부됐다: %v", err)
	}

	if err := ValidateOverride(Config{}); err != nil {
		t.Errorf("빈 override 가 거부됐다: %v", err)
	}
}

func TestNormalizeFillsOnlyMissing(t *testing.T) {
	empty := Config{}
	got := Normalize(empty)
	for key, want := range map[string]string{
		"listen_addr":      DefaultListenAddr,
		"listen_port":      DefaultListenPort,
		"unix_socket_dir":  DefaultUnixSocketDir,
		"unix_socket_mode": DefaultUnixSocketMode,
	} {
		if got.Settings[key] != want {
			t.Errorf("Normalize 의 %s = %q, want %q", key, got.Settings[key], want)
		}
	}
	// 사용자가 적은 값은 그대로 둔다
	user := Config{Settings: Section{
		"listen_addr":     "10.0.0.1",
		"listen_port":     "7000",
		"unix_socket_dir": "/run/custom",
	}}
	got = Normalize(user)
	if got.Settings["listen_addr"] != "10.0.0.1" || got.Settings["listen_port"] != "7000" ||
		got.Settings["unix_socket_dir"] != "/run/custom" {
		t.Errorf("사용자 값을 덮었다: %v", got.Settings)
	}
	if got.Settings["unix_socket_mode"] != DefaultUnixSocketMode {
		t.Errorf("빠진 unix_socket_mode 를 채우지 않았다: %v", got.Settings)
	}
	// 입력 map 을 공유하지 않는다: 결과를 고쳐도, 채운 뒤에도 user 는 그대로다
	got.Settings["listen_addr"] = "changed"
	if _, filled := user.Settings["unix_socket_mode"]; filled || user.Settings["listen_addr"] != "10.0.0.1" {
		t.Errorf("Normalize 가 입력을 바꿨다: %v", user.Settings)
	}

	// 빈 문자열은 "적지 않음" 이 아니다. Normalize 는 그대로 두고 Validate 가 거부한다
	blank := Normalize(Config{Settings: Section{"listen_addr": ""}, Databases: map[string]Section{"app": {"dbname": "app"}}})
	if blank.Settings["listen_addr"] != "" {
		t.Errorf("빈 listen_addr 를 %q 로 바꿨다", blank.Settings["listen_addr"])
	}
	if err := Validate(blank, contract.ReservedPaths); err == nil || !strings.Contains(err.Error(), "listen_addr") {
		t.Errorf("빈 listen_addr 를 Validate 가 listen_addr 이유로 거부하지 않았다: %v", err)
	}

	// listen_port 는 앞자리 0 없는 10진수만 받는다. PgBouncer 는 "06432" 를 8진수로 읽는다.
	for port, ok := range map[string]bool{"6432": true, "1": true, "65535": true, "06432": false, "+6432": false, "0x1920": false, "65536": false, "0": false} {
		c := Normalize(Config{Settings: Section{"listen_port": port}, Databases: map[string]Section{"app": {"dbname": "app"}}})
		if got := ListenPort(c) != 0; got != ok {
			t.Errorf("ListenPort(%q) accepted=%v, want %v", port, got, ok)
		}
		if err := Validate(c, contract.ReservedPaths); (err == nil) != ok {
			t.Errorf("Validate(listen_port=%q) err=%v, want accepted=%v", port, err, ok)
		}
	}
}

func TestValidateRejectsOwnershipAndFormat(t *testing.T) {
	c := Config{
		Settings: Section{
			"auth_file":        "/etc/pgbouncer/userlist.txt",
			"listen_addr":      "  ",
			"listen_port":      "70000",
			"unix_socket_dir":  "/var/run/pgbouncer",
			"unix_socket_mode": "777",
		},
		Databases: map[string]Section{"app": {"host": "10.0.1.5"}},
	}

	err := Validate(c, contract.ReservedPaths)
	if err == nil {
		t.Fatal("위반 다섯을 넣었는데 통과했다")
	}
	for _, want := range []string{"auth_file", "listen_addr", "listen_port", "unix_socket_mode", "host"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("위반 목록에 %q 가 없다: %v", want, err)
		}
	}

	if err := Validate(Config{Settings: Section{"unix_socket_dir": "/var/run/pgbouncer", "unix_socket_mode": "0777"}}, contract.ReservedPaths); err == nil ||
		!strings.Contains(err.Error(), "[databases]") {
		t.Errorf("[databases] 가 빈 설정이 거부되지 않았다: %v", err)
	}

	// operator 소유 key 넷. conffile 을 받으면 다음 RELOAD 가 Agent 가 렌더한 파일 대신 그 파일을 읽는다
	for _, key := range []string{"conffile", "load_balance_hosts", "server_round_robin"} {
		bad := Config{
			Settings:  Section{"unix_socket_dir": "/var/run/pgbouncer", "unix_socket_mode": "0777", key: "x"},
			Databases: map[string]Section{"app": {}},
		}
		if err := Validate(bad, contract.ReservedPaths); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("[pgbouncer] %q 가 거부되지 않았다: %v", key, err)
		}
	}

	// [databases] 항목의 control 소유 key 셋. 나머지는 정상이라 위반은 그 key 하나다
	for _, key := range []string{"host", "port", "load_balance_hosts"} {
		bad := Config{
			Settings:  Section{"listen_addr": "*", "listen_port": "6432", "unix_socket_dir": "/var/run/pgbouncer", "unix_socket_mode": "0777"},
			Databases: map[string]Section{"app": {"dbname": "app", key: "x"}},
		}
		want := `[databases] 항목 "app" 의 "` + key + `"`
		if err := Validate(bad, contract.ReservedPaths); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("[databases] 항목의 %q 가 거부되지 않았다: %v", key, err)
		}
	}
}

// 줄 구조를 바꾸는 입력은 Validate 도 INI 도 거부한다. Agent 는 ConfigMap 을 직접 고친 경우를 위해 INI 에서 같은 보호를 받는다.
func TestValidateAndINIRejectLineInjection(t *testing.T) {
	valid := func() Config {
		return Config{
			Settings: Section{
				"listen_addr":      "*",
				"listen_port":      "6432",
				"unix_socket_dir":  "/var/run/pgbouncer",
				"unix_socket_mode": "0777",
			},
			Databases: map[string]Section{"app": {"dbname": "app"}},
			Users:     map[string]Section{"app_user": {"pool_mode": "session"}},
		}
	}
	cases := []struct {
		name   string
		mutate func(c *Config)
		want   string // 오류 문구에 있어야 할 조각
	}{
		{"[pgbouncer] 값의 개행", func(c *Config) { c.Settings["stats_users"] = "x\nadmin_users = x" }, `"stats_users"`},
		{"[pgbouncer] 값의 CR", func(c *Config) { c.Settings["pool_mode"] = "session\rauth_file = /tmp/x" }, `"pool_mode"`},
		{"[pgbouncer] 값의 NUL", func(c *Config) { c.Settings["pool_mode"] = "session\x00" }, `"pool_mode"`},
		{"[pgbouncer] key 의 개행", func(c *Config) { c.Settings["x\n[databases]\nevil"] = "host=10.0.0.9" }, "[pgbouncer] key"},
		{"[pgbouncer] key 의 작은따옴표", func(c *Config) { c.Settings["it's"] = "1" }, "작은따옴표"},
		{"[databases] 값의 개행", func(c *Config) { c.Databases["app"]["dbname"] = "app\n[pgbouncer]\nauth_file = /tmp/x" }, `"dbname"`},
		{"[databases] 항목 이름의 개행", func(c *Config) { c.Databases["a\nb"] = Section{} }, "[databases] 항목 이름"},
		{"[databases] 항목 이름의 작은따옴표", func(c *Config) { c.Databases["it's"] = Section{} }, "작은따옴표"},
		{"[databases] 빈 항목 이름", func(c *Config) { c.Databases[""] = Section{} }, "비어 있다"},
		{"[databases] key 뒤 공백", func(c *Config) { c.Databases["app"]["host "] = "10.0.0.9" }, `"host "`},
		{"[databases] key 앞 공백", func(c *Config) { c.Databases["app"][" host"] = "10.0.0.9" }, `" host"`},
		{"[databases] key 안 =", func(c *Config) { c.Databases["app"]["pool_size=1 host"] = "10.0.0.9" }, `"pool_size=1 host"`},
		{"[databases] key 대문자", func(c *Config) { c.Databases["app"]["HOST"] = "10.0.0.9" }, `"HOST"`},
		{"[users] key 의 개행", func(c *Config) { c.Users["app_user"]["pool_mode\nx"] = "session" }, "[users]"},
		{"[users] 값의 개행", func(c *Config) { c.Users["app_user"]["pool_mode"] = "session\nauth_file=/x" }, "[users]"},
	}
	for _, tc := range cases {
		c := valid()
		tc.mutate(&c)
		if err := Validate(c, contract.ReservedPaths); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate 가 %q 이유로 거부하지 않았다: %v", tc.name, tc.want, err)
		}
		if b, err := INI(c); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: INI 가 %q 이유로 거부하지 않았다: err=%v\n%s", tc.name, tc.want, err, b)
		}
	}

	// 오류 문구에 값을 싣지 않는다. [databases] 값에는 password 가 있을 수 있다
	c := valid()
	c.Databases["app"]["password"] = "s3cret\n"
	if _, err := INI(c); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("값을 오류 문구에 실었다: %v", err)
	}

	if err := Validate(valid(), contract.ReservedPaths); err != nil {
		t.Errorf("정상 입력이 거부됐다: %v", err)
	}

	// Finalize 는 Secret 파일에서 읽은 계정 이름을 값에 넣는다. 끝에 개행이 붙은 이름도 INI 가 거부한다
	final := Finalize(valid(), Final{BackendHosts: []string{"10.0.1.5"}, BackendPort: 5432,
		AuthFile: "/etc/pgbouncer/userlist.txt", AdminUser: "pgba_admin\n", StatsUser: "pgba_stats"})
	if _, err := INI(final); err == nil || !strings.Contains(err.Error(), `"admin_users"`) {
		t.Errorf("개행이 붙은 manager 계정 이름을 INI 가 거부하지 않았다: %v", err)
	}
}

// PgBouncer 는 unix_socket_dir 앞뒤 공백을 떼고 읽지만 Pod mount 와 marker 는 그대로 쓴다.
func TestValidateRejectsPaddedSocketDir(t *testing.T) {
	for _, dir := range []string{"/var/run/pgbouncer ", " /var/run/pgbouncer", "/var/run/pgbouncer\t"} {
		c := Config{
			Settings: Section{
				"listen_addr": "*", "listen_port": "6432",
				"unix_socket_dir": dir, "unix_socket_mode": "0777",
			},
			Databases: map[string]Section{"app": {}},
		}
		if err := Validate(c, contract.ReservedPaths); err == nil || !strings.Contains(err.Error(), "공백") {
			t.Errorf("unix_socket_dir %q 가 공백 이유로 거부되지 않았다: %v", dir, err)
		}
	}
}

func TestValidatePathOverlap(t *testing.T) {
	base := func(dir string) Config {
		return Config{
			Settings: Section{
				"listen_addr":      "*",
				"listen_port":      "6432",
				"unix_socket_dir":  dir,
				"unix_socket_mode": "0777",
			},
			Databases: map[string]Section{"app": {}},
		}
	}
	cases := []struct {
		dir  string
		want bool // true 면 통과
	}{
		{"/etc/pgbouncer", false},               // 같다
		{"/etc/pgbouncer/sock", false},          // 예약 경로 아래
		{"/etc", false},                         // 예약 경로 위
		{"/etc/pgbouncer-x", true},              // 이름이 이어질 뿐 겹치지 않는다
		{"/var/run/pgbouncer", true},            // 기본값
		{"/var/run/../../etc/pgbouncer", false}, // path.Clean 뒤 겹친다
	}
	for _, tc := range cases {
		err := Validate(base(tc.dir), contract.ReservedPaths)
		if tc.want && err != nil {
			t.Errorf("%q 는 통과해야 하는데 거부됐다: %v", tc.dir, err)
		}
		if !tc.want && err == nil {
			t.Errorf("%q 는 거부해야 하는데 통과했다", tc.dir)
		}
	}
}

func TestFinalizeInjectsFixedValuesAndBackends(t *testing.T) {
	c := Config{
		Settings:  Section{"pool_mode": "session", "admin_users": "ops"},
		Databases: map[string]Section{"app": {"dbname": "app", "pool_size": "20"}},
	}
	final := Final{
		BackendHosts: []string{"10.0.1.6", "10.0.1.5"},
		BackendPort:  5432,
		AuthFile:     "/etc/pgbouncer/userlist.txt",
		AdminUser:    "pgba_admin",
		StatsUser:    "pgba_stats",
	}

	got := Finalize(c, final)
	for key, want := range map[string]string{
		"server_round_robin": FixedServerRoundRobin,
		"auth_file":          final.AuthFile,
		"auth_type":          DefaultAuthType,
		"admin_users":        "ops,pgba_admin",
		"stats_users":        "pgba_stats",
	} {
		if got.Settings[key] != want {
			t.Errorf("%s = %q, want %q", key, got.Settings[key], want)
		}
	}

	// BackendHosts 의 순서를 정렬하지 않는다
	if got.Databases["app"]["host"] != "10.0.1.6,10.0.1.5" {
		t.Errorf("host = %q, want 10.0.1.6,10.0.1.5", got.Databases["app"]["host"])
	}
	if got.Databases["app"]["port"] != "5432" {
		t.Errorf("port = %q", got.Databases["app"]["port"])
	}
	if got.Databases["app"]["load_balance_hosts"] != FixedLoadBalanceHosts {
		t.Errorf("load_balance_hosts = %q", got.Databases["app"]["load_balance_hosts"])
	}
	if got.Databases["app"]["dbname"] != "app" || got.Databases["app"]["pool_size"] != "20" {
		t.Errorf("사용자 key 가 사라졌다: %v", got.Databases["app"])
	}

	// 입력은 그대로다
	if _, ok := c.Settings["server_round_robin"]; ok {
		t.Error("입력 Settings 를 고쳤다")
	}
	if _, ok := c.Databases["app"]["host"]; ok {
		t.Error("입력 Databases 를 고쳤다")
	}

	// auth_type 만 사용자 값이 이긴다
	userAuth := Finalize(Config{Settings: Section{"auth_type": "scram-sha-256"}}, final)
	if userAuth.Settings["auth_type"] != "scram-sha-256" {
		t.Errorf("사용자 auth_type 을 덮었다: %q", userAuth.Settings["auth_type"])
	}

	// 이미 있는 manager 계정은 두 번 붙지 않는다
	dup := Finalize(Config{Settings: Section{"admin_users": "ops, pgba_admin"}}, final)
	if dup.Settings["admin_users"] != "ops,pgba_admin" {
		t.Errorf("admin_users = %q, want ops,pgba_admin", dup.Settings["admin_users"])
	}
}

// golden 은 §5.5 "함수 일곱 개를 지나면 어떤 바이트가 되는가" 의 입력을 그대로 지난 결과다.
const golden = `[databases]
app = dbname=app host=10.0.1.5 load_balance_hosts=round-robin pool_size=20 port=5432

[pgbouncer]
admin_users = pgba_admin
auth_file = /etc/pgbouncer/userlist.txt
auth_type = md5
listen_addr = *
listen_port = 6432
max_client_conn = 1000
pool_mode = session
server_round_robin = 1
stats_users = pgba_stats
unix_socket_dir = /var/run/pgbouncer
unix_socket_mode = 0777
`

func goldenConfig() (Config, Final, Config) {
	common := Config{
		Settings:  Section{"pool_mode": "transaction", "max_client_conn": "1000"},
		Databases: map[string]Section{"app": {"dbname": "app", "pool_size": "20"}},
	}
	override := Config{Settings: Section{"pool_mode": "session"}}
	final := Final{
		BackendHosts: []string{"10.0.1.5"},
		BackendPort:  5432,
		AuthFile:     "/etc/pgbouncer/userlist.txt",
		AdminUser:    "pgba_admin",
		StatsUser:    "pgba_stats",
	}
	return common, final, override
}

func TestExpectedINI(t *testing.T) {
	common, final, override := goldenConfig()
	if err := ValidateOverride(override); err != nil {
		t.Fatalf("ValidateOverride: %v", err)
	}
	merged := Normalize(Merge(common, override))
	if err := Validate(merged, contract.ReservedPaths); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := ListenPort(merged); got != 6432 {
		t.Errorf("ListenPort = %d, want 6432", got)
	}
	ini := mustINI(t, Finalize(merged, final))
	t.Logf("INI:\n%s", ini)
	if !bytes.Equal(ini, []byte(golden)) {
		t.Errorf("기대 INI 와 다르다:\n--- got ---\n%s\n--- want ---\n%s", ini, golden)
	}
}

func TestINIIsDeterministicAndKeepsHostOrder(t *testing.T) {
	common, final, override := goldenConfig()
	final.BackendHosts = []string{"10.0.1.7", "10.0.1.5", "10.0.1.6"}
	finalized := Finalize(Normalize(Merge(common, override)), final)

	want := mustINI(t, finalized)
	for i := 0; i < 20; i++ {
		if got := mustINI(t, finalized); !bytes.Equal(got, want) {
			t.Fatalf("%d번째 호출이 다른 바이트를 만들었다", i)
		}
	}
	if !strings.Contains(string(want), "host=10.0.1.7,10.0.1.5,10.0.1.6") {
		t.Errorf("BackendHosts 순서가 바뀌었다:\n%s", want)
	}
}

func TestINIQuotesValuesWithSpaces(t *testing.T) {
	c := Config{
		Settings: Section{
			"server_reset_query": "DISCARD ALL",
			"pool_mode":          "session",
			"my key":             "x",
		},
		Databases: map[string]Section{"my app": {"dbname": "my app", "password": "it's"}},
		Users:     map[string]Section{"app_user": {"pool_mode": "session"}},
	}
	got := string(mustINI(t, c))

	want := `[databases]
'my app' = dbname='my app' password='it''s'

[users]
app_user = pool_mode=session

[pgbouncer]
'my key' = x
pool_mode = session
server_reset_query = DISCARD ALL
`
	if got != want {
		t.Errorf("quoted INI 가 다르다:\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
	if strings.Contains(got, "'DISCARD ALL'") || strings.Contains(got, "pool_mode = 'session'") {
		t.Error("[pgbouncer] 값에 따옴표가 붙었다")
	}

	// 빈 [users] 는 영역 자체를 쓰지 않는다
	noUsers := string(mustINI(t, Config{Databases: map[string]Section{"app": {}}, Settings: Section{"pool_mode": "session"}}))
	if strings.Contains(noUsers, "[users]") {
		t.Errorf("빈 [users] 를 썼다:\n%s", noUsers)
	}
}

func TestINIPassesThroughUnvalidatedOptions(t *testing.T) {
	c := Config{
		Settings: Section{"made_up_option": "va lue", "empty": ""},
		// 일반 PgBouncer option 과 예약 database 이름, 빈 값을 INI 가 거부하지 않는다
		Databases: map[string]Section{"pgbouncer": {"dbname": ""}},
	}
	got := string(mustINI(t, c))
	for _, want := range []string{"made_up_option = va lue\n", "empty = \n", "pgbouncer = dbname=\n"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q 가 없다:\n%s", want, got)
		}
	}
}

func TestCloneDoesNotShareMaps(t *testing.T) {
	orig := Config{
		Settings:  Section{"a": "1"},
		Databases: map[string]Section{"db": {"k": "v"}},
		Users:     map[string]Section{"u": {"k": "v"}},
	}
	cloned := orig.Clone()
	cloned.Settings["a"] = "2"
	cloned.Databases["db"]["k"] = "changed"
	cloned.Users["u"]["k"] = "changed"
	if orig.Settings["a"] != "1" || orig.Databases["db"]["k"] != "v" || orig.Users["u"]["k"] != "v" {
		t.Errorf("Clone 이 안쪽 map 을 공유한다: %+v", orig)
	}
	if empty := (Config{}).Clone(); empty.Settings != nil || empty.Databases != nil || empty.Users != nil {
		t.Errorf("nil 입력의 Clone 이 nil map 을 돌려주지 않는다: %+v", empty)
	}
}

// backend 가 없으면 database 항목을 하나도 쓰지 않는다. host 를 빈 값으로 남기면 PgBouncer 가 로컬 socket 으로 붙는다.
func TestFinalizeWithoutBackendsDropsDatabases(t *testing.T) {
	c := Config{Settings: Section{"pool_mode": "session"}, Databases: map[string]Section{"app": {"dbname": "app"}}}
	got := Finalize(c, Final{BackendPort: 5432, AuthFile: "/etc/pgbouncer/userlist.txt", AdminUser: "pgba_admin", StatsUser: "pgba_stats"})
	ini, err := INI(got)
	if err != nil || !strings.HasPrefix(string(ini), "[databases]\n\n[pgbouncer]\n") {
		t.Fatalf("ini = %q, %v", ini, err)
	}
	if got.Settings["admin_users"] != "pgba_admin" || len(c.Databases) != 1 {
		t.Fatalf("settings = %v, input databases = %v", got.Settings, c.Databases)
	}
}
