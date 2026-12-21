// §5.14 · 렌더와 파일 교체의 테스트. 클러스터도 PgBouncer 도 필요 없다

package agent

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

const goldenINI = `[databases]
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

func TestRenderMatchesGolden(t *testing.T) {
	desired := goldenDesired(t)
	secrets := Secrets{
		AdminUser:     "pgba_admin",
		AdminPassword: "admin-pw",
		StatsUser:     "pgba_stats",
		StatsPassword: "stats-pw",
	}

	got, err := Render(desired, secrets)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	t.Logf("INI %d bytes\n%s", len(got.INI), got.INI)
	if !bytes.Equal(got.INI, []byte(goldenINI)) {
		t.Errorf("기대 INI 와 다르다:\n--- got ---\n%s\n--- want ---\n%s", got.INI, goldenINI)
	}

	again, err := Render(desired, secrets)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.INI, again.INI) || !bytes.Equal(got.Userlist, again.Userlist) {
		t.Error("같은 입력으로 두 번 렌더했는데 바이트가 다르다")
	}

	// BackendHosts 의 순서는 control 이 정한 뜻이다. 정렬하지 않는다.
	desired.BackendHosts = []string{"10.0.1.7", "10.0.1.5", "10.0.1.6"}
	got, err = Render(desired, secrets)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got.INI), "host=10.0.1.7,10.0.1.5,10.0.1.6") {
		t.Errorf("BackendHosts 순서가 바뀌었다:\n%s", got.INI)
	}
}

func TestWriteAtomicIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pgbouncer.ini")
	data := []byte("same bytes\n")

	changed, err := WriteAtomic(path, data)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Error("첫 쓰기가 changed=false 다")
	}

	changed, err = WriteAtomic(path, data)
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Error("같은 바이트를 두 번 썼는데 changed=true 다")
	}

	// 권한이 틀어졌으면 바이트가 같아도 다시 써서 mode 를 되돌린다
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	changed, err = WriteAtomic(path, data)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Error("mode 가 0600 인데 쓰지 않았다")
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := st.Mode().Perm(); got != 0o644 {
		t.Errorf("최종 mode = %o, want 644", got)
	}

	cur, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(cur, data) {
		t.Errorf("파일 내용 = %q", cur)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "pgbouncer.ini" {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Errorf("임시 파일이 남았다: %v", names)
	}
}

func TestReadSecrets(t *testing.T) {
	manager := t.TempDir()
	user := t.TempDir()
	writeSecret(t, manager, contract.SecretKeyAdminUsername, "pgba_admin")
	writeSecret(t, manager, contract.SecretKeyAdminPassword, "admin-pw")
	writeSecret(t, manager, contract.SecretKeyStatsUsername, "pgba_stats")
	writeSecret(t, manager, contract.SecretKeyStatsPassword, "stats-pw")
	writeSecret(t, user, contract.SecretKeyUserlist, `"app_user" "pw"`+"\n")

	s, err := ReadSecrets(manager, user)
	if err != nil {
		t.Fatalf("ReadSecrets: %v", err)
	}
	if s.AdminUser != "pgba_admin" || s.AdminPassword != "admin-pw" ||
		s.StatsUser != "pgba_stats" || s.StatsPassword != "stats-pw" {
		t.Errorf("manager 값 = %+v", s)
	}
	if s.Userlist != `"app_user" "pw"`+"\n" {
		t.Errorf("Userlist = %q", s.Userlist)
	}

	// manager 파일 하나가 없거나 비면 오류
	if err := os.Remove(filepath.Join(manager, contract.SecretKeyStatsPassword)); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSecrets(manager, user); err == nil {
		t.Error("manager 파일이 없는데 통과했다")
	}

	writeSecret(t, manager, contract.SecretKeyStatsPassword, "")
	if _, err := ReadSecrets(manager, user); err == nil {
		t.Error("빈 manager 파일이 통과했다")
	}
	writeSecret(t, manager, contract.SecretKeyStatsPassword, "stats-pw")

	// userDir 자체가 없어도 userlist.txt 가 없어도 성공
	missing := filepath.Join(t.TempDir(), "absent")
	s, err = ReadSecrets(manager, missing)
	if err != nil {
		t.Fatalf("userDir 없음: %v", err)
	}
	if s.Userlist != "" || s.UserlistMissing {
		t.Errorf("없는 userlist = %q", s.Userlist)
	}
	// mount 디렉터리는 있는데 파일이 없다: spec 이 적은 Secret 이 없거나 key 가 빠졌다
	s, err = ReadSecrets(manager, t.TempDir())
	if err != nil || s.Userlist != "" || !s.UserlistMissing {
		t.Errorf("빈 user mount = %+v %v", s.UserlistMissing, err)
	}

	// 있는데 못 읽는 것은 "없음" 이 아니다. userlist.txt 자리가 디렉터리면 root 로 돌려도 읽기가 실패한다.
	unreadable := t.TempDir()
	if err := os.Mkdir(filepath.Join(unreadable, contract.SecretKeyUserlist), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSecrets(manager, unreadable); err == nil {
		t.Error("읽을 수 없는 userlist 가 '없음' 으로 통과했다")
	}
}

func TestRenderUserlist(t *testing.T) {
	s := Secrets{
		AdminUser:     "pgba_admin",
		AdminPassword: "admin-pw",
		StatsUser:     "pgba_stats",
		StatsPassword: "stats-pw",
		Userlist: `# comment
; comment

"zoe" "z"
"app_user" "pw"
"app_user" "pw"
"quote""in" "p""w"
`,
	}
	got, err := Render(contract.Desired{
		ContractVersion:   contract.Version,
		DesiredGeneration: 1,
		Role:              contract.RoleWriter,
		Group:             "writer",
		BackendHosts:      []string{"10.0.1.5"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyReload,
		Users:             map[string]map[string]string{},
	}, s)
	if err != nil {
		t.Fatal(err)
	}
	want := `"app_user" "pw"
"pgba_admin" "admin-pw"
"pgba_stats" "stats-pw"
"quote""in" "p""w"
"zoe" "z"
`
	if string(got.Userlist) != want {
		t.Errorf("userlist 가 다르다:\n--- got ---\n%s\n--- want ---\n%s", got.Userlist, want)
	}

	// 같은 이름에 다른 password 는 어느 쪽이 맞는지 정할 근거가 없다
	conflict := s
	conflict.Userlist = `"app_user" "one"` + "\n"
	conflict.AdminUser = "app_user"
	conflict.AdminPassword = "two"
	_, err = Render(validDesired(), conflict)
	if err == nil {
		t.Fatal("같은 이름의 다른 password 가 통과했다")
	}
	for _, secret := range []string{"one", "two"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("오류에 password 가 들어 있다: %v", err)
		}
	}

	// 형식이 틀린 줄은 조용히 지우지 않는다
	bad := s
	bad.Userlist = `"only-name"` + "\n"
	if _, err := Render(validDesired(), bad); err == nil {
		t.Error("형식이 틀린 userlist 줄이 통과했다")
	}

	// 빈 userlist 라도 manager 계정 둘은 들어간다
	minimal := Secrets{AdminUser: "pgba_admin", AdminPassword: "a", StatsUser: "pgba_stats", StatsPassword: "s"}
	got, err = Render(validDesired(), minimal)
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Userlist) != "\"pgba_admin\" \"a\"\n\"pgba_stats\" \"s\"\n" {
		t.Errorf("manager 계정만 있는 userlist = %q", got.Userlist)
	}
}

func TestMarker(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "render-marker.json")

	// 파일이 없으면 zero, nil
	m, err := ReadMarker(path)
	if err != nil || m != (Marker{}) {
		t.Errorf("없는 marker = %+v, err=%v", m, err)
	}

	// 빈 파일도 zero, nil
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	m, err = ReadMarker(path)
	if err != nil || m != (Marker{}) {
		t.Errorf("빈 marker = %+v, err=%v", m, err)
	}

	// 정상 왕복
	want := Marker{ContractVersion: 1, DesiredGeneration: 4, SocketDir: "/var/run/pgbouncer", ListenPort: 6432}
	if err := WriteMarker(path, want); err != nil {
		t.Fatal(err)
	}
	m, err = ReadMarker(path)
	if err != nil {
		t.Fatal(err)
	}
	if m != want {
		t.Errorf("marker 왕복 = %+v, want %+v", m, want)
	}

	// 깨진 파일은 zero + 오류
	if err := os.WriteFile(path, []byte("{broken"), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err = ReadMarker(path)
	if err == nil {
		t.Error("깨진 marker 가 오류 없이 읽혔다")
	}
	if m != (Marker{}) {
		t.Errorf("깨진 marker 의 값 = %+v, want zero", m)
	}
}

func TestDefaultPaths(t *testing.T) {
	p := DefaultPaths()
	if p.INI != "/etc/pgbouncer/pgbouncer.ini" ||
		p.Userlist != "/etc/pgbouncer/userlist.txt" ||
		p.Marker != "/etc/pgbouncer/render-marker.json" ||
		p.ManagerSecretDir != "/etc/pgbouncer-secrets/manager" ||
		p.UserSecretDir != "/etc/pgbouncer-secrets/user" {
		t.Errorf("DefaultPaths = %+v", p)
	}
}

// goldenDesired 는 §5.5 의 기대 INI 입력을 Desired 로 옮긴 것이다.
// wire 를 거친 값으로 렌더해야 JSON 왕복이 INI 를 바꾸지 않는지도 함께 본다.
func goldenDesired(t *testing.T) contract.Desired {
	t.Helper()
	d := contract.Desired{
		ContractVersion:   contract.Version,
		DesiredGeneration: 1,
		Role:              contract.RoleWriter,
		Group:             "writer",
		BackendHosts:      []string{"10.0.1.5"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyReload,
		Settings: map[string]string{
			"pool_mode":        "session",
			"max_client_conn":  "1000",
			"listen_addr":      "*",
			"listen_port":      "6432",
			"unix_socket_dir":  "/var/run/pgbouncer",
			"unix_socket_mode": "0777",
		},
		Databases: map[string]map[string]string{"app": {"dbname": "app", "pool_size": "20"}},
		Users:     map[string]map[string]string{},
	}
	raw, err := contract.Encode(d)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	decoded, err := contract.Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	return decoded
}

func validDesired() contract.Desired {
	return contract.Desired{
		ContractVersion:   contract.Version,
		DesiredGeneration: 1,
		Role:              contract.RoleWriter,
		Group:             "writer",
		BackendHosts:      []string{"10.0.1.5"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyReload,
		Settings:          map[string]string{"listen_port": "6432"},
		Users:             map[string]map[string]string{},
	}
}

func writeSecret(t *testing.T, dir, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestWriteAtomicLeavesNoTempOnFailure(t *testing.T) {
	dir := t.TempDir()
	// 대상 경로가 비어 있지 않은 디렉터리라 rename 이 실패한다.
	path := filepath.Join(dir, "pgbouncer.ini")
	if err := os.MkdirAll(filepath.Join(path, "child"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteAtomic(path, []byte("x\n")); err == nil {
		t.Fatal("rename 이 실패해야 하는데 성공했다")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "pgbouncer.ini" {
			t.Errorf("실패 뒤 임시 파일이 남았다: %s", e.Name())
		}
	}
}

// kubelet 이 Secret 을 갱신하면 `..data` 가 새 디렉터리를 가리킨다. 그 바뀜을 한 번 알린다.
func TestSecretMountsChanged(t *testing.T) {
	dir := t.TempDir()
	writeKubeletSecret(t, dir, "1", map[string]string{"admin_password": "a"})
	m := newSecretMounts(dir, filepath.Join(t.TempDir(), "absent"))
	if m.changed() {
		t.Fatal("nothing changed yet")
	}
	writeKubeletSecret(t, dir, "2", map[string]string{"admin_password": "b"})
	if !m.changed() {
		t.Fatal("a swapped ..data must be reported")
	}
	if m.changed() {
		t.Fatal("the same change must be reported once")
	}
}

// userlist.txt 는 줄 단위 파일이다. 이름·password 의 개행·CR·NUL 은 줄 구조를 깨므로 렌더를 거부한다.
func TestRenderUserlistRejectsLineBreakingValues(t *testing.T) {
	base := Secrets{AdminUser: "pgba_admin", AdminPassword: "admin-pw", StatsUser: "pgba_stats", StatsPassword: "stats-pw"}
	for name, mutate := range map[string]func(*Secrets){
		"admin password with a trailing newline": func(s *Secrets) { s.AdminPassword = "s3cr3t-admin\n" },
		"stats password with CR":                 func(s *Secrets) { s.StatsPassword = "s3cr3t\rstats" },
		"admin password with NUL":                func(s *Secrets) { s.AdminPassword = "s3cr3t\x00admin" },
		"user name with CR":                      func(s *Secrets) { s.Userlist = "\"app\ruser\" \"s3cr3t-app\"\n" },
		"user password with NUL":                 func(s *Secrets) { s.Userlist = "\"app_user\" \"s3cr3t\x00app\"\n" },
	} {
		t.Run(name, func(t *testing.T) {
			s := base
			mutate(&s)
			out, err := renderUserlist(s)
			if err == nil {
				t.Fatalf("a value that breaks the line structure was rendered: %q", out)
			}
			if strings.Contains(err.Error(), "s3cr3t") {
				t.Errorf("the error carries a password: %v", err)
			}
		})
	}
}
