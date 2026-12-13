// §5.5 · internal/pgbouncer · 비밀이 없는 PgBouncer 설정 모델
//
// 사용자 설정(spec.pgbouncer.config)을 공통 → 역할 override 로 한 번 병합하고, 소유권을 검사하고, 기본값을 채우고,
// 결정적으로 직렬화한다. Manager(apply)와 Agent 가 같은 코드를 쓴다. 비밀(password)은 이 패키지에 들어오지 않는다.
// userlist.txt 와 Secret 결합은 agent 전용이다.
package pgbouncer

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Section 은 INI 한 영역 또는 한 항목의 key=value 다.
type Section map[string]string

// Config 는 PgBouncer INI 의 세 영역이다. spec.pgbouncer.config 와 Desired 의 settings·databases·users 가 같은 모양이다.
type Config struct {
	Settings  Section            // [pgbouncer]
	Databases map[string]Section // [databases]  항목 이름 → 그 항목의 key=value
	Users     map[string]Section // [users]
}

// 공통 전용 key. operator·Agent·Service 가 같은 값을 봐야 해서 역할 override 로 바꿀 수 없다.
var commonOnlyKeys = []string{"listen_addr", "listen_port", "unix_socket_dir", "unix_socket_mode", "auth_file"}

// operator 소유 key. 사용자가 적으면 조용히 덮지 않고 거부한다.
// load_balance_hosts 는 PgBouncer 문서상 [databases] 항목 key 다. [pgbouncer] 에 두면 PgBouncer 가 파일을 거부하므로
// 어느 영역에 적어도 거부한다. Finalize 는 항목마다 host·port 옆에 넣는다.
var (
	operatorOwnedSettings     = []string{"auth_file", "load_balance_hosts", "server_round_robin"}
	operatorOwnedDatabaseKeys = []string{"host", "port", "load_balance_hosts"}
)

// operator 고정값. Finalize 가 넣는다.
const (
	FixedLoadBalanceHosts = "round-robin"
	FixedServerRoundRobin = "1"
)

// 기본값. 사용자가 적지 않으면 Normalize 가 채운다.
const (
	DefaultListenAddr     = "*"
	DefaultListenPort     = "6432"
	DefaultUnixSocketDir  = "/var/run/pgbouncer"
	DefaultUnixSocketMode = "0777"
	DefaultAuthType       = "md5" // PgBouncer 자체 기본값과 같다
)

var socketModeRe = regexp.MustCompile(`^[0-7]{4}$`)

// Clone 은 깊은 복사다. 병합·정규화는 입력을 바꾸지 않는다.
func (c Config) Clone() Config {
	return Config{
		Settings:  cloneSection(c.Settings),
		Databases: cloneSections(c.Databases),
		Users:     cloneSections(c.Users),
	}
}

func cloneSection(s Section) Section {
	if s == nil {
		return nil
	}
	out := make(Section, len(s))
	for k, v := range s {
		out[k] = v
	}
	return out
}

func cloneSections(m map[string]Section) map[string]Section {
	if m == nil {
		return nil
	}
	out := make(map[string]Section, len(m))
	for k, v := range m {
		out[k] = cloneSection(v)
	}
	return out
}

// Merge 는 common 위에 override 를 덮은 새 Config 다. [pgbouncer] 는 key 단위, [databases]·[users] 는 항목 단위로
// override 값이 이긴다(항목 하나가 통째로 바뀐다). 빈 override 는 common 의 복사본이다.
func Merge(common, override Config) Config {
	out := common.Clone()
	if len(override.Settings) > 0 {
		if out.Settings == nil {
			out.Settings = Section{}
		}
		for k, v := range override.Settings {
			out.Settings[k] = v
		}
	}
	out.Databases = mergeSections(out.Databases, override.Databases)
	out.Users = mergeSections(out.Users, override.Users)
	return out
}

func mergeSections(base, over map[string]Section) map[string]Section {
	if len(over) == 0 {
		return base
	}
	if base == nil {
		base = map[string]Section{}
	}
	for k, v := range over {
		base[k] = cloneSection(v)
	}
	return base
}

// ValidateOverride 는 역할 override 가 공통 전용 key 를 건드리지 않는지 본다. Merge 전에 부른다.
func ValidateOverride(override Config) error {
	var errs []error
	for _, k := range commonOnlyKeys {
		if _, ok := override.Settings[k]; ok {
			errs = append(errs, fmt.Errorf("역할 override 는 공통 전용 설정 %s 을 바꿀 수 없다", k))
		}
	}
	return errors.Join(errs...)
}

// Validate 는 병합·정규화가 끝난 Config 를 검사한다. reservedPaths 는 operator 가 소유하는 mount 경로다.
// 위반 전부를 모아 돌려준다.
func Validate(c Config, reservedPaths []string) error {
	var errs []error
	for _, k := range operatorOwnedSettings {
		if _, ok := c.Settings[k]; ok {
			errs = append(errs, fmt.Errorf("%s 은 operator 소유 설정이라 지정할 수 없다", k))
		}
	}
	if len(c.Databases) == 0 {
		// 항목이 없으면 PgBouncer 는 뜨지만 모든 client 를 거부한다. 조용히 채우지 않고 거부한다(D-41).
		errs = append(errs, errors.New("[databases] 항목이 하나 이상 있어야 한다(예: \"*\": {})"))
	}
	for name, db := range c.Databases {
		for _, k := range operatorOwnedDatabaseKeys {
			if _, ok := db[k]; ok {
				errs = append(errs, fmt.Errorf("[databases] %s 의 %s 는 operator 가 정한다. 지정할 수 없다", name, k))
			}
		}
	}
	if v, ok := c.Settings["listen_addr"]; ok && strings.TrimSpace(v) == "" {
		errs = append(errs, errors.New("listen_addr 는 비어 있을 수 없다"))
	}
	if v, ok := c.Settings["listen_port"]; ok {
		if p, err := strconv.Atoi(v); err != nil || p < 1 || p > 65535 {
			errs = append(errs, fmt.Errorf("listen_port 는 1~65535 여야 한다: %q", v))
		}
	}
	if v, ok := c.Settings["unix_socket_dir"]; ok {
		switch {
		case strings.TrimSpace(v) == "":
			errs = append(errs, errors.New("unix_socket_dir 는 비어 있을 수 없다"))
		case !path.IsAbs(v):
			errs = append(errs, fmt.Errorf("unix_socket_dir 는 절대 경로여야 한다: %q", v))
		case path.Clean(v) == "/":
			errs = append(errs, errors.New("unix_socket_dir 는 root 일 수 없다"))
		default:
			for _, r := range reservedPaths {
				if pathsOverlap(v, r) {
					errs = append(errs, fmt.Errorf("unix_socket_dir %q 가 operator 소유 경로 %q 와 겹친다", v, r))
				}
			}
		}
	}
	if v, ok := c.Settings["unix_socket_mode"]; ok && !socketModeRe.MatchString(v) {
		errs = append(errs, fmt.Errorf("unix_socket_mode 는 네 자리 8진수여야 한다: %q", v))
	}
	return errors.Join(errs...)
}

// pathsOverlap 은 두 경로가 같거나 한쪽이 다른 쪽 아래에 있으면 true 다.
func pathsOverlap(a, b string) bool {
	a, b = path.Clean(a), path.Clean(b)
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// Normalize 는 사용자가 적지 않은 listen·socket 값을 기본값으로 채운 새 Config 다. 사용자 값은 바꾸지 않는다.
// workload 렌더(Service targetPort, socket volume)와 Agent INI 렌더가 같은 값을 보기 위한 단계다.
func Normalize(c Config) Config {
	out := c.Clone()
	if out.Settings == nil {
		out.Settings = Section{}
	}
	for k, v := range map[string]string{
		"listen_addr":      DefaultListenAddr,
		"listen_port":      DefaultListenPort,
		"unix_socket_dir":  DefaultUnixSocketDir,
		"unix_socket_mode": DefaultUnixSocketMode,
	} {
		if _, ok := out.Settings[k]; !ok {
			out.Settings[k] = v
		}
	}
	return out
}

// ListenPort 는 Normalize 뒤의 listen_port 다. Validate 를 통과한 값이라는 전제다.
func ListenPort(c Config) int {
	p, _ := strconv.Atoi(c.Settings["listen_port"])
	return p
}

// Final 은 Finalize 가 넣는 operator 고정값과 backend 다. 비밀은 없다(계정 이름만).
type Final struct {
	BackendHosts []string // control 이 정한 순서 그대로
	BackendPort  int
	AuthFile     string // Agent 가 쓰는 userlist.txt 경로
	AdminUser    string // manager Secret 의 admin_username
	StatsUser    string // manager Secret 의 stats_username
}

// Finalize 는 검증을 통과한 Config 에 operator 고정값·backend·manager 계정을 넣은 최종 설정이다.
// 사용자 값을 조용히 덮지 않는다. 덮어야 할 값은 Validate 가 이미 거부했다.
func Finalize(c Config, f Final) Config {
	out := c.Clone()
	if out.Settings == nil {
		out.Settings = Section{}
	}
	out.Settings["server_round_robin"] = FixedServerRoundRobin
	out.Settings["auth_file"] = f.AuthFile
	if _, ok := out.Settings["auth_type"]; !ok {
		out.Settings["auth_type"] = DefaultAuthType
	}
	out.Settings["admin_users"] = appendUnique(out.Settings["admin_users"], f.AdminUser)
	out.Settings["stats_users"] = appendUnique(out.Settings["stats_users"], f.StatsUser)

	host := strings.Join(f.BackendHosts, ",")
	port := strconv.Itoa(f.BackendPort)
	for name, db := range out.Databases {
		if db == nil {
			db = Section{}
			out.Databases[name] = db
		}
		db["host"] = host
		db["port"] = port
		db["load_balance_hosts"] = FixedLoadBalanceHosts
	}
	return out
}

// appendUnique 는 쉼표 목록 뒤에 name 을 더하고 중복을 없앤다. 순서는 사용자 목록 그대로, manager 계정이 맨 뒤다.
func appendUnique(list, name string) string {
	seen := map[string]bool{}
	var out []string
	for _, n := range strings.Split(list, ",") {
		n = strings.TrimSpace(n)
		if n == "" || seen[n] {
			continue
		}
		seen[n] = true
		out = append(out, n)
	}
	if name != "" && !seen[name] {
		out = append(out, name)
	}
	return strings.Join(out, ",")
}

// INI 는 결정적 직렬화다. 영역 순서는 [databases] [users] [pgbouncer], 항목과 key 는 정렬한다.
// host 값만은 Finalize 가 받은 순서를 그대로 둔다(쉼표 목록 문자열이라 정렬되지 않는다).
func INI(c Config) []byte {
	var b strings.Builder
	b.WriteString("[databases]\n")
	writeEntries(&b, c.Databases)
	if len(c.Users) > 0 {
		b.WriteString("\n[users]\n")
		writeEntries(&b, c.Users)
	}
	b.WriteString("\n[pgbouncer]\n")
	for _, k := range sortedKeys(c.Settings) {
		fmt.Fprintf(&b, "%s = %s\n", k, c.Settings[k])
	}
	return []byte(b.String())
}

// writeEntries 는 `name = key=value key=value` 줄을 쓴다. 공백이나 따옴표가 든 값은 작은따옴표로 감싼다.
func writeEntries(b *strings.Builder, entries map[string]Section) {
	for _, name := range sortedKeys(entries) {
		b.WriteString(name)
		b.WriteString(" =")
		s := entries[name]
		for _, k := range sortedKeys(s) {
			b.WriteByte(' ')
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(quote(s[k]))
		}
		b.WriteByte('\n')
	}
}

func quote(v string) string {
	if v == "" || strings.ContainsAny(v, " \t'") {
		return "'" + strings.ReplaceAll(v, "'", "''") + "'"
	}
	return v
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
