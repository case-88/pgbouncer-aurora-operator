// §5.5 · operator 고정값 주입과 결정적 직렬화

package pgbouncer

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Finalize 는 operator 고정값·backend·manager 계정을 넣는다.
// 사용자가 적은 값을 덮지 않는다 — 덮어야 하는 값은 Validate 가 이미 거부했다.
func Finalize(c Config, f Final) Config {
	out := c.Clone()
	if out.Settings == nil {
		out.Settings = make(Section, 8)
	}

	setIfAbsent(out.Settings, "server_round_robin", FixedServerRoundRobin)
	setIfAbsent(out.Settings, "auth_file", f.AuthFile)
	setIfAbsent(out.Settings, "auth_type", DefaultAuthType)

	out.Settings["admin_users"] = appendUnique(out.Settings["admin_users"], f.AdminUser)
	out.Settings["stats_users"] = appendUnique(out.Settings["stats_users"], f.StatsUser)

	if len(f.BackendHosts) == 0 {
		// backend 가 없으면 database 를 하나도 두지 않는다. PgBouncer 는 RELOAD 때 사라진 database 의 client 를 끊고
		// 새 접속을 "no such database" 로 거부한다. host 를 빈 값으로 두면 PgBouncer 가 로컬 socket 으로 붙으려 한다.
		out.Databases = nil
		return out
	}
	hosts := strings.Join(f.BackendHosts, ",")
	port := strconv.Itoa(f.BackendPort)
	for name, sec := range out.Databases {
		if sec == nil {
			sec = make(Section, 3)
			out.Databases[name] = sec
		}
		setIfAbsent(sec, "host", hosts)
		setIfAbsent(sec, "port", port)
		setIfAbsent(sec, "load_balance_hosts", FixedLoadBalanceHosts)
	}
	return out
}

func setIfAbsent(s Section, key, value string) {
	if _, ok := s[key]; !ok {
		s[key] = value
	}
}

// appendUnique 는 쉼표 목록 뒤에 name 을 더하고 중복을 없앤다.
// 순서는 사용자 목록 그대로, manager 계정이 맨 뒤다.
func appendUnique(list, name string) string {
	seen := make(map[string]bool)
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

var namePattern = regexp.MustCompile(`^[A-Za-z0-9_.*-]+$`)

// entryKeyPattern 은 [databases]·[users] 항목 안 key 의 문자 집합이다. PgBouncer 가 아는 key 는
// 전부 이 모양이다. 연결 문자열 파서(loader.c cstr_get_key)는 key 앞뒤 공백을 건너뛰고
// host 는 마지막 값이 이기므로, 이 밖의 key 는 Finalize 가 넣은 host 를 덮을 수 있다.
var entryKeyPattern = regexp.MustCompile(`^[a-z_]+$`)

// INI 는 결정적인 바이트를 만든다. 영역 순서는 [databases] [users] [pgbouncer] 이고,
// [users] 는 비면 쓰지 않는다. 항목 이름과 [pgbouncer] key, 값의 quoting 규칙은
// 영역마다 다르다. 입력을 의미적으로 거부하지 않는다. 다만 줄 구조를 바꾸는 입력은
// 직렬화할 수 없으므로 Syntax 오류를 돌려준다.
func INI(c Config) ([]byte, error) {
	if err := Syntax(c); err != nil {
		return nil, err
	}

	var b strings.Builder

	b.WriteString("[databases]\n")
	writeEntries(&b, c.Databases)

	if len(c.Users) > 0 {
		b.WriteString("\n[users]\n")
		writeEntries(&b, c.Users)
	}

	b.WriteString("\n[pgbouncer]\n")
	for _, key := range sortedKeys(c.Settings) {
		b.WriteString(quoteName(key))
		b.WriteString(" = ")
		b.WriteString(c.Settings[key])
		b.WriteByte('\n')
	}
	return []byte(b.String()), nil
}

// Syntax 는 INI 의 줄 구조를 지키지 못하는 입력을 본다. 위반 전부를 errors.Join 으로 돌려준다.
// 옵션 의미는 보지 않는다 — 한 줄이 한 설정이라는 직렬화 경계만 본다.
//   - 모든 이름·key·값에 \n·\r·NUL 이 없다. 있으면 다음 줄이 operator 소유 key 나 새 영역이 된다
//   - 항목 이름과 [pgbouncer] key 는 비어 있지 않고 ' 가 없다. libusual 은 인용 이름 안의
//     ' 를 escape 하는 방법이 없어 설정 전체가 syntax error 가 된다
//   - [databases]·[users] 항목 안 key 는 entryKeyPattern 이다
//
// 오류 문구에 값을 넣지 않는다. [databases] 값에는 password 가 있을 수 있다.
func Syntax(c Config) error {
	var errs []error
	for _, key := range sortedKeys(c.Settings) {
		errs = append(errs, checkName("[pgbouncer] key", key)...)
		if hasLineBreak(c.Settings[key]) {
			errs = append(errs, fmt.Errorf("[pgbouncer] %q 의 값에 개행·NUL 이 있다", key))
		}
	}
	errs = append(errs, entriesSyntax("[databases]", c.Databases)...)
	errs = append(errs, entriesSyntax("[users]", c.Users)...)
	return errors.Join(errs...)
}

func entriesSyntax(area string, entries map[string]Section) []error {
	var errs []error
	for _, name := range sortedNames(entries) {
		errs = append(errs, checkName(area+" 항목 이름", name)...)
		section := entries[name]
		for _, key := range sortedKeys(section) {
			if !entryKeyPattern.MatchString(key) {
				errs = append(errs, fmt.Errorf("%s 항목 %q 의 key %q 는 %s 여야 한다", area, name, key, entryKeyPattern))
			}
			if hasLineBreak(section[key]) {
				errs = append(errs, fmt.Errorf("%s 항목 %q 의 %q 값에 개행·NUL 이 있다", area, name, key))
			}
		}
	}
	return errs
}

func checkName(what, name string) []error {
	var errs []error
	if name == "" {
		errs = append(errs, fmt.Errorf("%s 가 비어 있다", what))
	}
	if hasLineBreak(name) {
		errs = append(errs, fmt.Errorf("%s %q 에 개행·NUL 이 있다", what, name))
	}
	if strings.Contains(name, "'") {
		errs = append(errs, fmt.Errorf("%s %q 에 작은따옴표가 있다", what, name))
	}
	return errs
}

func hasLineBreak(s string) bool {
	return strings.ContainsAny(s, "\n\r\x00")
}

func writeEntries(b *strings.Builder, entries map[string]Section) {
	for _, name := range sortedNames(entries) {
		b.WriteString(quoteName(name))
		b.WriteString(" =")
		section := entries[name]
		for _, key := range sortedKeys(section) {
			b.WriteByte(' ')
			b.WriteString(key)
			b.WriteByte('=')
			b.WriteString(quote(section[key]))
		}
		b.WriteByte('\n')
	}
}

// quoteName 은 항목 이름과 [pgbouncer] key 에 쓴다. 이름의 허용 여부를 정하는 검사가 아니라
// 받은 이름을 같은 이름으로 전달하는 인코딩이다. ' 가 든 이름은 Syntax 가 이미 거부했다.
func quoteName(name string) string {
	if namePattern.MatchString(name) {
		return name
	}
	return "'" + name + "'"
}

// quote 는 [databases]·[users] 항목 안의 값에만 쓴다. [pgbouncer] 값에는 쓰지 않는다.
func quote(v string) string {
	if strings.ContainsAny(v, " \t\v\f'") {
		return "'" + strings.ReplaceAll(v, "'", "''") + "'"
	}
	return v
}

func sortedNames(entries map[string]Section) []string {
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func sortedKeys(s Section) []string {
	keys := make([]string, 0, len(s))
	for key := range s {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
