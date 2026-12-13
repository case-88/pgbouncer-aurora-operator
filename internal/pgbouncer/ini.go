// §5.5 · operator 고정값 주입과 결정적 직렬화

package pgbouncer

import (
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

// INI 는 결정적인 바이트를 만든다. 영역 순서는 [databases] [users] [pgbouncer] 이고,
// [users] 는 비면 쓰지 않는다. 항목 이름과 [pgbouncer] key, 값의 quoting 규칙은
// 영역마다 다르다. 입력을 의미적으로 거부하지 않는다.
func INI(c Config) []byte {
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
	return []byte(b.String())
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
// 받은 이름을 같은 이름으로 전달하는 인코딩이다.
func quoteName(name string) string {
	if namePattern.MatchString(name) {
		return name
	}
	return "'" + strings.ReplaceAll(name, "'", "''") + "'"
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
