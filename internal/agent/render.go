// §5.14 · Secret 과 Desired 를 파일 바이트로 만든다. 이 파일은 바깥과 이야기하지 않는다

package agent

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// Secrets 는 mount 파일에서 읽은 값이다. 로그·annotation·Desired 어디에도 쓰지 않는다.
type Secrets struct {
	AdminUser, AdminPassword string
	StatsUser, StatsPassword string
	Userlist                 string // user Secret 의 userlist.txt 원문. 없으면 빈 문자열
	// UserlistMissing 은 user Secret mount 디렉터리는 있는데 userlist.txt 가 없다는 뜻이다. Pod 렌더는 spec.secrets.user 를
	// 적었을 때만 그 디렉터리를 mount 하므로(§5.12), 적은 Secret 이 없거나 key 가 빠진 것이다. 렌더는 manager 계정만으로
	// 하고(오류가 아니다) state annotation 에 경고로 남긴다.
	UserlistMissing bool
}

// Files 는 렌더 결과 바이트다.
type Files struct {
	INI      []byte
	Userlist []byte
}

// ReadSecrets 는 mount된 Secret 파일을 읽는다. manager 의 네 파일은 필수이고
// user 의 userlist.txt 만 없어도 된다. 없는 것과 못 읽는 것은 다르다. mount 는 있는데 파일만 없으면 UserlistMissing 이다.
func ReadSecrets(managerDir, userDir string) (Secrets, error) {
	var s Secrets
	required := []struct {
		name string
		dst  *string
	}{
		{contract.SecretKeyAdminUsername, &s.AdminUser},
		{contract.SecretKeyAdminPassword, &s.AdminPassword},
		{contract.SecretKeyStatsUsername, &s.StatsUser},
		{contract.SecretKeyStatsPassword, &s.StatsPassword},
	}
	for _, r := range required {
		value, err := readSecretFile(filepath.Join(managerDir, r.name))
		if err != nil {
			return Secrets{}, err
		}
		*r.dst = value
	}

	b, err := os.ReadFile(filepath.Join(userDir, contract.SecretKeyUserlist))
	switch {
	case errors.Is(err, os.ErrNotExist):
		// 사용자 목록이 없다. manager 계정만으로 렌더한다. 오류가 아니다.
		if st, serr := os.Stat(userDir); serr == nil && st.IsDir() {
			s.UserlistMissing = true
		}
	case err != nil:
		return Secrets{}, fmt.Errorf("user secret: %w", err)
	default:
		s.Userlist = string(b)
	}
	return s, nil
}

func readSecretFile(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("manager secret %s: %w", filepath.Base(path), err)
	}
	if len(b) == 0 {
		return "", fmt.Errorf("manager secret %s 가 비었다", filepath.Base(path))
	}
	return string(b), nil
}

// Render 는 Desired 와 Secret 으로 pgbouncer.ini 와 userlist.txt 바이트를 만든다.
// 상태를 읽지 않고 파일도 쓰지 않으므로 같은 입력이면 언제나 같은 바이트다.
func Render(d contract.Desired, s Secrets) (Files, error) {
	cfg := pgbouncer.Config{
		Settings:  pgbouncer.Section(d.Settings),
		Databases: toSections(d.Databases),
		Users:     toSections(d.Users),
	}
	final := pgbouncer.Finalize(cfg, pgbouncer.Final{
		BackendHosts: d.BackendHosts,
		BackendPort:  int(d.BackendPort),
		AuthFile:     contract.FileUserlist,
		AdminUser:    s.AdminUser,
		StatsUser:    s.StatsUser,
	})
	userlist, err := renderUserlist(s)
	if err != nil {
		return Files{}, err
	}
	ini, err := pgbouncer.INI(final)
	if err != nil {
		return Files{}, fmt.Errorf("pgbouncer.ini 렌더: %w", err)
	}
	return Files{INI: ini, Userlist: userlist}, nil
}

func toSections(m map[string]map[string]string) map[string]pgbouncer.Section {
	if m == nil {
		return nil
	}
	// map 의 타입만 바꾼다. 값은 문자열이라 복사할 것이 없다.
	out := make(map[string]pgbouncer.Section, len(m))
	for name, sec := range m {
		out[name] = pgbouncer.Section(sec)
	}
	return out
}

// renderUserlist 는 사용자 원문 뒤에 manager 의 admin·stats 계정을 더하고 이름순으로 정렬한다.
// 같은 이름에 다른 password 가 있으면 어느 쪽이 맞는지 정할 근거가 없으므로 실패한다.
// 이름이나 password 에 개행·CR·NUL 이 있어도 실패한다 — userlist.txt 는 한 줄에 계정 하나이고 그 문자를 적을 escape 가 없다.
func renderUserlist(s Secrets) ([]byte, error) {
	entries := make(map[string]string)
	add := func(name, password string) error {
		if name == "" {
			return nil
		}
		if strings.ContainsAny(name, "\n\r\x00") || strings.ContainsAny(password, "\n\r\x00") {
			return fmt.Errorf("userlist: 사용자 %q 의 이름이나 password 에 개행·CR·NUL 이 있다", name)
		}
		if existing, ok := entries[name]; ok && existing != password {
			return fmt.Errorf("userlist: 사용자 %q 의 password 가 둘이다", name)
		}
		entries[name] = password
		return nil
	}

	for i, line := range strings.Split(s.Userlist, "\n") {
		line = strings.TrimSuffix(line, "\r")
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, ";") {
			continue
		}
		name, password, ok := parseUserlistLine(line)
		if !ok {
			return nil, fmt.Errorf("userlist: %d번째 줄이 \"이름\" \"password\" 형식이 아니다", i+1)
		}
		if err := add(name, password); err != nil {
			return nil, err
		}
	}
	if err := add(s.AdminUser, s.AdminPassword); err != nil {
		return nil, err
	}
	if err := add(s.StatsUser, s.StatsPassword); err != nil {
		return nil, err
	}

	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	for _, name := range names {
		b.WriteString(quoteUserlist(name))
		b.WriteByte(' ')
		b.WriteString(quoteUserlist(entries[name]))
		b.WriteByte('\n')
	}
	return []byte(b.String()), nil
}

// parseUserlistLine 은 큰따옴표로 감싼 필드 둘을 읽는다. 값 안의 "" 는 " 하나다.
func parseUserlistLine(line string) (name, password string, ok bool) {
	rest := strings.TrimSpace(line)
	fields := make([]string, 0, 2)
	for len(fields) < 2 {
		rest = strings.TrimLeft(rest, " \t")
		if !strings.HasPrefix(rest, `"`) {
			return "", "", false
		}
		var value strings.Builder
		closed := false
		i := 1
		for i < len(rest) {
			if rest[i] == '"' {
				if i+1 < len(rest) && rest[i+1] == '"' {
					value.WriteByte('"')
					i += 2
					continue
				}
				i++
				closed = true
				break
			}
			value.WriteByte(rest[i])
			i++
		}
		if !closed {
			return "", "", false
		}
		fields = append(fields, value.String())
		rest = rest[i:]
	}
	return fields[0], fields[1], true
}

func quoteUserlist(v string) string {
	return `"` + strings.ReplaceAll(v, `"`, `""`) + `"`
}
