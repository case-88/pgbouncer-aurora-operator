// §5.14 · internal/agent · 렌더: Desired + mount 된 Secret 파일 → pgbouncer.ini · userlist.txt
//
// Secret 은 API 가 아니라 파일로 읽는다(1차). 같은 입력은 같은 바이트다. init container 와 sidecar 가 같은 함수를 쓴다.
// 이 패키지는 internal/control·observe·apply·runtime·api/v1alpha1 을 모른다(§5.2).
package agent

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// Secrets 는 mount 파일에서 읽은 값이다. 로그·annotation 에 쓰지 않는다.
type Secrets struct {
	AdminUser, AdminPassword string
	StatsUser, StatsPassword string
	// Userlist 는 user Secret 의 userlist.txt 원문이다. 없으면 빈 문자열.
	Userlist string
}

// ReadSecrets 는 manager Secret 네 파일과 user Secret 의 userlist.txt 를 읽는다. user Secret 은 없어도 된다.
func ReadSecrets(managerDir, userDir string) (Secrets, error) {
	read := func(key string) (string, error) {
		b, err := os.ReadFile(filepath.Join(managerDir, key))
		if err != nil {
			return "", fmt.Errorf("manager secret %s: %w", key, err)
		}
		return strings.TrimRight(string(b), "\r\n"), nil
	}
	var s Secrets
	var err error
	if s.AdminUser, err = read(contract.SecretKeyAdminUsername); err != nil {
		return Secrets{}, err
	}
	if s.AdminPassword, err = read(contract.SecretKeyAdminPassword); err != nil {
		return Secrets{}, err
	}
	if s.StatsUser, err = read(contract.SecretKeyStatsUsername); err != nil {
		return Secrets{}, err
	}
	if s.StatsPassword, err = read(contract.SecretKeyStatsPassword); err != nil {
		return Secrets{}, err
	}
	if s.AdminUser == "" || s.AdminPassword == "" || s.StatsUser == "" || s.StatsPassword == "" {
		return Secrets{}, errors.New("manager secret: 네 key 가 모두 비어 있지 않아야 한다")
	}
	b, err := os.ReadFile(filepath.Join(userDir, contract.SecretKeyUserlist))
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return Secrets{}, fmt.Errorf("user secret: %w", err)
	default:
		s.Userlist = string(b)
	}
	return s, nil
}

// Files 는 렌더 결과다.
type Files struct {
	INI      []byte
	Userlist []byte
}

// Render 는 Desired 와 Secret 을 합쳐 두 파일의 바이트를 만든다.
func Render(d contract.Desired, s Secrets) (Files, error) {
	cfg := pgbouncer.Config{Settings: pgbouncer.Section(d.Settings), Databases: toSections(d.Databases), Users: toSections(d.Users)}
	final := pgbouncer.Finalize(cfg, pgbouncer.Final{BackendHosts: d.BackendHosts, BackendPort: int(d.BackendPort), AuthFile: contract.FileUserlist, AdminUser: s.AdminUser, StatsUser: s.StatsUser})
	ul, err := renderUserlist(s)
	if err != nil {
		return Files{}, err
	}
	return Files{INI: pgbouncer.INI(final), Userlist: ul}, nil
}

func toSections(m map[string]map[string]string) map[string]pgbouncer.Section {
	if m == nil {
		return nil
	}
	out := make(map[string]pgbouncer.Section, len(m))
	for k, v := range m {
		out[k] = pgbouncer.Section(v)
	}
	return out
}

// renderUserlist 는 사용자 목록 뒤에 manager 계정을 더하고 중복을 없앤다. 같은 이름에 다른 password 면 실패다.
func renderUserlist(s Secrets) ([]byte, error) {
	users := map[string]string{}
	add := func(name, pw string) error {
		if old, ok := users[name]; ok && old != pw {
			return fmt.Errorf("userlist: 사용자 %q 에 서로 다른 password 가 있다", name)
		}
		users[name] = pw
		return nil
	}
	for i, line := range strings.Split(s.Userlist, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, ";") || strings.HasPrefix(line, "#") {
			continue
		}
		name, pw, err := parseUserlistLine(line)
		if err != nil {
			return nil, fmt.Errorf("userlist.txt %d행: %w", i+1, err)
		}
		if err := add(name, pw); err != nil {
			return nil, err
		}
	}
	if err := add(s.AdminUser, s.AdminPassword); err != nil {
		return nil, err
	}
	if err := add(s.StatsUser, s.StatsPassword); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(users))
	for n := range users {
		names = append(names, n)
	}
	sort.Strings(names)
	var b bytes.Buffer
	for _, n := range names {
		b.WriteString(quote(n))
		b.WriteByte(' ')
		b.WriteString(quote(users[n]))
		b.WriteByte('\n')
	}
	return b.Bytes(), nil
}

// parseUserlistLine 은 PgBouncer 형식 `"user" "password"` 한 줄이다. 따옴표 안의 "" 는 " 하나다.
func parseUserlistLine(line string) (string, string, error) {
	fields, err := quotedFields(line)
	if err != nil {
		return "", "", err
	}
	if len(fields) < 2 {
		return "", "", fmt.Errorf("`\"user\" \"password\"` 형식이 아니다: %q", line)
	}
	return fields[0], fields[1], nil
}

func quotedFields(line string) ([]string, error) {
	var out []string
	i := 0
	for i < len(line) {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) {
			break
		}
		if line[i] != '"' {
			return nil, fmt.Errorf("따옴표로 시작하지 않는다: %q", line[i:])
		}
		i++
		var sb strings.Builder
		closed := false
		for i < len(line) {
			c := line[i]
			if c == '"' {
				if i+1 < len(line) && line[i+1] == '"' {
					sb.WriteByte('"')
					i += 2
					continue
				}
				closed = true
				i++
				break
			}
			sb.WriteByte(c)
			i++
		}
		if !closed {
			return nil, fmt.Errorf("닫히지 않은 따옴표: %q", line)
		}
		out = append(out, sb.String())
	}
	return out, nil
}

func quote(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
