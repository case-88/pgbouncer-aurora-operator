// §5.5 · 정규화와 검증. Normalize 가 먼저, Validate 가 나중이다

package pgbouncer

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
)

var socketModePattern = regexp.MustCompile(`^[0-7]{4}$`)

// Normalize 는 사용자가 적지 않은 listen·socket 값을 채운다.
// key 가 없을 때만 채운다 — 빈 문자열을 적은 것은 "적지 않음" 과 다르다.
func Normalize(c Config) Config {
	out := c.Clone()
	if out.Settings == nil {
		out.Settings = make(Section, 4)
	}
	for _, d := range [...]struct{ key, value string }{
		{"listen_addr", DefaultListenAddr},
		{"listen_port", DefaultListenPort},
		{"unix_socket_dir", DefaultUnixSocketDir},
		{"unix_socket_mode", DefaultUnixSocketMode},
	} {
		if _, ok := out.Settings[d.key]; !ok {
			out.Settings[d.key] = d.value
		}
	}
	return out
}

// Validate 는 operator 소유권과 배선 조건을 본다. 위반 전부를 errors.Join 으로 돌려준다.
// 일반 PgBouncer option 의 유효성은 검사하지 않는다 — 그 판단은 PgBouncer 가 한다.
func Validate(c Config, reservedPaths []string) error {
	var errs []error

	if err := Syntax(c); err != nil {
		errs = append(errs, err)
	}

	// conffile 은 RELOAD 가 읽을 설정 파일 경로다. 사용자가 바꾸면 Agent 가 렌더한 파일을 읽지 않는다.
	for _, key := range []string{"auth_file", "conffile", "load_balance_hosts", "server_round_robin"} {
		if _, ok := c.Settings[key]; ok {
			errs = append(errs, fmt.Errorf("[pgbouncer] %q 는 operator 소유다", key))
		}
	}

	if len(c.Databases) == 0 {
		errs = append(errs, errors.New("[databases] 에 항목이 하나도 없다"))
	}

	for _, name := range sortedNames(c.Databases) {
		for _, key := range []string{"host", "port", "load_balance_hosts"} {
			if _, ok := c.Databases[name][key]; ok {
				errs = append(errs, fmt.Errorf("[databases] 항목 %q 의 %q 는 control 이 정한다", name, key))
			}
		}
	}

	if addr, ok := c.Settings["listen_addr"]; ok && strings.TrimSpace(addr) == "" {
		errs = append(errs, errors.New("listen_addr 는 비어 있을 수 없다"))
	}

	port := c.Settings["listen_port"]
	if ListenPort(c) == 0 {
		errs = append(errs, fmt.Errorf("listen_port 는 앞자리 0 없는 10진수 1~65535 여야 한다: %q", port))
	}

	dir := c.Settings["unix_socket_dir"]
	if strings.TrimSpace(dir) == "" {
		errs = append(errs, errors.New("unix_socket_dir 는 비어 있을 수 없다"))
	} else if strings.TrimSpace(dir) != dir {
		// PgBouncer 는 값 앞뒤 공백을 떼고 읽는다. Pod mount 경로·marker 는 이 문자열을 그대로 쓰므로 갈라진다.
		errs = append(errs, fmt.Errorf("unix_socket_dir 앞뒤에 공백이 있을 수 없다: %q", dir))
	} else {
		if !path.IsAbs(dir) {
			errs = append(errs, fmt.Errorf("unix_socket_dir 는 절대 경로여야 한다: %q", dir))
		}
		if path.Clean(dir) == "/" {
			errs = append(errs, errors.New("unix_socket_dir 는 / 일 수 없다"))
		}
		for _, reserved := range reservedPaths {
			if pathsOverlap(dir, reserved) {
				errs = append(errs, fmt.Errorf("unix_socket_dir %q 가 예약 경로 %q 와 겹친다", dir, reserved))
			}
		}
	}

	if mode := c.Settings["unix_socket_mode"]; !socketModePattern.MatchString(mode) {
		errs = append(errs, fmt.Errorf("unix_socket_mode 는 네 자리 8진수여야 한다: %q", mode))
	}

	return errors.Join(errs...)
}

// ListenPort 는 Normalize·Validate 를 지난 listen_port 를 정수로 바꾼다. 전제를 어긴 값이면 0 이다.
// 앞자리 0 이나 부호가 붙은 값은 받지 않는다. PgBouncer 는 정수 설정을 strtol(base 0)로 읽어
// "06432" 를 8진수 3354 로 듣는다. 그러면 Service targetPort 와 실제 수신 port 가 갈라진다.
func ListenPort(c Config) int {
	s := c.Settings["listen_port"]
	if s == "" || s[0] < '1' || s[0] > '9' {
		return 0
	}
	p, err := strconv.Atoi(s)
	if err != nil || p < 1 || p > 65535 {
		return 0
	}
	return p
}

// pathsOverlap 은 a 와 b 가 같거나 한쪽이 다른 쪽 아래면 true 다.
func pathsOverlap(a, b string) bool {
	a, b = path.Clean(a), path.Clean(b)
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}
