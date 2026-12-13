// §5.5 · 설정 모델의 타입과 상수

package pgbouncer

// Section 은 INI 한 영역 또는 한 항목의 key=value 다.
// [pgbouncer] 영역 전체가 Section 하나이고, [databases] 의 항목 하나도 Section 하나다.
type Section map[string]string

// Config 는 PgBouncer INI 의 세 영역이다.
// spec.pgbouncer.config 와 contract.Desired 의 settings·databases·users 가 같은 모양이다.
type Config struct {
	Settings  Section            // [pgbouncer]        key=value
	Databases map[string]Section // [databases]        항목 이름 → key=value
	Users     map[string]Section // [users]            사용자 이름 → key=value
}

// Final 은 Finalize 가 넣는 operator 고정값과 backend 다. 비밀은 없다(계정 이름만).
type Final struct {
	BackendHosts []string // control 이 정한 순서 그대로. 정렬하지 않는다
	BackendPort  int      // 위 host 전부에 같은 port 를 쓴다
	AuthFile     string   // Agent 가 만드는 userlist.txt 의 절대 경로
	AdminUser    string   // manager Secret 의 admin_username. password 는 받지 않는다
	StatsUser    string   // manager Secret 의 stats_username
}

// Normalize 가 채우는 기본값과 Finalize 가 넣는 operator 고정값이다.
// 전부 문자열이다 — INI 에 그대로 들어가는 값이라 int·bool 로 바꾸면 표기가 달라진다.
const (
	DefaultListenAddr     = "*"
	DefaultListenPort     = "6432"
	DefaultUnixSocketDir  = "/var/run/pgbouncer"
	DefaultUnixSocketMode = "0777"
	DefaultAuthType       = "md5"
	FixedLoadBalanceHosts = "round-robin"
	FixedServerRoundRobin = "1"
)

// Clone 은 깊은 복사다. 세 map 과 그 안의 Section 을 모두 새로 만든다.
// 입력의 nil map 은 결과에서도 nil 이다.
func (c Config) Clone() Config {
	return Config{
		Settings:  cloneSection(c.Settings),
		Databases: cloneEntries(c.Databases),
		Users:     cloneEntries(c.Users),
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

func cloneEntries(m map[string]Section) map[string]Section {
	if m == nil {
		return nil
	}
	out := make(map[string]Section, len(m))
	for name, s := range m {
		out[name] = cloneSection(s)
	}
	return out
}
