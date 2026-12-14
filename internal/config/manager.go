// §5.4 · Manager option. 값 → 기본값 → 검증 → 파싱 순서

package config

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// LogFormat 은 로그 출력 형식이다. 값이 둘뿐이라 문자열에 이름을 붙여 둔다.
// Manager 의 --log-format 과 CR 의 spec.agent.logFormat 이 같은 두 값을 쓴다.
type LogFormat string

const (
	LogFormatPlain LogFormat = "plain"
	LogFormatJSON  LogFormat = "json"
)

// Manager 는 Manager 프로세스 option 전체다. 필드 순서와 묶음은 1차 설계 표의 순서다.
// 이 값은 기동 뒤 바뀌지 않는다. runtime 이 필요한 값을 복사해 아래로 넘긴다.
type Manager struct {
	// 리더와 감시 범위
	WatchNamespace string   // 빈 문자열이면 전체 namespace
	WatchNames     []string // nil 이면 범위 안 전체 CR. 아니면 공백 제거·중복 제거·이름순 정렬된 목록
	LeaderElect    bool

	// Tick 과 관측
	ReconcileInterval       time.Duration
	ReconcileFastInterval   time.Duration
	DiscoveryInterval       time.Duration
	PostgresTimeout         time.Duration
	PostgresConnectInterval time.Duration
	MonitorInterval         time.Duration
	MonitorPreparedInterval time.Duration
	MonitorFastInterval     time.Duration

	// Blue/Green metadata
	BlueGreenMetadataFunc                 string
	BlueGreenMetadataFuncInterval         time.Duration
	BlueGreenMetadataFuncPreparedInterval time.Duration
	BlueGreenMetadataFuncFastInterval     time.Duration

	// RDS
	RDSAPIRegion    string // 빈 문자열이면 AWS SDK 가 자기 규칙으로 리전을 고른다
	RDSAPIInterval  time.Duration
	RDSAPITimeout   time.Duration
	RDSAPIPerSecond int

	// 상태·메트릭·로그
	Workers                int
	MetricsBindAddress     string // "0" 이면 끔
	HealthProbeBindAddress string
	StatusRefreshInterval  time.Duration
	LogFormat              LogFormat
	LogDevelopment         bool
}

// DefaultManager 는 §5.4 option 표의 기본값이다. 이 값 자체가 Validate 를 통과한다.
func DefaultManager() Manager {
	return Manager{
		WatchNamespace: "",
		WatchNames:     nil,
		LeaderElect:    true,

		ReconcileInterval:       1 * time.Second,
		ReconcileFastInterval:   100 * time.Millisecond,
		DiscoveryInterval:       3 * time.Second,
		PostgresTimeout:         1500 * time.Millisecond,
		PostgresConnectInterval: 600 * time.Second,
		MonitorInterval:         10 * time.Second,
		MonitorPreparedInterval: 1 * time.Second,
		MonitorFastInterval:     100 * time.Millisecond,

		BlueGreenMetadataFunc:                 "pg_catalog.get_blue_green_fast_switchover_metadata",
		BlueGreenMetadataFuncInterval:         60 * time.Second,
		BlueGreenMetadataFuncPreparedInterval: 1 * time.Second,
		BlueGreenMetadataFuncFastInterval:     100 * time.Millisecond,

		RDSAPIRegion:    "",
		RDSAPIInterval:  5 * time.Minute,
		RDSAPITimeout:   1500 * time.Millisecond,
		RDSAPIPerSecond: 10,

		Workers:                4,
		MetricsBindAddress:     ":8080",
		HealthProbeBindAddress: ":8081",
		StatusRefreshInterval:  5 * time.Second,
		LogFormat:              LogFormatPlain,
		LogDevelopment:         false,
	}
}

var metadataFuncPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$`)

// Validate 는 §5.4 option 표의 허용 범위를 확인한다. 위반 전부를 errors.Join 으로 모은다.
func (m Manager) Validate() error {
	var errs []error

	for _, d := range []struct {
		flag  string
		value time.Duration
	}{
		{"--reconcile-interval", m.ReconcileInterval},
		{"--reconcile-fast-interval", m.ReconcileFastInterval},
		{"--discovery-interval", m.DiscoveryInterval},
		{"--postgres-timeout", m.PostgresTimeout},
		{"--postgres-connect-interval", m.PostgresConnectInterval},
		{"--monitor-interval", m.MonitorInterval},
		{"--monitor-prepared-interval", m.MonitorPreparedInterval},
		{"--monitor-fast-interval", m.MonitorFastInterval},
		{"--bluegreen-metadata-func-interval", m.BlueGreenMetadataFuncInterval},
		{"--bluegreen-metadata-func-prepared-interval", m.BlueGreenMetadataFuncPreparedInterval},
		{"--bluegreen-metadata-func-fast-interval", m.BlueGreenMetadataFuncFastInterval},
		{"--rds-api-interval", m.RDSAPIInterval},
		{"--rds-api-timeout", m.RDSAPITimeout},
		{"--status-refresh-interval", m.StatusRefreshInterval},
	} {
		if d.value <= 0 {
			errs = append(errs, fmt.Errorf("%s 는 0보다 커야 한다: %s", d.flag, d.value))
		}
	}

	if m.Workers <= 0 {
		errs = append(errs, fmt.Errorf("--workers 는 0보다 커야 한다: %d", m.Workers))
	}
	if m.RDSAPIPerSecond <= 0 {
		errs = append(errs, fmt.Errorf("--rds-api-per-second 는 0보다 커야 한다: %d", m.RDSAPIPerSecond))
	}
	if m.LogFormat != LogFormatPlain && m.LogFormat != LogFormatJSON {
		errs = append(errs, fmt.Errorf("--log-format 은 plain 또는 json 이어야 한다: %q", m.LogFormat))
	}
	if err := validateBindAddress(m.MetricsBindAddress); err != nil {
		errs = append(errs, fmt.Errorf("--metrics-bind-address: %w", err))
	}
	if err := validateBindAddress(m.HealthProbeBindAddress); err != nil {
		errs = append(errs, fmt.Errorf("--health-probe-bind-address: %w", err))
	}
	if !metadataFuncPattern.MatchString(m.BlueGreenMetadataFunc) {
		errs = append(errs, fmt.Errorf("--bluegreen-metadata-func 는 schema.identifier 여야 한다: %q", m.BlueGreenMetadataFunc))
	}
	if m.WatchNamespace != "" {
		if msgs := validation.IsDNS1123Label(m.WatchNamespace); len(msgs) > 0 {
			errs = append(errs, fmt.Errorf("--watch-namespace 는 DNS-1123 label 이어야 한다: %s", strings.Join(msgs, "; ")))
		}
	}
	for _, name := range m.WatchNames {
		if name == "" {
			errs = append(errs, errors.New("--watch-names 에 빈 이름이 있다"))
			continue
		}
		if msgs := validation.IsDNS1123Subdomain(name); len(msgs) > 0 {
			errs = append(errs, fmt.Errorf("--watch-names 의 %q 는 DNS-1123 subdomain 이어야 한다: %s", name, strings.Join(msgs, "; ")))
		}
	}

	return errors.Join(errs...)
}

// validateBindAddress 는 "0"(끔) 또는 host:port 를 받는다. host 는 비어도 된다.
func validateBindAddress(addr string) error {
	if addr == "0" {
		return nil
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("0 또는 host:port 여야 한다: %q", addr)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 0 || p > 65535 {
		return fmt.Errorf("port 는 0~65535 여야 한다: %q", addr)
	}
	return nil
}

// ParseManager 는 명령줄 인자를 읽어 기본값 위에 덮고 검증한다.
// args 는 프로그램 이름을 뺀 os.Args[1:] 다. 실패하면 빈 Manager 와 error 다.
func ParseManager(args []string) (Manager, error) {
	m := DefaultManager()
	fs := flag.NewFlagSet("manager", flag.ContinueOnError)

	fs.StringVar(&m.WatchNamespace, "watch-namespace", m.WatchNamespace, "읽고 관리할 namespace. 비면 전체")
	var watchNames watchNamesFlag
	fs.Var(&watchNames, "watch-names", "관리할 CR 이름. 쉼표로 구분하거나 여러 번 지정. 비거나 * 면 전체")
	fs.BoolVar(&m.LeaderElect, "leader-elect", m.LeaderElect, "같은 감시 범위의 복제본 중 하나만 외부를 바꾼다")

	fs.DurationVar(&m.ReconcileInterval, "reconcile-interval", m.ReconcileInterval, "안정 상태 tick 간격")
	fs.DurationVar(&m.ReconcileFastInterval, "reconcile-fast-interval", m.ReconcileFastInterval, "failover·Blue/Green 창의 tick 간격")
	fs.DurationVar(&m.DiscoveryInterval, "discovery-interval", m.DiscoveryInterval, "SQL discovery 회차를 시작하는 주기")
	fs.DurationVar(&m.PostgresTimeout, "postgres-timeout", m.PostgresTimeout, "PostgreSQL 관측 한 회차의 제한")
	fs.DurationVar(&m.PostgresConnectInterval, "postgres-connect-interval", m.PostgresConnectInterval, "관측 연결의 수명이자 재연결 backoff 상한")
	fs.DurationVar(&m.MonitorInterval, "monitor-interval", m.MonitorInterval, "평상시 monitor 회차 시작 주기")
	fs.DurationVar(&m.MonitorPreparedInterval, "monitor-prepared-interval", m.MonitorPreparedInterval, "Blue/Green 준비 상태의 monitor 주기")
	fs.DurationVar(&m.MonitorFastInterval, "monitor-fast-interval", m.MonitorFastInterval, "전환 중 monitor 주기")

	fs.StringVar(&m.BlueGreenMetadataFunc, "bluegreen-metadata-func", m.BlueGreenMetadataFunc, "호출할 PostgreSQL 함수 이름")
	fs.DurationVar(&m.BlueGreenMetadataFuncInterval, "bluegreen-metadata-func-interval", m.BlueGreenMetadataFuncInterval, "배포가 없을 때")
	fs.DurationVar(&m.BlueGreenMetadataFuncPreparedInterval, "bluegreen-metadata-func-prepared-interval", m.BlueGreenMetadataFuncPreparedInterval, "배포가 있고 전환 전일 때")
	fs.DurationVar(&m.BlueGreenMetadataFuncFastInterval, "bluegreen-metadata-func-fast-interval", m.BlueGreenMetadataFuncFastInterval, "전환 중일 때")

	fs.StringVar(&m.RDSAPIRegion, "rds-api-region", m.RDSAPIRegion, "모든 RDS 호출의 리전. 비면 SDK 기본값")
	fs.DurationVar(&m.RDSAPIInterval, "rds-api-interval", m.RDSAPIInterval, "중앙 일괄 조회 주기")
	fs.DurationVar(&m.RDSAPITimeout, "rds-api-timeout", m.RDSAPITimeout, "SDK HTTP 호출 하나의 제한")
	fs.IntVar(&m.RDSAPIPerSecond, "rds-api-per-second", m.RDSAPIPerSecond, "페이지 호출률 상한")

	fs.IntVar(&m.Workers, "workers", m.Workers, "controller-runtime 작업 대기열 worker 수")
	fs.StringVar(&m.MetricsBindAddress, "metrics-bind-address", m.MetricsBindAddress, "메트릭 HTTP 주소. 0 이면 끔")
	fs.StringVar(&m.HealthProbeBindAddress, "health-probe-bind-address", m.HealthProbeBindAddress, "health·readiness 주소")
	fs.DurationVar(&m.StatusRefreshInterval, "status-refresh-interval", m.StatusRefreshInterval, "상태 화면 갱신 주기")
	fs.StringVar((*string)(&m.LogFormat), "log-format", string(m.LogFormat), "로그 출력 형식(plain 또는 json)")
	fs.BoolVar(&m.LogDevelopment, "log-development", m.LogDevelopment, "진단 로그 활성화")

	if err := fs.Parse(args); err != nil {
		return Manager{}, err
	}
	if rest := fs.Args(); len(rest) > 0 {
		return Manager{}, fmt.Errorf("flag 가 아닌 인자: %q", rest)
	}
	// * 와 이름을 섞으면 names() 가 목록을 지우기 전에 거부한다.
	if watchNames.all && len(watchNames.raw) > 0 {
		return Manager{}, errors.New("--watch-names: * 는 혼자 있을 때만 전체를 뜻한다. 이름과 섞을 수 없다")
	}
	m.WatchNames = watchNames.names()
	if err := m.Validate(); err != nil {
		return Manager{}, err
	}
	return m, nil
}

// watchNamesFlag 는 --watch-names 를 여러 번 받아 모두 모은다.
type watchNamesFlag struct {
	raw []string // 지금까지 받은 항목. 공백은 떼고 그대로 쌓는다
	all bool     // 한 번이라도 빈 값이나 "*" 였다
}

// String 은 flag 가 사용 설명을 찍을 때 기본값을 보여 주려고 부른다.
// nil 인 zero value 에서 불려도 안전해야 한다.
func (f *watchNamesFlag) String() string {
	if f == nil {
		return ""
	}
	return strings.Join(f.raw, ",")
}

// Set 은 --watch-names 가 나올 때마다 한 번씩 불린다.
func (f *watchNamesFlag) Set(v string) error {
	v = strings.TrimSpace(v)
	if v == "" || v == "*" {
		f.all = true
		return nil
	}
	for _, p := range strings.Split(v, ",") {
		f.raw = append(f.raw, strings.TrimSpace(p))
	}
	return nil
}

// names 는 파싱이 끝난 뒤 부른다. 전체면 nil, 아니면 중복 없이 이름순 정렬.
// 빈 항목은 지우지 않고 남긴다 — Validate 가 그것을 거부해야 한다.
func (f *watchNamesFlag) names() []string {
	if f.all || len(f.raw) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(f.raw))
	out := make([]string, 0, len(f.raw))
	for _, n := range f.raw {
		if seen[n] {
			continue
		}
		seen[n] = true
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
