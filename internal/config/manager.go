// §5.4 · internal/config · Manager option
//
// 모든 CR 에 공통인 프로세스 설정이다. CR 마다 다른 값은 여기 없다. 이름·기본값은
// .docs/operations.md "Manager option" 표 그대로이고, 검증 규칙은 그 표에 --watch-namespace 형식 하나를 더했다(D-42). 표에 없는 option 은 만들지 않는다.
package config

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// Manager 는 Manager 프로세스 option 전체다. 필드 순서는 1차 설계 표의 순서다.
type Manager struct {
	// 리더와 감시 범위
	WatchNamespace string   // 비면 전체 namespace
	WatchNames     []string // 비면 범위 안 전체 CR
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
	RDSAPIRegion    string // 비면 SDK 기본값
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

// LogFormat 은 로그 출력 형식이다. Manager 와 Agent 가 같은 두 값을 쓴다.
type LogFormat string

const (
	LogFormatPlain LogFormat = "plain"
	LogFormatJSON  LogFormat = "json"
)

// DefaultManager 는 1차 설계 표의 기본값이다.
func DefaultManager() Manager {
	return Manager{
		LeaderElect:                           true,
		ReconcileInterval:                     time.Second,
		ReconcileFastInterval:                 100 * time.Millisecond,
		DiscoveryInterval:                     3 * time.Second,
		PostgresTimeout:                       1500 * time.Millisecond,
		PostgresConnectInterval:               600 * time.Second,
		MonitorInterval:                       10 * time.Second,
		MonitorPreparedInterval:               time.Second,
		MonitorFastInterval:                   100 * time.Millisecond,
		BlueGreenMetadataFunc:                 "pg_catalog.get_blue_green_fast_switchover_metadata",
		BlueGreenMetadataFuncInterval:         60 * time.Second,
		BlueGreenMetadataFuncPreparedInterval: time.Second,
		BlueGreenMetadataFuncFastInterval:     100 * time.Millisecond,
		RDSAPIInterval:                        5 * time.Minute,
		RDSAPITimeout:                         1500 * time.Millisecond,
		RDSAPIPerSecond:                       10,
		Workers:                               4,
		MetricsBindAddress:                    ":8080",
		HealthProbeBindAddress:                ":8081",
		StatusRefreshInterval:                 5 * time.Second,
		LogFormat:                             LogFormatPlain,
	}
}

// ParseManager 는 명령줄 인자를 읽어 기본값 위에 덮고 검증한다. args 는 프로그램 이름을 뺀 것이다.
// 알 수 없는 flag, 형식 오류, 검증 실패는 전부 error 다. Manager 는 이 error 로 기동을 멈춘다.
func ParseManager(args []string) (Manager, error) {
	m := DefaultManager()
	fs := flag.NewFlagSet("manager", flag.ContinueOnError)
	fs.SetOutput(os.Stderr) // --help 는 표를 찍고 flag.ErrHelp 를 돌려준다. 오류 문장은 error 로 돌아간다
	var watchNames watchNamesFlag

	fs.StringVar(&m.WatchNamespace, "watch-namespace", m.WatchNamespace, "읽고 관리할 namespace. 비면 전체")
	fs.Var(&watchNames, "watch-names", "관리할 CR 이름. 쉼표로 구분하거나 여러 번 지정. 비거나 * 면 전체")
	fs.BoolVar(&m.LeaderElect, "leader-elect", m.LeaderElect, "같은 감시 범위의 복제본 중 하나만 외부 변경을 실행")

	fs.DurationVar(&m.ReconcileInterval, "reconcile-interval", m.ReconcileInterval, "안정 상태 tick 기본값")
	fs.DurationVar(&m.ReconcileFastInterval, "reconcile-fast-interval", m.ReconcileFastInterval, "failover·Blue/Green 창 tick 기본값")
	fs.DurationVar(&m.DiscoveryInterval, "discovery-interval", m.DiscoveryInterval, "aurora_replica_status() 회차 주기")
	fs.DurationVar(&m.PostgresTimeout, "postgres-timeout", m.PostgresTimeout, "연결과 query 를 포함한 PostgreSQL 관측 회차 제한")
	fs.DurationVar(&m.PostgresConnectInterval, "postgres-connect-interval", m.PostgresConnectInterval, "관측 연결 수명과 재연결 backoff 상한")
	fs.DurationVar(&m.MonitorInterval, "monitor-interval", m.MonitorInterval, "평상시 monitor 회차 주기")
	fs.DurationVar(&m.MonitorPreparedInterval, "monitor-prepared-interval", m.MonitorPreparedInterval, "Blue/Green 준비 mode monitor 회차 주기")
	fs.DurationVar(&m.MonitorFastInterval, "monitor-fast-interval", m.MonitorFastInterval, "전환 중 monitor 회차 주기")

	fs.StringVar(&m.BlueGreenMetadataFunc, "bluegreen-metadata-func", m.BlueGreenMetadataFunc, "Blue/Green metadata 함수 이름")
	fs.DurationVar(&m.BlueGreenMetadataFuncInterval, "bluegreen-metadata-func-interval", m.BlueGreenMetadataFuncInterval, "배포가 없을 때")
	fs.DurationVar(&m.BlueGreenMetadataFuncPreparedInterval, "bluegreen-metadata-func-prepared-interval", m.BlueGreenMetadataFuncPreparedInterval, "배포가 있고 전환 전")
	fs.DurationVar(&m.BlueGreenMetadataFuncFastInterval, "bluegreen-metadata-func-fast-interval", m.BlueGreenMetadataFuncFastInterval, "전환 중")

	fs.StringVar(&m.RDSAPIRegion, "rds-api-region", m.RDSAPIRegion, "모든 RDS 호출의 리전. 비면 SDK 기본값")
	fs.DurationVar(&m.RDSAPIInterval, "rds-api-interval", m.RDSAPIInterval, "중앙 일괄 조회 주기")
	fs.DurationVar(&m.RDSAPITimeout, "rds-api-timeout", m.RDSAPITimeout, "SDK HTTP 호출 하나의 제한")
	fs.IntVar(&m.RDSAPIPerSecond, "rds-api-per-second", m.RDSAPIPerSecond, "페이지 호출률 상한")

	fs.IntVar(&m.Workers, "workers", m.Workers, "controller-runtime 작업 대기열 worker 수")
	fs.StringVar(&m.MetricsBindAddress, "metrics-bind-address", m.MetricsBindAddress, "메트릭 HTTP 주소. 0 이면 끔")
	fs.StringVar(&m.HealthProbeBindAddress, "health-probe-bind-address", m.HealthProbeBindAddress, "health·readiness 주소")
	fs.DurationVar(&m.StatusRefreshInterval, "status-refresh-interval", m.StatusRefreshInterval, "상태 화면 갱신 주기")
	logFormat := string(m.LogFormat)
	fs.StringVar(&logFormat, "log-format", logFormat, "plain 또는 json")
	fs.BoolVar(&m.LogDevelopment, "log-development", m.LogDevelopment, "진단 로그 활성화")

	if err := fs.Parse(args); err != nil {
		return Manager{}, err
	}
	if rest := fs.Args(); len(rest) > 0 {
		return Manager{}, fmt.Errorf("flag 가 아닌 인자: %q", rest)
	}
	m.LogFormat = LogFormat(logFormat)
	m.WatchNames = watchNames.names()
	if err := m.Validate(); err != nil {
		return Manager{}, err
	}
	return m, nil
}

// watchNamesFlag 는 --watch-names 를 쉼표로 나누고 여러 번 지정한 값을 모두 모은다(1차 "감시 범위와 관리 대상 선택").
type watchNamesFlag struct {
	raw []string
	all bool // 어느 한 번이라도 비거나 "*" 였으면 전체
}

func (f *watchNamesFlag) String() string { return strings.Join(f.raw, ",") }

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

// names 는 해석한 뒤 공백을 지우고 중복을 없애 이름순으로 정렬한 목록이다. 전체면 nil. 빈 항목은 남겨 Validate 가 거부하게 한다.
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

var identifierPair = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$`)

// Validate 는 1차 설계 "option 은 기동 전에 검증한다" 의 규칙이다. 첫 위반이 아니라 전부를 모아 돌려준다.
// 시간 option 은 양수이면 서로의 상대 순서를 보지 않는다.
func (m Manager) Validate() error {
	var errs []error
	durations := []struct {
		name string
		v    time.Duration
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
	}
	for _, d := range durations {
		if d.v <= 0 {
			errs = append(errs, fmt.Errorf("%s 는 0보다 커야 한다: %s", d.name, d.v))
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
	if !identifierPair.MatchString(m.BlueGreenMetadataFunc) {
		errs = append(errs, fmt.Errorf("--bluegreen-metadata-func 는 schema.identifier 형식이어야 한다: %q", m.BlueGreenMetadataFunc))
	}
	if m.WatchNamespace != "" {
		if msgs := validation.IsDNS1123Label(m.WatchNamespace); len(msgs) > 0 {
			errs = append(errs, fmt.Errorf("--watch-namespace %q: %s", m.WatchNamespace, strings.Join(msgs, "; ")))
		}
	}
	for _, n := range m.WatchNames {
		if msgs := validation.IsDNS1123Subdomain(n); len(msgs) > 0 {
			errs = append(errs, fmt.Errorf("--watch-names 항목 %q: %s", n, strings.Join(msgs, "; ")))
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
