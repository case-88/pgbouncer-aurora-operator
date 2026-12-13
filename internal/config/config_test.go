// §5.4 · internal/config · 완료 기준: 모든 option 에 기본값·검증 규칙이 있고, 잘못된 조합이 기동 전에 거부된다.
package config

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDefaultsMatchFirstDesign(t *testing.T) {
	// .docs/operations.md "Manager option" 표의 기본값이다. 인자가 없으면 이 값 그대로 통과해야 한다.
	m, err := ParseManager(nil)
	if err != nil {
		t.Fatalf("기본값만으로 거부됐다: %v", err)
	}
	want := DefaultManager()
	if m.WatchNamespace != "" || m.WatchNames != nil || !m.LeaderElect {
		t.Errorf("감시 범위 기본값이 다르다: %+v", m)
	}
	checks := map[string][2]any{
		"reconcile-interval":                        {m.ReconcileInterval, time.Second},
		"reconcile-fast-interval":                   {m.ReconcileFastInterval, 100 * time.Millisecond},
		"discovery-interval":                        {m.DiscoveryInterval, 3 * time.Second},
		"postgres-timeout":                          {m.PostgresTimeout, 1500 * time.Millisecond},
		"postgres-connect-interval":                 {m.PostgresConnectInterval, 600 * time.Second},
		"monitor-interval":                          {m.MonitorInterval, 10 * time.Second},
		"monitor-prepared-interval":                 {m.MonitorPreparedInterval, time.Second},
		"monitor-fast-interval":                     {m.MonitorFastInterval, 100 * time.Millisecond},
		"bluegreen-metadata-func":                   {m.BlueGreenMetadataFunc, "pg_catalog.get_blue_green_fast_switchover_metadata"},
		"bluegreen-metadata-func-interval":          {m.BlueGreenMetadataFuncInterval, 60 * time.Second},
		"bluegreen-metadata-func-prepared-interval": {m.BlueGreenMetadataFuncPreparedInterval, time.Second},
		"bluegreen-metadata-func-fast-interval":     {m.BlueGreenMetadataFuncFastInterval, 100 * time.Millisecond},
		"rds-api-region":                            {m.RDSAPIRegion, ""},
		"rds-api-interval":                          {m.RDSAPIInterval, 5 * time.Minute},
		"rds-api-timeout":                           {m.RDSAPITimeout, 1500 * time.Millisecond},
		"rds-api-per-second":                        {m.RDSAPIPerSecond, 10},
		"workers":                                   {m.Workers, 4},
		"metrics-bind-address":                      {m.MetricsBindAddress, ":8080"},
		"health-probe-bind-address":                 {m.HealthProbeBindAddress, ":8081"},
		"status-refresh-interval":                   {m.StatusRefreshInterval, 5 * time.Second},
		"log-format":                                {m.LogFormat, LogFormatPlain},
		"log-development":                           {m.LogDevelopment, false},
	}
	for name, c := range checks {
		if c[0] != c[1] {
			t.Errorf("--%s 기본값 = %v, want %v", name, c[0], c[1])
		}
	}
	if !reflect.DeepEqual(m, want) {
		t.Errorf("ParseManager(nil) != DefaultManager()\n got %+v\nwant %+v", m, want)
	}
}

func TestParseOverridesAndWatchNames(t *testing.T) {
	m, err := ParseManager([]string{
		"--watch-namespace=db", "--watch-names= orders , billing", "--watch-names=orders,accounts",
		"--leader-elect=false", "--postgres-timeout=2s", "--rds-api-region=ap-northeast-2",
		"--metrics-bind-address=0", "--log-format=json", "--log-development",
	})
	if err != nil {
		t.Fatal(err)
	}
	// 1차: 쉼표로 나누고 여러 번 지정할 수 있다. 공백 제거·중복 제거·이름순 정렬.
	if m.WatchNamespace != "db" || strings.Join(m.WatchNames, ",") != "accounts,billing,orders" || m.LeaderElect {
		t.Errorf("감시 범위 파싱이 다르다: %+v", m)
	}
	if m.PostgresTimeout != 2*time.Second || m.RDSAPIRegion != "ap-northeast-2" || m.MetricsBindAddress != "0" ||
		m.LogFormat != LogFormatJSON || !m.LogDevelopment {
		t.Errorf("override 가 반영되지 않았다: %+v", m)
	}
	for _, all := range []string{"", "*", " * "} {
		m, err := ParseManager([]string{"--watch-names=" + all})
		if err != nil {
			t.Fatal(err)
		}
		if m.WatchNames != nil {
			t.Errorf("--watch-names=%q 는 전체(nil)여야 한다: %v", all, m.WatchNames)
		}
	}
}

func TestRejectsBeforeStart(t *testing.T) {
	// .docs/operations.md "option 은 기동 전에 검증한다" 의 각 줄이다.
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"duration 0", []string{"--discovery-interval=0"}, "--discovery-interval 는 0보다 커야 한다"},
		{"duration 음수", []string{"--rds-api-timeout=-1s"}, "--rds-api-timeout 는 0보다 커야 한다"},
		{"workers 0", []string{"--workers=0"}, "--workers 는 0보다 커야 한다"},
		{"rds-api-per-second 0", []string{"--rds-api-per-second=0"}, "--rds-api-per-second 는 0보다 커야 한다"},
		{"log-format", []string{"--log-format=text"}, "--log-format 은 plain 또는 json"},
		{"metrics 주소 형식", []string{"--metrics-bind-address=8080"}, "--metrics-bind-address: 0 또는 host:port"},
		{"health 주소 port 범위", []string{"--health-probe-bind-address=:70000"}, "--health-probe-bind-address: port 는 0~65535"},
		{"metadata func 형식", []string{"--bluegreen-metadata-func=get_metadata"}, "--bluegreen-metadata-func 는 schema.identifier"},
		{"metadata func SQL 주입", []string{"--bluegreen-metadata-func=pg_catalog.f(); drop"}, "--bluegreen-metadata-func 는 schema.identifier"},
		{"watch-names 빈 항목", []string{"--watch-names=orders,,billing"}, "--watch-names 항목 \"\""},
		{"watch-names 대문자", []string{"--watch-names=Orders"}, "--watch-names 항목 \"Orders\""},
		{"watch-namespace 형식", []string{"--watch-namespace=my_ns"}, "--watch-namespace \"my_ns\""},
		{"알 수 없는 flag", []string{"--max-workers=8"}, "flag provided but not defined: -max-workers"},
		{"위치 인자", []string{"extra"}, "flag 가 아닌 인자"},
		{"duration 형식", []string{"--postgres-timeout=fast"}, "invalid value"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ParseManager(c.args)
			if err == nil {
				t.Fatalf("거부돼야 하는데 통과했다")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("오류에 %q 가 없다:\n%v", c.want, err)
			}
		})
	}
}

func TestValidateCollectsAllErrors(t *testing.T) {
	_, err := ParseManager([]string{"--workers=0", "--log-format=x", "--rds-api-per-second=-1"})
	if err == nil {
		t.Fatal("거부돼야 한다")
	}
	for _, want := range []string{"--workers", "--log-format", "--rds-api-per-second"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("한 번에 모아 보고해야 하는데 %s 가 빠졌다:\n%v", want, err)
		}
	}
}

func TestRelativeOrderIsNotValidated(t *testing.T) {
	// 1차: fast 가 normal 과 같거나 더 커도 기동 오류가 아니다.
	if _, err := ParseManager([]string{"--reconcile-interval=100ms", "--reconcile-fast-interval=5s"}); err != nil {
		t.Fatalf("상대 순서는 검증하지 않아야 한다: %v", err)
	}
}

func TestBindAddressForms(t *testing.T) {
	for _, ok := range []string{"0", ":8080", "127.0.0.1:8080", "[::1]:8080", "localhost:0"} {
		if err := validateBindAddress(ok); err != nil {
			t.Errorf("%q 는 허용돼야 한다: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "8080", "::1:8080", "localhost", ":abc", ":-1"} {
		if err := validateBindAddress(bad); err == nil {
			t.Errorf("%q 는 거부돼야 한다", bad)
		}
	}
}

func TestAgentArgs(t *testing.T) {
	a, err := ParseAgent(nil)
	if err != nil || a.Init {
		t.Fatalf("인자 없음 = sidecar 여야 한다: %+v, %v", a, err)
	}
	a, err = ParseAgent([]string{"--init"})
	if err != nil || !a.Init {
		t.Fatalf("--init 이 반영돼야 한다: %+v, %v", a, err)
	}
	for _, bad := range [][]string{{"--mode=init"}, {"--config-dir=/etc/pgbouncer"}, {"init"}} {
		if _, err := ParseAgent(bad); err == nil {
			t.Errorf("%v 는 기동 오류여야 한다", bad)
		}
	}
}
