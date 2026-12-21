// §5.4 · Manager option 과 Agent 인자의 테스트

package config

import (
	"errors"
	"flag"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseManagerDefaults(t *testing.T) {
	// option 표의 기본값을 글자로 적는다. DefaultManager() 를 기대값으로 쓰면 기본값이 바뀌어도 통과한다.
	want := Manager{
		WatchNamespace: "",
		WatchNames:     nil,
		LeaderElect:    true,

		ReconcileInterval:       time.Second,
		ReconcileFastInterval:   100 * time.Millisecond,
		DiscoveryInterval:       3 * time.Second,
		PostgresTimeout:         1500 * time.Millisecond,
		PostgresConnectInterval: 10 * time.Minute,
		MonitorInterval:         10 * time.Second,
		MonitorPreparedInterval: time.Second,
		MonitorFastInterval:     100 * time.Millisecond,

		BlueGreenMetadataFunc:                 "pg_catalog.get_blue_green_fast_switchover_metadata",
		BlueGreenMetadataFuncInterval:         time.Minute,
		BlueGreenMetadataFuncPreparedInterval: time.Second,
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
	got, err := ParseManager(nil)
	if err != nil {
		t.Fatalf("인자 없는 파싱: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("인자 없는 파싱이 기본값과 다르다:\n got %+v\nwant %+v", got, want)
	}
	if err := DefaultManager().Validate(); err != nil {
		t.Errorf("기본값이 Validate 를 통과하지 못한다: %v", err)
	}
}

func TestParseManagerFlagsOverrideDefaults(t *testing.T) {
	got, err := ParseManager([]string{
		"--monitor-fast-interval=50ms",
		"--workers=8",
		"--log-format=json",
		"--leader-elect=false",
	})
	if err != nil {
		t.Fatalf("파싱: %v", err)
	}
	if got.MonitorFastInterval != 50*time.Millisecond {
		t.Errorf("monitor-fast-interval = %s", got.MonitorFastInterval)
	}
	if got.Workers != 8 {
		t.Errorf("workers = %d", got.Workers)
	}
	if got.LogFormat != LogFormatJSON {
		t.Errorf("log-format = %q", got.LogFormat)
	}
	if got.LeaderElect {
		t.Error("leader-elect=false 가 반영되지 않았다")
	}
	want := DefaultManager()
	want.MonitorFastInterval = 50 * time.Millisecond
	want.Workers = 8
	want.LogFormat = LogFormatJSON
	want.LeaderElect = false
	if !reflect.DeepEqual(got, want) {
		t.Errorf("덮지 않은 값이 기본값과 다르다:\n got %+v\nwant %+v", got, want)
	}
}

func TestWatchNamesShapes(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want []string
	}{
		{"없음", nil, nil},
		{"전체 별표", []string{"--watch-names=*"}, nil},
		{"공백·중복·정렬", []string{"--watch-names= b , a , b "}, []string{"a", "b"}},
		{"여러 번 합치기", []string{"--watch-names=b", "--watch-names=a,b"}, []string{"a", "b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseManager(tc.args)
			if err != nil {
				t.Fatalf("파싱: %v", err)
			}
			if !reflect.DeepEqual(got.WatchNames, tc.want) {
				t.Errorf("WatchNames = %#v, want %#v", got.WatchNames, tc.want)
			}
		})
	}

	for _, args := range [][]string{
		{"--watch-names=a,*"},
		{"--watch-names=*", "--watch-names=a"},
		{"--watch-names=a", "--watch-names=*"},
		{"--watch-names=a,,b"},
		{"--watch-names=Shop"},
	} {
		if _, err := ParseManager(args); err == nil {
			t.Errorf("%v 가 통과했다", args)
		}
	}
}

func TestParseManagerCollectsViolations(t *testing.T) {
	got, err := ParseManager([]string{"--workers=0", "--log-format=text", "--monitor-interval=0"})
	if err == nil {
		t.Fatal("위반 셋이 통과했다")
	}
	for _, want := range []string{"--workers", "--log-format", "--monitor-interval"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("위반 목록에 %q 가 없다: %v", want, err)
		}
	}
	if !reflect.DeepEqual(got, Manager{}) {
		t.Errorf("실패했는데 빈 struct 가 아니다: %+v", got)
	}
}

func TestParseManagerRejectsUnknownPositionalAndBadDuration(t *testing.T) {
	cases := [][]string{
		{"--max-workers=2"},
		{"extra"},
		{"--monitor-interval=5"},
	}
	for _, args := range cases {
		if _, err := ParseManager(args); err == nil {
			t.Errorf("%v 가 통과했다", args)
		}
	}
}

func TestHelpIsNotFailure(t *testing.T) {
	for _, arg := range []string{"--help", "-h"} {
		if _, err := ParseManager([]string{arg}); !errors.Is(err, flag.ErrHelp) {
			t.Errorf("ParseManager(%q) error = %v, want flag.ErrHelp", arg, err)
		}
		if _, err := ParseAgent([]string{arg}); !errors.Is(err, flag.ErrHelp) {
			t.Errorf("ParseAgent(%q) error = %v, want flag.ErrHelp", arg, err)
		}
	}
}

func TestBindAddressValidation(t *testing.T) {
	cases := []struct {
		addr string
		ok   bool
	}{
		{"0", true},
		{":8080", true},
		{"127.0.0.1:8080", true},
		{"[::1]:8080", true},
		{"8080", false},
		{"::1:8080", false},
		{"", false},
		{":99999", false},
		{":http", false},
	}
	for _, tc := range cases {
		m := DefaultManager()
		m.MetricsBindAddress = tc.addr
		err := m.Validate()
		if tc.ok && err != nil {
			t.Errorf("%q 는 통과해야 하는데 거부됐다: %v", tc.addr, err)
		}
		if !tc.ok && (err == nil || !strings.Contains(err.Error(), "--metrics-bind-address")) {
			t.Errorf("%q 는 거부해야 하는데 통과했다: %v", tc.addr, err)
		}
	}
}

func TestWatchNamespaceAndMetadataFuncValidation(t *testing.T) {
	for _, ns := range []string{"db", "team-a"} {
		m := DefaultManager()
		m.WatchNamespace = ns
		if err := m.Validate(); err != nil {
			t.Errorf("namespace %q 가 거부됐다: %v", ns, err)
		}
	}
	for _, ns := range []string{"Db", "db_1", "a.b"} {
		m := DefaultManager()
		m.WatchNamespace = ns
		if err := m.Validate(); err == nil {
			t.Errorf("namespace %q 가 통과했다", ns)
		}
	}
	for _, fn := range []string{"pg_catalog.get_blue_green_fast_switchover_metadata", "public.f"} {
		m := DefaultManager()
		m.BlueGreenMetadataFunc = fn
		if err := m.Validate(); err != nil {
			t.Errorf("함수 %q 가 거부됐다: %v", fn, err)
		}
	}
	for _, fn := range []string{"getmeta", "a.b.c", "f()", "1s.f"} {
		m := DefaultManager()
		m.BlueGreenMetadataFunc = fn
		if err := m.Validate(); err == nil {
			t.Errorf("함수 %q 가 통과했다", fn)
		}
	}
}

func TestParseAgent(t *testing.T) {
	got, err := ParseAgent(nil)
	if err != nil || got.Init {
		t.Fatalf("인자 없음 = %+v, err=%v", got, err)
	}
	got, err = ParseAgent([]string{"--init"})
	if err != nil || !got.Init {
		t.Fatalf("--init = %+v, err=%v", got, err)
	}
	for _, args := range [][]string{
		{"--mode=init"},
		{"--ini-path=/x"},
		{"extra"},
	} {
		if _, err := ParseAgent(args); err == nil {
			t.Errorf("%v 가 통과했다", args)
		}
	}
}
