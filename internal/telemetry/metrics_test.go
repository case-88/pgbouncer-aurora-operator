// §5.17 · internal/telemetry · 완료 기준: 표의 이름·종류·label 이 그대로 나오고, 사라진 좌표의 시계열이 남지 않는다.
//
// 검증은 주입한 등록소의 Gather 결과만 본다. testutil 은 go.mod 에 없는 모듈을 끌어오므로 쓰지 않는다.
package telemetry

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// recordAll 은 한 CR 좌표로 11개 metric 을 모두 한 번씩 기록한다. 기록이 없는 family 는 Gather 에 나오지 않는다.
func recordAll(m *Metrics, cr string) {
	m.TickDuration(cr, 40*time.Millisecond)
	m.TickScheduleLag(cr, 5*time.Millisecond)
	m.ObservationAge(cr, "discovery", 1500*time.Millisecond)
	m.MemberObservationAge(cr, "monitor", "writer-1", 2*time.Second)
	m.TargetObservationAge(cr, "discovery", 3*time.Second)
	m.TargetMemberObservationAge(cr, "monitor", "writer-2", 4*time.Second)
	m.ObserverCount(cr, "monitor", "running", 3)
	m.Publish(cr, "writer", "ok")
	m.Transition(cr, "switchover", "completed")
	m.RDSCall("ok")
	m.AgentAckLag(cr, "writer", "pgbouncer-0", 250*time.Millisecond)
}

func gather(t *testing.T, reg *prometheus.Registry) map[string]*dto.MetricFamily {
	t.Helper()
	got, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	families := make(map[string]*dto.MetricFamily, len(got))
	for _, f := range got {
		families[f.GetName()] = f
	}
	return families
}

// labelKey 는 시계열 좌표를 노출 형식과 같은 문자열로 만든다. Gather 는 label 을 이름순으로 정렬해 준다.
func labelKey(m *dto.Metric) string {
	pairs := make([]string, 0, len(m.GetLabel()))
	for _, l := range m.GetLabel() {
		pairs = append(pairs, fmt.Sprintf("%s=%q", l.GetName(), l.GetValue()))
	}
	return "{" + strings.Join(pairs, ",") + "}"
}

// series 는 gauge·counter family 를 좌표→값으로 펼친다. 기록이 없으면 빈 map 이다.
func series(t *testing.T, reg *prometheus.Registry, name string) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	f := gather(t, reg)[name]
	if f == nil {
		return out
	}
	for _, metric := range f.GetMetric() {
		switch f.GetType() {
		case dto.MetricType_GAUGE:
			out[labelKey(metric)] = metric.GetGauge().GetValue()
		case dto.MetricType_COUNTER:
			out[labelKey(metric)] = metric.GetCounter().GetValue()
		case dto.MetricType_HISTOGRAM:
			out[labelKey(metric)] = float64(metric.GetHistogram().GetSampleCount())
		default:
			t.Fatalf("%s 종류 %s 는 값 비교 대상이 아니다", name, f.GetType())
		}
	}
	return out
}

func wantSeries(t *testing.T, reg *prometheus.Registry, name string, want map[string]float64) {
	t.Helper()
	got := series(t, reg, name)
	if len(got) != len(want) {
		t.Errorf("%s 시계열 수 = %d, want %d\n got=%v\nwant=%v", name, len(got), len(want), got, want)
	}
	for key, value := range want {
		actual, ok := got[key]
		if !ok {
			t.Errorf("%s%s 가 없다 (got=%v)", name, key, got)
			continue
		}
		if actual != value {
			t.Errorf("%s%s = %v, want %v", name, key, actual, value)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("%s%s 는 없어야 하는 시계열이다", name, key)
		}
	}
}

// 1차 설계 표의 이름·종류·label 조합이 dashboard 와 alert 의 계약이다.
func TestNewRegistersDocumentedFamilies(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	recordAll(m, "alpha")

	want := []struct {
		name   string
		typ    dto.MetricType
		help   string
		labels []string
	}{
		{"pgba_tick_duration_seconds", dto.MetricType_HISTOGRAM, "틱 실행 자체가 오래 걸리는가", []string{"cr"}},
		{"pgba_tick_schedule_lag_seconds", dto.MetricType_HISTOGRAM, "예약보다 틱이 늦게 시작하는가", []string{"cr"}},
		{"pgba_observation_age_seconds", dto.MetricType_GAUGE, "단일 관측이 계속 갱신되는가", []string{"component", "cr"}},
		{"pgba_member_observation_age_seconds", dto.MetricType_GAUGE, "구성원 관측이 갱신되는가", []string{"component", "cr", "member"}},
		{"pgba_target_observation_age_seconds", dto.MetricType_GAUGE, "Blue/Green 대상 관측이 갱신되는가", []string{"component", "cr"}},
		{"pgba_target_member_observation_age_seconds", dto.MetricType_GAUGE, "대상 구성원 관측이 갱신되는가", []string{"component", "cr", "member"}},
		{"pgba_observer_count", dto.MetricType_GAUGE, "계획한 관측 주체와 실행 중 주체가 같은가", []string{"cr", "kind", "state"}},
		{"pgba_publish_total", dto.MetricType_COUNTER, "실제 ConfigMap 게시가 성공하는가", []string{"cr", "outcome", "role"}},
		{"pgba_transition_total", dto.MetricType_COUNTER, "전환이 어떤 경로로 끝나는가", []string{"cr", "exit", "transition"}},
		{"pgba_rds_call_total", dto.MetricType_COUNTER, "RDS 호출이 실패·timeout·제한되는가", []string{"outcome"}},
		{"pgba_agent_ack_lag_seconds", dto.MetricType_GAUGE, "어떤 Pod의 Agent 적용이 늦는가", []string{"cr", "pod", "role"}},
	}

	families := gather(t, reg)
	if len(families) != len(want) {
		names := make([]string, 0, len(families))
		for name := range families {
			names = append(names, name)
		}
		sort.Strings(names)
		t.Fatalf("family 수 = %d, want %d (%v)", len(families), len(want), names)
	}
	for _, w := range want {
		f, ok := families[w.name]
		if !ok {
			t.Fatalf("%s 가 등록소에 없다", w.name)
		}
		if f.GetType() != w.typ {
			t.Errorf("%s 종류 = %s, want %s", w.name, f.GetType(), w.typ)
		}
		if f.GetHelp() != w.help {
			t.Errorf("%s help = %q, want %q", w.name, f.GetHelp(), w.help)
		}
		names := make([]string, 0, len(f.GetMetric()[0].GetLabel()))
		for _, l := range f.GetMetric()[0].GetLabel() {
			names = append(names, l.GetName())
		}
		if strings.Join(names, ",") != strings.Join(w.labels, ",") {
			t.Errorf("%s label = %v, want %v", w.name, names, w.labels)
		}
	}
}

// 같은 등록소에 두 번 등록하면 중복 등록의 원인을 숨기지 않고 panic 한다.
func TestNewPanicsOnDuplicateRegistration(t *testing.T) {
	reg := prometheus.NewRegistry()
	New(reg)
	defer func() {
		if recover() == nil {
			t.Fatal("중복 등록인데 panic 하지 않았다")
		}
	}()
	New(reg)
}

// 전역 등록소를 쓰지 않으므로 서로 다른 실행 단위의 시계열이 섞이지 않는다.
func TestNewDoesNotUseGlobalRegistry(t *testing.T) {
	first := prometheus.NewRegistry()
	second := prometheus.NewRegistry()
	m1 := New(first)
	New(second)

	m1.Publish("alpha", "writer", "ok")
	wantSeries(t, first, "pgba_publish_total", map[string]float64{
		`{cr="alpha",outcome="ok",role="writer"}`: 1,
	})
	if got := len(gather(t, second)); got != 0 {
		t.Fatalf("둘째 등록소 family = %d, want 0", got)
	}
}

// gauge 와 counter 의 좌표와 값이 그대로 노출된다.
func TestGaugeAndCounterValues(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)

	m.ObservationAge("alpha", "rds", 1500*time.Millisecond)
	m.ObservationAge("alpha", "kube", 2*time.Second)
	m.MemberObservationAge("alpha", "monitor", "writer-1", 2*time.Second)
	m.TargetObservationAge("alpha", "discovery", 3*time.Second)
	m.TargetMemberObservationAge("alpha", "monitor", "writer-2", 4500*time.Millisecond)
	m.ObserverCount("alpha", "discovery", "desired", 1)
	m.ObserverCount("alpha", "discovery", "running", 0)
	m.AgentAckLag("alpha", "reader", "pgbouncer-1", 250*time.Millisecond)
	m.Publish("alpha", "writer", "ok")
	m.Publish("alpha", "writer", "ok")
	m.Publish("alpha", "reader", "conflict")
	m.Transition("alpha", "switchover", "completed")
	m.RDSCall("throttled")
	m.RDSCall("ok")
	m.RDSCall("ok")

	wantSeries(t, reg, "pgba_observation_age_seconds", map[string]float64{
		`{component="rds",cr="alpha"}`:  1.5,
		`{component="kube",cr="alpha"}`: 2,
	})
	wantSeries(t, reg, "pgba_member_observation_age_seconds", map[string]float64{
		`{component="monitor",cr="alpha",member="writer-1"}`: 2,
	})
	wantSeries(t, reg, "pgba_target_observation_age_seconds", map[string]float64{
		`{component="discovery",cr="alpha"}`: 3,
	})
	wantSeries(t, reg, "pgba_target_member_observation_age_seconds", map[string]float64{
		`{component="monitor",cr="alpha",member="writer-2"}`: 4.5,
	})
	wantSeries(t, reg, "pgba_observer_count", map[string]float64{
		`{cr="alpha",kind="discovery",state="desired"}`: 1,
		`{cr="alpha",kind="discovery",state="running"}`: 0,
	})
	wantSeries(t, reg, "pgba_agent_ack_lag_seconds", map[string]float64{
		`{cr="alpha",pod="pgbouncer-1",role="reader"}`: 0.25,
	})
	wantSeries(t, reg, "pgba_publish_total", map[string]float64{
		`{cr="alpha",outcome="ok",role="writer"}`:       2,
		`{cr="alpha",outcome="conflict",role="reader"}`: 1,
	})
	wantSeries(t, reg, "pgba_transition_total", map[string]float64{
		`{cr="alpha",exit="completed",transition="switchover"}`: 1,
	})
	// RDS counter 에는 cr label 이 없다. pagination 을 포함한 실제 왕복마다 한 건이다.
	wantSeries(t, reg, "pgba_rds_call_total", map[string]float64{
		`{outcome="ok"}`:        2,
		`{outcome="throttled"}`: 1,
	})
}

// 관측 age family 의 component 어휘는 닫혀 있고, 좌표마다 독립 시계열이다.
func TestObservationAgeComponentVocabulary(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)

	for i, component := range []string{"discovery", "bg_metadata", "rds", "kube"} {
		m.ObservationAge("alpha", component, time.Duration(i+1)*time.Second)
	}
	m.MemberObservationAge("alpha", "monitor", "writer-1", 5*time.Second)
	m.TargetObservationAge("alpha", "discovery", 6*time.Second)
	m.TargetMemberObservationAge("alpha", "monitor", "writer-1", 7*time.Second)

	wantSeries(t, reg, "pgba_observation_age_seconds", map[string]float64{
		`{component="discovery",cr="alpha"}`:   1,
		`{component="bg_metadata",cr="alpha"}`: 2,
		`{component="rds",cr="alpha"}`:         3,
		`{component="kube",cr="alpha"}`:        4,
	})
	// source 관측은 기본 family 에만 있고 target family 는 실제 target 이 있을 때만 생긴다.
	wantSeries(t, reg, "pgba_target_observation_age_seconds", map[string]float64{
		`{component="discovery",cr="alpha"}`: 6,
	})
	wantSeries(t, reg, "pgba_member_observation_age_seconds", map[string]float64{
		`{component="monitor",cr="alpha",member="writer-1"}`: 5,
	})
	wantSeries(t, reg, "pgba_target_member_observation_age_seconds", map[string]float64{
		`{component="monitor",cr="alpha",member="writer-1"}`: 7,
	})
}

// 관측 age 는 갱신될 때마다 마지막 값으로 덮인다.
func TestObservationAgeIsOverwritten(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)

	m.ObservationAge("alpha", "discovery", 9*time.Second)
	m.ObservationAge("alpha", "discovery", 100*time.Millisecond)

	wantSeries(t, reg, "pgba_observation_age_seconds", map[string]float64{
		`{component="discovery",cr="alpha"}`: 0.1,
	})
}

// 틱 실행 시간과 예약 지연은 반복 표본이므로 histogram 으로 따로 쌓인다.
func TestHistogramCounts(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)

	m.TickDuration("alpha", 5*time.Millisecond)
	m.TickDuration("alpha", 40*time.Millisecond)
	m.TickDuration("alpha", 3*time.Second)
	m.TickScheduleLag("alpha", 2*time.Millisecond)
	m.TickDuration("beta", 1*time.Millisecond)

	families := gather(t, reg)
	dur := families["pgba_tick_duration_seconds"]
	if dur == nil {
		t.Fatal("pgba_tick_duration_seconds 가 없다")
	}
	var alpha *dto.Histogram
	for _, metric := range dur.GetMetric() {
		if labelKey(metric) == `{cr="alpha"}` {
			alpha = metric.GetHistogram()
		}
	}
	if alpha == nil {
		t.Fatalf("cr=alpha 시계열이 없다 (%v)", series(t, reg, "pgba_tick_duration_seconds"))
	}
	if alpha.GetSampleCount() != 3 {
		t.Errorf("tick duration count = %d, want 3", alpha.GetSampleCount())
	}
	if got := alpha.GetSampleSum(); got != 3.045 {
		t.Errorf("tick duration sum = %v, want 3.045", got)
	}

	// bucket 이 tick 규모(1ms~10s)를 덮어 가장 작은 표본과 가장 큰 표본 모두 유한 bucket 에 들어간다.
	cumulative := map[float64]uint64{}
	for _, b := range alpha.GetBucket() {
		cumulative[b.GetUpperBound()] = b.GetCumulativeCount()
	}
	if got := cumulative[0.001]; got != 0 {
		t.Errorf("1ms bucket 누적 = %d, want 0", got)
	}
	if got := cumulative[0.005]; got != 1 {
		t.Errorf("5ms bucket 누적 = %d, want 1", got)
	}
	if got := cumulative[0.05]; got != 2 {
		t.Errorf("50ms bucket 누적 = %d, want 2", got)
	}
	if got := cumulative[10]; got != 3 {
		t.Errorf("10s bucket 누적 = %d, want 3", got)
	}

	// 실행 시간과 예약 지연은 합치지 않는다.
	wantSeries(t, reg, "pgba_tick_duration_seconds", map[string]float64{
		`{cr="alpha"}`: 3,
		`{cr="beta"}`:  1,
	})
	wantSeries(t, reg, "pgba_tick_schedule_lag_seconds", map[string]float64{
		`{cr="alpha"}`: 1,
	})
}

// CR 이 사라지면 cr label 이 일치하는 모든 시계열을 지우고, 다른 CR 은 그대로 둔다.
func TestDeleteCR(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	recordAll(m, "alpha")
	recordAll(m, "beta")

	m.DeleteCR("alpha")

	// cr label 을 가진 vec 은 10개다. rds call 만 CR 좌표가 없다.
	if len(m.crVecs) != 10 {
		t.Fatalf("cr label vec 수 = %d, want 10", len(m.crVecs))
	}
	crFamilies := []string{
		"pgba_tick_duration_seconds",
		"pgba_tick_schedule_lag_seconds",
		"pgba_observation_age_seconds",
		"pgba_member_observation_age_seconds",
		"pgba_target_observation_age_seconds",
		"pgba_target_member_observation_age_seconds",
		"pgba_observer_count",
		"pgba_publish_total",
		"pgba_transition_total",
		"pgba_agent_ack_lag_seconds",
	}
	for _, name := range crFamilies {
		got := series(t, reg, name)
		if len(got) != 1 {
			t.Errorf("%s 시계열 = %d, want 1 (beta 만 남아야 한다): %v", name, len(got), got)
		}
		for key := range got {
			if strings.Contains(key, `cr="alpha"`) {
				t.Errorf("%s%s 에 지워진 cr=alpha 시계열이 남았다", name, key)
			}
			if !strings.Contains(key, `cr="beta"`) {
				t.Errorf("%s%s 는 cr=beta 가 아니다", name, key)
			}
		}
	}

	// cr label 이 없는 RDS counter 는 CR 수명과 무관하다.
	wantSeries(t, reg, "pgba_rds_call_total", map[string]float64{`{outcome="ok"}`: 2})

	// 같은 이름의 CR 이 UID 만 바꿔 다시 나타나도 옛 counter 를 이어받지 않는다.
	m.Publish("alpha", "writer", "ok")
	wantSeries(t, reg, "pgba_publish_total", map[string]float64{
		`{cr="alpha",outcome="ok",role="writer"}`: 1,
		`{cr="beta",outcome="ok",role="writer"}`:  1,
	})
}

// 구성원이 사라지면 두 member gauge 의 해당 시계열만 지운다.
func TestDeleteMember(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	if len(m.memberVecs) != 2 {
		t.Fatalf("member label vec 수 = %d, want 2", len(m.memberVecs))
	}
	m.MemberObservationAge("alpha", "monitor", "writer-1", time.Second)
	m.MemberObservationAge("alpha", "monitor", "reader-1", time.Second)
	m.MemberObservationAge("beta", "monitor", "writer-1", time.Second)
	m.TargetMemberObservationAge("alpha", "monitor", "writer-1", time.Second)
	m.TargetMemberObservationAge("alpha", "monitor", "reader-1", time.Second)
	m.ObserverCount("alpha", "monitor", "running", 2)

	m.DeleteMember("alpha", "writer-1")

	wantSeries(t, reg, "pgba_member_observation_age_seconds", map[string]float64{
		`{component="monitor",cr="alpha",member="reader-1"}`: 1,
		`{component="monitor",cr="beta",member="writer-1"}`:  1,
	})
	wantSeries(t, reg, "pgba_target_member_observation_age_seconds", map[string]float64{
		`{component="monitor",cr="alpha",member="reader-1"}`: 1,
	})
	// member label 이 없는 시계열은 건드리지 않는다.
	wantSeries(t, reg, "pgba_observer_count", map[string]float64{
		`{cr="alpha",kind="monitor",state="running"}`: 2,
	})
}

// Pod 가 회수되면 그 Pod 의 Ack 지연 시계열만 지운다.
func TestDeletePod(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	m.AgentAckLag("alpha", "writer", "pgbouncer-0", time.Second)
	m.AgentAckLag("alpha", "writer", "pgbouncer-1", time.Second)
	m.AgentAckLag("alpha", "reader", "pgbouncer-0", time.Second)
	m.AgentAckLag("beta", "writer", "pgbouncer-0", time.Second)

	m.DeletePod("alpha", "writer", "pgbouncer-0")

	wantSeries(t, reg, "pgba_agent_ack_lag_seconds", map[string]float64{
		`{cr="alpha",pod="pgbouncer-1",role="writer"}`: 1,
		`{cr="alpha",pod="pgbouncer-0",role="reader"}`: 1,
		`{cr="beta",pod="pgbouncer-0",role="writer"}`:  1,
	})
}

// Ack 가 현행 목표와 일치하면 0 으로 기록한다. 0 은 시계열 없음과 다르다.
func TestAgentAckLagZeroIsRecorded(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	m.AgentAckLag("alpha", "writer", "pgbouncer-0", 0)

	wantSeries(t, reg, "pgba_agent_ack_lag_seconds", map[string]float64{
		`{cr="alpha",pod="pgbouncer-0",role="writer"}`: 0,
	})
}

// 지울 시계열이 없어도 삭제는 안전하다.
func TestDeleteUnknownCoordinatesIsNoop(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	recordAll(m, "alpha")

	m.DeleteCR("missing")
	m.DeleteMember("alpha", "missing")
	m.DeletePod("alpha", "writer", "missing")

	if got := len(gather(t, reg)); got != 11 {
		t.Fatalf("family = %d, want 11", got)
	}
	wantSeries(t, reg, "pgba_member_observation_age_seconds", map[string]float64{
		`{component="monitor",cr="alpha",member="writer-1"}`: 2,
	})
	wantSeries(t, reg, "pgba_agent_ack_lag_seconds", map[string]float64{
		`{cr="alpha",pod="pgbouncer-0",role="writer"}`: 0.25,
	})
}

// 여러 tick 이 같은 Metrics 를 동시에 쓴다.
func TestConcurrentRecording(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)

	const workers, rounds = 8, 50
	done := make(chan struct{}, workers)
	for w := range workers {
		go func(w int) {
			defer func() { done <- struct{}{} }()
			cr := fmt.Sprintf("cr-%d", w%2)
			for range rounds {
				m.TickDuration(cr, 10*time.Millisecond)
				m.ObservationAge(cr, "discovery", time.Second)
				m.Publish(cr, "writer", "ok")
				m.RDSCall("ok")
			}
		}(w)
	}
	for range workers {
		<-done
	}

	wantSeries(t, reg, "pgba_publish_total", map[string]float64{
		`{cr="cr-0",outcome="ok",role="writer"}`: workers / 2 * rounds,
		`{cr="cr-1",outcome="ok",role="writer"}`: workers / 2 * rounds,
	})
	wantSeries(t, reg, "pgba_rds_call_total", map[string]float64{
		`{outcome="ok"}`: workers * rounds,
	})
	wantSeries(t, reg, "pgba_tick_duration_seconds", map[string]float64{
		`{cr="cr-0"}`: workers / 2 * rounds,
		`{cr="cr-1"}`: workers / 2 * rounds,
	})
}
