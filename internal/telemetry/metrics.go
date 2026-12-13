// §5.17 · internal/telemetry · 운영 질문에 답하는 메트릭
//
// 메트릭 이름·종류·label 은 dashboard 와 alert 가 의존하는 계약이다. 내부 패키지나 함수가 바뀌어도 함께 바꾸지 않는다.
// 등록소는 호출자가 주입한다. 패키지 전역 등록소를 공유하면 서로 다른 실행 단위와 검증 환경의 시계열이 섞이고
// 중복 등록의 원인을 숨기게 되므로, 같은 등록소에 두 번 등록하면 MustRegister 가 그대로 panic 한다.
//
// histogram 은 반복되는 시간 표본의 분포를, gauge 는 현재 값이나 age 를, counter 는 실제로 일어난 외부 동작의
// 누적 횟수를 나타낸다.
package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// tick 규모(1ms~10s)의 시간 표본을 담는 bucket. 틱 실행 시간과 예약 지연이 같은 규모라 같은 bucket 을 쓴다.
var tickBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// partialDeleter 는 label 일부만 지정한 삭제를 지원하는 vec 이다. CR·구성원·Pod 가 사라지면 관련 시계열도 지운다.
type partialDeleter interface {
	DeletePartialMatch(prometheus.Labels) int
}

// Metrics 는 1차 설계 표의 메트릭 11개를 들고 있다.
type Metrics struct {
	tickDuration    *prometheus.HistogramVec
	tickScheduleLag *prometheus.HistogramVec

	observationAge             *prometheus.GaugeVec
	memberObservationAge       *prometheus.GaugeVec
	targetObservationAge       *prometheus.GaugeVec
	targetMemberObservationAge *prometheus.GaugeVec
	observerCount              *prometheus.GaugeVec

	publish    *prometheus.CounterVec
	transition *prometheus.CounterVec
	rdsCall    *prometheus.CounterVec

	agentAckLag *prometheus.GaugeVec

	// cr label 을 가진 vec 전부. DeleteCR 가 순회한다.
	crVecs []partialDeleter
	// member label 을 가진 vec. DeleteMember 가 순회한다.
	memberVecs []partialDeleter
}

// New 는 메트릭 11개를 주입된 등록소에 등록한다. 같은 등록소에 중복 등록하면 panic 한다.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		tickDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "pgba_tick_duration_seconds",
			Help:    "틱 실행 자체가 오래 걸리는가",
			Buckets: tickBuckets,
		}, []string{"cr"}),
		tickScheduleLag: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "pgba_tick_schedule_lag_seconds",
			Help:    "예약보다 틱이 늦게 시작하는가",
			Buckets: tickBuckets,
		}, []string{"cr"}),

		observationAge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pgba_observation_age_seconds",
			Help: "단일 관측이 계속 갱신되는가",
		}, []string{"cr", "component"}),
		memberObservationAge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pgba_member_observation_age_seconds",
			Help: "구성원 관측이 갱신되는가",
		}, []string{"cr", "component", "member"}),
		targetObservationAge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pgba_target_observation_age_seconds",
			Help: "Blue/Green 대상 관측이 갱신되는가",
		}, []string{"cr", "component"}),
		targetMemberObservationAge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pgba_target_member_observation_age_seconds",
			Help: "대상 구성원 관측이 갱신되는가",
		}, []string{"cr", "component", "member"}),
		observerCount: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pgba_observer_count",
			Help: "계획한 관측 주체와 실행 중 주체가 같은가",
		}, []string{"cr", "kind", "state"}),

		publish: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pgba_publish_total",
			Help: "실제 ConfigMap 게시가 성공하는가",
		}, []string{"cr", "role", "outcome"}),
		transition: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pgba_transition_total",
			Help: "전환이 어떤 경로로 끝나는가",
		}, []string{"cr", "transition", "exit"}),
		rdsCall: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pgba_rds_call_total",
			Help: "RDS 호출이 실패·timeout·제한되는가",
		}, []string{"outcome"}),

		agentAckLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pgba_agent_ack_lag_seconds",
			Help: "어떤 Pod의 Agent 적용이 늦는가",
		}, []string{"cr", "role", "pod"}),
	}

	// rds call 만 cr label 이 없다. 나머지 10개는 CR 수명과 함께 지운다.
	m.crVecs = []partialDeleter{
		m.tickDuration,
		m.tickScheduleLag,
		m.observationAge,
		m.memberObservationAge,
		m.targetObservationAge,
		m.targetMemberObservationAge,
		m.observerCount,
		m.publish,
		m.transition,
		m.agentAckLag,
	}
	m.memberVecs = []partialDeleter{
		m.memberObservationAge,
		m.targetMemberObservationAge,
	}

	reg.MustRegister(
		m.tickDuration,
		m.tickScheduleLag,
		m.observationAge,
		m.memberObservationAge,
		m.targetObservationAge,
		m.targetMemberObservationAge,
		m.observerCount,
		m.publish,
		m.transition,
		m.rdsCall,
		m.agentAckLag,
	)
	return m
}

// TickDuration 은 tick 종료 시각에서 시작 시각을 뺀 실행 시간을 남긴다.
func (m *Metrics) TickDuration(cr string, d time.Duration) {
	m.tickDuration.WithLabelValues(cr).Observe(d.Seconds())
}

// TickScheduleLag 은 실제 시작 시각에서 예약 시작 시각을 뺀 지연을 남긴다. 실행이 느린 것과 CPU 를 늦게 얻은 것을 구분한다.
func (m *Metrics) TickScheduleLag(cr string, d time.Duration) {
	m.tickScheduleLag.WithLabelValues(cr).Observe(d.Seconds())
}

// ObservationAge 는 마지막으로 완료된 단일 관측의 age 다. component ∈ discovery · bg_metadata · rds · kube.
func (m *Metrics) ObservationAge(cr, component string, age time.Duration) {
	m.observationAge.WithLabelValues(cr, component).Set(age.Seconds())
}

// MemberObservationAge 는 구성원 관측의 age 다. component 는 monitor 다.
func (m *Metrics) MemberObservationAge(cr, component, member string, age time.Duration) {
	m.memberObservationAge.WithLabelValues(cr, component, member).Set(age.Seconds())
}

// TargetObservationAge 는 Blue/Green target 관측의 age 다. component 는 discovery 다.
// 실제 target 이 있을 때만 호출한다. 기본 경로에 source 나 target=false label 을 반복해 시계열을 늘리지 않는다.
func (m *Metrics) TargetObservationAge(cr, component string, age time.Duration) {
	m.targetObservationAge.WithLabelValues(cr, component).Set(age.Seconds())
}

// TargetMemberObservationAge 는 target 구성원 관측의 age 다. component 는 monitor 다.
func (m *Metrics) TargetMemberObservationAge(cr, component, member string, age time.Duration) {
	m.targetMemberObservationAge.WithLabelValues(cr, component, member).Set(age.Seconds())
}

// ObserverCount 는 관측 주체 수다. kind ∈ discovery · monitor · bg_metadata, state ∈ desired · running.
func (m *Metrics) ObserverCount(cr, kind, state string, n int) {
	m.observerCount.WithLabelValues(cr, kind, state).Set(float64(n))
}

// Publish 는 실제로 일어난 ConfigMap 게시를 센다. 내용이 같아 쓰기를 생략하면 올리지 않는다.
func (m *Metrics) Publish(cr, role, outcome string) {
	m.publish.WithLabelValues(cr, role, outcome).Inc()
}

// Transition 은 전환이 어떤 종착으로 끝났는지 센다.
func (m *Metrics) Transition(cr, transition, exit string) {
	m.transition.WithLabelValues(cr, transition, exit).Inc()
}

// RDSCall 은 논리 회차가 아니라 pagination 을 포함한 실제 HTTP 왕복마다 한 건을 센다.
func (m *Metrics) RDSCall(outcome string) {
	m.rdsCall.WithLabelValues(outcome).Inc()
}

// AgentAckLag 은 Pod 별 Agent 적용 지연이다. Ack 가 현행 목표와 일치하면 호출자가 0 을 넘긴다.
// 현행 key 게시 시각이나 Kubernetes 관측이 없으면 호출자가 아예 호출하지 않아 시계열이 생기지 않는다.
func (m *Metrics) AgentAckLag(cr, role, pod string, lag time.Duration) {
	m.agentAckLag.WithLabelValues(cr, role, pod).Set(lag.Seconds())
}

// DeleteCR 는 cr label 이 일치하는 모든 시계열을 지운다. 같은 이름의 CR 이라도 UID 가 바뀌면 이전 수명의
// counter 와 age 를 이어받지 않게 한다.
func (m *Metrics) DeleteCR(cr string) {
	labels := prometheus.Labels{"cr": cr}
	for _, v := range m.crVecs {
		v.DeletePartialMatch(labels)
	}
}

// DeleteMember 는 사라진 구성원의 관측 age 시계열을 지운다.
func (m *Metrics) DeleteMember(cr, member string) {
	labels := prometheus.Labels{"cr": cr, "member": member}
	for _, v := range m.memberVecs {
		v.DeletePartialMatch(labels)
	}
}

// DeletePod 는 회수된 Pod 의 Ack 지연 시계열을 지운다.
func (m *Metrics) DeletePod(cr, role, pod string) {
	m.agentAckLag.DeletePartialMatch(prometheus.Labels{"cr": cr, "role": role, "pod": pod})
}
