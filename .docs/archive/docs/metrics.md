# metrics — 메트릭

**이 문서가 답하는 질문**: 어떤 운영 질문을 무슨 metric과 label로 답하는가.

장르: 규범 · 수명: metric 계약이 바뀔 때

대응: `internal/metrics/metrics.go`

로그 event와 공통 어휘는 [logging.md](logging.md)가 갖는다. metric 이름·종류·label은 **B-0b부터 안정적인 운영 계약**이다 ([ADR 0024](decisions/0024-telemetry-is-an-operational-contract.md)).

---

## registry를 주입한다

controller-runtime의 `metrics.Registry`를 package global로 직접 잡지 않는다. 생성자가 `prometheus.Registerer`를 받고 B-0d manager가 controller-runtime registry를 넘긴다. 테스트는 매번 새 registry를 쓴다.

```go
type ObserverKind string

const (
    ObserverDiscovery  ObserverKind = "discovery"
    ObserverMonitor    ObserverKind = "monitor"
    ObserverBGMetadata ObserverKind = "bg_metadata"
    ObserverDNS        ObserverKind = "dns"
)

type ObserverState string

const (
    ObserverDesired ObserverState = "desired"
    ObserverRunning ObserverState = "running"
)

type TransitionExit string

const (
    TransitionNormal   TransitionExit = "normal"
    TransitionTimeout  TransitionExit = "timeout"
    TransitionFailed   TransitionExit = "failed"
    TransitionCanceled TransitionExit = "canceled"
)

type Metrics struct {
    tickDuration               *prometheus.HistogramVec
    tickScheduleLag            *prometheus.HistogramVec
    observationAge             *prometheus.GaugeVec
    memberObservationAge       *prometheus.GaugeVec
    targetObservationAge       *prometheus.GaugeVec
    targetMemberObservationAge *prometheus.GaugeVec
    observerCount              *prometheus.GaugeVec
    publishTotal               *prometheus.CounterVec
    transitionTotal            *prometheus.CounterVec
    rdsCallTotal               *prometheus.CounterVec
    agentAckLag                *prometheus.GaugeVec
}

func New(reg prometheus.Registerer) (*Metrics, error)

func (m *Metrics) ObserveTickDuration(cr string, d time.Duration)
func (m *Metrics) ObserveTickScheduleLag(cr string, d time.Duration)

func (m *Metrics) SetObservationAge(cr string, component logging.Component, age time.Duration)
func (m *Metrics) SetMemberObservationAge(cr string, component logging.Component, member string, age time.Duration)
func (m *Metrics) SetTargetObservationAge(cr string, component logging.Component, age time.Duration)
func (m *Metrics) SetTargetMemberObservationAge(cr string, component logging.Component, member string, age time.Duration)
func (m *Metrics) DeleteMemberObservation(cr string, component logging.Component, member string)
func (m *Metrics) DeleteTargetMemberObservation(cr string, component logging.Component, member string)

func (m *Metrics) SetObserverCount(cr string, kind ObserverKind, state ObserverState, count int)
func (m *Metrics) IncPublish(cr, role string, outcome logging.Outcome)
func (m *Metrics) IncTransition(cr, transition string, exit TransitionExit)
func (m *Metrics) IncRDSCall(outcome logging.Outcome)
func (m *Metrics) SetAgentAckLag(cr, role, pod string, lag time.Duration)

func (m *Metrics) DeletePod(cr, role, pod string)
func (m *Metrics) DeleteCR(cr string)
```

`Metrics`는 concrete value이고 collector를 export하지 않는다. label 순서·허용 vocabulary·series 삭제를 각 call site에 반복하지 않기 위해서다. `New`는 중복 등록을 panic으로 숨기지 않고 error로 돌려준다.

B-0b는 정의와 API만 낸다. 실제 기록은 각 계층이 생기는 배치가 붙인다.

---

## metric 목록

| 이름 | 종류 | label | 무엇을 답하나 |
|---|---|---|---|
| `pgba_tick_duration_seconds` | histogram | `cr` | tick 자체가 무거운가 |
| `pgba_tick_schedule_lag_seconds` | histogram | `cr` | 예약한 시각보다 늦게 시작했나 |
| `pgba_observation_age_seconds` | gauge | `cr` `component` | 정상 singleton 관측이 갱신되는가 |
| `pgba_member_observation_age_seconds` | gauge | `cr` `component` `member` | 정상 member 관측이 갱신되는가 |
| `pgba_target_observation_age_seconds` | gauge | `cr` `component` | B/G target singleton 관측이 갱신되는가 |
| `pgba_target_member_observation_age_seconds` | gauge | `cr` `component` `member` | B/G target member 관측이 갱신되는가 |
| `pgba_observer_count` | gauge | `cr` `kind` `state` | 계획한 observer와 실행 중 observer가 같은가 |
| `pgba_publish_total` | counter | `cr` `role` `outcome` | 실제 ConfigMap write가 성공하는가 |
| `pgba_transition_total` | counter | `cr` `transition` `exit` | 전환이 어떤 길로 끝나는가 |
| `pgba_rds_call_total` | counter | `outcome` | 실제 RDS HTTP 요청이 실패·throttle되는가 |
| `pgba_agent_ack_lag_seconds` | gauge | `cr` `role` `pod` | 어느 Pod의 agent가 게시를 못 따라오는가 |

---

## tick은 duration과 schedule lag를 나눈다

```text
tick duration     tick 실행 종료 - tick 실행 시작
schedule lag      실제 tick 시작 - 예약한 tick 시작
```

100ms 뒤로 예약한 tick이 850ms 뒤 시작했다면 interval은 850ms지만 schedule lag는 750ms다. `Decision.NextTick`은 fast/stable 외에도 reclaim deadline으로 달라지므로 실제 interval만으로는 지연을 판정할 수 없다.

둘은 반복 표본이 많으므로 histogram을 쓴다. 별도 bucket 설정을 만들지 않고 `prometheus.DefBuckets`를 쓴다. transition은 드문 사건이라 histogram을 쓰지 않는다.

---

## 관측의 정상/source는 숨긴다

외부 metric에 `source`, `lane=source`, `target=false`를 반복하지 않는다. 정상 관측은 기본 family, B/G target이 실제로 존재할 때만 target family를 쓴다.

```text
정상 discovery  pgba_observation_age_seconds{component="discovery"}
정상 probe      pgba_member_observation_age_seconds{component="monitor",member="db-3"}
B/G target      pgba_target_observation_age_seconds{component="discovery"}
B/G target probe pgba_target_member_observation_age_seconds{component="monitor",member="db-green-1"}
```

관측 component는 `discovery`·`monitor`·`bg_metadata`·`dns`·`rds`·`kube` subset만 쓴다. target family는 `discovery`와 `monitor`만 쓴다.

age는 마지막으로 완료된 결과의 `ObservedAt`부터 잰다. 실패·timeout도 [I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)의 관측 결과이므로 worker가 계속 결과를 내면 age는 갱신된다. 미관측이거나 cache 항목이 삭제되면 series도 삭제한다.

---

## observer는 desired와 running을 함께 낸다

`worker_count`라고 부르지 않는다. resolve loop는 계획에 속하지만 worker가 아니고, 중앙 RDS worker는 진짜 worker지만 per-CR이 아니다.

```text
pgba_observer_count{cr="db/prod",kind="monitor",state="desired"} 6
pgba_observer_count{cr="db/prod",kind="monitor",state="running"} 5
```

per-CR `ObservationPlan`의 `discovery`·`monitor`·`bg_metadata`·`dns`만 센다. 중앙 RDS worker·control tick·벽시계 scheduler는 제외한다.

---

## 실제 외부 동작만 counter로 센다

### publish

`Decision.Publish`가 있어도 payload가 같아 apply가 ConfigMap write를 생략하면 세지 않는다. create·patch API를 실제 호출할 때 한 건이다.

```text
성공                  ok
resourceVersion 충돌  conflict
deadline              timeout
그 밖의 API 실패      error
```

### RDS

logical refresh cycle이 아니라 **실제 HTTP round trip마다** 한 건이다 ([concurrency.md](concurrency.md#rds-호출률-상한-하나)). pagination 한 페이지마다 rate limit을 한 번 쓰는 것과 같은 경계다.

```text
성공       ok
일반 실패  error
timeout    timeout
AWS throttle throttled
```

### transition

전환은 CR 하나에서 드물게 일어나므로 duration histogram을 만들지 않는다.

```text
pgba_transition_total{cr,transition,exit}
```

`exit`은 `normal`·`timeout`·`failed`·`canceled` 넷이다. 개별 duration은 완료 event의 `data.duration`과 CR cursor의 `EndedAt - OpenedAt`이 답한다 ([control-status.md](control-status.md)).

---

## ack lag는 Pod별이다

```text
lag = now - max(PodCreatedAt, PublishedAt)
```

현재 generation을 ack한 Pod는 0이다. 아직 ack하지 않은 serving·non-deleting Pod는 위 값을 낸다. 게시 시각이 없거나 Kube 관측이 불완전하면 값을 0으로 꾸미지 않고 series를 만들지 않는다.

Pod가 사라지면 `DeletePod`로 series를 지운다. `pod` label의 cardinality는 CR × role × serving Pod 수가 상한이다.

---

## resource 생명주기와 series 생명주기를 맞춘다

CR 삭제 또는 같은 이름의 UID 교체 때 `DeleteCR`이 그 CR label의 gauge·counter·histogram series를 전부 지운다. Prometheus TSDB의 과거 sample은 남고 같은 이름의 새 CR은 0부터 시작한다.

member·target member가 계획에서 빠지면 해당 age series를 지운다. 없는 backend와 Pod의 gauge가 영원히 남아 alarm을 거짓으로 울리게 하지 않는다.

---

## 미확정

*(없음)*

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestMetrics_ContractIsStable` | 이름·종류·help·label이 golden contract와 같다 |
| `TestMetrics_RegistryIsInjected` | package global registry에 묶이지 않는다 |
| `TestMetrics_NormalAndTargetFamiliesDoNotOverlap` | 정상/source를 label로 꾸미지 않는다 |
| `TestMetrics_ObserverShowsDesiredAndRunning` | 계획과 실행을 같은 vocabulary로 비교한다 |
| `TestMetrics_PublishCountsOnlyAPIWrites` | no-op candidate가 counter를 올리지 않는다 |
| `TestMetrics_TransitionCountsExitWithoutHistogram` | 드문 사건에 bucket series를 만들지 않는다 |
| `TestMetrics_AckLagIsPerPod` | 한 Pod의 stall이 평균에 숨지 않는다 |
| `TestMetrics_MemberAndPodSeriesDropOnRemoval` | 사라진 대상의 gauge가 남지 않는다 |
| `TestMetrics_CRSeriesDropOnDeleteOrUIDChange` | 새 CR이 옛 생명주기를 상속하지 않는다 |
