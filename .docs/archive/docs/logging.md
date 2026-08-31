# logging — 로그

**이 문서가 답하는 질문**: PGBA가 소유한 운영 event를 어떤 타입과 어휘로 남기는가.

장르: 규범 · 수명: 어휘가 바뀔 때

대응: `internal/logging/logging.go`

메트릭 계약은 [metrics.md](metrics.md), CR status와 condition은 [crd.md](crd.md), status 페이지는 [web.md](web.md)가 갖는다.

---

## 운영 계약이다

로그 예약 키와 값 어휘는 **B-0a부터 안정적인 운영 계약**이다 ([ADR 0024](decisions/0024-telemetry-is-an-operational-contract.md)). dashboard·alert·Datadog query가 붙은 뒤에는 내부 refactor처럼 바꾸지 않는다.

PGBA가 소유한 event와 controller-runtime 자체 로그는 다르다.

```text
PGBA 운영 event              typed Event 계약을 탄다
controller-runtime 내부 로그  framework의 logr 로그 그대로 같은 sink에 공존한다
```

manager와 agent가 공유하는 것은 **Event 의미와 plain/json schema**다. process별 adapter·sink·초기화는 공유하지 않는다. agent가 controller-runtime에 묶이지 않게 하기 위해서다.

---

## Event는 component · context · data로 나뉜다

```go
type Component string

const (
    ComponentEvidence   Component = "evidence"
    ComponentWriter     Component = "writer"
    ComponentReader     Component = "reader"
    ComponentBlueGreen  Component = "bluegreen"
    ComponentUpgrade    Component = "upgrade"
    ComponentDiscovery  Component = "discovery"
    ComponentMonitor    Component = "monitor"
    ComponentBGMetadata Component = "bg_metadata"
    ComponentDNS        Component = "dns"
    ComponentRDS        Component = "rds"
    ComponentKube       Component = "kube"
    ComponentReconcile  Component = "reconcile"
    ComponentApply      Component = "apply"
    ComponentAgent      Component = "agent"
    ComponentWeb        Component = "web"
)

type LogLevel string

const (
    LevelError LogLevel = "error"
    LevelInfo  LogLevel = "info"
    LevelDebug LogLevel = "debug" // logr V(1)
)

type Outcome string

const (
    OutcomeOK        Outcome = "ok"
    OutcomeError     Outcome = "error"
    OutcomeTimeout   Outcome = "timeout"
    OutcomeConflict  Outcome = "conflict"
    OutcomeRefused   Outcome = "refused"
    OutcomeThrottled Outcome = "throttled"
)

type Context struct {
    CR         string // <namespace>/<name>
    UID        string
    Role       string // writer | reader. 값의 정본은 contract.Role이 생기면 그쪽이다
    Member     string
    Target     bool   // true일 때만 출력. B/G target 관측에만 쓴다
    Transition string // WriterChange | BlueGreen | AgentUpgrade
    Phase      string
    Step       string
    Generation int64
    Outcome    Outcome
    Exit       string // normal | timeout | failed | canceled. 전환 종료 event에만
}

type Attr struct {
    Key   string
    Value any
}

type Event struct {
    Component Component
    Level     LogLevel
    Message   string
    Context   Context
    Data      []Attr
    Err       error
}

type Emitter struct {
    log     logr.Logger
    context Context
}

func NewEmitter(log logr.Logger) Emitter
func (e Emitter) With(ctx Context) Emitter
func (e Emitter) Emit(event Event)

func Info(component Component, message string, data ...Attr) Event
func Error(component Component, err error, message string, data ...Attr) Event
func Debug(component Component, message string, data ...Attr) Event

func String(key, value string) Attr
func Int(key string, value int) Attr
func Int64(key string, value int64) Attr
func Bool(key string, value bool) Attr
func Duration(key string, value time.Duration) Attr
func Time(key string, value time.Time) Attr
```

`Emitter`는 concrete value다. 이미 interface인 `logr.Logger`를 또 interface로 감싸지 않는다. `Emit`은 error를 반환하지 않는다 — logging 실패가 domain 동작을 실패시키지 않는다.

호출자는 PGBA 운영 event에 raw `logr.Info`·`Error`를 쓰지 않는다. typed constructor와 emitter를 쓴다.

```go
emit := logging.NewEmitter(log).With(logging.Context{CR: "db/prod"})
emit.Emit(logging.Info(
    logging.ComponentMonitor,
    "member became unreachable",
    logging.String("member", "db-3"),
))
```

### component는 event를 만든 쪽이다

`Component`는 DB의 source/target이 아니다. 그 event를 소유한 시나리오나 subsystem이다.

```text
판단  evidence · writer · reader · bluegreen · upgrade
관측  discovery · monitor · bg_metadata · dns · rds · kube
실행  reconcile · apply · agent
표시  web
```

`dns`는 이름을 IP로 푸는 resolve loop다 ([observe-coordinator.md](observe-coordinator.md)). 붙지 않으므로 discovery·monitor 어느 쪽에도 속하지 않는다.

목록이 곧 스펙이다. 여기 없는 component를 쓰면 테스트가 실패한다. 가장 긴 `bg_metadata`가 11자이므로 plain의 component 폭도 11이다.

### 정상/source는 외부에 쓰지 않는다

내부 `LaneSource`·`LaneTarget`은 subscription과 cache identity에 필요하다. 그 대칭을 로그에 그대로 노출하지 않는다.

```text
정상 관측       component=monitor member=db-3
B/G target 관측 component=monitor target=true member=db-green-1
```

정상 경로는 현재 CR의 cluster를 보는 것이 기본이므로 `source`, `lane=source`, `target=false`를 출력하지 않는다. `target=true`는 **B/G target을 실제로 관측한 event에만** 붙인다. `component=bluegreen`인 control 전환 event에는 붙이지 않는다.

### context와 data를 분리한다

공통 검색 field는 JSON 최상위에 고정한다.

```text
ts · level · component · msg · error
cr · uid · role · member · target
transition · phase · step · generation · outcome · exit
```

사건별 자유 값은 `data` object 아래에 둔다. 호출자가 `cr`이라는 data key를 써도 최상위 `cr`을 덮을 수 없다.

```json
{
  "ts": "2026-08-26T12:00:00.123Z",
  "level": "info",
  "component": "discovery",
  "cr": "db/prod",
  "msg": "topology changed",
  "data": {
    "writer": "db-2",
    "readers": 2
  }
}
```

plain은 같은 경계를 `|`로 표시한다.

```text
2026-08-26T12:00:00.123Z INFO  discovery    cr=db/prod msg="topology changed" | readers=2 writer=db-2
```

context는 정해진 순서, data key는 이름 오름차순으로 낸다. message·error·data 문자열의 줄바꿈은 `\n`으로 escape한다. Event 하나가 물리적 로그 한 줄을 넘지 않는다.

### 시각은 sink가 찍는다

`ts`는 UTC RFC3339 millisecond다.

```text
2026-08-26T12:00:00.123Z
```

Event를 실제로 기록한 시각은 sink가 찍는다. 관측 자체의 시각이 필요하면 `data.observed_at`으로 별도 기록한다. 둘을 한 값으로 쓰면 queueing이나 scheduler 지연을 숨긴다.

---

## 형식과 레벨

형식은 `plain`과 `json` 둘뿐이다. `plain`은 사람이, `json`은 pipeline이 읽는다. 두 형식은 위 semantic schema가 같다.

```text
Error  사람이 지금 봐야 한다. 자동 복구가 안 되는 것
Info   상태가 바뀐 것. 게시 · 커서 전이 · observer 기동과 정지
V(1)   왜 그렇게 판단했는지. --log-development로만 켠다
```

주기적으로 도는 것은 Info로 남기지 않는다. 100ms probe마다 한 줄이면 창 하나에 수천 줄이다. **바뀐 것만 남긴다.**

### outcome은 여섯이다

```text
Kubernetes       ok · error · timeout · conflict
RDS HTTP         ok · error · timeout · throttled
PgBouncer admin  ok · error · timeout · refused
```

자유 텍스트 reason을 outcome처럼 파싱하지 않는다.

---

## 한 틱에 한 줄이 원칙이다

판단이 무엇을 했는지가 summary 한 줄에 있어야 한다.

```text
2026-08-26T12:03:11.300Z INFO  bluegreen    cr=db/prod transition=BlueGreen phase=Switch step=Started generation=8 outcome=ok msg="publishing target backends" | hosts=3
```

아무것도 안 한 틱은 로그를 남기지 않는다. 이것은 formatter만으로 강제할 수 없다.

```text
B-0a  Event 하나가 물리적 한 줄인지 검사
B-04  no-op tick 0줄 · 상태 변경 tick summary 최대 1줄 검사
```

---

## 미확정

*(없음)*

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestLog_ComponentVocabularyIsClosed` | 목록 밖 component가 없다 |
| `TestLog_ComponentVocabularyFitsColumn` | plain 고정폭 11에 전부 들어간다 |
| `TestLog_NormalObservationOmitsSourceAndTarget` | 정상 경로에 중복 field가 없다 |
| `TestLog_TargetAppearsOnlyForBlueGreenObservation` | target은 B/G target 관측에만 있다 |
| `TestLog_ContextCannotBeOverwrittenByData` | 자유 data가 예약 context를 덮지 않는다 |
| `TestLog_PlainAndJSONHaveSameSemantics` | 형식이 의미를 바꾸지 않는다 |
| `TestLog_TimestampIsUTCRFC3339Millis` | manager와 agent 시간 형식이 같다 |
| `TestLog_EventIsOnePhysicalLine` | message·error·data 줄바꿈이 escape된다 |
| `TestLog_OutcomeVocabularyIsClosed` | 자유 outcome이 label로 새지 않는다 |

`TestLog_OneLinePerTick`은 tick이 생기는 B-04가 갖는다 ([build/plan.md](build/plan.md)).
