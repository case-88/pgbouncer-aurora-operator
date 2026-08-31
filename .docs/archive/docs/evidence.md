# 무엇을 진실로 삼는가

**이 문서가 답하는 질문**: 관측이 충돌하거나 없을 때 무엇을 진실로 삼는가.

장르: 규범 · 수명: 거의 불변

대응: `internal/control/evidence.go`

관측 소스의 실행 주체·주기는 [concurrency.md](concurrency.md)가 소유한다. 이 문서는 **그 결과를 어떻게 믿을지**와 **그것이 코드에서 어떤 값이 되는지**를 갖는다.

***

## 조립과 정제는 다른 단계다

한 덩어리로 보이지만 둘이고, 나눈 이유가 하나뿐이라 헷갈리기 쉽다.

```text
캐시 + CR  ──조립──▶  Snapshot  ──정제──▶  evidenceSet  ──▶  시나리오들
           복사만              판정               판정 결과만 본다
```

| | 무엇을 하나 | 어디 사나 | 왜 거기여야 하나 |
|---|---|---|---|
| **조립** | 캐시와 CR 을 값으로 **복사**한다. 아무것도 판정하지 않는다 | `internal/observe/assemble.go` ([observe-assemble.md](observe-assemble.md)) | **캐시를 안다 = 순수하지 않다.** control 은 캐시를 알면 안 된다 |
| **정제** | `Snapshot` 을 읽어 **게이트를 한 번만 세고 주도권을 정한다** | `internal/control/evidence.go` — **이 문서** | 게이트를 세는 것이 판정이다. 관측 계층에 두면 판정이 두 곳이 된다 ([I-7](invariants.md#i-7-판단-호출은-하나다)) |

**둘을 한 함수로 합치면 `Decide` 가 순수하지 않게 된다.** 캐시를 읽는 코드가 `Decide` 안에 들어오는 순간 같은 입력에 같은 출력이라는 말이 깨지고, 재생 테스트가 불가능해진다 ([ADR 0008](decisions/0008-control-boundary-is-a-signature.md)).

**그래서 `Snapshot` 이 둘 사이의 유일한 통로다.** 조립은 그 값을 만들고 끝, 정제는 그 값만 보고 시작한다.

***
## writer 권위는 SQL discovery다

`aurora_replica_status()`가 writer를 정한다. monitor 프로브는 writer를 확정하지 못한다.

**이유**: pg-jdbc나 aws-wrapper 같은 드라이버는 `pg_is_in_recovery()`로 role을 인지한다. 드라이버는 **가용한** writer/reader를 골라야 하므로 그게 맞다. 이 프로젝트는 **연결 프록시 계층**이라 다르다 — writer는 가용하든 아니든 backend에 항상 유지해야 한다. 재시작이나 장애 중에는 프로브가 writer에 닿지 못하는데, 그렇다고 writer가 아닌 것이 아니다.

monitor가 수집하는 writer 롤 정보는 **확정에 쓰지 않는다.** 쓰는 자리가 둘 있는데 둘 다 확정이 아니다.

| 자리 | 무엇을 하나 |
|---|---|
| **거부권** | discovery 가 A 를 writer 라 해도 A 자신이 `InRecovery=true` 면 **게시하지 않는다.** 새 writer 를 고르지는 않는다 ([control.md](control.md)) |
| Blue/Green | green writer 가 쓰기 개방되었는지 확인하는 근거 ([bluegreen.md](bluegreen.md)) |

**거부는 확정이 아니다.** 그래서 낡은 monitor 결과가 들어와도 손해가 *"한 틱 늦음"* 으로 끝난다.

***

## 신선도 — 소스마다 성격이 다르다

### SQL discovery: operator 쪽 유효기간을 두지 않는다

**필터가 SQL 안에 있고 시계가 Aurora 것이다** ([observe-discovery.md](observe-discovery.md)의 쿼리). `NOW()`도 `last_update_timestamp`도 Aurora 쪽 시각이므로 operator가 언제 관측했는지와 무관하다.

그래서 **마지막으로 성공한 discovery 결과를 그대로 믿는다.** 시계를 하나로 유지하기 위해서다.

> **이것과 아래 "근거가 부족하다"는 범위가 다르다.** 헷갈리기 쉬운 자리다.

| | 무엇을 판정하나 | 규칙 |
|---|---|---|
| **유지** | 지금 게시된 목록을 그대로 둘 것인가 | 마지막 성공을 **TTL 없이 믿는다** |
| **진입** | 새 전환을 열 것인가 | 이번 패스가 전멸이면 **열지 않는다** |

낡은 값으로 **새 전환을 시작하지는 않지만**, 낡았다는 이유로 **이미 옳은 목록을 흔들지도 않는다.** 후자가 [I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)이다.

### monitor: 우리 관측이므로 우리 시계가 필요하다

discovery와 달리 monitor 결과에는 Aurora가 붙여 주는 시각이 없다. 그리고 **워커가 조용히 멈추면 캐시에 낡은** **`healthy`가 남아 control이 그것을 계속 믿는다** — 가장 위험한 실패 모드다.

따라서 monitor 캐시 항목은 최소한 다음을 갖는다.

* 프로브 **시작 시각**

* **결과 도착 시각**

* 결과 (healthy · unreachable · timeout · read-only 등)

결과 도착 시각이 stall 임계를 넘으면 그 항목은 **"모름"으로 강등**한다. 임계는 아래 fresh 창과 같은 값이다.

### fresh 창은 유도한다 — 손잡이가 아니다

> **fresh 창 = 그 소스의 주기 + 타임아웃 + 1초**

```text
discovery        3s    + 1.5s + 1s  =  5.5s       <- 타임아웃은 --postgres-timeout
monitor 평상시     10s   + 1.5s + 1s  =  12.5s      <- 같음
monitor 고속       100ms + 1.5s + 1s  =  2.6s       <- 같음
RDS              5m    + 1.5s + 1s  =  5m 2.5s    <- --rds-api-timeout
```

`+1초` 는 틱 오버헤드다. **유도된 값이라 플래그가 늘지 않는다** — 주기와 타임아웃을 사람이 정하면 이 값은 따라온다.

**이것은 "아예 못 쓴다" 의 상한이다.** 전환 판정은 더 짧은 창을 스스로 요구할 수 있다 — *"얼마나 낡으면 못 쓰는가는 판정마다 다르다"* 가 이미 규칙이다([control.md](control.md)).

### 갱신을 요구한 판정은 그 갱신이 도착할 때까지 기다린다

**fresh 창이 5분이라 그냥 두면 한참 전 답이 새것으로 읽힌다.** 갱신을 당겨 놓고도 옛 값으로 판단하게 된다.

**시작 시각이 그 자리를 없앤다.**

```text
LastSuccess.StartedAt  >  After   ->  내가 요구한 뒤에 시작한 회차다.  쓴다
                       <=         ->  그 전의 것이다.  아직 근거가 없다
```

**완료 시각이 아니라 시작 시각이다.** 요청하는 순간 이미 도는 중이던 회차는 **완료가 요청보다 뒤여도 데이터는 그 전의 것**이다 ([observe-rds.md](observe-rds.md)).

**`After` 는 그 판정이 정한다.** 전환 판정은 커밋한 커서의 `Since` 이고, old writer 삭제는 **없어진 것을 실제로 관측한 시각**이다 ([control.md](control.md)).

**실패는 이 문을 못 연다.** 실패해도 `LastSuccess` 가 그대로라 `StartedAt` 이 안 움직인다 — 옛 성공이 새 근거로 둔갑하지 않는다.

**결과가 사는 자리는 하나다.** 주기 회차와 당겨진 회차가 같은 슬롯을 통째로 교체하므로 *"어느 쪽 답인가"* 를 물을 일이 없다.

**막히는 것은 RDS 근거 하나뿐이다.** discovery·프로브·메타데이터는 그대로 읽고, 그 근거로 갈 수 있는 길이 있으면 간다 — Blue/Green `Suspect` 이 RDS 답보다 **green 쓰기 개방**을 먼저 보는 것이 그 예다([bluegreen.md](bluegreen.md)).

### 전진을 안 기다리는 자리는 다르게 막는다

**AZ 는 전진이 아니라 편입을 미룬다.** zone aware 가 들어오면 AZ 를 모르는 새 멤버가 생기는데, 그것은 시나리오가 다음 단계로 못 가는 것이 아니라 **그 멤버 하나가 아직 어느 벌에도 못 들어가는 것**이다 ([reader.md](reader.md)).

```text
전환 판정   커서가 하한을 준다.  근거가 없으면 그 단계에 머문다
AZ         FirstSeenAt 이 하한이다.  근거가 없으면 그 멤버만 보류한다
```

**그래서 커서가 없다.** 커서는 여러 틱에 걸친 전진을 들기 위한 것이고, 여기서는 들 전진이 없다.

**`live`·`cached` 와 다른 축이다.** 앞의 둘은 *"이 값이 어디서 왔나"* 이고([observe.md](observe.md)), fresh 는 *"live 값이 아직 유효한가"* 다. 내구 상태에서 되살린 `cached` 값에는 이 창을 적용하지 않는다 — 그것은 애초에 낡은 것을 알고 쓰는 것이다.

RDS 는 기동 시 첫 주기를 즉시 발사하므로 재시작 직후 공백이 짧다.

***

## Blue/Green 감지는 따로 있다

`aurora_replica_status()`는 **Blue/Green 스위치를 인지하지 못한다.** 다른 토폴로지 변경과 달리 이 전환은 writer 권위 소스에 나타나지 않으므로 전용 감지 경로를 쓴다 — [bluegreen.md](bluegreen.md).

***

## reader 목록의 순서는 정해져 있다

**순서가 흔들리면 내용이 같은데도 새 generation 이 나간다.** 게시물 비교가 슬라이스를 보므로([workload.md](workload.md)), map 순회 순서가 매 틱 새면 **agent 가 계속 `RELOAD`** 한다.

```text
readerList        healthy 후보를 **결정적 순서**로 낸다 (이름 오름차순)
preserveExisting  1. current 순서를 그대로 둔다
                  2. candidate 중 current 에 없는 것만 뒤에 붙인다
                  3. 중복을 지운다
```

```text
current    [r2, r1]
candidate  [r1, r3]
결과        [r2, r1, r3]
```

**기존 순서를 재정렬하지 않는 것이 요점이다.** 창 중에 순서를 새로 매기면 축소는 안 해도 **게시물이 달라져 generation 이 오른다** — 축소를 막으려던 자리에서 다른 변경을 만든다.

**분배와는 무관하다.** `load_balance_hosts` 가 `round-robin` 으로 고정이라([agent-config.md](agent-config.md)) 순서는 PgBouncer 의 선택에 영향을 주지 않는다. 순서를 고정하는 이유는 **비교의 결정성** 하나다.

## 관측 실패와 관측 부재는 다르다

구분 자체는 [observe.md](observe.md)의 `Checked`/`Exists`가 담는다. **판정 쪽 규칙은 하나다.**

> **`Checked=false`를 "없다"로 읽지 않는다.**

일시적인 API 오류나 연결 실패가 "삭제됨"으로 읽히면 살아 있는 backend를 뺀다. 모르는 것은 **모르는 채로 두고 기존 구성을 유지한다** ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)).

**판정 타입도 둘을 들어야 한다.** 규칙만 있고 필드가 하나면 지킬 방법이 없다 — `blueGreenEvidence` 가 그래서 `Checked`/`Exists` 둘이다(아래).

```text
Checked=false               조회를 못 했다        -> 모른다.  아무것도 지우지 않는다
Checked=true, Exists=false  조회했고 없다         -> 없다.   그때만 묶음을 정리한다
Checked=true, Exists=true   있다
```

**이것이 Blue/Green 울타리와 직접 얽힌다.** collect 의 *"부재면 그 배포의 묶음을 지운다"* 가([control.md](control.md)) 조회 실패를 부재로 읽으면 **살아서 전환 중인 배포의 `TargetMembers` 를 지운다.**

## 정제가 만드는 것

위 규칙들은 산문으로 흩어져 있지 않다. **`Decide` 안의 첫 단계**이고, 그 단계가 내놓는 값이 이것이다.

```go
// evidence 는 Snapshot 을 읽어 시나리오가 쓸 사실만 남긴다. 순수하다.
func evidence(snap Snapshot, now time.Time) evidenceSet

type evidenceSet struct {
    Sufficient bool            // 부족하면 어느 시나리오도 열지 않는다
    Reject     []SpecRejection // 비어 있지 않으면 게시하지 않고 보고만 한다 (ADR 0014)
    Writer     string          // 판정과 fresh 창을 통과한 확정
    Members    map[string]memberEvidence
    BlueGreen  blueGreenEvidence

    // 지금 reader ConfigMap 에 나가 있는 것. Snapshot.Kube.Published 에서 복사한다.
    // **"무엇이 healthy 한가" 와 다른 사실**이라 Members 로 대신할 수 없다 (아래).
    PublishedReaders []string
}

type memberEvidence struct {
    Role     contract.Role
    Healthy  bool   // 게이트 통과 결과 — **좌표 여럿을 합성한 것**
    Missing  bool
    Deleting bool   // RDS Status 가 deleting 인가. 정제가 접는다
    Host     string // 게시 직전에 고른 좌표. 이름이거나 IP 다
}
```

```go
// blueGreenEvidence 는 Blue/Green 판정이 쓰는 사실을 여기서 합성한 것이다.
// **시나리오는 Snapshot 을 보지 못하므로 여기 없는 것은 볼 수 없다** (E1).
type blueGreenEvidence struct {
    // 준비모드의 조건. **둘이어야 한다** — 하나면 "모른다" 와 "없다" 가 섞인다
    Checked bool // 조회 자체가 됐다. false 면 RDS 를 못 봤다는 뜻이다
    Exists  bool // 조회했고 deployment 가 있다. Checked=false 면 의미 없다
    Capable bool // 함수를 쓸 수 있다. 한쪽이라도 되면 참

    Status     SwitchStatus     // 함수가 준 것. 못 쓰면 빈다
    StatusFrom Lane             // 그 값을 준 쪽. 같은 lane 끼리만 후퇴를 비교한다
    Deployment DeploymentStatus // RDS 가 준 것. 함수를 못 쓸 때의 대체 경로다
    Regressed  bool             // target 후퇴 또는 FAILED — 롤백 신호

    // RDS 만 주는 신원. 없으면 빈 문자열이다 (아래)
    DeploymentIdentifier string

    // green 좌표와 멤버. **둘 다 있어야 커서가 뿌리 좌표를 든다**
    // ([control-status.md](control-status.md)) — 시나리오는 Snapshot 을 못 보므로
    // 여기 없는 것은 커서에 넣을 방법이 없다 (E1).
    //
    // **출처가 둘이다.** RDS 는 둘 다 주고, 메타데이터 함수는 writer 하나만
    // 주므로 reader 는 접미사 규칙으로 유도한다 ([bluegreen.md](bluegreen.md)).
    // 정제가 그 유도를 끝내서 담는다 — 시나리오가 문자열을 만지지 않는다.
    TargetWriterEndpoint string
    TargetReaderEndpoint string
    TargetPort           int32
    TargetMembers  map[string]memberEvidence // health 합성이 끝난 것

    // 전이를 여는 관측 넷
    BlueWriterReadOnly    bool // Suspect 진입
    GreenWriterWritable   bool // Resume 전진 · 한방 판정
    BlueEndpointRepointed bool // resolve 비교 결과
    HandoffSeen           bool // 클러스터 엔드포인트에 1차 점프 IP 가 나왔다
}
```

**넷이 전부 `bool` 인 것이 요점이다.** 시나리오는 *"green writer 에 붙어 `transaction_read_only` 가 off 였나"* 를 묻지 않는다 — 그 합성은 여기서 끝나고, 시나리오는 열린 문만 본다 ([bluegreen.md](bluegreen.md)의 단계 표가 그대로 이 넷을 쓴다).

#### 신원은 RDS 만 준다

**SQL 메타데이터 함수에는 deployment 식별자가 없다** ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)). 그쪽이 주는 것은 상태와 target 엔드포인트뿐이다.

```text
SQL 함수    빠르다(1s).  상태와 좌표를 준다.  신원이 없다
RDS API     느리다(5m).  **신원의 유일한 출처다**
```

**그래서 둘의 역할이 갈린다.**

```text
SQL 로 target 엔드포인트를 먼저 보면   discovery·프로브를 미리 돌린다.  허용
RDS 신원과 묶이기 전                  targetMembers 를 내구 checkpoint 로 저장하지 않는다
                                     Switch 진입도 보류한다
```

**신원 없이 저장하면 그 목록이 어느 배포 것인지 영영 모른다** ([crd.md](crd.md)). 다음 배포가 와도 구별할 방법이 없다.

**묶는 조건은 좌표가 같은 것이다.**

```text
CR 의 source 클러스터 ARN  ==  RDS deployment 의 Source ARN
SQL 이 준 target 엔드포인트  ==  RDS 가 준 TargetWriterEndpoint
```

**RDS 가 답을 못 주는 동안에는 관측만 계속하고 현재 구성을 유지한다** ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)).

> **갱신을 당기지 않는다.** 준비모드는 며칠 갈 수 있으므로([bluegreen.md](bluegreen.md)) 다음 주기(5분)를 기다리면 된다. 급하지 않은 것에 호출을 쓰지 않는다는 규칙 그대로다 ([observe-rds.md](observe-rds.md)).

**`StatusFrom` 이 있어야 후퇴 판정이 성립한다.** 워커 하나가 blue·green 양쪽에 묻고 green 을 우선해 **결과 하나**를 내므로([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)), 답한 쪽이 바뀌면 상태도 함께 흔들린다. **같은 lane 끼리만 비교**해야 그것을 후퇴로 오인하지 않는다.

**`Status` 와 `Deployment` 를 둘 다 드는 이유**는 어휘가 다르고 해상도가 다르기 때문이다. 함수에만 `INITIATED`·`POST` 가 있고 RDS 에만 `PROVISIONING`·`DELETING` 이 있다 — 하나로 접으면 함수를 못 쓰는 환경에서 전환 구간의 해상도를 잃는다 ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)).

**전부 소문자다.** runtime 이나 apply 가 이 타입을 만들거나 볼 **방법이 없다** ([boundaries.md](boundaries.md), E1). `Reject` 만 대문자 타입을 드는데, 그것은 `SpecFacts` 에서 그대로 옮겨 온 값이기 때문이다 ([workload.md](workload.md)).

### missing 게이트도 여기서 센다

`TopologyFacts.Missing` 이 멤버별 누적을 나르고([observe-cache.md](observe-cache.md)), 정제가 임계값과 비교해 **타겟 지도에 남길지**를 정한다.

```text
Missing 이 없다                  ->  지도에 있다
Count 와 Since 가 둘 다 임계 미만  ->  지도에 남긴다.  유예 중이다
둘 다 넘겼다                     ->  memberEvidence.Missing = true
                                     계획의 Probes 에서 뺀다 -> 워커가 멎고 슬롯이 지워진다
```

**그 결과가 곧 타겟 지도다** — 계획의 `Probes` 가 그것이고, 코디네이터는 실행만 한다([observe-coordinator.md](observe-coordinator.md)).

**`Healthy` 와 층이 다르다.** health 는 *"backend 목록에 둘 것인가"* 이고 missing 은 *"프로브를 계속 할 것인가"* 다 — 사라진 멤버도 유예 동안은 계속 찌른다([gates.md](gates.md)).

### `Healthy` 가 합성의 자리다

캐시에는 **좌표(구독) 단위 주소 health** 만 쌓인다 ([observe-cache.md](observe-cache.md)). *"어느 좌표로든 닿았는가"* 는 한 멤버의 구독 여럿을 겹쳐야 나오고, 그 합성을 여기서 한 번만 한다. 임계값 규칙은 [gates.md](gates.md)가 정한다.

### `Host` 가 여기서 정해진다

*"좌표는 게시 직전에 고른다"* ([control.md](control.md))의 그 시점이 정제다. **시나리오가 각자 고르면 writer 와 reader 가 같은 멤버를 다른 주소로 게시할 수 있다.**

**필드 이름이 `Coordinate` 가 아닌 이유**는 그 이름이 이미 타입이기 때문이다. `Coordinate` 는 *"이름으로 부르나 IP 로 부르나"* 라는 축이고(`SubscriptionKey`), 여기 담기는 것은 **고른 결과 문자열**이다. 같은 이름을 쓰면 `Publication.Hosts` 에 `"ip"` 라는 글자를 넣는 코드가 컴파일된다.

### 정제가 없으면 같은 틱에 모순된 게시가 나온다

```text
writer.go   "r1 은 healthy"     →  reader 목록에 r1 을 남긴다
reader.go   "r1 은 unhealthy"   →  r1 을 뺀다
                                   ← 같은 틱에 모순된 게시
```

같은 `Snapshot` 에서 출발했는데도 **게이트를 각자 세면 결론이 갈릴 수 있다.** 한 번만 세고 나누면 그 자리가 없어진다.

### 시나리오는 `Snapshot` 을 보지 못한다

```go
func Decide(snap Snapshot, now time.Time) Decision {
    ev := evidence(snap, now)

    // topology 축은 **하나만** 돈다. 정제가 고른 것이다 ([ADR 0015](decisions/0015-judgment-has-a-priority.md)).
    var t topology
    switch ev.Lead {
    case LeadBlueGreen: t = decideBlueGreen(ev, cur, now)
    case LeadWriter:    t = decideWriter(ev, cur, now)
    case LeadReader:    t = decideReader(ev)
    }
    ...
}

// 시나리오 판정은 정제된 사실만 받는다 — Snapshot 이 인자에 없다 (E1)
func decideWriter(ev evidenceSet, cur *cursor, now time.Time) topology
func decideReader(ev evidenceSet) topology

// reader 목록을 만드는 것은 reader.go 하나다 ([writer.md](writer.md)).
// **source lane 의** reader 목록을 만든다. reader 시나리오와 writer 시나리오가 부른다.
// Blue/Green 은 부르지 않는다 — 거기는 target lane 의 green 멤버에서 고르고,
// 그 판정은 blueGreenEvidence.TargetMembers 가 나른다 ([bluegreen.md](bluegreen.md)).
//
// 지금 healthy 한 후보만 만든다. **창 중 축소 금지는 여기 없다** — 그것은
// "무엇이 healthy 한가" 가 아니라 "무엇을 이미 게시했나" 의 문제다 (아래).
func readerList(ev evidenceSet) []string

// 창 중에는 그 위에 이것을 씌운다. 현재 게시 목록은 ev.PublishedReaders 다.
// **기존 순서를 유지하고 새것만 뒤에 붙인다** (아래).
func preserveExisting(current, candidate []string) []string

// topology 는 주도권을 가진 시나리오 하나가 낸 것이다. Decide 가 이것을
// Decision 에 접는다 — 셋 중 하나만 도므로 합치는 코드가 없다.
type topology struct {
    Publish map[contract.Role]Publication
    Cursor  *Cursor       // nil 이면 커서를 건드리지 않는다. reader 는 언제나 nil
    RefreshRDS *RDSRefresh // 이 판정이 요구하는 갱신 하한. nil 이면 안 당긴다
    Next    time.Duration // 이 시나리오가 원하는 다음 틱
}
```

**`topology` 가 `Decision` 이 아닌 것이 중요하다.** 시나리오가 `Decision` 을 통째로 내면 워크로드도 업그레이드도 회수도 건드릴 수 있고, 그러면 **주도권이 topology 축을 넘어간다** ([ADR 0015](decisions/0015-judgment-has-a-priority.md)).

### 셋 중 하나만 도는 것이 요점이다

**둘 이상이 돌면 같은 틱에 모순된 게시가 나간다** — writer 는 r1 을 남기고 reader 는 뺀다. ADR 0015 가 *"전부 병렬로 반응"* 을 그 이유로 기각했다.

```text
Publish 가 하나뿐이다        합치는 규칙이 필요 없다
시나리오가 서로를 모른다      고르는 것은 정제다
readerList 는 둘이 부른다    reader 와 writer.  Blue/Green 은 target lane 을 따로 고른다
```

**창 중에 `reader.go` 가 안 도는 것이지 reader 목록이 안 만들어지는 것이 아니다.** writer 가 `Settle` 에서 `readerList(ev)` 를 부르고, 그때 축소를 적용할지는 그 시나리오가 정한다 ([writer.md](writer.md)).

**`reader` 가 `Cursor` 를 안 내는 것도 타입으로는 못 막는다.** 언제나 `nil` 이라는 것은 acceptance 가 잡는다 — 세 시나리오에 각각 다른 반환 타입을 두면 접는 코드가 셋이 되고, 그 셋이 어긋나는 것이 더 비싸다.

**`Snapshot` 을 인자에서 빼는 것이 강제 장치다.** 원시 관측을 볼 방법이 없으면 게이트를 다시 셀 방법도 없다.

### 주도권도 여기서 정한다

계층과 근거는 [ADR 0015](decisions/0015-judgment-has-a-priority.md)가 소유한다. 한 토폴로지 교란에 한 시나리오만 반응한다 — **B/G 창이 열려 있으면 failover 가 안 돌고**([bluegreen.md](bluegreen.md)), writer 창 중에는 reader 가 안 돈다([writer.md](writer.md)).

그 판정은 시나리오 **밖**에 있어야 한다. 안에 두면 서로를 알아야 하고, 서로를 아는 시나리오는 순서에 의존한다.

### monitor 는 거부권을 갖는다

```text
discovery 가 "A 가 writer" 라고 한다
monitor 가 A 에게 직접 물어 InRecovery=true 를 들고 있다  (fresh 할 때만)
   ->  게시하지 않는다
```

**거부만 하고 새 판정을 만들지 않는다.** 그래서 낡은 관측이 들어와도 안전하다 — 손해가 [I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)과 같은 *"한 틱 늦음"* 이다.

**fresh 하지 않으면 아무 말도 안 한다.** 여기서도 두 관측의 시각을 비교하지 않는다.

막는 것은 하나다 — **읽기 전용 인스턴스를 writer 로 게시하는 것.** discovery 는 `aurora_replica_status()` 를 통해 간접적으로 보는데, **그 인스턴스 자신은 자기가 recovery 중이라고 말하고 있다.**

***

## "근거가 부족하다"의 정의

아래 중 하나라도 해당하면 그 판단에 필요한 근거가 부족한 것이다.

* 모든 discovery 소스에서 연결/쿼리 타임아웃 또는 에러

* freshness 필터 후 결과가 0행이거나 `MASTER_SESSION_ID` 후보가 없음

* 이전 틱 이후 캐시에 판단 근거가 도착하지 않음

* monitor 항목이 미관측이거나 stall로 강등됨

근거가 부족할 때의 동작은 [I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)이 정한다 — **판단하지 않는다.**

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestEvidence_IsPure` | 같은 `Snapshot`·`now` 에 같은 `evidenceSet` |
| `TestEvidence_GateCountedOnce` | 두 시나리오가 같은 멤버를 다르게 보지 않는다 |
| `TestEvidence_StaleMonitorDoesNotVeto` | fresh 창 밖 monitor 는 아무 말도 안 한다 |
| `TestEvidence_InRecoveryBlocksPublish` | 거부권이 게시를 막되 새 writer 를 고르지 않는다 |
| `TestEvidence_HostChosenOncePerMember` | writer 와 reader 가 같은 멤버를 다른 주소로 게시하지 않는다 |
| `TestEvidence_InsufficientOpensNothing` | 근거가 부족하면 어느 시나리오도 열리지 않는다 |
| `TestEvidence_StaleRefreshIsNotEvidence` | 요청 전에 시작한 갱신은 그 판정의 근거가 아니다 |
| `TestEvidence_WaitingForRefreshDoesNotBlockOthers` | RDS 를 기다리는 동안 프로브 근거로 전진한다 |
| `TestEvidence_FailedRefreshDoesNotAdvanceEvidence` | 실패가 옛 성공을 새 근거로 만들지 않는다 |
| `TestEvidence_MissingWithinGraceStaysProbed` | 유예 안이면 계획에서 안 뺀다 |
| `TestEvidence_MissingGateDropsTarget` | 둘 다 넘기면 계획에서 뺀다 |
