# observe/rds — RDS API

**이 문서가 답하는 질문**: RDS 에 무엇을 어떤 순서로 묻고 무엇을 받는가.

장르: 규범 · 수명: 소스가 바뀔 때

대응: `internal/observe/rds.go`

---

## RDS API

**"세 개를 부른다"가 아니라 체인이다.** 앞 호출의 결과가 다음 호출의 인자가 된다.

**그리고 전부 벌크다.** 필터는 값을 여러 개 받으므로 관리 중인 식별자를 한 필터에 묶는다 — **CR이 몇 개든 호출 수가 같다.**

### 평상시 — 두 호출

```text
DescribeDBClusters      db-cluster-id = 관리 중인 클러스터 식별자 전부
  └─ DescribeDBInstances  db-cluster-id = 같은 목록
```

### Blue/Green — 세 호출

Blue/Green 메타데이터 함수를 못 쓸 때 이 경로가 좌표를 만든다.

```text
DescribeBlueGreenDeployments   source = 관리 중인 클러스터 ARN 전부
  └─ DescribeDBClusters          응답의 target ARN 전부
       └─ DescribeDBInstances      그 클러스터 이름 전부
```

**체인인 이유는 CR별이라서가 아니다.** 첫 호출의 응답을 받아야 target 클러스터 식별자를 알기 때문이다. 세 단계 각각은 여전히 한 번의 벌크 호출이다.

**한 회차에 논리 단계 다섯**이다 — core 둘 + Blue/Green 셋. **호출 수의 상한은 아니다.** 각 단계가 페이지네이션으로 여러 요청이 되기 때문이다(아래).

페이지네이션은 `Marker` + `MaxRecords`(100)로 돈다. **페이지가 여러 장이어도 한 관측이다** — 다만 **호출률은 페이지마다 센다** ([ADR 0022](decisions/0022-rds-calls-are-rate-limited-not-budgeted.md)). `Marker` 가 응답에 들어 있어 **페이지 수는 첫 호출 전에 알 수 없다.**

### 쓰는 필드

| API | 필드 |
|---|---|
| `DescribeDBClusters` | `DBClusterArn` · `DBClusterIdentifier` · `Endpoint`(writer) · `ReaderEndpoint` · `Port` · `DBClusterMembers[].IsClusterWriter` |
| `DescribeDBInstances` | `DBClusterIdentifier`(묶는 키) · `DBInstanceIdentifier` · `DBInstanceStatus` · `DBInstanceClass` · `Endpoint.Address` · `Endpoint.Port` · `AvailabilityZone` · **`DbiResourceId`** |
| `DescribeBlueGreenDeployments` | `BlueGreenDeploymentIdentifier` · `Source`(ARN) · `Target`(ARN) · `Status` · `CreateTime` · `Tasks[]` · `SwitchoverDetails[]` |

### 상태 값

`BlueGreenDeployment.Status`

| 값 | 뜻 |
|---|---|
| `PROVISIONING` | green 자원을 만드는 중 |
| `AVAILABLE` | green이 준비됨 — 스위치 가능 |
| `SWITCHOVER_IN_PROGRESS` | 전환 중 |
| `SWITCHOVER_COMPLETED` | 전환 완료 |
| `SWITCHOVER_FAILED` | 전환을 시도했으나 실패 |
| `INVALID_CONFIGURATION` | green 구성이 잘못되어 **스위치가 불가능** |
| `DELETING` | **스위치 없이** 배포 자체가 삭제되는 중 |

```go
const (
    DeploymentProvisioning         control.DeploymentStatus = "PROVISIONING"
    DeploymentAvailable            control.DeploymentStatus = "AVAILABLE"
    DeploymentSwitchoverInProgress control.DeploymentStatus = "SWITCHOVER_IN_PROGRESS"
    DeploymentSwitchoverCompleted  control.DeploymentStatus = "SWITCHOVER_COMPLETED"
    DeploymentSwitchoverFailed     control.DeploymentStatus = "SWITCHOVER_FAILED"
    DeploymentInvalidConfiguration control.DeploymentStatus = "INVALID_CONFIGURATION"
    DeploymentDeleting             control.DeploymentStatus = "DELETING"
)
```

`SwitchoverDetail.Status` — 위와 같되 `INVALID_CONFIGURATION`·`DELETING` 대신 **`MISSING_SOURCE`·`MISSING_TARGET`**(그쪽 자원이 삭제됨)이 있다. **어휘가 또 다르므로 타입도 또 다르다.**

```go
type RelationStatus string

const (
    RelationProvisioning         RelationStatus = "PROVISIONING"
    RelationAvailable            RelationStatus = "AVAILABLE"
    RelationSwitchoverInProgress RelationStatus = "SWITCHOVER_IN_PROGRESS"
    RelationSwitchoverCompleted  RelationStatus = "SWITCHOVER_COMPLETED"
    RelationSwitchoverFailed     RelationStatus = "SWITCHOVER_FAILED"
    RelationMissingSource        RelationStatus = "MISSING_SOURCE" // 멤버 비대칭
    RelationMissingTarget        RelationStatus = "MISSING_TARGET"
)
```

> **어휘가 셋이다** — `SwitchStatus`(함수) · `DeploymentStatus`(배포) · `RelationStatus`(멤버 쌍).

`AVAILABLE`은 셋 다 갖고 있고 `SWITCHOVER_INITIATED`는 하나만 갖는다. **문자열이 겹치기 때문에 타입으로 가르지 않으면 컴파일러가 아무것도 막아 주지 못한다** — 이 문서가 실제로 두 어휘를 같다고 적었던 자리다 (E1).

마지막 둘이 멤버 비대칭 사실이다 ([bluegreen.md](bluegreen.md)).

`INVALID_CONFIGURATION`과 `DELETING`은 **스위치가 오지 않는다**는 뜻이므로 준비모드를 벗는 근거다.

`Tasks[]`(`PENDING`·`IN_PROGRESS`·`COMPLETED`·`FAILED`)와 `StatusDetails`·`CreateTime`·`DeleteTime`도 온다.

### `DbiResourceId`는 감사용이다

인스턴스 이름은 Blue/Green에서 바뀌고 IP는 재시작하면 바뀔 수 있지만 `DbiResourceId`는 물리 인스턴스를 따라간다. 그래서 이름이 옮겨 다닌 뒤에 *"같은 물건이었나"*를 되짚을 수 있다.

**판정에는 쓰지 않는다.** 아래 `IsClusterWriter`와 같은 이유로 5분 주기라 실시간 판정에 못 쓴다. 신원 판정은 **프로브가 매번 읽는 `aurora_db_instance_identifier()`** 하나다 ([observe-probe.md](observe-probe.md)) — discovery 는 신원을 아예 묻지 않는다 ([observe-discovery.md](observe-discovery.md)).

### writer는 클러스터 멤버십이 정한다

`DBClusterMember.IsClusterWriter`가 참인 멤버가 writer다. **이것은 SQL discovery의 writer 권위를 대체하지 않는다** ([ADR 0003](decisions/0003-sql-discovery-is-writer-authority.md)) — 5분 주기라 실시간 판정에 쓸 수 없고, 메타데이터를 채우는 용도다.

### 받는 것 — `RDSEntry`

**호출은 리전 벌크 하나이고 결과는 CR 별로 나눠 쓴다.** 한 CR 을 위해 갱신을 당겨도 **그 CR 의 항목만 바뀐다** — 전역 하나에 담으면 당김이 나머지 CR 의 값까지 흔든다.

```go
// RDSOutcome 과 DeploymentStatus 는 값까지 control 이 소유한다 ([control.md](control.md)) —
// 판정이 값을 비교한다. RelationStatus 와 InstanceStatus 는 판정이 안 보므로 여기 남는다.

// RDSEntry 는 이 CR 몫이다. 갱신 회차가 벌크 답을 CR 별로 쪼개 쓴다.
// **시도와 성공을 나눠 든다** — 실패가 직전 성공을 지우면 안 되기 때문이다 (아래).
type RDSEntry struct {
    // 어느 등록으로 얻은 것인가. 조립이 지금 등록과 대조한다 (아래).
    RegistrationEpoch uint64

    LatestAttempt RDSAttempt   // 마지막 시도. 성공이든 아니든
    LastSuccess   *RDSSnapshot // 마지막 성공. nil 이면 아직 한 번도 없다
}

type RDSAttempt struct {
    StartedAt  time.Time
    ObservedAt time.Time
    Duration   time.Duration
    Outcome    control.RDSOutcome
    Err        string // Timeout/Failed 의 사유 — 사실이지 에러가 아니다
}

type RDSSnapshot struct {
    StartedAt  time.Time // 이 회차가 **시작한** 시각. 판정이 자기 근거인지 가른다 (아래)
    ObservedAt time.Time
    FromCache  bool // 내구 캐시에서 되살렸는가

    Cluster   *RDSCluster            // 이 CR 의 클러스터 하나
    Instances map[string]RDSInstance // 그 클러스터의 멤버만
    BlueGreen *BlueGreenObservation  // 이 CR 의 deployment 하나
}

// RDSCluster 는 DescribeDBClusters 한 건이다.
type RDSCluster struct {
    ARN            string   // DBClusterArn — Blue/Green 을 잇는 키다
    Identifier     string   // DBClusterIdentifier
    WriterEndpoint string   // Endpoint
    ReaderEndpoint string   // ReaderEndpoint
    Port           int32
    Writer         string   // IsClusterWriter 인 멤버
    Members        []string // 멤버 식별자 전부. 정렬된다
}

// RDSInstance 는 DescribeDBInstances 한 건에서 우리가 쓰는 것만 남긴 것이다.
// InstanceStatus 는 RDS 가 준 문자열 그대로다. 열거형으로 좁히지 않는다 —
// 모르는 값을 조용히 오판하는 것이 파싱 실패보다 나쁘다.
type InstanceStatus string

type RDSInstance struct {
    ClusterIdentifier string         // DBClusterIdentifier — 묶는 키
    Status            InstanceStatus // 판정에 쓰는 값은 deleting 하나뿐. 원문 그대로 담는다
    Class             string         // DBInstanceClass (예: db.t3.medium)
    Endpoint          string         // Endpoint.Address
    Port              int32          // Endpoint.Port
    AZ                string         // AvailabilityZone
    DBI               string         // DbiResourceId — 감사용. 판정에 쓰지 않는다
}

// InstanceStatus 값은 수십 가지이고 소문자다. 우리가 아는 것은 하나뿐이다.
const InstanceDeleting InstanceStatus = "deleting"
```

> **슬롯이 CR 별이므로 `Cluster` 와 `BlueGreen` 이 단수다.**

이전 초안은 이 스토어를 전역 하나로 두어 셋 다 맵이었고, 조립이 자기 CR 식별자로 꺼냈다. **그 모양은 CR 별 당김을 표현하지 못한다** — 한 CR 을 위해 돈 갱신 결과를 그대로 `Store` 하면 나머지 CR 이 지워지고, 지우지 않으려면 맵을 병합해야 하는데 그것은 *"항목은 통째로 교체한다"* 를 깨는 유일한 예외가 된다.

**슬롯을 나누면 그 예외가 필요 없다.**

**`InstanceStatus`가 소문자인 것에 주의한다.** RDS의 `DBInstanceStatus`는 `deleting`·`available`처럼 소문자이고, Blue/Green 쪽 상태는 `AVAILABLE`처럼 대문자다. **같은 API의 서로 다른 필드가 대소문자 규칙이 다르므로** 상수로 박아 두지 않으면 비교가 조용히 실패한다.

**데이터 필드는 `Outcome == RDSSuccess`일 때만 의미가 있다.** `Skipped`가 `Failed`와 구별되는 이유는 [I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)이다 — *"돌 필요가 없었다"*와 *"물어봤는데 깨졌다"*는 다음 틱에 다르게 행동할 근거다.

**`DBI`만 바뀌고 hostname이 그대로면 재게시하지 않는다.** 인스턴스가 물리적으로 교체됐어도 backend가 가리키는 주소가 같으면 PgBouncer가 할 일이 없다. 물리 신원 변화는 status에 기록하되 generation을 올리지 않는다.

```go
type BlueGreenObservation struct {
    Checked                 bool             // source·target 양쪽이 확정적으로 답했는가
    Exists                  bool             // Checked=true 일 때만 사실이다
    DeploymentIdentifier    string
    TargetClusterIdentifier string
    TargetWriterEndpoint    string           // green 부트스트랩 좌표
    TargetReaderEndpoint    string
    TargetPort              int32
    Status                  control.DeploymentStatus // 아래 — SwitchStatus 와 다른 타입이다
    CreateTime              time.Time        // 배포가 만들어진 시각
    Tasks                   []control.BlueGreenTask // 준비 작업의 진행. 표시다
    Relations               []BlueGreenSwitchoverRelation
    Partial                 bool             // 아래
}



// BlueGreenSwitchoverRelation 은 SwitchoverDetails 의 인스턴스 쌍이다. 감사 사실이다.
type BlueGreenSwitchoverRelation struct {
    SourceName string
    TargetName string
    Status     RelationStatus
}
```

> **`DeploymentStatus`와 `SwitchStatus`는 다른 타입이다** (E1).

RDS API와 Blue/Green 메타데이터 함수의 상태 어휘가 다르다 — 함수에만 `SWITCHOVER_INITIATED`·`SWITCHOVER_IN_POST_PROCESSING`이 있고, RDS에만 `PROVISIONING`·`DELETING`이 있다(아래 `Status` 절). **한쪽 값을 다른 쪽 자리에 넣는 코드가 컴파일되지 않게** 타입으로 가른다.

이 문서의 이전 초안이 정확히 그 실수를 했다 — 두 어휘가 같다고 적었고, 코드를 확인해서야 다르다는 것이 드러났다. **산문으로 경고하는 것보다 타입으로 막는 것이 값싸다.**

`SwitchoverDetails`에서 **클러스터 쌍은 건너뛴다** — 그 사실은 target 클러스터 describe가 이미 갖고 있다. 인스턴스 쌍만 남기며 ARN은 이름으로 줄인다.

**한쪽이 비어 있는 것도 사실이다.** `MISSING_SOURCE`·`MISSING_TARGET`은 멤버 비대칭을 뜻하므로 지우지 않고 남긴다 ([bluegreen.md](bluegreen.md)).

**`Partial`은 부분 관측 표시다.** relation이 가리키는 target 멤버가 실제 멤버 목록에 없으면 참이 된다 — 조회는 성공했지만 그림이 덜 맞춰졌다는 뜻이고, control이 그걸 알고 판단해야 한다.

`Relations`는 **감사 사실일 뿐이다.** 현재 target의 역할은 target 클러스터 describe와 직접 프로브가 정한다 — `SwitchoverDetails`는 생성 시점의 정적 값이라 그 뒤 양쪽에서 failover가 나면 어긋난다.

deployment는 **cluster ARN**으로 잇는다 — `Source`가 우리 클러스터 ARN인 deployment를 찾고, 그 `Target` ARN으로 green 클러스터를 조회한다.

**캐시가 스스로를 신선하게 만들면 안 된다.** `FromCache=true`인 결과로 신선도 시계를 다시 찍지 않는다. 그러지 않으면 낡은 캐시가 영원히 신선해진다.

### 급하면 다음 주기를 당긴다

주기가 5분이라 전환 판정에는 늦다. 그때 **같은 갱신을 즉시 당긴다.**

```text
주기 타이머  ─┐
              ├─▶  같은 Refresh 를 실행한다  ─▶  rds 슬롯을 통째로 교체
control 요청 ─┘
```

**당겨진 갱신도 periodic 과 똑같다.** 같은 체인을 돌고 같은 전체 그림을 만들고 같은 슬롯에 원자적으로 게시한다 — **결과가 사는 자리가 하나뿐이다.**

```go
// 이 CR 이 **after 뒤에 시작한** 갱신을 필요로 한다고 알린다.
// 이미 그런 성공이 있으면 아무것도 안 한다. 여러 요청은 CR 별 하한으로 합쳐진다.
func (w *RDSWorker) Refresh(cr CRKey, after time.Time)
```

**조회 범위는 요청한 CR 이 아니라 `managed` 전체다.** 벌크 조회는 CR 수에 비례하지 않으므로(위) 나눠 봐야 호출만 늘고, 회차가 둘이 되면 직렬화가 깨진다.

```text
그 CR 의 LastSuccess.StartedAt > after   ->  아무것도 안 한다
지금 도는 회차가 after 뒤에 시작했다        ->  wanted 만 올린다.  그 회차가 만족시킨다
아니면                                   ->  wanted[cr] 을 올리고 즉시 깨운다
```

**`bool` 이 아니라 시각인 이유**는 고속 틱 때문이다. `true` 만 내면 회차가 도는 동안에도 계속 참이라 **끝날 때마다 불필요한 후속 회차**가 생긴다. 하한이 있으면 이미 만족된 요청은 그 자리에서 걸러진다.

#### 무엇이 이것을 부르나

| 트리거 | 관측만으로 구별이 안 되는 것 |
|---|---|
| Blue/Green 시작 확정 | blue writer 쓰기 잠김이 스위치인가 다른 이유인가 |
| Blue/Green 종료 확정 | Blue/Green 메타데이터 함수가 없으면 전환이 끝났는지 알 길이 없다 |
| failover 창의 old writer | unhealthy 가 재시작인가 **삭제**인가 |
| 새 reader 의 AZ | discovery 는 AZ 를 모른다. RDS 만 준다 ([reader.md](reader.md)) |

앞의 셋은 **전환이 진행 중일 때**이고 커서를 갖는다. **넷째는 커서가 없다** — 그래서 `Refresh` 는 커서를 요구하지 않는다.

**넷 다 프로브와 discovery 로는 답할 수 없다.**

#### 요청 뒤에 시작한 갱신만 근거다

**당기는 것으로는 부족하다.** 요청하는 순간 이미 도는 중인 갱신이 있으면, 그 결과는 **요청 전의 사실**이다.

```text
t0  갱신 시작
t1  control 이 Refresh 를 요청한다
t2  t0 의 갱신이 끝나고 ObservedAt=t2 로 게시된다
       -> 시각만 보면 t1 뒤라서 새것처럼 보인다
       -> 그런데 데이터는 t0 의 것이다
```

그래서 **둘이 함께 성립해야 한다.**

```text
워커   요청이 오면 도는 중이어도 끝난 뒤 한 번 더 돈다
판정   그 갱신이 **언제 시작했나** 를 본다.  요청 시각보다 뒤여야 자기 근거다
```

**`RDSSnapshot` 이 시작 시각을 든다**(위 `StartedAt`). 완료 시각만으로는 위 구간을 가릴 수 없다.

**하한은 트리거마다 다르다.** 커서가 있으면 그 단계의 `Since` 이고, 없으면 그 판정이 자기 시각을 낸다 ([control.md](control.md)).

#### 회차는 한 번에 하나다

**주기든 당김이든 같은 루프가 돈다.** 둘이 동시에 돌면 같은 슬롯에 두 결과가 쓰이고, 어느 쪽이 최신인지 시각으로만 가려야 한다.

```text
도는 중에 요청이 온다   ->  wanted 에 적는다.  회차를 새로 시작하지 않는다
회차가 끝난다           ->  wanted 에 남은 것이 있으면 한 회차 더 돈다
```

**고정 debounce 를 두지 않는다.** 첫 요청이 즉시 깨우고, 그 뒤 들어온 것은 자연히 다음 회차로 합쳐진다 — `client-go` 의 workqueue 가 같은 키를 합치는 방식과 같다.

#### 실패가 직전 성공을 지우지 않는다

```text
성공        LatestAttempt 와 LastSuccess 를 함께 갱신
실패·타임아웃  LatestAttempt 만 갱신.  LastSuccess 는 그대로
```

**판정이 쓰는 것은 `LastSuccess` 다.** 실패 사실은 표시와 진단의 것이고, 그것으로 직전 그림을 지우면 **한 번의 API 실패가 그 CR 의 근거를 통째로 없앤다.**

**옛 성공이 새것으로 둔갑하면 안 된다.** `LastSuccess.StartedAt` 이 그대로이므로 요청 하한을 못 넘긴다 — 현재 구성을 유지하는 데는 쓰이되 **fresh 근거로는 안 쓰인다.**

**페이지 중간에 실패하면 아무것도 게시하지 않는다.** 반쪽 그림은 *"멤버가 사라졌다"* 로 읽힌다.

```text
회차 동안   페이지를 임시 버퍼에 쌓는다
끝까지 성공  그때 한 번에 슬롯으로 옮긴다
중간 실패    버퍼를 통째로 버린다.  LastSuccess 는 그대로
```

#### 재시도는 워커의 백오프를 탄다

**control 틱이 RDS 재시도 주기가 되면 안 된다.** 창에서 틱이 100ms 인데 실패할 때마다 다시 부르면 초당 열 번 때린다.

```text
실패        SDK 재시도가 끝난 뒤 워커가 지수 백오프로 물러난다
그 사이 요청  wanted 에 쌓이되 백오프가 끝나야 돈다
```

**백오프 값은 내부 정책으로 시작한다.** 플래그를 먼저 만들지 않는다 — 실측 뒤에 필요하면 그때 노출한다 ([operator.md](operator.md)의 *"두지 않는 플래그"*).

#### 호출률은 요청마다 센다

논리 단계가 아니라 **SDK 페이지 호출마다**다 ([ADR 0022](decisions/0022-rds-calls-are-rate-limited-not-budgeted.md)). `DescribeDBInstances` 는 한 페이지에 100건이라 멤버가 많으면 한 단계가 여러 호출이 된다.

> **"HTTP 요청마다" 가 아니다.** SDK 가 안에서 재시도하는 왕복까지 세려면 middleware 에 limiter 를 넣어야 하는데, **지금 요구에는 과하다.** 우리가 세는 것은 우리가 부르는 횟수다.

```go
limiter *rate.Limiter // rate.NewLimiter(rate.Limit(cfg.PerSecond), 1)
```

**`burst = 1` 이다.** 몰아 쏘기를 허용할 주체가 없다 — 경로가 하나이고 회차가 직렬이다.

**상한에 걸리면 기다렸다 계속한다.** 거부하고 회차를 버리면 이미 쏜 요청까지 버리는 것이고, **페이지 수를 미리 모르므로 미리 확보해 둘 수도 없다.**

**기다림이 큐가 되지 않는다.** 기다리는 것은 워커 goroutine 하나이고 뒤에 쌓일 요청이 없다. control 틱은 애초에 안 기다린다.

#### 우편함이 없다

이전 초안은 요청마다 티켓을 발급하고 그 답을 CR 별 우편함에 담았다. **갱신을 당기는 것으로 같은 문제가 풀리므로 그 구조가 통째로 사라진다.**

```text
없어진 것   immediateBox · ticketID · Pending/Completed 상태
            소비 후 비우기 · 커서 해제 시 회수 · 만료 백스톱
남은 것     rds 슬롯 하나 · 주기 하나 · Refresh 하나
```

**늦게 온 답이 새 요청을 덮는 문제도 없다.** 결과가 슬롯 하나를 통째로 교체하고, 판정은 시각으로 자기 것인지 가른다 — 상태 기계가 아니라 **비교 한 줄**이다.

> AWS JDBC wrapper 도 같은 구조다 — 주기 갱신과 `forceRefresh` 가 **같은 공유 토폴로지 캐시**를 쓴다. 별도 요청 상태를 두지 않는다.

#### 합쳐서 한 회차로 돈다

```text
같은 CR 에 요청이 여러 번    ->  하한만 갱신된다.  회차는 하나다
여러 CR 이 동시에 요청       ->  managed 전체를 도는 한 회차가 전부를 채운다
100ms 틱이 계속 요청         ->  하한이 이미 만족되면 그 자리에서 걸러진다
```

**호출률 상한은 그대로다.** 회차 하나가 여러 왕복을 돌므로 여전히 필요하다.

### 워커

```go
// RDSWorker 는 대장 4번의 중앙 워커다. 전역 하나이고 CR 별이 아니다.
// **회차를 도는 goroutine 은 Run 하나뿐이다** (아래).
type RDSWorker struct {
    api     RDSAPI
    cache   *Cache
    cfg     RDSConfig
    limiter *rate.Limiter // 전역 하나. --rds-api-per-second · burst=1

    mu        sync.Mutex         // 아래 다섯을 지킨다. 뜨거운 경로가 아니다
    nextEpoch uint64             // 되돌아가지 않는다. Unregister 도 안 내린다
    managed   map[CRKey]rdsManaged
    wanted   map[CRKey]time.Time // CR 별 필요한 하한. 만족한 것만 지운다 (아래)
    failures int                 // 연속 실패 수. 성공하면 0
    retryAt  time.Time           // 이 시각 전에는 새 회차를 시작하지 않는다

    wake chan struct{} // 용량 1. 즉시 깨우는 신호
}

// rdsManaged 는 등록 하나와 그 **세대**다. 세대는 등록 내용이 바뀔 때마다
// 오르고, 뗐다 다시 붙여도 이어서 오른다 — 옛 회차의 결과를 가려내는 표다.
type rdsManaged struct {
    reg   RDSRegistration
    epoch uint64
}

// rdsRun 은 도는 회차 하나다. Run 의 지역 변수이고 struct 가 들지 않는다.
// **세대까지 복사한다** — 도는 중에 등록이 바뀌면 옛 등록으로 얻은 결과를
// 게시 직전에 버려야 한다.
type rdsRun struct {
    startedAt time.Time
    scope     map[CRKey]rdsManaged
}

// RDSRegistration 은 그 CR 에 대해 무엇을 물을지다.
// `Cluster` 만으로는 Blue/Green describe 를 건너뛸지 알 수 없다.
type RDSRegistration struct {
    Cluster          string
    BlueGreenEnabled bool // false 면 그 CR 의 B/G describe 만 뺀다
}

// RDSAPI 는 우리가 쓰는 세 호출뿐이다. 테스트가 이것만 채우면 되고,
// **SDK 타입이 observe 안에서 멈춘다** — control 은 이 이름을 볼 수 없다.
// **페이지 단위다.** 전체를 한 번에 돌려주면 워커가 페이지마다 예약권과
// 호출 타임아웃을 걸 자리가 없다 — 그 둘은 SDK 호출 하나에 붙는 것이다.
type RDSAPI interface {
    DescribeDBClustersPage(ctx context.Context, ids []string, marker string) (items []RDSCluster, next string, err error)
    DescribeDBInstancesPage(ctx context.Context, clusterIDs []string, marker string) (items []RDSInstance, next string, err error)
    DescribeBlueGreenDeploymentsPage(ctx context.Context, sourceARNs []string, marker string) (items []BlueGreenObservation, next string, err error)
}

// 생성과 구동. **Stop 이 없다** — 수명이 leader context 하나다 (아래).
func NewRDSWorker(api RDSAPI, cache *Cache, c RDSConfig) *RDSWorker
func (w *RDSWorker) Run(ctx context.Context) error

// 도는 대상. 워커 수명과 무관하게 목록만 바꾼다 (아래).
// **runtime 의 틱이 부른다** — CR 을 맡을 때 Register, 놓을 때 Unregister 다
// ([reconcile.md](reconcile.md)의 CR 교체 판별과 같은 자리).
func (w *RDSWorker) Register(cr CRKey, reg RDSRegistration) uint64 // 멱등 upsert. 지금 epoch 을 준다
func (w *RDSWorker) Unregister(cr CRKey)

// Burst 는 없다 — 언제나 1 이다. 몰아 쏠 주체가 없으므로 플래그로 열지 않는다.
type RDSConfig struct {
    Every   time.Duration // --rds-api-interval
    Timeout time.Duration // --rds-api-timeout
    Rate    float64       // --rds-api-per-second
}
```

#### 수명은 leader context 하나다

**`Stop()` 을 두지 않는다.** 이 워커는 CR 과 함께 뜨고 지는 것이 아니라 **leader 인 동안 하나**다. `Register`·`Unregister` 는 도는 대상 목록만 바꾸고 워커를 켜거나 끄지 않는다.

#### 회차를 도는 goroutine 은 `Run` 하나다

```go
func (w *RDSWorker) Run(ctx context.Context) error {
    for {
        select {
        case <-ctx.Done():
            return nil
        case <-ticker.C:
        case <-w.wake:
        case <-retry.C: // 백오프가 끝났다 (아래)
        }
        w.runDue(ctx) // 회차를 **동기로** 돈다
    }
}
```

`Refresh` 가 하는 일은 셋뿐이다.

```text
mu 안에서 wanted 를 올린다  ->  wake 에 non-blocking 신호  ->  즉시 반환
```

**회차가 어차피 직렬이므로 goroutine 을 따로 띄울 이유가 없다.** 상태를 goroutine 하나가 소유하면 아래가 통째로 사라진다.

```text
없어지는 것   회차용 goroutine · WaitGroup · accepting 플래그
              Add 와 Wait 경합 · 종료 중 신규 접수 · 그 교착
```

**`ctx` 도 struct 가 들지 않는다.** `Run` 이 인자로 받아 `runDue` 에 그대로 넘긴다 — 도는 주체가 `Run` 자신이라 건네줄 곳이 없다.

**종료는 `ctx` 취소 하나다.** 돌던 회차의 SDK 호출과 예약권 대기가 그 `ctx` 로 풀리고, `runDue` 가 반환하면 `Run` 이 반환한다. **`Run` 이 반환한 뒤에는 이 워커가 캐시를 더 쓰지 않는다.**

#### 새 CR 은 다음 주기를 기다리지 않는다

`Register` 는 **그 CR 몫의 첫 조회를 즉시 깨운다.** 주기가 5분이므로 그냥 두면 새 CR 이 최악 5분 동안 RDS 사실 없이 돈다.

**`Unregister` 뒤에 도착한 갱신 결과는 버린다.** `managed` 에 없는 CR 의 결과는 쓸 자리가 없다 — 그 CR 의 캐시 항목은 코디네이터가 이미 지웠다 ([observe-coordinator.md](observe-coordinator.md)).

**등록 내용이 바뀐 것도 같다.** 게시 직전에 `run.scope[cr].epoch` 와 지금 `managed[cr].epoch` 를 비교해, 없거나 다르면 그 CR 몫을 버린다 — 클러스터가 바뀌었는데 옛 클러스터의 그림을 쓰면 **다른 클러스터의 writer 로 게시한다.**

#### 세대를 값 비교 대신 쓴다

```text
Register(cr, reg)   managed[cr] 이 없다        ->  nextEpoch++ 를 배정한다
                    reg 가 지금 것과 같다        ->  그대로 둔다.  멱등이다
                    reg 가 다르다              ->  nextEpoch++ 로 갈아 끼운다
Unregister(cr)      managed 와 wanted 를 함께 지운다.  nextEpoch 는 그대로
```

**`Unregister` 가 `wanted` 도 지운다.** 안 지우면 뗀 CR 의 요구가 남아 **회차를 계속 깨운다.**

**뗐다 붙이면 같은 등록이라도 다른 세대다.** 번호를 되돌리지 않으므로, `Unregister` 와 `Register` 사이에 시작한 회차의 결과가 **되붙은 CR 의 것으로 오인되지 않는다.** 내용만 비교하면 그 구간을 가릴 수 없다 — 값이 같기 때문이다.

#### 게시와 `Unregister` 는 한 임계구역이다

```text
게시       mu 를 잡는다 -> managed 확인 + epoch 대조 -> PutRDS -> mu 를 푼다
Unregister mu 를 잡는다 -> managed 에서 지운다 -> mu 를 푼다
```

**둘을 나누면 슬롯이 되살아난다.** 확인만 락 안에서 하고 `PutRDS` 를 밖에서 하면, 그 사이에 `Unregister` 와 코디네이터의 `dropCR` 이 지나가고 **지워진 자리에 옛 회차가 값을 다시 만든다** ([observe-cache.md](observe-cache.md)).

**그래서 `Unregister` 가 코디네이터의 캐시 삭제보다 먼저다.** 순서가 반대면 지운 슬롯을 아직 `managed` 에 있는 CR 의 게시가 되살린다 ([reconcile.md](reconcile.md)).

#### epoch 은 캐시에도 실린다

**게시 직전 대조만으로는 부족하다.** 등록 A 의 결과가 **이미 캐시에 들어간 뒤** spec 이 B 로 바뀌면, 그 값은 늦게 온 것이 아니라 **먼저 와 있던 것**이라 아무도 못 막는다.

```text
t0  등록 A 로 회차가 돌아 캐시에 들어간다
t1  spec 이 바뀐다.  epoch 이 오른다
t2  다음 회차가 아직 안 돌았다
       -> 조립이 A 의 클러스터 그림을 B 의 사실로 읽는다
```

그래서 `RDSEntry` 가 `RegistrationEpoch` 을 들고, **조립이 지금 epoch 과 대조한다**(위).

```text
RDSEntry.RegistrationEpoch == 지금 epoch   ->  RDS 사실을 Snapshot 에 넣는다
다르다                                    ->  넣지 않는다.  캐시에는 남겨 둔다
```

**지우지 않고 가리는 것이 요점이다.** 다음 회차가 그 자리를 덮으므로 지울 이유가 없고, 지우면 **실패가 이어질 때 되돌아갈 값도 없다.**

#### 회차가 끝나면 만족한 것만 지운다

```text
Refresh       wanted[cr] = max(wanted[cr], after)
실패·타임아웃   wanted 를 지우지 않는다

성공한 회차 S  아래 셋을 **모두** 만족한 CR 만 지운다
                 지금 managed[cr].epoch == S.scope[cr].epoch
                 그 CR 의 RDSEntry 를 실제로 게시했다
                 S.startedAt > wanted[cr]
```

**epoch 이 달라 결과를 버렸는데 `wanted` 까지 지우면** 새 등록의 첫 조회 요구가 사라져 **그 CR 이 다음 주기까지 눈먼다.**

**무조건 지우면 도는 중에 올라간 하한을 잃는다.**

```text
t0  회차 A 시작
t1  Refresh(cr, t1)        ->  wanted[cr] = t1
t2  Refresh(cr, t2)        ->  wanted[cr] = t2   (A 가 아직 도는 중)
t3  A 종료.  A.startedAt = t0
       t0 > t2 가 거짓  ->  지우지 않는다.  한 회차 더 돈다
```

**`max` 로 올리는 것도 짝이다.** 낮은 하한이 뒤에 와서 덮으면 이미 요구된 더 새로운 사실이 사라진다.

#### 실패는 상태로 남는다

```text
성공          failures = 0 · retryAt 비움 · 만족한 wanted 제거
실패·타임아웃   failures++ · retryAt = now + backoff(failures) · wanted 유지
돌 필요 없음    failures 그대로 · wanted 유지
```

**호출률에 걸린 것은 실패가 아니다.** 그것은 `failures` 를 올리지 않는다 — 거부가 없으므로 애초에 결과로 나오지도 않는다.

**`retryAt` 전에는 깨워도 안 돈다.** 그것이 없으면 100ms 틱이 요청을 반복할 때 실패가 그대로 재시도 주기가 된다.

**회차가 직렬이라 백오프도 전역 하나로 충분하다.** CR 별로 들 이유가 없다 — 실패하는 것은 벌크 호출이지 특정 CR 이 아니다.

#### 백오프와 호출률은 층이 다르다

**섞지 않는다.** 하나는 *"RDS 가 지금 답을 못 준다"* 이고 하나는 *"우리가 너무 자주 부른다"* 다.

```text
retryAt   회차를 **시작할지**를 정한다.  실패 백오프.  성공하면 사라진다
예약권     회차 **안에서** 호출 하나하나의 간격을 정한다.  실패와 무관하다
```

**한 상태로 합칠 이유가 없다.** 백오프는 루프의 것이고 예약권은 회차 안의 것이라, 서로를 기다리는 자리가 없다.

```text
runDue 진입   now < retryAt 이면 아무것도 안 하고 반환한다
실패로 끝남    retryAt 을 밀고 타이머를 그 시각에 건다
성공으로 끝남  retryAt 을 지우고 타이머를 멈춘다
```

**`select` 에 타이머가 없으면 백오프가 안 풀린다.** `wake` 는 요청이 와야 오고 `ticker` 는 5분이라, 백오프 중에 들어온 요구가 **최악 다음 주기까지 잠든다.** 반대로 타이머 없이 `wake` 만 믿고 재시도하면 그 자리가 곧 바쁜 대기가 된다.

**깨어난 이유를 구별하지 않는다.** 어느 채널로 깼든 `runDue` 가 `retryAt` 과 `wanted` 를 다시 보고 정한다.

#### 예약권 한 장이 곧 호출 한 번이다

```go
res := w.limiter.Reserve()                 // 호출권 한 장. 여기서 소비된다
if err := wait(ctx, res.DelayFrom(now)); err != nil {
    res.CancelAt(time.Now())               // 안 쓸 것이면 돌려준다
    return err
}
callCtx, cancel := context.WithTimeout(ctx, w.cfg.Timeout) // --rds-api-timeout
defer cancel()
page, next, err := w.api.DescribeDBClustersPage(callCtx, ids, marker)
```

**`Reserve` 와 `Wait` 를 함께 쓰면 호출권을 두 번 먹는다.** 예약으로 시각을 재고 다시 `Wait` 로 받으면 **같은 호출에 두 장**이 나가 실효 상한이 절반이 된다.

**안 쓴 예약은 `CancelAt` 으로 돌려준다.** 취소로 대기가 풀렸는데 그냥 버리면 **쏘지도 않은 호출이 예산에서 빠진다.**

**대기는 leader `ctx` 로 한다.** 종료가 즉시 닿아야 하고, `--rds-api-timeout` 은 **대기가 끝난 뒤에** 건다.

**순서가 뒤집히면 호출이 나가기도 전에 만료된다.** 타임아웃을 먼저 걸고 그 `ctx` 로 기다리면 자는 시간이 **호출 예산을 먹는다** — 1.5s 에서 0.4s 를 자면 실제 호출에 1.1s 만 남고, 더 자면 **`Timeout` 으로 실패 처리되어 백오프까지 탄다.** 우리가 스스로 재운 것과 RDS 가 느린 것은 다른 사실이다.

**페이지마다 새로 예약한다.** 한 단계가 여러 페이지면 그만큼 장을 쓴다.

#### `ctx` 는 struct 가 들지 않는다

`Refresh` 는 `ctx` 를 인자로 받지 않는다 — 부르는 쪽은 control 틱이고 그 틱의 수명은 이 갱신과 무관하다. **그렇다고 struct 에 넣을 이유도 없다.**

회차를 도는 것이 `Run` 자신이므로 `Run(ctx)` 가 받은 것을 `runDue` 에 그대로 넘긴다. **건네줄 다른 goroutine 이 없다.**

**초안은 struct 에 들었다.** `Refresh` 가 goroutine 을 띄우던 때의 것이고, 단일 루프로 바꾸면서 그 필요가 사라졌다.

#### 비행 상한을 따로 두지 않는다

**직렬화가 이미 그 일을 한다.** 회차가 한 번에 하나이므로 동시에 사는 갱신이 하나이고, 그 안의 페이지네이션은 `NextToken` 이 앞 응답에 달려 있어 **순차일 수밖에 없다.**

남는 병렬 여지는 cluster·instance·Blue/Green 세 호출뿐이다. 그것을 묶으려고 채널을 하나 더 드는 것은 **지금 요구에 없는 장치**다 — 호출률은 `limiter` 가, 동시성은 직렬화가 막는다.

이전 초안에는 `inflight` 채널이 있었다. **CR 마다 갱신이 따로 돌던 때의 것**이고, 벌크 회차 하나로 합쳐지면서 막을 대상이 사라졌다.

### 호출 규율

> 락을 기다리지 않는다. 타임아웃을 넘겨 틱을 붙들지 않는다. **낡은 캐시를 새 관측인 척 넘기지 않는다.**

**호출률에 걸리면 기다린다.** 거부하지 않으므로 그것 때문에 못 도는 회차가 없다 ([ADR 0022](decisions/0022-rds-calls-are-rate-limited-not-budgeted.md)).

**실패하면 워커가 물러난다** — 주기든 당김이든 같다([위](#재시도는-워커의-백오프를-탄다)). 곧바로 다시 때리면 실패가 반복될 때 예산만 태운다.

---

***

## 미확정

*(없음)*
***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestRDSChainStopsOnEmptyStep` | 앞 단계가 비면 뒤를 부르지 않는다 |
| `TestRDSRateLimitWaitsNotRejects` | 호출률에 걸려도 회차를 안 버린다 |
| `TestRDSRefreshNeverBlocks` | `Refresh` 는 회차를 기다리지 않고 즉시 반환한다 |
| `TestRDSCancelUnblocksRateWait` | 종료가 호출률 대기까지 푼다 |
| `TestRDSRunReturnsAfterCycleDone` | `Run` 반환 뒤에는 캐시를 더 쓰지 않는다 |
| `TestRDSRegisterWakesFirstRound` | 새 CR 이 5분을 기다리지 않는다 |
| `TestRDSUnregisterDropsLateResult` | 뗀 CR 의 늦은 답이 캐시에 안 닿는다 |
| `TestRDSRefreshCoalescesAcrossCRs` | 여러 CR 의 요청이 한 회차로 합쳐진다 |
| `TestRDSRefreshSatisfiedIsNoop` | 하한을 이미 넘긴 요청은 회차를 만들지 않는다 |
| `TestRDSRefreshDuringRunSchedulesOne` | 도는 중에 온 요청은 끝난 뒤 한 회차로 |
| `TestRDSOnlyOneRunAtATime` | 주기와 당김이 동시에 돌지 않는다 |
| `TestRDSFailureKeepsLastSuccess` | 실패가 직전 성공을 지우지 않는다 |
| `TestRDSFailureDoesNotAdvanceStartedAt` | 옛 성공이 새 하한을 못 넘긴다 |
| `TestRDSPartialPageNotPublished` | 페이지 중간 실패는 반쪽 그림을 안 남긴다 |
| `TestRDSRetryUsesWorkerBackoff` | 100ms 틱이 재시도 주기가 되지 않는다 |
| `TestRDSRatePerPageCall` | 페이지 호출마다 예약권 한 장 |
| `TestRDSReserveNotDoubleSpent` | `Reserve` 와 `Wait` 를 겹쳐 쓰지 않는다 |
| `TestRDSUnusedReservationCanceled` | 안 쓴 예약을 돌려준다 |
| `TestRDSPagesBufferedUntilComplete` | 중간 실패면 버퍼를 통째로 버린다 |
| `TestRDSWantedKeepsHigherBoundRaisedMidRun` | 도는 중에 올라간 하한을 안 잃는다 |
| `TestRDSWantedNotClearedOnFailure` | 실패는 요구를 지우지 않는다 |
| `TestRDSBackoffBlocksEarlyWake` | `retryAt` 전에는 깨워도 안 돈다 |
| `TestRDSBackoffWakesByTimer` | 백오프가 다음 주기를 안 기다리고 스스로 풀린다 |
| `TestRDSRateLimitDoesNotCountAsFailure` | 호출률이 백오프를 밀지 않는다 |
| `TestRDSRateWaitNotChargedToCallTimeout` | 자느라 쓴 시간이 호출 예산을 안 먹는다 |
| `TestRDSEpochMismatchDropsCR` | 등록 세대가 바뀐 CR 의 결과를 버린다 |
| `TestRDSReregisterGetsNewEpoch` | 뗐다 붙이면 같은 등록이라도 옛 결과를 안 받는다 |
| `TestRDSPublishAndUnregisterAreAtomic` | 지워진 슬롯이 되살아나지 않는다 |
| `TestRDSRegisterIsIdempotent` | 같은 등록을 다시 넣어도 세대가 안 오른다 |
| `TestRDSEpochNeverGoesBackward` | `Unregister` 뒤 재등록도 새 번호를 받는다 |
| `TestRDSUnregisterClearsWanted` | 뗀 CR 이 회차를 계속 깨우지 않는다 |
| `TestRDSWantedKeptWhenEpochMismatched` | 버린 결과로 요구를 지우지 않는다 |
| `TestAssembleSkipsStaleEpochRDS` | 옛 등록의 캐시를 Snapshot 에 안 넣는다 |
