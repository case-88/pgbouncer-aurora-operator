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

**한 주기에 최대 다섯 호출**이 된다 — core 둘 + Blue/Green 셋. [ADR 0007](decisions/0007-rds-central-worker-token-bucket.md)이 *"필요한 장수를 한꺼번에 확보한다"*고 한 것이 이 숫자다. 중간에 토큰이 떨어지면 반쪽 그림이 남는다.

페이지네이션은 `Marker` + `MaxRecords`(100)로 돈다. **페이지가 여러 장이어도 한 관측이다** — 토큰은 체인 단계 수로 센다.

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

**호출은 리전 벌크 하나이고 결과는 CR 별로 나눠 쓴다.** 그러지 않으면 **CR 하나만 물어본 immediate 결과가 나머지 CR 의 값을 지운다** — periodic 은 리전 전체를 담아 오지만 immediate 은 한 클러스터만 묻기 때문이다(위).

```go
// RDSOutcome 과 DeploymentStatus 는 값까지 control 이 소유한다 ([control.md](control.md)) —
// 판정이 값을 비교한다. RelationStatus 와 InstanceStatus 는 판정이 안 보므로 여기 남는다.

// RDSEntry 는 이 CR 몫이다. periodic 이 벌크 답을 CR 별로 쪼개 쓴다.
type RDSEntry struct {
    Outcome    control.RDSOutcome            // 아래
    ObservedAt time.Time
    Duration   time.Duration
    Err        string                // Timeout/Failed 의 사유 — 사실이지 에러가 아니다
    FromCache  bool                  // 내구 캐시에서 되살렸는가

    Cluster   *RDSCluster            // 이 CR 의 클러스터 하나
    Instances map[string]RDSInstance // 그 클러스터의 멤버만
    BlueGreen *BlueGreenObservation   // 이 CR 의 deployment 하나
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

이전 초안은 이 스토어를 전역 하나로 두어 셋 다 맵이었고, 조립이 자기 CR 식별자로 꺼냈다. **그 모양은 immediate 을 표현하지 못한다** — 한 클러스터만 물어 온 답을 그대로 `Store` 하면 나머지 CR 이 지워지고, 지우지 않으려면 맵을 병합해야 하는데 그것은 *"항목은 통째로 교체한다"* 를 깨는 유일한 예외가 된다.

**슬롯을 나누면 그 예외가 필요 없다.**

**`InstanceStatus`가 소문자인 것에 주의한다.** RDS의 `DBInstanceStatus`는 `deleting`·`available`처럼 소문자이고, Blue/Green 쪽 상태는 `AVAILABLE`처럼 대문자다. **같은 API의 서로 다른 필드가 대소문자 규칙이 다르므로** 상수로 박아 두지 않으면 비교가 조용히 실패한다.

**데이터 필드는 `Outcome == RDSSuccess`일 때만 의미가 있다.** `Busy`와 `Skipped`가 `Failed`와 구별되는 이유는 [I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)이다 — *"토큰이 없어 안 물어봤다"*와 *"물어봤는데 깨졌다"*는 다음 틱에 다르게 행동할 근거다.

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

### immediate는 전환 판정에만 쓴다

| 트리거 | 관측만으로 구별이 안 되는 것 |
|---|---|
| Blue/Green 시작 확정 | blue writer 쓰기 잠김이 스위치인가 다른 이유인가 |
| Blue/Green 종료 확정 | Blue/Green 메타데이터 함수가 없으면 전환이 끝났는지 알 길이 없다 |
| failover 창의 old writer | unhealthy가 재시작인가 **삭제**인가 |

셋 다 **전환이 진행 중일 때**이고, 셋 다 프로브와 discovery로는 답할 수 없는 질문이다.

**셋 다 한 호출이면 답이 나온다.**

```text
BlueGreenStart   DescribeBlueGreenDeployments   내 클러스터의 deployment Status
BlueGreenEnd     같음
WriterDeleted    DescribeDBInstances            이 인스턴스가 deleting 인가
```

> **immediate 은 체인을 돌지 않는다.** 좌표를 만드는 3단 체인(위)은 periodic 의 일이고, immediate 은 **급한 질문 하나**다. 체인을 돌면 예산이 배수가 되고, 그만큼 우편함을 오래 붙들게 된다(아래).

**평상시 판단에는 쓰지 않는다.** 새 멤버 승인처럼 급하지 않은 것은 periodic 캐시로 한다 — immediate 은 토큰을 즉시 한 장 먹으므로([ADR 0007](decisions/0007-rds-central-worker-token-bucket.md)), 기다려도 되는 일에 그 대가를 치를 이유가 없다.

### immediate 은 우편함 하나로 관리한다

**버킷에서 1장 빼는 순간 누가·무엇을·언제 가 정해진다.** 그것을 CR 별 우편함 하나에 담는다 — control 이 보는 모양은 [control.md](control.md)의 `RDSPendingFacts` 다.

```go
// immediateBox 는 CR 하나의 immediate 상태다. **포인터 하나로 원자 교체한다.**
// 상태를 둘로 나누면 읽는 쪽이 찢어진 그림을 본다 (아래).
type immediateBox struct {
    state    control.RDSPendingState
    ticketID uint64   // 발급마다 증가. 늦게 온 답을 가려낸다
    query    control.RDSQuery
    expires  time.Time // Pending 일 때. --rds-api-timeout + 1초

    outcome    control.RDSOutcome // Completed 일 때
    answer     control.RDSAnswerFacts
    observedAt time.Time
}
```

```go
// RDSWorker 는 대장 4번의 중앙 워커다. 전역 하나이고 CR 별이 아니다.
type RDSWorker struct {
    api    RDSAPI
    cache  *Cache
    cfg    RDSConfig
    bucket *tokenBucket // 전역 하나. 충전율은 --rds-api-per-second

    // 비행 중인 호출. 상한이 있어야 100ms 틱이 goroutine 을 무한히 만들지 않는다.
    inflight chan struct{}

    mu        sync.Mutex // 아래 넷을 지킨다. 뜨거운 경로가 아니다
    ctx       context.Context // Run 이 채운다. 비행 중인 호출이 이것을 쓴다 (아래)
    accepting bool            // false 면 TryImmediate 가 전부 거부한다
    wg        sync.WaitGroup  // 승인된 호출만 여기 든다
    managed   map[CRKey]RDSRegistration
    ticketID  uint64 // 발급 일련번호. 0 은 "없음" 이다
}

// RDSRegistration 은 그 CR 에 대해 무엇을 물을지다.
// `Cluster` 만으로는 Blue/Green describe 를 건너뛸지 알 수 없다.
type RDSRegistration struct {
    Cluster          string
    BlueGreenEnabled bool // false 면 그 CR 의 B/G describe 만 뺀다
}

// RDSResult 는 호출 하나의 결과다. 성공·타임아웃·실패 셋 다 여기로 온다 —
// 실패도 사실이므로 error 로 위로 던지지 않는다 (I-6).
type RDSResult struct {
    Outcome    control.RDSOutcome
    Answer     control.RDSAnswerFacts
    Err        string
    ObservedAt time.Time
}

// TryImmediate 는 토큰 획득과 Pending 게시를 **한 동작으로** 한다.
// 토큰을 못 얻으면 상자를 건드리지 않고 ok=false 를 준다.
func (w *RDSWorker) TryImmediate(cr CRKey, q control.RDSQuery) (ticketID uint64, ok bool)

// CompleteIfCurrent 는 id 가 지금 티켓일 때만 Pending -> Completed 한다.
// **늦게 온 답은 조용히 버려진다.**
func (w *RDSWorker) CompleteIfCurrent(cr CRKey, id uint64, r RDSResult)

// RDSAPI 는 우리가 쓰는 세 호출뿐이다. 테스트가 이것만 채우면 되고,
// **SDK 타입이 observe 안에서 멈춘다** — control 은 이 이름을 볼 수 없다.
type RDSAPI interface {
    DescribeDBClusters(ctx context.Context, ids []string) ([]RDSCluster, error)
    DescribeDBInstances(ctx context.Context, clusterIDs []string) ([]RDSInstance, error)
    DescribeBlueGreenDeployments(ctx context.Context, sourceARNs []string) ([]BlueGreenObservation, error)
}

// 생성과 구동. **Stop 이 없다** — 수명이 leader context 하나다 (아래).
func NewRDSWorker(api RDSAPI, cache *Cache, c RDSConfig) *RDSWorker
func (w *RDSWorker) Run(ctx context.Context) error

// 도는 대상. 워커 수명과 무관하게 목록만 바꾼다 (아래).
// **runtime 의 틱이 부른다** — CR 을 맡을 때 Register, 놓을 때 Unregister 다
// ([reconcile.md](reconcile.md)의 CR 교체 판별과 같은 자리).
func (w *RDSWorker) Register(cr CRKey, reg RDSRegistration)
func (w *RDSWorker) Unregister(cr CRKey)

type RDSConfig struct {
    Every   time.Duration // --rds-api-interval
    Timeout time.Duration // --rds-api-timeout
    Rate    float64       // --rds-api-per-second
    Burst   int
    Inflight int          // 동시 비행 상한
}
```

#### 수명은 leader context 하나다

**`Stop()` 을 두지 않는다.** 이 워커는 CR 과 함께 뜨고 지는 것이 아니라 **leader 인 동안 하나**다. `Register`·`Unregister` 는 도는 대상 목록만 바꾸고 워커를 켜거나 끄지 않는다.

```text
leader runnable 시작   ->  Run(leaderCtx)
                           periodic 루프가 돌고 immediate 접수가 열린다

leaderCtx 취소         ->  신규 접수부터 닫는다
                       ->  비행 중인 호출의 ctx 가 취소된다
                       ->  승인된 goroutine 을 전부 기다린다
                       ->  Run 이 반환한다
```

**`Run` 이 반환한 뒤에는 이 워커가 캐시를 더 쓰지 않는다.** 다른 워커의 `Stop` 계약과 같은 보장이고, 주는 쪽이 메소드가 아니라 context 라는 것만 다르다.

#### 신규 접수를 먼저 닫아야 한다

`WaitGroup` 은 `Wait` 가 도는 중에 `Add` 하면 계약 위반이다.

```text
Wait 시작
   동시에 TryImmediate 가 wg.Add        ← 여기가 깨진다
```

그래서 순서를 이렇게 잡는다.

```text
종료          mu 를 잡는다
              accepting = false
              **mu 를 푼다**          <- 여기서 풀어야 한다
              cancel()
              wg.Wait()

TryImmediate  mu 안에서 accepting 확인 + wg.Add 까지 끝내고
              **락을 푼 뒤** goroutine 을 시작한다
```

**`Wait` 를 락 안에서 하면 교착이다.** 비행 중인 goroutine 이 끝나려면 `CompleteIfCurrent` 가 상자를 바꿔야 하고 그것도 `mu` 를 잡는다 — 종료가 `mu` 를 쥔 채 기다리면 그 goroutine 이 락을 못 얻고, `wg.Done` 도 영영 안 온다.

**`accepting=false` 만 락 안에서 하면 충분하다.** 그 뒤로는 새 `wg.Add` 가 없으므로 `Wait` 가 밖에서 돌아도 안전하다.

**`accepting=false` 뒤의 `TryImmediate` 는 전부 거부한다.** `Busy` 와 같은 자리이므로 상자를 안 건드리고, 그 CR 의 다음 틱은 근거 없이 간다.

#### 새 CR 은 다음 주기를 기다리지 않는다

`Register` 는 **그 CR 몫의 첫 조회를 즉시 깨운다.** periodic 이 5분 주기이므로 그냥 두면 새 CR 이 최악 5분 동안 RDS 사실 없이 돈다.

**`Unregister` 뒤에 도착한 답은 버린다.** `managed` 에 없는 CR 의 결과는 쓸 자리가 없다 — 그 CR 의 캐시 항목은 코디네이터가 이미 지웠다 ([observe-coordinator.md](observe-coordinator.md)).

#### `ctx` 를 struct 가 드는 이유

`TryImmediate` 는 `ctx` 를 인자로 받지 않는다 — 부르는 쪽은 control 틱이고 그 틱의 수명은 이 호출과 무관하다. **비행 중인 호출이 써야 할 것은 leader 의 수명**이므로 `Run` 이 그것을 struct 에 넣어 둔다.

**없으면 취소가 안 닿는다.** `cancel` 만 들고 `ctx` 를 안 들면 SDK 호출에 넘길 것이 없어, leader 를 잃은 옛 워커가 나중에 캐시를 쓸 수 있다.

#### 만료도 티켓으로 가른다

`expireRDSPending(cr, id, now)` 가 `id` 를 받는 이유는 `CompleteIfCurrent` 와 같다 — **만료 시계가 도는 사이에 새 티켓이 발급될 수 있고**, `id` 가 없으면 만료가 남의 요청을 지운다.

**부르는 것은 워커의 `Run` 루프다.** 상자를 소유한 쪽이 회수도 해야 CR 마다 타이머를 두지 않는다.

#### 판정이 보는 것은 셋이다

```text
Idle                          물어본 적 없다.  요구할 수 있다
Pending                       발급받고 답을 기다린다.  다시 요구하지 않는다
Completed + Query 가 같다     이 질문의 답이다.  쓴다
Completed + Query 가 다르다   내 질문이 아니다.  새로 요구한다
```

**막는 것은 그 질문 하나다.** 다른 시나리오도, 같은 시나리오의 다른 나가는 길도 계속 돈다 — Blue/Green `Suspect` 은 RDS 말고도 **green writer 쓰기 개방**과 **blue 의 read-only 복귀**로 빠져나가고, 그 둘은 monitor 가 본다 ([bluegreen.md](bluegreen.md)).

**이것이 재발사를 막는다.** 왕복이 ~1초인데 고속 틱이 100ms 이므로, 없으면 **답 하나 받는 동안 열 번 쏘고 버킷을 통째로 먹는다.**

**`Busy` 는 상자에 안 들어간다.** 토큰을 못 얻은 것은 **제출 결과**이지 관측이 아니다 — 상자는 `Idle` 로 남고 다음 틱이 다시 요구한다. *"immediate 가 거부되면 대기시키지 않는다"* 가 그대로 유지된다([ADR 0007](decisions/0007-rds-central-worker-token-bucket.md)).

#### `ticketID` 가 없으면 늦은 답이 후속 요청을 죽인다

```text
t0  티켓 A = WriterDeleted.  호출 A 비행 중
t1  주도권 변경 → 티켓 B = BlueGreenStart.  호출 B 비행 중
t2  호출 A 가 늦게 완료
      id 없이 완료하면   ->  상자가 Completed(A) 가 되고 B 를 기다리던 판정이
                            A 의 답을 자기 답으로 읽는다
      CompleteIfCurrent  ->  id 가 B 것이 아니므로 버린다.  상자는 Pending(B) 그대로
```

**"버린 티켓의 답은 무해하다" 가 성립하려면 id 로 막아야 한다.** 답이 캐시에 들어가는 것은 무해하지만, **상태를 건드리는 것은 무해하지 않다.**

#### 상자가 하나인 이유는 찢어짐이다

상태와 답을 서로 다른 슬롯에 두면 읽는 쪽이 이렇게 본다.

```text
view        옛 답 Load
완료        새 답 Store
완료        대기 해제 Store
view        대기 해제 Load
            ─────────────────────
            "답이 왔다" 인데 들고 있는 것은 옛 답
```

판정이 **상태 자체를 증명으로 쓰므로**([evidence.md](evidence.md)) 둘은 독립 항목이 아니라 **하나의 논리 상태**다. 포인터 하나로 바꾸면 그 자리가 없어진다.

#### periodic 결과를 덮지 않는다

immediate 은 **API 하나만 부른다**(위). 그 답을 periodic 슬롯에 통째로 쓰면 나머지가 사라진다.

```text
periodic   {Cluster, Instances, BlueGreen}   전부
immediate  BlueGreen 하나만
통째 교체   -> Cluster · Instances 소실
```

옛 값을 복사해 채우는 것은 더 나쁘다 — **낡은 값에 새 `ObservedAt` 을 찍어 fresh 로 승격**한다.

**그래서 슬롯이 둘이다.** periodic 은 `rds` 에 전체 그림을, immediate 은 상자에 그 질문의 답만 담는다. 판정은 *"내 질문의 답이 상자에 있으면 그것을, 없으면 periodic 을"* 본다.

#### 만료는 백스톱이다 — `--rds-api-timeout` + 1초

정상 경로에선 안 쓰인다.

```text
호출 성공 · 타임아웃 · API 실패   ->  CompleteIfCurrent 가 Completed 로 바꾼다
워커가 죽음                      ->  ★ 만료가 회수 ★
```

**마지막 하나만을 위한 것이다.** 없으면 그 CR 의 그 판정이 **영원히** 근거를 못 받는다.

`+1초` 는 fresh 창과 같은 이유다 — 정확히 타임아웃과 같게 두면 `Outcome=Timeout` 이 상자에 닿기 직전에 만료되어 그 틈에 한 장을 더 쓴다.

**만료는 `Idle` 로 되돌린다.** 그냥 지우는 것과 같아 보이지만 다르다 — 만료된 티켓의 `ticketID` 는 다시 쓰이지 않으므로, **늦게 온 옛 답이 새 요청을 건드리지 못한다.**

#### 비행 중인 호출에 상한을 둔다

토큰 버킷은 **호출 시작률**만 제한한다. 왕복이 ~1초이고 CR 이 여럿이면 **이미 시작된 호출이 동시에 여럿** 살아 있을 수 있다.

```text
CR 이 20 개 · 전부 창이 열림   ->  immediate 20 개가 동시에 비행
periodic 도 그 사이에 돈다
```

`inflight` 채널이 그 수를 막는다. **꽉 차 있으면 `TryImmediate` 는 토큰을 쓰지 않고 `ok=false` 를 준다** — `Busy` 와 같은 자리이고, 다음 틱이 다시 요구한다.

**goroutine 의 주인은 워커다.** manager 가 워커를 멈출 때 비행 중인 호출을 기다린다 — 워커 정지가 동기인 것과 같은 이유다([observe-worker.md](observe-worker.md)). ctx 는 leader 컨텍스트에서 내려오므로 **리더십을 잃으면 호출도 끊긴다.**

### 호출 규율

> 락을 기다리지 않는다. 타임아웃을 넘겨 틱을 붙들지 않는다. **낡은 캐시를 새 관측인 척 넘기지 않는다.**

티켓을 못 얻으면 즉시 `Busy`로 돌아온다 ([ADR 0007](decisions/0007-rds-central-worker-token-bucket.md)).

**periodic이 실패하면 잠시 보류한다.** 곧바로 다음 주기에 다시 때리면 실패가 반복될 때 예산만 태운다.

---

***

## 미확정

*(없음)*
***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestRDSChainStopsOnEmptyStep` | 앞 단계가 비면 뒤를 부르지 않는다 |
| `TestRDSBusyIsNotFailure` | 티켓 거부는 실패가 아니라 사실이다 |
| `TestRDSStopRejectsNewSubmissions` | `accepting=false` 뒤의 `TryImmediate` 는 전부 거부 |
| `TestRDSStopWaitsWithoutHoldingLock` | 비행 중인 완료가 락을 얻어 끝난다 — 교착이 없다 |
| `TestRDSRunReturnsAfterInflightDone` | `Run` 반환 뒤에는 캐시를 더 쓰지 않는다 |
| `TestRDSRegisterWakesFirstRound` | 새 CR 이 5분을 기다리지 않는다 |
| `TestRDSUnregisterDropsLateResult` | 뗀 CR 의 늦은 답이 캐시에 안 닿는다 |
