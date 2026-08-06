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

**호출은 리전 벌크 하나이고 결과는 CR 별로 나눠 쓴다.** 한 CR 을 위해 갱신을 당겨도 **그 CR 의 항목만 바뀐다** — 전역 하나에 담으면 당김이 나머지 CR 의 값까지 흔든다.

```go
// RDSOutcome 과 DeploymentStatus 는 값까지 control 이 소유한다 ([control.md](control.md)) —
// 판정이 값을 비교한다. RelationStatus 와 InstanceStatus 는 판정이 안 보므로 여기 남는다.

// RDSEntry 는 이 CR 몫이다. 갱신 회차가 벌크 답을 CR 별로 쪼개 쓴다.
// **시도와 성공을 나눠 든다** — 실패가 직전 성공을 지우면 안 되기 때문이다 (아래).
type RDSEntry struct {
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
지금 도는 회차가 after 뒤에 시작했다        ->  그것을 기다린다
아니면                                   ->  wanted[cr] 에 하한을 적고 즉시 깨운다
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

#### 재시도는 워커의 백오프를 탄다

**control 틱이 RDS 재시도 주기가 되면 안 된다.** 창에서 틱이 100ms 인데 실패할 때마다 다시 부르면 초당 열 번 때린다.

```text
실패        SDK 재시도가 끝난 뒤 워커가 지수 백오프로 물러난다
그 사이 요청  wanted 에 쌓이되 백오프가 끝나야 돈다
```

**백오프 값은 내부 정책으로 시작한다.** 플래그를 먼저 만들지 않는다 — 실측 뒤에 필요하면 그때 노출한다 ([operator.md](operator.md)의 *"두지 않는 플래그"*).

#### 토큰은 HTTP 요청마다 쓴다

논리 단계가 아니라 **실제 왕복마다** 한 장이다. `DescribeDBInstances` 는 한 페이지에 100건이라 멤버가 많으면 한 단계가 여러 요청이 된다.

**단계당 한 장으로 세면 페이지가 늘 때 예산을 과소 계산한다.**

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

**토큰 버킷과 비행 상한은 그대로다.** 회차 하나가 여러 왕복을 돌므로 그 예산은 여전히 필요하다.

### 워커

```go
// RDSWorker 는 대장 4번의 중앙 워커다. 전역 하나이고 CR 별이 아니다.
type RDSWorker struct {
    api    RDSAPI
    cache  *Cache
    cfg    RDSConfig
    bucket *tokenBucket // 전역 하나. 충전율은 --rds-api-per-second

    // 비행 중인 갱신. 상한이 있어야 CR 이 여럿일 때 goroutine 이 무한히 늘지 않는다.
    inflight chan struct{}

    mu        sync.Mutex      // 아래 여섯을 지킨다. 뜨거운 경로가 아니다
    ctx       context.Context // Run 이 채운다. 비행 중인 호출이 이것을 쓴다 (아래)
    accepting bool            // false 면 Refresh 가 전부 거부한다
    wg        sync.WaitGroup  // 도는 회차 하나만 여기 든다
    managed   map[CRKey]RDSRegistration
    wanted    map[CRKey]time.Time // CR 별 필요한 하한. 만족되면 지운다 (위)
    running   *rdsRun            // 지금 도는 회차. nil 이면 없다

    wake chan struct{} // 용량 1. 즉시 깨우는 신호
}

// rdsRun 은 도는 회차 하나다. **동시에 하나뿐이다** (아래).
type rdsRun struct {
    startedAt time.Time
    scope     []CRKey // 이 회차가 담는 CR. 시작 시점의 managed 다
}

// RDSRegistration 은 그 CR 에 대해 무엇을 물을지다.
// `Cluster` 만으로는 Blue/Green describe 를 건너뛸지 알 수 없다.
type RDSRegistration struct {
    Cluster          string
    BlueGreenEnabled bool // false 면 그 CR 의 B/G describe 만 뺀다
}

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
    Every    time.Duration // --rds-api-interval
    Timeout  time.Duration // --rds-api-timeout
    Rate     float64       // --rds-api-per-second
    Burst    int
    Inflight int // 동시 비행 상한
}
```

#### 수명은 leader context 하나다

**`Stop()` 을 두지 않는다.** 이 워커는 CR 과 함께 뜨고 지는 것이 아니라 **leader 인 동안 하나**다. `Register`·`Unregister` 는 도는 대상 목록만 바꾸고 워커를 켜거나 끄지 않는다.

```text
leader runnable 시작   ->  Run(leaderCtx)
                           주기 루프가 돌고 Refresh 접수가 열린다

leaderCtx 취소         ->  신규 접수부터 닫는다
                       ->  비행 중인 갱신의 ctx 가 취소된다
                       ->  승인된 goroutine 을 전부 기다린다
                       ->  Run 이 반환한다
```

**`Run` 이 반환한 뒤에는 이 워커가 캐시를 더 쓰지 않는다.**

#### 신규 갱신을 먼저 닫아야 한다

`WaitGroup` 은 `Wait` 가 도는 중에 `Add` 하면 계약 위반이다.

```text
종료      mu 를 잡는다  ->  accepting=false  ->  **mu 를 푼다**  ->  cancel  ->  wg.Wait
Refresh   mu 안에서 accepting 확인 + wg.Add 까지 끝내고 **락을 푼 뒤** goroutine 시작
```

**`Wait` 를 락 안에서 하면 교착이다.** 비행 중인 goroutine 이 끝나려면 `pending` 을 지워야 하고 그것도 `mu` 를 잡는다 — 종료가 `mu` 를 쥔 채 기다리면 그 goroutine 이 락을 못 얻고 `wg.Done` 도 영영 안 온다.

#### 새 CR 은 다음 주기를 기다리지 않는다

`Register` 는 **그 CR 몫의 첫 조회를 즉시 깨운다.** 주기가 5분이므로 그냥 두면 새 CR 이 최악 5분 동안 RDS 사실 없이 돈다.

**`Unregister` 뒤에 도착한 갱신 결과는 버린다.** `managed` 에 없는 CR 의 결과는 쓸 자리가 없다 — 그 CR 의 캐시 항목은 코디네이터가 이미 지웠다 ([observe-coordinator.md](observe-coordinator.md)).

#### `ctx` 를 struct 가 드는 이유

`Refresh` 는 `ctx` 를 인자로 받지 않는다 — 부르는 쪽은 control 틱이고 그 틱의 수명은 이 갱신과 무관하다. **비행 중인 호출이 써야 할 것은 leader 의 수명**이므로 `Run` 이 그것을 struct 에 넣어 둔다.

**없으면 취소가 안 닿는다.** `cancel` 만 들고 `ctx` 를 안 들면 SDK 호출에 넘길 것이 없어, leader 를 잃은 옛 워커가 나중에 캐시를 쓸 수 있다.

#### 비행 중인 갱신에 상한을 둔다

토큰 버킷은 **호출 시작률**만 제한한다. 갱신 하나가 체인 여러 호출을 돌고 CR 이 여럿이면 **이미 시작된 것이 동시에 여럿** 살아 있을 수 있다.

`inflight` 채널이 그 수를 막는다. **꽉 차 있으면 `Refresh` 는 `pending` 만 세우고 돌아온다** — 자리가 나면 그때 돈다.

### 호출 규율

> 락을 기다리지 않는다. 타임아웃을 넘겨 틱을 붙들지 않는다. **낡은 캐시를 새 관측인 척 넘기지 않는다.**

토큰을 못 얻으면 즉시 `Busy` 로 돌아온다 ([ADR 0007](decisions/0007-rds-central-worker-token-bucket.md)).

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
| `TestRDSBusyIsNotFailure` | 토큰 부족은 실패가 아니라 사실이다 |
| `TestRDSStopRejectsNewSubmissions` | `accepting=false` 뒤의 `Refresh` 는 전부 거부 |
| `TestRDSStopWaitsWithoutHoldingLock` | 비행 중인 완료가 락을 얻어 끝난다 — 교착이 없다 |
| `TestRDSRunReturnsAfterInflightDone` | `Run` 반환 뒤에는 캐시를 더 쓰지 않는다 |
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
| `TestRDSTokenPerHTTPRequest` | 페이지마다 한 장을 쓴다 |
