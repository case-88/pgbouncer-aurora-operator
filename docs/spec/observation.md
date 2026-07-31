# 관측

**이 문서가 답하는 질문**: 각 소스가 무엇을 던지고 무엇을 받는가.

장르: 규범 · 수명: 소스가 바뀔 때

받은 것을 **어떻게 믿을지**는 [evidence.md](evidence.md), 그것이 **언제 목록을 바꾸는지**는 [gates.md](gates.md), **누가 언제 관측하는지**는 [../runtime/concurrency.md](../runtime/concurrency.md)가 정한다. 이 문서는 그 앞의 사실 — **무엇이 실제로 오가는가** — 만 다룬다.

이 문서가 없으면 시나리오의 "프로브 결과", "green 좌표" 같은 말이 아무것도 가리키지 못한다.

**소스는 다섯이다** — SQL discovery · monitor 프로브 · Blue/Green 메타데이터 함수 · RDS API · **Kubernetes**.

---

## 공통 규칙

### 실패는 결과에 담는다

어느 소스도 실패를 `error`로 위로 던지지 않는다. 실패·타임아웃·부분 관측은 **그 소스의 결과 타입 안에 사실로** 담긴다 ([I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)).

### "돌았다"와 "있다"를 가른다

조회가 확정적으로 돌았는지와, 그 결과 대상이 존재하는지는 **다른 사실**이다.

```text
Checked=false                →  모른다 (조회가 실패했다)
Checked=true  · Exists=false →  없다   (확정적으로 사라졌다)
```

이 둘을 뭉개면 일시적인 API 오류가 "삭제됨"으로 읽힌다.

### live와 cached를 가른다

내구 캐시에서 되살린 값도 판단에 쓰지만, **새 멤버를 받아들이는 것은 live 관측만** 할 수 있다. 캐시는 연속성을 지킬 뿐 새 사실을 증명하지 못한다.

---

## SQL discovery

### 대상

| 상황 | 접속 대상 |
|---|---|
| 타겟 지도 없음 (최초) | cluster endpoint |
| 지도 있음 | **writer 인스턴스 endpoint 1** + **reader 인스턴스 endpoint 랜덤 1** |
| 1 member | reader 쪽은 돌지 않는다 |

**인스턴스 endpoint로 가는 이유는 아래 두 master 문제 때문이다.** cluster endpoint로 물으면 누가 답했는지 특정할 수 없어 중재의 가장 강한 근거를 잃는다.

### 던지는 것

같은 연결에서 두 번 묻는다. **순서가 중요하다** — 신원을 먼저 확보해야 뒤 결과를 해석할 수 있다.

```sql
-- ① 답하는 인스턴스의 신원
SELECT aurora_db_instance_identifier();

-- ② 토폴로지
SELECT server_id,
       CASE session_id WHEN 'MASTER_SESSION_ID' THEN 'writer' ELSE 'reader' END AS role,
       durable_lsn, cpu, last_update_timestamp
FROM aurora_replica_status()
WHERE EXTRACT(EPOCH FROM (NOW() - last_update_timestamp)) <= 300
   OR last_update_timestamp IS NULL
   OR session_id = 'MASTER_SESSION_ID';
```

**stale 컷오프 300초는 상수다.** `NOW()`도 `last_update_timestamp`도 Aurora 쪽 시계이므로 operator가 언제 관측했는지와 무관하다 — 시계를 하나로 유지하기 위해 필터를 SQL에 둔다.

### 받는 것 — `DiscoveryEntry`

```go
type DiscoveryEntry struct {
    Ran            bool              // 이번 패스에 이 lane 이 돌았는가
    Err            string            // 비어 있지 않으면 아래 값들은 무의미
    Source         ObservationSource // live | cached
    ObservedAt     time.Time
    Endpoint       string            // 접속한 주소
    ServerIdentity string            // ① 의 결과 — 답한 서버가 자기라고 말한 이름
    Writer         string            // 중재 결과 (아래)
    Readers        []string          // 정렬된 목록
    Endpoints      map[string]string // instance -> endpoint
    Port           int32
    Rows           []ReplicaRow      // 중재의 원본. 왜 그 writer 인지 설명한다
}

// ReplicaRow 는 aurora_replica_status() 한 행이다. 필터를 통과한 것만 담긴다.
type ReplicaRow struct {
    ServerID   string
    Role       Role       // writer | reader
    DurableLSN uint64
    CPU        float64
    UpdatedAt  *time.Time   // last_update_timestamp — 로컬 행은 NULL 이다
}

type ObservationSource string
type Role string

const (
    SourceLive   ObservationSource = "live"
    SourceCached ObservationSource = "cached"
)

const (
    RoleWriter Role = "writer"
    RoleReader Role = "reader"
)
```

**`UpdatedAt`이 포인터인 것이 중재의 핵심이다.** 로컬 행의 `last_update_timestamp`는 **NULL**이므로 zero time과 구별되어야 한다 — 그것을 "가장 오래된 값"으로 읽으면 **자기 자신에 대해 답한 가장 강한 근거가 시각 비교에서 진다**(아래).

**`Rows`를 버리지 않는다.** `Writer` 하나만 남기면 *"왜 그것이 writer인가"*를 사후에 설명할 수 없다. 두 master 행 중재는 오판 시 원인을 알아야 하는 자리이고, **필터를 통과한 행만 담으므로 크기는 멤버 수에 비례한다.**

`Source`·`Role`을 `string` 대신 이름 있는 타입으로 두는 것은 **`"writer"`를 오타 낸 코드가 컴파일되지 않게** 하려는 것이다 (E1).

**`Role`은 Aurora 인스턴스 역할과 워크로드 역할에 같은 타입을 쓴다.** 둘이 1:1로 대응하는 것이 이 operator의 설계 자체이므로([ADR 0001](../decisions/0001-fixed-two-dataplanes.md)) 타입을 나누면 매 경계에서 변환만 늘어난다 — `KubeEntry.Workloads[RoleWriter]`와 `row.Role == RoleWriter`가 같은 축을 가리킨다.

### failover 때 실제로 보이는 것

2멤버 클러스터에 `rds failover-db-cluster`를 걸고 300ms 간격으로 594회 관측한 결과다.

```text
t=0       pg-poc-2 writer · pg-poc-0 reader
t=+22s    새 writer 가 관측된다 — 구 writer 는 행에서 사라진 상태
t=+32s    구 writer 가 행으로 돌아온다        <- 부재 약 11.9초
```

세 가지가 여기서 나온다.

- **구 writer는 행에서 빠진다.** master 행으로 남아 있지 않는다
- **그동안 reader 목록이 빈다** — 약 10.5초간 클러스터가 1멤버로 보인다. [I-11](invariants.md#i-11-reader-풀은-비지-않는다)이 가정이 아니라 **매 failover마다 발동하는 자리**다
- 구 writer 부재 약 11.9초는 기존 실측 범위(8.8\~13.7s)와 일관된다

관측 왕복은 같은 VPC 안에서 p50 21ms · p95 32ms였고, **닿지 않는 대상에 붙다 실패하는 데 약 1.3초**가 들었다. `--discovery-timeout`이 그 위에 서 있다.

### 두 master 행 중재

**Aurora는 master 행을 두 개 반환할 수 있다.** 구 writer가 아직 남아 있을 때 그렇다.

**위 실측에서는 나오지 않았다.** 깨끗한 API failover 594회 관측 중 0회이며, 구 writer는 master로 남는 대신 행에서 빠졌다. 옛 버전의 버그로 보이나 그 조건을 특정하지 못했으므로 **중재 규칙은 유지한다** — 나오지 않으면 걸리지 않고, 나올 때 없으면 writer를 잘못 고른다.

```text
① server_id == ServerIdentity 인 master 행이 있으면 그것이 writer   ← 가장 강하다
② 없으면 last_update_timestamp 가 가장 최신인 master 행
③ 동률이면 server_id 사전순
```

①이 가장 강한 이유는 **로컬 행의 timestamp가 NULL**이라 시각 비교로는 이길 수 없기 때문이다. 자기 자신에 대해 답하는 인스턴스보다 확실한 근거는 없다.

writer로 뽑힌 것은 readers에서 제거한다.

여기서 만드는 것은 **후보 목록**이다. 실제로 backend에 들어갈지는 게이트와 시나리오가 정한다.

### desired host를 만드는 법

`endpointDomain`은 **cluster prefix를 뺀 접미사**다. 여기서 셋이 나온다.

```text
instance  server_id  + "."          + endpointDomain     ← backend host 는 이것
writer    clusterName + ".cluster-"    + endpointDomain
reader    clusterName + ".cluster-ro-" + endpointDomain
port      spec.discovery.port
```

**`server_id` 자체를 host로 쓰지 않는다.** 도메인을 붙여 조합한다. `Endpoints` 맵이 그 조합의 결과이며, 목록을 만드는 쪽은 이 맵을 쓴다.

**cluster 엔드포인트는 backend host로 쓰지 않는다.** 이름이 가리키는 실체가 바뀌므로 게시하면 우리가 통제하지 못한다 — 그것을 대체하는 것이 이 operator의 존재 이유다. 쓰는 곳은 **Blue/Green 2차 점프 판정** 하나다. cluster writer 이름이 green 주소를 내놓는 시점이 이름 정상화의 신호다 ([bluegreen.md](bluegreen.md)).

---

## monitor 프로브

### 던지는 것

```sql
SELECT pg_is_in_recovery(),
       current_setting('transaction_read_only'),
       aurora_db_instance_identifier(),
       coalesce(host(inet_server_addr()), ''),
       inet_server_port();
```

### 받는 것 — `HostCheck`

```go
// HostCheck 는 프로브 한 번의 원시 결과다. 만들어진 뒤 바뀌지 않는다.
type HostCheck struct {
    Reachable       bool          // 우리가 물어본 대상에 닿았는가
    InRecovery      bool          // pg_is_in_recovery()
    ReadOnly        bool          // transaction_read_only == 'on'
    Identity        string        // aurora_db_instance_identifier()
    Address         string        // 서버가 스스로 보고한 IP
    Port            int32
    AddressVerified bool          // 그 IP:port 로 직접 dial 해 확인했는가 (아래)
    Latency         time.Duration
    Err             string        // 비어 있지 않으면 위 값들은 무의미
}
```

`Err`가 `error`가 아니라 `string`인 것은 [I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)이다. **실패는 위로 던지는 것이 아니라 결과에 담기는 사실이고**, 캐시 항목이 불변 복사본이어야 하므로 값 타입이어야 한다.

`Port`가 `int32`인 것은 RDS `Endpoint.Port`와 CRD가 그 폭이기 때문이다 — 경계마다 변환하지 않는다.

> **`Reachable=false`인데 `Identity`가 채워져 있으면 다른 인스턴스가 답한 것이다.**

신원 불일치는 `Reachable`을 내려서 표현한다(아래). 그래도 `Identity`가 남아 있으므로 *"응답은 왔지만 우리가 물어본 대상이 아니었다"*가 **필드를 늘리지 않고** 구별된다.

`inet_server_port()`는 **접속한 포트를 그대로 돌려준다.** 프로브만으로는 인스턴스의 실제 포트를 알 수 없으므로, 다른 포트를 쓰는 대상은 RDS의 `Endpoint.Port`가 필요하다.

### 프로브는 세 상태를 갖는다

`StartedAt`과 `ObservedAt`을 둘 다 들면 별도 플래그 없이 세 상태가 표현된다.

```text
둘 다 없음                 미관측
StartedAt > ObservedAt    진행 중 — 아직 답이 안 왔다
StartedAt < ObservedAt    완료 — 결과는 그 시각의 사실
```

`StartedAt`이 한참 전인데 `ObservedAt`이 따라오지 않으면 워커가 멈춘 것이다. [evidence.md](evidence.md)의 stall 판정이 이 비교다.

### IP는 두 번 확인해야 좌표가 된다

```text
① 엔드포인트로 프로브  →  Address 를 얻는다
② 그 IP:port 로 직접 다시 dial  →  응답하면 AddressVerified = true
```

**`AddressVerified`가 아니면 IP를 좌표로 쓰지 않는다.** 서버가 보고한 IP가 우리 쪽에서 도달 가능하다는 보장이 없기 때문이다 — 다른 네트워크 경로, `verify-full` TLS의 IP 거부 등. 그때는 엔드포인트 이름으로 폴백한다.

### 활성 좌표는 세 상태를 오간다

멤버마다 **지금 무엇으로 dial하는가**를 하나 들고 있다. 내구 상태다.

| 상태 | dial 대상 | 나가는 조건 |
|---|---|---|
| `DNSUnverified` | 엔드포인트 이름 | IP가 `AddressVerified` → `IPVerified` |
| `IPVerified` | **IP** | 주소 health가 무너짐 → `DNSFallback` |
| `DNSFallback` | 엔드포인트 이름 | IP가 다시 검증됨 → `IPVerified` |

새로 나타난 이름은 `DNSUnverified`에서 시작한다. **신원과 역할이 확인된 뒤에야 IP가 활성 좌표로 올라간다.**

#### 주소 health와 멤버 health를 나눈다

| 카운터 | 세는 것 | 무엇을 움직이는가 |
|---|---|---|
| 주소 health | **그 IP로** 닿았는가 | 좌표 강등·복귀만 |
| 멤버 health | **어느 좌표로든** 닿았는가 | backend 목록 |

IP로 실패하고 이름으로 성공하면 **좌표만 강등하고 멤버는 healthy로 남는다.** 나누지 않으면 IP 하나가 안 닿는다는 이유로 멤버를 backend에서 빼게 된다 — 실제로는 잘 살아 있는데 우리 쪽 경로만 막힌 경우다.

#### 교체 후보는 두지 않는다

옛 구현은 활성 IP를 붙든 채 새로 관측된 IP를 `candidate`으로 따로 들고, 횟수·지속 게이트를 통과해야 승격시켰다. **전환 중에 green 인스턴스가 죽어 다른 호스트에서 다른 IP로 뜨는 경우**를 위한 장치다.

없앤다. 이유는 두 가지다.

**하나 — 사슬이 길어진다.** 후보를 따로 관리하면 좌표마다 승격 게이트가 붙고, 이미 `클러스터 → 인스턴스 → IP`인 사슬에 판정이 하나 더 얹힌다. 100ms 창에서 그 지연이 곧 전환 지연이다.

**둘 — 붙들지 않으므로 대립이 없다.** 좌표는 미리 확정해 두는 것이 아니라 **host 목록을 바꾸는 그 틱에 고른다** ([../modules/control.md](../modules/control.md)). discovery는 계속 돌고 있으므로 새 IP는 자연히 타겟 지도에 들어오고 health 판정을 받는다. 점프 직전에 고르면 그 결과가 그대로 반영된다.

```text
                 옛 구조                     이 구조
전환 중 IP 변경   candidate 로 들고 게이트     타겟 지도에 그냥 추가
게시할 때        붙들던 좌표를 쓴다           그 시점 healthy 한 것을 고른다
```

창 중에 고른 IP가 그 뒤 죽으면 **`DNSFallback`이 받는다.**

### 연결 재사용 규율

프로브 연결은 패스를 넘어 재사용하되, 아래 셋 중 하나면 새로 dial한다.

| 조건 | 이유 |
|---|---|
| 재사용 한도 초과 또는 수명 초과 | |
| 재사용한 연결이 실패 | **멤버가 죽은 것인지 wire가 죽은 것인지** 한 번의 fresh dial로 가른다 |
| 재사용한 연결의 `Identity`가 이전과 다름 | **stale socket인지 endpoint가 옮겨간 것인지** 가른다 |

재사용한 wire는 DNS가 바뀌어도 옛 인스턴스를 계속 붙들 수 있다. **성공한 관측만 연결을 살려 둔다.**

### 신원이 다르면 도달로 치지 않는다

기대한 `Identity`와 다른 인스턴스가 답하면 그 결과는 **`Reachable=false`로 강등**한다. 응답 자체는 왔지만 우리가 물어본 대상이 아니다.

---

## Blue/Green 메타데이터 함수

### 던지는 것

```sql
-- ① 지원 여부 (버전 분기가 아니라 존재 확인)
SELECT to_regproc('pg_catalog.get_blue_green_fast_switchover_metadata') IS NOT NULL;

-- ② 상태와 좌표
SELECT endpoint, port, status
FROM pg_catalog.get_blue_green_fast_switchover_metadata(null)
WHERE role = 'BLUE_GREEN_DEPLOYMENT_TARGET'
LIMIT 1;
```

인자는 `null`로 호출할 수 있다 — wrapper 버전을 사칭할 필요가 없다.

**deployment가 없으면 ②는 에러를 돌려준다.** 함수는 멀쩡히 존재한다. 그 에러가 곧 "아직 없다"는 사실이다 ([bluegreen.md](bluegreen.md)).

### 받는 것 — `BlueGreenMetadataEntry`

```go
type BlueGreenMetadataEntry struct {
    Checked        bool           // 확인을 시도했는가
    Capable        bool           // 함수가 존재하는가 (준비모드에서 판정)
    Status         SwitchStatus   // TARGET 행의 상태. 모르는 값도 그대로 담는다
    TargetEndpoint string         // green 클러스터 엔드포인트
    TargetPort     int32
    ObservedAt     time.Time
    Err            string
}

type SwitchStatus string
```

**`Status`를 열거형으로 좁히지 않는다.** 문자열 그대로 담고 아는 값만 판정에 쓴다 — Aurora가 값을 늘렸을 때 **모르는 값을 조용히 오판하는 것이 파싱 실패보다 나쁘다** (아래 `Status` 절).

`Capable`이 관측마다 재판정되지 않는 것에 주의한다. 준비모드의 판정을 창 내내 그대로 쓴다.

### 부재의 종류를 가르지 않는다

이 함수는 두 지점에서 값을 주지 못한다.

| | 언제 | 왜 |
|---|---|---|
| 조회 실패 | 전환 중 | blue writer 인스턴스가 읽기 전용으로 잠기고(+8.6s) 곧 셧다운된다(+11.0s). **실측에서 이 구간에 간헐적으로 에러가 난다** |
| 빈 결과 | 전환 후 | 배포가 삭제되어 조회할 것이 없다 |

**둘을 구분하지 않는다.** 시나리오의 모든 단계가 메타데이터에 `OR` 대안을 갖고 있어, *"못 봤다"* 하나로 뭉개도 다른 쪽이 받는다 ([../scenarios/bluegreen.md](../scenarios/bluegreen.md)). 구분하려면 에러 문자열을 파싱해야 하고, **그것은 Aurora 버전이 바뀌면 조용히 깨진다.**

### `Capable=false`면 창 중에 호출하지 않는다

지원 여부는 **준비모드에서 판정하고, 스위치가 시작된 뒤에는 다시 묻지 않는다.** 미지원으로 판정된 인스턴스에는 창 중에 함수를 날리지 않는다 — 얻을 것이 없고 전환 중에 무의미한 에러만 만든다. 그 환경은 의심 경로로 간다.

판정이 **인스턴스 단위**인 것은 그대로다. blue가 미지원인데 green이 지원일 수 있으므로 양쪽을 따로 판정하고, 지원하는 쪽에만 묻는다 ([../runtime/concurrency.md](../runtime/concurrency.md)).

### `Status` 값 — RDS API와 어휘가 다르다

| 값 | 뜻 | AWS wrapper 단계 |
|---|---|---|
| `AVAILABLE` | 배포가 준비됨 | CREATED |
| `SWITCHOVER_INITIATED` | **스위치가 임박** | PREPARATION |
| `SWITCHOVER_IN_PROGRESS` | 전환 중 | IN_PROGRESS |
| `SWITCHOVER_IN_POST_PROCESSING` | **전환은 끝났고 정리 중** | POST |
| `SWITCHOVER_COMPLETED` | 완료 | COMPLETED |
| `SWITCHOVER_FAILED` | 실패 | — |

```go
const (
    SwitchAvailable        SwitchStatus = "AVAILABLE"
    SwitchInitiated        SwitchStatus = "SWITCHOVER_INITIATED"
    SwitchInProgress       SwitchStatus = "SWITCHOVER_IN_PROGRESS"
    SwitchInPostProcessing SwitchStatus = "SWITCHOVER_IN_POST_PROCESSING"
    SwitchCompleted        SwitchStatus = "SWITCHOVER_COMPLETED"
    SwitchFailed           SwitchStatus = "SWITCHOVER_FAILED"
)
```

**함수에만 있는 것**: `SWITCHOVER_INITIATED` · `SWITCHOVER_IN_POST_PROCESSING`
**RDS API에만 있는 것**: `PROVISIONING` · `INVALID_CONFIGURATION` · `DELETING`

둘은 보완적이다. **함수는 전환 구간이 세밀하고, RDS는 수명주기가 세밀하다.** 그래서 함수를 못 쓸 때 RDS로 대신하면 전환 중의 해상도를 잃는다 — 의심 경로가 거친 이유가 이것이다.

`SWITCHOVER_IN_POST_PROCESSING`은 **"전환은 끝났지만 이름과 DNS가 아직"** 인 구간을 정확히 가리킨다. 완료로 읽으면 안 된다.

**모르는 값은 관측하되 수명주기 판정에서 기권한다.** 값이 늘어나도 조용히 오판하지 않는다.

**TARGET 행이 green 클러스터 엔드포인트를 준다.** 이것이 target 쪽 SQL discovery의 1차 부트스트랩이고, RDS API는 그 대체 경로다.

**지원 여부는 인스턴스 단위이며 한 번 보고 끝내지 않는다.** green이 더 최신 Aurora면 그쪽만 지원일 수 있고, 준비모드 도중에 지원으로 바뀔 수도 있다.

---

## RDS API

**"세 개를 부른다"가 아니라 체인이다.** 앞 호출의 결과가 다음 호출의 인자가 된다.

### 평상시 — 두 호출

```text
DescribeDBClusters      filter db-cluster-id = spec.discovery.clusterName
  └─ DescribeDBInstances  filter db-cluster-id = 그 클러스터 이름
```

### Blue/Green — 세 호출

메타데이터 함수를 못 쓸 때 이 경로가 좌표를 만든다.

```text
DescribeBlueGreenDeployments   filter source = 우리 클러스터 ARN
  └─ DescribeDBClusters          target(과 source) ARN 으로
       └─ DescribeDBInstances      그 클러스터 이름으로
```

**한 주기에 최대 다섯 호출**이 된다 — core 둘 + Blue/Green 셋. [ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)이 "필요한 장수를 한꺼번에 확보한다"고 한 것이 이 숫자다. 중간에 토큰이 떨어지면 반쪽 그림이 남는다.

필터는 **값을 여러 개 받는다.** 관리 중인 식별자를 한 필터에 묶으면 **CR이 몇 개든 다섯 호출**이다 — core의 `db-cluster-id`뿐 아니라 Blue/Green의 `source` ARN과 target 조회도 마찬가지다.

**체인인 이유는 CR별이라서가 아니라 3의 결과가 4의 인자이기 때문이다.** target 클러스터 식별자는 Blue/Green 응답을 받아야 알 수 있다.

페이지네이션은 `Marker` + `MaxRecords`(100)로 돈다. **페이지가 여러 장이어도 한 관측이다** — 토큰은 체인 단계 수로 센다.

### 쓰는 필드

| API | 필드 |
|---|---|
| `DescribeDBClusters` | `DBClusterArn` · `DBClusterIdentifier` · `Endpoint`(writer) · `ReaderEndpoint` · `Port` · `DBClusterMembers[].IsClusterWriter` |
| `DescribeDBInstances` | `DBClusterIdentifier`(묶는 키) · `DBInstanceIdentifier` · `DBInstanceStatus` · `DBInstanceClass` · `Endpoint.Address` · `Endpoint.Port` · `AvailabilityZone` · **`DbiResourceId`** |
| `DescribeBlueGreenDeployments` | `BlueGreenDeploymentIdentifier` · `Source`(ARN) · `Target`(ARN) · `Status` · `SwitchoverDetails[]` |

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
    DeploymentProvisioning         DeploymentStatus = "PROVISIONING"
    DeploymentAvailable            DeploymentStatus = "AVAILABLE"
    DeploymentSwitchoverInProgress DeploymentStatus = "SWITCHOVER_IN_PROGRESS"
    DeploymentSwitchoverCompleted  DeploymentStatus = "SWITCHOVER_COMPLETED"
    DeploymentSwitchoverFailed     DeploymentStatus = "SWITCHOVER_FAILED"
    DeploymentInvalidConfiguration DeploymentStatus = "INVALID_CONFIGURATION"
    DeploymentDeleting             DeploymentStatus = "DELETING"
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

마지막 둘이 멤버 비대칭 사실이다 ([../scenarios/bluegreen.md](../scenarios/bluegreen.md)).

`INVALID_CONFIGURATION`과 `DELETING`은 **스위치가 오지 않는다**는 뜻이므로 준비모드를 벗는 근거다.

`Tasks[]`(`PENDING`·`IN_PROGRESS`·`COMPLETED`·`FAILED`)와 `StatusDetails`·`CreateTime`·`DeleteTime`도 온다.

### `DbiResourceId`는 감사용이다

인스턴스 이름은 Blue/Green에서 바뀌고 IP는 재시작하면 바뀔 수 있지만 `DbiResourceId`는 물리 인스턴스를 따라간다. 그래서 이름이 옮겨 다닌 뒤에 *"같은 물건이었나"*를 되짚을 수 있다.

**판정에는 쓰지 않는다.** 아래 `IsClusterWriter`와 같은 이유로 5분 주기라 실시간 판정에 못 쓴다. 신원 판정은 discovery의 `ServerIdentity`(3s)와 프로브의 신원 확인(10s)이 한다.

### writer는 클러스터 멤버십이 정한다

`DBClusterMember.IsClusterWriter`가 참인 멤버가 writer다. **이것은 SQL discovery의 writer 권위를 대체하지 않는다** ([ADR 0003](../decisions/0003-sql-discovery-is-writer-authority.md)) — 5분 주기라 실시간 판정에 쓸 수 없고, 메타데이터를 채우는 용도다.

### 받는 것 — `RDSEntry`

```go
// RDSEntry 는 CR 별이 아니라 전역이다 — 리전 벌크 조회의 결과 하나다.
type RDSEntry struct {
    Outcome    RDSOutcome            // 아래
    ObservedAt time.Time
    Duration   time.Duration
    Err        string                // Timeout/Failed 의 사유 — 사실이지 에러가 아니다
    FromCache  bool                  // 내구 캐시에서 되살렸는가

    Clusters  map[string]RDSCluster  // DBClusterIdentifier -> ...
    Instances map[string]RDSInstance // DBInstanceIdentifier -> ...
    BlueGreen map[string]BlueGreenObservation // 우리 클러스터 식별자 -> ...
}

const (
    RDSSuccess RDSOutcome = "Success"
    RDSBusy    RDSOutcome = "Busy"    // 티켓 거부 — 안 물어봤다
    RDSSkipped RDSOutcome = "Skipped" // 돌 필요가 없었다
    RDSTimeout RDSOutcome = "Timeout"
    RDSFailed  RDSOutcome = "Failed"
)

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
type RDSInstance struct {
    ClusterIdentifier string         // DBClusterIdentifier — 묶는 키
    Status            InstanceStatus // 판정에 쓰는 값은 deleting 하나뿐
    Class             string         // DBInstanceClass (예: db.t3.medium)
    Endpoint          string         // Endpoint.Address
    Port              int32          // Endpoint.Port
    AZ                string         // AvailabilityZone
    DBI               string         // DbiResourceId — 감사용. 판정에 쓰지 않는다
}

// InstanceStatus 값은 수십 가지이고 소문자다. 우리가 아는 것은 하나뿐이다.
const InstanceDeleting InstanceStatus = "deleting"
```

> **`Clusters`·`BlueGreen`이 맵인 것은 `RDSEntry`가 전역이기 때문이다.**

이전 초안은 `Writer string` 하나를 최상위에 뒀는데, **CR이 둘 이상이면 그 필드에 누구의 writer를 담을지 정할 수 없다.** 리전 벌크 조회를 CR별 스토어가 아니라 전역 하나로 둔 결정([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md))이 이 모양을 강제한다 — 조립이 자기 CR의 클러스터 식별자로 꺼낸다.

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
    Status                  DeploymentStatus // 아래 — SwitchStatus 와 다른 타입이다
    Relations               []BlueGreenSwitchoverRelation
    Partial                 bool             // 아래
}

// BlueGreenSwitchoverRelation 은 SwitchoverDetails 의 인스턴스 쌍이다. 감사 사실이다.
type BlueGreenSwitchoverRelation struct {
    SourceName string
    TargetName string
    Status     RelationStatus
}

type DeploymentStatus string
```

> **`DeploymentStatus`와 `SwitchStatus`는 다른 타입이다** (E1).

RDS API와 메타데이터 함수의 상태 어휘가 다르다 — 함수에만 `SWITCHOVER_INITIATED`·`SWITCHOVER_IN_POST_PROCESSING`이 있고, RDS에만 `PROVISIONING`·`DELETING`이 있다(아래 `Status` 절). **한쪽 값을 다른 쪽 자리에 넣는 코드가 컴파일되지 않게** 타입으로 가른다.

이 문서의 이전 초안이 정확히 그 실수를 했다 — 두 어휘가 같다고 적었고, 코드를 확인해서야 다르다는 것이 드러났다. **산문으로 경고하는 것보다 타입으로 막는 것이 값싸다.**

`SwitchoverDetails`에서 **클러스터 쌍은 건너뛴다** — 그 사실은 target 클러스터 describe가 이미 갖고 있다. 인스턴스 쌍만 남기며 ARN은 이름으로 줄인다.

**한쪽이 비어 있는 것도 사실이다.** `MISSING_SOURCE`·`MISSING_TARGET`은 멤버 비대칭을 뜻하므로 지우지 않고 남긴다 ([../scenarios/bluegreen.md](../scenarios/bluegreen.md)).

**`Partial`은 부분 관측 표시다.** relation이 가리키는 target 멤버가 실제 멤버 목록에 없으면 참이 된다 — 조회는 성공했지만 그림이 덜 맞춰졌다는 뜻이고, control이 그걸 알고 판단해야 한다.

`Relations`는 **감사 사실일 뿐이다.** 현재 target의 역할은 target 클러스터 describe와 직접 프로브가 정한다 — `SwitchoverDetails`는 생성 시점의 정적 값이라 그 뒤 양쪽에서 failover가 나면 어긋난다.

deployment는 **cluster ARN**으로 잇는다 — `Source`가 우리 클러스터 ARN인 deployment를 찾고, 그 `Target` ARN으로 green 클러스터를 조회한다.

**캐시가 스스로를 신선하게 만들면 안 된다.** `FromCache=true`인 결과로 신선도 시계를 다시 찍지 않는다. 그러지 않으면 낡은 캐시가 영원히 신선해진다.

### immediate는 전환 판정에만 쓴다

| 트리거 | 관측만으로 구별이 안 되는 것 |
|---|---|
| Blue/Green 시작 확정 | blue writer 쓰기 잠김이 스위치인가 다른 이유인가 |
| Blue/Green 종료 확정 | 메타데이터 함수가 없으면 전환이 끝났는지 알 길이 없다 |
| failover 창의 old writer | unhealthy가 재시작인가 **삭제**인가 |

셋 다 **전환이 진행 중일 때**이고, 셋 다 프로브와 discovery로는 답할 수 없는 질문이다.

**평상시 판단에는 쓰지 않는다.** 새 멤버 승인처럼 급하지 않은 것은 periodic 캐시로 한다 — immediate를 쏘면 틱이 ~1초 멈추므로, 기다려도 되는 일에 그 대가를 치를 이유가 없다.

### 호출 규율

> 락을 기다리지 않는다. 타임아웃을 넘겨 틱을 붙들지 않는다. **낡은 캐시를 새 관측인 척 넘기지 않는다.**

티켓을 못 얻으면 즉시 `Busy`로 돌아온다 ([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)).

**periodic이 실패하면 잠시 보류한다.** 곧바로 다음 주기에 다시 때리면 실패가 반복될 때 예산만 태운다.

---

## Kubernetes

세 갈래를 읽는다. 패스당 종류별 List 한 번이다.

```go
type KubeEntry struct {
    ObservedAt time.Time
    Workloads  map[Role]WorkloadObservation // writer | reader
    Published  map[Role]ConfigMapObservation
    Manager    ManagerObservation
}
```

**`Role`로 키를 잡는 것이 [ADR 0001](../decisions/0001-fixed-two-dataplanes.md)의 타입 표현이다.** 워크로드가 항상 둘이므로 이름 문자열이 아니라 역할이 키다 — 세 번째 워크로드를 넣으려면 이 타입부터 바꿔야 하고, 그때가 그 ADR을 supersede할 시점이다 (E1).

### ① 워크로드와 ack

Pod를 `pgbouncer-aurora.io/cluster` 라벨로 List하고 `pgbouncer-aurora.io/role`로 나눈다. Deployment는 `<cr>-<role>` 이름으로 Get한다.

**agent ack는 Pod annotation에 있다.** 계약이 정한 키에서 읽어 파싱하며, **파싱에 실패하면 ack가 없는 것으로 관측한다** — 실패를 위로 던지지 않는다.

```go
type WorkloadObservation struct {
    Pods       []PodObservation
    Deployment DeploymentObservation
}

type PodObservation struct {
    Name      string
    UID       string
    Ready     bool
    Deleting  bool // deletionTimestamp 가 있는가
    CreatedAt time.Time
    HasAck    bool          // 파싱까지 성공했는가
    Ack       contract.Ack  // HasAck=false 면 zero 다
}

type DeploymentObservation struct {
    Exists             bool
    DesiredReplicas    int32
    ReadyReplicas      int32
    UpdatedReplicas    int32
    AvailableReplicas  int32
    Generation         int64
    ObservedGeneration int64
    AgentInitImage     string
    AgentSidecarImage  string
}
```

**`HasAck`가 `Ack`와 따로 있는 이유는 파싱 실패다.** 파싱에 실패하면 **ack가 없는 것으로 관측**하고 실패를 위로 던지지 않는다 — 그러면 소비자가 zero 값을 *"generation 0을 적용했다"*로 오독할 수 있으므로 그것을 막는 불리언이 필요하다.

**Deployment가 없는 것은 에러가 아니다.** `Exists=false`라는 사실로 남는다.

`Generation`과 `ObservedGeneration`의 차이가 곧 "이 Deployment가 아직 반영되지 않았다"는 사실이다.

### ② 게시된 것

`<cr>-<role>` ConfigMap을 Get해 계약 키에서 desired를 파싱한다.

```go
type ConfigMapObservation struct {
    Exists      bool
    HasDesired  bool             // 파싱까지 성공했는가
    Desired     contract.Desired // 게시된 host 목록이 여기 있다
    PublishedAt time.Time        // annotation, RFC3339Nano
}
```

**없거나 파싱할 수 없으면 게시되지 않은 것으로 관측한다.** 다음 게시가 덮어쓸 것이므로 고쳐 읽으려 하지 않는다. `HasDesired`가 따로 있는 이유는 위 `HasAck`와 같다.

**이 관측이 [I-5](invariants.md#i-5-모든-시나리오는-멱등하다)의 눈이다.** control이 *"내가 게시하려는 것이 이미 게시되어 있는가"*를 이 값으로 비교하므로, 파싱 실패를 *"빈 목록이 게시되어 있다"*로 읽으면 **매 틱 재게시하는 루프**가 된다.

### ③ manager 자신

operator 자기 Pod를 읽고, **그 Pod의 ReplicaSet이 자기 Deployment의 최신 revision인지** 확인한다.

```go
type ManagerObservation struct {
    Observed       bool   // 읽기와 소유 확인이 됐는가
    Err            string
    Ready          bool   // Pod 가 Ready 인가
    Image          string // 실제로 도는 Pod 의 이미지 (Deployment 템플릿 값이 아니다)
    LatestRevision bool   // 그 Pod 의 ReplicaSet 이 최신인가
}
```

**넷이 모두 만족해야 agent 이미지 캠페인을 시작하거나 진행할 수 있다.** 롤아웃 중인 구버전 manager가 agent를 옛 이미지로 되돌리면 안 되기 때문이다. 어느 단계에서 실패하든 기권 사실로 남기며, 그래도 관측과 status 표시는 계속한다.

이것은 **토폴로지 입력이 아니다.** agent 이미지 기본값과 캠페인 안전에만 쓴다.

---

## 엣지와 레벨 — 프로브 결과는 두 모양으로 온다

프로브 결과를 "현재 값"으로만 보면 **전이를 놓친다.**

| | 무엇인가 | 무엇에 쓰나 |
|---|---|---|
| **엣지** | 완료된 샘플의 **시간순 스트림** | 전이 판정 — *"직전에 `read_only=false`였는데 지금 `true`"* |
| **레벨** | 현재 값의 뷰 | 현재 상태 판정 — *"지금 healthy한가"* |

Blue/Green 감지의 1조건이 정확히 엣지다. `read_only=true`만 보면 원래 read-only였던 인스턴스와 방금 잠긴 writer를 구별할 수 없다.

**카운터는 엣지로 정확히 한 번씩 전진한다.** 레벨을 매 틱 세면 같은 사실을 여러 번 세게 된다 — health 게이트의 연속 횟수가 틱 주기에 좌우되어 버린다.

**엣지는 전이가 아니라 샘플이다.** 상태가 바뀐 순간만 쌓으면 "10초째 계속 healthy"를 셀 수 없다.

```go
// Edge 는 완료된 샘플 하나다.
type Edge struct {
    At    time.Time
    Check HostCheck
}

// Level 은 엣지를 접은 요약. 지금 어떤 상태이고 얼마나 그러했는가.
type Level struct {
    Check HostCheck   // 마지막 프로브의 원시 결과
    Since time.Time   // 이 상태가 시작된 시각
    Count int         // 이 상태로 연속 관측된 샘플 수
}
```

**`Edge`가 `HostCheck` 전체를 나르는 것이 낭비가 아니다.** Go 문자열은 같은 원본에서 복사하면 헤더만 복사되므로, 600개 엣지가 같은 `Identity`를 들어도 실제 바이트는 하나다. 전이 판정에 필요한 필드만 골라 담으면 **디버깅에서 나머지를 잃는데, 얻는 메모리는 거의 없다.**

**`Level`은 `Reachable`로만 상태를 가른다.** `Since`·`Count`가 한 쌍뿐이므로 두 기준을 동시에 셀 수 없고, 그것을 세는 소비자는 게이트 하나다 ([gates.md](gates.md)).

그래서 **`ReadOnly` 전이는 `Level`이 아니라 엣지가 답한다.** Blue/Green 감지가 엣지를 필요로 하는 이유가 정확히 이것이다 — `Level`에 `ReadOnly` 카운터를 하나 더 붙이려는 유혹이 있지만, 그러면 **같은 사실을 두 모양으로 들고 둘이 어긋날 자리를 만든다.**

**`Since`와 `Count`가 게이트의 두 입력이다.** 게이트가 "연속 N회 AND M초"이므로 ([gates.md](gates.md)) 그 둘만 있으면 임계값 비교는 어디서든 할 수 있다.

**레벨이 엣지의 중복은 아니다.** 엣지는 60초까지만 보지만 `Since`는 5분째 이어지는 상태도 그대로 안다.

### 토큰과 ack

어디까지 반영했는지를 토큰이 표시한다.

```text
capture  →  판단  →  checkpoint 저장 성공  →  그때서야 ack
```

**checkpoint가 저장된 뒤에만 ack한다.** 그 전에 ack하면 재시작 시 그 사이의 엣지가 사라지고, 카운터가 세지 못한 전이가 생긴다.

### 엣지 버퍼는 이력이 아니다

| | 프로브 이력 | 엣지 버퍼 |
|---|---|---|
| 누가 읽나 | 사람 (디버깅·status) | **control** |
| 수명 | 수십~수백 초 | **ack하면 즉시 버린다** |
| 정상 크기 | 크다 | 틱 사이 샘플 수 — 보통 **1~2개** |
| 스펙에 들어가나 | 아니다, 옵셔널 ([gates.md](gates.md)) | **판정 경로다** |

**처리 대기열**이라고 읽는 편이 정확하다. 100ms 틱에 100ms 프로브면 매 틱 하나 받고 바로 ack한다. 쌓이는 것은 control이 멈췄을 때뿐이다.

### 상한은 구독별 · 시간 기반이다

- **구독별** — 인스턴스 하나가 폭주해도 다른 인스턴스의 엣지를 밀어내지 않는다. 워커를 타겟별로 격리한 것과 같은 이유다
- **시간 기반** — 프로브 주기가 모드마다 10s·1s·100ms로 바뀌므로, 고정 개수는 커버 시간이 100배 달라진다

**넘치면 그 사실을 남긴다.** 조용히 버리면 카운터가 틀린 줄도 모른다. 유실도 사실로 담아 control이 "이번 카운트는 못 믿는다"를 판단하게 한다 ([I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)).

사실 control이 분 단위로 멈추면 어떤 상한도 못 버틴다. **상한값보다 넘침 표시가 중요하다.**

#### 메모리 참고

샘플 하나는 **약 290 B**다(구조체 216 B + 매 프로브 새로 할당되는 `Identity`·`Address` + 여유). 구독에서 복사된 `Key`·`Endpoint`는 backing 배열을 공유하므로 추가 비용이 없다.

| CR 하나 | 보관 60초 | 보관 10초 |
|---|---|---|
| 평상시 · 인스턴스 4 (10s) | 7 KB | 1 KB |
| failover 창 · 인스턴스 4 (100ms) | 682 KB | 114 KB |
| B/G 창 · 인스턴스 8 × 좌표 2 + handoff 2 (100ms) | **3.00 MB** | 512 KB |

**보관은 60초다.**

짧게 잡으면 평상시가 무너진다. monitor 주기가 10초이므로 **10초 보관은 샘플 하나뿐**이고, 하나로는 전이를 볼 수 없다 — 엣지의 존재 이유가 사라진다. 60초면 여섯 개다.

비용은 평상시 **7 KB**다. 3 MB가 나오는 것은 Blue/Green 창뿐이고, 그 창은 CR별로 드물게 열린다. **평상시를 기준으로 잡고 창의 순간 비용을 감수하는 편이 맞다.**

---

## Snapshot에 담기는 것

조립이 위 전부를 한 값으로 복사한다.

| 묶음 | 내용 |
|---|---|
| 시각·자원 | `Now` · CR |
| **주기 사실** | `DiscoveryInterval` · `MonitorInterval` · B/G 타임아웃들 — **control이 순수 함수로 남으려면 주기도 인자여야 한다** |
| 트리거 | 업그레이드 트리거 · RDS immediate 출처 |
| manager | 자기 관측 |
| 프로브 | **엣지 · 레벨 · 토큰** |
| SQL | discovery · target discovery · 메타데이터 함수 |
| RDS | 관측 |
| Kubernetes | 워크로드 · 게시된 것 |

**주기가 Snapshot에 들어간다는 것이 중요하다.** control이 "이 관측이 낡았는가"를 판정하려면 정상 주기를 알아야 하는데, 그것을 밖에서 읽으면 순수성이 깨진다.

**target discovery는 source discovery와 독립이다.** 별도 lane이며 자기 deployment 신원을 반드시 갖는다.

---

## 프로브 타겟은 두 종류다

지금까지 타겟 지도는 인스턴스만 담았는데, **Blue/Green 창에서는 클러스터 엔드포인트도 프로브해야 한다.**

| 종류 | 무엇을 보는가 | 언제 |
|---|---|---|
| 인스턴스 엔드포인트 | 그 인스턴스의 health와 신원 | 항상 |
| **클러스터 엔드포인트**(blue writer·reader) | **DNS가 지금 어디를 가리키는가** | B/G 창 |

성격이 다르다. 앞은 "이 인스턴스가 괜찮은가"이고, 뒤는 "이 이름이 누구를 가리키는가"다.

클러스터 엔드포인트를 프로브해 **응답한 IP가 green의 IP와 같아지면 전환이 완료된 것**이다. cluster endpoint는 전환을 가장 늦게 따라오므로, 그것이 따라잡았다는 것이 곧 나머지가 다 끝났다는 뜻이다.

**같은 대상을 용도에 따라 반대로 쓴다** — 라우팅 좌표로는 쓰지 않고(창을 못 따라간다), 완료 신호로는 쓴다.

---

## 관측 계획

**계획은 control이 만들어 `Decision`에 실어 보낸다.** 코디네이터는 계획과 현재 워커 집합의 차이만 맞춘다 ([../modules/observe.md](../modules/observe.md)).

```text
ObservationPlan
  SourceDiscovery  bool                  blue 쪽 discovery 를 돌릴 것인가
  TargetDiscovery  *TargetDiscovery      green 쪽 — 대상 클러스터 엔드포인트
  MetadataFunc     bool                  B/G 메타데이터 함수를 돌릴 것인가
  Direct           []DirectSubscription  프로브 구독 목록
```

```text
DirectSubscription
  Key               { Lane, Member, Coordinate }   의미 키
  Endpoint, Port                                   물리 대상
  ExpectedIdentity                                 이 이름이 답해야 한다
  Cadence                                          이 구독의 주기
```

`Cadence`는 **CR 단위 모드에서 나온 값 하나**를 모든 구독이 함께 받는다. 가속은 CR 단위이기 때문이다.

### `handoff` lane은 전환 마무리에만 켠다

```text
lane=handoff  member=cluster:writer  coordinate=cluster     <cluster>.<domain>
lane=handoff  member=cluster:reader  coordinate=cluster-ro  <cluster>-ro.<domain>
```

`ExpectedIdentity`는 **비운다.** 누가 답하는지가 바로 이 구독이 알고 싶은 것이므로, 기대값을 두면 알고 싶은 사실이 도달 실패로 강등된다.

---

## 미확정

- **두 master 행이 나오는 조건** — 깨끗한 API failover에서는 재현되지 않았다(위). 강제 재부팅·네트워크 분리·Blue/Green 중 하나일 수 있고, 아니면 옛 버전에서만 나던 것일 수 있다. 조건을 모르면 **진 master 행을 reader로 볼지도 정할 수 없다** — 그 행이 무엇인지가 답을 정하기 때문이다

- **`live`/`cached` 규칙의 적용 범위** — "새 멤버 승인은 live만"이 discovery에만 적용되는지, monitor·RDS에도 같은 규칙이 필요한지
- **`Checked`/`Exists`를 어느 소스까지 적용할지** — B/G 조회에는 확실히 필요하다. discovery와 monitor에도 같은 구분이 필요한 자리가 있는지
- **멤버 health 합성의 구체 규칙** — **어디서 합성하는지는 정해졌다**(정제 단계, [../modules/control.md](../modules/control.md)). 좌표 둘이 서로 다른 시각에 성공했을 때 그것을 연속으로 볼지, 60초 엣지를 어떻게 겹칠지가 남았다
- **B/G 창에서 클러스터 엔드포인트 프로브의 주기** — 인스턴스 프로브와 같은 100ms인지
- **구독 우선순위를 유지할 것인가** — 옛 구현은 슬롯이 밀릴 때 전환 당사자를 먼저 찔렀다. 100ms 창에서 실제로 밀리는지 재고 나서 정한다
