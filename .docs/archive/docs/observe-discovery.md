# observe/discovery — SQL discovery

**이 문서가 답하는 질문**: discovery가 무엇을 묻고 무엇을 돌려주며 어떤 함수로 나뉘는가.

장르: 규범 · 수명: 소스가 바뀔 때

대응: `internal/observe/discovery.go`

***

## SQL discovery

### 대상

**클러스터 엔드포인트 둘에 고정한다.** lane 마다 워커 하나가 이 둘을 함께 든다(아래).

```text
<cluster>.cluster-<domain>      writer 쪽
<cluster>.cluster-ro-<domain>   reader 쪽
```

**인스턴스 엔드포인트로 가지 않는다.** 그러면 *"어느 인스턴스에 붙을지"* 를 먼저 판정해야 하고, 그 판정의 입력이 discovery 자신의 결과다 — 지도가 없으면 시작할 수 없다.

#### 이름이 바뀌는 성질이 여기서는 이득이다

backend 로 게시하면 통제를 잃는 그 성질이, **관측 대상으로는 알아서 현재 writer 를 따라간다.**

```text
failover  ->  연결 끊김  ->  재연결  ->  DNS 가 새 writer 를 준다
                                       -> 새 writer 자신에게 묻는다
```

reader 엔드포인트가 라운드로빈인 것도 이득이다 — **재연결마다 다른 reader 를 본다.**

#### 매 사이클 둘 다 동시에 던진다

**워커 하나가 연결 둘을 든다.** 사이클마다 두 엔드포인트에 **비동기로 동시에** 쿼리를 보낸다.

```text
타임아웃 안에 writer 가 답했다   ->  writer 결과를 쓴다
writer 가 실패했다              ->  reader 결과를 쓴다
둘 다 실패                      ->  결과 없음
```

**동시에 던지므로 두 결과의 관측 시각이 같은 사이클 안에 있다.** 그래서 *"어느 쪽이 더 최신인가"* 를 물을 필요가 없고, **평상시에는 writer 결과를 쓴다**는 규칙이 고정된다.

별도 워커로 두면 각자 주기로 돌아 시각이 어긋나고, 그러면 우선순위와 최신성이 서로 부딪힌다.

**failover 때 writer 엔드포인트가 답하지 않는 구간을 reader 가 그대로 덮는다** — 다음 사이클을 기다리지 않는다.

### 던지는 것

```sql
SELECT server_id, CASE session_id WHEN 'MASTER_SESSION_ID' THEN 'writer' ELSE 'reader' END AS role,
    durable_lsn, cpu, last_update_timestamp
FROM aurora_replica_status()
WHERE (last_update_timestamp >= NOW() - INTERVAL '5 minutes'
    OR last_update_timestamp IS NULL
    OR session_id = 'MASTER_SESSION_ID');
```

```text
 server_id |  role  | durable_lsn |    cpu    | last_update_timestamp
-----------+--------+-------------+-----------+------------------------
 pg-poc-0  | writer |  5095864451 | 18.079096 |
 pg-poc-2  | reader |  5095864446 | 34.177216 | 2026-07-31 09:50:00+00
```

**신원을 따로 묻지 않는다.** 답한 인스턴스가 누구인지는 판정에 쓰이지 않는다 — **master 행이 하나면 그것이 writer** 이고, 우리가 어디에 붙었는지와 무관하다.

**stale 컷오프 300초는 상수다.** `NOW()`도 `last_update_timestamp`도 Aurora 쪽 시계이므로 operator가 언제 관측했는지와 무관하다 — 시계를 하나로 유지하기 위해 필터를 SQL에 둔다.

### 받는 것 — `DiscoveryEntry`

```go
type DiscoveryEntry struct {
    Checked        bool              // 이번 패스에 이 lane 이 확정적으로 돌았는가
    Err            string            // 비어 있지 않으면 아래 값들은 무의미
    Source         control.ObservationSource // live | cached
    ObservedAt     time.Time
    Endpoint       string            // 결과를 준 엔드포인트
    From           contract.Role              // writer | reader — 어느 쪽이 답했나
    Writer         string            // 판정 결과 (아래)
    Readers        []string          // 정렬된 목록
    Endpoints      map[string]string // instance -> endpoint
    Port           int32
    Rows           []ReplicaRow      // 판정의 원본. 표시와 디버깅이 쓴다

    // 지금 목록에 없는 멤버와 얼마나 그러했나. **슬롯이 누적한다**
    // ([observe-cache.md](observe-cache.md)). 임계값 비교는 control 이 한다.
    Missing map[string]MissingLevel
}

type MissingLevel struct {
    Since time.Time // 처음 사라진 시각
    Count int       // 확정적으로 돈 패스 중 안 보인 횟수
}

// ReplicaRow 는 aurora_replica_status() 한 행이다. 필터를 통과한 것만 담긴다.
type ReplicaRow struct {
    ServerID   string
    Role       contract.Role       // writer | reader
    DurableLSN uint64
    CPU        float64
    UpdatedAt  *time.Time   // last_update_timestamp — 로컬 행은 NULL 이다
}

// 축 둘은 여기서 정의하지 않는다.
//   Role               contract 소유 — wire 에 실리고 셋 다 쓴다 ([contract.md](contract.md))
//   ObservationSource  control 소유 — 판정이 live/cached 를 비교한다 ([control.md](control.md))
// 여기 두면 control 이 observe 를 import 해야 한다 ([boundaries.md](boundaries.md)).
```

**`UpdatedAt` 이 포인터인 이유는 답한 인스턴스 자신의 행이 NULL 이기 때문이다.** zero time 으로 읽으면 *"1970년에 갱신됐다"* 가 되어 표시가 거짓말을 한다.

**`Rows` 를 버리지 않는다.** 표시와 디버깅이 쓴다 — 어느 행이 어떤 `durable_lsn` 과 `cpu` 로 왔는지가 남는다. **필터를 통과한 행만 담으므로 크기는 멤버 수에 비례한다.**

`Source`·`Role`을 `string` 대신 이름 있는 타입으로 두는 것은 **`"writer"`를 오타 낸 코드가 컴파일되지 않게** 하려는 것이다 (E1).

**`Role`은 Aurora 인스턴스 역할과 워크로드 역할에 같은 타입을 쓴다.** 둘이 1:1로 대응하는 것이 이 operator의 설계 자체이므로([ADR 0001](decisions/0001-fixed-two-dataplanes.md)) 타입을 나누면 매 경계에서 변환만 늘어난다 — `KubeEntry.Workloads[RoleWriter]`와 `row.Role == RoleWriter`가 같은 축을 가리킨다.

### failover 때 실제로 보이는 것

2멤버 클러스터에 `rds failover-db-cluster`를 걸고 300ms 간격으로 594회 관측한 결과다.

```text
t=0       pg-poc-2 writer · pg-poc-0 reader
t=+22s    새 writer 가 관측된다 — 구 writer 는 행에서 사라진 상태
t=+32s    구 writer 가 행으로 돌아온다        <- 부재 약 11.9초
```

세 가지가 여기서 나온다.

* **구 writer는 행에서 빠진다**

* **그동안 reader 목록이 빈다** — 약 10.5초간 클러스터가 1멤버로 보인다. [I-11](invariants.md#i-11-reader-풀은-비지-않는다)이 가정이 아니라 **매 failover마다 발동하는 자리**다

* 구 writer 부재 약 11.9초는 기존 실측 범위(8.8\~13.7s)와 일관된다

관측 왕복은 같은 VPC 안에서 p50 21ms · p95 32ms였고, **닿지 않는 대상에 붙다 실패하는 데 약 1.3초**가 들었다. `--postgres-timeout` 이 그 위에 서 있다.

### writer 를 고른다

```text
master 행이 하나      그것이 writer
그 외                 이 결과를 쓰지 않는다
```

**master 행이 없거나 여럿이면 판정하지 않는다.** 이상한 값이 왔을 때 억지로 고르면 틀린 쪽을 고를 수 있고, 그 대가가 read-only 인스턴스로 쓰기를 보내는 것이다 ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)).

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

**`Port`** **가 결과에 실리는 이유는 lane 마다 출처가 다르기 때문이다.**

```text
source lane   spec.discovery.port
target lane   Blue/Green 메타데이터의 TargetPort 또는 RDS Endpoint.Port
```

green 이 blue 와 같은 포트라는 보장이 없으므로, 조합한 host 와 그때 쓴 포트를 함께 들어야 한다.

**`server_id`** **자체를 host로 쓰지 않는다.** 도메인을 붙여 조합한다. `Endpoints` 맵이 그 조합의 결과이며, 목록을 만드는 쪽은 이 맵을 쓴다.

### 인스턴스 엔드포인트는 언제나 여기서 만든다

`DescribeDBInstances` 도 `Endpoint.Address` 를 준다 ([observe-rds.md](observe-rds.md)). 그런데 **좌표를 만들 수 있는 경로가 셋이다.**

```text
SQL discovery              server_id + endpointDomain
Blue/Green 메타데이터 함수   target 클러스터 엔드포인트
RDS API                    Endpoint.Address
```

**셋이 만든 값이 서로 다르면 같은 인스턴스가 다른 이름으로 목록에 들어온다.** 어느 경로가 답했는지에 따라 backend 가 달라지고, 그 차이는 재현되지 않는다.

**그래서 인스턴스 엔드포인트는 SQL discovery 하나가 만든다.** 다른 둘은 **클러스터 엔드포인트**를 준다 — 거기 붙어서 멤버를 알아내는 것이 discovery 의 일이고, 인스턴스 좌표는 그 결과다 ([bluegreen.md](bluegreen.md)의 사슬 ①②③).

**조합이 안전한 이유는 `endpointDomain` 을 우리가 짓지 않기 때문이다** — 붙어 있는 클러스터 엔드포인트에서 잘라 낸 접미사다. 그 이름으로 지금 실제로 연결이 되어 있으므로 도메인 부분은 관측된 사실이고, 앞에 붙는 것은 `aurora_replica_status()` 가 준 `server_id` 다. **양쪽 다 관측이고 우리가 만든 문자열이 아니다.**

> `Endpoints` 가 틀렸으면 프로브가 즉시 도달 실패로 잡는다. 조합 결과를 검증 없이 backend 에 넣지 않는다.

**cluster 엔드포인트는 backend host로 쓰지 않는다.** 이름이 가리키는 실체가 바뀌므로 게시하면 우리가 통제하지 못한다 — 그것을 대체하는 것이 이 operator의 존재 이유다. 쓰는 곳은 둘이다. **discovery 가 붙는 대상**(위)이고, **Blue/Green 2차 점프 판정**이다 — cluster writer 이름이 green 주소를 내놓는 시점이 이름 정상화의 신호다 ([bluegreen.md](bluegreen.md)).

***

***

## discovery 는 소스 하나다

워커 골격에서 discovery가 채우는 자리는 **"무엇을 묻는가"** 하나다.

```text
워커  ──연결과 ctx──▶  discovery 소스  ──DiscoveryEntry──▶  슬롯
```

그래서 이 파일에 루프도 정지도 없다. 그것들은 셋이 공유한다.

## 쿼리 하나가 한 사이클이다

**한 연결에 던지는 것이 하나다.** 그래서 *"같은 연결이어야 한다"* 도 *"순서가 계약이다"* 도 지킬 것이 없다 — **한 쿼리 안에서는 어길 방법이 없다.**

이전 초안은 신원을 따로 묻고 토폴로지와 짝을 맞추게 했다. 지금은 **신원을 아예 묻지 않으므로**(위) 맞출 짝이 없다.

> 규칙을 지우는 가장 좋은 방법은 **그 규칙이 성립할 자리를 없애는 것**이다.

***

## 순수한 것과 아닌 것을 가른다

```text
쿼리 실행        연결이 필요하다    소스 함수
판정             입력만 있으면 된다  순수
host 조합        입력만 있으면 된다  순수
```

**판정과 조합을 순수 함수로 떼는 이유는 그것이 판정이기 때문이다.** DB 없이 표 테스트로 전수 확인할 수 있어야 한다.

그리고 이 둘이 [ADR 0016](decisions/0016-recorded-not-authored-fakes.md)의 재생 대상이다 — 실측으로 남긴 행을 그대로 넣으면 fixture 가 우리 가정이 아니라 실제로 온 것의 사본이 된다.

***

## discovery 함수

**정본은** **`internal/observe/discovery.go`다.** 여기서는 무엇이 있어야 하는지와 계약만 정한다.

|       | 계약                                                   |
| ----------- | ---------------------------------------------------- |
| **접속 정보**   | 조립이 CR에서 만들어 넘기는 값. observe는 CR 타입을 모른다              |
| **소스**      | 연결·ctx·시각 → `DiscoveryEntry`. **쿼리 하나.** `error` 없음      |
| **판정**      | **행 목록** → writer 하나와 reader 목록. **순수**                |
| **host 조합** | 행 목록 + 도메인 → `instance -> host` 맵. **순수**            |

판정은 **행 목록을 정렬하지 않는다.** `Rows`는 \*"왜 그것이 writer인가"\*를 사후에 설명하는 근거이고, 정렬 같은 부수 효과로 순서가 바뀌면 그 설명이 관측된 순서와 달라진다.

host 조합은 **도메인이 비면 아무것도 만들지 않는다.** `"i-1."`은 어디에도 닿지 않으면서 목록에는 들어간다.

**cluster endpoint를 만들지 않는다.** 이름이 가리키는 실체가 바뀌는 주소를 backend로 게시하면 우리가 통제하지 못하고, 그것을 대체하는 것이 이 operator의 존재 이유다. cluster endpoint가 필요한 곳은 Blue/Green 2차 점프 판정 하나이고 그것은 resolve 가 본다 ([observe.md](observe.md)).

***

## lane 마다 워커 하나다

```text
source   blue 의 writer · reader 클러스터 엔드포인트 둘을 든다
target   green — Blue/Green 창에서만
```

**캐시 키는 `{CR, lane}` 이다.** 워커가 결과 하나를 내므로 슬롯도 하나다.

접속 정보가 다를 뿐 소스 함수는 하나다. green 좌표는 Blue/Green 메타데이터 함수나 RDS 체인이 준다.

***

***

## 미확정

*(없음)*

***

## acceptance

| 이름                                      | 잠그는 것                       |
| --------------------------------------- | --------------------------- |
| `TestPickWriter`                        | master 행 하나면 그것 |
| `TestFallsBackToReaderOnWriterTimeout`  | writer 가 실패하면 reader 결과를 쓴다 |
| `TestBothFailYieldsNothing`             | 둘 다 실패하면 결과가 없다 |
| `TestPickDoesNotMutateRows`             | 관측 순서가 보존된다                 |
| `TestEndpointsCompose`                  | `server_id + 도메인`           |
| `TestEndpointsEmptyDomainYieldsNothing` | 빈 도메인에서 host를 만들지 않는다       |
| `TestPickWriterAbstainsOnOddRows`       | master 행이 없거나 여럿이면 결과를 안 쓴다 |
