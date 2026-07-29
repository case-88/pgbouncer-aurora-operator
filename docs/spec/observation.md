# 관측

**이 문서가 답하는 질문**: 각 소스가 무엇을 던지고 무엇을 받는가.

장르: 규범 · 수명: 소스가 바뀔 때 · 분량 상한 없음

받은 것을 **어떻게 믿을지**는 [evidence.md](evidence.md), 그것이 **언제 목록을 바꾸는지**는 [gates.md](gates.md), **누가 언제 관측하는지**는 [../runtime/concurrency.md](../runtime/concurrency.md)가 정한다. 이 문서는 그 앞의 사실 — **무엇이 실제로 오가는가** — 만 다룬다.

이 문서가 없으면 시나리오의 "프로브 결과", "green 좌표" 같은 말이 아무것도 가리키지 못한다.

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

### 받는 것

| 필드 | 뜻 |
|---|---|
| `Ran` | 이번 패스에 lane이 돌았는가 |
| `Err` | 실패 사유. 비어 있지 않으면 아래 값들은 무의미 |
| `Source` | `live` \| `cached` |
| `ObservedAt` | |
| `Endpoint` | 접속한 주소 |
| `ServerIdentity` | ①의 결과 — **답한 서버가 자기라고 말한 이름** |
| `Writer` | 중재 결과 (아래) |
| `Readers` | 정렬된 목록 |
| `Endpoints` | `instance → endpoint` 맵 |
| `Port` | backend 포트 |

### 두 master 행 중재

**Aurora는 master 행을 두 개 반환할 수 있다.** 구 writer가 아직 남아 있을 때 그렇다.

```text
① server_id == ServerIdentity 인 master 행이 있으면 그것이 writer   ← 가장 강하다
② 없으면 last_update_timestamp 가 가장 최신인 master 행
③ 동률이면 server_id 사전순
```

①이 가장 강한 이유는 **로컬 행의 timestamp가 NULL**이라 시각 비교로는 이길 수 없기 때문이다. 자기 자신에 대해 답하는 인스턴스보다 확실한 근거는 없다.

writer로 뽑힌 것은 readers에서 제거한다.

### desired host를 만드는 법

```text
host = server_id + "." + spec.discovery.endpointDomain
port = spec.discovery.port
```

**`server_id` 자체를 host로 쓰지 않는다.** 도메인을 붙여 조합한다. `Endpoints` 맵이 그 조합의 결과이며, 목록을 만드는 쪽은 이 맵을 쓴다.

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

| 필드 | 뜻 |
|---|---|
| `Reachable` | 쿼리가 성공했는가 |
| `InRecovery` | `pg_is_in_recovery()` |
| `ReadOnly` | `transaction_read_only == 'on'` |
| `Identity` | `aurora_db_instance_identifier()` |
| `Address` | **서버가 스스로 보고한 IP** |
| `Port` | |
| `LatencyMillis` | |
| `Err` | 실패 사유 |
| `AddressVerified` | 아래 |

`inet_server_port()`는 **접속한 포트를 그대로 돌려준다.** 프로브만으로는 인스턴스의 실제 포트를 알 수 없으므로, 다른 포트를 쓰는 대상은 RDS의 `Endpoint.Port`가 필요하다.

### IP는 두 번 확인해야 좌표가 된다

```text
① 엔드포인트로 프로브  →  Address 를 얻는다
② 그 IP:port 로 직접 다시 dial  →  응답하면 AddressVerified = true
```

**`AddressVerified`가 아니면 IP를 좌표로 쓰지 않는다.** 서버가 보고한 IP가 우리 쪽에서 도달 가능하다는 보장이 없기 때문이다 — 다른 네트워크 경로, `verify-full` TLS의 IP 거부 등. 그때는 엔드포인트 이름으로 폴백한다.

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

### 받는 것 — `MetadataFuncCheck`

| 필드 | 뜻 |
|---|---|
| `Checked` | 확인을 시도했는가 |
| `Capable` | 함수가 존재하는가 |
| `Status` | TARGET 행의 상태 |
| `TargetEndpoint` · `TargetPort` | **green 클러스터 엔드포인트** |
| `Err` | |

`Status`는 `describe-blue-green-deployments`와 같은 어휘를 쓴다 — `SWITCHOVER_IN_PROGRESS` · `SWITCHOVER_COMPLETED` · `SWITCHOVER_FAILED`.

**TARGET 행이 green 클러스터 엔드포인트를 준다.** 이것이 target 쪽 SQL discovery의 1차 부트스트랩이고, RDS API는 그 대체 경로다.

**지원 여부는 인스턴스 단위이며 한 번 보고 끝내지 않는다.** green이 더 최신 Aurora면 그쪽만 지원일 수 있고, 준비모드 도중에 지원으로 바뀔 수도 있다.

---

## RDS API

세 가지를 부른다. **리전 벌크로 한 번에** 돌며, 페이지네이션이 있다.

| API | 쓰는 필드 |
|---|---|
| `DescribeDBClusters` | `DBClusterArn` · `DBClusterIdentifier` · `Endpoint`(writer) · `ReaderEndpoint` · `Port` |
| `DescribeDBInstances` | `DBClusterIdentifier`(묶는 키) · `Status` · `Endpoint` · `Port` · `AvailabilityZone` · **`DbiResourceId`** |
| `DescribeBlueGreenDeployments` | `Source`(ARN) · `Target`(ARN) · `Status` |

### `DbiResourceId`가 유일한 불변 신원이다

인스턴스 이름은 Blue/Green에서 바뀌고 IP는 재시작하면 바뀔 수 있지만, **`DbiResourceId`는 물리 인스턴스를 따라간다.** 이름이 옮겨 다니는 상황에서 "같은 물건인가"를 판정할 유일한 근거다.

### 받는 것

**`RDSObservation`**

| 필드 | 뜻 |
|---|---|
| `Outcome` | `Success` \| `Busy` \| `Skipped` \| `Timeout` \| `Failed` |
| `ObservedAt` · `Duration` | |
| `Err` | `Timeout`/`Failed`일 때의 사유 — **사실이지 에러가 아니다** |
| `FromCache` | 내구 캐시에서 되살렸는가 |
| `Writer` | |
| `Instances` | `name → RDSInstance` |
| `BlueGreen` | 아래 |

데이터 필드는 `Success`일 때만 의미가 있다.

**`RDSInstance`** — `Status` · `Endpoint` · `Port` · `AZ` · `DBI`

**`BlueGreenObservation`**

| 필드 | 뜻 |
|---|---|
| `Checked` | 조회가 **양쪽(source·target) 다** 확정적으로 답했는가 |
| `Exists` | deployment가 있는가 — `Checked=true`일 때만 사실이다 |
| `DeploymentIdentifier` | |
| `TargetClusterIdentifier` | |
| `TargetWriterEndpoint` · `TargetReaderEndpoint` · `TargetPort` | green 부트스트랩 좌표 |

deployment는 **cluster ARN**으로 잇는다 — `Source`가 우리 클러스터 ARN인 deployment를 찾고, 그 `Target` ARN으로 green 클러스터를 조회한다.

**캐시가 스스로를 신선하게 만들면 안 된다.** `FromCache=true`인 결과로 신선도 시계를 다시 찍지 않는다. 그러지 않으면 낡은 캐시가 영원히 신선해진다.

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

## 미확정

- **`live`/`cached` 규칙의 적용 범위** — "새 멤버 승인은 live만"이 discovery에만 적용되는지, monitor·RDS에도 같은 규칙이 필요한지
- **`Checked`/`Exists`를 어느 소스까지 적용할지** — B/G 조회에는 확실히 필요하다. discovery와 monitor에도 같은 구분이 필요한 자리가 있는지
- **캐시 항목의 정확한 형태** — 위 결과 타입들이 캐시에 어떻게 담기는지. health 카운터 네 값([gates.md](gates.md))이 어디에 붙는지
- **`DbiResourceId`를 어디까지 쓸지** — 5분 주기 관측이라 실시간 판정에는 못 쓴다. Blue/Green 이름 교체 검증에는 필요해 보인다
- **B/G 창에서 클러스터 엔드포인트 프로브의 주기** — 인스턴스 프로브와 같은 100ms인지
