# 관측 중재

**이 문서가 답하는 질문**: 관측이 충돌하거나 없을 때 무엇을 진실로 삼는가.

장르: 규범 · 수명: 거의 불변 · 분량 상한 150줄

관측 소스의 실행 주체·주기는 [../runtime/concurrency.md](../runtime/concurrency.md)가 소유한다. 이 문서는 **그 결과를 어떻게 믿을지**만 다룬다.

***

## writer 권위는 SQL discovery다

`aurora_replica_status()`가 writer를 정한다. monitor 프로브는 writer를 확정하지 못한다.

**이유**: pg-jdbc나 aws-wrapper 같은 드라이버는 `pg_is_in_recovery()`로 role을 인지한다. 드라이버는 **가용한** writer/reader를 골라야 하므로 그게 맞다. 이 프로젝트는 **연결 프록시 계층**이라 다르다 — writer는 가용하든 아니든 backend에 항상 유지해야 한다. 재시작이나 장애 중에는 프로브가 writer에 닿지 못하는데, 그렇다고 writer가 아닌 것이 아니다.

monitor가 수집하는 writer 롤 정보는 확정에 쓰지 않는다. \
*(블루그린 상황에서는 Green Writer가 쓰기 개방되었는지 확인하는 근거로 쓴다)*

***

## discovery 타겟 선정

| 상황                   | 타겟                                                                 |
| -------------------- | ------------------------------------------------------------------ |
| 모니터 타겟 지도 없음 (최초 시작) | **cluster endpoint**                                               |
| 지도 있음                | **writer instance endpoint 1** + **reader instance endpoint 랜덤 1** |
| 1 member 클러스터        | reader가 곧 writer이므로 reader 쪽은 돌지 않는다                               |

***

## 신선도 — 소스마다 성격이 다르다

### SQL discovery: Aurora 내부 시각으로 쿼리에서 거른다

```sql
SELECT * FROM aurora_replica_status()
WHERE EXTRACT(EPOCH FROM (NOW() - last_update_timestamp)) <= 180
   OR last_update_timestamp IS NULL
   OR session_id = 'MASTER_SESSION_ID';
```

`NOW()`와 `last_update_timestamp`는 **Aurora 쪽 시계**다. operator가 언제 관측했는지와 무관하다.

**operator 쪽 유효기간은 두지 않는다.** 마지막으로 성공한 discovery 결과를 그대로 믿는다. 시계를 하나로 유지하기 위해서다.

### monitor: 우리 관측이므로 우리 시계가 필요하다

discovery와 달리 monitor 결과에는 Aurora가 붙여 주는 시각이 없다. 그리고 **워커가 조용히 멈추면 캐시에 낡은** **`healthy`가 남아 control이 그것을 계속 믿는다** — 가장 위험한 실패 모드다.

따라서 monitor 캐시 항목은 최소한 다음을 갖는다.

* 프로브 **시작 시각**

* **결과 도착 시각**

* 결과 (healthy · unreachable · timeout · read-only 등)

결과 도착 시각이 stall 임계를 넘으면 그 항목은 **"모름"으로 강등**한다. *(임계값 미정 — 프로브 주기와 타임아웃에서 유도한다)*

***

## Blue/Green switchover 감지

**주 경로는 메타데이터 함수다.**

```sql
SELECT id, endpoint, port, role, status, update_stamp, version FROM get_blue_green_fast_switchover_metadata('');
-- endpoint · port · role(SOURCE|TARGET) · status · version · update_stamp
```

가장 빠르게 대응할 수 있다. **Blue writer와 Green writer 양쪽을 동시 병렬로** 쿼리한다 — 함수 지원 여부가 인스턴스 단위이기 때문이다. Blue가 미지원 버전인데 Green이 지원 버전일 수 있고, 그 반대도 가능하다. **어느 한쪽에서만 결과가 나와도 감지된다.**

**양쪽 다 미지원이면** 아래 경로를 쓴다.

```text
준비 --(Blue writer 쓰기 잠김)--> 의심 --(RDS immediate)--> 확정
```

**의심은 phase가 아니다.** RDS immediate가 같은 틱 안에서 동기로 끝나므로([ADR 0004](../decisions/0004-workers-observe-tick-decides.md)), 의심에서 확정까지 한 틱에 도달한다. [state.md](state.md)의 *"`Started`와* *`Done`이 같은 틱에 끝날 단계는 phase로 만들지 않는다"* 가 그대로 적용된다.

**의심을 CR에 커밋하지 않는다.** immediate가 실패하면 저장하는 대신 다음 틱에 같은 관측(Blue writer 쓰기 잠김)에서 다시 재유도한다. 커밋하면 확정 커서와 의심 커서 두 종류가 생기고, 의심이 틀렸을 때 **후퇴가 발생한다** — [ADR 0006](../decisions/0006-phase-is-a-transition-cursor.md)이 금지하는 것이다.

Green writer의 쓰기 개방 여부는 monitor가 수집한다. 준비모드에서는 monitor 주기가 1s로 가속된다.

***

## 관측 실패와 관측 부재는 다르다

이 구분을 놓치면 재시작 직후 빈 캐시를 "전부 unhealthy"로 오독해 reader를 전부 빼버린다.

| 상태                                        | 성격     | control 입장        |
| ----------------------------------------- | ------ | ----------------- |
| 결과 있음 — healthy                           | 근거     | 판단한다              |
| 결과 있음 — timeout · unreachable · read-only | **근거** | 판단한다 (unhealthy로) |
| 결과 없음 — 미관측 · stall 강등                    | **부재** | 판단하지 않는다          |

타임아웃은 "근거가 없는 것"이 아니라 **"백엔드에 문제가 있다는 근거"** 다. 실제로 DB에 문제가 있을 때 연결과 쿼리가 지연·타임아웃되기 때문이다. [I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)의 구체적 모습이다.

***

## health 게이트 — 한 번의 실패로 타겟을 빼지 않는다

잠깐의 DB 부하로 인한 지연·실패는 언제든 일어난다. 그때마다 backend를 흔들면 안 된다. **장기적인 실패만** 타겟에서 뺀다.

판정은 **연속 횟수와 지속 시간을 AND로 묶는다.** 횟수만 보면 1s 주기(준비모드)에서 3회가 3초라 지나치게 민감하고, 시간만 보면 단발 실패 후 시간만 흘러도 걸린다. 사용자가 환경에 맞게 강도를 조절한다.

| 파라미터                 | 의미       | 기본값 | 언제 세나             |
| -------------------- | -------- | --- | ----------------- |
| `unhealthyThreshold` | 연속 실패 횟수 | 3   | 항상                |
| `unhealthyDuration`  | 실패 지속 시간 | 5s  | 항상                |
| `healthyThreshold`   | 연속 성공 횟수 | 3   | **unhealthy일 때만** |
| `healthyDuration`    | 성공 지속 시간 | 5s  | **unhealthy일 때만** |

**healthy 쪽은 복구 판정 전용이다.** 이미 healthy인 대상에는 적용하지 않는다 — 다시 넣을 것이 없기 때문이다.

판정에 **이력은 필요 없다.** 인스턴스당 네 값이면 되고 O(1)이다. 성공하면 실패 쪽을, 실패하면 성공 쪽을 리셋한다.

```text
consecutiveFailures · firstFailureAt
consecutiveSuccesses · firstSuccessAt
```

### 워커와 control의 경계

* **워커** — 프로브 결과와 **카운터 누적**까지. 관측의 집계이지 판정이 아니다

* **control** — 카운터를 임계값과 비교해 **결론짓는 것**. 임계값은 CR spec에 있고 그것을 읽어 판정하는 것은 control이다 ([I-7](invariants.md#i-7-판단-호출은-하나다))

워커가 임계값을 알면 정책이 두 곳으로 흩어진다. 워커는 두 카운터를 늘 같은 규칙으로 누적하고 적당한 상한에서 멈추기만 한다(무한 증가 방지). **"지금 unhealthy인가"를 알아야 하는 쪽은 control뿐이며**, healthy 임계를 복구 상황에만 적용하는 것도 control의 판정이다. 워커가 상태를 알 필요가 없으므로 control이 캐시에 쓰는 경로를 만들지 않는다.

**재시작하면** 카운터는 0에서 시작한다. 그동안은 미관측이라 판단하지 않고([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)) 기존 구성이 유지된다. `unhealthyThreshold × 주기`만큼 늦어질 뿐이다.

> **프로브 이력 보관은 스펙에 넣지 않는다.** 판정 경로와 무관하며, 디버깅과 status 페이지 표시를 위한 **옵셔널 기능**이다. 나중에 넣는다면 개수가 아니라 **시간 기반 보존** + 용량 상한으로 잡는다 — 프로브 주기가 10s/1s로 바뀌므로 고정 개수는 커버 범위가 10배 달라진다.

***

## "근거가 부족하다"의 정의

아래 중 하나라도 해당하면 그 판단에 필요한 근거가 부족한 것이다.

* 모든 discovery 소스에서 연결/쿼리 타임아웃 또는 에러

* freshness 필터 후 결과가 0행이거나 `MASTER_SESSION_ID` 후보가 없음

* 이전 틱 이후 캐시에 판단 근거가 도착하지 않음

* monitor 항목이 미관측이거나 stall로 강등됨

근거가 부족할 때의 동작은 [I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)이 정한다 — **판단하지 않는다.**
