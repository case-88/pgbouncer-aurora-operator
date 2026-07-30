# 관측 중재

**이 문서가 답하는 질문**: 관측이 충돌하거나 없을 때 무엇을 진실로 삼는가.

장르: 규범 · 수명: 거의 불변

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

**인스턴스 endpoint로 가는 이유**는 `aurora_replica_status()`가 master 행을 두 개 돌려줄 수 있기 때문이다. cluster endpoint로 물으면 누가 답했는지 특정할 수 없어 중재의 가장 강한 근거를 잃는다 — 상세는 [observation.md](observation.md).

***

## 신선도 — 소스마다 성격이 다르다

### SQL discovery: Aurora 내부 시각으로 쿼리에서 거른다

```sql
SELECT server_id, CASE session_id WHEN 'MASTER_SESSION_ID' THEN 'writer' ELSE 'reader' END AS role, durable_lsn, cpu, last_update_timestamp
FROM aurora_replica_status()
WHERE EXTRACT(EPOCH FROM (NOW() - last_update_timestamp)) <= 300
   OR last_update_timestamp IS NULL
   OR session_id = 'MASTER_SESSION_ID';
```

`NOW()`와 `last_update_timestamp`는 **Aurora 쪽 시계**다. operator가 언제 관측했는지와 무관하다.

**operator 쪽 유효기간은 두지 않는다.** 마지막으로 성공한 discovery 결과를 그대로 믿는다. 시계를 하나로 유지하기 위해서다.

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

결과 도착 시각이 stall 임계를 넘으면 그 항목은 **"모름"으로 강등**한다. *(임계값 미정 — 프로브 주기와 타임아웃에서 유도한다)*

***

## Blue/Green 감지는 따로 있다

`aurora_replica_status()`는 **Blue/Green 스위치를 인지하지 못한다.** 다른 토폴로지 변경과 달리 이 전환은 writer 권위 소스에 나타나지 않으므로 전용 감지 경로를 쓴다 — [bluegreen.md](bluegreen.md).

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

## 이 규칙들은 틱의 한 단계다

산문으로 흩어진 규칙이 아니라 **`Decide` 안의 첫 단계**다 ([../modules/control.md](../modules/control.md)).

```text
Snapshot  ──evidence(snap, now)──▶  evidenceSet  ──▶  시나리오들
```

**시나리오는 `Snapshot`을 보지 못한다** — 정제된 사실만 받는다(E1). 그러지 않으면 같은 `Snapshot`에서 시나리오마다 게이트를 다시 세고 **서로 다른 결론에 도달할 수 있다.**

관측 결과가 언제 backend 목록을 바꾸는지는 [gates.md](gates.md)가 정한다. 이 문서는 그 앞까지 — 무엇을 사실로 받아들이는가 — 만 다룬다.

***

## "근거가 부족하다"의 정의

아래 중 하나라도 해당하면 그 판단에 필요한 근거가 부족한 것이다.

* 모든 discovery 소스에서 연결/쿼리 타임아웃 또는 에러

* freshness 필터 후 결과가 0행이거나 `MASTER_SESSION_ID` 후보가 없음

* 이전 틱 이후 캐시에 판단 근거가 도착하지 않음

* monitor 항목이 미관측이거나 stall로 강등됨

근거가 부족할 때의 동작은 [I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)이 정한다 — **판단하지 않는다.**
