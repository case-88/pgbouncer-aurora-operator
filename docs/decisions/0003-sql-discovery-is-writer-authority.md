# 0003. writer 권위는 SQL discovery다

날짜: 2026-07-28 · 상태: 유효

## 맥락

writer가 누구인지 알려 주는 소스가 셋이다 — `aurora_replica_status()`, backend 직접 프로브, RDS API. 셋이 다른 답을 낼 수 있고, 특히 failover 직후와 재시작 직후에 갈린다.

흔한 접근은 드라이버가 하는 방식이다: 각 backend에 붙어 `pg_is_in_recovery()`로 role을 확인한다.

## 결정

`aurora_replica_status()`가 writer를 정한다. monitor 프로브는 writer를 확정하지 못한다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| 프로브의 `pg_is_in_recovery()`로 확정 | 드라이버는 **가용한** writer를 골라야 하므로 그게 맞지만, 이 프로젝트는 **연결 프록시 계층**이다. writer는 가용하든 아니든 backend에 항상 유지해야 한다. 재시작·장애 중에는 프로브가 writer에 닿지 못하는데, 그렇다고 writer가 아닌 것이 아니다 |
| RDS API를 권위로 | 5분 주기로도 충분한 메타데이터 소스이고, failover 감지 속도를 여기에 묶으면 전환이 느려진다. 호출량도 계정 단위 throttling에 걸린다 |
| 다수결 / 신선도 가중 | 세 소스의 관측 시점과 의미가 달라 비교 가능한 축이 없다. 규칙이 복잡해지는 만큼 틀렸을 때 원인을 못 찾는다 |

## 결과

- **강제하는 것**: [spec/evidence.md](../spec/evidence.md)의 중재 규칙 전체
- **포기한 것**: `aurora_replica_status()`를 못 읽으면 writer를 알 수 없다. 그 상태는 [0005](0005-no-evidence-no-action.md)가 처리한다
- **틀렸다는 신호**: `aurora_replica_status()`가 실제 topology보다 지속적으로 늦거나, MASTER_SESSION_ID가 오래 비어 있는 상황이 반복되는 경우
