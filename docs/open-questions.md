# 열린 질문

**이 문서가 답하는 질문**: 틀리면 다시 짜야 하는 질문 중, 아직 답이 없는 것은 무엇인가.

여기 있는 질문에 답하기 전에는 그 질문에 의존하는 코드를 짜지 않는다. 답이 나오면 정본 문서로 옮기고 `decisions/`에 ADR을 남긴 뒤 **이 문서에서 지운다.**

**열린 질문 섹션이 비어 있으면 그 문서는 거짓말을 하고 있다.** 미확정을 확신에 찬 문장으로 위장하지 않는다.

---

## 재작성 유발 질문 — 전부 닫혔다

| 질문 | 답이 간 곳 |
|---|---|
| 무엇을 진실로 삼는가 | [spec/evidence.md](spec/evidence.md) · [ADR 0003](decisions/0003-sql-discovery-is-writer-authority.md) |
| 언제 도는가 (틱·워커) | [runtime/concurrency.md](runtime/concurrency.md) · [ADR 0004](decisions/0004-workers-observe-tick-decides.md) |
| 근거가 없을 때 무엇을 하는가 | [I-10](spec/invariants.md#i-10-근거가-부족하면-판단하지-않는다) · [ADR 0005](decisions/0005-no-evidence-no-action.md) |
| 무엇이 내구적으로 남는가 | [spec/state.md](spec/state.md) · [ADR 0006](decisions/0006-phase-is-a-transition-cursor.md) |
| RDS 호출 예산 (티켓) | [runtime/concurrency.md](runtime/concurrency.md) · [ADR 0007](decisions/0007-rds-central-worker-token-bucket.md) |
| control 경계를 어떻게 강제하는가 | [spec/boundaries.md](spec/boundaries.md) · [ADR 0008](decisions/0008-control-boundary-is-a-signature.md) |
| leader 범위 | manager leader election으로 충분. CR별 claim/lease 불필요 — CR을 쓰는 주체가 control 하나이고 워커는 leader runnable로 등록된다. `runtime/ownership.md`는 만들지 않는다 |

**0단계가 끝났다.** 다음은 [build/plan.md](build/plan.md)의 1단계다.

---

## 아직 정하지 않은 숫자와 세부

- **`spec.agent.drain`이 아직 필요한가** — 전환 시퀀스에서 드레인 유예가 사라졌다([ADR 0012](decisions/0012-connection-handling-is-a-policy.md)). 이 필드가 Pod 종료 시 graceful shutdown을 뜻하는 것이면 남고, 전환 드레인이면 `pausePhaseTimeout`과 겹친다. **CRD 필드를 지우는 것은 호환성 문제라 확인 없이 손대지 않았다**

재작성 유발이 아니다. 해당 코드를 쓸 때 정하고, 정하면 이 목록에서 지운다.

| 항목 | 어디서 정하나 |
|---|---|
| monitor stall 임계값 | 프로브 주기·타임아웃에서 유도 |
| immediate RDS 타임아웃 | 100ms 틱을 막지 않는 상한 |
| RDS 토큰 충전율 · 버킷 용량 | 이전 운영값 10/sec 기준, 실측으로 조정 |
| RDS periodic 주기 | operator 옵션 |
| 틱 지연 계측 | 예약 간격 대비 실제 간격을 남길지 |
| 워커 카운터 상한값 | 무한 증가만 막으면 되므로 넉넉한 상수 |

---

## Snapshot 필드

`Snapshot`의 **모양**은 확정이나 **필드 목록**은 열려 있다. 필드 추가는 재작성 유발이 아니므로 필요한 배치에서 채운다.

**`pool_mode`는 들어가지 않는다.** 끊을 대상을 `close_needed`가 정하므로 control이 모드를 알 필요가 없다 ([ADR 0012](decisions/0012-connection-handling-is-a-policy.md)).

아직 스펙이 없어 미룬 것: **agent ack · contract version · Pod ready · Deployment image.** 업그레이드 시나리오를 쓸 때 정한다. 그때 [옛 설계 문서와 이전 구현](https://github.com/case-88/pgbouncer-aurora-operator)을 참고 자료로 본다.

추가할 때는 [boundaries.md](spec/boundaries.md)의 규칙을 지킨다 — **채우는 조립과 쓰는 acceptance를 같은 배치에.**

---

## 프로브 이력 (옵셔널, 나중)

판정 경로와 무관하다. 디버깅과 status 페이지 표시용이며, 넣는다면 개수가 아니라 **시간 기반 보존 + 용량 상한**으로 잡는다. 저장 위치는 Pod 임시 공간이 될 수 있고, 그 경우 새 부작용이므로 대장에 등재한다.
