# 배치 계획

**이 문서가 답하는 질문**: 다음에 무엇을 짜는가.

장르: 작업 · 수명: 끝나면 삭제 · 분량 제한 없음

배치 형식과 게이트는 [gates.md](gates.md). 한 배치 = 1 PR = **한 자리에서 diff를 전부 읽을 수 있는 크기.**

---

## 현재 상태

**0단계(결정) 완료. 코드 없음.** 재작성 유발 질문은 전부 닫혔다 — [open-questions.md](../open-questions.md) 참고.

---

## 0단계 — 결정 (완료)

| 배치 | 내용 | 산출물 | |
|---|---|---|---|
| D-01 | evidence 중재 | [spec/evidence.md](../spec/evidence.md) · ADR 0003 | ✅ |
| D-02 | 틱·워커 실행 모델 | [runtime/concurrency.md](../runtime/concurrency.md) · ADR 0004 | ✅ |
| D-03 | 근거 없을 때의 동작 | [I-10](../spec/invariants.md) · ADR 0005 | ✅ |
| D-04 | 내구 상태 의미 | [spec/state.md](../spec/state.md) · ADR 0006 | ✅ |
| D-05 | RDS 호출 예산 | [concurrency.md](../runtime/concurrency.md) · ADR 0007 | ✅ |
| D-06 | control 경계 시그니처 | [spec/boundaries.md](../spec/boundaries.md) · ADR 0008 | ✅ |
| D-07 | leader 범위 | 불필요 결론 — `runtime/ownership.md` 만들지 않음 | ✅ |

---

## 1단계 — 골격 (다음)

순서는 **강제 장치부터**다. 규범을 강제할 테스트가 없는 상태에서 구현을 먼저 하면 이전과 같아진다.

| 배치 | 내용 | 잠그는 규범 |
|---|---|---|
| B-01 | 모듈 초기화, 계층별 빈 패키지, **금지 import·금지 호출 검사** | I-4 · I-7 · I-8 (E2) |
| B-02 | `Decide(snap, now) Decision` 시그니처, control export 셋으로 제한 | I-7 · I-8 (E1) · [ADR 0008](../decisions/0008-control-boundary-is-a-signature.md) |
| B-03 | `Snapshot`/`Decision` 타입 — 표시는 출력에만 | I-9 (E1) |
| B-04 | 실행 주체 대장 lock 테스트 | [concurrency.md](../runtime/concurrency.md) (E2) |
| B-05 | CRD 타입 — 커서와 표시 분리, health 게이트 파라미터 | I-9 (E1) |
| B-06 | contract 타입 + golden JSON | `spec/contract.md` (E2) |

**B-01 · B-04는 아무 기능도 없이 규칙만 강제하는 커밋이다.** 그게 의도다. 이 시점에 강제 장치가 없으면 나중에는 못 넣는다.

각 배치는 [gates.md](gates.md)의 시작·종료 게이트를 따른다. 읽는 문서는 [invariants.md](../spec/invariants.md) + 해당 문서 1개 + [open-questions.md](../open-questions.md), 합계 500줄 이하다.

---

## 2단계 이후

Q들이 닫히기 전에는 쓰지 않는다. 관측 → 적용 → 시나리오 순서가 될 것이나, 확정된 계획으로 적지 않는다.

> 미리 세운 상세 계획은 대부분 틀리고, 틀린 계획이 문서 신뢰도를 깎는다. 1단계가 끝난 시점에 다시 쓴다.
