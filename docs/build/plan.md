# 배치 계획

**이 문서가 답하는 질문**: 다음에 무엇을 짜는가.

장르: 작업 · 수명: 끝나면 삭제 · 분량 제한 없음

배치 형식과 게이트는 [gates.md](gates.md). 한 배치 = 1 PR = **한 자리에서 diff를 전부 읽을 수 있는 크기.**

---

## 현재 상태

**0단계(결정) 완료. 1단계 B-01·B-02까지 코드 있음.** 재작성 유발 질문은 닫혔고, 남은 것은 필드·숫자 수준이다 — [open-questions.md](../open-questions.md) 참고.

관측 트랙(D-08)이 시나리오 도중에 끼어들어 먼저 끝났다. **시나리오를 관측 없이 쓰다 막혔기 때문이고, 그 순서가 옳았다.** Blue/Green 시나리오는 열린 채로 남아 있다.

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
| D-08 | 관측 확정 — 소스별 입출력·타입·캐시·계획 소유 | [spec/observation.md](../spec/observation.md) · [modules/cache.md](../modules/cache.md) · [modules/control.md](../modules/control.md) | ✅ |
| D-09 | host 변경 메소드 넷 · 연결 처리 policy | ADR 0013 · [spec/agent.md](../spec/agent.md) · `topologyPolicy` 세 필드 | ✅ |

소스별 Go 타입 다섯(`DiscoveryEntry`·`HostCheck`/`Edge`·`BlueGreenMetadataEntry`·`RDSEntry`·`KubeEntry`)이 못 박혔다.

**다음은 `Snapshot`과 `Decision`이다**(표의 B-03). 안쪽이 확정됐으므로 바깥이 따라온다. 다만 그 사이에 **번역**이 있다 — [boundaries.md](../spec/boundaries.md)가 control이 observe 타입을 import하지 않도록 정했으므로, 조립이 위 다섯을 control 소유 모양으로 옮기고 **spec 검증 사실까지 담는다**([ADR 0014](../decisions/0014-invalid-spec-is-a-fact.md)).

---

## 1단계 — 골격 (다음)

순서는 **강제 장치부터**다. 규범을 강제할 테스트가 없는 상태에서 구현을 먼저 하면 이전과 같아진다.

| | 배치 | 내용 | 잠그는 규범 |
|---|---|---|---|
| ✅ | B-01 | 계층 골격 + **금지 import·금지 호출 검사** | I-4 · I-7 · I-8 (E2) |
| ✅ | B-02 | `Decide` 시그니처 + 평상시 target 산출 | I-1 · I-7 · I-8 · I-10 · I-11 |
| | B-03 | **`Snapshot`·`Decision` 타입** — 조립의 번역과 검증 사실 | I-9 · [ADR 0014](../decisions/0014-invalid-spec-is-a-fact.md) (E1) |
| | B-03b | status 커서 타입 — 커서와 표시 분리 | I-9 (E1) |
| | B-04 | runtime 틱 펌프 + 실행 주체 대장 lock | [concurrency.md](../runtime/concurrency.md) (E2) |
| | B-05 | contract 타입 + golden JSON | `spec/contract.md` (E2) |

**B-01은 아무 기능도 없이 규칙만 강제하는 커밋이었다.** 그게 의도였다. 이 시점에 강제 장치가 없으면 나중에는 못 넣는다.

각 배치는 [gates.md](gates.md)의 시작·종료 게이트를 따른다. 읽는 문서는 [invariants.md](../spec/invariants.md) + 해당 문서 1개 + [open-questions.md](../open-questions.md), 합계 500줄 이하다.

---

## 2단계 이후

Q들이 닫히기 전에는 쓰지 않는다. 관측 → 적용 → 시나리오 순서가 될 것이나, 확정된 계획으로 적지 않는다.

> 미리 세운 상세 계획은 대부분 틀리고, 틀린 계획이 문서 신뢰도를 깎는다. 1단계가 끝난 시점에 다시 쓴다.

---

## 릴리스 전에 되돌릴 것

| 항목 | 왜 |
|---|---|
| 주석을 영어로 전환 | 지금은 설계를 따라가기 쉽도록 한글로 쓴다. 공개 저장소이므로 릴리스 전에는 영어여야 하고, 적어 두지 않으면 잊힌다 |
| **CRD `description` 도 함께** | `api/v1alpha1/types.go` 주석이 그대로 CRD 로 들어가므로, `kubectl explain` 이 한글을 보여 준다. 위 항목과 **같은 작업이고 별도로 잊기 쉽다** |
| `spec.pgbouncer` 안내 설명 | 하위 설명을 트림하므로 `kubectl explain pgba.spec.pgbouncer.affinity` 가 비어 보인다. **지원이 덜 된 것으로 오해할 자리다.** 최상위 타입 주석에 *"하위는 `kubectl explain deployment` 를 보라"* 를 넣는다. **알파가 나오고 표면이 확정된 뒤에 한다** |
