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

번호는 만들어진 순서이고, **표의 위아래가 실행 순서다.**

| | 배치 | 내용 | 잠그는 규범 |
|---|---|---|---|
| ✅ | B-01 | 계층 골격 + **금지 import·금지 호출 검사** | I-4 · I-7 · I-8 (E2) |
| ✅ | B-02 | `Decide` 시그니처 + 평상시 target 산출 | I-1 · I-7 · I-8 · I-10 · I-11 |
| ✅ | B-02b | export 검사 · 금지 목록 문서 대조 | [boundaries.md](../spec/boundaries.md) (E2) |
| | B-06a | discovery 순수 판정 — 중재·host 조합 | I-1 · [observe-discovery.md](../modules/observe-discovery.md) |
| | B-06b | 캐시 discovery 스토어 + 슬롯 | [cache.md](../modules/cache.md) |
| | B-06c | 워커 골격 — 연결 수명·주기·정지 | [observe-worker.md](../modules/observe-worker.md) · 대장 1번 행 |
| | B-06d | discovery 소스 + 실측 (`test/live/observe`) | I-6 (E1) · [observation.md](../spec/observation.md) |
| | B-07 | **monitor 워커 + 프로브** — 좌표·엣지·레벨 실측 (`test/live/observe`) | I-6 (E1) · [cache.md](../modules/cache.md) |
| | B-03 | **`Snapshot`·`Decision` 타입** — 조립의 번역과 검증 사실 | I-9 · [ADR 0014](../decisions/0014-invalid-spec-is-a-fact.md) (E1) · Snapshot producer 검사 (E2) |
| | B-03b | status 커서 타입 — 커서와 표시 분리 | I-9 (E1) |
| | B-04 | runtime 틱 펌프 + 실행 주체 대장 lock | [concurrency.md](../runtime/concurrency.md) (E2) |
| | B-05 | contract 타입 + golden JSON | `spec/contract.md` (E2) |

**B-01은 아무 기능도 없이 규칙만 강제하는 커밋이었다.** 그게 의도였다. 이 시점에 강제 장치가 없으면 나중에는 못 넣는다.

### 관측이 `Snapshot`보다 앞으로 왔다

설계에 **실측되지 않은 숫자가 남아 있다.** discovery 3s 주기가 충분한지, 프로브 왕복이 100ms 창에 들어오는지, RDS API p95/p99가 얼마인지 ([open-questions.md](../open-questions.md)에 `모름`으로 있다).

`Snapshot`을 먼저 만들면 조립이 관측 타입 다섯을 control 모양으로 옮기는데, **실측이 관측 타입을 고치면 조립도 따라 고친다.** 순서가 거꾸로다.

D-08도 같은 이유로 시나리오 도중에 끼어들었고 그 순서가 옳았다. 관측 없이 시나리오를 쓰다 막혔던 것과 같은 자리다.

**대가는 소비자 없는 생산자가 잠깐 존재하는 것이다.** 캐시에 쌓이는데 아무도 읽지 않는다. *"소비자만 만들고 생산자를 잊는"* 실사고의 반대 방향이고, 이쪽은 로그로 확인할 수 있어 덜 위험하다. 다만 **판단이 쓸 수 있는 모양인지는 조립을 쓸 때까지 모른다.**

### B-06은 넷으로 나뉜다

한 배치에 다 넣으면 읽어야 할 문서가 셋(`observation.md` 절 + `cache.md` + `observe-worker.md`)이고, **한 배치 = 한 의미 변경**도 깨진다. 판정과 저장과 수명은 서로 다른 것이다.

| | 무엇이 새로 정해지나 | 앞 배치가 필요한가 |
|---|---|---|
| a | 중재 규칙이 코드가 된다 | 아니다. 입력만 있으면 되는 순수 함수다 |
| b | 갱신자 하나 규칙이 자료구조가 된다 | 아니다 |
| c | 정지의 의미가 코드가 된다 | b — 슬롯에 넘길 것이 있어야 한다 |
| d | 두 쿼리와 실측 | a·b·c 전부 |

**a와 b는 서로 독립이라 순서가 없다.** 둘 다 DB도 k8s도 없이 전부 검증된다.

### 코디네이터는 B-06에 없다

`Coordinator.Sync(cr, plan)`의 `plan`은 control이 소유한다 ([observe.md](../modules/observe.md)). 그래서 **B-06에는 워커를 켜는 주체가 없다** — `d`의 실측이 워커를 직접 켠다.

이것을 B-06의 결함으로 보지 않는다. 워커가 계획 없이도 켜지고 멈춰야 그 수명을 단독으로 시험할 수 있고, 코디네이터는 그 위에 얹히는 것이다. `control.ObservationPlan`이 생기는 것은 B-03이고 코디네이터는 그 뒤다.

**단, `d`가 끝나도 operator는 아직 아무것도 관측하지 않는다.** 켜 주는 것이 없기 때문이다. 그 사실이 이 순서의 대가다.

그래서 B-06·B-07의 종료 게이트에 **실측값을 [open-questions.md](../open-questions.md)에 기록하는 것**을 넣는다. 그게 이 두 배치의 산출물이다. 코드만 돌고 숫자가 안 남으면 순서를 바꾼 이유가 없어진다.

**하네스는 `test/live/observe`이고 k8s가 없어도 돈다** — operator도 CR도 agent도 없이 Aurora에 직접 붙는다. 전체 배선을 보는 `test/live/e2e`는 B-05가 끝나야 처음 돌 수 있다 ([test/live/README.md](../../test/live/README.md)).

---

## 아직 주인이 없는 강제 장치

[invariants.md](../spec/invariants.md)와 [boundaries.md](../spec/boundaries.md)가 목표 등급을 적어 놨는데 **어느 배치도 가져가지 않은 것들이다.** 2단계를 상세히 계획하지는 않지만, 어디에 붙어야 하는지는 적어 둔다 — 적지 않으면 오지 않는다.

| 규범 | 목표 | 붙을 자리 |
|---|---|---|
| I-1 권위 소스 | E2 | 정제(evidence) 배치. 소스가 불일치하는 fixture로 table-driven |
| I-2 client/database routing 분리 | **E1** | 렌더 배치. Service 렌더 함수가 topology 타입을 인자로 받지 않게 한다 |
| I-3 topology change가 rollout을 만들지 않음 | E2 | 같은 렌더 배치. topology만 다른 두 입력의 PodTemplateSpec이 byte-identical |
| I-5 멱등 | E2 | **acceptance 하네스 배치.** 첫 시나리오보다 먼저 온다 — 하네스가 케이스를 자동 생성해야 개별 테스트 작성자에게 안 맡긴다 |
| I-6 관측 실패는 사실 | **E1** | B-06. `Observe`의 반환 타입에 `error`가 없게 한다 |
| apply 절·워커 절·조립 절의 E2 넷 | E2 | 각 층이 생기는 배치. [boundaries.md](../spec/boundaries.md) 강제 열 참고 |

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
