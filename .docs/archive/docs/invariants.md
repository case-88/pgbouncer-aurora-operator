# 불변식

**이 문서가 답하는 질문**: 어떤 diff가 거부되는가.

장르: 규범 · 수명: 거의 불변

각 항목은 **현재 등급**과 **목표 등급**을 갖는다. 등급 정의는 [../README.md](PostgreSQL/pgBouncer/new-pgbouncer-aurora-operator/docs/archive/docs/README.md#강제력-사다리). 목표 등급이 현재보다 높은 항목은 그 등급으로 올리는 것이 배치 작업의 일부다. `E4`로 남는 항목은 리뷰에서 사람이 직접 봐야 하는 목록이다.

**어느 배치가 어느 항목을 올리는지는 [build/plan.md](build/plan.md)가 갖는다.** 목표 등급만 적고 주인을 안 적으면 오지 않는다.

**상태** 열: `확정` = 이대로 간다 · `미확정` = 그 문서의 `## 미확정` 항목에 종속, 답 나오기 전 관련 코드 금지. **지금은 전부 확정이다.**

---

## 요약표

| ID | 불변식 | 현재 | 목표 | 상태 |
|---|---|---|---|---|
| I-1 | 사실마다 권위 소스가 하나로 정해져 있다 | E4 | E2 | 확정 |
| I-2 | client routing과 database routing을 나눈다 | E4 | **E1** | 확정 |
| I-3 | topology change는 Pod rollout을 만들지 않는다 | E4 | E2 | 확정 |
| I-4 | agent는 판단하지 않는다 | E4 | **E1** | 확정 |
| I-5 | 모든 시나리오는 멱등하다 | E4 | E2 | 확정 |
| I-6 | 관측 실패는 에러가 아니라 사실이다 | E4 | **E1** | 확정 |
| I-7 | 판단 호출은 하나다 | E4 | **E1** | 확정 |
| I-8 | control은 비결정성을 직접 부르지 않는다 | E4 | **E1** | 확정 |
| I-9 | 내구 상태의 의미는 하나다 | E4 | **E1** | 확정 |
| I-10 | 근거가 부족하면 판단하지 않는다 | E4 | E2 | 확정 |
| I-11 | reader 풀은 비지 않는다 | **E2** | E2 | 확정 |

---

## I-1. 사실마다 권위 소스가 하나로 정해져 있다

writer는 SQL discovery가, health는 monitor가, cluster/instance 메타데이터는 RDS API가 권위다. 소스가 겹치는 사실에 대해 그때그때 다른 소스를 고르지 않는다.

- **거부되는 diff**: 권위가 아닌 소스로 그 사실을 확정하는 코드 — 특히 monitor 프로브로 writer를 정하는 것
- **현재 E4** → **목표 E2**: 소스가 불일치하는 fixture에 대한 table-driven 판정 테스트
- **정본**: [evidence.md](evidence.md) · [ADR 0003](decisions/0003-sql-discovery-is-writer-authority.md)

---

## I-2. client routing과 database routing을 나눈다

client routing은 고정 Kubernetes Service가 맡고, database routing은 PgBouncer backend host가 맡는다.

- **거부되는 diff**: Service selector나 Pod label에 topology 정보가 들어가는 것
- **현재 E4** → **목표 E1**: Service를 렌더하는 함수가 topology 타입을 **인자로 받지 않게** 한다. 받을 수 없으면 넣을 수 없다.
- E1로 못 내리는 잔여분은 E2(Service render golden test)로 덮는다

---

## I-3. topology change는 Pod rollout을 만들지 않는다

backend host 변경은 Desired ConfigMap generation으로 전달한다. Deployment 변경은 image·resources·probe 같은 Pod spec 변경에만 쓴다.

- **거부되는 diff**: topology 입력이 Deployment PodTemplateSpec에 도달하는 경로
- **현재 E4** → **목표 E2**: topology만 다른 두 입력으로 렌더한 Deployment의 PodTemplateSpec이 byte-identical인지 검사
- I-2를 E1로 내리면 이 항목의 상당 부분이 따라 내려온다

---

## I-4. agent는 판단하지 않는다

operator가 desired와 apply mode를 정한다. agent는 실행하고 ack한다.

- **거부되는 diff**: agent가 topology를 해석하거나 apply mode를 스스로 고르는 코드
- **현재 E4** → **목표 E1**: agent 패키지가 contract 타입만 알고 관측·결정 타입을 아예 볼 수 없게 의존 방향을 고정한다
- 보조 **E2**: `internal/agent`의 import 목록 검사 테스트

---

## I-5. 모든 시나리오는 멱등하다

같은 입력이 반복돼도 결과가 같아야 한다. 대상: duplicate event · operator restart · leader change · partial apply · delayed ack.

- **거부되는 diff**: 두 번 실행하면 다른 결과가 나오는 apply 경로
- **현재 E4** → **목표 E2**: 시나리오별 acceptance에 "같은 입력 2회 → 두 번째는 no-op" 케이스를 의무화
- **강제 방법**: acceptance 하네스가 모든 시나리오에 대해 이 케이스를 자동 생성한다. 개별 테스트 작성자의 성실함에 맡기지 않는다

---

## I-6. 관측 실패는 에러가 아니라 사실이다

실패·타임아웃·부분 관측은 Snapshot에 사실로 담고 control이 판단한다. runtime의 에러 처리는 "CR을 못 읽었다" 수준의 배관 에러만 다룬다.

- **거부되는 diff**: 관측이 실패했다는 이유로 control 호출을 건너뛰는 코드
- **현재 E4** → **목표 E1**: **소스 함수**가 관측 실패를 `error` 로 반환하지 않게 한다 ([observe-worker.md](observe-worker.md)). 반환 타입에 error 가 없으면 건너뛸 수 없다.
- 배관 에러와 관측 사실을 타입 수준에서 갈라놓는 것이 이 항목의 전부다

---

## I-7. 판단 호출은 하나다

runtime은 `control.Decide` 하나만 호출한다. runtime과 apply가 control의 다른 함수를 직접 호출하는 것을 금지한다. **실행 순서도 control의 산출물이다** — control이 순수 조각만 내놓고 runtime이 조건문으로 순서를 엮으면, 조각이 아무리 순수해도 위반이다.

- **거부되는 diff**: runtime이나 apply에 시나리오 조건문이 생기는 것
- **현재 E4** → **목표 E1**: control 패키지가 `Decide`와 그 입출력 타입 외에 아무것도 export 하지 않는다. 그러면 부를 수가 없다.
- **실행 순서를 담는 방법은 정해졌다** — `Decision` 은 **전부 최종 상태형**이고, 순서가 필요하면 필드를 늘리는 것이 아니라 step 을 나눈다 ([control.md](control.md) · [ADR 0006](decisions/0006-phase-is-a-transition-cursor.md))

> 이전 설계에는 여기에 "허용 예외"가 하나 붙어 있었다(deployment 교체 시 이전 epoch 사실 제거). **그 예외를 옮기지 않았다.** 원인이 사라졌기 때문이다 — CR 교체는 UID 로 가리고([reconcile.md](reconcile.md)), 이전 배포의 좌표는 `deploymentIdentifier` 울타리가 막는다([crd.md](crd.md)).

---

## I-8. control은 비결정성을 직접 부르지 않는다

`time.Now()`, Kubernetes client, AWS client, cron parser, 난수를 control 안에서 부르지 않는다.

- **거부되는 diff**: control 패키지에 위 의존이 들어오는 것
- **현재 E4** → **목표 E1**: 필요한 값을 전부 `Decide`의 인자로 받는다. 인자로 들어오면 안에서 부를 이유가 없어진다.
- 보조 **E2**: `internal/control`의 import 허용 목록 테스트 (go/parser, 30줄이면 쓴다)

---

## I-9. 내구 상태의 의미는 하나다

phase는 **판단 입력**이다. 표시가 아니다. CR status의 값은 "다음 틱이 읽고 판단에 쓰는 커서"이거나 "매 틱 재계산되는 표시"이거나 둘 중 하나이며, 한 값이 두 의미를 겸하지 않는다.

- **거부되는 diff**: 표시값을 판단에 쓰는 코드. 한 값이 두 의미로 읽히는 스키마
- **현재 E4** → **목표 E1**: `Decide`의 입력 타입에 표시값을 넣지 않는다. 없으면 쓸 방법이 없다
- 보조 **E2**: `Started`인데 payload 없음 · 후퇴 · 한 틱 두 단계 검사
- **정본**: [state.md](state.md) · [ADR 0006](decisions/0006-phase-is-a-transition-cursor.md)

---

## I-10. 근거가 부족하면 판단하지 않는다

모르면 현재 PgBouncer 구성을 건드리지 않는다. 이 프로젝트는 드라이버가 아니라 DB 연결 계층이므로, 근거 없이 backend를 바꾸는 것보다 그대로 두는 쪽이 항상 안전하다.

**last known good을 따로 저장하지 않는다.** 아무것도 안 하면 이미 게시된 ConfigMap이 그대로 유지된다.

- **거부되는 diff**: 근거 부재 상태에서 ConfigMap generation을 올리는 코드. last known good을 CR에 별도 저장하는 스키마
- **주의**: 관측 **실패**(타임아웃·unreachable)는 근거가 없는 것이 아니라 unhealthy라는 **근거**다. 부재는 미관측과 stall 강등뿐이다
- **현재 E4** → **목표 E2**: 근거 부재 fixture에서 write가 0건인지 검사
- **정본**: [evidence.md](evidence.md) · [ADR 0005](decisions/0005-no-evidence-no-action.md)

---

## I-11. reader 풀은 비지 않는다

게시되는 reader backend 목록에는 항상 최소 한 호스트가 있다. 호스트가 없는 풀은 모든 읽기를 실패시키고, 가리킬 대상은 언제나 최소 하나 — writer — 가 존재한다.

`writerIsAlsoReader`는 **writer가 실제 reader들과 함께 들어갈지**를 정하는 옵션이지, 읽기가 갈 곳을 가질지를 정하는 옵션이 아니다. reader 인스턴스가 하나도 없으면 옵션과 무관하게 writer를 가리킨다.

- **거부되는 diff**: 어떤 topology·옵션 조합에서든 빈 reader 목록을 만들 수 있는 코드
- **현재 E2**: `TestReaderPoolIsNeverEmpty` — topology × 옵션 전 조합
- **health 게이트보다 우선한다.** 마지막 남은 host는 unhealthy여도 빼지 않는다 ([gates.md](gates.md))
- **정본**: [ADR 0009](decisions/0009-reader-pool-is-never-empty.md)

---

## 이 문서를 고치는 법

불변식 추가·삭제는 [decisions/](decisions/)에 ADR을 남긴다. 등급을 올리는 것(E4 → E2 등)은 ADR 없이 배치 안에서 한다 — 그건 같은 규범을 더 잘 강제하는 것이지 결정 변경이 아니다.
