# 파일 지도

**이 문서가 답하는 질문**: 어떤 파일이 있어야 하고, 각 파일이 무엇을 담당하는가.

장르: 규범 · 수명: 계층이 바뀔 때

**이 배치는 규범이다.** *"지금 이런 파일이 있다"*가 아니라 *"이런 파일이 있어야 한다"*이고, 어긋나면 코드가 틀린 것이다. 목표 등급 **E2** — 파일 목록과 이 표가 다르면 실패하는 검사([spec/boundaries.md](spec/boundaries.md)의 layout lock).

각 파일이 **무엇을 할 수 없는지**는 [spec/boundaries.md](spec/boundaries.md), **언제 도는지**는 [runtime/concurrency.md](runtime/concurrency.md)가 소유한다. 여기는 **어디에 무엇이 사는가**만 담는다.

**`(예정)`은 그 배치가 올 때 생긴다.** 미리 만들지 않는다.

---

## `internal/control` — 판단

아무것도 import하지 않는다. 시계도 네트워크도 인자로 들어온다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `control.go` | `Decide` · `Snapshot` · `Decision` · 기본 틱 | [modules/control.md](modules/control.md) |
| `evidence.go` *(예정)* | 정제 — 게이트를 한 번만 세고 주도권을 정한다 | [spec/evidence.md](spec/evidence.md) · [ADR 0015](decisions/0015-judgment-has-a-priority.md) |
| `plan.go` *(예정)* | `ObservationPlan` · `SubscriptionKey` · `DirectSubscription` | [spec/boundaries.md](spec/boundaries.md) |
| `status.go` *(예정)* | 커서 타입 — 내구 상태의 의미 | [spec/state.md](spec/state.md) |
| `writer.go` *(예정)* | writer failover 판정 | [scenarios/writer.md](scenarios/writer.md) |
| `reader.go` *(예정)* | reader 목록 판정 | [scenarios/reader.md](scenarios/reader.md) |
| `bluegreen.go` *(예정)* | Blue/Green 판정 | [scenarios/bluegreen.md](scenarios/bluegreen.md) |
| `upgrade.go` *(예정)* | agent 업그레이드 판정 | `scenarios/upgrade.md` *(예정)* |

**`<시나리오>.go` ↔ `scenarios/<시나리오>.md`는 1:1이다** (E3, [README.md](README.md)). 시나리오를 추가하면 파일과 문서가 함께 생긴다.

**export하는 함수는 `Decide` 하나다** — `TestControlExportsOneFunction`이 잠근다.

## `internal/observe` — 관측

바깥 세계를 읽고 캐시에 담는다. control을 import하지만 반대는 없다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `cache.go` *(예정)* | 스토어 다섯과 슬롯. 갱신자 하나 규칙 | [modules/cache.md](modules/cache.md) |
| `worker.go` *(예정)* | 워커 골격 — 연결 수명·주기·정지 | [modules/observe-worker.md](modules/observe-worker.md) |
| `discovery.go` *(예정)* | SQL discovery 소스 · 중재 · host 조합 | [modules/observe-discovery.md](modules/observe-discovery.md) |
| `probe.go` *(예정)* | monitor 프로브 소스 · 엣지와 레벨 | [spec/observation.md](spec/observation.md) |
| `metadata.go` *(예정)* | Blue/Green 메타데이터 함수 소스 | [spec/bluegreen.md](spec/bluegreen.md) |
| `rds.go` *(예정)* | RDS 중앙 워커. CR별이 아니다 | [ADR 0007](decisions/0007-rds-central-worker-token-bucket.md) |
| `kube.go` *(예정)* | informer가 읽는 워크로드·게시물·manager | [spec/observation.md](spec/observation.md) |
| `coordinator.go` *(예정)* | 계획대로 워커 집합을 맞춘다 | [modules/observe.md](modules/observe.md) |
| `assemble.go` *(예정)* | 캐시와 CR을 `Snapshot`으로 **복사** | [spec/boundaries.md](spec/boundaries.md) |

**코디네이터는 여기 있다.** control이 아니다. control이 소유하는 것은 그것이 읽는 **계획 타입**이고, 그래야 import 방향이 한쪽으로 유지된다.

**소스 파일 다섯(`discovery`·`probe`·`metadata`·`rds`·`kube`)은 "무엇을 묻는가"만 안다.** 루프와 정지는 `worker.go`가 공유한다 — 셋이 같은 모양이기 때문이다.

## `internal/apply` — 실행

`Decision`을 클러스터에 쓴다. CR과 ConfigMap을 쓰는 유일한 곳이다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `apply.go` *(예정)* | `Decision`을 받아 실행 | [spec/boundaries.md](spec/boundaries.md) |
| `render.go` *(예정)* | Deployment·Service·ConfigMap 렌더 | `modules/apply.md` *(예정)* |
| `merge.go` *(예정)* | spec 병합과 검증 — **조립이 부른다** | [ADR 0014](decisions/0014-invalid-spec-is-a-fact.md) |

**병합은 한 곳뿐이다.** apply는 다시 병합하지 않는다.

## `internal/runtime` — 배선

전부 잇고 아무것도 판단하지 않는다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `manager.go` *(예정)* | manager · leader election · runnable 등록 | [runtime/concurrency.md](runtime/concurrency.md) |
| `tick.go` *(예정)* | 틱 펌프. 조립 → `Decide` → apply → `Sync` | `runtime/reconcile.md` *(예정)* |

**다음 틱 간격을 스스로 정하지 않는다.** `Decision`이 준 숫자를 그대로 쓴다.

## `internal/agent` — 사이드카

`contract` 타입만 안다. 관측 타입도 결정 타입도 볼 수 없다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `agent.go` *(예정)* | 게시를 읽고 ack를 쓴다 | [spec/agent.md](spec/agent.md) |
| `session.go` *(예정)* | admin 세션 A/B/C | [spec/agent.md](spec/agent.md) |
| `method.go` *(예정)* | host 변경 네 메소드 | [ADR 0013](decisions/0013-host-change-is-two-axes.md) |

## `internal/contract` — operator ↔ agent

양쪽이 함께 아는 유일한 것.

| 파일 | 담당 | 문서 |
|---|---|---|
| `contract.go` *(예정)* | `Desired` · `Ack` · 세대 | `spec/contract.md` *(예정)* |

## `internal/guard` — 강제 장치

기능이 없다. 규범을 검사만 한다.

| 파일 | 담당 |
|---|---|
| `guard.go` | 금지 import·호출 스캔 · export 목록 · 문서의 금지 목록 파싱 |
| `docs.go` | 문서 체계 규칙 검사 |

---

## `internal` 밖

| 경로 | 담당 | 문서 |
|---|---|---|
| `api/v1alpha1/types.go` | CRD 스키마. 사용자 대면 | [spec/crd.md](spec/crd.md) |
| `cmd/` *(예정)* | operator와 agent 바이너리 진입점 | [spec/operator.md](spec/operator.md) |
| `hack/trimcrd/` | 생성된 CRD에서 워크로드 description 제거 | [spec/crd.md](spec/crd.md) |
| `config/crd/` | 생성물. 손으로 고치지 않는다 | — |
| `test/live/` | 실제 Aurora·k8s 하네스와 기록 | [ADR 0016](decisions/0016-recorded-not-authored-fakes.md) |

---

## 파일이 새로 필요할 때

1. **어느 패키지인가** — [spec/boundaries.md](spec/boundaries.md)의 금지 목록이 답을 좁힌다
2. **이 표에 줄을 더한다** — 담당 한 줄과 정본 문서
3. **`modules/<패키지>-<파일>.md`가 필요한가** — 시그니처에 담기지 않는 근거가 있으면 만든다 ([README.md](README.md))

**표에 없는 파일을 만들지 않는다.** [runtime/concurrency.md](runtime/concurrency.md)가 실행 주체에 대해 같은 규칙을 갖는 것과 같은 이유다 — 어디에 사는지 말할 수 없는 것은 무엇을 하는지도 아직 모르는 것이다.
