# 열린 질문

**이 문서가 답하는 질문**: 틀리면 다시 짜야 하는 질문 중, 아직 답이 없는 것은 무엇인가.

여기 있는 질문에 답하기 전에는 그 질문에 의존하는 코드를 짜지 않는다. 답이 나오면 정본 문서로 옮기고 `decisions/`에 ADR을 남긴 뒤 **이 문서에서 지운다.**

**열린 질문 섹션이 비어 있으면 그 문서는 거짓말을 하고 있다.** 미확정을 확신에 찬 문장으로 위장하지 않는다.

---

## 재작성 유발 질문 — 거의 닫혔다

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

## 아직 열린 재작성 유발 질문 — 셋

**틀리면 타입과 경계를 다시 짜야 하는 것만 여기 둔다.** 나머지 미확정은 그것을 소유한 문서의 `## 미확정` 절에 있고, **여기 복사하지 않는다** — 두 곳에 두면 어긋난다.

### `Status`를 `Decision`이 통째로 들 것인가

커서만 담고 표시는 apply가 만들면 *"control은 표시를 만들지만 읽지 않는다"*가 **타입으로 강제된다**([spec/state.md](spec/state.md)). 통째로 들면 그 비대칭이 산문으로 내려간다.

**나중에 바꾸면 `Decision`의 모양과 apply의 책임이 함께 움직인다.** [modules/control.md](modules/control.md)

### `Decision.RDS`의 모양

*"무엇을 물어봐 달라"*면 control이 API 체인을 알게 되고, *"이 근거가 필요하다"*면 관측 쪽이 매핑을 갖는다. **`boundaries.md`의 의존 방향이 여기 걸린다.** [modules/control.md](modules/control.md)

### 멤버 health를 누가 어떻게 합성하는가

카운터가 구독 단위로 쌓이는 것은 정해졌다([modules/cache.md](modules/cache.md)). **좌표 둘이 서로 다른 시각에 성공했을 때 그것을 연속으로 볼지**가 남았고, 그 답이 `Snapshot`에 멤버 단위 필드가 필요한지를 정한다. [spec/observation.md](spec/observation.md)

---

## 미확정 전수는 각 문서에 있다

| 문서 | 개수 |
|---|---|
| [spec/observation.md](spec/observation.md) | 6 |
| [spec/crd.md](spec/crd.md) | 4 |
| [spec/agent.md](spec/agent.md) | 3 |
| [modules/cache.md](modules/cache.md) | 2 |
| [modules/control.md](modules/control.md) | 2 |
| [modules/observe.md](modules/observe.md) | 1 |
| [scenarios/reader.md](scenarios/reader.md) | 1 |

**대부분은 "그 배치가 오면 정한다"거나 "실측 후 정한다"다.** 숫자(sweep 간격, 프로브 주기), 페이로드 타입(`contract.md`가 소유할 것), 아직 시작하지 않은 기능(zone aware)이 그렇다.

## 아직 정하지 않은 숫자와 세부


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

**`pool_mode`는 들어가지 않는다.** 조작을 가르는 축이 kill과 suspend 둘뿐이므로 control이 pgbouncer 설정을 해석할 일이 없다 ([ADR 0013](decisions/0013-host-change-is-two-axes.md)).

아직 스펙이 없어 미룬 것: **agent ack · contract version · Pod ready · Deployment image.** 업그레이드 시나리오를 쓸 때 정한다. 그때 [옛 설계 문서와 이전 구현](https://github.com/case-88/pgbouncer-aurora-operator)을 참고 자료로 본다.

추가할 때는 [boundaries.md](spec/boundaries.md)의 규칙을 지킨다 — **채우는 조립과 쓰는 acceptance를 같은 배치에.**

---

## 프로브 이력 (옵셔널, 나중)

판정 경로와 무관하다. 디버깅과 status 페이지 표시용이며, 넣는다면 개수가 아니라 **시간 기반 보존 + 용량 상한**으로 잡는다. 저장 위치는 Pod 임시 공간이 될 수 있고, 그 경우 새 부작용이므로 대장에 등재한다.
