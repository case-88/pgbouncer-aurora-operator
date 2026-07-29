# observe — 타겟 지도와 워커

**이 문서가 답하는 질문**: 관측 워커 집합을 무엇이 정하는가.

장르: 설계 · 수명: 리팩터링 시 · 분량 상한 150줄

대응: `internal/observe/coordinator.go`

무엇을 어떻게 물어보는지는 [../spec/observation.md](../spec/observation.md), 결과를 어디에 담는지는 [cache.md](cache.md), 계획을 누가 만드는지는 [control.md](control.md)가 정한다. 이 문서는 **누가 무엇을 관측하고 있는가**만 다룬다.

---

## 타겟 지도가 정본이다

```text
discovery 결과 ──▶ 타겟 지도 ──▶ monitor 워커 집합
                      │
                      └──▶ reader/writer 후보
```

**backend 후보는 이 지도이지 discovery 목록이 아니다.** 지도에 넣고 빼는 규칙은 missing 게이트가 정한다 ([../spec/gates.md](../spec/gates.md)). 둘을 구분하지 않으면 미싱 게이트가 아무 일도 하지 않는다 — 유예로 타겟만 남기고 backend에서는 즉시 빼 버리면 그 유예가 무엇을 지키는지 알 수 없다.

---

## 구독은 의미와 wire를 나눈다

```text
의미 키 = { lane, member, coordinate }      ← 무엇을 알고 싶은가
물리 대상 = { endpoint, port }               ← 어디로 dial 하는가
```

| lane | 무엇을 보는가 |
|---|---|
| `source` | 평상시 인스턴스 집합 |
| `target` | Blue/Green target 좌표 |
| `handoff` | **클러스터 엔드포인트가 지금 누구를 가리키는가** |

같은 멤버를 **다른 좌표로 동시에** 구독할 수 있다. Blue/Green에서 이름과 IP를 둘 다 보는 것이 그것이다 — 어느 쪽이 먼저 끊겨도 관측이 이어진다.

**같은 wire를 공유하는 구독은 한 번만 dial한다.** 의미가 둘이어도 물리 대상이 같으면 프로브는 하나다.

각 구독은 `ExpectedIdentity`를 갖는다. 다른 인스턴스가 답하면 그 결과는 도달 실패로 강등된다. **클러스터 엔드포인트 구독만 비워 둔다** — 누가 답할지 모르는 것이 바로 그 구독이 알고 싶은 것이다.

## 워커 집합은 지도의 함수다

> **실행 중인 monitor 워커 집합은 항상 계획과 정확히 일치한다.**

매 조정 시점에 계획과 실행 집합을 맞춘다(선언적 동기화). **개별 워커가 자기 수명을 스스로 정하지 않는다.**

이 규칙이 없으면 지도에서 사라진 인스턴스를 계속 찌르는 워커가 남고, 그 결과가 캐시에 쌓인다. 그래서 **워커 정지와 캐시 항목 삭제는 한 동작이다** ([cache.md](cache.md)).

워커는 **타겟별로 격리**된다. 인스턴스 하나의 지연이나 실패가 다른 인스턴스 관측을 막지 않는다. 그래서 [../runtime/concurrency.md](../runtime/concurrency.md) 대장은 인스턴스마다 행을 늘리지 않고 `monitor` 한 행으로 유지한다 — **개수는 계획의 함수**이기 때문이다.

---

## Blue/Green 타겟은 사슬로 얻되, 사슬을 매번 돌지 않는다

green 인스턴스도 프로브 타겟이 된다. 좌표는 한 번에 나오지 않는다.

```text
① 메타데이터 함수    →  blue·green 클러스터 엔드포인트
② green 클러스터     →  discovery  →  green 인스턴스 이름·엔드포인트
③ 각 인스턴스 프로브 →  IP · port
④ 타겟 지도 등재     →  이름과 IP 를 모두
```

blue 쪽은 이미 discovery가 돌고 있으므로 ②는 green에만 필요하다. 함수를 못 쓰면 ①②를 **RDS Blue/Green 체인**이 대신한다 ([../spec/observation.md](../spec/observation.md)).

**이름과 IP를 모두 넣는 이유**는 스위치오버가 없애는 것이 이름이지 인스턴스가 아니기 때문이다. green 임시 이름은 전환 뒤 죽지만 IP는 계속 산다.

### 사슬은 lane으로 나뉜다

메타데이터 함수는 1초마다 돈다. **그 결과로 매번 사슬 전체를 다시 돌면 틱이 그만큼 늘어난다.** 그래서 각 단계가 자기 lane에서 돌고 결과를 남긴다.

| 단계 | 어디서 | 남기는 곳 |
|---|---|---|
| 메타데이터 함수 | 자기 워커 (1s) | 캐시 |
| **green discovery** | **자기 lane** | **내구 checkpoint** |
| green 프로브 | 타겟별 워커 | 좌표 |

**틱이 하는 일은 checkpoint를 읽어 계획을 만드는 것뿐이다.** 순수 계산이라 싸고, 계획이 같으면 워커 집합도 그대로다.

green 멤버 목록이 내구 저장이어야 하는 이유는 **창 중에 재시작하면 좌표를 통째로 잃기 때문**이다. 다시 discovery를 도는 데 걸리는 시간이 곧 전환을 놓치는 시간이 된다. checkpoint는 **deployment 식별자로 울타리를 친다** — 이전 배포의 좌표를 이번 전환에 쓰지 않는다.

### 좌표는 둘이다 — IP와 이름

**검증된 IP를 먼저 dial하고, 무너지면 이름으로 내려온다.** 폴백 상태인 멤버는 매 패스 DNS로 IP를 다시 발견하므로 **실패한 IP를 계속 재시도하지 않는다.**

**교체 후보(`candidate`)는 두지 않는다.** 좌표를 미리 확정해 붙들지 않고 **게시 직전에 고르기** 때문이다 ([control.md](control.md)). 전이 규칙은 [../spec/observation.md](../spec/observation.md)에 있다.

### SQL이 빠뜨린 것이 타겟을 지우지 않는다

> 조용한 replica status 행은 죽음의 증거가 아니다. 내구 좌표는 계속 관측하고 **health만이 서빙을 결정한다.**

미싱 게이트를 green에도 그대로 적용한 것이다 ([../spec/gates.md](../spec/gates.md)).

**모든 Blue/Green 주기에 target 전체를 프로브한다.** writer만 보면 reader 목록이 낡는다 — 멤버십·health·좌표 이동은 전부 전환 사실이다.

---

## 조립은 여기 있지만 주체가 아니다

캐시와 CR을 읽어 `Snapshot` 하나로 복사하는 단계도 이 패키지에 있다. 자기 주기를 갖지 않고 control 틱의 첫 단계로 실행된다.

**복사이지 참조가 아니다.** 워커들이 계속 쓰는 중이므로, `Snapshot`이 캐시를 참조하면 control이 판단하는 도중에 값이 바뀐다. 그렇게 생긴 오류는 재현되지 않아 테스트로 잡을 수 없다.

---

## 함수

```go
type Coordinator struct{ /* cache, worker set, dialer */ }

// 계획과 실행 중 워커 집합의 차이를 맞춘다. 시작·정지와 캐시 삭제만 한다.
func (c *Coordinator) Sync(cr CRKey, plan control.ObservationPlan)

// 그 CR의 워커를 전부 멈추고 캐시 항목을 지운다.
func (c *Coordinator) Forget(cr CRKey)

// control 틱의 첫 단계. 복사만 한다.
func Assemble(c *Cache, cr *v1alpha1.PgBouncerAurora, now time.Time) control.Snapshot
```

`Sync`는 **판정을 담은 값을 만들지 않는다.** 반환값이 없는 것이 그 강제다 — 돌려줄 것이 있으면 그것을 누군가 판단에 쓰게 된다 (E1).

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestCoordinator_WorkerSetMatchesPlan` | 계획에 없는 워커가 남지 않는다 |
| `TestCoordinator_StoppingWorkerDropsCacheEntry` | 워커 정지와 캐시 삭제가 한 동작이다 |
| `TestCoordinator_SharedWireDialsOnce` | 좌표 둘이 같은 wire면 프로브는 하나 |
| `TestAssemble_CopiesNotReferences` | 조립 뒤 캐시를 바꿔도 Snapshot이 안 바뀐다 |

---

## 미확정

- **워커 기동·정지 비용** — 타겟이 자주 뜨고 지는 환경에서 goroutine 생성이 문제가 되는지. 되면 워커를 재사용하는 쪽을 본다
- **구독 우선순위를 유지할 것인가** — 옛 구현은 슬롯이 밀릴 때 전환 당사자를 먼저 찔렀다. 100ms 창에서 실제로 밀리는지 재고 나서 정한다
