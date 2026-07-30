# control — 판단

**이 문서가 답하는 질문**: 틱 하나가 무엇을 받아 무엇을 내놓는가.

장르: 설계 · 수명: 리팩터링 시

대응: `internal/control/`

시나리오별 규칙은 `scenarios/`가, 게이트 임계값은 [../spec/gates.md](../spec/gates.md)가, 무엇이 남는지는 [../spec/state.md](../spec/state.md)가 정한다. 이 문서는 **판단의 입출력 모양**만 다룬다.

---

## 입구는 하나다

```go
func Decide(snap Snapshot, now time.Time) Decision
```

시계도, 네트워크도, Kubernetes도 없다. 같은 입력에 항상 같은 출력이 나온다 ([ADR 0008](../decisions/0008-control-boundary-is-a-signature.md), E1).

`Decide` · `Snapshot` · `Decision` 셋만 export한다. 시나리오 판정 함수가 소문자이므로 runtime이나 apply가 그것을 부를 **방법이 없다** ([../spec/boundaries.md](../spec/boundaries.md)).

## 틱 하나는 정제부터 시작한다

```text
Snapshot
   │
   ▼  evidence(snap, now)          1차 정제 — 순수
evidenceSet
   │
   ▼  어느 시나리오가 주도권을 갖는가
   │
   ▼  writer · reader · bluegreen · upgrade
Decision
```

**정제 단계가 없으면 시나리오마다 같은 계산을 한다.** 그것만이면 낭비로 끝나지만, 더 나쁜 일이 생긴다.

```text
writer.go   "r1 은 healthy"     →  reader 목록에 r1 을 남긴다
reader.go   "r1 은 unhealthy"   →  r1 을 뺀다
                                   ← 같은 틱에 모순된 게시
```

같은 `Snapshot`에서 출발했는데도 **게이트를 각자 세면 결론이 갈릴 수 있다.** 정제를 한 번만 하고 그 결과를 나누면 그 자리가 없어진다.

### 시나리오는 `Snapshot`을 보지 않는다

```go
func Decide(snap Snapshot, now time.Time) Decision {
    ev := evidence(snap, now)
    ...
}

// 시나리오 판정은 정제된 사실만 받는다 — Snapshot 이 인자에 없다 (E1)
func decideWriter(ev evidenceSet, cur *cursor, now time.Time) ...
func decideReader(ev evidenceSet) ...
```

**`Snapshot`을 인자에서 빼는 것이 강제 장치다.** 원시 관측을 볼 방법이 없으면 게이트를 다시 셀 방법도 없다.

### 정제가 만드는 것

```go
type evidenceSet struct {
    Sufficient bool                     // 부족하면 어느 시나리오도 열지 않는다
    Reject     *specRejection           // ADR 0014
    Writer     string                   // 중재와 freshness 를 통과한 확정
    Members    map[string]memberEvidence
    BlueGreen  blueGreenEvidence
}

type memberEvidence struct {
    Role       Role
    Healthy    bool   // 게이트 통과 결과 — **좌표 여럿을 합성한 것**
    Missing    bool
    Deleting   bool   // RDS 가 알려 준 것
    Coordinate string // 게시 직전에 고를 좌표
}
```

**`Healthy`가 합성의 자리다.** 캐시에는 좌표(구독) 단위 주소 health만 쌓이므로([cache.md](cache.md)), *"어느 좌표로든 닿았는가"*는 여기서 만든다. 규칙은 [../spec/evidence.md](../spec/evidence.md)와 [../spec/gates.md](../spec/gates.md)가 정한다.

**`Coordinate`도 여기서 고른다.** *"좌표는 게시 직전에 고른다"*(아래)의 그 시점이 정제다 — 시나리오가 각자 고르면 writer와 reader가 같은 멤버를 다른 주소로 게시할 수 있다.

### 주도권도 정제 위에서 정한다

계층과 근거는 [ADR 0015](../decisions/0015-judgment-has-a-priority.md)가 소유한다. 한 토폴로지 교란에 한 시나리오만 반응한다. **B/G 창이 열려 있으면 failover 창을 억제하고**([../scenarios/bluegreen.md](../scenarios/bluegreen.md)), writer 창 중에는 reader가 목록을 줄이지 못한다([../scenarios/writer.md](../scenarios/writer.md)).

그 판정은 시나리오 **밖**에 있어야 한다. 안에 두면 서로를 알아야 하고, 서로를 아는 시나리오는 순서에 의존한다.

---

## Decision이 담는 것

```text
Hosts        writer · reader backend 목록
Status       CR에 쓸 내구 상태 (커서와 표시)
NextTick     다음 틱까지의 간격
Observation  관측 계획
RDS          이 틱에 쏠 immediate 요청 (없으면 없음). 답은 다음 틱이 캐시에서 본다
```

**전부 최종 상태형이다.** 실행 순서가 필요하면 필드를 늘리는 것이 아니라 step을 나눈다 ([ADR 0006](../decisions/0006-phase-is-a-transition-cursor.md)).

---

## 관측 계획은 control이 만든다

코디네이터는 스스로 무엇을 볼지 정하지 않는다. **`Decision`에 실려 오는 계획을 받아 실행한다.** 계획의 필드는 [../spec/observation.md](../spec/observation.md)가 정한다.

### 계획을 만드는 것은 관측하는 것이 아니다

> **틱 안에서 discovery도 프로브도 돌지 않는다.** `Decide`는 캐시 복사본만 보고 계획을 **계산**한다.

```text
틱 N    조립 (캐시 복사)  →  Decide (순수 계산)  →  Sync (워커 켬·끔)
                                                      │
틱 N+k  ◀───────── 새 워커의 첫 결과가 캐시에 ─────────┘
```

`Sync`는 goroutine을 켜고 끄기만 하고 결과를 기다리지 않는다. **반환값이 없는 것이 그 강제다** — 돌려줄 것이 있으면 그것을 기다리게 된다 (E1). 새로 켠 구독의 첫 관측은 자연히 **다음 틱 이후**에 반영된다.

유일한 예외가 RDS immediate이고, 그것은 의도적으로 동기다. 그래서 그 틱은 ~1초짜리가 되고, 그래서 immediate은 드물어야 한다 ([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)).

### RDS immediate은 틱을 넘긴다

`Decide`는 RDS를 부르지 않는다. *"이 근거가 필요하다"*를 `Decision.RDS`에 담아 내놓고 호출은 runtime이 한다.

**답을 그 틱에 쓰지는 못한다.** 호출이 끝나면 결과는 캐시로 들어가고([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)), 그것을 읽는 것은 다음 틱의 조립이다.

```text
틱 N    조립 → Decide → 커서 커밋 → Sync → RDS 호출 → 끝
                        (CR 쓰기)   (가속)   (~1초)
                        게시는 없다          답은 캐시로

틱 N+1  조립(캐시에 답 있음) → Decide → 게시
```

순서에 이유가 있다.

- **커서 커밋이 호출보다 먼저다.** CR 쓰기가 stale `resourceVersion`으로 막히면 호출도 하지 않는다. 낡은 판단으로 API 예산을 태우지 않는다 ([../spec/state.md](../spec/state.md))
- **`Sync`가 호출보다 먼저다.** 가속을 먼저 반영해야 그 1초 동안 monitor가 짧은 주기로 수집한다. 뒤에 두면 1초를 버린다
- **호출이 마지막이다.** 이 틱에 더 할 일이 없다

### 커서가 주도권을 넘긴다

틱을 넘기므로 다음 틱이 **자기가 무엇을 묻고 있었는지** 알아야 한다. 근거에서 다시 유도하게 두면 정제가 *"blue writer 쓰기가 잠겼던 상황이 지금도 성립하는가"*를 매번 재구성하고, 그 사이 관측이 흔들리면 **주도권이 다른 시나리오로 넘어간다** ([ADR 0015](../decisions/0015-judgment-has-a-priority.md)).

그래서 호출 전에 `Suspect` 커서를 커밋한다. 다음 틱의 정제는 그 커서를 읽고 같은 시나리오에 주도권을 준다.

| `Suspect`가 넘기는 것 | |
|---|---|
| 주도권 | 다음 틱이 Blue/Green 경로를 이어받는다 |
| 가속 | 100ms 틱을 유지한다 |
| `since` | 만료 시계의 기준 |

게시하지 않으므로 **취소할 수 있다** ([../spec/state.md](../spec/state.md)). 답이 오지 않거나 스위치가 아니었으면 커서를 버린다.

**`Sync`를 부르는 것은 runtime이고 틱의 마지막이다** ([../runtime/concurrency.md](../runtime/concurrency.md)). 워커는 프로세스 내부 자원이고 대장이 그것을 소유한다 — apply는 클러스터 바깥 상태(CR·ConfigMap)를 쓰는 곳이라 종류가 다르다.

**커서를 커밋하지 못한 판단으로 워커를 움직이지 않는다.** 그러면 다음 틱이 **자기가 시작한 적 없는 관측**을 보게 된다. 계획이 최종 상태형이므로 한 틱 늦어도 다음 틱이 같은 계획을 다시 낸다.

### 계획이 판정인 이유

계획을 만드는 데 필요한 것이 전부 판정이기 때문이다.

| 계획이 정하는 것 | 근거 | 누구의 판정인가 |
|---|---|---|
| 어떤 멤버를 보는가 | 타겟 지도 | missing 게이트 |
| 어느 좌표로 보는가 | IP가 닿는가 | 주소 health |
| 얼마나 자주 보는가 | 지금 어떤 창인가 | phase |

관측 계층에 두면 이 셋을 거기서 **다시** 판정하게 되고, 판정이 두 곳이 된다 ([I-7](../spec/invariants.md#i-7-판단-호출은-하나다)).

> 옛 구현의 코디네이터는 계획을 만들려고 `status.blueGreen.phase`·`status.failover.phase`·`status.topology.writer`를 되읽었다. **관측이 판정 결과를 되읽는 방향이 뒤집힘의 증거다.**

**계획은 최종 상태형이다.** 코디네이터가 하는 일은 계획과 현재 워커 집합의 차이를 맞추는 것뿐이다. Blue/Green 창에서 "지도를 고정한다"는 것은 **창이 열린 동안 같은 계획을 계속 내보낸다**는 뜻이다.

늦게 도착한 결과는 세대 번호가 아니라 **구독 키가 막는다.** 좌표가 키에 들어 있으므로 계획이 바뀌면 키가 달라지고, 키가 같다면 그 결과는 여전히 유효하다.

### 주기도 계획의 일부다

| 모드 | monitor | discovery | control 틱 |
|---|---|---|---|
| 평상시 | 10s | 3s | 1s |
| B/G 준비 | 1s | 3s | 1s |
| failover · B/G 창 | **100ms** | 3s | **100ms** |

**가속은 그 CR에만 걸린다.** 전역으로 올리면 CR 수만큼 CPU가 곱해진다.

**discovery는 어느 모드에서도 올라가지 않는다.** 새 topology는 +6.2s에 보이고 3s 주기면 최악 +9.2s에 잡으므로, 더 조여도 Aurora가 더 일찍 알려 주지 않는다.

---

## 좌표는 게시 직전에 고른다

> host 목록을 바꾸는 **그 틱의 스냅샷**에서 그때 healthy한 것으로 writer·reader의 `ip:port`를 고른다.

미리 확정해 들고 있다가 쓰지 않는다.

이것이 `candidate` 좌표를 없앤 진짜 근거다 ([../spec/observation.md](../spec/observation.md)). 미리 확정해 두지 않으므로 **"붙들고 있던 것과 새로 나타난 것"이라는 대립 자체가 생기지 않는다.**

전환 중에 green 인스턴스가 죽어 다른 호스트에서 다른 IP로 떠도 마찬가지다. discovery는 계속 돌고 있으므로 새 IP가 타겟 지도에 들어오고 health 판정을 받는다. **점프 직전에 고르면 그 결과가 그대로 반영된다.**

Blue/Green의 1차 점프(green으로)와 2차 점프(이름 정상화 후)가 같은 구조다 ([../scenarios/bluegreen.md](../scenarios/bluegreen.md)).

**대신 좌표를 얻는 사슬을 짧게 유지해야 한다.** 고를 시점에 최신 관측이 이미 캐시에 있어야 하므로, 점프 직전에 추가 프로브를 도는 설계는 그만큼 전환을 늦춘다.

---

## 조립은 판정하지 않는다

`Snapshot`은 캐시와 CR을 복사한 것이다. **거기에 `Fresh` 같은 판정 결과는 들어가지 않는다.**

값과 `ObservedAt`을 함께 복사하고, **얼마나 낡으면 못 쓰는가는 판정마다 다르므로 여기서 정한다.** discovery는 마지막 관측을 그냥 믿고, 전환 판정은 훨씬 짧은 창만 인정한다.

멤버 health도 여기서 합성한다 — 캐시에는 구독 단위 주소 health만 쌓이므로, 한 멤버의 구독들을 겹쳐 "어느 좌표로든 닿았는가"를 만드는 것이 판정 쪽 일이다 ([cache.md](cache.md)).

---

## 미확정

- **`Decision.RDS`의 `EvidenceKind` 목록** — 모양은 *"이 근거가 필요하다"*로 정해졌다. [../spec/observation.md](../spec/observation.md)의 immediate 트리거 셋이 초기 목록이고, 늘어나는지 보면서 확정한다
