# observe/coordinator — 워커 집합

**이 문서가 답하는 질문**: 누가 무엇을 관측하고 있는가를 무엇이 정하는가.

장르: 규범 · 수명: 리팩터링 시

대응: `internal/observe/coordinator.go`

---

## 타겟 지도는 계획이고, 계획은 control 이 만든다

```text
discovery 결과 + Missing 누적  ──▶  정제가 missing 게이트를 센다
                                        │
                                   ObservationPlan.Probes    ← 이것이 타겟 지도다
                                        │
                                   코디네이터가 그대로 실행한다
```

**코디네이터는 지도를 만들지 않는다.** 받은 계획과 도는 워커 집합의 차이만 맞춘다 — 판정이 여기 있으면 관측 계층이 판단하는 것이 되고 [I-7](invariants.md#i-7-판단-호출은-하나다)이 깨진다.

**Blue/Green 도 여기서는 특별할 것이 없다.** 준비모드에 lane 이 하나 늘고 좌표가 둘이 되는 것, 스위치에 이름이 바뀌어 구독이 갈리는 것 — 전부 **계획의 원소가 늘고 주는 일**이라 `Sync` 가 그대로 처리한다. 그 흐름은 [bluegreen.md](bluegreen.md)가 갖는다.

**backend 후보와 프로브 타겟은 다른 층이다.** 지도에 넣고 빼는 규칙은 missing 게이트가, backend 에 넣고 빼는 것은 health 게이트가 정한다 ([gates.md](gates.md)). 둘을 구분하지 않으면 미싱 게이트가 아무 일도 하지 않는다 — 유예로 타겟만 남기고 backend에서는 즉시 빼 버리면 그 유예가 무엇을 지키는지 알 수 없다.

---

***

## 워커 집합은 지도의 함수다

> **실행 중인 monitor 워커 집합은 항상 계획과 정확히 일치한다.**

매 조정 시점에 계획과 실행 집합을 맞춘다(선언적 동기화). **개별 워커가 자기 수명을 스스로 정하지 않는다.**

이 규칙이 없으면 지도에서 사라진 인스턴스를 계속 찌르는 워커가 남고, 그 결과가 캐시에 쌓인다. 그래서 **워커 정지와 캐시 항목 삭제는 한 동작이다**.

워커는 **타겟별로 격리**된다. 인스턴스 하나의 지연이나 실패가 다른 인스턴스 관측을 막지 않는다. 그래서 [concurrency.md](concurrency.md) 대장은 인스턴스마다 행을 늘리지 않고 `monitor` 한 행으로 유지한다 — **개수는 계획의 함수**이기 때문이다.

---

***

## 코디네이터 모습

**코디네이터는 CR 하나를 담당한다.** CR마다 하나씩 만들어지고 그 CR과 함께 사라진다.

```go
// Coordinator 는 CR 하나의 워커 집합을 소유한다.
type Coordinator struct {
    cr    CRKey   // 담당하는 CR. 만들 때 정해지고 바뀌지 않는다
    cache *Cache  // 전역 하나를 공유한다
    dial  Dialer  // 접속 정보 -> 연결. 워커에게 넘긴다 (아래)

    // 지금 돌고 있는 워커 전부. 계획과 이것을 diff 하는 것이 Sync 다.
    discovery         map[control.Lane]*worker[DiscoveryEntry]  // lane 당 하나. 각자 연결 둘
    bluegreenMetadata *worker[BlueGreenMetadataEntry]    // CR 당 하나. blue·green 연결 둘
    probe             map[control.SubscriptionKey]*worker[HostCheck]

    resolve *resolveLoop // 워커가 아니다 (아래). CR 당 하나
}

func NewCoordinator(cr CRKey, cache *Cache, dial Dialer) *Coordinator

// Dialer 는 접속 정보 하나로 연결 하나를 연다. 워커가 그것을 소유한다.
// 재연결도 여기로 다시 온다 — 워커는 어떻게 여는지 모른다.
//
// `DialTarget` 과 `AuthRef` 는 control 이 소유한다 ([control.md](control.md)) —
// 계획에 실려 나오는 값이므로 여기 두면 control 이 observe 를 import 해야 한다.
type Dialer interface {
    Dial(ctx context.Context, target control.DialTarget) (Conn, error)
}

// Conn 은 소스가 쿼리를 던지는 대상이다. 워커가 수명을 관리한다.
// pgx 를 그대로 노출하지 않는 이유는 워커 루프 전체를 fake 연결로 테스트하기
// 위해서다 — 수명 만료·backoff·재연결 직후 즉시 관측은 전부 워커의 규칙이고,
// 그것을 실제 Aurora 없이 잠글 수 있어야 한다 ([observe-worker.md](observe-worker.md)).
type Conn interface {
    Query(ctx context.Context, sql string, args ...any) (Rows, error)
    IsClosed() bool // 왕복이 없다. 이것이 참이면 워커가 다시 연다
    Close() error
}
```

### 왜 전역 하나가 아니라 CR별인가

전역 하나에 `map[CRKey]`를 두고 `Sync(cr, plan)`을 받는 모양도 된다. **그러면 다른 CR의 워커를 건드리는 것이 타입 수준에서 막히지 않는다** — `cr` 인자 하나가 틀리면 남의 워커를 끄게 되고, 그것을 막는 것은 산문뿐이다.

CR별로 두면 **건드릴 방법이 없다**(E1). 그리고 부수적으로:

| | |
| --- | --- |
| 수명 | 코디네이터의 삶이 곧 CR의 삶이다. 지울 것을 따로 기억하지 않는다 |
| 락 | **없다.** 호출자가 그 CR의 틱 하나뿐이다 |

**호출자가 하나라는 것이 락을 없앤다.** 틱은 CR별로 격리되어 있고 한 CR의 틱은 동시에 두 번 돌지 않으므로, 이 맵 셋을 두 goroutine이 만질 일이 없다 — 캐시 슬롯과 같은 논리다.

**RDS 워커는 여기 없다.** 전역 하나이고 CR 수명과 무관하므로 manager가 소유한다 ([ADR 0007](decisions/0007-rds-central-worker-token-bucket.md)).

**필드 넷이 곧 갱신자 목록이다.** 키가 캐시 스토어의 키와 같은 모양이어서 *"이 워커가 저 슬롯을 쓴다"*가 타입에서 보인다 — 슬롯 하나에 워커 하나라는 규칙이 여기서 구조로 나타난다. `bluegreenMetadata` 가 맵이 아니라 포인터 하나인 것도 같은 이유다: **슬롯이 하나이므로 워커도 하나여야 한다** ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)).

### resolve 는 워커가 아니라 코디네이터의 루프다

**연결이 없으므로 워커 골격을 쓰지 않는다.** 워커는 *"연결 하나를 붙들고"* 로 시작하는데 resolve 에는 붙들 것이 없다.

**코디네이터가 이미 이름 목록을 갖고 있다** — 계획이 준 구독마다 `Endpoint` 가 있고 클러스터 엔드포인트도 거기 있다. 따로 모을 필요가 없다.

```text
주기    1s 고정.  DNS TTL 이 5초라 더 빨리 돌려도 같은 답이 나온다
결과    슬롯 하나에 map[이름]IP 로 쓴다
갱신자  이 루프 하나
```

```go
// resolveLoop 은 이름을 IP 로 푸는 루프다. 워커 골격을 쓰지 않는다 — 붙들 연결이 없다.
type resolveLoop struct {
    cr    CRKey
    cache *Cache

    // Sync 가 통째로 갈아 끼운다. 캐시 항목과 같은 논리라 락이 없다
    // ([observe-cache.md](observe-cache.md)의 *"항목은 통째로 교체한다"*).
    names atomic.Pointer[[]string]

    stopped chan struct{}
    done    chan struct{}
}

// DNS zone TTL 이 5초라 더 빨리 돌 이유가 없고, 5초로 두면 최악 5초를 잃는다.
// 플래그를 두지 않는다 ([operator.md](operator.md)).
const resolveEvery = time.Second
```

**`Sync` 는 이름 목록이 바뀌면 루프에 새 목록을 준다.** 워커처럼 멈추고 다시 켜지 않는다 — 붙들고 있는 연결이 없어서 목록만 갈아 끼우면 된다.

## 코디네이터 함수

```go
// 계획과 실행 중 워커 집합의 차이를 맞춘다. 시작·정지와 캐시 삭제만 한다.
func (c *Coordinator) Sync(plan control.ObservationPlan)

// 워커를 전부 멈추고 이 CR 의 캐시 항목을 지운다. CR 삭제 · 리더십 상실에.
func (c *Coordinator) Stop()

// control 틱의 첫 단계. 복사만 한다.
func Assemble(c *Cache, spec control.SpecFacts, now time.Time) control.Snapshot
```

**`Sync`가 CR을 인자로 받지 않는다.** 받을 것이 없다 — 자기가 누구인지 이미 안다. 이것이 위 E1의 실제 모습이다.

`Sync`는 **판정을 담은 값을 만들지 않는다.** 반환값이 없는 것이 그 강제다 — 돌려줄 것이 있으면 그것을 누군가 판단에 쓰게 된다 (E1).

### `Sync` 가 하는 일

```text
계획이 요구하는 집합  vs  지금 도는 워커 집합

계획에만 있다              ->  슬롯을 만들고 워커를 켠다
둘 다 있고 spec 이 같다     ->  그대로
둘 다 있고 spec 이 다르다   ->  멈추고 다시 켠다.  **슬롯은 그대로 둔다**
워커에만 있다              ->  멈추고(동기) 캐시 항목을 지운다
```

### 비교는 `WorkerSpec` 통째로 한다

**키와 주기만 비교하면 물리 대상이 바뀐 것을 놓친다.**

```text
틱 N     {target, db-1, ip}  Address=A  Port=5432
틱 N+1   같은 키              Address=B  ← green 이 다른 IP 로 떴다
키·주기만 비교  ->  같다고 보고 기존 워커 유지
결과            ->  워커는 계속 A 를 관측한다
```

의미 키는 *"무엇을 알고 싶은가"* 이지 *"어디에 붙는가"* 가 아니다([observe.md](observe.md)). **주소·포트·자격증명·TLS·주기·예산·수명 중 하나라도 다르면 다른 워커다.**

### spec 만 바뀌면 슬롯을 보존한다

```text
구독이 계획에서 빠짐        ->  멈추고 슬롯을 지운다
같은 구독의 spec 만 바뀜    ->  멈추고 다시 켜되 **같은 슬롯을 넘긴다**
```

**물리 대상이 바뀌었다고 캐시를 비우면 안 된다.** 그 변화 자체가 control 이 읽어야 할 사실이고([observe-probe.md](observe-probe.md)의 *"대상이 바뀌어도 비우지 않는다"*), 게이트가 세던 연속 횟수도 함께 사라진다([observe-cache.md](observe-cache.md)).

> **평상시 `Sync` 는 아무것도 하지 않는다.** 계획이 그대로면 diff 가 비고, 워커는 자기 주기로 계속 돌고 있다. **틱마다 워커를 띄우거나 관측을 실행하지 않는다** — 워커의 수명과 control 틱은 서로 독립이다.

**주기가 다르면 다른 워커다.** 도는 워커의 주기를 바꾸는 경로를 두지 않는다(위) — 그래서 여기 재기동이 나타난다.

**멈추는 것과 지우는 것이 한 동작이다.** 사이에 틈이 있으면 늦은 쓰기가 지운 항목을 되살린다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestCoordinator_WorkerSetMatchesPlan` | 계획에 없는 워커가 남지 않는다 |
| `TestCoordinator_StoppingWorkerDropsCacheEntry` | 워커 정지와 캐시 삭제가 한 동작이다 |
| `TestCoordinator_SpecChangeRestartsWorker` | 주소만 바뀌어도 워커를 갈아 끼운다 |
| `TestCoordinator_SpecChangeKeepsSlot` | 그때 누적과 엣지 버퍼가 살아남는다 |
| `TestCoordinator_StopDropsOnlyOwnCR` | 자기 CR 것만 지운다 |
