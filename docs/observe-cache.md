# observe/cache — 관측 결과를 담는 곳

**이 문서가 답하는 질문**: 관측 결과를 무엇에 어떻게 담고 누가 만지는가.

장르: 규범 · 수명: 리팩터링 시

대응: `internal/observe/cache.go`

---

## 스토어는 일곱이다

| 스토어 | 키 | 항목 | 갱신자 | 주기 |
|---|---|---|---|---|
| `discovery` | `{CR, lane}` | `DiscoveryEntry` | 그 lane 의 discovery 워커 | 3s |
| `probe` | `{CR, lane, member, coordinate}` | `ProbeEntry` | 그 구독의 monitor 워커 | 10s · 1s · 100ms |
| `bluegreenMetadata` | CR | `BlueGreenMetadataEntry` | 그 CR 의 B/G 워커 | 60s · 1s · 100ms |
| `resolve` | CR | `ResolveEntry` | 그 CR 의 resolve 루프 | 1s |
| `rds` | CR | `RDSEntry` | RDS 중앙 워커 | 5분 + immediate |
| `rdsImmediate` | CR | `immediateBox` | RDS 중앙 워커 | 발급·완료·만료 시 |
| `kube` | CR | `KubeEntry` | informer | watch |

**`rds` 도 CR 별이다.** 호출은 리전 벌크 하나지만([ADR 0007](decisions/0007-rds-central-worker-token-bucket.md)) **결과는 CR 별로 나눠 쓴다** — 그러지 않으면 CR 하나만 물어본 immediate 결과가 나머지 CR 의 값을 지운다([observe-rds.md](observe-rds.md)).

**갱신자는 여전히 하나다.** 중앙 워커 하나가 슬롯 N 개를 다 쓰므로 두 goroutine 이 같은 슬롯에 쓸 일이 없다.

**나눠 쓰는 것이 원자적이지 않아도 된다.** 각 CR 의 틱은 자기 슬롯만 읽고, 다른 CR 슬롯이 한 틱 옛 값이어도 무관하다 — *"항목 간 원자성이 필요하지 않다"* 가 이미 규칙이다([concurrency.md](concurrency.md)).

### `discovery` 만 `lane`이 키에 들어간다

**`discovery` 는 워커가 CR 당 하나가 아니다.** source lane 과 target lane 이 **별도 워커**로 돌기 때문에 슬롯도 둘이어야 한다.

`bluegreenMetadata` 는 다르다. **워커 하나가 blue·green 양쪽에 동시에 묻고 결과 하나를 낸다** ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)) — 갱신자가 하나이므로 슬롯도 하나다.

> 이전 초안은 이것도 lane 마다 워커를 뒀고, 그때는 키에 lane 이 없으면 **두 워커가 같은 슬롯을 덮어썼다.** 워커를 하나로 합치면서 그 자리가 사라졌다 — **규칙을 지우는 대신 규칙이 성립할 자리를 없앤 것이다.**

> **`blue`/`green`은 `source`/`target`과 같은 축이다.**

Blue가 지금 쓰는 클러스터이고 green이 전환 대상이므로, 아래 코디네이터 절의 lane 어휘를 그대로 쓴다. 어휘를 하나로 두면 *"blue는 source인가"*를 매번 되묻지 않는다.

**항목의 필드는 위가 정한다** — 소스가 무엇을 돌려주는지와 같은 자리에 있어야 어긋나지 않는다. 이 문서는 아래 `ProbeEntry`만 직접 다룬다. 그것만 원시 결과가 아니라 **누적**을 들기 때문이다.

---

## 모습

```go
// Lane(source|target) 과 Coordinate(endpoint|ip) 는 control 이 소유한다
// ([control.md](control.md)) — 계획에 실려 나가는 축이므로 여기 두면 control 이
// observe 를 import 해야 한다. 캐시는 그 값을 키에 받아 쓴다.
//
// Coordinate 가 둘뿐인 이유는 프로브 대상이 인스턴스뿐이기 때문이다 —
// 클러스터 엔드포인트는 프로브하지 않고 resolve 가 본다 ([observe.md](observe.md)).

type CRKey struct {
    Namespace string
    Name      string
}

// LaneKey 는 CR 하나 안에서 lane 별로 갈리는 스토어의 키다.
type LaneKey struct {
    CR   CRKey
    Lane control.Lane // source | target
}

// ProbeKey 는 캐시의 프로브 스토어 키다. LaneKey 와 같은 모양 —
// control 이 준 의미 키에 코디네이터가 자기 CR 을 붙인 것이다.
type ProbeKey struct {
    CR  CRKey
    Sub control.SubscriptionKey // { control.Lane, Member, Coordinate } — CR 이 없다
}

type Cache struct {
    // mu 는 **키 집합만** 보호한다. 항목 내용은 보호하지 않는다.
    mu        sync.RWMutex
    discovery map[LaneKey]*atomic.Pointer[DiscoveryEntry]
    probe     map[ProbeKey]*atomic.Pointer[ProbeEntry]
    bluegreenMetadata map[CRKey]*atomic.Pointer[BlueGreenMetadataEntry]
    resolve   map[CRKey]*atomic.Pointer[ResolveEntry]
    kube      map[CRKey]*atomic.Pointer[KubeEntry]

    rds map[CRKey]*atomic.Pointer[RDSEntry] // periodic 이 만든 전체 그림

    // immediate 의 상태와 답을 **한 값으로** 든다. 둘로 나누면 읽는 쪽이
    // 찢어진 그림을 본다 ([observe-rds.md](observe-rds.md)).
    rdsImmediate map[CRKey]*atomic.Pointer[immediateBox]
}
```

**`Cache` 자신은 CR 필드를 들지 않는다.** 전역 하나이고 모든 CR 이 공유하기 때문이다 — 들면 그 하나가 어느 CR 의 것인지 물어야 하고, 답이 없다. **CR 은 모든 키에 있다.**

### resolve 항목

```go
// ResolveEntry 는 이 CR 이 쓰는 이름 전부가 지금 어디를 가리키는가다.
// resolve 루프 하나가 이 항목 하나를 갱신한다 ([observe-coordinator.md](observe-coordinator.md)).
type ResolveEntry struct {
    Checked    bool      // 루프가 한 바퀴라도 돌았는가
    ObservedAt time.Time // 마지막으로 돈 시각
    // 이름 -> 마지막으로 성공한 결과. 값 타입은 control 이 소유한다.
    Names map[string]control.ResolvedName
}
```

**이번 바퀴에 실패한 이름은 지우지 않고 이전 값을 그대로 둔다.** 대신 그 이름의 `At` 이 갱신되지 않으므로 **낡음은 읽는 쪽이 `At` 으로 판정한다.** 지워 버리면 *"조회가 안 됐다"* 와 *"그 이름이 구독에 없다"* 가 같은 모양이 되고, 그 둘은 다른 답을 부른다.

**슬롯이 CR 당 하나다.** 이름마다 슬롯을 두면 갱신자가 하나인데 슬롯이 여럿이라 한 바퀴의 결과가 여러 시점으로 흩어진다 — 이름 둘을 비교하는 판정(`blueEndpointRepointed`)이 서로 다른 바퀴의 값을 보게 된다.

**`SubscriptionKey`는 control이 소유한다.** 관측 계획에 실려 나가는 값이므로 여기 두면 control이 observe를 import하게 된다 ([boundaries.md](boundaries.md)).

### CR 은 계획이 아니라 코디네이터가 붙인다

`SubscriptionKey`에 CR 이 없는 것이 의도다.

```text
control 이 만드는 것   { Lane, Member, Coordinate }        의미만
캐시가 쓰는 것        { CR } + 위                          코디네이터가 자기 CR 을 붙인다
```

**control 이 다른 CR 의 구독을 이름 지을 방법이 없다**(E1). 코디네이터가 CR 별이므로 붙일 CR 도 하나뿐이고, 그래서 틀릴 자리가 없다 — `Sync`가 CR 을 인자로 안 받는 것과 같은 논리다.

캐시의 프로브 스토어만 전역이므로 CR 이 필요하다. **코디네이터의 `probe` 맵은 이미 CR 별이라 의미 키만으로 충분하다.**

### 뜨거운 경로에 락이 없다

락이 있는 것이 *"잠그지 않는다"*와 모순처럼 보이는데, **보호 대상이 다르다.**

| 무엇 | 빈도 | 어떻게 |
|---|---|---|
| 항목 내용 갱신 | 초당 수십~수백 | **`atomic.Pointer.Store`** — 락 없음 |
| 키 추가·삭제 | **계획이 바뀔 때만** | `mu` 를 짧게 잡는다 |

`atomic.Pointer`를 **맵 값으로** 두는 것이 이 분리를 만든다. 맵 전체를 `atomic.Pointer[map[...]]`로 두면 항목 하나 갱신에 맵을 복사해야 하고, 100ms 주기에서 그것이 곧 초당 수백 번의 맵 할당이다.

### discovery 슬롯도 누적한다 — missing 카운터

**`probe` 만 누적하는 것이 아니다.** missing 게이트는 멤버별 **연속 미관측 횟수와 최초 부재 시각**을 요구하는데([gates.md](gates.md)), 그것은 *"관측의 부재"* 라 프로브가 셀 수 없다.

```go
// discovery 슬롯은 이전 목록과 새 목록을 비교해 Missing 을 누적한다.
func (c *Cache) discoverySlot(key LaneKey) *discoverySlot
func (s *discoverySlot) Put(e DiscoveryEntry, now time.Time)
```

```text
Checked=false 인 패스   ->  세지 않는다.  조회 실패와 멤버 부재는 다르다
멤버가 목록에 있다       ->  그 멤버의 Missing 을 지운다
멤버가 목록에 없다       ->  Count++ · Since 는 처음 사라진 시각 그대로
```

**임계값과 비교하지 않는다.** 그것은 control 의 일이다 — *"워커는 카운터를 늘 같은 규칙으로 누적하고, control 이 임계값과 비교해 결론짓는다"* 가 이미 규칙이다([gates.md](gates.md)). **probe 에만 적용하던 그 경계를 discovery 에도 그대로 쓴다.**

**재시작하면 0 에서 시작한다.** 그동안은 미관측이라 판단하지 않고 기존 구성이 유지된다([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)) — 프로세스 로컬로 두는 대가이고, gates.md 가 health 카운터에 대해 이미 받아들인 것과 같다.

### 워커는 맵을 조회하지 않는다

```go
// probeSlot 은 구독 하나의 누적을 든다. 코디네이터가 워커를 켤 때 넘긴다.
// **맵을 들지 않는다** — 그래서 워커의 뜨거운 경로에 조회도 락도 없다.
type probeSlot struct {
    key ProbeKey
    ptr *atomic.Pointer[ProbeEntry] // 위 맵이 든 것과 같은 포인터다
}

// 코디네이터가 워커를 켤 때 그 구독의 슬롯을 만들어 넘긴다.
func (c *Cache) probeSlot(key ProbeKey) *probeSlot
```

워커는 기동 시 받은 슬롯에 `Put`만 한다. **자기 뜨거운 경로에 맵 조회도 락도 없다.**

읽는 쪽은 조립 하나이고 틱마다 한 번 `RLock`으로 전체를 훑는다 — **틱당 한 번이므로 경합이 사실상 없다.**

이 구조가 **워커 정지와 슬롯 삭제가 한 동작이어야 하는 이유**도 설명한다(아래). 슬롯을 지워도 멈추지 않은 워커는 자기가 들고 있는 포인터에 계속 쓰고, **그 쓰기는 아무도 읽지 않는 곳으로 사라진다** — 조용히 관측을 잃는다.

---

## 항목마다 갱신자가 정확히 하나다

> **어떤 캐시 항목도 두 goroutine이 쓰지 않는다.**

이 문서 전체가 이 한 줄 위에 서 있다. 위 표의 **키 설계가 그것을 만든다** — 구독 하나에 워커 하나이므로 구독 키가 곧 갱신자의 이름이다.

읽는 쪽은 **조립 하나**뿐이고 틱마다 한 번 읽는다. 갱신자가 하나이고 읽는 쪽이 하나이면 남는 경합은 그 둘 사이뿐이고, 그것은 원자적 참조 교체 하나로 끝난다.

> **`writer`·`reader`는 Aurora 역할에만 쓴다.** 동시성 문맥에서는 `갱신자`·`읽는 쪽`이라 부른다 — 이 프로젝트에서 그 두 단어는 이미 예약되어 있다.

### 항목은 통째로 교체한다

```text
쓰기:  이전 항목을 읽어 새 항목을 만든다 → Store
읽기:  Load → 그 시점 항목을 본다
```

**항목은 만들어진 뒤 바뀌지 않는다.**

엣지 큐도 복사하지 않는다. `[]Edge`에 append하고 만료분을 앞에서 자른 뒤 **슬라이스 헤더째 교체**하면, 먼저 Load한 쪽은 자기가 본 길이까지만 보므로 뒤에 덧붙는 값과 겹치지 않는다. 이 방식이 아니면 100ms 주기에서 600개짜리 큐를 초당 10번 복사하게 된다.

**잠금 구간 안에서 I/O를 하지 않는다**는 규율은 락이 없으므로 자동으로 성립한다. **CR에는 쓰지 않는다** ([concurrency.md](concurrency.md)).

---

## 프로브 항목

```go
type ProbeEntry struct {
    Key        ProbeKey
    Level      Level     // 지금 어떤 상태이고 얼마나 그러했는가
    Edges      []Edge    // 최근 60초 샘플. 읽어도 줄지 않는다
    StartedAt  time.Time // **결과가 오기 전에** 찍는다
    ObservedAt time.Time
}
```

`Edge`가 완료된 샘플 하나하나의 스트림이라면 **`Level`은 그것을 접은 요약**이다. 두 타입 다 위가 정의한다.

워커가 하는 일은 이것뿐이다.

```text
결과가 도착할 때마다      →  Edge 하나 push
        이전과 같은 상태  →  Count++
        다른 상태         →  Since·Count 리셋
언제나                    →  60초 넘은 Edge 잘라내기
```

**임계값과 비교하지 않는다.** 그것은 control의 일이다 ([I-7](invariants.md#i-7-판단-호출은-하나다)).

### 카운터는 구독 단위로만 쌓인다

워커는 자기 구독 하나만 안다. 그래서 캐시에 쌓이는 것은 **주소 health**다 — "이 좌표로 닿았는가".

**멤버 health는 캐시에 없다.** "어느 좌표로든 닿았는가"는 한 멤버의 구독 여럿을 시간축에서 겹쳐 봐야 나오고, 그 재료가 60초 엣지 큐다.

두 워커가 한 멤버 항목을 함께 쓰게 두면 유일 writer 규칙이 깨진다. **합성은 읽는 쪽에서 한다.**

---

## 지우는 것이 담는 것만큼 중요하다

> 지도에서 빠진 구독의 항목은 **워커를 멈출 때 함께 지운다.**

없는 backend에 대한 `healthy`가 캐시에 남는 것이 이 프로젝트에서 가장 위험한 실패 모드다. 워커만 멈추고 항목을 남기면 마지막 관측이 영원히 신선해 보인다.

`ObservedAt`으로 낡음을 판정하면 되지 않느냐는 반론이 있으나, 그러면 **모든 소비자가 그 판정을 기억해야 한다.** 지워 버리면 기억할 것이 없다.

---

## 캐시 함수

```go
func NewCache() *Cache

// 코디네이터가 부른다. 슬롯을 만들어 워커에게 넘긴다.
func (c *Cache) probeSlot(key ProbeKey) *probeSlot

// 워커가 부른다 — 맵을 거치지 않는다
func (s *probeSlot) Start(now time.Time)                  // 던지기 직전
func (s *probeSlot) Put(res HostCheck, now time.Time)     // 답이 왔을 때

// 워커가 부른다 — lane 별로 하나씩이라 맵 조회로 충분하다
func (c *Cache) PutDiscovery(k LaneKey, e DiscoveryEntry)
func (c *Cache) PutBlueGreenMetadata(cr CRKey, e BlueGreenMetadataEntry)
func (c *Cache) PutKube(cr CRKey, e KubeEntry)
func (c *Cache) PutRDS(cr CRKey, e RDSEntry)

// 코디네이터의 resolve 루프가 부른다
func (c *Cache) PutResolve(cr CRKey, e ResolveEntry)

// RDS 중앙 워커만 부른다. 셋 다 상자를 통째로 교체한다 —
// 상태와 답이 한 포인터에 있으므로 중간 그림이 보이지 않는다.
func (c *Cache) putRDSPending(cr CRKey, b immediateBox)
func (c *Cache) completeRDSIfCurrent(cr CRKey, id uint64, r RDSResult)
func (c *Cache) expireRDSPending(cr CRKey, id uint64, now time.Time)

// 조립이 부른다 — **성공한 답**을 근거로 쓰면서 그 자리를 비운다.
// id 가 지금 티켓일 때만 지운다. 그 사이 새 질문이 발급됐으면 건드리지 않는다.
//
// 실패한 답은 여기서 안 지운다 — 지우면 다음 틱이 곧바로 다시 쏘고,
// RDS 가 죽어 있는 동안 100ms 마다 토큰을 태운다 ([concurrency.md](concurrency.md)).
func (c *Cache) consumeRDSIfCurrent(cr CRKey, id uint64)

// 커서를 해제할 때 부른다. **실패로 굳은 답을 회수한다.**
// 회차가 끝나야 같은 질문을 다시 물을 자격이 생긴다.
func (c *Cache) clearRDSPending(cr CRKey)

// 코디네이터가 부른다 — 워커 정지와 짝이다
func (c *Cache) dropProbe(key ProbeKey)
func (c *Cache) dropCR(cr CRKey)

// 조립만 부른다 — 틱당 한 번
func (c *Cache) view(cr CRKey) cacheView

// nil 은 미관측이다. zero 값과 구별되어야 한다.
type cacheView struct {
    CR        CRKey     // 누구 것인가. 다른 CR 것과 섞이지 않게 한다
    Discovery map[control.Lane]*DiscoveryEntry
    BlueGreenMetadata *BlueGreenMetadataEntry
    Probes    []ProbeEntry
    Resolve      *ResolveEntry
    RDS          *RDSEntry     // periodic
    RDSImmediate *immediateBox // 상태와 답이 한 값이다
    Kube      *KubeEntry
}
```

### 프로브 수명 전체가 API에 있어야 한다

이전 초안은 `Put` 하나뿐이었다. **그러면 다섯 가지를 구현할 수 없다.**

| 필요한 것 | 무엇이 없었나 |
|---|---|
| **stall 판정** | `StartedAt`을 **결과가 오기 전에** 찍는 호출이 없었다. `Put`은 답이 왔을 때 부르는 것이다 |
| 어디까지 처리했는지 | 엣지에 순번이 없어 *"이만큼 봤다"*를 말할 수 없었다 |
| lane 구분 | 위 ④ |

`Start`와 `Put`이 갈리는 것이 **stall 판정의 전부다.** `StartedAt > ObservedAt`이 *"던졌는데 답이 안 왔다"*이고, 그 간격이 주기를 크게 넘으면 워커가 멈춘 것이다 ([evidence.md](evidence.md)).

### 소비자가 매 틱 읽으므로 순번이 필요 없다

이전 초안은 엣지마다 순번을 발급하고 control 이 *"여기까지 봤다"* 를 적어, **밀려난 전이가 있는지** 판정하게 했다. **그 프로토콜을 두지 않는다.**

밀려나려면 control 이 60초 동안 안 읽어야 한다.

```text
창       프로브 100ms · 틱 100ms   ->  매 틱 한 개.  600 칸 버퍼가 안 찬다
평상시   프로브 10s   · 틱 1s      ->  60초에 여섯 개
```

**60초를 못 읽는 경우는 프로세스가 죽은 것이고, 그러면 캐시도 함께 사라진다.** 성립할 자리가 없는 규칙이다.

**소비자도 없었다.** *"못 본 전이가 있다"* 를 알았을 때 무엇을 하는지가 어느 시나리오에도 없고, 표시를 담을 필드도 `ProbeFacts` 에도 CR status 에도 없었다.

> 규칙을 지우는 가장 좋은 방법은 **그 규칙이 성립할 자리를 없애는 것**이다.

**순서는 `At` 이 답한다.** 프로브 주기가 100ms 이상이므로 같은 시각에 둘이 들어오지 않는다.

### 각 메소드가 하는 일

**`probeSlot(key)` — 없으면 만든다.**

```text
mu.Lock
  이미 있으면 그것을 준다        ← 재시작한 워커가 옛 누적을 이어받는다
  없으면 빈 슬롯을 만들어 준다
mu.Unlock
```

**있으면 그대로 주는 것이 중요하다.** 새로 만들어 주면 워커가 재시작할 때마다 `Level.Count`가 0으로 돌아가고, **게이트가 매번 처음부터 세게 된다.**

**`Start(now)` — 던지기 직전에 시각만 찍는다.**

```text
이전 항목 Load → StartedAt = now → Store
```

**`Put(res, now)` — 누적을 갱신한다. 락 없다.**

```text
이전 항목 Load  (없으면 zero 에서 시작)
  Edge append
  res.Reachable 이 이전과 같으면  →  Count++
                        다르면  →  Since = now · Count = 1
  60초를 넘긴 Edge 를 앞에서 자른다   ← 세지 않는다. 판정은 읽는 쪽이 한다
  ObservedAt = now
새 항목 Store
```

**임계값과 비교하지 않는다.** 무엇이 유실인지도 판정하지 않는다.

**`PutDiscovery`·`PutBlueGreenMetadata`·`PutResolve`·`PutKube`·`PutRDS` — 통째로 교체한다.**

```text
mu.RLock 로 슬롯을 찾고 (없으면 Lock 으로 만든다)
  받은 값을 그대로 Store        ← 누적이 없다. 이전 값을 볼 필요가 없다
```

`probe`와 다른 점은 **누적하지 않는다**는 것이다. 이들은 매 관측이 완결된 그림이라 이전 값과 합칠 것이 없다.

**`view(cr)` — 복사한다. 판정하지 않는다.**

```text
mu.RLock
  각 스토어에서 이 CR 의 포인터를 Load
  probe 는 키의 CR 이 일치하는 것만 모은다
mu.RUnlock
포인터가 없으면 nil 그대로 (미관측)
```

**`Load`한 포인터가 가리키는 값을 다시 복사하지 않는다.** 항목이 불변이므로 포인터를 그대로 넘겨도 안전하고, 그것이 조립을 싸게 만든다. **불변 규율이 깨지면 이 최적화가 곧 버그가 된다** — `TestCache_ConcurrentPutAndView`가 그것을 지킨다.

**`dropProbe`·`dropCR` — 지우고, 남은 것을 확인한다.**

```text
mu.Lock
  키를 지운다
  probe 는 그 CR 의 모든 구독 키를 함께 지운다 (dropCR)
mu.Unlock
```

**`dropCR` 이 `rds` 와 `rdsImmediate` 도 지운다.** 전부 CR 별이므로 예외가 없다 — 이전 초안은 `rds` 만 전역이라 *"지울 수 없다"* 는 예외를 두고 있었다.

### `Put`이 `Level`을 만든다

호출자가 `Level`을 만들어 넘기지 못하게 한다 — 그러면 `Count`를 세는 곳이 여럿이 되고, 둘이 어긋나면 게이트가 조용히 틀린다 (E1).

**슬롯이 `probe`에만 있는 이유**는 그것만 초당 수십 번 갱신되기 때문이다. discovery·bluegreenMetadata·resolve·kube는 CR당 하나이고 주기가 1s 이상이라 맵 조회 비용이 의미 없다. **필요한 곳에만 최적화를 둔다.**

**`cacheView`의 포인터가 `nil`이면 미관측이다.** zero 값을 쓰면 *"관측했고 결과가 비었다"*와 구별되지 않는다 — `Checked`/`Exists`를 가르는 것과 같은 이유다.

**읽는 함수와 슬롯 타입은 소문자다.** 조립과 코디네이터가 같은 패키지에 있으므로 export할 필요가 없고, export하지 않으면 control이나 apply가 캐시를 직접 만질 **방법이 없다** ([boundaries.md](boundaries.md), E1).

---

***

## 미확정


***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestCache_LevelCountsConsecutive` | 같은 상태가 이어지면 Count가 오르고 Since는 그대로다 |
| `TestCache_LevelResetsOnChange` | 상태가 바뀌면 Since·Count가 리셋되고 엣지가 하나 생긴다 |
| `TestCache_EdgesExpireByTime` | 60초를 넘긴 엣지는 사라진다 |
| `TestCache_ReadDoesNotShrink` | **읽어도 줄지 않는다** |
| `TestCache_IdentityChangeKeepsHistory` | **대상이 바뀌어도 비우지 않는다** |
| `TestCache_DropProbeRemovesEntry` | 지운 뒤에는 조회되지 않는다 |
| `TestCache_WorkerNeverTouchesMap` | 뜨거운 경로에 맵 조회가 없다 |
| `TestCache_ViewNilMeansUnobserved` | 미관측과 빈 결과를 구별한다 |
| `TestCache_SlotReuseKeepsCount` | 워커가 재시작해도 누적이 이어진다 |
| `TestCache_MissingCountsOnlyCheckedPasses` | 조회 실패한 패스를 부재로 세지 않는다 |
| `TestCache_MissingResetsOnReturn` | 멤버가 돌아오면 누적이 지워진다 |
| `TestCache_ImmediateDoesNotClobberPeriodic` | immediate 답이 periodic 의 전체 그림을 안 덮는다 |
| `TestCache_LateCompletionIgnored` | 옛 `ticketID` 의 완료가 새 요청을 안 건드린다 |
| `TestCache_ImmediateStateAndAnswerAreOneRead` | 상태와 답이 찢어져 읽히지 않는다 |
| `TestCache_ResolveKeepsLastGoodOnFailure` | 실패한 이름은 이전 값과 옛 `At` 을 그대로 든다 |
| `TestCache_ConcurrentPutAndView` | `-race`에서 워커 N개와 조립이 동시에 돌아도 깨끗하다 |
