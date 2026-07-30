# cache — 관측 결과를 담는 곳

**이 문서가 답하는 질문**: 관측 결과를 무엇에 어떻게 담는가.

장르: 설계 · 수명: 리팩터링 시

대응: `internal/observe/cache.go`

각 소스가 무엇을 돌려주는지는 [../spec/observation.md](../spec/observation.md)가 정한다. 이 문서는 **그것을 어디에 담고 누가 만지는가**만 다룬다.

---

## 스토어는 다섯이다

| 스토어 | 키 | 항목 | 갱신자 | 주기 |
|---|---|---|---|---|
| `discovery` | CR | `DiscoveryEntry` | 그 CR의 discovery 워커 | 3s |
| `probe` | **구독 키** `{CR, lane, member, coordinate}` | `ProbeEntry` | 그 구독의 monitor 워커 | 10s · 1s · 100ms |
| `metadata` | CR | `BlueGreenMetadataEntry` | 그 CR의 B/G 워커 | 60s · 1s · 100ms |
| `rds` | **없음 — 전역 하나** | `RDSEntry` | RDS 중앙 워커 | 5분 + immediate |
| `kube` | CR | `KubeEntry` | informer | watch |

`rds`만 CR별이 아니다. 리전 벌크 조회라 CR이 몇 개든 결과가 하나이기 때문이다 ([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)).

**항목의 필드는 [../spec/observation.md](../spec/observation.md)가 정한다** — 소스가 무엇을 돌려주는지와 같은 자리에 있어야 어긋나지 않는다. 이 문서는 아래 `ProbeEntry`만 직접 다룬다. 그것만 원시 결과가 아니라 **누적**을 들기 때문이다.

---

## 모습

```go
type CRKey struct {
    Namespace string
    Name      string
}

type Cache struct {
    // mu 는 **키 집합만** 보호한다. 항목 내용은 보호하지 않는다.
    mu        sync.RWMutex
    discovery map[CRKey]*atomic.Pointer[DiscoveryEntry]
    probe     map[SubscriptionKey]*atomic.Pointer[ProbeEntry]
    metadata  map[CRKey]*atomic.Pointer[BlueGreenMetadataEntry]
    kube      map[CRKey]*atomic.Pointer[KubeEntry]

    // rds 만 맵이 아니다 — 리전 벌크라 CR 이 몇 개든 결과가 하나다.
    rds atomic.Pointer[RDSEntry]
}
```

**`SubscriptionKey`는 control이 소유한다.** 관측 계획에 실려 나가는 값이므로 여기 두면 control이 observe를 import하게 된다 ([../spec/boundaries.md](../spec/boundaries.md)). 캐시는 그 키를 받아서 쓴다.

### 뜨거운 경로에 락이 없다

락이 있는 것이 *"잠그지 않는다"*와 모순처럼 보이는데, **보호 대상이 다르다.**

| 무엇 | 빈도 | 어떻게 |
|---|---|---|
| 항목 내용 갱신 | 초당 수십~수백 | **`atomic.Pointer.Store`** — 락 없음 |
| 키 추가·삭제 | **계획이 바뀔 때만** | `mu` 를 짧게 잡는다 |

`atomic.Pointer`를 **맵 값으로** 두는 것이 이 분리를 만든다. 맵 전체를 `atomic.Pointer[map[...]]`로 두면 항목 하나 갱신에 맵을 복사해야 하고, 100ms 주기에서 그것이 곧 초당 수백 번의 맵 할당이다.

### 워커는 맵을 조회하지 않는다

```go
// 코디네이터가 워커를 켤 때 그 구독의 슬롯을 만들어 넘긴다.
func (c *Cache) probeSlot(key SubscriptionKey) *probeSlot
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

**잠금 구간 안에서 I/O를 하지 않는다**는 규율은 락이 없으므로 자동으로 성립한다. **CR에는 쓰지 않는다** ([../runtime/concurrency.md](../runtime/concurrency.md)).

---

## 프로브 항목

```go
type ProbeEntry struct {
    Key        SubscriptionKey
    Level      Level     // 지금 어떤 상태이고 얼마나 그러했는가
    Edges      []Edge    // 60초치 완료 샘플
    StartedAt  time.Time
    ObservedAt time.Time
}
```

`Edge`가 완료된 샘플 하나하나의 스트림이라면 **`Level`은 그것을 접은 요약**이다. 두 타입 다 [../spec/observation.md](../spec/observation.md)가 정의한다.

워커가 하는 일은 이것뿐이다.

```text
결과가 도착할 때마다      →  Edge 하나 push
        이전과 같은 상태  →  Count++
        다른 상태         →  Since·Count 리셋
언제나                    →  60초 넘은 Edge 잘라내기
```

**임계값과 비교하지 않는다.** 그것은 control의 일이다 ([I-7](../spec/invariants.md#i-7-판단-호출은-하나다)).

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

## 함수

```go
func NewCache() *Cache

// 코디네이터가 부른다. 슬롯을 만들어 워커에게 넘긴다.
func (c *Cache) probeSlot(key SubscriptionKey) *probeSlot

// 워커가 부른다 — 맵을 거치지 않는다
func (s *probeSlot) Put(res HostCheck, now time.Time)

// 워커가 부른다 — 이쪽은 CR 하나에 하나뿐이라 맵 조회로 충분하다
func (c *Cache) PutDiscovery(cr CRKey, e DiscoveryEntry)
func (c *Cache) PutMetadata(cr CRKey, e BlueGreenMetadataEntry)
func (c *Cache) PutKube(cr CRKey, e KubeEntry)
func (c *Cache) PutRDS(e RDSEntry)

// 코디네이터가 부른다 — 워커 정지와 짝이다
func (c *Cache) dropProbe(key SubscriptionKey)
func (c *Cache) dropCR(cr CRKey)

// 조립만 부른다 — 틱당 한 번
func (c *Cache) view(cr CRKey) cacheView

// nil 은 미관측이다. zero 값과 구별되어야 한다.
type cacheView struct {
    Discovery *DiscoveryEntry
    Probes    []ProbeEntry
    Metadata  *BlueGreenMetadataEntry
    RDS       *RDSEntry
    Kube      *KubeEntry
}
```

### 각 메소드가 하는 일

**`probeSlot(key)` — 없으면 만든다.**

```text
mu.Lock
  이미 있으면 그것을 준다        ← 재시작한 워커가 옛 누적을 이어받는다
  없으면 빈 슬롯을 만들어 준다
mu.Unlock
```

**있으면 그대로 주는 것이 중요하다.** 새로 만들어 주면 워커가 재시작할 때마다 `Level.Count`가 0으로 돌아가고, **게이트가 매번 처음부터 세게 된다.**

**`Put(res, now)` — 누적을 갱신한다. 락 없다.**

```text
이전 항목 Load  (없으면 zero 에서 시작)
  Edge 하나 append
  res.Reachable 이 이전과 같으면  →  Count++
                        다르면  →  Since = now · Count = 1
  now - 60s 보다 오래된 Edge 를 앞에서 자른다
  StartedAt · ObservedAt 갱신
새 항목 Store
```

**임계값과 비교하지 않는다.** 넘침이 있었으면 그 사실도 항목에 담는다 ([../spec/observation.md](../spec/observation.md)).

**`PutDiscovery`·`PutMetadata`·`PutKube`·`PutRDS` — 통째로 교체한다.**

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

**`rds`는 `dropCR`이 건드리지 않는다.** 전역 하나이고 여러 CR이 공유하므로, CR 하나가 사라진다고 지울 수 없다. 삭제된 CR의 `Clusters`·`BlueGreen` 항목은 **다음 periodic이 덮어쓸 때 자연히 사라진다** — 그 클러스터를 더 이상 조회하지 않으므로.

### `Put`이 `Level`을 만든다

호출자가 `Level`을 만들어 넘기지 못하게 한다 — 그러면 `Count`를 세는 곳이 여럿이 되고, 둘이 어긋나면 게이트가 조용히 틀린다 (E1).

**슬롯이 `probe`에만 있는 이유**는 그것만 초당 수십 번 갱신되기 때문이다. discovery·metadata·kube는 CR당 하나이고 주기가 3s 이상이라 맵 조회 비용이 의미 없다. **필요한 곳에만 최적화를 둔다.**

**`cacheView`의 포인터가 `nil`이면 미관측이다.** zero 값을 쓰면 *"관측했고 결과가 비었다"*와 구별되지 않는다 — `Checked`/`Exists`를 가르는 것과 같은 이유다 ([../spec/observation.md](../spec/observation.md)).

**읽는 함수와 슬롯 타입은 소문자다.** 조립과 코디네이터가 같은 패키지에 있으므로 export할 필요가 없고, export하지 않으면 control이나 apply가 캐시를 직접 만질 **방법이 없다** ([../spec/boundaries.md](../spec/boundaries.md), E1).

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestCache_LevelCountsConsecutive` | 같은 상태가 이어지면 Count가 오르고 Since는 그대로다 |
| `TestCache_LevelResetsOnChange` | 상태가 바뀌면 Since·Count가 리셋되고 엣지가 하나 생긴다 |
| `TestCache_EdgesExpireByTime` | 60초를 넘긴 엣지는 사라진다 |
| `TestCache_DropProbeRemovesEntry` | 지운 뒤에는 조회되지 않는다 |
| `TestCache_WorkerNeverTouchesMap` | 뜨거운 경로에 맵 조회가 없다 |
| `TestCache_ViewNilMeansUnobserved` | 미관측과 빈 결과를 구별한다 |
| `TestCache_SlotReuseKeepsCount` | 워커가 재시작해도 누적이 이어진다 |
| `TestCache_DropCRLeavesRDS` | 전역 스토어를 CR 삭제가 건드리지 않는다 |
| `TestCache_ConcurrentPutAndView` | `-race`에서 워커 N개와 조립이 동시에 돌아도 깨끗하다 |

---

## 미확정

- **`rds` 스토어를 CR별로 쪼갤 것인가** — 지금은 리전 벌크 하나다. Blue/Green 체인은 CR별 ARN을 인자로 받으므로 결과도 CR별이다. 두 모양이 한 스토어에 섞여도 되는지 봐야 한다
- **`kube` 스토어가 정말 필요한가** — informer 자체가 캐시다. 한 겹 더 두는 것이 복사 비용만 늘리는지, 조립을 단순하게 만드는지
