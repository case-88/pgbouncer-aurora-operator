# cache — 관측 결과를 담는 곳

**이 문서가 답하는 질문**: 관측 결과를 무엇에 어떻게 담는가.

장르: 설계 · 수명: 리팩터링 시 · 분량 상한 150줄

대응: `internal/observe/cache.go`

각 소스가 무엇을 돌려주는지는 [../spec/observation.md](../spec/observation.md)가 정한다. 이 문서는 **그것을 어디에 담고 누가 만지는가**만 다룬다.

---

## 스토어는 다섯이다

| 스토어 | 키 | 항목 | 갱신자 | 주기 |
|---|---|---|---|---|
| `discovery` | CR | `DiscoveryEntry` | 그 CR의 discovery 워커 | 3s |
| `probe` | **구독 키** `{CR, lane, member, coordinate}` | `ProbeEntry` | 그 구독의 monitor 워커 | 10s · 1s · 100ms |
| `metadata` | CR | `MetadataEntry` | 그 CR의 B/G 워커 | 60s · 1s · 100ms |
| `rds` | **없음 — 전역 하나** | `RDSEntry` | RDS 중앙 워커 | 5분 + immediate |
| `kube` | CR | `KubeEntry` | informer | watch |

`rds`만 CR별이 아니다. 리전 벌크 조회라 CR이 몇 개든 결과가 하나이기 때문이다 ([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)).

**항목의 필드는 [../spec/observation.md](../spec/observation.md)가 정한다** — 소스가 무엇을 돌려주는지와 같은 자리에 있어야 어긋나지 않는다. 이 문서는 아래 `ProbeEntry`만 직접 다룬다. 그것만 원시 결과가 아니라 **누적**을 들기 때문이다.

---

## 항목마다 갱신자가 정확히 하나다

> **어떤 캐시 항목도 두 goroutine이 쓰지 않는다.**

이 문서 전체가 이 한 줄 위에 서 있다. 위 표의 **키 설계가 그것을 만든다** — 구독 하나에 워커 하나이므로 구독 키가 곧 갱신자의 이름이다.

읽는 쪽은 **조립 하나**뿐이고 틱마다 한 번 읽는다. 갱신자가 하나이고 읽는 쪽이 하나이면 남는 경합은 그 둘 사이뿐이고, 그것은 원자적 참조 교체 하나로 끝난다.

> **`writer`·`reader`는 Aurora 역할에만 쓴다.** 동시성 문맥에서는 `갱신자`·`읽는 쪽`이라 부른다 — 이 프로젝트에서 그 두 단어는 이미 예약되어 있다.

### 그래서 잠그지 않는다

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

type Level struct {
    Check HostCheck   // 마지막 프로브의 원시 결과
    Since time.Time   // 이 상태가 시작된 시각
    Count int         // 이 상태로 연속 관측된 샘플 수
}
```

**`Level`은 "지금 값"의 뷰다.** `Edge`가 완료된 샘플 하나하나의 스트림이라면 `Level`은 그것을 접은 요약이다 ([../spec/observation.md](../spec/observation.md)).

**`Since`와 `Count`가 게이트의 두 입력이다.** 게이트는 "연속 N회 AND M초"이므로 ([../spec/gates.md](../spec/gates.md)), 그 둘만 있으면 임계값 비교는 어디서든 할 수 있다.

워커가 하는 일은 이것뿐이다.

```text
결과가 도착할 때마다      →  Edge 하나 push
        이전과 같은 상태  →  Count++
        다른 상태         →  Since·Count 리셋
언제나                    →  60초 넘은 Edge 잘라내기
```

**엣지는 전이가 아니라 샘플이다.** 전이만 쌓으면 "10초째 계속 healthy"를 셀 수 없고, 카운터가 틱 주기에 좌우된다.

**그래서 `Level`이 `Edges`의 중복이 아니다.** 엣지는 60초까지만 보지만 `Level.Since`는 5분째 이어지는 상태도 그대로 안다.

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

// 워커가 부른다
func (c *Cache) PutProbe(key SubscriptionKey, res HostCheck, now time.Time)
func (c *Cache) PutDiscovery(cr CRKey, obs DiscoveryObservation)
func (c *Cache) PutMetadata(cr CRKey, obs MetadataFuncObservation)
func (c *Cache) PutRDS(obs RDSObservation)
func (c *Cache) PutKube(cr CRKey, obs KubeObservation)

// 코디네이터가 부른다 — 워커 정지와 짝이다
func (c *Cache) DropProbe(key SubscriptionKey)
func (c *Cache) DropCR(cr CRKey)

// 조립만 부른다
func (c *Cache) probesFor(cr CRKey) []ProbeEntry
func (c *Cache) view(cr CRKey) rawObservations
```

`PutProbe`가 `HostCheck`를 받아 `Level`을 만든다. **호출자가 `Level`을 만들어 넘기지 못하게 한다** — 그러면 Count를 세는 곳이 여럿이 된다 (E1).

읽는 함수는 소문자다. 조립이 같은 패키지에 있으므로 export할 필요가 없고, export하지 않으면 control이나 apply가 캐시를 직접 읽을 **방법이 없다** ([../spec/boundaries.md](../spec/boundaries.md), E1).

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestCache_LevelCountsConsecutive` | 같은 상태가 이어지면 Count가 오르고 Since는 그대로다 |
| `TestCache_LevelResetsOnChange` | 상태가 바뀌면 Since·Count가 리셋되고 엣지가 하나 생긴다 |
| `TestCache_EdgesExpireByTime` | 60초를 넘긴 엣지는 사라진다 |
| `TestCache_DropProbeRemovesEntry` | 지운 뒤에는 조회되지 않는다 |
| `TestCache_ConcurrentPutAndView` | `-race`에서 워커 N개와 조립이 동시에 돌아도 깨끗하다 |

---

## 미확정

- **`rds` 스토어를 CR별로 쪼갤 것인가** — 지금은 리전 벌크 하나다. Blue/Green 체인은 CR별 ARN을 인자로 받으므로 결과도 CR별이다. 두 모양이 한 스토어에 섞여도 되는지 봐야 한다
- **`kube` 스토어가 정말 필요한가** — informer 자체가 캐시다. 한 겹 더 두는 것이 복사 비용만 늘리는지, 조립을 단순하게 만드는지
