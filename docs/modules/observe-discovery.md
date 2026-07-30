# observe/discovery — SQL discovery 소스

**이 문서가 답하는 질문**: discovery가 무엇을 소유하고 어떤 함수로 나뉘는가.

장르: 설계 · 수명: 리팩터링 시

대응: `internal/observe/discovery.go`

무엇을 묻고 무엇이 오는지는 [../spec/observation.md](../spec/observation.md)가 소유한다 — 쿼리 원문, `DiscoveryEntry` 필드, 중재 규칙 셋이 거기 있다. 연결 수명과 정지는 [observe-worker.md](observe-worker.md)가 갖는다. **이 문서는 그 둘 사이의 것만 다룬다.**

---

## discovery는 소스 하나다

워커 골격에서 discovery가 채우는 자리는 **"무엇을 묻는가"** 하나다.

```text
워커  ──연결과 ctx──▶  discovery 소스  ──DiscoveryEntry──▶  슬롯
```

그래서 이 파일에 루프도 정지도 없다. 그것들은 셋이 공유한다.

## 두 쿼리가 한 사이클이다

신원을 먼저 묻고 토폴로지를 묻는다. **순서가 계약이다** — 신원 없이는 중재 ①이 성립하지 않고, 중재 ①이 없으면 두 master 행에서 writer를 잘못 고른다.

**같은 연결이어야 한다.** 다른 연결로 물으면 신원이 그 토폴로지를 답한 인스턴스의 것이라는 보장이 사라진다.

둘 중 하나만 실패해도 그 사이클은 실패다. 반쪽 결과를 담지 않는다 — `ServerIdentity`가 비어 있는 `Rows`는 중재할 수 없으므로 담아도 쓸 데가 없다.

---

## 순수한 것과 아닌 것을 가른다

```text
쿼리 실행        연결이 필요하다    소스 함수
중재             입력만 있으면 된다  순수
host 조합        입력만 있으면 된다  순수
```

**중재와 조합을 순수 함수로 떼는 이유는 그것이 판정이기 때문이다.** 두 master 중재는 오판하면 writer를 잘못 고르는 자리이고, 그 규칙을 표 테스트로 전수 확인하려면 DB가 없어야 한다.

그리고 이 둘이 [ADR 0016](../decisions/0016-recorded-not-authored-fakes.md)의 재생 대상이다 — 실측으로 남긴 `Rows`를 그대로 넣으면 fixture가 우리 가정이 아니라 실제로 온 것의 사본이 된다.

---

## 함수

**정본은 `internal/observe/discovery.go`다.** 여기서는 무엇이 있어야 하는지와 계약만 정한다.

| | 계약 |
|---|---|
| **접속 정보** | 조립이 CR에서 만들어 넘기는 값. observe는 CR 타입을 모른다 |
| **소스** | 연결·ctx·시각 → `DiscoveryEntry`. 두 쿼리를 순서대로. `error` 없음 |
| **중재** | 신원 + 행 목록 → writer 하나와 reader 목록. **순수** |
| **host 조합** | 행 목록 + 도메인 → `instance -> host` 맵. **순수** |

중재는 **행 목록을 정렬하지 않는다.** `Rows`는 *"왜 그것이 writer인가"*를 사후에 설명하는 근거이고, 정렬 같은 부수 효과로 순서가 바뀌면 그 설명이 관측된 순서와 달라진다.

host 조합은 **도메인이 비면 아무것도 만들지 않는다.** `"i-1."`은 어디에도 닿지 않으면서 목록에는 들어간다.

**cluster endpoint를 만들지 않는다.** 이름이 가리키는 실체가 바뀌는 주소를 backend로 게시하면 우리가 통제하지 못하고, 그것을 대체하는 것이 이 operator의 존재 이유다. cluster endpoint가 필요한 곳은 Blue/Green 2차 점프 판정 하나이고 그것은 프로브가 본다.

---

## lane이 둘이다

source와 target discovery는 **별도 워커**로 돈다. 그래서 캐시 키에 lane이 들어간다 ([cache.md](cache.md)) — 키가 CR 하나면 두 워커가 같은 슬롯을 덮어쓴다.

접속 정보가 다를 뿐 소스 함수는 같다. target lane은 Blue/Green 창에서만 존재하고, 그 좌표는 메타데이터 함수나 RDS 체인이 준다 ([observe.md](observe.md)).

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestArbitrateWriter` | 중재 규칙 셋. 특히 **신원이 시각을 이긴다**(①) |
| `TestArbitrateDoesNotMutateRows` | 관측 순서가 보존된다 |
| `TestEndpointsCompose` | `server_id + 도메인` |
| `TestEndpointsEmptyDomainYieldsNothing` | 빈 도메인에서 host를 만들지 않는다 |
| `TestDiscoveryFailsWholeCycle` | 한 쿼리가 실패하면 반쪽 결과를 담지 않는다 |

`TestArbitrateWriter`는 실측으로 남긴 `Rows`를 fixture로 쓴다.

---

## 미확정

- **중재에서 진 master 행을 reader로 볼 것인가** — 두 master 행이 어떤 조건에서 나오는지 모르는 채로는 정할 수 없다. 깨끗한 API failover에서는 재현되지 않았다 ([../spec/observation.md](../spec/observation.md))
- **`Source`(live/cached)를 누가 채우는가** — 캐시에서 되살린 항목에 `cached`를 찍는 것이 소스인지 슬롯인지 조립인지. 내구 캐시를 쓸 때 정한다
