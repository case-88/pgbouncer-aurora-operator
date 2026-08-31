# reader — 목록 산출

**이 문서가 답하는 질문**: reader backend 목록에 무엇이 들어가는가.

장르: 명세 · 수명: 요구사항 변경 시

대응: `internal/control/reader.go` · acceptance 한 묶음 (E3)

---

## 워크로드는 이 시나리오가 만들지 않는다

여기가 내놓는 것은 **backend host 목록 하나**다. Deployment·Service·PDB 는 `Decision.Workload` 가 나른다 ([control.md](control.md)) — spec 의 함수이므로 topology 와 축이 다르다.

---

## 커서가 없다

reader 추가와 삭제는 **목록을 고쳐 한 번 게시하면 끝난다.** 중간 상태가 없으므로 커밋할 것이 없고, 커밋할 것이 없으면 커서가 필요 없다 ([ADR 0006](decisions/0006-phase-is-a-transition-cursor.md)).

그래서 이것은 전환이 아니라 **매 틱 다시 계산되는 판정**이다. `phase`도 `step`도 나오지 않는다.

`writer.go` 나 `bluegreen.go` 가 창을 여는 동안에는 **이 시나리오가 돌지 않는다.** 한 틱에 topology 판정은 하나뿐이다 ([evidence.md](evidence.md)).

**그래도 목록을 만드는 책임은 여기 남는다.** 주도권을 가진 시나리오가 `readerList(ev)` 를 부른다 — 파일이 다를 뿐 같은 패키지이므로 복사가 아니라 호출이다.

```go
// reader.go 가 소유한다. 지금 healthy 한 후보만 만든다
func readerList(ev evidenceSet) []string

// 창 중에는 그 위에 씌운다. 이미 게시된 것을 빼지 않는다
func preserveExisting(current, candidate []string) []string
```

**둘로 나누는 이유는 두 사실이 다르기 때문이다.** *"지금 무엇이 healthy 한가"* 는 프로브가 답하고, *"무엇을 이미 게시했나"* 는 **관측된 ConfigMap** 이 답한다 — `evidenceSet.PublishedReaders` 가 그것이고 조립이 `Snapshot.Kube.Published[reader].Desired.Hosts` 에서 복사한다 ([evidence.md](evidence.md)).

**커서의 `Receipt` 이 아니라 관측을 쓴다.** 창에 처음 들어가는 틱에는 커서가 아직 없거나 reader `Receipt` 이 비어 있어, 그것으로는 *"직전에 무엇을 게시했나"* 를 답할 수 없다.

```text
현재 게시   [r1, r2]
지금 사실   r1 unhealthy · r2 healthy · r3 healthy

readerList(ev)                       [r2, r3]
preserveExisting(현재, 후보)          [r1, r2, r3]
```

**`ev` 하나로는 이 둘을 구별할 수 없다.** `r1` 이 원래 게시돼 있었다는 사실이 거기 없다.

**고르는 것은 정제이고 이 시나리오는 `writer.go` 를 알지 않는다** ([ADR 0015](decisions/0015-judgment-has-a-priority.md)).

---

## 후보는 프로브 타겟 지도다

목록에 들어갈 후보는 **discovery 결과가 아니라 프로브 타겟 지도**다. discovery는 타겟 지도를 만드는 입력일 뿐이고, 타겟에서 빠지는 시점은 missing 게이트가 정한다 ([gates.md](gates.md)).

이 구분이 없으면 미싱 게이트가 아무 일도 하지 않는다. 유예로 타겟만 남기고 backend에서는 즉시 빼 버리면, 그 유예가 무엇을 지키는지 알 수 없다.

```text
discovery       [w1]          ← r1 이 일시적으로 안 보임
프로브 타겟      [w1, r1]      ← 유예 안이라 남아 있다
프로브 결과      r1 healthy
reader backend  [r1]          ← 빠지지 않는다
```

r1이 실제로 죽었다면 프로브가 실패하고 health 게이트가 뺀다. 그 결과 목록이 비면 아래 규칙이 writer로 받는다.

---

## 목록

```text
readers 있음 + writerIsAlsoReader=false  →  readers
readers 있음 + writerIsAlsoReader=true   →  readers + writer
readers 없음                              →  [writer]
                                             전부 정렬
```

**정렬은 장식이 아니다.** discovery는 쿼리가 준 순서대로 행을 돌려주므로, 그 순서가 목록에 새면 재정렬될 때마다 변경으로 보여 재게시가 일어난다. 재게시는 살아 있는 풀의 reload다.

**`writerIsAlsoReader=true`여도 health 게이트는 그대로다.** writer가 unhealthy면 reader 목록에서 뺀다 — 옵션은 "넣을 후보"를 정하는 것이지 게이트를 면제하지 않는다.

마지막 줄이 [I-11](invariants.md#i-11-reader-풀은-비지-않는다)이다. **어떤 조합에서도 비지 않는다.** `writerIsAlsoReader`는 writer가 실제 reader들과 함께 들어갈지를 정할 뿐, 읽기가 갈 곳을 가질지는 정하지 않는다 ([ADR 0009](decisions/0009-reader-pool-is-never-empty.md)).

### 게이트가 목록을 비우려 하면 I-11이 이긴다

두 규칙은 한 지점에서 부딪힌다. 1멤버 클러스터에서 writer가 unhealthy면, 게이트는 빼라 하고 I-11은 비우지 말라 한다.

> **마지막 남은 host는 unhealthy여도 빼지 않는다.**

빼 봐야 갈 곳이 없다. 닿지 않는 host를 남기면 연결이 실패하지만, 빈 목록도 똑같이 실패하면서 **회복했을 때 스스로 돌아올 길까지 없앤다.** 남겨 두면 프로브가 계속 돌고 healthy가 되는 순간 그대로 산다.

---

## 들어오고 나가는 규칙

| 관측 | 하는 일 |
|---|---|
| discovery 목록에 나타남 | 프로브를 켠다. 아직 backend에 넣지 않는다 |
| 프로브가 health 게이트 통과 | backend에 넣는다 |
| 프로브가 unhealthy 게이트 통과 | backend에서 뺀다. **프로브는 계속 켜 둔다** |
| discovery 목록에서 사라짐 | 프로브를 계속 돌린다 — 실패하면 위 규칙대로 빠진다 |
| missing 게이트 통과 | **프로브를 끄고 타겟 지도에서 지운다** |

**게이트가 둘이고 층이 다르다.** health 게이트는 backend에 넣고 빼는 것을 정하고, missing 게이트는 그 host를 프로브 타겟으로 계속 둘지를 정한다 ([gates.md](gates.md)).

목록에서 사라졌다고 곧바로 프로브를 끄지 않는 이유는 failover 때문이다. 구 writer가 강등 재시작 동안 8.8~13.7초 사라지는데, 기본 유예 30초 안이라 타겟으로 남는다. **돌아올 때 프로브가 이미 돌고 있다.**

health 게이트는 **연속 횟수와 지속 시간을 AND로 묶는다.** 잠깐의 DB 부하로 인한 지연·실패는 언제든 일어나고, 그때마다 backend를 흔들면 안 된다. 임계값은 `spec.topologyPolicy`가 정한다.

넣는 조건과 빼는 조건이 대칭이라도 **"연속" 요구 자체가 히스테리시스**라, 실패와 성공이 번갈아 나는 backend는 어느 쪽 임계에도 걸리지 않고 제자리에 머문다.

---

## reader가 모두 사라지면 writer가 받는다

reader 인스턴스가 하나도 남지 않아도 목록은 비지 않는다. 그 상황에서 가리킬 대상은 writer뿐이고, 호스트 없는 풀은 모든 읽기를 실패시킨다.

이것을 fallback이라 부르지만 **별도의 상태가 아니다.** 위 목록 규칙의 세 번째 줄이 그대로 적용될 뿐이다. 상태가 없으니 진입도 해제도 없고, reader가 돌아오면 자동으로 원래대로 돌아간다.

`writer.go`도 이 함수를 부른다. reader 목록을 만드는 책임이 한 곳에 있어야 failover든 reader 사망이든 같은 규칙을 탄다.

---

## 나중에 — zone aware / filter

AZ 별로 reader 워크로드가 여러 벌 생기고, 각 벌의 host 목록에는 그 AZ 의 인스턴스만 넣는다.

**이 기능이 들어오면 워크로드가 둘이 아니게 된다.** [ADR 0001](decisions/0001-fixed-two-dataplanes.md)은 그 시점까지만 유효하며 상태 줄에 그렇게 적혀 있다. 그때 supersede 하는 ADR 을 쓴다.

### 무엇이 필요해지나

```text
인스턴스의 AZ         RDS 관측이 준다.  캐시에 없으면 갱신을 당긴다
CRD 표면             AZ 별 워크로드를 어떻게 선언하나
```

**AZ 는 판정 입력이 된다.** 그래서 `InstanceFacts` 가 그것을 든다 ([control.md](control.md)) — 지금은 아무도 안 읽지만, 읽는 쪽이 생길 때 관측 타입부터 고치지 않으려는 것이다.

### 설계할 때 풀어야 할 것 둘

```text
AZ 로 목록을 줄인다   ->  그 AZ 가 비면 풀이 빈다.  I-11 과 부딪힌다
순서만 바꾼다        ->  round-robin 고정이라 순서로는 아무것도 못 바꾼다
```

**둘 다 "무엇을 PgBouncer 에게 맡기고 무엇을 우리가 정하나" 라는 한 질문이다.** 지금 이 operator 의 backend 는 PgBouncer 가 고르고 우리는 목록과 순서만 준다 — 그 경계를 어디까지 옮길지가 이 기능의 설계 핵심이다.

**커서는 그때도 필요 없다.** AZ 를 모르는 새 멤버가 보이면 **RDS 갱신을 당기고** 다음 틱에 그 결과를 읽으면 된다 — 회차는 전체 그림을 통째로 바꾸므로 *"내 질문의 답이 어디 있나"* 를 물을 일이 없다 ([observe-rds.md](observe-rds.md)).

**주기를 기다리지 않는다.** 주기가 5분이므로 그냥 두면 새 reader 하나가 최악 5분 동안 어느 벌에도 못 들어간다.

**기준 시각은 그 판정이 스스로 든다.** 커서가 없으므로 `Since` 가 없고, 대신 **그 이름을 처음 본 시각**(`FirstSeenAt`)을 하한으로 쓴다 ([control.md](control.md)).

```text
AZ 를 모르는 멤버가 보인다   ->  Refresh(cr, FirstSeenAt).  그 멤버의 편입만 미룬다
StartedAt > FirstSeenAt     ->  그 그림의 AZ 를 쓴다.  해당 벌에 넣는다
그 그림에도 AZ 가 없다        ->  하한을 그 StartedAt 으로 밀고 다시 요구한다
```

**하한을 밀지 않으면 한 번으로 끝난다.** 새 인스턴스가 RDS 인벤토리에 아직 안 올라온 사이에 회차가 돌면 그 하한은 만족돼 버리고, 이후 요청이 전부 noop 이 되어 **주기 5분을 기다린다.**

**미루는 것은 그 멤버뿐이다.** 나머지 목록은 평소대로 게시되고 틱도 멈추지 않는다 — 전진을 기다리는 것이 아니라서 커서가 필요 없는 것이다.

**편입을 미루는 쪽이 맞다.** AZ 를 모르는 채로 아무 벌에나 넣으면 **다음 틱에 다른 벌로 옮겨 가며** 그 사이 연결이 두 번 끊긴다.

## 미확정

*(없음)*

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestReader_ListIsSorted` | 재정렬이 재게시를 만들지 않는다 |
| `TestReader_NeverEmpty` | topology × 옵션 전 조합 ([I-11](invariants.md#i-11-reader-풀은-비지-않는다)) |
| `TestReader_WriterJoinsWhenOptionSet` | 옵션은 대체가 아니라 추가 |
| `TestReader_MissingHostStaysProbedUntilGate` | 사라졌다고 곧바로 프로브를 끄지 않는다 |
| `TestReader_MissingGateRemovesTarget` | 유예를 넘기면 타겟에서 지운다 |
| `TestReader_ReturningHostWaitsForHealthGate` | 나타났다고 바로 넣지 않는다 |
| `TestReader_FlappingHostStaysPut` | 연속 조건이 히스테리시스를 만든다 |
| `TestReader_AllReadersGoneFallsBackToWriter` | 마지막 줄 |
| `TestReader_LastHostSurvivesUnhealthyGate` | I-11이 게이트를 이긴다 |
| `TestReader_ScenarioDoesNotRunDuringWindow` | 창 중에는 이 시나리오가 안 돈다 |
| `TestReader_ListIgnoresPublishedDuringWindow` | `readerList` 는 축소 금지를 모른다 — 그건 `preserveExisting` 일이다 |
| `TestReader_OrderIsDeterministic` | 같은 사실이면 같은 순서가 나온다 |
| `TestReader_PreserveKeepsPublishedOrder` | 기존 순서 유지 · 새것만 뒤 · 중복 없음 |
