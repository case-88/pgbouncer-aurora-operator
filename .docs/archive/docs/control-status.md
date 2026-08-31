# control/status — 커서 타입

**이 문서가 답하는 질문**: 내구 상태를 무슨 타입으로 들고, 무엇이 그 규칙을 강제하는가.

장르: 규범 · 수명: 커서 어휘가 바뀔 때

대응: `internal/control/status.go`

**커서가 무엇인지와 왜 그런지는 [state.md](state.md)가 갖는다.** 여기는 그것을 타입으로 내린 것만 다룬다.

---

# 커서는 CR 하나에 하나다

주도권이 하나이므로 전환도 하나다 ([ADR 0015](decisions/0015-judgment-has-a-priority.md)). **두 전환이 동시에 진행되지 않는다** — Blue/Green 창이 열려 있으면 failover 창을 억제한다.

```go
// CursorFacts 는 CR status 에서 읽은 커서다.
// nil 이면 **이 CR 이 아직 전환을 한 번도 안 겪었다**는 뜻이다.
type CursorFacts struct {
    Cursor *Cursor
}

// Cursor 는 진행 중인 전환이자, 끝난 뒤에는 **그 전환의 종착 기록**이다.
// 끝났다고 지우지 않는다 — 지우면 무엇이 언제 어떻게 끝났는지가 통째로 사라진다 (아래).
type Cursor struct {
    Transition Transition // 무슨 전환인가
    Phase      Phase
    Step       Step
    Since      time.Time  // 이 (phase, step) 이 된 시각. 단계별 대기의 기준
    OpenedAt   time.Time  // 이 전환이 처음 열린 시각. **전환 끝까지 안 바뀐다**
    EndedAt    time.Time  // 0 이면 진행 중. 값이 있으면 종착 기록이다 (아래)
    Exit       ExitPath   // 어느 길로 갔나. **끝났는지를 뜻하지 않는다** (아래)

    // 전환마다 커밋하는 것이 다르다. 하나만 non-nil 이다.
    Writer    *WriterCursor
    BlueGreen *BlueGreenCursor
}

// ExitPath 는 이 전환이 어떤 길로 끝나고 있는가다.
type ExitPath string

const (
    ExitNormal  ExitPath = ""        // 아직 정상 경로
    ExitTimeout ExitPath = "Timeout" // switchTimeout 만료. 검증 없이 강행 중
    ExitFailed  ExitPath = "Failed"  // FAILED 또는 롤백
)
```

**`Since` 를 저장하지 않으면 재시작마다 만료가 리셋된다.** operator 가 만료 상한보다 짧은 주기로 재시작되면 만료가 영원히 오지 않는다 ([state.md](state.md)).

## 끝난 커서를 지우지 않는다

**`nil` 로 지우면 종착 기록이 함께 사라진다.** 커서는 *"무슨 전환이 언제 열려 어느 단계에서 어떤 길로 끝났나"* 를 이미 전부 들고 있는데, 해제하면서 그것을 버리면 **어젯밤 failover 가 있었는지조차 CR 로 답할 수 없다.**

```text
EndedAt == 0    진행 중이다.  판정이 이 커서를 이어받는다
EndedAt != 0    끝났다.  종착 기록이다.  판정은 진행 중인 전환이 없다고 본다
Cursor == nil   이 CR 은 전환을 한 번도 안 겪었다
```

**`Exit` 으로는 못 가른다.** `ExitNormal` 이 빈 문자열이라 *"아직 정상 경로"* 와 구별되지 않고, `Timeout`·`Failed` 는 **강행하는 동안에도** 붙는 값이라([아래](#exit-이-없으면-강행-경로를-재시작이-복원하지-못한다)) 종료를 뜻하지 않는다. `Exit` 은 **경로**이지 종료 여부가 아니다.

**새 전환이 열리면 그 자리를 덮는다.** 배열로 쌓지 않는다 — 쌓으면 CR이 로그가 되고, 그것은 event와 metric의 일이다 ([logging.md](logging.md) · [metrics.md](metrics.md)).

### 활성 판정은 한 줄이고, 그것만 쓴다

```go
active := cur != nil && cur.EndedAt.IsZero()
```

**이 조건을 쓰는 자리가 정해져 있다.**

```text
주도권       활성 커서가 있으면 그 전환이 주도권을 갖는다 (ADR 0015)
고속 주기     활성일 때만 100ms 로 내려간다
만료 계산     활성일 때만 Since · OpenedAt 으로 잰다
게시 재생     활성일 때만 Receipt 을 재생한다
```

**`cur != nil` 을 활성으로 읽는 자리를 남기지 않는다.** 남기면 **끝난 전환이 영원히 진행 중**이 되어 100ms 틱이 멎지 않고, 만료가 이미 지난 `Since` 로 계속 계산되고, 다 끝난 게시를 재생한다.

### 덮는 것은 후퇴가 아니다

종료 커서 위에 새 커서를 놓을 때 **앞 커서와 단계를 비교하지 않는다.**

```text
transition=blueGreen · Settle/Done · EndedAt!=0
   -> transition=writer · Switch/Started 로 덮는다
      Settle > Switch 이지만 후퇴가 아니다.  **다른 회차다**
```

`(phase, step)` 단조 증가는 **같은 전환 안에서만** 성립한다 ([state.md](state.md)).

**종착 기록도 판단 입력이다.** *"이 Blue/Green 을 이미 끝냈나"* 를 여기서 읽는다 — 그래서 표시가 아니라 `transition` 에 그대로 남는다 ([state.md](state.md)).

## `OpenedAt` 이 `Since` 와 따로 있는 이유

**`switchTimeout` 은 창이 처음 열린 시각부터 잰다** ([bluegreen.md](bluegreen.md)). 그런데 `Since` 는 phase 가 전진할 때마다 갱신되므로 **최초 시각을 잃는다.**

```text
Confirm/Started   Since = t0   OpenedAt = t0
Switch/Started    Since = t1   OpenedAt = t0   ← switchTimeout 은 여기서도 t0 기준
Settle/Started    Since = t2   OpenedAt = t0
```

**둘이 재는 것이 다르다.** `Since` 는 *"이 단계에 얼마나 머물렀나"*(단계별 대기)이고, `OpenedAt` 은 *"이 전환이 얼마나 됐나"*(전체 예산)다.

## `Exit` 이 없으면 강행 경로를 재시작이 복원하지 못한다

만료나 `FAILED` 에서는 health 와 ack 를 건너뛰고 강행한다([bluegreen.md](bluegreen.md)). **그 사실이 커서에 없으면 재시작한 틱이 정상 경로로 착각한다.**

```text
Resume/Started 에서 재시작
   Exit 이 없다   ->  이 뒤가 green settle 인지 blue 롤백인지 알 수 없다
   Exit=Failed    ->  롤백이다.  blue 로 되돌린다
   Exit=Timeout   ->  표준명으로 강행 settle 이다
```

**`RESUME` 이 남았는지는 따로 안 든다** — `Published[writer].Mode` 가 suspend 계열이면 아직 풀어야 한다는 뜻이므로 유도된다(아래).

## 시나리오가 아니라 전환이다

커서가 가리키는 것은 **판정하는 코드**가 아니라 **지금 일어나고 있는 사건**이다 ([ADR 0006](decisions/0006-phase-is-a-transition-cursor.md)).

```text
시나리오   writer.go · bluegreen.go     판정하는 코드. 늘 거기 있다
전환       지금 진행 중인 writer 교체 하나  사건. 시작하고 끝난다
```

**커서는 사건에 붙는다.** 그래서 `Transition` 이고, 끝나면 `EndedAt` 이 찍힌다. 시나리오는 끝날 수 있는 것이 아니다.

**커서가 이것 하나는 아니다.** `AgentRollout` 도 사건에 붙고 다음 틱이 읽는 커서인데, **축이 달라 동시에 돌므로** 이 자리를 나눠 쓸 수 없어 `collect` 에 산다 ([upgrade.md](upgrade.md)). 여기서 다루는 것은 **topology 전환의 커서**다.

## phase 이름이 전환마다 겹친다

`Switch` 와 `Settle` 은 **failover 에도 Blue/Green 에도 있고 뜻이 다르다.**

```text
WriterChange   Switch = writer 교체 게시        Settle = 스왑 게시
BlueGreen      Switch = green IP 로 1차 점프    Settle = 표준명으로 2차 점프
```

**그래서 `Transition` 이 커서에 들어간다.** 빼면 `Switch/Done` 하나로 둘을 구별할 수 없고, 재시작한 틱이 **다른 전환의 마무리를 이어서 한다.**

## 전환이 바뀌면 앞을 끝내고 새로 연다

`Transition` 이 다르면 **phase 순번을 비교할 수 없다.** 하나의 축이 아니기 때문이다.

```text
BlueGreen/Settle/Done  →  WriterChange/Switch/Started
                          후퇴가 아니다. 앞 전환을 끝내고 새 커서다
```

그래서 후퇴 판정은 **같은 `Transition` 안에서만** 한다(아래).

---

# phase 는 순번을 갖는다

```go
// Transition 은 지금 진행 중인 전환의 종류다.
type Transition string

const (
    TransitionWriter    Transition = "WriterChange"
    TransitionBlueGreen Transition = "BlueGreen"
)

type Step uint8

const (
    StepStarted Step = 1 // 밖을 건드리기 직전의 커밋
    StepDone    Step = 2 // 그 결과를 확인한 커밋
)

// Phase 는 이름과 순번과 성질을 함께 든다.
type Phase struct {
    Transition Transition
    Ord        uint8  // 같은 전환 안의 순서. 후퇴 판정의 축
    Name       string
    Publishes  bool   // 이 phase 의 Started 가 밖을 건드리는가
}
```

**`Ord` 가 없으면 후퇴 금지를 산문으로만 쓸 수 있다.** 순번이 있으면 비교가 한 줄이다.

```go
// 같은 전환 안에서 (Ord, Step) 이 사전식으로 단조 증가해야 한다.
func (c Cursor) precedes(next Cursor) bool
```

**`Publishes` 가 취소 가능 여부를 정한다.** 게시한 phase 를 끝내려면 **그 게시를 마무리한 뒤여야 한다** — 안 그러면 활성 설정은 바뀌었는데 아무도 마무리하지 않는다 ([state.md](state.md)).

### 검증기가 보는 것은 네 가지다

**`precedes` 하나로는 부족하다.** 그것은 *같은 전환 안의 전진*만 답한다.

```text
EndedAt  0 -> 값        허용된 종착 위치에서만.  아무 단계에서나 못 끝낸다
EndedAt  값 -> 다른 값   **금지.** 종착 시각은 불변이다
활성 커서 -> 다른 Transition   **금지.** 진행 중인 것을 두고 갈아탈 수 없다
종료 커서 -> 새 Transition     허용.  **앞 커서와 순서를 비교하지 않는다**
```

**`EndedAt` 이 불변인 것이 특히 중요하다.** 끝난 커서는 새 전환이 덮을 때까지 매 틱 다시 읽히는데, 거기에 `now` 를 다시 찍으면 **종착 시각이 계속 밀려** *"언제 끝났나"* 가 거짓말이 된다.

**허용된 종착 위치**는 전환마다 다르다 — 완주 지점(`Settle/Done`)과 취소 지점(게시 없는 phase), 그리고 **게시를 마무리한 강행 종료**다 ([bluegreen.md](bluegreen.md)).

## 전환별 phase 목록

```go
var writerPhases = []Phase{
    {TransitionWriter, 1, "Switch", true},
    {TransitionWriter, 2, "Settle", true},
}

var blueGreenPhases = []Phase{
    {TransitionBlueGreen, 1, "Confirm", false}, // 함수를 쓸 때. 가속만
    {TransitionBlueGreen, 1, "Suspect", false}, // 함수를 못 쓸 때. 배타적이다
    {TransitionBlueGreen, 2, "Switch",  true},
    {TransitionBlueGreen, 3, "Resume",  true},  // 두방만
    {TransitionBlueGreen, 4, "Settle",  true},
}
```

**`Confirm` 과 `Suspect` 가 같은 `Ord` 다.** 배타적이고 같은 층위이므로 순서가 없다 ([bluegreen.md](bluegreen.md)) — 하나에서 다른 하나로 가는 전이가 없어야 한다는 것을 순번이 표현한다.

**`Resume` 은 두방에만 있다.** 한방은 `Switch/Done → Settle/Started` 로 간다. `Ord` 를 건너뛰는 것이므로 **허용 전이 쌍 목록**(아래)이 그것을 명시한다.

---

# 전환별 payload

**`Started` 는 게시할 payload 를 재구성할 수 있는 것을 담는다.** 이름만 저장하면 재시작 후 *"무엇을 하려 했는지"* 를 다시 관측해서 정하게 되고, 그새 관측이 바뀌었으면 **다른 대상으로 전환한다** ([state.md](state.md)).

```go
// Receipt 은 그 역할에 **실제로 게시한 것**의 영수증이다.
// 재시작한 틱이 이것만으로 같은 payload 를 다시 만든다.
type Receipt struct {
    Generation      int64
    Hosts           []string           // 게시한 순서 그대로
    Port            int32
    Mode            contract.ApplyMode // 그때 고른 메소드
    ServerTLSMode   string             // 빈 값이면 사용자 설정 그대로였다
    SkipReloadAfter int64              // 0 이면 없음
    Converged       int64              // Done 에서 채운다. 수렴 확인한 generation
}

type WriterCursor struct {
    NewWriter string
    OldWriter string
    // 역할마다 따로 든다 — Switch 는 writer 를, Settle 은 reader 를 게시한다
    Published map[contract.Role]Receipt
}

type BlueGreenCursor struct {
    // 이 커서가 어느 배포의 것인가. **진입할 때 박고 창 내내 안 바꾼다** (아래).
    DeploymentIdentifier string

    // D 를 계속 관측하기 위한 뿌리 좌표. 진입할 때 박는다 (아래).
    TargetWriterEndpoint string
    TargetReaderEndpoint string

    // **게시한 것은 여기 없다.** Published 의 Receipt 이 그 답이다 (아래).
    TargetReaders []string // Settle 이 게시할 것. 아직 어느 Receipt 에도 없다
    TargetPort    int32
    JumpedIPs     []string // 인계 판정의 비교 대상 (bluegreen.md)
    OneShot       bool     // PAUSE 가 없는 경로인가
    Published     map[contract.Role]Receipt
}
```

## 커서가 배포 신원을 고정한다

**진입할 때 한 번 박고 창 내내 안 바꾼다.** 관측은 계속 갱신되므로, 신원을 관측에서 매 틱 다시 읽으면 **전환 도중에 울타리가 바뀐다.**

```text
Switch 진입   그때의 DeploymentIdentifier 를 커서에 박는다
창 도중       관측이 다른 배포 E 를 보고한다
                 -> 커서의 것과 다르다.  이 창은 계속 D 의 것이다
끝남          EndedAt 이 찍힌다.  신원은 종착 기록으로 남는다
```

**관측이 갈아타는 것과 창이 갈아타는 것은 다르다.** 배포 D 가 끝나고 E 가 곧바로 생기면 `CollectFacts.BlueGreen` 은 E 로 바뀐다([control.md](control.md)). 그때 커서가 그것을 따라가면 **D 를 마무리하던 중에 E 의 좌표로 게시한다.**

**커서와 collect 는 답하는 것이 다르다.** 커서는 *"지금 내가 무엇을 마무리하고 있나"* 이고 collect 는 *"지금 무엇이 관측되나"* 다. 둘이 어긋나면 **커서가 이긴다** — 창을 닫는 것은 커서다.

### 어긋날 때 무엇을 가리나

*"커서가 이긴다"* 만으로는 부족하다. **어느 사실을 `unknown` 으로 가리는지**까지 정해야 한다.

```text
ev.DeploymentIdentifier == 커서의 것
    -> 그 사실들을 D 판단에 쓴다

다르다
    -> D 에 대해서는 unknown.  아래가 전부 막힌다
         IN_PROGRESS · COMPLETED · FAILED
         green writer 쓰기 개방
         target writer/reader 좌표
         target 멤버 health
    -> E 의 사실은 Collect 갱신에만 쓴다
```

**막지 않으면 E 의 사실이 D 를 전진시킨다.** E 가 막 생겨 `IN_PROGRESS` 인데 그것을 D 의 근거로 읽으면, **D 는 이미 끝났는데 다시 스위치 중이라고 판단한다.**

**SQL 함수 사실에는 배포 신원이 없다.** 그래서 좌표로 대조한다.

```text
메타데이터의 target endpoint/port == 커서에 박은 D 의 좌표   ->  쓴다
다르다                                                    ->  unknown
```

### 관측 계획은 커서가 유지한다

`Collect` 가 E 로 갈아타도 **D 의 target lane 구독은 끊기지 않아야 한다** — 끊기면 마무리에 필요한 프로브가 사라진다.

그래서 커서가 **뿌리 좌표**를 든다(위 `TargetWriterEndpoint`·`TargetReaderEndpoint`·`TargetPort`). 관측 계획은 **활성 커서가 있으면 그것에서, 없으면 `Collect` 에서** 만든다.

## generation 은 역할마다 따로다

`Publication` 하나가 ConfigMap 하나가 되고([control.md](control.md)) ConfigMap 은 역할마다 하나이므로, **generation 도 역할마다 흐른다.**

이전 초안은 `Generation`·`Converged` 를 커서에 하나씩 뒀다. **그러면 writer 와 reader 의 마지막 게시를 동시에 볼 수 없다** — Blue/Green 은 둘 다 보고 판정하고([bluegreen.md](bluegreen.md)의 *"역할 적용 완료"*), writer 도 `Switch` 에 writer 를 `Settle` 에 reader 를 게시한다.

## `Receipt` 이 payload 를 통째로 드는 이유

[state.md](state.md)는 `Started` 가 **정확히 같은 payload 를 재생**할 수 있어야 한다고 한다. 이름만 저장하면 재시작한 틱이 *"무엇을 하려 했는지"* 를 다시 관측해서 정하고, 그새 관측이 바뀌었으면 **다른 대상으로 전환한다.**

```text
Settle/Started 커밋 -> ConfigMap 쓰기 전에 죽음
   Receipt 이 없다   ->  최신 관측으로 reader 목록과 메소드를 다시 고른다
   Receipt 이 있다   ->  적힌 그대로 다시 쓴다.  두 번 써도 결과가 같다 (I-5)
```

**`JumpedIPs` 가 커서에 있는 이유**는 인계 확인이 *"1차 점프 때 게시했던 바로 그 IP"* 와 비교하기 때문이다. 목록이 흔들리면 무엇과 비교할지가 사라진다 ([bluegreen.md](bluegreen.md)).

**`TargetReaders` 의 순서를 그대로 든다.** 재생할 때 같은 바이트가 나와야 하기 때문이다 — 순서가 흔들리면 같은 내용에 새 generation 이 나간다.

### 게시한 좌표를 커서가 또 들지 않는다

이전 초안에는 `TargetWriter` 도 있었다. **`Published[writer].Hosts` 와 같은 값이다.**

```text
Receipt      게시 직전에 커밋된다.  재시작하면 "적힌 그대로 다시 쓴다" (위)
TargetWriter 같은 좌표를 한 번 더 들고 있었다
```

**같은 사실이 두 자리면 어긋난다.** 재생은 `Receipt` 을 쓰는데 판정이 `TargetWriter` 를 보면, 한쪽만 고쳤을 때 **게시한 것과 판정 근거가 갈린다.**

**`TargetReaders` 는 남는다.** `Switch` 에서 정하고 `Settle` 에서 게시하므로, 그 사이에는 **어느 `Receipt` 에도 없는 결정**이다 — 재시작하면 그것을 잃는다.

## 업그레이드는 커서를 갖지 않는다

**관측만으로 같은 판단에 도달할 수 있으면 단계가 아니라 계산이다** ([state.md](state.md)).

```text
목표 이미지가 무엇인가       leader Pod 의 이미지 또는 spec.agent.image     관측이다
어느 역할까지 갔나          각 Deployment 의 agent 이미지                  관측이다
그 역할이 수렴했나           Pod 이미지 · revision · Ready · ack           관측이다
```

**셋 다 재시작 뒤 첫 틱이 다시 볼 수 있다.** 커서를 두면 관측과 커서가 어긋날 자리만 생긴다.

---

# 강제 장치

[state.md](state.md)가 목표 등급을 적어 놨고, 위 타입이 그것을 실제로 만든다.

| 규칙 | 등급 | 무엇이 만드나 |
| --- | --- | --- |
| 표시값을 판단에 못 쓴다 | **E1** | `Snapshot` 에 `ReportFacts` 가 없다 ([control.md](control.md)) |
| `Started` 인데 payload 가 없으면 안 된다 | E2 | 커밋 시점에 `Step==StepStarted && payload==nil` 을 거부 |
| 후퇴 금지 | E2 | `precedes` — 같은 `Transition` 안에서 `(Ord, Step)` 사전식 단조 |
| 게시한 phase 는 취소 불가 | E2 | `Publishes` 인 phase 에서 **마무리 없이** `EndedAt` 을 찍는 전이를 거부 |
| 한 틱 한 단계 | E2 | 한 틱의 커밋 횟수 |
| 점프 금지 | E2 | 허용 전이 쌍 목록 |

## 허용 전이 쌍이 목록인 이유

`Ord` 단조만으로는 **건너뛰기를 막지 못한다.** `Switch/Done → Settle/Started` 는 한방에서 정상이고, `Confirm/Started → Settle/Started` 는 아니다.

```go
// at 은 커서가 서 있는 자리다. (from, to) 쌍의 목록에 여기 없는 전이는 거부한다.
type at struct {
    Transition Transition
    Phase      string // Phase.Name
    Step       Step
}

const (
    W = TransitionWriter
    B = TransitionBlueGreen
    S = StepStarted
    D = StepDone
)

var allowed = map[[2]at]bool{
    // WriterChange
    {{W, "Switch", S}, {W, "Switch", D}}:    true,
    {{W, "Switch", D}, {W, "Settle", S}}:    true,
    {{W, "Settle", S}, {W, "Settle", D}}:    true,

    // BlueGreen — Confirm 과 Suspect 는 Started 뿐이다. 배타적이라 서로 오가지 않는다
    {{B, "Confirm", S}, {B, "Switch", S}}:   true,
    {{B, "Suspect", S}, {B, "Switch", S}}:   true,
    {{B, "Switch", S}, {B, "Switch", D}}:    true,
    {{B, "Switch", D}, {B, "Resume", S}}:    true, // 두방
    {{B, "Switch", D}, {B, "Settle", S}}:    true, // 한방 — Ord 를 건너뛴다
    {{B, "Resume", S}, {B, "Resume", D}}:    true,
    {{B, "Resume", D}, {B, "Settle", S}}:    true,
    {{B, "Settle", S}, {B, "Settle", D}}:    true,

    // 강제 탈출 — 만료와 FAILED 가 쓴다 ([bluegreen.md](bluegreen.md))
    {{B, "Switch", S}, {B, "Resume", S}}:    true, // 두방 — RESUME 을 먼저 강제한다
    {{B, "Resume", S}, {B, "Settle", S}}:    true, // 두방 — ack 를 안 기다리고 강행
    {{B, "Switch", S}, {B, "Settle", S}}:    true, // **한방 — Resume 이 없으므로 직행한다**
}
```

**`Transition` 이 키에 있어야 한다.** `Switch` 와 `Settle` 이 두 전환에 다 있고 뜻이 다르므로(위), 이름과 step 만으로 키를 잡으면 **`WriterChange/Switch` 다음에 `BlueGreen/Settle` 로 가는 전이가 허용된다.**

**한방의 강제 탈출이 직행인 이유**는 그 경로에 `Resume` phase 가 없기 때문이다 ([bluegreen.md](bluegreen.md)). 두방이 쓰는 `Switch/Started → Resume/Started` 를 한방에도 태우면 *"한방에는 `Resume` 이 없다"* 가 깨진다 — **없는 단계를 빈 채로 통과시키는 것보다 쌍 하나를 더 두는 편이 작다.**

**목록이 커지면 그것이 전환이 복잡해졌다는 신호다.** 지금은 전환 둘에 열넷이다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestCursor_NoBackwardWithinTransition` | 같은 전환 안 `(Ord, Step)` 단조 |
| `TestCursor_ActiveCursorBlocksOtherTransition` | 진행 중인 것을 두고 갈아타지 못한다 |
| `TestCursor_EndedAtIsImmutable` | 종착 시각을 다시 안 찍는다 |
| `TestCursor_EndOnlyAtAllowedPhase` | 아무 단계에서나 못 끝낸다 |
| `TestCursor_NewTransitionSkipsPrecedes` | 종료 커서 위에는 순서 비교를 안 한다 |
| `TestCursor_EndedCursorSurvives` | 끝나도 종착 기록이 남는다 |
| `TestCursor_EndedIsNotInProgress` | `EndedAt` 이 있으면 진행 중으로 안 읽는다 |
| `TestCursor_NewTransitionOverwritesRecord` | 기록은 마지막 하나다 |
| `TestCursor_StartedRequiresPayload` | payload 없는 `Started` 를 거부 |
| `TestCursor_PublishedPhaseNeedsFinishing` | `Publishes` 인 phase 는 마무리 없이 못 끝낸다 |
| `TestCursor_OneStepPerTick` | 한 틱에 한 단계 |
| `TestCursor_OnlyAllowedTransitions` | 목록에 없는 전이를 거부 |
| `TestCursor_AllowedPairsAreTransitionScoped` | 한 전환의 `Switch` 에서 다른 전환의 phase 로 못 간다 |
| `TestCursor_ConfirmAndSuspectShareOrd` | 둘 사이 전이가 없다 |
| `TestCursor_OneShotSkipsResume` | 정상 한방 — `Switch/Done → Settle/Started` |
| `TestCursor_OneShotTimeoutGoesDirect` | 만료 한방 — `Switch/Started → Settle/Started` |
| `TestCursor_SinceSurvivesRestart` | 단계 대기 시계가 리셋되지 않는다 |
| `TestCursor_OpenedAtSurvivesPhaseAdvance` | 전체 예산 시계는 phase 가 전진해도 그대로다 |
| `TestCursor_ReceiptReplaysExactPayload` | 게시 직전에 죽어도 같은 것을 다시 쓴다 |
| `TestCursor_PerRoleGeneration` | writer 와 reader 의 수렴을 따로 본다 |
| `TestCursor_ForcedExitSurvivesRestart` | 강행 경로가 정상 경로로 안 읽힌다 |
