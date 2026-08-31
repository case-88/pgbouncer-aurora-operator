# 0023. 끝난 커서는 지우지 않고 종착 기록으로 남는다

날짜: 2026-08-10 · 상태: 유효 · [0006](0006-phase-is-a-transition-cursor.md)의 *"전환이 끝나면 커서가 해제된다"* 를 대체한다. **판단 입력이라는 것과 후퇴 없음은 그대로다**

## 맥락

[0006](0006-phase-is-a-transition-cursor.md)은 커서를 **진행 중인 전환 하나**로 정의하고, 끝나면 해제한다고 정했다. 진행 여부는 `Cursor == nil` 로 표현됐다.

그 결과 **끝나는 순간 기록이 통째로 사라진다.**

```text
Cursor  Transition · Phase · Step · Since · OpenedAt · Exit
끝났다 -> nil.  위 여섯이 함께 사라진다
```

`conditions.Transitioning` 이 `Stable` 로 뒤집히며 `LastTransitionTime` 만 남는데, 그것은 *"무슨 전환이었나"* 도 *"정상인가 만료인가"* 도 답하지 않는다. 그래서 **어젯밤 failover 가 있었는지조차 CR 로 답할 수 없었다.**

초안은 이것을 별도 `LastTransition` 타입으로 풀려 했다. **그 여섯 필드가 커서에 이미 있는 것과 글자 그대로 같았다** — 같은 사실의 두 번째 표현이다.

## 결정

**끝났다고 지우지 않는다. `EndedAt` 을 찍고 그 자리에 남긴다.**

```go
EndedAt time.Time // 0 이면 진행 중. 값이 있으면 이것이 종착 기록이다
```

```text
Cursor == nil                   이 CR 은 전환을 한 번도 안 겪었다
Cursor != nil, EndedAt == 0     진행 중
Cursor != nil, EndedAt != 0     끝났다.  종착 기록이다
```

* **활성 판정은 한 줄이다.**

  ```go
  active := cur != nil && cur.EndedAt.IsZero()
  ```

  주도권·고속 주기·만료 계산·게시 재생이 **전부 이 조건 하나만** 쓴다. `Cursor != nil` 을 활성으로 읽던 자리는 남기지 않는다.

* **새 전환은 그 자리를 덮는다.** 배열로 쌓지 않는다 — 쌓으면 CR 이 로그가 되고, 그것은 이벤트와 메트릭의 일이다.

* **덮는 것은 후퇴가 아니다.** 종료 커서 위에 새 커서를 놓을 때 **앞 커서와 단계를 비교하지 않는다.** 새 회차이므로 `(phase, step)` 단조 증가는 **같은 전환 안에서만** 성립한다.

* **`Exit` 은 종료 여부가 아니다.** `ExitNormal` 이 빈 문자열이라 *"아직 정상 경로"* 와 구별되지 않고, `Timeout`·`Failed` 는 **강행하는 동안에도** 붙는다. `Exit` 은 어느 길로 갔나이지 끝났나가 아니다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
| --- | --- |
| 0006 그대로 — 끝나면 `nil` | 종착 기록이 사라진다. 운영자가 *"정상으로 닫혔나 만료로 닫혔나"* 를 CR 로 못 본다 |
| `LastTransition` 을 새 필드로 | **커서의 여섯 필드를 그대로 베낀 것**이다. 같은 사실이 두 자리면 어긋난다 |
| `Exit != ""` 로 종료를 표현 | `ExitNormal=""` 이라 정상 종료를 표현할 수 없고, `Timeout`·`Failed` 는 강행 중에도 붙어 **진행 중을 종료로 읽는다** |
| 종료 기록을 `report` 에 | `report` 는 매 틱 재계산되는 표시이고 control 이 읽지 못한다(E1). **이 기록은 판단 입력이다** — *"이 배포를 이미 처리했나"* 를 여기서 읽는다 |
| 종료 이력을 배열로 | CR 이 로그가 된다. 그 수요는 이벤트와 메트릭이 받는다 |

## 결과

* **강제하는 것**: [control-status.md](../control-status.md)의 활성 판정, [state.md](../state.md)의 수명, `TestCursor_EndedCursorSurvives` · `TestCursor_EndedIsNotInProgress` · `TestCursor_NewTransitionOverwritesRecord`

* **그대로인 것**: 커서가 판단 입력이라는 것([0006](0006-phase-is-a-transition-cursor.md)), 전환 안에서 후퇴가 없다는 것, `phase × step` 두 축

* **포기한 것**: 마지막 하나만 남는다. 그 전의 전환은 이벤트·메트릭·로그로만 볼 수 있다

* **틀렸다는 신호**: 판정이 `EndedAt` 을 보지 않고 `Cursor != nil` 로 분기하는 자리가 생길 때. 그것은 **끝난 전환을 진행 중으로 읽는다**
