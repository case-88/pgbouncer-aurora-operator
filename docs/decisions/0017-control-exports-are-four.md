# 0017. control 이 export 하는 것은 넷이다

**Supersedes 0008 의 export 목록.** 나머지(경계를 시그니처로 강제한다)는 그대로 유효하다.

## 맥락

[ADR 0008](0008-control-boundary-is-a-signature.md)은 control 이 export 하는 것을 `Decide` · `Snapshot` · `Decision` **셋뿐**이라고 적었다.

그런데 코디네이터가 계획을 받아야 한다.

```go
func (c *Coordinator) Sync(plan control.ObservationPlan)
```

`ObservationPlan` 은 control 이 만들고 observe 가 읽는다. **control 이 export 하지 않으면 observe 가 그 타입을 이름 지을 방법이 없고**, observe 에 두면 control 이 observe 를 import 하게 되어 방향이 뒤집힌다.

셋이라는 숫자는 그 요구를 만나기 전에 적힌 것이다.

## 결정

**넷이다** — `Decide` · `Snapshot` · `Decision` · `ObservationPlan`.

`SubscriptionKey` 와 `DirectSubscription` 은 `ObservationPlan` 안에 있으므로 그것을 통해 보인다.

**숫자를 규칙으로 삼지 않는다.** 규칙은 *"판단이 아닌 것은 export 하지 않는다"* 이고, 숫자는 그 규칙이 지금 만들어 낸 결과다. `TestControlExportsOneFunction` 이 **함수**는 하나임을 잠그고, 타입 목록은 [boundaries.md](../boundaries.md)가 갖는다.

## 결과

계획 타입이 control 소유라는 것이 명시된다. import 방향이 한쪽으로 유지된다.

**대가**: export 목록이 늘어날 때마다 *"이것도 판단인가"* 를 물어야 한다. 숫자가 잠그던 것을 사람이 잠근다.

## 대안과 기각 이유

`internal/plan` 을 따로 두어 양쪽이 import 하게 하는 안이 있었다. 패키지 하나가 타입 몇 개를 위해 생기고, **그 패키지가 어느 계층인지 답할 수 없다.**
