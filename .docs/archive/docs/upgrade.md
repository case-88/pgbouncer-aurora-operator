# upgrade — agent 이미지 교체

**이 문서가 답하는 질문**: agent 이미지를 언제, 무슨 권한으로, 어떤 순서로 바꾸는가.

장르: 규범 · 수명: 정책이 바뀔 때

대응: `internal/control/upgrade.go`

**topology 와 완전히 다른 축이다** ([ADR 0011](decisions/0011-agent-upgrade-is-a-separate-axis.md)). writer 가 바뀌는 것과 이미지가 바뀌는 것은 서로를 트리거하지 않는다.

---

# rollout 은 두 경로로만 시작한다

```text
upgradeWindow 비어 있음   leader process startup 에서 한 번
upgradeWindow 있음        startup 에서는 점검만 하고 시작하지 않는다
                          첫 cron 발생에서 시작한다
```

> **failover · Blue/Green · reader 변경 · Pod/Deployment watch · health 변화 · 일반 reconcile · 스케줄러 틱은 rollout 을 시작하지 못한다.**

이 목록이 길다는 것이 요점이다. **이미지 교체는 Pod 를 재시작시키므로**, 아무 이벤트나 그것을 시작할 수 있으면 토폴로지가 흔들릴 때마다 데이터플레인이 함께 흔들린다.

**이미 승인된 rollout 의 수렴 관찰과 `Smart` 의 reader → writer 진행은 continuation 이지 새 시작이 아니다.**

## 그래서 권한이 둘로 갈린다

| | 무엇을 할 수 있나 |
| --- | --- |
| `Startup` | **실제로 rollout 을 시작한다** (`upgradeWindow` 가 없을 때) |
| `StartupCheck` | image drift 와 contract 안전만 **보고한다.** 기존 Deployment 를 바꾸지 않는다 |

### 승인은 재시작을 넘어야 한다

`upgradeWindow` 가 있는 CR 에서 operator 가 재시작하면 **관측만으로는 구별이 안 된다.**

```text
역할 하나만 새 이미지다
   승인된 rollout 이 진행 중인가        ->  이어 간다
   누가 손으로 이미지를 바꾼 drift 인가   ->  건드리지 않는다.  `None` 처럼 둔다
```

`StartupCheck` 에는 시작 권한이 없으므로([위](#그래서-권한이-둘로-갈린다)) 잘못 이어 가면 **창 밖에서 롤아웃이 돈다.**

> **승인한 것을 `status.collect.agentRollout` 에 남긴다** — 이미지와 그때의 정책 둘이다 ([control.md](control.md)).

**읽는 경로도 그것 하나다.** 조립이 `status.collect` 를 `Snapshot.Collect` 로 복사하고([observe-assemble.md](observe-assemble.md)), 판정이 거기서 읽는다. **커서가 아니므로 `Snapshot.Cursor` 에는 없다.**

```go
// topology 축이 아니므로 시나리오 밖에서 언제나 돈다 ([control.md](control.md)).
func reduceUpgrade(ev evidenceSet, prev CollectFacts, now time.Time) upgradePlan
```

**쓰기는 이미지 patch 보다 먼저다.**

```text
[커밋]  status.collect.agentRollout 쓰기
[적용]  Deployment 이미지 patch
```

반대면 **patch 는 나갔는데 승인이 없는 상태**가 생기고, 재시작한 틱이 그것을 drift 로 읽는다.

```text
agentRollout 이 있다   ->  그 이미지가 rollout 대상이다.  이어 간다
                              **진행도가 0이어도 그렇다** (아래)
없다                      ->  drift 다.  다음 창까지 안 건드린다
```

**승인 자체가 통행증이지 진행도가 아니다.**

```text
agentRollout commit 성공
   -> 첫 Deployment patch 전에 죽는다
   -> 재시작.  두 역할 다 옛 이미지.  진행도 0
   -> "부분 이미지 == 승인 이미지" 로 판정하면 이것이 거짓이라 drift 로 읽는다
      승인해 놓고 아무도 안 이어받는다
```

**그래서 승인이 있으면 그 이미지가 target 이다.** operator 의 leader 이미지가 그새 바뀌어도 **진행 중인 rollout 의 대상은 안 바뀐다** — 사용자가 `spec.agent.image` 를 명시적으로 고쳐야 기존 승인이 취소된다.

**정책도 함께 고정한다.** rollout 도중 `upgradePolicy` 가 `Smart` 에서 `Rollout` 으로 바뀌면 **어느 쪽으로 진행할지 알 수 없다** — 승인한 방식대로 끝낸다.

**rollout 이 수렴하면 지운다.** 남겨 두면 그 값이 영구 통행증이 된다.

```text
전 역할이 승인 이미지로 수렴하고 Ready·ack 까지 확인  ->  agentRollout 을 비운다

비우지 않으면
   나중에 한 역할이 손으로 그 이미지로 바뀐다
   -> 승인이 아직 있으므로 continuation 으로 읽고 창 밖에서 나머지를 롤아웃한다
```

**비운 뒤에 같은 이미지가 일부에서 보이면 그것은 drift 다.** 승인이 없으므로 다음 창까지 안 건드린다.

**`transition` 이 아니라 `collect` 인 이유는 축이다** ([아래](#rollout-커서는-transition-에-못-산다)). 진행도는 관측으로 복원하지만 **승인 사실과 그때의 조건은 관측에 없다.**

**나중에 추가된 CR 은 synthetic startup 을 받지 않는다.** 받으면 CR 을 하나 만들 때마다 그 CR 의 agent 가 즉시 교체되고, 그것은 사용자가 요청한 적 없는 재시작이다.

## `Initializing` 과 `Running`

```text
Initializing   leader manager Pod 가 최신 Deployment revision 에서 Ready 가 될 때까지 기다린다
               그 뒤 정확히 한 번 허가한다

Running        어떤 watch 나 topology 이벤트도 업그레이드 트리거로 바꾸지 않는다
```

**두 상태가 위 규칙의 구현 그 자체다.** 조건만 산문으로 적으면 나중에 누군가 *"이 이벤트도 괜찮지 않나"* 를 추가한다.

---

# 답 없는 Pod 를 회수한다

agent 가 게시를 받고도 ack 하지 않으면 그 Pod 는 수렴하지 못한다. `spec.agent.podReclaimTimeout`(기본 5m)이 지나면 지운다 ([crd.md](crd.md) · [agent.md](agent.md)).

**메커니즘보다 안전 규칙이 어렵다.** 아래 다섯이 없으면 이 기능이 멀쩡한 데이터플레인을 부순다.

### 대상

```text
serving(비삭제) Pod 중 자기 역할의 게시 generation 을 ack 하지 않은 것
  ack 없음 · 옛 generation

suspend 세대의 ack 는 수렴이다 — 건드리지 않는다
  PAUSE 실패도 best-effort 실패이므로 수렴이다
  실패 사실은 state 에 남고 회수 조건으로 쓰지 않는다
```

### 시계는 둘 중 늦은 쪽부터 잰다

```text
Pod 생성 시각  과  그 역할의 게시 시각  중  늦은 쪽
```

**Pod 나이만 보면 새 generation 이 나오는 순간 한 시간 된 멀쩡한 Pod 를 회수한다.** 그 Pod 는 방금 나온 generation 을 아직 볼 시간도 없었다.

### 게시 시각을 모르면 통째로 건너뛴다

**파괴적인 동작의 시계를 못 믿을 때는 아무것도 하지 않는다.** `PublishedFacts.PublishedAt` 이 zero 면 그 역할 전체를 건너뛴다.

### 역할마다 Ready Pod 하나는 남긴다

모든 agent 가 동시에 막히는 것은 흔한 장애다. 그때 전부 지우면 **역할 하나가 통째로 무너진다** — [I-11](invariants.md#i-11-reader-풀은-비지-않는다)이 backend 목록에 대해 하는 말을 Pod 에 대해 하는 것이다.

### UID 로 지운다

이름으로 지우면 **같은 이름의 교체 Pod 를 실수로 죽인다.** `PodFacts.UID` 를 `Decision.Reclaim` 에 그대로 실어 보내고([control.md](control.md)), apply 는 UID 가 여전히 맞을 때만 삭제한다 ([reconcile.md](reconcile.md)의 CR 교체 판별과 같은 논리다).

### 다음 판정 시각을 함께 낸다

다음 Pod 가 `podReclaimTimeout` 을 넘기기까지 남은 시간을 `NextTick` 후보로 돌려준다. **discovery 주기가 더 길어도 그 시각 직후에 다시 판단한다.**

---

# 대상 이미지는 어디서 오나

```text
spec.agent.image 가 있다   그 값. 명시적 pin 이다
spec.agent.image 가 없다   지금 leader manager Pod 가 실제로 돌리고 있는 이미지
```

**Deployment 템플릿의 희망 이미지도, 빌드 시점 상수도 아니다.** 실제로 도는 Pod 의 이미지다.

## 그리고 게이트가 붙는다

> **leader Pod 가 Ready 이고 자기 Deployment 의 최신 revision 임이 확인된 뒤에만** 이 기본값을 쓴다.

이 게이트가 없으면 이런 일이 난다.

```text
operator 를 v2 로 롤아웃하는 중
   v1 leader 가 아직 살아 있다
   → v1 이 "내 이미지가 target" 이라고 판단
   → 모든 agent 를 v1 으로 되돌린다
   → v2 가 leader 가 되면 다시 v2 로
```

**pin 이 있으면 release 를 올려도 안 바뀐다.** 그것이 pin 의 뜻이다.

---

# 정책 셋

| | 무엇을 하나 |
| --- | --- |
| `None` | 바꾸지 않는다. drift 는 `Warning` 으로 관측만 한다 |
| `Rollout` | writer 와 reader 를 함께 |
| `Smart` | **reader 가 먼저.** 수렴한 뒤 writer 하나 |

`Smart` 의 수렴 조건은 넷이다 — target 이미지 · 최신 revision · healthy Pod · **정확한 ack**.

**넷을 무엇이 답하나.**

```text
target 이미지    DeploymentFacts.AgentSidecarImage == AgentRollout.Image
최신 revision    ObservedGeneration == Generation  AND  UpdatedReplicas == DesiredReplicas
healthy Pod      ReadyReplicas == DesiredReplicas
정확한 ack       그 역할의 serving Pod 전부가 게시 generation 을 ack
```

**`UpdatedReplicas` 가 있어야 한다.** `ObservedGeneration` 만 보면 *"컨트롤러가 새 template 을 봤다"* 까지고, **Pod 가 실제로 갈아탔는지**는 답하지 않는다 — 롤아웃 도중에도 그 값은 이미 같다.

**Pod 쪽 이미지도 본다.** `PodFacts.AgentSidecarImage` 가 그것이다 — Deployment 가 새 이미지를 들고 있어도 옛 Pod 가 아직 살아 있으면 그 Pod 의 ack 는 옛 agent 의 것이다.

**ack 까지 봐야 하는 이유**는 Pod 가 Ready 인 것과 agent 가 실제로 새 contract 로 말하는 것이 다르기 때문이다. Ready 만 보고 writer 로 넘어가면, reader 는 새 이미지인데 아직 옛 dialect 를 ack 하는 상태에서 writer 를 건드리게 된다.

## writer 가 수렴하지 않으면 멈춘다

**되감지 않는다.** 되감으면 이미 새 이미지로 올라간 reader 를 **한 번 더 재시작**시키는데, 그 재시작이 고쳐 주는 것이 없다.

```text
writer 가 수렴 안 함   ->  거기서 멈춘다
                          drift 를 Warning 으로 보고한다
                          다음 창을 기다린다
```

**writer 와 reader 의 이미지가 다른 채로 도는 구간이 생긴다.** 그 상태로도 서비스는 정상이다 — contract 교집합이 둘을 함께 보므로 **공통 dialect 로 말한다**([contract.md](contract.md)).

## rollout 커서는 `transition` 에 못 산다

**`AgentRollout` 은 커서다.** 사건에 붙고, 다음 틱이 읽어 판단에 쓰고, 수렴하면 지운다 — [control-status.md](control-status.md)가 정의한 커서의 성질 그대로다.

그런데 `transition` 에 못 들어간다.

```text
transition   topology 전환 하나.  주도권이 하나라 동시에 둘이 안 열린다 (ADR 0015)
rollout      워크로드 축.  failover 나 Blue/Green 과 **동시에 돈다**
```

**한 자리를 나눠 쓰면 둘 중 하나가 밀린다.** failover 중에는 승인을 못 들고 있게 되고, 그러면 재시작 뒤 rollout 이 통째로 사라진다.

### 그래서 커서 규율은 어디까지 걸리나

```text
걸린다    게시(이미지 patch) 전에 커밋한다 — 승인 없이 바꾼 이미지는 회수할 근거가 없다
          재시작이 이어받는다 — 승인이 남아 있으면 그 이미지와 정책으로 계속한다
          끝나면 지운다 — 남기면 영구 통행증이 된다

안 걸린다  후퇴 금지 · 단계 전진.  단계가 없다 — 어디까지 갔나는 관측이 답한다
          EndedAt 종착 기록.  마지막 rollout 을 CR 에 남기지 않는다
```

**진행도만 관측에서 나온다.** 어느 역할까지 갔는지, 수렴했는지는 Deployment 와 Pod 이 답한다 — 그것까지 저장하면 **같은 사실이 두 자리**가 된다.

---

# 이미지 쓰기 권한

> **일반 reconcile 은 기존 Deployment 의 `agent-init`·`agent` 이미지를 소유하지 않는다.**

관측된 이미지는 **연속성 사실일 뿐 쓰기 권한이 아니다.**

```text
rollout 이 지금 고른 role 에만   명시적 이미지 쓰기 권한이 있다
그 권한이 없는 role 의 이미지는   apply 가 현재 값을 보존한다
```

이 규칙이 막는 것은 **informer 캐시가 이전 이미지를 잠깐 돌려줄 때**다. 그때 일반 reconcile 이 *"이미지가 다르네"* 하고 patch 를 만들면 **진행 중인 `Smart` 롤아웃을 되감는다.**

---

# 창은 벽시계가 연다

cron 파싱과 다음 발생 계산은 [runtime 대장 6번](concurrency.md)의 벽시계 스케줄러가 한다. **조립이 하지 않는다.**

이유가 둘이다.

**① 파싱 캐시를 둘 자리가 없다.** 조립은 틱의 첫 단계이고 상태가 없으므로 매 틱 파싱하게 된다. 창에서는 100ms마다이고, 표현식이 잘못됐으면 **초당 열 번 파싱에 실패한다.**

스케줄러는 **표현식이 바뀔 때 한 번 파싱하고 다음 발생 시각까지 잔다.** 주기가 없다.

**② 허가는 edge 다.** *"cron 발생마다 정확히 한 번"* 인데 *"다음 허가 시각"* 만 넘기면 control 은 `now >= 그 시각`인 동안 **매 틱 허가로 읽는다.** 막으려면 마지막 허가 시각을 커서에 커밋해야 하고, 그것은 프로세스 로컬 상태를 CR 로 밀어내는 것이다.

**`Snapshot` 은 `UpgradeWindowOpen bool` 하나만 받는다.** cron 문자열도 다음 시각도 control 에 들어가지 않는다.

**잘못된 표현식은 기록하고 재시도하지 않는다.** 다음 발생을 계산할 수 없으므로 잘 시각도 없다 — 표현식이 바뀔 때까지 그냥 멈춰 있는다.

---

# freeze 와의 관계

공통 contract 가 없어 [freeze](contract.md) 중이어도, **이미 승인된 rollout 은 대상 Deployment 의 agent 이미지만 patch 할 수 있다.**

호환되지 않는 agent 를 교체하는 것이 freeze 를 벗어나는 유일한 길이기 때문이다.

> **다만 contract 불일치가 새 rollout 을 시작시키지는 않는다.** 그러면 freeze 가 스스로를 푸는 장치가 되고, 그 경로는 승인을 거치지 않는다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestUpgrade_OnlyStartupOrCronStarts` | 목록의 이벤트들이 시작시키지 못한다 |
| `TestUpgrade_WindowSetMeansStartupCheckOnly` | 창이 있으면 startup 이 바꾸지 않는다 |
| `TestUpgrade_LateCRGetsNoSyntheticStartup` | 나중에 만든 CR 이 즉시 교체되지 않는다 |
| `TestUpgrade_ApprovalBeforeFirstPatchSurvives` | 승인만 커밋하고 죽어도 이어 간다. 진행도 0 |
| `TestUpgrade_PartialRolloutSurvives` | 첫 역할 patch 뒤 죽어도 이어 간다 |
| `TestUpgrade_ClearHappensAfterConvergence` | 전 역할 수렴·ack 뒤에 승인을 지운다 |
| `TestUpgrade_DriftAfterClearIsNotContinuation` | 지운 뒤 같은 이미지가 보여도 이어 가지 않는다 |
| `TestUpgrade_PolicyIsPinnedToApproval` | rollout 도중 spec 정책이 바뀌어도 승인한 방식을 따른다 |
| `TestUpgrade_TargetNeedsLatestRevisionLeader` | 옛 leader 가 되감지 못한다 |
| `TestUpgrade_PinSurvivesReleaseChange` | pin 은 release 로 안 바뀐다 |
| `TestUpgrade_SmartWaitsForAckNotReady` | Ready 만으로 writer 로 넘어가지 않는다 |
| `TestUpgrade_ReconcilePreservesUnownedImage` | 권한 없는 role 의 이미지를 보존한다 |
| `TestUpgrade_DriftIsNotContinuation` | 승인 기록이 없는 부분 이미지를 이어 가지 않는다 |
| `TestUpgrade_BadCronIsRecordedNotRetried` | 초당 한 번 파싱 실패하지 않는다 |
| `TestUpgrade_FreezeAllowsApprovedRolloutOnly` | 불일치가 새 rollout 을 만들지 않는다 |
