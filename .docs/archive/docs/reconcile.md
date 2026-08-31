# reconcile — 틱 한 번

**이 문서가 답하는 질문**: 틱 하나가 무엇을 어떤 순서로 하고, 어디서 끝나는가.

장르: 규범 · 수명: 순서가 바뀔 때

대응: `internal/runtime/tick.go`

**어떤 실행 주체가 존재해도 되는지는 [concurrency.md](concurrency.md)가 갖는다.** 여기는 그중 틱 하나의 안쪽만 다룬다.

---

# 순서

```text
[등록]  RDSWorker.Register(cr, reg) -> epoch          <- 조립보다 먼저여야 한다 (아래)
[조립]  캐시 + CR 을 읽어 Snapshot 하나로 복사한다     <- 주체가 아니다. control 밖이다
[판단]  Decide(Snapshot, now) -> Decision
[커밋]  CR status (커서) 쓰기                        <- 실패하면 여기서 끝난다
[게시]  ConfigMap 쓰기
[관측]  Coordinator.Sync(Decision.Observation)       <- 워커를 켜고 끈다
[요청]  RefreshRDS 가 있으면 worker.Refresh(cr, After) — 기다리지 않는다
[예약]  Decision 이 정한 간격으로 다음 틱 예약
```

**이 순서에 우연은 없다.** 각 자리마다 그 자리여야 하는 이유가 있다.

# 전환 판정의 갱신 요청이 커밋보다 뒤다

**커밋이 막힌 판단으로 갱신을 당기면 API 예산을 태운다.** 그 판단은 이미 무효이고, 당겨진 회차를 받을 커서도 없다.

**순서가 근거 판정에도 걸린다.** 판정은 *"내가 실은 하한 뒤에 **시작한** 회차인가"* 로 자기 근거를 가르는데([evidence.md](evidence.md)), 전환 판정에서 그 하한은 커서의 `Since` 다 — **커밋이 그것을 확정한다.** 커밋 전에 당기면 기준 시각이 아직 없다.

**커밋하고 요청 전에 죽는 것은 안전하다.** 커서가 남아 있으므로 다음 틱이 같은 판단에 이르고 다시 당긴다 ([ADR 0021](decisions/0021-rds-refresh-is-one-pipeline.md)).

**커서를 만들지 않는 자리는 여기 매이지 않는다.** 새 reader 의 AZ 는 하한이 *"그 이름을 처음 본 시각"* 이라 커밋과 무관하고, 전진을 기다리지도 않는다 — `Sync` 단계에서 당겨도 잃는 것이 없다 ([reader.md](reader.md)).

# 커밋이 게시보다 먼저다

**stale 판단이면 `resourceVersion` 충돌로 거부되어 외부 동작까지 가지 않는다** ([state.md](state.md)).

```text
게시가 먼저면
   낡은 관측으로 만든 host 목록을 이미 PgBouncer 에 보냈는데
   커서를 못 써서 다음 틱이 그것을 모른다
```

**커밋은 "이 판단이 유효한가" 를 API 서버에 묻는 것이기도 하다.** 우리가 읽은 CR 이 그 사이에 바뀌었으면 충돌이 나고, 그 틱은 아무것도 하지 않는다.

---

# `Sync` 가 마지막이다

커서를 커밋하지 못한 판단으로 워커를 움직이면 **다음 틱이 자기가 시작한 적 없는 관측을 본다.**

**한 틱 늦어도 손해가 없다.** 계획은 최종 상태형이므로 다음 틱이 같은 계획을 다시 낸다 ([control.md](control.md)).

## 게시가 실패해도 `Sync` 는 한다

워커 집합은 **게시 결과가 아니라 판단의 함수**다. 관측을 멈추면 다음 판단의 근거가 사라지고, **근거가 없으면 게시를 다시 시도할 판단도 못 만든다.**

---

# 조립은 주체가 아니다

자기 주기를 갖지 않고 틱의 첫 단계로 실행된다.

**주기를 주면 control 이 조립을 기다리게 되고**, 그 지연이 곧 시나리오 진입 지연이다. 100ms 창에서 조립이 200ms 주기면 창의 의미가 사라진다.

## 읽기가 아니라 복사다

캐시는 워커들이 계속 쓰고 있다. `Snapshot` 이 캐시를 참조하면 **control 이 판단하는 도중에 값이 바뀐다.**

```text
앞부분은 옛 값으로 판정
뒷부분은 새 값으로 판정
      -> 재현되지 않는다. 테스트로 잡을 수 없다
```

**`Snapshot` 은 값 복사본이며 틱 내내 불변이다** ([observe-assemble.md](observe-assemble.md)).

조립은 캐시와 CR 을 읽으므로 순수하지 않다. 그래서 **control 패키지 밖에 있다** — control 은 완성된 `Snapshot` 을 인자로 받을 뿐 캐시를 알지 못한다 ([boundaries.md](boundaries.md)).

---

# 한 틱에 `Decide` 는 한 번이다

RDS 결과를 받아 재실행하지 않는다.

**기다릴 수 없기 때문이다.** RDS 왕복은 1초쯤이고 고속 틱은 100ms다 — 기다리면 그 한 틱이 열 틱 분량을 먹는다.

**대신 전진을 기다리는 판정은 커서를 반드시 커밋한다.** 당기기만 하고 아무것도 남기지 않으면 다음 틱이 *"내가 왜 RDS 를 당겼는지"* 를 모르고, 그 사이 다른 시나리오가 주도권을 가져갈 수 있다.

**결과는 캐시로 들어가고 다음 틱의 조립이 읽는다.** 완료 채널도 도착 확인도 없다.

---

# 다음 간격을 스스로 정하지 않는다

**`Decision` 이 준 숫자를 그대로 쓴다.**

간격이 곧 판정이기 때문이다 — 고속 모드 진입이 *"100ms 로 하자"* 라는 결정이고, 그 결정은 control 이 한다 ([ADR 0004](decisions/0004-workers-observe-tick-decides.md)).

runtime 이 간격을 고르기 시작하면 **판단이 두 곳에 생긴다.**

---

# 한 CR 의 틱은 동시에 두 번 돌지 않는다

**틱은 self-scheduled goroutine 이고 watch 는 workqueue 다.** 둘이 같은 CR 을 동시에 깨울 수 있다.

```text
watch 이벤트로 reconcile 이 돌고 있는데
예약된 틱이 같은 CR 에서 발화한다
   -> 서로 다른 워크로드 관측에서 나온 결정을 둘이 적용한다
```

**CR 별 뮤텍스 하나로 직렬화한다.** controller-runtime 의 workqueue 는 같은 키를 동시에 처리하지 않지만, **우리 틱은 그 큐 밖에 있다.**

이 잠금이 [코디네이터에 락이 없는 이유](observe-coordinator.md)이기도 하다 — 호출자가 하나라는 전제가 여기서 만들어진다.

# CR 교체를 UID 로 구별한다

CR 을 지우고 **같은 이름으로 다시 만들면** 캐시 슬롯과 커서가 이전 것으로 남는다.

`Coordinator.Stop()` 이 지우기는 하지만, **삭제 이벤트를 놓치거나 삭제·생성이 빨라 informer 가 뭉개면** 구별할 방법이 없다.

```text
CRKey 가 {Namespace, Name} 뿐이면
   지운 CR 의 커서를 새 CR 이 물려받는다
   -> 있지도 않았던 전환을 이어서 마무리하려 한다
```

**추적하는 UID 집합이 그 둘을 가른다.** 이름은 같아도 UID 가 다르면 다른 자원이다.

```go
// 이름 -> 지금 그 이름을 쓰고 있는 자원의 UID
trackedUIDs map[CRKey]types.UID
```

정리할 때 **기록된 UID 와 지금 보이는 UID 를 비교한다.** 다르면 이전 것을 통째로 버린다 — 커서도 캐시도 코디네이터도.

# RDS 등록은 붙일 때 먼저, 뗄 때도 먼저다

RDS 워커는 전역 하나라 코디네이터 밖에 있다([observe-rds.md](observe-rds.md)). 그래서 **등록과 해제를 이 순서가 직접 부른다.**

```text
CR 을 잡았거나 spec 이 바뀜
    epoch := RDSWorker.Register(cr, reg)   멱등 upsert.  내용이 같으면 번호가 안 오른다

CR 삭제 · UID 교체 · 소유권 상실
    RDSWorker.Unregister(cr)         ← 먼저
    Coordinator 정리 · 캐시 삭제       ← 그 다음
```

**`Unregister` 가 캐시 삭제보다 먼저여야 한다.** 반대로 하면 아직 `managed` 에 남아 있는 CR 몫을 도는 회차가 **방금 지운 슬롯을 다시 만든다** ([observe-cache.md](observe-cache.md)).

**`Register` 는 조립보다 먼저다.** 조립이 RDS 사실을 담을지 말지를 **지금 epoch 으로 가르기 때문**이다 ([observe-rds.md](observe-rds.md)) — 조립 뒤에 등록하면 그 틱은 무엇과 대조할지 모른다.

```text
CR 읽기 -> apply.Merge 로 spec 확정 -> Register 로 epoch 확정
       -> Assemble(cache, cr, spec, epoch, now) -> Decide
       -> 커밋 -> 게시 -> Sync -> Refresh
```

**`Sync` 보다 먼저인 이유는 또 다르다.** RDS 는 주기가 5분이라 늦게 붙으면 그만큼 사실이 늦고, `Register` 자체가 첫 회차를 깨운다.

**멱등이라 매 틱 불러도 된다.** 등록 내용이 같으면 세대가 오르지 않으므로 도는 회차의 결과가 버려지지 않는다 ([observe-rds.md](observe-rds.md)).

**`CRKey` 에 UID 를 넣지 않는다.** 넣으면 모든 키가 길어지고 로그가 안 읽힌다. **이 맵 하나가 교체를 감지하는 유일한 자리**다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestTick_CommitBeforePublish` | 커밋 실패면 게시가 없다 |
| `TestTick_SyncRunsEvenWhenPublishFails` | 관측이 멈추지 않는다 |
| `TestTick_SyncSkippedWhenCommitFails` | 커밋 못 한 판단으로 워커를 안 움직인다 |
| `TestTick_DecideCalledOnce` | RDS 결과로 재실행하지 않는다 |
| `TestTick_RefreshCarriesAfter` | 당김 요청이 하한을 함께 싣는다 |
| `TestTick_RefreshAfterCommit` | 커밋 못 한 판단으로 안 당긴다 |
| `TestTick_UnregisterBeforeCacheDrop` | 지운 슬롯이 되살아나지 않는다 |
| `TestTick_RegisterIsIdempotentPerTick` | 매 틱 등록해도 도는 회차를 안 버린다 |
| `TestTick_IntervalComesFromDecision` | runtime 이 간격을 안 고른다 |
| `TestTick_OneCRNeverRunsTwice` | 틱과 watch 가 같은 CR 을 동시에 안 돈다 |
| `TestTick_SameNameNewUIDDropsEverything` | 교체된 CR 이 이전 커서를 물려받지 않는다 |
| `TestTick_ReplacedCRDoesNotInheritCursor` | 같은 이름 다른 UID |
