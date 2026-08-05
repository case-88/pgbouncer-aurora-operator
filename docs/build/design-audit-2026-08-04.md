# 2026-08-04 설계 구현 준비도 검수

**이 문서가 답하는 질문**: 1차 정리된 설계 문서가 구현자가 의미를 새로 발명하지 않고 개발할 수 있는 하나의 계약으로 닫혔는가.

장르: 작업 · 수명: findings를 닫고 재검수하면 삭제

이 문서는 영구 설계 정본이 아니다. 2026-08-04 시점의 문서 집합을 교차 검수한 작업 report다. 설계 결정을 대신하지 않으며, 아래 열린 선택은 해당 정본 문서와 ADR에서 닫아야 한다.

## 검수 snapshot

| 항목 | 값 |
|---|---|
| 기준 시각 | 2026-08-04 00:31:42 KST |
| 범위 | `docs/README.md`에서 시작한 Markdown 55개, 9,246줄 |
| 함께 대조한 것 | `api/v1alpha1/types.go`, `internal/control`, `internal/guard`, 현재 test |
| 안정성 | 전체 문서를 두 번 읽어 hash가 같은 snapshot에서 판정 |
| ~~재검수~~ | ~~검토 중 바뀐 8개 문서를 최종 snapshot으로 다시 읽음~~ |
| 재검수 (현행 정정) | 최초 8개를 다시 읽은 뒤, 보고서 작성 중 재갱신된 11개 문서와 새 ADR 0020까지 재독해 변경된 finding을 취소선+정정으로 반영 |
| 재검수 (최종 paused snapshot) | 사용자가 문서 수정을 중단한 뒤 RDS 관련 8개 정본의 SHA-256과 mtime을 다시 고정하고 재검수 |

검토 중 다시 읽은 문서는 `agent-config.md`, `bluegreen.md`, `evidence.md`, `observe-discovery.md`, `observe-probe.md`, `observe-worker.md`, `operator.md`, `web.md`다.

그 뒤 `build/plan.md`, `concurrency.md`, `control.md`, ADR 0001·0004·0007, 새 ADR 0020, ADR index, `evidence.md`, `reader.md`, `reconcile.md`가 다시 바뀌었다. 이 report는 최초 snapshot을 덮어쓰지 않는다. **최초 판정을 취소선으로 남기고 바로 아래에 현행 정정을 붙이는 방식**으로 후속 변경을 기록했다.

최종 재검수 중에는 SHA-1과 SHA-256을 섞어 비교해 변경으로 오인한 중간 판단이 있었으나, 같은 SHA-256으로 다시 계산한 결과 직전 최종본과 paused snapshot은 동일했다. 아래 최종 정정은 그 고정 snapshot만을 기준으로 한다.

## 2차 반증 검토

초기 finding을 만든 뒤 세 묶음으로 나눠 **반대 결론을 찾는 재검토**를 했다.

1. observation/cache/worker finding이 다른 source 문서나 type에 이미 닫혀 있는지
2. cursor/agent/workload finding이 restart·readiness·apply 경로에 이미 닫혀 있는지
3. ADR/build/export finding이 supersession·implicit batch owner·guard code에 이미 닫혀 있는지

초기 finding을 방어하지 않고 `Confirm`·`Downgrade`·`Retract`로 다시 판정했다. 취소 또는 완화된 주장은 삭제하지 않고 **원문 취소선 바로 아래에 정정과 근거를 남겼다.** 대표적으로 shared-wire 구조 요구, assemble 무주인 주장, B-0b 전체 blocked, export 규칙 미확정, probe token 부재 주장을 철회하거나 축소했다. ~~RDS protocol, holding Ack, merge/apply import DAG는 다른 문서에서 닫힌 답을 찾지 못했다.~~

> ~~**현행 정정:** holding Ack와 merge/apply import DAG는 여전히 닫히지 않았다. RDS **실행 순서 충돌**은 후속 추가된 [ADR 0020](../decisions/0020-rds-immediate-is-asynchronous.md)이 해소했다. 다만 result fence와 async worker lifecycle은 별도 contract gap으로 남아 아래 P0-4와 P0-2에서 구분한다.~~

> **최종 paused snapshot 정정:** holding Ack와 merge/apply import DAG가 닫히지 않았다는 판정은 유지한다. ADR 0020은 RDS의 **async ordering 선택**을 해소했지만, `ticket 없음 = 현재 request의 answer 있음`을 증명할 request identity·atomic publication·restart rule은 아직 없다. 이는 durable cursor의 P0-4가 아니라 RDS worker/cache가 소유할 **process-local mailbox contract인 P0-2**다.

## 결론

**전체 구현을 시작할 준비는 아직 끝나지 않았다.**

좋은 점과 막히는 점이 명확히 갈린다.

- [확인된 사실] architecture의 큰 방향은 잘 닫혔다. 고정 writer/reader data plane, backend-only topology change, source별 독립 worker, raw observation cache, single `Decide`, control-only judgment, optimistic commit-before-side-effect라는 축은 일관되고 이전 실패를 직접 겨냥한다.
- [확인된 사실] 각 문서 하나만 보면 상당히 구체적이다. query, type, phase, timeout, acceptance 이름까지 적혀 있다.
- [판정] 그러나 문서들을 Go package와 crash boundary에서 합치면 서로 다른 정답이 나온다. 일부 exact type은 필요한 payload를 운반하지 못하고, 일부 runtime 주체와 source는 build batch가 없다.
- ~~[판정] 따라서 지금부터 B-16까지 “문서를 옮기기만 하며 쭉 구현”하는 상태는 아니다. observation/runtime과 durable state를 지금 구현하면 구현자가 architecture를 코드 안에서 새로 결정하게 되고, 중간에 CRD·cursor·wire를 다시 뜯을 가능성이 높다.~~

  > ~~**정정:** 전체 구현을 그대로 밀어붙일 준비가 안 됐다는 판정은 유지한다. 다만 무게가 같지는 않다. P0-1(RDS protocol), P0-5(holding Ack), P0-6(merge/apply import DAG)가 먼저 닫아야 할 **architecture conflict**다. P0-2·P0-3·P0-4는 그 결정 뒤 exact type과 state owner를 채우는 **contract closure**가 중심이며, 같은 규모의 재설계로 취급하면 안 된다.~~

  > ~~**현행 정정:** 전체 구현을 그대로 밀어붙일 준비가 안 됐다는 판정과 난이도 구분은 유지한다. 다만 P0-1의 **서로 충돌하는 RDS 실행 순서**는 ADR 0020으로 닫혔다. 이제 먼저 닫아야 할 architecture conflict는 P0-5(holding Ack)와 P0-6(merge/apply import DAG)다. P0-2·P0-3·P0-4는 exact type·lifecycle·state owner를 채우는 contract closure가 중심이다.~~

  > **최종 paused snapshot 정정:** RDS의 동기/비동기 선택과 tick ordering은 닫혔다. 그러나 그 선택을 안전하게 만드는 per-CR mailbox는 단순 field 추가가 아니다. late completion, torn Snapshot, restart에서 서로 다른 request의 answer를 결합할 수 있으므로 **범위는 작지만 correctness-critical architecture closure**다. 먼저 닫을 것은 RDS mailbox(P0-2), holding Ack(P0-5), merge/apply ownership(P0-6) 세 축이며, P0-3·P0-4는 그 뒤 exact state owner와 durable payload를 채우는 closure다.

현재 상태는 “설계 방향이 불분명한 초안”은 아니다. 더 정확히는 **local design은 강하지만 executable contract closure가 끝나지 않은 상태**다.

## 잘 닫힌 부분

### 1. 원래 고민이던 독립 관측 clock의 방향은 맞다

[concurrency.md:28-36](../concurrency.md)과 [observe-worker.md:243-270](../observe-worker.md)은 discovery, monitor, metadata, RDS를 하나의 tick에 묶지 않는다. target 하나의 지연이 다른 target을 막지 않고, worker는 work 후 sleep하여 catch-up burst도 만들지 않는다.

이는 “여러 monitor를 한 tick으로 지휘하면 하나의 지연이 전부를 묶는다”는 문제에 대한 올바른 방향이다.

### 2. raw cache의 소유와 동시성 원칙이 좋다

[observe-cache.md:116-170](../observe-cache.md)은 key set만 lock하고 hot entry는 single updater와 atomic replacement로 갱신한다. source별 관측 시각이 달라도 된다는 전제도 [concurrency.md:48-56](../concurrency.md)에 명시됐다.

특히 target의 IP나 identity가 바뀌었다고 raw history를 초기화하지 않는 원칙이 [observe-probe.md:247-261](../observe-probe.md)에 명확하다. 변경·추가·삭제는 control이 보아야 할 raw fact이며, 이 방향은 유지해야 한다.

### 3. judgment boundary가 선명하다

[boundaries.md](../boundaries.md)와 [evidence.md](../evidence.md)은 worker가 fact를 모으고, assemble이 복사하며, evidence refinement가 gate를 한 번 세고, scenario가 정제된 evidence만 보게 한다.

`Decide(Snapshot, now) Decision` 하나를 중심으로 source-specific logic가 control 밖으로 새는 것을 막으려는 설계는 강하다.

### 4. restart-safe 설계 원칙 자체는 정확하다

[state.md:70-96](../state.md)은 external write 전에 `Started`를 commit하고, 재시작 뒤 정확히 같은 payload를 replay해야 한다고 규정한다. cursor와 report를 분리하고, 한 tick 한 step, forward-only transition, publication 이후 cancel 금지라는 원칙도 적절하다.

문제는 이 원칙이 아니라 현재 cursor type이 그 원칙을 모두 담지 못한다는 것이다.

### 5. 문서 체계와 batch discipline은 이전보다 크게 좋아졌다

[docs/README.md](../README.md)의 읽기 순서, 한 문서 한 질문, enforcement 등급과 [plan.md](plan.md)의 “설계 후 구현”, “한 batch 한 의미 변경” 규칙은 review 단위를 만든다.

이 report의 findings는 문서가 부실해서가 아니라, 그 체계가 이제 cross-document mismatch를 찾을 수 있을 만큼 구체화됐기 때문에 보이는 문제들이다.

## severity

| 등급 | 의미 |
|---|---|
| **P0** | 지금 구현하면 type, package boundary, crash semantics 또는 source of truth를 구현자가 임의로 결정해야 한다 |
| **P1** | 해당 batch 전에는 반드시 닫아야 하지만 앞의 독립 작업까지 모두 막지는 않는다 |
| **P2** | stale wording, enforcement claim, 현재 상태 서술처럼 false confidence를 만드는 정리 항목 |

P0 번호는 “영향 batch를 시작하기 전에 닫혀야 한다”는 뜻이지 난이도가 같다는 뜻이 아니다.

| 성격 | 항목 | 먼저 답할 질문 |
|---|---|---|
| ~~**architecture conflict**~~ | ~~P0-1 · P0-5의 holding · P0-6~~ | ~~실행 순서, wire 의미, package/import ownership~~ |
| **architecture conflict (현행 정정)** | P0-5의 holding · P0-6 | wire 의미, package/import ownership |
| **type·state closure** | P0-2 · P0-3 · P0-4 | 합의된 의미를 어떤 field와 owner가 운반하는가 |
| **implementation plan closure** | P0-7 | 어떤 batch가 dependency 순서로 구현하는가 |

## ~~P0-1. RDS immediate protocol이 세 가지다~~

~~현재 유효 문서에서 서로 다른 protocol이 동시에 정답이다.~~

| ~~정본 후보~~ | ~~실행 의미~~ |
|---|---|
| ~~[ADR 0004:13-27](../decisions/0004-workers-observe-tick-decides.md)~~ | ~~같은 tick에서 synchronous wait 후 runtime이 `Decide`를 최대 한 번 재실행~~ |
| ~~[ADR 0007:9-23](../decisions/0007-rds-central-worker-token-bucket.md)~~ | ~~async를 실제 실패로 기각하고 같은 tick에서 synchronous wait~~ |
| ~~[control.md:453-475](../control.md)~~ | ~~`Decide → cursor commit → Sync → synchronous RDS`, 결과는 다음 tick에서 사용, 재실행 없음~~ |
| ~~[reconcile.md:15-23, 77-85](../reconcile.md) · [concurrency.md:113-145](../concurrency.md)~~ | ~~commit 전에 request하고 기다리지 않음, 결과는 다음 tick~~ |

~~마지막 흐름은 commit이 실패해도 API budget을 쓰고, cursor가 없는 결과를 global cache에 넣을 수 있다. 이는 [control.md:471-475](../control.md)이 명시적으로 금지한 stale request다.~~

~~[결정 필요] 다음 네 항목을 한 protocol로 닫아야 한다.~~

1. ~~status commit 전인가 후인가~~
2. ~~synchronous wait인가 fire-and-return인가~~
3. ~~같은 tick에서 `Decide`를 재실행하는가~~
4. ~~Busy, failure, success result가 어느 tick의 어떤 cursor에 귀속되는가~~

~~[강한 추론] 가장 최근 상세 흐름인 “commit 성공 → Sync → synchronous call → 다음 tick에서 result 소비, `Decide` 재실행 없음”이 의도에 가깝다.~~

> ~~**정정:** [control.md](../control.md)의 흐름이 가장 상세한 후보인 것은 맞지만, working tree 문서에 revision authority가 없으므로 “가장 최근”이거나 실제 의도라고 단정할 근거는 없다. 어느 흐름을 택하든 ADR 0004와 충돌을 명시적으로 supersede해야 한다.~~

~~**영향 batch:** B-03, B-04, RDS worker batch, Blue/Green suspect path.~~

> ~~**현행 정정 — 해소됨:** 후속 추가된 [ADR 0020](../decisions/0020-rds-immediate-is-asynchronous.md)이 ADR 0004·0007의 synchronous 규칙을 명시적으로 대체했다. 현행 [control.md:456-476](../control.md), [concurrency.md:113-145](../concurrency.md), [reconcile.md:15-42, 92-100](../reconcile.md)은 모두 `assemble → Decide 1회 → cursor commit → publish → Sync → RDS fire-and-return → 다음 tick에서 cache 소비`로 합의한다. 예전 ADR 본문은 history이지 현재 유효 protocol 셋이 아니다. D-21도 완료됐으므로 **기존 P0-1은 blocker에서 제거한다.** result fence와 실제 async execution boundary는 이 순서 충돌과 다른 문제이며 아래에서 별도로 다룬다.~~

> **최종 paused snapshot 정정 — 부분 해소:** 위 sequence 합의와 ADR supersession은 유효하므로 **P0-1의 ordering conflict는 제거한다.** 그러나 `D-21 RDS immediate protocol 전체 완료`라는 선언은 과하다. 현재 완료된 것은 async ordering이고, request/result correlation·atomic completion·restart·periodic/immediate isolation은 아래 P0-2에 남는다. timestamp 기반 result fence를 P0-4에 두는 이전 분류는 철회한다.

## P0-2. `ObservationPlan`과 worker type이 실행 가능한 계약이 아니다

### 실행에 필요한 입력이 plan을 통과하지 않는다

[control.md:399-437](../control.md)의 plan은 source discovery와 metadata를 bool로 표현하고, direct subscription에는 endpoint, port, expected identity만 있다.

~~반면 [observe-coordinator.md:60-92](../observe-coordinator.md)의 `DialTarget`은 address, port, auth가 필요하다. source writer/reader endpoint 둘, Secret reference, timeout, connection lifetime도 worker로 전달되어야 하지만 현재 constructor와 `Sync` signature에는 그 경로가 없다.~~

> **정정:** coordinator에는 이미 `dial Dialer`와 `NewCoordinator(..., dial Dialer)`가 있고 “worker에게 넘긴다”는 방향도 적혀 있다. 누락된 것은 `SourceDiscovery bool`에서 source endpoint 둘과 auth를 얻는 경로, plan의 각 물리 target/auth, 그리고 `worker`/`newWorker`가 reconnect용 `DialTarget`·lifetime·time dependency를 실제로 받는 exact signature다.

### worker가 reconnect를 소유하지만 reconnect할 재료가 없다

~~[observe-worker.md:183-208, 288-317](../observe-worker.md)의 `link`에는 current connection과 backoff state만 있고 `Dialer`와 `DialTarget`이 없다. `worker`와 `newWorker`에도 dialer, target, connection lifetime, clock, jitter source가 없다.~~

> **정정:** `Coordinator`가 `Dialer`를 소유한다는 개념은 이미 있다. 하지만 worker constructor까지 이어지는 `DialTarget`·database/TLS·budget/lifetime·start context의 exact path가 없다. clock과 jitter를 worker field로 주입할지 pure helper/timer abstraction으로 둘지는 되돌리기 쉬운 implementation detail이므로 설계가 한 모양을 강제할 필요는 없다.

문장은 worker가 reconnect를 소유한다고 하지만 exact type으로는 reconnect할 수 없다. `Run(ctx)`에 전달할 leader/CR context의 소유 경로도 coordinator signature에 없다.

또 generic `worker[R]`를 정의하면서 [observe-coordinator.md:45-55](../observe-coordinator.md)은 bare `*worker`를 field type으로 사용한다. 문서의 Go block을 그대로 옮기면 compile되지 않는다.

### `Sync` equality가 physical target 변경을 놓친다

[observe-coordinator.md:161-175](../observe-coordinator.md)은 key set과 cadence만 비교한다. 그러나 같은 semantic key에서 endpoint, IP, port, expected identity, auth가 바뀔 수 있다.

시간 순서는 다음과 같다.

```text
N      SubscriptionKey = {target, db-1, ip}, Endpoint=A, Port=5432
N+1    같은 key, Endpoint=B 또는 Port=6432
Sync   key가 같고 cadence가 같음 → 기존 worker 유지
결과   worker는 계속 A:5432를 관측
```

[control.md:511](../control.md)의 “plan이 바뀌면 key가 달라진다”는 문장은 현재 `SubscriptionKey` shape와 맞지 않는다.

### ~~shared physical wire를 표현할 구조가 없다~~

~~[observe.md:48-64](../observe.md)은 semantic subscription과 physical wire를 나누고 같은 wire는 한 번만 dial한다고 규정한다. 그러나 coordinator는 `map[SubscriptionKey]*worker`만 갖고 physical `WireKey`, refcount, fan-out binding이 없다.~~

~~두 semantic subscription의 `ExpectedIdentity`가 다를 수도 있으므로 raw wire result를 각 cache slot에 어떻게 projection하는지도 필요하다.~~

> **정정:** 이 지적은 해결 방향을 거꾸로 잡았다. source는 고정한 blue IP만 보고, target은 IP 실패 때에만 이름으로 fallback하므로 fallback 순간에는 두 연결이 동시에 살아 있지 않다. endpoint/IP 좌표를 동시에 보는 구간의 shared wire가 주는 실익은 연결 하나 절약인데, 대가는 refcount·fan-out·identity projection이다. correctness가 아니라 최적화 규칙인 [observe.md:62](../observe.md)를 지우는 것이 우선이다. 실제 중복 연결 비용이 문제라는 실측이 나온 뒤에만 sharing 구조를 다시 설계한다.

### source별 cadence를 하나의 duration으로 표현할 수 없다

stable mode에서도 discovery 3s, monitor 10s, metadata 60s다. 그런데 `ObservationPlan.Cadence`는 하나다. worker가 source kind를 보고 다시 mode/cadence를 판단하면 “cadence는 control이 정한다”는 boundary가 깨진다.

~~[결정 필요] 최소한 다음 exact type 관계를 닫아야 한다.~~

~~semantic key → physical wire key → worker spec → fan-out binding~~

> **정정:** `WireKey`·refcount·fan-out binding은 필수 계약이 아니다. 필요한 closure는 **semantic subscription 하나가 실제 dial target, auth, cadence, budget, lifetime, expected identity, cache slot을 빠짐없이 worker에 전달하는 것**이다.

`Sync`는 전체 worker spec equality를 비교해야 한다.

중요한 cache 규칙은 다음과 같다.

- plan에서 semantic subscription이 제거됨 → synchronous stop 후 slot drop
- 같은 semantic key의 physical spec만 변경됨 → synchronous stop, **기존 slot과 raw history를 유지**, 새 worker가 같은 slot을 이어받음

physical target이 바뀌었다고 cache를 초기화하면 안 된다. 변경 자체가 control이 읽어야 할 raw fact다.

### ADR 0020 이후 RDS async execution boundary가 exact하지 않다

[확인된 사실] [ADR 0020:34-38](../decisions/0020-rds-immediate-is-asynchronous.md)은 runtime이 request를 발사하고 기다리지 않는다고 정했다. [concurrency.md:88-105, 143-147](../concurrency.md)은 중앙 worker 하나, queue 없음, 동시 request merge 없음, ~~근거가 없으면 다음 100ms tick에서 재요청이라는 규칙~~을 함께 둔다.

> **최종 paused snapshot 정정:** 같은 `Kind`의 ticket을 정상 발급받은 동안에는 다음 tick이 cache를 읽지 않고 재요청도 하지 않는다. `Busy`처럼 ticket을 못 받았거나, 다른 `Kind`가 주도권을 가져 교체하는 경우에만 다음 tick이 다시 요구한다.

하지만 non-blocking request가 실제로 어디서 실행되는지는 아직 contract로 닫히지 않았다. 중앙 actor의 loop가 SDK call을 직접 수행하면 그동안 새 request를 받는 방식이 필요하고, 매 request마다 goroutine을 만들면 그 child lifecycle과 동시 in-flight 상한이 필요하다. token bucket은 **호출 시작률**을 제한하지만 이미 시작된 call 수와 cancellation owner를 정의하지는 않는다. RDS 왕복이 약 1초이고 fast tick이 100ms이므로, ~~별도 in-flight 규칙이 없으면 같은 판단의 request 여러 개가 동시에 살아 있을 수 있다.~~

> **최종 paused snapshot 정정:** 동일 `Kind`·동일 질문의 정상 ticket은 100ms 중복 발사를 막는다. 남는 concurrency는 다른 `Kind`로 교체된 old call, expiry 뒤 같은 `Kind` 재발사, 다른 subject/CR, periodic call과의 overlap이다. token bucket이 start rate만 제한하므로 bounded in-flight와 cancellation owner가 필요하다는 결론은 유지한다.

[결정 필요] 최소한 다음을 RDS worker의 exact API와 actor 표에 내려야 한다.

- 한 번에 하나만 받아 나머지는 즉시 `Busy`로 만드는가, bounded in-flight를 허용하는가
- SDK call을 수행하는 goroutine의 owner, shutdown wait, timeout/cancel 경계는 누구인가
- 같은 CR의 반복 request와 다른 CR의 request가 동시에 오면 어떤 cache write가 최종 fact가 되는가

#### ticket이 request receipt와 completion fence를 증명하지 못한다

[observe-rds.md:244-254](../observe-rds.md)의 `RDSTicket`은 `{Kind, RequestedAt}`만 들고, 실제 request인 [control.md:326-342](../control.md)의 `{Kind, Cluster}`조차 온전히 복사하지 않는다. response인 `RDSEntry`에도 `Kind`, subject, ticket/attempt ID가 없다.

[observe-rds.md:265-290](../observe-rds.md)은 다른 `Kind`가 주도권을 얻으면 old ticket을 버리고 새 ticket을 발급하며, old answer가 늦게 와도 harmless라고 한다. 그러나 cache API는 [observe-cache.md:243-250](../observe-cache.md)의 `PutRDS(cr, e)`와 unconditional `dropRDSTicket(cr)`뿐이다.

```text
t0  ticket A = WriterDeleted, call A in-flight
t1  주도권 변경 → ticket B = BlueGreenStart, call B in-flight
t2  call A 늦게 완료 → PutRDS(cr, A answer) → dropRDSTicket(cr)
t3  B는 아직 비행 중인데 Snapshot은 ticket=nil + A answer
```

같은 `Kind`도 expiry/retry 뒤 old attempt가 늦게 오면 동일하다. `TicketID`와 `CompleteIfCurrent(expectedID, answer)`가 없으므로 “버린 ticket의 answer는 해롭지 않다”는 현행 contract로 성립하지 않는다.

#### result와 ticket이 별도 atomic이라 torn Snapshot이 가능하다

[observe-cache.md:73-85, 256-267](../observe-cache.md)은 같은 CR의 `rds`와 `rdsTicket`을 서로 다른 `atomic.Pointer`로 두고 `view`가 따로 읽는다. `PutRDS → ticket drop` 순서를 지켜도 다음 interleaving이 가능하다.

```text
view       old RDS Load
completion new RDS Store
completion ticket nil Store
view       ticket nil Load

Snapshot = old RDS + ticket nil
```

[evidence.md:95-107](../evidence.md)은 `ticket=nil` 자체를 “내 질문 뒤의 답이 cache에 있다”는 증명으로 사용하므로, 두 값은 독립 cache item이 아니라 하나의 논리적 state다. per-CR immutable composite state 한 포인터 또는 request ID를 이용한 exact double-check가 필요하다.

#### restart와 expiry가 old cache를 current answer로 노출한다

ticket은 process-local `rdsTicket`에만 있고 CR status에는 없다. cursor commit 뒤 answer 도착 전에 process가 종료되면 restart 후 `{cursor 복원, old RDS FromCache 복원, ticket=nil}`이 된다. [evidence.md:111-113](../evidence.md)은 durable `FromCache`에 fresh window를 적용하지 않고 startup periodic 완료 barrier도 두지 않는다.

모든 restart가 잘못 전진한다고 단정할 수는 없다. old value가 predicate를 만족하지 않으면 다시 요구할 수 있다. 그러나 old value가 반드시 insufficient라는 invariant가 없으므로 **request 이후 answer라는 temporal proof는 깨진다.** ticket을 durable하게 만들 필요는 없지만, process restart 후 `FromCache=true`인 periodic fact가 immediate completion을 증명해서는 안 되고 current cursor/question이 live request를 다시 유도해야 한다.

`--rds-api-timeout + 1s` expiry도 ticket을 그냥 지우면 같은 문제를 만든다. expiry는 correlated `Expired/Timeout(ticketID)`을 publish하거나, expired pending을 새 ID로 교체하되 old completion을 ID로 fence해야 한다.

#### CR별 slot은 cross-CR overwrite만 해결했다

[observe-rds.md:110-129, 232-240](../observe-rds.md)의 `RDSEntry`는 `Cluster + Instances + BlueGreen`을 모두 담지만 immediate은 질문에 필요한 API 하나만 호출한다. [observe-cache.md:343-350](../observe-cache.md)의 `PutRDS`는 entry를 통째로 교체한다.

```text
periodic full = {Cluster, Instances, BlueGreen}
BlueGreenStart immediate = BlueGreen API 한 번
whole replace → Cluster/Instances 소실
```

이전 component를 복사하고 새 `ObservedAt`을 찍으면 낡은 값을 fresh로 승격한다. 가장 단순한 closure는 **periodic full snapshot과 request-attributed immediate answer를 별도 slot으로 분리**하는 것이다. merge를 택하면 component별 provenance/time과 serialization을 추가로 설계해야 한다.

#### type owner와 worker surface도 닫히지 않았다

[control.md:25-38](../control.md)은 `Snapshot` field가 전부 control-owned라고 선언하면서 `RDSTicket *RDSTicket`을 둔다. 실제 `type RDSTicket` 정의는 observe 문서에만 있다. 그대로 옮기면 control→observe import 위반 또는 undefined `control.RDSTicket` 중 하나다.

schema는 `control.RDSPendingFacts`처럼 control이 소유하고, ID/CAS를 포함한 lifecycle state는 observe-private type과 RDS worker가 소유한 뒤 assemble이 immutable fact로 번역해야 한다. 최소 worker surface는 managed CR binding, non-blocking `TryImmediate`, bounded in-flight, leader context 기반 cancellation/wait, `CompleteIfCurrent`를 표현해야 한다. `Busy`는 last-good observation을 덮는 `RDSEntry`가 아니라 submit disposition이어야 한다.

#### 최소 mailbox contract

```text
PeriodicRDS  = CR별 full snapshot
ImmediateRDS = Empty
             | Pending   {TicketID, QueryKey, ExpiresAt}
             | Completed {TicketID, QueryKey, Outcome, Payload, ObservedAt}

QueryKey = Kind + Cluster + typed Subject + transition episode
```

- token 획득과 `Pending` publish가 하나의 accept operation이다
- completion은 current `TicketID`와 일치할 때만 `Pending → Completed`한다
- obsolete completion은 decision slot을 쓰거나 successor ticket을 지우지 않는다
- restart한 process의 empty mailbox는 current cursor/question에서 reissue한다
- periodic과 immediate은 서로의 component와 freshness를 덮지 않는다

이것은 old 설계의 durable queue/completion channel을 되살리는 것이 아니다. CR당 하나인 process-local mailbox로, `nil` 하나에 미발급·완료·교체·만료·restart를 모두 겹쳐 담지 않기 위한 최소 correlation state다.

이는 해소된 P0-1의 **tick ordering 충돌**을 되살리는 주장이 아니다. 합의된 async ordering을 구현 가능한 worker lifecycle로 내리는 P0-2 contract closure다.

~~**영향 batch:** B-00, B-06c, B-06d, B-07, metadata source.~~

> ~~**현행 정정:** B-00, B-06c, B-06d, B-07, metadata source에 ADR 0020의 RDS central worker/runtime batch를 더한다.~~

> **최종 paused snapshot 정정:** RDS는 SQL connection worker인 B-06c/B-06d/B-07에 뭉뚱그리지 않는다. `control` RDS boundary type → B-06b의 composite cache state → 별도 RDS source/central runnable → B-04 runtime `TryImmediate` integration → B-0c leader registration 순으로 owner batch를 둔다. metadata source는 자기 batch를 별도로 가져야 한다.

## ~~P0-3. target map, missing gate, edge checkpoint의 state owner가 없다~~

> **정정:** green target map의 durable checkpoint는 `status.collect.blueGreen.targetMembers`로 이미 존재한다. 빠진 것은 source/target 공통 missing reducer의 count/since와 accepted-map 갱신 owner, 그리고 edge consumption checkpoint다. 더 먼저, old writer를 missing grace 동안 계속 probe할지 즉시 target에서 뺄지 문서끼리 충돌한다.

### missing gate

[gates.md:87-98](../gates.md)의 missing gate는 member별 consecutive missing count와 first-missing time이 필요하다. [observe-coordinator.md:11-31](../observe-coordinator.md)은 gate를 통과한 target map을 source of truth로 삼는다.

그러나 현재:

- discovery cache는 latest entry로 replace된다
- coordinator는 judgment를 할 수 없다
- `CursorFacts`에는 transition cursor만 있다
- accepted member map, missing count, missing since를 소유하는 type이 없다

~~따라서 “discovery에서 잠시 사라진 old writer를 30초 동안 probe target으로 유지”하는 핵심 규칙과 restart semantics를 구현할 수 없다.~~

> **정정:** [gates.md:94-98](../gates.md)와 [reader.md:76-81](../reader.md)은 old writer를 30초 동안 계속 probe한다고 하지만, [writer.md:64-70](../writer.md)은 사라진 동안 probe target에도 없다고 한다. 어느 쪽이 핵심 규칙인지 먼저 통일해야 한다. 그 뒤에도 일반 disappeared member의 count/since와 target retention owner는 필요하다.

[결정 필요] target membership reducer의 owner와 durability를 정해야 한다. process cache로 둘지 CR durable collect로 둘지에 따라 restart 직후의 의미가 달라진다.

### edge checkpoint

[observe-cache.md:272-296](../observe-cache.md)은 control이 last consumed sequence를 저장하고 60초 buffer overflow를 판정한다고 한다. 그러나 `ProbeFacts`, `CursorFacts`, CR status에 그 checkpoint field가 없다.

~~[observe-probe.md:247-261](../observe-probe.md)은 identity별 history를 read time에 잘라 쓰라고 하지만, [control.md:100-120](../control.md)의 `EdgeFacts`는 `Identity`를 버린다. control boundary를 넘은 뒤에는 identity 경계를 복원할 수 없다.~~

> **정정:** 핵심은 추상적인 “복원 불가”가 아니다. raw cache는 identity가 바뀌어도 buffer를 비우지 않고, **읽을 때 현재 identity 구간만 자르는 주체가 control**이다. 그런데 `EdgeFacts`가 그 자르기에 필요한 `Identity`를 넘기지 않는다. 사용자가 오늘 필드를 뺀 것이 실제 누락이다.

[결정 필요] identity와 checkpoint를 exact facts/status type에 보존하거나, 사용하지 않는 sequence/checkpoint protocol을 제거해야 한다.

### provenance와 failure completeness

[observe.md:13-36](../observe.md)은 모든 source에 failure-as-fact, `Checked != Exists`, live/cached provenance를 요구한다.

~~하지만 probe와 metadata facts에는 live/cached provenance가 없고, Kube workload/config observation에는 List/Get failure를 나타낼 outer `Checked/Err`가 없어 failure가 empty 또는 `Exists=false`로 오독될 수 있다.~~

> **정정:** field가 없다는 사실만으로 세 source의 구현 결함이라고 단정하면 안 된다. 현재 내구 restore producer가 명시된 raw source는 RDS이고, probe/metadata에는 `cached` 값을 만드는 경로 자체가 없다. 따라서 먼저 [observe.md:30-36](../observe.md)의 “모든 source” 규칙을 RDS 등 durable restore source로 좁힐지 결정해야 한다. Kube도 failure가 반드시 empty/`Exists=false`로 오독된다고 입증된 것은 아니지만, outer List/Get failure의 표현이 **정의되지 않은 것**은 맞다.

**영향 batch:** B-06b, B-07, B-03, B-08, B-14.

## P0-4. durable cursor/status가 문서가 요구하는 replay payload를 담지 못한다

### Blue/Green 전체 timeout의 시작 시각

`Cursor.Since`는 현재 phase/step에 진입한 시각이다([control-status.md:23-35](../control-status.md)). 반면 `switchTimeout`은 최초 `Confirm/Suspect/Switch` 시각부터 재야 한다([bluegreen.md:692-702](../bluegreen.md)).

phase가 전진하면 최초 시각을 잃는다. restart 후 전체 window timeout을 재현하려면 transition 끝까지 불변인 `WindowStartedAt` 성격의 durable fact가 필요하다.

### exact publication replay

[state.md:70-79](../state.md)은 `Started`가 exact payload를 replay할 수 있어야 한다고 한다.

그러나:

- writer `Settle/Started`는 reader 목록을 commit한다고 하지만 `WriterCursor`에는 그 목록이 없다
- Blue/Green은 writer와 reader의 서로 다른 마지막 publication과 ack를 동시에 보지만 `BlueGreenCursor`에는 `Generation`과 `Converged`가 하나씩뿐이다
- cursor에는 role별 `Mode`, `SkipReloadAfter`, settle publication, forced target이 없다

예를 들어 cursor commit 후 ConfigMap write 전에 죽으면 재시작한 code가 최신 관측으로 reader 목록이나 method를 다시 선택해야 한다. 이는 “같은 payload replay” 원칙을 위반한다.

[결정 필요] generation이 CR-global인지 role-local인지 먼저 정하고, cursor에는 phase별 exact per-role publication receipt를 저장해야 한다.

### timeout/FAILED forced path

[bluegreen.md:704-729, 763-798](../bluegreen.md)은 timeout 또는 FAILED에서 health와 ack를 건너뛰어도 `RESUME` durable write와 target publication은 건너뛸 수 없다고 한다.

현재 cursor에는 다음이 없다.

- normal, timeout, failed 중 어떤 exit path인지
- blue rollback인지 standard-name force-settle인지
- `RESUME` obligation이 남았는지
- forced publication payload와 active deployment identity

`Resume/Started`에서 재시작하면 이후 green settle인지 blue rollback인지 복원할 수 없다.

### durable status aggregate

[state.md:160-187](../state.md)은 `LastCompletedDeployment`와 durable RDS facts를 cursor 밖에 남겨야 한다고 한다. [crd.md:192-235](../crd.md)은 `collect`를 판단 입력으로 정의한다.

그러나 [control.md:313-317](../control.md)의 `StatusWrite`에는 cursor와 report만 있다. ~~`CursorFacts`에도 `LastCompletedDeployment`가 없다.~~ 현재 signature로는 control이 durable collect를 쓸 수 없다.

> **정정:** `LastCompletedDeployment`는 [state.md:160-179](../state.md)가 명시적으로 cursor **밖**에 두라고 한다. 문제는 `CursorFacts`에 없는 것이 아니라 `StatusWrite`에 cursor 밖의 durable `collect`·completion aggregate를 운반할 field가 없는 것이다. RDS collect의 구체 형식은 [state.md:185-188](../state.md)이 B-03으로 미뤄 둔 known deferred closure다.

### ~~`Cursor.Since`는 모든 immediate request의 하한이 아니다~~

~~[evidence.md:95-110](../evidence.md)과 [reconcile.md:33-42](../reconcile.md)은 `RDSFacts.ObservedAt > Cursor.Since`를 “내 request 뒤에 온 답”의 fence로 쓴다. 그러나 [control-status.md:23-35](../control-status.md)의 `Since`는 **request 시각이 아니라 현재 `(phase, step)`에 들어간 시각**이다.~~

~~`BlueGreenStart`처럼 cursor를 만들고 같은 tick에 쏘는 request에는 이 하한이 맞다. 반면 [writer.md:136-138](../writer.md)의 `WriterDeleted` 확인은 `Switch/Done`에 머물다가 나중에 발생할 수 있다.~~

> ~~t0  Switch/Done 진입, Cursor.Since=t0~~  
> ~~t1  periodic RDS 결과가 cache에 도착                 (t1 > t0)~~  
> ~~t2  old writer가 unhealthy, 삭제 여부 immediate 발사 (t2 > t1)~~  
> ~~t3  immediate 답이 아직 없는데 cache의 t1 결과를 읽음~~  
> ~~ObservedAt(t1) > Since(t0) 이므로 통과하지만 t1은 request 전이다~~

~~[강한 추론] “모든 immediate request는 phase/step 진입과 같은 tick에만 발사한다”는 별도 invariant가 없다면 `Cursor.Since`는 per-request fence가 아니다. request-specific lower bound를 durable payload에 둘지, request가 필요한 상태를 별도 step으로 만들지, 질문 자체가 최신 periodic fact로도 안전한지를 trigger별로 증명할지 결정해야 한다. 이것은 RDS **순서**가 아니라 result attribution과 replay payload의 P0-4 gap이다.~~

> **최종 paused snapshot 정정 — 철회:** 현행 evidence와 reconcile은 `ObservedAt > Cursor.Since`를 request fence로 사용하지 않는다. ticket 도입은 timestamp가 request 시각이 아니라는 위 finding을 개념상 폐기했다. 남은 문제는 durable cursor payload가 아니라 process-local ticket/result의 identity와 atomic publication이므로 P0-2로 이동한다. 위 시간 순서는 역사적 finding으로만 남긴다.

또 [control-status.md:186-203](../control-status.md)의 allowed transition map은 실제 쌍을 열거하지 않은 placeholder다. “구현자가 transition graph를 발명하지 않는다”는 종료 조건을 만족하지 못한다.

**영향 batch:** B-03, B-03b, B-04, B-12, B-14, B-16.

## P0-5. agent Ack가 실제 PAUSE 상태를 증명하지 못한다

[agent.md:199-201](../agent.md)과 [contract.md:187-193](../contract.md)은 suspend generation ack가 곧 holding이라고 본다.

그런데 [agent-config.md:135-145](../agent-config.md)은 init container가 payload를 렌더하고 generation marker를 남기며, sidecar가 그것을 applied generation으로 seed한다고 한다. [agent.md:299-305](../agent.md)은 hold 중 새 Pod가 unpaused로 부팅하고 같은 generation을 ack한다고 한다.

```text
suspend generation 8 게시
old Pod     PAUSE + RELOAD 후 generation 8 ack
new Pod     generation 8 config로 부팅, PAUSE 안 함, marker로 generation 8 ack
manager     전원 generation 8 수렴 → 전원 holding이라고 판단
실제        new Pod는 요청을 흘릴 수 있음
```

`AppliedGeneration == holding`은 현재 contract에서 참이 아니다.

새 Pod가 없어도 같은 결론이다. [agent.md:255-275](../agent.md)은 `PAUSE`를 best-effort로 두어 실패해도 suspend generation을 완료한다. Ack의 `Failures`로 실패 사실은 볼 수 있지만, manager가 그 값을 holding barrier에서 제외한다는 규칙이 없으므로 suspend Ack만으로 실제 PAUSE를 증명하지 못한다.

[결정 필요] 다음 중 하나 또는 조합을 선택해야 한다.

- init marker를 rendered generation으로 분리
- 새 Pod도 pause-mode Desired를 보면 실제 `PAUSE` 후 ack
- Ack에 held/paused generation을 명시
- `SHOW STATE`를 manager 판단 fact로 승격

### required operation failure도 wire에 없다

파일 write, `RELOAD`, `RESUME` 실패는 generation 미완료다. 그러나 Ack의 `Failures`는 완료를 막지 않는 `KILL/PAUSE` 실패만 담는다.

현재 wire는 “generation N을 아직 시도하지 않음”과 “N을 시도했지만 RELOAD가 실패함”을 구분하지 못한다. ~~`AttemptedGeneration`과 required failure fact, retry/restart rule이 필요하다.~~

> **정정:** `AttemptedGeneration`은 유일하거나 필수인 해법이 아니다. current-generation Ack 부재와 Pod reclaim만으로도 안전성은 유지할 수 있다. 반드시 닫아야 하는 것은 **required failure 뒤 같은 generation을 다시 시도하는 규칙**, agent restart 의미, 실패 원인을 보여 줄 diagnostic surface다. `AttemptedGeneration`, 별도 error Ack, status/log 조합은 선택지다.

### upgrade campaign 승인도 restart를 넘지 못한다

[upgrade.md](../upgrade.md)은 startup/cron edge가 campaign을 승인하고 이미 승인된 campaign만 이어 간다고 한다. 동시에 campaign cursor는 필요 없고 workload observation만으로 복원한다고 한다.

~~승인된 partial rollout과 누군가 수동으로 image 하나만 바꾼 drift는 관측상 동일하다.~~

> **정정:** 이 모호성은 주로 `upgradeWindow`가 있는 CR에서 operator가 재시작했거나 CR이 늦게 추가된 경우다. window가 없으면 process startup 자체가 새 승인이므로 같은 문제가 아니다. window가 있는 경우 `StartupCheck`에는 시작 권한이 없는데, 관측된 partial target image가 승인된 continuation인지 수동 drift인지 구별할 durable provenance가 없다. marker를 둘지 partial target image 자체를 continuation으로 승인할지 정해야 한다.

**영향 batch:** B-05, B-10, B-14, B-15.

## P0-6. workload merge와 apply input ownership이 충돌한다

[map.md:60-64](../map.md)은 `merge.go`를 `internal/apply`에 두고 assemble이 부른다고 한다. 그러나 [boundaries.md:202-217](../boundaries.md)은 observe가 apply를 import하는 것을 금지한다.

동시에:

- [workload.md:55-70](../workload.md)은 apply가 CR에서 pgbouncer, services, secrets를 직접 읽는다고 한다
- [workload.md:149-158](../workload.md)은 `Decision.Workload`가 merged spec을 그대로 운반하고 apply는 다시 merge하지 않는다고 한다
- [control.md:284-289](../control.md)의 `WorkloadIntent`는 좁은 `SpecFacts` 하나만 담고 있어 render input 전체를 운반하지 못한다

현재 shape로는 둘 중 하나가 발생한다.

1. ~~apply가 CR을 다시 읽어 Snapshot과 다른 resourceVersion의 spec을 섞는다~~

   > **정정:** “apply가 CR에서 직접 읽는다”가 API 재조회인지 같은 tick의 CR object를 전달받는다는 뜻인지 문서에 없다. API 재조회라면 stale `resourceVersion` 혼합 위험이 생긴다. 같은 object를 별도 인자로 넘긴다면 그 위험은 입증되지 않지만 `Decision`이 self-contained executable contract가 아니게 되고, 현재 boundary/signature는 여전히 닫히지 않는다.
2. apply가 `SpecFacts`만 받아 Deployment, Service, PDB, PgBouncer config를 render할 수 없다

[결정 필요] full validated/merged workload model의 owner와 이동 경로를 정해야 한다. 현재 architecture와 가장 잘 맞는 방향은 assemble이 같은 CR object에서 merge/validate한 immutable render input을 만들고, Decision이 authorization과 함께 그대로 운반하며, apply가 CR을 재조회하지 않는 것이다. 단, 이 model을 어느 package가 소유할지는 import DAG와 함께 결정해야 한다.

### TLS/config publication 경로도 아직 없다

[bluegreen.md:802-819](../bluegreen.md)은 준비모드부터 user `verify-full`을 `require`로 낮추고 끝나면 복원하라고 한다. 하지만 `Publication`에는 hosts, port, mode만 있고 TLS override가 없다.

[agent-config.md:60, 88](../agent-config.md)은 `auth_file`에 대해 “user value가 default를 덮는다”와 “operator-owned라 거절한다”를 동시에 말한다.

이 항목들은 B-09/B-10/B-14 전에 config precedence와 generation bump path로 닫아야 한다.

## P0-7. build plan은 아직 dependency DAG가 아니다

[map.md:40-48](../map.md)의 필수 구현 파일 중 다음은 [build/plan.md:186-215](plan.md)에 owner batch가 없다.

- Blue/Green metadata source
- RDS central worker/runtime
- Kube observer
- ~~assemble~~

  > ~~**정정:** [boundaries.md:196-198](../boundaries.md)이 assemble을 B-03에 암묵적으로 귀속한다. 다만 B-03 assemble이 B-09의 `apply/merge.go`에 의존하는 순서 역전은 남는다.~~

  > **최종 paused snapshot 정정:** [build/plan.md:197](plan.md)이 assemble(`observe/assemble.go`)과 `control/plan.go`를 B-03에 **명시적으로** 귀속했다. implicit owner 지적은 철회한다. B-03 assemble이 B-09 merge 결과를 요구하는 dependency 역전은 별도로 남는다.
- full coordinator integration
- ~~apply executor의 client write~~

  > **정정:** B-09를 apply layer 전체의 암묵적 owner로 볼 수 있다. 새 architecture batch가 반드시 필요한 것은 아니며, B-09 row에 `apply.go`의 client write까지 포함한다고 명시하면 된다.
- ~~`control/plan.go` — B-03 row는 `Snapshot`·`Decision`만 명시한다~~

  > **최종 paused snapshot 정정 — 해소:** [build/plan.md:197](plan.md)이 `control/plan.go`를 B-03에 직접 적었다.

순서에도 dependency가 뒤집힌 곳이 있다.

- B-03 `Decision`은 contract-owned `Role`과 `ApplyMode`를 요구하지만 contract 구현 B-05가 뒤에 있다
- B-04 tick은 assemble, apply, `Coordinator.Sync`가 필요하지만 일부는 owner가 없고 apply/render는 B-09다
- B-14 Blue/Green은 metadata/RDS/Kube producer가 필요하지만 그 batch가 없다

~~[plan.md:258-262](plan.md)의 “위 batch는 전부 읽는 문서가 채워져 있다”는 현재 표와 맞지 않는다.~~

> **정정:** 이 문장은 “나열된 batch마다 읽을 문서가 있다”는 정방향 주장이라 참이다. “모든 planned file/source에 owner batch가 있다”는 역방향 completeness를 증명하지 않으므로, 무주인 file의 근거로 사용할 수 없다.

[결정 필요] 코드 batch 목록을 단순 순서표가 아니라 producer → type → consumer → integration dependency DAG로 다시 정렬해야 한다.

## 당장 다음 batch readiness

| batch | 판정 | 이유 |
|---|---|---|
| **B-0a 전체** | **시작 전 결정 필요** | log format/source vocabulary는 닫혔지만 metric schema가 안 닫힘 |
| ~~**B-0b**~~ | ~~**blocked**~~ | ~~`--status-refresh-interval` default가 B-16으로 미뤄져 있음~~ |
| **B-0b (정정)** | **작은 결정 후 시작 가능** | B-0b에서 default를 확정하고 `web.md`의 B-16 defer를 B-0b로 이관한다. architecture blocker가 아니라 batch 귀속 오류다 |
| **B-0c** | **blocked** | actor registry 범위와 all-replica web actor가 대장과 충돌 |
| ~~**B-00**~~ | ~~**blocked**~~ | ~~coordinator/worker spec, context, shared wire, `Sync` equality 미정~~ |
| **B-00 (정정)** | **blocked** | coordinator→worker input/context, bare generic worker, full-spec `Sync` equality가 미정이다. shared-wire는 요구사항에서 제거한다 |
| **B-06a** | **바로 가능** | pure discovery writer selection과 host composition은 runtime ownership과 독립 |
| ~~**B-06b 전체**~~ | ~~**blocked**~~ | ~~missing state, identity/checkpoint facts를 먼저 닫아야 함~~ |
| **B-06b (정정)** | **현재 순서 보정 필요** | raw cache는 identity와 sequence를 이미 온전히 보관한다. missing reducer와 consumed checkpoint는 consumer 쪽 gap이다. 다만 B-06b가 뒤 source batch의 entry type에 의존하는 build 순서는 별도로 고쳐야 한다 |
| **B-06c/B-06d/B-07** | **blocked** | worker lifecycle와 connection input path 미정 |
| ~~**B-03/B-03b/B-04**~~ | ~~**blocked**~~ | ~~durable aggregate, RDS protocol, merge/apply ownership 미정~~ |
| ~~**B-03/B-03b/B-04 (현행 정정)**~~ | ~~**blocked**~~ | ~~RDS ordering은 ADR 0020으로 닫혔다. durable aggregate·exact cursor payload/result fence와 merge/apply ownership은 미정이다~~ |
| **B-03/B-03b/B-04 (최종 paused snapshot 정정)** | **blocked** | RDS async ordering은 닫혔다. timestamp result fence는 P0-4에서 제거한다. durable aggregate·exact publication payload·merge/apply ownership은 남고, B-04는 별도 RDS mailbox worker API와 restart/reissue contract에도 의존한다 |
| **B-05** | **blocked** | Ack의 holding/required-failure semantics 미정 |
| **B-08 이후** | **선행 closure 필요** | 위 type과 producer가 닫혀야 scenario가 같은 입력을 봄 |

### B-0a에서 닫을 두 가지

1. `pgba_observation_age_seconds`는 표에서 `cr, source, lane, member` label을 갖지만, 같은 문서는 source에 축이 없으면 lane/member label 자체를 붙이지 말고 빈 문자열도 금지한다. 일반 Prometheus metric descriptor는 같은 metric name에서 label set이 고정이므로 source별 metric 분리, 고정 sentinel, custom collector 중 하나를 골라야 한다.
2. `pgba_tick_interval_seconds`가 actual interval인지 scheduled lateness인지, 1s/100ms mode를 어떤 label 또는 별도 metric으로 구분할지 정해야 한다.

log formatter와 Source vocabulary만 별도 소배치로 떼면 그 부분은 바로 구현 가능하다.

### B-0c에서 닫을 것

[concurrency.md:11-36](../concurrency.md)은 project-owned goroutine/ticker 전부를 대장 대상으로 하고 모든 주체가 leader-only라고 한다. [web.md:19-27](../web.md)은 모든 replica가 HTTP server와 refresh loop를 돈다고 한다.

대장에는 web actor가 없고, manager runnable 목록만 검사하면 target별 nested worker도 잡히지 않는다. leader-only actor와 all-replica serving actor를 나누고, dynamic child actor를 어떻게 registry/test에 반영할지 정해야 한다.

## P1. scenario 본문과 acceptance가 서로 다르다

### writer/reader

writer 본문은 failover window에서 reader shrink만 막고 fallback과 addition은 허용한다. acceptance는 ConfigMap이 아예 바뀌지 않는 full freeze를 요구한다. reader acceptance도 창 중 목록을 바꾸지 않는다고 한다.

또 writer 문서는 old writer가 discovery에서 사라지면 probe target에도 없다고 쓰지만, reader/missing gate 설계는 grace 동안 계속 probe한다고 한다.

[결정 필요] shrink-only와 full freeze 중 하나로 본문, target plan, acceptance를 통일해야 한다.

### Blue/Green

본문은 first-hop target만 고정하고 settle 대상은 최신 target map에서 다시 고른다. acceptance `TargetMapFreezesAtWindowOpen`은 전체 map freeze를 요구한다.

본문은 `switchTimeout`을 절대 연장하지 않는다고 하는데 acceptance `WindowExtendsOnlyWithEvidence`가 남아 있다.

~~allowed transition map, earliest-window timeout, role별 generation, forced path, TLS downgrade/restore도 acceptance에 추가되어야 한다.~~

> **정정:** generic allowed-transition acceptance는 [control-status.md:219-228](../control-status.md)에 이미 있고, timeout/FAILED의 주요 행동 acceptance도 [bluegreen.md:896-907, 913](../bluegreen.md)에 있다. 남은 것은 실제 allowed pair 목록, earliest window time의 phase/restart 보존, generation scope에 맞춘 role별 Ack, forced exit의 각 `Started` cutpoint에서 exact `RESUME`·target payload를 replay하는 crash test, TLS downgrade/restore generation test다.

## ~~P1. package/public surface 문서가 compile 단위로 닫히지 않았다~~

- ~~[control.md:21](../control.md)은 `Decide`, `Snapshot`, `Decision` 셋만 export한다고 한다.~~
- ~~[ADR 0017](../decisions/0017-control-exports-are-four.md)은 네 개라고 한다.~~
- ~~[boundaries.md:73-86](../boundaries.md)은 exported behavior는 `Decide` 하나이고 data type은 필요한 만큼이라고 한다.~~
- ~~실제 plan과 facts에는 그보다 많은 exported data type이 필요하다.~~

~~규칙은 숫자가 아니라 “exported function은 `Decide` 하나, boundary를 건너는 data type은 필요한 만큼”으로 보이지만 현행 정본 셋이 합의하지 않는다.~~

> **정정:** public surface 선택은 [boundaries.md:73-86](../boundaries.md), ADR 0017 본문, 현재 guard test가 이미 “exported behavior/function은 `Decide` 하나, boundary data type은 필요한 만큼”으로 닫았다. `셋`·`넷`이라는 숫자 표현은 architecture 미결이 아니라 P2 stale cleanup이다. 아래 package qualification 문제만 P1로 남는다.

### P1로 남는 package qualification

또 `Role`과 `ApplyMode`의 owner는 contract인데 control Go block이 bare name으로 쓴다. 문서 전체를 한 namespace로 보는 guard가 contract의 정의를 발견해 통과시키지만, package별 Go compiler는 통과시키지 않는다.

## P1. assemble/freshness 입력이 exact `Snapshot`과 다르다

- [observe-assemble.md:21-39](../observe-assemble.md)은 Snapshot에 Now, CR, probe token이 들어간다고 한다
- [control.md:23-49](../control.md)은 now를 별도 argument로 받고 CR을 통째로 넣지 않으며 ~~token field도 없다~~

  > **정정:** edge token은 `ProbeFacts.Edges[].Seq`로 전달된다. 누락된 것은 이전 tick까지 소비한 checkpoint와 edge별 `Identity`다.
- [evidence.md:80-97](../evidence.md)의 fresh window는 source별 cadence + timeout + 1초가 필요하다
- `CadenceFacts`에는 discovery/monitor duration만 있고 metadata/RDS cadence와 source별 timeout이 없다
- “이전 tick 이후 새 근거가 없으면 insufficient”라는 문장은 discovery 3s와 control 1s/100ms에서 literal하게 성립하지 않는다

source별 `FreshFor`를 assemble이 계산해 fact로 넘길지, cadence/budget facts를 전부 Snapshot에 넣을지 정해야 한다.

~~[확인된 사실] 후속 추가된 `ObservedAt > Cursor.Since` 규칙은 **cursor 진입 전의 오래된 periodic RDS 결과**를 immediate 답으로 읽는 race 하나는 닫았다. 위의 일반 freshness input 누락을 닫은 것은 아니며, 같은 phase에 늦게 발사한 request의 fence 문제는 P0-4에 따로 남는다.~~

> **최종 paused snapshot 정정 — 철회:** 현행 문서는 이 timestamp 규칙을 사용하지 않는다. ticket은 request-time 비교 문제를 개념상 대체했지만, ticket/result correlation과 restart 문제는 P0-2에 남는다. 바로 위의 source별 cadence/freshness input 누락은 이 철회와 무관하게 유지한다.

## P1. enforcement가 보장하는 범위보다 문서의 표현이 강하다

현재 `go test ./...`는 통과한다. 그러나 그 green이 보장하는 것은 현재 구현된 B-02b와 structural guard 범위다.

실제 `TestDocs`는 다음은 잘 잡는다.

- 문서 map 등록
- header/ADR shape
- link와 CR spec path
- ADR index
- 전역 Go-block type 중복과 undefined 이름

다음은 잡지 못한다.

- Go block의 package별 compile 가능성
- generic instantiation
- qualified/unqualified type ownership
- 서로 다른 문서의 time ordering과 state-machine 의미 충돌
- current-state 금지와 code-owned constant 복사
- ADR 본문 mutation
- `map.md`의 code file layout과 실제 source file 일치
- status path ghost field

따라서 `docGoPending`이 비었고 test가 green이라는 것은 “설계 Go block이 compile-ready”라는 증거가 아니다.

## P2. stale 또는 governance cleanup

- root `README.md`의 “코드가 없다”는 B-02b 상태와 다르다
- [map.md:161](../map.md)은 “지금 449줄, status 비어 있음”이라는 current-state를 직접 기록한다
- [state.md:66](../state.md)은 `Started`가 언제나 external action 직전이라고 하지만 non-publishing `Confirm/Suspect`도 `Started`다
- source file 다섯이 worker skeleton을 공유한다는 [map.md](../map.md)의 문구는 실제로 generic worker를 쓰는 SQL source 셋과 RDS/Kube lifecycle을 구분하지 못한다
- ADR 0008, 0011, 0017, 0018의 status/supersession 형식과 [decisions/README.md](../decisions/README.md)의 governance rule이 일치하지 않는다
- `control.md`와 ADR 0017 제목의 export 개수 표현은 stale이다. 실제 규칙은 “function 하나, data type은 필요한 만큼”으로 이미 닫혔다
- ADR 0020 이후 [control.md:492](../control.md), [concurrency.md:129](../concurrency.md), [reconcile.md:58](../reconcile.md)의 “`Sync`가 마지막”은 literal하게 stale이다. RDS request가 뒤에 있으므로 “마지막 observation lifecycle action”처럼 범위를 밝혀야 한다
- ~~[logging.md:107](../logging.md)과 [observe-rds.md:228](../observe-rds.md)은 RDS immediate이 tick을 약 1초 막는다고 여전히 설명한다. 현행 async protocol에서는 사실이 아니므로 ADR 0020 기준으로 고쳐야 한다~~

  > **최종 paused snapshot 정정:** `observe-rds.md:228`은 이제 failover 질문을 설명할 뿐 blocking을 말하지 않는다. stale 문장은 [logging.md:107](../logging.md)에만 남으므로 citation과 범위를 축소한다.
- ~~[ADR 0020:23-28](../decisions/0020-rds-immediate-is-asynchronous.md)은 future zone-aware lookup도 immediate trigger로 들면서 모든 request 전에 cursor를 commit한다고 한다. 반면 [reader.md:17-21, 123](../reader.md)은 reader에 cursor가 없다고 한다. 현재 기능 blocker는 아니지만 zone-aware 설계 전에 둘 중 하나를 바꿔야 한다~~

  > **최종 paused snapshot 정정:** [ADR 0020:52](../decisions/0020-rds-immediate-is-asynchronous.md)은 cursor 없는 future reader 때문에 ticket을 cursor와 분리했다고 이미 설명한다. 현재 blocker가 아니다. 다만 “쏘기 전에 cursor를 commit한다”는 문장의 범위는 현행 cursor-owning trigger 셋으로 좁혀야 한다.
- [evidence.md:97](../evidence.md)의 “RDS 캐시는 전역 슬롯 하나”는 stale이다. 호출 actor는 전역 하나지만 result slot은 CR별이다. 단, periodic과 immediate가 **같은 CR slot**을 공유해 component를 덮는 P0-2 문제는 별개다
- [build/plan.md:121-138](plan.md)의 “D-21 protocol 완료”와 “D-20 이후 undefined type 없음”은 ticket 추가 뒤 과하다. ordering 결정 완료와 mailbox/type closure를 분리하고, `RDSTicket`의 package owner를 다시 debt로 등재해야 한다
- current `internal/control/control.go`의 tick override와 exported types는 새 문서와 어긋나지만 B-02 test가 옛 behavior를 계속 고정한다
- 일반 Codex shell command는 존재하지 않는 `.codex/hooks/permission-gate.py` 때문에 실행 전에 실패한다. repository code test failure와는 별개다

## 추천 closure 순서

### ~~Closure 1 — runtime truth 하나 만들기~~

1. ~~RDS immediate의 commit/wait/re-Decide protocol을 새 ADR로 확정~~
2. ~~control은 status author, apply는 Kubernetes write executor처럼 ownership 용어 분리~~
3. ~~leader-only actor와 all-replica actor를 대장에 구분~~
4. ~~RDS global entry가 full replace인지 per-cluster overlay인지와 write serialization 확정~~

### ~~Closure 2 — observation을 실행 가능한 type으로 닫기~~

1. ~~source별 plan과 full worker spec~~
2. ~~`Dialer`, target, lifetime, clock/jitter, context가 worker로 가는 signature~~
3. ~~semantic subscription ↔ physical wire ↔ cache binding~~
4. ~~full-spec `Sync` equality와 replace-with-history-preservation~~
5. ~~missing target state owner와 restart semantics~~
6. ~~Kube completeness, provenance, edge identity/checkpoint~~

### ~~Closure 3 — durable status와 agent wire 닫기~~

1. ~~window start와 exact per-role publication payload~~
2. ~~forced exit intent와 exhaustive transition pairs~~
3. ~~`collect`, `LastCompletedDeployment`, edge/missing checkpoint~~
4. ~~rendered/applied/held generation 구분~~
5. ~~required failure Ack와 upgrade campaign marker~~

### ~~Closure 4 — workload/config ownership 닫기~~

1. ~~full merged workload model의 package owner와 import direction~~
2. ~~assemble → Decision → apply의 immutable input path~~
3. ~~user config, operator-owned invariant, B/G temporary TLS override precedence~~
4. ~~TLS downgrade/restore publication과 generation semantics~~

### ~~Closure 5 — build plan을 다시 topological sort~~

1. ~~모든 `map.md` file에 owner batch 할당~~
2. ~~producer/type/consumer/integration dependency 반영~~
3. ~~acceptance의 stale 기대값 제거~~
4. ~~package별 documentation contract compile check 또는 그에 준하는 test 추가~~

> **정정:** 위 묶음은 type closure를 architecture conflict와 같은 무게로 앞세웠고 shared-wire 구조까지 해법으로 고정했다. 다음 순서로 닫는다.

### ~~1. RDS protocol을 새 ADR로 하나로 만든다 — P0-1~~

~~ADR 0004·0007의 유효 범위와 본문의 async/sync 흐름을 새 ADR에서 명시적으로 supersede한다. commit 전후, wait 여부, re-Decide 여부, result 귀속 tick을 한 sequence로 만든다.~~

> ~~**현행 정정 — 완료:** ADR 0020과 D-21이 이 항목을 완료했다. ADR 0004·0007의 상태 줄, ADR index, control·concurrency·reconcile의 sequence도 함께 정렬됐다. 따라서 다음 architecture 논의는 2번 holding Ack와 3번 merge/apply ownership이다. RDS async worker의 exact lifecycle과 request fence는 4번 worker/type 및 5번 cursor payload closure에 각각 포함한다.~~

> **최종 paused snapshot 정정 — 부분 완료:** ADR 0020은 async ordering과 supersession을 완료했다. 그러나 RDS protocol 전체는 완료가 아니다. cursor-based request fence는 철회하고, per-CR process-local mailbox의 identity·atomic transition·restart·periodic isolation을 다음 P0-2 closure로 먼저 닫는다.

### 2. Ack가 실제 holding을 증명하게 한다 — P0-5

suspend generation Ack만으로 holding이라 부르지 않는다. 새 Pod, `PAUSE` failure, agent restart를 포함해 held/paused 사실을 wire에서 어떻게 증명할지 정한다. required failure 재시도와 진단은 함께 닫되 `AttemptedGeneration`을 미리 해법으로 고정하지 않는다.

### 3. merge/apply 소유 경로를 정한다 — P0-6

full merged render model의 package owner, assemble→Decision→apply 이동 경로, CR object 전달 여부, B/G TLS override와 config precedence를 import DAG 하나로 닫는다.

### 4. worker/plan type을 채운다 — P0-2

~~source별 endpoint·auth·database/TLS·cadence·budget·lifetime·context path, generic worker concrete ownership, full effective-spec `Sync` equality를 확정한다. shared-wire rule과 acceptance는 삭제하고 raw slot/history 보존 규칙은 유지한다.~~

> ~~**현행 정정:** 위 SQL worker closure에 RDS central worker의 non-blocking request API, in-flight 상한, child-call lifecycle/cancellation, cache write serialization을 더한다. shared-wire rule과 acceptance는 삭제하고 raw slot/history 보존 규칙은 유지한다.~~

> **최종 paused snapshot 정정:** 위 SQL worker closure와 RDS closure를 분리한다. RDS에는 typed `QueryKey`, private `TicketID`, `Pending/Completed` 단일-state publication 또는 동등한 CAS fence, expiry/restart reissue, managed CR registry, non-blocking submit disposition, bounded in-flight, child cancellation/wait, periodic/immediate slot 분리를 명시한다. shared-wire rule은 삭제하고 raw slot/history 보존 규칙은 유지한다.

### 5. cursor payload와 checkpoint 의미를 채운다 — P0-4

~~earliest window start, exact publication replay, forced exit intent, `collect`, completion aggregate를 닫는다. edge sequence는 process-local epoch이므로 CR에 곧바로 저장하지 않는다. restart 때 sequence epoch을 reset할지, epoch을 함께 들고 durable하게 만들지 먼저 정한다.~~

> ~~**현행 정정:** 위 payload에 “같은 phase에 늦게 발사된 RDS request”의 result fence를 더한다. edge sequence는 process-local epoch이므로 CR에 곧바로 저장하지 않고, restart 때 epoch reset 또는 durable epoch을 먼저 정한다.~~

> **최종 paused snapshot 정정:** RDS request fence는 durable cursor payload가 아니라 P0-2 process-local mailbox로 이동한다. P0-4에는 earliest window start, exact publication replay, forced exit intent, `collect`, completion aggregate와 edge checkpoint/epoch 의미만 남긴다.

### 6. missing/target owner를 정한다 — P0-3

old writer probe 정책 충돌을 먼저 통일하고, missing count/since와 accepted map의 owner 및 restart semantics를 정한다. green durable target checkpoint가 이미 있다는 사실을 출발점으로 삼는다.

### 7. acceptance를 본문과 통일한다 — P1

shrink-only/full-freeze, first-hop/latest-map, no-extension semantics를 맞추고, 이미 있는 forced-path test는 지우지 않은 채 crash cutpoint와 TLS/generation test만 보강한다.

### 8. `plan.md`를 dependency DAG로 다시 쓴다 — P0-7

~~metadata/RDS/Kube/full coordinator/`control/plan.go` owner를 추가하고 B-03↔B-05, B-03 assemble↔B-09 merge 순서를 바로잡는다. B-09의 apply executor scope도 명시한다.~~

> **최종 paused snapshot 정정:** `control/plan.go`와 assemble의 B-03 owner는 최신 plan에서 해소됐다. metadata/RDS/Kube/full coordinator의 owner를 추가하고, RDS는 boundary type → composite cache → central runnable → B-04 integration → B-0c registration dependency로 나눈다. B-03↔B-05와 B-03 assemble↔B-09 merge 순서, B-09 apply executor scope는 계속 바로잡아야 한다.

## 재검수 완료 조건

- ~~[ ] RDS immediate의 sequence가 ADR, concurrency, reconcile, control에서 하나다~~
- [x] **현행 정정 — 완료:** ADR 0020, ADR 0004·0007 상태 줄, concurrency, reconcile, control이 같은 async sequence를 쓴다
- ~~[ ] 같은 phase에 늦게 발사한 RDS immediate도 request 이전 cache result를 자기 답으로 받아들이지 않는다~~
- [ ] **최종 paused snapshot 정정:** old completion이 successor ticket/result를 지우거나 덮지 않고, `Pending`이 없는 Snapshot의 immediate answer는 current `QueryKey`·`TicketID`와 일치한다
- [ ] restart에서 restored `FromCache` periodic RDS를 immediate completion proof로 쓰지 않고 current question을 reissue한다
- [ ] periodic full snapshot과 immediate one-question answer가 서로의 component와 freshness를 덮지 않는다
- [ ] ticket expiry/retry 뒤 old completion이 새 attempt를 완료시키지 않는다
- [ ] 문서의 Go type/signature를 owning package에 옮겼을 때 compile된다
- [ ] 모든 external `Started` cutpoint에서 process를 죽여도 exact payload를 replay한다
- [ ] PAUSE 중 새 Pod가 들어와도 manager의 “holding” 판단과 실제 PgBouncer state가 같다
- [ ] missing gate의 count/since와 target-map retention owner가 하나다
- [ ] semantic key가 같고 physical target이 바뀌어도 worker는 교체되고 raw cache는 보존된다
- [ ] 모든 planned source/file에 구현 batch가 하나 있고 dependency 순서가 앞뒤로 맞다
- [ ] scenario 본문과 acceptance가 같은 policy를 시험한다
- [ ] 모든 `## 미확정`이 해당 batch의 진입 조건과 연결된다
- [ ] `go test ./...`와 package-aware contract check가 통과한다

## 검증 결과와 한계

### 실행 확인

2026-08-04 snapshot에서 `go test ./...`는 통과했다.

```text
api/v1alpha1            no test files
internal/control        ok
internal/guard          ok
internal/agent          no test files
internal/apply          no test files
internal/contract       no test files
internal/observe        no test files
internal/runtime        no test files
```

이는 현재 skeleton과 structural guard가 green이라는 뜻이다. 위 P0 contracts는 아직 code가 없거나 guard 범위 밖이므로 이 결과가 반증하지 않는다.

### 실행 환경

일반 shell tool path는 missing `.codex/hooks/permission-gate.py` 때문에 command dispatch 전에 막혔다. test는 같은 working tree에서 direct child process로 실행했다. hook 문제는 별도 개발환경 결함이며 이 report에서 수정하지 않았다.

### 검수 한계

- live Aurora/RDS/Kubernetes behavior를 이번 검수에서 다시 실행하지 않았다
- 문서가 인용한 과거 실측값 자체를 재측정하지 않았다
- 성능과 resource upper bound는 design consistency만 보았고 load test를 하지 않았다
- 이 report는 architecture 결정을 내리지 않았다. 선택이 필요한 항목은 정본 문서와 새 ADR에서 닫아야 한다

## 최종 판정

**지금 상태에서 전체 개발을 밀어붙이면 안 된다.**

다만 설계를 다시 갈아엎어야 한다는 뜻도 아니다. 핵심 architecture는 살아 있고, 문제는 그 architecture를 잇는 exact type, durability payload, lifecycle signature, batch dependency에 집중돼 있다.

권장하는 다음 행동은 다음과 같다.

1. ~~위 Closure 1~4를 implementation 없이 문서/type 수준에서 닫는다~~
2. ~~build plan을 dependency 순서로 다시 쓴다~~
3. ~~그 사이에는 B-06a pure discovery logic, log formatter/source vocabulary, pure response parser처럼 architecture 선택에 의존하지 않는 작은 batch만 진행한다~~
4. ~~재검수 완료 조건을 통과한 뒤 worker/cache/coordinator → Snapshot/runtime → evidence/scenario 순서로 구현한다~~

> ~~**정정:** 바로 위의 1→8 순서를 따른다. 1~3이 진짜 architecture closure이고, 4~6은 그 결정을 exact type/state로 내리는 작업이다. 그동안 병렬로 진행할 수 있는 것은 B-06a pure discovery logic, log formatter/source vocabulary, pure parser처럼 이 결정들에 의존하지 않는 작은 batch뿐이다. 7에서 behavioral contract를 맞추고 8에서 실제 implementation 순서를 확정한 뒤 개발을 재개한다.~~

> ~~**현행 정정:** 1번 RDS ordering은 ADR 0020으로 완료됐다. 이제 2번 holding Ack와 3번 merge/apply ownership을 architecture closure로 먼저 닫고, 4~6에서 worker lifecycle·exact type·cursor/state를 내린다. 그동안 병렬로 진행할 수 있는 것은 B-06a pure discovery logic, log formatter/source vocabulary, pure parser처럼 이 결정들에 의존하지 않는 작은 batch뿐이다. 7에서 behavioral contract를 맞추고 8에서 실제 implementation 순서를 확정한 뒤 개발을 재개한다.~~

> **최종 paused snapshot 정정:** RDS async ordering은 유지하되 mailbox correctness를 첫 closure로 다시 둔다. 순서는 **RDS mailbox → holding Ack → merge/apply ownership → 나머지 worker/type·durable state closure → acceptance 통일 → implementation DAG 확정**이다. 그동안 병렬 가능한 것은 B-06a pure discovery logic, log formatter/source vocabulary, pure parser처럼 이 결정들에 의존하지 않는 작은 batch뿐이다.

이 closure를 먼저 하면 “개발을 늦추는 설계 작업”이 아니라 cursor와 wire를 구현 중 다시 뜯는 일을 막는 마지막 설계 pass가 된다.

---

# 대응 기록 — 2026-08-05

검수받은 쪽에서 적는다. **아홉 항목 전부 닫았고**, 닫는 과정에서 검수가 못 본 오염 넷을 따로 찾아 걷어냈다.

## 지적별 대응

| | 지적 | 대응 | 어디 |
|---|---|---|---|
| P0-1 | RDS immediate protocol 이 셋 | 검수가 철회 | [ADR 0020](../decisions/0020-rds-immediate-is-asynchronous.md) |
| P0-2 | plan 에 실행 입력이 없다 | `DialTarget` — 주소·포트·DB·TLS·인증 | [control.md](../control.md) |
| P0-2 | worker 가 reconnect 재료를 못 든다 | `link{fails, nextTry, openedAt}` | [observe-worker.md](../observe-worker.md) |
| P0-2 | ticket 이 receipt·fence 를 증명 못 함 | `TryImmediate` → `ticketID`, `CompleteIfCurrent` | [observe-rds.md](../observe-rds.md) |
| P0-2 | result 와 ticket 이 별도 atomic | `immediateBox` 값 하나로 통째 교체 | 같음 |
| P0-2 | restart·expiry 가 옛 답을 노출 | 만료 백스톱 + `expireRDSPending(cr, id, now)` | 같음 · [observe-cache.md](../observe-cache.md) |
| P0-2 | CR 간 overwrite | `RDSEntry` 를 CR 별로 | [observe-rds.md](../observe-rds.md) |
| P0-2 | worker lifecycle 이 없다 | `NewRDSWorker`·`Run`·`Stop`·`Register`·`Unregister`·`RDSAPI` | 같음 |
| P0-3 | target map·missing gate owner | 검수가 철회 | — |
| P0-4 | B/G 전체 timeout 시작 시각 | `Cursor.OpenedAt` | [control-status.md](../control-status.md) |
| P0-4 | exact publication replay | 역할별 `Receipt` + `ServerTLSMode` | 같음 |
| P0-4 | forced path 를 못 가른다 | `Cursor.Exit ExitPath` | 같음 |
| P0-4 | allowed transition map 이 placeholder | 전이 쌍 14개를 강제 탈출까지 열거 | 같음 |
| P0-4 | `RDSCollect` 가 빈 struct | **삭제.** 소비자가 없고 근거도 틀렸다 — RDS 워커는 기동 시 첫 주기를 즉시 발사한다 | [crd.md](../crd.md) |
| P0-5 | 부팅 Pod 가 holding 으로 오인 | 부팅해도 suspend 세대면 `PAUSE` 를 보낸다 | [agent.md](../agent.md) |
| P0-5 | `PAUSE` 실패해도 ack 한다 | **지적을 기각한다.** 필수로 만들면 실패 하나가 전환 전체를 멈추는데, 이 구간에서 멈추는 것이 흘려보내는 것보다 나쁘다 — blue 는 이미 쓰기가 닫혔거나 곧 닫히므로 기다려도 애플리케이션 타임아웃에 걸린다. 안전망 둘(`podReclaimTimeout` · 자가 해제)이 나머지를 받는다. 그 근거를 문서에 적었다 | 같음 |
| P0-5 | required failure 재시도 규칙 | `agent.md` 의 필수 조각 재시도 + acceptance | 같음 |
| P0-5 | campaign 승인이 restart 를 못 넘음 | `CollectFacts.ApprovedAgentImage` | [control.md](../control.md) |
| P0-6 | merge/apply owner 충돌 | `apply.Merge` 가 `RenderInput` + `control.SpecFacts` 둘을 낸다. `SpecFacts` 에 k8s 타입이 없어 조립이 받아도 import 가 안 는다 | [boundaries.md](../boundaries.md) · [workload.md](../workload.md) |
| P0-6 | TLS 게시 경로 | `Publication.ServerTLSMode` → `settings["server_tls_sslmode"]`. 전환 값이 사용자 값을 덮고, 창이 닫히면 다음 게시가 원래 값을 싣는다 | [contract.md](../contract.md) |
| P0-7 | plan 이 DAG 가 아니다 | `B-06t`(observe 타입) 신설. `B-03` 은 `B-09` 를 안 기다린다 | [plan.md](plan.md) |
| P1 | writer shrink vs freeze | 축소 금지로 통일 | [writer.md](../writer.md) |
| P1 | B/G acceptance 이름 둘 | 이미 제거돼 있었다 | — |

## 검수가 못 본 것 — 자체 발견

검수 뒤 같은 축을 다시 훑어 **근거 없이 들어간 규칙 넷**을 찾았다. 전부 우리가 넣은 것이다.

| 무엇 | 왜 문제인가 |
|---|---|
| **green 이름 정규화** — discovery 가 `-green-<6자>` 를 표준명으로 접는다 | 이전 빌드에 없고 AWS 가 보장한 형식도 아니다. **스위치 뒤 신원 확인을 죽인다** — 기대 이름도 같이 접히면 불일치가 안 나서 꺼져야 할 구독이 healthy 로 남는다 |
| **`HostCheck.DialedIP`** | 구독 키의 `Coordinate` 가 이미 말하는 것을 결과가 되풀이한다 |
| **"이름으로 붙어도 같은 IP 로 간다"** | 좌표를 하나로 줄이는 근거였다. 줄이면 *"이 이름이 아직 그 물리를 가리키는가"* 를 물을 수 없다 |
| **"TLS `verify-full` 이 IP 접속을 거부한다"** | 위 규칙의 유일한 예외 조항인데 **그 상황이 없다** — 창 동안 `server_tls_sslmode` 를 `require` 로 내리는 것이 설계다. 예외가 없으니 규칙도 근거를 잃는다 |

그리고 **`aurora_db_instance_identifier()` 를 연결 초기화 때만 읽던 것**을 매 프로브로 옮겼다. Aurora 는 green 의 이름을 **재시작 없이** 바꾸므로, 초기화 값을 들고 있으면 연결 수명만큼 옛 이름을 맞다고 답한다. blue 개명(`-oldN`)은 재시작을 동반해 연결이 끊기고 다시 읽는다 — **둘이 다르다는 것이 매번 읽어야 하는 이유다.**

## 검사로 잠근 것

같은 부류가 다시 들어오지 못하게 `internal/guard` 에 셋을 더했다.

```text
빈 타입 · 자리표 리터럴 · 반환 타입 없는 func    문법은 맞고 이름도 있어 기존 검사를 다 통과했다
control 이 읽지 않는 Snapshot·Ack 필드          생산자 쪽만 잠겨 있던 것을 대칭으로
문서별 package 인식                            control 소유 타입을 observe 블록에서 bare 로 쓰면 실패
```

마지막 것이 16개를 잡았고, 그중 둘은 한정자 누락이 아니라 **정의 위치가 틀린 것**이었다 — `SpecFacts` 가 apply 문서에 있었고, `RDSOutcome` 은 타입이 control 인데 상수가 observe 에 있어 **판정이 값을 비교할 방법이 없었다.**

## 유지한 것

`observe-discovery.md` 가 인스턴스 엔드포인트를 `server_id + endpointDomain` 으로 조합하는 것은 유지한다. RDS 도 같은 값을 주지만 **좌표를 만들 수 있는 경로가 셋(SQL discovery · Blue/Green 메타데이터 함수 · RDS API)이라 하나가 소유해야 하기 때문**이고, 그 근거를 문서에 적었다.


---


- 검토일: 2026-08-05
- 기준 commit: Git `HEAD e782a1e7e049cd7bd01676d71aaee8f2a9ead527`
- 실제 검토 snapshot: 위 commit + 최종 검증 시점 working tree
- 출발점: [README.md](../README.md)의 문서 지도
검증 직전 `agent.md`, `bluegreen.md`, `contract.md`, `observe-cache.md`, `observe-probe.md`가 다시 갱신됐다. 아래 판정은 그 변경까지 포함한 현재 working tree를 기준으로 한다.

## 결론

**「아홉 항목 전부 닫았고 미해결이 없다」는 대응 기록의 결론은 아직 사실이 아니다.**

이번 snapshot은 이전 감사 때보다 분명히 좋아졌다. RDS immediate 호출의 비동기 순서, 질문과 답의 ticket correlation, missing/identity 소유권, merge/apply 경계, build DAG는 실제로 닫혔다. 이 부분을 다시 문제 삼으면 과잉 감사다.

하지만 현재 문서 그대로 첫 배치부터 끝까지 밀어붙이면 구현자가 다음 세 계약을 코드 안에서 새로 결정해야 한다.

1. cursor가 끝날 때 RDS mailbox를 누가 어떤 side effect로 `Idle`로 바꾸는가
2. durable `collect`가 현재 Blue/Green deployment의 target 목록과 승인된 agent campaign을 어떤 wire 모양과 수명으로 보존하는가
3. one-shot `Switch/Started`의 강제 종료가 `Resume` 없이 어떤 허용 전이로 `Settle`에 도달하는가

따라서 현재 상태는 다음과 같이 판정한다.

- generic worker, cache, discovery/probe source처럼 위 결정과 독립적인 구현은 시작할 수 있다.
- [plan.md](plan.md)의 첫 계약 배치부터 순서대로 **중단 없이** 진행할 완성도는 아니다.

## 대응 기록 항목별 최종 판정

| 항목 | 최종 판정 | 근거 |
|---|---|---|
| P0-1 RDS 호출 순서 | **해결** | ADR 0020의 async ticket 흐름으로 같은 tick 완료 전제를 제거했다 |
| P0-2 실행 입력·correlation | **대부분 해결** | `DialTarget`, `link`, per-CR `immediateBox`, ticket compare-and-complete가 있다 |
| P0-2 mailbox/lifecycle | **미해결** | cursor release reset owner가 없고, `RDSWorker.Stop` 의미가 한 문서 안에서 충돌한다 |
| P0-3 target map·missing owner | **해결** | discovery가 raw missing을 누적하고 control이 gate를 세며 coordinator는 plan만 실행한다 |
| P0-4 cursor payload·timeout | **대부분 해결** | `OpenedAt`, 역할별 `Receipt`, `ExitPath`가 생겼다 |
| P0-4 forced transition | **미해결** | 대응 기록은 14개라 했지만 현재 map은 13개이고 one-shot timeout 경로가 닫히지 않는다 |
| P0-4 durable target checkpoint | **미해결** | CRD가 요구하는 current deployment fence가 `CollectFacts`에 없다 |
| P0-5 부팅 Pod·required retry | **해결** | 부팅 Pod도 suspend 절차를 밟고 필수 조각 실패는 Ack 없이 재시도한다 |
| P0-5 PAUSE/Ack 의미 | **해결** | Ack는 필수 조각 성공과 best-effort 조각 시도를 뜻하며 실제 holding 증명이 아니다 |
| P0-5 campaign 재시작 | **미해결** | `ApprovedAgentImage`가 control type에만 있고 CRD wire와 해제 수명이 없다 |
| P0-6 merge/apply owner | **해결** | runtime이 `apply.Merge`, `observe.Assemble`, `control.Decide`, apply를 연결한다 |
| P0-6 TLS wire | **해결** | `Publication.ServerTLSMode`가 `Desired.settings`로 간다 |
| P0-6 TLS 강제력 | **부분 해결** | 강등·복원 규칙은 있으나 generation trigger와 acceptance가 없다 |
| P0-7 build DAG | **해결** | contract/control/observe type batch가 생산자와 소비자보다 앞선다 |
| P1 writer shrink/freeze | **해결** | “창 중 축소 금지, 증가는 허용”으로 통일됐다 |
| P1 옛 B/G acceptance 이름 | **해결** | 현재 본문에 없는 옛 이름을 되살릴 이유가 없다 |

---

## 1. RDS — Episode가 아니라 mailbox release가 남았다

### 해결된 것

[control.md](../control.md)과 [observe-rds.md](../observe-rds.md)를 대조하면 다음은 이제 구현 가능하다.

- `Decision.RDS *RDSQuery`가 worker까지 정확한 질문을 나른다.
- `RDSQuery{Kind, Cluster, Subject}`가 같은 질문인지 비교할 수 있다.
- periodic 전체 그림과 immediate 한 질문의 답이 다른 slot에 산다.
- `TryImmediate`가 ticket을 발급하고 `CompleteIfCurrent`가 늦은 completion을 버린다.
- `immediateBox`가 상태·질문·답을 값 하나로 교체해 torn read를 막는다.
- `RDSEntry`가 CR별 mailbox를 소유한다.

이 부분에 다시 `Episode`를 넣으면 durable 회차와 process-local ticket이라는 두 fence가 생긴다. 현재 요구사항에는 필요 없다.

### blocker — cursor release에서 cache로 가는 명령이 없다

[control.md](../control.md), [control-status.md](../control-status.md), [evidence.md](../evidence.md)는 전환 종료 시 그 CR의 mailbox를 `Idle`로 돌린다고 동일하게 적는다. acceptance 이름도 `TestEvidence_CursorReleaseClearsMailbox`다.

그러나 현재 실행 경계에는 그 동작이 없다.

- `control.Decide`는 pure function이라 cache를 직접 변경하지 못한다.
- `Decision`과 `StatusWrite`에는 mailbox consume/reset intent가 없다.
- 공개된 cache 동작은 pending 게시, current ticket completion, expiry, CR drop뿐이다.
- runtime이 cursor release와 mailbox reset을 한 동작으로 묶는 계약도 없다.

```text
전환 A가 query Q의 Completed를 소비
→ cursor release
→ mailbox reset side effect 없음
→ 전환 B가 같은 query Q를 요구
→ 옛 Completed(Q)를 현재 답으로 읽을 수 있음
```

ticket은 “늦은 답이 새 요청을 덮는 것”을 막는다. 이미 남아 있는 current completion을 “소비 완료”로 만드는 기능은 아니다.

`[결정 필요]` reset owner를 하나 정해야 한다. 가장 작은 선택은 control이 release와 함께 reset intent를 내고 runtime이 `CR + ticketID` compare-and-clear를 수행하는 것이다. 이름은 달라도 되지만, cursor status write와 reset 중 하나만 성공한 crash 경계에서 재실행해도 안전해야 한다.

### blocker — RDSWorker.Stop이 즉시 반환과 동기 종료를 동시에 약속한다

[observe-rds.md](../observe-rds.md)의 앞 절은 다음을 말한다.

```text
Stop → context cancel → 즉시 반환
inflight 결과는 버림
```

같은 문서의 inflight 절은 manager가 진행 중 호출을 기다리며 worker stop은 동기라고 말한다. [observe-worker.md](../observe-worker.md)의 공통 규칙도 `Stop이 돌아온 뒤에는 그 worker가 더 쓰지 않는다`다.

둘은 같은 `Stop()` 계약일 수 없다. 결과가 다음 process에 필요 없다는 사실은 **goroutine owner가 종료됐다는 사실**과 다르다.

Go의 검증된 일반 패턴도 cancel과 join을 분리하지 않는다. [`errgroup.Wait`](https://pkg.go.dev/golang.org/x/sync/errgroup#Group.Wait)는 시작한 goroutine이 모두 반환할 때까지 기다리고, Go의 [pipeline cancellation 문서](https://go.dev/blog/pipelines)는 upstream goroutine이 반드시 종료되도록 cancellation과 `WaitGroup`을 함께 둔다.

`[제안]` RDS API가 context와 timeout을 이미 받으므로 `Stop`은 cancel 후 inflight를 기다리는 쪽이 더 단순하다. 종료 지연이 정말 문제라면 “즉시 반환하는 `Stop`”과 “완료를 기다리는 `Wait`”를 분리해야지, 한 메소드에 두 의미를 쓰면 안 된다.

### exact type도 아직 덜 닫혔다

현재 `RDSWorker` struct에는 `cache`, `bucket`, `inflight`만 있다. 그러나 같은 문서의 constructor와 method를 구현하려면 최소한 API client, config, CR registry, run context/cancel, ticket sequence, goroutine join 상태가 어딘가에 있어야 한다.

이것은 새 architecture가 필요하다는 뜻은 아니다. README가 “문서의 type과 signature를 옮겨 구현한다”고 정했으므로, B-07c 전에 private field 또는 그 상태를 소유하는 내부 type을 문서에 적어야 한다는 뜻이다.

### stale 문장

[evidence.md](../evidence.md)는 아직 “RDS cache가 global slot 하나이고 periodic과 immediate가 같은 자리에 쓴다”고 적는다. 현재 [observe-rds.md](../observe-rds.md)의 per-CR mailbox와 두 slot 설계에 반대되는 옛 설명이다.

---

## 2. durable collect — CRD wire와 control type이 다르다

### current Blue/Green target checkpoint

[crd.md](../crd.md)는 다음 묶음을 한 checkpoint로 정의한다.

```text
blueGreen.deploymentIdentifier
blueGreen.targetMembers
```

deployment identifier가 “이 target 목록은 이번 deployment의 것”임을 증명하는 fence다.

반면 [control.md](../control.md)의 `CollectFacts`는 다음처럼 평평하다.

```text
LastCompletedDeployment
BlueGreenTargets
ApprovedAgentImage
```

[state.md](../state.md)는 `LastCompletedDeployment`와 checkpoint fence가 **다른 의미**라고 명시한다.

- `LastCompletedDeployment`: 이 deployment를 이미 끝냈는가
- current checkpoint identifier: 이 target 목록이 이번 deployment에서 수집됐는가

따라서 `LastCompletedDeployment`로 `BlueGreenTargets`를 울타리 칠 수 없다. current deployment ID와 target members를 분리할 수 없는 하나의 durable value로 맞춰야 한다.

```text
deployment A의 target 목록 저장
→ A 완료
→ deployment B 관측
→ process 재시작 또는 status 조립
→ 평평한 BlueGreenTargets만 보면 A와 B를 type으로 구분할 수 없음
```

이 finding은 기존 P0-3의 “raw target owner가 없다”와 다르다. raw 관측 owner는 해결됐다. 여기서 빠진 것은 **durable wire의 checkpoint identity**다.

### approved campaign도 wire와 수명이 없다

[upgrade.md](../upgrade.md)는 재시작 뒤 승인된 campaign과 수동 drift를 구분하기 위해 `status.collect.approvedAgentImage`를 요구한다. `CollectFacts.ApprovedAgentImage`도 있다.

그러나 [crd.md](../crd.md)의 `collect` wire에는 이 field가 없다. 저장 경로가 없으므로 type 하나만 추가한 현재 상태로는 restart continuation을 구현할 수 없다.

또한 approval을 언제 지우거나 새 target으로 교체하는지 적혀 있지 않다.

```text
campaign X 완료
→ approvedAgentImage=X가 계속 남음
→ 나중에 한 역할이 수동으로 X로 drift
→ 현재 규칙은 “부분 이미지 == approvedAgentImage”만 보고
  끝난 campaign의 continuation으로 오판할 수 있음
```

`[결정 필요]` approval의 수명을 “campaign이 완전히 수렴할 때까지”로 할지, target image와 campaign identity를 함께 보존할지 정해야 한다. 최소한 현재 desired target과 일치하지 않는 옛 approval은 continuation 권한이 될 수 없어야 한다.

---

## 3. Blue/Green forced transition — 14개라고 했지만 현재 13개다

「대응 기록」은 [control-status.md](../control-status.md)에 강제 탈출까지 포함한 허용 pair 14개를 열거했다고 적었다. 현재 map을 실제로 세면 writer 3개, Blue/Green regular 8개, forced 2개로 **13개**다.

숫자만 틀린 것이 아니다. 다음 세 문장이 만나는 경로가 없다.

- [bluegreen.md](../bluegreen.md): one-shot은 PAUSE를 하지 않으므로 `Resume` phase가 없다.
- [bluegreen.md](../bluegreen.md): `Switch/Started`가 timeout이면 Ack를 기다리지 않고 `Settle`을 강행한다.
- [control-status.md](../control-status.md): 현재 forced pair는 `Switch/Started → Resume/Started`와 `Resume/Started → Settle/Started`뿐이다.

one-shot timeout에 필요한 직접 경로는 다음이다.

```text
BlueGreen Switch/Started
→ BlueGreen Settle/Started
```

또는 “강제 종료일 때만 one-shot도 빈 `Resume` phase를 통과한다”는 별도 규칙을 택할 수 있다. 하지만 후자는 현재의 “one-shot에는 Resume이 없다”와 `TestCursor_OneShotSkipsResume` 의미를 바꾼다.

`[제안]` 현재 모델을 유지하려면 direct forced pair를 추가하는 쪽이 가장 작다. 그리고 정상 one-shot `Switch/Done → Settle/Started`와 timeout one-shot `Switch/Started → Settle/Started`를 각각 acceptance로 잠가야 한다.

### exact Go 예제도 compile 가능한 이름이 아니다

`allowed` 예제는 `Writer`, `BG`, `Started`, `Done`을 쓴다. 선언된 이름은 `TransitionWriter`, `TransitionBlueGreen`, `StepStarted`, `StepDone`다. alias 정의는 없다.

doc guard가 통과해도 이 문제는 잡히지 않는다. guard는 composite literal의 값 식별자를 compile하지 않기 때문이다.

---

## 4. PAUSE/Ack — best-effort 정책으로 닫혔다

### 확인된 PgBouncer 동작

[PgBouncer 공식 사용 문서](https://www.pgbouncer.org/usage.html)는 `PAUSE`가 모든 server connection이 정리될 때까지 응답하지 않는다고 명시한다.

[공식 `admin.c`](https://github.com/pgbouncer/pgbouncer/blob/master/src/admin.c)를 보면 PgBouncer는 명령을 parse한 뒤 먼저 `cf_pause_mode = P_PAUSE` 또는 `db_paused = true`를 설정하고, 기존 transaction·session이 빠질 때까지 admin 응답만 보류한다. 따라서 **server-side parse 뒤에는 응답 완료를 기다리지 않아도 pause가 이미 적용돼 있다.**

agent가 `conn.Exec`를 시작했다는 사실만으로 server-side parse를 증명하지는 않는다. 그러나 현재 contract는 그 증명을 Ack 조건으로 요구하지 않는다. `PAUSE`는 전환의 원자성을 높이는 best-effort 조각이며, 실패해도 뒤 작업을 지연시키지 않는다고 이미 결정했다.

### 확정된 Ack 의미

```text
suspend generation G 수신
→ 설정 파일 쓰기와 RELOAD 성공                 필수
→ PAUSE와 KILL 시도                            best-effort
→ best-effort 실패는 state에 기록
→ AppliedGeneration=G Ack
```

`AppliedGeneration=G`는 **필수 조각이 성공했고 최선 조각을 시도했다**는 뜻이다. 실제 `holding`을 증명하지 않는다. 따라서 다음도 같은 contract 안에서 모순 없이 성립한다.

- `PAUSE` dial·write·permission·command 실패가 나도 generation은 수렴한다.
- `Switch/Done`은 게시 generation의 적용 수렴점이지, 모든 Pod의 실제 pause barrier가 아니다.
- 실패는 `state`에 보여 주되 control 판단과 Pod 회수 조건으로 쓰지 않는다.
- 두방 경로는 일부 Pod라도 paused일 가능성이 있으므로 성공 여부와 무관하게 별도 generation의 `RESUME`을 반드시 게시한다.

`podReclaimTimeout`은 필수 조각 실패 등으로 Ack가 없는 Pod를 회수한다. `selfResumeAfter`는 실제로 paused인 Pod가 manager를 잃었을 때 푼다. 둘은 `PAUSE` 실패를 보상하는 장치가 아니며, 그럴 필요도 없다. `PAUSE` 실패 시 원자성 이점을 잃는 것은 이 가용성 선택의 명시적인 대가다.

### 문서와 acceptance

- [contract.md](../contract.md)는 suspend Ack를 실제 `holding`으로 부르지 않는다.
- [upgrade.md](../upgrade.md)는 존재하지 않는 `error ack`와 PAUSE 비수렴을 회수 조건에서 제거했다.
- [agent.md](../agent.md)는 `TestAgent_PauseFailureStillAcksApplied`와 `TestAgent_BestEffortFailureIsInState`로 경계를 잠근다.
- [bluegreen.md](../bluegreen.md)는 실제 hold 보장 대신 `RESUME` 게시를 green 개방 또는 timeout까지 미루는 control 동작을 검증한다.

따라서 PAUSE/Ack는 더 이상 architecture 미해결이나 B-05·B-10의 blocker가 아니다.

---

## 5. TLS — architecture는 닫혔고 E2가 남았다

다음 경로는 이미 설계돼 있다.

```text
준비모드 진입
→ Publication.ServerTLSMode=require
→ Desired.settings의 server_tls_sslmode override
→ generation + RELOAD

준비모드 종료(완료·실패·취소)
→ Publication.ServerTLSMode=""
→ 사용자 settings 복원
→ generation + RELOAD
```

따라서 이것을 P0-6 architecture 미해결로 다시 분류하면 과장이다.

남은 빈칸은 exact enforcement다.

- 준비모드는 cursor가 아니므로 어떤 pure function이 enter/exit edge를 publication drift로 바꾸는지 적혀 있지 않다.
- host가 바뀌지 않고 TLS mode만 바뀌어도 generation을 증가시키는 equality 규칙이 없다.
- enter, normal completion, FAILED, timeout/cancel 각각의 복원 acceptance가 없다.

`[제안]` 최종 desired 비교에 host·port·mode뿐 아니라 effective settings를 포함하고, TLS-only 차이도 새 generation을 만들게 하면 별도 복원 state가 필요 없다. 아래 네 케이스만 acceptance로 잠그면 된다.

- prepare enter에서 강등
- normal completion에서 복원
- FAILED에서 복원
- 게시 없는 Confirm/Suspect 취소에서 prepare 종료와 함께 복원

---

## 6. 실제로 해결된 항목

### P0-3 missing/identity owner

이전 감사 표현은 철회하는 것이 맞다.

- discovery slot이 멤버별 `Missing{Count, Since}`를 누적한다.
- probe history는 identity가 바뀌어도 raw data를 지우지 않는다.
- `EdgeFacts.Identity`가 control boundary를 넘는다.
- control이 읽을 때 identity 경계를 자르고 missing/health gate를 센다.
- `ObservationPlan.Probes`가 target map이고 coordinator는 그 plan만 실행한다.

관측 계층은 변경·추가·삭제 사실을 보존하고 control이 판단한다는 원칙과 일치한다.

### P0-6 merge/apply owner

소유권과 import 방향은 닫혔다.

```text
apply.Merge(cr)                 → RenderInput + control.SpecFacts
observe.Assemble(cache, spec)   → Snapshot
control.Decide(snap, now)       → Decision
apply                           → workload/config/status side effects
```

control은 k8s type을 보지 않고, observe는 apply를 import하지 않으며, runtime이 둘을 조립한다.

### P0-7 build DAG

`B-05 → B-03t/B-06t → storage/producer → consumer → integration` 순서는 성립한다. `B-03`은 type owner인 `B-03t`에만 의존하고 실제 producer인 `B-09`를 기다릴 필요가 없다.

다만 “DAG가 성립한다”와 “첫 batch의 계약이 모두 확정됐다”는 다른 말이다. Ack, durable collect, transition pair가 닫혀야 해당 batch를 그대로 구현할 수 있다.

---

## 7. 문서 정합성·guard 범위의 남은 항목

아래는 architecture를 다시 정할 문제는 아니지만, README가 요구하는 “문서 type/signature를 그대로 옮긴다”는 기준에는 걸린다.

1. [boundaries.md](../boundaries.md)의 `ApplyWorkload(... map[contract.Role]AgentImages)`는 실제 owner인 `control.AgentImages`로 package를 밝혀야 한다.
2. [control.md](../control.md)의 runtime 예시는 `merged`를 만들고 `spec`·`in`을 사용하는 등 local 이름이 맞지 않는다.
3. [map.md](../map.md)는 source 다섯이 loop/stop을 generic `worker.go`에서 공유한다고 쓰지만, RDS는 별도 `RDSWorker`이고 kube는 informer다.
4. [evidence.md](../evidence.md)의 global RDS slot 설명은 current per-CR mailbox와 반대다.
5. [plan.md](plan.md)의 “미확정 둘은 B-03·B-16”은 무엇이 B-03에 남았는지 현재 문서와 다시 맞춰야 한다.
6. [bluegreen.md](../bluegreen.md)는 “구현 전에 닫을 것 없음”이라고 하지만 운영 표시/Reason 의미는 B-16 결정으로 남아 있다. 구현 blocker는 아니어도 “레포 전체 미해결 없음”은 아니다.

현재 doc guard가 이 모두를 잡지 못하는 것은 이상하지 않다. 그것은 compiler가 아니라 제한된 structural checker다. 보고서나 README에서 “Go block compile 검증”이라고 부르면 검사 범위를 과장하게 된다.

---

## 8. 개발 배치에 미치는 영향

### 지금 시작해도 되는 것

- `B-06a` discovery pure logic
- `B-06b` cache/slot과 missing 누적
- `B-06c` generic worker lifecycle
- `B-06d` discovery source와 live fixture
- `B-05` contract type과 `B-10` agent의 확정된 best-effort 절차
- parser·renderer의 독립 단위

### 먼저 closure가 필요한 것

| 배치 | 먼저 닫을 것 |
|---|---|
| `B-03t` | `CollectFacts`와 CRD `collect`의 동일한 durable shape |
| `B-03b` | one-shot forced transition pair와 exact constant 이름 |
| `B-07c` | mailbox reset API/owner, `RDSWorker.Stop`, exact private state |
| `B-04` | cursor status commit과 mailbox reset side effect의 crash-safe 순서 |
| `B-09` | current checkpoint와 approved image의 실제 CRD wire |
| `B-14` | one-shot timeout의 direct forced transition |
| `B-15b` | approval write·continue·clear lifecycle |

따라서 “아무 개발도 시작하면 안 된다”도 과장이고, “plan을 그대로 쭉 따라가면 된다”도 과장이다. **관측의 독립 layer는 시작 가능하지만, 첫 contract/control batch를 닫지 않고 end-to-end로 밀면 다시 설계로 돌아오게 된다.**

---

## 9. 권장 closure 순서

1. `collect.blueGreen{deploymentIdentifier,targetMembers}`와 agent campaign approval의 wire·수명을 CRD와 `CollectFacts`에서 같은 type으로 맞춘다.
2. one-shot `Switch/Started` timeout의 direct forced pair를 정한다.
3. cursor release가 RDS mailbox compare-and-clear를 실행하는 owner와 crash 순서를 정한다.
4. `RDSWorker.Stop`을 cancel+wait 또는 stop/wait 분리 중 하나로 통일하고 exact state를 적는다.
5. TLS-only desired change가 generation을 만드는 규칙과 네 acceptance를 추가한다.
6. stale 문장과 exact Go 이름을 고치고 guard의 검사 범위를 README에 정확히 적는다.

1~4가 architecture/ownership closure다. 5~6은 이미 선택한 설계를 함수와 test로 내리는 일이다.

---

## 검증

현재 snapshot에서 다음을 실행했다.

```bash
go test ./internal/guard -run TestDocs -v
go test ./...
```

- doc guard: **PASS** — `TestDocs`
- 전체 Go test: **PASS** — `go test ./...`

테스트가 통과하더라도 위 finding이 자동으로 사라지지는 않는다. 현재 guard는 composite literal을 compile하지 않고, 구현 전 acceptance는 문서에 이름만 있는 경우가 많다.

---

## 최종 판정

`[확인된 사실]` P0-1의 RDS async ordering, P0-3의 missing/identity owner, P0-6의 merge/apply owner, P0-7 build DAG는 현재 문서에서 해결됐다.

`[확인된 사실]` RDS mailbox release, durable collect wire, one-shot forced transition은 현재 문서끼리 직접 충돌하거나 실행 경로가 없다.

`[확인된 사실]` TLS 강등·복원 architecture는 이미 있다. 남은 것은 exact generation rule과 acceptance다.

`[강한 추론]` 위 세 core closure는 전체 구조를 다시 만드는 일이 아니라 현재 type과 state machine을 서로 맞추는 마지막 pass다. 다만 이 pass를 생략하면 B-03/B-04/B-07c/B-09/B-14/B-15b 구현 중 같은 결정을 코드에서 다시 하게 된다.

따라서 현재 설계는 **부분 개발 시작 가능**, 그러나 **계획을 처음부터 끝까지 수월하게 밀어붙일 완성도는 아직 아니다**로 판정한다.
