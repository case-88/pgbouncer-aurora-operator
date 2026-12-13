# 계층 경계

**이 문서가 답하는 질문**: 각 계층이 무엇을 할 수 없는가.

장르: 규범 · 수명: 거의 불변

불변식은 [invariants.md](invariants.md)가 소유한다. 이 문서는 그것을 계층별 금지로 투영하고, **각 금지를 무엇이 강제하는지** 적는다. 등급 정의는 [../README.md](PostgreSQL/pgBouncer/new-pgbouncer-aurora-operator/docs/archive/docs/README.md#강제력-사다리).

---

## 의존 방향

```text
        ┌──────────────────────────┐
        │ control                  │  아무것도 import 하지 않는다
        │   정제 ──▶ 시나리오들      │
        └────┬─────────────────────┘
   Snapshot  │  Decision
        ┌────┴────┐
  조립 ─┤         ├─ apply
        └────┬────┘
             │
        ┌────┴────┐
        │ runtime │  전부 배선한다. 아무것도 판단하지 않는다
        └─────────┘

  워커 ──→ 캐시 ──→ 조립          agent ──→ contract 만
```

**조립은 밖이고 정제는 안이다.** 둘을 가르는 선이 곧 `Snapshot` 이다 (아래 [정제](#정제)).

### 타입은 어느 쪽이 소유하는가

```text
observe 소유                     ──조립(번역)──▶     control 소유
HostCheck · Edge · Level                            Snapshot
*Entry · Cache · rawObservations                    Decision
                                                    ObservationPlan
                                ◀──계획──           WorkerSpec · DialTarget · SubscriptionKey

                    contract 소유
                    Role · ApplyMode · Desired · Ack · RuntimeSettings
                    ▲       ▲          ▲
                 observe  control    agent      셋 다 import 한다
```

**wire 에 실리고 셋이 다 쓰는 것은 `contract` 가 갖는다.** `Role` 이 그렇다 — observe 에 두면 control 이 observe 를 import 해야 하고, control 에 두면 agent 가 control 을 import 해야 한다([I-4](invariants.md#i-4-agent는-판단하지-않는다)). **셋 다 import 해도 되는 자리가 `contract` 하나뿐이다.**

**observe가 control을 import한다. 반대는 없다.** 방향이 하나여야 control에 client 의존이 안 따라 들어온다.

그래서 `SubscriptionKey`도 **control 소유**다. 계획에 실려 나가는 값이므로 observe 쪽에 두면 control이 observe를 import하게 된다. 캐시는 그 키를 받아서 쓴다.

반대로 `HostCheck`는 observe 소유다. 순수 구조체라 control이 import해도 컴파일은 되지만, 그 순간 형제 패키지 의존이 생기고 다음 필드가 client 타입일 때 막을 근거가 없어진다.

### 번역은 두 곳에서만 한다

> 바깥 세계의 모양과 control의 모양 사이를 옮기는 곳은 **조립(관측 입구)과 apply(적용 출구) 둘뿐이다.**

```text
SQL · RDS · k8s  ──▶  *Entry  ──조립──▶  Snapshot
                                          │
                                       Decision  ──apply──▶  CR · ConfigMap
```

조립이 `HostCheck`·`Edge`를 control이 정의한 모양으로 옮기고, apply가 `Decision`을 클러스터 리소스로 옮긴다. **그 사이 어디에도 변환이 없다.**

셋째 번역 지점이 생기면 control의 모양이 바깥 모양을 따라가기 시작한다 — 필드 하나를 추가할 때 "관측이 이렇게 주니까"가 이유가 되고, 그때부터 판단이 소스의 사정에 묶인다.

---

## control

**export 하는 동작은 `Decide` 하나뿐이다.** 시나리오 판정 함수는 전부 소문자로 둔다 — 그러면 runtime이나 apply가 그것을 부를 **방법이 없다** ([I-7](invariants.md#i-7-판단-호출은-하나다), E1). 같은 패키지의 테스트는 소문자도 부르므로 테스트를 위해 export할 필요는 없다.

**데이터 계약 타입은 필요한 만큼 export한다.** `Snapshot` · `Decision` · `ObservationPlan` 과 그 안에 실려 나가는 것들(`WorkerSpec` · `DialTarget` · `SubscriptionKey` …) — 계획이 코디네이터로 나가고 조립이 `Snapshot`을 채우므로 밖에서 보여야 한다.

**그래서 개수를 세지 않는다.** 규칙은 *"export 하는 **함수**는 `Decide` 하나, 경계를 건너는 **데이터 타입**은 필요한 만큼"* 이다 — 숫자를 규칙으로 삼으면 필드 하나 늘 때마다 규칙이 틀린다.

> 이전 초안은 *"export 하는 것은 셋뿐"*이라고 적었다. **`Coordinator.Sync(plan control.ObservationPlan)`이 이미 넷째를 요구한다** — 세 개로는 현재 API를 타입 안전하게 표현할 수 없다.

가르는 기준은 개수가 아니라 종류다.

| | export | 왜 |
|---|---|---|
| **동작** | `Decide` 하나 | 판단 호출이 하나여야 한다 |
| **데이터** | 필요한 만큼 | 경계를 넘는 값은 타입이 있어야 한다 |

**E2가 그것을 지킨다** — control이 export하는 **함수**가 `Decide` 하나인지 검사한다. 타입은 세지 않는다.

```go
func Decide(snap Snapshot, now time.Time) Decision
```

| 금지 | 강제 |
|---|---|
| k8s client · aws sdk · 파일 · 네트워크 import | **E2** 금지 import 검사 |
| `encoding/json` import | **E2** 금지 import 검사 |
| `time.Now()` · `rand.*` 호출 | **E2** 금지 호출 검사 |
| `Decide` 외 export | **E1** |

**`encoding/json` 이 목록에 있는 이유는 직렬화가 control 의 일이 아니기 때문이다.** `Decision` 은 *무엇을 게시할지* 를 이름으로 말하고, **그것을 바이트로 만드는 것은 apply 다.** control 에 인코더가 생겼다는 것은 wire 를 여기서 만들고 있다는 뜻이다.

곁따라 오는 것이 하나 더 있다 — **판단이 agent 의 표시용 annotation 을 뜯어 볼 수단이 없어진다.** 그 둘은 애초에 `Snapshot` 에 없지만([observe-kube.md](observe-kube.md)), 누가 나중에 넣더라도 **읽을 방법이 없다.**

비결정성 목록을 미리 완성하지 않는다. **막아 놓고, 막힐 때마다 인자로 추가한다.** 새로 필요해진 값은 두 갈래로 간다 — *관측의 일부*면 조립이 해소해 Snapshot에 사실로 넣고, *순수한 판단 재료*면 인자로 받는다.

---

## 조립

캐시와 CR을 읽어 `Snapshot` 하나로 만든다. control 틱의 첫 단계이며 **주체가 아니다**.

| 금지 | 이유 | 강제 |
|---|---|---|
| **topology 판정** | 판정은 control의 일이다 | E4 → **E2** 조립이 게이트 임계값을 읽지 않는지 검사 |
| 자기 주기를 갖는 것 | control이 조립을 기다리게 되고 시나리오 진입이 늦어진다 | **E1** 조립은 함수 하나이고 goroutine을 만들지 않는다 |
| 캐시 참조를 Snapshot에 담는 것 | 워커가 쓰는 동안 판단 도중 값이 바뀐다. **복사한다** | **E2** `TestDecideDoesNotMutateSnapshot` + 캐시를 조립 뒤에 변경해도 `Snapshot`이 안 바뀌는 검사 |

**spec 병합과 검증은 apply가 한다.** k8s 타입을 다루는 유일한 계층이고, 그 결과를 실제로 렌더하는 것도 거기다 ([아래](#apply)).

조립은 그 결과를 **사실로** `Snapshot`에 담는다 — [I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)이 관측 실패를 다루는 것과 같은 모양이다. `Decide`가 그 사실을 보고 *"게시하지 않고 보고만"* 하는 `Decision`을 낸다 ([ADR 0014](decisions/0014-invalid-spec-is-a-fact.md)).

**병합이 한 자리에 있으므로 아무도 다시 병합하지 않는다.** 조립은 `SpecFacts` 를 받고, apply는 자기가 만든 렌더 입력을 쓴다.

---

## 정제

`Snapshot`을 읽어 게이트를 한 번만 세고 이번 틱의 주도권을 정한다. **control 안이다** ([evidence.md](evidence.md)).

조립과 헷갈리기 쉬워서 가르는 기준을 적어 둔다.

| | 무엇을 만지나 | 어느 계층 | 그래서 |
|---|---|---|---|
| **조립** | 캐시와 CR | **observe** | 캐시를 아는 코드는 순수할 수 없다. `Decide` 안에 들어오면 *"같은 입력에 같은 출력"* 이 깨진다 |
| **정제** | `Snapshot` 하나 | **control** | 게이트를 세는 것이 판정이다. 관측 계층에 두면 판정하는 곳이 둘이 된다 ([I-7](invariants.md#i-7-판단-호출은-하나다)) |

**가르는 것은 이름이 아니라 인자다.** 조립은 캐시를 인자로 받고 정제는 `Snapshot` 을 받는다 — 그래서 정제는 캐시를 볼 **방법이 없다**(E1). 위 두 절의 금지가 그대로 여기에도 걸린다: 조립은 topology 판정을 못 하고, 워커는 임계값과 비교하지 못한다. **남는 자리가 정제 하나뿐이다.**

| 금지 | 이유 | 강제 |
|---|---|---|
| 캐시·CR·시계 접근 | 순수해야 재생 테스트가 성립한다 | **E1** 인자가 `Snapshot`과 `now` 뿐이다 |
| `evidenceSet` 을 export | runtime·apply 가 판정 재료를 만들거나 볼 수 있게 된다 | **E1** 타입이 소문자다 |
| 시나리오가 `Snapshot` 을 보는 것 | 게이트를 각자 다시 세면 같은 틱에 모순된 게시가 나온다 | **E1** 시나리오 함수 인자에 `Snapshot` 이 없다 |

---

## apply

`Decision`을 실행한다. CR·ConfigMap·워크로드를 쓰는 유일한 곳이다.

```text
Decision.Workload    ->  Deployment · Service · PDB 를 **runtime 이 넘긴 병합 결과로** 렌더
Decision.AgentImage  ->  그 역할의 컨테이너 이미지 patch. 맵에 없는 역할은 손대지 않는다
Decision.Reclaim     ->  Pod 삭제. UID 가 맞을 때만
Decision.Publish     ->  ConfigMap
Decision.Status      ->  CR status
```

**`Decision` 은 "해도 되는가" 를 나르고 "무엇으로" 는 병합 결과가 나른다.** control 이 k8s 타입을 들 수 없기 때문이다 ([control.md](control.md)).

### CR status 를 쓰는 곳은 `save.go` 하나다

```go
// 이 파일 밖에 Status() 호출이 있으면 안 된다.
func SaveStatus(ctx context.Context, c client.Client,
                observed *v1alpha1.PgBouncerAurora, w control.StatusWrite) error
```

**한 자리로 모으는 이유는 규율을 한 번만 쓰기 위해서다.** 흩어지면 어느 경로가 무엇을 덮는지 아무도 모른다.

```text
UID 확인        판단하는 사이 CR 이 지워졌다 다시 만들어졌으면 쓰지 않는다
소유 필드만     우리 네 갈래만 덮고 나머지는 읽은 그대로 둔다
옛 resourceVersion 으로 patch
```

**fresh read 를 하지 않고 재시도도 하지 않는다.** 우리가 읽은 CR 의 `resourceVersion` 으로 쓰는 것이 곧 *"이 판단이 아직 유효한가"* 를 묻는 것이다 ([reconcile.md](reconcile.md)) — 다시 읽고 쓰면 **낡은 관측으로 만든 결정이 그대로 나간다.** 충돌은 재시도할 오류가 아니라 *"이 틱은 죽었다"* 는 신호이고, 다음 틱이 새 관측으로 다시 판단한다.

> 이전 빌드도 `save.go` 하나에 모았지만 그쪽은 fresh read 와 bounded retry 로 **무조건 쓰는** 구조였다. 파일 경계는 같고 안쪽 규율이 반대다.

```go
// 병합·검증. 한 틱에 한 번. 결과가 둘로 갈린다
func Merge(cr *v1alpha1.PgBouncerAurora) (RenderInput, control.SpecFacts, error)

func ApplyWorkload(in RenderInput, images map[contract.Role]control.AgentImages) error
```

```text
runtime  ->  apply.Merge(cr)                      -> in, spec
         ->  observe.Assemble(cache, key, spec, epoch, now)   -> snap
         ->  control.Decide(snap, now)            -> dec
         ->  apply.ApplyWorkload(in, dec.AgentImage)
```

**결과가 둘로 갈리는 것이 요점이다.**

```text
RenderInput   PodSpec · replicas · PDB · Service.  k8s 타입이 들어 있다
              apply 안에서만 산다
control.SpecFacts   Valid · Reject · 조작 축 셋 · BackendPort · UpgradePolicy · AgentImagePin
              bool·string·int32 뿐이다 ([workload.md](workload.md))
```

**`SpecFacts` 를 control 이 소유하므로 observe 가 그것을 받아도 방향이 맞다** — observe→control 은 이미 허용이다(위). `RenderInput` 을 넘겼으면 **observe 가 apply 를 import** 하게 되고, 호출자가 runtime 이어도 인자 타입은 import 다.

**조립이 `merge.go` 를 부르지 않는다** — 부르면 같은 import 가 생긴다. runtime 이 둘 다 부른다.

| 금지 | 이유 | 강제 |
|---|---|---|
| host 재선정 · apply mode 변경 | 정책 재판정이다 | E4 → **E2** apply가 `Decision`의 값을 그대로 쓰는지 golden |
| 실행 순서 재결정 | Decision은 최종 상태형이다. 순서가 필요하면 step을 나눈다 | E4 |
| **요청받지 않은 status 쓰기** | 다음 틱의 control이 자기가 시키지 않은 것을 보게 된다. 거부 보고도 `Decision`을 거친다 ([ADR 0014](decisions/0014-invalid-spec-is-a-fact.md)) | E4 → **E2** 같은 `Decision` 2회 적용 시 두 번째가 no-op |
| **spec 병합** | 조립이 이미 했다. 두 곳에서 병합하면 어긋난다 | E4 → **E1** 렌더 함수가 병합 전 spec 타입을 인자로 받지 않는다 |
| **권한 없는 역할의 이미지 쓰기** | 롤아웃 중인 Deployment 를 일반 reconcile 이 되돌린다 | **E1** `Decision.AgentImage` 맵에 없는 역할은 값 자체가 없다 |

---

## runtime

호출 순서와 프로세스 수명만 갖는다.

| 금지 | 강제 |
|---|---|
| 시나리오 조건문 | E4 — 리뷰에서 본다 |
| 다음 틱 간격을 스스로 정하는 것 | Decision이 준 숫자를 그대로 쓴다 |
| 대장에 없는 실행 주체 등록 | **E2** [concurrency.md](concurrency.md) 대장 lock |

---

## 워커

| 금지 | 이유 | 강제 |
|---|---|---|
| CR 쓰기 | control이 유일한 CR writer다 | **E1** 워커가 받는 것에 CR writer가 없다 |
| 임계값과 비교해 판정 | 카운터 누적까지가 관측의 집계다. 결론은 control | E4 → **E2** 워커 패키지가 `spec.topologyPolicy` 게이트 필드를 읽지 않는지 검사 |
| 잠금 구간 안에서 I/O | control이 그동안 멈춘다 | E4 |

---

## agent

`contract` 타입만 안다. 관측 타입과 결정 타입을 볼 수 없다 ([I-4](invariants.md#i-4-agent는-판단하지-않는다), E1). 보조로 **E2** import 검사.

---

## Snapshot과 Decision

**표시는 `Decision`의 출력이지 `Snapshot`의 입력이 아니다.** control은 표시를 만들지만 읽지 않는다 — [I-9](invariants.md#i-9-내구-상태의-의미는-하나다)가 이 비대칭으로 강제된다.

**spec 검증 결과도 `Snapshot`의 필드다.** 조립이 병합하고 검증해 그 결과를 사실로 담으며, `Decide`가 그것을 보고 *"게시하지 않고 보고만"* 하는 `Decision`을 낸다 ([ADR 0014](decisions/0014-invalid-spec-is-a-fact.md)).

> **`Snapshot`에 필드를 추가하는 배치는 그 필드를 채우는 조립과, 그것을 쓰는 시나리오의 acceptance까지 함께 포함한다.**

소비자만 만들고 생산자를 잊는 것이 구버전의 마지막 실사고였다 — 작동한 적 없는 안전 게이트. **E2**: 조립이 한 번도 채우지 않는 Snapshot 필드가 있으면 실패한다.

**반대 방향도 같은 검사를 받는다.** 아무도 읽지 않는 필드는 게이트만큼 위험하지는 않지만, **거짓 근거**로 남는다 — 읽는 사람이 *"이것으로 판단하는구나"* 로 읽고, 다음 사람이 거기에 규칙을 얹는다.

```text
Snapshot 의 필드      control 안에서 한 번도 읽히지 않으면 실패
contract.Ack 의 필드  control 안에서 한 번도 읽히지 않으면 실패
```

**`Ack` 가 목록에 있는 이유는 그것이 wire 이기 때문이다.** 판단이 안 읽는 값이 wire 에 있으면 **agent 가 그것을 계속 계산해 계속 실어 보낸다.** 실제로 적용한 host 목록·적용한 dialect·조각 실패 셋이 그렇게 남아 있었고([contract.md](contract.md)), 셋 다 판단이 아니라 화면의 것이었다.

**`Decision` 은 이 검사에서 뺀다.** 그쪽 소비자는 apply 이고, apply 가 안 쓰는 필드는 **아무 일도 일어나지 않는 것**으로 즉시 드러난다.

두 검사 다 조립이 생기는 배치가 함께 낸다 ([build/plan.md](build/plan.md) B-03).

---

## 금지 목록

위 절들이 *무엇을 금지하는가*를 말하고, 아래가 그 목록이다. `internal/guard`의 Go 표와 **대조된다** — 어느 한쪽에만 있으면 `TestBoundariesMatchDoc`이 실패한다.

목록이 두 곳에 있는 것은 의도다. 코드에는 검사가 쓸 형태로, 문서에는 사람이 보고 **반론할 수 있게** 있어야 한다. 코드에만 두면 근거를 물을 자리가 없어진다 — 실제로 `api/v1alpha1` 금지가 그렇게 되어 주석 한 줄이 근거가 되었고, [ADR 0014](decisions/0014-invalid-spec-is-a-fact.md)가 그 주석을 결정처럼 인용했다.

우리 패키지는 모듈 접두 없이 적는다. 표준 라이브러리와 외부 모듈은 import 문에 쓰는 그대로 적는다.

```guard
control  import  k8s.io/ sigs.k8s.io/ github.com/aws/ net os math/rand crypto/rand encoding/json
control  import  internal/observe internal/apply internal/runtime internal/agent internal/guard
control  call    time.Now time.Since time.Until time.After time.Tick time.Sleep time.NewTimer time.NewTicker
observe  import  internal/apply internal/runtime internal/agent
apply    import  internal/observe
agent    import  internal/control internal/observe internal/apply internal/runtime api/v1alpha1
```

**형제 패키지 금지가 목록의 절반이다.** 순수 구조체라 import해도 컴파일은 되지만, 그 순간 방향이 생기고 다음 필드가 client 타입일 때 막을 근거가 없어진다 (위 [조립](#조립) 절).

`time`을 별칭으로 import하는 것도 findings에 들어간다. 별칭이 있으면 위 call 검사를 그대로 지나간다.
