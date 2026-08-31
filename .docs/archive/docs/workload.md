# workload — 렌더와 검증

**이 문서가 답하는 질문**: 사용자 spec 을 무엇과 어떻게 합쳐 무엇을 만들고, 무엇을 거절하는가.

장르: 규범 · 수명: 렌더 대상이 바뀔 때

대응: `internal/apply/render.go` · `internal/apply/merge.go`

**무엇을 게시할지는 [control](control.md)이 정한다.** 여기는 그 결정을 Kubernetes 객체로 바꾸는 것만 다룬다.

---

# 병합과 검증은 한 번만 한다

**apply 가 한다.** k8s 타입을 다루는 유일한 계층이고, 그 결과를 실제로 렌더하는 것도 거기다.

**그런데 결과는 판단 입력이기도 하다.** 잘못된 spec 은 **관측된 사실**이므로 `Snapshot` 에 실려야 한다 ([ADR 0014](decisions/0014-invalid-spec-is-a-fact.md)).

```go
// 결과가 둘로 갈린다. 나가는 곳이 다르기 때문이다
func Merge(cr *v1alpha1.PgBouncerAurora) (RenderInput, control.SpecFacts, error)

// RenderInput 은 apply 가 렌더에 쓰는 것이다. k8s 타입이 들어 있으므로
// **apply 밖으로 나가지 않는다** ([boundaries.md](boundaries.md)).
type RenderInput struct {
    CR       *v1alpha1.PgBouncerAurora               // services · secrets 는 여기서 직접 읽는다 (아래)
    Workload map[contract.Role]v1alpha1.WorkloadSpec // 공통에 역할 override 를 얹은 결과
    Settings map[contract.Role]map[string]string     // 같은 방식으로 병합한 pgbouncer 설정
    Runtime  contract.RuntimeSettings                // 공통 전용 키. CR 당 하나다 (아래)
}
```

```text
runtime ->  apply.Merge(cr)                     한 틱에 한 번
        ->  observe.Assemble(cache, key, spec, ...)  Snapshot 에 "이 spec 은 유효한가" 가 실린다
        ->  apply.ApplyWorkload(in, ...)        **같은 병합**으로 렌더한다
```

**`SpecFacts` 만 조립으로 가는 것이 요점이다.** `RenderInput` 을 넘기면 인자 타입 때문에 **observe 가 apply 를 import** 하고, 호출자가 runtime 이어도 그것은 바뀌지 않는다.

**병합이 한 곳뿐이어야 하는 이유**는 두 곳에서 병합하면 control 이 본 것과 apply 가 쓴 것이 달라질 수 있기 때문이다. 그 차이는 재현되지 않는다.

**부르는 것은 조립이 아니라 runtime 이다.** 조립은 observe 에 있고 `merge.go` 는 apply 에 있어, 조립이 부르면 **observe 가 apply 를 import** 한다([boundaries.md](boundaries.md)). runtime 은 둘 다 부를 수 있다.

**apply 는 CR 을 다시 읽지 않는다.** 같은 병합 결과를 받으므로 `Snapshot` 과 다른 `resourceVersion` 을 섞을 자리가 없다.

---

# 통과한 spec 이 control 로 넘어가는 모양

병합·검증이 끝나면 **판단이 실제로 쓰는 것만** `Snapshot` 으로 간다 ([control.md](control.md)).

**타입은 [control.md](control.md)가 소유한다.** `Snapshot` 의 필드이므로 거기 있어야 하고, apply 에 두면 **조립이 apply 를 import** 한다 ([boundaries.md](boundaries.md)).

`apply.Merge` 는 그것을 **채우는** 쪽이다.

## CR 을 통째로 넘기지 않는다

이전 빌드는 `Snapshot` 이 `*v1alpha1.PgBouncerAurora` 를 가리켰다.

**판단하면 안 되기 때문이 아니다** — control 은 판단하는 곳이 맞다. 실제 이유는 둘이다.

**하나 — 거기 판단에 쓸 것이 없다.** `pgbouncer` · `services` · `secrets` 는 전부 apply 가 CR 에서 직접 읽는다. 위 목록이 control 이 쓰는 전부다.

**둘 — 들고 있으면 언젠가 쓰게 되고, 그때 깨지는 것이 [I-2](invariants.md#i-2-client-routing과-database-routing을-나눈다)·[I-3](invariants.md#i-3-topology-change는-pod-rollout을-만들지-않는다) 다.**

```text
control 이 pgbouncer 설정을 보면    topology 판단이 pool_mode 에 반응할 수 있다   I-2
control 이 워크로드 spec 을 보면     "이 변경은 rollout 이 필요한가" 를 판단하게 된다  I-3
```

둘 다 **apply 의 일**이고, 추려 넘기면 control 이 그것을 할 **방법이 없다**(E1).

## 거절이 목록인 이유

`Valid bool` 하나면 *"왜 거절됐는지"* 를 사용자에게 못 보여 준다. 그리고 **거절이 여럿일 수 있다** — 하나만 고쳐 다시 냈는데 또 거절되면 그게 더 나쁘다.

**control 은 거절을 판단 입력으로 쓴다** — `Valid=false` 면 게시하지 않고 그 사실을 condition 으로 보고한다 ([ADR 0014](decisions/0014-invalid-spec-is-a-fact.md)).

---

# 거절 목록

사용자가 적을 수 있는 것과 없는 것을 가른다. **거절은 조용하지 않다** — condition 과 event 로 나간다.

## 워크로드

```text
replicas >= 1
terminationGracePeriodSeconds 음수 금지
strategy.type 은 RollingUpdate 만          <- Recreate 거부
operator 소유 label 설정 금지
```

**`Recreate` 를 거부하는 이유**는 그것이 **모든 Pod 를 먼저 죽이기** 때문이다. writer 데이터플레인이 통째로 사라지는 순간이 생긴다.

## 볼륨과 추가 컨테이너

```text
이름 필수 · operator 소유 이름 금지 · 중복 금지
추가 컨테이너는 operator 소유 볼륨을 마운트할 수 없다
정의되지 않은 볼륨 참조 금지 · 불완전한 마운트 금지
```

## pgbouncer 컨테이너

```text
volumeMounts 가 operator 소유 볼륨 금지
operator 소유 경로와 겹치는 마운트 금지     <- 이름이 아니라 경로로 판정한다
```

**경로 겹침을 봐야 하는 이유**는 이름을 다르게 지어도 같은 자리에 마운트하면 우리 파일이 가려지기 때문이다. `pgbouncer.ini` 가 가려지면 PgBouncer 가 baked-in 설정으로 돌고, **아무 에러 없이 엉뚱한 backend 를 본다.**

## PDB

```text
minAvailable / maxUnavailable 중 정확히 하나
unhealthyPodEvictionPolicy 값 검증
```

## 설정

```text
unix_socket_dir 이 operator 소유 경로와 겹치면 거부
unix_socket_mode 형식 (네 자리 8진수)
공통 전용 키를 역할 override 에 쓰면 거부
```

operator 소유 설정 자체의 목록은 [agent-config.md](agent-config.md)가 갖는다.

---

# 공통 전용 키

> **역할별로 다르면 안 되는 설정이 있다.**

`spec.pgbouncer` 의 공통 값을 writer/reader override 가 덮을 수 있는데, **그중 덮으면 안 되는 키가 있다.** 덮으면 두 데이터플레인이 서로 다른 wire 규약으로 돌게 되고, 그때 [`RuntimeSettings`](contract.md) 가 하나라는 전제가 깨진다.

**목록은 [`RuntimeSettings`](contract.md) 의 필드와 정확히 같다.**

```text
listen_addr · listen_port · unix_socket_dir · unix_socket_mode · auth_file
```

이 다섯이 **operator 와 agent 가 같은 값을 봐야 하는 것**이고, 역할마다 다르면 그 전제가 깨진다. `listen_port` 를 역할마다 다르게 두면 Service targetPort 도 역할마다 달라야 하는데, 그것은 **contract 가 CR 당 하나라는 규칙과 정면으로 부딪힌다.**

**목록을 따로 관리하지 않는다.** `RuntimeSettings` 에 필드를 더하면 공통 전용 키도 함께 는다.

---

# 무엇이 렌더를 부르나

`Decision.Workload` 가 **허가**이고, 렌더할 **내용**은 runtime 이 넘긴 병합 결과다 ([control.md](control.md)).

```text
Decision.Workload = false  ->  이번 틱에 워크로드를 건드리지 않는다
                               spec 이 거절됐거나(ADR 0014) 게이트가 막았다(gates.md)
```

**agent 이미지는 여기 없다.** `Decision.AgentImage` 가 따로 들고 오고, **맵에 없는 역할의 이미지는 apply 가 현재 값을 보존한다** ([upgrade.md](upgrade.md)).

---

# 게시물은 여기서 만들어진다

`Decision.Publish` 의 `Publication` 하나가 ConfigMap 하나가 된다. **그 변환이 apply 의 것이다** — control 은 `contract.Desired` 를 만들지 않는다.

```go
// 병합된 설정 위에 이번 게시의 값을 얹는다.
func desiredFrom(p control.Publication, in RenderInput, role contract.Role) contract.Desired
```

```text
in.Settings[role]           바탕이 된다
in.Runtime                  listen_port 등 공통 전용 키를 덮는다
p.Hosts · p.Port · p.Mode   그대로 실린다
p.ServerTLSMode             비어 있지 않으면 settings 를 덮는다 ([contract.md](contract.md))
```

### 새 generation 인지는 apply 가 정한다

**control 이 번호를 매기고 apply 가 그것을 쓸지 정한다.** 둘이 나뉘는 이유는 **직전에 무엇이 나갔는지를 apply 만 알기 때문**이다 — 그것은 ConfigMap 에 있고, control 은 관측된 `Published` 를 볼 뿐 자기가 방금 만든 payload 와 바이트 단위로 비교하지 않는다.

```text
control   Publication 을 만든다.  Generation 은 직전 + 1 로 매긴다
apply     직전 게시와 **DesiredGeneration 을 뺀 나머지 전부**를 비교한다
             같다  ->  쓰지 않는다.  옛 generation 이 그대로 남는다
             다르다 ->  쓴다
```

**`DesiredGeneration` 을 비교에서 뺀다.** 그것도 `Desired` 안에 있으므로([contract.md](contract.md)) 통째로 비교하면 **번호가 언제나 달라 매 틱 다시 쓰고 agent 가 계속 `RELOAD` 한다.**

```go
// 번호를 뺀 나머지가 같으면 그 게시는 이미 나가 있다.
func sameDesiredContent(prev, next contract.Desired) bool
```

비교에 들어가는 것은 나머지 **전부**다 — `ContractVersion` · `Role` · `BackendHosts`(순서 포함) · `BackendPort` · `ApplyMode` · `SkipReloadAfterGeneration` · TLS 가 반영된 `Settings` · `Databases` · `Users`.

**번호는 control 이 계속 매긴다.** 커서의 `Receipt.Generation` 이 **게시 전에 커밋**되므로([control-status.md](control-status.md)) 그 시점에 번호가 있어야 한다 — apply 가 매기면 커서가 무엇을 기다릴지 모른다.

**번호를 빼고 비교하면 그것으로 충분하다.** 내용이 같으면 apply 가 안 쓰고 ConfigMap 은 `N` 에 머문다. 다음 틱의 control 은 다시 `N` 을 관측해 다시 `N+1` 을 만들고, apply 는 다시 건너뛴다 — **같은 후보가 반복될 뿐 번호가 오르지 않는다.**

**나머지는 여전히 통째로 본다.** host 만 보지 않는다 — `settings` 하나만 달라도 새 generation 이 나가고 agent 가 `RELOAD` 한다.

```text
Hosts=blue  Mode=reload  server_tls_sslmode=verify-full
Hosts=blue  Mode=reload  server_tls_sslmode=require      ← host 는 같지만 다른 게시다
```

**Blue/Green 의 TLS 강등이 이것을 그대로 탄다.** 준비모드에 진입하면 `Publication.ServerTLSMode` 가 `require` 를 싣고, 그 값이 `settings` 를 덮으므로 `Desired` 가 달라진다. 창이 끝나면 그 필드가 다시 비고 사용자 값이 돌아온다 — **별도 복원 상태를 들지 않는다.**

**창 중에 사용자가 `settings` 를 고쳤다면 끝난 뒤 그 최신 값으로 돌아간다.** spec 이 정본이므로 *"전환 전의 옛 설정"* 을 따로 기억하지 않는다.

> 이전 빌드도 `Desired` 를 통째로 비교했다(`samePayload`). **거기 없던 것은 비교가 아니라 강등 자체다** — 사용자 `settings` 를 그대로 복사해서, Blue/Green 중 IP 로 게시하면서도 `verify-full` 이 그대로 나갔다.

**control 이 이 함수를 부를 수 없다.** `RenderInput` 이 인자에 있으므로 그쪽에서는 타입이 보이지 않는다 (E1).

# 렌더가 지키는 것

## 라우팅과 토폴로지를 섞지 않는다 — E1

> **Service 렌더 함수는 topology 타입을 인자로 받지 않는다** ([I-2](invariants.md#i-2-client-routing과-database-routing을-나눈다)).

받지 않으면 **client 라우팅이 backend 토폴로지에 반응하는 코드를 쓸 방법이 없다.** 산문으로 금지하는 것보다 시그니처로 막는 것이 값싸다.

## 토폴로지 변경이 rollout 을 만들지 않는다 — E2

> **backend host 만 다른 두 입력의 `PodTemplateSpec` 이 byte-identical 이다** ([I-3](invariants.md#i-3-topology-change는-pod-rollout을-만들지-않는다)).

backend 목록은 **ConfigMap 으로 나가고 agent 가 `RELOAD` 한다.** Pod 템플릿에 들어가면 host 하나 바뀔 때마다 전체 롤아웃이 나고, **failover 마다 데이터플레인이 재시작한다.**

## 게시는 멱등하다 — E2

같은 결정으로 두 번 게시해도 두 번째가 아무것도 바꾸지 않는다 ([I-5](invariants.md#i-5-모든-시나리오는-멱등하다)).

**하네스가 케이스를 자동 생성한다.** 시나리오마다 사람이 멱등 테스트를 따로 쓰게 두면 빠뜨린 시나리오가 생기고, 빠뜨린 줄도 모른다.

---

# defaulting 은 둘이고 서로 다른 것이다

## CR 필드의 기본값 — 마커가 채운다

`+kubebuilder:default` 로 표현되는 것은 CRD 가 채운다 ([ADR 0014](decisions/0014-invalid-spec-is-a-fact.md)). **코드에서 채우면 `kubectl get -o yaml` 이 보여 주는 것과 실제 동작이 달라진다.**

## 워크로드 정규화 — 우리가 채운다

이전 빌드의 `defaults.go` 216 줄은 **CR 필드 기본값이 아니었다.** 전부 이 모양이다.

```go
if deployment.Spec.RevisionHistoryLimit == nil { ... }
if pod.DNSPolicy == "" { ... }
if volume.Secret.DefaultMode == nil { ... }
```

**Kubernetes API 서버가 채울 값을 우리가 미리 채우는 것**이고, 우리 CRD 스키마 밖(Deployment·Pod·Volume 안쪽)이라 **마커로 표현할 자리가 없다.**

> **목적은 멱등이다.** 채워 두지 않으면 *"우리가 만든 것"* 과 *"서버가 돌려준 것"* 이 매번 달라 보이고 **매 틱 patch 를 만든다.**

`+kubebuilder:default` 와 아무 관계가 없다. **둘이 같은 이름으로 불려서 헷갈렸을 뿐이다.**

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestRender_ServiceTakesNoTopology` | 시그니처로 막힌다 (E1) |
| `TestRender_TopologyChangeKeepsPodTemplate` | byte-identical |
| `TestMerge_RejectsRecreate` | 데이터플레인이 통째로 사라지지 않는다 |
| `TestMerge_RejectsOverlappingMountPath` | 이름이 아니라 경로로 판정 |
| `TestMerge_RejectsCommonOnlyKeyInRoleOverride` | 역할마다 다르면 안 되는 것 |
| `TestMerge_InvalidSpecIsAFact` | 거절이 에러가 아니라 Snapshot 에 실린다 |
| `TestApply_DoesNotMergeAgain` | 병합은 한 곳뿐 |
| `TestApply_IsIdempotent` | 하네스가 생성한 전 케이스 |
| `TestApply_WorkloadGoesOutWithoutObservation` | 관측이 없는 첫 틱에도 워크로드가 나간다 |
| `TestApply_NilWorkloadTouchesNothing` | `Workload=nil` 이면 Deployment 를 안 건드린다 |
| `TestApply_SameContentKeepsGeneration` | 내용이 같으면 번호가 안 오른다 — 쓰기·RELOAD 루프가 없다 |
| `TestApply_TLSOnlyChangeBumpsGeneration` | TLS 만 바뀌어도 새 generation 이 나간다 |
