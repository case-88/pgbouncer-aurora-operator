# contract — operator ↔ agent

**이 문서가 답하는 질문**: 둘이 무엇을 주고받고, 버전이 어긋나면 어떻게 하는가.

장르: 규범 · 수명: wire 가 바뀔 때

대응: `internal/contract/contract.go` · `internal/contract/runtime.go`

**이것이 둘이 함께 아는 유일한 것이다.** agent 는 관측 타입도 결정 타입도 볼 수 없다 ([boundaries.md](boundaries.md)).

---

# 버전이 셋이다

한 숫자로 판단하지 않는다.

| 축 | 무엇이 바뀌나 | 누가 본다 |
| --- | --- | --- |
| **Release** `x.y.z` | 바이너리 | 사람 |
| **Contract** `vN` | **wire 의 의미** | operator ↔ agent |
| **CR API** `v1alpha1` | 사용자 표면 | Kubernetes |

**셋을 묶으면 하나가 바뀔 때마다 나머지가 끌려간다.** release 를 올렸다고 agent 를 갈아야 하는 것이 아니고, contract 를 올렸다고 CR 을 바꿔야 하는 것도 아니다.

## 같은 version 의 필드 의미는 영구 불변이다

> **dialect** — 한 `vN` 은 필드 이름과 의미의 고정된 집합이다.

새 version 이 필요한 경우는 셋이다.

```text
새 지시를 더한다
기존 필드의 의미를 바꾼다
apply 순서를 바꾼다
```

**필드를 더하기만 하는 것은 새 version 이 아니다** — 모르는 필드는 무시되므로 옛 agent 가 그대로 돈다.

## 지원 창은 셋이다

현재와 직전 둘. **`v1` 을 지우는 것은 명시적 migration release 다.**

지원 창보다 오래된 agent 와는 공통 version 이 없다. **그때 추정하지 않고 멈춘다**(아래).

---

# 어느 dialect 로 말할지는 교집합이 정한다

```text
active = operator 범위
       ∩ 살아 있는 writer agent 전부의 범위
       ∩ 살아 있는 reader agent 전부의 범위
```

**CR 당 하나다.** writer 와 reader 에 다른 dialect 를 섞지 않는다 — 섞으면 *"이 CR 은 지금 무슨 말을 하고 있나"* 에 답이 둘이 되고, 전환 중에 어느 쪽 의미로 읽어야 하는지 알 수 없다.

**범위는 연속이어야 한다.** `v1..v3` 은 되고 *"v1 과 v3 만"* 은 안 된다. 구멍이 있으면 교집합이 집합 연산이 아니라 목록 대조가 되고, 그 순간 이 규칙이 한 줄로 표현되지 않는다.

## 공통이 없으면 freeze 한다

```text
멈춘다     topology control · Desired 게시 · Pod 회수 · 워크로드 변경
계속한다   관측 · status · condition · 에러 로그
```

**모르는 채로 게시하는 것보다 멈추는 것이 낫다.** 잘못 해석된 지시는 PgBouncer 를 엉뚱한 backend 로 보내지만, 멈춤은 현재 구성을 유지한다 ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)).

**freeze 중에도 예외가 하나 있다.** 이미 승인된 image campaign 은 **호환되지 않는 agent 를 교체하기 위해** 대상 Deployment 의 agent image 만 patch 할 수 있다 ([upgrade.md](upgrade.md)).

> **contract 불일치가 새 campaign 을 시작시키지는 않는다.** 그러면 freeze 가 자기를 푸는 장치가 되고, 그 경로는 아무도 승인한 적이 없다.

### freeze 를 무엇이 푸는가 — `upgradePolicy` 가 정한다

**freeze 를 푸는 유일한 길이 agent 이미지 교체다.** 그래서 전부 막으면 영원히 안 맞는다 ([ADR 0019](decisions/0019-contract-mismatch-is-unblocked-by-upgrade-policy.md)).

| `upgradePolicy` | freeze 중에 |
|---|---|
| `none` | 아무것도 하지 않는다. 사용자가 `spec.agent.image` 를 고쳐야 풀린다 |
| `rollout` · `smart` | **topology 제어만 멈추고 업그레이드 축은 정책대로 돈다** |

`none` 이 예외인 이유는 그것이 *"이미지를 건드리지 마라"* 는 명시적 선택이기 때문이다.

**이 분기를 실행하는 것이 쓰기 권한 게이트의 `AgentImageOnly` 다** ([gates.md](gates.md)).

---

# 무엇으로 주고받나

```text
Desired   ConfigMap <cr>-<role> 의 data["desired.json"]
          operator 가 쓰고 agent 가 읽는다

Ack       Pod annotation "pgbouncer-aurora.io/ack"
          agent 가 자기 Pod 에 쓰고 operator 가 읽는다
```

**키 이름은 contract 가 소유한다.** 양쪽이 같은 문자열을 봐야 하므로 여기 말고 둘 자리가 없다.

## agent 는 자기 역할의 ConfigMap 하나만 watch 한다

```go
Watch:  ConfigMaps(ns).Watch(ctx, ListOptions{
            FieldSelector: "metadata.name=" + configMapName,
        })
```

**역할 하나의 Pod 전부가 같은 ConfigMap 을 공유한다.** 그래서 Pod 마다 폴링하는 것보다 훨씬 가볍다 — replica 가 늘어도 API 부하가 그만큼 늘지 않는다.

**끊기면 호출자가 다시 연다.** watch 는 서버가 언제든 닫으므로 재연결이 정상 경로다.

## 부재의 종류를 가른다

```text
ConfigMap 이 없다        ->  아직 게시된 것이 없다.  에러가 아니다
desired 키가 없거나 빈다  ->  같음
있는데 파싱이 안 된다     ->  **에러다**
```

**앞의 둘과 셋째가 다르다.** 앞은 *"아직 적용할 것이 없다"* 이고 셋째는 *"뭔가 잘못됐다"* 다 — 뭉개면 깨진 payload 를 *"게시 안 됨"* 으로 읽고 조용히 지나간다.

## ack 는 strategic-merge patch 로 쓴다

```go
PostAck: Pods(ns).Patch(ctx, podName, types.StrategicMergePatchType, patch)
         // metadata.annotations 의 그 키 하나만 건드린다
```

**그 annotation 하나만 건드리는 것이 요점이다.** 그래서 두 성질이 공짜로 나온다.

```text
교체된 Pod   ack 없이 시작한다.  이전 Pod 의 ack 를 물려받지 않는다
삭제된 Pod   자기 stale ack 를 가지고 사라진다
```

**Pod 가 그 상태를 소유한다.** operator 가 남의 ack 를 지우거나 옮길 자리가 없다.

## 권한

```text
agent      configmaps  get · watch      자기 역할의 것
           pods        patch            자기 Pod
operator   configmaps  get · list · watch · create · update
           pods        get · list · watch · patch
```

**agent 에 Secret 권한은 없다** — 마운트로 읽으므로 API 를 안 부른다([agent-config.md](agent-config.md)).

---

# wire

## operator 가 쓰는 것 — `Desired`

```yaml
contractVersion: 1
desiredGeneration: 8
role: reader
backendHosts: [db-0.example]
backendPort: 5432
applyMode: reload          # reload · reloadKill · pauseReloadResume · pauseReloadKillResume · resume
settings: {pool_mode: transaction, listen_port: "6432"}
databases: {"*": {load_balance_hosts: round-robin}}
users: {}
```

```go
// Role 은 이 프로젝트의 데이터플레인 둘이다.
// contract 가 소유하는 이유는 **wire 에 실리고 세 패키지가 다 쓰기 때문**이다 —
// observe·control·agent 가 전부 contract 를 import 할 수 있으므로 정의가 하나로 남는다
// ([boundaries.md](boundaries.md)).
type Role string

const (
    RoleWriter Role = "writer"
    RoleReader Role = "reader"
)

// Desired 는 operator 가 ConfigMap 에 쓰는 것이다.
type Desired struct {
    ContractVersion   int
    DesiredGeneration int64
    Role              Role
    BackendHosts      []string // 순서가 의미다 — load_balance_hosts 가 이 순서를 본다
    BackendPort       int32
    ApplyMode         ApplyMode
    SkipReloadAfterGeneration int64 // 0 이면 없음. 선택 필드 (아래)

    Settings  map[string]string
    Databases map[string]map[string]string
    Users     map[string]string
}

type ApplyMode string

const (
    ModeReload                ApplyMode = "reload"
    ModeReloadKill            ApplyMode = "reloadKill"
    ModePauseReloadResume     ApplyMode = "pauseReloadResume"
    ModePauseReloadKillResume ApplyMode = "pauseReloadKillResume"
    ModeResume                ApplyMode = "resume"   // 메소드가 아니라 회수다
)
```

앞 넷이 [메소드](agent.md)이고 **`resume` 은 메소드가 아니다.**

**agent 도 control 도 이 타입을 그대로 쓴다.** 같은 넷을 각자 자기 타입으로 두면 경계마다 변환이 생기고, 그 변환이 오타가 사는 자리가 된다 ([agent.md](agent.md)).

### TLS 강등은 `settings` 로 나간다 — 전용 필드가 아니다

Blue/Green 창 동안 `server_tls_sslmode` 를 낮춘다([bluegreen.md](bluegreen.md)). 그 값이 wire 를 타는 자리는 `settings` 다.

```text
Publication.ServerTLSMode 가 비었다      settings 의 사용자 값 그대로 나간다
Publication.ServerTLSMode 가 차 있다     settings["server_tls_sslmode"] 를 덮는다
```

**전환 값이 사용자 값보다 세다.** 안 그러면 강등이 일어나지 않고, 그 순간 backend 는 green IP 인데 인증서는 표준명 것이라 붙지 못한다.

**복원 명령이 따로 없다.** 창이 닫히면 `ServerTLSMode` 가 다시 비고, 그 다음 게시가 사용자 값을 싣는다 — **게시가 최종 상태형이므로 되돌리는 것도 게시 하나다.**

**전용 필드를 안 만드는 이유**는 agent 가 그것을 특별히 다룰 일이 없기 때문이다. 렌더는 `settings` 를 그대로 INI 로 옮기므로 **키 하나가 늘고 마는 것**이고, 전용 필드를 두면 agent 에 그 필드만을 위한 분기가 생긴다.

### `resume` 은 파일을 안 바꾸는 generation 이다

`RESUME` 은 [별도 지시로 온다](agent.md) — 설정 파일을 건드리지 않고 멈춘 것을 풀기만 한다.

```text
generation N     applyMode: pauseReloadResume    파일이 바뀐다
generation N+1   applyMode: resume               파일이 그대로다
```

**wire 에 이 값이 없으면 `RESUME` 을 지시할 방법이 없다.** `backendHosts` 가 그대로인 `reload` 로는 agent 가 *"풀라"* 를 읽어 낼 수 없다.

**`skipReloadAfterGeneration` 은 선택 필드다.** 직전 한방을 plain `reload` 로 정규화할 때 그 generation 을 적어 두면, agent 는 **같은 Pod 가 그 generation 을 실제로 적용했고 INI 와 userlist 가 둘 다 같을 때만** `RELOAD` 를 건너뛴다. 모르는 agent 는 한 번 더 `RELOAD` 하므로 **정확성이 아니라 비용만 달라진다** — 선택 필드가 될 수 있는 이유다.

## agent 가 쓰는 것 — `Ack`

```yaml
minSupportedContract: 1
maxSupportedContract: 2
appliedGeneration: 8
selfResumed: false               # 자가 해제가 일어났는가
```

```go
// Ack 는 agent 가 Pod annotation 에 쓰는 것이다.
type Ack struct {
    MinSupportedContract int   // 이 둘이 dialect 교집합을 만든다 (위)
    MaxSupportedContract int
    AppliedGeneration    int64 // 이것 하나가 수렴 판정이다 (아래)
    SelfResumed          bool  // 매니저가 green 개방을 검증 못 한 채 흘려보냈을 수 있다
                               // ([bluegreen.md](bluegreen.md))
}

**넷이 전부이고, 넷 다 판단이 실제로 쓴다.** 늘리려면 *"이 값이 달라지면 매니저가 다르게 행동하는가"* 에 답이 있어야 한다 — 없으면 [`state` 키](agent.md)로 간다.
```

### 게시 하나에 generation 하나

```text
generation 8   게시 하나.  "이 payload 를 적용하라" 는 지시 하나
               그 안에 필수 조각(파일 쓰기 · RELOAD)과
               최선 조각(PAUSE · KILL)이 들어 있다
```

**조각에 세대를 붙이면 조각 수만큼 세대가 생긴다.** `RELOAD` 도 `KILL` 도 자기 세대를 갖지 않는데 `PAUSE` 만 가질 이유가 없다.

**`RESUME` 은 조각이 아니라 게시다.** 매니저가 창을 닫기로 판단한 뒤에 내는 별도 지시이므로 [자기 generation 을 갖는다](#resume-은-파일을-안-바꾸는-generation-이다).

```text
generation N     applyMode: pauseReloadResume
generation N+1   applyMode: resume
```

**조각별 사실은 `ack` 가 담지 않는다.** 축이 둘이고 **키도 둘이다.**

```text
ack.appliedGeneration   필수 조각 성공 후 최선 조각을 시도했는가   판단 입력
state                   그중 어느 최선 조각이 실패했나            표시
```

**판단이 쓰는 것과 사람이 보는 것을 같은 키에 담지 않는다.** `ack` 는 바뀌면 reconcile 을 깨우므로([agent.md](agent.md)), 표시 값이 거기 있으면 **판단이 안 쓰는 변화에 틱이 깨어난다.**

### `appliedGeneration`은 필수 조각의 성공과 최선 조각의 시도를 뜻한다

**필드를 늘려 실제 멈춤을 따로 증명하지 않는다.** 대신 **그 세대를 읽은 Pod는 부팅이든 아니든 필수 조각을 성공시키고 최선 조각을 시도한다** ([agent.md](agent.md)).

```text
suspend 세대 8 을 읽었다  ->  설정 파일 쓰기 · RELOAD 성공
                           ->  PAUSE · KILL 시도. 실패는 state 에 기록
                           ->  8 을 ack
```

PgBouncer는 **`PAUSE`를 parse하면 pause 상태를 먼저 설정하고** 기존 transaction·session이 빠질 때까지 응답을 보류한다. agent는 그 응답이나 `SHOW STATE` 확인을 ack 조건으로 삼지 않는다. dial·write·permission·command 오류를 포함한 `PAUSE` 실패는 `state`에 남기되, best-effort 조각이므로 generation 수렴을 막지 않는다.

> 이전 초안은 init marker 가 `appliedGeneration` 을 seed 하게 두어, **파일을 렌더한 것과 절차를 밟은 것이 같은 숫자로 표현됐다.** 그러면 hold 중에 부팅한 Pod 가 멈추지 않고 *"멈췄다"* 고 답한다 ([agent-config.md](agent-config.md)).

**`SHOW STATE` 를 판단 입력으로 올리지 않는다.** 그쪽은 1분 주기 표시이고([agent.md](agent.md)), 판정이 그것을 기다리면 전환이 분 단위가 된다.

**범위가 둘인 것이 교집합을 가능하게 한다**(위). 하나만 쓰면 *"이 agent 가 무엇까지 알아듣나"* 를 알 수 없어 operator 가 항상 최소값으로 말하게 된다.

**적용된 host 목록과 적용한 contract version 은 여기 없다.** 둘 다 `appliedGeneration` 이 이미 답하는 것을 다시 말할 뿐이다 — **그 세대를 적용했다면 그 세대의 host 를 그 세대의 dialect 로 적용한 것이다.**

그래도 사람은 보고 싶어 하므로 [`state` 키](agent.md)로 간다. **거기서 둘이 어긋나 있으면 그것이 곧 agent 버그**이고, 매니저가 그것으로 다르게 행동할 일은 없다.

**최선 조각의 실패도 여기 없다.** `KILL`·`PAUSE` 가 실패해도 **매니저가 다르게 행동하지 않는다** — 전환은 그대로 진행된다([agent.md](agent.md)). 판단이 안 쓰는 값을 판단 입력 키에 두면 그것이 바뀔 때마다 reconcile 이 깨어난다.

### `state` 를 두지 않는다

이전 초안은 `ready`·`applying`·`holding`·`error` 를 실었다. **`agent.md` 와 정면으로 부딪혔고 그쪽이 맞다.**

**매니저는 자기가 어떤 세대를 보냈는지 알지만, suspend 세대의 ack를 실제 `holding` 증명으로 읽지 않는다.** Ack는 필수 조각의 적용과 `PAUSE` 시도까지만 뜻한다. 실제 pause 상태는 [`SHOW STATE`가 표시용으로 가져간다](agent.md).

`error` 는 상태가 아니라 **사실**이다. 무엇이 실패했는지는 `state` 키가 담고, `state: error` 하나로 뭉개면 *"무엇이"* 가 사라진다.

**범위를 둘로 쓰는 것이 교집합을 가능하게 한다.** 하나만 쓰면 *"이 agent 가 무엇까지 알아듣나"* 를 알 수 없어 operator 가 항상 최소값으로 말하게 된다.

**옛 ack 의 `supportedContractVersion` 하나짜리는 `v1..v1` 로 정규화한다.** version 이 아예 없는 payload 는 `v1` 로 읽는다. **새 operator 는 언제나 명시해 발행한다** — 읽을 때만 관대하다.

---

# `RuntimeSettings` 가 여기 있는 이유

```go
type RuntimeSettings struct {
    ListenAddr     string
    ListenPort     int32
    UnixSocketDir  string
    UnixSocketMode string // 네 자리 8진수
    AuthFile       string
}
```

**operator 와 agent 가 같은 값을 봐야 한다.**

```text
operator   컨테이너 포트 · Service targetPort · 볼륨 경로
agent      pgbouncer.ini · admin 소켓 경로
```

어긋나면 **PgBouncer 가 Service 가 가리키지 않는 데서 listen 한다.** 아무 에러도 나지 않고 트래픽만 안 간다.

이것이 *"둘이 함께 아는 것"* 의 정의에 정확히 들어맞으므로 `contract` 에 산다. 워크로드 렌더와 INI 렌더가 **같은 helper 를 부른다**([workload.md](workload.md) · [agent-config.md](agent-config.md)).

---

# version 분기는 두 곳에만 둔다

```text
internal/contract   버전별 스키마 · 인코더 · 디코더 · 검증
internal/control    관측된 capability 로 active 를 고른다. 그 뒤로는 version 을 모른다
internal/apply      고른 dialect 로 게시한다
internal/agent      받은 dialect 로 디코드하고 그 version 의 순서를 실행한다
```

> **`if version == 2` 를 control · apply · runtime 에 퍼뜨리지 않는다.**

퍼지면 version 하나를 늘릴 때 손대야 할 자리가 시나리오 수만큼 늘고, **그중 하나를 빠뜨리면 그 시나리오만 옛 의미로 돈다.** 경계에서 한 번 고르고 안쪽은 version 을 모르는 것이 이 규칙의 전부다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestContract_GoldenDesired` | wire 가 조용히 바뀌지 않는다 |
| `TestContract_GoldenAck` | 같음 |
| `TestContract_ActiveIsIntersection` | 교집합이 CR 당 하나 |
| `TestContract_RangeMustBeContiguous` | 구멍 있는 범위를 거부한다 |
| `TestContract_NoCommonVersionFreezes` | 게시와 회수가 멈추고 관측은 계속된다 |
| `TestContract_LegacyAckNormalizes` | 하나짜리 ack 이 `v1..v1` 이 된다 |
| `TestContract_UnknownFieldIsIgnored` | 필드 추가가 새 version 을 요구하지 않는다 |
