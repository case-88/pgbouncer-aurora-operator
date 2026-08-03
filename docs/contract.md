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
appliedContractVersion: 1
appliedGeneration: 8
backendHosts: [db-0.example]     # 실제로 적용된 것
failures: [kill]                 # KILL/PAUSE 가 실패했으면. 없으면 빈 목록
selfResumed: false               # 자가 해제가 일어났는가
```

```go
// Ack 는 agent 가 Pod annotation 에 쓰는 것이다.
type Ack struct {
    MinSupportedContract   int
    MaxSupportedContract   int
    AppliedContractVersion int
    AppliedGeneration      int64
    BackendHosts           []string // 실제로 적용된 것
    Failures               []string // KILL/PAUSE 가 실패했으면. 없으면 빈 목록
    SelfResumed            bool
}
```

**범위가 둘인 것이 교집합을 가능하게 한다**(위). 하나만 쓰면 *"이 agent 가 무엇까지 알아듣나"* 를 알 수 없어 operator 가 항상 최소값으로 말하게 된다.

**`Failures` 가 문자열 목록인 이유**는 최선 조각의 실패가 **사실**이기 때문이다 ([agent.md](agent.md)). 실패가 완료를 막지 않으므로 이 값이 비어 있지 않아도 `AppliedGeneration` 은 채워진다.

### `state` 를 두지 않는다

이전 초안은 `ready`·`applying`·`holding`·`error` 를 실었다. **`agent.md` 와 정면으로 부딪혔고 그쪽이 맞다.**

**매니저는 자기가 어떤 세대를 보냈는지 안다** — suspend 세대에 대한 ack 가 곧 `holding` 이다. 중복이고, 그 이름은 [`SHOW STATE` 가 가져간다](agent.md).

`error` 는 상태가 아니라 **사실**이다. 무엇이 실패했는지가 `failures` 에 담기고, `state: error` 하나로 뭉개면 *"무엇이"* 가 사라진다.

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
