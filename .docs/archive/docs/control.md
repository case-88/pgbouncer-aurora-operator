# control — 판단

**이 문서가 답하는 질문**: 틱 하나가 무엇을 받아 무엇을 내놓는가.

장르: 설계 · 수명: 리팩터링 시

대응: `internal/control/`

시나리오별 규칙은 각 시나리오 문서가, 게이트 임계값은 [gates.md](gates.md)가, 무엇이 남는지는 [state.md](state.md)가 정한다. 이 문서는 **판단의 입출력 모양**만 다룬다.

---

## 입구는 하나다

```go
func Decide(snap Snapshot, now time.Time) Decision
```

시계도, 네트워크도, Kubernetes도 없다. 같은 입력에 항상 같은 출력이 나온다 ([ADR 0008](decisions/0008-control-boundary-is-a-signature.md), E1).

**export 하는 함수는 `Decide` 하나다.** 시나리오 판정 함수가 소문자이므로 runtime이나 apply가 그것을 부를 **방법이 없다** ([boundaries.md](boundaries.md)).

**데이터 타입은 경계를 건너는 만큼 export 한다** — `Snapshot` · `Decision` · `ObservationPlan` 과 그 안의 것들 ([ADR 0017](decisions/0017-control-exports-are-four.md)).

## `Snapshot` — 조립이 복사해 넣는 것

```go
// Snapshot 은 캐시와 CR 의 값 복사본이다. 틱 내내 바뀌지 않는다.
// 필드는 전부 control 소유 타입이다 — observe 타입이 여기 들어오면
// control 이 observe 를 import 하게 되고 방향이 뒤집힌다 (E1).
type Snapshot struct {
    Spec    SpecFacts      // 병합·검증까지 끝난 사용자 spec
    Cursor  CursorFacts    // CR status 에서 읽은 커서. 내구 상태
    Collect CollectFacts   // 커서 밖의 내구 사실. 아래
    Cadence CadenceFacts   // 주기와 예산. 아래

    Topology map[Lane]*TopologyFacts // discovery 결과
    Probes   []ProbeFacts            // 구독 하나에 하나
    BlueGreenMetadata *BlueGreenMetadataFacts // 함수 결과. green 우선으로 고른 하나
    RDS       *RDSFacts  // 이 CR 의 RDS 관측
    Kube     *KubeFacts              // 워크로드·게시물·manager
    Resolve  map[string]ResolvedName // 이름 -> 지금 그 이름이 가리키는 IP

    UpgradeWindowOpen bool // 벽시계 스케줄러가 준 허가 edge
}
```

**`nil` 은 미관측이다.** zero 값을 쓰면 *"관측했고 결과가 비었다"* 와 구별되지 않는다 ([observe-cache.md](observe-cache.md)).

### `now` 는 여기 없다

`Decide(snap, now)` 가 따로 받는다. **넣으면 `Snapshot` 하나로 두 번 판단할 때 시각이 따라와** *"같은 입력에 같은 출력"* 이 시각까지 포함한 말이 된다 — 재생 테스트가 시각을 손대지 못한다.

### 주기가 왜 입력인가

```go
type CadenceFacts struct {
    Discovery, Monitor time.Duration // 지금 모드의 값
    StableTick, FastTick time.Duration
    SwitchTimeout, SwitchResumeTimeout time.Duration
    SelfResumeAfter time.Duration
}
```

control 이 *"이 관측이 낡았는가"* 를 판정하려면 **정상 주기를 알아야 한다.** 밖에서 읽으면 순수성이 깨지므로 인자로 들어온다.

```go
// SpecFacts 는 CR spec 중 판단이 쓰는 것만 추린 것이다.
type SpecFacts struct {
    Valid  bool            // 검증을 통과했는가
    Reject []SpecRejection // Valid=false 일 때 무엇이 왜 거절됐는가

    // 조작을 가르는 두 축 — applyMode 를 고르는 데 쓴다
    DropOldWriterConnections bool
    DropBlueConnections      bool
    SuspendBlueWrites        bool

    BlueGreenEnabled bool
    BackendPort      int32  // spec.discovery.port

    UpgradePolicy string // None · Rollout · Smart
    AgentImagePin string // spec.agent.image. 비면 leader 이미지를 쓴다
}

type SpecRejection struct {
    Path   string // 거절된 필드의 경로. 사용자가 고칠 자리를 가리킨다
    Reason string
}
```

**`SpecFacts` 가 control 소유인 이유**는 `Snapshot` 의 필드이기 때문이다. 채우는 것은 `apply.Merge` 지만([workload.md](workload.md)), 타입이 apply 에 있으면 **조립이 apply 를 import** 하게 된다 ([boundaries.md](boundaries.md)).

**k8s 타입이 하나도 없는 것이 그것을 가능하게 한다.** 전부 bool·string·int32 다 — `PodSpec` 이 하나라도 있으면 이 자리에 못 둔다.

### 번역 — 관측 타입에서 무엇을 버리는가

**전부 옮기면 번역이 이름만 바꾸는 일이 된다.** 판정에 안 쓰는 필드를 빼는 것이 이 경계의 값이다.

**축 타입은 값까지 여기 있어야 한다.** `Outcome == RDSSuccess` 를 쓰려면 그 이름이 control 에 있어야 하고, observe 에 두면 control 이 observe 를 import 한다.

```go
// 아래 축 넷은 control 이 소유한다. 계획에 실려 나가거나 판정이 값을 비교하므로
// observe 에 두면 control 이 observe 를 import 하게 된다 ([boundaries.md](boundaries.md)).
type Lane string
type Coordinate string
type ObservationSource string
type SwitchStatus string      // Blue/Green 함수의 상태 어휘
type DeploymentStatus string  // RDS 배포의 상태 어휘. 위와 다른 타입이다 (E1)
type RDSOutcome string

const (
    // source 는 평상시부터 언제나 있고, greenTarget 은 Blue/Green 때만 생긴다.
    // source 이름을 안 바꾸는 것이 요점이다 — 바꾸면 구독 키가 달라져
    // 준비모드 진입에 멤버마다 워커가 재기동된다 ([bluegreen.md](bluegreen.md)).
    LaneSource Lane = "source"      // 지금 쓰는 클러스터
    LaneTarget Lane = "greenTarget" // Blue/Green 전환 대상

    CoordEndpoint Coordinate = "endpoint" // 인스턴스 엔드포인트 이름
    CoordIP       Coordinate = "ip"       // 그 이름이 가리키던 IP

    SourceLive   ObservationSource = "live"
    SourceCached ObservationSource = "cached"

    // 판정이 이 값들을 비교하므로 값도 여기 있어야 한다 ([observe-rds.md](observe-rds.md)).
    RDSSuccess RDSOutcome = "Success"
    RDSSkipped RDSOutcome = "Skipped" // 돌 필요가 없었다
    RDSTimeout RDSOutcome = "Timeout"
    RDSFailed  RDSOutcome = "Failed"
)

type TopologyFacts struct {
    Checked    bool
    From       contract.Role // writer | reader 엔드포인트 중 어느 쪽이 답했나
    ObservedAt time.Time
    Source     ObservationSource // live | cached
    Writer     string
    Readers    []string
    Endpoints  map[string]string
    Port       int32

    // 지금 목록에 없는 멤버와 누적. 정제가 missing 게이트를 여기서 센다.
    Missing map[string]MissingFacts
}

type MissingFacts struct {
    Since time.Time
    Count int
}

type ProbeFacts struct {
    Key        SubscriptionKey
    Reachable  bool
    ReadOnly   bool
    InRecovery bool
    Identity   string
    Since      time.Time   // 이 상태가 시작된 시각
    Count      int         // 연속 관측 수
    Edges      []EdgeFacts // ReadOnly 전이 판정용
    StartedAt  time.Time
    ObservedAt time.Time
}

// EdgeFacts 는 전이 판정에 쓰는 것만 남긴 샘플이다.
// observe 의 `Edge` 는 `HostCheck` 를 통째로 나르지만(디버깅), 판정이 보는 것은 다섯뿐이다.
type EdgeFacts struct {
    At        time.Time
    Reachable bool
    ReadOnly  bool
    Identity  string // 그 샘플에 답한 인스턴스. 아래
}

// **`Identity` 를 버리지 않는 이유는 자르는 주체가 control 이기 때문이다.**
// 캐시는 대상이 바뀌어도 버퍼를 비우지 않고 *"섞이는 것이 걱정이면 읽을 때
// 끊는다"* 로 미룬다 ([observe-probe.md](observe-probe.md)). 읽는 쪽이 control
// 이므로 자를 재료를 여기서 잃으면 그 규칙이 성립하지 않는다.

type BlueGreenMetadataFacts struct {
    Checked    bool
    Capable    bool
    Status     SwitchStatus
    TargetEndpoint string
    TargetPort     int32
    ObservedAt time.Time
}

// RDSFacts 는 시간축이 둘이다 — 마지막 **시도**와 마지막 **성공**.
// 하나로 접으면 10:00 성공 그림이 10:01 실패 시각을 달고 나와,
// StartedAt > After 가 거짓으로 통과한다.
type RDSFacts struct {
    LatestAttempt RDSAttemptFacts
    LastSuccess   *RDSSuccessFacts // nil 이면 아직 한 번도 없다
}

// RDSAttemptFacts 는 마지막 시도다. 표시와 진단이 쓴다.
type RDSAttemptFacts struct {
    Outcome    RDSOutcome
    StartedAt  time.Time
    ObservedAt time.Time
}

// RDSSuccessFacts 는 마지막 성공 그림이다. **판정이 쓰는 것은 이쪽뿐이다.**
type RDSSuccessFacts struct {
    StartedAt  time.Time // 이 회차가 시작한 시각. 요청 뒤에 시작했는지를 이걸로 본다
    ObservedAt time.Time
    FromCache  bool
    Cluster    *ClusterFacts             // 이 CR 의 것 하나
    Instances  map[string]InstanceFacts  // 그 클러스터의 멤버만
    BlueGreen  *BlueGreenDeploymentFacts // 이 CR 의 것 하나
}

type ClusterFacts struct {
    Identifier     string
    WriterEndpoint string
    ReaderEndpoint string
    Port           int32
    Writer         string   // IsClusterWriter 인 멤버
    Members        []string // 정렬된다
}

// InstanceFacts 는 판정이 쓰는 것만 남긴다 — RDS 가 주는 상태 값은 수십 개인데
// 우리가 아는 것은 `deleting` 하나뿐이므로 문자열을 나르지 않고 접어서 든다.
type InstanceFacts struct {
    Endpoint string
    Port     int32
    AZ       string // zone aware 가 읽는다 ([reader.md](reader.md)). 지금은 소비자가 없다

    // 아래 셋은 판정이 안 쓴다. report 로 나간다 ([crd.md](crd.md)).
    DBI    string // DbiResourceId — 이름이 옮겨 다녀도 물리를 따라간다
    Class  string // DBInstanceClass
    Status string // RDS 원문 그대로. 판정이 아는 값은 deleting 하나다
}

type BlueGreenDeploymentFacts struct {
    Checked                 bool
    Exists                  bool // Checked=true 일 때만 사실이다
    DeploymentIdentifier    string
    TargetClusterIdentifier string
    TargetWriterEndpoint    string
    TargetReaderEndpoint    string
    TargetPort              int32
    Status                  DeploymentStatus
    Partial                 bool // 그림이 덜 맞춰졌다

    // 아래 셋은 판정이 안 쓴다. report 로 나간다 ([crd.md](crd.md)).
    CreateTime time.Time
    Tasks      []BlueGreenTask
    Members    map[string][]string // 클러스터 -> 인스턴스 이름. source 와 target 둘
}

// BlueGreenTask 는 Tasks[] 한 건이다. 판정에 쓰지 않는다 —
// 준비가 어디까지 갔는지를 사람이 보는 값이고, report 로 나간다.
type BlueGreenTask struct {
    Name   string
    Status string
}

type KubeFacts struct {
    Checked    bool // false 면 아래는 무의미하다. 빈 것과 못 읽은 것을 가른다
    ObservedAt time.Time
    Pods       map[contract.Role][]PodFacts
    Deployment map[contract.Role]DeploymentFacts
    Published  map[contract.Role]PublishedFacts
    Manager    ManagerFacts
}

type PodFacts struct {
    Name      string
    UID       string // 회수는 UID 로 지운다 ([upgrade.md](upgrade.md))
    Ready     bool
    Deleting  bool
    CreatedAt time.Time
    HasAck    bool
    Ack       contract.Ack

    // 이 Pod 가 실제로 무엇으로 도는가. 이미지 rollout 이 이것으로 수렴을 본다
    AgentSidecarImage string

> **agent 의 표시용 annotation 둘은 여기 없다.** `Snapshot` 에 없으므로 판단은 볼 방법이 없고([observe-kube.md](observe-kube.md)), CR status 도 거치지 않는다.

type DeploymentFacts struct {
    Exists             bool
    DesiredReplicas    int32
    ReadyReplicas      int32
    UpdatedReplicas    int32 // 새 template 으로 갈아탄 수. 롤아웃 완료 판정 (아래)
    Generation         int64
    ObservedGeneration int64
    AgentInitImage     string
    AgentSidecarImage  string
}

type PublishedFacts struct {
    Exists      bool
    HasDesired  bool
    Desired     contract.Desired
    PublishedAt time.Time // 없으면 zero — 그 역할의 회수를 통째로 건너뛴다
}

type ManagerFacts struct {
    Observed       bool
    Ready          bool
    Image          string
    LatestRevision bool
}
```

**무엇을 버렸는지가 이 절의 요점이다.**

| 버린 것 | 왜 |
| --- | --- |
| `DiscoveryEntry.Rows` | 원본 행이다. **판정은 이미 끝났고** 설명은 표시의 일이다 |
| `Err` 문자열 전부 | 조회가 실패했다는 사실은 `Checked=false` 가 이미 나른다 ([observe.md](observe.md)). 문자열은 사람이 볼 것이다 |
| `Latency` | 운영 표시다. 판정이 쓰지 않는다 |
| `RDSInstance.Status` 를 `bool` 로 접는 것 | 접은 값과 원문을 둘 다 들면 **같은 사실이 두 필드**가 된다. 원문 하나만 남기고 판정이 `deleting` 과 비교한다 |
| `BlueGreenSwitchoverRelation` | 쌍은 라우팅에 쓰지 않는다 ([bluegreen.md](bluegreen.md)) |
| `Level` · `HostCheck` | `ProbeFacts` 가 `Since`·`Count` 를 평평하게 들고, 엣지는 넷만 남긴다 |
| `DeploymentObservation` 의 `AvailableReplicas` | `ReadyReplicas` 와 겹친다. `minReadySeconds` 를 안 쓰므로 둘이 같다 |
| `ManagerObservation.Err` | 실패 여부는 `Observed=false` 가 나른다 |

**버린 것은 전부 `report` 로 간다** — 사람이 볼 자리는 있어야 한다 ([crd.md](crd.md)).

### 번역 타입이 관측 타입을 재사용하지 않는다

**이름이 비슷해도 다른 타입이다.** `RDSInstance`(observe) 와 `InstanceFacts`(control) 는 필드가 다르고, `Edge` 와 `EdgeFacts` 도 다르다.

재사용하면 **위 표가 거짓말이 된다** — 버린다고 적어 놓고 구조체를 그대로 넘기면 아무것도 안 버린 것이다. 그리고 control 이 observe 를 import 하게 되어 방향이 뒤집힌다 ([boundaries.md](boundaries.md), E1).

**축 타입(`Lane`·`Coordinate`·`SwitchStatus`·`DeploymentStatus`·`RDSOutcome`)은 control 이 소유하고 observe 가 그것을 쓴다.** 판정이 값을 비교하는 것들이고, 계획에 실려 나가는 것도 있다 — `SubscriptionKey` 를 control 이 갖는 것과 같은 이유다.

### 표시값은 들어오지 않는다 — E1

`status.report` 는 **조립이 `Snapshot` 에 넣지 않는다.** 그러므로 control 은 그것을 볼 방법이 없다 ([crd.md](crd.md)의 `report`).

강제를 *"`Decision` 에서 빼는 것"* 이 아니라 **`Snapshot` 에 안 넣는 것**으로 하는 이유는, 빼는 쪽은 나중에 누가 다시 넣을 수 있지만 **없는 것은 읽을 수가 없기** 때문이다.

## 틱 하나는 정제부터 시작한다

```text
Snapshot
   │
   ▼  evidence(snap, now)          1차 정제 — 순수
evidenceSet
   │
   ▼  정제가 주도권을 고른다
   │
   ▼  bluegreen | writer | reader     ← **셋 중 하나만 돈다**
   │
   ▼  워크로드 · 업그레이드 · 회수      ← topology 와 축이 다르다. 늘 돈다
Decision
```

**정제는 [evidence.md](evidence.md)가 갖는다** — `evidenceSet` 과 그 안의 타입 전부, 게이트를 한 번만 세는 이유, 주도권, monitor 거부권이 거기 있다. 이 문서는 그 앞뒤 — `Decide` 의 입출력 모양 — 만 다룬다.

**여기서 알아야 할 것은 하나다.** 시나리오 판정 함수는 `Snapshot` 을 인자로 받지 않는다.

```go
func decideWriter(ev evidenceSet, cur *cursor, now time.Time) topology
```

**반환 타입 `topology` 는 [evidence.md](evidence.md)가 소유한다** — 게시·커서·RDS 요구·다음 틱 넷이고, `Decision` 이 아니다.

**빼는 것이 강제 장치다** — 원시 관측을 볼 방법이 없으면 게이트를 다시 셀 방법도 없다 (E1).

---

## `Decision` — 이 틱에 무엇을 할 것인가

```go
type Decision struct {
    Workload    bool                 // 워크로드를 맞출 것인가. 무엇으로는 여기 없다 (아래)
    AgentImage  map[contract.Role]AgentImages // 이미지 쓰기 권한을 받은 역할만
    Reclaim     []Reclaim            // 지울 Pod. 비어 있으면 아무것도 안 지운다
    Publish     map[contract.Role]Publication // backend host. 역할마다 하나
    Status      StatusWrite          // CR 에 쓸 것 — 커서와 표시
    Observation ObservationPlan      // 워커 집합이 이래야 한다
    RefreshRDS  *RDSRefresh          // RDS 갱신을 당긴다. nil 이면 안 당긴다 (아래)
    Gate        Gate                 // 이번 틱에 무엇이 나갔나 (gates.md)
    NextTick    time.Duration        // 다음 틱까지
}

// AgentImages 는 그 역할의 컨테이너 이미지 둘이다.
type AgentImages struct {
    Init    string
    Sidecar string
}

// Reclaim 은 지울 Pod 하나다. 안전 규칙은 [upgrade.md](upgrade.md)가 갖는다.
type Reclaim struct {
    Role contract.Role
    Name string // 로그와 표시용
    UID  string // **이것이 여전히 맞을 때만 지운다** — 같은 이름의 교체 Pod 를 죽이지 않는다
}

// Publication 하나가 ConfigMap 하나가 된다.
type Publication struct {
    Generation int64      // control 이 매긴다. 단조 증가
                         // **쓸지는 apply 가 정한다** — 같은 payload 면 안 쓴다 ([workload.md](workload.md))
    Hosts      []string   // 순서가 **결정적**이어야 한다 (workload.md 의 비교)
    Port       int32
    Mode       contract.ApplyMode // 메소드 넷 + resume
    SkipReloadAfter int64 // 0 이면 없음. contract.md 의 선택 필드

    // Blue/Green 창 동안만 사용자 값을 낮춘다. 빈 값이면 사용자 설정 그대로다
    // ([bluegreen.md](bluegreen.md)).
    ServerTLSMode string
}

// StatusWrite 는 CR 에 쓸 것 전부다. 커서와 표시가 한 쓰기에 담긴다.
type StatusWrite struct {
    Cursor  CursorFacts  // 다음 틱의 판단 입력
    Collect CollectFacts // 커서 **밖**의 내구 사실. 아래
    Report  ReportFacts  // 사람이 보는 것. control 은 만들기만 하고 읽지 못한다
}

// CollectFacts 는 다시 얻기 느려 기억해 두는 것이다 ([crd.md](crd.md)).
// **커서와 수명이 다르다** — 커서의 종착 기록은 다음 전환이 덮고 이것은 남는다.
type CollectFacts struct {
    BlueGreen *BlueGreenCollect // 지금 보고 있는 배포. nil 이면 없다 (아래)
    LastDeployment string // 우리가 이미 처리한 Blue/Green ([state.md](state.md))
    AgentRollout *AgentRollout // 승인된 agent rollout. nil 이면 없다 ([upgrade.md](upgrade.md))
}

// BlueGreenCollect 는 식별자와 목록을 **한 값으로** 든다.
// 나누면 "이 목록이 어느 배포 것인가" 를 잃는다 ([crd.md](crd.md)).
type BlueGreenCollect struct {
    DeploymentIdentifier string

    // **그 목록을 어느 좌표에서 모았나.** 셋이 한 값이어야 울타리가 성립한다 (아래)
    TargetWriterEndpoint string
    TargetMembers        []string
}

// AgentRollout 은 **무엇을 어떤 방식으로 하도록 승인했는가**다.
// **이것은 업그레이드 축의 커서다** — 사건에 붙고, 다음 틱이 읽어 판단에 쓰고,
// 수렴하면 지운다. `transition` 에 못 사는 이유는 축이 달라 동시에 돌기 때문이다
// ([crd.md](crd.md)). 그래서 커서 규율이 여기에도 걸린다 (아래).
// 이미지만 저장하면 rollout 도중 spec 의 정책이 바뀔 때 어느 쪽을 따를지 알 수 없다.
// 진행도(어느 역할까지 갔나)는 관측으로 복원하므로 여기 없다 ([upgrade.md](upgrade.md)).
//
// **ImagePin 이 따로 있는 이유는 재시작이다.** Image 만 저장하면 그 값이
// 사용자가 못 박은 것인지 leader 기본값인지 구별할 수 없어, 나중에
// `spec.agent.image` 가 비었을 때 *"핀을 풀었다"* 와 *"원래 없었다"* 를 가를 수 없다.
// bool 로 접으면 어느 값이었는지를 잃어 취소 판정을 재현하지 못한다.
type AgentRollout struct {
    Image  string
    Policy string // 승인 시점의 upgradePolicy. 그대로 유지한다

    // 승인 시점의 `spec.agent.image` **원문**. 빈 문자열이면 사용자가 안 적었고
    // Image 는 leader 기본값에서 온 것이다.
    ImagePin string
}
```

### `Collect` 는 시나리오가 만들지 않는다

**주도권을 가진 시나리오 하나만 도는데**(위) `Collect` 의 세 값은 **축이 다르다.** `topology` 반환값에 넣으면 그 틱에 안 돈 시나리오의 값이 사라진다.

```go
// Decide 안에서 topology 와 나란히 돈다. 커서와 무관하게 **언제나** 실행된다.
func reduceCollect(ev evidenceSet, prev CollectFacts, cur *Cursor) CollectFacts
```

```text
새 배포 D 를 본다                 BlueGreen 을 {D, 그때의 멤버} 로 만든다
같은 D 의 멤버가 바뀐다            TargetMembers 만 갈아 끼운다
다른 배포 E 가 보인다              묶음을 통째로 E 것으로 바꾼다
FAILED · 부재(조회 성공)            그 배포의 묶음이면 지운다.  LastDeployment 는 안 건드린다
조회 실패                          아무것도 안 한다.  부재로 읽지 않는다
커서가 D 를 **게시하고** 끝냈다      LastDeployment=D.  묶음은 **D 것일 때만** 지운다
```

### 종료 사건은 신원이 맞을 때만 묶음을 건드린다

**커서와 관측이 서로 다른 배포를 보고 있을 수 있다.**

```text
t0  D 로 Switch 진입.  커서에 D 를 박는다
t1  D 의 스위치오버가 끝나고, 운영자가 D 를 지우고 E 를 새로 만든다
t2  관측이 E 를 본다        ->  BlueGreen 묶음이 E 것이 된다
t3  우리는 아직 D 를 마무리 중.  커서가 Settle/Done 에서 끝난다  ->  D 를 끝냈다
```

여기서 묶음을 그냥 지우면 **시작도 안 한 E 의 울타리를 지운다.**

```text
지금 묶음이 D 것    LastDeployment=D · 묶음을 지운다
지금 묶음이 E 것    LastDeployment=D 만 쓴다.  묶음은 E 그대로
묶음이 이미 없다     LastDeployment=D 만 쓴다
```

**두 필드가 답하는 것이 다르다.** `LastDeployment` 는 *"D 를 이미 처리했다"* 라 지금 무엇이 보이든 참이고, `BlueGreen` 은 *"지금 무엇이 관측되나"* 라 **남의 것을 지우면 안 된다.**

#### 쓰는 쪽만 있으면 소용이 없다

**관측을 받을 때 이 값을 읽어 막는다.**

```text
관측된 배포 == LastDeployment
    -> BlueGreenCollect 를 다시 만들지 않는다
    -> 새 Blue/Green 커서를 열지 않는다
```

**AWS 는 끝난 배포를 한동안 계속 돌려준다.** 읽는 울타리가 없으면 방금 마무리한 그것이 **다음 틱에 새 전환으로 다시 열린다** — 기록하는 이유가 통째로 사라진다.

**취소·실패도 같다.** D 가 실패했다고 E 의 묶음을 지우지 않는다.

### AWS 의 `COMPLETED` 로 끝내지 않는다

**AWS 가 끝난 것과 우리가 끝난 것이 다르다.**

```text
RDS COMPLETED    스위치오버는 끝났다
                    -> 아직 Resume 도 Settle 도 남아 있을 수 있다
                    -> 아직 agent 의 generation ack 을 기다리는 중일 수 있다
```

**여기서 checkpoint 를 지우면 마무리에 필요한 target 좌표를 잃는다.** 그리고 `LastDeployment` 의 뜻은 *"operator 가 이미 처리한 배포"* 이므로([state.md](state.md)) AWS 의 상태로 쓰면 **처리하지 않은 것을 처리했다고 적는다.**

**쓰는 자리는 커서가 끝나는 그 틱이다** — `Settle/Done` 완주든 게시 뒤 강행 종료든, `EndedAt` 이 찍히는 자리에서 함께 쓴다 ([bluegreen.md](bluegreen.md)).

```go
// 커서가 어떻게 바뀌는지를 함께 받는다. **별도 종료 사건 값을 만들지 않는다.**
func reduceCollect(ev evidenceSet, prev CollectFacts, cur *Cursor) CollectFacts
```

```go
// 이 커서가 그 배포를 소모했는가. 순수 함수 하나면 충분하다.
func consumesDeployment(c *Cursor) bool
```

```text
c.BlueGreen != nil  이고  c.EndedAt != 0
    Published 에 Receipt 이 있다   ->  소모했다.  DeploymentIdentifier 를 쓴다
    없다                          ->  취소다.  LastDeployment 를 안 건드린다
```

**기준이 "완주했나" 가 아니라 "게시했나" 다.** 완주만 기록하면 **강행 종료가 빠진다.**

```text
D 가 Settle/Started 에서 만료   ->  EndedAt 은 찍히지만 Settle/Done 이 아니다
                                   -> LastDeployment 에 D 가 없다
그 뒤 writer 전환이 종착 기록을 덮는다
AWS 에 D 가 아직 보인다
   -> D 가 **새 Blue/Green 으로 다시 열린다**
```

강행 종료는 *"전환이 없었다"* 가 아니라 *"게시한 것을 마무리하고 닫았다"* 다. 그러니 **처리한 것으로 남아야 한다.**

```text
Settle/Done 정상 완주        기록한다
게시 뒤 강행 종료             필수 복구 게시를 마친 뒤 기록한다
Suspect · Confirm 취소       게시한 것이 없다.  기록하지 않는다
```

**게시 여부는 `Published` 가 답한다.** 어느 역할에든 `Receipt` 이 있으면 게시한 것이다 — 별도 플래그를 두지 않는다.

**복구 게시를 마친 뒤에 기록하는 것이 중요하다.** 표준명 강행 게시가 나가기 전에 처리로 적으면, 그 사이에 죽었을 때 **아무도 마무리하지 않은 채 다시 열리지도 않는다.**

**이름에 `Completed` 가 없는 이유가 이것이다.** 완주와 강행을 함께 담으므로 *"우리가 다룬 마지막 배포"* 가 맞는 말이다.

**직전 커서를 따로 받을 필요가 없다.** 끝난 커서가 그 자리에 남으므로 **이번 틱의 커서 하나**만 보면 된다 — 인자가 둘이면 *"직전에는 있었는데 지금은 없다"* 를 호출자가 만들어 줘야 하고, 그것이 곧 종료 사건 값이다.

**그 커서는 `Snapshot` 의 것이 아니라 이번 판정이 만든 것이다.**

```text
받는 것    이번 틱의 시나리오가 낸 커서 — EndedAt 이 방금 찍힌 그것
아닌 것    Snapshot.Cursor — 아직 EndedAt 이 없다
```

**`EndedAt` 과 `LastDeployment` 가 같은 `StatusWrite` 로 나간다.** 나뉘면 *"끝났다고는 적혔는데 처리 기록은 없는"* 틱이 생기고, 그 사이에 죽으면 **같은 배포가 다시 열린다.** 커밋은 하나이므로 둘 다 나가거나 둘 다 안 나간다.

#### 결합 순서

```go
next := snap.Cursor.Cursor      // 시나리오가 안 건드리면 그대로
if t.Cursor != nil {
    next = t.Cursor             // EndedAt 이 방금 찍힌 것도 여기로 온다
}

status := StatusWrite{
    Cursor:  CursorFacts{Cursor: next},
    Collect: reduceCollect(ev, snap.Collect, next),
}
```

```text
1. 관측을 Collect 에 반영한다
2. 이번 틱의 종료 커서를 반영한다
3. 그 배포의 checkpoint 를 지운다 — 신원이 같을 때만
4. Cursor 와 Collect 를 한 번에 커밋한다
```

**`t.Cursor == nil` 은 여전히 "건드리지 않는다" 다.** 끝낼 때는 **직전 커서를 복사해 `EndedAt` 을 찍은 값**을 반환한다 — 지우는 것이 아니다.

**`EndedAt` 을 매 틱 `now` 로 다시 찍지 않는다.** 끝난 커서는 새 전환이 덮을 때까지 **불변**이다. 다시 찍으면 종착 시각이 계속 밀려 *"언제 끝났나"* 가 거짓말이 된다.

**종료 사건 값을 따로 만들지 않는다.** 만들면 같은 사실의 표현이 둘이 되어 어긋날 수 있다 — 커서는 끝났는데 사건을 안 내면 checkpoint 가 영영 남고, 커서와 다른 신원을 실으면 **엉뚱한 배포를 끝냈다고 적는다.** 신원을 커서에 박은 이유가 *"울타리를 한 곳에만 둔다"* 인데 그것을 그 자리에서 깨는 셈이다.

**`DeploymentIdentifier` 가 없으면 만들지 않는다.** SQL 함수는 신원을 안 주므로([evidence.md](evidence.md)) RDS 가 답할 때까지 `BlueGreen` 은 `nil` 이다 — 그동안 discovery 와 프로브는 돌지만 **내구 checkpoint 로 저장하지 않는다.**

**신원만으로는 울타리가 안 된다.** 목록을 어느 좌표에서 모았는지가 함께 있어야 한다.

```text
DeploymentIdentifier = B
TargetMembers        = A 의 엔드포인트에서 모은 것     ← 타입으로 구별할 방법이 없다
```

배포 A 가 끝나고 B 가 오면 신원만 갈아 끼우고 목록은 그대로 남을 수 있다. **셋을 한 값으로 두고 통째로 교체한다** — `TargetWriterEndpoint` 가 지금 관측과 다르면 그 묶음은 남의 것이다.

**RDS 의 `Source` ARN 도 대조한다** ([evidence.md](evidence.md)). 이 CR 의 클러스터가 그 배포의 source 가 맞아야 묶는다.

**업그레이드 승인과 Pod 회수도 같은 자리에 있다.** 셋 다 topology 축이 아니므로 시나리오 밖에서 언제나 돈다 ([ADR 0015](decisions/0015-judgment-has-a-priority.md)의 *"워크로드 수렴은 시나리오가 아니다"*).

```go

> **RDS 사실은 여기 없다.** 워커가 기동 시 첫 주기를 즉시 발사하므로 재시작 직후 공백이
> 짧다([evidence.md](evidence.md)). 기다릴 것이 없으면 기억할 이유도 없다.

```

**전부 최종 상태형이다.** 실행 순서가 필요하면 필드를 늘리는 것이 아니라 step 을 나눈다 ([ADR 0006](decisions/0006-phase-is-a-transition-cursor.md)).

### `Workload` 가 `bool` 인 이유 — control 은 k8s 를 못 든다

**렌더 입력을 `Decision` 에 실을 수 없다.** 그 안에 `PodSpec`·`Affinity` 같은 k8s 타입이 들어가는데 **control 은 그것을 import 할 수 없다**([boundaries.md](boundaries.md)). 실으려면 control 이 k8s 스키마를 통째로 다시 정의해야 하고, 그러면 그것이 세 번째 번역 지점이 된다.

**그래서 축을 나눈다.**

```text
해도 되는가    Decision.Workload      control 이 답한다 — spec 이 유효한가 · 게이트가 열렸나
무엇으로       runtime 이 든 병합 결과   apply 가 그대로 렌더한다
```

**병합은 틱마다 한 번, runtime 이 부른다.**

```text
in, spec := apply.Merge(cr)                     <- 한 번만 병합한다. 결과가 둘로 갈린다
snap     := observe.Assemble(cache, key, spec, epoch, now)  <- 판단이 쓰는 것만 SpecFacts 로
dec      := control.Decide(snap, now)
dec.Workload -> apply.ApplyWorkload(in, dec.AgentImage)   <- **같은 병합의 것**
```

**한 번 병합한 것을 둘로 나눠 쓰므로 apply 가 CR 을 다시 읽지 않는다.** 재조회하면 `Snapshot` 과 다른 `resourceVersion` 의 spec 을 섞게 되고, 그 차이는 재현되지 않는다.

**`SpecFacts` 만 조립으로 가는 이유**는 `RenderInput` 에 k8s 타입이 있기 때문이다 — 인자에 넣으면 observe 가 apply 를 import 한다 ([boundaries.md](boundaries.md)).

**조립이 `merge.go` 를 부르지 않는다.** 부르면 observe 가 apply 를 import 하게 되고 방향이 뒤집힌다 — **runtime 이 둘 다 부르는 자리**다.

### 워크로드와 게시가 다른 필드인 이유

**`Publication` 하나는 ConfigMap 하나가 되고 워크로드는 Deployment·Service·PDB 가 된다.** 축이 셋 다 다르다.

```text
              무엇이 입력인가        언제 바뀌나            게이트가 어떻게 막나
워크로드       spec 만              spec 이 바뀔 때만       Closed 에서만 막힌다
agent 이미지   upgrade 판정         rollout 중에만        AgentImageOnly 는 통과시킨다
게시          관측 + 시나리오       topology 가 바뀔 때마다  Closed · AgentImageOnly 둘 다 막는다
```

**워크로드는 관측을 기다리지 않는다.** `spec.pgbouncer` 만 보면 만들 수 있고, 오히려 **Deployment 가 먼저 떠야 agent 가 붙고 ack 가 나온다.** CR 을 갓 만들어 discovery 결과가 아직 없는 틱에도 워크로드는 나간다 — 그때 `Publish` 는 비어 있고 그것이 정상이다 ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)).

**시나리오가 만들지 않는다.** `writer.go`·`reader.go` 는 topology 판정이고 워크로드는 spec 의 함수다. 축이 다르므로 `Decide` 안의 별도 자리에서 만든다 — 시나리오에 넣으면 **topology 가 안 바뀌었다는 이유로 워크로드가 안 만들어진다.**

### 회수는 이름이 아니라 UID 로 나간다

**`Name` 만 보내면 그 사이에 교체된 Pod 를 죽인다.** apply 는 `UID` 가 여전히 맞을 때만 삭제하고, 안 맞으면 조용히 건너뛴다 — 그 Pod 는 이미 우리가 지우려던 것이 아니다.

`Name` 을 함께 싣는 이유는 **로그와 표시가 UID 만으로는 읽히지 않기 때문**이다. 판정에는 쓰지 않는다.

### RDS 사실은 시간축이 둘이다

```text
10:00 성공  ->  LatestAttempt 와 LastSuccess 를 함께 갱신
10:01 실패  ->  LatestAttempt 만 갱신.  LastSuccess 는 10:00 것 그대로
```

**하나로 접으면 안 되는 이유가 판정에 있다.** 접힌 값에 10:01 을 실으면 **10:00 그림이 10:01 에 조회된 것처럼 보여** `StartedAt > After` 가 거짓으로 통과한다. 10:00 을 실으면 마지막 실패 시각을 표현할 데가 없다.

**판정은 `LastSuccess` 만 본다.** `LatestAttempt` 는 표시와 진단의 것이다 — 실패로 직전 그림을 지우면 **한 번의 API 실패가 그 CR 의 근거를 통째로 없앤다** ([observe-rds.md](observe-rds.md)).

### `RefreshRDS` 는 하한 하나다

```go
// RDSRefresh 는 갱신 당김 요청이다.  무엇을 물을지는 담지 않는다 —
// 당겨진 회차도 주기 회차와 **똑같은 전체 그림**을 만들기 때문이다.
type RDSRefresh struct {
    After time.Time // 이 시각 뒤에 **시작한** 갱신이라야 내 근거다
}
```

**질문이 아니라 하한을 싣는다.** 워커에게 필요한 것은 *"무엇을"* 이 아니라 *"언제 뒤의 것이라야 하나"* 다 ([observe-rds.md](observe-rds.md)).

```text
Decision.RefreshRDS != nil   ->  runtime 이 worker.Refresh(cr, After) 를 부른다
                                 이미 그 하한을 넘긴 성공이 있으면 워커가 그 자리에서 거른다
```

**요청이 여러 틱에 걸쳐 반복돼도 회차는 합쳐진다.** 100ms 틱이 계속 요청을 내도 API 호출이 틱 수만큼 늘지 않는다.

### 요청 뒤에 시작한 갱신만 자기 근거다

당기는 것만으로는 부족하다. **요청하는 순간 이미 도는 중이던 회차**가 있으면 그 결과는 요청 전의 사실인데, 완료 시각만 보면 새것처럼 보인다.

```text
LastSuccess.StartedAt  >  After   ->  내가 물은 뒤에 시작했다.  내 근거다
                       <=         ->  그 전의 것이다.  아직 근거가 없다
```

**시작 시각인 것이 요점이다.** 완료 시각은 요청보다 뒤여도 데이터는 그 전의 것일 수 있다.

**워커 쪽도 함께 성립해야 한다.** 요청이 오면 도는 중이어도 끝난 뒤 한 회차 더 돈다 ([observe-rds.md](observe-rds.md)). 그러지 않으면 이미 도는 회차를 기다리다 영영 조건을 못 넘는다.

### `After` 는 부르는 자리가 정한다

**커서가 있어야 부를 수 있는 것이 아니다.** 커서는 *"어느 판정이 여러 틱에 걸쳐 기다리나"* 를 답하고, `After` 는 *"어느 시각 뒤의 사실이라야 하나"* 를 답한다 — 겹치는 자리가 많을 뿐 같은 것이 아니다.

| 자리 | 첫 `After` | 반복 | 커서 |
| --- | --- | --- | --- |
| Blue/Green 시작 — 잠김이 스위치인가 | 의심을 시작한 근거의 `Since` | **한다** — 확정이나 취소까지 | 있다 |
| Blue/Green 종료 — 전환이 끝났나 | 그 단계의 `Since` | **한다** — `COMPLETED` 나 만료까지 | 있다 |
| old writer 삭제 — 재시작인가 삭제인가 | **없어진 것을 실제로 관측한 시각** | **안 한다** — 성공 한 번으로 끝 | 있다 |
| 새 reader 의 AZ | 그 이름을 처음 본 시각(`FirstSeenAt`) | **한다** — AZ 가 올 때까지 | **없다** |

**반복하는 자리는 하한을 `LastSuccess.StartedAt` 으로 민다.** *"방금 본 것보다 뒤에 시작한 그림을 다오"* 다. 첫 `After` 를 계속 쓰면 한 번 만족된 뒤로 **모든 요청이 noop** 이 되어 주기(5분)를 기다리게 된다.

**old writer 만 반복하지 않는 이유**는 RDS 가 거기서 **최대 30초를 줄여 주는 가속**이기 때문이다. 너무 일찍 물어 `available` 을 보면 삭제를 놓치지만, 그것은 **잘못 닫는 것이 아니라 원래대로 30초를 기다리는 것**이다 ([writer.md](writer.md)).

**old writer 자리가 단계의 `Since` 가 아닌 이유**는 창이 열린 뒤 한참 지나 사라질 수 있기 때문이다. 창이 열린 시각을 하한으로 쓰면 **사라지기 전에 시작한 회차**가 조건을 넘겨 *"아직 있다"* 를 근거로 굳힌다.

**AZ 자리가 커서를 만들지 않는 이유**는 그 판정이 전진을 기다리지 않기 때문이다 ([reader.md](reader.md)). 사실이 도착할 때까지 그 멤버의 편입만 미루고, 나머지는 평소대로 돈다.

### `AgentImage` 가 맵이고 비어 있을 수 있다

**관측된 이미지는 연속성 사실이지 쓰기 권한이 아니다** ([upgrade.md](upgrade.md)).

```text
rollout 이 지금 고른 역할   ->  그 역할만 맵에 담는다
그 외                      ->  맵에 없다. apply 가 현재 값을 보존한다
```

**맵에 없는 것과 빈 문자열이 다르다.** 빈 문자열을 담으면 apply 가 그것을 *"이미지를 지워라"* 로 읽고, 그러면 롤아웃 중인 Deployment 를 일반 reconcile 이 되돌린다.

### 억제는 필드를 비우는 것이다

```text
Open             전부 나간다
AgentImageOnly   Workload = false · Publish · Reclaim 비움.  AgentImage 만 남는다
Closed           넷 다 끈다
```

**게이트가 값을 고치지 않고 지운다.** 고치면 *"판정은 이랬는데 저렇게 나갔다"* 를 표시가 설명할 수 없다 ([gates.md](gates.md)).

**`Gate` 는 판정이 아니라 기록이다.** 억제는 `Decide` 안에서 이미 적용되어 나가므로 apply 는 이 값을 보지 않는다 — 그것이 여기 있는 이유는 *"왜 이번 틱에 아무것도 안 나갔나"* 를 표시가 답할 수 있어야 하기 때문이다 ([gates.md](gates.md)).

### `Publish` 가 비면 게시하지 않는다

**빈 목록을 게시하는 것과 게시하지 않는 것은 다르다.** 근거가 부족하면 후자다 — 맵에 그 역할이 없으면 apply 가 그 ConfigMap 을 건드리지 않는다 ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)).

`Hosts` 가 빈 슬라이스인 `Publication` 은 **만들지 않는다.** 만들 수 있게 두면 *"근거가 없어서"* 와 *"정말 비었다"* 가 같은 모양이 된다.

### 커서와 표시가 한 쓰기다

`StatusWrite` 가 둘을 함께 담는 이유는 **control 이 판단에 실제로 쓴 근거를 커서 커밋과 같은 쓰기에 담기 위해서**다 ([concurrency.md](concurrency.md)). 따로 쓰면 근거와 결정의 시점이 어긋나 *"왜 이때 바뀌었는지"* 를 설명하지 못한다.

**`ReportFacts` 는 `Snapshot` 에 없다.** 만들기만 하고 읽지 못하는 것이 I-9 의 E1 이다.

**`CollectFacts` 는 `Snapshot` 에 있다.** 그것이 `Report` 와 갈리는 지점이다 — collect 는 **다음 틱의 판단 입력**이므로 읽어야 하고([crd.md](crd.md)), report 는 표시라 읽으면 안 된다.

**커서 안에 두지 않는 이유는 수명이다.** 끝난 커서가 *"가장 최근 전환이 무엇이었나"* 는 답하지만([ADR 0023](decisions/0023-ended-cursor-stays-as-the-record.md)), **다음 전환이 그 자리를 덮는다** — 그 뒤에도 *"이 배포를 처리했나"* 를 답해야 하므로 따로 산다 ([state.md](state.md)).

---

## 관측 계획은 control이 만든다

```go
// ObservationPlan 은 "워커 집합이 이래야 한다" 는 최종 상태다.
// control 이 소유하고 observe 가 읽는다 ([ADR 0017](decisions/0017-control-exports-are-four.md)).
//
// **주기가 소스마다 다르므로 계획에 하나로 담을 수 없다.** 평상시에도
// discovery 3s · monitor 10s · B/G 메타데이터 60s 다. 워커가 소스 종류를 보고
// 주기를 다시 고르면 *"주기는 control 이 정한다"* 가 깨진다.
type ObservationPlan struct {
    Discovery map[Lane]WorkerSpec // lane 마다 워커 하나. 각자 연결 둘
    BlueGreen *WorkerSpec         // CR 당 하나. nil 이면 안 돈다
    Probes    map[SubscriptionKey]ProbeSpec
    Resolve   []string // resolve 루프가 풀 이름 전부
}

// WorkerSpec 은 **워커 하나를 만드는 데 필요한 전부**다.
// `Sync` 가 이것을 통째로 비교한다 — 하나라도 다르면 다른 워커다(아래).
type WorkerSpec struct {
    Targets  []DialTarget  // 그 소스가 요구하는 연결 전부
    Every    time.Duration // 이 소스의 주기
    Budget   time.Duration // 사이클 하나를 덮는 타임아웃 (--postgres-timeout)
    Lifetime time.Duration // 연결 수명 (--postgres-connect-interval)
}

// DialTarget 은 붙을 곳 하나다. **이름이든 IP 든 여기서 갈린다** —
// Blue/Green 창의 source 를 IP 에 고정하는 것도 계획이 여기 IP 를 적어 주는 것이지
// 워커가 판단하는 것이 아니다.
type DialTarget struct {
    Address  string // 인스턴스 엔드포인트 이름 또는 IP
    Port     int32
    Database string  // spec.discovery.database
    TLS      TLSMode // spec.discovery.sslMode
    Auth     AuthRef
}

type TLSMode string

// AuthRef 는 자격증명이 **어디 있는지**다. 값을 담지 않는 것이 규칙이다 —
// 담으면 그것이 Snapshot 과 로그와 status 로 번진다.
type AuthRef struct {
    SecretName  string
    UserKey     string
    PasswordKey string
}

type ProbeSpec struct {
    Spec             WorkerSpec // 연결 하나
    ExpectedIdentity string     // 다른 인스턴스가 답하면 도달 실패로 강등한다
}

// SubscriptionKey 는 의미만 담는다. CR 은 코디네이터가 붙인다
// ([observe-cache.md](observe-cache.md)).
type SubscriptionKey struct {
    Lane       Lane
    Member     string
    Coordinate Coordinate
}

// ResolvedName 은 이름 하나가 지금 가리키는 곳이다.
type ResolvedName struct {
    IP string
    At time.Time
}
```

**가속은 CR 단위이지만 주기는 소스마다 다르다.** control 이 *"지금 어떤 창인가"* 를 판정하고, 그 창에서 각 소스가 쓸 값을 골라 `WorkerSpec.Every` 에 적어 준다 ([operator.md](operator.md)). **워커는 왜 그 값인지 모른다.**

**`Auth` 가 계획에 실린다.** `DialTarget` 이 그것을 요구하는데 계획에 없으면 코디네이터가 CR 을 다시 읽어야 하고, 그러면 관측 계층이 `Snapshot` 과 다른 spec 을 볼 수 있다.

코디네이터는 스스로 무엇을 볼지 정하지 않는다. **`Decision`에 실려 오는 계획을 받아 실행한다.**

### 계획을 만드는 것은 관측하는 것이 아니다

> **틱 안에서 discovery도 프로브도 돌지 않는다.** `Decide`는 캐시 복사본만 보고 계획을 **계산**한다.

```text
틱 N    조립 (캐시 복사)  →  Decide (순수 계산)  →  Sync (워커 켬·끔)
                                                      │
틱 N+k  ◀───────── 새 워커의 첫 결과가 캐시에 ─────────┘
```

`Sync`는 goroutine을 켜고 끄기만 하고 결과를 기다리지 않는다. **반환값이 없는 것이 그 강제다** — 돌려줄 것이 있으면 그것을 기다리게 된다 (E1). 새로 켠 구독의 첫 관측은 자연히 **다음 틱 이후**에 반영된다.

**RDS 갱신도 같다** — 당기기만 하고 기다리지 않으므로 결과는 다음 틱의 조립이 읽는다 ([ADR 0021](decisions/0021-rds-refresh-is-one-pipeline.md)). 당김이 드물어야 하는 이유는 틱을 막아서가 아니라 **계정 단위 호출률을 나눠 쓰기 때문**이다 ([ADR 0022](decisions/0022-rds-calls-are-rate-limited-not-budgeted.md)).

### RDS 갱신은 틱을 넘긴다

`Decide` 는 RDS 를 부르지 않는다. *"지금 갱신이 필요하다"* 를 `Decision.RefreshRDS` 에 담아 내놓고 요청은 runtime 이 한다.

**답을 그 틱에 쓰지는 못한다.** 갱신이 끝나면 결과는 `rds` 슬롯으로 들어가고, 그것을 읽는 것은 다음 틱의 조립이다.

```text
틱 N    조립 → Decide → 커서 커밋 → 게시 → Sync → Refresh 요청 → 끝
                        (CR 쓰기)          (가속)  (안 기다림)

틱 N+1  조립 → LastSuccess.StartedAt 이 After 뒤인가 → 맞으면 그 근거로 전진
```

순서에 이유가 있다.

- **커서 커밋이 요청보다 먼저다.** CR 쓰기가 stale `resourceVersion` 으로 막히면 요청도 하지 않는다. 낡은 판단으로 API 예산을 태우지 않는다 ([state.md](state.md))
- **`Sync` 가 요청보다 먼저다.** 가속을 먼저 반영해야 그 사이 monitor 가 짧은 주기로 수집한다
- **요청이 마지막이다.** 이 틱에 더 할 일이 없다

### 커서가 주도권을 넘긴다

틱을 넘기므로 다음 틱이 **자기가 무엇을 묻고 있었는지** 알아야 한다. 근거에서 다시 유도하게 두면 정제가 *"blue writer 쓰기가 잠겼던 상황이 지금도 성립하는가"*를 매번 재구성하고, 그 사이 관측이 흔들리면 **주도권이 다른 시나리오로 넘어간다** ([ADR 0015](decisions/0015-judgment-has-a-priority.md)).

그래서 호출 전에 `Suspect` 커서를 커밋한다. 다음 틱의 정제는 그 커서를 읽고 같은 시나리오에 주도권을 준다.

| `Suspect`가 넘기는 것 | |
|---|---|
| 주도권 | 다음 틱이 Blue/Green 경로를 이어받는다 |
| 가속 | 100ms 틱을 유지한다 |
| `since` | 만료 시계의 기준 |

게시하지 않으므로 **취소할 수 있다** ([state.md](state.md)). 답이 오지 않거나 스위치가 아니었으면 커서를 버린다.

**`Sync`를 부르는 것은 runtime이고 틱의 마지막이다** ([concurrency.md](concurrency.md)). 워커는 프로세스 내부 자원이고 대장이 그것을 소유한다 — apply는 클러스터 바깥 상태(CR·ConfigMap)를 쓰는 곳이라 종류가 다르다.

**커서를 커밋하지 못한 판단으로 워커를 움직이지 않는다.** 그러면 다음 틱이 **자기가 시작한 적 없는 관측**을 보게 된다. 계획이 최종 상태형이므로 한 틱 늦어도 다음 틱이 같은 계획을 다시 낸다.

### 계획이 판정인 이유

계획을 만드는 데 필요한 것이 전부 판정이기 때문이다.

| 계획이 정하는 것 | 근거 | 누구의 판정인가 |
|---|---|---|
| 어떤 멤버를 보는가 | 타겟 지도 | missing 게이트 |
| 어느 좌표로 보는가 | IP가 닿는가 | 주소 health |
| 얼마나 자주 보는가 | 지금 어떤 창인가 | phase |

관측 계층에 두면 이 셋을 거기서 **다시** 판정하게 되고, 판정이 두 곳이 된다 ([I-7](invariants.md#i-7-판단-호출은-하나다)).

> 옛 구현의 코디네이터는 계획을 만들려고 `status.blueGreen.phase`·`status.failover.phase`·`status.topology.writer`를 되읽었다. **관측이 판정 결과를 되읽는 방향이 뒤집힘의 증거다.**

**계획은 최종 상태형이다.** 코디네이터가 하는 일은 계획과 현재 워커 집합의 차이를 맞추는 것뿐이다. Blue/Green 창에서 "지도를 고정한다"는 것은 **창이 열린 동안 같은 계획을 계속 내보낸다**는 뜻이다.

늦게 도착한 결과는 **워커 교체가 막는다.** 계획의 `WorkerSpec` 이 하나라도 달라지면 코디네이터가 그 워커를 **동기로 멈추고** 다시 켜므로([observe-coordinator.md](observe-coordinator.md)), 멈춘 워커의 늦은 쓰기는 존재하지 않는다.

**의미 키만으로는 못 막는다.** 키는 *"무엇을 알고 싶은가"* 이고 주소·포트·자격증명은 거기 없다.

### 주기도 계획의 일부다

| 모드 | monitor | discovery | control 틱 |
|---|---|---|---|
| 평상시 | 10s | 3s | 1s |
| B/G 준비 | 1s | 3s | 1s |
| failover · B/G 창 | **100ms** | 3s | **100ms** |

**Blue/Green 메타데이터 함수는 이 표에 없다.** 축이 다르기 때문이다 — 저 셋은 *"지금 어떤 창인가"* 를 따르는데, Blue/Green 메타데이터 함수는 **Blue/Green deployment 가 있는가와 그것이 어디까지 갔는가**를 따른다 (60s · 1s · 100ms, [operator.md](operator.md)). failover 창이 열려도 그 값은 움직이지 않는다.

**가속은 그 CR에만 걸린다.** 전역으로 올리면 CR 수만큼 CPU가 곱해진다.

**discovery는 어느 모드에서도 올라가지 않는다.** 새 topology는 +6.2s에 보이고 3s 주기면 최악 +9.2s에 잡으므로, 더 조여도 Aurora가 더 일찍 알려 주지 않는다.

---

## 좌표는 게시 직전에 고른다

> host 목록을 바꾸는 **그 틱의 스냅샷**에서 그때 healthy한 것으로 writer·reader의 `ip:port`를 고른다.

미리 확정해 들고 있다가 쓰지 않는다.

이것이 `candidate` 좌표를 없앤 진짜 근거다 ([observe-probe.md](observe-probe.md)). 미리 확정해 두지 않으므로 **"붙들고 있던 것과 새로 나타난 것"이라는 대립 자체가 생기지 않는다.**

전환 중에 green 인스턴스가 죽어 다른 호스트에서 다른 IP로 떠도 마찬가지다. discovery는 계속 돌고 있으므로 새 IP가 타겟 지도에 들어오고 health 판정을 받는다. **점프 직전에 고르면 그 결과가 그대로 반영된다.**

Blue/Green의 1차 점프(green으로)와 2차 점프(이름 정상화 후)가 같은 구조다 ([bluegreen.md](bluegreen.md)).

**대신 좌표를 얻는 사슬을 짧게 유지해야 한다.** 고를 시점에 최신 관측이 이미 캐시에 있어야 하므로, 점프 직전에 추가 프로브를 도는 설계는 그만큼 전환을 늦춘다.

---

## 조립은 판정하지 않는다

`Snapshot`은 캐시와 CR을 복사한 것이다. **거기에 `Fresh` 같은 판정 결과는 들어가지 않는다.**

값과 `ObservedAt`을 함께 복사하고, **얼마나 낡으면 못 쓰는가는 판정마다 다르므로 여기서 정한다.** discovery는 마지막 관측을 그냥 믿고, 전환 판정은 훨씬 짧은 창만 인정한다.

멤버 health도 여기서 합성한다 — 캐시에는 구독 단위 주소 health만 쌓이므로, 한 멤버의 구독들을 겹쳐 "어느 좌표로든 닿았는가"를 만드는 것이 판정 쪽 일이다 ([observe-cache.md](observe-cache.md)).

---

## 미확정

*(없음)*
