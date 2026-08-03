# observe/kube — 클러스터 관측

**이 문서가 답하는 질문**: informer 로 무엇을 읽는가.

장르: 규범 · 수명: 소스가 바뀔 때

대응: `internal/observe/kube.go`

---

## Kubernetes

세 갈래를 읽는다. 패스당 종류별 List 한 번이다.

```go
type KubeEntry struct {
    ObservedAt time.Time
    Workloads  map[Role]WorkloadObservation // writer | reader
    Published  map[Role]ConfigMapObservation
    Manager    ManagerObservation
}
```

**`Role`로 키를 잡는 것이 [ADR 0001](decisions/0001-fixed-two-dataplanes.md)의 타입 표현이다.** 워크로드가 항상 둘이므로 이름 문자열이 아니라 역할이 키다 — 세 번째 워크로드를 넣으려면 이 타입부터 바꿔야 하고, 그때가 그 ADR을 supersede할 시점이다 (E1).

### ① 워크로드와 ack

Pod를 `pgbouncer-aurora.io/cluster` 라벨로 List하고 `pgbouncer-aurora.io/role`로 나눈다. Deployment는 `<cr>-<role>` 이름으로 Get한다.

**agent ack는 Pod annotation에 있다.** 계약이 정한 키에서 읽어 파싱하며, **파싱에 실패하면 ack가 없는 것으로 관측한다** — 실패를 위로 던지지 않는다.

```go
type WorkloadObservation struct {
    Pods       []PodObservation
    Deployment DeploymentObservation
}

type PodObservation struct {
    Name      string
    UID       string
    Ready     bool
    Deleting  bool // deletionTimestamp 가 있는가
    CreatedAt time.Time
    HasAck    bool          // 파싱까지 성공했는가
    Ack       contract.Ack  // HasAck=false 면 zero 다
}

type DeploymentObservation struct {
    Exists             bool
    DesiredReplicas    int32
    ReadyReplicas      int32
    UpdatedReplicas    int32
    AvailableReplicas  int32
    Generation         int64
    ObservedGeneration int64
    AgentInitImage     string
    AgentSidecarImage  string
}
```

**`HasAck`가 `Ack`와 따로 있는 이유는 파싱 실패다.** 파싱에 실패하면 **ack가 없는 것으로 관측**하고 실패를 위로 던지지 않는다 — 그러면 소비자가 zero 값을 *"generation 0을 적용했다"*로 오독할 수 있으므로 그것을 막는 불리언이 필요하다.

**Deployment가 없는 것은 에러가 아니다.** `Exists=false`라는 사실로 남는다.

`Generation`과 `ObservedGeneration`의 차이가 곧 "이 Deployment가 아직 반영되지 않았다"는 사실이다.

### ② 게시된 것

`<cr>-<role>` ConfigMap을 Get해 계약 키에서 desired를 파싱한다.

```go
type ConfigMapObservation struct {
    Exists      bool
    HasDesired  bool             // 파싱까지 성공했는가
    Desired     contract.Desired // 게시된 host 목록이 여기 있다
    PublishedAt time.Time        // annotation, RFC3339Nano
}
```

**없거나 파싱할 수 없으면 게시되지 않은 것으로 관측한다.** 다음 게시가 덮어쓸 것이므로 고쳐 읽으려 하지 않는다. `HasDesired`가 따로 있는 이유는 위 `HasAck`와 같다.

**이 관측이 [I-5](invariants.md#i-5-모든-시나리오는-멱등하다)의 눈이다.** control이 *"내가 게시하려는 것이 이미 게시되어 있는가"*를 이 값으로 비교하므로, 파싱 실패를 *"빈 목록이 게시되어 있다"*로 읽으면 **매 틱 재게시하는 루프**가 된다.

### ③ manager 자신

operator 자기 Pod를 읽고, **그 Pod의 ReplicaSet이 자기 Deployment의 최신 revision인지** 확인한다.

```go
type ManagerObservation struct {
    Observed       bool   // 읽기와 소유 확인이 됐는가
    Err            string
    Ready          bool   // Pod 가 Ready 인가
    Image          string // 실제로 도는 Pod 의 이미지 (Deployment 템플릿 값이 아니다)
    LatestRevision bool   // 그 Pod 의 ReplicaSet 이 최신인가
}
```

**넷이 모두 만족해야 agent 이미지 캠페인을 시작하거나 진행할 수 있다.** 롤아웃 중인 구버전 manager가 agent를 옛 이미지로 되돌리면 안 되기 때문이다. 어느 단계에서 실패하든 기권 사실로 남기며, 그래도 관측과 status 표시는 계속한다.

이것은 **토폴로지 입력이 아니다.** agent 이미지 기본값과 캠페인 안전에만 쓴다.

---

***

## 미확정

*(없음)*
***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestKubeUnparsableAckIsFact` | 파싱 실패가 관측 실패로 새지 않는다 |
