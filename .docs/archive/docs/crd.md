# CRD 구조

**이 문서가 답하는 질문**: spec을 가르는 기준은 무엇이고, 새 필드는 어디로 가는가.

장르: 규범 · 수명: 갈래가 바뀔 때

**필드별 의미는 여기 없다.** `api/v1alpha1/types.go`의 주석이 정본이다. 이 문서가 그것을 표로 복사했더니 **존재하지 않는 필드가 표에 남아 있었다** — 오염 방지 2번("코드에 정본이 있는 것을 복사하지 않는다")을 이 문서가 위반했던 것이다. 이제 여기 있는 것은 **가르는 기준**과 **필드 하나로 표현되지 않는 규칙**뿐이다.

문서가 언급하는 CR 경로는 `internal/guard`의 문서 검사가 실제 json 태그와 대조한다 — 옮겨 간 필드도 여기서 걸린다 (E2).

무엇이 CR 필드이고 무엇이 operator 플래그인지는 [operator.md](operator.md)가 정한다 — **모든 CR에 같은 값이면 플래그, 클러스터마다 다르면 CR 필드.**

---

## CR 하나의 모습

**정본은 `api/v1alpha1/types.go` 다**(위). 여기 있는 것은 **갈래가 어떻게 맞물리는지 보이는 최소 예시**이고, 값은 전부 실제 필드와 기본값이다.

```yaml
apiVersion: pgbouncer.imweb.io/v1alpha1
kind: PgBouncerAurora
metadata:
  name: orders
  namespace: db
spec:
  operatorID: prod                      # 비어 있어도 값이다 (ADR 0010)

  secrets:
    manager: orders-manager             # operator 가 admin 콘솔에 쓸 계정
    user: orders-user                   # PgBouncer 가 백엔드에 붙을 계정

  discovery:
    clusterName: orders-aurora
    endpointDomain: cluster-abc.ap-northeast-2.rds.amazonaws.com
    port: 5432
    database: postgres
    sslMode: verify-full

  agent:
    image: ghcr.io/imweb/pgbouncer-agent:v0.3.0
    logFormat: plain                    # plain | json
    upgradePolicy: rollout              # none | rollout | smart
    upgradeWindow: "0 3 * * *"          # 없으면 기동 때만 (upgrade.md)
    selfResumeAfter: 1m                 # switchResumeTimeout 보다 커야 한다 (CEL)
    podReclaimTimeout: 5m               # 넘기면 Pod 를 지운다. 파괴적이라 길다

  pgbouncer:
    image: ghcr.io/imweb/pgbouncer:1.24
    replicas: 2                         # 공통. 역할이 덮을 수 있다
    config:
      pgbouncer:
        pool_mode: transaction
        listen_port: "6432"
      databases:
        "*": {}                         # host/port 는 control 이 주입한다
      users: {}
    writer:
      replicas: 2
    reader:
      replicas: 4                       # 역할 override 는 다른 것만 적는다

  services:
    writer:
      type: ClusterIP
      port: 6432
    reader:
      type: ClusterIP
      port: 6432

  topologyPolicy:
    unhealthyThreshold: 3               # 횟수 x 지속을 AND 로 묶는다 (gates.md)
    unhealthyAfter: 5s
    healthyThreshold: 2
    healthyAfter: 5s
    missingThreshold: 3
    missingAfter: 30s
    writerIsAlsoReader: false           # 풀이 비면 이 값과 무관하게 writer 를 넣는다
    dropOldWriterConnections: false     # failover 는 기본 끊지 않음
    bluegreen:
      enabled: true
      switchTimeout: 2m
      switchResumeTimeout: 30s
      dropBlueConnections: true         # 비우면 켜진 값이라 포인터다
      suspendBlueWriteConnections: true
```

**`pgbouncer` 아래 워크로드 필드는 인라인이다.** 위 예시에는 `replicas` 만 보이지만 `nodeSelector`·`affinity`·`tolerations`·`volumes`·`sidecars`·`podDisruptionBudget` 등 Deployment/Pod 표면이 그 자리에 그대로 온다(아래 *"워크로드 표면은 전부가 아니다"*).

**`writer`·`reader` override 는 실제로 달라야 하는 것만 적는다.** 병합 순서는 **공통 → 역할**이다.

---

## 갈래와 그것이 답하는 질문

| 갈래 | 답하는 질문 |
|---|---|
| `operatorID` | **누가 이 CR을 맡는가** ([ADR 0010](decisions/0010-ownership-is-declared-not-claimed.md)) |
| `secrets` | **무슨 자격으로 붙는가** |
| `discovery` | **클러스터를 어떻게 찾고 붙는가** |
| `pgbouncer` | **무엇을 배치하는가** |
| `services` | **client가 어디로 붙는가** ([ADR 0001](decisions/0001-fixed-two-dataplanes.md)) |
| `topologyPolicy` | **Aurora가 변했을 때 어떻게 반응하는가** |
| `agent` | **누가 적용하는가** |

> 새 필드가 위 질문 중 **정확히 하나**에 답하지 않으면 갈래를 잘못 고른 것이다.

### 경계 판정

`discovery`와 `topologyPolicy`가 실제로 헷갈린다. 판정은 한 문장이다.

> **이 값이 없어도 operator가 Aurora에 붙을 수 있는가?**

붙을 수 있으면 `topologyPolicy`, 못 붙으면 `discovery`나 `secrets`다. `bluegreen`이 `discovery`에 있다가 옮겨 온 것이 이 판정이다 — 그것이 꺼져 있어도 접속은 되고 writer/reader 시나리오가 결국 따라간다. **연결의 조건이 아니라 반응의 방식이다.**

---

## `topologyPolicy`가 담는 것

| 층 | 무엇을 정하나 | 어디서 정하나 |
|---|---|---|
| 관측 해석 | 프로브 결과가 언제 목록을 바꾸는가 | [gates.md](gates.md) |
| 목록 산출 | writer를 reader 풀에 함께 넣는가 | [ADR 0009](decisions/0009-reader-pool-is-never-empty.md) |
| 전환 감지·예산 | Blue/Green을 감지하는가, 얼마를 쓰는가 | [bluegreen.md](bluegreen.md) |
| 연결 처리 | 전환할 때 기존 연결을 끊는가 | [ADR 0013](decisions/0013-host-change-is-two-axes.md) |

네 층이 한 갈래에 있는 이유는 **전부 "변화를 어떻게 해석하고 무엇을 할 것인가"** 이기 때문이다. 운영자가 이 operator를 튜닝할 때 보는 곳이 여기 하나여야 한다.

### 게이트 둘은 층이 다르다

health는 backend 목록에 넣고 빼는 것을, missing은 프로브 타겟으로 계속 둘지를 정한다. 게이트 셋은 모두 **`<조건>Threshold`(횟수) × `<조건>After`(지속)** 한 쌍이고 **둘을 AND로 묶는다** ([gates.md](gates.md)).

### 연결 정책은 축이 둘이다

| 옵션 | 어디 | 기본 | 무엇을 정하나 |
|---|---|---|---|
| `dropOldWriterConnections` | `topologyPolicy` | `false` | failover 때 붙들고 있는 client를 끊는가 |
| `bluegreen.dropBlueConnections` | `topologyPolicy.bluegreen` | **`true`** | 전환 때 blue를 붙들고 있는 client를 끊는가 |
| `bluegreen.suspendBlueWriteConnections` | `topologyPolicy.bluegreen` | **`true`** | 전환 동안 쓰기를 `PAUSE`로 멈추는가 |

**Blue/Green 쪽 둘은 비우면 켜진 값**이라 Go에서 포인터다. failover 쪽은 기본이 꺼짐이라 `bool`이다 — Aurora가 이미 연결을 끊었으므로 또 끊으면 그 사이 재연결한 client까지 끊는다.

**suspend는 Blue/Green 전용이다.** failover에는 멈출 쓰기가 남아 있지 않다. 그래서 failover는 네 메소드 중 둘만 쓴다 ([ADR 0013](decisions/0013-host-change-is-two-axes.md)).

**`pool_mode`는 보지 않는다.** 조작을 가르는 것은 이 두 축뿐이고, control이 pgbouncer 설정을 해석하는 일은 없다.

### 전환 예산은 둘만 CR 이다

| 필드 | 어디 | 기본 | 무엇의 상한인가 |
|---|---|---|---|
| `bluegreen.switchTimeout` | `topologyPolicy.bluegreen` | `2m` | Blue/Green 창 전체 ([bluegreen.md](bluegreen.md)) |
| `bluegreen.switchResumeTimeout` | `topologyPolicy.bluegreen` | `30s` | `PAUSE` 부터 `RESUME` 까지 |

**둘이 플래그가 아니라 CR 인 이유는 클러스터마다 다르기 때문이다.** 스위치 소요는 워크로드마다 다르고 **Aurora 콘솔이 스위치마다 지정하게 한다** — 사용자가 이미 그 값을 정하는 세계다.

### failover 창은 손잡이가 아니다

`writerChangeTimeout` **`30s` 는 내부 상수다.** CR 필드도 플래그도 아니다 ([writer.md](writer.md)).

**Blue/Green 과 대칭이 아닌 이유가 여기 있다.** 스위치오버는 **AWS 가 사용자에게 시간을 묻지만**, failover 는 묻지 않는다 — Aurora 가 알아서 하고 사용자가 정할 값이 없다. 우리가 손잡이를 만들면 **AWS 에 없는 축을 발명하는 것**이다.

**실측이 그 판단을 받친다.** 구 writer 의 강등 재시작은 인스턴스 클래스에 따라 **8.8\~13.7s** 이고, `30s` 는 그 최악의 두 배가 넘는다. 한 값이 관측된 범위를 전부 덮으므로 **튜닝할 것이 없다.**

**짧게 고칠 수 있게 두면 손해만 난다.** 창을 일찍 닫으면 돌아올 구 writer 를 기다리지 않고 reader 목록을 확정한다 — 얻는 것은 없고 잃는 것만 있는 방향이다.

**틀렸다는 신호**는 만료가 상시로 관측되는 것이다. 그때는 값을 노출할 것이 아니라 **왜 구 writer 가 30초 안에 안 돌아오는지**를 먼저 본다.

`agent` 갈래에 하나 더 있다.

| 필드 | 기본 | 무엇의 상한인가 |
|---|---|---|
| `agent.podReclaimTimeout` | `5m` | agent 가 게시를 받고도 ack 하지 않는 것을 견디는 시간 ([upgrade.md](upgrade.md)) |

**이것만 유독 긴 이유는 파괴적이기 때문이다.** 넘기면 Pod 를 지운다. `switchResumeTimeout`(30s) 보다 훨씬 길어야 **정상 전환 중에 멀쩡한 Pod 를 죽이지 않는다** — suspend 세대의 ack 는 수렴이므로 여기 걸리지 않지만, 느린 `PAUSE` 가 겹치면 시계가 그만큼 밀린다.

**`writerChangeTimeout` 이 만료돼도 실패가 아니다.** 구 writer 를 기다리는 것을 포기하고 정상 상태로 돌아가는 것이며, reader 목록에서 새 writer 만 뺀다 ([writer.md](writer.md)).

**agent 쪽에 별도 예산을 두지 않는다.** `PAUSE`부터 `RESUME`까지의 상한도 위 값들에서 나온다 — 예산이 하나 더 늘면 어느 쪽이 먼저 터지는지가 설정에 좌우된다.

---

## 워크로드 표면은 전부가 아니다

`spec.pgbouncer`가 Deployment/Pod 표면을 넓게 노출하지만 **전부는 아니고, 노출한 것 중에도 거부하는 값이 있다.** 가르는 기준은 하나다.

> **operator가 그것을 소유하거나, 그 값이 이 operator의 보장을 깨는가.**

### 아예 노출하지 않는 것

| 필드 | 왜 |
|---|---|
| `restartPolicy` | Deployment는 `Always`뿐이다 |
| `hostNetwork` · `hostPID` · `hostIPC` · `shareProcessNamespace` | 사이드카 agent가 admin 소켓을 통해서만 PgBouncer를 만진다는 전제를 깬다 |
| `nodeName` | 스케줄러를 우회한다. `nodeSelector`·`affinity`로 표현한다 |
| `activeDeadlineSeconds` | data plane Pod가 시간이 지나 죽는 것은 이 operator의 모델이 아니다 |
| `automountServiceAccountToken` · `setHostnameAsFQDN` · `os` · `overhead` · `resourceClaims` · `schedulingGates` | 쓸 자리가 없다. **소비자가 생길 때 추가한다** |

`containers`·`initContainers`도 통째로는 노출하지 않는다. PgBouncer 컨테이너는 표준 필드만 열고(`command`·`env`·`resources`·probe 등), 추가 컨테이너는 `sidecars`·`extraInitContainers`로 받는다.

### 노출하지만 거부하는 값

| 거부 | 왜 |
|---|---|
| `strategy.type = Recreate` | **고정 data plane과 agent 수렴 보장을 깬다.** `RollingUpdate`만 받는다 |
| `replicas < 1` | 호스트 없는 풀은 모든 연결을 실패시킨다 |
| `terminationGracePeriodSeconds < 0` | |
| `deploymentMetadata.labels`·`podMetadata.labels`에 역할 label | **Service selector가 그것으로 client routing을 한다** ([I-2](invariants.md#i-2-client-routing과-database-routing을-나눈다)) |
| 예약 볼륨 이름 — `config` · `manager-secret` · `user-secret` · `socket` | operator가 만들고 마운트한다 |
| 예약 컨테이너 이름 — `pgbouncer` · `agent` · `agent-init` | 같음 |
| 예약 경로와 겹치는 `volumeMounts` — `/etc/pgbouncer` · secret 마운트 둘 · socket 디렉터리 | 겹치면 **agent가 쓰는 설정이 가려진다** |
| 정의되지 않은 볼륨을 참조하는 마운트 | Pod가 기동하지 못한다. 게시 전에 거부하는 편이 낫다 |
| `unix_socket_dir`가 operator 소유 경로와 겹침 | agent가 admin 소켓을 찾지 못한다 |
| `podDisruptionBudget`에 `minAvailable`·`maxUnavailable` 둘 다 또는 둘 다 아님 | 정확히 하나여야 한다 |
| Service `type = ExternalName` | **PgBouncer data plane이 아니다** |
| Service `protocol != TCP` | PgBouncer는 TCP다 |
| 타입과 안 맞는 Service 필드 — `nodePort`·`externalTrafficPolicy`·LB 필드·`healthCheckNodePort`·`sessionAffinityConfig` | Kubernetes가 나중에 거부하는 것을 먼저 거부한다 |

### 거부는 게시 전에 한다

**잘못된 값을 Deployment로 만들어 Kubernetes가 거부하게 두지 않는다.** 그러면 실패가 apply 시점에 흩어지고, 운영자는 CR이 왜 반영되지 않는지 Deployment 이벤트를 뒤져야 한다.

**역할별로 병합한 뒤 검증한다.** 공통이 멀쩡하고 override가 깨졌을 수도, 반대일 수도 있으므로 병합 결과를 본다.

### 거부의 층이 넷이고, 하나는 거부가 아니다

| 층 | 언제 | 무엇을 막나 | 실패 모양 |
|---|---|---|---|
| ① 스키마 pruning | 저장 전 | 스키마에 없는 필드 | **조용히 삭제된다** |
| ② validation 마커 | 저장 전 | 한 필드 안에서 판정되는 것 — `Minimum`·`Enum` | API 에러. 저장 안 됨 |
| ③ CEL `XValidation` | 저장 전 | **필드 사이 관계** — PDB 배타 등 | API 에러. 저장 안 됨 |
| ④ operator 검증 | 저장 **후** | **병합 뒤에만 아는 것** — 예약 이름·경로 겹침 | CR은 저장되고 반영만 안 된다 |

> **①은 거부가 아니다.** structural schema는 모르는 필드를 **조용히 지운다.** 사용자는 적용됐다고 믿고 저장된 CR에는 그 필드가 없다.

server-side field validation이 `kubectl apply`에서 에러를 내 주지만(k8s 1.25 기본 on), **API를 직접 부르는 클라이언트가 그것을 켜지 않으면 여전히 조용히 지워진다.** 그래서 *"노출하지 않는다"*는 방어가 아니라 **표면을 좁히는 것**이고, 실제 거부는 ②③④가 한다.

**`description`은 이 층 어디에도 관여하지 않는다.** CRD를 트림해도(아래) pruning과 validation은 바이트 단위로 동일하다 — 실측으로 확인했다.

**②③으로 올릴 수 있는 것을 ④에 두지 않는다.** ②③은 `kubectl apply`가 즉시 거부하므로 사용자가 실수를 바로 보고, ④는 CR이 멀쩡히 저장돼 **따로 알려 주지 않으면 모른다.**

---

## 필드 하나로 표현되지 않는 규칙

**`pgbouncer`의 워크로드 필드는 인라인이다.** 공개 CR이 Kubernetes의 평평한 Deployment 템플릿과 같아 보여야 하고, 역할 override는 **실제로 달라야 하는 것만** 노출한다 — 큰 Pod 스키마를 CRD에 두 번 넣지 않는다. 병합 순서는 **공통 → writer/reader**.

**`agent`의 `imagePullPolicy`·`resources`는 init과 sidecar 양쪽에 적용된다.** 둘은 구현 세부이지 별개 워크로드가 아니다.

---

## CRD는 server-side apply로 설치한다

워크로드 표면을 전부 노출하므로 생성된 CRD가 크다. **`kubectl apply -f`는 실패한다** — client-side apply가 `last-applied-configuration` annotation에 원본을 통째로 넣는데, 그 상한이 262144 bytes다.

```bash
kubectl apply --server-side -f deploy/
```

**`deploy/` 는 한 겹이라 `-R` 이 필요 없다** ([map.md](map.md)).

Helm은 `crds/` 디렉터리를 create로 설치하므로 그대로 동작한다.

### 설명의 97%가 한 하위 트리에 있다

`spec.pgbouncer`는 Kubernetes Deployment/Pod 스키마를 그대로 펼친 것이고, **그 하위의 `description`이 전체 설명의 97%(475 KB / 492 KB)** 였다. 사용자는 같은 설명을 `kubectl explain deployment...`로 이미 볼 수 있으므로 **우리 CRD가 그것을 중복으로 나를 이유가 없다.**

`make generate`의 마지막 단계가 그 하위 트리의 설명만 지운다(`hack/trimcrd`).

| | 크기 |
|---|---|
| 트림 전 | 737 KB |
| **트림 후** | **272 KB** (63% 감소) |

**우리 필드 설명은 전부 남는다.** 그것이 필드 의미의 정본이고(이 문서 머리말) `kubectl explain`이 그것을 보여 주는 유일한 경로다. 전부 지우는 `crd:maxDescLen=0`을 쓰지 않는 이유다 — 240 KB까지 내려가지만 **정본을 사용자에게서 숨긴다.**

### 그래도 client-side 한계는 넘는다

272 KB로도 262144를 **10 KB 넘는다.** 설명을 다 지워도(240 KB) 여유가 21 KB뿐이고, **남은 250 KB는 순수 스키마**라 능력을 포기하지 않으면 줄지 않는다.

**그래서 한계 아래로 내려가는 것을 목표로 삼지 않는다.** 아슬아슬하게 통과시켜 놓으면 필드 하나 추가에 `kubectl apply -f`가 조용히 깨지고, **한때 되던 것이 안 되는 것이 처음부터 안 되는 것보다 나쁘다.** 설치 방식을 `--server-side`로 고정하고, 트림은 etcd·API server 부담과 가독성을 위해 한다. etcd 객체 상한(1.5MB)에는 여유가 있다.

---

## status

네 갈래로 나뉜다. **가르는 기준은 "판단에 쓰이는가"** 이고, 그것이 이름에서 읽혀야 한다 ([I-9](invariants.md#i-9-내구-상태의-의미는-하나다)).

| | 판단 입력 | 무엇이 들어가나 | 언제 쓰나 |
|---|---|---|---|
| `transition` | ✅ | **전환 하나**의 커서. 끝나도 남아 **종착 기록**이 된다 ([control-status.md](control-status.md)) | 단계가 전진할 때 · 끝날 때 |
| `collect` | ✅ | 다시 얻기 느려 기억해 두는 관측 | 값이 바뀔 때만 |
| `report` | ❌ | 보고 — `ReportFacts` (아래) | 값이 바뀔 때만 |
| `conditions` | ❌ | 표준 조건 배열 | 전이할 때만 |

**`upgrade` 를 따로 두지 않는다.** agent 업그레이드에는 **`transition` 커서가 없다** — `transition` 은 topology 전환 하나만 가리키고([ADR 0015](decisions/0015-judgment-has-a-priority.md)) 업그레이드는 그것과 **다른 축이라 동시에 돈다.** 한 자리를 나눠 쓸 수 없다.

**대신 `collect.agentRollout` 이 그 일을 한다.** *"관측만으로 복원된다"* 는 사실이 아니다 — 승인 시점의 정책과 이미지 핀은 **관측으로 되살릴 수 없어서** 저장하는 것이고, 저장한다는 것이 곧 커서다 ([control-status.md](control-status.md)).

**`report`는 control이 읽지 않는다.** 조립이 이것을 `Snapshot`에 넣지 않으므로 control은 볼 방법이 없다(E1). 이름이 그 사실을 미리 알려 준다(E3).

### 커서의 모양

```yaml
transition:
  transition: WriterChange   # WriterChange | BlueGreen
  phase: Switch
  step: Started              # Started | Done
  since: <시각>               # 이 단계에 들어온 시각. 만료 계산의 기준
  openedAt: <시각>            # 이 전환이 열린 시각
  endedAt: <시각>             # 없으면 진행 중. 있으면 종착 기록이다
  exit: Timeout              # 없거나 Timeout | Failed. 어느 길로 갔나
  payload: {...}             # 재시작 후 같은 명령을 재생하는 데 필요한 것
```

**`transition` 이 아예 없으면 이 CR 이 전환을 한 번도 안 겪은 것이다.** 끝났다고 지우지 않는다 — 지우면 *"어젯밤 failover 가 있었나"* 를 CR 로 답할 수 없다 ([control-status.md](control-status.md)).

**동시에 둘이 열리지 않는다** — 주도권이 하나이므로 커서도 하나다 ([ADR 0015](decisions/0015-judgment-has-a-priority.md)). 새 전환이 열리면 앞 기록을 덮는다.

### `collect` 가 담는 것

```yaml
collect:
  blueGreen:                          # 지금 보고 있는 배포. 없으면 이 키가 없다
    deploymentIdentifier: bgd-xxxx    # 이 값이 울타리다
    targetMembers: [...]              # green 멤버 목록
  lastDeployment: bgd-yyyy   # 이미 끝낸 것. 위와 다른 뜻이다 (아래)
  agentRollout:                   # 승인된 agent rollout ([upgrade.md](upgrade.md))
    image: ghcr.io/...:v2
    policy: Smart                     # 승인 시점의 정책. 도중에 spec 이 바뀌어도 이것을 따른다
```

**다시 얻는 데 오래 걸리는 것만 여기 온다.** green 멤버 목록은 창 중에 재시작하면 **다시 discovery 를 도는 시간이 곧 전환을 놓치는 시간**이다 ([bluegreen.md](bluegreen.md)).

**RDS 사실은 오지 않는다.** 워커가 기동 시 첫 주기를 즉시 발사하므로([evidence.md](evidence.md)) 공백이 짧다 — 기다릴 것이 없으면 기억할 이유도 없다.

**`deploymentIdentifier` 로 울타리를 친다** — 이전 배포의 좌표를 이번 전환에 쓰지 않는다. **그래서 `targetMembers` 와 한 덩어리여야 한다** — 따로 두면 목록만 남고 어느 배포 것인지 모르는 상태가 생긴다.

**`lastDeployment` 는 울타리가 아니다.** *"이 배포는 이미 끝냈다"* 를 답할 뿐이라 **지금 모으고 있는 목록에 울타리를 칠 수 없다** ([state.md](state.md)). 그래서 `blueGreen` 밖에 있다.

**`agentRollout` 은 rollout 이 수렴하면 지운다.** 남겨 두면 나중에 누가 손으로 그 이미지로 바꿨을 때 **끝난 rollout 의 연장으로 오판한다** ([upgrade.md](upgrade.md)).

**진행도는 여기 없다.** 어느 역할까지 갔는지는 Deployment 의 이미지를 보면 알 수 있으므로 관측으로 복원한다.

### 시각은 전부 "마지막 변경 시각"이다

관측 시각을 저장하면 값이 매번 달라져 "바뀌지 않으면 쓰지 않는다"가 무력화되고 쓰기가 증폭된다. 판단에 필요한 관측 시각은 캐시에서 본다 ([state.md](state.md)).

---

## condition 과 report

### `Type` 은 다섯이다

| `Type` | 참일 때 | 거짓일 때의 `Reason` |
|---|---|---|
| `Ready` | 게시가 관측과 일치한다 | `PendingAck` · `EvidenceUnknown` · `NoCommonContract` · `SelfResumed` |
| `SpecAccepted` | 병합·검증을 통과했다 | `SpecRejected` — 거절 목록이 `message` 에 들어간다 |
| `AgentCompatible` | 살아 있는 agent 전부와 공통 contract 가 있다 | `NoCommonContract` |
| `ReaderFallback` | reader 풀에 writer 가 들어가 있다 | `FallbackInactive` |
| `Transitioning` | 전환 커서가 열려 있다 | `Stable` |

**`Type` 이 상태이고 `Reason` 이 이유다.** `Reason` 을 `Type` 으로 만들면 조건이 무한히 는다.

### 판정 근거가 갈릴 때의 `Reason`

| `Reason` | 무엇을 뜻하나 |
|---|---|
| `EvidenceConflict` | 소스가 서로 다르게 말한다 ([evidence.md](evidence.md)) |
| `EvidenceUnknown` | 근거가 부족해 판단하지 않았다 ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)) |
| `PendingAck` | 게시했고 수렴을 기다린다 |
| `NoCommonContract` | freeze 중이다 ([contract.md](contract.md)) |
| `SpecRejected` | 검증에서 거절됐다 ([workload.md](workload.md)) |
| `SelfResumed` | agent 가 스스로 `RESUME` 했다 ([agent.md](agent.md)). **매니저가 green 개방을 검증하지 못한 채 흘려보냈을 수 있다** ([bluegreen.md](bluegreen.md)) |

**전환 중의 `Reason` 은 전환 이름을 쓴다** — `WriterChange` · `BlueGreen` · `AgentUpgrade` ([control-status.md](control-status.md)).

### `report` 는 표시 전용이다

```go
// ReportFacts 는 control 이 만들기만 하고 읽지 못한다 (I-9, E1).
type ReportFacts struct {
    Writer       string            // 지금 writer 라고 판정한 것
    Readers      []string          // 게시 순서 그대로
    Published    map[Role][]string // 실제로 ConfigMap 에 나가 있는 것
    Health       map[Lane]map[string]string // lane -> 인스턴스 -> healthy · unhealthy · unknown
    AckedPods    map[Role][]string // 게시 generation 에 수렴한 Pod
    Gate         Gate              // 이번 틱에 무엇이 나갈 수 있었나 ([gates.md](gates.md))
    Metadata     MetadataFacts     // RDS 가 준 것 (아래)
    SelfResumed  []string          // 자가 해제가 일어난 Pod ([agent.md](agent.md))
    LastObserved time.Time
}

// MetadataFacts 는 RDS API 가 준 사실이다. 판정은 이것으로 하지 않는다 —
// 5분 주기라 실시간 판정에 못 쓰고([observe-rds.md](observe-rds.md)),
// 여기 있는 이유는 운영자가 클러스터 모양을 볼 자리가 필요해서다.
type MetadataFacts struct {
    Cluster   ClusterMeta            // DescribeDBClusters. 이 클러스터 하나
    Instance  map[string]InstanceMeta // DescribeDBInstances. 그 멤버들
    BlueGreen *BlueGreenMeta          // nil 이면 배포가 없다 (아래)
}

type ClusterMeta struct {
    Identifier string
    Writer     string // IsClusterWriter 인 멤버
    Port       int32
}

type InstanceMeta struct {
    DBI    string // DbiResourceId — 이름이 옮겨 다녀도 물리를 따라간다
    AZ     string
    Class  string
    Status string // RDS 원문 그대로. 소문자다
}

type BlueGreenMeta struct {
    MetadataFunction MetadataFunctionMeta // 함수를 쓸 수 있는가
    DeploymentIdentifier string
    Status               DeploymentStatus
    CreateTime           time.Time
    Partial              bool
    Tasks                []BlueGreenTask

    // 클러스터 -> 인스턴스 이름. 상세는 위 Cluster·Instance 가 든다
    Source map[string][]string
    Target map[string][]string

    ObservedAt time.Time
}

type MetadataFunctionMeta struct {
    Capable      bool
    CapableBlue  bool
    CapableGreen bool
    From         Lane   // 이 결과를 준 쪽
    Err          string
}
```

**`Writer` 와 `Published` 를 나눈 이유**는 *"판정은 바뀌었는데 아직 안 나갔다"* 를 보여 주기 위해서다. 하나로 합치면 그 구간이 안 보인다.

### `Health` 가 lane 별인 이유

```yaml
health:
  source:                        # 지금 쓰는 클러스터. 언제나 있다
    db-0: healthy
    db-1: healthy
  greenTarget:                   # Blue/Green 때만. 없으면 전환이 없다
    db-0-green-a1b2c3: healthy
    db-1-green-a1b2c3: unhealthy   # 아직 안 떴다
```

**전환 중에는 양쪽에 같은 이름이 있을 수 있다.** 스위치가 이름을 갈아 끼우는 구간이 그렇다 — 하나로 합치면 나중 것이 앞 것을 덮고, *"green 이 아직 안 떴나"* 를 물을 수 없게 된다 ([bluegreen.md](bluegreen.md)).

**`greenTarget` 키가 없다는 것 자체가 "전환이 없다" 이다.** 별도 플래그를 두지 않는다.

> **agent 의 표시용 annotation 둘은 여기 들어오지 않는다.** `stats` 는 `total_*` 가 단조 증가라 **1분마다 반드시 바뀌므로**, 여기 넣으면 바로 위 규칙이 무력화되고 **CR 하나마다 1분짜리 쓰기가 영구로 깔린다.** 그 둘은 [프로세스 안에서 화면까지 간다](observe-kube.md).

### `Metadata` 와 `SelfResumed` 가 여기 있는 이유

**`Metadata` 는 판정이 안 쓰는 RDS 사실이다.** `DbiResourceId` 는 이름이 옮겨 다녀도 물리를 따라가므로 전환 뒤 *"같은 물건이었나"* 를 되짚을 수 있고([observe-rds.md](observe-rds.md)), `MetadataFunction.Capable` 이 거짓이면 **전환이 왜 느린지**가 읽힌다 — 함수를 쓰면 `INITIATED` 를 바로 보고 `Switch` 로 가는데, 못 쓰면 blue 가 잠기는 것을 보고 RDS 왕복을 기다린다 ([bluegreen.md](bluegreen.md)).

**`SelfResumed` 는 사고에 가깝다.** 자가 해제가 정상 전환 중에 발동했다는 것은 매니저가 `switchResumeTimeout` 안에 `RESUME` 을 내지 못했다는 뜻이다 ([bluegreen.md](bluegreen.md)의 예산 순서). 그래서 `report` 에만 두지 않고 **`Ready` 의 `Reason`** 으로도 올린다 — 알림을 걸 수 있어야 한다.

**`MetadataFunction.Capable` 은 조건으로 올리지 않는다.** 함수 권한을 안 준 환경에서는 그것이 정상 운영이라 알릴 것이 없다.

**`Gate` 가 여기 있어야 그 구간에 이유가 붙는다.** 둘이 다른데 게이트가 `Open` 이면 *"아직 수렴 중"* 이고, `Closed` 면 *"쓰기가 막혀 있다"* 다 — **같은 화면이 전혀 다른 뜻이 되므로 사유 없이는 운영자가 구별할 수 없다.**

## CRD 스키마로 올리는 검증

**표현할 수 있는 것은 전부 올린다.** 올리면 **저장 자체가 막히므로** 사용자가 `kubectl apply` 에서 바로 안다 — 우리가 나중에 condition 으로 알리는 것보다 낫다.

| 규칙 | 어떻게 |
|---|---|
| `strategy.type` 은 `RollingUpdate` 만 | `+kubebuilder:validation:Enum` |
| `replicas >= 1` | `Minimum=1` |
| `terminationGracePeriodSeconds >= 0` | `Minimum=0` |
| `listen_port` 1~65535 | `Minimum` · `Maximum` |
| `unix_socket_mode` 네 자리 8진수 | `Pattern` |
| PDB 의 `minAvailable`/`maxUnavailable` 정확히 하나 | CEL |
| `selfResumeAfter > switchResumeTimeout` | CEL ([agent.md](agent.md)) |

**나머지는 CEL 로도 안 된다.** 이름 중복·경로 겹침·operator 소유 이름 같은 것은 **우리 상수 목록을 알아야 판정되므로** 코드에서 본다 ([workload.md](workload.md)).

---

## 미확정

*(없음)*
