# CR 공개 설정과 소유권
장르: 규범 · 수명: 설정 계약이 바뀔 때

## 목차

- [이 문서가 다루는 공개 범위](#이-문서가-다루는-공개-범위)
- [공개 API와 자원 이름](#공개-api와-자원-이름)
- [CR 구조 예시](#cr-구조-예시)
- [갈래별 공개 필드](#갈래별-공개-필드)
  - [`spec.secrets`](#specsecrets)
  - [`spec.discovery`](#specdiscovery)
  - [`spec.agent`](#specagent)
  - [`spec.pgbouncer`](#specpgbouncer)
  - [`spec.services`](#specservices)
  - [`spec.topologyPolicy`](#spectopologypolicy)
    - [health와 missing gate](#health와-missing-gate)
    - [일반 failover 연결 처리](#일반-failover-연결-처리)
    - [Blue/Green 전환 정책](#bluegreen-전환-정책)
- [CR field와 Manager option을 가르는 기준](#cr-field와-manager-option을-가르는-기준)
- [PgBouncer 설정의 병합과 소유권](#pgbouncer-설정의-병합과-소유권)
  - [공통값과 역할 override 병합](#공통값과-역할-override-병합)
  - [operator가 고정하는 PgBouncer 설정](#operator가-고정하는-pgbouncer-설정)
- [Agent와 Secret의 경계](#agent와-secret의-경계)
- [검증과 거부의 네 단계](#검증과-거부의-네-단계)
  - [CRD가 저장 전에 거부하는 규칙](#crd가-저장-전에-거부하는-규칙)
  - [병합 뒤 Manager가 거부하는 규칙](#병합-뒤-manager가-거부하는-규칙)
  - [그룹·가용 영역·traffic 검증 규칙](#그룹가용-영역traffic-검증-규칙)
- [기본값·정규화·강제값](#기본값정규화강제값)
- [CRD 설치와 설명 크기](#crd-설치와-설명-크기)
- [status와 공개 입력의 경계](#status와-공개-입력의-경계)
  - [transition과 게시 기록](#transition과-게시-기록)
  - [collect](#collect)
  - [report와 conditions](#report와-conditions)
- [경계의 결론](#경계의-결론)

이 문서는 `PgBouncerAurora` custom resource(CR)에 공개하는 클러스터별 설정과, 프로세스 전체에 적용하는 Manager option의 경계를 설명한다. CR 하나는 Aurora 클러스터 하나와 그 앞의 **PgBouncer 그룹** 집합을 나타낸다. `PgBouncerGroup`은 PgBouncer 워크로드 한 벌의 신원이다. `Role`은 그 그룹이 지는 의무를 정하고 `Name`은 같은 역할 안에서 그룹을 나눈다. writer 그룹 하나는 항상 있고 reader 그룹은 spec이 정한다.

이 경계를 먼저 정하지 않으면 모든 클러스터에 같은 값을 CR마다 반복하거나, 클러스터별로 달라야 하는 값을 프로세스 전체에 강제하게 된다. 그래서 값의 소유권은 사용 편의가 아니라 값이 달라지는 범위로 정한다.

Manager는 CR을 읽고 관측·판단·게시 흐름을 구동하는 operator 프로세스다. Agent는 각 PgBouncer Pod 안에서 게시된 설정을 파일과 명령으로 적용하는 주체다. `Contract`는 Manager와 Agent가 공유하는 wire 형식의 정확한 버전이다. `Desired`는 그룹 ConfigMap의 Contract key에 게시하는 최종 목표 설정이며 `desiredGeneration`은 그 내용 변경을 구분한다. `Ack`는 Agent가 Contract와 실제 적용한 `appliedGeneration`을 Pod annotation에 남긴 기록이다. wire 의미는 [agent-contract.md](agent-contract.md)와 [execution-rendering.md의 generation 절](execution-rendering.md#generation은-그룹과-contract에서-따로-흐른다)이 정한다.

아래 그림의 API 저장 경계에서 **schema pruning**은 CRD에 없는 필드를 저장 전에 제거하고, **marker/CEL**은 field 값과 field 사이 관계를 검사해 잘못된 요청을 거부한다. `tick`은 CR 하나를 직렬로 처리하는 Manager 회차이고, `control`은 그 회차의 고정된 입력에서 topology와 외부 효과를 한 번 판단한다.

```text
프로세스 시작 시 한 번
[operations.md의 Manager option]
  모든 CR에 같은 실행 환경
            │
            ├──────────────────────────────┐
            │                              │
CR마다 독립                                  │
[PgBouncerAurora spec]                     │
  Secret 이름 · Aurora 접속 정보             │
  workload · Service · 전환 정책             │
            │                              │
            ▼                              │
[Kubernetes API 저장 경계]                  │
  미지 필드: schema pruning                 │
  marker/CEL 실패: 저장 거부 ──> API 오류    │
            │                              │
            ▼                              │
[Manager의 CR별 tick] <─────────────────────┘
  공통값 + 역할 override 병합
  병합 뒤 검증 실패 ──> condition·event, 게시 없음
            │
            ▼
[control 판단] ──> [그룹 ConfigMap의 Contract별 Desired]
                         │
                         ▼
                    [Pod의 Agent]
                      Secret 파일 + Desired
                         │
                         ├─ 실패: Ack하지 않고 원인 기록
                         └─ 성공: 파일 적용 뒤 Pod Ack
```

Manager option의 이름·기본값·의미는 [operations.md](operations.md)가 소유하며 이 문서는 그 표를 복사하지 않는다. 관측과 판단의 주체 경계는 [observation-control-execution.md](observation-control-execution.md)를 따른다.

# 이 문서가 다루는 공개 범위

이 문서는 현재 설계가 공개하는 CR 갈래와 그 소유권을 설명한다. `spec.pgbouncer`는 Kubernetes Deployment·Pod 설정을 넓게 받지만, 여기서는 경계를 이해하는 데 필요한 갈래와 대표 field만 보여 준다.

Kubernetes 하위 타입 전체와 정확한 schema는 후속 구현 설계에서 API 타입과 CRD로 확정한다. 확인하지 않은 하위 field를 이 문서만의 판단으로 공개하지 않으며, 현재 설계가 사용하지 않는 field도 근거 없이 되살리지 않는다.

# 공개 API와 자원 이름

공개 API의 그룹·버전·kind는 다음과 같다.

그룹과 버전이 다르면 Kubernetes는 같은 이름도 다른 자원으로 취급한다. 따라서 예시 값이 아니라 공개 계약으로 고정해야 한다.

```yaml
apiVersion: pgbouncer-aurora.io/v1alpha1
kind: PgBouncerAurora
```

CR은 namespace에 속하고 짧은 이름은 `pgba`다. `metadata.name`과 `metadata.namespace`는 Kubernetes가 소유한다. Manager는 [`operations.md`](operations.md)가 정한 감시 범위와 조건을 통과한 CR만 다룬다.

Service의 주소와 Pod 집합은 관측된 topology가 아니라 spec이 정한 그룹 신원으로 고정한다. `Name`이 빈 값인 그룹은 기본 reader 그룹이고, 그 외에는 spec의 `additionalReaders`(기본 reader 그룹 외에 더 만들 reader 그룹을 선언하는 map) 키가 그 그룹의 `Name`이 된다. 자원 이름은 `g.String()`이 정하며 그 값은 `writer`, `reader`, `reader-<키>` 셋 중 하나이고, Deployment·Service·PDB·ConfigMap이 모두 `<cr>-<g.String()>`을 쓴다. Aurora topology는 PgBouncer backend 설정으로 전달하며, instance 이름과 member IP는 CR 이름·Service selector·Pod label에 넣지 않는다.

# CR 구조 예시

CR 구조는 클러스터 접속 재료, client 연결을 실제로 처리하는 writer·reader PgBouncer Pod인 **data plane**, 고정 client 주소, 관측·전환 정책을 서로 다른 갈래에 둔다.

이 구분이 있어야 연결에 필요한 값과 변화에 대응하는 정책을 섞지 않고 검증할 수 있다.

아래 값은 현재 설계의 공개 갈래와 대표 field를 한 CR에서 보여 주는 예시다. 기본값이 계약인 항목은 뒤의 표에 따로 표시한다.

```yaml
apiVersion: pgbouncer-aurora.io/v1alpha1
kind: PgBouncerAurora
metadata:
  name: orders
  namespace: db
spec:
  secrets:
    manager: orders-manager
    user: orders-user

  discovery:
    clusterName: orders-aurora
    endpointDomain: abc.ap-northeast-2.rds.amazonaws.com
    port: 5432
    database: postgres
    sslMode: verify-full

  agent:
    image: ghcr.io/imweb/pgbouncer-agent:v0.3.0
    logFormat: plain
    upgradePolicy: rollout
    upgradeWindow: "0 3 * * *"
    selfResumeAfter: 1m
    podReclaimTimeout: 5m

  pgbouncer:
    image: ghcr.io/imweb/pgbouncer:1.24
    replicas: 2
    zoneNodeLabel: topology.kubernetes.io/zone
    config:
      pgbouncer:
        pool_mode: transaction
        listen_port: "6432"
      databases:
        "*": {}
      users: {}
    writer:
      replicas: 2
    reader:
      enabled: true
      replicas: 4
    additionalReaders:
      az-a:
        zone: ap-northeast-2a
        include: []
        exclude: ["orders-1"]
        inReaderService: true
        replicas: 2

  services:
    writer:
      type: ClusterIP
      port: 6432
    reader:
      type: ClusterIP
      port: 6432
      trafficDistribution: PreferSameZone

  topologyPolicy:
    unhealthyThreshold: 3
    unhealthyAfter: 5s
    healthyThreshold: 2
    healthyAfter: 5s
    missingThreshold: 3
    missingAfter: 30s
    writerIsAlsoReader: false
    dropOldWriterConnections: false
    bluegreen:
      enabled: true
      switchTimeout: 2m
      switchResumeTimeout: 30s
      dropBlueConnections: true
      suspendBlueWriteConnections: true
```

예시에서 먼저 알아야 할 전환·Agent 값은 다음과 같다.

- `upgradePolicy`는 허가된 Agent image·구성 변경을 적용하는 방식이다. `rollout`은 승인된 그룹을 일반 Deployment rollout으로 교체하고, `smart`는 reader 그룹을 키 정렬로 수렴시킨 뒤 writer 그룹을 교체하며, `none`은 자동 image 교체를 하지 않는다.
- `upgradeWindow`는 Agent 교체 허가 사건을 만드는 cron 식이다. 값이 있으면 startup은 놓친 최신 예약 사건만 확인하고 다음 예약 시각까지 잔다.
- `selfResumeAfter`는 Manager가 돌아오지 않을 때 Agent가 가능한 PAUSE를 로컬에서 해제하는 최후 안전 시간이고, `podReclaimTimeout`은 현행 Ack를 내지 못한 Pod를 회수하기 전에 기다리는 시간이다.
- health threshold·after는 주소를 backend 목록에 넣고 빼는 조건이며, missing threshold·after는 SQL 목록에서 사라진 주소의 monitor를 끝내는 조건이다.
- `writerIsAlsoReader`는 reader 후보가 없을 때 writer를 reader 경로에 포함할지 정하고, `dropOldWriterConnections`는 이전 writer를 사용 중인 PgBouncer client 연결 정리 여부를 정한다.
- `switchTimeout`은 source 인계가 늦을 때 중간 게시와 가능한 PAUSE를 안전 회수 경로로 넘기는 시점이고, `switchResumeTimeout`은 PAUSE가 남을 수 있는 시간을 더 짧게 제한한다. `dropBlueConnections`는 old blue client 정리, `suspendBlueWriteConnections`는 green 쓰기 정지를 각각 고른다.

Agent의 `imagePullPolicy`와 `resources`도 CR field다. 두 값은 init container와 sidecar에 함께 적용한다. 정확한 Kubernetes 하위 타입은 이 문서가 다시 정의하지 않는다.

# 갈래별 공개 필드

CR의 각 갈래는 한 질문에 답한다. `secrets`는 어떤 자격으로 붙는지, `discovery`는 Aurora를 어떻게 찾는지, `pgbouncer`는 무엇을 배치하는지, `services`는 client가 어디로 붙는지, `topologyPolicy`는 topology 변화에 어떻게 반응하는지, `agent`는 Pod 안의 적용 주체를 어떻게 운영하는지 답한다.

새 필드가 두 질문에 동시에 답하면 소유권이 흔들리고 병합·검증 위치도 불명확해진다. 특히 Aurora 접속에 없어서는 안 되는 값은 `discovery` 또는 `secrets`에 두고, 접속한 뒤 변화에 대응하는 값은 `topologyPolicy`에 둔다.

아래 절은 공개 필드의 의미와 사용 지점을 설명한다. Manager option이나 구현 내부 상수는 이 갈래에 넣지 않는다.

다음 그림은 각 갈래의 소비 주체와 렌더 결과를 잇는다. `control`은 topology와 허용할 효과를 판단해 한 tick의 최종 결과인 Decision을 만들고, `renderer`는 검증된 CR과 Decision을 Kubernetes 자원·Desired로 바꾼다. Secret 평문은 ConfigMap에 넣지 않고 data plane Pod 안에서만 Desired와 결합한다.

```text
CR
├─ spec.secrets ───── Secret 이름 ─┐
├─ spec.discovery ─── 접속 값 ─────┴─> Manager ──> Aurora 관측 연결
├─ spec.topologyPolicy ───────────────> control ──> topology 판단
├─ spec.pgbouncer ─┐
├─ spec.services ──┴──────────────────> renderer ─┬─> Deployment·Service·PDB
│                                                 └─> 그룹 ConfigMap Desired
└─ spec.agent ────────────────────────┬─> control ──> Agent 교체 승인
                                      └─> renderer ──> Pod 안 Agent 실행 정책

Kubernetes Secret ─┬─ API 읽기 ──────────────────> Manager 관측 연결 자격
                   └─ volume mount ───────────────┐
그룹 ConfigMap Desired (Secret 평문 없음) ────────┤
                                                  ▼
                               ┌──── data plane Pod 경계 ────┐
                               │ Agent가 Desired와 Secret    │
                               │ 평문을 파일로 결합           │
                               └──────────────────────────────┘
```

## `spec.secrets`

`spec.secrets`는 Manager와 Agent가 필요한 자격 증명의 Secret 이름을 보관하는 갈래다.

평문을 CR이나 ConfigMap에 복사하면 비밀의 저장 위치가 늘어난다. 이름만 공유해 Secret을 유일한 저장 위치로 남긴다.

| 경로 | 의미 |
|---|---|
| `spec.secrets.manager` | Manager가 SQL discovery·monitor·Blue/Green metadata 연결에 쓰고, Agent가 PgBouncer admin·stats 콘솔 계정을 만드는 데 쓰는 Secret 이름 |
| `spec.secrets.user` | Agent가 PgBouncer의 `userlist.txt`를 만드는 데 쓰는 user Secret 이름. 없으면 사용자 목록은 비지만 manager 계정은 별도로 렌더함 |

manager Secret은 `admin_username`, `admin_password`, `stats_username`, `stats_password`라는 평평한 키를 제공한다. Manager는 API로 읽어 관측 연결 자격에만 쓰고, Agent는 Pod에 투영된 파일로 읽는다.

어느 주체도 Secret 평문을 `Desired`, ConfigMap, CR status에 싣지 않는다. Secret 값이 필요한 렌더를 Manager가 대신하면 비밀이 ConfigMap으로 이동하므로 허용하지 않는다.

## `spec.discovery`

`spec.discovery`는 현재 사용 중인 **source Aurora 클러스터**에 접속하고 instance hostname을 조합하는 데 꼭 필요한 값의 갈래다. Blue/Green 전환 전에는 source가 blue 클러스터다.

이 값이 없으면 관측을 시작할 수 없다. 접속 뒤의 변화 대응 정책과 섞지 않기 위해 topologyPolicy와 분리한다.

| 경로 | 의미 |
|---|---|
| `spec.discovery.clusterName` | 현재 Aurora 클러스터 이름과 cluster endpoint prefix |
| `spec.discovery.endpointDomain` | cluster prefix를 뺀 endpoint domain suffix |
| `spec.discovery.port` | source 클러스터의 SQL discovery와 평상시 monitor 포트 |
| `spec.discovery.database` | SQL discovery와 monitor가 질의할 PostgreSQL database |
| `spec.discovery.sslMode` | source PostgreSQL 연결의 TLS mode |

SQL discovery는 아래 규칙으로 접속 이름을 만든다.

```text
writer cluster endpoint = clusterName + ".cluster-" + endpointDomain
reader cluster endpoint = clusterName + ".cluster-ro-" + endpointDomain
instance endpoint       = server_id + "." + endpointDomain
```

`spec.discovery.port`는 source, 즉 blue 클러스터의 포트다. Blue/Green target 포트는 이 값을 재사용하지 않고 Blue/Green metadata의 `TargetPort` 또는 RDS endpoint port에서 얻는다.

`endpointDomain`이 비어 있으면 유효한 instance hostname을 만들 수 없다. SQL discovery와 monitor가 같은 인스턴스를 같은 이름으로 추적해야 하므로, RDS가 주소를 제공하더라도 instance hostname은 `server_id + endpointDomain` 규칙 하나로 만든다.

## `spec.agent`

`spec.agent`는 각 data plane Pod 안에서 설정을 적용하는 Agent의 image와 수명 정책을 정하는 갈래다.

Agent rollout과 topology 전환은 서로 다른 상태 축이지만 둘 다 Pod나 ConfigMap을 바꿀 수 있으므로 동시에 실행하지 않는다. Contract가 일치하는 일반 교체는 topology 전환이 열리면 허가만 보존하고 image patch와 Pod 회수를 멈춘다. Contract가 다른 clean cutover의 단계와 그룹 순서는 [agent-upgrade.md의 clean cutover 절](agent-upgrade.md#contract-변경은-승인된-clean-cutover로-끝낸다)이 소유한다.

| 경로 | 의미 |
|---|---|
| `spec.agent.image` | 승인된 Agent 교체의 목표 image pin. 비어 있으면 승인 시점의 최신 Ready Manager leader Pod가 실제로 실행 중인 image를 사용한다. 현재 leader가 최신 revision인지 확인해 옛 leader가 Agent를 과거 image로 되돌리는 일을 막고, 허가가 없으면 현재 Deployment image를 보존 |
| `spec.agent.imagePullPolicy` | init container와 sidecar에 함께 적용하는 image pull policy |
| `spec.agent.resources` | init container와 sidecar에 함께 적용하는 resource 설정 |
| `spec.agent.logFormat` | Agent 로그 형식. 허용값은 `plain`, `json` |
| `spec.agent.upgradePolicy` | Agent image 교체 정책. `none`은 자동 교체 안 함, `rollout`은 승인된 그룹을 일반 rollout, `smart`는 reader 그룹을 키 정렬로 수렴시킨 뒤 writer 그룹 교체 |
| `spec.agent.upgradeWindow` | 벽시계 기준 rollout 허가 시각. 값이 없으면 leader process startup에서 한 번 허가한다. 값이 있으면 startup에서 마지막 처리 시각과 최신 예약 시각을 비교해 놓친 허가 하나만 복원하고 다음 cron 발생까지 대기 |
| `spec.agent.selfResumeAfter` | Manager가 사라진 채 `PAUSE`가 오래 유지될 때 Agent가 스스로 `RESUME`하기까지의 시간. 기본값은 `1m` |
| `spec.agent.podReclaimTimeout` | 현재 게시를 Ack하지 않는 serving Pod를 회수하기 전에 기다리는 시간. 기본값은 `5m` |

`upgradePolicy`는 topology 변화에 반응하지 않는다. Failover, Blue/Green, reader 변화, health 변화, 일반 reconcile은 새 Agent rollout을 시작하지 못한다.

세 시간 경계는 다음 순서를 지킨다.

```text
switchResumeTimeout < selfResumeAfter < query_wait_timeout
```

`query_wait_timeout`은 PgBouncer가 client 요청에 서버 연결을 내주기까지 기다리는 최종 상한이다. Agent의 안전망이 이 상한보다 먼저 `RESUME`해야 대기 중인 요청이 먼저 실패하지 않는다.

`query_wait_timeout`은 사용자가 `spec.pgbouncer.config.pgbouncer` map에 적는 PgBouncer 값이므로 CRD 검증과 병합 검증은 이 마지막 경계를 강제하지 않으며, `selfResumeAfter < query_wait_timeout`은 운영자가 지켜야 하는 관계다.

`selfResumeAfter`는 정상 제어 경로를 대신하지 않는다. Manager가 `RESUME`을 보내지 못한 사고에서 쓰기 정지를 무한히 붙들지 않기 위한 마지막 안전망이다.

## `spec.pgbouncer`

`spec.pgbouncer`는 PgBouncer 그룹의 공통 workload와 그룹별 차이, PgBouncer 설정 map을 담는 갈래다.

공통값을 먼저 두고 실제로 다른 값만 그룹별 override로 적어야 그룹의 설정이 불필요하게 갈라지지 않는다.

reader 그룹은 자기 그룹 Service와 별개로 대표 Service에 붙을 수 있다. 편입은 그 그룹의 Pod를 대표 Service가 함께 고르게 하는 것이고, 대표 Service는 그렇게 편입한 reader 그룹들의 Pod를 함께 고르는 Service 하나이며 이름은 `<cr>-reader`다.

| 경로 | 의미 |
|---|---|
| `spec.pgbouncer.image` | PgBouncer image |
| `spec.pgbouncer.replicas` | 모든 그룹에 공통으로 적용하는 workload replica 수 |
| `spec.pgbouncer.zoneNodeLabel` | 그룹의 `zone`을 노드에서 찾을 때 읽는 노드 label key. 기본값은 `topology.kubernetes.io/zone`이고 사용자가 바꿀 수 있다. 값 자체에는 허용값 제한을 두지 않는다 |
| `spec.pgbouncer.config.pgbouncer` | PgBouncer `[pgbouncer]` 설정 map |
| `spec.pgbouncer.config.databases` | PgBouncer `[databases]` 설정 map |
| `spec.pgbouncer.config.users` | PgBouncer `[users]` 설정 map |
| `spec.pgbouncer.writer.replicas` | writer 그룹을 덮는 replica override |
| `spec.pgbouncer.reader.enabled` | 기본 reader 그룹을 만드는지. 기본값은 `true`이고, `false`면 그 그룹이 spec 집합에서 빠지므로 그 그룹의 Deployment·Service·ConfigMap·PDB를 지운다 |
| `spec.pgbouncer.reader.replicas` | 기본 reader 그룹(`Name`이 빈 값)을 덮는 replica override |
| `spec.pgbouncer.additionalReaders` | 기본 reader 그룹 외에 더 만드는 reader 그룹 map. 키 하나가 그룹 하나이고 키가 그 그룹의 `Name`이 된다. 최대 네 개이고 다섯 개 이상이면 거부한다 |
| `spec.pgbouncer.additionalReaders[*].zone` | 그 그룹이 담을 가용 영역 이름(`ap-northeast-2a`). 없으면 가용 영역으로 거르지 않는다. `zone`은 추가 reader 그룹 항목에만 둔다 |
| `spec.pgbouncer.additionalReaders[*].include` | 그룹에 담을 member 이름 목록. 비면 모든 reader이고, 값이 있으면 그 이름들과의 교집합만 남긴다 |
| `spec.pgbouncer.additionalReaders[*].exclude` | 그룹에서 뺄 member 이름 목록. 항상 차집합으로 뺀다 |
| `spec.pgbouncer.additionalReaders[*].inReaderService` | 그 그룹을 대표 Service `<cr>-reader`에 편입할지. 기본값은 `false`. 편입한 그룹의 Pod가 대표 Service의 endpoint가 된다. 기본 reader 그룹은 대표 Service 자리 그 자체여서 이 field를 받지 않는다 |
| `spec.pgbouncer.additionalReaders[*]`(그룹 항목 자체) | 그룹별 workload override. `replicas`·`deploymentMetadata`·`podMetadata`·`nodeSelector`·`affinity`·`tolerations`·`resources`·`podDisruptionBudget`을 받고 `config`는 받지 않는다 |

그룹 집합은 **spec만으로 결정한다.** 관측 결과로 그룹을 만들거나 지우지 않는다. writer 그룹 하나는 항상 있고, `reader.enabled`가 참이면 기본 reader 그룹이, `additionalReaders`의 키마다 reader 그룹이 하나씩 생긴다. spec에서 사라진 그룹의 Deployment·Service·ConfigMap·PDB는 지운다. 활성 Blue/Green cursor나 Agent 교체 승인이 진행 중이면 새 그룹 생성만 보류하고 기존 그룹의 관측·게시·Ack는 그대로 진행한다.

`additionalReaders`의 키는 RFC 1123 label 형식이고 `writer`·`reader`는 쓸 수 없다. 키가 그대로 자원 이름의 일부가 되므로 `<cr>-reader-<키>`가 63자를 넘으면 자원을 만들 수 없어 거부한다. 상한과 키 규칙의 판정은 [그룹·가용 영역·traffic 검증 규칙](#그룹가용-영역traffic-검증-규칙)이 정한다.

`zone`을 쓴 그룹의 member는 이번 generation의 reader 중에서만 고르고 현재 writer는 항상 제외한다. 역할은 failover로 바뀌므로 정적 목록이 아니라 매 tick의 역할로 판단한다. 가용 영역을 아직 확인하지 못한 member는 넣지 않고, `include`가 비어 있지 않으면 교집합을 취하며 `exclude`는 항상 차집합으로 뺀다. 그 뒤 기존 health gate와 정렬은 그룹 안에서 그대로 적용한다. `zone`을 쓴 그룹인데 RDS의 가용 영역 자료가 없으면 새 목록을 만들지 않고 현행 게시를 유지한다. `zone`을 쓰지 않은 그룹은 그 자료가 필요 없다.

현재 설계가 공개하는 workload 표면에는 다음 항목이 포함된다.

- `nodeSelector`, `affinity`, `tolerations`
- `volumes`, `volumeMounts`, `sidecars`, `extraInitContainers`
- `podDisruptionBudget`
- PgBouncer container의 표준 `command`, `env`, `resources`, probe
- `strategy.type`, `terminationGracePeriodSeconds`
- `deploymentMetadata`, `podMetadata`

이 목록은 Kubernetes Deployment·Pod 전체를 복제한 것이 아니다. 추가 container는 `sidecars`와 `extraInitContainers`로 표현한다. PgBouncer·Agent·init container의 예약 이름과 operator가 소유하는 volume·mount 경로는 사용자가 덮지 못한다.

`strategy.type`은 serving Pod를 전부 없애는 `Recreate`를 허용하지 않고 `RollingUpdate`만 받는다. `deploymentMetadata`와 `podMetadata`는 각각 해당 Kubernetes 자원에 병합하되 operator가 소유하는 label·selector·ownerReference와 충돌하면 병합 검증에서 거부한다.

그룹마다 고정 Deployment 하나를 가진다. writer 그룹은 하나뿐이고 reader 그룹은 spec이 정한 만큼 있다. topology 변화는 Pod template 변경이 아니라 그룹 ConfigMap의 `Desired`로 전달한다. Deployment 변경은 image·resource·probe·nodeAffinity 같은 Pod 설정 변화에만 쓴다.

Deployment·Service·PDB·ConfigMap 이름은 그룹마다 `GroupName(cr, g)` = `<cr>-<g.String()>` 하나가 정한다. `g.String()`은 `writer`, `reader`, `reader-<키>` 셋 중 하나이므로 기본 reader 그룹의 Deployment 이름 `<cr>-reader`와 대표 Service 이름 `<cr>-reader`가 같다. 객체 종류가 달라 충돌이 아니다.

label이 쓰이는 자리는 다섯이고, 각 자리의 집합은 고정이다. ReplicaSet selector(불변)는 `LabelName`·`LabelCR`·`LabelGroup`으로 그 그룹의 Pod 교체 대상을 정한다. Pod template은 그 셋에 `LabelRole`·`LabelManagedBy`·`LabelReaderService`(편입한 그룹만 `"true"`)·`LabelTraffic`(항상 `"true"`)을 더해 그룹의 Pod를 만든다. 그룹 Service selector는 `LabelName`·`LabelCR`·`LabelGroup`과 `LabelTraffic=true`로 자기 그룹의 Pod를 고른다. 대표 Service `<cr>-reader` selector는 `LabelName`·`LabelCR`·`LabelRole=reader`·`LabelReaderService=true`·`LabelTraffic=true`로 편입한 reader 그룹 여럿의 Pod를 한꺼번에 고르고, `LabelGroup`은 넣지 않는다. 객체 metadata labels(Deployment·Service·PDB·ConfigMap)는 `LabelName`·`LabelCR`·`LabelGroup`·`LabelManagedBy`로 operator가 만든 객체를 식별한다. 편입한 그룹이 하나도 없으면 대표 Service를 만들지 않고 Warning event로 알린다.

traffic 게이트는 연결 가능한 host가 없는 그룹을 Service 라우팅에서 빼는 Pod label이고, 그 값은 `LabelTraffic`이다. Service selector는 값이 같은지만 보는 equality selector이므로 게이트는 label 값이 `"true"`인 Pod를 고르는 방식으로만 표현할 수 있고, ReplicaSet selector에 넣으면 selector가 곧 Pod 교체 요구가 된다. 그래서 Pod template에는 `"true"`로 고정하고 값을 내릴 때는 살아 있는 Pod만 patch한다. 다만 살아 있는 Pod에 직접 붙인 label을 ReplicaSet이 되돌리는지 여부는 아직 미확인이라 [live 하네스에서 실측할 항목](execution-rendering.md#service와-deployment는-topology에-반응하지-않는다)이다. 게이트는 대표 Service와 그룹 Service 모두에 적용하고 writer 그룹에는 적용하지 않는다. CR의 모든 reader 그룹이 꺼질 상황이면 아무도 끄지 않는다 — 게이트는 언제나 일부만 빼는 도구다.

`zone`이 있는 그룹에는 `requiredDuringSchedulingIgnoredDuringExecution` nodeAffinity를 합성한다. `{key: zoneNodeLabel, operator: In, values: [zone]}`를 기존 모든 `nodeSelectorTerms`의 `matchExpressions`에 더하고, term이 없으면 term 하나를 만든다. 같은 term 안의 `matchExpressions`는 AND이므로 사용자 조건과 함께 성립한다. `topologySpreadConstraints`로는 특정 가용 영역에 고정할 수 없고 분산만 하므로 nodeAffinity를 쓴다. writer 그룹은 가용 영역에 고정하지 않는다 — writer의 가용 영역은 failover로 바뀌므로 고정하면 장애 대응 중에 Pod 재스케줄이 끼어든다.

## `spec.services`

`spec.services`는 애플리케이션이 writer·reader PgBouncer에 접속하는 고정 client 주소를 정하는 갈래다.

Service가 Aurora member를 직접 따라가면 client routing과 database routing이 섞여 failover마다 Kubernetes 자원이 흔들린다.

| 경로 | 의미 |
|---|---|
| `spec.services.writer.type` | writer 그룹 Service의 type. 설계 예시는 `ClusterIP` |
| `spec.services.writer.port` | writer 그룹 Service가 노출하는 port |
| `spec.services.reader.type` | reader 그룹 Service와 대표 Service의 type. 설계 예시는 `ClusterIP` |
| `spec.services.reader.port` | reader 그룹 Service와 대표 Service가 노출하는 port |
| `spec.services.reader.trafficDistribution` | 대표 Service `<cr>-reader`가 client와 같은 가용 영역의 endpoint를 우선할지. 받는 값은 `PreferSameZone` 하나이고, 비우면 이 field 없이 만든다 |

각 `spec.services.*.port`는 client가 보는 Service port다. Pod 안에서 PgBouncer가 실제로 듣는 port는 `listen_port`이고, renderer가 Service의 `targetPort`를 그 값으로 맞춘다. 그래서 두 번호는 달라도 되며, 예시가 둘 다 `6432`로 둔 것은 노출 port와 수신 port에 같은 번호를 쓴 구성일 뿐이다. `listen_port`를 역할 override로 갈라놓지 못하는 이유도 여기에 있다. 모든 그룹의 Service와 Agent 렌더가 같은 수신 port를 봐야 한다.

Service의 Pod 집합은 topology가 아니라 spec이 정한 그룹 신원으로 고정한다. 그룹 Service는 자기 그룹의 Pod를 고르고, 대표 Service `<cr>-reader`는 편입한 reader 그룹의 Pod만 고른다. 현재 Aurora backend는 PgBouncer 설정에서만 바뀐다.

`trafficDistribution`은 대표 Service에만 넣고 그룹 Service에는 넣지 않는다. 그룹 Service는 그룹 하나를 가리키는 주소이지 가용 영역별로 나눠 받는 주소가 아니다. `PreferSameZone`이 아닌 값은 저장 전 marker가 거부한다. `services.writer`에 값을 적으면 거부한다 — 가용 영역을 보는 라우팅은 대표 Service에만 뜻이 있다. `internalTrafficPolicy: Local`과 함께 적어도 거부한다. Local이 우선하고 폴백 없이 트래픽을 버려서, 가용 영역 고정을 켠 채로 일부 트래픽이 조용히 사라지기 때문이다.

reader 그룹은 `spec.services.reader` 한 벌을 공유한다. `additionalReaders` 항목에는 Service 설정이 따로 없으므로 모든 reader 그룹 Service가 이 type·port·사용자 label을 그대로 쓴다. writer 그룹은 `spec.services.writer`를 쓴다.

`PreferSameZone`은 Kubernetes `PreferSameTrafficDistribution` feature gate가 1.33 Alpha, 1.34 Beta 기본 켜짐, 1.35 Stable이다. 그래서 이 설계가 요구하는 Kubernetes 버전은 **1.34 이상**이다. 1.33에서는 feature gate를 직접 켜야 하고 1.32 이하는 쓸 수 없다.

`ExternalName`은 data plane이 아니므로 거부하고 protocol은 TCP만 허용한다. `nodePort`, `externalTrafficPolicy`, LoadBalancer 전용 field, `healthCheckNodePort`, `sessionAffinityConfig`처럼 Service type과 맞지 않는 조합도 게시 전에 거부한다.

## `spec.topologyPolicy`

`spec.topologyPolicy`는 Aurora에 접속한 뒤 관측 결과를 어떻게 해석하고 topology 변화에 어떻게 반응할지 정하는 갈래다.

연결 재료와 변화 대응 정책은 바뀌는 이유가 다르다. 이 갈래에는 클러스터마다 다른 판정·전환 정책만 둔다.

### health와 missing gate

health gate는 instance를 backend 목록에 넣거나 뺄지 정하고, missing gate는 discovery에서 사라진 instance를 monitor 대상으로 언제까지 붙들지 정한다.

두 판단을 하나로 합치면 잠시 강등·재시작 중인 이전 writer를 너무 일찍 버리거나, 삭제된 instance를 끝없이 관측하게 된다.

| 경로 | 기본값 | 의미 |
|---|---:|---|
| `spec.topologyPolicy.unhealthyThreshold` | `3` | 연속 실패 횟수 |
| `spec.topologyPolicy.unhealthyAfter` | `5s` | 실패가 이어져야 하는 시간 |
| `spec.topologyPolicy.healthyThreshold` | `2` | unhealthy 대상의 연속 성공 횟수 |
| `spec.topologyPolicy.healthyAfter` | `5s` | unhealthy 대상이 성공 상태를 유지해야 하는 시간 |
| `spec.topologyPolicy.missingThreshold` | `3` | 성공한 SQL discovery 회차에서의 연속 미관측 횟수 |
| `spec.topologyPolicy.missingAfter` | `30s` | 미관측 상태가 이어져야 하는 시간 |

각 threshold와 지속 시간은 AND로 묶는다. 이미 healthy인 대상에는 healthy 복구 조건을 다시 적용하지 않는다. SQL discovery 회차 자체가 실패했으면 missing을 누적하지 않는다.

마지막 reader host는 unhealthy라는 이유만으로 목록을 비워 제거하지 않는다. 실제 reader가 없으면 writer를 fallback으로 넣어 그룹의 목록을 비우지 않는다. writer를 reader 목록에 더하는 일과 이 fallback은 기본 reader 그룹에서만 한다 — 추가 reader 그룹에는 둘 다 적용하지 않는다.

### 일반 failover 연결 처리

일반 failover 연결 정책은 **Aurora와 PgBouncer 사이의 server connection**과 **애플리케이션과 PgBouncer 사이의 client connection**을 구분한다.

Aurora failover는 이전 writer로 열린 database-side server connection을 끊을 수 있다. 그러나 애플리케이션의 client session은 PgBouncer에 남을 수 있으므로 Blue/Green처럼 모든 쓰기 요청을 먼저 PAUSE할 이유는 없다.

| 경로 | 기본값 | 의미 |
|---|---:|---|
| `spec.topologyPolicy.writerIsAlsoReader` | `false` | 실제 reader가 있을 때 writer를 reader 목록에도 넣을지 결정. reader가 없으면 값과 무관하게 fallback 적용. writer를 더하는 일과 fallback은 기본 reader 그룹에서만 하고 추가 reader 그룹에는 적용하지 않음 |
| `spec.topologyPolicy.dropOldWriterConnections` | `false` | RELOAD 뒤 이전 writer server에 연결돼 있던 PgBouncer client를 찾아 끊을지 결정 |

`dropOldWriterConnections`가 켜지면 Agent는 이전 writer server를 참조하는 active client를 찾아 `KILL_CLIENT`한다. 꺼지면 RELOAD가 표시한 옛 server 연결만 자연스럽게 정리되도록 둔다. 구체적인 조회와 명령 순서는 [Agent 적용 계약](agent-contract.md#kill_client는-옛-backend를-붙든-active-client만-끊는다)이 정한다.

일반 failover의 30초 창 `writerChangeTimeout`은 사용자 설정이 아닌 내부 시나리오 상수다. Aurora failover API가 목표 소요 시간을 입력받지 않고, 실측된 8.8~13.7초의 writer 부재를 30초 상수가 전부 덮으므로 이 값을 CR field나 Manager option으로 노출하지 않는다. 만료는 실패가 아니라 이전 writer를 기다리기를 끝내는 경계다. 시나리오 상세는 [reader-writer-scenarios.md](reader-writer-scenarios.md), option으로 만들지 않는 이유는 [operations.md](operations.md)가 정한다.

### Blue/Green 전환 정책

Blue/Green 정책은 source에서 target으로 backend를 바꾸는 전환을 켜고, 중간 게시와 `PAUSE`를 안전하게 회수할 시점, 쓰기 재개 상한과 이전 연결 처리 방식을 정한다.

Aurora의 실제 전환 소요 시간은 Manager가 미리 알 수 없고 workload마다 다르다. 따라서 안전 회수 시점은 프로세스 공통값이 아니라 CR별 `switchTimeout`으로 둔다. 이 값은 source 인계 증거를 생략하거나 전환 수명 전체를 강제로 끝내는 상한이 아니다.

| 경로 | 기본값 | 의미 |
|---|---:|---|
| `spec.topologyPolicy.bluegreen.enabled` | `true` | Blue/Green 관측과 전용 전환 경로를 켬. 꺼도 일반 writer·reader 시나리오는 topology를 따라감 |
| `spec.topologyPolicy.bluegreen.switchTimeout` | `2m` | source 인계가 늦을 때 중간 게시와 `PAUSE`를 안전 회수 경로로 넘기는 시점. 표준 이름 게시에는 source SQL 인계 증거가 여전히 필요 |
| `spec.topologyPolicy.bluegreen.switchResumeTimeout` | `30s` | `PAUSE`부터 writer `RESUME`까지의 상한 |
| `spec.topologyPolicy.bluegreen.dropBlueConnections` | `true` | host 변경 뒤 blue backend에 남은 연결을 끊을지 결정 |
| `spec.topologyPolicy.bluegreen.suspendBlueWriteConnections` | `true` | 전환 중 쓰기 연결을 `PAUSE`로 붙들지 결정 |

`suspendBlueWriteConnections`가 켜져 있고 target writer가 아직 쓰기 개방되지 않았으면 쓰기를 잠시 붙드는 경로를 고른다. target이 이미 개방됐거나 이 값이 꺼져 있으면 멈추지 않는 경로를 고른다.

`dropBlueConnections`는 쓰기를 붙들지 결정하는 값이 아니다. host를 바꾼 뒤 source에 남은 client 연결을 끊을지만 정한다. 연결 정리와 쓰기 정지는 서로 다른 축이다.

# CR field와 Manager option을 가르는 기준

CR field와 Manager option은 값이 달라지는 범위로 나눈다. **클러스터마다 다른 값은 CR field이고, 모든 CR에 같은 값은 Manager option이다.**

이 기준이 없으면 같은 운영값을 CR마다 반복하거나 한 클러스터의 전환 정책을 모든 클러스터에 강제하게 된다.

CR field는 CR과 함께 저장되고 그 CR을 처리하는 tick에만 적용된다. Secret 이름·Aurora 접속 정보, PgBouncer·Service 설정, health·missing 판정, failover·Blue/Green 연결 정책, Agent image·회수 정책이 여기에 속한다.

Manager option은 프로세스가 시작될 때 읽고 Manager가 맡은 모든 CR에 같은 실행 환경으로 적용한다. 구체적인 option 이름·기본값·의미와 검증 규칙은 [`operations.md`](operations.md)만 정의한다.

예외처럼 보이는 내부 상수도 자동으로 option이 되지 않는다. 사용자가 조정할 근거가 없고 실측 하나로 범위를 덮는 값은 내부 규칙으로 남긴다. 반대로 CR이 프로세스 전체의 실행 주기나 동시성을 덮어쓰는 field도 만들지 않는다.

# PgBouncer 설정의 병합과 소유권

`spec.pgbouncer.config`는 PgBouncer INI의 세 영역을 map으로 받는다.

map을 구분해야 사용자 설정을 보존하면서 topology가 바꾸는 backend 값과 operator가 강제하는 값을 정확한 위치에 넣을 수 있다.

```text
config.pgbouncer    [pgbouncer]
config.databases    [databases]
config.users        [users]
```

`[databases]`의 backend `host`와 `port`는 사용자가 최종값을 정하는 영역이 아니다. control이 게시한 backend host와 port를 그룹 ConfigMap의 `Desired`에 주입한다.

## 공통값과 역할 override 병합

병합은 공통 workload·설정에 writer 또는 reader override를 한 번 적용하는 절차다.

두 곳에서 병합하면 판단이 본 spec과 renderer가 쓴 spec이 달라질 수 있다. Manager는 CR 한 copy에서 공통값과 역할 override를 한 번만 병합하고, 같은 결과를 control과 renderer에 전달한다.

```text
spec.pgbouncer 공통 workload·설정
                │
                ├─ 역할 override(writer·reader) ─ 설정(config)과 workload를 모두 덮는다
                ├─ 그룹 항목 override(additionalReaders) ─ workload만 덮고 config는 받지 않는다
                │
                ▼
         그룹별 병합 결과
          ├─ 검증 실패 ──> 거부 목록
          └─ 검증 성공 ──> Deployment·Service·PDB·Desired
```

공통값과 override를 모두 합친 뒤 검증한다. 공통값이 유효해도 override가 깨졌으면 해당 병합 결과는 거부한다. 가능한 모든 이유를 한 번에 모아 사용자가 한 항목씩 반복해서 고치지 않게 한다.

추가 reader 그룹의 항목은 `replicas`·metadata·scheduling·`resources`·PDB 같은 workload override만 받고 `config`는 받지 않는다. 그룹마다 PgBouncer 설정을 따로 받으면 설정 표면이 그룹 수만큼 늘어나는데 지금 그런 요구가 없다. 필요해지면 그때 넣는다.

`listen_addr`, `listen_port`, `unix_socket_dir`, `unix_socket_mode`, `auth_file`은 역할마다 달라질 수 없는 공통 전용 설정이다. operator와 Agent, Service가 같은 주소·socket·인증 파일을 봐야 하므로 역할 override에서 바꾸면 거부한다.

## operator가 고정하는 PgBouncer 설정

operator 고정값은 이 data plane과 Agent 제어가 성립하려면 특정 값이어야 하는 설정이다.

사용자 값이 우선하면 backend 분배나 admin 제어가 깨질 수 있다. 기본값과 달리 조용히 덮지 않고 검증 단계에서 거부한다.

| 설정 | operator 값 | 이유 |
|---|---|---|
| `load_balance_hosts` | `round-robin` | explicit comma-separated reader host list에서 새 server connection 대상을 차례로 고름 |
| `server_round_robin` | `1` | 만들어진 server connection을 LIFO로 일부 host에 몰지 않고 reader 목록 전체에 고르게 재사용 |
| `auth_file` | Agent가 만드는 operator 소유 경로 | manager 계정이 든 userlist를 Agent가 관리하고 admin 명령에 써야 함 |
| `[databases]`의 backend `host`·`port` | control이 계산한 값 | topology에 따라 backend를 바꾸는 operator의 핵심 기능 |

`auth_type`은 Agent가 기본값을 넣지만 사용자가 지정한 값이 이긴다. `admin_users`와 `stats_users`는 사용자 목록 뒤에 manager 계정을 더하고 username 중복을 제거한다.

userlist에서 같은 username이 겹칠 때의 병합과 같은 username·다른 password의 실패 처리는 [설정 파일 렌더 계약](agent-contract.md#설정-파일은-secret과-desired를-합쳐-만든다)이 소유하며 이 절은 다시 정의하지 않는다.

# Agent와 Secret의 경계

Agent 렌더는 Secret 평문과 게시된 `Desired`를 Pod 안에서 결합해 `pgbouncer.ini`와 `userlist.txt`를 만드는 단계다.

이 일을 Manager가 하면 Secret 평문을 ConfigMap에 옮겨야 한다. 비밀의 저장 경계를 지키기 위해 Agent가 소유한다.

Kubernetes는 manager·user Secret을 Pod 파일로 투영한다. Agent는 Secret API를 호출하지 않고 매 apply마다 파일을 다시 읽으므로 kubelet의 Secret rotation이 다음 적용에 반영된다.

init container와 sidecar는 같은 렌더 함수를 쓴다. 같은 입력은 같은 byte를 만들어야 하며 map key는 정렬하지만 backend host 순서는 control이 준 순서를 유지한다.

파일은 같은 directory의 임시 파일에 쓴 뒤 mode `0644`를 맞추고 rename한다. 렌더 byte와 mode가 모두 같으면 다시 쓰지 않는다. 파일 변경 여부와 PgBouncer 명령 수행 여부는 다른 멱등 경계이므로 파일이 같다는 이유만으로 `RESUME` 같은 명령을 생략하지 않는다.

# 검증과 거부의 네 단계

공개 CR 검증은 저장 전 세 단계와 저장 후 병합 검증 한 단계로 나뉜다.

이 층을 구분해야 사용자가 API 요청에서 즉시 보는 오류와, CR은 저장됐지만 게시가 멈추는 오류를 혼동하지 않는다.

```text
① structural schema pruning
   모르는 field를 저장 전에 조용히 제거한다. 거부가 아니다.
             │
② validation marker
   한 field의 범위·enum 위반 ──> API 오류, 저장 안 됨
             │
③ CEL XValidation
   field 사이 관계 위반 ──────> API 오류, 저장 안 됨
             │
④ 그룹별 병합 뒤 Manager 검증
   예약 이름·경로·조합 위반 ──> CR은 저장됨
                                  condition·event, 게시 없음
```

structural schema pruning은 원래 schema에 없는 field를 조용히 제거한다. server-side field validation을 켠 클라이언트는 apply 전에 그 field를 오류로 보여 줄 수 있지만, 모든 API client가 이 기능을 쓰는 것은 아니다. 따라서 ①은 CRD가 요청을 항상 거부하는 검증 단계로 세지 않는다.

## CRD가 저장 전에 거부하는 규칙

CRD validation marker와 CEL은 저장 전에 확정할 수 있는 안전 규칙을 맡는다.

가능한 규칙을 Manager까지 미루면 잘못된 CR이 저장되고 사용자가 별도 condition을 찾아야 한다.

| 규칙 | 검증 |
|---|---|
| `strategy.type` | `RollingUpdate`만 허용 |
| workload `replicas` | 1 이상 |
| `terminationGracePeriodSeconds` | 0 이상 |
| `listen_port` | 1~65535 |
| `unix_socket_mode` | 네 자리 8진수 형식 |
| PDB | Pod disruption budget을 `minAvailable` 또는 `maxUnavailable` 한 방식으로만 표현. 두 값은 같은 허용 중단량을 반대 방향으로 정하므로 동시에 쓰지 않음 |
| `selfResumeAfter`와 `switchResumeTimeout` | `selfResumeAfter`가 더 커야 함 |
| `logFormat` | `plain` 또는 `json` |
| `spec.services.reader.trafficDistribution` | `PreferSameZone`만 허용 |

이 실패는 API server validation 오류이며 CR이 저장되지 않는다. 따라서 Manager tick, condition, event와 Snapshot까지 도달하지 않는다.

## 병합 뒤 Manager가 거부하는 규칙

Manager 검증은 공통 설정과 역할 override를 합쳐야만 알 수 있는 충돌을 맡는다.

이 충돌은 저장 전에 알 수 없지만 그대로 게시하면 data plane을 깨뜨릴 수 있다. Manager는 CR을 삭제하지 않고 `SpecRejected`로 기록한다. 해당 tick은 workload와 Desired를 게시하지 않으며, 발견한 모든 거부 이유를 condition과 event로 보고한다.

다음은 그룹별 병합 결과에서 검사한다. 그룹 신원·가용 영역 규칙과 `trafficDistribution`의 자리·조합 위반은 이 목록이 아니라 아래 절에서 따로 검사한다.

- operator 소유 label을 `deploymentMetadata.labels` 또는 `podMetadata.labels`에 지정한 경우
- 예약 volume 이름 `config`, `manager-secret`, `user-secret`, `socket`
- 예약 container 이름 `pgbouncer`, `agent`, `agent-init`
- operator 소유 경로와 겹치는 `volumeMounts`
- 정의되지 않은 volume을 참조하는 mount
- `unix_socket_dir`가 비었거나 절대 경로가 아니거나 root인 경우. 기본값은 `/var/run/pgbouncer`
- `unix_socket_dir`가 operator 소유 경로와 겹치는 경우
- `unhealthyPodEvictionPolicy`가 허용된 Kubernetes 값이 아닌 경우
- PDB의 상호 배타 규칙을 어기는 병합 결과
- `auth_file`, `load_balance_hosts`, `server_round_robin` 같은 operator 소유 설정을 사용자가 지정한 경우
- 역할 override에서 공통 전용 설정을 덮은 경우
- Service type과 맞지 않는 field 조합
- `listen_addr`가 빈 값인 경우
- `unix_socket_mode`가 네 자리 8진수가 아닌 경우. 기본값은 `0777`

socket·listen 값은 workload 렌더와 Agent INI 렌더가 같은 해석 결과를 써야 한다.

## 그룹·가용 영역·traffic 검증 규칙

그룹 신원·가용 영역 규칙과 `trafficDistribution`의 자리·조합 위반은 저장 전 marker나 CEL로 표현하지 않고 병합 뒤 Manager 검증이 잡는다. 결과가 `SpecAccepted=False`이기 때문이다. 저장 전 검증은 API 오류로 끝나고 condition을 남기지 않는다. `trafficDistribution`의 값 집합은 저장 전 marker가 잡으므로 여기서 다루지 않는다.

| 입력 | 판정 |
|---|---|
| `additionalReaders`가 다섯 개 이상 | `SpecAccepted=False`. 그룹 하나가 Deployment·Service·ConfigMap·PDB를 하나씩 만들므로 상한을 네 개로 둔다 |
| 키가 RFC 1123 label 형식이 아님 | `SpecAccepted=False`. 키가 그대로 자원 이름의 일부가 된다 |
| 키가 `writer` 또는 `reader` | `SpecAccepted=False`. `g.String()`이 `<cr>-writer`·`<cr>-reader`를 만들어 기본 그룹 이름과 겹친다 |
| `<cr>-reader-<키>`가 63자를 넘음 | `SpecAccepted=False`. Kubernetes 자원 이름의 상한이 63자다 |
| `zone`을 `additionalReaders` 밖에 적음 | `SpecAccepted=False`. `zone`은 `additionalReaders` 항목에만 둔다 |
| `services.writer.trafficDistribution`에 값이 있음 | `SpecAccepted=False`. 가용 영역을 보는 라우팅은 대표 Service에만 뜻이 있다 |
| `trafficDistribution: PreferSameZone`과 `internalTrafficPolicy: Local`을 함께 적음 | `SpecAccepted=False`. Local이 우선하고 폴백 없이 트래픽을 버리기 때문이다 |
| `include`·`exclude`에 알 수 없는 인스턴스 이름 | Warning event와 로그로만 알린다. 거부하지 않는다 — 오타 하나로 failover까지 막지 않는다 |
| `reader.enabled: false`이고 편입한 추가 그룹이 하나도 없음 | Warning event. 대표 Service를 만들지 않기 때문이다 |

가용 영역 이름은 일부 리전에서 계정마다 다른 물리 위치를 가리킨다. DB와 클러스터가 다른 계정에 있으면 이름 일치가 틀릴 수 있고, 그 경우와 가용 영역 ID(`zone ID`) 라벨은 지금 지원하지 않는다. `zone` 값은 가용 영역 이름(`ap-northeast-2a`)이고 RDS가 주는 값과 노드 label 값이 같은 문자열이므로 매핑 조회를 하지 않는다. `ap-northeast-2`는 이름이 계정마다 달라지는 리전 목록에 없다.

# 기본값·정규화·강제값

CR 기본값, Kubernetes workload 정규화, operator 강제값은 모두 빈 입력을 채울 수 있지만 소유자와 거부 방식이 다르다.

셋을 모두 “기본값”이라고 부르면 사용자가 덮을 수 있는 값과 없는 값을 구분할 수 없다.

| 종류 | 누가 채우나 | 사용자가 덮을 수 있나 | 목적 |
|---|---|---:|---|
| CR field 기본값 | CRD schema marker | 예 | 저장된 CR과 실제 동작을 같게 함 |
| Deployment·Pod·Volume 정규화 | renderer | 해당 CR 표면이 허용하면 예 | API server defaulting 전후의 반복 diff를 막음 |
| operator 강제값 | 검증·renderer | 아니요 | data plane과 Agent 제어 보장을 지킴 |

CR 기본값을 Manager code에서만 채우면 `kubectl get -o yaml`에 보이는 값과 실제 동작이 달라진다. 반대로 Kubernetes API server가 하위 workload에 채울 값을 그대로 두면 우리가 만든 객체와 API server가 돌려준 객체가 매 tick 다르게 보여 반복 patch가 생긴다.

operator 강제값은 사용자가 적어도 조용히 이기지 않는다. 거부 이유를 보여 주고 게시하지 않는다는 점이 renderer 정규화와의 경계다.

# CRD 설치와 설명 크기

생성된 CRD는 `spec.pgbouncer`가 Deployment·Pod schema를 넓게 포함해 client-side apply annotation 한계를 넘는다.

설치 방식과 설명 trimming을 정하지 않으면 같은 CRD가 클라이언트에 따라 설치되거나 실패한다.

```bash
kubectl apply --server-side -f deploy/
```

측정 결과 Kubernetes 하위 `description`은 전체 설명의 97%인 475KB/492KB였다. 생성 단계의 `hack/trimcrd`는 `spec.pgbouncer` 하위 Kubernetes 설명만 줄이고 operator 고유 field 설명은 남긴다. trim 전 737KB, trim 후 272KB였다.

trim 뒤에도 client-side annotation 상한 262144 byte보다 약 10KB 크다. 따라서 상한 아래로 억지로 줄이는 것을 목표로 하지 않고 server-side apply를 설치 계약으로 삼는다. 모든 설명을 지워 operator field 의미까지 숨기지 않는다.

# status와 공개 입력의 경계

CR `status`는 공개 계약이지만 사용자가 원하는 상태를 쓰는 `spec`과 다르다.

topology 판단을 다시 시작하는 데 필요한 내구 상태와 운영자에게 보여 주는 보고를 섞으면 표시값 변화가 다음 판단을 바꿀 수 있다.

| 갈래 | 다음 판단 입력 | 의미 |
|---|---:|---|
| `status.transition` | 예 | topology 전환 하나의 cursor. 끝나도 종착 기록으로 남김 |
| `status.collect` | 예 | 다시 얻기 느린 사실과 재시작을 넘어야 하는 승인 기록 |
| `status.report` | 아니요 | 사람이 읽는 현재 사실 |
| `status.conditions` | 아니요 | Kubernetes 표준 condition과 reason |

`status.transition`과 `status.collect`만 다음 tick의 판단 입력으로 돌아온다. `status.report`와 `status.conditions`가 비거나 잠시 낡았다는 이유로 topology를 바꾸지 않는다. 네 갈래의 공개 구조와 의미는 이 문서가 정하고, 시나리오 문서는 각 갈래가 실제 전환에서 쓰이는 순서를 설명한다.

## transition과 게시 기록

transition cursor는 진행 중이거나 끝난 topology 전환 하나를 재시작 뒤에도 같은 명령으로 이어 가기 위한 status 기록이다.

끝난 cursor를 지우면 이전 failover가 있었는지와 어떤 경로로 끝났는지 CR로 답할 수 없다.

```yaml
transition:
  transition: WriterChange
  phase: Switch
  step: Started
  since: <단계가 마지막으로 바뀐 시각>
  openedAt: <전환이 열린 시각>
  endedAt: <끝났으면 종착 시각>
  exit: <Timeout 또는 Failed, 정상 진행 중이면 없음>
  payload:
    writer:
      newWriter: <새 writer>
      oldWriter: <이전 writer>
      published:
        writer:
          contractVersion: 1
          generation: <게시 세대>
          hosts: [<backend host>]
          port: <backend port>
          mode: <적용 방법>
          serverTLSMode: <임시 TLS mode 또는 빈 값>
          skipReloadAfter: <같은 Contract의 기준 세대 또는 0>
          convergedGeneration: 0
```

그룹별 게시 기록을 `Receipt`라고 부르며 cursor의 별도 갈래가 아니라 transition payload 안에 둔다. 그룹마다 게시 시점이 다를 수 있으므로 그룹마다 한 기록을 둔다.

| Receipt 값 | 의미 |
|---|---|
| `contractVersion` | 게시할 Desired의 Contract |
| `generation` | 게시할 `desiredGeneration` |
| `hosts` · `port` | 그대로 재생할 backend 순서와 port |
| `mode` · `serverTLSMode` | Agent 적용 방법과 임시 TLS mode |
| `skipReloadAfter` | 같은 Contract에서 이 generation까지 init 렌더가 끝났으면 새 Pod의 첫 RELOAD를 생략할 수 있다는 기준 |
| `convergedGeneration` | 그룹 Pod의 Ack가 모두 수렴했다고 확인한 desiredGeneration. 아직 확인 전이면 `0` |

Receipt를 외부 write 전에 status에 먼저 commit하면 바로 뒤에 Manager가 죽어도 최신 관측으로 host나 적용 방법을 다시 고르지 않고 같은 payload를 재생할 수 있다. 다만 기록 자체는 ConfigMap write나 Pod 적용 성공의 증거가 아니다. 실제 게시 여부는 그룹 ConfigMap, 실제 적용 여부는 Pod의 Ack로 확인한다.

## collect

`collect`는 재시작 뒤 다시 얻는 동안 전환을 놓칠 수 있는 사실과 승인 당시 값을 보존하는 갈래다.

빨리 다시 관측할 수 있는 사실까지 넣으면 status write만 늘고 어떤 값이 정말 내구 상태인지 흐려진다.

```yaml
collect:
  blueGreen:
    deploymentIdentifier: bgd-xxxx
    source:
      writerEndpoint: <source writer endpoint>
      readerEndpoint: <source reader endpoint>
      startGeneration: <source topology와 member IP 좌표>
    target:
      writerEndpoint: <target writer endpoint>
      readerEndpoint: <target reader endpoint>
      port: 5432
      members: [<target member>]
      startGeneration: <target topology와 member IP 좌표>
  lastDeployment: bgd-yyyy
  agentApproval:
    id: "cron:2026-08-31T03:00:00Z"
    source: cron
    occurredAt: "2026-08-31T03:00:00Z"
    outcome: Approved
    reason: WindowOpen
  agentRollout:
    approvalID: "cron:2026-08-31T03:00:00Z"
    policy: smart
    specImageAtApproval: <승인 당시 spec.agent.image 원문>
    image: ghcr.io/example/agent:v2
    targetContract: 1
    cutoverDesired:
      reader: <Contract 변경 때 고정한 기본 reader 그룹 Desired 전체>
      writer: <Contract 변경 때 고정한 writer 그룹 Desired 전체>
```

`blueGreen`은 deployment 식별자, source·target 연결 정보와 두 관측 **lane**의 start generation을 한 덩어리로 저장한다. lane은 현재 source와 전환 target의 관측 수명을 구분하는 축이다. 이 묶음 덕분에 다른 배포의 member와 좌표가 섞이지 않는다. `lastDeployment`는 이미 끝낸 배포 표시이며 현재 blueGreen 묶음의 신원을 대신하지 않는다.

`agentApproval`은 한 번 발생한 Agent 교체 허가 사건(edge)의 ID·출처·시각과 `Approved` 또는 `Rejected` 결과를 보존한다. 최종 거절에는 reason을 남기고 `agentRollout`을 만들지 않는다. 완료 뒤에도 마지막 ID를 남겨 같은 cron 사건을 다시 허가하지 않는다.

`agentRollout`은 첫 승인 status commit에서 approval ID, 당시 policy와 `spec.agent.image` 원문만 저장한 **최소 기록**으로 시작할 수 있다. 목표 image·Contract와 그룹별 cutover Desired는 필요한 관측·렌더 근거가 준비된 뒤 같은 기록에 채운다.

cutover 중 옛 Contract key와 `agentRollout`의 수명은 [agent-upgrade.md의 clean cutover 절](agent-upgrade.md#contract-변경은-승인된-clean-cutover로-끝낸다)이 소유하며, 이 문서는 그 조건을 다시 정의하지 않는다.

관측 시각을 collect에 계속 쓰지 않는다. status의 시각은 값이 마지막으로 바뀐 때를 뜻하며, 매 관측 시각을 쓰면 “값이 바뀌지 않으면 쓰지 않는다”는 규칙이 무너진다.

## report와 conditions

`report`와 `conditions`는 운영자에게 현재 사실과 이유를 보여 주는 표시 갈래다.

판단 입력과 분리해야 표시 주기나 문구 변경이 새 tick을 깨우더라도 topology 판단의 근거가 되지 않는다.

| report 값 | 의미 |
|---|---|
| writer | 현재 writer 판정 |
| groups | **그룹별 보고.** key는 `g.String()`(`writer`·`reader`·`reader-<키>`)이고, 그룹마다 역할, 이름, 가용 영역, host 목록, `traffic` 값과 그 사유, Deployment 이름, Service 이름을 남긴다. 가용 영역은 `additionalReaders`로 만든 그룹에만 있고 `traffic`은 이번 tick에 그 그룹이 endpoint를 내주는지이며 사유는 게이트 판정 이유다 |
| published | 그룹·Contract별 ConfigMap에 실제로 게시된 host 목록. key는 `g.String()`이고 현행 key와 cutover 보존 key를 구분 |
| health | source와 Blue/Green target lane별 instance health. lane은 두 클러스터의 관측 수명을 구분 |
| ackedPods | 현행 `(Contract, appliedGeneration)`에 수렴한 그룹별 Pod. key는 `g.String()` |
| gate | 이번 tick의 외부 효과 범위. `Open`, Agent 교체만 허용하는 `AgentCutoverOnly`, 모든 변경을 막는 `Closed`로 구분 |
| metadata | 운영자에게 보이는 RDS cluster·instance·Blue/Green 사실 |
| selfResumed | Agent가 스스로 `RESUME`한 Pod |
| lastObserved | 표시 사실의 마지막 관측 시각 |

source와 target에 같은 instance 이름이 동시에 있을 수 있으므로 health는 lane별로 나눈다. target lane key가 없다는 것은 현재 Blue/Green 전환이 없다는 뜻이다. Agent의 1분 주기 표시 annotation처럼 계속 바뀌는 값은 CR status에 복사하지 않는다.

`report`의 key는 두 축이고 서로 다른 것을 센다. `groups`·`published`·`ackedPods`의 key는 spec이 정한 그룹 신원(`g.String()`)이고, `health`의 바깥 key는 관측 lane(`source`·`target`)이다. 축이 다르므로 서로의 대용으로 쓰지 않는다 — 그룹은 관측 결과로 생기거나 사라지지 않지만 lane은 관측이 있는 동안에만 있다.

| Condition `Type` | 참일 때 | 대표적인 거짓 또는 비활성 `Reason` |
|---|---|---|
| `Ready` | 게시가 관측과 일치함 | `PendingAck`, `EvidenceUnknown`, `ContractMismatch`, `SelfResumed` |
| `SpecAccepted` | 병합·검증을 통과함 | `SpecRejected` |
| `AgentCompatible` | serving Agent가 Manager의 현행 Contract를 정확히 Ack함 | `ContractMismatch` |
| `ReaderFallback` | 기본 reader 그룹에 writer가 fallback으로 들어감 | `FallbackInactive` |
| `Transitioning` | transition cursor가 열려 있음 | `Stable` |

`Ready`가 거짓일 때의 대표 reason은 다음과 같다.

- `PendingAck`: 게시한 Desired에 아직 수렴하지 않은 serving Pod가 있다.
- `EvidenceUnknown`: 현재 게시를 바꾸는 데 필요한 관측 근거가 없거나 낡았다.
- `ContractMismatch`: serving Agent의 Contract가 Manager의 현행 Contract와 다르다.
- `SelfResumed`: Manager 확인 전에 Agent의 로컬 안전망이 RESUME을 실행했다.

Condition `Type`은 상태를, `Reason`은 그 상태가 된 이유를 나타낸다. `SpecRejected`면 병합 뒤 거부 목록을 message에 담는다. 각 condition은 `status`, `message`, CR spec의 어느 generation을 처리했는지 나타내는 `observedGeneration`, `lastTransitionTime`을 함께 둔다.

`SelfResumed`는 Manager가 쓰기 개방을 확인하기 전에 Agent 안전망이 작동했을 수 있는 사고 신호이므로 report뿐 아니라 `Ready` reason에도 나타낸다. 반면 지원 함수가 없는 환경처럼 정상 운영일 수 있는 사실은 별도 condition으로 올리지 않는다.

# 경계의 결론

CR은 클러스터별 접속 정보와 workload, Service, 전환 정책을 소유한다. Manager option은 모든 CR에 공통인 프로세스 실행 환경을 소유하며, 이름·기본값·의미는 [`operations.md`](operations.md)만 정의한다.

두 소유권을 섞으면 같은 값을 CR과 process 양쪽에서 정하게 되고 어느 쪽이 이기는지 새 규칙이 필요해진다.

그룹마다 고정으로 있는 Service와 Deployment가 client 경로를 유지한다. topology에 따라 바뀌는 것은 그룹 ConfigMap에 게시되는 backend 정보와 Pod의 traffic 게이트 label이며, Secret 평문은 Agent가 Pod 안에서만 결합한다.

현재 설계에서 소유권과 의미를 정하지 않은 Kubernetes 하위 field는 공개 계약으로 확정하지 않는다. 구현 내부 상수도 사용자가 클러스터별로 조정할 근거가 없으면 CR이나 Manager option으로 승격하지 않는다.
