# CR 공개 설정과 소유권
장르: 규범 · 수명: 설정 계약이 바뀔 때

이 문서는 `PgBouncerAurora` CR에서 클러스터별로 정하는 값, 공통 설정과 역할별 설정을 합치는 규칙, PgBouncer 설정에서 사용자가 정할 수 없는 값을 설명한다.

CR 하나는 Aurora 클러스터 하나와 그 앞의 고정 writer·reader PgBouncer 두 벌을 나타낸다. `Manager` 전체에 같은 실행 주기와 동시성은 프로세스 옵션으로 두고, 클러스터마다 달라지는 연결 정보와 전환 정책은 CR에 둔다.

```text
CR 하나
├─ secrets · discovery   Manager와 Agent가 사용할 접속 재료
├─ pgbouncer             고정 writer·reader 실행 자원
├─ services              애플리케이션이 붙는 고정 주소
└─ agent · topologyPolicy  적용·관측·전환 방식
```

## 이 문서가 옮긴 필드의 범위

이 문서의 필드 목록은 `.docs/archive/docs/crd.md`의 CR 예시와 그 문서가 명시한 규칙, 그리고 같은 아카이브의 `workload.md`, `agent-config.md`, `contract.md`에서 이름과 의미를 직접 확인한 경로만 담는다.

아카이브는 `spec.pgbouncer` 아래를 Kubernetes Deployment·Pod 표면으로 넓힌다고 설명하지만, 모든 하위 필드의 이름을 열거하지는 않는다. 따라서 이 문서는 그 하위 트리를 “전체 필드 목록”이라고 주장하지 않는다. 아카이브가 이름을 직접 적은 하위 필드와 검증 규칙만 별도로 기록한다.

아카이브에 있는 과거 소유권 표면과 현재 결정이 폐기한 값은 이 문서의 계약에 넣지 않는다. CR의 담당 `Manager`는 CR 안의 식별자 필드로 정하지 않고, `Manager`의 watch namespace·name·condition 범위로 선택한다.

## 공개 API와 자원 이름

현재 공개 API 그룹과 버전은 다음과 같다.

```yaml
apiVersion: pgbouncer-aurora.io/v1alpha1
kind: PgBouncerAurora
```

CR은 namespace에 속한다. 아카이브가 정의한 짧은 이름은 `pgba`다.

`metadata.name`과 `metadata.namespace`는 Kubernetes가 소유한다. `Manager`는 자신이 감시하도록 설정된 범위와 watch 조건을 통과한 CR만 관리한다. 고정 writer·reader Service의 client 경로에는 Aurora topology를 넣지 않는다.

## 확인된 CR 구조 예시

아래는 아카이브에서 확인한 갈래와 필드를 한곳에 모은 예시다. `spec.pgbouncer`의 모든 Kubernetes 하위 필드를 열거한 예시는 아니다.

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
      replicas: 4

  services:
    writer:
      type: ClusterIP
      port: 6432
    reader:
      type: ClusterIP
      port: 6432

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

`agent.imagePullPolicy`와 `agent.resources`도 아카이브가 확인한 Agent 설정이다. 두 값은 init container와 sidecar에 함께 적용된다. 정확한 Kubernetes 하위 모양을 이 문서가 다시 정의하지 않는다.

## 갈래별 필드 대조

### `spec.secrets`

| 경로 | 의미 |
|---|---|
| `spec.secrets.manager` | Manager가 Kubernetes API로 읽어 SQL discovery·monitor·Blue/Green metadata 연결을 여는 Secret 이름이며, Agent가 mount 파일로 읽어 PgBouncer admin·stats 콘솔 계정을 렌더하는 Secret이기도 하다. Secret은 `admin_username`, `admin_password`, `stats_username`, `stats_password` 같은 평평한 키를 제공한다 |
| `spec.secrets.user` | PgBouncer의 `userlist.txt`를 제공하는 user Secret 이름. 없으면 사용자 목록은 비지만 manager 계정은 별도로 렌더한다 |

Manager는 이 Secret을 API로 읽어 연결 자격으로만 사용하고, Agent는 Pod에 mount된 파일로 읽는다. 어느 쪽도 Secret 값을 ConfigMap·`Desired`·status에 싣지 않는다.

### `spec.discovery`

| 경로 | 의미 |
|---|---|
| `spec.discovery.clusterName` | 현재 Aurora 클러스터 이름. cluster endpoint 이름을 조합하는 앞부분 |
| `spec.discovery.endpointDomain` | cluster prefix를 뺀 endpoint 도메인 접미사. instance endpoint와 cluster endpoint 조합에 사용 |
| `spec.discovery.port` | source 클러스터의 SQL discovery와 평상시 monitor가 사용할 포트 |
| `spec.discovery.database` | SQL discovery와 monitor가 질의할 PostgreSQL 데이터베이스 |
| `spec.discovery.sslMode` | source 연결의 TLS 모드 |

`SQL discovery`는 다음 이름을 조합한다.

```text
writer cluster endpoint = clusterName + ".cluster-" + endpointDomain
reader cluster endpoint = clusterName + ".cluster-ro-" + endpointDomain
instance endpoint       = server_id + "." + endpointDomain
```

`spec.discovery.port`는 blue 클러스터의 포트다. Blue/Green target 포트는 이 값을 재사용하지 않고 Blue/Green metadata의 `TargetPort` 또는 RDS endpoint 포트에서 얻는다.

`endpointDomain`이 비어 있으면 유효한 instance host를 만들지 않는다. RDS가 주는 주소와 SQL discovery가 조합하는 주소를 서로 다른 규칙으로 만들지 않는다.

### `spec.agent`

| 경로 | 아카이브에서 확인한 의미 |
|---|---|
| `spec.agent.image` | Agent image 고정값. 비어 있으면 승인된 rollout이 없는 평상시에는 현재 leader Manager Pod image를 기본 target으로 사용할 수 있다 |
| `spec.agent.imagePullPolicy` | Agent init container와 sidecar 양쪽에 적용하는 image pull 정책 |
| `spec.agent.resources` | Agent init container와 sidecar 양쪽에 적용하는 resource 설정 |
| `spec.agent.logFormat` | Agent 로그 형식. 허용 어휘는 `plain`, `json` |
| `spec.agent.upgradePolicy` | Agent image 교체 정책. `none`, `rollout`, `smart` |
| `spec.agent.upgradeWindow` | 벽시계 기준 Agent rollout 허가 시각. 값이 없으면 leader process startup에서 한 번 허가하고, 값이 있으면 startup은 점검만 하며 첫 cron 발생에서 시작 |
| `spec.agent.selfResumeAfter` | Manager가 사라진 채 `PAUSE`가 오래 유지될 때 Agent가 스스로 `RESUME`하기까지의 시간. 기본 예시는 `1m` |
| `spec.agent.podReclaimTimeout` | 현재 `Desired`를 Ack하지 않는 serving Pod를 회수하기 전 기다리는 시간. 기본 예시는 `5m` |

`upgradePolicy`는 topology 전환을 시작하는 설정이 아니다. Failover, Blue/Green, reader 변화, health 변화, 일반 reconcile은 새 Agent rollout을 시작하지 못한다. `Smart`는 고정 reader Deployment를 먼저 교체하고 수렴한 뒤 고정 writer Deployment를 교체한다.

`selfResumeAfter`와 Blue/Green의 `switchResumeTimeout`은 다음 순서를 지킨다.

```text
switchResumeTimeout < selfResumeAfter < query_wait_timeout
```

`selfResumeAfter`는 정상 제어 경로의 대체가 아니라 Manager 부재에 대한 최후 안전망이다.

### `spec.pgbouncer`

아카이브가 직접 확인한 공통 필드는 다음과 같다.

| 경로 | 의미 |
|---|---|
| `spec.pgbouncer.image` | PgBouncer image |
| `spec.pgbouncer.replicas` | 공통 writer·reader workload replica 수 |
| `spec.pgbouncer.config.pgbouncer` | PgBouncer `[pgbouncer]` 설정 map |
| `spec.pgbouncer.config.databases` | PgBouncer `[databases]` 설정 map |
| `spec.pgbouncer.config.users` | PgBouncer `[users]` 설정 map |
| `spec.pgbouncer.writer.replicas` | writer workload의 역할별 replica override |
| `spec.pgbouncer.reader.replicas` | reader workload의 역할별 replica override |

`writer`와 `reader` override는 공통 값과 실제로 다른 값만 적는다. 병합 순서는 공통 설정에서 역할별 override로 한 번만 진행한다.

아카이브가 `spec.pgbouncer` 아래에서 직접 이름을 확인한 workload 표면은 다음과 같다.

- `nodeSelector`
- `affinity`
- `tolerations`
- `volumes`
- `sidecars`
- `extraInitContainers`
- `podDisruptionBudget`
- PgBouncer container의 표준 `command`, `env`, `resources`, probe
- `strategy.type`
- `terminationGracePeriodSeconds`
- `volumeMounts`
- `deploymentMetadata`
- `podMetadata`

이는 “아카이브가 이름을 직접 언급한 표면”의 목록이다. Kubernetes Deployment·Pod의 모든 필드를 이 문서가 새 계약으로 복제한 목록이 아니다. 추가 container는 `sidecars`, `extraInitContainers`로 표현하고, PgBouncer·Agent·init container의 예약 이름과 operator 소유 볼륨은 사용자가 덮지 못한다.

#### 역할별 workload 원칙

- writer와 reader는 각각 고정 Deployment 하나를 가진다.
- topology 변화는 Deployment Pod template 변경이 아니라 역할 ConfigMap의 `Desired` 게시로 전달한다.
- Deployment 변경은 image·resource·probe 같은 Pod 설정 변화에만 사용한다.
- Service selector와 Pod label에는 Aurora topology를 넣지 않는다.
- 새 reader 인스턴스가 생겨도 instance별 Kubernetes 자원을 만드는 모델로 확장하지 않는다.

### `spec.services`

| 경로 | 의미 |
|---|---|
| `spec.services.writer.type` | 고정 writer Service의 Service type. 아카이브 예시는 `ClusterIP` |
| `spec.services.writer.port` | writer Service가 노출하는 포트 |
| `spec.services.reader.type` | 고정 reader Service의 Service type. 아카이브 예시는 `ClusterIP` |
| `spec.services.reader.port` | reader Service가 노출하는 포트 |

Service는 client routing을 담당한다. Service의 Pod 집합은 topology가 아니라 역할로 고정되고, 현재 Aurora backend는 PgBouncer 설정으로 바뀐다.

아카이브가 Service에 대해 명시한 검증 규칙은 다음과 같다.

- `ExternalName`은 거부한다.
- protocol은 TCP만 허용한다.
- `nodePort`, `externalTrafficPolicy`, LoadBalancer 전용 field, `healthCheckNodePort`, `sessionAffinityConfig`처럼 Service type과 맞지 않는 조합은 게시 전에 거부한다.

### `spec.topologyPolicy`

#### health와 missing

| 경로 | 기본 예시 | 의미 |
|---|---:|---|
| `spec.topologyPolicy.unhealthyThreshold` | `3` | 연속 실패 횟수 |
| `spec.topologyPolicy.unhealthyAfter` | `5s` | 실패가 이어져야 하는 시간 |
| `spec.topologyPolicy.healthyThreshold` | `2` | unhealthy 대상의 연속 성공 횟수 |
| `spec.topologyPolicy.healthyAfter` | `5s` | unhealthy 대상이 성공 상태를 유지해야 하는 시간 |
| `spec.topologyPolicy.missingThreshold` | `3` | `SQL discovery` 성공 회차에서의 연속 미관측 횟수 |
| `spec.topologyPolicy.missingAfter` | `30s` | 미관측 상태가 이어져야 하는 시간 |

health의 실패·복구 threshold와 지속 시간은 각각 AND로 묶는다. 이미 healthy인 대상에는 healthy 복구 조건을 적용하지 않는다.

missing은 backend에서 뺄지와 다른 층이다. `SQL discovery`에서 사라진 인스턴스를 monitor target으로 계속 둘지 정한다. discovery 회차 자체가 실패한 경우에는 missing을 누적하지 않는다.

마지막 남은 reader host는 unhealthy여도 목록을 비우는 방식으로 제거하지 않는다. 실제 reader가 없으면 writer를 fallback으로 넣어 reader pool이 비지 않게 한다.

#### 일반 장애 조치 연결 처리

| 경로 | 기본 예시 | 의미 |
|---|---:|---|
| `spec.topologyPolicy.writerIsAlsoReader` | `false` | 실제 reader가 있을 때 writer를 reader 목록에도 넣을지 결정. reader가 없으면 이 값과 무관하게 fallback을 적용 |
| `spec.topologyPolicy.dropOldWriterConnections` | `false` | 일반 failover에서 이전 writer에 남은 client 연결을 끊을지 결정 |

Failover는 Aurora가 이전 writer 연결을 이미 끊는 사건이므로 `PAUSE`를 사용하지 않는다. `dropOldWriterConnections`가 켜지면 `reloadKill`, 꺼지면 `reload` 경로를 사용한다.

일반 failover의 `writerChangeTimeout` 30초는 CR 필드가 아니다. 실측된 이전 writer 부재 범위를 덮는 내부 규칙이며, 사용자가 조정하는 손잡이로 노출하지 않는다.

#### Blue/Green

| 경로 | 기본 예시 | 의미 |
|---|---:|---|
| `spec.topologyPolicy.bluegreen.enabled` | `true` | Blue/Green 관측과 전용 전환 경로를 켜거나 끔. 꺼도 일반 writer·reader 시나리오는 topology를 따라감 |
| `spec.topologyPolicy.bluegreen.switchTimeout` | `2m` | Blue/Green 전환 창 전체를 닫기까지의 상한 |
| `spec.topologyPolicy.bluegreen.switchResumeTimeout` | `30s` | `PAUSE`를 붙든 뒤 writer에 `RESUME`을 보내기까지의 상한 |
| `spec.topologyPolicy.bluegreen.dropBlueConnections` | `true` | Blue backend에 남은 연결을 끊을지 결정 |
| `spec.topologyPolicy.bluegreen.suspendBlueWriteConnections` | `true` | Blue/Green 전환 중 쓰기 연결을 `PAUSE`로 붙들지 결정 |

두 timeout은 cluster마다 전환 시간이 다를 수 있으므로 CR 필드다. `switchResumeTimeout`은 `switchTimeout`과 다른 시계를 가진다.

Blue/Green의 `suspendBlueWriteConnections`가 켜져 있고 전환 시점에 green writer가 아직 쓰기 개방되지 않았다면 `PAUSE`가 있는 두방 경로를 선택한다. 이미 green이 개방됐거나 이 설정이 꺼져 있으면 `PAUSE` 없는 한방 경로를 선택한다.

`dropBlueConnections`는 한방·두방을 고르는 값이 아니다. host를 바꾼 뒤 blue에 남은 client를 끊을지만 정한다.

## CR 필드와 Manager option을 가르는 기준

모든 CR에 같은 값이면 Manager option이고, 클러스터마다 달라질 수 있으면 CR 필드다.

### CR에 두는 값

- Secret 이름과 Aurora 접속 정보
- PgBouncer image·replica와 역할별 workload override
- 고정 writer·reader Service 설정
- health·missing threshold와 지속 시간
- 일반 failover 연결 처리
- Blue/Green 활성화와 전환 예산
- Agent image·로그·업그레이드·자가 해제·Pod 회수 정책

### Manager option에 두는 값

- 전체 CR에 적용되는 control tick 주기와 고속 주기
- SQL discovery·monitor·Blue/Green metadata 관측 주기
- PostgreSQL 연결·질의 timeout과 연결 수명
- RDS API 리전·주기·timeout·호출률
- Manager worker 수, metrics·health 주소, status refresh 주기, 프로세스 로그 형식

Manager option의 구체적인 이름과 기본값은 운영 문서가 소유한다. CR이 프로세스 전체의 주기를 덮어쓰는 필드는 만들지 않는다.

## `pgbouncer.config`의 세 설정 map

`spec.pgbouncer.config`에서 아카이브가 확인한 설정 영역은 다음 세 가지다.

```text
config.pgbouncer    [pgbouncer]
config.databases    [databases]
config.users        [users]
```

`[databases]`의 backend `host`와 `port`는 사용자가 최종 host를 정하는 영역이 아니다. control이 `Desired`에 게시할 backend host와 port를 주입한다.

사용자가 지정한 `[pgbouncer]` 설정은 기본적으로 유지하지만, operator가 데이터플레인 보장을 위해 소유하는 값은 예외다.

### 공통 설정과 역할 설정의 병합

```text
spec.pgbouncer의 공통 workload·설정
        ↓
writer 또는 reader override
        ↓
병합·검증 결과
        ↓
Deployment·Service·PDB와 Desired
```

병합은 한 번만 한다. 공통 값과 역할별 override 모두를 확인한 뒤 검증한다. 공통 설정이 유효해도 override가 깨졌으면 전체 역할 결과를 거부한다.

`listen_addr`, `listen_port`, `unix_socket_dir`, `unix_socket_mode`, `auth_file`은 writer와 reader가 다르게 가질 수 없는 공통 전용 설정이다. 역할 override에서 이 값을 바꾸면 거부한다.

### operator가 고정하는 PgBouncer 설정

| 설정 | operator가 내보내는 값 | 이유 |
|---|---|---|
| `load_balance_hosts` | `round-robin` | 한 Desired에 여러 backend host를 게시하는 방식이므로 여러 host를 실제로 사용해야 함 |
| `server_round_robin` | `1` | 서버 연결 재사용이 앞쪽 host에만 몰리지 않게 함 |
| `auth_file` | Agent가 만드는 operator 소유 경로 | manager 계정이 들어간 userlist를 Agent가 관리하고 admin 명령을 수행해야 함 |
| `[databases]`의 backend `host`·`port` | control이 계산한 값 | topology에 따라 backend를 바꾸는 operator의 핵심 기능 |

`auth_type`은 Agent가 기본값을 넣을 수 있지만 사용자가 지정한 값이 이긴다. `admin_users`와 `stats_users`는 사용자가 지정한 값에 manager 계정을 덧붙이고 중복을 제거한다.

같은 username이 userlist에 두 번 있고 비밀번호가 같으면 중복을 제거한다. 같은 username에 다른 비밀번호가 있으면 어느 쪽을 선택하지 않고 렌더 전에 오류로 처리한다.

## Agent와 Secret의 경계

Operator는 manager·user Secret의 평문을 `Desired`나 ConfigMap에 넣지 않는다. Agent가 Pod에 마운트된 파일을 읽어 다음을 만든다.

- `pgbouncer.ini`
- `userlist.txt`

init container와 sidecar는 같은 렌더 규칙을 사용한다. 파일 결과가 같으면 파일을 다시 쓰지 않지만, `resume` generation의 `RESUME` 명령 여부는 파일 변경 여부와 별개다.

파일은 같은 디렉터리의 임시 파일에 쓴 뒤 mode를 맞추고 rename한다. PgBouncer가 반쯤 작성된 설정을 읽지 않게 하기 위한 규칙이다.

## 검증은 두 층으로 나눈다

### CRD schema에서 저장 전에 거부하는 것

아카이브가 CRD validation 또는 CEL로 올릴 수 있다고 명시한 규칙은 다음과 같다.

| 규칙 | 검증 |
|---|---|
| `strategy.type` | `RollingUpdate`만 허용 |
| workload `replicas` | 1 이상 |
| `terminationGracePeriodSeconds` | 0 이상 |
| `listen_port` | 1~65535 |
| `unix_socket_mode` | 네 자리 8진수 형식 |
| PDB | `minAvailable`과 `maxUnavailable` 중 정확히 하나 |
| `selfResumeAfter`와 `switchResumeTimeout` | `selfResumeAfter`가 더 커야 함 |
| `logFormat` | `plain` 또는 `json` |

이 층의 실패는 API server validation 오류다. CR은 저장되지 않으며 `Manager`의 reconcile, condition, event, `Snapshot`까지 도달하지 않는다.

### 병합 뒤 operator가 거부하는 것

공통 설정과 역할 override, workload 표면을 합친 뒤에야 알 수 있는 규칙은 operator 검증이 맡는다.

다음은 병합 결과에 대해 검사한다.
- operator 소유 label을 `deploymentMetadata.labels` 또는 `podMetadata.labels`에 지정
- 예약 볼륨 이름 `config`, `manager-secret`, `user-secret`, `socket`
- 예약 컨테이너 이름 `pgbouncer`, `agent`, `agent-init`
- operator 소유 경로와 겹치는 `volumeMounts`
- 정의되지 않은 볼륨을 참조하는 mount
- `unix_socket_dir`가 operator 소유 경로와 겹치는 경우
- PDB의 상호 배타 규칙을 어기는 병합 결과
- `auth_file`, `load_balance_hosts`, `server_round_robin` 같은 operator 소유 설정을 사용자가 덮은 경우
- 역할 override에서 공통 전용 설정을 덮은 경우
- Service type과 맞지 않는 field 조합

병합 뒤 거부 목록은 한 항목만 남기지 않고 가능한 모든 이유를 모아 condition과 event로 보고한다. 잘못된 spec은 CR을 삭제하는 오류가 아니라 `Snapshot`에 들어가는 관측 사실이다. 해당 틱은 workload·Desired를 게시하지 않고 거부 이유를 보고한다.

## 기본값과 강제값은 다르다

CRD가 채우는 CR 필드 기본값과, renderer가 Kubernetes 하위 자원의 비교를 안정시키려고 채우는 값은 서로 다르다.

- CR 필드 기본값: CRD schema의 default가 채운다.
- Deployment·Pod·Volume 하위 기본값: renderer가 정규화한다.
- operator 고정값: 사용자가 적어도 거부하고 operator가 소유한다.

Kubernetes API 서버가 나중에 채울 값을 그대로 두면 우리가 만든 객체와 API 서버가 돌려준 객체가 매번 다르게 비교될 수 있다. renderer의 정규화는 같은 입력이 같은 workload를 만들도록 하기 위한 것이다.

## CRD 설치와 설명 크기

`spec.pgbouncer`가 Deployment·Pod 표면을 넓게 포함하므로 생성된 CRD는 크다. 아카이브의 설치 규칙은 다음과 같다.

```bash
kubectl apply --server-side -f deploy/
```

client-side apply의 `last-applied-configuration` annotation 크기 제한을 설치 경로의 전제로 삼지 않는다. `hack/trimcrd`는 `spec.pgbouncer` 하위 Kubernetes 설명을 줄이지만, operator 고유 field의 설명은 남긴다. 하위 표면은 `kubectl explain`의 Deployment·Pod 설명으로 확인하고, CR 고유 의미는 CRD 설명에서 확인한다.

## status는 공개 입력과 분리한다

`status`는 사용자가 작성하는 `spec`이 아니지만 CR 계약의 일부다. 아카이브는 status를 네 갈래로 나눈다.

| 갈래 | 판단 입력 여부 | 의미 |
|---|---:|---|
| `status.transition` | 사용 | topology 전환 하나의 커서. 종료해도 종착 기록으로 남김 |
| `status.collect` | 사용 | 다시 얻기 느린 사실과 재시작을 넘어야 하는 승인 기록 |
| `status.report` | 사용하지 않음 | 운영자에게 보여 주는 `ReportFacts` |
| `status.conditions` | 사용하지 않음 | Kubernetes 표준 조건과 이유 |

`status.transition`은 전환 종류, phase, step, `since`, `openedAt`, `endedAt`, 종료 경로와 재시작 후 재생에 필요한 payload를 보존한다. 끝난 cursor를 삭제하지 않는다.

`status.collect`에서 아카이브가 확인한 값은 다음과 같다.

```yaml
collect:
  blueGreen:
    deploymentIdentifier: bgd-xxxx
    targetMembers: [...]
  lastDeployment: bgd-yyyy
  agentRollout:
    image: ghcr.io/example/agent:v2
    policy: Smart
```

`collect.blueGreen`은 현재 전환의 deployment identifier와 그 배포의 target member를 한 덩어리로 보존한다. `lastDeployment`는 이미 끝난 배포를 기록하며 현재 배포의 울타리로 사용하지 않는다. `agentRollout`은 승인된 image와 승인 시점의 정책을 보존하고 rollout이 수렴하면 지운다.

`status.conditions`에서 아카이브가 확인한 Type은 다음 다섯 가지다.

- `Ready`
- `SpecAccepted`
- `AgentCompatible`
- `ReaderFallback`
- `Transitioning`

대표적인 Reason은 `PendingAck`, `EvidenceUnknown`, `NoCommonContract`, `SpecRejected`, `FallbackInactive`, `Stable`, `EvidenceConflict`, `SelfResumed`다. `SpecRejected`일 때는 병합 뒤 거부 목록을 message에 담는다.

`status.report`는 판정 입력으로 되읽지 않는다. SQL discovery writer·reader, 실제 Published 목록, lane별 health, Ack Pod, Gate, RDS metadata, `SelfResumed` 같은 운영 사실을 표시하기 위한 자리다.

## 문서의 결론

CR은 클러스터별 접속 정보와 전환 정책을 갖고, Manager option은 모든 CR에 공통인 실행 정책을 갖는다. 고정 Service와 두 Deployment는 client 경로를 유지하고, topology에 따라 바뀌는 것은 Desired의 backend 정보다.

아카이브에서 이름과 의미를 직접 확인하지 못한 Kubernetes 하위 필드는 이 문서에서 공개 계약으로 확정하지 않는다.
