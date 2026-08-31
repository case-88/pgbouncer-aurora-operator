# 실행·적용·렌더링
장르: 설계 · 수명: 적용 경계가 바뀔 때

이 문서는 `control`이 만든 `Decision`을 Kubernetes 자원과 PgBouncer 설정으로 바꾸는 과정을 설명한다.

이 문서에서 말하는 실행은 두 층으로 나뉜다.

```text
Manager의 apply
    CR 상태·Deployment·Service·PDB·ConfigMap을 Kubernetes에 반영

Pod의 Agent
    ConfigMap의 Desired와 Secret 파일로 PgBouncer 설정을 만들고 명령 실행
```

`control`은 무엇을 할지 결정하지만 Kubernetes 타입이나 설정 파일을 직접 다루지 않는다. `apply`는 `Decision`을 받아 실제 자원으로 옮기지만 writer·reader 주소, 적용 방법과 시나리오를 다시 고르지 않는다.

## 한 틱에서 apply가 받는 것

```text
CR
  -> 한 번 병합·검증
  -> RenderInput       apply가 자원 렌더에 사용
  -> SpecFacts         Snapshot에 넣어 control이 사용

Snapshot
  -> Decision
  -> Status·Workload·Publish·Observation·RefreshRDS·NextTick

Decision + RenderInput
  -> 상태 기록
  -> 자원 반영
  -> Desired 게시
```

한 CR을 두 번 병합하지 않는다. `control`이 본 설정과 apply가 만든 자원이 서로 다른 CR 버전에서 나오지 않게 하는 규칙이다.

## CR 설정을 한 번 병합한다

### `RenderInput`

`RenderInput`은 Kubernetes 자원과 최종 PgBouncer 설정을 만드는 값이다.

```text
CR의 독립 사본
writer·reader별 WorkloadSpec
writer·reader별 PgBouncer 설정
Manager와 Agent가 함께 쓰는 RuntimeSettings
```

CR informer가 가진 포인터를 그대로 수정하지 않는다. 한 틱의 시작에서 독립 사본을 만들고, 생성 뒤에는 입력을 변경하지 않는다.

### `SpecFacts`

`SpecFacts`는 control이 필요한 설정만 가진다.

```text
Valid
Reject
DropOldWriterConnections
DropBlueConnections
SuspendBlueWrites
BlueGreenEnabled
BackendPort
UpgradePolicy
AgentImagePin
```

Kubernetes Pod 사양, Service 타입과 Secret 값은 `SpecFacts`에 넣지 않는다. control이 그 자원을 다시 판단하지 않게 하기 위해서다.

### 병합 순서

```text
공통 pgbouncer 설정
    -> writer 설정
    -> writer 결과

공통 pgbouncer 설정
    -> reader 설정
    -> reader 결과
```

Map은 key 단위로 합치고, pointer 값은 역할 값이 있으면 대체한다. resources처럼 하나의 구조로 취급해야 하는 값과 순서가 있는 목록은 역할 값이 있으면 전체를 대체한다.

공통 설정과 역할 설정을 두 번 합치지 않는다. 한 번의 결과를 자원 렌더와 control 입력으로 나눈다.

## 검증은 저장 전과 병합 후로 나눈다

### CRD가 막는 것

```text
replicas >= 1
terminationGracePeriodSeconds >= 0
port 1..65535
strategy.type = RollingUpdate
unix_socket_mode 형식
PDB minAvailable·maxUnavailable 중 정확히 하나
selfResumeAfter > switchResumeTimeout
열거값과 문자열 형식
```

이런 조건은 CRD schema와 field 관계 검증으로 올린다. 잘못된 CR이 저장되기 전에 사용자에게 오류를 돌려야 한다.

### 병합 뒤 apply가 막는 것

공통 설정과 역할 설정을 합친 뒤에야 알 수 있는 조건은 `Merge`가 확인한다.

- operator 소유 label과 annotation을 덮었는가
- 예약된 volume 이름을 사용했는가
- 예약된 container 이름을 사용했는가
- operator 소유 경로와 volume mount가 겹치는가
- 정의하지 않은 volume을 mount하는가
- `unix_socket_dir`이 operator 경로와 겹치는가
- 공통 전용 PgBouncer key를 역할별로 다르게 적었는가
- 같은 username에 다른 password가 있는가
- Service type과 맞지 않는 field를 함께 적었는가

병합 뒤 거부는 하나의 오류 문자열이 아니라 경로와 이유의 정렬된 목록이다.

```text
pgbouncer.reader.replicas
    must be at least 1

pgbouncer.writer.strategy.type
    Recreate is not allowed
```

`control`은 이 거부 목록을 사실로 받아 `SpecAccepted=False`, `Workload=false`, 빈 `Publish`와 보고용 status를 만든다. 사용자 입력 오류를 controller 재시도 오류로 바꾸지 않는다.

## 고정 자원과 소유권

CR 하나는 다음 자원을 관리한다.

```text
<cr-name>-writer Deployment
<cr-name>-reader Deployment
<cr-name>-writer Service
<cr-name>-reader Service
writer·reader PDB(설정한 경우)
writer·reader Desired ConfigMap
```

각 자원에는 CR ownerReference를 붙인다. CR이 삭제되면 Kubernetes garbage collector가 하위 자원을 정리한다.

일반 Deployment·Service·ConfigMap을 이름으로 직접 삭제하지 않는다. 같은 이름으로 새 CR이 생긴 뒤 옛 자원을 잘못 지울 수 있기 때문이다.

Pod 회수는 예외다. `Decision.Reclaim`에 Pod 이름과 관측한 UID를 함께 담고 실제 UID가 일치할 때만 삭제한다.

## Workload 렌더링

### 사용자 소유와 operator 소유

사용자는 다음 부분을 설정한다.

```text
공통·역할별 replicas
Deployment·Pod metadata
배치 조건
resources
probe
추가 init container·sidecar·volume
Service metadata와 노출 방식
PDB 정책
```

Operator는 다음을 소유한다.

```text
CR·역할·관리 대상 label과 Service selector
writer·reader Service 이름과 target port
PgBouncer·Agent container 이름
config·Secret·socket volume 이름과 mount 경로
Agent 환경 변수와 적용 경로
ownerReference
Desired를 저장하는 ConfigMap 위치
```

사용자가 operator 소유 값을 덮으면 Kubernetes가 나중에 거부하도록 미루지 않고 병합 단계에서 거부한다.

### 고정 Service

Service는 애플리케이션이 연결할 고정 주소다. Aurora의 writer 이름이나 reader 목록을 selector와 label에 넣지 않는다.

```text
Service가 고르는 것       PgBouncer Pod
Desired가 고르는 것       PgBouncer의 Aurora backend
```

Topology가 바뀌어도 Service selector, Service 이름과 Pod label은 바뀌지 않는다.

### Deployment

Deployment Pod template에는 PgBouncer와 Agent의 이미지, resource, probe, 환경과 mount를 넣는다. Backend host 목록은 넣지 않는다.

Backend host가 Pod template에 들어가면 failover마다 Deployment revision이 바뀌고 모든 PgBouncer Pod가 재시작한다. Topology 변경은 역할 ConfigMap의 Desired와 Agent 명령으로만 전달한다.

`strategy.type=Recreate`는 허용하지 않는다. 모든 Pod를 먼저 종료해 writer data plane이 통째로 사라질 수 있기 때문이다.

### PDB

역할 Deployment마다 PDB를 선택적으로 만든다. `minAvailable`과 `maxUnavailable` 중 하나만 설정한다. PDB는 Pod 퇴거를 제한할 뿐 topology와 Desired를 판단하지 않는다.

## `Desired`를 만든다

`Decision.Publish[role]` 하나가 역할 ConfigMap 하나의 `data["desired.json"]`이 된다.

```text
병합된 역할별 PgBouncer 설정
    + RuntimeSettings
    + Publication.Hosts
    + Publication.Port
    + Publication.Mode
    + Publication.SkipReloadAfter
    + Publication.ServerTLSMode
    -> contract.Desired
```

`control`은 Kubernetes 타입과 설정 파일을 모르므로 `Desired`를 직접 만들지 않는다. `apply`가 같은 `RenderInput`과 `Publication`으로 만든다.

### 적용 목표의 내용

```yaml
contractVersion: 1
desiredGeneration: 8
role: reader
backendHosts:
  - example-pg-01.example
backendPort: 5432
applyMode: reload
settings:
  pool_mode: transaction
databases:
  "*":
    dbname: postgres
users: {}
```

`backendHosts`의 순서는 control이 결정한 그대로 둔다. Apply와 Agent가 다시 정렬하지 않는다.

### TLS 임시 변경

Blue/Green 전환에서 IP를 사용하면 `verify-full`과 hostname 검증을 함께 사용할 수 없다. 준비 모드부터 `Publication.ServerTLSMode=require`를 실어 최종 `settings`에 반영한다.

전환이 끝나면 이 값이 비고 사용자의 원래 설정을 다시 게시한다. TLS 복원은 별도 복구 명령이 아니라 host 변경과 같은 Desired 게시다.

### operator가 고정하는 PgBouncer 설정

```text
load_balance_hosts = round-robin
server_round_robin = 1
auth_file           = operator 소유 경로
database host       = Publication.Hosts
database port       = Publication.Port
```

사용자가 같은 값을 설정하면 거부한다. 설정을 받은 뒤 조용히 덮으면 사용자가 적은 값과 실제 동작이 달라진다.

`auth_type`은 사용자가 적은 값이 우선한다. `admin_users`와 `stats_users`에는 Agent가 읽은 Manager 계정을 사용자 값 뒤에 추가하고 중복을 제거한다.

## 같은 Desired면 게시하지 않는다

Control은 역할별 다음 세대를 만들 수 있지만, apply가 실제 ConfigMap을 읽어 이미 같은 내용이 있는지 확인한다.

`DesiredGeneration`만 비교에서 제외하고 나머지는 모두 비교한다.

```text
ContractVersion
Role
BackendHosts와 순서
BackendPort
ApplyMode
SkipReloadAfterGeneration
TLS가 반영된 Settings
Databases
Users
```

같으면 다음을 모두 유지한다.

```text
Desired bytes
DesiredGeneration
게시 시각
SHA annotation
ConfigMap resourceVersion
```

Agent 파일과 PgBouncer 명령도 다시 만들지 않는다. Host가 같아도 mode, TLS와 설정이 다르면 새 게시다.

`resume`은 예외다. 파일 내용이 같아도 이전 `PAUSE`를 풀라는 별도 세대이므로 `RESUME` 명령을 보낸다.

## CR status를 먼저 기록한다

상태 기록은 “이 판단을 만들 때 읽은 CR이 아직 같은 객체인가”를 확인하는 조건부 쓰기다.

```text
처음 읽은 UID와 다름
    -> 같은 이름의 새 CR
    -> status를 쓰지 않음

처음 읽은 resourceVersion과 다름
    -> 같은 CR이 먼저 바뀜
    -> status를 쓰지 않음

둘 다 같음
    -> Decision.Status를 기록
```

`transition`, `collect`, `report`, `conditions`는 한 상태 기록으로 함께 보낸다. 커서와 그 근거가 되는 collect를 나누어 쓰면 한쪽만 남는 틈이 생긴다.

상태 내용이 같아도 UID와 resourceVersion 조건만 확인할 수 있다. 이 확인을 새로운 상태 변화로 세지 않는다.

상태 기록이 충돌하거나 대상이 사라지면 준비한 게시·workload·워커 변경을 실행하지 않는다. 새로 읽어 옛 Decision을 억지로 재실행하지 않고 다음 틱에서 새 Snapshot을 만든다.

## 상태 기록 뒤의 실행 순서

```text
1. Deployment·Service·PDB 반영
2. 권한이 있는 Agent image 반영
3. topology 시나리오가 정한 writer·reader Desired 게시
4. ObservationPlan을 Coordinator에 전달
5. RefreshRDS가 있으면 After를 중앙 RDS 워커에 전달
6. NextTick으로 다음 틱 예약
```

상태가 기록되기 전에는 ObservationPlan을 실행하지 않는다. 기록되지 않은 계획으로 워커를 움직이면 다음 틱이 자신이 시작한 적 없는 관측을 보게 된다.

상태 기록 뒤 자원 또는 Desired 게시가 실패해도 ObservationPlan은 실행한다. 다음 판단에 필요한 관측을 멈추면 부분 실패를 복구할 근거가 사라진다.

## 부분 실패

| 처음 실패한 곳 | 이미 남은 것 | 그 틱에 하지 않는 것 | 다음 처리 |
|---|---|---|---|
| 병합 뒤 사용자 설정 거부 | 없음 | 모든 자원 변경과 게시 | 거부 목록을 status·Event로 보고 |
| 게시 사전 확인 | 읽은 실제 ConfigMap | status와 외부 변경 | 같은 틱 재판단 없이 다음 틱 |
| status 조건부 쓰기 | 없음 또는 이미 반영된 status | workload·Desired·워커 변경 | 실제 CR을 다시 읽음 |
| writer Deployment 뒤 reader Deployment | writer 변경 | 남은 자원·Desired 게시 | 성공한 writer를 유지하고 reader를 다시 맞춤 |
| writer Desired 뒤 reader Desired | writer 게시 | 남은 reader 게시 | writer를 되돌리지 않고 reader만 다시 확인 |
| API timeout | server에 반영됐을 수도 있는 앞선 요청 | 결과를 추측한 뒤 다음 변경 | 다음 틱에서 실제 상태 확인 |

앞선 요청을 rollback하지 않는다. rollback 자체가 실패할 수 있고, 다른 controller와 다음 틱이 이미 본 상태를 더 흔들기 때문이다.

## Pod 회수

`Decision.Reclaim`은 현재 Desired 세대를 Ack하지 않은 serving Pod를 대상으로 한다. 단, 다음 조건을 모두 확인한다.

```text
삭제 중이 아님
자기 역할의 현재 Desired generation을 Ack하지 않음
Pod 생성 시각과 해당 역할 Desired 게시 시각 중 늦은 시각부터
podReclaimTimeout이 지남
역할마다 Ready Pod 하나 이상이 남음
실제 Pod UID가 Decision에 기록한 UID와 같음
```

역할 ConfigMap의 게시 시각을 모르면 그 역할의 회수를 건너뛴다. 회수 시계를 알 수 없을 때 파괴적 동작을 추측하지 않는다.

Suspend 세대에서 `PAUSE`가 실패했다는 state 표시만으로 Pod를 회수하지 않는다. `PAUSE`는 부가 동작이고 세대의 필수 적용이 끝났다면 Ack할 수 있다.

## 재시작

다음 값은 프로세스 메모리에서 사라진다.

```text
RenderInput
Snapshot
Decision
게시 준비값
관측 cache
worker connection과 연속 횟수
timer
```

다음 값은 Kubernetes에 남는다.

```text
CR status의 transition·collect
실제로 게시된 역할 ConfigMap
성공한 Deployment·Service·PDB
Pod Ack
```

재시작한 Manager는 메모리의 준비 명령을 재생하지 않는다. 실제 CR, 자원, ConfigMap과 Pod Ack를 다시 읽어 새 Snapshot과 Decision을 만든다. `transition`의 `Receipt`는 같은 payload를 다시 만드는 데 사용하지만, ConfigMap write 성공 여부는 ConfigMap 자체로 확인한다.
