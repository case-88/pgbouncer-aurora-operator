# Operator-Agent Contract

이 문서는 operator와 in-pod config-agent 사이의 wire contract, 계약
호환성, 릴리스 버전, agent image upgrade의 정본이다.

상태: 아키텍처 규약. 현재 구현은 contract v1 payload와 v1 범위 협상을
사용한다. 이후 release는 이 문서의 지원 창 안에서 dialect를 추가한다.

## 1. 버전 축

세 축은 서로 다른 문제를 푼다. 하나의 숫자로 판단하지 않는다.

| 축 | 의미 | 비호환 처리 |
|---|---|---|
| Release x.y.z | operator/agent 배포물의 릴리스 | 단독으로 freeze하지 않는다 |
| Contract vN | Desired와 Ack의 wire 형식과 실행 의미 | 공통 version이 없으면 control mutation freeze |
| CR API/schema | CR 필드의 검증과 의미 | 새 API 또는 명시적 migration |

Release의 minor가 올랐다는 사실만으로 contract가 깨진 것은 아니다.
반대로 patch release라도 wire 의미를 바꾸면 새 contract가 필요하다.

## 2. Contract dialect

Contract v1, v2는 단순 필드 집합이 아니라 독립적인 wire dialect다.
같은 version의 필드 의미와 agent apply 동작은 영구 불변이다.

- old agent가 무시해도 안전한 operator-owned metadata 추가는 기존
  version을 유지한다.
- agent가 반드시 이해해야 하는 새 지시, 기존 필드 의미 변경, apply
  sequence 변경은 새 version이다.
- 같은 이름의 필드에 새 의미를 덮어쓰지 않는다.

예를 들어 reader host replacement의 의미가 다음처럼 바뀌면 v2가
필요하다.

| Desired dialect | agent 동작 |
|---|---|
| v1 | host file 교체 -> RELOAD |
| v2 | host file 교체 -> PAUSE -> soft drain -> active client 종료 -> RELOAD -> RESUME |

v2-capable agent가 v1 Desired를 받으면 반드시 v1의 RELOAD 의미를
실행한다. v1 agent에게 v2 Desired를 발행하면 안 된다.

## 3. Wire envelope

operator와 agent 사이의 protocol payload만 version을 명시한다.
Kubernetes label, CR status, 일반 로그는 wire payload가 아니므로
version을 붙일 필요가 없다.

### Desired ConfigMap

모든 operator 발행 Desired에는 실제 선택된 dialect를 넣는다.

~~~yaml
contractVersion: 1
desiredGeneration: 8
role: reader
backendHosts:
  - db-0.example
backendPort: 5432
applyMode: reload
settings:
  pool_mode: transaction
  listen_port: "6432"
databases:
  "*":
    load_balance_hosts: round-robin
users: {}
peers: {}
~~~

입력에 version이 없는 과거 payload는 v1로 읽을 수 있다. 새 operator는
항상 version을 명시해 발행한다.

v1의 config section은 `settings`(`[pgbouncer]`), `databases`, `users`,
`peers`다. `databases`의 각 entry에는 control이 결정한 동일 role host list와
backend port가 주입된다. 따라서 `settings.auth_file`과 database option의
`host`/`port`는 wire validation에서 거절한다. listen port와 Unix socket
설정은 operator workload render와 agent INI render가 같은 contract helper로
해석한다.

`skipReloadAfterGeneration`은 optional v1 필드다. 직전 one-shot
(`pause-kill-reload-resume` 또는 `resume`)을 plain `reload`로 정규화할 때만
operator가 그 직전 generation을 기록한다. agent는 같은 Pod가 그 generation을
실제로 적용했고 INI와 userlist가 모두 동일할 때만 admin `RELOAD`를 생략한다.
구 agent는 이 필드를 무시하고 한 번 더 `RELOAD`하므로 정확성은 유지된다.

`pause-kill-reload-resume`과 `pause-kill-reload-hold`의 pause phase는
PgBouncer 버전에 따라 다음처럼 실행한다.

- PgBouncer 1.24.0 이상은 drain 유예를 T1 이하로 제한한 뒤 남은
  `cl_active`만 `KILL_CLIENT`로 반복 종료한다. `cl_waiting`을 끊는 bare
  `KILL`은 실행하지 않는다. PAUSE가 hard timeout까지 끝나지 않으면 오류
  Ack를 남기고 operator의 Pod reclaim으로 넘긴다.
- PgBouncer 1.24.0 미만은 `KILL_CLIENT`가 없으므로 자연 drain을 기다린 뒤
  T1에 bare `KILL`을 한 번 실행한다.
- 버전을 해석할 수 없으면 파괴적인 추정을 피하고 1.24 이상 경로를
  선택한다. 지원되지 않는 `KILL_CLIENT` 오류가 계속되면 hard timeout의
  오류 Ack와 Pod reclaim이 수렴을 담당한다.

reader host-list와 Green IP/DNS 좌표 변경은 `reload` 전용이다. reader
Desired에는 pause/kill 계열 apply mode를 발행하지 않는다.

### Pod Ack

Ack는 capability와 실제 적용값을 분리한다.

~~~yaml
minSupportedContract: 1
maxSupportedContract: 2
appliedContractVersion: 1
appliedGeneration: 8
state: ready
~~~

- minSupportedContract와 maxSupportedContract는 agent binary가 해석할 수
  있는 연속 범위다. 중간 version을 건너뛰는 범위는 허용하지 않는다.
- appliedContractVersion은 현재 ack가 실제로 적용한 Desired dialect다.
- ack의 다른 convergence 사실(backend hosts, generation, terminal state)은
  기존처럼 Desired와 정확히 일치해야 한다.

새 ACK는 위 세 필드를 모두 쓴다. `supportedContractVersion`은 이전
single-version reader와의 wire 호환을 위해 최소 지원 version으로 함께
쓴다. 새 control은 range를 정본으로 해석하고, legacy ACK는 `v1..v1`로
정규화한다.

## 4. Active contract 선택

control은 다음 범위의 교집합에서 가장 높은 version 하나를 선택한다.

~~~text
operator supported range
  intersection all live, non-deleting writer agent ranges
  intersection all live, non-deleting reader agent ranges
= CR active contract version
~~~

active contract는 CR 전체에서 하나다. writer와 reader에 서로 다른
dialect를 섞지 않는다. 이 규칙은 failover, blue/green, generation ack의
판정을 하나의 의미로 유지한다.

새 agent가 먼저 배포된 Smart rollout 중에도 구 writer가 v1만
지원한다면, reader도 writer도 계속 v1 Desired를 받는다. 양 role의 모든
live agent가 v2를 지원한 뒤에만 control이 다음 Desired generation을 v2로
발행한다.

공통 version이 없으면 observe, status, condition, Error log는 계속하되
topology control, Desired ConfigMap publish, T2 reclaim, 일반 workload
mutation을 freeze한다.

이미 process startup 또는 cron으로 승인된 image campaign은 예외다.
그 campaign은 incompatible agent를 교체하기 위해 현재 대상
Deployment의 agent image만 patch할 수 있다. contract mismatch 자체가
새 campaign을 시작시키면 안 된다.

일반 workload reconcile은 기존 Deployment의 `agent-init`/`agent` image를
소유하지 않는다. 관측 image는 continuity fact일 뿐 write authority가
아니다. startup/cron campaign이 현재 선택한 role에만 명시적 image write
authority를 부여하며, apply는 그 권한이 없는 role의 현재 image를 보존한다.
따라서 informer cache가 이전 image를 잠시 반환해도 일반 reconcile이 이미
진행 중인 Smart rollout을 되돌리는 patch를 만들지 않는다.

## 5. 지원 창과 retirement

지원하는 contract는 현재와 직전 두 version, 최대 세 개다.

~~~text
current v1: [1]
current v2: [1, 2]
current v3: [1, 2, 3]
current v4: [2, 3, 4]  # v1 retirement
~~~

- operator와 agent는 자신이 선언한 전체 연속 범위를 encode/decode하고
  실행해야 한다.
- v1을 제거하는 v4 같은 release는 명시적 migration release다.
  v1-only deployment는 v3 같은 bridge release를 거쳐야 한다.
- 지원 창보다 오래된 agent와 새 operator 사이에 공통 version이 없으면
  자동 추정하거나 강제 적용하지 않고 freeze한다.
- 지원 창 변경, retirement 시점, bridge upgrade 경로는 release note와
  compatibility test matrix에 반드시 기록한다.

세 버전 창은 장기 호환성에는 충분한 여유를 주면서 encoder, decoder,
agent apply semantics가 무한히 쌓이는 것을 막는다.

## 6. Release와 CR schema 정책

| Release 변화 | 계약/CR 규칙 |
|---|---|
| z patch | 지원 contract 범위를 보존한다. 버그 수정은 가능하지만 wire 의미를 바꾸지 않는다. |
| y minor | 새 contract를 추가할 수 있으나 기존 지원 창을 유지한다. 새 CR 필드는 old operator가 무시해도 안전한 optional addition만 허용한다. |
| x major | contract retirement, CR 필드 삭제, 이름 변경, 의미 변경은 migration과 새 API/CRD 경로로 처리한다. |

CR의 필드 의미를 release 숫자만 보고 바꾸지 않는다. 새 operator가 old CR을
안전하게 다룰 수 없는 변경은 schema/API migration으로 표현한다.

## 7. Image upgrade policy

### Target image

spec.agent.image가 비어 있으면 target은 현재 leader manager Pod의 실제
manager container image다. Deployment template의 희망 image나 build-time
상수가 아니다. campaign은 leader Pod가 Ready이고 owning Deployment의 최신
revision임이 확인된 뒤에만 이 default를 사용한다. 이 gate는 이전 revision의
leader가 다음 revision의 agent image를 rollout하는 일을 막는다.

spec.agent.image가 있으면 그것이 명시적 pin이며 위 default를 덮어쓴다.
operator release 변경만으로 pin된 agent image가 바뀌지 않는다. 사용자가
pin 값을 직접 바꾼 경우에는 그 값이 새 campaign의 target이다.

image drift와 contract compatibility는 독립이다.

- None: 기존 Deployment image를 바꾸지 않는다. process startup check에서
  image drift는 Warning으로 관측한다. 공통 contract가 있으면 topology
  control은 계속한다.
- Rollout: 승인된 campaign에서 writer와 reader image를 함께 바꾼다.
- Smart: reader가 target image, latest Deployment revision, healthy Pod,
  exact Desired ack에 수렴한 뒤 writer 하나를 바꾼다.

새 campaign은 다음에서만 시작한다.

- upgradeWindow가 비어 있으면 leader process startup의 한 번
- upgradeWindow가 있으면 startup에서 target image/contract를 한 번
  점검하되 campaign은 시작하지 않고, 다음 cron occurrence만

failover, blue/green, reader change, Pod/Deployment watch, health change,
일반 reconcile과 ordinary scheduler tick은 campaign을 시작하지 못한다.
이미 승인된 campaign의 수렴 관찰과 Smart의 reader -> writer 진행은
continuation이며 새 campaign 시작이 아니다.

## 8. 코드 경계

- internal/contract: versioned wire schema, encoder, decoder, validation
- internal/control: 관측된 capability에서 active contract를 고르고
  version-independent topology/apply intent를 결정
- internal/apply: 선택된 dialect를 가진 Desired를 publish하고 Deployment
  image intent만 실행
- internal/agent: Desired dialect를 decode해 해당 version의 apply semantics를
  실행하고 capability와 applied dialect를 Ack

version 분기는 contract와 agent adapter 경계에만 둔다. control, apply,
runtime에 version별 시나리오 조건문을 퍼뜨리지 않는다.
