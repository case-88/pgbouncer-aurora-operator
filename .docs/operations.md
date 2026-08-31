# 운영, 권한과 관측성
장르: 규범 · 수명: 운영 배선이 바뀔 때

이 문서는 `Manager` 프로세스가 어떻게 시작하고, 어떤 복제본이 외부 변경을 실행하며, 종료·리더 교체·권한·상태 화면·로그·메트릭을 어떻게 다루는지 설명한다.

`Manager`는 감시하도록 설정된 namespace와 CR 이름 범위, 그리고 watch 조건을 통과한 `PgBouncerAurora`만 관리한다. CR 안에 담당 `Manager` 이름을 적어 소유자를 정하지 않는다.

여러 `Manager` 복제본이 같은 감시 대상을 볼 수 있으므로, Kubernetes Lease로 한 번에 하나만 외부 변경을 실행한다. 다른 복제본은 같은 informer cache를 준비한 대기자다.

```text
모든 Manager replica
    -> health/readiness와 informer cache

Lease를 얻은 leader
    -> 중앙 RDS worker · CR별 tick · Kubernetes 쓰기

Lease를 얻지 못한 follower
    -> cache 동기화 · 읽기 전용 상태 화면
```

## Manager가 시작되는 순서

`Manager`는 다음 순서를 지킨다.

```text
1. 상태 확인·메트릭 HTTP 서버 시작
2. informer cache 시작
3. 등록한 informer의 첫 LIST와 동기화 완료 대기
4. 모든 복제본에서 읽기 전용 실행 주체 시작
5. Lease를 사용한 리더 선출
6. 리더가 된 복제본에서 RDS 워커와 CR별 실행 주체 시작
```

모든 복제본이 먼저 cache를 동기화하는 이유는 리더가 바뀌었을 때 새 리더가 빈 cache로 외부 변경을 시작하지 않게 하기 위해서다.

```text
/healthz  프로세스와 Manager 반복이 살아 있는가
/readyz   informer cache의 첫 동기화가 끝났는가
```

HTTP 서버가 열렸다는 사실만으로 `ready`라고 하지 않는다. 첫 LIST가 끝나기 전에는 현재 CR과 하위 자원의 그림이 완성되지 않았기 때문이다.

리더 여부는 `ready` 조건이 아니다. follower도 cache가 동기화된 정상 대기자이므로 `ready`다.

## 감시 범위와 관리 대상 선택

관리 대상은 `Manager`의 설정으로 고른다.

| 설정 | 의미 |
|---|---|
| `--watch-namespace` | 읽고 관리할 namespace 범위 |
| `--watch-names` | 관리할 CR 이름 집합. 비거나 `*`이면 범위 안의 전체 이름 |
| watch 조건 | CR의 이름, 삭제 여부, 관리 대상 label 등 조건 |
| `--leader-elect` | 같은 감시 범위의 복제본 중 하나만 외부 변경을 실행할지 |

`--watch-names`는 쉼표로 나눌 수 있고 여러 번 지정할 수 있다. 해석한 뒤 공백을 제거하고 중복을 없애 이름 순서로 정렬한다. 값 안의 빈 항목은 잘못된 설정으로 거부한다.

감시 범위가 겹치는 여러 Manager를 운영하려면 namespace와 이름 범위를 겹치지 않게 나눈다. CR에 별도 소유자 선언이나 CR마다 별도 Lease를 추가해 해결하지 않는다.

## Lease와 리더 교체

같은 감시 범위에서 실행되는 `Manager` 복제본은 하나의 Lease를 두고 경쟁한다. Lease는 외부 변경을 실행할 수 있는 리더를 고르는 장치다.

Lease 이름과 위치는 Manager 배포의 운영 설정으로 정한다. Lease를 얻지 못한 follower는 다음을 하지 않는다.

```text
RDS 외부 조회 회차 시작
CR별 control tick 시작
CR status·Deployment·Service·ConfigMap 쓰기
Pod 회수
```

Follower도 informer cache와 읽기 전용 상태 화면을 유지할 수 있다.

### Lease를 잃었을 때

```text
Lease 갱신 실패
    -> 새 CR 작업 수락 중단
    -> leader 하위 context 취소
    -> CR별 tick과 관측 worker에 취소 전달
    -> 취소 뒤 새 외부 변경과 timer 시작 금지
    -> 시작한 worker·actor를 모두 기다림
    -> Manager 오류로 종료
    -> 준비된 follower가 새 Lease를 얻음
    -> 실제 Kubernetes 상태를 다시 읽고 새 수명 시작
```

이미 API 서버로 보낸 요청이 취소 결과와 함께 반영됐는지는 알 수 없다. 이전 리더가 성공했다고 추측해 다음 효과를 시작하지 않는다. 새 리더가 CR status, 실제 workload, 역할 ConfigMap과 Pod Ack를 다시 읽어 남은 일을 계산한다.

## 실행 주체 대장

자기 수명과 종료 조건이 있는 실행 주체는 다음 대장에만 등록한다. 표에 없는 별도 goroutine, ticker, worker pool과 watch loop를 만들지 않는다.

| 번호 | 실행 주체 | 범위 | 주기 또는 시작 | 쓰는 곳 | 종료 |
|---:|---|---|---|---|---|
| 1 | SQL discovery worker | CR·lane | 3초, 시작 직후 한 번 | discovery cache | 계획 제거·CR 종료·context |
| 2 | monitor worker | CR·인스턴스·좌표 | 10초, 준비 1초, 전환 100ms | probe cache | 계획 제거·CR 종료·context |
| 3 | Blue/Green metadata worker | CR | 배포 없음 60초, 준비 1초, 전환 100ms | metadata cache | 계획 제거·CR 종료·context |
| 4 | 중앙 RDS worker | 리더 전체 | 시작 직후와 5분, refresh로 앞당김 | CR별 RDS cache | leader context |
| 5 | control tick actor | CR 하나 | 자체 `NextTick`과 watch 알림 | CR status·workload·ConfigMap | CR 삭제·소유권 상실·leader context |
| 6 | Agent 교체 시각 관리자 | 리더 전체 | cron 다음 발생까지 대기 | 교체 허가 사건 | leader context |
| 7 | DNS `resolve` 반복 작업 | CR 하나 | 1초 고정 | resolve cache | CR 종료·context |

Informer cache는 이 대장에 들어가는 project worker가 아니다. 모든 복제본에서 리더 선출 전에 framework가 시작하고 동기화한다.

RDS는 CR별 worker를 만들지 않는다. 리전 일괄 조회와 호출률 제한을 한곳에서 하기 위해 중앙 worker 하나를 둔다. 결과만 CR별 cache 항목으로 나눈다.

DNS `resolve`는 CR마다 하나를 항상 둔다. Blue/Green 대상이 없을 때는 이름 목록이 비어 있고, 대상이 생기거나 바뀌면 같은 반복 작업에 목록을 넘긴다. 연결을 소유하지 않으므로 이름 목록이 바뀔 때 작업 전체를 다시 만들지 않는다.

## CR별 tick의 직렬 실행

한 CR의 tick은 `runtime`의 실행 단위 하나가 소유한다.

```text
Kubernetes watch 알림 ─┐
                       ├─> CR별 실행 단위 하나 ─> tick 하나
Decision.NextTick 타이머 ─┘
```

controller-runtime의 작업 대기열은 같은 key의 알림을 합칠 수 있지만, 자체 timer는 그 대기열 밖에 있다. 따라서 둘이 같은 CR을 동시에 깨울 수 있다.

CR별 실행 단위는 다음을 보장한다.

- 한 CR에서 `runTick`이 동시에 두 번 실행되지 않는다.
- 알림이 몰리면 처리 대기 신호 하나로 합친다.
- 현재 tick 중 새 알림은 현재 tick 뒤의 추가 tick 하나로 남길 수 있다.
- 타이머와 watch가 동시에 준비되면 더 이른 예약 시각을 사용한다.
- 서로 다른 CR의 실행 단위는 병렬로 실행할 수 있다.

`Reconcile`은 key를 실행 단위에 전달하는 얇은 진입점이다. `Reconcile`에서 `Snapshot`, `Decision`, API write와 timer를 직접 만들지 않는다.

## 종료와 실행 주체 합류

정상 종료는 프로세스 context 취소로 시작한다.

```text
새 외부 변경 수락 닫기
    -> leader 하위 context 취소
    -> actor timer 중지
    -> CR별 worker 계획 해제
    -> worker가 진행 중인 관측을 끝내고 연결을 닫을 때까지 대기
    -> cache·metric 수명 정리
    -> RDS worker 종료 대기
    -> informer·controller·HTTP 서버 종료 대기
    -> Lease를 의도적으로 해제
    -> 프로세스 종료
```

취소된 관측 결과를 cache에 기록하지 않는다. 종료 중인 worker가 남긴 timeout을 실제 database 장애로 읽지 않게 하기 위해서다.

Worker `Stop`이 반환된 뒤에는 해당 worker가 cache에 쓰지 않는다는 보장이 있어야 한다. worker를 멈추기 전에 cache 항목을 지우면 늦게 도착한 결과가 지운 항목을 되살릴 수 있다.

## Manager option

모든 CR에 공통인 실행 정책은 `Manager` option이다. CR마다 다른 topology와 연결 정책은 CR field다.

### 리더와 감시 범위

```text
--watch-namespace
--watch-names
--leader-elect
```

### Tick과 관측

| option | 기본값 | 의미 |
|---|---:|---|
| `--reconcile-interval` | `1s` | 안정 상태 tick의 기본값 |
| `--reconcile-fast-interval` | `100ms` | failover·Blue/Green 창의 기본값 |
| `--discovery-interval` | `3s` | `aurora_replica_status()` 조회 주기 |
| `--postgres-timeout` | `1.5s` | 연결과 query를 포함한 한 관측 회차 제한 |
| `--postgres-connect-interval` | `600s` | 관측 연결을 다시 만드는 수명 |
| `--monitor-interval` | `10s` | 평상시 monitor 주기 |
| `--monitor-prepared-interval` | `1s` | Blue/Green 준비 모드 monitor 주기 |
| `--monitor-fast-interval` | `100ms` | 전환 중 monitor 주기 |

`--postgres-timeout`은 SQL discovery, monitor와 Blue/Green metadata가 함께 사용한다. 연결 제한과 query 제한을 따로 두어 한 회차의 최악 시간이 두 배가 되게 하지 않는다.

### Blue/Green metadata

| option | 기본값 | 의미 |
|---|---:|---|
| `--bluegreen-metadata-func` | `pg_catalog.get_blue_green_fast_switchover_metadata` | 호출할 함수 이름 |
| `--bluegreen-metadata-func-interval` | `60s` | 배포가 없을 때 |
| `--bluegreen-metadata-func-prepared-interval` | `1s` | 배포가 있고 전환 전일 때 |
| `--bluegreen-metadata-func-fast-interval` | `100ms` | 전환 중일 때 |

함수 이름은 모든 CR에 공통인 프로세스 옵션이다. CR마다 다른 값으로 두지 않는다.

### RDS

| option | 기본값 | 의미 |
|---|---:|---|
| `--rds-api-region` | SDK 기본값 | 모든 RDS 호출의 리전 |
| `--rds-api-interval` | `5m` | 중앙 일괄 조회 주기 |
| `--rds-api-timeout` | `1.5s` | RDS 호출 제한 |
| `--rds-api-per-second` | `10` | 페이지 호출률 상한. 몰아 쏘지 않음 |

호출률 제한에 걸리면 회차를 버리지 않고 기다린다. 실패 뒤 지수 대기는 다음 회차를 늦추며, 두 규칙은 별개다.

### 상태·메트릭·로그

| option | 기본값 | 의미 |
|---|---:|---|
| `--workers` | `4` | controller-runtime 작업 대기열 worker 수 |
| `--metrics-bind-address` | `:8080` | 메트릭 HTTP 주소. `0`이면 끔 |
| `--health-probe-bind-address` | `:8081` | health·readiness 주소 |
| `--status-refresh-interval` | `5s` | 상태 화면 갱신 주기 |
| `--log-format` | `plain` | `plain` 또는 `json` |
| `--log-development` | `false` | 진단 로그 활성화 |

`--workers`를 늘리는 것만으로 한 CR의 동시성을 해결하지 않는다. 작업 대기열 워커와 자체 tick 실행 단위의 직렬 경계는 서로 다르다.

### option은 기동 전에 검증한다

Manager는 다음을 만족하지 않는 설정으로 시작하지 않는다.

```text
모든 duration                 0보다 커야 함
--workers                     0보다 커야 함
--rds-api-per-second          0보다 커야 함
--log-format                  plain 또는 json
metrics·health 주소           0 또는 유효한 host:port
--bluegreen-metadata-func     schema.identifier 형식
--watch-names                 Kubernetes object name 형식. 빈 항목은 거부
알 수 없는 flag               기동 오류
```

이 검증은 Manager를 띄운 뒤 condition으로 알리는 문제가 아니다. 잘못된 프로세스 설정은 어떤 CR도 안전하게 관측·판단할 수 없으므로 기동 단계에서 드러내야 한다.


### 만들지 않는 option

다음은 현재 설계에 두지 않는다.

```text
--base-interval
--claim-ttl
--claim-renew
--leader-election-id
--max-workers
--rds-api-bluegreen-interval
--rds-api-immediate-per-second
--writer-change-timeout
```

CR별 owner claim과 그 갱신 주기를 별도로 만들지 않는다. 감시 범위와 하나의 Lease가 Manager의 실행 범위를 정한다.

## 권한을 두 신원으로 나눈다

Operator와 `Agent`는 서로 다른 ServiceAccount를 사용한다.

### Operator 권한

| 자원 | 필요한 동작 | 이유 |
|---|---|---|
| `pgbouncerauroras` | `get`, `list`, `watch` | 판단 입력 |
| `pgbouncerauroras/status` | `get`, `update`, `patch` | `transition`, `collect`, `report`, conditions |
| `pgbouncerauroras/finalizers` | `update` | 삭제 시 정리 |
| `deployments` | `get`, `list`, `watch`, `create`, `update`, `patch` | 고정 writer·reader workload |
| `services` | `get`, `list`, `watch`, `create`, `update`, `patch` | 고정 client 경로 |
| `configmaps` | `get`, `list`, `watch`, `create`, `update`, `patch` | 역할별 Desired 게시 |
| `poddisruptionbudgets` | `get`, `list`, `watch`, `create`, `update`, `patch` | 선택한 역할 보호 |
| `pods` | `get`, `list`, `watch`, `delete` | Ack·Ready 관측과 응답 없는 Pod 회수 |
| `secrets` | `get`, `list`, `watch` | 관측 연결 자격과 교체 감지 |
| `events` | `create`, `patch` | 거부·전환 사건 보고 |
| `leases` | `get`, `list`, `watch`, `create`, `update` | 리더 선출 |

Deployment·Service·ConfigMap은 직접 삭제하지 않는다. CR의 ownerReference와 Kubernetes garbage collector가 정리한다. Pod 삭제는 `podReclaimTimeout`에 따른 회수 하나만 허용한다.

### Agent 권한

```text
pods       get · patch
configmaps get · watch   자기 역할 ConfigMap
```

Agent는 자기 Pod annotation을 patch하고 자기 역할 ConfigMap을 읽는다. CR, Deployment, Service, PDB, 다른 Pod와 RDS를 만질 권한이 없다.

Secret은 API 권한을 주지 않는다. Pod에 mount된 파일을 읽는다.

### AWS 권한

```json
{
  "Effect": "Allow",
  "Action": [
    "rds:DescribeDBClusters",
    "rds:DescribeDBInstances",
    "rds:DescribeBlueGreenDeployments"
  ],
  "Resource": "*"
}
```

RDS에 전환·생성·삭제 권한을 주지 않는다. `Describe` 호출이 resource 단위 조건을 받지 않는 API이므로 범위는 위 세 동작으로 제한한다.

자격증명은 IRSA를 사용한다. 액세스 키를 Kubernetes Secret에 직접 넣지 않는다.

## 상태 화면은 두 번째 판단기가 아니다

상태 화면은 모든 replica에서 제공한다. 리더만 제공하면 follower로 들어온 운영 요청이 빈 화면을 받기 때문이다.

화면이 읽는 것은 다음뿐이다.

```text
CR metadata와 status
Agent가 Pod annotation에 남긴 state·stats 원문
```

화면은 Aurora, Deployment, observation cache를 직접 읽지 않는다. writer·reader와 건강 상태를 다시 계산하면 `control`과 다른 두 번째 판단 경로가 생긴다.

상태 화면 갱신이 실패하면 마지막으로 완성한 화면을 유지한다. nil reader 때문에 Manager를 종료하지 않는다.

## CR status의 네 갈래

| 갈래 | 용도 | 다음 판단에서 읽는가 |
|---|---|---:|
| `transition` | topology 전환의 phase·step·payload·종료 기록 | 예 |
| `collect` | Blue/Green target 묶음, 마지막 처리 배포, Agent 교체 승인 | 예 |
| `report` | 현재 writer·reader·health·게시·RDS metadata 표시 | 아니오 |
| `conditions` | Ready·SpecAccepted·AgentCompatible·ReaderFallback·Transitioning | 아니오 |

`report`에 관측을 복사했다고 `control`이 그 값을 읽지 않는다. 표시값이 비어 있거나 잠시 낡은 것을 이유로 topology를 바꾸지 않는다.

## 로그는 사건을 남긴다

Manager와 `Agent`가 공유하는 것은 사건의 의미와 plain·json 형식이다. 로그 출력기와 초기화는 각 프로세스가 소유한다.

운영 사건은 `component`, 공통 `context`, 사건별 `data`로 나눈다.

```text
component
    evidence · writer · reader · bluegreen · upgrade
    discovery · monitor · bg_metadata · dns · rds · kube
    reconcile · apply · agent · web

context
    cr · uid · role · member · target
    transition · phase · step · generation · outcome · exit

data
    사건별 추가 값
```

운영 사건의 공통 값은 `ts`, `level`, `component`, `msg`, `error`, `cr`, `uid`, `role`, `member`, `target`, `transition`, `phase`, `step`, `generation`, `outcome`, `exit`이다. 사건별 값은 `data` 아래에 둔다.
`level`은 `error`, `info`, `debug` 세 단계다. `outcome`은 `ok`, `error`, `timeout`, `conflict`, `refused`, `throttled` 중 하나를 사용한다.

`plain`과 `json`은 같은 의미와 필드를 다른 모양으로 표현한다. 시각은 실제 기록을 맡은 출력기가 UTC RFC3339 millisecond로 찍고, 관측 시각은 `data`에 따로 둔다. 100밀리초마다 반복되는 정상 관측은 높은 단계 로그로 계속 남기지 않고, 실제 상태 변화와 운영자가 조치할 오류만 올린다.

정상 관측과 `source` lane은 반복해 노출하지 않는다. Blue/Green 대상 관측일 때만 `target=true`를 붙인다.

다음과 같은 사건을 안정된 이름으로 남긴다.

- writer·reader topology 변화
- 관측 실패와 timeout
- 근거 부족으로 변경을 막음
- 상태 충돌
- ConfigMap 게시 성공·실패
- 전환 시작·완료·timeout·failed·canceled
- Agent Ack 지연
- Pod 회수

함수 호출이 끝났다는 로그를 모든 틱에 남기지 않는다. 정상 수렴은 낮은 진단 단계로 보내고, 실제 상태 전이와 운영자가 조치해야 하는 오류만 높은 단계로 남긴다.

## 메트릭은 운영 질문에 답한다

메트릭 이름과 label은 운영 계약이다.
메트릭 등록소는 `Manager`가 주입한다. 패키지 전역 등록소에 묶지 않아 실행 단위와 검증 환경이 서로 섞이지 않는다.

| 이름 | 종류 | label | 답하는 질문 |
|---|---|---|---|
| `pgba_tick_duration_seconds` | histogram | `cr` | 틱 실행 자체가 오래 걸리는가 |
| `pgba_tick_schedule_lag_seconds` | histogram | `cr` | 예약보다 틱이 늦게 시작하는가 |
| `pgba_observation_age_seconds` | gauge | `cr`, `component` | 단일 관측이 계속 갱신되는가 |
| `pgba_member_observation_age_seconds` | gauge | `cr`, `component`, `member` | 구성원 관측이 갱신되는가 |
| `pgba_target_observation_age_seconds` | gauge | `cr`, `component` | Blue/Green 대상 관측이 갱신되는가 |
| `pgba_target_member_observation_age_seconds` | gauge | `cr`, `component`, `member` | 대상 구성원 관측이 갱신되는가 |
| `pgba_observer_count` | gauge | `cr`, `kind`, `state` | 계획한 관측 주체와 실행 중 주체가 같은가 |
| `pgba_publish_total` | counter | `cr`, `role`, `outcome` | 실제 ConfigMap 게시가 성공하는가 |
| `pgba_transition_total` | counter | `cr`, `transition`, `exit` | 전환이 어떤 경로로 끝나는가 |
| `pgba_rds_call_total` | counter | `outcome` | RDS 호출이 실패·timeout·제한되는가 |
| `pgba_agent_ack_lag_seconds` | gauge | `cr`, `role`, `pod` | 어떤 Pod의 Agent 적용이 늦는가 |

실제 외부 동작만 counter로 센다. `Decision.Publish`가 있어도 내용이 같아 ConfigMap 쓰기를 생략하면 게시 성공으로 세지 않는다.

`source`와 정상 관측은 기본 메트릭 갈래에 두고, 실제 Blue/Green 대상이 있을 때만 대상 메트릭 갈래를 만든다. CR·구성원·Pod가 사라지면 관련 시계열도 삭제한다.

틱 실행 시간과 예약 지연은 따로 잰다.

```text
tick duration = tick 종료 시각 - tick 시작 시각
schedule lag  = 실제 시작 시각 - 예약 시작 시각
```

`pgba_observer_count`는 계획한 주체(`desired`)와 실제 실행 중인 주체(`running`)를 함께 보여 준다. 중앙 RDS worker와 control tick은 CR별 관측 주체 수에 넣지 않는다. CR·구성원·Pod가 사라지면 관련 메트릭 시계열도 함께 지운다.

Agent Ack 지연은 다음 두 시각 중 늦은 시각을 기준으로 잰다.

```text
현재 시각 - max(Pod 생성 시각, 해당 역할의 Desired 게시 시각)
```

게시 시각이나 Kubernetes 관측이 없으면 임의의 0으로 채우지 않고 해당 시계열을 만들지 않는다.

## 운영자가 반드시 구분해야 하는 상태

```text
/healthz 실패
    Manager process 또는 반복이 살아 있지 않음

/readyz 실패
    process는 살아 있지만 informer cache 첫 동기화 전

Agent Ack 없음
    Agent가 현재 Desired의 필수 적용을 아직 보고하지 않음

Deployment Ready
    Pod가 준비됐다는 뜻이지 Desired 적용 완료는 아님

status.transition 없음
    이 CR에서 topology 전환이 아직 시작되지 않음

status.transition.EndedAt 존재
    전환이 끝났고 마지막 종착 기록이 남아 있음
```

이 구분을 합치지 않아야 운영자가 “오퍼레이터가 죽었다”, “아직 관측하지 못했다”, “게시했지만 Agent가 못 따라왔다”, “전환이 끝났다”를 서로 바꾸어 해석하지 않는다.
