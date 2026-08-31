# pgbouncer-aurora-operator 정본 설계
장르: 설계 · 수명: 구조가 바뀔 때

이 문서는 오퍼레이터 전체를 이해하기 위한 입구이자 구조 설계다. 제품이 어떤 문제를 풀고, 어떤 구성요소가 있으며, 관측과 판단 결과가 어디에 남는지를 설명한다.

구현 순서, package, 파일과 함수는 여기서 정하지 않는다. 구현 상세 설계는 이 정본을 기준으로 나중에 별도로 작성한다.

## 무엇을 해결하는가

Aurora PostgreSQL의 writer·reader 구성은 장애 조치, reader 증감, 인스턴스 장애와 Blue/Green 전환으로 바뀐다.

애플리케이션이 Aurora endpoint에 직접 연결하면 새 writer를 따라가는 시간은 Aurora의 DNS 갱신, 드라이버의 이름 해석, 이미 열린 연결과 애플리케이션 연결 풀에 좌우된다.

Reader endpoint도 현재 reader 목록을 반환하지만, PgBouncer가 이미 맺은 서버 연결은 그 목록이 바뀌었다고 즉시 다시 분산되지 않는다. 일부 reader에 장수 연결이 몰린 상태가 계속될 수 있다.

이 오퍼레이터는 애플리케이션의 접속 경로와 PgBouncer의 데이터베이스 접속 대상을 분리한다.

```text
애플리케이션 쓰기 연결
    -> example-pg-writer Service
    -> 고정 writer PgBouncer Deployment
    -> 현재 Aurora writer

애플리케이션 읽기 연결
    -> example-pg-reader Service
    -> 고정 reader PgBouncer Deployment
    -> 현재 Aurora reader 목록
```

Service와 Deployment는 Aurora 구성이나 역할이 바뀌어도 그대로 남는다. 변하는 것은 PgBouncer가 연결할 데이터베이스 주소다.

주소는 writer·reader 역할별 ConfigMap에 `Desired`로 게시한다. 각 PgBouncer Pod의 `Agent`가 `Desired`를 설정 파일과 PgBouncer 상태에 반영한다.

따라서 장애 조치와 reader 증감만으로 Service의 선택 조건, Pod 레이블과 Deployment의 Pod template을 바꾸지 않는다. 토폴로지 변화는 Pod 롤아웃을 만들지 않는다.

현재 정본은 CR마다 writer와 reader 두 벌을 둔다. 가용 영역별 reader 풀처럼 두 벌을 넘어서는 구조는 이 전제를 바꾸므로 별도 설계가 필요하다.

## 전체 구조

오퍼레이터의 관리자 프로세스인 `Manager`는 Aurora와 Kubernetes를 관측하고, 한 틱의 `Decision`을 만든 뒤 필요한 변경을 반영한다.

`Agent`는 각 PgBouncer Pod 안에서 실행된다. `Manager`가 게시한 `Desired`를 읽어 설정 파일을 만들고 PgBouncer 명령을 실행한 뒤 적용한 세대를 `Ack`로 보고한다.
전체 흐름은 다음처럼 한 줄로 읽을 수 있다.


```text
Aurora SQL · instance · RDS · DNS · Kubernetes
                    │
                    ▼
              observe worker
                    │
                    ▼
                memory cache
                    │
                    ▼
                 Snapshot
                    │
                    ▼
          control → Decision → apply
                                  │
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
              CR status · workload       role ConfigMap
                                                  │ Desired
                                                  ▼
                                              Agent → Ack
```

### `observe`는 외부 사실을 모은다

`observe`는 Aurora SQL, 인스턴스 직접 연결, RDS, DNS와 Kubernetes를 읽는다. 결과는 메모리 캐시에 저장한다.

관측 실패도 결과에 담는다. “조회하지 못함”과 “조회했으며 대상이 없음”을 구분한다. 워커는 관측 결과를 쓰기·읽기 주소로 해석하지 않고 CR도 쓰지 않는다.

### 조립은 한 틱의 `Snapshot`을 만든다

관측 워커는 각자 다른 주기로 캐시를 계속 갱신한다. 판단 도중 값이 바뀌지 않도록 틱을 시작할 때 필요한 관측, CR 설정, 커서와 실제 Kubernetes 상태를 `Snapshot`으로 복사한다.

`Snapshot`은 모든 관측이 같은 시각에 끝났다는 뜻이 아니다. 각 관측의 값과 시각을 보존하면서, 한 틱 동안 바뀌지 않게 만든 사본이다.

### `control`은 `Snapshot`만 보고 판단한다

`control`은 캐시, Kubernetes, AWS와 시계를 직접 읽지 않는다. `Snapshot`과 판단 시각만 받아 다음을 정한다.

- 어떤 관측을 이번 판단의 근거로 인정할지
- writer·reader 주소를 어떻게 만들지
- 현재 커서를 어느 단계로 옮길지
- 어떤 워커를 어떤 주기로 유지할지
- 이번 틱에 어떤 외부 변경을 허용할지
- 다음 틱까지 얼마나 기다릴지

결과는 `Decision` 하나다. `runtime`과 `apply`는 장애 조치, Blue/Green과 reader 목록을 다시 판단하지 않는다.

### `apply`는 `Decision`을 Kubernetes 자원으로 옮긴다

`apply`는 CR 상태, Deployment, Service, PDB와 ConfigMap을 실제 API 요청으로 바꾼다. `Decision`에 없는 변경을 추가하거나 주소와 적용 방법을 다시 고르지 않는다.

CR 설정의 병합과 검증도 이 경계에서 한 번만 한다. 같은 병합 결과에서 판단에 필요한 값과 실제 자원을 만들 값을 나눈다. `control`이 본 설정과 실제로 적용한 설정이 달라지지 않게 하기 위해서다.

### `Agent`는 정해진 내용을 실행한다

`Agent`는 자기 역할의 ConfigMap 하나를 지켜본다. 새 `Desired`를 받으면 설정 파일을 만들고, 지정된 방법에 따라 `RELOAD`, `KILL_CLIENT`, `PAUSE`, `RESUME`을 실행한다.

필수 적용이 끝나면 자기 Pod의 `Ack`에 적용한 세대를 기록한다. `Agent`는 writer·reader 주소나 적용 방법을 스스로 선택하지 않는다.

## 책임 경계는 코드 검사와 함께 지킨다

앞의 구조가 흐려지면 `control`이 외부 시스템을 읽거나, `apply`가 주소를 다시 고르거나, `Agent`가 topology를 판단하는 두 번째 경로가 생긴다. 그래서 핵심 경계는 문장으로만 남기지 않고 `internal/guard`가 아래 표와 실제 import·호출을 대조한다.

```guard
control  import  k8s.io/ sigs.k8s.io/ github.com/aws/ net os math/rand crypto/rand encoding/json internal/observe internal/apply internal/runtime internal/agent internal/guard
control  call    time.Now time.Since time.Until time.After time.Tick time.Sleep time.NewTimer time.NewTicker
observe  import  internal/apply internal/runtime internal/agent
apply    import  internal/observe
agent    import  internal/control internal/observe internal/apply internal/runtime api/v1alpha1
```

이 표가 정하는 것은 구현 파일 배치가 아니라 넘지 말아야 할 책임선이다. 세부 타입과 함수는 별도 구현 설계에서 정한다.

## `Manager`가 사용하는 관측

`Manager`는 한 가지 조회 결과만 믿지 않는다. Aurora와 Kubernetes의 서로 다른 면을 보여 주는 관측을 함께 사용한다.

### `SQL discovery`

Aurora의 writer·reader 클러스터 엔드포인트에 연결해 `aurora_replica_status()`를 실행한다. 현재 클러스터 구성원, 각 구성원의 역할과 인스턴스 이름을 알려 준다.

현재 writer를 정하는 기본 근거다.

### `monitor`와 `probe`

`SQL discovery`에서 얻은 각 인스턴스 주소에 직접 연결한다. 실제 연결 가능 여부, 읽기 전용 여부, 복구 상태와 응답한 인스턴스 이름을 확인한다.

이 관측 구성요소의 이름은 `monitor`이고, 주소 하나를 직접 확인하는 한 번의 작업을 `probe`라고 부른다.

`monitor`는 `SQL discovery`가 정한 writer 후보가 실제로 읽기 전용이라고 답할 때 게시를 막을 수 있다. 다른 인스턴스를 새 writer로 고르지는 못한다.

### RDS 조회

RDS는 가용 영역, 인스턴스 상태, 물리 식별 정보와 Blue/Green 배포의 식별자·원본·대상 관계를 알려 준다.

호출이 느리고 기본 주기가 길기 때문에 실시간 writer를 정하는 데 사용하지 않는다. SQL만으로 알 수 없는 삭제 상태, 배포 식별자, 대상 주소와 포트를 보충한다.

### Blue/Green 메타데이터 함수

`get_blue_green_fast_switchover_metadata()`는 전환 직전, 진행 중, 후처리와 완료 상태를 RDS보다 빠르고 세밀하게 알려 준다.

함수는 Blue/Green 배포 식별자를 주지 않는다. 함수가 알려 준 대상 주소를 RDS가 알려 준 배포 식별자와 연결하기 전에는 CR의 `collect`에 보존할 관측 묶음으로 확정하지 않는다.

### DNS `resolve`

DNS `resolve`는 Blue/Green 대상 인스턴스를 이름과 IP 두 좌표로 `probe`할 때 사용한다. 평상시 writer·reader 판단을 위한 일반 관측이 아니다.

대상 인스턴스 이름을 IP로 바꾸고, 다음 틱의 `ObservationPlan`이 이름 좌표와 IP 좌표의 `monitor` 워커를 만든다.

### Kubernetes 관측

Kubernetes `Informer`가 유지하는 캐시에서 다음을 읽는다.

- writer·reader Deployment와 Pod의 준비·교체 상태
- 역할 ConfigMap에 실제로 게시된 `Desired`
- 각 Pod의 `Ack`
- 현재 `Manager` Pod의 이미지와 준비 상태

장애 조치와 Blue/Green 전환 중에는 게시할 내용과 세대를 CR 상태의 `Receipt`에 함께 기록한다.

`Receipt`는 재시작 뒤 같은 내용을 다시 게시하고 이미 사용한 세대를 되감지 않기 위한 게시 기록이다. ConfigMap 쓰기 성공을 증명하지 않으므로 재시작 뒤에는 실제 ConfigMap을 직접 읽어 확인한다.

## 사실마다 기준이 되는 곳을 하나로 정한다

서로 다른 관측이 같은 시각에 같은 답을 보장하지 않으므로, 가장 늦게 도착한 값을 임의로 고르지 않는다.

| 알고 싶은 사실 | 기준이 되는 정보 | 다른 관측의 역할 |
|---|---|---|
| 현재 writer | `aurora_replica_status()`의 유일한 writer 행 | `monitor`는 그 후보가 실제로 읽기 전용이면 게시를 막지만 다른 writer를 만들지 않음 |
| 현재 클러스터 구성원과 reader | `SQL discovery` | RDS는 가용 영역, 삭제 상태와 물리 식별 정보를 보충 |
| 인스턴스 주소의 도달성·읽기 전용 상태·응답 신원 | `monitor`의 직접 `probe` | `SQL discovery`는 실제 연결 가능성을 대신하지 않음 |
| Blue/Green 대상 이름의 현재 IP | DNS `resolve` | 이미 열린 연결은 DNS 변경을 반영하지 않음 |
| Blue/Green의 세밀한 진행 상태 | Blue/Green 메타데이터 함수 | 함수를 쓸 수 없거나 응답이 없을 때 `monitor`와 RDS가 대체 경로를 제공 |
| Blue/Green 배포 식별자와 원본·대상 관계 | RDS | 메타데이터 함수는 배포 식별자를 주지 않음 |
| 실제로 게시된 PgBouncer 적용 목표 | 역할 ConfigMap의 `Desired` | CR의 `Receipt`는 다시 게시할 내용과 세대를 기억할 뿐 게시 성공을 증명하지 않음 |
| Pod가 실제로 적용한 세대 | 그 Pod의 `Ack` | Deployment와 Pod가 준비됐다는 사실만으로 설정 적용을 증명하지 않음 |
| 애플리케이션의 접속 경로 | 고정 Service와 Deployment | Aurora 구성 판단은 Service의 선택 조건을 바꾸지 않음 |

RDS가 제공하는 쓰기 여부와 물리 식별 정보는 운영 표시와 사후 분석에 보존한다. 호출 주기가 긴 RDS의 쓰기 여부를 실시간 경로 선택에 사용하지 않는다.

## 어떤 값이 어디에 남는가

### `Manager` 메모리에만 두는 값

- 관측 연결과 재연결 대기
- `probe` 연속 횟수와 최근 60초 변화
- 관측 캐시
- `Snapshot`, 정제 결과와 `Decision`
- 게시를 위해 준비한 값
- 다음 틱 타이머와 처리 대기 알림

이 값은 프로세스와 함께 사라지고 다시 만든다.

### CR 상태에 남기는 값

```text
status.transition   진행 중이거나 끝난 토폴로지 커서
status.collect      Blue/Green 대상 좌표, 마지막 처리 배포,
                    승인된 Agent 교체
status.report       현재 판단을 사람이 이해하기 위한 표시
status.conditions   준비·설정 수용·Agent 호환·전환 상태
```

`transition`과 `collect`는 다음 틱이 다시 읽는 판단 입력이다. `report`와 `conditions`는 표시이며 판단에 다시 사용하지 않는다.

### 실제 게시와 적용은 원래 자원에서 읽는다

```text
ConfigMap Desired   실제로 게시된 적용 목표
Pod Ack             그 Pod가 실제로 적용한 세대
CR Receipt          다시 게시할 내용과 이미 사용한 세대
```

재시작 뒤 `Receipt`만 보고 ConfigMap 게시가 성공했다고 판단하지 않는다. `Ack` 대신 Deployment Ready를 적용 완료로 사용하지 않는다.

같은 namespace와 name으로 CR을 삭제하고 다시 만들어도 UID가 다르면 새 수명이다. 새 UID는 이전 CR의 캐시, 커서, 타이머, ConfigMap 세대와 Pod `Ack`를 상속하지 않는다.

## 어떤 실행 주체가 계속 동작하는가

관측과 판단은 하나의 큰 반복문에서 차례대로 실행되지 않는다. 관측마다 필요한 주기와 대상 수가 다르고, 느린 인스턴스 하나가 다른 관측을 막아서는 안 된다.

| 실행 주체 | 범위 | 평상시 주기 | 쓰는 곳 |
|---|---|---:|---|
| `SQL discovery` 워커 | CR과 `source`·`target` lane | 3초 | `discovery` 캐시 |
| `monitor` 워커 | CR의 인스턴스·좌표 하나 | 10초 | `probe` 캐시 |
| Blue/Green 메타데이터 워커 | CR 하나 | 배포 없을 때 60초 | 메타데이터 캐시 |
| DNS `resolve` 반복 작업 | CR 하나. 대상이 없으면 이름 목록이 비어 있음 | 1초 | 이름과 IP 캐시 |
| RDS 워커 | `Manager` 리더 전체 | 시작 직후와 5분 | CR별 RDS 캐시 |
| 업그레이드 시각 관리자 | `Manager` 리더 전체 | 다음 예약 시각까지 대기 | 업그레이드 허가 사건 |
| `control` 틱 | CR 하나 | 안정 상태 1초 | `Decision` 실행과 다음 틱 예약 |

한 인스턴스에 대한 `monitor`는 다른 인스턴스와 별도 워커다. 하나가 타임아웃까지 걸려도 나머지 인스턴스 관측은 계속된다.

RDS만 CR별 워커가 아니다. 한 리전의 관리 대상을 한 번에 조회할 수 있으므로 `Manager` 리더가 중앙 워커 하나를 유지하고 결과를 CR별 캐시에 나누어 쓴다.

RDS의 보통 주기 조회와 전환 중의 앞당긴 조회는 서로 다른 경로가 아니다. 중앙 워커가 같은 전체 대상을 조회하며, `control`이 `Refresh(cr, After)`를 보내면 해당 CR의 필요한 시각만 기록하고 다음 회차를 앞당긴다. 결과를 기다리지 않고 RDS 캐시에 넣으며 다음 틱의 `Snapshot`이 읽는다.

같은 CR의 Kubernetes 변경 알림과 자체 타이머가 동시에 도착할 수 있으므로, CR별 틱은 동시에 두 번 실행하지 않는다. `Reconcile`은 CR별 실행 단위를 깨울 뿐 `Snapshot`, `Decision`과 API 변경을 직접 수행하지 않는다.

## 리더와 재시작

`Manager`는 자신이 감시하도록 설정된 namespace와 CR 이름 범위, 그리고 watch 조건을 통과한 CR만 관리한다. 현재 리더만 관측 워커, CR별 틱과 Kubernetes 쓰기를 실행한다.

모든 복제본은 리더 선출 전에 `Informer` 캐시의 첫 동기화를 마친다. 리더 여부는 준비 상태에 포함하지 않는다.

```text
/healthz   프로세스와 Manager 반복이 살아 있음
/readyz    Informer 캐시의 첫 동기화가 끝남
```

리더가 Lease를 잃으면 새 CR 작업을 받지 않고 하위 작업에 취소를 전달한다. 취소를 확인한 뒤에는 새 Kubernetes 쓰기와 타이머를 시작하지 않는다.

이미 보낸 API 요청이 반영됐는지는 취소 결과만으로 추측하지 않는다. 다음 리더가 CR 상태, 실제 Deployment·ConfigMap과 Pod `Ack`를 다시 읽고 남은 변경을 계산한다.

## 이 설계가 끝까지 지키는 약속

앞의 구조를 실제 동작으로 묶는 약속은 11개다. 자세한 이유와 분기는 각 약속을 직접 다루는 문서에 둔다.

| ID | 약속 | 자세한 설명 |
|---|---|---|
| I-1 | 사실마다 기준이 되는 곳은 하나다 | [observation-control-execution.md](observation-control-execution.md) |
| I-2 | client routing과 database routing을 나눈다 | [execution-rendering.md](execution-rendering.md) |
| I-3 | topology 변화는 Pod rollout을 만들지 않는다 | [execution-rendering.md](execution-rendering.md) |
| I-4 | `Agent`는 판단하지 않는다 | [agent-contract.md](agent-contract.md) |
| I-5 | 모든 시나리오는 같은 상태를 다시 처리해도 멱등하다 | [execution-rendering.md](execution-rendering.md) |
| I-6 | 관측 실패는 삭제나 empty가 아니라 관측 사실이다 | [observation-control-execution.md](observation-control-execution.md) |
| I-7 | 한 틱의 `Decision`은 한 번만 만든다 | [observation-control-execution.md](observation-control-execution.md) |
| I-8 | `control`은 외부 시스템과 비결정적 값을 직접 읽지 않는다 | [observation-control-execution.md](observation-control-execution.md) |
| I-9 | 내구 상태의 의미는 판단 입력과 표시로 나뉜다 | [observation-control-execution.md](observation-control-execution.md) |
| I-10 | 근거가 부족하면 현재 게시를 바꾸지 않는다 | [observation-control-execution.md](observation-control-execution.md) |
| I-11 | reader 주소 목록은 비지 않는다 | [reader-writer-scenarios.md](reader-writer-scenarios.md) |

따라서 조회 실패는 삭제로 읽지 않고, reader가 없으면 writer를 대체 경로로 사용하며, 같은 현재 상태를 다시 처리해도 외부 변경을 반복하지 않는다. 여러 틱이 필요한 전환은 cursor에 중간 결과와 게시 내용을 남긴다.

## 규칙을 어디에서 강제하는가

같은 약속도 가능한 곳에서 더 강하게 막는다.

| 수준 | 막는 방법 | 실패가 보이는 때 |
|---|---|---|
| E1 | 타입·함수 인자·패키지 경계 | 컴파일 |
| E2 | 테스트와 구조 검사 | 검증 실행 |
| E3 | 문서 이름·파일 배치 | 변경 검토 |
| E4 | 문장으로만 설명 | 사람이 읽을 때 |

문서에 남은 E4 규칙은 자동으로 지켜진다고 가정하지 않는다. 위반할 수 있는 예와 확인할 위치를 함께 둔다. `.docs/archive/`의 원본은 역사 자료로 보존하고, active 9개 문서는 그 원본의 의미를 현재 정본으로 다시 설명한다. archive의 구현 배치 계획과 세부 선언은 별도 구현 설계에서 다룬다.


## 이어서 읽을 문서

| 문서 | 내용 |
|---|---|
| [observation-control-execution.md](observation-control-execution.md) | 실제 쿼리와 API 입력, 워커, 캐시, Snapshot, 정제, 게이트, Decision과 틱 실행 순서 |
| [configuration.md](configuration.md) | 공개 설정, 역할별 덮어쓰기, PgBouncer 설정 소유권 |
| [execution-rendering.md](execution-rendering.md) | CR 병합·검증, Deployment·Service·PDB 렌더링, 상태 커밋과 Desired 게시 |
| [agent-contract.md](agent-contract.md) | Desired, Ack, 계약 버전, Agent의 설정 생성과 PgBouncer 조작 |
| [reader-writer-scenarios.md](reader-writer-scenarios.md) | 정상 수렴, reader 추가·삭제와 writer 장애 조치 |
| [bluegreen-scenario.md](bluegreen-scenario.md) | Blue/Green 감지, 좌표, 커서 단계, 만료·실패·복구 |
| [agent-upgrade.md](agent-upgrade.md) | Agent 교체 승인, 순서, 계약 불일치와 Pod 회수 |
| [operations.md](operations.md) | Manager 기동, 리더 교체, 권한, 상태, 로그와 메트릭 |

각 문서는 다른 문서를 먼저 읽지 않아도 이해할 수 있도록 시작 부분에 필요한 배경을 다시 설명한다. 같은 개념이 여러 문서에 짧게 반복될 수 있다.

실제 쿼리, API 필터, 상태 구조와 세부 규칙은 가장 관련된 문서에서 원본 결정 내용을 빠짐없이 설명한다.
