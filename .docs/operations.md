# 운영, 권한과 관측성
장르: 규범 · 수명: 운영 배선이 바뀔 때

## 목차

- [Manager가 시작되는 순서](#manager가-시작되는-순서)
- [감시 범위와 관리 대상 선택](#감시-범위와-관리-대상-선택)
- [Lease와 리더 교체](#lease와-리더-교체)
  - [Lease를 잃었을 때](#lease를-잃었을-때)
- [실행 주체 대장](#실행-주체-대장)
  - [중앙 RDS worker](#중앙-rds-worker)
  - [Agent 교체 시각 관리자](#agent-교체-시각-관리자)
- [CR별 tick의 직렬 실행](#cr별-tick의-직렬-실행)
- [종료와 실행 주체 합류](#종료와-실행-주체-합류)
- [Manager option](#manager-option)
  - [리더와 감시 범위](#리더와-감시-범위)
  - [Tick과 관측](#tick과-관측)
  - [Blue/Green metadata](#bluegreen-metadata)
  - [RDS](#rds)
  - [상태·메트릭·로그](#상태메트릭로그)
  - [option은 기동 전에 검증한다](#option은-기동-전에-검증한다)
  - [option 표면의 경계](#option-표면의-경계)
- [권한을 두 신원으로 나눈다](#권한을-두-신원으로-나눈다)
  - [Operator 권한](#operator-권한)
  - [Agent 권한](#agent-권한)
  - [AWS 권한](#aws-권한)
- [상태 화면이 보여 주는 것](#상태-화면이-보여-주는-것)
- [CR status의 네 갈래를 운영에서 읽는 법](#cr-status의-네-갈래를-운영에서-읽는-법)
  - [traffic이 꺼진 그룹을 찾는 법](#traffic이-꺼진-그룹을-찾는-법)
- [로그는 사건을 남긴다](#로그는-사건을-남긴다)
- [메트릭은 운영 질문에 답한다](#메트릭은-운영-질문에-답한다)
- [운영자가 반드시 구분해야 하는 상태](#운영자가-반드시-구분해야-하는-상태)

`Manager`는 이 operator의 controller 프로세스다. 프로세스 시작과 리더 교체, 관측 실행 주체의 수명, Kubernetes 쓰기, 상태 화면과 telemetry의 운영 경계를 소유한다.

관리 대상은 `Manager`가 감시하도록 설정한 namespace와 CR 이름 범위 안에서 watch 조건을 통과한 `PgBouncerAurora`다. watch 조건은 CR 이름, 삭제 여부, 관리 대상 label처럼 informer가 전달한 CR을 실제 관리 대상으로 받아들일지를 가르는 조건이다. CR 안에 담당 `Manager` 이름을 적어 소유자를 정하지 않는다.

여러 `Manager` 복제본이 같은 대상을 볼 수 있으므로 Kubernetes Lease가 한 번에 하나만 외부 변경을 실행하게 한다. 외부 변경은 CR status와 workload·ConfigMap 쓰기, Pod 회수처럼 cluster 상태를 바꾸는 동작이다. 다른 복제본은 같은 informer cache를 준비한 대기자다. informer cache는 API 서버에서 LIST·watch한 Kubernetes 객체를 프로세스 안에서 읽기용으로 유지하는 저장소다.

```text
모든 Manager replica
    -> health/readiness와 informer cache

Lease를 얻은 leader
    -> 중앙 RDS worker · CR별 tick · Kubernetes 쓰기

Lease를 얻지 못한 follower
    -> cache 동기화 · 읽기 전용 상태 화면
```

# Manager가 시작되는 순서

시작 순서는 새 리더가 완성되지 않은 Kubernetes 상태를 근거로 외부 변경을 시작하지 않게 하는 준비 경계다. 모든 복제본이 읽기 입력과 HTTP 진단 표면을 먼저 준비한 뒤, Lease를 얻은 복제본만 쓰기 주체를 시작한다.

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

# 감시 범위와 관리 대상 선택

관리 대상은 `Manager`의 설정으로 고른다.

| 설정 | 의미 |
|---|---|
| `--watch-namespace` | 읽고 관리할 namespace 범위 |
| `--watch-names` | 관리할 CR 이름 집합. 비거나 `*`이면 범위 안의 전체 이름 |
| watch 조건 | CR의 이름, 삭제 여부, 관리 대상 label 등 조건 |
| `--leader-elect` | 같은 감시 범위의 복제본 중 하나만 외부 변경을 실행할지 |

`--watch-names`는 쉼표로 나눌 수 있고 여러 번 지정할 수 있다. 해석한 뒤 공백을 제거하고 중복을 없애 이름 순서로 정렬한다. 값 안의 빈 항목은 잘못된 설정으로 거부한다.

감시 범위가 겹치는 여러 Manager를 운영하려면 namespace와 이름 범위를 겹치지 않게 나눈다. CR에 별도 소유자 선언이나 CR마다 별도 Lease를 추가해 해결하지 않는다.

# Lease와 리더 교체

같은 감시 범위에서 실행되는 `Manager` 복제본은 하나의 Lease를 두고 경쟁한다. Lease는 외부 변경을 실행할 수 있는 리더를 고르는 장치다.

Lease 이름과 위치는 Manager Deployment의 운영 설정으로 정한다. Lease를 얻지 못한 follower는 다음을 하지 않는다.

```text
RDS 외부 조회 회차 시작
CR별 control tick 시작
CR status·Deployment·Service·ConfigMap 쓰기
Pod 회수
```

Follower도 informer cache와 읽기 전용 상태 화면을 유지할 수 있다.

## Lease를 잃었을 때

Lease 상실은 현재 복제본이 외부 변경 권한을 잃었다는 수명 사건이다. 이전 리더의 실행 주체를 끝까지 합류시키지 않으면 새 리더와 외부 요청이 겹칠 수 있으므로, 새 작업 수락을 닫고 `leader-work context`를 취소한 뒤 모든 실행 주체의 종료를 기다리고 프로세스 자체를 끝낸다.

```text
Lease 갱신 실패
    -> 새 CR 작업 수락 중단
    -> leader-work context 취소
    -> CR별 tick과 관측 worker에 취소 전달
    -> 취소 뒤 새 외부 변경과 timer 시작 금지
    -> 시작한 worker·actor를 모두 기다림
    -> Manager 오류로 종료
    -> 준비된 follower가 새 Lease를 얻음
    -> 실제 Kubernetes 상태를 다시 읽고 새 수명 시작
```

이미 API 서버로 보낸 요청이 취소 결과와 함께 반영됐는지는 알 수 없다. 이전 리더가 성공했다고 추측해 다음 효과를 시작하지 않는다. 새 리더가 CR status, 실제 workload, 그룹 ConfigMap의 Contract별 `Desired`와 Pod의 `(Contract, appliedGeneration)` `Ack`를 다시 읽어 남은 일을 계산한다. `Desired`와 `Ack`의 wire 의미는 [Agent 계약](agent-contract.md)을 따른다.

# 실행 주체 대장

실행 주체는 자기 수명과 입력, 출력, 종료 조건을 가진 독립 실행 단위다. 이 대장은 `Manager`가 직접 시작하고 끝내야 하는 실행 주체를 한곳에서 추적한다.

대장에 입력이나 종료 조건이 빠지면 중복 외부 호출과 늦은 cache 쓰기를 누가 멈춰야 하는지 알 수 없다. 그래서 새 goroutine, ticker, worker pool, watch loop를 추가하려면 먼저 아래 행을 완성해야 한다.

| 번호 | 실행 주체 | 범위 | 시작·주기·시간 경계 | 읽는 입력 | 쓰는 곳 | 종료 |
|---:|---|---|---|---|---|---|
| 1 | discovery worker | CR·lane | 회차 3초, 회차 제한 1.5초, 연결 수명 600초. Blue/Green에서는 성공한 SQL 뒤 DNS를 같은 회차 안에서 한 번 확인 | writer·reader cluster endpoint, 관측 연결 자격 | lane별 discovery cache | 계획 제거·CR 종료·leader-work context |
| 2 | monitor worker | CR·인스턴스·좌표 | 평상시 10초, 준비 1초, 전환 100ms. 회차 제한 1.5초, 연결 수명 600초 | 인스턴스 이름 또는 IP, 관측 연결 자격 | probe cache | 계획 제거·CR 종료·leader-work context |
| 3 | Blue/Green metadata worker | CR | 배포 없음 60초, 준비 1초, 전환 100ms. 회차 제한 1.5초, 연결 수명 600초 | source·target endpoint, metadata 함수, 관측 연결 자격 | metadata cache | 계획 제거·CR 종료·leader-work context |
| 4 | 중앙 RDS worker | 리더 전체 | 리더 시작 직후, 5분 주기, `RefreshRDS` 요청. SDK 호출마다 1.5초, 전체 호출률 초당 10회 | 관리 대상 CR 전체, RDS API | CR별 RDS cache | leader-work context |
| 5 | status snapshot refresher | process | cache sync 뒤 시작, `--status-refresh-interval` | informer cache의 CR·Agent Pod 목록 | 불변 last-known-good status snapshot | process-component context |
| 6 | control tick actor | CR 하나 | 자체 `NextTick`과 watch 알림 | CR, 관측 cache, CR별 pending approval edge로 조립한 `Snapshot` | CR status·workload·ConfigMap Contract key·관측 계획 | CR 삭제·관리 대상 제외·leader-work context |
| 7 | Agent 교체 시각 관리자 | 리더 전체 | cron의 다음 발생까지 잠든다. polling 주기 없음 | CR별 `spec.agent.upgradeWindow`, 내구 `agentApproval.id` | `{id, source, occurredAt}` 허가 edge | leader-work context |

다음 그림은 framework 표면과 수명·소유 경계 안에 대장의 일곱 주체를 배치해 replica, leader, CR 단위 종료 책임을 보여 준다.

```text
모든 Manager replica
└─ process/shutdown context
   ├─ shutdown coordinator와 Lease 갱신기
   ├─ process-component context
   │  ├─ informer cache
   │  ├─ HTTP 진단 표면
   │  └─ status snapshot refresher
   └─ Lease를 얻은 동안의 leader-work context
      ├─ 중앙 RDS worker
      ├─ Agent 교체 시각 관리자
      └─ CR별 runtime
         │  종료: CR 삭제 · 관리 대상 제외 · leader-work context
         ├─ control tick actor
         └─ observe.Coordinator
            ├─ discovery worker
            │  └─ DNS 확인: 별도 주체가 아니라 같은 discovery 회차 안의 단계
            ├─ monitor worker
            └─ Blue/Green metadata worker
```

표의 `읽는 입력`은 주체가 읽을 수 있는 경계를, `쓰는 곳`은 단일 writer가 되어야 하는 위치를 나타낸다. 관측 worker의 계획과 `Snapshot` 의미는 [관측·제어·실행 설계](observation-control-execution.md)를 따른다.

Informer cache는 모든 복제본에서 리더 선출 전에 framework가 시작하고 동기화하므로 이 대장이 추적하는 실행 주체가 아니다. operator 코드가 informer loop를 따로 얹으면 그 loop는 새 실행 주체이므로 대장에 들어와야 한다.

RDS 조회는 리전 일괄 조회와 호출률 제한을 공유해야 하므로 CR마다 worker를 만들지 않는다. 중앙 worker 하나가 결과만 CR별 cache 항목으로 나눈다.

DNS는 별도 실행 주체가 아니다. Blue/Green mode의 source·target discovery worker가 SQL에 성공한 경우에만 그 결과의 member hostname을 같은 회차에서 한 번 resolve하고, topology와 member IP 좌표를 한 discovery generation으로 게시한다. SQL 실패 시에는 DNS를 실행하지 않고 member IP 좌표도 갱신하지 않는다.

## 중앙 RDS worker

중앙 RDS worker는 리더 수명 하나에서 관리 대상 전체를 벌크 조회하고 완성된 결과를 CR별 RDS cache로 나누는 실행 주체다. 같은 리전 그림의 관측 시각이 CR마다 어긋나지 않게 하고 전역 호출률을 한곳에서 지키려면 worker도 하나여야 한다.

```text
리더 시작 ───────────────────────────────┐
5분 periodic timer ──────────────────────┤
Decision.RefreshRDS(After) 비동기 요청 ──┴─> 전역 직렬 회차 하나
                                               │
                                               ├─ cluster·instance·Blue/Green 페이지 조회
                                               ├─ SDK HTTP 호출마다 timeout·호출률 제한
                                               └─ 완성된 결과를 CR별 RDS cache에 교체
```

`RefreshRDS(After)`는 그 시각 뒤에 시작한 성공 회차가 필요하다는 하한 요청이다. runtime은 관련 cursor를 CR status에 커밋한 뒤 이 요청을 보내며, 결과를 기다리지 않는다. 이미 하한을 만족한 성공 결과가 있으면 새 회차를 만들지 않는다. 회차 중 들어온 요청은 그 회차가 끝난 뒤 필요한 후속 회차 최대 하나로 합친다.

회차가 실패해도 직전 성공 결과를 지우지 않는다. worker가 지수 backoff 뒤 다시 시도하며, control tick이 실패를 보고 100ms마다 재요청하는 경로는 만들지 않는다. 호출률 대기는 회차 안의 실제 SDK 호출 간격을, 실패 backoff는 다음 회차 시작을 늦춘다. 둘은 같은 상태가 아니다.

leader-work context가 취소되면 호출률 대기와 SDK 호출까지 취소하고 진행 중인 회차를 끝낸 뒤 합류한다. 새 리더는 이전 프로세스의 메모리 cache를 이어받았다고 가정하지 않고 시작 즉시 새 회차를 실행한다.

## Agent 교체 시각 관리자

Agent 교체 시각 관리자는 CR별 `spec.agent.upgradeWindow` cron을 파싱하고 다음 허가 시각까지 잠드는 벽시계 주체다. 분 단위 사건을 1초나 100ms마다 확인하면 아무 변화가 없는 동안 계속 깨어나므로 polling tick을 두지 않는다.

cron의 예정 시각을 event ID로 사용하고, 새 leader는 가장 최근 도래한 시각을 CR `status.collect.agentApproval.id`와 비교해 미처리 edge만 복원한다. 발생 시점에는 이미지를 고르지 않고 CR별 runtime에 `{id, source, occurredAt}`만 전달한다. runtime은 승인 또는 최종 거절 status commit이 성공할 때까지 edge를 latch한다. 이미지 선택과 교체 판단은 [Agent 교체 설계](agent-upgrade.md)가 정한다.

# CR별 tick의 직렬 실행

CR별 tick은 watch 알림이나 `Decision.NextTick` timer가 깨우는 한 번의 판단·실행 회차다. 두 입력이 겹쳐 같은 CR의 판단과 API 쓰기가 동시에 실행되면 같은 관측에서 서로 다른 효과를 시작할 수 있으므로 직렬 경계가 필요하다.

한 CR의 tick은 `runtime`의 실행 단위 하나가 소유한다. `runtime`과 `Decision`의 상세 경계는 [관측·제어·실행 설계](observation-control-execution.md)를 따른다.

```text
Kubernetes watch 알림 ─┐
                       ├─> CR별 실행 단위 하나 ─> tick 하나
Decision.NextTick 타이머 ─┘
```

한 tick의 실행 순서는 다음과 같다. 상세 타입과 실패 계약은 [관측·제어·실행 설계](observation-control-execution.md)가 정하고, 여기서는 실행 주체 사이의 순서만 고정한다.

```text
watch 또는 timer
  -> cache·CR·pending approval edge를 Snapshot으로 조립
  -> Decide(Snapshot, now) 한 번
  -> CR UID·resourceVersion 확인
     상태 내용이 바뀌면 CR status 먼저 커밋
  -> commit 성공 뒤 consume 지시가 있으면 approval edge latch 해제
  -> 일반 workload 수렴
  -> cutover면 현행 Contract key 추가·옛 key 보존 -> Agent image
  -> 일반 topology의 현행 `Desired` 게시
  -> 안전한 옛 key 정리와 허가된 Pod 회수
  -> Coordinator.Sync(ObservationPlan)
  -> 필요한 RefreshRDS 요청을 비동기로 제출
  -> Decision.NextTick 예약
```

CR UID·resourceVersion 확인이나 status 커밋이 실패하면 그 판단의 뒤쪽 외부 효과를 시작하지 않고 pending approval edge도 유지한다. 반면 status 커밋 뒤 게시가 실패해도 관측 계획은 동기화한다. 다음 판단에 필요한 관측까지 멈추면 게시 실패를 복구할 근거가 사라지기 때문이다.

controller-runtime의 작업 대기열은 같은 key의 알림을 합칠 수 있지만, 자체 timer는 그 대기열 밖에 있다. 따라서 둘이 같은 CR을 동시에 깨울 수 있다.

CR별 실행 단위는 다음을 보장한다.

- 한 CR에서 `runTick`이 동시에 두 번 실행되지 않는다.
- 알림이 몰리면 처리 대기 신호 하나로 합친다.
- 현재 tick 중 새 알림은 현재 tick 뒤의 추가 tick 하나로 남길 수 있다.
- 타이머와 watch가 동시에 준비되면 더 이른 예약 시각을 사용한다.
- 서로 다른 CR의 실행 단위는 병렬로 실행할 수 있다.

`Reconcile`은 key를 실행 단위에 전달하는 얇은 진입점이다. `Reconcile`에서 `Snapshot`, `Decision`, API write와 timer를 직접 만들지 않는다.

# 종료와 실행 주체 합류

종료와 합류는 새 외부 변경을 닫은 뒤 모든 실행 주체의 늦은 쓰기가 끝났음을 확인하고 Lease를 놓는 수명 경계다. 정상 종료에서는 Lease를 갱신하는 수명과 외부 효과를 실행하는 수명을 분리해야 합류 중 새 leader가 생기지 않는다.

`process/shutdown context`는 정상 종료의 합류 절차와 Lease 갱신기를 소유한다. 그 아래의 `leader-work context`는 외부 효과 actor를, `process-component context`는 status refresher·informer·controller·HTTP 서버를 소유한다. 정상 종료 요청은 process/shutdown context를 먼저 취소하지 않고 작업 수락을 닫은 뒤 두 하위 context만 취소한다.

```text
정상 종료 요청
    -> 새 leader 작업 수락 닫기
       (새 CR tick · timer · Agent 허가 · RefreshRDS 시작 금지)
    -> leader-work context와 process-component context 취소
       · 실행 주체 timer 중지
    -> Lease 갱신기는 process/shutdown context에서 계속 실행
    -> CR별 runtime 동기 합류
       -> 진행 중 control tick 종료
       -> Coordinator가 worker 계획 해제
       -> discovery · monitor · metadata Stop 반환과 연결 종료
    -> leader 전체 실행 주체 동기 합류
       -> 중앙 RDS worker · Agent 교체 시각 관리자
    -> process-component 실행 주체와 기반 구성요소 동기 합류
       -> status snapshot refresher
       -> informer · controller · HTTP 서버
    -> cache · metric 수명 정리
    -> 모든 합류 확인
    -> Lease 갱신기 중지 · Lease 의도적 해제
    -> process/shutdown context 종료
    -> 프로세스 종료
```

각 실행 주체의 Stop 또는 종료 대기는 자신이 연 연결과 timer를 닫고, 반환 뒤에는 Kubernetes 요청, cache·status snapshot·metric 쓰기를 시작하지 않는다는 완료 조건을 소유한다. Manager는 이 호출을 별도 goroutine으로 떼지 않고 동기적으로 기다린다. 취소 전에 이미 API 서버로 보낸 요청의 반영 여부는 성공이나 실패로 추측하지 않으며, 취소된 관측 결과도 cache에 기록하지 않는다.

아래 표는 정상 종료(SIGTERM)의 경계다. Lease 상실은 이 표를 따르지 않는다. 그 경로는 이 절 끝에서 정한다.

| 경계 | 완료로 인정하는 조건 | 아직 완료되지 않았을 때 |
|---|---|---|
| 새 작업 수락 닫기 | 새 CR tick·timer·허가 사건·RDS 갱신 요청이 leader-work actor를 시작하지 않음 | 종료를 진행 중으로 두고 정상 종료 완료로 보고하지 않음 |
| leader-work context·timer 취소 | 취소와 timer 중지 신호를 전달함. 이 신호만으로 actor 종료를 주장하지 않음 | 아래 합류를 계속 기다리고 Lease 갱신은 유지 |
| process-component context 취소 | status refresher·informer·controller·HTTP 서버에 종료 신호를 전달함 | 해당 구성요소 합류를 계속 기다리고 Lease 갱신은 유지 |
| CR별 runtime·관측 worker 합류 | 진행 중 tick이 반환되고 Coordinator의 각 worker Stop이 연결 종료와 늦은 cache 쓰기 금지를 보장함 | cache·metric을 정리하거나 Lease 갱신을 중지하지 않음 |
| leader 전체 실행 주체 합류 | 중앙 RDS worker와 Agent 교체 시각 관리자가 반환해 새 API 요청·cache 쓰기·허가 사건을 만들지 않음 | Lease 갱신을 중지하지 않음 |
| process-component 실행 주체·기반 구성요소 합류 | status snapshot refresher와 informer·controller·HTTP 서버의 종료 대기가 반환함 | snapshot·metric 수명을 정리하거나 Lease 갱신을 중지하지 않음 |
| cache·metric 수명 정리 | 앞선 writer가 모두 합류한 뒤 해당 수명의 항목을 제거함 | Lease 갱신을 중지하거나 정상 종료 완료로 보고하지 않음 |
| Lease 해제·프로세스 종료 | 모든 합류와 정리가 끝난 뒤 갱신기를 중지하고 Lease 해제를 시도함 | 해제 자체가 실패하면 actor를 다시 시작하지 않고 오류로 종료하며, 다음 replica는 Lease가 인계될 때까지 기다림 |

합류에는 경과 시간만으로 actor를 버리는 Manager 내부 timeout을 두지 않는다. 하나라도 합류하지 않았으면 정상 종료는 그 단계에서 계속 대기하고 Lease 갱신을 유지하며, cache 정리·갱신기 중지·의도적 Lease 해제·정상 종료를 실행하지 않는다. 운영 환경이 process를 강제로 끝내면 정상 합류가 완료된 것이 아니며, 다음 replica는 Lease 인계 뒤 CR status와 실제 Kubernetes 자원을 다시 읽어 시작한다.

Lease 상실 경로는 다르다. 이 경로에서는 합류를 기다리지 않고 프로세스를 즉시 오류로 끝낸다. 갱신기는 이미 권한을 잃었으므로 갱신하거나 Lease를 의도적으로 해제하지 않는다. Lease는 만료로 다음 replica에게 넘어간다.

즉시 끝내는 이유는 두 리더가 겹치는 시간을 최소화하는 것이다. Kubernetes의 leader election은 리더가 하나임을 보장하지 않는다(fencing이 없다). 권한을 잃은 뒤 합류를 기다리는 동안 새 리더는 이미 외부 변경을 시작하므로, 기다린 시간이 그대로 두 리더 창이 된다. Kubernetes 자체 controller도 같은 선택을 한다 — `kube-controller-manager`는 Lease 상실 콜백에서 로그 한 줄을 남기고 프로세스를 끝내고, `controller-runtime`은 그 순간 정상 종료 대기를 0으로 바꾼 뒤 오류를 올린다.

즉시 끝내도 늦게 도착한 쓰기가 새 리더의 결과를 덮지 않는다. Kubernetes 쓰기는 모두 CR UID와 `resourceVersion` 조건부이므로 옛 리더가 보낸 요청은 거부된다. PostgreSQL 연결은 프로세스와 함께 끊어진다. 관측 캐시는 프로세스 메모리이므로 남지 않는다.

Stop이 반환된 worker의 cache 항목만 제거한다. worker를 멈추기 전에 항목을 지우면 늦게 도착한 결과가 지운 항목을 되살릴 수 있다.

# Manager option

모든 CR에 공통인 실행 정책은 `Manager` option이다. CR마다 다른 topology와 연결 정책은 CR field다.

## 리더와 감시 범위

리더와 감시 범위 option은 어떤 CR을 읽고 같은 범위의 복제본 중 누가 외부 변경을 실행할지를 정한다. CR별 소유자 표면을 하나 더 만들면 Lease와 소유권이 갈릴 수 있으므로 이 세 option만 사용한다.

| option | 기본값 | 의미 |
|---|---:|---|
| `--watch-namespace` | 전체 namespace | 읽고 관리할 namespace 범위 |
| `--watch-names` | 전체 이름 | 관리할 CR 이름 집합. 빈 값이나 `*`는 범위 안 전체 |
| `--leader-elect` | `true` | 같은 감시 범위의 복제본 중 하나만 외부 변경을 실행할지 |

## Tick과 관측

시간 option은 서로 다른 세 질문에 답한다. 관측 주기는 다음 회차를 언제 시작할지, `--postgres-timeout`은 이미 시작한 회차를 언제 완료된 실패로 끝낼지, `--postgres-connect-interval`과 재연결 backoff는 연결을 언제 버리고 다시 시도할지를 정한다.

세 시간을 나누지 않으면 느린 회차 때문에 다음 시작이 늦어진 것과, deadline 안에 끝난 timeout과, 낡거나 끊긴 연결을 다시 여는 중인 상태를 구분할 수 없다. 반대로 option을 더 잘게 쪼개면 연결과 query 제한이 차례로 적용되어 한 회차의 최악 시간이 두 배가 된다.

```text
관측 완료 ── 관측 주기 ──> 다음 회차 시작
                              │
                              ├─ 연결이 필요하면 열기
                              └─ query와 성공한 SQL 뒤의 DNS 단계
                                  └─ 전체가 --postgres-timeout 하나 안에서 끝남

연결 생성 ── --postgres-connect-interval + 만료 jitter ──> 연결 교체
연결 실패 ── 즉시 첫 재시도 ──> 지수 backoff + jitter ──> 다시 연결
```

| option | 기본값 | 의미 |
|---|---:|---|
| `--reconcile-interval` | `1s` | 안정 상태 tick의 기본값 |
| `--reconcile-fast-interval` | `100ms` | failover·Blue/Green 창의 기본값 |
| `--discovery-interval` | `3s` | `aurora_replica_status()` 조회 회차를 시작하는 주기 |
| `--postgres-timeout` | `1.5s` | 연결과 query를 포함한 한 PostgreSQL 관측 회차 제한 |
| `--postgres-connect-interval` | `600s` | 관측 연결을 버리고 다시 만드는 수명과 재연결 backoff 상한 |
| `--monitor-interval` | `10s` | 평상시 monitor 회차를 시작하는 주기 |
| `--monitor-prepared-interval` | `1s` | Blue/Green 준비 mode monitor 회차를 시작하는 주기 |
| `--monitor-fast-interval` | `100ms` | 전환 중 monitor 회차를 시작하는 주기 |

관측 worker는 한 회차가 끝난 뒤 해당 관측 주기만큼 쉬고 다음 회차를 시작한다. 밀린 tick을 몰아서 실행하지 않으므로 timeout이 반복돼도 관측 주기가 재시도 빈도의 하한으로 남는다.

`--postgres-timeout`은 SQL discovery, monitor, Blue/Green metadata에 적용한다. Blue/Green discovery에서 SQL이 성공해 DNS를 확인하면 그 단계도 같은 회차 제한 안에 있고, 연결이 둘인 회차도 하나의 deadline 아래 동시에 질의한다. 정상 왕복은 같은 VPC에서 p50 21ms·p95 32ms였고, 도달할 수 없는 대상은 약 1.3초에 스스로 실패했다. 기본값 1.5초는 그 자연 실패를 자르지 않으면서 강등 중인 인스턴스가 회차를 계속 붙들지 못하게 한다.

별도 `--postgres-connect-timeout` option은 두지 않는다. `--postgres-timeout`을 driver의 connect에도 적용해 DNS lookup처럼 context 취소만으로 끊기 어려운 연결 경로까지 같은 회차 예산으로 막는다. RDS API, Kubernetes informer와 쓰기, control tick, Agent의 PgBouncer 명령에는 이 option을 적용하지 않는다.

`--postgres-connect-interval`은 연결이 성공한 뒤의 수명이다. 이미 열린 연결은 DNS가 새 IP를 가리키거나 Secret이 rotate돼도 옛 IP와 자격을 계속 쓸 수 있고, query가 성공하면 그 낡음을 실패로 알리지 않는다. 수명이 끝나면 jitter를 더한 시각에 연결을 버리고 즉시 새 연결과 관측을 시도한다.

재연결이 실패하면 첫 실패 뒤에는 즉시 한 번 더 시도하고, 이후에는 지수 backoff와 jitter를 적용한다. backoff 상한은 `--postgres-connect-interval`이며, 성공하면 실패 횟수와 backoff를 초기화한다. 이 대기는 다음 연결 시도를 늦출 뿐 이미 완료된 관측 결과나 관측 주기의 뜻을 바꾸지 않는다.

## Blue/Green metadata

Blue/Green metadata option은 배포 유무와 전환 상태를 PostgreSQL 함수로 확인하는 관측 회차를 설정한다. 일반 discovery가 Blue/Green switch를 직접 알려 주지 않으므로 전환 창에서는 이 관측만 더 빠르게 돌린다.

| option | 기본값 | 의미 |
|---|---:|---|
| `--bluegreen-metadata-func` | `pg_catalog.get_blue_green_fast_switchover_metadata` | 호출할 함수 이름 |
| `--bluegreen-metadata-func-interval` | `60s` | 배포가 없을 때 |
| `--bluegreen-metadata-func-prepared-interval` | `1s` | 배포가 있고 전환 전일 때 |
| `--bluegreen-metadata-func-fast-interval` | `100ms` | 전환 중일 때 |

함수 이름은 모든 CR에 공통인 프로세스 옵션이다. CR마다 다른 값으로 두지 않는다.

## RDS

RDS option은 리더 전체가 공유하는 중앙 worker의 API 회차와 호출률을 정한다. CR별 호출로 나누면 같은 리전의 페이지 조회가 중복되고 전역 호출률을 지킬 수 없으므로 한 회차로 묶는다.

| option | 기본값 | 의미 |
|---|---:|---|
| `--rds-api-region` | SDK 기본값 | 모든 RDS 호출의 리전 |
| `--rds-api-interval` | `5m` | 중앙 일괄 조회 주기 |
| `--rds-api-timeout` | `1.5s` | SDK HTTP 호출 하나의 제한. 전체 일괄 회차 제한이 아님 |
| `--rds-api-per-second` | `10` | 페이지 호출률 상한. 몰아 쏘지 않음 |

호출률 제한은 burst를 허용하지 않고 SDK HTTP 호출마다 적용한다. 상한에 걸리면 회차를 버리지 않고 기다린다. 실패 뒤 지수 backoff는 다음 회차의 시작을 늦추며, 호출 사이의 대기와는 별개다.

## 상태·메트릭·로그

이 option 묶음은 controller 작업 대기열과 운영 표면을 연다. CR별 tick 직렬화나 로그 field 의미를 바꾸는 값이 아니라, HTTP 주소·갱신 주기·출력 형식을 정하는 프로세스 배선이다.

| option | 기본값 | 의미 |
|---|---:|---|
| `--workers` | `4` | controller-runtime 작업 대기열 worker 수 |
| `--metrics-bind-address` | `:8080` | 메트릭 HTTP 주소. `0`이면 끔 |
| `--health-probe-bind-address` | `:8081` | health·readiness 주소 |
| `--status-refresh-interval` | `5s` | 상태 화면 갱신 주기 |
| `--log-format` | `plain` | `plain` 또는 `json` |
| `--log-development` | `false` | 진단 로그 활성화 |

`--workers`를 늘리는 것만으로 한 CR의 동시성을 해결하지 않는다. 작업 대기열 워커와 자체 tick 실행 단위의 직렬 경계는 서로 다르다.

메트릭에는 CR·member·Pod 이름이 label로 들어가므로 public Service나 Ingress를 만들지 않는다. HTTPS와 Kubernetes 인증·인가가 필요해지면 이 주소 option과 섞지 않고 별도 운영 표면으로 설계한다.

## option은 기동 전에 검증한다

기동 전 검증은 모든 CR에 공통인 프로세스 설정이 실행 가능한지를 확인하는 경계다. 잘못된 공통값으로 일부 CR만 관측하게 두면 같은 프로세스 안에서 안전 조건이 갈리므로 `Manager` 전체를 시작하지 않는다.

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

이 실패는 CR condition으로 알릴 문제가 아니다. `Manager`가 뜨기 전의 option에는 안전하게 상태를 쓸 관리 대상도 없으므로 기동 오류로 드러낸다.

시간 option은 양수이면 서로의 상대 순서를 검증하지 않는다. 예를 들어 fast와 normal이 같거나 fast가 더 커도 runtime 안전 경계는 깨지지 않으므로 기동 오류나 warning으로 바꾸지 않는다.


## option 표면의 경계

option은 운영자가 실제로 독립 조정할 수 있는 축만 노출한다. 같은 수명이나 Lease 규칙을 두 이름으로 제어하면 값의 조합마다 의미가 달라지고, 어느 값을 우선할지 새 계약이 필요해진다. 아래 블록은 그래서 노출하지 않는 option 여덟이고, 각각을 두지 않는 이유를 이어서 적는다.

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

`--base-interval`은 중앙 스케줄러가 시각이 된 CR을 큐에 넣던 주기지만, 각 CR의 control tick이 `Decision.NextTick`으로 다음 회차를 자체 예약하므로 조정할 대상이 없다.

CR별 owner claim과 그 갱신 주기는 감시 범위와 하나의 Lease가 이미 답하므로 만들지 않는다. `--leader-election-id`는 같은 감시 범위의 복제본이 공유해야 하는 Lease를 임의로 갈라 리더 둘을 만들 수 있으므로 노출하지 않고, Lease 이름과 위치는 Manager Deployment의 운영 설정으로 정한다.

`--max-workers`는 관측 동시성을 조이는 값이다. 관측 worker를 줄이면 `probe`가 큐에서 기다려 전환 감지가 늦어지고, 연결 계층에서는 감지 지연이 호출 부하보다 비싸다. 자원 상한은 이 option이 아니라 Pod 리소스 제한으로 건다. controller-runtime 작업 대기열 크기는 `--workers`가 이미 따로 노출한다.

`--rds-api-bluegreen-interval`과 `--rds-api-immediate-per-second`는 정기 조회와 앞당긴 조회가 같은 회차·같은 cache·같은 전역 호출률을 쓰므로 갱신 경로를 나눌 것이 없다.

`--writer-change-timeout`은 Aurora failover API가 목표 소요 시간을 입력받지 않으므로 사용자가 조정해 얻을 수 있는 제어가 없다. 실측한 구 writer 부재 8.8~13.7초를 내부 상수 `writerChangeTimeout` 30초가 전부 덮으므로 CR field도 Manager option도 아닌 내부 시나리오 상수로 둔다. 같은 30초 시나리오는 [reader/writer 전환 시나리오](reader-writer-scenarios.md)에, CR 표면에 두지 않는 이유는 [설정 표면](configuration.md)에 있다.

관측 연결 timeout도 `--postgres-timeout`에 포함되므로 별도 option을 추가하지 않는다.

# 권한을 두 신원으로 나눈다

Operator와 `Agent`는 서로 다른 ServiceAccount를 사용한다. Agent가 붙은 PgBouncer Pod 하나가 침해돼도 CR·workload·RDS를 바꿀 권한까지 얻지 않게 하는 최소 권한 경계다.

## Operator 권한

Operator 신원은 판단 입력을 읽고, spec이 정한 그룹마다 하나씩 있는 data plane과 그룹별 Contract key의 `Desired`를 게시·보존·정리하며, leader를 고르는 데 필요한 동작만 가진다. 코드가 아래에 없는 자원이나 동사를 요구한다면 권한 누락으로만 보지 말고 소유 경계가 바뀐 것인지 먼저 검토한다.

| 자원 | 필요한 동작 | 이유 |
|---|---|---|
| `pgbouncerauroras` | `get`, `list`, `watch` | 판단 입력 |
| `pgbouncerauroras/status` | `get`, `update`, `patch` | `transition`, `collect`, `report`, conditions |
| `pgbouncerauroras/finalizers` | `update` | 삭제 시 정리 |
| `deployments` | `get`, `list`, `watch`, `create`, `update`, `patch`, `delete` | spec이 정한 그룹마다 하나인 Deployment. spec에서 사라진 그룹의 Deployment 회수(D-91) |
| `services` | `get`, `list`, `watch`, `create`, `update`, `patch`, `delete` | 그룹 Service와, reader 그룹들의 Pod를 함께 고르는 대표 Service(`<cr>-reader`). spec에서 사라진 그룹의 Service 회수(D-91) |
| `configmaps` | `get`, `list`, `watch`, `create`, `update`, `patch`, `delete` | 그룹별 Contract key의 `Desired` 게시·보존·정리. spec에서 사라진 그룹의 ConfigMap 회수(D-91) |
| `poddisruptionbudgets` | `get`, `list`, `watch`, `create`, `update`, `patch`, `delete` | 그룹마다 하나인 PDB 보호. spec에서 지웠거나 그룹이 사라진 PDB 회수 |
| `replicasets` | `get`, `list`, `watch` | Manager Deployment의 최신 revision 확인(Agent 목표 image 근거) |
| `pods` | `get`, `list`, `watch`, `patch`, `delete` | Ack·Ready 관측, traffic 게이트(그룹을 Service 라우팅에서 빼는 Pod label)를 위한 살아 있는 Pod label patch(D-92), 응답 없는 Pod 회수 |
| `secrets` | `get`, `list`, `watch` | 관측 연결 자격과 교체 감지 |
| `events` | `create`, `patch` | 거부·전환 사건 보고 |
| `leases` | `get`, `list`, `watch`, `create`, `update` | 리더 선출 |

Operator는 CR이 가리킨 Secret을 API로 읽어 PostgreSQL 관측 연결을 여는 데만 사용한다. Secret 값을 ConfigMap·CR status·로그로 다시 쓰지 않는다. `list`와 `watch`는 rotation을 알아 `--postgres-connect-interval` 만료 전에도 기존 연결을 버리고 새 자격으로 열기 위해 필요하다.

`--watch-namespace`가 없으면 cluster 범위의 CR과 관리 대상을 보므로 ClusterRole과 ClusterRoleBinding을 사용한다. namespace를 제한하면 그 namespace의 인스턴스 자원은 Role과 RoleBinding으로 좁힌다. 부하를 줄이려고 권한 범위를 넓히지 않고 감시 범위를 나눈다.

직접 삭제하는 객체는 세 경로뿐이고, 셋 다 지우기 전에 `ownerReferences`의 CR UID를 확인한다. 첫째는 spec에서 사라진 그룹의 Service·PDB·Deployment·ConfigMap이다(D-91). 그룹 집합은 spec만이 정하므로 **관측 결과로는 아무것도 지우지 않는다** — 관측이 흔들리는 tick에 Deployment가 사라지는 일이 없고, 멤버가 전부 사라진 그룹도 spec에 남아 있으면 트래픽만 끊는다. 둘째는 사용자가 `podDisruptionBudget`을 spec에서 지웠을 때의 그 그룹 PDB다. 선언이 사라진 보호 객체를 garbage collector가 CR 수명 끝까지 남겨 두면 Pod 회수가 막힌다. 셋째는 `podReclaimTimeout`에 따른 Pod 회수 하나다.

CR 삭제 때의 일반 정리는 Deployment·Service·ConfigMap을 직접 지우는 대신 CR의 ownerReference를 따르는 Kubernetes garbage collector가 수행한다. Contract cutover가 끝난 뒤 그룹 ConfigMap의 옛 data key를 제거하는 patch는 객체 삭제가 아니다.

## Agent 권한

Agent 신원은 자기 그룹 ConfigMap에서 자기 바이너리 Contract의 `Desired` key를 읽고 적용 결과를 자기 Pod annotation에 쓰는 data plane 신원이다. 다른 Contract key를 fallback으로 읽거나 판단·workload 변경에 참여하지 않으므로 아래 두 자원 밖의 권한을 갖지 않는다.

```text
pods       get · patch
configmaps get · watch   자기 그룹 ConfigMap
```

Agent는 자기 Pod annotation을 patch하고 자기 그룹 ConfigMap을 읽는다. CR, Deployment, Service, PDB, 다른 Pod와 RDS를 만질 권한이 없다.

Secret은 API 권한을 주지 않는다. Pod에 mount된 파일을 읽는다.

Kubernetes RBAC는 namespace 안에서 “자기 Pod 하나만 patch”를 직접 표현하지 못한다. 따라서 Agent ServiceAccount에는 Pod `get`·`patch` 밖의 쓰기 권한을 추가하지 않고, `get`은 기존 annotation 중 Agent 소유 key만 바꾸기 위해 사용한다.

## AWS 권한

AWS 권한은 Aurora의 cluster·instance·Blue/Green 배포를 관측하는 읽기 셋이다. Operator는 switchover를 시작하거나 RDS 자원을 생성·변경·삭제하지 않는다.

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

`Resource: "*"`는 세 `Describe` API가 resource 단위 권한 제한을 받지 않기 때문에 필요하다. 동작은 위 세 가지로 닫아 두며 `rds:*`를 허용하지 않는다.

자격증명은 IRSA로 Pod의 ServiceAccount와 AWS role을 연결한다. 장기 액세스 키를 Kubernetes Secret에 넣으면 회전이 사람의 일이 되고 비밀을 다시 운반하게 되므로 사용하지 않는다.

# 상태 화면이 보여 주는 것

상태 화면은 CR이 이미 가진 판단 결과와 Agent가 남긴 원문을 운영자에게 보여 주는 읽기 전용 snapshot이다. topology와 건강을 다시 계산하면 `control`과 다른 두 번째 판단 경로가 생기고, 둘이 어긋났을 때 어느 쪽이 맞는지 판정할 수 없다.

모든 replica가 상태 화면을 제공한다. leader만 제공하면 follower로 들어온 운영 요청이 빈 화면을 받아 정상 대기자를 장애로 오해할 수 있다.

화면은 `--status-refresh-interval`마다 informer cache에서 CR 목록과 Agent Pod 목록을 각각 한 번 읽어 불변 snapshot을 완성한다. Pod에서는 다음 두 annotation의 원문만 꺼낸다.

```text
CR metadata와 status
Agent가 Pod annotation에 남긴 state·stats 원문
```

화면은 Pod의 Ack·Ready·이미지나 Deployment를 해석하지 않고, Aurora와 observation cache도 읽지 않는다. `state`와 `stats`는 표시할 때만 해석하며 그룹별 게시·traffic과 건강 상태를 다시 판정하지 않는다. CR status의 그룹별 `report`도 이미 있는 값을 그대로 옮길 뿐 새로 계산하지 않는다.

# CR status의 네 갈래를 운영에서 읽는 법

CR status 네 갈래의 schema와 field 의미는 [configuration.md의 status 경계](configuration.md#status와-공개-입력의-경계)가 소유한다. 운영 표면은 그 구조를 다시 정의하지 않고 판단 입력과 표시를 다음처럼 구분해 읽는다.

- `control`은 `transition`과 `collect`만 다음 Snapshot의 판단 입력으로 받는다.
- 두 값은 Manager 재시작 뒤에도 CR status에 남아 같은 전환 신원·단계·승인 기록을 이어 가는 내구 상태다.
- `report`와 `conditions`는 운영자가 현재 결과와 이유를 읽는 표시이며, 비거나 잠시 낡아도 topology 판단에 다시 사용하지 않는다. `report.groups`는 그룹 하나가 한 항목이고 key가 그룹 이름(`writer`·`reader`·`reader-<키>`)이다. field 이름과 형식은 [configuration.md의 status 경계](configuration.md#status와-공개-입력의-경계)가 소유한다.
- transition이 없으면 이 CR에서 topology 전환이 아직 시작되지 않았다. `EndedAt`이 있으면 진행 중이 아니라 마지막 종착 기록이다.

## traffic이 꺼진 그룹을 찾는 법

traffic 게이트는 어느 그룹의 게시 목록에 지금 연결할 수 있는 host가 하나도 없을 때 그 그룹을 Service 라우팅에서 빼는 장치다. 게이트 값을 세려고 객체를 뒤지지 않고 CR status의 그룹별 `report`를 읽는다.

```text
report.groups["reader-analytics"]
    role = reader · name = analytics · zone = ap-northeast-2a
    hosts = [...이 그룹이 게시한 host...]
    traffic = false · trafficReason = 게시 목록에 도달 가능한 host가 없다
    deployment = <cr>-reader-analytics · service = <cr>-reader-analytics
```

key는 그룹 이름(`writer`·`reader`·`reader-<키>`)이고, `traffic`은 그 그룹이 지금 엔드포인트를 내주는지, `trafficReason`은 그 값의 사유다. 꺼진 그룹은 대표 Service와 자기 그룹 Service 어느 쪽으로 붙어도 엔드포인트가 0이다(D-94).

사유는 두 갈래뿐이고 `trafficReason` 값이 어느 쪽인지 말해 준다. `hosts` 중에 `Known`이고 `Reachable`인 host가 하나도 없어서 끈 경우와, **모든 reader 그룹이 꺼질 판정이라 아무도 끄지 않은** 경우다(D-93). 뒤엣것은 게이트가 아니라 reader 경로 전체를 끄는 일이 되므로 켜 두었고, 그 사실을 사유에 적는다. 그래서 어느 순간에도 reader 그룹 전부가 꺼진 상태는 나오지 않는다 — CR을 처음 만든 직후에도 같은 규칙 덕에 전부 켜져 있다.

writer 그룹은 게이트 대상이 아니다. host가 하나뿐이라 빼도 갈 곳이 없고, 연결 거부가 엔드포인트 없음으로 바뀌어 원인만 가려지기 때문이다.

게이트는 Pod label로만 표현되므로 Pod를 지우거나 다시 만들지 않는다(D-92). label이 바뀌는 것은 살아 있는 Pod뿐이고 Pod의 생성 시각과 Deployment revision은 그대로다. 다만 직접 patch한 label의 수명은 아직 미확인이고 live 하네스에서 실측할 항목이다 — 유보의 정본은 [Service와 Deployment는 topology에 반응하지 않는다](execution-rendering.md#service와-deployment는-topology에-반응하지-않는다)에 있다. 그래서 그룹 하나가 조용히 빠진 것을 보면 Pod 재교체가 아니라 그 그룹의 health와 게이트를 먼저 본다.

이 절은 지금 어느 그룹이 꺼져 있는지를 status로 답한다. 언제 어느 그룹이 왜 꺼졌는지는 [로그](#로그는-사건을-남긴다)의 `group`·판정 값·사유 한 줄과 [메트릭](#메트릭은-운영-질문에-답한다)의 `group` label이 답한다.


# 로그는 사건을 남긴다

운영 로그는 `Manager`와 `Agent`가 일어난 사건을 같은 어휘로 남기는 운영 계약이다. dashboard·alert·query가 field와 값에 의존하므로 내부 함수나 파일 이름이 바뀌어도 이 어휘를 함께 바꾸지 않는다. 각 프로세스는 자기 출력기와 초기화를 소유하되 `plain`과 `json`에서 같은 의미를 낸다.

한 사건은 소유 subsystem인 `component`, 공통 검색 좌표인 context field, 사건별 추가 값인 `data`로 나눈다. 자유로운 `data` key가 같은 이름의 공통 field를 덮을 수 없게 분리한다.

| 층 | field 또는 값 | 의미 |
|---|---|---|
| 기록 | `ts`, `level`, `component`, `msg`, `error` | 기록 시각, 중요도, 사건 소유자, 메시지와 오류 |
| context | `cr`, `uid`, `group`, `role`, `member`, `target` | 대상 CR과 그룹·역할·구성원 좌표 |
| context | `transition`, `phase`, `step`, `outcome`, `exit` | 전환 위치와 사건 결과 좌표 |
| context | `contract` | `Desired` 게시와 `Ack`의 Contract 좌표 |
| context | `generation` | 사건 원본의 세대 값. 서로 다른 세대 축을 하나의 공통 세대로 해석하지 않음 |
| data | 사건별 key | 공통 검색 좌표가 아닌 추가 값 |

`group`과 `role`은 context에 함께 싣는다(D-100). `group` 값은 `g.String()`(`writer`·`reader`·`reader-<키>`)이고 `role`은 `writer`·`reader`다. reader 그룹이 여럿이면 `role` 하나로는 어느 그룹의 Ack가 늦었는지, 어느 그룹의 게시가 실패했는지 구분할 수 없다. traffic 게이트도 그룹마다 켜지고 꺼지므로 관측이 그룹을 모르면 원인을 찾을 수 없다. `role`을 함께 남기는 이유는 writer와 reader를 합쳐 보는 집계를 그대로 유지하고, 그룹 문자열에서 역할을 다시 뜯지 않기 위해서다. 그룹 값의 가짓수는 그룹 상한이 정하므로 CR당 최대 여섯이고, cardinality 위험이 없다(D-99). 이전 초안의 `role` 단독 표기는 이 결정으로 `group`과 `role`을 함께 싣는 것으로 바뀐다.

게이트 판정이 바뀐 그룹은 `group`·`role`·판정 값·사유를 한 줄에 함께 남긴다. 사유는 status의 `trafficReason`과 같은 값이어야 한다 — 사유를 로그에서만 따로 만들면 같은 판정을 두 곳에서 서술하게 되고, 둘이 갈렸을 때 어느 쪽이 맞는지 정할 규칙이 없다. 운영자가 가장 먼저 묻는 질문이 “어느 그룹이 왜 꺼졌나”이므로 그 답이 로그 한 줄에서 나와야 한다. 읽는 법은 [traffic이 꺼진 그룹을 찾는 법](#traffic이-꺼진-그룹을-찾는-법)에 있다.

로그 schema의 `generation` field는 새 공통 세대를 정의하지 않는다. 사건의 `component`와 `msg`가 어떤 축인지 정하며, 문서·dashboard·query에서는 [discovery generation](observation-control-execution.md#bluegreen-discovery는-성공-회차를-원자적인-generation으로-게시한다), [Desired 게시와 Receipt 수렴](execution-rendering.md#그룹별-desired는-게시-목표와-세대를-함께-보존한다), [Agent Ack](agent-contract.md#ack는-적용-세대의-영수증이다), [Kubernetes 관측](observation-control-execution.md#kubernetes-관측은-실제-게시와-적용을-확인한다)의 `desiredGeneration`·`appliedGeneration`·`observedGeneration`·`convergedGeneration`을 정확한 이름으로 구분한다.

`component`는 사건을 만든 subsystem이다.

```text
판단    evidence · writer · reader · bluegreen · upgrade
관측    discovery · monitor · bg_metadata · rds · kube
실행    reconcile · apply · agent
표시    web
```

discovery 사건에는 DNS 수행 여부만 `data.dns = checked | skipped`로 남긴다. `checked`는 Blue/Green의 성공한 SQL 결과에서 member hostname을 확인했음을, `skipped`는 평상시이거나 SQL이 실패해 DNS를 실행하지 않았음을 뜻한다.

`data.phase = sql | dns`는 사용하지 않는다. DNS를 별도 phase로 부르지 않기로 했으므로 로그 어휘가 그 폐기한 실행 모델을 되살리면 안 된다. 다만 공통 context의 `phase`는 topology 전환 단계를 나타내므로 그대로 사용한다.

`level`은 즉시 조치가 필요한 `error`, 상태가 바뀐 `info`, `--log-development`에서만 내는 판단 근거 `debug`로 닫는다. `outcome`은 `ok`, `error`, `timeout`, `conflict`, `refused`, `throttled` 중 하나다. 자유로운 오류 문장을 `outcome`처럼 사용하지 않는다.

`plain`과 `json`은 같은 field와 의미를 다른 모양으로 표현한다. 출력기는 실제 기록 시각을 UTC RFC3339 millisecond의 `ts`로 찍고, 관측 시각은 `data.observed_at`에 따로 둔다. 두 시각을 합치면 scheduling이나 queueing 지연을 관측 지연으로 볼 수 없다.

context field는 정해진 순서로, `data` key는 이름순으로 출력한다. 메시지·오류·data 문자열의 줄바꿈은 `\n`으로 escape하여 사건 하나가 물리적 로그 한 줄을 넘지 않게 한다.

정상 관측과 `source` lane은 반복해 노출하지 않는다. Blue/Green target을 실제로 관측한 사건에만 `target=true`를 붙인다.

안정된 사건 이름을 쓰는 대상은 writer·reader topology 변화, 관측 실패와 timeout, 근거 부족에 따른 변경 차단, 상태 충돌, Agent 허가 승인·거절, Contract key 게시·정리, 전환 시작·종료, Agent Ack 지연과 Pod 회수다.

아무 변화가 없는 tick은 summary 로그를 남기지 않는다. 상태가 바뀐 tick은 판단 결과를 summary 한 줄에 담고, 함수가 끝났다는 로그를 단계마다 추가하지 않는다. 100ms 정상 관측은 `info`로 반복하지 않고 실제 상태 전이와 운영자가 조치할 오류만 높은 level로 올린다.

# 메트릭은 운영 질문에 답한다

메트릭 이름, 종류와 label은 운영 질문을 안정된 query로 답하게 하는 계약이다. dashboard와 alert가 이 조합에 의존하므로 내부 패키지나 함수가 바뀌어도 함께 바꾸지 않는다.

메트릭 등록소는 `Manager`가 주입한다. 패키지 전역 등록소를 공유하면 서로 다른 실행 단위와 검증 환경의 시계열이 섞이고 중복 등록의 원인을 숨기게 된다.

`histogram`은 반복되는 시간 표본의 분포를, `gauge`는 현재 값이나 age를, `counter`는 실제로 일어난 외부 동작의 누적 횟수를 나타낸다.

| 이름 | 종류 | label | 답하는 질문 |
|---|---|---|---|
| `pgba_tick_duration_seconds` | histogram | `cr` | 틱 실행 자체가 오래 걸리는가 |
| `pgba_tick_schedule_lag_seconds` | histogram | `cr` | 예약보다 틱이 늦게 시작하는가 |
| `pgba_observation_age_seconds` | gauge | `cr`, `component` | 단일 관측이 계속 갱신되는가 |
| `pgba_member_observation_age_seconds` | gauge | `cr`, `component`, `member` | 구성원 관측이 갱신되는가 |
| `pgba_target_observation_age_seconds` | gauge | `cr`, `component` | Blue/Green 대상 관측이 갱신되는가 |
| `pgba_target_member_observation_age_seconds` | gauge | `cr`, `component`, `member` | 대상 구성원 관측이 갱신되는가 |
| `pgba_observer_count` | gauge | `cr`, `kind`, `state` | 계획한 관측 주체와 실행 중 주체가 같은가 |
| `pgba_publish_total` | counter | `cr`, `group`, `role`, `outcome` | 어느 그룹의 실제 ConfigMap 게시가 실패하는가 |
| `pgba_transition_total` | counter | `cr`, `transition`, `exit` | 전환이 어떤 경로로 끝나는가 |
| `pgba_rds_call_total` | counter | `outcome` | RDS 호출이 실패·timeout·제한되는가 |
| `pgba_agent_ack_lag_seconds` | gauge | `cr`, `group`, `role`, `pod` | 어느 그룹의 어떤 Pod가 Ack를 늦게 내는가 |

`group`과 `role`을 함께 싣는 metric은 그룹 축이 있는 둘뿐이다(D-100). `pgba_publish_total`은 `cr`·`group`·`role`·`outcome`, `pgba_agent_ack_lag_seconds`는 `cr`·`group`·`role`·`pod`다. reader 그룹이 여럿이면 `role` 하나로는 어느 그룹의 게시가 실패했는지, 어느 그룹의 Ack가 늦는지 구분할 수 없고, traffic 게이트의 판정도 그룹마다 갈리므로 관측이 그룹을 알아야 원인을 찾을 수 있다. `role`은 writer와 reader를 합쳐 보는 집계를 위해 남기며, 그룹 문자열에서 역할을 다시 뜯지 않는다. 시계열 수는 그룹 상한이 정하므로 CR당 최대 여섯이고, cardinality 위험이 없다(D-99). 반대로 관측 age 계열과 `pgba_observer_count`에는 `group`을 넣지 않는다 — 관측은 그룹이 아니라 lane과 좌표에 매이고, 같은 관측 결과를 여러 그룹이 함께 읽는다. `pgba_transition_total`과 `pgba_rds_call_total`도 CR과 호출 단위라 그룹 축이 없다. 그룹별 traffic 값과 그 사유는 status의 `report.groups`가 답하고([traffic이 꺼진 그룹을 찾는 법](#traffic이-꺼진-그룹을-찾는-법)), 로그의 `group` field와 이 label은 그 그룹에서 언제 무엇이 실패했는지를 답한다.

관측 age는 마지막으로 완료된 결과의 `ObservedAt`부터 잰다. 성공뿐 아니라 timeout과 연결 실패도 완료된 관측 결과이므로 worker가 계속 결과를 내면 age가 갱신된다. `StartedAt`만 있고 결과가 오지 않는 worker stall은 age를 갱신하지 않는다. 완료된 실패와 결과 없음의 상세 경계는 [관측·제어·실행 설계](observation-control-execution.md)를 따른다.

관측 age metric의 `component` 어휘도 닫혀 있다.

```text
pgba_observation_age_seconds               discovery · bg_metadata · rds · kube
pgba_member_observation_age_seconds        monitor
pgba_target_observation_age_seconds        discovery
pgba_target_member_observation_age_seconds monitor
```

DNS는 성공한 discovery 회차 안의 단계이므로 독립 age나 observer kind를 만들지 않는다.

정상 `source` 관측은 기본 metric family에 두고, 실제 Blue/Green target이 있을 때만 target family를 만든다. 기본 경로마다 `source`나 `target=false` label을 반복해 시계열을 늘리지 않는다.

`pgba_observer_count`는 `discovery`, `monitor`, `bg_metadata` 주체의 계획값 `desired`와 실제값 `running`을 같은 좌표에서 보여 준다. DNS는 discovery 회차의 단계이므로 별도 kind로 세지 않고, 중앙 RDS worker와 control tick도 CR별 관측 주체 수에 넣지 않는다.

실제 외부 동작만 counter로 센다. `Decision.Publish`가 있어도 현행 Contract key 내용이 같아 쓰기를 생략하면 `pgba_publish_total`을 올리지 않는다. clean cutover의 새 `Desired` key 추가는 게시 한 건이며 옛 key 정리는 게시가 아니다. RDS는 논리 회차가 아니라 pagination을 포함한 실제 HTTP 왕복마다 `pgba_rds_call_total` 한 건으로 센다.

틱 실행 시간과 예약 지연은 따로 잰다.

```text
tick duration = tick 종료 시각 - tick 시작 시각
schedule lag  = 실제 시작 시각 - 예약 시작 시각
```

둘을 합치면 실행이 느린 것과 실행 주체가 제때 CPU를 얻지 못한 것을 구분할 수 없다. 두 값은 반복 표본이므로 histogram으로 남긴다.

Agent Ack 지연은 그룹마다 현행 `Desired`의 `(Contract, desiredGeneration)` 목표를 기준으로 다음 두 시각 중 늦은 시각부터 잰다.

```text
현재 시각 - max(Pod 생성 시각, 그 그룹의 현행 Contract key 게시 시각)
```

Pod `Ack`의 `(Contract, appliedGeneration)`이 현행 `Desired`의 `(Contract, desiredGeneration)`과 일치하면 0으로 기록한다. 현행 key 게시 시각이나 Kubernetes 관측이 없으면 임의의 0으로 채우지 않고 시계열을 만들지 않는다.

CR·구성원·Pod가 사라지면 관련 시계열도 삭제한다. 같은 namespace와 이름의 CR이라도 UID가 바뀌면 이전 수명의 시계열을 지워 새 CR이 옛 counter와 age를 이어받지 않게 한다.

# 운영자가 반드시 구분해야 하는 상태

운영 상태는 프로세스 생존, cache 준비, Desired 적용, workload 준비, 전환 수명을 각각 나타낸다. 서로 다른 실패와 진행 상태를 하나의 “준비 안 됨”으로 합치면 어떤 주체를 확인하고 조치해야 하는지 알 수 없다.

```text
/healthz 실패
    Manager process 또는 반복이 살아 있지 않음

/readyz 실패
    process는 살아 있지만 informer cache 첫 동기화 전

Agent Ack 없음 또는 `(Contract, appliedGeneration)` 불일치
    Agent가 현행 `Desired`의 Contract를 Ack하고 그 `desiredGeneration`과 같은 `appliedGeneration`을 아직 보고하지 않음

Deployment Ready
    Pod가 준비됐다는 뜻이지 Desired 적용 완료는 아님

status.transition 없음
    이 CR에서 topology 전환이 아직 시작되지 않음

status.transition.EndedAt 존재
    전환이 끝났고 마지막 종착 기록이 남아 있음
```

이 구분을 합치지 않아야 운영자가 “오퍼레이터가 죽었다”, “아직 관측하지 못했다”, “게시했지만 Agent가 못 따라왔다”, “전환이 끝났다”를 서로 바꾸어 해석하지 않는다.
