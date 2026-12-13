# 관측에서 판단과 실행까지

장르: 설계 · 수명: 관측·판단·실행 경계가 바뀔 때

## 목차

- [실행 주체와 가속 모드를 먼저 본다](#실행-주체와-가속-모드를-먼저-본다)
  - [수명과 소유권](#수명과-소유권)
  - [주체별 평상시·준비·전환 주기](#주체별-평상시준비전환-주기)
- [어떤 정보를 관측하는가](#어떤-정보를-관측하는가)
  - [`SQL discovery`는 Aurora 구성원을 찾는다](#sql-discovery는-aurora-구성원을-찾는다)
  - [`monitor`는 인스턴스 주소를 직접 확인한다](#monitor는-인스턴스-주소를-직접-확인한다)
  - [Blue/Green 메타데이터 함수는 빠른 전환 상태를 알려 준다](#bluegreen-메타데이터-함수는-빠른-전환-상태를-알려-준다)
  - [Blue/Green discovery는 성공 회차를 원자적인 generation으로 게시한다](#bluegreen-discovery는-성공-회차를-원자적인-generation으로-게시한다)
  - [RDS 워커는 하나의 중앙 조회 경로를 운영한다](#rds-워커는-하나의-중앙-조회-경로를-운영한다)
  - [Kubernetes 관측은 실제 게시와 적용을 확인한다](#kubernetes-관측은-실제-게시와-적용을-확인한다)
  - [Agent 교체 벽시계 scheduler는 다음 허가 사건까지 잠든다](#agent-교체-벽시계-scheduler는-다음-허가-사건까지-잠든다)
- [관측 결과를 어디에 저장하는가](#관측-결과를-어디에-저장하는가)
  - [캐시 항목에는 쓰는 주체가 하나다](#캐시-항목에는-쓰는-주체가-하나다)
  - [항목은 완성된 값으로 통째로 바꾼다](#항목은-완성된-값으로-통째로-바꾼다)
  - [자주 바뀌는 항목은 캐시 목록의 잠금 없이 교체한다](#자주-바뀌는-항목은-캐시-목록의-잠금-없이-교체한다)
  - [연속 조건은 캐시에 누적하고 적용 주체를 나눈다](#연속-조건은-캐시에-누적하고-적용-주체를-나눈다)
  - [워커를 멈출 때 캐시 항목도 함께 지운다](#워커를-멈출-때-캐시-항목도-함께-지운다)
- [워커는 연결·소스·슬롯을 분리한다](#워커는-연결소스슬롯을-분리한다)
  - [PostgreSQL 연결은 워커가 직접 소유하고 유지한다](#postgresql-연결은-워커가-직접-소유하고-유지한다)
  - [한 관측 회차의 시간 제한은 하나다](#한-관측-회차의-시간-제한은-하나다)
  - [`Stop`은 늦은 결과와 연결이 모두 끝난 뒤 반환한다](#stop은-늦은-결과와-연결이-모두-끝난-뒤-반환한다)
- [`ObservationPlan`과 discovery 결과가 워커 집합을 정한다](#observationplan과-discovery-결과가-워커-집합을-정한다)
  - [`observe.Coordinator`는 계획을 worker 집합으로 투영한다](#observecoordinator는-계획을-worker-집합으로-투영한다)
- [캐시와 CR 상태에는 서로 다른 값을 둔다](#캐시와-cr-상태에는-서로-다른-값을-둔다)
  - [메모리 캐시에만 두는 값](#메모리-캐시에만-두는-값)
  - [방금 관측한 값과 CR에서 되살린 값을 구분한다](#방금-관측한-값과-cr에서-되살린-값을-구분한다)
  - [관측 결과의 원본과 판단 사용처를 나눈다](#관측-결과의-원본과-판단-사용처를-나눈다)
  - [CR `status.transition`에 두는 값](#cr-statustransition에-두는-값)
  - [CR `status.collect`에 두는 값](#cr-statuscollect에-두는-값)
  - [CR `status.report`와 `conditions`는 표시만 한다](#cr-statusreport와-conditions는-표시만-한다)
  - [실제 게시와 실제 적용은 각각 원래 자원에서 읽는다](#실제-게시와-실제-적용은-각각-원래-자원에서-읽는다)
- [틱이 시작되면 `Snapshot`을 조립한다](#틱이-시작되면-snapshot을-조립한다)
  - [RDS 결과는 현재 등록과 맞을 때만 넣는다](#rds-결과는-현재-등록과-맞을-때만-넣는다)
- [Evidence는 `control`에서 결정 근거를 만든다](#evidence는-control에서-결정-근거를-만든다)
  - [Evidence가 만들어지는 순서](#evidence가-만들어지는-순서)
  - [관측 결과를 공통 의미로 읽는 법](#관측-결과를-공통-의미로-읽는-법)
  - [소스별로 사실을 정제하는 규칙](#소스별로-사실을-정제하는-규칙)
  - [변화는 현재 값과 비교 가능한 기준에서 만든다](#변화는-현재-값과-비교-가능한-기준에서-만든다)
  - [RDS가 없을 때와 있을 때](#rds가-없을-때와-있을-때)
  - [Evidence가 시나리오에 넘기는 결과](#evidence가-시나리오에-넘기는-결과)
  - [현재 `writer`는 `SQL discovery`가 정한다](#현재-writer는-sql-discovery가-정한다)
  - [관측 실패와 대상 부재를 구분한다](#관측-실패와-대상-부재를-구분한다)
  - [요청한 RDS 결과인지 시작 시각으로 확인한다](#요청한-rds-결과인지-시작-시각으로-확인한다)
  - [같은 인스턴스의 여러 좌표를 한 번만 합친다](#같은-인스턴스의-여러-좌표를-한-번만-합친다)
  - [관측 결과를 인정하는 시간은 관측 종류마다 다르다](#관측-결과를-인정하는-시간은-관측-종류마다-다르다)
  - [근거가 부족하다는 상태를 구체적으로 가른다](#근거가-부족하다는-상태를-구체적으로-가른다)
  - [게시할 좌표는 그 게시를 만드는 틱에서 고른다](#게시할-좌표는-그-게시를-만드는-틱에서-고른다)
  - [reader 목록의 순서는 결정적으로 유지한다](#reader-목록의-순서는-결정적으로-유지한다)
- [세 가지 게이트가 목록·관측 수명·외부 변경을 제한한다](#세-가지-게이트가-목록관측-수명외부-변경을-제한한다)
  - [상태 확인 게이트는 데이터베이스 주소 목록을 바꾼다](#상태-확인-게이트는-데이터베이스-주소-목록을-바꾼다)
  - [부재 게이트는 `probe` 관측 수명을 정한다](#부재-게이트는-probe-관측-수명을-정한다)
  - [쓰기 권한 게이트는 이번 틱의 외부 변경을 제한한다](#쓰기-권한-게이트는-이번-틱의-외부-변경을-제한한다)
- [한 틱에서 토폴로지 시나리오는 하나만 판단한다](#한-틱에서-토폴로지-시나리오는-하나만-판단한다)
- [`Decision`은 한 틱의 최종 결과다](#decision은-한-틱의-최종-결과다)
- [같은 CR의 틱은 직렬로 실행한다](#같은-cr의-틱은-직렬로-실행한다)
  - [같은 이름으로 다시 만든 CR은 UID로 구분한다](#같은-이름으로-다시-만든-cr은-uid로-구분한다)
- [한 틱의 실행 순서](#한-틱의-실행-순서)
  - [RDS 등록이 `Snapshot`의 RDS 수명을 가른다](#rds-등록이-snapshot의-rds-수명을-가른다)
  - [게시 후보를 상태 커밋 전에 확인한다](#게시-후보를-상태-커밋-전에-확인한다)
  - [상태 커밋이 외부 변경보다 먼저다](#상태-커밋이-외부-변경보다-먼저다)
  - [plan으로 정하는 워커 변경은 상태 커밋 뒤에 한다](#plan으로-정하는-워커-변경은-상태-커밋-뒤에-한다)
  - [RDS 갱신 결과는 다음 틱이 읽는다](#rds-갱신-결과는-다음-틱이-읽는다)
  - [다음 틱 간격은 `Decision`이 정한다](#다음-틱-간격은-decision이-정한다)
- [같은 상태의 두 번째 틱은 멱등이다](#같은-상태의-두-번째-틱은-멱등이다)
- [실패한 위치에 따라 남는 것이 다르다](#실패한-위치에-따라-남는-것이-다르다)
- [검토한 다른 실행 방식](#검토한-다른-실행-방식)
  - [모든 관측을 한 반복문에서 실행하는 방식](#모든-관측을-한-반복문에서-실행하는-방식)
  - [관측 워커가 CR 상태를 직접 쓰는 방식](#관측-워커가-cr-상태를-직접-쓰는-방식)
  - [RDS를 CR마다 따로 조회하는 방식](#rds를-cr마다-따로-조회하는-방식)
  - [RDS 앞당김을 같은 틱에서 기다리는 방식](#rds-앞당김을-같은-틱에서-기다리는-방식)
  - [RDS 요청별 번호와 응답 우편함을 두는 방식](#rds-요청별-번호와-응답-우편함을-두는-방식)
  - [관측 결과를 CR에 별도 최종 정상값으로 복사하는 방식](#관측-결과를-cr에-별도-최종-정상값으로-복사하는-방식)
  - [상태 충돌 뒤 같은 틱에서 새 CR을 읽어 다시 쓰는 방식](#상태-충돌-뒤-같은-틱에서-새-cr을-읽어-다시-쓰는-방식)

이 문서는 `Manager`가 어떤 정보를 어떤 주기로 모으고, 그 결과를 어디에 저장하며, 한 틱의 `Snapshot`과 `Decision`을 어떻게 만들고 실행하는지 설명한다.

`database/example-pg`를 관리한다고 가정한다. `Manager`는 Aurora와 Kubernetes를 계속 관측하지만, 관측 결과가 하나 도착할 때마다 즉시 PgBouncer 설정을 바꾸지 않는다. 서로 다른 시각의 결과를 한꺼번에 해석하면 쓰기·읽기 역할이 같은 틱 안에서도 모순될 수 있기 때문이다.

이 문서의 실행 경계를 먼저 고정한다. `runtime`은 CR 하나의 수명과 직렬 tick을 소유한다. `control`은 tick 시작 때 고정한 입력 사본인 `Snapshot`을 질문별 판단 근거인 Evidence로 정제하고, 그 tick의 최종 결과인 `Decision`을 한 번 만든다. Decision 안의 `ObservationPlan`은 다음에 유지할 관측 주체·주기·정책을 담는다.

`observe.Coordinator`는 runtime 안에서 ObservationPlan과 discovery 결과를 실제 worker 집합에 반영하는 주체다. `lane`은 현재 source와 Blue/Green target의 관측 수명을 구분하고, `subscription`은 인스턴스의 이름 또는 IP 좌표 하나를 직접 확인하는 monitor 단위다. 대상별 최근 결과는 `cache slot` 하나에 완성된 값으로 교체한다.

관측 회차가 시작되면 `StartedAt`, 성공이나 완료된 실패가 반환되면 `ObservedAt`을 기록한다. deadline 뒤에도 ObservedAt이 없으면 결과 없는 worker stall이며, timeout 안에 오류로 반환됐으면 완료된 실패 관측이다.

전체 흐름은 입력, 시간 예산, 상태와 실패 경계를 함께 보면 다음과 같다.

```text
Manager replicas
└─ Kubernetes Informer ────────────────────────────────→ kube cache
   └─ watch·cache sync 실패는 PostgreSQL 시간 예산 밖에서 다룬다

Lease leader
├─ 중앙 RDSWorker ── 리전 벌크 조회 ───────────────────→ RDS cache
│  └─ API 제한·실패·백오프는 PostgreSQL 시간 예산 밖에서 다룬다
└─ CR별 runtime ── 수명·직렬 tick 소유
   ├─ control
   │  └─ Snapshot → Evidence → Decision + ObservationPlan
   │     ├─ 임계값과 worker 최종 상태를 결정
   │     └─ 관측 실패는 모름으로 남기고 실행을 억제
   └─ observe.Coordinator ── runtime이 수명 소유
      ├─ discovery[lane]
      │  └─ PostgreSQL 관측 1회
      │     ├─ 쓰기·읽기 endpoint 연결 + SQL
      │     └─ B/G이고 SQL 성공 → 같은 회차에서 member hostname resolve
      ├─ monitor[subscription]
      │  └─ PostgreSQL 관측 1회: instance 이름/IP 연결 + probe
      └─ Blue/Green metadata
         └─ PostgreSQL 관측 1회: source·target 연결 + 함수 쿼리

PostgreSQL 관측 1회의 연결·쿼리·해당 회차 DNS
        └─ `--postgres-timeout` 범위
           ├─ 시간 안에 끝난 실패 → 결과로 cache에 게시
           └─ 시간 뒤에도 반환하지 않음 → worker stall, worker 종료

각 cache + CR 상태
        → Snapshot
        → control tick: 정제 → Decision
        → apply: status · workload · Desired
        → Agent: PgBouncer 적용 → Ack
        → 다음 tick이 실제 상태를 다시 읽음
```

`--postgres-timeout`의 이름·기본값과 한 PostgreSQL 관측 회차의 정확한 범위는 [operations.md의 Tick과 관측](operations.md#tick과-관측)이 소유한다. 이 예산은 RDS API, Kubernetes 읽기·쓰기, control tick 전체와 Agent의 PgBouncer 명령에는 적용하지 않는다. 각 사용 지점의 연결 구조는 아래에서 다시 표시한다.

# 실행 주체와 가속 모드를 먼저 본다

관측 주체는 같은 수명과 주기를 공유하지 않는다. PostgreSQL 연결 워커는 CR별 `observe.Coordinator`가 소유하지만, RDS는 leader 전체에서 하나만 돌고 Kubernetes Informer는 모든 replica에서 동작한다. 이 경계를 먼저 잡아야 “누가 이 캐시를 갱신하는가”와 “한 CR의 가속이 어디까지 퍼지는가”가 섞이지 않는다.

## 수명과 소유권

관측 주체의 수명은 누가 시작·종료하고 어느 범위의 상태를 소유하는지를 정한다. 이 경계를 나누지 않으면 CR 하나의 삭제가 leader 공용 RDS 관측을 멈추거나, 반대로 끝난 CR의 PostgreSQL worker가 살아남을 수 있다.

```text
Manager replicas 전부
└─ Kubernetes Informer cache
   └─ watch 결과를 CR별 kube cache로 조립

Lease leader
├─ 중앙 RDSWorker                         leader 수명에 하나
│  ├─ managed[CR]                         현재 leader가 RDS 결과를 나눠 줄 CR 등록
│  ├─ wanted[CR]                          이 시각 뒤에 시작한 새 RDS 회차가 필요하다는 하한
│  └─ CR별 rds cache slot                 벌크 결과를 나눠 게시
├─ Agent 교체 scheduler                    startup·cron 허가 사건을 다음 예약 시각에 전달
└─ CR별 runtime
   ├─ control tick                        CR마다 직렬
   └─ observe.Coordinator                 observe 소속, 수명은 runtime이 소유
      ├─ discovery worker[lane]           PostgreSQL 연결 2개
      │  └─ Blue/Green 때 성공한 SQL 회차의 topology와 member IP 좌표를 한 generation으로 소유
      ├─ monitor worker[subscription]     discovery generation에서 파생, PostgreSQL 연결 1개
      └─ Blue/Green metadata worker       기능을 켠 CR만, PostgreSQL 연결 1~2개
```

`RDSWorker`는 CR별 `observe.Coordinator`에 속하지 않는다. 리전 단위 벌크 조회를 모든 CR이 공유하기 때문이다. runtime은 CR 수명과 직렬 tick을 소유하고, 그 수명 안에서 `observe.Coordinator`를 만들고 닫는다.

PostgreSQL 연결 worker는 같은 골격을 쓴다. 골격은 한 회차 deadline, 연결 수명, 실패 뒤 backoff, 완료 결과의 cache 교체와 동기 종료를 공통으로 제공한다. DNS resolve는 별도 실행 주체가 아니다. Blue/Green source·target discovery가 SQL에 성공한 회차에만 그 결과의 member hostname을 한 번 resolve하고, topology와 member IP 좌표를 한 discovery generation으로 게시한다.

control은 모드·주기·부재 임계값을 ObservationPlan으로 결정한다. runtime은 CR status 커밋이 성공한 뒤 그 plan을 Coordinator에 전달한다. Coordinator는 plan에 맞춰 discovery·metadata worker를 시작·종료하고, 완성된 discovery generation에서 monitor subscription을 만들거나 제거한다. writer·시나리오·임계값은 판단하지 않는다.

## 주체별 평상시·준비·전환 주기

Blue/Green 전환에서 빨라지는 것은 monitor, metadata와 control tick이다. Discovery와 DNS의 관계, 각 옵션의 기본값과 시간 정의는 [operations.md의 Tick과 관측](operations.md#tick과-관측)이 소유한다. 아래 표는 그 기본값이 각 실행 주체에 적용되는 위치를 보여 주며 DNS에는 별도 주기가 없다. 일반 writer 장애 조치 창에서 어느 worker가 빨라지는지는 [reader·writer 시나리오](reader-writer-scenarios.md)가 소유한다.


| 주체                  | 평상시             | Blue/Green 준비   | 전환 창            | 모드가 바뀔 때                             |
| ------------------- | ---------------: | ---------------: | ---------------: | ------------------------------------ |
| source discovery    | SQL 3초          | SQL 3초          | SQL 3초          | 같은 deployment에서 처음 완성한 topology·member IP 묶음인 start generation을 유지 |
| target discovery    | 없음              | SQL 3초          | SQL 3초          | 준비 진입 때 시작하고 준비 해제 때 종료 |
| monitor             | 10초             | 1초              | 100밀리초          | 최신 discovery generation의 이름·IP 좌표에 맞춰 subscription을 시작·종료 |
| Blue/Green metadata | 기능을 켰을 때 60초    | 1초              | 100밀리초          | 연결 대상이나 주기가 바뀌면 worker를 동기 종료·재시작하고 마지막 완료 결과 slot은 유지 |
| 중앙 RDSWorker      | 5분 + 시작·등록 직후   | 필요할 때 `Refresh` | 필요할 때 `Refresh` | RDS 주기는 바꾸지 않고 After보다 뒤에 시작할 전역 회차를 한 번 앞당김 |
| Kubernetes Informer | watch           | watch           | watch           | 가속 모드 없음 |
| control tick        | 1초              | 1초              | 100밀리초          | Decision의 `NextTick` 간격을 runtime이 해석하지 않고 예약 |
| Agent 교체 scheduler | 다음 cron 발생까지 대기 | 같음              | 같음              | 독립 polling 없이 startup·cron 허가 시각에만 runtime을 깨움 |


가속 여부는 worker가 CR이나 cursor를 읽어 정하지 않는다. control은 모드와 필요한 lane을 ObservationPlan에, 다음 판단 간격을 Decision의 `NextTick`에 담는다. 실제 member 주소와 기대 인스턴스는 plan에 열거하지 않는다.

Coordinator는 커밋된 plan으로 discovery·metadata worker를 먼저 맞춘다. discovery가 완성된 generation을 게시하면 그 generation의 이름·IP 좌표를 최신 plan의 monitor 정책과 합쳐 subscription 집합을 만든다. 현재 집합과 비교해 새 좌표는 시작하고, 연결 재료가 바뀐 좌표는 교체하며, 더 이상 필요 없는 좌표는 동기 종료한다.

`Decision`이 담는 관측 계획과 status 커밋 뒤 전달 순서는 다음 그림과 같다. 주기의 값은 위 표에 있으므로 여기서 다시 적지 않고, 값이 놓이는 자리만 보여 준다.

```text
Snapshot
   │
   ▼
Decide
   ├─ ObservationPlan
   │    ├─ source discovery  Mode와 Every
   │    ├─ target discovery  없음 또는 Mode와 Every
   │    ├─ monitor policy    Every
   │    └─ metadata          Every
   ├─ RefreshRDS{After}      After보다 뒤에 시작한 RDS 회차가 필요할 때
   └─ NextTick               runtime이 예약할 다음 판단 간격
   │
   ▼
status 커밋 성공
   ├─ observe.Coordinator.Sync(ObservationPlan)
   ├─ RDSWorker.Refresh(cr, After)          필요할 때만, 기다리지 않음
   └─ runtime이 NextTick 예약
```

가속 범위는 그 CR 하나다. 다른 CR의 `observe.Coordinator`와 control tick은 그대로이며, 중앙 RDS worker도 가속 모드로 전환하지 않는다. RDS 최신 결과가 필요하면 같은 전역 회차를 한 번 앞당길 뿐이다.

# 어떤 정보를 관측하는가

관측은 Aurora의 논리 topology, 주소별 직접 health, 배포 수명과 Kubernetes의 실제 게시·적용을 서로 다른 source에서 모은다. 한 source의 응답을 다른 사실의 권위로 쓰지 않도록 아래 각 절에서 질문, 결과, 실패 경계를 따로 정한다.

## `SQL discovery`는 Aurora 구성원을 찾는다

SQL discovery는 현재 cluster endpoint를 보는 `source` lane과 Blue/Green 대상 cluster endpoint를 보는 `target` lane으로 나뉜다. 각 lane의 worker 하나가 쓰기·읽기 cluster endpoint 두 곳에 동시에 질의한다. 평상시에는 SQL topology만 게시한다. Blue/Green 모드에서는 성공한 SQL 결과의 member endpoint만 같은 회차에서 한 번 resolve하고, topology와 member IP 좌표를 한 **discovery generation**으로 게시한다.

```text
쓰기 엔드포인트가 답함   -> 그 결과 사용
쓰기 엔드포인트가 실패함 -> 같은 관측 회차의 읽기 엔드포인트 결과 사용
둘 다 실패함             -> 실패 사실을 결과에 기록
```

두 엔드포인트를 별도 워커로 두면 관측 시각이 달라져 “어느 쪽이 더 최근인가”라는 추가 판단이 생긴다. 그래서 같은 회차에 얻은 두 결과 중 하나를 고르는 lane별 worker 하나를 둔다.

### discovery 결과는 관측 신원과 연결 재료를 함께 만든다

SQL 결과의 member 하나는 “무엇을 확인하는가”와 “어디로 연결하는가”를 함께 가진다.

```text
관측 신원   {lane, member, coordinate}
            coordinate = {kind=name|ip, address}
            어떤 Aurora 인스턴스의 어느 이름·IP를 확인하는가

연결 재료   {address, port, database, TLS, auth}
            monitor가 그 좌표에 실제로 연결할 값
```

평상시 source member에는 인스턴스 endpoint 이름 좌표만 만든다. Blue/Green 준비에서는 source와 target member 모두 이름과 IP 좌표를 만든다. 이름과 IP가 실제로 같은 문자열일 수 없지만 `kind`도 key에 넣어 두 좌표의 의미를 명시한다.

`lane`은 관측에 사용한 cluster endpoint의 `source`와 `target`을 구분한다. IP가 바뀌면 `coordinate.address`도 바뀌므로 새 subscription과 새 `probe` cache slot이 생긴다. 이전 IP의 연속 health를 새 IP에 이어 붙이지 않는다. `observe.Coordinator`는 이 key와 실제 연결 정보를 monitor subscription으로 옮긴다.

### `probe`는 인스턴스 신원을 직접 확인한다

`monitor`는 discovery가 기대한 Aurora 인스턴스와 실제 응답 신원이 같은지 확인하는 직접 관측이다. 클러스터 엔드포인트는 가리키는 인스턴스가 바뀌므로, 이 신원 확인은 인스턴스 endpoint 이름이나 IP에 연결해야 한다.

cluster endpoint는 `SQL discovery`가 현재 구성원을 찾는 데만 사용하고 `monitor`의 `probe` 대상으로 삼지 않는다. Blue/Green 모드에서는 성공한 SQL 회차가 발견한 member endpoint를 한 번 resolve해 같은 generation에 IP 좌표를 더한다. `monitor`는 그 generation이 제공한 endpoint 이름과 IP에 연결해 기대한 인스턴스가 실제로 응답하는지 확인한다. 각 구독의 `ExpectedIdentity`는 이때 기대하는 인스턴스 이름이며 비어 있지 않다. 다른 인스턴스가 답하면 연결 자체가 성공했더라도 도달 실패로 강등한다.

실제 `SQL discovery` 쿼리는 다음과 같다.

```sql
SELECT server_id,
    CASE session_id WHEN 'MASTER_SESSION_ID' THEN 'writer' ELSE 'reader' END AS role,
    durable_lsn,
    cpu,
    last_update_timestamp
FROM aurora_replica_status()
WHERE ( last_update_timestamp >= NOW() - INTERVAL '5 minutes'
   OR last_update_timestamp IS NULL
   OR session_id = 'MASTER_SESSION_ID' );
```

`durable_lsn`과 `cpu`는 원본 Aurora 행을 운영 표시·문제 분석에 보존하기 위해 읽는다. writer·reader 선택, health와 전환 판단에는 `server_id`, `role`과 `last_update_timestamp`만 사용한다.

결과에는 다음이 들어간다.

- 이번 회차가 실제로 실행됐는지와 오류
- 결과를 준 endpoint가 쓰기 쪽인지 읽기 쪽인지
- 유일한 writer와 reader 후보 집합(그룹별 게시 목록은 이 후보에서 뽑는다)
- `server_id`로 만든 instance endpoint와 그 회차의 port
- 원본 행과 관측 시각
- 직전 성공 회차에는 있었지만 이번 성공 회차에 보이지 않은 인스턴스의 연속 부재 횟수와 최초 부재 시각
- Blue/Green 모드라면 같은 성공 회차의 topology와 member IP 좌표를 묶은 discovery generation
- 그 generation에서 monitor subscription으로 만들 member별 이름 좌표와 resolve에 성공한 IP 좌표

`MASTER_SESSION_ID` 행이 하나일 때만 쓰기 인스턴스를 확정한다. 없거나 둘 이상이면 임의로 하나를 고르지 않는다.
`SQL discovery`는 응답한 연결의 인스턴스 신원을 따로 묻지 않는다. 어느 cluster endpoint가 답했든 성공 결과의 유일한 master 행이 writer 권위다. 여기서 만든 writer·reader는 후보이며, 실제 backend 포함 여부는 `monitor`, 게이트와 시나리오가 정한다.

SQL에서 사용하는 5분 조건은 Aurora 시계를 기준으로 한다. `Manager`가 마지막 성공 결과를 언제 읽었는지로 별도 유효기간을 만들지 않는다. 다만 새 전환을 시작할 때 이번 회차가 전부 실패했다면 오래된 결과로 전환을 열지 않는다.

### 두 클러스터 엔드포인트는 관측 좌표다

클러스터 엔드포인트는 현재 구성을 찾아가는 관측 주소이며 PgBouncer에 게시할 backend 주소가 아니다. 이름이 가리키는 인스턴스가 Aurora 내부에서 바뀌므로 게시하면 오퍼레이터가 주소 변화를 통제할 수 없다.

`source` lane은 CR의 `clusterName`과 `endpointDomain`으로 다음 두 이름을 만든다.

```text
쓰기 클러스터 엔드포인트
    <clusterName>.cluster-<endpointDomain>

읽기 클러스터 엔드포인트
    <clusterName>.cluster-ro-<endpointDomain>
```

`target` lane은 Blue/Green 메타데이터 함수나 RDS가 알려 준 대상 클러스터 엔드포인트와 포트를 사용한다. 대상 포트를 원본 CR의 `spec.discovery.port`와 같다고 가정하지 않는다.

### 인스턴스 엔드포인트 생성은 `SQL discovery`가 소유한다

인스턴스 endpoint 이름을 RDS와 SQL 양쪽이 만들면 어느 source가 먼저 도착했는지에 따라 다른 문자열이 게시될 수 있다. 주소 생성의 권위를 하나로 유지하려고 `SQL discovery`가 쿼리의 `server_id`와 CR의 `endpointDomain`을 조합한다.

```text
<server_id>.<endpointDomain>
```

RDS가 주는 인스턴스 주소는 endpoint 이름 생성에 사용하지 않는다. `endpointDomain`이 비어 있으면 `<server_id>.` 같은 불완전한 주소를 만들지 않고 instance endpoint 결과를 비워 둔다.

### 결과가 실패인지 미관측인지 구분한다

한 회차 결과에는 `Checked`, 오류, 결과를 준 역할, 관측 시각과 원본 행을 함께 둔다.

```text
Checked=false
    두 엔드포인트에서 이번 회차의 결과를 얻지 못함

Checked=true
    이번 회차가 끝났고 결과가 확정됨
```

오류가 있는 결과의 writer·reader 목록은 판단에 사용하지 않는다. 원본 행은 운영 표시와 문제 분석을 위해 반환된 순서 그대로 보존한다. 결정적인 정렬은 그룹별로 파생한 reader 이름 목록에만 적용하고 원본 행을 바꾸지 않는다.

`last_update_timestamp`는 응답한 인스턴스 자신의 행에서 `NULL`일 수 있으므로 “시각 없음”을 보존한다. 임의의 0시각으로 바꾸지 않는다.

### 장애 조치 측정이 주기를 정한다

관측 주기와 회차 제한의 기본값은 취향이 아니라 두 번의 failover 실측에서 나왔다. 첫 측정은 2멤버 Aurora 클러스터에서 failover를 30회 반복해 1초 간격으로 관측한 결과이며, 표의 기준 시각 `t0`은 RDS `Started failover` 이벤트다.

```text
t=0       pg-poc-0 writer · pg-poc-2 reader   (장애 조치 전)
t=+6.2s   pg-poc-2가 writer로 보이기 시작
t=+6.4s   pg-poc-0이 discovery 목록에서 사라짐
t=+15.3s  writer endpoint DNS가 pg-poc-2로 전환
t=+16.8s  pg-poc-0이 reader로 돌아옴
t=+41.6s  reader endpoint DNS가 pg-poc-0을 반환
```

`aurora_replica_status()`는 endpoint DNS보다 9~35초 빠르고, discovery 3초 주기에서도 최악 +9.2초에 전환을 감지한다. 따라서 writer endpoint DNS가 +15.3초에 전환되기 전에 새 writer를 찾을 수 있으며, 이 차이가 discovery 주기 3초와 SQL을 권위로 삼는 근거다.

이전 writer의 부재 시간은 8.8초에서 13.7초 범위였다. [operations.md](operations.md)의 기본 부재 유예는 장애 조치 중의 일시적인 부재와 실제 삭제를 구분할 시간을 확보하면서도 삭제된 구성원을 유예 뒤 관측 대상에서 제거한다.

이와 별도로 두 번째 측정은 같은 2멤버 Aurora 클러스터에 `rds failover-db-cluster`를 실행하고 300밀리초 간격으로 594회 관측한 1회 추적이다. 그 추적에서 새 writer는 약 22초에 보였고 이전 writer는 약 32초에 돌아와 약 11.9초 동안 부재했으며, reader 목록은 약 10.5초 동안 비었다. 즉 reader 목록이 비는 상황은 예외가 아니라 매 failover마다 지나가는 자리다.

같은 추적에서 같은 VPC 안의 정상 조회 왕복은 p50 21밀리초, p95 32밀리초였고, 닿지 않는 주소가 실패하기까지 약 1.3초가 걸렸다. 이 측정은 [operations.md](operations.md)가 정한 `--postgres-timeout` 기본값 1.5초의 근거다.

두 측정에서 새 writer가 나타난 절대 시각은 달랐지만, 이전 writer의 부재는 모두 기본 유예 안이었다. 따라서 설계 근거는 특정 전환 초가 아니라 부재 범위와 timeout 여유다.

### 목록 순서는 결정적으로 유지한다

SQL 행 순서는 같은 구성에서도 달라질 수 있어 그대로 게시하면 불필요한 ConfigMap 세대가 생긴다. 따라서 writer 행을 reader 후보에서 제거하고, 그룹마다 뽑은 reader 이름을 정렬한다.

### 부재 누적과 최종 missing 판단은 다른 책임이다

부재 횟수는 완료된 SQL 결과가 도착한 횟수를 세야 한다. control tick이 같은 결과를 여러 번 읽었다고 늘어나거나, tick 사이에 끝난 결과를 놓치면 안 된다. 그래서 discovery cache slot이 성공한 결과를 받을 때 직전 성공 결과와 member 목록을 비교한다.

```text
성공한 SQL 결과 도착
        │
        ▼
discovery cache slot
        ├─ 다시 나타난 member     부재 누적 삭제
        ├─ 계속 보이지 않음       Count 증가, Since 유지
        └─ 처음 보이지 않음       Count=1, Since=현재 시각

SQL 실패
        └─ 부재 누적을 바꾸지 않음

status 커밋 뒤 전달된 ObservationPlan
        │ missingThreshold · missingAfter
        ▼
observe.Coordinator
        ├─ 두 조건 전             monitor 유지
        └─ 두 조건 모두 만족      monitor 동기 종료 후 probe slot 삭제
```

cache slot은 연속 부재라는 관측 이력만 누적하고 임계값이나 삭제 결론을 고르지 않는다. control이 CR의 `missingThreshold`와 `missingAfter`를 ObservationPlan에 넣고 runtime이 status 커밋 뒤 전달한다. Coordinator는 두 조건 전에는 기존 monitor를 유지하고, 둘 다 만족하면 해당 worker를 동기 종료한 뒤 probe slot을 삭제한다. 시나리오는 member 주소나 worker 수명을 다시 계산하지 않는다.

### 장애 조치 중 실제로 보이는 부재를 전제로 한다

Aurora 장애 조치에서 이전 writer는 강등과 재시작 동안 `aurora_replica_status()` 목록에서 약 8.8초에서 13.7초 동안 사라질 수 있다. 두 인스턴스 클러스터는 그동안 reader가 없는 한 인스턴스 클러스터처럼 보인다.

이 부재를 즉시 삭제로 해석하면 복귀한 이전 writer를 확인할 관측도 잃는다. [operations.md](operations.md)의 기본 부재 유예 동안 기존 `probe`를 유지하고, 이전 writer가 reader로 돌아오면 이미 실행 중인 관측으로 복구 상태를 확인한다.

## `monitor`는 인스턴스 주소를 직접 확인한다

`SQL discovery`가 알려 준 각 인스턴스 주소에 `monitor` 워커가 직접 연결한다. 연결 직후와 매 관측 회차마다 같은 쿼리를 실행한다.
한 왕복에서 `pg_is_in_recovery()`, 응답한 인스턴스 이름과 `transaction_read_only`를 매번 다시 읽는다. 특히 `aurora_db_instance_identifier()`는 연결 초기화 때만 읽으면 안 된다. Blue/Green 전환에서는 green 인스턴스가 연결을 끊지 않은 채 표준 이름을 가져갈 수 있으므로, 초기 신원을 연결 수명 동안 붙들면 이름 인계를 놓친다.

```sql
SELECT pg_is_in_recovery(), aurora_db_instance_identifier(), current_setting('transaction_read_only');
```

한 번의 직접 확인을 `probe`라고 부른다. 완료된 `probe`는 다음 원시 결과 하나를 만든다.


| 값            | 의미                         |
| ------------ | -------------------------- |
| `Reachable`  | 기대한 인스턴스에 연결해 쿼리까지 성공했는가   |
| `ReadOnly`   | `transaction_read_only` 결과 |
| `InRecovery` | `pg_is_in_recovery()` 결과   |
| `Identity`   | 실제로 응답한 Aurora 인스턴스 이름     |
| `Latency`    | 연결과 쿼리를 마칠 때까지 걸린 시간       |
| `Err`        | 연결이나 쿼리가 실패한 이유. 성공이면 빈 값  |


`Reachable=true`가 되려면 연결, 쿼리와 응답 신원이 모두 맞아야 한다. 연결 또는 쿼리가 실패하면 `Reachable=false`와 `Err`를 기록한다. 타임아웃도 이 모양의 완료된 실패 결과다.

응답한 `Identity`가 `SQL discovery`에서 기대한 이름과 다르면 연결과 쿼리가 성공했어도 `Reachable=false`다. 이때 실제 응답 이름은 지우지 않는다. `Reachable=false`이면서 `Identity`가 남아 있어 “응답은 왔지만 다른 인스턴스였다”는 사실을 구분할 수 있다. `ReadOnly`와 `InRecovery`는 원본 결과에 남기지만 기대한 인스턴스의 상태로 사용하지 않는다.

`probe`에는 별도 `Checked`를 두지 않는다. 회차가 끝났는지는 `StartedAt`과 `ObservedAt`이 나타내고, 끝난 회차의 성공·실패는 `Reachable`과 `Err`가 나타낸다.

완료된 결과는 캐시에 두 형태로 쌓인다.

- `Level`은 현재 `Reachable` 상태, 같은 상태가 이어진 횟수와 시작 시각이다.
- `Edge`는 최근 60초 동안 완료된 원시 결과의 시간순 목록이다.

`Level`은 한 번의 실패로 주소 목록을 흔들지 않기 위한 연속 조건에 사용한다. `Edge`는 쓰기 가능 상태가 읽기 전용으로 바뀐 순간처럼 변화 자체가 필요한 Blue/Green 감지에 사용한다.
`Edge`에는 상태가 바뀐 회차만이 아니라 완료된 모든 표본을 넣는다. 그래야 control 틱 횟수가 아니라 실제 관측 횟수로 연속 조건을 셀 수 있다. `Level.Since`는 60초 `Edge` 보관 범위를 넘어 같은 상태가 얼마나 오래 이어졌는지도 보존한다.

### 실제 `probe` 쿼리가 연결 가능 여부도 확인한다

`Ping()`과 실제 역할 쿼리는 각각 한 번의 왕복이다. 같은 비용으로 응답 신원과 역할까지 확인할 수 있으므로 실제 쿼리의 성공을 연결 가능 근거로 사용하고 별도 `Ping()`은 실행하지 않는다.

연결은 성공했지만 쿼리가 실패한 경우도 사용할 수 없는 주소다. 해당 회차를 도달 실패로 기록한다.

### 주소와 포트는 discovery generation이 준다

서버의 `inet_server_addr()`와 `inet_server_port()`는 방금 연결할 때 사용한 값을 되돌릴 뿐 원래 관측 좌표의 권위가 될 수 없다. 따라서 `probe`는 서버에게 주소를 되묻지 않고 `observe.Coordinator`가 source와 target discovery의 member target에서 monitor 주소, 포트와 기대 신원을 가져온다.

평상시 인스턴스 포트는 CR의 `spec.discovery.port`, Blue/Green target 포트는 메타데이터 함수의 `TargetPort` 또는 RDS target 인스턴스의 `Endpoint.Port`에서 target discovery가 확정한다. 원본과 대상 포트가 같다고 가정하지 않는다.

### Evidence는 완료 결과와 워커 정지를 구분한다

`probe` 캐시 항목에는 쿼리를 보내기 직전의 `StartedAt`과 결과가 도착한 `ObservedAt`을 함께 둔다. Evidence는 매 틱 `Snapshot`에 들어온 각 `probe`를 다음처럼 한 번 분류한다.


| 캐시 상태                                        | Evidence의 해석                         |
| -------------------------------------------- | ------------------------------------ |
| `StartedAt`과 `ObservedAt`이 모두 없음             | 아직 관측하지 않음. `Unknown`                |
| `ObservedAt > StartedAt`, `Reachable=true`   | 완료된 도달 성공                            |
| `ObservedAt > StartedAt`, `Reachable=false`  | 완료된 도달 실패. `Err`와 `Identity`로 원인을 구분 |
| `StartedAt > ObservedAt`, 직전 완료 결과가 허용 간격 안임 | 새 회차 진행 중. 직전 완료 결과를 계속 사용           |
| 완료 결과가 없거나 `ObservedAt`이 허용 간격을 넘김           | 미관측 또는 stale. `Unknown`              |
| `StartedAt > ObservedAt` 상태가 허용 간격을 넘김       | 완료가 따라오지 않는 worker stall. `Unknown`  |


결과가 오기 전에 `StartedAt`을 기록해야 “아직 시작하지 않음”과 “시작했지만 끝나지 않음”을 구분할 수 있다. 허용 간격은 [관측 결과를 인정하는 시간](#관측-결과를-인정하는-시간은-관측-종류마다-다르다)에서 정의한다.

`Fresh`는 관측 종류별 허용 간격 안에 있는 완료 결과라는 뜻이다. 허용 간격은 [관측 결과를 인정하는 시간](#관측-결과를-인정하는-시간은-관측-종류마다-다르다)에서 관측 주기와 회차 제한으로 유도한다.

완료된 timeout은 `ObservedAt`이 있는 `Reachable=false` 결과다. 이 결과가 `Fresh` 조건을 만족하는 동안 Evidence는 이를 worker stall이나 `Unknown`으로 바꾸지 않는다. 반대로 완료 결과가 오지 않은 stall은 `Reachable=false`가 아니며, 결과가 없으므로 `Unknown`이다.

Evidence는 이 분류를 읽기만 한다. 쿼리를 다시 실행하거나 캐시의 `Level`·`Edge`를 갱신하지 않는다.

### `probe` 변화 기록은 60초 보관한다

`Edge`는 구독별로 보관하고, 최근 60초라는 고정 시간 상한으로 자른다. 평상시 monitor 주기가 10초여도 60초 창에 표본 여섯 개가 남아 연속 조건을 셀 수 있고, 100밀리초 주기에서는 훨씬 촘촘히 남는다. 고정 개수로 보관하지 않는다. 관측 주기가 10초와 100밀리초로 바뀌므로 고정 개수는 시간 범위를 바꿔 버린다.

`control`은 `Edge`를 읽은 위치를 CR에 기록하지 않는다. 100밀리초 관측과 100밀리초 틱에서는 매 틱 결과를 읽을 수 있고, 10초 관측과 1초 틱에서도 60초 동안 여섯 개 정도만 쌓인다. 그보다 오래 읽지 못하는 경우는 process가 살아 있지 않아 cache 자체가 사라진 경우다.

따라서 `Edge`에 별도 순번을 붙이거나 읽은 위치를 소비하지 않는다. 캐시를 읽어도 기록은 줄지 않으며, 같은 변화를 여러 번 읽어도 연속 횟수는 결과가 도착할 때만 증가한다.

### Blue/Green은 source와 target의 이름·IP를 같은 generation에서 추적한다

Blue/Green generation은 한 lane의 SQL topology와 그 회차에 확인한 member IP 좌표를 함께 보존하는 비교 기준이다. 두 시각을 분리하면 사라진 member의 과거 IP를 현재 좌표로 오인할 수 있으므로 평상시 source는 이름 좌표만 만들고, Blue/Green의 각 lane은 성공한 SQL 회차에서 member hostname을 한 번 resolve해 함께 게시한다.

```text
source start generation     전환 전 blue topology와 member IP 좌표를 함께 고정
source current generation   source SQL이 지금 본 topology와 member IP 좌표
target current generation   target SQL이 지금 본 topology와 member IP 좌표
이름 좌표                    SQL 결과가 만든 instance endpoint
IP 좌표                      같은 성공 회차의 DNS가 확인한 주소
```


`observe.Coordinator`는 각 좌표를 서로 다른 `probe` cache key로 옮긴다. 전환 창의 source blue monitor는 고정한 start generation의 member IP 좌표를 사용한다. 표준 이름으로 돌아갈 때는 source SQL이 green에 다시 연결돼 성공한 current generation을 게시해야 한다. 그 source 이름의 현재 IP와 target member의 현재 IP가 모두 `Fresh` 조건을 만족하고 유일하게 일치할 때만 target identity를 확인하는 이름 좌표를 만든다.

Blue/Green 1차 전환에서는 resolve되고 실제 target 신원까지 확인한 IP를 게시한다. 2차 전환에서는 그 표준 이름 좌표와 target IP 좌표가 모두 같은 target 인스턴스에 도달해야 한다. source SQL이 복구되지 않으면 target IP 게시를 유지하고 이름 전환을 추측하지 않는다.

### 주소 상태와 인스턴스 상태를 구분한다

캐시는 좌표 하나의 성공·실패를 누적한다. 같은 인스턴스의 여러 좌표 중 어느 하나라도 사용할 수 있는지는 정제가 합친다.

```text
주소 상태       이 이름 또는 IP로 연결할 수 있는가
인스턴스 상태   같은 인스턴스의 허용된 좌표 중 하나라도 연결되는가
```

IP 좌표가 실패하고 이름 좌표가 성공하면 IP를 게시 후보에서 제외할 수 있지만 인스턴스 자체를 데이터베이스 주소 목록에서 빼지 않는다.

표준 이름으로 돌아가는 Blue/Green 2차 전환만 예외다. 이름으로 게시할 것이므로 이름 좌표와 IP 좌표가 모두 같은 대상 인스턴스에 도달해야 한다.

### `Level`은 현재 상태를, `Edge`는 변화 순간을 보존한다

`Level`은 같은 도달 상태의 지속을, `Edge`는 개별 완료 결과의 시간순 변화를 보존한다. 현재값만 두면 방금 바뀐 writer와 원래부터 reader였던 인스턴스를 구분할 수 없으므로 결과가 도착할 때마다 다음처럼 둘을 함께 갱신한다.

```text
완료 결과 하나를 Edge에 추가
이전과 같은 도달 상태   Level.Count 증가, Since 유지
다른 도달 상태          Level.Count=1, Since=현재 시각
60초보다 오래된 Edge    제거
```

캐시를 읽는다고 `Edge`가 소비되거나 줄어들지 않는다. 틱이 같은 변화를 여러 번 읽더라도 연속 횟수는 결과가 도착할 때만 증가한다.

Blue/Green에서 원본 writer가 쓰기 가능 상태에서 읽기 전용으로 바뀐 순간은 `Edge`로 확인한다. 현재 `read_only=true`라는 `Level`만 보면 원래부터 reader였던 인스턴스와 방금 잠긴 writer를 구분할 수 없다.

### 주기 변경은 이력을 유지하고 연결 대상 변경은 초기화한다

같은 lane·인스턴스·좌표를 같은 주소로 계속 관측하면서 주기, timeout이나 연결 수명만 바뀌면 워커는 다시 시작하지만 `probe` cache slot은 유지한다. 가속 모드에 들어갔다는 이유로 `Level`과 `Edge`를 처음부터 다시 세지 않는다.

반대로 IP 주소가 바뀌면 `coordinate.address`가 달라져 새 slot을 만든다. 같은 이름 좌표에서도 port·database·TLS·auth가 바뀌면 기존 결과가 새 연결의 health를 증명하지 못하므로 slot을 초기화한다.

## Blue/Green 메타데이터 함수는 빠른 전환 상태를 알려 준다

Blue/Green metadata 관측은 RDS보다 빠르게 바뀌는 데이터베이스 내부 전환 단계를 읽는 보조 source다. 원본이 읽기 전용·종료 상태로 가면 source 쿼리가 먼저 실패할 수 있으므로 worker 하나가 source와 target에 동시에 질의한다. target 결과가 있으면 사용하고, target 쿼리만 실패했을 때 source 결과로 내려온다.

먼저 각 연결이 함수를 지원하는지 확인한다.

```sql
SELECT to_regproc(
    'pg_catalog.get_blue_green_fast_switchover_metadata'
) IS NOT NULL;
```

지원하는 연결에는 다음 쿼리를 실행한다.

```sql
SELECT endpoint, port, status
FROM pg_catalog.get_blue_green_fast_switchover_metadata(NULL)
WHERE role = 'BLUE_GREEN_DEPLOYMENT_TARGET'
LIMIT 1;
```

이 관측은 함수 지원 여부, 결과가 온 쪽, 전환 상태, 대상 클러스터 엔드포인트와 포트를 알려 준다. 함수에만 있는 `SWITCHOVER_INITIATED`와 `SWITCHOVER_IN_POST_PROCESSING` 덕분에 RDS보다 전환 구간을 세밀하게 볼 수 있다.

함수는 Blue/Green 배포 식별자를 주지 않는다. 대상 좌표를 RDS가 알려 준 배포 식별자와 연결하기 전에는 CR의 `collect`에 보존할 관측 묶음으로 확정하지 않는다.

### 대상 연결은 배포가 보일 때 붙인다

Blue/Green 배포가 없을 때는 원본 연결 하나만 유지한다. 원본 함수의 대상 행이나 RDS가 대상 클러스터 엔드포인트를 알려 주면 대상 연결을 추가한다.

```text
배포 없음       원본 연결 하나, 60초
배포 준비 중    원본·대상 연결 둘, 1초
전환 진행 중    원본·대상 연결 둘, 100밀리초
```

대상 연결이 생겨도 워커를 둘로 나누지 않는다. 한 회차에 양쪽에 동시에 질의하고 선택한 결과 하나를 CR별 메타데이터 캐시 항목 하나에 저장한다.

### 함수 지원 여부는 연결마다 확인한다

원본과 대상은 Aurora 버전이 다를 수 있으므로 함수 지원 여부를 각각 확인한다.

```text
원본만 지원     원본에 상태 쿼리
대상만 지원     대상에 상태 쿼리
둘 다 지원      양쪽에 질의하고 대상 우선
둘 다 미지원    상태 쿼리 실행 안 함
```

지원 여부는 연결이 만들어질 때 확인한다. 새 대상 연결이 나중에 붙으면 그 연결의 지원 여부를 그때 확인한다. “아직 연결하지 않음”을 “함수 없음”으로 저장하지 않는다.

### 함수와 RDS는 서로 다른 상태 어휘를 쓴다

메타데이터 함수는 데이터베이스가 겪는 빠른 전환 단계를, RDS는 배포 자원의 생성·삭제 수명을 설명한다. 두 사실을 한 상태 어휘로 합치면 같은 문자열이 서로 다른 수명을 뜻하게 되므로 별도 타입으로 보존한다. 메타데이터 함수가 주는 주요 상태는 다음과 같다.

```text
AVAILABLE
SWITCHOVER_INITIATED
SWITCHOVER_IN_PROGRESS
SWITCHOVER_IN_POST_PROCESSING
SWITCHOVER_COMPLETED
SWITCHOVER_FAILED
```

RDS 배포 상태에는 `PROVISIONING`, `INVALID_CONFIGURATION`, `DELETING`이 있고, 함수에만 `SWITCHOVER_INITIATED`와 `SWITCHOVER_IN_POST_PROCESSING`이 있다.

두 값을 하나의 상태로 합치지 않는다. 함수는 실제 전환 구간을 세밀하게 보고, RDS는 배포의 생성·삭제 수명과 신원을 본다.

코드에서도 RDS 값은 `control.DeploymentStatus`, 메타데이터 함수 값은 `control.SwitchStatus`로 나눈다. 서로 다른 어휘를 잘못 대입하면 컴파일 단계에서 막혀야 한다.

### 결과를 준 쪽을 함께 저장한다

`From`은 선택한 상태가 source와 target 중 어느 연결에서 왔는지 나타내는 **응답 출처**다. target 실패 때문에 source 결과로 내려온 경우를 target 단계의 후퇴로 오인하지 않도록 상태와 From을 함께 저장한다.

target 결과끼리 비교했을 때 단계가 뒤로 가거나 `SWITCHOVER_FAILED`가 나타나면 실제 후퇴나 실패로 볼 수 있다. 직전 결과가 target이고 이번 결과가 source라면 비교하지 않는다. target 연결이 잠시 실패해 source 결과를 사용했을 수 있기 때문이다.

### 조회 실패와 빈 결과는 전환 상태를 확정하지 못한 근거다

metadata 상태 쿼리 오류만으로는 “배포가 없음”과 “전환 중 source가 읽기 전용·종료 상태여서 답하지 못함”을 구분할 수 없다. 오류 문자열로 둘을 추측하지 않고 미관측으로 남긴다.

Blue/Green 시나리오는 필요한 단계마다 다른 근거를 요구한다. metadata를 얻지 못하면 monitor의 쓰기 가능 상태, source·target discovery generation의 member IP 일치 또는 RDS의 배포 수명 중 그 단계가 허용한 대체 근거를 사용한다. 어느 근거도 충분하지 않으면 현재 게시와 cursor를 유지한다.

## Blue/Green discovery는 성공 회차를 원자적인 generation으로 게시한다

Blue/Green discovery generation은 SQL topology와 그 SQL이 찾은 member의 IP 좌표가 같은 관측 회차에 속함을 보장하는 게시 단위다. DNS를 독립 주기나 cache로 떼면 서로 다른 membership과 주소가 섞일 수 있으므로, 각 lane은 3초마다 SQL을 시도하고 성공한 결과의 member hostname만 같은 회차에서 한 번 resolve한다.

```text
lane discovery 회차
        │
        ├─ writer·reader cluster endpoint에 SQL 동시 질의
        │
        ├─ 둘 다 실패
        │      ├─ 실패 시각과 오류 기록
        │      ├─ DNS 실행 안 함
        │      ├─ 새 generation 게시 안 함
        │      └─ 직전 성공 generation 유지
        │
        └─ 한쪽 SQL 성공
               │ 성공 결과의 member hostname만
               ▼
            DNS 한 번
               │
               ▼
        topology + member IP 좌표를 한 generation으로 게시
               │
               ▼
        observe.Coordinator가 monitor 좌표 동기화
```

한 lane의 cache slot은 다음 값을 한 묶음으로 보존한다. control이 ObservationPlan에 넣는 discovery 설정을 `DiscoverySpec`이라고 부르며 deployment 식별자, 연결 재료, mode와 주기를 가진다.

```text
DeploymentIdentifier   RDS가 확정해 DiscoverySpec으로 전달한 배포 ID
Start generation       준비 뒤 처음 완성한 topology·member IP 묶음. 이후 고정
Current generation     가장 최근 성공 SQL 회차의 topology·member IP 묶음
Latest attempt         마지막 SQL 시도 시각과 오류
```

DeploymentIdentifier는 SQL, DNS나 metadata 함수가 만들지 않는다. RDS가 배포 식별자와 source·target 관계를 확정하면 control이 같은 ID를 두 lane의 DiscoverySpec에 넣고, discovery는 cache entry에 복사한다. 평상시에는 비어 있다.

평상시 source에는 SQL topology만 있고 member IP 좌표는 없다. Blue/Green 준비가 시작된 뒤 각 lane의 첫 성공 SQL·DNS 회차가 start generation을 만든다. 같은 topology와 member IP 좌표를 한 회차에서 얻지 못하면 start 기준을 완성한 것으로 보지 않는다. 이후 성공 회차는 current generation 전체를 한 번에 바꾸고 start generation은 덮지 않는다.

DNS 대상은 그 SQL 성공 결과가 돌려준 member endpoint뿐이다. 이전 회차에서 사라진 member, start generation에만 남은 hostname과 cluster endpoint를 별도 주기로 계속 resolve하지 않는다. SQL 실패는 직전 성공 generation을 지우지 않으며 새 generation도 게시하지 않는다.

특정 hostname의 같은 회차 resolve가 실패하면 그 실패를 generation에 남기고 그 hostname의 현재 IP 좌표를 만들지 않는다. 표시를 위해 직전 성공 주소를 보존하더라도 원래 성공 시각을 유지해 stale한 과거 값임을 드러내며, 그 값을 현재 이동이나 새 monitor 좌표의 근거로 사용하지 않는다. DNS 실패는 SQL이 확인한 member 부재로 바꾸지 않는다.

관측 좌표는 Blue/Green 단계에 따라 다음처럼 바뀐다. **준비**는 배포를 발견했지만 backend를 아직 바꾸지 않은 구간, **전환**은 target IP를 게시하는 구간, **2차 전환**은 source SQL이 green으로 다시 연결된 뒤 표준 이름으로 돌아가는 구간이다.

```text
평상시 source     current topology의 member 이름
준비 source       current member 이름 + start generation의 blue IP
준비 target       current member 이름 + current generation의 target IP
전환 source       start generation의 blue IP
전환 target       current member 이름 + current generation의 target IP

2차 전환 이름
    source SQL이 green에 다시 연결된 성공 generation
        AND source member IP와 target member IP가 유일하게 같음
        AND 이름 좌표와 target IP 좌표가 같은 ExpectedIdentity에 도달
```

source와 target IP가 여러 member에 겹치거나 current generation의 resolve가 실패하면 좌표는 conflict 또는 stale이다. 인스턴스 수가 같다는 가정이나 역할별 일대일 쌍을 만들지 않는다. source SQL이 green에서 성공하지 못하면 이미 게시한 target IP를 유지한다.

성공한 resolve에서 IP가 바뀌면 새 coordinate와 probe slot을 만든다. Coordinator는 새 generation에서 필요한 좌표 집합과 현재 subscription 집합을 비교한다. 새 좌표를 시작하고, 사라진 좌표의 worker를 동기 종료한 뒤 slot을 삭제하며, 이전 IP의 health를 새 IP에 이어 붙이지 않는다.

1차 전환은 resolve와 monitor가 target 신원을 확인한 IP를 게시한다. 2차 전환은 표준 이름이 과거 blue를 가리키지 않는다는 증거가 더 필요하므로, 같은 generation의 source·target IP가 유일하게 일치하고 이름 좌표와 target IP 좌표가 모두 같은 ExpectedIdentity에 도달해야 한다. 단계 전이는 [bluegreen-scenario.md](bluegreen-scenario.md)에서 설명한다.

## RDS 워커는 하나의 중앙 조회 경로를 운영한다

중앙 RDS 워커는 같은 리전의 관리 대상을 한 회차에서 벌크 조회해 CR별 cache slot으로 나누는 leader 단위 관측 주체다. CR마다 같은 리전 그림을 따로 조회하면 호출량과 관측 시각이 갈라지므로 `Manager` 리더가 하나만 유지한다.

### 평상시 조회의 입력

평상시 RDS 입력은 현재 관리 중인 CR이 가리키는 cluster 식별자의 합집합이다. CR마다 따로 조회하면 같은 리전 그림의 시각이 갈라지므로 첫 단계는 모든 `spec.discovery.clusterName`을 `db-cluster-id` 필터 하나로 전달한다.

```text
DescribeDBClusters
    필터: db-cluster-id = 관리 중인 clusterName 전체
```

같은 클러스터 식별자 목록으로 인스턴스를 조회한다.

```text
DescribeDBInstances
    필터: db-cluster-id = 관리 중인 clusterName 전체
```

두 호출에서 다음 값을 사용한다.

```text
DescribeDBClusters
    DBClusterArn
    DBClusterIdentifier
    Endpoint
    ReaderEndpoint
    Port
    DBClusterMembers[].IsClusterWriter

DescribeDBInstances
    DBClusterIdentifier
    DBInstanceIdentifier
    DBInstanceStatus
    DBInstanceClass
    Endpoint.Address
    Endpoint.Port
    AvailabilityZone
    DbiResourceId
```

`DBClusterArn`은 Blue/Green 배포의 source ARN과 현재 CR을 연결할 때 사용한다. `Endpoint.Address`·`Endpoint.Port`는 target discovery의 연결 재료가 된다. `DBInstanceClass`는 운영 표시와 문제 분석에 보존하지만 topology 판단에는 사용하지 않는다. `AvailabilityZone`은 표시용이 아니라 판단 입력이다. `zone`을 쓴 reader 그룹이 이 값으로 멤버를 고른다(D-87). 클러스터 구성원 목록에는 가용 영역이 없으므로 인스턴스 쪽에서만 읽는다.

`zone` 값은 가용 영역 이름(`ap-northeast-2a`)이다. RDS가 주는 이 field와 노드 label `topology.kubernetes.io/zone`의 값이 같은 문자열이므로 이름과 ID를 맞추는 매핑 조회가 필요 없다(D-88). `ec2:DescribeAvailabilityZones` 호출도, 그 호출에 필요한 IAM 권한도 추가하지 않는다. 노드 label 키는 `spec.pgbouncer.zoneNodeLabel`로 바꿀 수 있고 기본값이 그 label이다. 그룹의 자원 이름은 가용 영역 값이 아니라 사용자가 정한 `additionalReaders` 키에서 나온다.

`zone`은 `additionalReaders` 항목에만 둔다. `additionalReaders`는 기본 reader 그룹 외에 더 만들 reader 그룹을 spec에 선언하는 map이다. writer 그룹은 어느 가용 영역에도 고정하지 않는다(D-89). writer의 가용 영역은 failover로 바뀌므로 고정하면 장애 대응 중에 pod 재스케줄이 끼어든다.

한계도 있다. 가용 영역 이름은 일부 리전에서 계정마다 다른 물리 위치를 가리키므로 데이터베이스와 클러스터가 다른 계정이면 이름 일치가 틀릴 수 있다. 그 경우와 가용 영역 ID label은 지금 지원하지 않는다. 필요해지면 그때 매핑을 넣는다.

`IsClusterWriter`는 운영 메타데이터에 남기지만 실시간 writer 판정에는 사용하지 않는다. 현재 writer의 기준은 `SQL discovery`다. `DbiResourceId`도 이름이 바뀐 뒤 같은 물리 인스턴스였는지 확인하는 감사 정보이며 라우팅 판단에 사용하지 않는다.

`DBInstanceStatus`의 `available`, `deleting` 같은 값은 소문자지만 Blue/Green 배포 상태는 `AVAILABLE`처럼 대문자다. 같은 RDS API 안에서도 표기 규칙이 다르므로 한쪽 상수를 다른 쪽 비교에 쓰지 않는다.

### Blue/Green 조회의 입력

Blue/Green RDS 입력은 관리 중인 원본 cluster ARN의 합집합이다. 배포가 원본과 대상의 관계를 소유하므로 원본 ARN 전체를 `source` 필터로 전달하고 응답에서 대상 조회 사슬을 이어 간다.

```text
DescribeBlueGreenDeployments
    필터: source = 관리 중인 원본 클러스터 ARN 전체
```

응답에서 deployment ID, 상태, 생성 시각과 `Tasks`, 그리고 source·target 인스턴스 관계인 `Relations`를 얻는다. relation 상태 `MISSING_SOURCE`·`MISSING_TARGET`은 배포가 기록한 한쪽 인스턴스가 현재 조회 결과에 없다는 뜻이고, task 상태 `PENDING`·`IN_PROGRESS`·`COMPLETED`·`FAILED`는 RDS가 수행하는 비동기 전환 작업의 진행을 나타낸다.

그 응답의 target ARN 전체로 target cluster를 조회하고, 조회된 target cluster ID 전체로 target instance를 조회한다.

```text
DescribeBlueGreenDeployments
    -> 응답의 target ARN 전체로 DescribeDBClusters
    -> 대상 클러스터 식별자 전체로 DescribeDBInstances
```

이 조회 사슬은 다음 사실을 보충한다.

- deployment ID와 source·target cluster 관계
- target writer·reader endpoint와 port
- target 인스턴스 이름·상태·가용 영역(`zone`을 쓴 그룹의 멤버 선택 입력)
- deployment 상태
- source·target relation과 RDS task 상태

조회 결과 구조는 “API 응답을 얻었는가”, “deployment가 실제로 있는가”, “target 조회 사슬이 완전한가”를 먼저 구분하고 그때만 routing에 필요한 target 좌표를 제공한다. 다음 구조는 이 완전성 경계를 보여 준다.

```go
type BlueGreenObservation struct {
    Checked                 bool
    Exists                  bool
    DeploymentIdentifier    string
    TargetClusterIdentifier string
    TargetWriterEndpoint    string
    TargetReaderEndpoint    string
    TargetPort              int32
    Status                  control.DeploymentStatus
    CreateTime              time.Time
    Tasks                   []control.BlueGreenTask
    Relations               []BlueGreenSwitchoverRelation
    Partial                 bool
}

type BlueGreenSwitchoverRelation struct {
    SourceName string
    TargetName string
    Status     RelationStatus
}
```

`Checked=false`는 조회 결과를 확정하지 못했다는 뜻이다. `Checked=true, Exists=false`일 때만 배포 부재가 사실이다. relation이 가리키는 target 멤버가 실제 target 목록에 없으면 `Partial=true`로 남긴다. 조회는 끝났지만 전체 그림이 아직 맞지 않았다는 뜻이다.

`Relations`는 감사 사실이다. 생성 시점의 `SwitchoverDetails`이므로 이후 원본이나 대상에서 failover가 나면 현재 역할과 달라질 수 있다. 현재 target 역할은 target cluster describe와 직접 probe가 정한다.

metadata 함수가 더 빠른 상태와 target endpoint를 주더라도 deployment ID는 RDS만 제공한다. target 좌표·구성원을 CR collect에 보존하거나 Blue/Green cursor를 열기 전에, metadata가 가리키는 target과 RDS deployment ID의 target cluster가 같은지 확인한다.

중앙 RDS 워커 자체는 관리 중인 CR 하나의 Blue/Green 설정과 무관하게 항상 실행한다. 평상시 클러스터·인스턴스 조회는 모든 등록에 수행하고, Blue/Green 수집이 켜진 등록에 대해서만 배포 조회 사슬을 추가한다.

### 정기 조회와 앞당김은 `RDSWorker` 하나이다

급한 RDS 요구는 별도 워커나 별도 조회 API를 만들지 않고 중앙 워커의 다음 정기 회차를 `Refresh(cr, After)`로 앞당기는 비동기 요청으로 표현한다. 주기와 당김은 같은 조회 사슬, 같은 CR별 cache slot과 같은 `Run` goroutine을 사용한다.

중앙 워커는 leader로 시작할 때 즉시 한 회차를 실행하고 이후 `--rds-api-interval`마다 반복한다. 새 CR을 `Register`할 때도 첫 결과를 5분 뒤까지 기다리지 않도록 같은 워커를 깨운다.

중앙 worker의 **등록 번호(epoch)**는 CR 하나의 cluster ID와 Blue/Green 수집 여부 조합을 식별한다. 같은 등록은 번호를 유지하고, 내용 변경이나 해제 뒤 재등록은 새 번호를 받는다. 회차는 시작 때 번호를 복사해 늦게 끝난 옛 설정의 결과를 막는다.

```mermaid
sequenceDiagram
    participant C as control
    participant T as CR runtime
    participant W as 중앙 RDSWorker
    participant A as RDS API
    participant K as CR별 RDS cache

    C->>T: Decision.RefreshRDS{After}
    Note over T: status 커밋 뒤
    T->>W: Refresh(cr, After)
    W-->>T: 즉시 반환
    W->>W: wanted[cr] = max(기존값, After)
    W->>W: Run을 깨움
    W->>A: managed 전체를 한 회차로 조회
    A-->>W: 전체 페이지 결과
    W->>K: 성공한 CR 몫을 각각 게시
    Note over C,K: 다음 control tick의 Snapshot이 읽음
```

`Refresh`는 결과를 기다리지 않는다. 이미 `LastSuccess.StartedAt > After`인 성공이 있으면 아무 일도 하지 않는다. 그렇지 않으면 CR별 하한을 올리고 용량 1인 `wake` 신호를 보낸다.

`After`는 요청 종류마다 “이 시각 뒤에 시작한 그림이어야 한다”는 의미가 다르다.


| 요청 자리            | 첫 `After`              | 새 성공 뒤 반복                                           | 커서  |
| ---------------- | ---------------------- | --------------------------------------------------- | --- |
| Blue/Green 시작 확인 | metadata 또는 fallback 근거로 Confirm·Suspect cursor를 연 시각 | 확정하거나 취소할 때까지 `LastSuccess.StartedAt`으로 하한을 밂 | 있음 |
| Blue/Green 종료 확인 | 현재 단계가 시작한 `Since` | `COMPLETED` 또는 만료까지 `LastSuccess.StartedAt`으로 하한을 밂 | 있음 |
| old writer 삭제 확인 | SQL 목록에서 old writer 부재를 처음 관측한 시각 | 반복하지 않음. 성공 한 번 뒤 원래 부재 유예를 계속 사용 | 있음 |


old writer의 하한은 writer 전환 단계가 열린 시각이 아니다. 전환 뒤 한참 지나 목록에서 사라질 수 있으므로, 실제 부재 관측보다 전에 시작한 RDS 회차를 삭제 확인 근거로 쓰지 않는다.

CR 하나만 따로 조회하지 않는다. 관리 대상 전체를 한 회차에 조회해도 호출 단계 수가 CR 수에 비례하지 않으며, 별도 회차를 만들면 전역 직렬 실행이 깨진다.

### 반복 요청은 CR별 시작 시각 하한으로 합친다

`Refresh(cr, After)`의 뜻은 “이 시각 뒤에 시작한 성공 회차가 필요하다”이다.

```text
그 CR의 LastSuccess.StartedAt > After
    -> 이미 필요한 결과가 있음. 아무것도 하지 않음

현재 회차가 After 뒤에 시작됨
    -> 그 회차가 요청을 만족할 수 있음
       CR별 하한만 기록하고 새 회차를 시작하지 않음

현재 회차가 없거나 After 전에 시작됨
    -> CR별 하한을 기록하고 중앙 워커를 깨움
```

회차가 도는 중 새 요청이 오면 동시에 다른 회차를 시작하지 않는다. 현재 회차가 끝난 뒤 아직 만족하지 못한 하한이 있으면 전체 조회를 한 번 더 실행한다.

여러 CR이 동시에 요청하거나 한 CR이 100밀리초 틱마다 요청해도, 만족하지 못한 하한들을 다음 전체 회차 하나로 합친다.

요청 번호, 별도 응답 우편함, 대기·완료 상태는 두지 않는다. 결과는 주기 조회와 같은 RDS 캐시에 저장하고, 다음 틱이 시작 시각을 비교해 자기 요청의 답인지 판단한다.

성공한 회차가 끝났다고 `wanted[cr]`을 무조건 지우지 않는다. 다음 조건을 모두 만족한 CR의 하한만 제거한다.

```text
현재 등록 번호 == 회차 시작 때 복사한 등록 번호
AND 그 CR의 결과를 실제 cache slot에 게시함
AND 회차 StartedAt > wanted[cr]
```

실패·타임아웃, 등록 변경으로 버린 결과, 회차가 시작된 뒤 더 높아진 하한은 `wanted`에 남는다. 다음 성공 회차가 그 요구를 만족해야 한다.

### RDS 회차는 전역에서 하나만 실행한다

주기 조회와 앞당긴 조회는 같은 반복 작업 안에서 직렬로 실행한다. 두 회차가 겹치면 같은 CR 캐시에 서로 다른 결과를 쓰고 어느 쪽이 최신인지 다시 판단해야 하기 때문이다.

첫 `Refresh`는 중앙 워커를 즉시 깨운다. 고정된 지연 시간을 두어 요청을 모으지 않는다. 그 뒤 요청은 진행 중인 회차와 CR별 하한으로 자연스럽게 합쳐진다.

### 중앙 RDS 워커가 직렬 회차 상태를 소유한다

중앙 RDS worker는 관리 등록, 당겨진 시각 하한과 현재 회차를 한 수명에서 직렬로 소유한다. 이 상태를 요청별 goroutine으로 흩으면 같은 cache slot에 겹치는 회차가 쓰게 되므로 `managed`, `wanted`와 회차 실행 주체를 하나로 둔다.

아래 구조에서 `api`·`cache`·`cfg`·`limiter`는 RDS 호출과 게시에 필요한 고정 의존이다. 잠금 아래의 `nextEpoch`·`managed`·`wanted`는 등록과 Refresh 요구를, `failures`·`retryAt`은 다음 회차 backoff를, 용량 1인 `wake`는 새 요구가 있음을 Run에 알린다. `rdsRun.scope`는 회차 시작 때 복사한 등록 번호와 조회 범위다.

```go
type RDSWorker struct {
    api     RDSAPI
    cache   *Cache
    cfg     RDSConfig
    limiter *rate.Limiter

    mu        sync.Mutex
    nextEpoch uint64
    managed   map[CRKey]rdsManaged
    wanted    map[CRKey]time.Time
    failures  int
    retryAt   time.Time
    wake      chan struct{}
}

type rdsManaged struct {
    reg   RDSRegistration
    epoch uint64
}

type rdsRun struct {
    startedAt time.Time
    scope     map[CRKey]rdsManaged
}

type RDSRegistration struct {
    Cluster          string
    BlueGreenEnabled bool
}
```

`Refresh`와 `Register`는 잠금 안에서 상태와 하한만 바꾸고 `wake`에 non-blocking 신호를 보낸 뒤 반환한다. 실제 AWS 호출은 `leader-work context`로 도는 Run 하나만 동기로 실행한다. 별도 회차 goroutine, 요청 ticket, Pending·Completed 상태와 응답 우편함은 없다.

이 워커에는 CR별 `Stop()`이 없다. Manager가 leader인 동안 하나가 살고, leader-work context가 취소되면 진행 중 SDK 호출과 호출률 제한 대기가 풀린 뒤 Run이 반환한다. 그 뒤에는 RDS cache를 쓰지 않는다. 정상 종료에서 Lease 갱신을 합류 뒤까지 유지하는 별도 수명은 [operations.md](operations.md#종료와-실행-주체-합류)가 정의한다.

### 페이지를 끝까지 읽은 뒤 한 번만 게시한다

일부 페이지만 게시하면 뒤쪽 cluster나 instance가 사라진 것처럼 보일 수 있다. 그래서 각 조회 단계는 `Marker`와 최대 100개의 `MaxRecords`로 모든 페이지를 임시 결과에 모으고, 필요한 후속 단계까지 끝난 뒤 CR별 완성값만 한 번 게시한다.

페이지 수는 첫 요청 전에 알 수 없다. 한 페이지라도 실패하면 그 회차의 임시 결과 전체를 버리고 직전 성공은 유지한다.

### 호출률 제한은 실제 페이지 호출마다 적용한다

RDS 논리 단계 하나가 여러 HTTP 페이지 호출로 늘어날 수 있으므로 호출률은 단계가 아니라 실제 페이지 요청마다 세어야 한다. 옵션 이름·기본값은 [operations.md](operations.md)의 `--rds-api-per-second` 계약을 따르고, 주기 조회와 앞당긴 조회가 같은 전역 제한을 공유한다.

호출할 차례를 얻지 못하면 회차를 버리지 않고 기다린다. 페이지 수를 미리 모르므로 필요한 호출권을 회차 시작 전에 한꺼번에 확보하지 않으며 몰아 쏘기도 허용하지 않는다.

회차가 전역에서 하나뿐이므로 이 대기는 요청 대기열을 만들지 않는다. 기다리는 주체는 중앙 워커 하나이고 `control` 틱은 기다리지 않는다.

### 실패 뒤 재시도는 RDS 워커가 늦춘다

RDS 회차가 실패했다고 다음 100밀리초 틱이 다시 호출하지 않는다. 중앙 워커가 지수적으로 대기 시간을 늘리고, 그동안 들어온 `Refresh` 요청은 CR별 하한으로 유지한다.

호출률 제한은 회차 안에서 실제 호출 속도를 제한하고, 실패 뒤 대기는 다음 회차를 언제 시작할지를 제한한다. 두 규칙을 하나로 합치지 않는다.

### RDS cache는 마지막 성공을 따로 보존한다

마지막 시도와 마지막 성공을 한 값으로 덮으면 한 번의 실패가 유지 판단에 쓸 직전 그림까지 없앤다. 그래서 CR별 RDS cache slot은 두 시간축을 분리하고 어느 등록으로 얻은 값인지 함께 보존한다.

```go
type RDSEntry struct {
    RegistrationEpoch uint64
    LatestAttempt      RDSAttempt
    LastSuccess        *RDSSnapshot
}

type RDSAttempt struct {
    StartedAt  time.Time
    ObservedAt time.Time
    Duration   time.Duration
    Outcome    RDSOutcome
    Err        string
}

type RDSSnapshot struct {
    StartedAt  time.Time
    ObservedAt time.Time
    FromCache  bool
    Cluster    *RDSCluster
    Instances map[string]RDSInstance
    BlueGreen *BlueGreenObservation
}
```

성공하면 둘을 함께 바꾼다. 실패하거나 타임아웃이면 `LatestAttempt`만 바꾸고 `LastSuccess`를 유지한다.

이전 성공은 현재 구성을 유지하는 데 사용할 수 있지만, 방금 `Refresh`한 새 결과로 취급하지 않는다. `LastSuccess.StartedAt > After`일 때만 그 요청의 근거다.

`RDSOutcome`은 성공, 실패, 조회할 필요가 없었던 `Skipped`를 구분한다. `RDSSnapshot`의 데이터는 성공일 때만 의미가 있다. `FromCache=true`인 값을 다시 게시할 때는 `ObservedAt`을 현재 시각으로 바꾸지 않는다. 캐시 재사용이 낡은 결과를 영원히 Fresh하게 만들면 안 되기 때문이다.

### 등록 번호가 이전 설정의 늦은 결과를 막는다

각 CR을 중앙 워커에 등록할 때 클러스터 식별자와 Blue/Green 수집 여부를 함께 저장한다.

```text
같은 등록을 다시 넣음        등록 번호 유지
등록 내용이 바뀜             등록 번호 증가
등록 해제 뒤 같은 값 재등록   이전 번호를 재사용하지 않고 새 번호
```

RDS 회차는 시작할 때 등록 번호까지 복사한다. 게시 직전에 현재 등록과 다시 비교해 없거나 번호가 다르면 그 CR의 결과를 버린다. `Snapshot` 조립도 캐시 결과의 등록 번호가 현재 값과 일치할 때만 포함한다.

등록 번호가 달라 결과를 버려도 아직 만족하지 못한 `Refresh` 하한은 유지한다. 새 등록의 첫 결과를 받아야 하는 요구까지 지우지 않는다.

결과 게시와 등록 해제는 같은 잠금 구간에서 처리한다. CR 삭제, 소유권 상실 또는 UID 교체 때는 RDS 등록을 먼저 해제하고 그다음 캐시를 지운다. 반대 순서면 진행 중인 회차가 아직 관리 대상으로 남은 CR의 캐시 항목을 다시 만들 수 있다.

## Kubernetes 관측은 실제 게시와 적용을 확인한다

Kubernetes 관측은 Decision이 의도한 값이 아니라 API 서버에 실제로 남은 workload·게시물과 Pod의 적용 응답을 확인하는 근거다. 의도만 보면 부분 실패와 아직 수렴하지 않은 상태를 구분할 수 없으므로 Informer가 유지하는 cache에서 다음을 읽는다.

여기서 Contract는 Manager와 Agent가 공유하는 wire 형식 버전, Desired는 그룹별 최종 목표, Ack는 Pod가 기록한 적용 완료 응답이다. 상세 형식은 [agent-contract.md](agent-contract.md)가 정의한다.

- 그룹별 Deployment의 `generation`, controller가 처리한 `observedGeneration`, 원하는·갱신된·준비된·사용 가능한 Pod 수
- 각 Pod의 UID, 준비 상태, 삭제 중 여부, Deployment revision과 Agent image
- 각 Pod가 실제 적용한 `(Contract, appliedGeneration)` Ack
- 그룹 ConfigMap에 실제로 저장된 Contract별 Desired
- 현재 Manager Pod의 준비 상태, image와 최신 revision 여부

목록 조회가 실패했을 때 빈 목록으로 만들지 않는다. “조회하지 못함”과 “조회했는데 실제로 없음”은 다른 사실이다.

ConfigMap이나 `Ack`를 읽었지만 해석할 수 없는 경우도 값이 없는 상태와 구분한다. 깨진 게시물을 “아직 게시하지 않음”으로 조용히 넘기지 않는다.

`Agent`가 쓰는 상세 상태와 통계 애너테이션은 판단에 사용하지 않는다. 원문 그대로 별도 표시 저장소에 두고 상태 화면에서만 해석한다.

### Kubernetes 조회 자체의 성공 여부를 먼저 기록한다

Kubernetes 관측 결과에는 `Checked`, 오류와 관측 시각을 가장 먼저 둔다.

```text
Checked=false   List 또는 Get을 완료하지 못함
Checked=true    조회를 완료함
```

조회 실패로 비어 있는 맵을 “Deployment가 없음” 또는 “Pod가 없음”으로 읽지 않는다. 해당 틱의 Kubernetes 자원과 게시물 관측이 불완전하다는 사실로 `Snapshot`에 전달한다.

### Deployment와 Pod에서 실제 롤아웃과 적용 대상을 확인한다

Deployment와 Pod 관측은 의도한 사양이 어느 revision의 어떤 Pod까지 실제로 준비됐는지 확인하는 근거다. Deployment 집계만 보면 옛 Pod가 남은 상태를 놓칠 수 있으므로 Pod는 CR·그룹 레이블로 조회하고 Deployment는 그룹별 고정 이름 `<cr>-<g.String()>`으로 읽는다(D-86).

Deployment에서 다음 값을 보존한다.

```text
존재 여부
원하는 Pod 수
갱신된 Pod 수
준비된 Pod 수
사용 가능한 Pod 수
Generation
ObservedGeneration
Agent init·sidecar 이미지
```

Pod에서는 다음을 보존한다.

```text
이름과 UID
준비 상태
삭제 중 여부
생성 시각
현재 Deployment revision에 속하는지
Agent 이미지
Ack 존재 여부와 파싱된 Ack
```

`ObservedGeneration`만으로 롤아웃 완료를 판단하지 않는다. Deployment가 새 Pod 사양을 확인했어도 옛 Pod가 남아 있을 수 있으므로 갱신·준비·사용 가능 수와 Pod 리비전을 함께 본다.

### `Ack`가 없거나 깨진 상태를 따로 표현한다

Pod 애너테이션에 `Ack`가 있어도 파싱에 실패할 수 있다. 이 경우 `HasAck=false`로 두고 zero 값의 `Ack`와 구분한다.

깨진 `Ack`를 “Contract 0, generation 0 적용”으로 읽지 않는다. 해당 Pod가 적용 완료를 보고하지 못한 것으로 판단한다.

### 표시용 애너테이션은 판단 입력과 분리한다

표시용 애너테이션은 PgBouncer의 현재 상태와 누적 통계를 사람이 볼 수 있도록 `Agent`가 남기는 원문이다. 변화가 잦고 토폴로지 권위가 아니므로 `Ack`와 달리 판단 입력에 넣지 않는다. `pgbouncer-aurora.io`는 이 세 애너테이션에 쓰는 이 프로젝트의 API 그룹 도메인이며, 현재 보관 계약은 다음 키를 사용한다.

```text
pgbouncer-aurora.io/ack     파싱해 판단에 사용
pgbouncer-aurora.io/state   원문 그대로 표시 저장소
pgbouncer-aurora.io/stats   원문 그대로 표시 저장소
```

`state`와 `stats`는 `Snapshot`에 넣지 않는다. `stats`의 누적값은 주기마다 변하므로 CR `report`에도 넣지 않는다. 상태 화면이 별도 표시 저장소의 원문을 처음으로 해석한다.

표시 저장소는 관측 캐시와 다르다. 상태 화면이 관측 캐시를 직접 읽어 별도의 writer·reader 판단을 만들 수 없게 한다.

### 그룹 ConfigMap은 실제 게시의 기준이다

그룹 ConfigMap의 Contract별 `Desired`는 각 Agent image가 실제로 읽는 게시 목표다. CR 커서의 `Receipt`만으로는 ConfigMap 쓰기 성공을 증명할 수 없으므로 그룹마다 `<cr>-<g.String()>` ConfigMap을 직접 읽는다. 이름은 `<cr>-writer`·`<cr>-reader`·`<cr>-reader-<키>`다(D-86).

```text
ConfigMap 없음                     아직 게시하지 않음
현행 desired.vN.json key 없음      현행 Contract 목표가 없음
현행 key 파싱 성공                  실제 게시 tuple과 내용
현행 key 파싱 실패                  깨진 현행 게시물
다른 Contract key 존재              cutover 중 보존할 수 있는 opaque payload
```

없음과 파싱 실패를 같은 상태로 만들지 않는다. 현행 key에서 `(Contract, desiredGeneration)`과 주소 목록을 읽어 다음 게시 후보와 비교하고 cursor Receipt를 재생할지 판단한다. Pod의 `(Contract, appliedGeneration)` Ack가 같은 목표에 수렴했는지는 별도로 확인한다. 다른 Contract key는 현재 판단의 wire 입력으로 해석하지 않고, 그 key를 읽는 옛 Pod가 남아 있는지와 cleanup 가능 여부만 판단한다.

key별 게시 시각도 함께 읽는다. 응답 없는 Pod를 회수할 때 Pod 생성 시각과 그 Pod가 읽어야 하는 현재 Contract key의 게시 시각 중 늦은 쪽부터 시간을 잰다.

### 현재 `Manager` Pod가 실제로 준비됐는지 확인한다

현재 리더의 이미지가 자동 Agent 목표가 되려면 그 리더가 최신 rollout의 준비된 Pod인지 확인해야 한다. 옛 리더의 이미지를 목표로 삼아 Agent를 되돌리는 일을 막기 위해 오퍼레이터 자기 Pod와 그 Pod를 만든 ReplicaSet·Deployment 관계를 함께 읽는다.

```text
Pod를 읽고 소유 관계를 확인했는가
Pod가 Ready인가
실제로 실행 중인 이미지가 무엇인가
최신 Deployment revision에 속하는가
```

Agent 교체가 승인됐고 사용자가 Agent 이미지를 고정하지 않았을 때는 현재 리더 `Manager` Pod의 실제 이미지를 목표로 사용할 수 있다. 승인이 없으면 현재 Deployment 이미지를 보존한다. `Manager` 롤아웃 중 옛 리더가 Agent를 옛 이미지로 되돌리지 않도록, 목표를 고를 때 최신 리비전의 Ready Pod라는 조건을 모두 확인한다.

## Agent 교체 벽시계 scheduler는 다음 허가 사건까지 잠든다

Agent 교체 허가는 cron 예정 시각이나 leader startup에서 한 번 생기는 edge다. 매 tick 파싱하거나 polling하지 않고, scheduler가 `{id, source, occurredAt}` 사건을 CR별 runtime에 넘긴다. 이 사건을 언제 소비하는지는 [Agent 교체 설계](agent-upgrade.md)가 정한다.

```text
upgradeWindow 생성·변경 또는 leader startup
          │ cron이면 한 번 파싱
          ▼
최근 도래한 예정 시각과 status.collect.agentApproval.id 비교
          ├─ 이미 처리함 ──> 다음 발생 시각까지 sleep
          └─ 미처리 edge
                 │
                 ▼
          runtime pendingApproval[CR]
                 │ 매 Snapshot에 같은 event 전달
                 ▼
             control Decision
                 │ ApprovalEvent=ConsumeAfterStatus
                 ▼
         status 조건부 commit 성공
                 │
                 └─ runtime latch 소비
```

status 충돌이나 API 오류가 나면 latch를 지우지 않고 다음 tick에 같은 event ID를 다시 넣는다. 승인 target의 준비 조건과 첫 status commit이 남길 값은 [Agent 교체 설계](agent-upgrade.md)가 정한다.

cron event ID는 예정 시각으로 결정적이다. 새 leader는 가장 최근 도래한 예정 시각이 내구 `agentApproval.id`보다 새로울 때만 edge를 복원하고, 그 뒤 다음 발생 시각까지 잠든다. 잘못된 표현식은 기록한 뒤 같은 문자열을 매 tick 재시도하지 않는다. control에는 cron 문자열이나 다음 발생 시각을 넘기지 않는다.

# 관측 결과를 어디에 저장하는가

관측 캐시는 수명과 단일 writer가 같은 사실끼리 묶는 메모리 저장소다. 서로 다른 소스를 한 항목에 합치면 갱신 시각과 소유자가 섞이므로 결과를 다섯 종류로 나눈다.


| 캐시               | 구분 기준              | 저장하는 것                                                                      | 값을 바꾸는 주체                               |
| ---------------- | ------------------ | --------------------------------------------------------------------------- | --------------------------------------- |
| `discovery`      | CR과 lane           | 구성원, 역할, endpoint, 연속 부재. Blue/Green mode는 start/current topology와 member IP 좌표 포함 | 해당 lane의 discovery worker               |
| `probe`          | CR, lane, 인스턴스, 좌표 | `Level`, 최근 `Edge`, 시작·완료 시각                                                | discovery target을 확인하는 `monitor` worker |
| Blue/Green 메타데이터 | CR                 | 양쪽 질의에서 선택한 결과 하나                                                           | 해당 CR의 metadata worker                  |
| RDS              | CR                 | 마지막 시도와 마지막 성공                                                              | 중앙 RDS worker                           |
| Kubernetes       | CR                 | Deployment, Pod, Contract별 `Desired`, `Ack`, `Manager` 상태                    | Kubernetes 관측                           |


캐시는 전역 하나다. CR은 캐시 본체의 필드가 아니라 모든 key에 들어간다. 구현 자료형을 여기서 고정하지 않고, 어떤 범위의 사실이 같은 slot을 공유하는지만 다음처럼 정한다.

```text
전역 관측 캐시
├─ discovery[CR, lane]
│      └─ source와 target을 서로 다른 slot으로 보관
├─ probe[CR, lane, member, coordinate]
│      └─ 같은 인스턴스의 이름 좌표와 IP 좌표도 분리
├─ Blue/Green metadata[CR]
├─ RDS[CR]
└─ Kubernetes[CR]
```

key 집합을 추가하거나 지우는 동작만 잠금으로 보호한다. 각 slot의 관측값은 그 slot을 소유한 worker 하나가 통째로 교체하므로, 여러 writer가 한 결과를 조립하지 않는다.

주기 RDS 조회와 `Refresh`로 앞당긴 조회는 같은 `rds` slot에 쓴다. 따라서 소비자는 “어느 경로가 만든 결과인가”를 구분하지 않고 현재 등록과 시각만 검증한다.



현재 사용하는 클러스터 관측은 `source` lane, Blue/Green 대상 클러스터 관측은 `target` lane에 둔다. 같은 인스턴스 이름이 양쪽에 나타나도 서로 다른 관측으로 유지하기 위해서다.
Blue/Green 모드에서는 두 lane 모두 topology와 member IP 좌표를 자기 discovery worker가 같은 성공 회차의 generation으로 게시한다. actor 하나만 slot을 쓰므로 SQL 결과와 다른 회차의 DNS 결과가 섞이지 않는다.

## 캐시 항목에는 쓰는 주체가 하나다

같은 캐시 항목을 두 워커가 함께 쓰면 서로 다른 관측 회차가 한 완성값처럼 섞일 수 있다. 그래서 항목의 구분 기준을 곧 그 항목을 쓰는 워커의 신원으로 삼는다.

```text
한 CR
한 lane
한 인스턴스
한 좌표
    -> 한 monitor 워커
    -> 한 probe 캐시 항목
```

RDS 조회는 여러 CR을 한꺼번에 가져오지만 중앙 워커 하나가 CR별 항목을 나누어 쓴다. 두 회차도 동시에 실행하지 않으므로 CR별 RDS 항목의 쓰는 주체는 여전히 하나다.

## 항목은 완성된 값으로 통째로 바꾼다

워커가 기존 항목의 필드를 하나씩 고치면 읽는 틱이 일부는 옛 값이고 일부는 새 값인 중간 상태를 볼 수 있다. 따라서 새 항목을 완성한 뒤 참조 전체를 원자적으로 교체한다.

```text
쓰기   이전 항목을 읽음 -> 새 항목 완성 -> 교체
읽기   그 순간의 완성된 항목 하나를 봄
```

한 틱이 읽기 시작한 뒤 워커가 새 값을 게시해도, 이미 읽은 항목은 바뀌지 않는다.

## 자주 바뀌는 항목은 캐시 목록의 잠금 없이 교체한다

관측값 갱신은 worker 수에 비례해 자주 일어나지만 캐시 항목의 추가·삭제는 plan 변경 때만 일어난다. 두 경로가 같은 잠금을 다투지 않도록 맵 구조는 항목 집합 변경에만 잠그고, 이미 만든 항목 값은 원자 참조로 교체한다.

```text
계획 변경 때        맵에 캐시 항목 추가·삭제
관측 결과 도착 때   이미 받은 항목 참조에 새 완성값 저장
```

`monitor` 워커는 시작할 때 자기 `probe` 항목 참조를 받아 이후 맵을 다시 조회하지 않는다. 전환 중 100밀리초마다 결과가 와도 맵 잠금을 반복하지 않는다.

조립은 틱마다 한 번 짧게 맵을 읽어 해당 CR의 slot 참조를 모은다. slot 객체의 신원은 생성 뒤 바뀌지 않고, 그 안의 관측값 참조만 완성된 새 값으로 원자 교체된다. 조립은 현재 참조를 읽은 뒤 Snapshot의 소유 공간으로 필요한 맵·슬라이스·포인터 값을 한 번만 복사한다.

서로 다른 캐시 항목이 같은 시각에 바뀌는 것은 보장하지 않는다. 각 항목 안의 일관성과 한 틱의 `Snapshot` 소유권만 보장한다.

## 연속 조건은 캐시에 누적하고 적용 주체를 나눈다

`probe` 항목은 같은 성공·실패 상태가 이어진 횟수와 최초 시각을 누적한다. `discovery` 항목은 구성원 목록에서 연속으로 보이지 않은 횟수와 최초 부재 시각을 누적한다.

워커와 캐시는 임계값을 알지 않는다. control은 health threshold와 after를 Evidence에 적용해 backend 포함 여부를 정한다. missing threshold와 after는 ObservationPlan에 넣는다. Coordinator는 discovery cache의 Missing count와 since가 두 조건을 모두 만족한 subscription만 종료하며, 임계값 자체를 다시 고르지 않는다.

`Manager`가 재시작하면 이 누적값은 사라진다. 다시 임계에 도달할 때까지 현재 ConfigMap을 유지한다. 재시작을 이유로 인스턴스를 즉시 빼는 것보다 늦게 판단하는 쪽이 안전하다.

## 워커를 멈출 때 캐시 항목도 함께 지운다

discovery generation과 missing 정책에서 빠진 인스턴스의 워커를 멈추고도 마지막 성공 값을 남겨 두면, 더는 확인하지 않는 인스턴스가 계속 정상처럼 보인다.

따라서 워커의 동기 종료와 해당 캐시 항목 삭제를 한 동작으로 처리한다. 종료가 끝난 뒤에는 그 워커가 캐시에 다시 쓰지 않는다는 보장이 있어야 한다.

같은 인스턴스를 같은 주소로 계속 관측하며 주기만 바뀐 경우에는 워커를 다시 시작하면서 기존 캐시 항목을 이어 쓴다. 주소·포트·자격·TLS가 바뀌면 옛 연결의 health를 새 대상에 이어 붙이지 않고 slot을 초기화한다.

# 워커는 연결·소스·슬롯을 분리한다

`SQL discovery`, `monitor`, Blue/Green metadata는 연결, 질문, 결과 저장과 동기 종료라는 공통 경계를 가진다. 다만 discovery는 Blue/Green에서 성공한 SQL 뒤 DNS 한 번을 같은 회차에 이어 실행한다. 이를 별도 worker나 별도 주기로 나누지 않는다.


| 역할               | 아는 것                                               |
| ---------------- | -------------------------------------------------- |
| `link`           | PostgreSQL 연결, 재연결과 연결 수명                          |
| 관측 source        | 연결에 어떤 질문을 하고 여러 응답 중 무엇을 고르는가                     |
| cache sink       | 완료 결과를 slot에 어떻게 누적하거나 교체하는가                       |
| 반복 worker        | monitor·metadata 관측 하나의 주기와 동기 종료                  |
| discovery worker | lane의 SQL 회차와 Blue/Green의 같은 회차 DNS, generation 게시 |


```text
DiscoverySpec
    │ Every=3s · Mode · DeploymentIdentifier
    ▼
lane discovery actor
    ├─ writer·reader link에 SQL 동시 질의
    │
    ├─ 실패 ─────────────> LatestAttempt만 갱신
    │                       DNS 없음 · current generation 유지
    │
    └─ 성공
         ├─ normal ──────> topology 결과 게시
         │
         └─ Blue/Green
              └─ 그 SQL 결과의 hostname DNS 한 번
                     └─ topology와 member IP 좌표를 discovery generation 하나로 게시
```

cache에 값을 넣는 actor는 slot마다 하나다. `probe` sink는 완료 결과가 도착할 때만 `Edge`와 `Level`을 누적한다. Discovery sink는 성공한 SQL 결과가 도착할 때 member 부재 이력을 갱신하고, 완성된 generation을 통째로 교체한다. 실패도 다음 틱이 읽을 수 있도록 시도 결과로 남기되 성공값을 지우지 않는다.

한 회차가 끝난 뒤 `Every`만큼 기다린다. 실행 중 예정 시각이 지나도 밀린 회차를 줄 세우지 않는다. DNS는 SQL 성공이 만든 같은 회차의 단계이므로 별도 예정 시각, 독립 주기와 가속 모드가 없다.

모드나 연결 정보가 바뀌면 `observe.Coordinator.Sync`가 기존 worker를 동기로 끝낸 뒤 새 worker를 시작한다. 같은 deployment에서 준비와 전환 모드만 바뀌면 같은 cache slot과 start generation을 유지한다. deployment, port, database, TLS나 auth가 바뀌면 이전 결과를 새 연결의 근거로 이어 붙이지 않는다.

## PostgreSQL 연결은 워커가 직접 소유하고 유지한다

각 source는 연결 수와 재연결 규칙이 고정되어 있고 워커가 `openedAt`과 교체 시점을 알아야 한다. 공용 pool이 이 수명을 숨기지 않도록 연결은 해당 worker가 직접 소유한다.

```text
discovery worker / lane                    `--postgres-timeout` 한 회차
├─ writer cluster endpoint link ───────┐
├─ reader cluster endpoint link ───────┤ 연결 + SQL
└─ Blue/Green SQL 성공 때만 ───────────┘ 같은 회차의 member hostname DNS

monitor worker / subscription              `--postgres-timeout` 한 회차
└─ instance name 또는 IP link ───────────── 연결 + probe query

Blue/Green metadata worker                 `--postgres-timeout` 한 회차
├─ source cluster link ─────────────────┐
└─ target cluster link ─────────────────┘ 연결 + 함수 query
   target이 생긴 준비모드부터 연결

시간 예산 밖
├─ RDS API와 Kubernetes informer·write
├─ control tick 전체
└─ Agent의 PgBouncer 명령
```

연결을 여는 방법은 `Dialer`, SQL을 실행할 연결의 최소 계약은 `Conn`, 연결별 수명 상태는 `link`가 담당한다.

```go
type Dialer interface {
    Dial(ctx context.Context, target control.DialTarget) (Conn, error)
}

type Conn interface {
    Query(ctx context.Context, sql string, args ...any) (Rows, error)
    IsClosed() bool
    Close() error
}

type link struct {
    target   control.DialTarget
    conn     Conn
    openedAt time.Time
    fails    int
    nextTry  time.Time
}
```

`DialTarget`에는 주소, 포트, 데이터베이스, TLS와 자격증명 위치가 들어간다. 구체적인 `pgx` 설정과 Secret 해석은 `Dialer` 뒤에 머물고, 워커는 연결을 어떻게 여는지 모른다. 연결 하나는 워커 하나만 만지므로 `link`에 잠금이 필요하지 않다.

각 회차는 연결별로 다음 상태 전이를 수행한다.

```text
conn 없음 또는 IsClosed
    └─ now >= nextTry이면 Dial

openedAt + 연결 수명 + jitter 만료
    └─ 기존 Conn.Close
       └─ 같은 회차에서 즉시 Dial

Dial과 source 초기화 성공
    └─ fails=0
       └─ 주기를 기다리지 않고 즉시 관측

Dial 또는 초기화 실패
    └─ Conn.Close
       └─ fails 증가
          └─ nextTry = now + 지수 backoff + jitter
```

`--postgres-connect-interval`은 연결이 조용히 붙들고 있는 옛 DNS 결과와 교체 전 Secret의 최대 수명을 자른다. 만료 시점을 여러 워커가 동시에 맞지 않도록 jitter를 더한다.

연결 또는 쿼리 타임아웃 뒤 드라이버가 연결을 안전하게 재동기화할 수 없으면 그 연결을 닫는다. 다음 회차는 같은 `link.target`으로 다시 연결한다. 재연결 실패의 backoff 상한은 연결 주기이며, 죽은 인스턴스를 쉬지 않고 두드리지 않는다.

연결이 둘인 source는 한 회차 안에서 두 쿼리를 동시에 보낸다. 같은 회차 제한이 둘 전체를 덮고, source가 정한 우선순위로 결과 하나만 sink에 넘긴다.

```text
discovery           writer 응답 우선, 실패하면 reader
Blue/Green metadata target 응답 우선, 실패하면 source
둘 다 실패          완료된 실패 결과 하나
```

두 link를 워커 둘로 나누지 않는다. 따로 돌리면 두 결과의 관측 시각이 어긋나 source 우선순위와 최신성 중 무엇을 따를지 다시 판단해야 한다. 같은 회차에서 동시에 물어야 한 시각 예산 안의 결과로 writer 우선 또는 target 우선 규칙을 적용할 수 있다.

## 한 관측 회차의 시간 제한은 하나다

한 PostgreSQL 관측 회차가 어디서 시작하고 끝나는지 알아야 연결과 쿼리 제한을 따로 더해 실제 대기 시간을 늘리는 오류를 막을 수 있다. 옵션 이름·기본값과 정확한 시간 정의는 [operations.md](operations.md)의 `--postgres-timeout` 계약을 따른다.

`WorkerSpec.Timeout`은 monitor나 metadata 관측 하나에서 연결을 여는 시간과 SQL query 전체를 덮는다. 두 연결에 동시에 질의해도 같은 deadline 안에서 둘을 기다린다.

`DiscoverySpec.Timeout`은 한 discovery 회차의 SQL과, Blue/Green에서 SQL 성공 뒤 이어지는 DNS 단계를 함께 제한한다. SQL은 두 cluster endpoint에 동시에 질의한다. 전체 회차가 끝나야 topology와 member IP 좌표를 한 generation으로 게시하므로 한쪽 단계의 늦은 결과가 다음 회차와 섞이지 않는다.

서버 `statement_timeout`은 추가하지 않는다. 서버와 Manager 양쪽에 별도 시간을 두면 한 관측이 두 제한의 관계에 묶이기 때문이다. 이 경계는 PostgreSQL 관측 worker에만 적용하며, RDS·Kubernetes·control tick·Agent 실행은 각자 소유한 실패와 시간 계약을 따른다.

## `Stop`은 늦은 결과와 연결이 모두 끝난 뒤 반환한다

동기 `Stop()`은 사라진 worker가 뒤늦게 cache에 쓰는 경로를 닫는 종료 경계다. 그래서 진행 중인 회차를 취소하고 `Run`이 모든 연결을 닫은 뒤에만 반환한다.

```text
`observe.Coordinator`가 정지 결정
    └─ worker.Stop()
        ├─ 진행 중 Observe 취소
        ├─ 취소된 결과는 sink.Put 하지 않음
        ├─ 모든 Conn.Close
        └─ done을 기다린 뒤 반환
             └─ observe.Coordinator가 cache slot 삭제
```

따라서 `Stop()`이 반환된 뒤에는 그 워커가 cache에 다시 쓸 수 없다. 중단 때문에 취소된 관측도 `Reachable=false`나 discovery 실패로 기록하지 않는다. 사라지는 워커가 남긴 취소는 실제 데이터베이스 장애가 아니기 때문이다.

# `ObservationPlan`과 discovery 결과가 워커 집합을 정한다

`ObservationPlan`은 control의 판단과 observe의 worker 실행을 가르는 최종 상태형 계약이다. 정책과 실제 member 좌표를 한 계층에서 함께 만들면 observe가 시나리오를 다시 판단하게 되므로, `control`은 모드·주기·임계값만 내보내고 member와 monitor 주소는 discovery generation에서 투영한다.

```text
ObservationPlan
├─ source discovery
│  ├─ cluster endpoint·port·database·TLS·Secret
│  ├─ Mode = normal | bluegreen
│  ├─ Every = 3s
│  └─ DeploymentIdentifier = RDS가 확정한 값 또는 빈 값
├─ target discovery                         Blue/Green일 때만
│  └─ 같은 DeploymentIdentifier
├─ Blue/Green metadata worker               필요할 때 하나
└─ monitor policy
   ├─ 공통 연결 정보
   ├─ Every · Timeout · Lifetime
   └─ MissingThreshold · MissingAfter
```

DNS 주기는 plan에 없다. Discovery mode가 Blue/Green이면 성공한 SQL 회차가 자기 결과의 hostname을 한 번 resolve한다. `control`은 RDS에서 받은 deployment 식별자를 두 lane에 같은 값으로 전달할 뿐, discovery가 그 값을 해석하거나 새로 만들게 하지 않는다.

member 이름, endpoint, IP와 `ExpectedIdentity`는 plan의 판단값이 아니다. `observe.Coordinator`가 완성된 discovery generation을 정해진 규칙으로 투영한 결과다.

`observe.Coordinator`는 plan과 discovery cache를 다음 순서로 맞춘다.

```text
1. plan으로 source·target discovery와 metadata worker 동기화
2. discovery 결과가 게시되면 두 lane의 start/current generation 읽기
3. mode에 고정된 좌표 투영 규칙으로 monitor subscription 생성
   normal source          current 이름
   prepare source         current 이름 + start blue IP
   prepare/switch target  current 이름 + 같은 generation의 target IP
   switch source          start blue IP
   settle source          green에 재연결된 source 성공 generation의 표준 이름
4. 기존 monitor worker 집합과 diff
```

source discovery에서 사라진 member도 다음 조건 중 하나가 참인 동안 endpoint 이름 좌표를 유지한다.

```text
Missing.Count < MonitorPolicy.MissingThreshold
OR
now - Missing.Since < MonitorPolicy.MissingAfter
```

따라서 failover 중 잠시 사라진 이전 writer의 monitor가 즉시 없어지지 않는다. `observe.Coordinator`는 status 커밋 뒤 전달받은 정책값을 적용할 뿐 새 임계값을 고르거나 member 주소를 만들지 않는다.

```text
desired에만 있음                  새 probe cache slot을 만들고 worker 시작
desired와 실행 집합에 모두 있음
  dial target과 spec이 같음         유지
  주기·timeout·수명만 다름           동기 종료 후 같은 slot로 재시작
  port·database·TLS·auth가 다름     동기 종료, slot 초기화 후 재시작
실행 집합에만 있음                  동기 종료 후 probe slot 삭제
```

## `observe.Coordinator`는 계획을 worker 집합으로 투영한다

`observe.Coordinator`는 `control`이 결정한 최종 상태형 계획과 discovery generation 사이를 잇는 observe 계층의 조정자다. 이 역할을 기계적인 투영으로 제한해야 관측 계층이 writer, 시나리오나 임계값을 다시 판단해 `control`과 다른 결론을 내리지 않는다.

runtime은 CR마다 `observe.Coordinator` 하나를 만들고 그 수명을 소유한다. `observe.Coordinator`는 CR status 커밋이 성공한 뒤 `Sync(plan)`으로 정책을 받고, discovery sink가 새 결과를 게시할 때도 깨어난다. 두 입력은 한 실행 loop에서 직렬로 처리하므로 worker map을 여러 goroutine이 동시에 바꾸지 않는다.

control은 mode, 주기와 missing 임계값을 `ObservationPlan`에 확정한다. `observe.Coordinator`는 그 값을 그대로 적용하고 완성된 generation에서 monitor key와 연결 좌표를 투영한다. SQL writer를 고르거나 health 결론을 내리고 Evidence·status·workload를 만드는 일은 `control`과 각 소유 문서의 경계다.

```text
control status commit
        │
        └─ observe.Coordinator.Sync(plan)
                     │
                     ▼
              coordinator loop
                     │
          discovery worker 동기화
                     │
                     ▼
source·target discovery actor
   └─ SQL 성공 + 같은 회차 DNS ───────────> generation 한 번 게시
                                               │ non-blocking wake
                                               ▼
                                        coordinator loop
                                               │ 두 lane generation 투영
                                               ▼
                                  이름/IP monitor worker diff
```

control tick을 한 번 더 거쳐 IP monitor subscription을 만들지 않는다. discovery 결과 게시와 monitor worker 동기화 사이에는 판단이 없기 때문이다.

```text
observe.Coordinator(database/example-pg)
├─ discovery[source] ─────────────> discovery cache[source]
│        └─ current generation + B/G start generation ─┐
├─ discovery[target] ─────────────> discovery cache[target]
│        └─ current generation + start generation ─────┤
├─ bluegreenMetadata ─────────────> metadata cache      │
└─ monitor[{lane,member,coordinate}] <──────────────────┘
         └─────────────────────────> probe cache[같은 key]
```

`observe.Coordinator`는 CR 하나의 plan, 두 lane discovery, Blue/Green metadata와 member별 monitor 집합을 한 실행 loop에서 소유한다. `Sync(plan)`과 discovery generation 게시 알림은 같은 loop로 들어가므로 worker map을 여러 goroutine이 동시에 바꾸지 않는다.

discovery가 완성된 generation을 cache에 게시하면 용량 1의 non-blocking wake를 보낸다. 결과가 여러 번 도착해도 알림을 줄 세우지 않고 최신 generation을 한 번 다시 투영한다. `Sync`도 status 커밋 뒤 전달받은 plan을 복사한 뒤 같은 loop를 깨운다.

hostname 해석 단계는 Blue/Green mode의 source와 target discovery에만 있다. SQL 성공 결과의 hostname을 같은 회차에서 한 번 resolve하며, monitor와 metadata에는 이 단계를 넘기지 않는다. DNS를 위한 별도 worker, cache slot, ticker와 lifecycle은 없다.

중앙 `RDSWorker`는 `observe.Coordinator`에 속하지 않는다. 여러 CR이 공유하고 leader 수명 전체에서 하나만 살아야 하기 때문이다.

`observe.Coordinator.Stop()`은 새 update를 막고, discovery·monitor·metadata worker를 모두 동기로 끝낸 뒤 해당 CR의 cache 항목을 지우고 `done`을 기다린다. CR을 놓을 때는 중앙 `RDSWorker.Unregister(cr)`를 먼저 실행해야 진행 중인 RDS 회차가 지운 slot을 되살리지 않는다.

DNS resolve와 IP monitor는 여전히 다른 동작이다. discovery의 resolve는 hostname을 실제 주소로 바꿔 lane generation의 member IP 좌표를 완성한다. monitor는 그 주소에 PostgreSQL로 연결해 기대한 Aurora 인스턴스가 응답하는지 검증한다. 둘을 같은 결과로 간주하지 않는다.

# 캐시와 CR 상태에는 서로 다른 값을 둔다

관측 결과를 전부 CR에 쓰지 않는다. 자주 바뀌는 값과 재시작을 넘어야 하는 값의 수명이 다르기 때문이다.

## 메모리 캐시에만 두는 값

워커와 함께 다시 만들 수 있고 관측 주기마다 바뀌는 사실은 메모리 캐시에만 둔다. 이를 CR에 쓰면 API 쓰기와 watch 사건이 관측 주기만큼 늘어나고, 값이 같을 때 쓰지 않는 규칙도 무너지므로 다음 값은 내구 상태가 아니다.

- source·target discovery의 current generation, 마지막 결과와 시각
- Blue/Green mode의 current generation에 들어 있는 hostname별 resolve 결과
- RDS의 마지막 관측 결과와 시각
- 주소별 `probe` 결과
- 연속 성공·실패 횟수와 최초 시각
- 최근 60초 `Edge`
- 워커가 관측 중인 대상과 연결 상태


## 방금 관측한 값과 CR에서 되살린 값을 구분한다

워커가 방금 얻은 topology와 member IP 좌표를 포함한 generation은 `live`, CR `status.collect`에서 되살린 Blue/Green start generation은 `cached`로 구분한다.

`cached` 값은 같은 deployment의 변화 전 기준을 복원하고 source blue IP monitor를 다시 시작하는 데만 사용한다. 새 `Manager`는 이 baseline으로 discovery worker를 초기화한 뒤 SQL topology와 성공 회차의 member IP 좌표를 다시 관측한다. 새 구성원, 이름 이동과 새 게시 좌표는 `live` 결과가 확인해야 한다.

CR에는 deployment 식별자와 묶인 두 lane의 start generation, target cluster 연결 정보처럼 재시작 뒤 다시 만들 수 없거나 다른 deployment와 섞이면 안 되는 값만 보존한다. current generation, RDS 원본 결과, `probe` 결과와 메타데이터 함수 결과 전체를 복사하지 않는다.

## 관측 결과의 원본과 판단 사용처를 나눈다

SQL query와 결과 자료는 `observe` 영역에서 정의한다. 이 문서는 그 결과가 cache에 들어가고 `Snapshot`으로 옮겨지는 규칙을 설명한다.

시나리오가 각자 SQL 결과를 읽어 writer·reader를 다시 정하지 않는다. `control`의 정제가 한 번만 기준을 세우고, 시나리오는 정제된 사실을 사용한다.

## CR `status.transition`에 두는 값

`status.transition`은 장애 조치와 Blue/Green처럼 여러 틱에 걸친 전환이 다음 틱에 같은 주도권과 단계를 이어 가게 하는 내구 커서다. 관측에서 다시 유도하면 결과가 흔들릴 때 다른 시나리오로 넘어갈 수 있으므로 다음 신원과 시각을 보존한다.


```text
전환 종류
현재 `phase`와 `step`
전환이 열린 시각
현재 단계가 시작된 시각
종료 시각과 종료 경로
게시할 Desired와 `(Contract, desiredGeneration)`이 담긴 Receipt
```

커서는 다음 틱의 판단 입력이다. 전환이 끝나도 마지막 종료 기록으로 남고, 다음 전환이 열릴 때 교체된다.

## CR `status.collect`에 두는 값

`status.collect`에는 전환 cursor 하나가 끝나도 남아야 하거나, 재시작 직후 같은 의미로 다시 관측할 수 없는 값을 둔다.

- 마지막으로 처리한 Agent 교체 허가 event ID·source·시각·승인 또는 거절 결과
- 승인된 Agent 교체의 approval ID, 승인 당시 정책과 `spec.agent.image` 원문
- 준비가 끝난 Agent 교체의 target image와 Contract
- Contract clean cutover라면 그룹별 고정 Desired와 보존·정리할 ConfigMap key

cutover key 정리는 외부 ConfigMap patch이므로 승인 기록을 먼저 지우지 않는다. 옛 key를 정리한 뒤 다음 Snapshot이 key 부재와 현행 `(Contract, appliedGeneration)` Ack 수렴을 확인해야 한다. 그 확인 뒤에 도는 `topology Receipt 재결속`과 `agentRollout` 삭제는 [Agent 교체 설계](agent-upgrade.md)가 정한다.

RDS의 원본 관측 전체는 저장하지 않는다. 새 Manager가 시작되면 중앙 RDS worker가 즉시 한 회차를 시작한다. 다시 얻는 데 오래 걸리거나 관측만으로 복원할 수 없는 의미만 collect에 둔다.

## CR `status.report`와 `conditions`는 표시만 한다

`status.report`는 단일 reader 목록 대신 그룹별로 역할, 이름, `zone`, 게시 host 목록, `traffic` 값과 그 사유, Deployment·Service 이름을 남긴다. map key는 `g.String()`이고(D-86), `zone`이 없는 그룹은 그 자리를 비운다. `report.health`의 바깥 key는 그룹이 아니라 관측 lane(`source`·`target`)이다.

`status.report`와 `conditions`는 이런 현재 사실과 이유를 사람이 이해하도록 보여 주는 출력이다. 표시가 비거나 잠시 낡았다는 이유로 topology 판단이 바뀌지 않게 다음 판단의 입력에서는 제외한다.

## 실제 게시와 실제 적용은 각각 원래 자원에서 읽는다

내구 커서는 의도와 재생 정보를 보존하지만 외부 쓰기의 성공 자체를 증명하지 못한다. 게시와 적용 수렴은 API 서버에 실제로 남은 ConfigMap과 Pod 응답을 읽고, 각 값의 소유 경계를 다음처럼 나눈다.

```text
ConfigMap Contract key   해당 Contract로 실제 게시된 Desired와 desiredGeneration
Pod Ack                  그 Pod가 실제로 적용한 (Contract, appliedGeneration)
CR Receipt               재시작 뒤 다시 게시할 Desired와 (Contract, desiredGeneration)
```

`Receipt`만 보고 ConfigMap 게시가 성공했다고 판단하지 않는다. `Ack` 대신 Deployment Ready를 사용하지 않는다.

# 틱이 시작되면 `Snapshot`을 조립한다

워커는 틱과 무관하게 캐시를 갱신한다. `control`이 캐시를 직접 읽으면 판단 도중 값이 바뀔 수 있다.

그래서 틱을 시작할 때 다음 값을 `Snapshot` 하나로 복사한다.

```text
병합·검증이 끝난 CR `spec`
`transition` 커서와 `collect`
관측 주기와 시간 제한
`source`·`target` discovery와 두 lane의 start/current generation 및 member IP 좌표
`probe`의 `Level`·`Edge`
Blue/Green 메타데이터
RDS `LatestAttempt`·`LastSuccess`
Deployment·Pod·Contract별 Desired·(Contract, appliedGeneration) Ack
CR별 runtime이 latch한 `AgentApprovalEvent{id, source, occurredAt}` 또는 없음
```

`Snapshot`은 여러 관측을 같은 시각에 수행한 결과가 아니다. 각 관측이 끝난 시각을 그대로 보존한다. 보장하는 것은 조립이 끝난 뒤 그 값이 한 틱 동안 변하지 않는다는 점이다.

## RDS 결과는 현재 등록과 맞을 때만 넣는다

RDS 워커는 CR별 관측 조건이 바뀔 때 등록 번호를 올린다. RDS 결과에도 어느 등록으로 시작한 회차인지 번호가 붙는다.

```text
RDS 결과의 등록 번호 == 이번 틱의 등록 번호   Snapshot에 포함
다름                                             포함하지 않음
```

이 비교는 이전 클러스터 설정을 위해 시작한 RDS 회차가 새 설정의 근거로 들어오는 것을 막는다. 캐시에서 값을 지우지는 않는다. 현재 등록으로 시작한 다음 회차가 같은 자리를 덮는다.

# Evidence는 `control`에서 결정 근거를 만든다

`Evidence`(근거)는 관측 cache의 다른 이름이 아니다. 여러 소스의 결과를 한 틱의 `Snapshot`에서 읽고, 각 결과가 이번 질문에 답할 수 있는지 정제한 뒤, 시나리오가 사용할 판단 근거로 바꾼 것이다. 따라서 Evidence의 계층은 `observe`가 아니라 `control`이다.

```text
Aurora SQL/DNS · instance · RDS · Kubernetes
                    │
                    ▼
             observe worker → cache
                    │
          CR status · 실제 K8s 상태
                    │
                    ▼
                Snapshot
                    │
                    ▼
        control: Evidence 정제
                    │
                    ▼
             시나리오 → Decision
```


| 단계                  | 하는 일                                                         | 하지 않는 일                               |
| ------------------- | ------------------------------------------------------------ | ------------------------------------- |
| `observe`           | 소스가 반환한 원자료, 성공·실패, 관측 시각을 캐시에 기록                            | writer·reader 선택, threshold 판정, CR 쓰기 |
| Snapshot 조립         | cache·CR·Kubernetes 관측을 값으로 복사하고 시각을 보존                      | 소스 우선순위나 시나리오를 결정                     |
| `control`의 Evidence | 원자료를 공통 의미로 읽고 Freshness·기준 상태·충돌·health와 write gate를 한 번 계산 | 외부 시스템 읽기·쓰기, 연결·워커 실행                |
| 시나리오                | Evidence가 만든 writer·reader·Blue/Green 사실로 한 가지 토폴로지 변화를 선택   | 원자료 재해석, 게이트 재계산                      |
| `Decision`·`apply`  | 선택된 변경을 자원과 `Desired`로 옮김                                    | 관측값을 보고 새 판단을 추가                      |


Evidence는 한 틱의 첫 번째 `control` 단계에서 한 번만 만들어진다. Evidence가 끝난 뒤 시나리오는 원본 `Snapshot`이나 cache를 볼 수 없다. 이 경계가 없으면 writer 시나리오와 reader 시나리오가 같은 인스턴스를 서로 다른 health 결과로 보고 같은 틱에 모순된 게시를 만들 수 있다.

## Evidence가 만들어지는 순서

Evidence 정제 순서는 원자료를 합치기 전에 수명과 좌표를 분리하고, 부재·오류·충돌을 판정 전에 보존하기 위한 절차다. 순서를 바꾸면 다른 lane이나 다른 시각의 값을 먼저 합쳐 근거가 없던 사실을 만들어 낼 수 있으므로 다음 단계를 한 번만 수행한다.

1. 틱 시작 시 `Snapshot`을 고정한다. 각 값의 관측 시각, 마지막 성공 시각, 오류와 `Checked` 상태를 버리지 않는다.
2. 소스·대상·lane·인스턴스·좌표별로 결과를 분리한다. 같은 이름이라도 source와 target, 이름 좌표와 IP 좌표는 한 값으로 먼저 합치지 않는다.
3. `미관측`, `관측된 빈 값`, `관측된 음성 결과`, `오류`, `오래된 값`, `진행 중인 요청`을 구분한다.
4. 각 소스가 책임지는 사실만 정규화한다. RDS가 writer처럼 보인다고 SQL writer 권위를 빼앗지 않고, discovery가 IP를 만들었다고 인스턴스가 healthy하다고 보지 않는다.
5. 현재 값과 같은 소스·같은 대상의 비교 가능한 기준 상태를 대조해 `추가`, `삭제 유예`, `역할 변경`, `전환 후퇴` 같은 변화 근거를 만든다.
6. 이번 시나리오에 필요한 근거가 모두 있는지 확인한다. 선택 사항인 RDS 정보가 없다고 SQL 기반 reader 계산까지 막지는 않지만, RDS 신원이 필요한 Blue/Green 전환은 열지 않는다.
7. 시나리오가 읽을 사실, 근거가 부족한 이유, 허용할 외부 변경 범위를 만든다. Evidence는 이 결과를 CR에 직접 쓰지 않는다.

## 관측 결과를 공통 의미로 읽는 법

소스마다 오류와 빈 응답의 모양이 달라도 Evidence는 먼저 “관측했는가”와 “무엇을 답했는가”를 공통 상태로 나눈다. 이 구분이 없으면 조회 실패가 대상 부재로 바뀔 수 있으므로 다음 의미를 사용한 뒤 소스별 규칙을 적용한다.

| 상태        | 뜻                                               | Evidence의 해석                                     |
| --------- | ----------------------------------------------- | ------------------------------------------------ |
| 미관측       | 아직 완료된 결과가 없거나 진행 중인 요청만 있음                     | `Unknown`. 대상이 없다고 하지 않음                         |
| 관측된 빈 값   | 조회는 성공했고 결과에 대상이 없음                             | `Empty`. 대상 부재로 쓸 수 있는지는 소스 규칙에 따름               |
| 관측된 양성 결과 | 대상·상태·좌표가 응답에 있음                                | Freshness와 권위 확인 뒤 `Present`                     |
| 관측된 음성 결과 | 완료된 probe가 unreachable·timeout·read-only 등을 응답함 | 해당 probe가 담당하는 health의 음성 근거. 다른 사실의 부재로 바꾸지 않음  |
| 조회 오류     | 요청은 시도했지만 query·API·DNS 조회를 완료하지 못함             | 보통 `Unknown`. 오류를 empty나 삭제로 바꾸지 않음              |
| 오래된 값     | 과거 성공 결과는 있으나 이번 질문의 허용 시각을 넘음                  | 새 변화의 근거로 사용하지 않음. 기존 구성을 유지할 수 있는지는 시나리오 규칙에 따름 |
| 충돌        | 같은 판단에 필요한 비교 가능한 결과가 서로 다른 답을 냄                | 최신 값이나 다수결을 임의로 고르지 않고 충돌로 기록                    |


`Checked=false`는 “조회했으며 대상이 없다”가 아니라 “이번 회차에 답을 얻지 못했다”는 뜻이다. 반대로 `Checked=true`인 빈 결과는 실제 빈 응답이라는 별도 사실이다. 다만 모든 소스의 빈 결과가 같은 의미를 갖지는 않으므로, Evidence는 이 공통 상태를 소스별 규칙과 함께 해석한다.

## 소스별로 사실을 정제하는 규칙

공통 상태만으로는 어느 소스가 어떤 사실의 권위를 갖는지 정할 수 없다. RDS의 writer 표시나 DNS 성공이 SQL writer 권위와 직접 health를 대신하지 않도록 각 소스의 책임과 실패 경계를 다음처럼 고정한다.

| 소스                              | 이 소스가 정하는 사실                                                   | 성공·부재·오류를 읽는 규칙                                                                                                                                                                               |
| ------------------------------- | -------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| discovery topology              | lane별 현재 클러스터 구성원, reader, writer 후보                           | 성공한 SQL 목록은 membership 비교의 기준이 된다. `MASTER_SESSION_ID` writer 행이 정확히 하나일 때만 writer를 확정한다. query 실패는 unknown이고 부재를 세지 않는다. 성공했지만 writer가 없거나 둘 이상이면 writer를 임의로 고르지 않고 unresolved/conflict로 둔다 |
| Blue/Green discovery generation | source·target member hostname의 시작/현재 topology와 member IP 좌표 | 각 lane의 첫 성공 SQL·DNS 회차를 start generation으로 고정하고, 이후 성공 회차가 current generation 전체를 바꾼다. SQL 실패는 DNS를 실행하거나 새 generation을 게시하지 않는다. resolve 실패는 member 부재가 아니며 그 hostname의 현재 IP 좌표를 만들지 않는다 |
| instance `monitor`·`probe`      | 좌표별 연결 가능 여부, read-only·recovery 상태, 응답한 인스턴스 신원               | 완료된 연결 실패·timeout은 그 좌표의 health 음성 결과다. 아직 probe하지 않았거나 worker가 멎어 결과가 낡은 경우는 unknown이다. monitor는 SQL writer를 새로 고르지 않고, `Fresh` 조건을 만족하는 read-only 응답으로만 writer 게시를 거부할 수 있다                 |
| RDS API                         | 가용 영역(`zone`을 쓴 그룹의 멤버 선택 입력), 인스턴스 수명·삭제 상태, Blue/Green deployment 신원과 원본·대상 관계       | `LastSuccess`만 성공 사실로 읽고 `LatestAttempt`만으로 결정하지 않는다. `Refresh` 요청에는 `StartedAt > After`인 성공만 새 근거로 인정한다. RDS의 writer·상태는 SQL writer 권위를 덮지 않는다                                               |
| Blue/Green metadata 함수          | 전환 직전·진행·후처리·완료 같은 빠른 상태                                       | 함수가 없거나 실패하면 그 세밀한 상태만 unknown으로 둔다. `From`이 같은 lane인 결과끼리만 단계 후퇴를 비교한다. deployment 식별자는 만들지 않고 RDS와 묶일 때만 전환 신원으로 확정한다                                                                       |
| Kubernetes `Informer`           | 실제 Deployment·Pod·ConfigMap Contract key·Pod `(Contract, appliedGeneration)` Ack와 현재 Manager 상태 | List/Get 실패는 빈 resource 목록이 아니라 관측 불완전이다. 성공한 빈 목록만 실제 부재다. 실제 게시물이나 적용 상태가 필요한데 이를 읽지 못하면 외부 변경 gate를 닫는다 |


이 표는 소스마다 다른 의미를 하나의 “confidence 점수”로 뭉개지 않기 위한 규칙이다. Evidence는 가장 최근에 도착한 답, 가장 많은 답, 평균 점수로 권위를 정하지 않는다. 사실별 기준은 [사실마다 기준이 되는 곳](overview.md#사실마다-기준이-되는-곳을-하나로-정한다)에 적힌 단일 권위와 보조 관측의 역할을 따른다.

## 변화는 현재 값과 비교 가능한 기준에서 만든다

현재 Snapshot 하나만 보고는 “새 leader가 생겼다”, “reader가 사라졌다”, “Blue/Green 단계가 후퇴했다”를 알 수 없다. Evidence는 같은 수명과 같은 관측 좌표에서 마지막으로 성공해 비교할 수 있었던 기준 상태를 함께 본다.


| 변화 근거               | 비교하는 기준                                                      | 기준을 갱신하는 규칙                                                                                                                                                                       |
| ------------------- | ------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 구성원 추가·삭제           | 같은 CR·cluster·lane의 직전 성공 `SQL discovery` 목록                 | 성공 회차만 현재 목록으로 교체한다. query 실패는 기준을 지우거나 부재로 세지 않는다                                                                                                                                |
| writer 변경·writer 출현 | 직전 성공 목록의 유일한 writer와 현재 성공 목록의 유일한 writer                   | 이전 값이 실제로 비교 가능할 때만 `changed` 또는 `appeared`를 만든다. Manager 최초 기동처럼 기준이 없으면 현재 writer라는 사실만 만든다                                                                                     |
| health 지속           | 좌표별 `Level`·`Edge`와 이전 probe 결과                              | 완료된 probe 결과만 연속 횟수와 최초 시각에 반영한다. worker stall은 연속 실패가 아니다                                                                                                                        |
| Blue/Green 단계 후퇴    | 같은 target lane에서 직전에 선택한 metadata 상태                         | 답한 lane이 바뀐 결과와 실패로 내려온 결과는 같은 단계의 후퇴로 비교하지 않는다                                                                                                                                   |
| 이름-IP 이동            | 같은 lane의 start generation과 SQL·DNS가 함께 만든 current generation | 성공한 SQL 회차에서 현재 IP 좌표까지 만들어진 hostname만 비교한다. source의 표준 이름으로 돌아갈 때는 source SQL이 green에 다시 연결돼 만든 current generation이 반드시 있어야 한다. SQL 실패나 개별 resolve 실패를 직전 IP로 메워 현재 이동으로 꾸미지 않는다 |
| 게시·적용 수렴            | 현재 Kubernetes의 Contract별 Desired·Pod `(Contract, appliedGeneration)` Ack와 CR transition의 Receipt | 메모리의 이전 Snapshot이 아니라 실제 자원과 내구 커서를 기준으로 한다 |


기준 상태는 CR UID, cluster ID, lane, member와 coordinate에 연결한다. CR을 삭제 후 재생성하거나 관측 등록이 바뀌면 이전 기준을 새 수명에 이어 붙이지 않는다. 재시작 뒤 기준이 사라진 경우에도 현재 관측을 과거 변화로 꾸미지 않는다.

후속 구현 설계는 이 기준을 저장할 cache 항목과 변화 표식을 정해야 한다. 다만 성공하지 않은 결과가 기준을 덮지 않고 Snapshot 사이의 변화를 놓치지 않아야 한다는 불변식은 여기서 먼저 고정한다.

### 예: 이전에 없던 writer가 나타난 경우

writer 출현은 현재 writer라는 사실, 직전 성공 기준과의 변화, 직접 health를 서로 분리해야 하는 예다. 하나의 “새 writer” 상태로 합치면 아직 `monitor`하지 않은 인스턴스를 정상으로 만들 수 있으므로 다음 두 discovery 결과를 따로 비교한다.

```text
직전 성공 discovery      members = [reader-1]
                         writer  = 없음

이번 성공 discovery       members = [reader-1, writer-1]
                         writer  = writer-1
```

이때 Evidence는 다음을 서로 다른 근거로 만든다.

1. 현재 SQL discovery가 `writer-1`을 writer로 보고했다는 `Present` 사실
2. 이전 성공 목록에 없던 구성원이 나타났다는 `MemberAdded`
3. 이전에 비교 가능한 writer가 없었다가 writer가 생겼다는 `WriterAppeared`
4. `writer-1`의 monitor 결과가 아직 없다는 `Unknown`

`writer-1`의 endpoint는 이 Evidence가 새 관측 계획으로 다시 열거하지 않는다. discovery 결과를 게시한 직후 `observe.Coordinator`가 이름 좌표 monitor를 이미 동기화하며, 결과가 나오면 다음 Snapshot이 읽는다.

`WriterAppeared`만으로 monitor health가 정상이라고 결론내리지 않는다. monitor가 아직 없으면 writer의 직접 health는 unknown이고, Fresh한 read-only 응답이면 writer 게시를 거부한다. 반대로 이전 discovery가 실패했을 뿐이라면 이번 값은 현재 writer일 수는 있어도 `WriterAppeared` 변화 근거는 아니다. “없었다”와 “이번에 확인하지 못했다”를 섞지 않는 이유다.

## RDS가 없을 때와 있을 때

RDS는 모든 틱의 필수 입력이 아니다. Snapshot에 RDS 결과가 없다는 사실은 “RDS에 대상이 없다”가 아니라 “이번 틱에서 RDS 사실을 사용할 수 없다”는 뜻이다.


| Snapshot의 RDS 상태                  | Evidence가 할 수 있는 일                               | 막는 일                                          |
| --------------------------------- | ------------------------------------------------ | --------------------------------------------- |
| 결과 없음·등록 번호 불일치·이번 회차 실패          | SQL discovery·monitor만으로 가능한 안정 상태와 가용 영역을 쓰지 않는 그룹의 reader 계산 | RDS의 deployment 신원·삭제 상태가 반드시 필요한 판단과 `zone`을 쓴 그룹의 목록 갱신 보류(D-90) |
| `LastSuccess`는 있으나 `Refresh` 하한 전 | 기존 구성을 유지하고 다른 근거를 계속 정제                         | 해당 `Refresh`를 기다리도록 정의된 전환 단계의 전진             |
| 현재 등록의 `StartedAt > After` 성공     | deployment 신원·원본/대상 관계·RDS 수명 사실을 사용             | SQL writer 권위나 monitor의 직접 health를 RDS 값으로 대체 |
| 성공적으로 “배포 없음”을 응답                 | 현재 Blue/Green 배포가 없다는 사실로 해당 수집 묶음을 정리할 수 있음     | 조회 실패를 배포 없음으로 정리하는 일                         |


진행 중인 Blue/Green의 식별자와 target 묶음이 `status.collect`에 있다면 재시작 뒤 그 내구 사실로 현재 전환을 이어 갈 수 있다. 그러나 `cached` 묶음은 새 deployment나 새 구성원을 발견했다는 `live` 근거가 아니다. RDS가 없는 동안에는 기존 전환의 신원을 보존하는 것과 새 신원을 확정하는 것을 분리한다.

## Evidence가 시나리오에 넘기는 결과

시나리오는 모든 소스가 정상인지 묻지 않는다. 자기 행동에 필요한 근거의 묶음만 묻는다.


| 시나리오                 | 필요한 핵심 근거                                                                                             | 선택 사항이거나 별도 대기하는 근거                              |
| -------------------- | ----------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| 안정 상태의 writer·reader | 성공한 SQL membership, writer 권위, 필요한 monitor health, 현재 게시 상태                                           | RDS 가용 영역 자료는 `zone`을 쓴 그룹만 필요로 하고, 없으면 그 그룹의 목록 갱신만 보류함(D-90) |
| 일반 writer 장애 조치      | 현재 SQL writer, 이전 게시 writer와의 비교, writer 거부권, reader 유예·health 근거                                     | RDS 삭제 확인은 창을 앞당기는 보조 근거일 뿐                      |
| reader 추가·삭제         | 성공한 SQL 목록, member별 health·missing 게이트, 그룹별 현행 `Desired`, `zone`을 쓴 그룹의 가용 영역 자료                                           | 가용 영역 자료가 없어도 `zone`을 쓰지 않은 그룹의 목록은 계산함(D-90) |
| Blue/Green 전환        | RDS deployment 신원, metadata 상태 또는 정해진 대체 근거, 두 discovery lane generation의 member IP 좌표와 monitor, 현재 cursor·Receipt | 빠른 metadata가 없을 때 일부 단계는 monitor·RDS 대체 조건으로 기다림 |
| workload·Agent 수렴    | 현재 Kubernetes 자원, ConfigMap Contract key, Pod `(Contract, appliedGeneration)` Ack, 현행 Contract 정확 일치 | 토폴로지 관측은 workload 자체의 수렴을 대신하지 않음 |


필수 근거가 `Unknown`이거나 같은 권위 안에서 `Conflict`이면 그 근거를 사용하는 외부 변경을 만들지 않는다. 전환 중이면 현재 cursor와 성공한 게시를 유지하고 해당 단계에 머문다. 안정 상태이면 근거가 충분한 그룹만 독립적으로 계산할 수 있다. 보조 RDS 정보가 없는 것처럼 범위가 제한된 불확실성은 전체 틱을 멈추지 않는다. 가용 영역 자료가 없어 한 그룹이 목록 갱신을 보류해도 그 보류는 그 그룹에만 적용되고 다른 그룹의 계산은 그대로 진행한다(D-90). writer 권위·현재 게시·전환 신원이 충돌한 경우에는 그 범위의 변경을 닫는다.

정제는 현재 writer·reader 구성원, 좌표별 health, 연속 횟수와 지속 시간, 게시 host, Blue/Green 신원, 이번 틱의 주도 시나리오와 근거 부족 이유를 한 번 계산한다. 시나리오는 원본 `Snapshot`을 직접 보지 않고 이 결과만 받는다.

## 현재 `writer`는 `SQL discovery`가 정한다

`aurora_replica_status()`의 유일한 `writer` 행을 사용한다. `monitor`가 그 인스턴스에서 읽기 전용 상태를 확인하면 게시를 막지만, 다른 인스턴스를 새 `writer`로 선택하지 않는다.

## 관측 실패와 대상 부재를 구분한다

관측을 끝내지 못한 상태는 대상이 실제로 없다는 증거가 아니다. 둘을 같은 빈 값으로 만들면 일시적인 API 오류가 삭제 판단으로 바뀌므로 `Checked`와 `Exists`를 다음처럼 나눈다.

```text
Checked=false                조회하지 못함   -> 모름
Checked=true, Exists=false   조회했고 없음   -> 부재
Checked=true, Exists=true    조회했고 있음
```

일시적인 API 오류를 대상 삭제로 읽지 않는다. Blue/Green 배포 조회가 실패했을 때 `collect`의 대상 묶음을 지우지 않는다.

## 요청한 RDS 결과인지 시작 시각으로 확인한다

`RefreshRDS.After`는 요청 뒤에 새로 시작한 RDS 그림만 해당 판단의 근거로 인정하는 하한이다. 요청 전에 시작한 회차가 나중에 끝났다는 이유로 새 질문의 답처럼 보이는 일을 막기 위해 성공 결과의 시작 시각을 비교한다.

```text
LastSuccess.StartedAt > After   요청 뒤에 시작한 회차이므로 사용
LastSuccess.StartedAt <= After  요청 전에 시작한 회차이므로 기다림
```

완료 시각은 사용하지 않는다. 요청 순간 이미 진행 중이던 회차는 완료만 나중일 뿐, 데이터는 요청 전의 것이다.

## 같은 인스턴스의 여러 좌표를 한 번만 합친다

Blue/Green 중 한 인스턴스에는 이름과 IP라는 여러 직접 관측 좌표가 있다. 시나리오마다 이 좌표를 합치면 같은 인스턴스가 서로 다른 health로 보일 수 있으므로 정제가 한 번만 합성하고 다음 의미를 넘긴다.

- 데이터베이스 주소 목록에서는 어느 좌표로든 도달할 수 있으면 인스턴스를 사용할 수 있다.
- IP에서 표준 이름으로 돌아가는 2차 전환에서는 이름과 IP가 모두 기대한 인스턴스에 도달해야 한다.

이 합성은 정제에서 한 번만 한다. 각 시나리오가 좌표를 따로 해석하지 않는다.

## 관측 결과를 인정하는 시간은 관측 종류마다 다르다

`SQL discovery`는 Aurora SQL 안에서 5분 조건을 적용하고 Aurora 시계를 사용한다. 기존 구성을 유지할 때는 마지막 성공을 별도 시간 제한 없이 사용하되, 실패한 새 회차로 새 전환을 열지 않는다.

`monitor`는 `Manager` 시계로 낡음을 판단한다. 사용할 수 있는 최대 간격은 워커에 적용된 관측 주기와 회차 제한에 틱 처리 여유 1초를 더해 유도한다.

```text
평상시 monitor   10초 + `--postgres-timeout` + 1초
준비 monitor      1초 + `--postgres-timeout` + 1초
전환 monitor    100밀리초 + `--postgres-timeout` + 1초
```

이 값을 별도 설정으로 노출하지 않는다. 관측 주기나 회차 제한이 바뀌면 함께 바뀌는 유도값이다.

RDS는 일반적인 유지 판단과 `Refresh` 뒤 새 근거 판정을 나눈다. 유지에는 `LastSuccess`를 사용하고, 특정 요청의 답으로는 `StartedAt > After`를 만족한 성공만 사용한다.

## 근거가 부족하다는 상태를 구체적으로 가른다

다음 중 하나가 필요한 판단에 걸리면 근거가 부족하다.

- 모든 `SQL discovery` 연결 또는 쿼리가 실패함
- 성공한 SQL 결과에 유일한 writer가 없음
- 필요한 `monitor` 항목을 아직 관측하지 못함
- `monitor` 결과가 너무 오래 갱신되지 않음
- 새 전환을 시작하는 데 필요한 live 관측이 없음
- Blue/Green 커서의 배포 식별자와 현재 관측이 다른 배포를 가리킴
- 요청한 시각 뒤에 시작한 RDS 성공이 아직 없음

근거가 부족하면 현재 `Desired`를 바꾸지 않는다. 전환 커서가 있으면 그 단계에 머물고, 안정 상태라면 판단 가능한 그룹만 독립적으로 계산한다.

## 게시할 좌표는 그 게시를 만드는 틱에서 고른다

관측된 IP를 후보 상태로 오래 붙들지 않는다. 실제 `Publication`을 만드는 틱의 `Snapshot`에서, 그때 인정된 좌표 중 사용할 host를 고른다.

Blue/Green 전환 중 target 인스턴스가 다른 IP로 다시 떠도 다음 target SQL 성공 회차가 discovery generation을 갱신하고 Coordinator가 새 IP monitor를 동기화한다. 표준 이름으로 돌아갈 때도 source SQL이 green에 다시 연결돼 성공한 discovery generation을 게시해야 한다. 실제 Publication을 만드는 틱은 그때 Fresh한 source 이름 좌표와 target IP 좌표를 고른다.

## reader 목록의 순서는 결정적으로 유지한다

순서가 바뀌면 같은 주소 집합도 다른 `Desired`로 보여 새 세대와 `RELOAD`를 만든다. 그래서 목록은 그룹마다 따로 만들고, 그룹 사이의 순서는 `g.String()` 오름차순으로 고정한다(D-86).

후보는 이번 generation의 reader이고 현재 writer는 항상 제외한다(D-96). 그룹의 목록은 그 후보에서 다음 순서로 뽑는다.

1. 그룹에 `zone`이 있으면 마지막 성공 RDS inventory의 `Instance.AvailabilityZone`이 그 값과 같은 멤버만 남긴다. 가용 영역을 아직 확인하지 못한 멤버는 어떤 그룹에도 넣지 않는다.
2. `include`가 비어 있지 않으면 교집합을 취하고, `exclude`는 항상 차집합으로 뺀다.
3. 그 뒤에 상태 확인 게이트와 정렬, 마지막 남은 주소를 빼지 않는 규칙을 그룹 안에서 그대로 적용한다.

`zone`을 쓴 그룹인데 가용 영역 자료가 없으면 새 목록을 만들지 않고 현행 게시를 유지한다. `zone`을 쓰지 않은 그룹은 가용 영역 자료가 필요 없다(D-90). 재시작 뒤에도 각 그룹의 게시된 host 목록이 그 그룹 배치의 내구 기록이다. 이미 게시된 멤버는 그 기록으로 소속을 알고, 처음 보는 멤버만 RDS 성공을 기다린다.

그룹 안의 새 후보는 인스턴스 이름으로 정렬한다. 전환 창에서 이미 게시된 reader는 그 그룹의 현재 ConfigMap 순서를 유지하고 새 후보만 뒤에 붙인 뒤 중복을 제거한다. PgBouncer 분배는 별도 설정으로 정하며 이 순서에 기대지 않는다.

# 세 가지 게이트가 목록·관측 수명·외부 변경을 제한한다

정제된 사실이 곧바로 게시로 이어지지는 않는다. `health gate`는 주소 목록, `missing gate`는 monitor 수명, `write gate`는 외부 효과 범위를 제한한다. control은 세 gate의 정책과 결론을 한 번 계산한다. missing threshold는 ObservationPlan에 넣고 runtime이 status 커밋 뒤 Coordinator에 전달한다.

## 상태 확인 게이트는 데이터베이스 주소 목록을 바꾼다

한 번의 연결 실패나 지연으로 주소를 제거하지 않는다. 연속 횟수와 지속 시간을 함께 만족해야 한다.

```text
unhealthy =
    연속 실패 횟수 >= unhealthyThreshold
    AND
    최초 실패 뒤 경과 >= unhealthyAfter

recovered =
    현재 unhealthy 상태
    AND
    연속 성공 횟수 >= healthyThreshold
    AND
    최초 성공 뒤 경과 >= healthyAfter
```

이미 정상인 인스턴스에 복구 조건을 적용하지 않는다. 성공과 실패가 번갈아 나오면 어느 조건에도 도달하지 않아 현재 상태를 유지한다.

마지막 남은 reader 주소는 unhealthy여도 제거하지 않는다. 빈 PgBouncer 목록도 연결을 실패시키지만, 회복한 주소가 자동으로 돌아올 길까지 없애기 때문이다.

## 부재 게이트는 `probe` 관측 수명을 정한다

부재 게이트는 성공한 `SQL discovery` 목록에서 사라진 인스턴스의 `probe`를 언제 끝낼지 정하는 관측 수명 규칙이다. 한 회차의 일시적인 누락만으로 monitor를 없애면 이전 writer의 복귀를 확인할 이력과 직접 관측 경로를 함께 잃으므로 횟수와 시간을 모두 확인한다.

`control`은 CR 설정에서 읽은 임계값을 `ObservationPlan.Monitor`에 확정한다. `observe.Coordinator`는 runtime이 status 커밋 뒤 전달한 값을 discovery의 `Missing` 누적에 그대로 적용한다.

```text
missing =
    조회에 성공한 회차에서 연속으로 보이지 않은 횟수 >= missingThreshold
    AND
    최초 부재 뒤 경과 >= missingAfter
```

조회 자체가 실패한 회차는 부재로 세지 않는다. 아직 두 조건을 모두 만족하지 않았으면 discovery에 남은 endpoint에서 같은 monitor subscription을 계속 만든다.

기본 유예 동안 장애 조치로 잠깐 사라진 이전 writer가 돌아오면 기존 worker와 `probe` cache slot에서 복구 조건을 이어 간다. 기본값은 [operations.md](operations.md)가 정한다. 두 조건을 모두 만족하면 `observe.Coordinator`가 worker를 끝내고 slot을 지운다. 그 뒤 다시 발견된 member는 새 slot에서 시작하므로 삭제 전 health 이력을 이어받지 않는다.

상태 확인 게이트는 데이터베이스 주소 목록에 넣고 빼는 것을 정한다. 부재 게이트는 그 인스턴스를 계속 관측할지만 정한다. 주소 목록에서 제외한 인스턴스도 부재 게이트를 통과하기 전까지는 `probe`를 계속한다.

## 쓰기 권한 게이트는 이번 틱의 외부 변경을 제한한다

쓰기 권한 `Gate`는 근거가 불완전한 범위의 외부 효과만 막고 관측과 내구 판단은 계속하게 하는 최종 실행 경계다. 모든 변경을 한꺼번에 막으면 계약 불일치를 고칠 Agent 교체까지 닫힐 수 있으므로 관측과 시나리오 판단을 끝낸 뒤 허용 범위를 나눈다.


| `Gate` 상태          | 허용하는 변경 |
|---|---|
| `Open` | Deployment·Service·PDB, Agent 이미지, Pod 회수, 현행 `Desired` 게시 |
| `AgentCutoverOnly` | 승인 기록에 담긴 그룹의 새 Contract key 추가·보존·안전한 옛 key 정리와 Agent image patch |
| `Closed` | 외부 변경 없음 |

Kubernetes 자원 관측이나 현재 게시물 관측이 불완전하면 `Closed`다. serving Agent의 `Ack.contractVersion`이 `Manager`의 현행 Contract와 정확히 같지 않을 때도 일반 topology 변경을 막는다.

다만 Contract 불일치를 해소할 승인 기록과 그룹별 cutover `Desired`가 있으면 `AgentCutoverOnly`를 사용할 수 있다. 이 gate는 Contract별 key 수명과 승인된 Agent image만 바꾸고 새 topology 단계, 일반 workload 변경과 Pod 회수는 계속 막는다.

게이트는 시나리오가 만든 값을 다른 값으로 고치지 않는다. 허용하지 않는 변경을 `Decision`에서 빼고, `report`에는 무엇이 막혔는지 남긴다.

# 한 틱에서 토폴로지 시나리오는 하나만 판단한다

Blue/Green, writer 장애 조치와 reader 계산은 같은 그룹 ConfigMap에 겹치는 결론을 낼 수 있다. 큰 변화가 작은 변화를 포함하므로 정제가 현재 커서와 관측을 보고 토폴로지 판단의 주도권 하나를 먼저 고른다.

```text
활성 Blue/Green 커서가 있음   Blue/Green 시나리오
활성 writer 커서가 있음       writer 장애 조치 시나리오
둘 다 없음                    reader 목록 계산
```

Blue/Green은 이름이 가리키는 물리 클러스터 전체를 바꾸고, writer 장애 조치는 인스턴스 역할을 바꾸며, reader 시나리오는 목록만 바꾼다. 큰 변화가 작은 변화를 포함하므로 위 순서로 처리한다.

두 시나리오가 같은 틱에서 각자 ConfigMap을 만들지 않는다. reader 목록이 필요한 writer 시나리오는 그룹별 목록을 만드는 공통 계산을 호출한다. 이 계산은 그룹마다 독립이라 `zone`을 쓴 그룹의 가용 영역 자료가 없다고 다른 그룹의 계산이 멈추지 않는다. 창 중에 이미 게시된 주소를 유지할지는 writer 시나리오가 정한다.

Deployment·Service 수렴과 Agent 교체는 topology와 다른 상태 축이다. Contract가 일치하는 일반 Agent 교체는 topology 전환이 열리면 허가만 보존하고 image patch와 Pod 회수를 멈춘다.

Contract가 다르고 승인된 clean cutover가 있으면 순서를 반대로 한다. 새 topology 효과를 멈추고 `AgentCutoverOnly`에서 reader, writer 순서로 Agent를 현행 Contract에 수렴시킨다. 옛 key 부재와 현행 Ack 수렴을 확인한 status commit 뒤에 다음 틱이 저장된 cursor에서 topology 전환을 재개한다.

# `Decision`은 한 틱의 최종 결과다

`Decision`은 판단과 실행 사이를 건너는 한 틱의 불변 결과다. 필요한 외부 상태를 최종 상태형 값 하나에 모아야 runtime과 apply가 시나리오를 다시 해석하거나 서로 다른 순서를 만들지 않는다. 다음 결과를 함께 담는다.


| 결과            | 의미                                                    |
| ------------- | ----------------------------------------------------- |
| `Workload`    | 같은 틱에서 병합한 CR 설정으로 Deployment·Service·PDB를 맞출 수 있는가   |
| `AgentImage`  | 이번 틱에 이미지 변경 권한을 받은 그룹과 이미지                           |
| `Reclaim`     | UID가 여전히 같은 경우에만 삭제할 Pod                              |
| `Publish`     | 그룹별 Contract, `Hosts`, `Port`, `desiredGeneration`과 적용 방법 |
| `Status`      | cursor, collect, report |
| `Observation` | discovery·metadata와 monitor의 관측 정책인 ObservationPlan |
| `RefreshRDS`  | 이 시각 뒤에 시작한 RDS 갱신이 필요하다는 요청 |
| `Gate`        | 이번 틱에 어떤 변경이 허용됐고 왜 제한됐는지 |
| `NextTick`    | 다음 틱까지 기다릴 시간 |
| `ApprovalEvent` | pending 허가 사건을 유지하는 `Retain` 또는 status commit이 성공한 뒤 소비하는 `ConsumeAfterStatus` |


`Decision`은 실행할 명령의 순서 목록이 아니다. 여러 틱에 걸친 순서는 커서의 `phase`와 `step`으로 나눈다. `runtime`이나 `apply`가 시나리오 조건문을 추가해 순서를 다시 판단하지 않는다.

그룹이 `Publish`에 없으면 그 그룹의 ConfigMap을 건드리지 않는다. `Hosts`가 빈 게시도 만들지 않는다. 근거가 없어 게시하지 않는 상태와 빈 주소 목록을 게시하는 상태를 같은 모양으로 만들지 않는다.

# 같은 CR의 틱은 직렬로 실행한다

Kubernetes 변경 알림은 controller-runtime 작업 대기열에서 `Reconcile`을 호출한다. 다음 틱 타이머는 그 대기열 밖에 있으므로 둘이 같은 CR을 동시에 깨울 수 있다.

`runtime`은 `{namespace,name}`마다 실행 단위 하나를 두고 틱을 직렬로 처리한다. 알림이 몰리면 처리하지 않은 알림 하나로 합치고, 현재 틱이 끝난 뒤 한 번 더 현재 상태를 확인한다.

`Reconcile`은 이 실행 단위를 깨우는 역할만 한다. 직접 `Snapshot`을 만들거나 `Decision`을 계산하거나 API를 쓰지 않는다.

## 같은 이름으로 다시 만든 CR은 UID로 구분한다

CR을 삭제하고 같은 namespace와 name으로 다시 만들면 작업 대기열의 key는 같지만 UID는 다르다.

새 UID를 확인하면 이전 CR의 `observe.Coordinator`, 캐시, 커서에 대한 메모리 참조, 타이머와 pending approval latch를 정리하고 새 수명으로 시작한다. 삭제와 생성 알림이 빠르게 이어져도 이전 CR의 관측·전환·허가를 새 CR에 넘기지 않는다.

# 한 틱의 실행 순서

한 CR의 틱은 상태 커밋을 경계로 순수 판단과 외부 효과를 나눈다. 낡은 CR로 만든 판단이 게시나 worker 변경까지 나가는 것을 막고, 커밋 뒤 실패는 다음 틱이 실제 상태에서 이어 갈 수 있게 하려면 다음 순서를 지켜야 한다.
이 목록은 판단·상태 커밋·외부 효과를 포함한 틱 전체의 순서를 정하며, 커밋 뒤 효과의 상세 순서와 부분 실패 복구는 [execution-rendering.md](execution-rendering.md)가 같은 순서를 실행 관점에서 다시 설명한다.

```text
1  현재 CR과 UID 수명 확인
2  CR `spec`을 한 번 병합하고 검증
3  RDS 관측 조건을 등록하고 현재 등록 번호 확정
4  캐시·CR·pending approval edge를 `Snapshot`으로 조립
5  `Decision`을 정확히 한 번 계산
6  그룹 ConfigMap의 Contract key 전체를 읽어 게시 후보와 desiredGeneration 사전 확인
7  CR UID·resourceVersion 확인, 바뀐 `status` 조건부 커밋
8  commit 성공과 `ConsumeAfterStatus`가 함께 있으면 approval latch 소비
9  Deployment·Service·PDB 일반 수렴
10 cutover면 새 Contract key 추가, 옛 key 보존
11 허가된 Agent 이미지 반영
12 그룹별 현행 `Desired` 게시
13 cutover 수렴을 확인한 그룹의 옛 key 정리
14 `Decision.Reclaim`의 Pod를 UID 확인 뒤 회수
15 `ObservationPlan` 동기화. 이후 discovery 결과마다 monitor 집합 즉시 동기화
16 필요한 RDS 갱신 요청
17 `Decision.NextTick`으로 다음 틱 예약
```

## RDS 등록이 `Snapshot`의 RDS 수명을 가른다

RDS 등록 번호는 어떤 CR 관측 조건으로 시작한 회차인지 나타내는 수명 식별자다. 이 경계가 없으면 이전 클러스터 설정으로 시작한 결과가 새 `Snapshot`의 근거로 섞일 수 있다. 따라서 CR의 클러스터 식별자나 Blue/Green 수집 여부가 바뀐 틱은 등록 번호를 먼저 확정하고, 조립은 그 번호와 일치하는 RDS 결과만 넣는다.

CR을 더 이상 관리하지 않을 때는 RDS 등록을 먼저 해제한 뒤 캐시를 지운다. 반대 순서면 아직 관리 대상으로 남은 RDS 회차가 방금 지운 캐시 항목을 다시 만들 수 있다.

## 게시 후보를 상태 커밋 전에 확인한다

게시 후보 사전 확인은 새 Decision을 실행하기 전에 실제 ConfigMap의 소유권·Contract별 key·desiredGeneration·byte가 읽은 상태와 맞는지 확인하는 경계다. 같은 내용의 generation을 불필요하게 올리거나 다른 소유자의 게시를 덮지 않도록 현재 CR UID가 소유한 key 전체를 읽는다. 현행 key만 해석하고 cutover 중 옛 key는 opaque byte로 보존하며, 이 단계에서는 아무것도 쓰지 않는다.

같은 내용이면 기존 세대와 실제 바이트를 유지할 수 있고, 이미 더 높은 세대가 있거나 소유자가 다르면 오래된 판단을 버릴 수 있다.

## 상태 커밋이 외부 변경보다 먼저다

상태 쓰기는 “이 판단을 만들 때 읽은 CR이 아직 현재인가”를 API 서버에 묻는 조건부 쓰기다. 처음 읽은 UID와 `resourceVersion`이 바뀌었으면 충돌 또는 부재로 실패한다.

이때 새 CR을 다시 읽어 옛 `Decision`을 억지로 쓰지 않는다. 그 틱을 버리고 다음 틱이 새 관측으로 판단한다.

ConfigMap을 먼저 게시하면 낡은 주소가 `Agent`에게 전달된 뒤 커서 저장이 실패할 수 있다. 다음 틱은 그 게시를 시작한 이유와 재생할 내용을 알 수 없게 된다.

## plan으로 정하는 워커 변경은 상태 커밋 뒤에 한다

CR status를 커밋하지 못한 `Decision`의 `ObservationPlan`으로 discovery·metadata worker를 움직이면 다음 틱이 자기가 시작한 적 없는 관측 결과를 본다. 한 틱 늦어도 다음 틱이 같은 계획을 다시 만들 수 있으므로 먼저 움직일 이유가 없다.

status 커밋 뒤 전달한 plan으로 discovery worker를 시작한 뒤에는 새 discovery 결과가 나올 때마다 `observe.Coordinator`가 monitor 집합을 바로 맞춘다. 이는 이미 전달받은 monitor 정책에 완성된 member generation을 투영하는 동작이지 새 판단이나 plan 변경이 아니다. Deployment·Service 반영이나 게시가 실패해도 워커 집합은 이 계획과 최신 discovery 결과에 맞춘다. 관측을 멈추면 다음 판단과 복구에 필요한 근거가 사라진다.

## RDS 갱신 결과는 다음 틱이 읽는다

RDS 왕복은 전환 중 여러 control tick보다 길어 같은 틱에서 기다리면 CR의 직렬 판단 전체를 막는다. 따라서 `Decision.RefreshRDS`가 있으면 runtime이 중앙 RDS 워커에 `After`를 전달하고 즉시 반환한다. 결과는 RDS 캐시에 들어가며 다음 틱의 `Snapshot`이 읽고, 같은 틱에서 `Decision`을 다시 계산하지 않는다.

## 다음 틱 간격은 `Decision`이 정한다

`Decision.NextTick`은 control이 현재 모드에 맞게 고른 다음 판단 간격이다. 기본값과 모드별 시간은 [operations.md의 Tick과 관측](operations.md#tick과-관측)이 소유하며, runtime은 왜 그 간격인지 해석하지 않고 받은 값을 그대로 예약한다.

source와 target discovery는 전환 중에도 3초를 유지한다. Blue/Green에서는 성공한 SQL 회차마다 그 결과의 hostname을 한 번 resolve한다. 별도 DNS 주기나 가속은 없으며 SQL 실패 시 새 discovery generation을 게시하지 않고 직전 성공 generation을 유지한다.

# 같은 상태의 두 번째 틱은 멱등이다

같은 CR, 같은 관측 사실과 같은 실제 Kubernetes 상태로 다시 판단해도 결과는 같아야 한다.

두 번째 틱에도 `Snapshot` 조립, `Decision`, 게시 후보 확인과 상태 조건 확인은 수행할 수 있다. 그러나 다음 값은 바뀌지 않는다.

```text
CR 상태 내용
Deployment·Service·PDB
Deployment 세대와 롤아웃
그룹 ConfigMap의 Contract별 Desired byte·desiredGeneration·게시 시각
Agent 설정 파일
PgBouncer `RELOAD`·`PAUSE`·`KILL_CLIENT`·`RESUME`
이미 같은 `(Contract, appliedGeneration)`을 보고한 Ack
```

판단을 다시 하는 것과 외부 상태를 다시 흔드는 것은 다르다.

# 실패한 위치에 따라 남는 것이 다르다

실패 경계는 한 틱이 중간에 멈췄을 때 이미 커밋된 상태와 아직 실행하지 않은 효과를 구분한다. 앞에서 성공한 API 요청을 되돌리면 실제 클러스터와 내구 커서 사이에 새로운 불일치가 생기므로, 다음 틱이 실제 상태를 읽고 같은 최종 상태로 계속 맞추는 것을 복구 원칙으로 삼는다.

| 처음 실패한 위치                             | 남는 것                       | 실행하지 않는 것                           | 다음 처리                           |
| ------------------------------------- | -------------------------- | ----------------------------------- | ------------------------------- |
| CR 병합 또는 `Decision` 구조의 치명적 오류        | 외부 변경 없음                   | 상태·Deployment·Service·게시·워커 변경·다음 틱 | `Manager` 오류로 드러냄               |
| 게시 후보 사전 확인 실패                        | 읽은 실제값뿐                    | 상태와 모든 외부 변경                        | 같은 틱에서 다시 읽지 않고 다음 틱            |
| 상태 충돌·부재·기타 상태 쓰기 오류                  | 메모리에 준비한 값과 pending approval latch 유지 | Deployment·Service·게시·워커 변경·RDS 요청  | 같은 event ID와 새 관측으로 다음 틱 재판단 |
| cutover key 추가 뒤 image patch 오류           | 커밋된 승인과 옛·새 Contract key      | 다음 그룹과 옛 key 정리. topology 효과도 계속 막음 | 옛 Pod는 옛 key로 serving, 같은 image patch 재시도 |
| Deployment·Service 반영 중 오류            | 커밋된 상태와 앞에서 성공한 API 요청     | 남은 workload·Agent image·`Desired`·Pod 회수. 되돌리기는 하지 않음 | 워커 동기화·RDS 요청·다음 틱 뒤 실제 상태에서 계속 |
| writer 그룹 ConfigMap 게시 성공 뒤 reader 그룹 게시 실패 | 커밋된 상태와 writer 그룹 게시          | 남은 reader 그룹 게시·Pod 회수. writer 그룹 되돌리기와 같은 틱 재시도는 안 함 | 워커 동기화·RDS 요청·다음 틱 뒤 양쪽 실제값 확인  |
| 리더 취소                                 | API 서버가 이미 반영한 요청은 남을 수 있음 | 취소 확인 뒤 새 외부 변경과 타이머                | 다음 리더가 실제 상태에서 계속               |


앞에서 성공한 API 요청을 되돌리지 않는다. 다음 틱이 실제 Kubernetes 자원을 읽고 같은 최종 상태의 나머지를 계속 맞춘다.

상태 요청이 API 서버에서 반영된 직후 호출한 쪽이 타임아웃을 볼 수도 있다. 이전 리더는 성공 여부를 추측해 다음 ConfigMap을 게시하지 않는다. 다음 리더나 다음 틱이 CR 상태와 실제 자원을 다시 읽는다.

프로세스 메모리의 cache, Snapshot, Decision, 게시 준비값과 timer를 재생하지 않는다. 재시작 뒤 판단의 기준은 CR cursor·collect, 실제 Deployment·Service·ConfigMap Contract key와 Pod `(Contract, appliedGeneration)` Ack다.

# 검토한 다른 실행 방식

## 모든 관측을 한 반복문에서 실행하는 방식

느린 RDS 또는 인스턴스 하나가 나머지 관측과 판단 전체를 막는다. 관측 주기도 100밀리초부터 5분까지 달라 하나의 주기로 묶을 수 없으므로 이 방식은 채택하지 않는다.

## 관측 워커가 CR 상태를 직접 쓰는 방식

워커가 자기 결과를 CR에 쓰면 자기가 만든 변경 알림으로 다시 틱을 깨우고, 관측 시각과 판단 시각이 갈라진다. 이 증폭과 시각 분리를 피하려고 CR을 쓰는 주체는 control 틱 하나로 제한한다.

## RDS를 CR마다 따로 조회하는 방식

RDS 조회는 관리 대상을 필터 값으로 묶을 수 있다. CR마다 호출하면 CR 수만큼 계정 호출량이 늘고 같은 리전 그림을 서로 다른 시각에 여러 번 만들기 때문에 중앙 회차 하나를 사용한다.

## RDS 앞당김을 같은 틱에서 기다리는 방식

RDS 왕복은 전환 중 여러 틱보다 길다. 기다리면 한 틱이 외부 API 지연에 묶이고 `Decision`을 같은 틱에서 다시 계산해야 하므로 요청만 보내고 다음 틱이 결과를 읽는다.

## RDS 요청별 번호와 응답 우편함을 두는 방식

주기 조회와 앞당긴 조회가 같은 전체 그림과 같은 캐시를 사용한다. `After` 하한과 `StartedAt` 비교만으로 요청 뒤 결과인지 구분할 수 있어 별도 상태 기계를 두지 않는다.

## 관측 결과를 CR에 별도 최종 정상값으로 복사하는 방식

근거가 부족할 때 아무것도 게시하지 않으면 실제 그룹 ConfigMap이 그대로 남는다. 같은 주소 목록을 CR에 다시 저장하면 기준이 둘이 되어 어긋날 수 있으므로 실제 자원과 내구 커서를 기준으로 삼는다.

## 상태 충돌 뒤 같은 틱에서 새 CR을 읽어 다시 쓰는 방식

`Decision`은 옛 `Snapshot`으로 만든 값이다. CR만 새로 읽어 그 결정을 쓰면 새로운 설정과 오래된 관측을 섞으므로 충돌한 틱은 버리고 다음 틱이 새 `Snapshot`으로 다시 판단한다.
