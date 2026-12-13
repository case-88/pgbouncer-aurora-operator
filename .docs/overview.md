# pgbouncer-aurora-operator 설계

장르: 설계 · 수명: 구조가 바뀔 때

## 목차

- [무엇을 해결하는가](#무엇을-해결하는가)
- [CR은 원하는 PgBouncer와 현재 상태를 잇는다](#cr은-원하는-pgbouncer와-현재-상태를-잇는다)
- [전체 구조](#전체-구조)
  - [관측 worker의 결과가 다음 Snapshot으로 돌아온다](#관측-worker의-결과가-다음-snapshot으로-돌아온다)
  - [runtime은 한 tick의 판단과 실행을 직렬화한다](#runtime은-한-tick의-판단과-실행을-직렬화한다)
  - [중앙 RDS worker는 모든 CR이 공유한다](#중앙-rds-worker는-모든-cr이-공유한다)
  - [`observe`는 외부 사실을 모은다](#observe는-외부-사실을-모은다)
  - [조립은 한 틱의 `Snapshot`을 만든다](#조립은-한-틱의-snapshot을-만든다)
  - [`control`은 `Snapshot`에서 Evidence를 만들고 판단한다](#control은-snapshot에서-evidence를-만들고-판단한다)
  - [`apply`는 `Decision`을 Kubernetes 자원으로 옮긴다](#apply는-decision을-kubernetes-자원으로-옮긴다)
  - [`Agent`는 정해진 내용을 실행한다](#agent는-정해진-내용을-실행한다)
- [책임 경계는 코드 검사와 함께 지킨다](#책임-경계는-코드-검사와-함께-지킨다)
- [`Manager`가 사용하는 관측](#manager가-사용하는-관측)
  - [`SQL discovery`](#sql-discovery)
  - [`monitor`와 `probe`](#monitor와-probe)
  - [RDS 조회](#rds-조회)
  - [Blue/Green 메타데이터 함수](#bluegreen-메타데이터-함수)
  - [Blue/Green discovery의 SQL·IP generation](#bluegreen-discovery의-sqlip-generation)
  - [Kubernetes 관측](#kubernetes-관측)
- [사실마다 기준이 되는 곳을 하나로 정한다](#사실마다-기준이-되는-곳을-하나로-정한다)
- [어떤 값이 어디에 남는가](#어떤-값이-어디에-남는가)
  - [`Manager` 메모리에만 두는 값](#manager-메모리에만-두는-값)
  - [CR 상태에 남기는 값](#cr-상태에-남기는-값)
  - [실제 게시와 적용은 원래 자원에서 읽는다](#실제-게시와-적용은-원래-자원에서-읽는다)
- [어떤 실행 주체가 계속 동작하는가](#어떤-실행-주체가-계속-동작하는가)
- [리더와 재시작](#리더와-재시작)
- [이 설계가 끝까지 지키는 약속](#이-설계가-끝까지-지키는-약속)
- [규칙을 어디에서 강제하는가](#규칙을-어디에서-강제하는가)
- [이어서 읽을 문서](#이어서-읽을-문서)

이 문서는 처음 온 독자가 오퍼레이터의 문제, 구성요소, 데이터 흐름과 책임 경계를 한 이야기로 읽는 입구다. Aurora 관측에서 PgBouncer 적용까지 따라가면 무엇이 판단하고 무엇이 실행하는지, 결과가 어디에 남는지 알 수 있다.

직접 구현하려면 [튜토리얼](../.blueprint/tutorial/README.md)에서 시작한다. 이 문서는 구현 중 필수로 읽을 문서가 아니다.

# 무엇을 해결하는가

PgBouncer는 애플리케이션의 PostgreSQL 연결을 받아 적은 수의 server connection으로 모으는 연결 풀러다. Aurora PostgreSQL은 writer 하나와 reader 여러 개의 역할이 장애 조치, 증감, 인스턴스 장애와 Blue/Green 전환에 따라 바뀌는 관리형 PostgreSQL이다.

이 오퍼레이터의 출발점은 **Aurora reader endpoint 하나를 PgBouncer backend로 넣는 것만으로는 reader 전체를 명시적으로 활용할 수 없다는 문제**다.

```text
PgBouncer [databases]
  host = <Aurora reader endpoint 하나>
                  │
                  ▼
       이름을 해석한 시점의 주소
                  │
                  ▼
       그 주소로 만든 server connection
```

PgBouncer는 Aurora reader endpoint가 가리키는 실제 reader inventory를 직접 열거하지 않는다. 해석 시점에 얻은 주소와 이미 열린 server connection에 머물 수 있으므로, endpoint 뒤에 reader가 여러 개 있어도 각 인스턴스가 명시적인 backend 후보가 되지 않는다. Aurora reader 증감·장애·DNS 변경도 PgBouncer의 기존 server pool을 곧바로 현재 reader 전체로 다시 만들지 않는다.

그래서 오퍼레이터 프로세스인 `Manager`가 SQL로 Aurora 구성원을 발견하고, 각 인스턴스 주소에 직접 연결하는 `monitor`로 사용할 수 있는 reader만 확인한 뒤, **reader 인스턴스 hostname 전체를 comma-separated host list로 게시한다.**

`health gate`는 monitor 결과가 연속으로 정상 또는 비정상이었던 횟수와 시간을 보고 주소를 backend 목록에 넣거나 뺀다. `missing gate`는 SQL 구성원 목록에서 사라진 인스턴스를 언제 더 이상 monitor하지 않을지 정한다. 두 gate의 임계값과 판정 규칙은 [observation-control-execution.md의 세 가지 gate](observation-control-execution.md#세-가지-게이트가-목록관측-수명외부-변경을-제한한다)에 있다.

```text
SQL discovery             [reader-1, reader-2, reader-3]
       │ health·missing gate
       ▼
정렬된 reader host list   reader-1,reader-2,reader-3
       │
       ▼
PgBouncer [databases]
  host = reader-1,reader-2,reader-3
  load_balance_hosts = round-robin
  server_round_robin = 1
       │
       ▼
새 server connection을 reader 목록에 round-robin으로 분산
기존 server connection도 LIFO 한쪽 쏠림 대신 round-robin으로 재사용
```

PgBouncer의 공식 설정도 comma-separated `host` 목록은 새 연결 대상을 round-robin으로 고르고, `server_round_robin=1`은 이미 만들어진 server connection을 균일하게 재사용하기 위한 값이라고 설명한다. 이 오퍼레이터는 그 기능에 넘길 **정확한 현재 목록**을 만드는 주체다. ([PgBouncer host와 `load_balance_hosts`](https://www.pgbouncer.org/config.html#load_balance_hosts))

Writer도 cluster endpoint를 최종 backend로 두지 않는다. `SQL discovery`가 확정하고 `monitor`가 거부 여부를 확인한 현재 writer 인스턴스 이름 하나를 게시한다. 따라서 이 제품이 바꾸는 것은 endpoint DNS가 아니라 PgBouncer가 사용할 명시적인 backend host 목록이다.

애플리케이션이 들어오는 client routing과 PgBouncer가 Aurora로 나가는 database routing은 분리한다. 읽기 경로에는 편입한 reader 그룹들의 Pod를 함께 고르는 대표 Service 하나를 두며 이름은 `<cr>-reader`다. 편입은 그 그룹의 Pod를 대표 Service가 함께 고르게 하는 것이다.

```text
애플리케이션 쓰기 연결
    -> example-pg-writer Service
    -> writer 그룹 PgBouncer Deployment
    -> 현재 Aurora writer 인스턴스

애플리케이션 읽기 연결
    -> example-pg-reader Service (대표 Service)
    -> 그룹 Service · reader 그룹 PgBouncer Deployment
    -> 그 그룹의 현재 Aurora reader 인스턴스 목록
```

PgBouncerGroup은 PgBouncer 워크로드 한 벌의 신원이다. Role은 그 그룹이 지는 의무를 정하고, Name은 같은 역할 안에서 그룹을 나눈다. 그룹 집합은 spec만으로 결정한다. `additionalReaders`는 기본 reader 그룹 외에 더 만들 reader 그룹을 spec에 선언하는 map이고, 그룹은 writer 그룹 하나, `reader.enabled`일 때의 기본 reader 그룹 하나, `additionalReaders` 키마다의 reader 그룹 하나씩이며 추가 reader 그룹은 최대 4개다. 그룹마다 Deployment·Service·ConfigMap·PDB와 게시할 backend host 목록이 하나씩 있고, Aurora 구성이나 역할이 바뀌어도 이 자원들은 그대로 남는다. 대표 Service `example-pg-reader`는 기본 reader 그룹을 늘 포함하고, 기본 reader 그룹도 편입한 그룹도 없으면 만들지 않는다.

그룹마다 ConfigMap에는 현행 `Contract`별 key가 있다. Contract는 Manager와 Agent가 공유하는 wire 형식의 정확한 버전이며, key의 `Desired`는 그 그룹의 최종 목표 설정이다 — writer 그룹은 확정된 인스턴스 이름 하나를, reader 그룹은 자기 그룹의 comma-separated host list를 담는다. reader 그룹의 목록에 writer를 함께 넣는 것과 reader가 하나도 없을 때 writer로 대체하는 것은 기본 reader 그룹에서만 한다. 추가 reader 그룹은 사용자가 멤버를 선언한 그룹이라 쓸 후보가 없으면 게시하지 않고 현행 목록을 유지한다. clean cutover와 Agent 교체는 reader 그룹을 키 정렬로 돌고 writer 그룹을 마지막에 둔다. 각 Pod의 `Agent`는 자기 그룹의 Desired를 PgBouncer 설정과 명령으로 적용한다. wire 형식과 적용 완료 조건은 [agent-contract.md](agent-contract.md)가 정한다.

따라서 reader 증감, 일반 failover와 Blue/Green은 Pod template이나 Service selector를 바꾸는 사건이 아니다. spec이 정한 client 경로 뒤의 backend host 목록만 안전하게 바꾸며, topology 변화만으로 Pod rollout을 만들지 않는다.

# CR은 원하는 PgBouncer와 현재 상태를 잇는다

사용자는 Kubernetes의 `PgBouncerAurora` CR(Custom Resource, 사용자 정의 리소스) 하나에 관리할 Aurora와 구축할 PgBouncer를 선언한다.

`spec`은 사용자가 쓰는 입력이다. Aurora 접속 정보, Secret, writer·reader PgBouncer의 workload·Service 설정과 토폴로지 대응 정책을 담는다. Manager는 이 값을 병합하고 검증한 뒤 관측과 함께 판단한다.

`status`는 Manager가 쓰는 결과이며 네 갈래로 나뉜다.

- `transition`은 진행 중인 전환의 종류·단계·시작 시각과 이미 끝난 종착 기록을 보존하는 cursor다.
- `collect`는 특정 전환 cursor보다 오래 보존해야 하는 Blue/Green 배포 묶음과 Agent 교체 허가·진행 상태를 담는다.
- `report`는 사람이 읽을 현재 판단을 보여 준다.
- `conditions`는 Kubernetes 표준 상태 형식으로 수락 여부와 준비 상태를 보여 준다.

`transition`과 `collect`만 다음 틱의 판단 입력으로 다시 사용한다. schema와 field 정의는 [configuration.md의 status와 공개 입력의 경계](configuration.md#status와-공개-입력의-경계)에 있다.

전환 중 외부에 게시할 내용은 먼저 `status.transition`의 `Receipt`에 기록한다. Receipt에는 게시할 최종 내용과 적용 대상을 식별하는 Contract·desiredGeneration 조합이 들어간다. 재시작 뒤 같은 게시를 재생하기 위한 기록이며, ConfigMap 쓰기나 Pod 적용이 성공했다는 증거는 아니다. Receipt의 재생과 수렴 규칙은 [execution-rendering.md의 Started와 Done](execution-rendering.md#started는-재생하고-done은-수렴을-확인한다)에 있다.

이 문서는 이 구분을 먼저 알고 전체 흐름을 읽는 데 필요한 수준까지만 설명한다. CR 필드와 각 status 갈래의 상세 계약은 [configuration.md](configuration.md)에 둔다.

# 전체 구조

전체 구조는 관측, 판단, 실행을 한 반복문에 섞지 않고 서로 다른 책임으로 잇는다. 이렇게 나누지 않으면 관측 계층이 시나리오를 고르거나 실행 계층이 주소를 다시 고르는 두 번째 판단 경로가 생긴다. 정확한 책임선과 시간 기본값은 [observation-control-execution.md](observation-control-execution.md)와 [operations.md](operations.md)가 정의한다.

## 관측 worker의 결과가 다음 Snapshot으로 돌아온다

`runtime`은 CR 하나의 수명과 직렬 tick을 소유한다. `control`이 Decision과 함께 만든 ObservationPlan은 관련 CR status 커밋이 성공한 뒤 `runtime`이 `observe.Coordinator`에 전달한다. Coordinator는 plan에 적힌 관측 종류·주기·정책대로 worker 집합과 cache slot 수명을 맞출 뿐 주소나 시나리오를 새로 판단하지 않는다. worker가 cache에 남긴 최근 결과는 다음 tick의 Snapshot 입력이 된다.

```text
runtime ── status 커밋 뒤 ObservationPlan ──► observe.Coordinator
  │ CR 수명, 직렬 tick 소유              │ 커밋된 plan을 worker 집합에 반영
  │                                      ├─ [--postgres-timeout] discovery ◄─ writer·reader cluster endpoint SQL
  │                                      │    └─ B/G SQL 성공 뒤 DNS도 같은 회차
  │                                      ├─ [--postgres-timeout] monitor ◄─ 인스턴스 이름·IP
  │                                      ├─ [--postgres-timeout] (bluegreen) metadata ◄─ source·target SQL
  │                                      ├─ worker 종료 · 대상별 최근 결과 자리인 cache slot 정리
  │                                      └─ 연결 실패 → backoff 뒤 다음 회차
  │                                                     │
  │                                                     ▼
  └──────────── 다음 Snapshot ◄────────────── observe cache
```

관측 주기, 한 PostgreSQL 회차의 상한인 `--postgres-timeout`, 성공한 연결을 다시 만드는 간격인 `--postgres-connect-interval`, 연결 실패 뒤 backoff는 서로 바꾸어 쓸 수 없는 시간축이다. `--postgres-timeout`은 discovery·monitor·metadata의 연결과 query를 합친 한 회차에 걸리고 RDS·Kubernetes·control tick·Agent에는 걸리지 않는다.

PostgreSQL worker는 회차를 시작할 때 `StartedAt`을 남기고 성공이나 실패로 반환했을 때 `ObservedAt`을 남긴다. `StartedAt`만 있고 `ObservedAt`이 없으면 timeout 뒤에도 반환하지 않은 stall이므로 판단 근거로 쓰지 않는다.

## runtime은 한 tick의 판단과 실행을 직렬화한다

`runtime`은 tick이 시작될 때 CR, 관측 cache와 Kubernetes actual state를 Snapshot 하나로 고정한다. `control`은 그 원자료를 질문별 Evidence로 정제해 Decision을 한 번 만들고, 실행 계층은 주소나 시나리오를 다시 고르지 않고 그 Decision을 적용한다. 적용 결과는 CR status와 Kubernetes 자원에 남으며, Agent Ack와 informer watch는 다음 tick의 actual state로 돌아온다.

```text
Kubernetes Informer(API의 현재 자원 상태 cache) · watch · timer
                  │
                  ▼
       runtime: CR별 tick 직렬화
                  │ Snapshot 조립
                  ▼
       control: Evidence → 장애·전환별 판단
                  │
       Decision(한 틱의 최종 판단) + ObservationPlan
                  │ 상태 커밋
                  ├─ status 커밋 뒤 plan → observe.Coordinator
                  └─ Decision → apply → CR status · workload
                                             │ 그룹 ConfigMap의 Contract key
                                             ▼
                                  Agent → (Contract, appliedGeneration) Ack
                                             │
                                             └─► Kubernetes Informer · watch → runtime
```

## 중앙 RDS worker는 모든 CR이 공유한다

중앙 RDS worker는 선출된 Manager leader에 하나만 있고 CR별 RDS cache를 갱신한다. 여러 CR이 같은 worker를 공유하므로 각 CR의 `observe.Coordinator` 밖에서 움직이며 PostgreSQL 회차의 `--postgres-timeout`도 적용받지 않는다. `runtime`은 자기 CR에 해당하는 RDS cache를 다음 Snapshot에 넣는다.

```text
선출된 Manager leader ── 중앙 RDS worker ──► CR별 RDS cache ──► runtime의 Snapshot 조립
                         (`observe.Coordinator` 밖, PostgreSQL 회차 timeout 적용 밖)
```

RDS는 별도 시간축을 쓴다. `--rds-api-timeout`은 SDK HTTP 호출 하나를 제한하고, 실패한 논리 회차는 RDS worker의 backoff를 따른다. 이름·기본값과 실행 범위는 [operations.md의 Tick과 관측](operations.md#tick과-관측)과 [RDS](operations.md#rds)에 있다.

후속 구현 설계는 [C4 모델](https://c4model.com/diagrams)의 확대 수준에 따라 같은 구조를 아래처럼 내려가며 설명한다.

| 수준 | 후속 구현 설계에서 반드시 보여 줄 것 |
|---|---|
| System Context | 애플리케이션·운영자와 이 오퍼레이터, Kubernetes, Aurora, RDS, DNS 사이의 경계 |
| Container | `Manager`, `Agent`, PgBouncer처럼 독립 실행·배포되는 단위와 CR·ConfigMap·Pod를 통한 통신 |
| Component | `observe`, Snapshot 조립, Evidence 정제, 시나리오, `apply`, `runtime`과 각 하위 구성요소의 책임·입출력 |
| Code | 각 component를 구현하는 package·파일·핵심 타입·함수와 의존 방향 |

C4의 정적 그림만으로 시간 순서를 숨기지 않는다. 틱, 장애 조치, Blue/Green과 Agent 교체는 동적 그림으로, replica·Lease leader·Pod 안의 container·DB 연결 수명은 배포 그림으로 보충한다. 각 그림은 이름만 나열하지 않고 소유 상태, 동시성, 수명과 실패 경계를 함께 표시해야 한다.

## `observe`는 외부 사실을 모은다

`observe`는 외부 사실을 판단에 쓰기 전 모양으로 수집하는 계층이다. Aurora SQL, 인스턴스 직접 연결, RDS와 Kubernetes가 서로 다른 속도와 실패 모양을 가지므로 관측마다 독립된 worker와 cache slot을 둔다.

Blue/Green의 DNS 확인은 별도 관측 주체가 아니다. 성공한 SQL discovery가 돌려준 Aurora 구성원 DNS 이름(member hostname)만 같은 회차에서 한 번 확인한다. SQL topology와 이 DNS 결과를 묶은 값을 **discovery generation**이라고 하며, 관측 cache에는 완성된 generation 하나를 통째로 쓴다.

관측 계층은 timeout으로 끝난 완료 결과와 `ObservedAt`이 오지 않은 worker stall을 구분해 보존한다. 조회 실패, 미관측, 조회에 성공한 빈 결과도 하나로 합치지 않는다. 주소 선택과 시나리오 판단은 하지 않고 CR도 쓰지 않는다. 상세 경계는 [observation-control-execution.md](observation-control-execution.md)를 참조한다.

## 조립은 한 틱의 `Snapshot`을 만든다

`Snapshot`은 한 control tick이 읽는 입력을 고정한 사본이다. worker마다 관측 시각이 다른데 cache 참조를 그대로 넘기면 판단 도중 값이 바뀌어 같은 입력을 재생할 수 없기 때문에 필요하다.

`runtime`은 틱 시작 때 관측값과 각 시각, CR 설정과 커서, 실제 Kubernetes 상태를 복사한다. 모든 관측이 같은 시각에 끝났다는 뜻은 아니며, 한 틱 동안 값이 바뀌지 않는다는 뜻이다.

## `control`은 `Snapshot`에서 Evidence를 만들고 판단한다

`control`은 `Snapshot`을 시나리오가 사용할 근거인 Evidence로 정제하고 한 틱의 판단을 만드는 계층이다. **Freshness**는 완료된 관측 결과를 현재 판단에서 인정할 수 있는 시간 범위다. 성공·빈 결과·미관측·stall, 전후 비교와 소스별 기준을 먼저 한곳에서 가르지 않으면 시나리오마다 서로 다른 근거를 만들게 된다.

Evidence를 받은 시나리오, 곧 장애·전환 종류별 판단 규칙은 다음을 결정한다.

- 어떤 관측을 이번 판단의 근거로 인정할지
- writer·reader 주소를 어떻게 만들지
- 현재 커서를 어느 단계로 옮길지
- 어떤 관측 mode·정책과 주기를 유지할지
- 이번 틱에 어떤 외부 변경을 허용할지
- 다음 틱까지 얼마나 기다릴지

한 틱의 최종 판단은 `Decision`, 다음에 유지할 관측 worker·주기·정책은 `ObservationPlan`에 담긴다. runtime은 상태 커밋 뒤 ObservationPlan을 observe.Coordinator에 넘기고, apply는 Decision이 요청한 변경만 실행한다. 둘 다 장애 조치, Blue/Green과 reader 목록을 다시 판단하지 않는다. control은 cache, Kubernetes, AWS와 시계를 직접 읽지 않는다. 상세 규칙은 [observation-control-execution.md](observation-control-execution.md)를 참조한다.

## `apply`는 `Decision`을 Kubernetes 자원으로 옮긴다

`apply`는 `Decision`에 담긴 허용된 변경을 Kubernetes API 요청으로 옮기는 실행 경계다. 여기서 주소나 실행 순서를 다시 판단하면 `control`과 다른 결과가 나갈 수 있다.

`runtime`은 CR 설정을 한 번만 병합·검증하고, 같은 결과를 판단용 값과 Deployment·Service·PDB·ConfigMap 렌더 입력으로 나눈다. `apply`는 이 입력으로 CR 상태와 자원을 실제 요청으로 바꾸되 `Decision`에 없는 변경을 추가하지 않는다.

## `Agent`는 정해진 내용을 실행한다

`Agent`는 그룹 ConfigMap의 자기 Contract key에 있는 `Desired`를 PgBouncer Pod 안에서 실행하는 주체다. Pod마다 Agent 하나가 로컬 파일과 명령을 직렬로 처리하므로 재시도와 재시작도 그 Pod의 적용 상태를 기준으로 이어 간다.

새 Desired를 받으면 설정 파일을 만들고 지정된 방법에 따라 `RELOAD`, `KILL_CLIENT`, `PAUSE`, `RESUME`을 실행한다. 필수 적용이 끝나면 자기 Pod의 `Ack`에 Contract와 실제로 적용한 Desired 세대인 `appliedGeneration`을 기록한다.

`Agent`는 writer·reader 주소와 적용 방법을 스스로 선택하지 않는다. 이 경계가 흐려지면 같은 ConfigMap을 서로 다르게 해석하는 두 번째 판단자가 생긴다.

# 책임 경계는 코드 검사와 함께 지킨다

책임 경계는 각 계층이 볼 수 있는 의존과 부를 수 있는 동작을 제한하는 설계선이다. 이 선이 흐려지면 `control`이 외부 시스템을 읽거나, `apply`가 주소를 다시 고르거나, `Agent`가 topology를 판단하는 우회 경로가 생긴다.

그래서 핵심 경계는 문장에만 두지 않는다. `internal/guard`는 다음 `import`·`call` 목록을 **금지 목록**으로 해석하고 실제 의존·호출과 대조한다.

```guard
control  import  k8s.io/ sigs.k8s.io/ github.com/aws/ net os math/rand crypto/rand encoding/json internal/observe internal/apply internal/runtime internal/agent internal/guard
control  call    time.Now time.Since time.Until time.After time.Tick time.Sleep time.NewTimer time.NewTicker
observe  import  internal/apply internal/runtime internal/agent
apply    import  internal/observe
agent    import  internal/control internal/observe internal/apply internal/runtime api/v1alpha1
```

이 표는 구현해야 할 package와 함수를 지정하지 않는다. 현재 이름은 금지할 의존·호출을 식별하기 위한 표현이며, 후속 구현 설계가 배치를 바꾸더라도 같은 책임선은 넘어서는 안 된다.

# `Manager`가 사용하는 관측

`Manager`는 한 가지 조회 결과만 믿지 않는다. Aurora와 Kubernetes의 서로 다른 면을 보여 주는 관측을 함께 사용한다.

## `SQL discovery`

`SQL discovery`는 Aurora의 현재 구성원과 역할을 얻는 PostgreSQL 관측 회차다. writer·reader cluster endpoint에 연결해 `aurora_replica_status()`를 실행하며, 현재 writer를 정하는 기본 근거가 된다.

이 회차만으로 각 주소의 실제 도달성과 읽기 전용 상태를 증명하지는 않는다. 그것은 `monitor`가 직접 확인한다.

## `monitor`와 `probe`

`monitor`는 인스턴스 좌표마다 직접 연결을 유지하는 관측 구성요소이고, `probe`는 그 주소의 상태를 한 번 확인하는 회차다. 인스턴스 하나가 느려도 나머지 관측을 막지 않도록 좌표마다 worker를 나눈다.

각 `probe`는 실제 연결 가능 여부, 읽기 전용 여부, 복구 상태와 응답한 인스턴스 이름을 확인한다. `monitor`는 `SQL discovery`가 고른 writer 후보가 실제로 읽기 전용이라고 답하면 게시를 막을 수 있다.

그러나 `monitor`는 다른 인스턴스를 새 writer로 고르지 않는다. 후보 선택까지 맡기면 writer의 기준이 둘이 된다.

## RDS 조회

RDS 조회는 SQL이 주지 않는 가용 영역, 인스턴스 상태, 물리 식별 정보와 Blue/Green 배포 관계를 보충하는 관측이다. 삭제와 배포 신원을 확인하려면 필요하지만 호출이 느리고 기본 주기가 길다.

따라서 중앙 RDS worker가 결과를 CR별 cache에 나누어 쓰며, `control`은 다음 `Snapshot`에서 읽는다. RDS의 쓰기 여부는 운영 표시와 사후 분석에만 보존하고 실시간 writer 선택에는 사용하지 않는다.

## Blue/Green 메타데이터 함수

Blue/Green 메타데이터 함수는 전환 직전부터 완료까지의 세밀한 상태와 대상 주소를 SQL로 얻는 관측이다. RDS보다 빠르므로 전환 창을 따라가는 데 필요하지만, 배포 식별자는 돌려주지 않는다.

`get_blue_green_fast_switchover_metadata()`가 알려 준 대상 주소를 RDS의 배포 식별자와 연결한 뒤에만 CR의 `collect`에 보존할 관측 묶음으로 확정한다. 연결되지 않은 응답만으로 배포 신원을 추측하지 않는다.

## Blue/Green discovery의 SQL·IP generation

Blue/Green discovery generation은 성공한 SQL topology와 그 구성원의 IP 좌표를 한 세대로 묶은 관측 결과다. 이름과 IP가 따로 움직이면 서로 다른 시각의 결과로 전환을 판정할 수 없으므로 함께 게시한다.

성공한 회차가 무엇을 게시하고 실패한 회차가 무엇을 유지하는지는 아래와 같다.

```text
평상시 SQL 성공 ─────────────────────────> topology 게시

Blue/Green SQL 성공
        │ 그 결과의 member hostname만
        ▼
     DNS 한 번
        │
        └────────────────────────────────> topology + 구성원 IP 좌표
                                             같은 generation으로 게시

SQL 실패 ────────────────────────────────> DNS 실행 안 함
                                             구성원 IP 좌표 갱신 안 함
                                             직전 성공 generation 유지
```

Blue/Green은 backend를 두 번 바꿀 수 있다. **1차 전환**은 target의 표준 이름이 아직 불안정할 때 직접 확인한 target IP를 게시한다. **2차 전환**은 source SQL이 green에 다시 연결된 뒤 그 IP와 같은 인스턴스를 가리키는 표준 이름으로 돌아간다.

observe.Coordinator는 새 discovery generation이 게시되면 그 안의 이름·IP를 monitor 좌표로 반영한다. source SQL이 복구되지 않았거나 표준 이름과 target IP가 같은 인스턴스라는 근거가 없으면 1차 target IP 게시를 유지한다. cluster endpoint의 IP나 과거 hostname으로 2차 전환을 추측하지 않는다.

## Kubernetes 관측

Kubernetes 관측은 API의 현재 자원 상태를 `Informer` cache로 유지하는 입력이다. Informer cache는 LIST로 얻은 현재 자원을 watch 사건으로 갱신한다. 재시작이나 리더 교체 뒤에는 기억보다 실제 게시와 적용 상태를 다시 확인해야 하므로 필요하다.

이 cache에서 다음을 읽는다.

- 그룹별 Deployment와 Pod의 준비·교체 상태
- 그룹 ConfigMap의 Contract별 Desired
- 각 Pod의 `(Contract, appliedGeneration)` Ack
- 현재 Manager Pod의 이미지와 준비 상태

전환 중 다시 게시할 내용과 `(Contract, desiredGeneration)`은 `status.transition`의 Receipt에 남긴다. 실제 게시 여부는 ConfigMap의 해당 Contract key, 필수 적용 완료는 Pod Ack에서 각각 확인한다.

# 사실마다 기준이 되는 곳을 하나로 정한다

권위 소스 표는 알고 싶은 사실마다 최종 기준 하나와 다른 관측의 보조 역할을 정한 경계다. 서로 다른 관측은 같은 시각에 같은 답을 보장하지 않으므로 가장 늦게 도착한 값을 임의로 고르면 writer나 전환 상태가 흔들린다.

| 알고 싶은 사실                    | 기준이 되는 정보                               | 다른 관측의 역할                                              |
| --------------------------- | --------------------------------------- | ------------------------------------------------------ |
| 현재 writer                   | `aurora_replica_status()`의 유일한 writer 행 | `monitor`는 그 후보가 실제로 읽기 전용이면 게시를 막지만 다른 writer를 만들지 않음 |
| 현재 클러스터 구성원과 reader         | `SQL discovery`                         | RDS는 가용 영역, 삭제 상태와 물리 식별 정보를 보충                        |
| 인스턴스 주소의 도달성·읽기 전용 상태·응답 신원 | `monitor`의 직접 `probe`                   | `SQL discovery`는 실제 연결 가능성을 대신하지 않음                    |
| Blue/Green 이름의 시작·현재 IP       | source·target discovery의 성공 generation    | 이미 열린 연결은 DNS 변경을 반영하지 않으며 health는 `monitor`가 따로 확인       |
| Blue/Green의 세밀한 진행 상태       | Blue/Green 메타데이터 함수                     | 함수를 쓸 수 없거나 응답이 없을 때 `monitor`와 RDS가 대체 경로를 제공         |
| Blue/Green 배포 식별자와 원본·대상 관계 | RDS                                     | 메타데이터 함수는 배포 식별자를 주지 않음                                |
| 실제로 게시된 PgBouncer 적용 목표     | 그룹 ConfigMap의 Contract별 Desired key       | 현재 Manager는 현행 key를 해석하고 cutover 중 옛 key는 보존 여부만 확인 |
| Pod가 실제로 적용한 목표              | 그 Pod의 `(Contract, appliedGeneration)` Ack         | Deployment와 Pod가 준비됐다는 사실만으로 설정 적용을 증명하지 않음            |
| 애플리케이션의 접속 경로               | 그룹 Service와 Deployment                  | Aurora 구성 판단은 Service의 선택 조건을 바꾸지 않음                   |


표에 없는 제3의 기준은 두지 않는다. 어떤 관측도 자기 행의 기준을 대신하거나 그 옆에 보태지 않는다.

# 어떤 값이 어디에 남는가

값의 저장 위치는 그 값이 얼마나 살아야 하고 다음 판단이 무엇을 진실로 읽을지를 정한다. 일시 관측을 CR에 쓰면 그 status 쓰기가 다시 watch와 Reconcile을 깨워 불필요한 틱을 만든다. 실제 적용 여부를 메모리나 Receipt로 추측하면 재시작 뒤 잘못 재생한다. 그래서 아래 세 절은 재생 가능한 일시 상태, 내구 판단 상태, 실제 게시·적용 사실을 나눈다.

## `Manager` 메모리에만 두는 값

`Manager` 메모리는 재시작 뒤 외부 사실에서 다시 만들 수 있는 일시 상태를 두는 곳이다. 빠르게 바뀌는 관측과 타이머를 CR status에 계속 쓰면 status 갱신이 다시 watch 사건을 만들고 관측 시점과 판단 시점이 뒤엉키므로 메모리에 둔다.

- 관측 연결과 재연결 대기
- probe 연속 횟수와 최근 60초 변화
- 관측 cache
- Snapshot, 정제 결과와 Decision
- 게시 준비값과 status commit 전까지 보존하는 일회성 Agent 교체 허가 사건
- 다음 틱 타이머와 처리 대기 알림

이 값은 프로세스와 함께 사라지고 다시 만든다.

## CR 상태에 남기는 값

CR status는 다음 틱이나 재시작 뒤에도 이어야 하는 내구 상태와 운영자 표시를 두는 곳이다. 둘을 한 값에 섞으면 표시를 판단 근거로 다시 읽게 되므로 갈래를 분리한다.

Agent 교체 허가 사건은 startup이나 예약 시각에 한 번 생기며, status commit 전까지 메모리에 보존한다. **clean cutover**는 Contract가 다른 old/new ConfigMap key를 함께 유지하면서 reader 그룹을 키 정렬로 돌고 마지막에 writer 그룹을 교체하는 절차다.

```text
status.transition   진행 중이거나 끝난 topology cursor와 Receipt
status.collect      Blue/Green 배포 묶음, 마지막 처리 배포와 Agent 교체 허가,
                    진행 중 Agent 교체와 clean cutover의 그룹별 Desired
status.report       현재 판단을 사람이 이해하기 위한 표시
status.conditions   준비·설정 수용·Agent 호환·전환 상태
```

transition과 collect는 다음 틱이 다시 읽는 판단 입력이다. report와 conditions는 표시이며 판단에 다시 사용하지 않는다.

## 실제 게시와 적용은 원래 자원에서 읽는다

ConfigMap과 Pod는 실제 게시와 적용이 일어난 곳이다. 재시작 뒤 성공 여부를 CR의 기억으로 추측하면 이미 적용된 작업을 놓치거나 반복하므로 원래 자원에서 다시 읽는다.

```text
ConfigMap Contract key   해당 Contract로 실제 게시된 Desired
Pod Ack                  그 Pod가 실제로 적용한 (Contract, appliedGeneration)
CR Receipt               다시 게시할 Desired와 (Contract, desiredGeneration)
```

재시작 뒤 실제 게시 여부는 ConfigMap으로 확인한다. `Ack` 대신 Deployment Ready를 적용 완료로 사용하지 않는다.

같은 namespace와 name으로 CR을 삭제하고 다시 만들어도 UID가 다르면 새 수명이다. 새 UID는 이전 CR의 캐시, 커서, 타이머, ConfigMap Contract key와 Pod `Ack`를 상속하지 않는다.

# 어떤 실행 주체가 계속 동작하는가

실행 주체는 자기 수명과 종료 조건을 가지고 계속 움직이는 단위다. 관측과 판단을 하나의 큰 반복문에 넣으면 느린 인스턴스 하나가 다른 관측과 control tick까지 막으므로 대상과 주기별로 나눈다.

그래서 같은 수명을 가진 것끼리 묶어 관측은 CR과 좌표 단위, 판단은 CR 단위, RDS 조회와 Agent 교체 허가는 leader 단위로 나눈다. 각 주체가 무엇을 소유하고 무엇이 실행을 깨우며 어디에 결과를 남기는지는 [operations.md의 실행 주체 대장](operations.md#실행-주체-대장)이 한 표로 추적하고, option 이름과 기본값도 그 문서가 정한다.

RDS 조회는 정기 회차와 전환 중 앞당긴 회차가 다른 경로가 아니다. `Refresh(cr, After)`는 **After보다 뒤에 시작한 새 RDS 회차가 필요하다**고 기록해 다음 회차를 앞당길 뿐이고, control tick은 결과를 기다리지 않는다.

같은 CR의 Kubernetes 알림과 타이머가 함께 도착해도 `runtime`은 control tick을 동시에 두 번 실행하지 않는다. `Reconcile`은 CR별 실행 단위를 깨울 뿐 `Snapshot`, `Decision`과 API 변경을 직접 수행하지 않는다.

# 리더와 재시작

리더십은 외부 변경과 leader 전용 worker를 한 복제본에만 맡기는 수명 경계다. 여러 복제본이 같은 CR을 동시에 관측하고 쓰면 API 호출이 늘고 서로의 상태를 덮을 수 있기 때문에 Lease로 leader를 하나 고른다.

`Manager`는 설정된 namespace, CR 이름 범위와 watch 조건을 통과한 CR만 관리한다. 모든 복제본은 leader 선출 전에 `Informer` cache의 첫 동기화를 마치며, leader 여부 자체는 준비 상태에 넣지 않는다.

```text
/healthz   프로세스와 Manager 반복이 살아 있음
/readyz    Informer cache의 첫 동기화가 끝남
```

leader가 Lease를 잃으면 새 CR 작업을 받지 않고 외부 효과 주체를 소유한 `leader-work context`를 취소한다. 이 context 아래의 CR runtime, observe.Coordinator, 관측 worker, 중앙 RDS worker와 Agent 교체 scheduler가 취소를 확인해 종료할 때까지 기다린다. Lease 갱신 수명과 정상 종료 순서는 [operations.md의 종료와 실행 주체 합류](operations.md#종료와-실행-주체-합류)가 정의한다.

이미 보낸 API 요청의 반영 여부는 취소 결과로 추측하지 않는다. 다음 leader가 CR status, 실제 Deployment·ConfigMap과 Pod `Ack`를 다시 읽어 남은 변경을 계산한다.

# 이 설계가 끝까지 지키는 약속

불변식은 구현 모양이 달라져도 반드시 지켜야 하는 계약이다. 구현이 아래 약속을 어기면 검토·테스트에서 그 변경을 거부한다. 각 계층이 편한 대로 예외를 만들면 client routing과 database routing의 분리와 단일 판단 경계가 무너지므로, 아래 11개를 모든 상세 설계의 공통 기준으로 삼는다. 자세한 이유와 분기는 링크한 문서를 참조한다.


| ID   | 약속                                    | 자세한 설명                                                               |
| ---- | ------------------------------------- | -------------------------------------------------------------------- |
| I-1  | 사실마다 기준이 되는 곳은 하나다                    | [observation-control-execution.md](observation-control-execution.md) |
| I-2  | client routing과 database routing을 나눈다 | [execution-rendering.md](execution-rendering.md)                     |
| I-3  | topology 변화는 Pod rollout을 만들지 않는다     | [execution-rendering.md](execution-rendering.md)                     |
| I-4  | `Agent`는 판단하지 않는다                     | [agent-contract.md](agent-contract.md)                               |
| I-5  | 모든 시나리오는 같은 상태를 다시 처리해도 멱등하다          | [execution-rendering.md](execution-rendering.md)                     |
| I-6  | timeout을 포함한 완료 실패는 관측 사실이며 결과가 없는 stall과 다르다 | [observation-control-execution.md](observation-control-execution.md) |
| I-7  | 한 틱의 `Decision`은 한 번만 만든다             | [observation-control-execution.md](observation-control-execution.md) |
| I-8  | `control`은 외부 시스템과 비결정적 값을 직접 읽지 않는다  | [observation-control-execution.md](observation-control-execution.md) |
| I-9  | 내구 상태의 의미는 판단 입력과 표시로 나뉜다             | [observation-control-execution.md](observation-control-execution.md) |
| I-10 | 근거가 부족하면 현재 게시를 바꾸지 않는다               | [observation-control-execution.md](observation-control-execution.md) |
| I-11 | reader 주소 목록은 비지 않는다                  | [reader-writer-scenarios.md](reader-writer-scenarios.md)             |


따라서 조회 실패를 삭제로 읽지 않고, 그룹의 reader 주소 목록을 비우지 않으며, 같은 현재 상태를 다시 처리해도 외부 변경을 반복하지 않는다. 여러 tick이 필요한 전환은 cursor에 중간 결과와 게시 내용을 남긴다. 이 표는 세부 계약을 다시 정의하지 않으며 링크한 문서의 경계를 줄여 해석하지 않는다.

# 규칙을 어디에서 강제하는가

강제 수준은 규칙 위반을 어느 단계에서 드러낼지 나타낸다. 산문만으로는 책임선이 쉽게 흐려지므로 가능한 규칙은 타입, 테스트와 구조 검사로 올리고 남은 규칙만 사람이 검토한다.


| 수준  | 막는 방법           | 실패가 보이는 때 |
| --- | --------------- | --------- |
| E1  | 타입·함수 인자·패키지 경계 | 컴파일       |
| E2  | 테스트와 구조 검사      | 검증 실행     |
| E3  | 문서 이름·파일 배치     | 변경 검토     |
| E4  | 문장으로만 설명        | 사람이 읽을 때  |


문장으로 남은 E4 규칙도 자동으로 지켜진다고 가정하지 않는다. 예를 들어 control의 외부 SDK import는 구조 검사, Agent의 topology 판단은 package 의존 검사, writer를 두 곳에서 고르는 경로는 시나리오 테스트로 올린다. 후속 구현 설계는 각 E4 규칙마다 깨지는 반례와 확인할 타입·테스트·구조 검사 위치를 기록한다.

# 이어서 읽을 문서


이 목록은 입구 다음에 읽을 문서를 문제별로 안내한다. overview만으로 세부 query, API filter와 상태 전이를 추측하지 않도록 각 책임의 소유 문서로 연결한다.

| 문서                                                                   | 내용                                                          |
| -------------------------------------------------------------------- | ----------------------------------------------------------- |
| [observation-control-execution.md](observation-control-execution.md) | 실제 쿼리와 API 입력, 워커, 캐시, Snapshot, 정제, 게이트, Decision과 틱 실행 순서 |
| [configuration.md](configuration.md)                                 | 공개 설정, 그룹별 덮어쓰기, PgBouncer 설정 소유권                           |
| [execution-rendering.md](execution-rendering.md)                     | CR 병합·검증, Deployment·Service·PDB 렌더링, 상태 커밋과 Desired 게시     |
| [agent-contract.md](agent-contract.md)                               | Desired, Ack, 계약 버전, Agent의 설정 생성과 PgBouncer 조작             |
| [reader-writer-scenarios.md](reader-writer-scenarios.md)             | 정상 수렴, reader 추가·삭제와 writer 장애 조치                           |
| [bluegreen-scenario.md](bluegreen-scenario.md)                       | Blue/Green 감지, 좌표, 커서 단계, 만료·실패·복구                          |
| [agent-upgrade.md](agent-upgrade.md)                                 | Agent 교체 승인, 순서, 계약 불일치와 Pod 회수                             |
| [operations.md](operations.md)                                       | Manager 기동, 리더 교체, 권한, 상태, 로그와 메트릭                          |


각 문서는 자기 주제를 이해하는 데 필요한 맥락을 제공하되, 다른 문서가 정의한 계약을 다시 정의하지 않고 참조한다. 실제 query, API filter, 상태 구조와 세부 규칙은 표에서 연결한 문서의 해당 절이 소유한다.