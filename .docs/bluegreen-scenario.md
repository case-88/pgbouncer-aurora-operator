# Blue/Green 전환 시나리오
장르: 명세 · 수명: Blue/Green 요구가 바뀔 때

## 목차

- [이 시나리오에서 쓰는 관측](#이-시나리오에서-쓰는-관측)
- [Blue/Green 지원 여부](#bluegreen-지원-여부)
- [전환을 어떻게 알아채는가](#전환을-어떻게-알아채는가)
  - [주 경로: Blue/Green 메타데이터 함수](#주-경로-bluegreen-메타데이터-함수)
  - [배포가 없을 때와 함수가 실패할 때](#배포가-없을-때와-함수가-실패할-때)
  - [함수가 없을 때: `Suspect`](#함수가-없을-때-suspect)
  - [함수가 있을 때: `Confirm`](#함수가-있을-때-confirm)
- [전환 동안 실제로 바뀌는 시간과 좌표](#전환-동안-실제로-바뀌는-시간과-좌표)
  - [green에서는 IP를 우선한다](#green에서는-ip를-우선한다)
  - [blue에서는 IP를 고정한다](#blue에서는-ip를-고정한다)
  - [이름과 IP는 같은 discovery generation에서 만들고 따로 확인한다](#이름과-ip는-같은-discovery-generation에서-만들고-따로-확인한다)
  - [discovery가 topology와 member IP를 한 discovery generation으로 만드는 법](#discovery가-topology와-member-ip를-한-discovery-generation으로-만드는-법)
  - [이름 접미사로 구성원을 정규화하지 않는다](#이름-접미사로-구성원을-정규화하지-않는다)
- [준비 모드](#준비-모드)
  - [준비 모드는 커서가 아니라 모드다](#준비-모드는-커서가-아니라-모드다)
  - [준비 모드와 전환 창의 주기](#준비-모드와-전환-창의-주기)
- [전환 단계](#전환-단계)
  - [게시와 확인의 단위는 그룹이다](#게시와-확인의-단위는-그룹이다)
  - [그룹마다 `Resume`을 기다리는 조건이 다르다](#그룹마다-resume을-기다리는-조건이-다르다)
  - [`Settle` 앞의 조건은 경로마다 다르다](#settle-앞의-조건은-경로마다-다르다)
  - [metadata가 없을 때의 대체 조건](#metadata가-없을-때의-대체-조건)
- [한방과 두방](#한방과-두방)
  - [구분 기준](#구분-기준)
  - [한방](#한방)
  - [두방](#두방)
- [1차 점프와 2차 점프](#1차-점프와-2차-점프)
  - [1차 점프: target IP 게시를 세대마다 고정한다](#1차-점프-target-ip-게시를-세대마다-고정한다)
  - [표준 이름의 인계는 source SQL discovery generation으로 확인한다](#표준-이름의-인계는-source-sql-discovery-generation으로-확인한다)
  - [2차 점프: 표준 이름으로 돌아간다](#2차-점프-표준-이름으로-돌아간다)
- [Blue/Green 배포 묶음과 수명](#bluegreen-배포-묶음과-수명)
- [시간 제한과 만료](#시간-제한과-만료)
  - [두 시간 제한은 서로 다른 것을 잰다](#두-시간-제한은-서로-다른-것을-잰다)
  - [전체 창의 시계는 처음 열린 때부터 잰다](#전체-창의-시계는-처음-열린-때부터-잰다)
  - [`switchTimeout`이 만료되면](#switchtimeout이-만료되면)
  - [`PAUSE`가 실행됐을 가능성이 있는 경우](#pause가-실행됐을-가능성이-있는-경우)
- [전환 실패와 되돌림](#전환-실패와-되돌림)
- [Agent 적용과 전환 완료](#agent-적용과-전환-완료)
- [전환 중 구성원 수가 다를 때](#전환-중-구성원-수가-다를-때)
- [Blue/Green이 진행 중일 때 blue 내부 failover](#bluegreen이-진행-중일-때-blue-내부-failover)
- [상태와 재시작](#상태와-재시작)
  - [Cursor](#cursor)
  - [`collect`](#collect)
- [이 시나리오의 핵심 규칙](#이-시나리오의-핵심-규칙)
- [운영 표시는 공통 status 계약을 따른다](#운영-표시는-공통-status-계약을-따른다)

이 문서는 Aurora Blue/Green 전환을 어떻게 감지하고, 어떤 좌표로 바꾸며, 여러 틱에 걸쳐 어떻게 끝내는지를 설명한다.

`reader-writer-scenarios.md`의 장애 조치는 인스턴스의 역할이 바뀌는 사건이다. Blue/Green은 이름이 가리키는 물리 클러스터 전체가 바뀌는 사건이다. 두 사건을 같은 방식으로 처리하면 다음 위험이 바로 잘못된 게시나 복구 지연으로 이어진다.

| Blue/Green 고유 위험 | 그대로 처리했을 때의 결과 |
|---|---|
| `aurora_replica_status()`만으로는 전환 자체를 알 수 없음 | 전환 입구를 늦게 잡아 target 관측 준비가 backend 단절 시간에 붙음 |
| 이름이 살아 있는 채로 다른 물리 인스턴스를 가리킬 수 있음 | 이름으로 source를 다시 확인하다 target 물리를 source로 오인할 수 있음 |
| green 임시 이름은 전환 동안 생겼다가 사라짐 | 임시 이름을 최종 backend로 남기면 소멸 뒤 다시 연결할 수 없음 |
| Aurora 전환이 실패하면 blue로 돌아갈 수 있음 | 실패한 green 게시를 그대로 두면 회복한 blue traffic을 받지 못함 |
| 새 물리 인스턴스의 IP와 이름·DNS가 서로 다른 시각에 바뀜 | 이름을 기다리면 이동이 늦고, 너무 일찍 이름을 게시하면 아직 blue로 돌아갈 수 있음 |

그래서 Blue/Green은 writer 장애 조치와 별도의 시나리오로 처리한다.

```text
Blue/Green 관측
    -> Switch: green IP로 1차 이동
    -> Resume: PAUSE를 쓴 경우에만 해제
    -> Settle: 표준 이름으로 2차 이동
```

## 이 시나리오에서 쓰는 관측

Blue/Green 판단은 SQL discovery, `monitor`, Blue/Green 메타데이터 함수, RDS라는 네 관측을 함께 쓴다. discovery는 Aurora 구성원과 역할을 찾고, `monitor`는 그 구성원에 실제로 닿아 신원과 상태를 확인한다. 메타데이터 함수는 Aurora 내부 전환 단계를 읽고, RDS는 deployment 신원과 source·target 관계를 제공한다.

한 관측만 사용하면 이름 이동, 물리 신원, 전환 단계 중 일부를 놓친다. 그래서 네 source를 함께 관측하되, 모든 단계가 네 결과를 동시에 요구하지는 않는다. RDS의 deployment 신원처럼 반드시 필요한 사실은 생략하지 않고, 메타데이터 함수가 없는 단계는 아래에 정한 `monitor`·RDS 대체 조건으로 진행한다.

Blue/Green의 `discovery generation`은 성공한 discovery SQL 결과와 그 결과의 member hostname에서 같은 회차에 확인한 IP를 묶은 관측 세대다. 이 문서는 그 세대를 전환 조건에 어떻게 쓰는지만 설명한다.

이 시나리오에는 서로 다른 두 축이 나온다. **관측 lane**은 어느 cluster endpoint를 관측하는지를 가리키는 `source`·`target` 두 값이고, **그룹**은 PgBouncer 워크로드 한 벌의 신원인 `PgBouncerGroup{Role, Name}`이다. `Role`은 그 그룹이 지는 의무(PAUSE·RESUME·cutover)를 정하고, `Name`은 같은 역할 안에서 그룹을 가른다. 그래서 lane 이름으로 그룹을 세지 않고 그룹 이름으로 lane을 세지 않는다. 아래 worker 표의 `lane별 discovery cache slot 하나`는 관측 자리이고, 전환 단계의 게시 목표와 Receipt는 그룹별 자리다.

그룹의 `String()`은 `writer`·`reader`·`reader-<키>`이고, 그룹을 세는 key와 전환의 게시 순서가 이 값을 쓴다. writer 그룹은 항상 하나다. reader 그룹은 기본 reader 그룹 하나와 `additionalReaders` 키마다 하나씩 생기는데, `additionalReaders`는 기본 reader 그룹 외에 더 만들 reader 그룹을 spec에 선언하는 map이다.

```text
source·target discovery worker
    입력: cluster writer·reader endpoint
    시간: SQL과 뒤따르는 DNS 한 번을 같은 --postgres-timeout 안에서 수행
    상태: lane별 discovery cache slot 하나

    SQL 성공 ──> writer·reader topology
                    │ 그 결과의 member hostname만
                    ▼
                 DNS 한 번
                    │
                    └─> topology + member IP를 같은 discovery generation으로 게시

    SQL 실패 ──> DNS 생략
                 member IP 갱신 없음
                 직전 성공 discovery generation 유지

monitor worker
    입력: discovery generation이 만든 instance 이름 또는 IP
    시간: probe 회차마다 --postgres-timeout
    상태: coordinate별 probe cache slot 하나
    실패: 끝난 timeout은 실패 관측, 결과가 오지 않는 stall은 Unknown

Blue/Green metadata worker
    입력: source·target 연결
    시간: 두 질의를 같은 --postgres-timeout 안에서 동시에 수행
    출력: INITIATED · IN_PROGRESS · POST_PROCESSING 등 전환 상태

중앙 RDS worker
    입력: deployment와 instance 목록
    출력: 배포 식별자, source·target 관계, port와 가용 영역
```

`--postgres-timeout`과 `--postgres-connect-interval`, 관측 주기, 실패 backoff는 서로 다른 시간이다. Blue/Green fast mode는 control tick·monitor·metadata 주기만 바꾸며 connection 수명이나 timeout을 바꾸지 않는다. 옵션 의미와 기본값은 [운영 문서](operations.md), 시간과 실패 구분은 [관측·판단·실행 문서](observation-control-execution.md)를 따른다.

이 관측들은 서로 대신하지 않는다. 메타데이터 함수는 deployment 식별자를 주지 않고, RDS는 전환 구간을 충분히 빠르게 알려 주지 않는다. member IP 집합은 도달성과 신원을 증명하지 못하므로 `monitor` 결과가 따로 필요하다.

`control`은 Snapshot을 Evidence로 정제해 scenario를 판단하고 ObservationPlan을 만든다. `runtime`은 CR별 tick과 `observe.Coordinator` 수명을 소유하며, CR status 커밋이 성공한 뒤 plan을 전달한다. Coordinator는 그 plan대로 worker와 cache slot을 동기화할 뿐 조건을 고르지 않는다. 이 문서의 “전환을 확인했다”는 Evidence가 아래 단계의 조건을 만족했다는 뜻이다.

미관측·빈 결과·Freshness, cache slot 단일 writer, discovery generation의 생성과 소비, plan 결정과 적용의 경계는 이 문서에서 다시 정의하지 않는다. 모두 [관측·판단·실행 문서](observation-control-execution.md)가 정한 규칙을 그대로 따른다.

## Blue/Green 지원 여부

`spec.topologyPolicy.bluegreen.enabled`는 Blue/Green 전용 관측과 시나리오를 사용할지 정하는 CR option이다.

꺼도 Aurora 전환 자체가 사라지는 것은 아니다. 전용 시나리오가 동작하지 않으므로 writer·reader 시나리오가 결국 새 topology를 따라가지만, backend 연결이 끊긴 시간이 더 길어질 수 있다.

이 값은 접속 방법이 아니라 Aurora topology 변화에 반응하는 방법이므로 `discovery`가 아니라 `topologyPolicy`에 둔다.

## 전환을 어떻게 알아채는가

전환 감지는 Aurora의 빠른 메타데이터 상태를 우선하고, 그 함수를 쓸 수 없을 때 SQL probe와 RDS 사실로 보완하는 과정이다. 빠른 상태 하나에만 의존하면 함수가 없거나 source가 먼저 종료된 환경에서 전환 입구를 잃는다.

### 주 경로: Blue/Green 메타데이터 함수

Blue/Green 메타데이터 함수는 Aurora 내부의 전환 상태와 target endpoint·port를 SQL로 읽는 관측이다.

전환 중 source가 먼저 종료될 수 있으므로 source 연결 하나만으로는 다음 단계를 놓친다.

metadata worker 하나가 source와 target 연결을 함께 가지고 양쪽에 동시에 질의한다.

```text
green이 답함              -> green 결과 사용

green이 실패하거나 없음    -> blue 결과 사용

둘 다 실패                -> 결과 없음
```

전환이 진행될수록 blue writer는 읽기 전용으로 잠기고 곧 종료되지만 green은 살아 있기 때문에 green을 우선한다.

먼저 각 연결에서 함수가 있는지 확인한다.

```sql
SELECT to_regproc(
    'pg_catalog.get_blue_green_fast_switchover_metadata'
) IS NOT NULL;
```

함수가 있는 연결에만 상태를 묻는다.

```sql
SELECT endpoint, port, status
FROM pg_catalog.get_blue_green_fast_switchover_metadata(NULL)
WHERE role = 'BLUE_GREEN_DEPLOYMENT_TARGET'
LIMIT 1;
```

원본과 대상의 Aurora 버전이 다를 수 있으므로 함수 지원 여부는 연결별로 확인한다. 한쪽만 지원해도 사용할 수 있다.

```text
원본만 지원   원본에 상태 질의
대상만 지원   대상에 상태 질의
둘 다 지원    양쪽에 동시에 질의하고 대상 우선
둘 다 미지원  상태 질의 없이 의심 경로 사용
```

함수가 주는 상태는 다음과 같다.

```text
AVAILABLE
SWITCHOVER_INITIATED
SWITCHOVER_IN_PROGRESS
SWITCHOVER_IN_POST_PROCESSING
SWITCHOVER_COMPLETED
SWITCHOVER_FAILED
```

`SWITCHOVER_INITIATED`와 `SWITCHOVER_IN_POST_PROCESSING`은 RDS API에는 없는 세밀한 상태다. 함수를 사용할 수 없으면 이 정보를 잃고 다른 관측 경로를 사용한다.

목록에 없는 상태 값은 원문 그대로 관측하되 단계 판정에는 쓰지 않는다. Aurora가 새 값을 추가했을 때 익숙한 상태로 잘못 해석하는 것보다 판단을 보류하는 편이 안전하다.

결과와 함께 어느 연결에서 답했는지 `From`을 보존한다. 대상 결과끼리 비교할 때만 진행 단계의 후퇴를 판정한다. 대상이 실패해 원본으로 잠시 내려온 결과는 대상의 단계가 후퇴했다는 근거가 아니다.

### 배포가 없을 때와 함수가 실패할 때

배포가 없을 때 상태 질의가 오류를 돌려줄 수 있다. 전환 중에는 blue writer가 읽기 전용으로 잠기거나 종료돼 질의가 실패할 수 있다.

오류 응답의 모양은 Aurora 버전과 전환 상태에 따라 달라 두 상황을 안정적으로 가르지 못한다. 그래서 오류 문자열로 배포 부재와 연결 실패를 억지로 구분하지 않는다.

각 전환 단계에는 `monitor`, 두 discovery lane의 성공 generation과 RDS를 사용하는 대체 조건이 있다. 관측 결과에는 실패 사실을 담고, 시나리오는 사용 가능한 다른 근거를 사용한다.

### 함수가 없을 때: `Suspect`

`Suspect`는 메타데이터 함수 없이도 전환 가능성을 추적하되 아직 host는 바꾸지 않는 선택 단계다.

함수가 없으면 `IN_PROGRESS`를 직접 볼 수 없다. 그래서 다음 두 관측 중 하나로 의심을 연다.

```text
1. blue writer의 monitor가 read_only=true를 확인
2. green writer가 이미 쓰기 가능하다는 monitor 결과를 확인
```

이때 곧바로 host를 게시하지 않는다. `Suspect/Started` 커서에 의심 시각과 근거만 기록하고 빠른 관측을 시작한다.

```text
당겨진 RDS 결과가 전환 시작을 확인함
    -> Switch로 진행하는 두 단계 경로

RDS가 늦거나 확인하지 못함
    -> green writer 쓰기 가능 관측을 기다림
    -> Switch로 진행하는 한 단계 경로

blue writer가 다시 read_only=false가 됨
    -> 전환이 아니었던 것으로 보고 취소
```

`Suspect`는 게시하지 않은 단계라 취소할 수 있다. 이미 게시한 뒤에는 이 방식으로 취소하지 않는다.

### 함수가 있을 때: `Confirm`

`Confirm`은 메타데이터 함수가 전환 시작을 알린 뒤 실제 host 게시 전까지 빠른 관측을 준비하는 선택 단계다.

이 단계를 두면 Aurora가 전환을 시작하기 전에 관측 주기를 당길 수 있다.

함수가 `SWITCHOVER_INITIATED`를 알려 주면 `Confirm/Started` 커서에 확인 시각과 근거를 기록한다.

```text
Confirm/Started
    -> control 틱·monitor·메타데이터 관측을 빠르게 함
    -> host는 아직 바꾸지 않고 준비 모드의 TLS 값을 유지
```

함수가 `FAILED`를 알려 주거나 전환이 취소되면 게시한 것이 없으므로 커서를 끝내고 Blue/Green 준비를 해제한다.

`Confirm`과 `Suspect`는 같은 층위의 서로 배타적인 입구다. 함수가 있으면 `Confirm`, 없으면 `Suspect`를 사용한다. 하나에서 다른 하나로 바꾸지 않는다.

## 전환 동안 실제로 바뀌는 시간과 좌표

아래 값은 한 번의 실제 Blue/Green 전환에서 같은 t0를 기준으로 source blue writer의 잠김·종료, target green writer의 개방, 인스턴스 이름 연결 변화를 함께 기록한 결과다. 앞의 일반 failover 실측과는 대상과 사건이 다른 측정이다.

```text
전환 시작 기준 시각 t0

+8.6s    blue writer가 읽기 전용으로 잠김. 연결은 아직 살아 있음
+11.0s   blue 인스턴스가 종료되고 연결이 끊김
+11.2s   green writer가 쓰기 가능해짐
+24.6s   blue 클러스터 이름이 green 인스턴스를 반환하기 시작함
+35.8s   인스턴스 이름 교체가 끝남
+39.1s   원래 이름으로 연결이 복구됨
+80~84s  green 임시 이름이 사라짐
```

실제 쓰기 공백은 약 2.6초다. 나머지 수십 초는 이름과 DNS가 따라오는 시간이다.

### green에서는 IP를 우선한다

전환 좌표는 backend가 새 target 물리를 찾아갈 때 쓰는 이름 또는 IP다.

이름은 수십 초 동안 늦거나 사라질 수 있지만 target instance IP는 실측 전환 창 전체에서 유지됐다.

```text
green 인스턴스 IP       창 전체에서 살아 있음
green 임시 이름         +80~84초에 사라질 수 있음
표준 이름               +39초까지 올바른 물리를 가리키지 않을 수 있음
클러스터 엔드포인트     전환을 늦게 따라가므로 게시 좌표로 쓰지 않음
```

따라서 1차 전환에서는 green 인스턴스 IP를 게시한다. green 이름만 사용하면 이름이 사라지거나 아직 blue를 가리키는 동안 잘못된 곳으로 연결할 수 있다.

IP를 사용하지 못하면 대상 인스턴스 이름으로 되돌아갈 수 있다. 그 선택은 `monitor`가 하지 않고 `control`이 한다.

### blue에서는 IP를 고정한다

원본 blue 인스턴스 이름은 전환 중 다른 물리를 가리킬 수 있다. source monitor가 이름으로 다시 연결하면 green 물리를 blue라고 보고할 수 있다.

그래서 Blue/Green 준비 단계에서 원본 blue 이름과 그때의 IP를 함께 기록하고, 준비가 끝나면 source monitor의 연결 좌표를 그 IP로 바꾼다.

```text
source 좌표
    전환 전 이름 -> 준비 단계에서 확인한 blue IP
    전환 중      -> 그 IP만 사용
    이름으로 재연결하지 않음
```

blue IP가 닿지 않는 것은 원본 물리가 종료된 사실일 수 있지만, 그것을 곧 unhealthy 또는 삭제로 읽지 않는다. source IP의 목적은 도달성보다 원본 관측 신원을 유지하는 것이다.

### 이름과 IP는 같은 discovery generation에서 만들고 따로 확인한다

하나의 discovery generation은 같은 SQL 결과에서 나온 member 이름과 IP를 함께 식별한다.

두 좌표를 같은 세대로 묶어야 이름이 어느 물리의 IP와 짝인지 비교할 수 있다.

```text
성공한 SQL 결과의 member
          │
          ├─ 이름 좌표 ── member hostname으로 직접 연결
          │
          └─ IP 좌표 ─── 같은 회차의 DNS가 확인한 IP로 직접 연결
```

두 좌표는 서로 다른 `probe` 구독과 cache 항목이다. 한쪽이 실패했다고 다른 쪽 결과를 덮지 않는다.

- backend 목록에는 어느 좌표로든 기대한 인스턴스에 닿으면 넣을 수 있다.
- IP에서 이름으로 바꾸는 2차 전환에서는 이름 좌표와 IP 좌표가 모두 같은 대상에 닿아야 한다.

### discovery가 topology와 member IP를 한 discovery generation으로 만드는 법

여기서는 앞서 정의한 discovery generation을 source와 target lane에서 만드는 과정을 설명한다.

SQL topology와 member IP를 서로 다른 회차에서 갱신하면 어느 이름이 어느 물리의 IP인지 섞인다. 그래서 두 결과를 성공한 SQL 한 회차에 묶어야 한다.

Blue/Green 준비가 시작되면 source와 target discovery worker가 각자의 SQL discovery를 실행한다. SQL이 성공하면 그 결과에 들어 있는 member hostname만 같은 회차에서 한 번 DNS로 확인한다. cluster writer·reader endpoint는 SQL 연결 입력일 뿐, member IP 집합이나 게시 후보에 넣지 않는다.

```text
lane의 SQL 성공
    │
    ├─ topology
    └─ 결과에 포함된 member hostname ── DNS 한 번 ── member IP
                                                   │
                                                   ▼
                                      같은 lane의 discovery generation 하나
                                                   │
                                                   ▼
                             Coordinator가 이름·IP monitor를 동기화
```

준비 모드에서 처음 완성한 discovery generation을 start discovery generation으로 고정한다. 이후 성공 회차는 topology와 member IP 집합 전체를 current discovery generation으로 교체한다. 개별 hostname 확인이 실패하면 그 hostname의 현재 IP 좌표를 만들지 않으며, 직전 IP를 새 current 값으로 꾸미지 않는다.

SQL이 실패하면 DNS를 실행하지 않고 member IP도 갱신하지 않는다. 직전 성공 discovery generation은 그대로 남지만 새 관측으로 간주하지 않는다. 따라서 source의 표준 이름으로 돌아가는 2차 전환은 source SQL이 target 물리에 다시 연결돼 새 current discovery generation을 만들 때까지 진행하지 않는다.

### 이름 접미사로 구성원을 정규화하지 않는다

Aurora는 전환 중 target 임시 이름의 접미사를 떼고 source에는 `-oldN`을 붙일 수 있다. 이 변화를 문자열 규칙으로 접어 버리면 서로 다른 물리를 같은 구성원으로 오인해 오래된 probe 구독을 건강하다고 남길 수 있다.

구성원 이름은 discovery가 관측한 그대로 보존한다. 이름과 IP를 각각 probe하고, 인스턴스가 SQL로 답한 신원을 기대한 member와 비교한다. 이름 변경은 없애야 할 잡음이 아니라 source와 target의 관측 지점이 갈렸음을 알려 주는 사실이다.

직접 추가한 구성원은 임시 접미사 규칙을 따르지 않을 수 있으므로 이름 패턴으로 source·target 쌍을 만들지 않는다.

## 준비 모드

준비 모드는 deployment를 발견했지만 아직 전환이 시작되지 않은 동안 target 관측과 TLS를 미리 갖추는 상태다.

실제 창에서 준비를 시작하면 첫 SQL·probe 결과를 기다리는 시간이 그대로 backend 단절 시간에 붙는다.

### 준비 모드는 커서가 아니라 모드다

준비 모드는 내구 전환 cursor의 phase가 아니라, 현재 deployment 유무에서 계산하는 모드다.

배포는 며칠 동안 유지될 수 있다. 이를 전환 cursor로 열면 실제 전환 전에 전체 시간 제한이 끝날 수 있다.

Blue/Green 배포가 발견되면 target 관측과 TLS 준비를 시작한다.

host는 게시하지 않는다. 현재 PgBouncer가 blue를 계속 가리켜야 Pod가 재시작해도 blue로 부팅하고, 전환이 취소돼도 되돌릴 host가 생기지 않기 때문이다.

```text
준비 모드 진입
    Hosts = 현재 blue 그대로
    server_tls_sslmode = require
    -> 그룹별 Desired의 새 `desiredGeneration` 게시

준비 모드 해제
    Hosts = 현재 blue 그대로
    server_tls_sslmode = 사용자 값 복원
    -> Desired의 새 `desiredGeneration` 게시
```

사용자가 `verify-full`을 쓰더라도 IP 직결과 hostname 검증을 함께 사용할 수 없으므로 준비 모드부터 `require`로 낮춘다. 전환이 끝나거나 취소되면 사용자 설정으로 되돌린다.

TLS 복원은 종료 경로의 최종 상태 게시와 함께 이뤄진다. 정상 경로는 `Settle/Started`에서 표준 이름과 그 시점의 사용자 TLS 값을 게시하고 `Settle/Done`에서 적용을 확인해 끝낸다. `Confirm`·`Suspect`에서 취소하면 host를 바꾸지 않은 최종 상태 게시에 사용자 TLS 값을 담고, 전환 실패로 blue를 다시 게시하면 blue 주소와 사용자 TLS 값을 함께 담는다. 전환이 끝나 override가 비면 [execution-rendering.md](execution-rendering.md)가 정한 대로 그 시점의 사용자 설정을 다시 렌더하므로 준비 때의 값을 따로 저장해 복원하지 않는다.

준비 모드에서는 다음을 미리 시작한다.

| 준비하는 것 | 이유 |
|---|---|
| target lane의 SQL discovery | 전환 창에서 대상 구성원을 처음부터 찾기 위해 |
| target 인스턴스의 이름·IP `monitor` | 창에서 좌표 확인을 기다리지 않기 위해 |
| Blue/Green metadata의 대상 연결 | `Suspect`가 예고 없이 열려도 바로 상태를 묻기 위해 |
| source blue IP | 이름이 다른 물리를 가리키는 것을 막기 위해 |
| 대상 IP의 health | 1차 점프 때 확인과 게시를 이어 붙이지 않기 위해 |

실행 주체는 다음처럼 바뀐다. monitor 수는 실제 member와 좌표 수에 따라 달라 고정 합계로 세지 않는다.

```text
평상시
    source discovery
    source name monitor[*]
    metadata

준비 모드
    source discovery
    target discovery 추가
    source blue start-IP monitor[*] 추가
    target name·current-IP monitor[*] 추가
    metadata의 target 연결 추가

전환 창
    실행 주체 종류는 준비 모드와 같음
```

전환 창에서 DNS 실행 주체나 monitor 종류를 뒤늦게 추가하지 않는다. 준비 모드에서 이미 두 lane의 discovery generation과 대상 관측을 시작했기 때문이다. 관측 주기는 다음 절 [준비 모드와 전환 창의 주기](#준비-모드와-전환-창의-주기)가 한 곳에서 정한다.

### 준비 모드와 전환 창의 주기

준비 모드와 전환 창은 같은 worker 종류를 유지하면서 필요한 신호의 관측 주기만 바꾼다.

| 상태 | control 틱 | monitor | 메타데이터 함수 | discovery |
|---|---:|---:|---:|---:|
| 배포 없음 | 1초 | 10초 | 60초 | source SQL 3초, DNS 없음 |
| 준비 모드 | 1초 | 1초 | 1초 | 두 lane SQL 3초, 성공 회차마다 DNS 한 번 |
| `Confirm`·`Suspect` | 100밀리초 | 100밀리초 | 100밀리초 | 두 lane SQL 3초, 성공 회차마다 DNS 한 번 |
| 전환 창 | 100밀리초 | 100밀리초 | 100밀리초 | 두 lane SQL 3초, 성공 회차마다 DNS 한 번 |

가속 대상은 control tick·monitor·metadata뿐이다. SQL topology는 계속 3초이고 DNS는 SQL 성공 회차에 포함되므로 따로 가속하지 않는다.

## 전환 단계

전환 단계는 외부 게시 의도를 내구 커서에 남긴 뒤 실제 Desired 게시와 Pod Ack 확인까지 순서대로 이어 가는 상태다.

한 번에 여러 단계를 넘으면 앞 게시를 Pod가 적용했는지 확인하기 전에 다음 게시가 시작될 수 있다. 그래서 한 번의 `Decision`은 다음 단계 중 하나만 전진시킨다.

`Started`는 외부 게시 직전의 커밋이고, `Done`은 Desired의 `(Contract, desiredGeneration)`에 Pod Ack의 `(Contract, appliedGeneration)`이 수렴했음을 확인한 커밋이다. `Done`은 확인한 `desiredGeneration`을 Receipt의 `convergedGeneration`으로 남긴다.

| 단계 | 들어가는 조건 | 커밋하는 것 | 외부 동작 | 다음 단계 |
|---|---|---|---|---|
| `Confirm/Started` | 함수가 `SWITCHOVER_INITIATED`를 반환 | 확인 시각과 근거 | 없음. 관측만 빠르게 함 | `Switch` 또는 취소 |
| `Suspect/Started` | 함수 없음 + blue writer 잠김 또는 green writer 개방 | 의심 시각과 근거 | 없음. host는 그대로 | `Switch` 또는 취소 |
| `Switch/Started` | `IN_PROGRESS` 또는 `Suspect` 확정, 현재 게시가 blue | target 좌표, 게시할 `(Contract, desiredGeneration)`, 한방·두방 여부 | target IP와 준비 TLS 값을 현행 Contract key의 Desired로 게시 | `Switch/Done` |
| `Switch/Done` | writer 그룹 target-IP Desired에 그 그룹 Ack가 수렴 | writer 그룹 수렴 목표 | 없음 | target 갱신, `Resume` 또는 `Settle` |
| `Resume/Started` | 두방 경로. 그룹별 조건은 아래 표를 따름 | writer 그룹의 resume 게시 목표와 reader 그룹의 target-IP 게시 목표 | writer 그룹에는 `RESUME` Desired 게시. reader 그룹은 별도 `RESUME` 없이 기존 target-IP Desired 확인 | `Resume/Done` |
| `Resume/Done` | writer 그룹 resume 목표와 모든 reader 그룹의 target-IP 목표에 그룹별 Ack가 수렴 | 그룹별 수렴 목표 | 없음 | target 갱신 또는 `Settle` |
| `Settle/Started` | 그룹별 마지막 target-IP 게시 경계와 source 인계 증거가 모두 충족 | 표준 이름 좌표와 그룹별 게시 목표 | 표준 이름과 사용자 TLS 값을 같은 Desired로 게시. `PAUSE` 없음 | `Settle/Done` |
| `Settle/Done` | 표준 이름·TLS Desired 게시 뒤 아래의 정상 또는 만료 완료 조건 충족 | 수렴 목표와 종료 시각 | 없음. 전환 종료 | 안정 상태 |

다음 그림은 앞 절의 실측 시각, 단계, 두 번의 좌표 게시와 TLS 복원, 두 시간 제한을 같은 읽기 방향에 놓는다. 단계의 위치는 실측 시각에 고정되지 않으며 각 단계는 자기 Evidence가 충족될 때 전진한다.

```text
관측 시간축 ─────────────────────────────────────────────────────────────────────────────>
t0     +8.6s        +11.0s   +11.2s        +24.6s          +35.8s     +39.1s      +80~84s
       blue writer  blue     green writer  source 이름이   이름 교체  표준 이름   green 임시
       읽기 전용    종료     쓰기 개방     green을 가리킴  완료       연결 복구   이름 소멸

단계와 내구 게시 ─────────────────────────────────────────────────────────────────────────>
준비 모드                host=blue 유지, TLS=require Desired 게시
Confirm 또는 Suspect     host 게시 없음, 빠른 관측만 시작
        ▼
Switch/Started           1차 점프: target IP + TLS=require Desired 게시
        ▼
Switch/Done              writer 그룹 Ack의 (Contract, appliedGeneration) 수렴 확인
        ├─ 한방          Resume 단계 없음
        └─ 두방          그룹별 Resume/Started ─ writer 그룹 RESUME Desired ─ Resume/Done
        ▼
Settle/Started           source 성공 discovery generation과 target discovery generation IP의 유일 일치 확인
                         2차 점프: 표준 이름 + 사용자 TLS 값 Desired 게시
        ▼
Settle/Done              표준 이름·TLS 게시의 완료 경계를 확인하고 전환 종료

시간 제한과 복구 ─────────────────────────────────────────────────────────────────────────>
switchResumeTimeout      Switch/Done부터 30초. writer PAUSE를 풀기 위한 대체 진입 조건
switchTimeout            첫 Confirm/Started·Suspect/Started·Switch/Started부터 2분
                         전체 인계를 끝내는 deadline이 아니라 안전 회수 threshold
  게시 전 만료           전환 취소 + blue host 유지 + 사용자 TLS 값 복원
  target IP 게시 뒤 만료 RESUME 의무와 target-IP Desired를 내구화하고 source 인계를 계속 기다림
  Settle/Started 뒤 만료 표준 이름·TLS Desired를 내구화한 뒤 남은 Ack 대기만 생략 가능
```

### 게시와 확인의 단위는 그룹이다

전환의 게시와 확인은 역할이 아니라 그룹 하나를 단위로 한다. 역할이 조건을 정하고 그룹이 그 조건의 적용 단위이므로, 같은 단계의 게시도 그룹마다 따로 나가고 Ack도 그룹마다 확인한다. `Resume` 진입 조건도, `PAUSE` 포함 여부도, 게시 경계도 그룹마다 따로 판정한다. 그래서 그룹 하나가 수렴하지 않았다고 다른 그룹의 게시나 `RESUME`을 미루지 않는다. 어느 그룹의 수렴까지 요구하고 어느 단계로 넘어가는지는 앞의 단계 표가 정한다.

도는 순서는 reader 그룹을 `g.String()` 오름차순으로 돌고 writer 그룹을 마지막에 둔다. 기본 reader 그룹과 `additionalReaders` 그룹을 이 정렬로 세우므로 입력에 쓴 키 순서가 결과 순서를 바꾸지 않는다. reader 그룹 다섯(기본 그룹과 `additionalReaders` 넷)에 writer 그룹 하나를 더한 것이 상한이므로 전환은 최대 여섯 단계다. `PAUSE`와 `RESUME`은 그룹마다 자기 PgBouncer에만 걸리므로, writer 그룹이 `PAUSE`를 붙들고 있는 동안에도 reader 그룹의 게시와 Ack 수렴은 독립적으로 진행한다.

보류 창은 writer 그룹에 `PAUSE`를 건 뒤 `RESUME`까지 쓰기가 멈춰 있는 구간이다. `Switch/Started`에서 writer 그룹에 `PAUSE`가 걸린 뒤 `Resume/Done`까지가 그 구간인데, 그 사이에 그룹마다 게시와 Ack 수렴을 확인해야 하므로 그룹이 늘면 보류 창도 길어진다. 그래서 `switchResumeTimeout`이 덮어야 하는 범위를 그룹 수와 함께 보고, 앞 그룹의 지연이 뒤 그룹의 만료 시한을 잡아먹지 않도록 단계별 `Since`와 전체 `OpenedAt`을 나눠 잰다.

활성 cursor가 보류하는 것은 새 그룹 생성뿐이다. 전환 중에 spec의 `additionalReaders`에 키가 새로 생겨도 그 그룹의 Deployment·Service·PDB·ConfigMap을 만들지 않는다. 새 그룹이 진행 중인 전환에 끼면 그 그룹의 멤버 목록과 target IP, 표준 이름 Receipt가 어느 단계에서 검증된 것인지 알 수 없고 단계 수가 진행 중에 바뀐다. 기존 그룹의 관측·게시·Ack 의무는 줄지 않는다. 준비 모드의 TLS 게시, target IP 게시, 표준 이름 게시와 `RESUME` 의무 중 어느 것도 새 그룹 생성 보류 때문에 멈추지 않는다. 그룹 집합은 spec만으로 결정하고, 관측 결과로 그룹을 만들거나 지우지 않는다.

### 그룹마다 `Resume`을 기다리는 조건이 다르다

`Resume/Started`의 진입 조건은 `PAUSE` 뒤 writer 그룹과 reader 그룹의 traffic을 언제 다시 열거나 이미 열린 상태로 확인할지를 그룹마다 정한다.

writer 그룹을 너무 일찍 열면 쓰기가 읽기 전용 오류를 받고, reader 그룹을 writer 그룹과 함께 묶으면 정상인 읽기 traffic까지 멈춘다. 그래서 writer 그룹과 reader 그룹은 같은 조건을 쓰지 않는다.

| 그룹 | `Resume/Started` 진입 조건 | 게시·확인 | 이유 |
|---|---|---|---|
| writer 그룹 | green writer 쓰기 개방 관측, metadata `SWITCHOVER_IN_POST_PROCESSING`, `switchResumeTimeout` 만료 중 하나 | 별도 `resume` Desired를 게시하고 그 `(Contract, desiredGeneration)`에 Ack의 `(Contract, appliedGeneration)`이 수렴하는지 확인 | 너무 일찍 풀면 대기 중인 쓰기가 읽기 전용 오류를 받음 |
| reader 그룹 | 즉시(그룹마다) | 별도 `RESUME`을 게시하지 않고 기존 target-IP Desired에 대한 그 그룹의 Ack를 독립적으로 확인 | green reader는 처음부터 정상이고 writer 개방을 기다릴 이유가 없음 |

writer 그룹이 `RESUME`을 기다리는 동안에도 reader 그룹의 target-IP 게시와 Ack 수렴은 독립적으로 진행한다. `Resume/Done`은 writer 그룹의 resume 목표와 모든 reader 그룹의 target-IP 목표가 모두 그룹별 Ack에 수렴했을 때 커밋한다.

### `Settle` 앞의 조건은 경로마다 다르다

`Settle`의 선행 조건은 그룹별 마지막 target-IP 게시 경계를 넘고 source의 표준 이름 인계를 확인해 2차 게시를 시작할 수 있는 상태다.

`Resume`은 `PAUSE`를 사용한 두방 경로에만 있다. 선행 조건을 `Resume/Done`이라고 고정하면 한방 경로가 영원히 끝나지 않는다.

| 경로 | `Settle` 전에 필요한 그룹별 게시 경계 |
|---|---|
| 정상 writer 두방 | resume Desired에 그 그룹의 Ack 수렴 |
| 정상 writer 한방 | `Switch`의 target-IP Desired에 그 그룹의 Ack 수렴 |
| 정상 reader 그룹 | target-IP Desired에 그 그룹의 Ack 수렴 |
| `Exit=Timeout` | 그룹별 최신 target-IP Desired가 실제 Contract key에 내구 게시됨 |
| `Exit=Timeout`이고 `PAUSE` 가능성 있음 | `RESUME` Desired도 실제 Contract key에 내구 게시됨 |

정상 경로는 Ack 수렴을 요구한다. Timeout 안전 경로는 멈춘 traffic과 중간 게시를 방치하지 않도록 실제 ConfigMap의 내구 게시를 확인하지만, 아직 얻지 못한 Ack를 정상 수렴으로 꾸미지 않는다. 이 경계는 그룹마다 따로 보므로, 그룹 하나가 아직 넘지 못했어도 다른 그룹의 게시는 그대로 나간다.

어느 경로든 `Settle/Started`에는 source 표준 discovery가 SQL에 성공해 만든 current discovery generation의 member IP와 target current discovery generation IP가 유일하게 일치하는 인계 증거가 추가로 필요하다.

### metadata가 없을 때의 대체 조건

대체 조건은 metadata 함수가 주지 못하는 사실을 다른 관측으로 확인하는 경로다.

metadata가 없는 환경에서 실행 가능한 대체 조건이 없으면 전환 단계가 영원히 멈춘다. 그래서 실제 worker가 만들 수 있는 관측만 다음 표에 둔다.

| 단계 | metadata 조건 | 대체 조건 |
|---|---|---|
| `Switch/Started` | `IN_PROGRESS` | `Suspect`가 전환으로 확정됨 |
| `Resume/Started` | `SWITCHOVER_IN_POST_PROCESSING` | target writer 쓰기 개방 또는 `switchResumeTimeout` 만료 |
| `Settle/Started` | 사용하지 않음 | source 표준 discovery의 성공 current discovery generation과 target current discovery generation IP가 유일하게 일치 |
| `Settle/Done` | `COMPLETED` | `Settle/Started` 뒤 요청한 RDS `Refresh`의 새 성공 회차가 완료를 알림 |

함수가 없는 환경에서도 `Switch`와 `Resume`은 대체 조건으로 진행한다. `Settle/Started`는 source SQL 성공 discovery generation이 없으면 시작하지 않는다.

`Settle/Started` 뒤 metadata 완료를 볼 수 없으면 control이 RDS `Refresh`를 반복해서 요청한다. 첫 요청 하한은 `Settle/Started` 시각이고, 아직 `IN_PROGRESS`인 성공 결과를 받으면 다음 하한을 그 회차의 시작 시각으로 민다. 같은 결과만 만족하는 요청이 되지 않게 방금 본 회차보다 뒤에 시작한 결과를 요구하며, 중앙 RDS worker의 호출률 제한과 backoff는 [관측·판단·실행 문서](observation-control-execution.md)를 따른다.

이 RDS 경로는 정상 완료 확인이다. `Settle/Started` 뒤 `switchTimeout`이 만료되면 source 인계 증거는 이미 커밋돼 있으므로, 표준 이름과 사용자 TLS 값의 내구 게시를 확인한 뒤에만 남은 Ack 대기를 생략할 수 있다.

## 한방과 두방

한방과 두방은 target IP를 적용할 때 `PAUSE`를 사용했는지에 따라 갈리는 전환 경로다.

둘을 나누지 않으면 멈춘 적 없는 경로에 불필요한 `RESUME`을 만들거나, 멈췄을 수 있는 Pod를 해제하지 않고 끝낼 수 있다.

### 구분 기준

구분 기준은 선택한 적용 방법에 `PAUSE`가 포함되는지다.

전환을 감지한 시각으로 나누면 실제로 멈추지 않은 Pod에 불필요한 `RESUME`을 게시하거나, 멈춘 Pod의 해제를 빠뜨릴 수 있다. 그래서 다음 표처럼 적용 방법으로 한방과 두방을 고른다.

| green writer 상태 | `suspendBlueWriteConnections` | `dropBlueConnections` | 방법 | 경로 |
|---|---:|---:|---|---|
| 아직 쓰기 불가 | `false` | `false` | `reload` | 한방 |
| 아직 쓰기 불가 | `false` | `true` | `reloadKill` | 한방 |
| 아직 쓰기 불가 | `true` | `false` | `pauseReloadResume` | 두방 |
| 아직 쓰기 불가 | `true` | `true` | `pauseReloadKillResume` | 두방 |
| 이미 쓰기 가능 | 무시 | `false` | `reload` | 한방 |
| 이미 쓰기 가능 | 무시 | `true` | `reloadKill` | 한방 |

두 옵션의 기본값은 모두 켜짐이므로, green writer가 아직 개방되지 않았다면 기본 경로는 두방이다. 이미 green writer가 개방된 뒤 발견하면 `PAUSE`를 걸 이유가 없어 한방이다.

`dropBlueConnections`는 한방·두방을 정하는 값이 아니다. host를 바꾼 뒤 이전 blue 연결을 끊을지만 정한다.

### 한방

한방은 `PAUSE` 없이 target IP를 게시하고 곧바로 표준 이름 인계를 기다리는 경로다. 이미 target writer가 열렸거나 사용자가 suspend를 끈 경우에 쓸 수 있다.

```text
Switch/Started
    green IP를 게시
    reload 또는 reloadKill 실행
Switch/Done
    writer target-IP Desired에 Ack의 (Contract, appliedGeneration) 수렴 확인
Settle/Started
    source SQL discovery generation과 target IP의 유일 일치 확인
    표준 이름과 사용자 TLS 값을 게시하고 reload
Settle/Done
    표준 이름·TLS Desired에 Ack 수렴과 완료 조건 확인
```

한방에는 `Resume` 단계가 없다. `PAUSE`를 걸지 않았으므로 풀어야 할 정지가 없기 때문이다.

### 두방

두방은 target IP 게시 앞에 `PAUSE`를 시도하고 target writer가 열리면 별도 세대로 `RESUME`하는 경로다. 이 사이의 관측이 쓰기 요청을 새 target으로 넘길 시간을 만든다.

```text
Switch/Started
    A 연결에서 PAUSE 시작
    B 연결에서 green IP를 RELOAD
    필요하면 B 연결에서 이전 blue client 연결 정리
Switch/Done
    suspend Desired의 필수 적용과 PAUSE 시도를 Ack에서 확인
Resume/Started
    green writer 개방·SWITCHOVER_IN_POST_PROCESSING·switchResumeTimeout 만료 중 하나
    B 연결에서 RESUME
Resume/Done
    resume Desired의 writer Ack와 target-IP Desired의 reader Ack 수렴 확인
Settle/Started
    source SQL discovery generation과 target IP가 유일하게 맞으면 표준 이름과 사용자 TLS 값을 RELOAD
Settle/Done
    표준 이름·TLS Desired 게시와 완료 조건 확인
```

`PAUSE`는 전환 중 쓰기 요청을 기다리게 해 green으로 넘어갈 때 요청을 끊지 않는 이점이 있다. 그러나 `PAUSE`는 best-effort다. 실패해도 전환 자체를 막지 않고 실패 사실만 표시한다.

`RESUME`은 필수다. `PAUSE` 연결을 버리는 것만으로 PgBouncer가 풀리지 않는다. 이미 풀린 상태에서 다시 `RESUME`해도 무해하므로, `PAUSE`가 실행됐을 가능성이 있으면 실패·만료 어느 경우에도 먼저 `RESUME`한다.

## 1차 점프와 2차 점프

1차 점프는 이름이 흔들리는 동안 target IP로 이동하는 게시이고, 2차 점프는 source SQL이 인계를 증명한 뒤 표준 이름으로 돌아가는 게시다. 두 게시 사이가 길어질 수 있으므로 target 교체를 따라가는 규칙이 필요하다.

### 1차 점프: target IP 게시를 세대마다 고정한다

`Receipt`는 외부 효과 전에 status에 남겨 재시작 뒤 같은 게시를 재생하는 내구 기록이다. 1차 점프에서는 그룹마다 `(Contract, desiredGeneration)` 게시 목표와 target 역할·IP·port·적용 방법을 고정한다. 공통 재생·수렴 계약은 [실행·렌더링 문서의 `Started`·`Done` 절](execution-rendering.md#started는-재생하고-done은-수렴을-확인한다)을 따른다.

`Switch/Started` 전에 그룹마다 이 Receipt를 커밋한다. 재시작 뒤 같은 Receipt가 남아 있으면 최신 관측으로 target을 다시 고르지 않고, 그 Desired를 게시하거나 실제 Contract key에 이미 같은 내용이 있는지 확인한 뒤 Pod Ack의 `(Contract, appliedGeneration)` 수렴을 기다린다.

내구 게시 뒤 source 인계를 기다리는 동안 target discovery의 성공 current discovery generation이 바뀔 수 있다. target member가 교체됐거나 그룹별 IP 집합이 달라졌다면 control은 최신 target discovery generation에서 그룹의 역할과 IP를 다시 고르고, 그룹마다 새 `(Contract, desiredGeneration)` 목표를 가진 Receipt를 커밋한다. 기존 Receipt를 진행 중에 고치지 않고 새 게시를 순서대로 남긴다.

target 갱신은 `RELOAD` 또는 정책에 따른 `KILL_CLIENT`만 사용하고 이미 끝난 `PAUSE`를 다시 걸지 않는다. 새 target discovery generation이나 필요한 좌표 근거가 없으면 기존 게시를 추측으로 바꾸지 않는다.

이 갱신 경로는 `switchTimeout` 뒤에도 계속 유효하다. source SQL 인계가 늦어도 오래된 target IP를 무기한 방치하지 않고, 최신 target discovery generation을 관측할 때마다 같은 규칙으로 IP 게시를 따라간다.

### 표준 이름의 인계는 source SQL discovery generation으로 확인한다

인계 확인은 source의 표준 cluster endpoint로 실행한 SQL discovery가 target 물리를 구성원으로 보고한 사실이다.

표준 이름을 너무 일찍 게시하면 아직 blue를 가리키는 이름으로 되돌아갈 수 있다. source SQL 성공 current discovery generation의 member IP가 target current discovery generation IP와 유일하게 맞아야 한다.

```text
source의 표준 writer·reader cluster endpoint
                    │
                    ▼
source discovery SQL 성공
                    │
                    ├─ topology
                    └─ 그 결과의 member hostname을 DNS로 한 번 확인
                                      │
                                      ▼
                         source current discovery generation
```

cluster endpoint의 DNS 주소 자체는 비교하지 않는다. endpoint는 source SQL 연결 입력이고, 인계 증거는 그 SQL이 만든 member IP와 target IP의 일치다.

source SQL이 복구되지 않으면 표준 이름 전환을 추측하지 않는다. 그동안 내구화한 target IP 게시를 유지하되, target current discovery generation이 바뀌면 앞 절의 새 Receipt 경로로 최신 IP를 다시 게시한다.

### 2차 점프: 표준 이름으로 돌아간다

2차 점프는 green IP에서 표준 인스턴스 이름으로 바꾸는 게시다.

표준 이름은 오래 쓸 최종 좌표지만 전환 중에는 아직 blue를 가리킬 수 있다. 그래서 게시할 target member마다 다음 조건이 모두 필요하다.

```text
source 표준 discovery가 SQL에 성공해 만든 current discovery generation이 있음
AND
target current discovery generation에 게시할 member와 현재 IP가 있음
AND
그 target IP와 유일하게 일치하는 source 표준 member 이름이 있음
AND
그 표준 이름 좌표가 target member 신원에 도달함
AND
그 target IP 좌표도 같은 신원에 도달함
```

IP 하나만 건강하면 안 된다. source 표준 이름이 아직 blue를 가리키면 그 이름을 게시하는 순간 blue로 돌아갈 수 있다.

2차 게시의 역할과 member는 target lane의 최신 discovery generation에서 고른다. 여기서 `Fresh`는 관측 종류별 허용 간격 안에 있는 완료 결과를 뜻한다. 게시할 표준 이름은 source와 target 양쪽의 `Fresh` current discovery generation IP가 유일하게 일치할 때만 고른다. 여러 이름이나 member가 같은 IP에 걸리면 conflict이고 게시하지 않는다. green의 구성원 수가 blue와 다를 수 있으므로 준비 때 인스턴스 쌍을 미리 맞추지 않는다.

## Blue/Green 배포 묶음과 수명

Blue/Green 배포 묶음은 한 deployment의 신원과 source·target 관측 기준을 같은 수명으로 보존한 집합이다.

메타데이터 함수는 대상 endpoint를 주지만 배포 식별자를 주지 않는다. 신원과 구성원 자료를 따로 저장하면 어느 deployment의 좌표인지 잃는다.

RDS가 준 배포 식별자와 원본 ARN이 현재 CR의 cluster와 맞을 때만 다음 값을 하나의 묶음으로 인정한다.

```text
Blue/Green 배포 신원
├─ source
│  ├─ writer·reader endpoint
│  └─ start discovery generation: topology + member IP
└─ target
   ├─ writer·reader endpoint와 port
   ├─ member 목록
   └─ start discovery generation: topology + member IP
```

이 묶음은 CR `status.collect.blueGreen`에 보존할 수 있다. 배포 식별자와 구성원 목록을 따로 저장하지 않는다. 따로 저장하면 목록이 어느 배포에 속하는지 잃는다.

target port는 메타데이터 함수의 `TargetPort`를 우선하고, 함수를 쓸 수 없으면 RDS instance endpoint의 port를 쓴다. source의 `spec.discovery.port`와 같다고 가정하지 않는다.

RDS의 source-target `Relations`와 `MISSING_SOURCE`·`MISSING_TARGET`은 배포를 감사하는 사실이다. 구성원 수가 다를 수 있으므로 이 관계를 routing 쌍이나 게시 후보로 쓰지 않는다.

이 문서는 연속된 두 Blue/Green 배포 묶음에 D와 E라는 이름을 쓴다. D는 cursor가 아직 마무리하는 앞 묶음이고, E는 그 뒤에 관측된 묶음이다. 현재 관측이 D에서 E로 바뀌었는데 CR cursor가 아직 D를 마무리하고 있을 수 있다.

```text
D로 전환 시작
    -> cursor는 D를 고정
관측이 E로 교체
    -> collect는 E를 보관
    -> D를 마무리하는 판단은 E의 상태·좌표를 사용하지 않음
D 게시를 마무리하고 종료
    -> LastDeployment=D 기록
    -> 현재 collect가 E라면 E 묶음은 지우지 않음
```

`LastDeployment`는 “이미 처리한 배포인가”를 답하고, `blueGreen` 묶음은 “지금 관측되는 배포는 무엇인가”를 답한다. 둘을 하나로 합치지 않는다.

전환을 정상 완료했거나 실패 회수 게시를 끝내 실제로 종료했다면 해당 deployment를 `LastDeployment`에 남긴다. `Confirm`·`Suspect`에서 취소한 경우에는 target host를 게시하지 않았으므로 남기지 않는다.

AWS가 `COMPLETED`를 알려 줬다고 곧바로 묶음을 지우지 않는다. Manager가 아직 `RESUME`, `Settle`과 Pod Ack를 기다릴 수 있고, target 좌표가 마무리에 필요할 수 있다.

## 시간 제한과 만료

시간 제한은 전체 인계를 반드시 끝내는 deadline이 아니라, `PAUSE` 가능성과 중간 Desired를 방치하지 않도록 안전 회수 경로를 여는 경계다.

정상 전환은 source SQL 성공 discovery generation이 표준 이름의 인계를 증명할 때까지 기다린다.

### 두 시간 제한은 서로 다른 것을 잰다

`switchTimeout`은 전환 창이 오래됐을 때 안전 회수를 시작할 시점이고, `switchResumeTimeout`은 writer `PAUSE`를 붙들 수 있는 최대 시간이다. 둘을 섞으면 source 인계 증거를 기다리는 일과 쓰기 정지를 푸는 일이 같은 종료 동작으로 잘못 묶인다.

| 값 | 재는 것 | 기준 시각 | 기본값 |
|---|---|---|---:|
| `switchTimeout` | 중간 Desired와 `RESUME` 의무를 내구화하는 안전 회수 threshold. 전체 인계 종료 deadline은 아님 | `Confirm/Started`, `Suspect/Started` 또는 `Switch/Started` 중 처음 열린 cursor | 2분 |
| `switchResumeTimeout` | writer `PAUSE`를 붙들 수 있는 최대 시간 | `Switch/Done` | 30초 |

두 기본값은 앞의 전환 추적이 보여 준 시간 범위를 덮는다. `switchResumeTimeout` 30초는 t0 뒤 +11.2초에 green writer가 쓰기 개방된 값의 약 세 배다. `switchTimeout` 2분은 이름 교체 완료 +35.8초와 green 임시 이름 소멸 +80~84초를 모두 덮는다. 함수를 쓸 수 없는 환경에서 `Settle/Done`을 RDS로만 확인하면 중앙 RDS 주기 5분이 `switchTimeout` 2분보다 길어 매번 만료 경로로 닫히므로, `Settle/Started` 뒤 `Refresh`로 완료 확인 회차를 앞당긴다.

`switchTimeout`은 source SQL 성공 없이 표준 이름을 게시하거나 pre-Settle 전환을 끝내는 조건이 아니다. `switchResumeTimeout`은 target writer 개방을 끝내 관측하지 못해도 정지된 쓰기를 풀기 위한 writer 전이 조건이다.

```text
switchResumeTimeout 30s < agent.selfResumeAfter 1m < query_wait_timeout 120s
```

`selfResumeAfter`가 더 짧으면 정상 전환 중 Agent가 Manager보다 먼저 쓰기를 풀 수 있다. 더 길어도 PgBouncer가 먼저 요청을 오류로 풀어 버린 뒤에야 복구하게 된다.

### 전체 창의 시계는 처음 열린 때부터 잰다

전체 창의 시계는 전환 가능성을 처음 확인한 커서에서 시작한다. 단계가 바뀔 때 다시 시작하면 관측이 계속 실패하는 동안 안전 회수 시점도 계속 밀릴 수 있다.

```text
함수로 INITIATED 확인   Confirm/Started 시각
함수 없이 잠김 확인     Suspect/Started 시각
둘 다 놓침              Switch/Started 시각
```

단계가 바뀔 때마다 `Since`는 갱신하지만 `OpenedAt`은 갱신하지 않는다. `Since`는 현재 단계의 대기 시간이고 `OpenedAt`은 전체 창의 시간이다.

### `switchTimeout`이 만료되면

만료는 정상 `Settle` 조건과 별개의 안전 회수 경로를 연다. source 표준 discovery가 SQL에 성공하지 않았다면 `Settle/Started`로 들어가지 않고 표준 이름도 게시하지 않는다.

| 만료 시점 | 이미 게시된 상태 | 안전 회수 동작 |
|---|---|---|
| `Confirm/Started`·`Suspect/Started` | host 게시 없음 | blue host를 유지한 채 사용자 TLS 값의 Desired를 내구 게시한 뒤 `EndedAt`을 기록해 취소 |
| `Switch/Started`·`Switch/Done` | target-IP Desired, `PAUSE` 가능성 | `RESUME` Desired를 먼저 내구 게시하고 실제 Contract key의 target-IP Desired를 확인한 뒤 source 인계를 계속 기다림 |
| `Resume/Started`·`Resume/Done` | target-IP Desired와 resume Desired | 실제 Contract key에 두 Desired가 내구 게시됐는지 확인하고 source 인계를 계속 기다림 |
| `Settle/Started` | source 인계 확인 뒤 표준 이름·TLS Desired 게시 진행 중 | 그 Desired가 실제 Contract key에 내구 게시됐는지 확인한 뒤 남은 Ack 대기를 생략하고 종료 |

pre-Settle 만료에서는 cursor에 `Exit=Timeout`을 남기되 `EndedAt`은 기록하지 않는다. 재시작 뒤에도 target-IP Desired와 `RESUME` 의무를 재생하고, source SQL 성공 discovery generation이 도착하면 정상 `Settle` 조건을 다시 평가해야 하기 때문이다.

source 인계를 기다리는 동안 target current discovery generation이 바뀌면 [1차 점프 절](#1차-점프-target-ip-게시를-세대마다-고정한다)의 새 Receipt 경로로 최신 target IP를 게시한다. timeout은 target 관측과 갱신을 멈추는 신호가 아니다.

`Settle/Started`는 이미 source SQL 성공과 IP 유일 일치를 커밋한 상태다. 이 단계에서만 만료가 Agent Ack 대기를 생략할 수 있으며, 표준 이름과 사용자 TLS 값의 Desired를 실제 Contract key에 내구 게시하는 경계까지는 건너뛰지 못한다.

### `PAUSE`가 실행됐을 가능성이 있는 경우

일부 Pod가 `PAUSE`를 실행하고 아직 Ack하지 않았을 수 있다. 이 상태에서 cursor만 지우면 정상 계산은 blue로 돌아가지만 멈춘 Pod를 풀 주체가 사라진다.

```text
Switch/Started commit
    -> 일부 Pod가 PAUSE와 green RELOAD 수행
    -> 전환 실패 또는 timeout
    -> RESUME 게시를 먼저 완료
    -> 그 뒤에야 전환 종료 기록
```

Agent의 `selfResumeAfter`는 Manager가 사라졌을 때의 최후 안전망이지 이 복구 절차의 대체가 아니다.

## 전환 실패와 되돌림

전환 실패는 Aurora가 `SWITCHOVER_FAILED`를 알리거나 같은 target 출처의 상태가 이전보다 뒤로 간 사건이다. 이미 게시한 단계에 따라 `RESUME`, 주소 회수와 TLS 복원 의무가 다르므로 다음처럼 처리한다.

| 현재 단계 | 동작 |
|---|---|
| `Confirm`·`Suspect` | blue host를 유지한 채 사용자 TLS 값의 Desired를 내구 게시하고 창을 닫음 |
| `Switch/Started`·`Switch/Done` | `RESUME` 가능성을 먼저 처리하고 blue 주소와 사용자 TLS 값의 Desired를 내구 게시 |
| `Resume/Started`·`Resume/Done` | 남은 `RESUME` 의무를 먼저 내구 게시하고 blue 주소와 사용자 TLS 값의 Desired를 내구 게시한 뒤 종료 |
| `Settle/*` | 전환이 이미 끝난 뒤라 실패를 이 경로로 처리하지 않음 |

blue가 아직 읽기 전용이어도 blue 주소를 게시한다. blue가 다시 쓰기 가능해질 때까지 기다리면 실패한 green을 계속 가리키게 된다.

되돌림은 커서의 phase를 뒤로 돌리는 일이 아니다. 현재 전환을 끝내고 안정 상태의 새 계산이 blue를 가리키게 하는 것이다. 같은 전환 안의 `(phase, step)`은 앞으로만 가고, 다른 전환을 새로 여는 것은 후퇴가 아니다.

## Agent 적용과 전환 완료

Agent 적용은 control이 게시한 Desired의 `(Contract, desiredGeneration)`을 Pod의 PgBouncer 조작으로 옮기고, 필수 적용을 끝낸 세대를 Ack의 `(Contract, appliedGeneration)`으로 돌려주는 과정이다. 정확한 wire 의미는 [Agent 계약의 Ack 절](agent-contract.md#ack는-적용-세대의-영수증이다)을 따른다.

여러 Pod가 같은 Desired 목표를 적용해야 다음 단계로 갈 수 있으므로 각 Pod Ack가 그 목표에 수렴했는지 확인한다.

`Switch/Done`의 Ack는 필수 조각의 성공과 `PAUSE`·`KILL_CLIENT` 시도를 뜻하지만, 실제 paused 상태를 `SHOW STATE`로 확인한 증거는 아니다.

두방 경로는 `Resume/Started`에서 별도 `resume` Desired를 게시한다. 그룹마다 다른 진입·Ack 조건은 [Resume 절](#그룹마다-resume을-기다리는-조건이-다르다)을 따른다.

`Settle/Started`의 Desired에는 `PAUSE`를 넣지 않는다. 이미 green으로 가고 있는 연결을 표준 이름으로 바꾸는 일이므로, 다시 멈추면 얻는 것보다 잃는 것이 많다.

`clean cutover`는 Contract가 다른 Agent를 위해 옛 key와 현행 key를 병행하는 교체 절차다. 이 절차가 활성화되면 `AgentCutoverOnly`가 새 Blue/Green 게시 효과를 막고, 현재 phase·Receipt와 관측 근거는 유지한다. 그룹 순서와 key 수명은 [Agent 교체 문서의 clean cutover 절](agent-upgrade.md#contract-변경은-승인된-clean-cutover로-끝낸다)이 정한다.

`AgentCutoverOnly`는 그 절이 정한 키 정렬 reader 그룹 → writer 그룹 교체 순서와 Contract key 수명 경계를 그대로 실행한다. 옛 key 부재와 현행 Ack 수렴이 그룹마다 확인되면 Blue/Green scenario는 backend를 다시 고르지 않는다.

cutover 중 Receipt 재결속은 [Agent 교체 문서의 clean cutover 절](agent-upgrade.md#contract-변경은-승인된-clean-cutover로-끝낸다)이 정한다. Blue/Green scenario는 그 결과를 받은 다음 tick에 저장된 현재 phase부터 판단을 계속한다.

## 전환 중 구성원 수가 다를 때

Blue와 target의 구성원 수는 deployment를 준비하는 동안 달라질 수 있다. source-target instance를 일대일로 묶으면 증설·감축한 target 구성원을 게시 목록에 넣을 수 없다.

```text
blue  writer 1 + reader 1 = 2
      -> green writer 1 + reader 2 = 3
```

RDS의 `MISSING_SOURCE`, `MISSING_TARGET`은 양쪽 구성원 목록이 서로 다를 수 있다는 사실이다. green의 writer·reader 구성원 목록에서 게시할 대상을 고르며 blue 구성원과 일대일로 맞추지 않는다.

## Blue/Green이 진행 중일 때 blue 내부 failover

Blue/Green 창 안에서도 source cluster 자체의 writer failover가 일어날 수 있다.

이를 Blue/Green 인계로 오인하면 target으로 갈 좌표를 정하기 전에 일반 역할 변화와 섞인다.

source SQL discovery는 원본 역할을 계속 갱신하고, Blue/Green 시나리오는 target으로 갈 좌표만 결정한다.

`Suspect`가 사실은 일반 failover였으면 새 writer가 다시 쓰기 가능해지고 `Suspect` 취소 조건이 작동한다. `Settle`까지 끝난 뒤 blue 내부에서 일어난 다음 failover는 일반 writer 시나리오가 받는다.

Blue/Green cursor가 활성화된 동안 일반 writer 시나리오와 reader 시나리오가 동시에 같은 ConfigMap을 바꾸지 않는다.

## 상태와 재시작

Blue/Green 상태는 재시작 뒤 같은 전환 신원과 게시 의무를 복구하기 위한 내구 기록이다. worker connection과 cache는 사라지므로 관측값 자체와 재생해야 할 의도를 구분해 남겨야 한다.

### Cursor

`Cursor`는 진행 중이거나 마지막으로 끝난 Blue/Green 전환의 phase·step·신원과 게시 의무를 남기는 내구 상태다. 진행 중에는 판단과 재생에 쓰고, 끝나면 `EndedAt`이 있는 종착 기록으로 남는다.

```text
Transition = BlueGreen
Phase와 Step
Since          현재 단계가 열린 시각
OpenedAt       전체 전환이 열린 시각
EndedAt        종료 기록. 끝나기 전에는 0
Exit           정상·Timeout·Failed 경로
DeploymentIdentifier
SourceStartTopology
SourceStartMemberIPs
TargetWriterEndpoint
TargetReaderEndpoint
TargetPort
TargetReaders
그룹별 최신 target IP 게시 Receipt   key는 g.String()
OneShot        true면 Switch에 PAUSE가 없어 Resume을 생략하는 한방, false면 두방
그룹별 Published Receipt            key는 g.String()
```

그룹별 `Receipt`는 게시할 `(Contract, desiredGeneration)`, host 순서, port, 적용 방법과 TLS 임시값을 보존한다. Receipt는 그룹마다 하나씩이고 그 key는 `g.String()`이므로, 게시도 그룹마다 자기 Receipt 내용으로 나간다. 그 Receipt의 `convergedGeneration`은 Pod Ack의 `(Contract, appliedGeneration)`으로 수렴을 확인한 `desiredGeneration`을 남긴다.

`Started`는 게시 완료가 아니다. 게시 전에 `Receipt`를 커밋하면 재시작한 Manager가 같은 Desired 목표와 내용을 다시 만들 수 있다.

```text
Receipt 없음   최신 관측으로 아직 게시할 것을 정하지 못했거나 취소 가능한 단계
Receipt 있음   적힌 Desired 목표와 게시 내용을 그대로 재생
```

### `collect`

`collect`는 현재 관측 중인 Blue/Green deployment 묶음과 이미 처리한 마지막 deployment를 보존하는 상태 영역이다.

D와 E 두 신원을 섞으면 D의 전환을 E의 상태와 좌표로 끝내게 되므로, 묶음에는 두 lane의 start topology와 member IP 집합을 함께 남긴다.

D를 마무리하는 판단은 D의 source 기준을 유지한다. 다만 D가 게시한 target member가 교체되면 D 신원을 유지한 채 D의 최신 target current discovery generation으로 IP 게시를 갱신한다.

Manager가 재시작하면 cursor와 collect는 남지만 worker connection, probe Edge, cache, timer와 `Snapshot`은 사라진다. 새 Manager는 같은 deployment의 source start discovery generation을 discovery worker의 기준 상태로 넣는다. current discovery generation은 재시작 뒤 성공한 SQL과 같은 회차의 DNS로 다시 만들어야 한다. cursor의 미완료 Receipt와 실제 ConfigMap의 Contract key를 먼저 대조해 같은 `(Contract, desiredGeneration)` 게시를 재생하고 Pod Ack의 `(Contract, appliedGeneration)`을 확인한다. 새 target 성공 discovery generation이 확인되면 같은 deployment 안에서 target IP 갱신을 계속한다. 보존한 기준만으로 새 member나 새 게시 좌표를 꾸미지 않는다.

## 이 시나리오의 핵심 규칙

아래 목록은 앞 절의 메커니즘에서 따라오는 경계만 모은 요약이다. 이 목록만으로 새 판정을 만들지 않고, 단계 표와 관측 경로가 같은 조건을 가져야 한다.

- Blue/Green은 일반 failover와 다른 사건이다.
- 함수가 있으면 `Confirm`, 없으면 `Suspect`를 사용한다.
- `Confirm`·`Suspect`는 host를 게시하지 않고 빠른 관측만 준비한다.
- 준비 모드에서 target discovery, 두 lane의 discovery generation, 이름·IP probe와 TLS를 미리 준비한다.
- discovery SQL이 성공하면 그 결과의 member hostname만 같은 회차에서 한 번 DNS로 확인한다. 별도 DNS worker·cache·ticker는 없다.
- SQL 실패 시 DNS를 실행하거나 member IP를 갱신하지 않는다.
- source start topology와 member IP는 collect와 cursor에 묶어 재시작과 다음 deployment 사이에서 섞이지 않게 한다.
- target IP 게시는 그룹의 Receipt 하나에서는 고정하지만, target current discovery generation이 바뀌면 바뀐 그룹마다 새 Receipt로 최신 IP를 게시한다.
- 표준 이름으로 돌아가는 2차 게시에서는 source SQL 성공 current discovery generation과 target current discovery generation의 IP가 유일하게 맞고, 이름과 IP probe가 모두 같은 신원에 닿아야 한다.
- 전환 단계는 `Confirm/Suspect → Switch → Resume(두방만) → Settle`이다.
- 한 틱에 한 단계만 전진한다.
- 게시·확인·`PAUSE`·`RESUME`의 단위는 그룹이다. 순서는 reader 그룹을 `g.String()` 오름차순으로 돌고 writer 그룹을 마지막에 둔다.
- 활성 cursor 중에 보류하는 것은 새 그룹 생성뿐이다. 기존 그룹의 관측·게시·Ack 의무는 줄이지 않는다.
- `switchTimeout`은 처음 열린 시각부터 재며 단계 진행으로 연장하지 않는다. 만료는 안전 회수 경로를 열 뿐 pre-Settle 인계의 완료 deadline이 아니다.
- `switchResumeTimeout`은 writer `PAUSE`를 오래 붙들지 않기 위한 별도 제한이다. 그룹이 늘면 보류 창도 길어지므로 이 값이 덮어야 하는 범위를 그룹 수와 함께 본다.
- `PAUSE` 가능성이 있으면 실패·만료 뒤 `RESUME`을 먼저 처리한다.
- source SQL 성공 전의 timeout은 표준 이름을 게시하지 않는다. target 교체는 최신 target discovery generation의 IP 재게시로 따라간다.
- source 인계 뒤의 강행 종료도 실제 표준 이름·TLS Desired 게시를 확인한 뒤 `EndedAt`을 기록한다.
- 성공한 게시를 rollback하지 않는다. 새 최종 상태를 다시 게시한다.
- 현재 관측이 다른 deployment를 가리켜도 cursor의 전환 신원을 바꾸지 않는다.
- 게시한 deployment는 `LastDeployment`로 기억하고, 관측 중인 deployment 묶음과 섞지 않는다.
- 메타데이터 함수가 없어도 `Switch`와 `Resume`에는 `monitor`와 RDS를 이용한 대체 조건이 있다. RDS가 확정한 deployment 신원은 여전히 필요하고, `Settle`은 source SQL 성공 discovery generation을 기다린다.
- Contract clean cutover 동안 Blue/Green scenario는 현재 phase와 Receipt payload를 유지하고 backend를 다시 고르지 않는다. cutover 중 Receipt 재결속은 [Agent 교체 문서의 clean cutover 절](agent-upgrade.md#contract-변경은-승인된-clean-cutover로-끝낸다)이 정한다.

## 운영 표시는 공통 status 계약을 따른다

Blue/Green 고유 진행 정보는 `report`에 표시하고 공통 condition 체계를 새 분류로 갈라놓지 않는다. Agent의 self-resume이 발생하면 정상 제어 경로를 벗어났다는 뜻이므로 `SelfResumed`를 `Ready`의 중요한 `Reason`으로 올린다.