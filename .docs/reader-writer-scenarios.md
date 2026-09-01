# Reader와 Writer 시나리오
장르: 명세 · 수명: 시나리오 요구가 바뀔 때

## 목차

- [문서의 질문과 경계](#문서의-질문과-경계)
- [시나리오가 받는 사실과 내보내는 효과](#시나리오가-받는-사실과-내보내는-효과)
- [Reader는 현재 목록을 한 번 게시한다](#reader는-현재-목록을-한-번-게시한다)
- [Reader 구성원의 진입과 이탈](#reader-구성원의-진입과-이탈)
- [Writer 장애 조치는 reader 축소 금지 창을 연다](#writer-장애-조치는-reader-축소-금지-창을-연다)
- [Writer 창은 네 커밋으로 Apply를 완결한다](#writer-창은-네-커밋으로-apply를-완결한다)
- [이전 writer의 복귀·삭제·만료가 Settle로 합류한다](#이전-writer의-복귀삭제만료가-settle로-합류한다)
- [Runtime은 주기와 재시작을 이어 간다](#runtime은-주기와-재시작을-이어-간다)
- [근거 부족과 새 failover는 현재 상태를 안전하게 다룬다](#근거-부족과-새-failover는-현재-상태를-안전하게-다룬다)
- [확인해야 할 결과](#확인해야-할-결과)
- [이 문서의 범위 밖](#이-문서의-범위-밖)

이 문서는 Aurora의 평상시 reader 변화와 writer 장애 조치를 관측부터 적용 뒤 확인까지 따라간다. CR 하나에는 writer PgBouncer와 reader PgBouncer가 한 벌씩 있고, topology가 바뀌어도 Kubernetes Service와 Deployment는 그대로다. 바뀌는 것은 PgBouncer가 사용할 backend 인스턴스 이름 목록이다.

## 문서의 질문과 경계

Reader·writer 시나리오는 정제된 현재 사실을 받아 다음 backend 목록과 필요한 전환 상태를 결정하는 control 규칙이다. 두 시나리오를 함께 설명하는 이유는 writer가 바뀔 때 Aurora의 이전 writer가 잠시 reader 목록에서도 사라져 두 목록의 변경을 따로 처리할 수 없기 때문이다.

```text
쓰기 client -> writer Service -> 고정 writer Deployment -> writer backend 이름 -> Aurora writer
읽기 client -> reader Service -> 고정 reader Deployment -> reader backend 이름 목록 -> Aurora readers
```

Reader 시나리오는 현재 건강한 목록을 한 번 계산한다. Writer 시나리오는 이전 writer의 복귀를 기다리는 동안 reader 목록 축소를 늦추므로 여러 tick에 걸친 전환 상태를 남긴다. 한 tick에는 Blue/Green, writer, reader 가운데 topology 판단 하나만 실행한다.

이 문서는 Deployment·Service·PDB를 만들거나 바꾸지 않는다. Workload는 CR 설정의 함수이며 topology 판단과 다른 축이다. ConfigMap의 렌더링 형식과 Agent 명령의 세부 계약은 [실행과 렌더링 문서](execution-rendering.md)를 함께 참조한다.

## 시나리오가 받는 사실과 내보내는 효과

시나리오의 입력은 Observe의 원자료가 아니라 control이 한 번 정제한 Evidence다. 원자료를 각 시나리오가 다시 읽으면 같은 인스턴스를 writer 쪽에서는 건강하다고 보고 reader 쪽에서는 건강하지 않다고 보는 모순이 생길 수 있다.

Observe는 SQL discovery, 인스턴스 이름 monitor, RDS, Kubernetes 관측을 각 cache slot에 기록한다. Runtime은 그 cache와 CR을 Snapshot으로 조립한다. Evidence는 Snapshot에서 확정 writer, 구성원별 health·missing, 현재 게시 목록, 근거 부족 여부를 한 번 계산한다. 이 경계와 Freshness의 공통 설명은 [관측·판단·실행 문서](observation-control-execution.md)를 참조한다.

```text
실행 주체와 입력

Aurora SQL ── discovery 3s ─┐
인스턴스 이름 ─ monitor ────┼─> observe cache의 단일 writer slot
RDS API ─ 주기/Refresh ─────┤          │
Kubernetes informer ─────────┘          │ Runtime이 Snapshot 조립
                                        ▼
control: Evidence 정제
  - writer 권위, health, missing, 현재 게시, 근거 부족
  - topology 주도권 하나 선택
                                        │
                                        ▼
reader 또는 writer 시나리오
  - Decision의 게시 의도·cursor·RDS Refresh·다음 tick
  - ObservationPlan의 discovery·metadata·monitor 정책과 주기
                                        │ 상태를 먼저 커밋
                 ┌──────────────────────┴─────────────────────┐
                 ▼                                            ▼
Runtime -> observe.Coordinator                    공통 쓰기 권한 -> Apply
plan을 기계적으로 적용                            ConfigMap의 현행 Contract key 게시
worker 집합·주기·slot 수명 동기화                  -> Agent reload/reloadKill
                 │                                -> 역할 Pod의 (Contract, generation) Ack
                 └──────── 다음 Snapshot <───────────────┘

실패 경로
  discovery 실패       -> missing을 세지 않고 직전 성공 generation 유지
  완료된 monitor 실패  -> health 실패 사실로 정제
  worker stall          -> 결과가 없으므로 Unknown, 현재 게시 유지
  쓰기 권한이 닫힘      -> 판단과 보고는 남고 Apply만 나가지 않음
  Ack 미수렴            -> cursor가 현재 단계에 머물고 다음 tick에서 재확인
```

시간 3종의 뜻과 기본값은 `operations.md`가 정본이다. 이 문서에서 중요한 사용 지점은 관측 주기가 다음 회차를 시작하고, `--postgres-timeout`이 시작한 discovery·monitor 회차의 연결과 query를 함께 제한하며, `--postgres-connect-interval`과 실패 backoff는 연결 수명을 따로 다룬다는 것이다. timeout으로 끝나 `ObservedAt`이 남은 실패와 아무 결과가 없는 worker stall은 같은 값이 아니다.

SQL discovery가 반환한 인스턴스 이름은 writer 권위이면서 monitor와 backend 게시에 바로 쓸 수 있는 좌표다. 따라서 평상시 discovery와 게시에는 DNS 단계가 필요 없다. 같은 인스턴스 이름으로 monitor하고 backend에 게시한다. Endpoint DNS는 writer 선택, reader 선택, 전환 완료, 게시 후보의 근거가 아니다. Blue/Green에서만 성공한 SQL 회차 안의 DNS 단계가 필요하며 그 경로는 이 문서 범위 밖이다.

`Receipt`는 게시 직전에 확정한 Contract, backend 이름·적용 방법·generation을 재시작 뒤 같은 Apply에 쓰도록 남긴 내구 기록이다. 실제 Apply를 결정하는 tick에서는 현재 Evidence로 이름을 고르지만, Receipt를 이미 커밋한 Apply는 재시작 뒤 그 tuple과 이름 목록만 재생한다.

## Reader는 현재 목록을 한 번 게시한다

Reader 시나리오는 현재 Evidence로 다음 reader backend 목록 하나를 만드는 무상태 판단이다. 게시 뒤 반드시 이어서 해야 할 외부 변경이 없으므로 topology cursor가 필요하지 않다. Runtime이 다음 tick을 시작하면 같은 계산을 다시 한다.

이 목록은 Aurora reader endpoint를 대신한다. PgBouncer는 endpoint 뒤의 현재 reader inventory를 스스로 열거하지 않으므로, 시나리오가 사용할 인스턴스를 직접 고르고 comma-separated host list로 게시해야 한다. Agent는 그 목록을 `[databases]`의 `host`에 넣고, `load_balance_hosts=round-robin`과 `server_round_robin=1`로 새 server connection과 기존 server connection의 사용을 reader 전체에 분산한다.

목록은 다음 순서로 만든다.

```text
건강한 reader가 있음, writerIsAlsoReader=false
    -> 건강한 reader만

건강한 reader가 있음, writerIsAlsoReader=true
    -> 건강한 reader와 건강한 writer

건강한 reader가 없음
    -> writer 하나를 fallback으로 사용
```

후보는 인스턴스 이름 오름차순으로 정렬한다. SQL 행이나 map 순서가 목록에 새면 내용이 같은데도 새 generation과 reload가 생기기 때문이다. `writerIsAlsoReader`는 건강한 reader가 있을 때 writer를 함께 넣을지만 정한다. reader 풀이 비었을 때 writer fallback을 허용할지는 정하지 않는다.

빈 reader 목록은 모든 읽기 연결을 실패시키고 마지막 host가 회복했을 때 자동으로 돌아올 경로도 없앤다. 그러므로 Reader 목록은 비우지 않으며, 마지막 host는 unhealthy여도 제거하지 않는다.

Reader 판단은 `Decision`에 게시 의도를 내고 공통 쓰기 권한을 지난다. Apply가 reader ConfigMap의 현행 Contract key를 게시하면 Agent가 backend 목록을 다시 읽고, Runtime은 역할 Pod의 Ack tuple을 다음 Snapshot에서 확인한다. 같은 Evidence와 같은 현재 게시를 다시 계산한 두 번째 tick은 ConfigMap 쓰기나 Agent 명령을 만들지 않는다.

목록을 만드는 규칙이 여러 시나리오에 흩어지면 같은 Evidence에서 서로 다른 reader 목록이 나올 수 있다. 그래서 Writer나 Blue/Green 전환이 주도권을 가진 동안 reader 시나리오 자체는 실행하지 않는다. 다만 writer 시나리오는 같은 reader 목록 계산을 호출해 현재 건강 후보를 얻는다.

## Reader 구성원의 진입과 이탈

Reader 구성원의 수명은 backend 포함 여부를 정하는 health gate와 monitor 대상 수명을 정하는 missing gate가 함께 관리한다. 두 gate를 나누는 이유는 failover 중 이전 writer처럼 discovery에서 잠시 사라진 인스턴스를 계속 확인해야 하기 때문이다.

새 reader는 다음 경로로 들어온다.

```text
Observe: 성공한 discovery가 새 인스턴스 이름을 포함한 generation 게시
  -> Coordinator: 이미 전달받은 monitor 정책으로 이름 좌표 worker와 slot 동기화
  -> Observe: 같은 cache slot에 성공 횟수와 지속 시간 누적
  -> 다음 Snapshot과 Evidence: health gate를 통과한 reader 사실 생성
  -> reader 판단: 이름순 후보에 포함
  -> Apply: reader ConfigMap 게시와 Agent 적용
```

새 이름을 발견한 것과 건강하다고 확인한 것은 다른 사실이다. health gate를 통과하기 전에는 새 reader를 backend에 넣지 않고 기존 게시를 유지한다.

기존 reader가 성공한 discovery 결과에서 사라지면 missing 횟수와 최초 부재 시각을 누적한다. `control`은 `missingThreshold`와 `missingAfter`를 `ObservationPlan`의 monitor 정책으로 정한다. `observe.Coordinator`는 두 조건을 모두 넘기 전까지 discovery generation에서 유도한 이름 monitor와 cache slot을 유지한다. discovery 회차 자체가 실패했으면 부재를 세지 않는다. 조회 실패를 삭제로 읽으면 살아 있는 reader의 monitor를 끄게 된다.

```text
성공한 discovery에서 이름이 사라짐
  -> missing 유예 중: monitor와 cache slot 유지
  -> monitor가 unhealthy gate 통과: backend에서는 제외 가능
  -> missing gate도 통과: Coordinator가 worker를 동기 종료하고 slot 정리
```

Health도 횟수와 지속 시간을 모두 본다. 연속 실패가 `unhealthyThreshold` 이상이고 실패 지속 시간이 `unhealthyAfter` 이상이면 unhealthy가 된다. 이미 unhealthy인 대상은 연속 성공이 `healthyThreshold` 이상이고 성공 지속 시간이 `healthyAfter` 이상일 때만 회복한다. 성공과 실패가 번갈아 나오면 어느 쪽도 통과하지 않아 현재 상태를 유지한다.

마지막 reader host에는 빈 목록 금지가 health 제거보다 우선한다. 반대로 missing gate까지 통과해 관측 대상에서 사라진 인스턴스는 목록 후보가 아니며 slot도 남기지 않는다. 같은 프로세스 안에서 plan 변경 때문에 worker만 다시 시작할 때는 [관측·판단·실행 문서](observation-control-execution.md)의 cache slot 단일 writer와 수명 계약에 따라 기존 카운터를 이어 간다.

## Writer 장애 조치는 reader 축소 금지 창을 연다

Writer 전환 창은 새 writer를 게시한 뒤 이전 writer가 reader로 돌아오거나 대기 시간이 끝날 때까지 reader 목록 축소를 늦추는 상태다. 두 인스턴스 cluster에서는 reader가 writer로 승격되는 순간 실제 reader가 잠시 0개처럼 보여, 현재 사실을 매 tick 그대로 게시하면 읽기 용량이 불필요하게 줄어든다.

```text
장애 조치 전       writer=old-writer   reader=[reader-1]
새 writer 승격     writer=reader-1     reader=[]
이전 writer 복귀   writer=reader-1     reader=[old-writer]
```

전환 창 안에서는 writer를 새 이름으로 게시할 수 있지만 현재 reader 게시 목록을 줄이지 않는다. 새로 건강해진 reader는 뒤에 붙일 수 있으므로 창의 뜻은 동결이 아니라 축소 금지다. reader가 하나도 없어 fallback이 필요하면 writer 게시와 함께 reader fallback도 게시한다.

창 안의 reader 목록은 현재 ConfigMap에 게시된 순서를 먼저 그대로 두고, 현재 건강 후보 가운데 게시 목록에 없는 이름만 결정적 순서로 뒤에 붙이며 중복을 제거한다. 기존 순서를 다시 정렬하면 목록을 줄이지 않았는데도 새 generation과 reload를 만들기 때문이다.

2멤버 Aurora 클러스터에서 RDS `Started failover` 이벤트를 t0로 삼아 장애 조치를 30회 반복하고 1초 간격으로 관측했다. 새 writer는 +6.2초에 응답을 시작하며 SQL discovery에 보였고, 이전 writer는 +6.4초에 목록에서 사라져 +16.8초에 reader로 돌아왔다. 이전 writer의 부재는 8.8초에서 13.7초였다. Writer endpoint DNS 전환은 +15.3초, reader endpoint DNS 전환은 +41.6초였으므로 DNS를 기다리면 SQL discovery보다 늦다.

별도로 300밀리초 간격으로 594회 관측한 failover 추적에서는 새 writer가 약 22초에 보였고 이전 writer가 약 32초에 돌아왔으며, 그 사이 reader 목록이 약 10.5초간 비었다. 이 공백 때문에 reader 축소 금지 창은 매 failover마다 필요하다.

이 실측은 DNS를 쓰라는 뜻이 아니다. Writer 전환은 SQL discovery가 확정한 인스턴스 이름이 현재 게시 writer와 달라졌을 때 연다. Monitor의 역할 결과는 `Fresh`한 `InRecovery=true`일 때 잘못된 writer 게시를 거부할 뿐 새 writer를 고르지 않는다. 근거가 부족하면 창을 열지 않고 현재 게시를 유지한다.

## Writer 창은 네 커밋으로 Apply를 완결한다

Writer 창은 외부 게시 직전의 `Started`와 해당 tuple의 Agent Ack를 확인한 `Done`을 writer·reader에 각각 적용하는 네 단계 전환이다. 상태를 먼저 커밋하는 이유는 Manager가 어느 경계에서 재시작해도 같은 Apply를 재생할 수 있게 하기 위해서다.

| 단계 | 커밋하는 상태 | 외부 효과 | 다음 조건 |
|---|---|---|---|
| `Switch/Started` | 새 writer·이전 writer·writer Receipt·tuple | writer 현행 Contract key 게시. 필요하면 reader fallback도 함께 게시 | 게시를 시작했으면 같은 Receipt만 재생 |
| `Switch/Done` | writer tuple 수렴과 `Since` | 없음 | 역할 Pod의 writer Ack tuple 수렴 |
| `Settle/Started` | 새로 계산한 reader 목록·reader Receipt·tuple | reader 현행 Contract key 게시 | 게시를 시작했으면 같은 Receipt만 재생 |
| `Settle/Done` | reader tuple 수렴과 종료 시각 | 없음 | reader Ack tuple 수렴 뒤 전환 종료 |

다음 그림은 네 커밋과 외부 게시, Ack 수렴, 30초 창이 닫혀 reader 게시로 이어지는 순서를 보여 준다.

```text
시간 ──────────────────────────────────────────────────────────────────────────────>

[Switch/Started 커밋]
        │
        ├─ writer 현행 Contract key 게시
        └─ 필요 시 reader fallback을 현행 Contract key에 동시 게시
                         │
                 writer Ack 수렴을 기다림
                         ▼
[Switch/Done 커밋: Since] ──────────────── 30초 창 ────────────────┐
                         │                                         │
                         ├─ 이전 writer 복귀                       │
                         ├─ RDS 삭제 확인                          ├─ 창 닫힘
                         └─ 30초 만료 ─────────────────────────────┘
                                                                   ▼
[Settle/Started 커밋] ── reader 현행 Contract key 게시 ── reader Ack 수렴을 기다림
                                                                   │
                                                                   ▼
                                                        [Settle/Done 커밋]
```

한 tick에는 phase와 step 하나만 전진한다. `Started` 커밋에는 재생에 필요한 Contract, host·port·mode·generation이 있어야 한다. Receipt가 없는 `Started` 상태에서는 최신 Evidence로 payload를 새로 고르지 않고 근거 부족으로 머문다.

Writer `Switch`의 Apply 방법은 `dropOldWriterConnections`가 false면 `reload`, true면 `reloadKill`이다. `reloadKill`은 설정을 읽은 뒤 `close_needed`인 이전 server 연결의 client를 끊는다. Failover는 Aurora가 이미 이전 writer 연결을 끊은 사건이므로 `PAUSE`를 사용하지 않는다. `PAUSE`는 새 writer로 다시 연결한 client까지 멈춰 쓰기 공백만 늘린다.

`writerChangeTimeout` 30초는 창을 처음 연 `OpenedAt`이 아니라 `Switch/Done`에 들어간 `Since`부터 잰다. Writer ConfigMap 게시와 Agent Ack에 걸린 시간은 이전 writer의 복귀를 기다리는 시간에 포함하지 않는다. 이 값은 내부 시나리오 상수이며 CR field나 process flag가 아니다. [configuration.md](configuration.md)는 같은 값을 일반 failover의 30초 창으로 설명하고, [operations.md](operations.md)는 `--writer-change-timeout` option을 만들지 않는 이유를 적어 둔다.

Writer Apply는 writer ConfigMap만 바꾸는 것이 원칙이다. 창 안에서 reader 목록을 줄이지 않는다. 빈 reader 풀을 막는 fallback만 writer 게시와 같은 tick에 reader Apply를 허용한다.

## 이전 writer의 복귀·삭제·만료가 Settle로 합류한다

`Settle`은 이전 reader 목록에 주소 하나를 더하거나 빼는 델타가 아니라 그 시점의 Evidence로 전체 reader 목록을 다시 만드는 단계다. 창 안에도 discovery와 monitor가 계속 돌아 새 reader가 생길 수 있으므로 델타만 적용하면 그 구성원을 놓친다.

이전 writer가 discovery에서 사라져도 missing 유예가 끝나기 전에는 monitor 대상과 cache slot을 유지한다. 이름 monitor가 이미 돌고 있으므로 이전 writer가 reader로 돌아온 직후부터 health 성공 횟수와 지속 시간을 이어서 셀 수 있다. Health gate를 통과하면 Settle 목록에 넣는다.

이전 writer가 재시작 중인지 삭제됐는지는 SQL discovery와 monitor만으로 구별하기 어렵다. `Switch/Done` 뒤 이전 writer가 성공한 discovery에서 사라진 것을 본 tick에는 RDS 중앙 worker에 `Refresh(cr, After)`를 한 번 요청한다. `After`는 창의 `Since`가 아니라 사라짐을 관측한 시각이다.

요청 뒤 시작한 성공 회차만 삭제 근거다. `LastSuccess.StartedAt > After`인 완성된 inventory에서 instance 상태가 `DELETING`이거나 이름이 없으면 즉시 Settle로 간다. 새 결과가 `AVAILABLE`이면 같은 창에서 After를 밀어 다시 요청하지 않고 원래 timeout을 기다린다. RDS 실패나 요청 전에 시작한 결과도 창을 닫지 않는다.

```text
이전 writer 복귀 + health 통과
  -> 새 writer는 reader 후보에서 제외
  -> 이전 writer와 창 중 새로 건강해진 reader를 포함

RDS로 삭제 확인 또는 timeout 만료
  -> 새 writer는 reader 후보에서 제외
  -> 이전 writer는 포함하지 않음
  -> 다른 reader가 없으면 writer fallback
```

삭제 확인은 timeout 경로를 앞당길 뿐 다른 결과를 만들지 않는다. RDS가 답하지 않아도 `Switch/Done`의 `Since`부터 30초가 지나면 정상적으로 Settle한다. 만료는 장애 오류가 아니라 이전 writer를 더 기다리지 않기로 한 안전한 종료이며, RDS 때문에 창을 무한히 유지하지 않는다.

## Runtime은 주기와 재시작을 이어 간다

Runtime은 한 CR의 tick을 직렬로 이어 writer 전환과 관측 작업의 수명을 유지하는 실행 주체다. Writer 창은 여러 tick과 재시작을 건너므로, 각 tick의 timer·worker·Snapshot이 따로 움직이면 같은 단계를 중복 Apply하거나 서로 다른 시점의 관측을 섞을 수 있다.

Runtime은 timer·watch 알림, observe.Coordinator 수명, 다음 Snapshot 조립을 소유하고, 시나리오가 요청한 다음 tick과 ObservationPlan을 적용한다. 평상시에는 control tick 1초, SQL discovery 3초, monitor 10초를 사용한다. Writer 창 안에서는 이 CR의 control tick과 monitor만 100밀리초로 올리고 SQL discovery는 3초를 유지한다. 단계 하나를 tick 하나에만 커밋하고 돌아온 이전 writer의 health를 빠르게 확인해야 하기 때문이다. Aurora가 새 topology를 보여 주는 시각은 discovery를 더 자주 실행해도 앞당겨지지 않는다.

```text
                    평상시   writer 창 안
control tick          1s       100ms
monitor               10s      100ms
SQL discovery          3s        3s
```

가속은 해당 CR에만 적용한다. 다른 CR의 tick과 monitor를 바꾸지 않는다. `Settle/Done` 뒤에는 control tick과 monitor를 평상시 주기로 되돌린다.

Manager가 writer 창에서 재시작해도 CR에는 Transition·Phase·Step·Since·OpenedAt과 writer·reader Receipt가 남는다. 새 Manager는 실제 ConfigMap의 Contract key와 Pod Ack를 다시 읽고, `Started` Receipt가 있으면 같은 payload와 tuple만 재생한다. 해당 key가 이미 같은 내용이면 Apply는 쓰기를 생략한다. 메모리의 준비된 명령이나 timer를 재생하지 않는다.

Reader 시나리오는 cursor가 없다. Manager 재시작 뒤 cache가 비어 있으면 discovery와 health 근거가 다시 쌓일 때까지 현재 Desired를 유지한다. 완료된 실패와 worker stall, 미관측, 성공한 빈 결과의 차이는 [관측·판단·실행 문서](observation-control-execution.md)의 Evidence 규칙을 그대로 따른다.

## 근거 부족과 새 failover는 현재 상태를 안전하게 다룬다

진행 중 상황에 대한 반응은 이미 성공한 Apply를 되돌리지 않으면서 최신 확정 사실을 따라가는 규칙이다. 이 경계가 없으면 오래된 cursor를 끝내느라 더 최신 writer 게시를 늦추거나, 근거가 잠시 사라졌다는 이유로 정상 게시를 지울 수 있다.

근거가 부족해지면 현재 게시와 cursor 단계에 머문다. Cursor를 뒤로 돌리거나 종료 시각을 새로 기록하지 않는다. Ack가 아직 수렴하지 않았으면 같은 tuple을 다음 tick에서 다시 확인한다.

Writer 창 안에서 SQL discovery가 또 다른 writer를 확정하면 현재 writer 전환 cursor를 최신 writer를 위한 새 `WriterChange`로 교체한다. 진행 중 전환을 끝낼 때까지 새 writer를 기다리지 않는다. 각 Apply는 `(Contract, generation)` 단위로 완결돼 있으므로 이미 성공한 ConfigMap 게시를 rollback하지 않고, 새 전환이 현재 게시를 기준으로 다시 시작한다.

Blue/Green cursor가 활성화됐거나 SQL discovery writer가 유일하지 않거나, 필요한 Evidence가 부족하거나, writer 후보가 `Fresh`한 monitor에서 읽기 전용으로 확인되면 writer 판단을 시작하거나 전진하지 않는다. Contract clean cutover 중에는 topology Evidence와 cursor를 유지하되 새 reader·writer 게시 효과를 만들지 않는다. cutover가 끝나면 기존 Receipt의 host·port·mode는 유지하고 tuple만 현행 Ack에 다시 묶은 뒤 현재 단계에서 계속한다. 현재 CR이 삭제 중이거나 소유 대상이 아닐 때도 외부 Apply를 만들지 않는다. 공통 쓰기 권한은 판단 결과를 바꾸지 않고 허용되지 않은 Apply만 억제한다.

## 확인해야 할 결과

확인 결과는 시나리오의 입력과 현재 상태가 같을 때 반드시 같은 외부 효과가 나오는 관찰 가능한 계약이다. 구현 함수나 내부 struct 목록 대신 게시 내용, 단계, 주기, 재시작 뒤 효과를 확인해야 설계가 바뀌어도 같은 안전성을 지킬 수 있다.

| 상황 | 기대 결과 | 경계 |
|---|---|---|
| reader 추가 | health gate 뒤 이름순 목록에 추가 | discovery 등장만으로 넣지 않음 |
| reader 일시 부재 | missing 유예 중 monitor와 slot 유지 | discovery 실패를 부재로 세지 않음 |
| reader flap | 연속 횟수·시간을 모두 못 넘으면 현재 목록 유지 | 한 번의 성공·실패로 흔들지 않음 |
| reader 전멸 | writer fallback으로 목록 유지 | 마지막 host를 unhealthy만으로 제거하지 않음 |
| writer 변경 | `Switch`에서 writer 현행 Contract key 게시 | Pod rollout이나 endpoint DNS 대기 없음 |
| writer Apply | 옵션에 따라 reload 또는 reloadKill | PAUSE를 사용하지 않음 |
| writer 창 | reader 게시 목록 축소 금지, 새 후보 추가 허용 | 빈 풀 fallback은 즉시 게시 |
| 이전 writer 복귀 | Settle에서 전체 reader 목록 재계산 | 이전 목록에 한 주소만 더하지 않음 |
| 이전 writer 삭제 | 요청 뒤 시작한 RDS 근거로 timeout을 앞당김 | AVAILABLE이면 반복 Refresh하지 않음 |
| RDS 무응답 | `Switch/Done`의 `Since`부터 30초 뒤 Settle | RDS를 창 종료의 유일한 길로 만들지 않음 |
| 창 중 두 번째 failover | 최신 writer 전환으로 cursor 교체 | 진행 중 전환 완료를 기다리지 않음 |
| 재시작 | Receipt·Contract별 ConfigMap key·Ack tuple로 같은 게시 재생 | 메모리 명령이나 새 payload 선택 없음 |
| 같은 사실의 다음 tick | 외부 쓰기 없음 | 같은 ConfigMap을 다시 게시하지 않음 |

이 표는 세부 test 이름이나 구현 배치를 정하지 않는다. 실제 검증은 커밋→Apply→Ack 경계와 Runtime 재시작을 통과해야 하며, phase를 직접 주입해 중간 경계를 건너뛰면 안 된다.

## 이 문서의 범위 밖

가용 영역별 reader Deployment, filter별 여러 reader pool, instance별 Kubernetes 자원은 고정된 두 data plane 전제를 바꾸는 별도 기능이다. 현재 reader 목록 계산에 옵션 하나를 추가하면 workload 수명과 routing 책임이 뒤섞인다.

그 기능이 필요해지면 CRD 표면, 여러 workload의 소유권, RDS metadata Freshness, 빈 zone의 fallback을 새 설계로 함께 결정한다. 이 문서는 그 미래 기능의 RDS Refresh 하한이나 임시 cursor를 미리 정하지 않는다.
