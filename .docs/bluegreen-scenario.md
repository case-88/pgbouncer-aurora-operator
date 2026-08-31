# Blue/Green 전환 시나리오
장르: 명세 · 수명: Blue/Green 요구가 바뀔 때

이 문서는 Aurora Blue/Green 전환을 어떻게 감지하고, 어떤 좌표로 바꾸며, 여러 틱에 걸쳐 어떻게 끝내는지를 설명한다.

`reader-writer-scenarios.md`의 장애 조치는 인스턴스의 역할이 바뀌는 사건이다. Blue/Green은 이름이 가리키는 물리 클러스터 전체가 바뀌는 사건이다. 두 사건은 비슷해 보여도 위험이 다르다.

- `aurora_replica_status()`만으로는 Blue/Green 전환 자체를 알 수 없다.
- 이름이 살아 있는 채로 다른 물리 인스턴스를 가리킬 수 있다.
- green에는 전환 동안만 존재하는 임시 이름이 생기고 나중에 사라진다.
- Aurora 쪽 전환이 실패하면 blue로 돌아갈 수 있다.
- 새 물리 인스턴스의 IP는 전환 창 동안 살아 있지만 이름과 DNS는 서로 다른 시각에 바뀐다.

그래서 Blue/Green은 writer 장애 조치와 별도의 시나리오로 처리한다.

```text
Blue/Green 관측
    -> Switch: green IP로 1차 이동
    -> Resume: PAUSE를 쓴 경우에만 해제
    -> Settle: 표준 이름으로 2차 이동
```

## 이 시나리오에서 쓰는 관측

`SQL discovery`는 구성원의 이름과 역할을 찾는다. `monitor`는 각 구성원에 직접 연결한다. Blue/Green 메타데이터 함수는 전환 단계를 빠르게 알려 주고, RDS는 배포 식별자와 원본·대상 관계를 보충한다. DNS `resolve`는 이름이 현재 어느 IP를 가리키는지만 확인한다.

```text
SQL discovery
    현재 blue·green 클러스터의 writer·reader 인스턴스와 이름

monitor
    이름 또는 IP 좌표가 실제로 어느 인스턴스에 닿는지

Blue/Green 메타데이터 함수
    INITIATED · IN_PROGRESS · POST_PROCESSING 같은 세밀한 전환 상태

RDS
    배포 식별자, 원본·대상 관계, 인스턴스 상태·포트·가용 영역

DNS resolve
    특정 이름이 지금 반환하는 IP와 이름의 이동 여부
```

이 관측들은 서로 대신할 수 없다. 메타데이터 함수는 배포 식별자를 주지 않고, RDS는 전환 구간을 충분히 빠르게 알려 주지 않으며, `monitor`는 이름이 가리키는 대상만 확인한다.

## Blue/Green 지원 여부

CR의 `spec.topologyPolicy.bluegreen.enabled`가 Blue/Green 관측과 전용 시나리오를 켜고 끈다.

꺼도 Aurora 전환 자체가 사라지는 것은 아니다. 전용 시나리오가 동작하지 않으므로 writer·reader 시나리오가 결국 새 topology를 따라가지만, backend 연결이 끊긴 시간이 더 길어질 수 있다.

이 값은 접속 방법이 아니라 Aurora topology 변화에 반응하는 방법이므로 `discovery`가 아니라 `topologyPolicy`에 둔다.

## 전환을 어떻게 알아채는가

### 주 경로: Blue/Green 메타데이터 함수

메타데이터 워커 하나가 원본과 대상 연결을 함께 가지고 양쪽에 동시에 질의한다.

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

결과와 함께 어느 연결에서 답했는지 `From`을 보존한다. 대상 결과끼리 비교할 때만 진행 단계의 후퇴를 판정한다. 대상이 실패해 원본으로 잠시 내려온 결과는 대상의 단계가 후퇴했다는 근거가 아니다.

### 배포가 없을 때와 함수가 실패할 때

배포가 없을 때 상태 질의가 오류를 돌려줄 수 있다. 전환 중에는 blue writer가 읽기 전용으로 잠기거나 종료돼 질의가 실패할 수 있다.

이 두 오류를 오류 문자열로 억지로 구분하지 않는다. 각 전환 단계에는 `monitor`, DNS와 RDS를 사용하는 대체 조건과 전체 시간 제한이 있다. 관측 결과에는 실패 사실을 담고, 시나리오는 사용 가능한 다른 근거를 사용한다.

### 함수가 없을 때: `Suspect`

함수가 없으면 `IN_PROGRESS`를 직접 볼 수 없다. 다음 두 관측 중 하나로 전환을 의심한다.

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

함수가 `SWITCHOVER_INITIATED`를 알려 주면 `Confirm/Started` 커서를 기록한다. 이것은 Aurora가 곧 전환할 것이라는 확인이며, 아직 host를 게시하는 단계가 아니다.

```text
Confirm/Started
    -> control 틱·monitor·메타데이터 관측을 빠르게 함
    -> host와 TLS 변경은 아직 게시하지 않음
```

함수가 `FAILED`를 알려 주거나 전환이 취소되면 게시한 것이 없으므로 커서를 끝내고 Blue/Green 준비를 해제한다.

`Confirm`과 `Suspect`는 같은 층위의 서로 배타적인 입구다. 함수가 있으면 `Confirm`, 없으면 `Suspect`를 사용한다. 하나에서 다른 하나로 바꾸지 않는다.

## 전환 동안 실제로 바뀌는 시간과 좌표

한 번의 실제 추적에서 다음 순서가 관측됐다.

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

### 이름과 IP는 별도로 관측한다

```text
이름 좌표
    DNS를 거쳐 이름으로 연결

IP 좌표
    resolve가 확인한 IP로 직접 연결
```

두 좌표는 서로 다른 `probe` 구독과 cache 항목이다. 한쪽이 실패했다고 다른 쪽 결과를 덮지 않는다.

- backend 목록에는 어느 좌표로든 기대한 인스턴스에 닿으면 넣을 수 있다.
- IP에서 이름으로 바꾸는 2차 전환에서는 이름 좌표와 IP 좌표가 모두 같은 대상에 닿아야 한다.

### `resolve`가 하는 일

`resolve`는 CR마다 하나의 반복 작업으로 항상 존재한다. Blue/Green 대상이 없으면 확인할 이름 목록이 비어 있다. 대상 이름이 생기거나 바뀌면 같은 반복 작업에 새 목록을 준다. 연결을 소유하지 않으므로 중단하고 다시 만들지 않는다.

주기는 1초로 고정한다. Aurora DNS 영역의 TTL이 5초이므로 5초를 기다리면 최악의 경우 5초를 더 잃고, 1초보다 짧게 해도 같은 DNS 답을 반복할 가능성이 크다.

```text
대상 이름 목록
    -> 1초마다 DNS 조회
    -> 이름별 현재 IP와 조회 시각
    -> 다음 control 틱
    -> target 이름 probe와 IP probe 계획
```

특정 이름의 DNS 조회가 실패해도 직전 IP를 삭제하지 않는다. 그 이름의 조회 시각을 갱신하지 않아 낡은 값임을 판단할 수 있게 한다.

원래 blue 이름들이 준비 때 기록한 IP와 모두 달라졌는지는 `resolve` 결과만으로 확인할 수 있다. blue SQL 연결이 죽어도 `resolve`는 계속되어 2차 전환의 이름 정상화 확인을 진행할 수 있다.

## 준비 모드

### 준비 모드는 커서가 아니라 모드다

Blue/Green 배포가 발견되면 준비 모드에 들어간다. 준비 모드는 며칠 동안 유지될 수 있다. 아직 전환 창이 열린 것은 아니다.

준비 모드에서 host를 게시하지 않는다. 현재 PgBouncer는 blue를 계속 가리키므로 Pod가 재시작해도 blue로 부팅하고, 전환이 취소돼도 되돌릴 host가 없다.

다만 IP 좌표를 사용해야 할 가능성에 대비해 TLS 설정은 준비 모드부터 바꾼다.

```text
준비 모드 진입
    Hosts = 현재 blue 그대로
    server_tls_sslmode = require
    -> 설정이 달라졌으므로 Desired 새 세대 게시

준비 모드 해제
    Hosts = 현재 blue 그대로
    server_tls_sslmode = 사용자 값 복원
    -> 다시 Desired 새 세대 게시
```

사용자가 `verify-full`을 쓰더라도 IP 직결과 hostname 검증을 함께 사용할 수 없으므로 준비 모드부터 `require`로 낮춘다. 전환이 끝나거나 취소되면 사용자 설정으로 되돌린다.

준비 모드에서는 다음을 미리 시작한다.

| 준비하는 것 | 이유 |
|---|---|
| target lane의 SQL discovery | 전환 창에서 대상 구성원을 처음부터 찾기 위해 |
| target 인스턴스의 이름·IP `monitor` | 창에서 좌표 확인을 기다리지 않기 위해 |
| Blue/Green metadata의 대상 연결 | `Suspect`가 예고 없이 열려도 바로 상태를 묻기 위해 |
| source blue IP | 이름이 다른 물리를 가리키는 것을 막기 위해 |
| 대상 IP의 health | 1차 점프 때 확인과 게시를 이어 붙이지 않기 위해 |

실행 주체 수는 다음처럼 늘어난다.

```text
평상시
    source discovery 1
    source monitor 2
    metadata 1
    resolve 1
    = 5

준비 모드
    source·target discovery 2
    source·target monitor 4
    metadata 1
    resolve 1
    = 8

전환 창
    실행 주체 수는 8 그대로
    필요한 주기만 빠르게 함
```

전환 창에서 worker를 새로 늘리지 않는다. 준비 모드에서 이미 대상 관측을 시작했기 때문이다.

### 준비 모드와 전환 창의 주기

| 상태 | control 틱 | monitor | 메타데이터 함수 | SQL discovery |
|---|---:|---:|---:|---:|
| 배포 없음 | 1초 | 10초 | 60초 | 3초 |
| 준비 모드 | 1초 | 1초 | 1초 | 3초 |
| `Confirm`·`Suspect` | 100밀리초 | 100밀리초 | 100밀리초 | 3초 |
| 전환 창 | 100밀리초 | 100밀리초 | 100밀리초 | 3초 |

Blue/Green 배포가 있어도 전환이 아직 시작되지 않은 준비 모드는 1초다. `INITIATED`를 보거나 `Suspect`가 열리면 다음 신호를 빨리 잡기 위해 100밀리초로 올린다.

## 전환 단계

한 번의 `Decision`은 다음 단계 중 하나만 전진시킨다. `Started`는 외부 게시 직전의 커밋이고, `Done`은 그 게시 세대가 필요한 Pod에 적용됐음을 확인한 커밋이다.

| 단계 | 들어가는 조건 | 커밋하는 것 | 외부 동작 | 다음 단계 |
|---|---|---|---|---|
| `Confirm/Started` | 함수가 `SWITCHOVER_INITIATED`를 반환 | 확인 시각과 근거 | 없음. 관측만 빠르게 함 | `Switch` 또는 취소 |
| `Suspect/Started` | 함수 없음 + blue writer 잠김 또는 green writer 개방 | 의심 시각과 근거 | 없음. host는 그대로 | `Switch` 또는 취소 |
| `Switch/Started` | `IN_PROGRESS` 또는 `Suspect` 확정, 현재 게시가 blue | green 좌표, 게시 세대, 한방·두방 여부 | green IP로 writer 게시 | `Switch/Done` |
| `Switch/Done` | writer 게시 세대의 Ack 수렴 | 수렴한 세대 | 없음 | `Resume` 또는 `Settle` |
| `Resume/Started` | 두방 경로에서 writer는 green writer 개방·`POST`·시간 만료 중 하나, reader는 즉시 적용 가능 | writer resume 세대 | writer에 `RESUME`, reader는 이미 게시한 한방 세대를 확인 | `Resume/Done` |
| `Resume/Done` | writer의 resume 세대와 reader의 한방 게시 세대가 각각 Ack 수렴 | 두 역할의 수렴 세대 | 없음 | `Settle` |
| `Settle/Started` | 역할별 마지막 게시 수렴 + cluster endpoint에서 1차 green IP 확인 | 표준 이름 좌표와 게시 세대 | `RELOAD`만. `PAUSE` 없음 | `Settle/Done` |
| `Settle/Done` | 표준 이름 게시 Ack 수렴 + metadata `COMPLETED` 또는 전체 시간 만료 | 수렴한 세대와 종료 시각 | 없음. 전환 종료 | 안정 상태 |

### 역할마다 `Resume`을 기다리는 조건이 다르다

두방 경로에서 `Resume`은 writer와 reader를 같은 조건으로 묶지 않는다.

| 역할 | 다음 조건 | 이유 |
|---|---|---|
| writer | green writer 쓰기 개방 관측 또는 metadata `SWITCHOVER_IN_POST_PROCESSING` 또는 `switchResumeTimeout` 만료 | writer를 너무 일찍 풀면 대기 중인 쓰기가 읽기 전용 오류를 받음 |
| reader | 즉시 | green reader는 처음부터 정상이고, writer가 열리기를 기다리느라 읽기 traffic을 묶을 이유가 없음 |

따라서 writer가 `RESUME`을 기다리는 동안 reader의 한방 게시와 Ack 수렴은 독립적으로 진행한다. `Resume/Done`은 writer의 resume 세대 Ack와 reader의 한방 게시 세대 Ack가 모두 맞는지만 확인한다.

### `Settle` 앞의 조건은 경로마다 다르다

`Resume`은 `PAUSE`를 사용한 두방 경로에만 있다. 따라서 `Settle`의 선행 조건을 `Resume/Done`이라고 고정하면 한방 경로가 영원히 끝나지 않는다.

```text
writer 두방    Resume 게시 세대 Ack 수렴
writer 한방    Switch 게시 세대 Ack 수렴
reader         reader 게시 세대 Ack 수렴
```

`Settle`은 “앞 phase가 무엇이었는가”가 아니라 각 역할의 마지막 게시가 수렴했는지를 확인한다.

### metadata가 없을 때의 대체 조건

| 단계 | metadata 조건 | 대체 조건 |
|---|---|---|
| `Switch/Started` | `IN_PROGRESS` | `Suspect`가 전환으로 확정됨 |
| `Resume/Started` | `SWITCHOVER_IN_POST_PROCESSING` | green writer 쓰기 개방 또는 `switchResumeTimeout` 만료 |
| `Settle/Started` | 사용하지 않음 | cluster writer·reader endpoint에서 1차 green IP 확인 |
| `Settle/Done` | `COMPLETED` | RDS `Refresh`의 새 회차가 완료를 알려 주거나 `switchTimeout` 만료 |

함수가 없는 환경에서도 모든 단계가 진행되도록 대체 조건을 둔다.

## 한방과 두방

### 구분 기준

한방인지 두방인지는 전환을 감지한 시각이 아니라, 선택한 적용 방법에 `PAUSE`가 포함되는지로 정한다.

| green writer 상태 | `suspendBlueWriteConnections` | `dropBlueConnections` | 방법 | 경로 |
|---|---:|---:|---|---|
| 아직 쓰기 불가 | `false` | `false` | `reload` | 한방 |
| 아직 쓰기 불가 | `false` | `true` | `reloadKill` | 한방 |
| 아직 쓰기 불가 | `true` | `false` | `pauseReloadResume` | 두방 |
| 아직 쓰기 불가 | `true` | `true` | `pauseReloadKillResume` | 두방 |
| 이미 쓰기 가능 | 무시 | `false` | `reload` | 한방 |
| 이미 쓰기 가능 | 무시 | `true` | `reloadKill` | 한방 |

두 옵션의 기본값은 모두 켜짐이므로, green writer가 아직 개방되지 않았다면 기본 경로는 두방이다. 이미 green writer가 개방된 뒤 발견하면 `PAUSE`를 걸 이유가 없어 한방이다.

`dropBlueConnections`는 한방·두방을 정하는 값이 아니다. Host를 바꾼 뒤 이전 blue 연결을 끊을지만 정한다.

### 한방

```text
Switch/Started
    green IP를 게시
    reload 또는 reloadKill 실행
Switch/Done
    writer 게시 Ack 확인
Settle/Started
    표준 이름과 IP의 인계 확인
    표준 이름을 게시하고 reload
Settle/Done
    표준 이름 게시 Ack와 완료 조건 확인
```

한방에는 `Resume` 단계가 없다. `PAUSE`를 걸지 않았으므로 풀어야 할 정지가 없기 때문이다.

### 두방

```text
Switch/Started
    A 연결에서 PAUSE 시작
    B 연결에서 green IP를 RELOAD
    필요하면 B 연결에서 sweep
Switch/Done
    suspend 세대의 필수 적용과 PAUSE 시도 Ack 확인
Resume/Started
    green writer 개방·POST·시간 만료 중 하나
    B 연결에서 RESUME
Resume/Done
    resume 세대와 reader 게시 Ack 확인
Settle/Started
    표준 이름과 IP가 인계된 뒤 표준 이름을 RELOAD
Settle/Done
    표준 이름 게시와 완료 조건 확인
```

`PAUSE`는 전환 중 쓰기 요청을 기다리게 해 green으로 넘어갈 때 요청을 끊지 않는 이점이 있다. 그러나 `PAUSE`는 best-effort다. 실패해도 전환 자체를 막지 않고 실패 사실만 표시한다.

`RESUME`은 필수다. `PAUSE` 연결을 버리는 것만으로 PgBouncer가 풀리지 않는다. 이미 풀린 상태에서 다시 `RESUME`해도 무해하므로, `PAUSE`가 실행됐을 가능성이 있으면 실패·만료 어느 경우에도 먼저 `RESUME`한다.

## 1차 점프와 2차 점프

### 1차 점프: green IP를 고정한다

`Switch/Started`에서 게시한 green IP 목록과 port를 cursor의 `Receipt`에 기록한다. 이 목록은 1차 점프의 실제 게시값이므로 전환 창 동안 바꾸지 않는다.

`Switch/Started` 전에 게시할 내용과 세대를 CR status에 커밋한다. 재시작 뒤 `Receipt`가 있으면 최신 관측으로 다시 고르지 않고 같은 payload를 다시 게시한다.

green 구성원이 전환 중 다른 IP로 다시 떠도 1차 게시를 그때그때 바꾸지 않는다. 전환을 마친 뒤 2차 점프에서 새로 건강한 좌표를 고른다.

### 인계 확인

Cluster writer와 reader endpoint가 1차 점프 때 게시했던 green IP를 반환하면 인계가 끝난 것으로 본다. Reader endpoint에서 green writer IP가 나오는 것은 reader fallback 중에는 정상이다.

이 확인은 “무엇을 게시할까”와 다른 질문이다.

- 인계 확인은 cursor에 고정한 1차 IP와 현재 endpoint 응답을 비교한다.
- 2차 게시 대상은 그 시점의 최신 target 관측에서 다시 고른다.

### 2차 점프: 표준 이름으로 돌아간다

2차 점프는 green IP에서 표준 인스턴스 이름으로 바꾸는 일이다. 따라서 다음 조건이 모두 필요하다.

```text
1차 green IP가 cluster writer·reader endpoint에 나타남
AND
게시할 green member가 있음
AND
그 member의 이름 좌표가 기대한 물리에 도달함
AND
그 member의 IP 좌표도 기대한 물리에 도달함
```

IP 하나만 건강하면 안 된다. 이름이 아직 blue를 가리키면 표준 이름을 게시하는 순간 blue로 돌아갈 수 있다.

2차 게시 대상은 target lane의 최신 `SQL discovery`와 `monitor` 결과에서 다시 만든다. green의 구성원 수가 blue와 다를 수 있으므로 인스턴스 쌍으로 대응시키지 않고 writer·reader 역할군으로 계산한다.

## Blue/Green 배포 묶음과 수명

메타데이터 함수는 대상 endpoint를 주지만 배포 식별자를 주지 않는다. RDS가 준 배포 식별자와 원본 ARN이 현재 CR의 cluster와 맞을 때만 다음 값을 하나의 묶음으로 인정한다.

```text
DeploymentIdentifier
TargetWriterEndpoint
TargetReaderEndpoint
TargetPort
TargetMembers
```

이 묶음은 CR `status.collect.blueGreen`에 보존할 수 있다. 배포 식별자와 구성원 목록을 따로 저장하지 않는다. 따로 저장하면 목록이 어느 배포에 속하는지 잃는다.

현재 관측이 D에서 E로 바뀌었는데 CR cursor가 아직 D를 마무리하고 있을 수 있다.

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

전환을 정상 완료했거나 게시 뒤 강제 종료했다면 게시한 배포를 `LastDeployment`에 남긴다. `Confirm`·`Suspect`에서 취소한 경우에는 게시한 것이 없으므로 남기지 않는다.

AWS가 `COMPLETED`를 알려 줬다고 곧바로 묶음을 지우지 않는다. Manager가 아직 `RESUME`, `Settle`과 Pod Ack를 기다릴 수 있고, target 좌표가 마무리에 필요할 수 있다.

## 시간 제한과 만료

### 두 시간 제한은 서로 다른 것을 잰다

| 값 | 재는 것 | 기준 시각 | 기본값 |
|---|---|---|---:|
| `switchTimeout` | 관측이 고장났을 때 Blue/Green 창을 닫기까지 | `Confirm/Started`, `Suspect/Started` 또는 `Switch/Started` 중 처음 열린 cursor | 2분 |
| `switchResumeTimeout` | `PAUSE`를 붙들 수 있는 최대 시간 | `Switch/Done` | 30초 |

`switchTimeout`은 창을 영원히 열어 두지 않는 안전장치다. `switchResumeTimeout`은 정지된 쓰기를 너무 오래 붙들지 않는 전환 단계의 제한이다.

```text
switchResumeTimeout 30s < agent.selfResumeAfter 1m < query_wait_timeout 120s
```

`selfResumeAfter`가 더 짧으면 정상 전환 중 Agent가 Manager보다 먼저 쓰기를 풀 수 있다. 더 길어도 PgBouncer가 먼저 요청을 오류로 풀어 버린 뒤에야 복구하게 된다.

### 전체 창의 시계는 처음 열린 때부터 잰다

```text
함수로 INITIATED 확인   Confirm/Started 시각
함수 없이 잠김 확인     Suspect/Started 시각
둘 다 놓침              Switch/Started 시각
```

단계가 바뀔 때마다 `Since`는 갱신하지만 `OpenedAt`은 갱신하지 않는다. `Since`는 현재 단계의 대기 시간이고 `OpenedAt`은 전체 창의 시간이다.

### `switchTimeout`이 만료되면

목표는 가장 최근 원본 discovery가 가리키는 표준 인스턴스 이름으로 돌아가 Blue/Green 창을 닫는 것이다. 관측을 더 믿을 수 없으므로 강제 종료에서는 health와 Ack 수렴을 계속 기다리지 않는다.

| 만료 시점 | 게시된 것 | 동작 |
|---|---|---|
| `Suspect/Started` | 없음 | `EndedAt`만 기록하고 취소 |
| `Switch/Started` | green IP 게시 진행 중 | `PAUSE` 가능성이 있으면 `RESUME`을 먼저 준비하고 `Settle` 강행 |
| `Switch/Done` | green IP 게시 완료, `PAUSE` 가능성 | `RESUME`을 먼저 강행하고 `Settle` 진행 |
| `Resume/Started`·`Resume/Done` | green IP와 resume 게시 | `Settle` 강행 |
| `Settle/Started` | 표준 이름 게시 진행 중 | 표준 이름 `Desired`가 실제 ConfigMap에 내구화됐는지 확인한 뒤 종료 |

강행 종료도 한 번의 status 쓰기로 끝내지 않는다.

```text
틱 N
    Settle/Started와 Exit=Timeout을 commit
    표준 이름 게시 내용과 세대를 Receipt에 기록

틱 N+1
    실제 ConfigMap이 Receipt와 같은지 확인
    -> 같으면 Ack를 기다리지 않고 EndedAt 기록
```

`EndedAt`을 먼저 기록하고 죽으면 green IP를 가리키는 옛 게시가 남은 채 아무도 표준 이름 게시를 재생하지 않는다. 따라서 내구 게시 확인이 종료 기록보다 먼저다.

강행에서는 target health와 Agent Ack를 건너뛸 수 있지만 다음은 건너뛰지 못한다.

- target `Desired`의 내구 게시
- `PAUSE`가 실행됐을 가능성이 있을 때 `RESUME`의 내구 게시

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

`SWITCHOVER_FAILED` 또는 대상 상태의 후퇴를 확인하면 다음처럼 처리한다.

| 현재 단계 | 동작 |
|---|---|
| `Confirm`·`Suspect` | 게시한 것이 없으므로 창을 닫고 종료 |
| `Switch/Started`·`Switch/Done` | `RESUME` 가능성을 먼저 처리하고 blue 주소를 게시 |
| `Resume/Started`·`Resume/Done` | blue 주소를 게시하고 종료 |
| `Settle/*` | 전환이 이미 끝난 뒤라 실패를 이 경로로 처리하지 않음 |

blue가 아직 읽기 전용이어도 blue 주소를 게시한다. blue가 다시 쓰기 가능해질 때까지 기다리면 실패한 green을 계속 가리키게 된다.

되돌림은 커서의 phase를 뒤로 돌리는 일이 아니다. 현재 전환을 끝내고 안정 상태의 새 계산이 blue를 가리키게 하는 것이다. 같은 전환 안의 `(phase, step)`은 앞으로만 가고, 다른 전환을 새로 여는 것은 후퇴가 아니다.

## Agent 적용과 전환 완료

`Switch/Done`에서 Ack는 필수 조각의 성공과 `PAUSE`·`KILL_CLIENT` 시도를 뜻한다. 실제로 PgBouncer가 paused 상태인지 `SHOW STATE`로 확인해 기다리지 않는다.

두방 경로는 `Resume/Started`에서 별도 `resume` 세대를 게시한다. `writer`의 `RESUME` 조건은 green writer 쓰기 개방 관측, metadata `POST`, `switchResumeTimeout` 만료 중 하나다. `reader`의 `RESUME` 조건은 즉시다. green reader는 처음부터 정상이며, writer가 풀리기를 기다리느라 reader traffic까지 묶지 않는다.

`Settle/Started`의 게시에는 `PAUSE`를 넣지 않는다. 이미 green으로 가고 있는 연결을 표준 이름으로 바꾸는 일이므로, 다시 멈추면 얻는 것보다 잃는 것이 많다.

## 전환 중 구성원 수가 다를 때

Blue와 green의 구성원 수가 같다고 가정하지 않는다.

```text
blue  writer 1 + reader 1 = 2
      -> green writer 1 + reader 2 = 3
```

RDS의 `MISSING_SOURCE`, `MISSING_TARGET`은 양쪽 구성원이 서로 다를 수 있다는 사실이다. green의 writer·reader 역할군에서 게시할 목록을 만들며 blue 구성원과 일대일로 맞추지 않는다.

## Blue/Green이 진행 중일 때 blue 내부 failover

전환 창 동안 source `SQL discovery`는 계속 원본 역할을 갱신한다. Blue/Green 시나리오는 어디로 갈지 정하고, writer 역할의 판단을 대신하지 않는다.

`Suspect`가 사실은 일반 failover였으면 새 writer가 다시 쓰기 가능해지고 `Suspect` 취소 조건이 작동한다. `Settle`까지 끝난 뒤 blue 내부에서 일어난 다음 failover는 일반 writer 시나리오가 받는다.

Blue/Green cursor가 활성화된 동안 일반 writer 시나리오와 reader 시나리오가 동시에 같은 ConfigMap을 바꾸지 않는다.

## 상태와 재시작

### Cursor

Blue/Green cursor에는 다음을 남긴다.

```text
Transition = BlueGreen
Phase와 Step
Since          현재 단계가 열린 시각
OpenedAt       전체 전환이 열린 시각
EndedAt        종료 기록. 끝나기 전에는 0
Exit           정상·Timeout·Failed 경로
DeploymentIdentifier
TargetWriterEndpoint
TargetReaderEndpoint
TargetPort
TargetReaders
JumpedIPs
OneShot
역할별 Published Receipt
```

`Receipt`에는 실제 게시한 역할의 세대, host 순서, port, 적용 방법, TLS 임시값과 수렴한 세대를 넣는다.

`Started`는 게시 완료가 아니다. 게시 전에 `Receipt`를 commit하면 재시작한 `Manager`가 같은 payload를 다시 만들 수 있다.

```text
Receipt 없음   최신 관측으로 아직 게시할 것을 정하지 못했거나 취소 가능한 단계
Receipt 있음   적힌 payload와 세대를 그대로 재생
```

### `collect`

`collect`에는 현재 관측 중인 Blue/Green 묶음과 이미 처리한 마지막 배포를 둔다. Cursor가 D를 마무리하는 동안 관측이 E로 바뀌어도 D의 target 좌표를 E로 바꾸지 않는다.

전환을 끝내고 게시한 것이 확인된 뒤에 `LastDeployment`를 기록한다. 게시하지 않은 `Confirm`·`Suspect` 취소에는 기록하지 않는다.

Manager가 재시작하면 cursor와 collect는 남지만 worker connection, probe Edge, cache, timer와 `Snapshot`은 사라진다. 새 `Manager`는 cursor가 고정한 D의 payload와 실제 ConfigMap을 읽고 같은 전환을 계속한다.

## 이 시나리오의 핵심 규칙

- Blue/Green은 일반 failover와 다른 사건이다.
- 함수가 있으면 `Confirm`, 없으면 `Suspect`를 사용한다.
- `Confirm`·`Suspect`는 host를 게시하지 않고 빠른 관측만 준비한다.
- 준비 모드에서 target worker, 이름·IP probe와 TLS를 미리 준비한다.
- `resolve`는 CR마다 하나로 항상 존재하고, 바뀌는 것은 이름 목록이다.
- `resolve`는 Blue/Green target probe의 좌표를 준비하는 작업이지 일반 writer·reader 판정이 아니다.
- green IP는 1차 게시에서 cursor에 고정한다.
- 표준 이름으로 돌아가는 2차 게시에서는 이름과 IP가 모두 건강해야 한다.
- 전환 단계는 `Confirm/Suspect → Switch → Resume(두방만) → Settle`이다.
- 한 틱에 한 단계만 전진한다.
- `switchTimeout`은 처음 열린 시각부터 재며 단계 진행으로 연장하지 않는다.
- `switchResumeTimeout`은 `PAUSE`를 오래 붙들지 않기 위한 별도 제한이다.
- `PAUSE` 가능성이 있으면 실패·만료 뒤 `RESUME`을 먼저 처리한다.
- 강행 종료도 실제 표준 이름 게시를 확인한 뒤 `EndedAt`을 기록한다.
- 성공한 게시를 rollback하지 않는다. 새 최종 상태를 다시 게시한다.
- 현재 관측이 다른 배포를 가리켜도 cursor의 전환 신원을 바꾸지 않는다.
- 게시한 배포는 `LastDeployment`로 기억하고, 관측 중인 배포 묶음과 섞지 않는다.
- metadata와 RDS가 없더라도 각 단계의 대체 조건과 전체 시간 제한으로 끝날 수 있어야 한다.

## 아직 정하지 않은 것

Blue/Green의 상태·보고 값은 이미 정해진 위치에 있다. 다만 `report`와 condition의 `Reason`에 Blue/Green 고유 사실을 어디까지 올릴지는 별도 결정이 필요하다. 현재는 `SelfResumed`를 `Ready`의 중요한 이유로 올리고, 나머지 상세는 `report`에 둔다.