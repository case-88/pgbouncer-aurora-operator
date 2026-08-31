# `Manager`와 `Agent` 사이의 계약
장르: 규범 · 수명: wire 계약이 바뀔 때

이 문서는 `Manager`가 각 역할 ConfigMap에 무엇을 게시하고, PgBouncer Pod 안의 `Agent`가 그것을 어떻게 적용하고 보고하는지를 설명한다.

`Manager`는 Aurora 토폴로지를 관측해 writer·reader 주소와 적용 방법을 정한다. `Agent`는 그 결과를 실행할 뿐이다. `Agent`가 스스로 현재 writer를 고르거나, Blue/Green 단계와 적용 방법을 판단하는 경로는 없다.

```text
Manager
    -> 역할 ConfigMap의 Desired
    -> Agent가 설정 파일과 PgBouncer를 변경
    -> Pod annotation의 Ack
    -> Manager가 다음 틱에 적용을 확인
```

## 이 계약에서 세 버전을 구분한다

서로 다른 세 가지 버전을 하나로 묶지 않는다.

| 버전 | 무엇의 버전인가 | 누가 보는가 |
|---|---|---|
| Release `x.y.z` | 바이너리 자체 | 사람과 배포 체계 |
| Contract `vN` | `Desired`·`Ack` field와 의미 | `Manager`와 `Agent` |
| CR API `v1alpha1` | 사용자가 작성하는 Kubernetes 자원 | Kubernetes API |

새 바이너리를 배포했다고 Contract가 자동으로 바뀌지 않는다. Contract를 바꿨다고 CR API가 자동으로 바뀌지도 않는다.

같은 Contract 버전에서 field의 의미와 적용 순서를 바꾸지 않는다. 새 지시를 추가하거나 기존 의미를 바꾸거나 적용 순서를 바꿀 때 새 버전을 만든다. 읽는 쪽이 모르는 field를 무시할 수 있는 단순한 field 추가는 새 버전을 요구하지 않는다.

동시에 지원하는 Contract는 현재 버전과 직전 버전 두 개다. 지원 범위에 구멍을 만들지 않는다. `v1`과 `v3`만 지원하고 `v2`를 건너뛰는 식의 범위는 허용하지 않는다.

## CR 하나에서 사용할 Contract를 고른다

`Manager`가 사용할 Contract 범위와 살아 있는 writer·reader `Agent`가 이해하는 범위의 교집합을 CR 하나마다 계산한다.

```text
사용할 범위
  = Manager가 이해하는 범위
  ∩ writer Pod 전체가 이해하는 범위
  ∩ reader Pod 전체가 이해하는 범위
```

writer와 reader에 서로 다른 Contract를 섞지 않는다. 한 CR이 어떤 의미로 말하는지 역할마다 달라지면 전환 중 설정을 어느 의미로 읽어야 하는지 정할 수 없다.

교집합이 없으면 다음을 멈춘다.

```text
멈춤   topology 변경, Desired 게시, Pod 회수, workload 변경
계속   관측, status, condition, 오류 로그
```

모르는 형식으로 게시하는 것보다 현재 설정을 유지하는 편이 안전하다. `Agent` 이미지 교체가 이미 승인돼 있고 그 교체가 호환되지 않는 `Agent`를 바꾸기 위한 것이라면, 그 이미지 교체만 허용할 수 있다. 계약 불일치 자체가 새 이미지 교체를 자동으로 승인하지는 않는다.

## 역할마다 ConfigMap 하나를 공유한다

각 역할의 모든 PgBouncer Pod가 같은 ConfigMap을 읽는다.

```text
<cr-name>-writer ConfigMap   data["desired.json"]
<cr-name>-reader ConfigMap   data["desired.json"]
```

역할마다 ConfigMap을 하나만 두면 Pod 수가 늘어도 동일한 적용 목표를 Pod마다 따로 조회할 필요가 없다. ConfigMap watch가 끊기면 `Agent`가 다시 연결한다.

ConfigMap 상태는 세 가지로 구분한다.

```text
ConfigMap이 없음               아직 게시된 목표가 없음. 정상
Desired key가 없거나 비어 있음  아직 게시된 목표가 없음. 정상
Desired가 있으나 해석할 수 없음 깨진 게시물. 오류
```

첫째와 둘째를 오류로 만들지 않는다. 셋째를 “아직 게시하지 않음”으로 숨기지 않는다.

## `Desired`가 전달하는 것

대표적인 `Desired`는 다음과 같다.

```yaml
contractVersion: 1
desiredGeneration: 8
role: reader
backendHosts:
  - example-pg-01.example
  - example-pg-02.example
backendPort: 5432
applyMode: reload
skipReloadAfterGeneration: 0
settings:
  pool_mode: transaction
  listen_port: "6432"
databases:
  "*":
    dbname: postgres
users: {}
```

`Desired`의 각 값은 다음 의미를 가진다.

| 값 | 의미 |
|---|---|
| `contractVersion` | 이 payload를 읽는 규칙의 버전 |
| `desiredGeneration` | 이 적용 목표의 역할별 세대 |
| `role` | `writer` 또는 `reader` |
| `backendHosts` | PgBouncer가 연결할 host 목록. 순서는 결정적이어야 함 |
| `backendPort` | 위 host에 사용할 port |
| `applyMode` | host 변경과 연결 처리를 어떤 순서로 할지 |
| `skipReloadAfterGeneration` | 명시적으로 허락된 경우에만 `RELOAD`를 생략할 직전 세대 |
| `settings` | `[pgbouncer]` 설정과 TLS를 포함한 최종 설정 |
| `databases` | `[databases]` 항목. host와 port는 `Manager`가 주입 |
| `users` | 선택적 사용자 설정 |

`Manager`는 secret 값을 `Desired`에 넣지 않는다. `Agent`가 Pod에 mount된 Secret 파일을 읽어 최종 `userlist.txt`를 만든다.

## `Ack`가 보고하는 것

`Agent`는 자기 Pod의 `pgbouncer-aurora.io/ack` annotation에 다음 네 값을 기록한다.

```yaml
minSupportedContract: 1
maxSupportedContract: 2
appliedGeneration: 8
selfResumed: false
```

| 값 | 의미 |
|---|---|
| `minSupportedContract` | Agent가 읽을 수 있는 가장 낮은 계약 버전 |
| `maxSupportedContract` | Agent가 읽을 수 있는 가장 높은 계약 버전 |
| `appliedGeneration` | 필수 적용을 끝내고 부가 적용을 시도한 세대 |
| `selfResumed` | Manager가 없는 동안 Agent가 스스로 `RESUME`한 적이 있는지 |

교체된 Pod는 이전 Pod의 annotation을 물려받지 않는다. 새 Pod는 Ack 없이 시작하고 자기 세대를 실제로 적용한 뒤 보고한다. 삭제된 Pod의 Ack도 함께 사라진다.

`Deployment`가 Ready라는 사실과 `Agent`가 `Desired`를 적용했다는 사실은 다르다. Manager는 serving Pod 전체의 `Ack.appliedGeneration`을 읽어 역할별 게시 세대가 수렴했는지 확인한다.

### 필수 적용과 부가 적용

세대 하나에 포함된 조각을 모두 같은 성공 조건으로 묶지 않는다.

```text
필수 조각   설정 파일 쓰기 · RELOAD · resume 세대의 RESUME
부가 조각   PAUSE · KILL_CLIENT
```

필수 조각이 실패하면 그 세대를 Ack하지 않는다. 같은 ConfigMap이 남아 있으므로 다음 Agent cycle이 같은 세대를 다시 시도한다.

`PAUSE`와 `KILL_CLIENT`는 부가 조각이다. 실패하면 실패 사실을 표시용 `state`에 남기지만, 그 사실만으로 세대 수렴을 막지 않는다. `PAUSE`를 필수로 만들면 부가적인 연결 처리 하나가 전체 전환을 막는다.

`SHOW STATE`의 실제 `paused=yes`를 Ack 조건으로 삼지 않는다. `PAUSE` 응답은 기존 session과 transaction이 끝날 때까지 돌아오지 않을 수 있고, 그것을 기다리면 전환이 순환한다. 실제 적용을 확인하는 필수 조건과 부가 command의 시도 사실을 구분한다.

## 적용 방법은 다섯 값이다

`Agent`와 `control`은 같은 `contract.ApplyMode` 값을 사용한다.

```text
reload
reloadKill
pauseReloadResume
pauseReloadKillResume
resume
```

앞의 네 값은 host 변경 방법이고 `resume`은 이전에 걸었을 수 있는 `PAUSE`를 푸는 별도 세대다. `Agent`가 같은 값을 다른 이름의 내부 열거형으로 다시 만들지 않는다.

`Manager`가 이 다섯 값 중 어느 것을 선택할지는 [reader-writer-scenarios.md](reader-writer-scenarios.md)와 [bluegreen-scenario.md](bluegreen-scenario.md)가 정한다. 이 문서는 선택된 방법을 어떻게 실행하는지만 정한다.

### `reload`

```text
1. 설정 파일에서 backend host를 바꾼다
2. B 연결에서 RELOAD를 보낸다
```

### `reloadKill`

```text
1. 설정 파일에서 backend host를 바꾼다
2. B 연결에서 RELOAD를 보낸다
3. B 연결로 이전 host를 붙든 client를 sweep하고 KILL_CLIENT를 보낸다
```

### `pauseReloadResume`

```text
1. 설정 파일에서 backend host를 바꾼다
2. A 연결에서 PAUSE를 시작한다
3. B 연결에서 RELOAD를 보낸다
4. Manager가 열림을 지시하면 A 연결을 버리고 B 연결에서 RESUME을 보낸다
```

### `pauseReloadKillResume`

`pauseReloadResume`과 같고 `RELOAD` 뒤에 B 연결의 sweep을 추가한다.

### `resume`

```text
1. 설정 파일은 바꾸지 않는다
2. B 연결에서 RESUME을 보낸다
```

파일 내용이 이전 세대와 같아도 `resume` 세대의 `RESUME`은 생략하지 않는다. 파일 변경 여부와 명령 실행 여부는 별개의 멱등성 규칙이다.

## `PAUSE`는 별도 연결에서 시작하고 기다리지 않는다

PgBouncer의 `PAUSE`는 명령을 받은 뒤 기존 server connection이 끊길 때까지 응답을 돌려주지 않을 수 있다. 응답을 기다리는 연결에서 `RELOAD`와 `RESUME`까지 진행하면 자기 자신이 풀어야 할 정지 뒤에 갇힌다.

관리 연결은 세 개로 나눈다.

| 연결 | 역할 | 수명 |
|---|---|---|
| A | `PAUSE` 전용 | 매 조작마다 새로 열고 버림 |
| B | `RELOAD`, `KILL_CLIENT`, `RESUME` | 장수 연결 |
| C | `SHOW TOTALS`, `SHOW STATE` 관측 | 장수 연결 |

A 연결은 명령을 시작한 뒤 응답을 기다리는 핸들을 남긴다. 그러나 Manager가 다음 단계로 지시하거나 작업이 끝나면 응답을 기다리지 않고 두 겹으로 끊는다.

```text
context 취소
    + 밑단 TCP 연결 닫기
```

드라이버의 취소 요청만 믿지 않는다. PgBouncer admin console이 PostgreSQL `CancelRequest`를 처리한다는 보장이 없기 때문이다.

A 연결의 명령 응답은 로그와 진단에만 사용한다. 전환을 진행할지, 세대를 Ack할지는 응답 도착 여부로 판단하지 않는다.

### sweep 순서

`reloadKill` 또는 `pauseReloadKillResume`에서 `RELOAD`가 `close_needed=1`을 만든 뒤에만 끊을 대상을 찾을 수 있다.

```text
SHOW SERVERS
    -> close_needed = 1인 server record의 ptr 확인
SHOW CLIENTS
    -> state = 'active'이고 link가 그 ptr인 client id 확인
KILL_CLIENT <id>
    -> 반복
```

`waiting` client는 `PAUSE` 뒤에 새 host로 보내기 위해 기다리는 요청이므로 끊지 않는다. `database='pgbouncer'`인 admin client는 backend server link가 없으므로 대상에 들어오지 않는다.

Sweep 중 한 client가 이미 사라진 오류는 무시하고 다음 client를 계속 처리한다. Sweep 자체가 필수 적용은 아니다.

## 설정 파일은 Agent가 만든다

### Secret은 파일로 읽는다

`Agent` Pod에는 Manager Secret과 User Secret이 mount된다.

```text
Manager Secret
    admin_username
    admin_password
    stats_username
    stats_password

User Secret
    userlist.txt
```

Manager Secret은 PgBouncer admin·stats 계정과 연결 자격을 제공한다. User Secret이 없거나 비어 있어도 Manager 계정은 최종 userlist에 들어간다.

`Agent`는 Secret API를 호출하지 않는다. Kubelet이 갱신한 mount 파일을 매번 읽어 secret 교체를 반영한다. Operator가 Secret 값을 ConfigMap에 복사하지 않는 이유는 비밀을 일반 자원으로 옮기지 않기 위해서다.

### 최종 설정을 만드는 순서

```text
사용자 pgbouncer 설정
    -> 사용자가 제공한 userlist
    -> Manager admin·stats 계정 추가
    -> Operator가 고정한 PgBouncer 설정 적용
    -> Manager가 게시한 backend host·port와 apply mode 적용
    -> pgbouncer.ini와 userlist.txt
```

`auth_type`은 사용자가 값을 적으면 그 값을 사용하고, 생략하면 Agent 기본값을 사용한다.

`admin_users`와 `stats_users`는 사용자가 적은 값 뒤에 Manager 계정을 덧붙이고 중복을 제거한다. 같은 username에 같은 password가 있으면 하나로 합친다. 같은 username에 다른 password가 있으면 어느 쪽을 고르지 않고 설정 생성을 실패시킨다.

### Operator가 고정하는 PgBouncer 값

다음 값은 사용자가 적어도 허용하지 않는다.

| 설정 | 고정값 또는 출처 | 이유 |
|---|---|---|
| `load_balance_hosts` | `round-robin` | 여러 backend host를 모두 사용하는 구조 |
| `server_round_robin` | `1` | server 연결 재사용이 앞 host에 몰리지 않게 함 |
| `auth_file` | Agent가 만든 고정 경로 | Manager 계정과 User Secret을 합친 파일을 읽어야 함 |
| database 항목의 `host` | `Desired.backendHosts` | topology 변경은 Manager가 정함 |
| database 항목의 `port` | `Desired.backendPort` | 원본과 Blue/Green 대상 port가 다를 수 있음 |

`auth_file`, `load_balance_hosts`, `server_round_robin`을 사용자가 설정하면 렌더 단계가 아니라 검증 단계에서 거부한다.

`listen_addr`, `listen_port`, `unix_socket_dir`, `unix_socket_mode`, `auth_file`은 `Manager`의 workload 설정과 `Agent`의 PgBouncer 설정이 함께 알아야 하는 공통 값이다. 역할별 설정이 이 값을 서로 다르게 만들지 못하게 한다.

### 설정은 결정적으로 렌더한다

같은 입력이면 같은 바이트가 나와야 한다.

- map의 key는 정렬한다.
- `Desired.backendHosts` 순서는 `control`이 정한 그대로 유지한다.
- Agent가 backend host를 다시 정렬하지 않는다.
- init container와 sidecar는 같은 렌더 함수를 사용한다.

`load_balance_hosts=round-robin`이므로 host 순서는 분배 방식 때문이 아니다. 게시 내용을 비교해 같은 설정을 다시 쓰지 않기 위해서다.

### 파일을 원자적으로 바꾼다

```text
같은 디렉터리에 임시 파일 생성
    -> chmod 0644
    -> rename
```

같은 파일 시스템 안에서 rename해야 PgBouncer가 반쯤 작성된 파일을 읽지 않는다.

파일 내용이 같으면 파일 쓰기를 생략한다. 다만 파일이 같다는 이유로 command까지 생략하지 않는다.

```text
파일 멱등성     렌더한 바이트가 같으면 파일을 안 씀
명령 멱등성     같은 세대를 이미 적용했으면 command를 안 보냄
예외            resume 세대는 파일이 같아도 RESUME을 보냄
```

`skipReloadAfterGeneration`은 명시적으로 허용된 경우에만 사용한다. 같은 Pod가 그 세대를 실제로 적용했고 `pgbouncer.ini`와 `userlist.txt`가 모두 같을 때만 `RELOAD`를 건너뛴다. 모르는 Agent가 한 번 더 `RELOAD`하는 것은 비용 증가이지 정확성 저하가 아니므로 이 field는 선택 사항이다.

## init container와 sidecar는 같은 렌더를 사용한다

```text
init container
    게시된 Desired로 첫 pgbouncer.ini와 userlist.txt를 렌더
    파일이 어느 세대인지 marker에 기록
    종료

sidecar
    같은 렌더 함수를 사용
    marker를 읽어 불필요한 기동 RELOAD를 건너뜀
    이후 ConfigMap watch와 admin command 수행
```

init container와 sidecar를 다른 이미지·다른 파일·다른 렌더 함수로 만들지 않는다. 둘의 결과가 다르면 Pod 시작 직후 불필요한 `RELOAD`가 생긴다.

Payload가 아직 없으면 marker에는 `0`을 쓴다. 이것은 파일이 어느 세대로 렌더됐는지 나타내는 값이지 `Ack.appliedGeneration`이 아니다. 파일을 만들었다고 적용 절차를 끝낸 것으로 보고하지 않는다.

`--init`은 같은 Agent 바이너리를 초기 렌더 모드로 실행하는 flag다. 별도 바이너리를 만들지 않는다.

## C 연결은 표시를 만들고 판단하지 않는다

C 연결은 10초마다 PgBouncer 상태를 읽고, 1분마다 표시용 annotation을 갱신한다.

```text
SHOW STATE
    -> paused=yes인 상태만 state annotation에 기록

SHOW TOTALS
    -> total_*와 host별 연결 수, 관측 시각을 stats annotation에 기록
```

`paused`가 목록에 없으면 `paused=no`로 볼 수 있다. `avg_*`는 임의 윈도우의 값이므로 기록하지 않는다. 누적값만 기록하면 변화율을 계산할 수 없으므로 관측 시각을 함께 기록한다.

표시용 annotation은 다음과 같다.

```text
pgbouncer-aurora.io/ack     Manager가 읽는 적용 결과
pgbouncer-aurora.io/state   사람이 보는 현재 상태와 부가 command 실패
pgbouncer-aurora.io/stats   사람이 보는 누적 통계
```

`state`와 `stats`는 `Manager`의 판단 입력과 CR status에 넣지 않는다. `stats`는 계속 증가하므로 CR에 넣으면 모든 Pod와 CR에서 지속적인 status 쓰기가 생긴다.

## Agent가 스스로 `RESUME`하는 경우

`Manager`가 죽어 있는 동안 `PAUSE` 상태가 남으면 풀어 줄 주체가 없다. `podReclaimTimeout`도 살아 있는 Manager가 Pod를 회수해야 작동한다.

`Agent`는 `selfResumeAfter`가 지나면 스스로 `RESUME`한다.

```text
정상 실행 중 PAUSE
    -> PAUSE를 발행한 시각부터 시간 측정

Agent만 재시작
    -> 기동 직후 SHOW STATE
    -> paused이면 그 시각부터 시간 측정
```

두 번째 경우에는 PgBouncer가 계속 실행 중이고 Agent만 기억을 잃었을 수 있다. 실제 정지 시각을 알 수 없으므로 재시작 시각부터 다시 재는 보수적인 동작을 사용한다.

`selfResumeAfter`는 `switchResumeTimeout`보다 커야 한다. 작으면 정상 Blue/Green 전환 중 Manager가 green writer의 개방을 확인하기 전에 Agent가 풀어 버린다.

자가 `RESUME`은 topology 판단이 아니다. Agent가 자기가 걸었을 수 있는 정지를 되돌리는 로컬 안전장치다. 어느 host로 갈지와 전환을 끝낼지는 `Manager`가 판단한다.

자가 `RESUME`이 발생했다는 사실은 `Ack.selfResumed`에 남긴다. Manager가 돌아온 뒤 `RESUME` 세대를 다시 보낼지, 이미 풀린 상태를 어떻게 설명할지 판단할 수 있어야 한다.

## 적용 완료와 오류의 의미

| 상황 | 필수 적용 | 부가 적용 | `Ack` |
|---|---|---|---|
| 설정 파일 쓰기 실패 | 실패 | 시작하지 않음 | 세대 미보고 |
| `RELOAD` 실패 | 실패 | 뒤 단계 없음 | 세대 미보고 |
| `PAUSE` 실패 | 계속 진행 가능 | 실패 사실을 `state`에 기록 | 세대 보고 가능 |
| `KILL_CLIENT` 실패 | 계속 진행 가능 | 다음 대상·다음 회차 계속 | 세대 보고 가능 |
| `RESUME` 실패 | 실패 | — | resume 세대 미보고 |
| 같은 세대 재수신 | 이미 성공했다면 생략 | — | 기존 Ack 유지 |

필수 조각이 실패하면 ConfigMap을 지우거나 세대를 낮추지 않는다. 같은 `Desired`가 남아 있으므로 다음 cycle이 다시 적용한다.

`PAUSE`를 실행했을 가능성이 있는 세대 뒤에는 어떤 오류나 전환 실패에서도 `RESUME`을 먼저 보내야 한다. A 연결을 닫는 것만으로는 PgBouncer의 정지가 풀리지 않는다.
