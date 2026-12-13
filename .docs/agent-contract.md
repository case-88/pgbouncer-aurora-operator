# `Manager`와 `Agent` 사이의 계약
장르: 규범 · 수명: wire 계약이 바뀔 때

## 목차

- [세 버전은 서로 다른 변화를 나타낸다](#세-버전은-서로-다른-변화를-나타낸다)
- [CR 하나는 현행 Contract 하나만 사용한다](#cr-하나는-현행-contract-하나만-사용한다)
- [그룹 ConfigMap과 Pod annotation이 전달 경계다](#그룹-configmap과-pod-annotation이-전달-경계다)
- [`Desired`는 최종 설정과 실행 순서를 전달한다](#desired는-최종-설정과-실행-순서를-전달한다)
- [`Ack`는 적용 세대의 영수증이다](#ack는-적용-세대의-영수증이다)
- [한 세대의 완료 조건은 필수와 부가로 나뉜다](#한-세대의-완료-조건은-필수와-부가로-나뉜다)
- [다섯 `ApplyMode`는 두 세대짜리 흐름까지 표현한다](#다섯-applymode는-두-세대짜리-흐름까지-표현한다)
- [네 PgBouncer 명령은 서로 다른 사실을 만든다](#네-pgbouncer-명령은-서로-다른-사실을-만든다)
  - [`PAUSE`는 새 요청을 세우고 응답을 붙든다](#pause는-새-요청을-세우고-응답을-붙든다)
  - [`RELOAD`는 새 설정을 읽고 옛 server를 표시한다](#reload는-새-설정을-읽고-옛-server를-표시한다)
  - [`KILL_CLIENT`는 옛 backend를 붙든 active client만 끊는다](#kill_client는-옛-backend를-붙든-active-client만-끊는다)
  - [`RESUME`은 pause를 풀고 대기 요청을 다시 흐르게 한다](#resume은-pause를-풀고-대기-요청을-다시-흐르게-한다)
- [A·B·C 관리 연결은 서로 막지 않게 나눈다](#abc-관리-연결은-서로-막지-않게-나눈다)
- [시간 값은 소유자와 실패 의미가 다르다](#시간-값은-소유자와-실패-의미가-다르다)
- [`selfResumeAfter`는 Manager 부재만 완화한다](#selfresumeafter는-manager-부재만-완화한다)
- [설정 파일은 Secret과 `Desired`를 합쳐 만든다](#설정-파일은-secret과-desired를-합쳐-만든다)
- [같은 입력은 같은 파일이 되어야 한다](#같은-입력은-같은-파일이-되어야-한다)
- [init container와 sidecar는 렌더 세대와 적용 세대를 구분한다](#init-container와-sidecar는-렌더-세대와-적용-세대를-구분한다)
- [C 연결의 관측은 표시일 뿐 판단이 아니다](#c-연결의-관측은-표시일-뿐-판단이-아니다)
- [실패 표는 Ack 여부를 한곳에서 닫는다](#실패-표는-ack-여부를-한곳에서-닫는다)

이 문서는 `Manager`가 그룹별 적용 목표를 게시하고, PgBouncer Pod 안의 `Agent`가 그 목표를 설정 파일과 명령으로 적용한 뒤 결과를 보고하는 계약을 설명한다. 여기서 wire 계약은 두 프로세스가 주고받는 `Desired`와 `Ack`의 형식, 의미, 순서를 뜻한다.

`Manager`는 Aurora 토폴로지를 관측해 writer·reader 주소와 적용 방법을 정하는 제어 프로세스다. `Agent`는 PgBouncer와 같은 Pod에서 실행되며, 정해진 목표를 적용하고 그 결과만 보고한다. 이 경계가 없으면 같은 관측으로 두 프로세스가 서로 다른 writer를 고를 수 있다.

전체 흐름과 실패 경로는 다음과 같다.

```text
Manager
  │  입력: 관측 결과와 시나리오 판단
  │  Manager 시간: 전환 판단·Pod 회수 제한
  ▼
그룹 ConfigMap data["desired.v<Contract>.json"] = (Contract, desiredGeneration) Desired
  │
  ├─ 없음·빈 값 ───────────────> Agent는 기다림. 오류와 Ack 없음
  ├─ 해석 실패 ────────────────> 오류 기록. Ack 없음
  ▼
Agent
  ├─ Secret mount 읽기
  ├─ pgbouncer.ini · userlist.txt 원자적 교체
  ├─ PgBouncer Admin 명령 실행
  │    └─ Agent 시간: 관리 연결 제한·selfResumeAfter
  ├─ 필수 적용 실패 ───────────> Ack 없음. 같은 Desired 재시도
  ├─ 부가 적용 실패 ───────────> state에 실패 기록. Ack 가능
  ▼
Pod annotation
  ├─ ack   ────────────────────> Manager의 (Contract, appliedGeneration) 수렴 판단
  ├─ state ────────────────────> 사람에게 현재 상태와 부가 실패 표시
  └─ stats ────────────────────> 사람에게 누적 통계 표시
```

`Agent`는 이 흐름 밖에서 토폴로지, Blue/Green 단계, 적용 방법을 고르지 않는다. 특히 관측 SQL의 회차 제한인 `--postgres-timeout`은 이 경로 어디에도 걸리지 않는다.

## 세 버전은 서로 다른 변화를 나타낸다

버전 축은 바이너리, wire 계약, Kubernetes API라는 서로 다른 변화의 단위다. 한 숫자로 묶으면 Agent 명령이 바뀌지 않은 배포에서도 모든 Pod를 계약 변경으로 오인하게 된다.

| 버전 | 무엇의 버전인가 | 누가 보는가 |
|---|---|---|
| Release `x.y.z` | 바이너리 자체 | 사람과 배포 체계 |
| Contract `vN` | `Desired`·`Ack` field와 의미 | `Manager`와 `Agent` |
| CR API `v1alpha1` | 사용자가 작성하는 Kubernetes 자원 | Kubernetes API |

같은 Contract 버전에서는 field의 집합·의미와 적용 순서가 바뀌지 않는다. field 추가·삭제, 의미 변경과 적용 순서 변경은 모두 새 버전을 만든다. 모르는 field를 무시하거나 이전 형식을 정규화하는 호환 규칙은 두지 않는다.

한 실행 시점의 `Manager`와 `Agent`는 현행 Contract 버전 하나만 이해하고 발행한다. Release와 CR API 수명은 이 숫자와 별도로 관리한다.

## CR 하나는 현행 Contract 하나만 사용한다

현행 Contract는 실행 중인 `Manager`가 발행하고 같은 CR의 writer·reader `Agent`가 정확히 같은 값으로 Ack해야 하는 단일 버전이다. 역할마다 또는 Pod마다 다른 버전을 선택하지 않는다.

```text
Manager의 현행 Contract
    == writer serving Pod Ack의 Contract
    == reader serving Pod Ack의 Contract
```

`Manager`는 `Desired`를 현행 버전으로만 게시한다. Agent도 자신이 구현한 현행 버전과 정확히 일치하는 `Desired`만 적용하고 같은 버전을 Ack한다. 범위 교집합, 현재·직전 동시 지원과 빠진 버전의 정규화는 없다.

serving Pod의 Ack가 깨졌거나 다른 버전이면 그 Pod의 적용 계약을 확인할 수 없다. 기존 PgBouncer 설정은 그대로 두고 일반 topology 변경, Pod 회수와 workload 변경을 멈춘다. Ack가 아직 없는 Pod는 계약을 잘못 말한 것이 아니라 말하지 않은 것이므로 여기 해당하지 않는다. 그 Pod는 [응답하지 않는 Pod 회수](agent-upgrade.md#응답하지-않는-pod는-처리-용량을-남기고-회수한다)의 `podReclaimTimeout`이 다룬다.

Contract가 달라진 release는 이미 승인된 Agent 교체 안에서만 clean cutover를 수행한다. 그 교체에서도 정확 일치 규칙은 그대로이며, 어떤 Kubernetes 효과를 허용하고 reader 그룹을 키 정렬로 돈 뒤 writer 그룹으로 가는 순서로 key·image를 바꾸는지는 [agent-upgrade.md의 clean cutover 절](agent-upgrade.md#contract-변경은-승인된-clean-cutover로-끝낸다)이 소유한다.

cutover Desired는 호환 변환한 옛 payload가 아니다. Manager는 관측 종류별 허용 간격 안의 완료 결과인 Fresh 근거와 현재 CR 설정을 사용해 그룹별 현행 Desired 전체를 새로 만든다. 활성 topology transition이 있으면 외부 게시 전에 status에 남긴 재생 기록인 Receipt의 host·port·mode를 그대로 사용해 topology를 다시 고르지 않는다.

새 Pod의 `(Contract, appliedGeneration)` Ack가 승인 기록의 목표와 일치해야 그 Pod가 수렴한 것이다. cutover Desired를 승인 기록에 고정하는 일, 그룹별 교체 순서와 key 수명, 실패 경계는 [agent-upgrade.md](agent-upgrade.md)가 정의한다.

Pod가 하나도 없는 최초 생성도 현행 Desired를 `desiredGeneration=1`로 게시하고 workload를 만들 수 있다. 새 Pod는 그 Desired를 적용해 Contract와 appliedGeneration을 Ack한 뒤 serving 수렴에 참여한다.

Contract 불일치 자체가 새 교체를 승인하지 않는다. 승인이나 cutover 근거가 없으면 동결 상태를 보고하고 사용자의 다음 허가를 기다린다.

## 그룹 ConfigMap과 Pod annotation이 전달 경계다

그룹 ConfigMap은 같은 그룹의 모든 PgBouncer Pod가 공유하는 적용 목표 저장소다. 이름은 Deployment·Service·PDB와 같은 `GroupName(cr, g)` = `<cr-name>-<g.String()>`이므로 그룹마다 하나씩 있고, `g.String()`은 `writer`·`reader`·`reader-<키>`다. Pod별 ConfigMap을 만들지 않되 Contract별 `Desired`는 서로 다른 data key에 둔다.

역할과 그룹은 서로 다른 축이다. **PAUSE·RESUME·cutover 의무는 그룹이 지는 `Role`이 정하고, 설정 목표는 `PgBouncerGroup`이 정한다.** `Agent`는 `EnvGroup`(`g.String()`)과 `EnvRole`을 함께 받으므로 그룹 문자열의 접두사를 파싱해 역할을 되짚지 않는다.

그룹 집합은 spec만으로 정한다. writer 그룹 하나는 항상 있고, `reader.enabled`가 참이면 기본 reader 그룹이 하나 더 있으며, 기본 reader 그룹 외에 더 만들 reader 그룹을 spec에 선언하는 `additionalReaders` map의 키마다 reader 그룹이 하나씩 생긴다. 추가 reader는 최대 넷이므로 reader 그룹은 최대 다섯이고 ConfigMap은 최대 여섯이다.

```text
<cr-name>-writer ConfigMap            writer 그룹
  data["desired.v1.json"]   Contract v1 Pod가 읽는 목표
  data["desired.v2.json"]   clean cutover 중 v2 Pod가 읽는 목표

<cr-name>-reader ConfigMap            기본 reader 그룹
  data["desired.v1.json"]
  data["desired.v2.json"]

<cr-name>-reader-analytics ConfigMap  `additionalReaders` 키 `analytics`의 reader 그룹
  data["desired.v1.json"]
  data["desired.v2.json"]
```

이 예시에서는 `desired.v1.json`이 옛 Contract key이고 `desired.v2.json`이 cutover 뒤 현행 Contract key이며, 이후의 `옛 key`와 `현행 key`는 이 관계를 가리킬 뿐 버전 숫자를 고정하지 않는다.

Agent 바이너리는 자신이 구현한 현행 Contract `vN`으로 `desired.vN.json` key를 계산해 그 key 하나만 읽는다. 다른 version key를 찾아보거나 fallback하지 않는다. 따라서 옛 ReplicaSet에서 다시 만들어진 옛 Agent는 v1 key를, 새 image의 Agent는 v2 key를 읽는다. image와 읽을 wire source가 같은 바이너리 version으로 함께 바뀌는 경계다.

평상시에는 현재 Contract key 하나만 있다. clean cutover는 새 key를 먼저 추가하고 옛 Contract Pod가 없어지며 옛 revision의 desired replica가 0이 될 때까지 이전 key를 보존한다. `Manager`는 이전 key의 bytes를 해석하거나 변환하지 않고 그대로 유지한다.

`Agent`는 자기 그룹 ConfigMap을 watch하고, watch가 끊기면 다시 연결한다. 자신이 계산한 key의 상태는 다음 세 가지로 가른다.

| 상태 | 의미 | Agent 동작 |
|---|---|---|
| ConfigMap이 없음 | 아직 게시된 목표가 없음 | 기다림 |
| 자기 Contract key가 없거나 비어 있음 | 아직 이 Contract의 목표가 없음 | 기다림 |
| 자기 key가 있으나 해석할 수 없음 | 깨진 현행 게시물 | 오류 기록, 새 Ack 없음 |

첫 두 상태는 정상적인 미게시 상태다. 셋째 상태를 미게시로 숨기면 깨진 payload가 고쳐지지 않은 채 남는다. 해석 실패는 이미 적용한 파일과 PgBouncer 상태를 되돌리거나 기존 Ack를 새 세대로 바꾸지 않는다.

새 Contract의 그룹 하나의 Pod 전체가 현행 `(Contract, appliedGeneration)`을 Ack하고 Deployment rollout이 끝나 옛 Contract Pod가 0이며 옛 revision의 desired replica도 0인 뒤에만 이전 key를 그 ConfigMap data에서 제거한다. 옛 ReplicaSet 객체가 이력으로 남아 있어도 desired replica가 0이면 새 Pod를 만들지 않는다. 정리 요청이 실패하면 두 key를 유지하고 다음 tick에서 다시 시도한다.

적용 결과는 `Agent`가 자기 Pod의 `pgbouncer-aurora.io/ack` annotation에 쓴다. Pod가 그 결과를 소유하므로 교체된 Pod는 Ack 없이 시작하고, 삭제된 Pod의 Ack는 Pod와 함께 사라진다. `Deployment`의 Pod template에는 쓰지 않는다. template을 바꾸면 결과를 보고할 때마다 rolling restart가 일어나기 때문이다.

## `Desired`는 최종 설정과 실행 순서를 전달한다

`Desired`는 `Manager`가 한 그룹의 PgBouncer를 어느 최종 상태로 수렴시킬지 적은 게시물이다. 게시 위치가 그룹 ConfigMap이므로 payload 하나가 그룹 하나의 목표이고, 어느 그룹의 목표인지는 ConfigMap 이름 `GroupName(cr, g)`와 `EnvGroup`이 정한다. Agent가 이전 게시물과 차이를 해석해 목표를 추측하지 않도록 최종 host와 설정을 함께 싣는다.

대표 모양은 다음과 같다.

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

| 값 | 의미 |
|---|---|
| `contractVersion` | 이 payload를 읽는 규칙의 버전 |
| `desiredGeneration` | 이 Contract 안에서 그룹의 적용 목표를 식별하는 세대 |
| `role` | `writer` 또는 `reader` |
| `backendHosts` | PgBouncer가 연결할 host 목록. `Manager`가 정한 순서를 유지 |
| `backendPort` | 위 host에 사용할 port |
| `applyMode` | 파일과 PgBouncer 연결을 처리하는 순서 |
| `skipReloadAfterGeneration` | 제한된 조건에서만 `RELOAD`를 생략할 수 있게 하는 직전 세대 |
| `settings` | `[pgbouncer]`와 TLS를 포함한 최종 설정 |
| `databases` | `[databases]` 항목. host와 port는 `Manager`가 주입 |
| `users` | 선택적인 사용자 설정 |

적용 목표의 완전한 신원은 `(contractVersion, desiredGeneration)`이다. 같은 Contract에서는 내용이 바뀔 때 generation이 증가하고, Contract가 바뀌는 clean cutover는 이전 payload를 읽지 않고 generation `1`에서 시작한다.

`Desired`에는 시간 제한을 넣지 않는다. 전환 시간은 `Manager`가 소유하고, Agent의 고정 시간은 Agent 설정이 소유한다.

Secret 값도 `Desired`에 넣지 않는다. `Agent`는 Pod에 mount된 Secret 파일을 읽어 최종 `userlist.txt`를 만든다. 비밀을 ConfigMap으로 옮기지 않기 위한 경계다.

## `Ack`는 적용 세대의 영수증이다

`Ack`는 한 Pod가 어떤 Contract를 이해하며 어느 Desired의 필수 적용을 끝냈는지 Manager에 알리는 영수증이다. Desired의 `(contractVersion, desiredGeneration)`에 대해 Ack는 같은 Contract와 `appliedGeneration`을 보고한다. Deployment Ready와 PgBouncer 적용을 구분하지 않으면 새 Pod가 뜬 사실만으로 전환을 끝낼 수 있다.

```yaml
contractVersion: 1
appliedGeneration: 8
selfResumed: false
```

| 값 | 의미 |
|---|---|
| `contractVersion` | Agent가 정확히 적용한 현행 Contract 버전 |
| `appliedGeneration` | 필수 조각을 성공시키고 부가 조각을 시도한 세대 |
| `selfResumed` | Manager 부재 중 Agent가 자가 `RESUME`한 이력 |

`Manager`는 그 그룹에서 실제 서비스 대상으로 살아 있는 Pod 전부의 `Ack.contractVersion`과 `Ack.appliedGeneration`을 읽는다. 두 값이 현재 `Desired`의 `(contractVersion, desiredGeneration)`과 정확히 같아야 수렴한 Pod다. 세대가 가리키는 `Desired`가 host를 이미 고정하므로 Ack에 같은 주소를 반복하지 않는다.

Ack가 증명하는 것은 다음뿐이다.

```text
현행 Contract 버전
+ appliedGeneration 세대의 설정 파일 쓰기 성공
+ 그 세대에 필요한 RELOAD 또는 RESUME 성공
+ PAUSE · KILL_CLIENT 같은 부가 조각의 시도
+ selfResumed가 true라면 자가 RESUME이 일어났다는 사실
```

Ack는 다음을 증명하지 않는다.

```text
PAUSE가 PgBouncer에 실제로 접수됐는가
KILL_CLIENT가 모든 옛 client를 끊었는가
PgBouncer가 현재 paused인가
기존 session·transaction이 모두 끝났는가
Deployment나 Pod가 Ready인가
state · stats annotation이 최신인가
```

이 경계를 지키기 위해 `SHOW STATE`의 `paused=yes`를 Ack 조건으로 삼지 않는다. 실제 상태와 부가 명령 실패는 표시용 `state`에 남긴다. Ack에는 `ready`·`holding`·`error`처럼 해석이 겹치는 상태 field를 추가하지 않는다.


## 한 세대의 완료 조건은 필수와 부가로 나뉜다

필수 조각은 실패하면 PgBouncer가 게시된 최종 상태에 도달하지 못하는 적용이다. 부가 조각은 전환 충격을 줄이지만 실패해도 잘못된 최종 설정을 만들지는 않는 적용이다.

| 세대 | 필수 조각 | 부가 조각 |
|---|---|---|
| `reload` | 설정 파일 쓰기 · `RELOAD` | — |
| `reloadKill` | 설정 파일 쓰기 · `RELOAD` | `KILL_CLIENT` sweep |
| `pauseReloadResume` | 설정 파일 쓰기 · `RELOAD` | `PAUSE` |
| `pauseReloadKillResume` | 설정 파일 쓰기 · `RELOAD` | `PAUSE` · `KILL_CLIENT` sweep |
| `resume` | 실행 중인 같은 Pod의 `RESUME` | — |

필수 조각이 실패하면 Agent는 그 세대를 Ack하지 않는다. ConfigMap에 같은 `Desired`가 남아 있으므로 다음 Agent 적용 회차가 같은 세대를 다시 시도한다. 별도의 재시도 상태나 낮춘 세대를 게시하지 않는다.

부가 조각이 실패하면 Agent는 실패 사실을 `state`에 남기고 세대를 Ack할 수 있다. `PAUSE`를 필수로 만들면 그 응답을 기다리느라 suspend 세대를 Ack하지 못하고, `Manager`도 다음 `resume` 세대를 게시할 수 없는 순환이 생긴다.

새로 부팅한 Pod도 최종 상태형 `Desired`를 적용한다. pause 계열 세대로 부팅하면 앞으로 들어올 트래픽을 막기 위해 `PAUSE`를 시도한 뒤 Ack한다. `resume` 세대로 새로 부팅한 Pod는 이 Pod가 건 pause가 없으므로 `RESUME` 없이 Ack할 수 있다. 이미 실행 중이던 Pod가 새 `resume` 세대를 받으면 `RESUME`을 생략하지 않는다.

## 다섯 `ApplyMode`는 두 세대짜리 흐름까지 표현한다

`ApplyMode`는 Agent가 파일과 PgBouncer 명령을 어떤 순서로 적용할지 정한 Contract 값이다. 시나리오가 임의 명령을 조립하지 않고 닫힌 값 중 하나를 고르게 해야 같은 전환이 Pod마다 달라지지 않는다.

| 값 | 이 세대에서 하는 일 | 다음 세대와의 관계 |
|---|---|---|
| `reload` | 파일 교체 → `RELOAD` | 이 세대에서 끝남 |
| `reloadKill` | 파일 교체 → `RELOAD` → sweep | 이 세대에서 끝남 |
| `pauseReloadResume` | 파일 교체 → `PAUSE` 시작 → `RELOAD` | 열림 판단 뒤 별도 `resume` 세대 |
| `pauseReloadKillResume` | 파일 교체 → `PAUSE` 시작 → `RELOAD` → sweep | 열림 판단 뒤 별도 `resume` 세대 |
| `resume` | 파일을 바꾸지 않고 `RESUME` | pause 계열 세대를 닫음 |

`Agent`는 pause 계열 세대에서 `RESUME`까지 기다리지 않는다. `Manager`가 해당 세대의 Ack와 외부 근거를 확인한 뒤 새 `Desired`의 `applyMode: resume`을 게시한다. Agent가 스스로 열림 시점을 판단하면 Blue/Green 검증을 건너뛸 수 있다.

`Agent`와 control은 같은 Contract의 `ApplyMode` 값을 쓴다. Agent 내부에 같은 의미의 열거형을 다시 만들지 않는다. 어떤 값을 고르는지는 [reader-writer-scenarios.md](reader-writer-scenarios.md)와 [bluegreen-scenario.md](bluegreen-scenario.md)가 정한다.

## 네 PgBouncer 명령은 서로 다른 사실을 만든다

PgBouncer Admin 명령은 설정을 읽는 일, 새 요청을 막는 일, 옛 client를 끊는 일, 다시 여는 일을 각각 맡는다. 네 효과를 한 성공 조건으로 묶으면 응답이 늦는 `PAUSE`가 필수 `RELOAD`와 `RESUME`까지 막는다.

### `PAUSE`는 새 요청을 세우고 응답을 붙든다

`PAUSE`는 PgBouncer가 명령을 해석한 순간 pause 상태를 세우고, 기존 server connection이 모두 정리될 때까지 명령 응답을 돌려주지 않을 수 있는 Admin 명령이다. session이나 transaction이 오래 남으면 응답도 오래 오지 않는다.

Agent는 조작마다 새 A 연결을 열어 `PAUSE`를 시작하고 응답을 기다리지 않은 채 B 연결의 다음 단계로 간다. A 연결의 성공 응답은 로그와 진단에만 쓰며 Ack 조건으로 쓰지 않는다.

`PAUSE` 시도 자체도 server-side 해석을 증명하지는 않는다. dial·write·권한·명령 오류는 `state`에 남기되 부가 적용 실패로 처리한다. A 연결을 버리는 것은 pause를 푸는 동작이 아니다.

### `RELOAD`는 새 설정을 읽고 옛 server를 표시한다

`RELOAD`는 PgBouncer가 새 `pgbouncer.ini`와 `userlist.txt`를 읽게 하는 Admin 명령이다. 파일만 바꾸고 이 명령을 빼면 실행 중인 PgBouncer는 옛 backend를 계속 사용할 수 있다.

Agent는 파일을 원자적으로 바꾼 뒤 B 연결에서 `RELOAD`를 보낸다. 성공한 `RELOAD`는 교체해야 할 이전 server record에 `close_needed=1` 표시를 남기므로 sweep은 그 뒤에만 시작한다.

`RELOAD`는 client 연결을 모두 끊는 명령이 아니다. 명령 실패는 필수 적용 실패이며, Agent는 그 세대를 Ack하지 않는다.

### `KILL_CLIENT`는 옛 backend를 붙든 active client만 끊는다

`KILL_CLIENT`는 `SHOW CLIENTS`가 돌려준 client id 하나를 받아 그 client 연결을 끊는 Admin 명령이다. `RELOAD`만으로 오래 남는 client가 이전 backend를 계속 붙드는 시간을 줄이기 위해 사용한다.

```text
SHOW SERVERS
  -> close_needed = 1인 server record의 ptr
SHOW CLIENTS
  -> state = 'active'이고 link가 그 ptr인 client id
KILL_CLIENT <id>
  -> 대상마다 반복
```

Agent는 server에서 client 방향으로 대상을 찾는다. `waiting` client는 pause 뒤 새 host로 보낼 요청이므로 살려 두고, `database='pgbouncer'`인 admin client는 backend link가 없어 대상에서 빠진다. `ptr`은 record를 연결하는 키일 뿐 `KILL_CLIENT`의 인자가 아니다.

한 client가 이미 사라졌거나 한 번의 명령이 실패해도 다음 대상을 계속 처리한다. sweep은 부가 적용이며, 성공 여부가 Ack를 막지 않는다.

### `RESUME`은 pause를 풀고 대기 요청을 다시 흐르게 한다

`RESUME`은 PgBouncer의 pause 상태를 풀어 waiting client와 새 요청이 처리되게 하는 Admin 명령이다. A 연결을 닫아도 server-side pause는 남을 수 있으므로 명시적인 `RESUME`이 필요하다.

정상 흐름에서는 `Manager`가 별도 `resume` 세대를 게시하고, Agent가 B 연결에서 `RESUME`을 보낸 뒤 Ack한다. 이미 풀린 상태에 다시 보내는 것은 무해하지만, 보내지 않아 멈춘 채 남는 것은 장애다.

`RESUME`은 host를 고르거나 전환 성공을 판단하지 않는다. 실행 중인 Pod의 `RESUME` 실패는 필수 적용 실패라서 해당 `resume` 세대를 Ack하지 않는다.

## A·B·C 관리 연결은 서로 막지 않게 나눈다

세 관리 연결은 응답이 멈출 수 있는 명령, 전환을 계속하는 명령, 상태 관측을 분리한 PgBouncer Admin 연결이다. A와 B를 합치면 `PAUSE` 응답 뒤에서 그 pause를 풀 `RESUME`이 기다리는 교착이 생긴다.

| 연결 | 역할 | 수명 |
|---|---|---|
| A | `PAUSE` 전용 | 조작마다 새로 열고 버림 |
| B | `RELOAD`·`KILL_CLIENT`·`RESUME` | 장수 연결 |
| C | `SHOW STATE`·`SHOW TOTALS`와 자가 해제 감시 | 장수 연결 |

A 연결을 버릴 때 Agent는 context 취소와 밑단 TCP close를 모두 수행하고 응답을 기다리지 않는다. PgBouncer Admin console이 PostgreSQL `CancelRequest`를 처리한다는 보장이 없기 때문이다. 어떤 성공·실패 경로에서도 A 연결을 남기지 않는다.

부가 조각이 있는 `pauseReloadKillResume` 세대와 다음 `resume` 세대를 시간축에 놓으면 세 연결을 분리해야 하는 이유가 다음처럼 드러난다.

```text
시간 ─────────────────────────────────────────────────────────────────────>

pauseReloadKillResume 세대
파일  [필수] 원자적 교체
A                 └─> [부가] PAUSE 시작 ── 응답을 기다리지 않음
                                           └─ context 취소 + TCP close ── 버림
B                                                     └─> [필수] RELOAD
                                                                  └─> [부가] KILL_CLIENT sweep
C     [표시·자가 해제 감시] SHOW STATE · SHOW TOTALS
      ├─ state · stats annotation 갱신
      └─ paused 상태가 selfResumeAfter를 넘김 ──> B 연결의 안전망 RESUME

Manager의 열림 판단 뒤 다음 resume 세대
B     [필수] RESUME ──> Ack

A와 B를 합친 경우
같은 연결의 PAUSE ── 응답 대기 중
같은 연결의 RESUME ── PAUSE 응답 뒤에서 대기 ──> PAUSE가 자기를 풀지 못하는 교착
```

`Agent`는 자신이 여는 Admin 연결 수를 A·B·C 세 연결과 1:1로 대응하도록 3으로 강제한다. 사용자가 설정으로 낮출 수 없으며, 낮추면 `PAUSE`를 보낸 연결과 `RESUME`을 보낼 연결이 같아져 `PAUSE`가 자기를 풀 수 없다.

## 시간 값은 소유자와 실패 의미가 다르다

시간 값은 `Manager`의 전환 판단, Agent의 로컬 안전, PostgreSQL 관측 회차라는 서로 다른 축에 속한다. 이름이 timeout이라는 이유로 한 context에 묶으면 Agent 명령이 관측 실패로 취소되거나, Agent가 Manager 대신 전환을 포기하게 된다.

```text
Manager 시간
  switchResumeTimeout   `PAUSE`를 붙든 writer를 언제 `RESUME` 단계로 보낼지 판단
  podReclaimTimeout     Ack 없는 Pod를 언제 회수할지 판단

Agent 시간
  관리 연결 제한        PgBouncer Admin 연결 성립을 기다리는 로컬 경계
  C 연결 주기           상태 읽기와 표시 게시 주기
  selfResumeAfter       Manager 부재 때 pause를 풀기 전 대기

관측 시간
  --postgres-timeout    PostgreSQL 관측 한 회차의 연결+query 제한
```

Manager process option의 이름·기본값은 [operations.md](operations.md), CR의 전환·회수·자가 해제 시간은 [configuration.md](configuration.md)가 소유한다. 이 문서는 각 시간이 Agent 명령에 적용되는 경계만 정한다.

`switchResumeTimeout`과 `podReclaimTimeout`은 Manager가 사용하며 Agent 명령의 deadline이 아니다. Agent는 이 값을 읽어 `PAUSE`나 `RESUME`을 취소하지 않는다. 반대로 `selfResumeAfter`는 Agent만 재며 Manager의 세대 제한이나 Pod 회수 제한을 대신하지 않는다.

`--postgres-timeout`은 PostgreSQL discovery·monitor·metadata 회차에만 걸린다. ConfigMap watch, Secret과 파일 렌더, PgBouncer Admin 연결과 `PAUSE`·`RELOAD`·`KILL_CLIENT`·`RESUME`에는 걸리지 않는다.

## `selfResumeAfter`는 Manager 부재만 완화한다

`selfResumeAfter`는 Manager가 사라진 동안 pause 상태로 남은 PgBouncer를 Agent가 로컬에서 다시 여는 안전 시간이다. 살아 있는 Manager가 세대를 진행시키는 정상 경로와 분리해야 정상 Blue/Green 검증 전에 트래픽이 흐르지 않는다.

```text
Agent가 정상 실행 중 PAUSE 발행
  -> 발행한 시각부터 selfResumeAfter 측정

Agent만 재시작
  -> 기동 직후 SHOW STATE를 한 번 실행
  -> paused이면 발견한 시각부터 selfResumeAfter 측정
```

두 번째 경로에서는 PgBouncer가 계속 실행 중인데 Agent만 이전 발행 시각을 잃었을 수 있다. 실제 pause 시작 시각을 추측하지 않고 재시작 뒤 발견한 시각부터 다시 재는 보수적인 경계를 사용한다.

`selfResumeAfter`는 정상 전환에서 Manager가 사용하는 `switchResumeTimeout`보다 길어야 한다. 정확한 값과 검증은 [configuration.md](configuration.md)를 참조한다.

시간이 지나면 Agent는 `RESUME`을 보내고 `Ack.selfResumed`에 그 사실을 남긴다. 이 동작은 어느 host가 맞는지, green writer가 열렸는지, 전환이 성공했는지를 확인하지 않는다. Agent가 자기가 걸었을 수 있는 pause를 되돌릴 뿐이며, Manager가 돌아오면 보고된 사실을 바탕으로 다음 세대를 판단한다.

자가 `RESUME`은 pause가 실제로 걸린 시간을 정확히 재는 장치도 아니다. Agent 재시작 경로에서는 실제보다 늦게 풀 수 있고, `PAUSE` 자체가 실패한 경우에는 풀 pause가 없다. `podReclaimTimeout`을 대신해 Ack 없는 Pod를 회수하지도 않는다.

## 설정 파일은 Secret과 `Desired`를 합쳐 만든다

최종 PgBouncer 설정은 사용자 설정, Pod에 mount된 Secret, `Desired`의 backend를 한 번에 합친 `pgbouncer.ini`와 `userlist.txt`다. Manager가 Secret을 ConfigMap에 복사하지 않으면서도 Agent가 Admin 명령에 필요한 계정을 항상 넣기 위해 이 작업을 Pod 안에서 한다.

```text
사용자 pgbouncer 설정
  -> 사용자 userlist
  -> Manager admin·stats 계정 추가
  -> Operator 고정값 적용
  -> Desired의 backend host·port 적용
  -> pgbouncer.ini · userlist.txt
```

Agent는 Manager Secret의 admin·stats 계정과 User Secret의 `userlist.txt`를 mount 파일로 읽는다. Secret API를 호출하지 않으며, Kubelet이 갱신한 파일을 적용할 때마다 다시 읽어 rotation을 반영한다. User Secret이 없거나 비어도 Manager 계정은 최종 userlist에 들어간다.

`auth_type`은 사용자가 적은 값을 우선하고, 생략하면 Agent 기본값을 쓴다. `admin_users`와 `stats_users`에는 사용자 목록 뒤에 Manager 계정을 더하고 중복을 없앤다. 같은 username과 password는 하나로 합치지만, 같은 username에 서로 다른 password가 있으면 어느 쪽도 고르지 않고 설정 생성을 실패시킨다.

Agent는 operator 고정값을 새로 선택하거나 사용자 값 위에 조용히 덮지 않는다. [configuration.md의 operator 고정값 표](configuration.md#operator가-고정하는-pgbouncer-설정)가 검증한 `load_balance_hosts`, `server_round_robin`, `auth_file`과 Desired의 backend host·port를 최종 파일에 넣는다. 이 문서는 Secret과 Desired의 결합 및 파일 생성만 소유한다.

고정값 위반은 렌더 중 조용히 덮지 않고 검증 단계에서 거부한다. `listen_addr`·`listen_port`·`unix_socket_dir`·`unix_socket_mode`·`auth_file`처럼 workload와 PgBouncer가 함께 알아야 하는 값은 두 렌더가 같은 해석을 사용해야 한다. 자세한 렌더 경계는 [execution-rendering.md](execution-rendering.md)가 정한다.

## 같은 입력은 같은 파일이 되어야 한다

결정적 렌더는 같은 입력에서 같은 바이트를 만드는 규칙이다. 결과가 흔들리면 설정이 바뀌지 않아도 파일 쓰기와 `RELOAD`가 반복된다.

Agent는 map key를 정렬하되 `Desired.backendHosts`는 Manager가 정한 순서를 그대로 유지한다. init container와 sidecar는 같은 렌더 함수를 사용한다.

파일은 같은 디렉터리에 임시 파일을 만들고 mode를 맞춘 뒤 rename하여 원자적으로 바꾼다. 다른 파일 시스템을 가로지르거나 반쯤 쓴 파일을 최종 경로에 노출하지 않는다.

```text
파일 멱등성   렌더한 바이트와 mode가 같으면 파일 쓰기를 생략
명령 멱등성   Desired의 (Contract, desiredGeneration)이 Pod Ack의 (Contract, appliedGeneration)과 같으면 명령을 생략
예외          실행 중인 Pod의 새 resume desiredGeneration은 파일이 같아도 RESUME
```

`skipReloadAfterGeneration`은 현행 Contract의 필드다. 값이 `0`이면 생략하지 않고, 같은 Contract의 같은 Pod가 지정된 세대를 실제로 적용했으며 `pgbouncer.ini`와 `userlist.txt`가 모두 같을 때만 `RELOAD`를 건너뛴다. 이 field를 모르는 Agent는 현행 Contract와 일치하지 않으므로 payload를 적용하거나 Ack하지 않는다.

## init container와 sidecar는 렌더 세대와 적용 세대를 구분한다

렌더 marker는 init container가 파일을 어느 `(contractVersion, desiredGeneration)`으로 만들었는지를 sidecar에 알리는 파일이다. generation 숫자만 저장하면 Contract cutover가 generation `1`로 다시 시작할 때 옛 Contract의 marker를 같은 목표로 오인할 수 있다. 파일 생성과 PgBouncer 명령 적용을 같은 영수증으로 보고해서도 안 된다.

```text
init container
  게시된 Desired로 첫 pgbouncer.ini와 userlist.txt 렌더
  Contract와 렌더 generation을 marker에 함께 기록
  종료

sidecar
  같은 렌더 함수 사용
  marker의 (Contract, generation)을 읽어 불필요한 기동 RELOAD만 생략
  세대에 필요한 명령을 실행한 뒤 Ack
  이후 ConfigMap watch와 Admin 명령 수행
```

Agent 자신의 Contract key가 아직 없으면 marker에 `(0, 0)`을 쓰고 기본 설정을 유지한다. marker가 없거나 비어 있는 첫 기동도 `(0, 0)`으로 읽는다.

init container와 sidecar는 별도 바이너리나 렌더 함수 없이 같은 Agent 바이너리를 공개 flag `--init` 하나로 가른다. flag가 없으면 sidecar로 계속 실행하며 ConfigMap watch, 자기 Contract key 적용과 표시 관측을 유지한다. `--init`이면 자기 Contract key의 현재 `Desired`를 한 번 렌더하고 Contract·세대 marker를 기록한 뒤 종료한다. mount·파일 경로를 위한 별도 flag는 없고, 알 수 없는 flag는 기동 오류다.

marker는 `(Ack.contractVersion, Ack.appliedGeneration)`이 아니다. sidecar가 명령 절차를 마치기 전에는 Ack를 쓰지 않는다.

## C 연결의 관측은 표시일 뿐 판단이 아니다

C 연결 관측은 PgBouncer의 현재 상태와 누적 통계를 사람에게 보여 주는 로컬 표시 경로다. 이 값으로 Manager가 topology나 세대 완료를 판단하면 1분 표시 주기가 전환 속도와 진실의 기준이 된다.

```text
SHOW STATE
  -> paused=yes인 상태와 부가 명령 실패를 state annotation에 기록

SHOW TOTALS
  -> total_*와 host별 연결 수, 관측 시각을 stats annotation에 기록
```

C 연결은 상태를 10초마다 읽고 표시용 annotation은 1분마다 갱신한다. `paused`가 결과에 없으면 `paused=no`로 읽는다. `avg_*`는 임의 구간 값이라 기록하지 않고, 누적 `total_*`에는 변화율을 계산할 수 있도록 관측 시각을 함께 둔다.

| annotation | 용도 | Manager 판단 입력 |
|---|---|---|
| `pgbouncer-aurora.io/ack` | 현행 Contract·세대 적용·자가 해제 영수증 | 예 |
| `pgbouncer-aurora.io/state` | 현재 PgBouncer 상태·부가 명령 실패·적용 표시 | 아니오 |
| `pgbouncer-aurora.io/stats` | 누적 통계·host별 연결 수·관측 시각 | 아니오 |

`state`와 `stats`는 CR status나 세대 수렴 판단에 넣지 않는다. 특히 매분 바뀌는 `stats`가 Ack와 같은 키에 있으면 판단이 쓰지 않는 변화가 reconcile을 계속 깨운다.

## 실패 표는 Ack 여부를 한곳에서 닫는다

실패 표는 Agent가 각 조각의 실패를 어느 저장소에 남기고 tuple을 Ack할지를 정한 마지막 판정표다. 같은 명령을 앞 절과 다른 중요도로 처리하지 않도록 모든 적용 경로가 이 표를 따른다.

| 상황 | 필수 적용 | 부가 적용 | `Ack` |
|---|---|---|---|
| `Desired` 해석 실패 | 시작하지 않음 | 시작하지 않음 | 새 tuple 미보고 |
| 설정 파일 쓰기 실패 | 실패 | 시작하지 않음 | 새 tuple 미보고 |
| `RELOAD` 실패 | 실패 | 뒤 단계 없음 | 새 tuple 미보고 |
| `PAUSE` 실패 | 계속 진행 가능 | 실패를 `state`에 기록 | tuple 보고 가능 |
| `KILL_CLIENT` 실패 | 다음 대상·다음 적용 회차 계속 | 실패를 `state`에 기록 | tuple 보고 가능 |
| 실행 중인 Pod의 `RESUME` 실패 | 실패 | — | resume tuple 미보고 |
| 같은 `(Contract, generation)` 재수신 | 이미 성공했다면 생략 | — | 기존 Ack 유지 |

필수 조각이 실패하면 Contract key를 지우거나 generation을 낮추지 않는다. 재시도는 같은 `Desired` tuple을 그대로 다시 적용한다.

`PAUSE`를 실행했을 가능성이 있는 뒤 단계가 실패하면 Agent는 그 경로를 끝내기 전에 best-effort `RESUME`을 보낸다. A 연결을 닫는 것만으로는 PgBouncer의 pause가 풀리지 않기 때문이다. 이 정리용 `RESUME`이 실패하더라도 원래 tuple의 실패 의미를 성공으로 바꾸지는 않는다.
