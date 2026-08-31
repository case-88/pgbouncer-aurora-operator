# Agent 교체와 Pod 회수
장르: 규범 · 수명: 업그레이드 정책이 바뀔 때

이 문서는 `Agent` 이미지를 언제 교체하고, 교체가 진행 중일 때 무엇을 기준으로 다음 대상을 고르며, 응답하지 않는 Pod를 언제 어떻게 회수하는지를 설명한다.

Agent 교체는 Aurora topology 변화와 다른 사건이다.

```text
topology 변화     writer·reader가 연결할 데이터베이스 주소 변화
Agent 교체        Pod 안에서 실행할 Agent 구성 변화
```

두 사건을 서로 시작시키지 않는다. Failover, Blue/Green, reader 추가·삭제, Pod watch, health 변화와 일반 `Reconcile`은 새 Agent 교체를 시작할 수 없다.

```text
startup 또는 cron 허가
    -> 승인 기록
    -> reader Deployment 수렴
    -> writer Deployment 수렴
    -> 승인 기록 삭제
```

## Agent 교체가 시작되는 두 경우

### 시작 시 한 번 허가

`agent.upgradeWindow`가 비어 있으면 리더 `Manager`가 시작할 때 Agent 교체를 한 번 허가한다.

새 CR이 나중에 생겼다고 그 CR의 Agent를 임의로 바꾸지 않는다. 모든 CR에 시작 사건을 복제하면 사용자가 요청하지 않은 교체가 CR 생성마다 일어난다.

### 정해진 시각에 허가

`agent.upgradeWindow`가 있으면 Manager 시작 시에는 이미지 차이와 상태만 확인하고 교체를 시작하지 않는다. 벽시계 관리자가 cron을 읽어 다음 발생 시각까지 기다린 뒤, 그때 한 번의 교체 허가 사건을 전달한다.

cron 문자열과 다음 발생 시각을 매 틱 다시 해석하지 않는다. 잘못된 표현식은 기록하고 다음 발생을 만들어 재시도하지 않는다. 사용자가 표현식을 고칠 때 다시 확인한다.

`control`은 전달받은 허가 여부와 현재 관측만 보고 이번 틱에 바꿀 대상 하나를 정한다. `apply`는 그 결과를 그대로 실행한다.

## 교체 대상 이미지를 정하는 방법

```text
spec.agent.image가 있음
    -> 그 CR이 지정한 image

spec.agent.image가 비어 있음
    -> 현재 리더 Manager Pod가 실제로 실행 중인 image
```

Deployment template에 적힌 희망 image나 빌드할 때의 상수를 목표로 사용하지 않는다. 실제 리더 Pod의 image를 읽는다.

다만 다음 조건을 모두 확인한 뒤에만 Manager image를 기본값으로 사용할 수 있다.

```text
현재 Manager Pod를 읽고 소유 관계를 확인함
현재 Manager Pod가 Ready
현재 Manager Pod가 Manager Deployment의 최신 revision에 속함
현재 Manager가 leader
```

Manager 자체가 롤아웃 중이면 옛 Pod가 leader일 수 있다. 그 Pod가 자기 옛 image를 목표로 삼아 모든 Agent를 되돌리는 일을 막기 위해 최신 revision과 Ready를 함께 확인한다.

CR에 image가 명시돼 있으면 Manager image가 바뀌어도 그 CR의 목표는 바뀌지 않는다.

## 승인 기록을 먼저 남긴다

`upgradeWindow`가 있는 CR은 Manager가 재시작했을 때 “이미 승인된 교체가 진행 중인가”와 “누군가 손으로 image를 바꾼 것인가”를 관측만으로 구별할 수 없다.

그래서 교체를 시작하기 전에 CR `status.collect.agentRollout`에 다음을 기록한다.

```text
목표 Agent image
승인 시점의 upgradePolicy
승인 시점의 spec.agent.image 원문
```

```text
status.collect.agentRollout 기록 성공
    -> Agent Deployment image patch
```

반대로 image patch를 먼저 하면 Pod가 일부 바뀐 뒤 승인 기록이 없는 상태가 생긴다. 재시작한 Manager가 이를 사용자 drift로 읽고 이어서도 멈춰서도 안 되는 모호한 상태가 된다.

승인은 진행률이 아니다. 승인 기록이 있고 아직 어느 역할도 바뀌지 않은 진행률 0 상태도 정상적인 이어받기 대상이다.

교체가 진행되는 동안 `spec.agent.image`가 비어 있던 상태에서 Manager 기본 image가 바뀌어도 승인된 목표 image를 바꾸지 않는다. 사용자가 명시적으로 설정을 바꿔야 기존 승인과 다른 목표를 만든다.

`upgradePolicy`도 승인 시점의 값을 함께 고정한다. 교체 중에 `smart`에서 `rollout`으로 바뀌어도 이미 승인한 방식으로 끝낸다.

## 세 가지 교체 정책

| 정책 | 동작 |
|---|---|
| `none` | Agent image를 바꾸지 않음. image 차이는 표시만 하고 경고함 |
| `rollout` | writer와 reader Deployment를 함께 교체 대상으로 삼음 |
| `smart` | 고정 reader Deployment를 먼저 교체하고, 수렴한 뒤 고정 writer Deployment를 교체함 |

`none`은 Agent 관리를 끄는 것이 아니다. Contract가 호환되는 동안 기존 Desired, topology, health와 Ack 관리는 계속한다. 다만 새 Agent image rollout을 시작하지 않는다.

Contract가 호환되지 않을 때는 `none`이어도 안전을 위해 topology 제어를 동결한다. `none`을 이유로 모르는 형식의 Desired를 게시하지 않는다.

## `smart` 정책의 순서와 완료 조건

Smart는 reader부터 writer로 간다.

```text
1. 고정 reader Deployment의 Agent 구성을 확인
2. 목표 Agent 구성과 다르면 reader Deployment를 교체 대상으로 선택
3. reader Deployment의 모든 Pod가 완전히 수렴할 때까지 기다림
4. reader가 수렴하면 고정 writer Deployment를 선택
5. writer Deployment가 완전히 수렴하면 교체 승인 기록을 삭제
```

한 대상이 다음 조건을 모두 만족해야 다음 대상으로 간다.

```text
Deployment가 목표 Agent 구성
Deployment가 최신 revision을 관측함
원하는 replica가 모두 갱신되고 Ready
serving Pod 전체가 현재 Desired generation을 Ack
Contract가 공통 범위에 있음
```

Deployment의 이미지 field만 비교하지 않는다. Agent init container와 sidecar의 image, command, environment, mount와 probe 전체로 Agent 구성 hash를 만들 수 있다. 같은 image tag를 다시 밀어도 Kubernetes Deployment만으로 새 내용이 달라졌는지 알 수 없으므로 새 release에는 새 tag 또는 digest reference를 사용한다.

PgBouncer Desired ConfigMap의 내용과 세대는 Agent 구성 hash에 넣지 않는다. Desired 변경은 Pod를 교체하지 않고 기존 Agent가 적용하는 별도 경로이기 때문이다.

## 교체 진행을 어디에 남기는가

Agent 교체는 topology `transition` 커서에 넣지 않는다. topology 전환과 동시에 진행할 수 있는 별도 축이기 때문이다.

```text
status.transition
    topology 전환 하나의 phase·step·payload

status.collect.agentRollout
    승인된 Agent image·정책·image pin
```

`agentRollout`은 다음 틱의 판단 입력이다. 교체가 끝나면 지운다.

```text
모든 역할의 Agent 구성·revision·Ready·현재 Desired Ack 수렴
    -> agentRollout 삭제
```

지우지 않으면 나중에 누군가 손으로 같은 image를 넣었을 때 이전 승인 교체의 계속으로 읽고, 다음 허가 시각이 오지 않았는데도 rollout을 시작하게 된다.

어느 역할까지 진행했는지는 Deployment와 Pod 관측으로 복원한다. 그 진행률을 또 CR에 저장하지 않는다. 같은 사실이 두 자리에 있으면 서로 어긋날 수 있다.

### 재시작 뒤 이어가기

```text
승인 기록 없음 + 일부 Pod만 목표 image
    -> 사용자 drift로 보고. 다음 허가 전에는 바꾸지 않음

승인 기록 있음 + 아직 모든 Pod가 옛 image
    -> 진행률 0인 승인된 rollout. 목표 image로 계속

승인 기록 있음 + reader 일부 수렴
    -> 관측된 진행 위치 다음부터 계속
```

승인 기록은 image patch보다 먼저 저장됐으므로, 첫 patch 전에 Manager가 죽어도 새 Manager가 rollout을 잃지 않는다.

## Contract 불일치와 Agent 교체

`Manager`가 요구하는 Contract 범위와 serving writer·reader `Agent`의 Ack 범위에 공통 버전이 없으면 topology와 Desired 게시를 멈춘다.

```text
계속      observation · status · condition · 오류 로그
멈춤      topology control · Desired 게시 · Pod 회수 · workload 변경
```

이미 승인된 Agent image 교체가 호환되지 않는 Agent를 바꾸는 중이라면 그 교체의 이미지 patch만 허용한다. 이것이 `AgentImageOnly`의 의미다.

Contract 불일치 자체가 새 rollout을 시작시키지는 않는다. 사용자가 `upgradePolicy=none`을 명시했다면 그 선택도 바꾸지 않는다. `rollout`과 `smart`는 이미 승인된 교체를 계속하는 경우에만 이 동결을 벗어날 수 있다.

## 목표 image를 가져오지 못하는 경우

새 image를 선택하기 전에 가져올 수 있는지 확인하고, rollout 중에는 Deployment와 Pod의 pull 상태를 계속 관측한다.

```text
ImagePullBackOff 또는 ErrImagePull
    -> 해당 대상에서 멈춤
    -> Error 상태와 원인을 report·로그에 남김
    -> Smart는 다음 대상으로 넘어가지 않음
    -> Rollout도 정상 완료로 기록하지 않음
```

Manager 자기 준비 상태 확인은 Agent target image 확인과 다른 조건이다. Manager가 최신 revision의 Ready Pod가 아닌 경우에도 Agent 교체와 CR 자원 변경을 계속 진행하지 않는다.

## 응답하지 않는 Pod를 회수한다

`Desired`를 받고도 현재 세대를 Ack하지 않는 serving Pod는 계속 수렴하지 못하는 대상이다. `agent.podReclaimTimeout`을 넘기면 회수할 수 있다.

### 회수 대상

```text
삭제 중이 아닌 serving Pod
    자기 역할의 현재 게시 generation을 Ack하지 않음
    Ack가 없거나 옛 generation임
```

Suspend 세대의 Ack는 필수 적용이 끝나고 `PAUSE`를 시도했다는 뜻이므로 수렴으로 친다. `PAUSE` 또는 `KILL_CLIENT`가 실패했다는 표시만으로 회수하지 않는다. 그 조각은 부가 적용이기 때문이다.

### 회수 시계

다음 두 시각 중 늦은 시각부터 잰다.

```text
Pod 생성 시각
역할 ConfigMap의 현재 게시 시각
```

Pod 나이만 보면 새 Desired가 게시되기 전에 오래 살아 있던 정상 Pod를 새 지시를 받을 시간도 없이 지울 수 있다.

역할 ConfigMap의 게시 시각을 알 수 없으면 그 역할 전체의 회수를 건너뛴다. 파괴적인 동작의 시계를 믿을 수 없을 때 추측하지 않는다.

### 역할 전체를 동시에 비우지 않는다

모든 Agent가 동시에 Ack하지 않는 장애가 있어도 역할마다 Ready Pod 하나는 남긴다. 한 역할의 Pod를 모두 지우면 Service 뒤의 data plane이 통째로 사라진다.

### UID로만 지운다

Pod 이름만으로 삭제하지 않는다. `Decision.Reclaim`에 관측한 Pod UID를 함께 기록하고, 실제 삭제 순간 UID가 같을 때만 지운다.

같은 이름으로 교체된 새 Pod라면 이전 Pod의 Ack가 없더라도 새 Pod를 잘못 지우지 않는다.

### 다음 틱도 회수 시각에 맞춘다

다음 Pod가 `podReclaimTimeout`에 도달하기 직전의 시간을 `NextTick` 후보로 삼는다. Discovery 주기가 더 길더라도 회수 시각 뒤에 바로 다시 판단한다.

## Contract와 image 변경을 구분한다

Agent image가 바뀌면 Pod가 재시작하지만, Contract version이 바뀌는 것과 같은 사건은 아니다.

```text
Release 변경       바이너리 배포
Agent 구성 변경    init·sidecar 설정과 image 변경
Contract 변경      Desired·Ack field 의미 또는 적용 순서 변경
CR API 변경        사용자가 작성하는 PgBouncerAurora schema 변경
```

한 축을 올렸다고 다른 축의 rollout이나 CR 변경을 자동으로 시작하지 않는다.
