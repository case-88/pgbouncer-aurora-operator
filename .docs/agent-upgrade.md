# Agent 교체와 Pod 회수
장르: 규범 · 수명: 업그레이드 정책이 바뀔 때

## 목차

- [교체와 회수의 전체 흐름](#교체와-회수의-전체-흐름)
- [교체 허가 edge는 승인 status 커밋까지 유지한다](#교체-허가-edge는-승인-status-커밋까지-유지한다)
- [목표 Agent 구성을 안전하게 고른다](#목표-agent-구성을-안전하게-고른다)
- [승인 기록을 image 변경보다 먼저 남긴다](#승인-기록을-image-변경보다-먼저-남긴다)
- [topology 전환이 교체보다 우선한다](#topology-전환이-교체보다-우선한다)
- [정책은 대상 역할과 image 쓰기 권한을 정한다](#정책은-대상-역할과-image-쓰기-권한을-정한다)
- [`smart`는 reader를 확인한 뒤 writer로 간다](#smart는-reader를-확인한-뒤-writer로-간다)
- [실패하면 serving Pod를 남기고 그 자리에서 멈춘다](#실패하면-serving-pod를-남기고-그-자리에서-멈춘다)
- [진행 위치는 관측으로 복원하고 끝에서만 승인을 지운다](#진행-위치는-관측으로-복원하고-끝에서만-승인을-지운다)
- [Contract 변경은 승인된 clean cutover로 끝낸다](#contract-변경은-승인된-clean-cutover로-끝낸다)
- [응답하지 않는 Pod는 처리 용량을 남기고 회수한다](#응답하지-않는-pod는-처리-용량을-남기고-회수한다)
- [image, 구성, Contract와 CR API는 서로 다른 변경이다](#image-구성-contract와-cr-api는-서로-다른-변경이다)

이 목차는 교체 허가에서 안전한 Pod 회수까지 계약이 이어지는 순서를 보여 준다.

Agent 구성은 PgBouncer Pod의 init container와 sidecar에 들어가는 image와 실행 설정을 합친 교체 단위다. Agent 교체는 그 구성을 승인된 목표로 바꾸는 작업이다.

Pod 회수는 현재 지시를 적용하지 못한 Pod를 안전 조건 아래 새 Pod로 바꾸는 복구 동작이다.

Topology 전환은 writer·reader가 연결할 데이터베이스 주소를 바꾸는 작업이다. Agent 교체와 Pod 회수는 Pod 수명에 영향을 주므로, topology 전환과 구별하고 요청을 처리하는 Pod를 남기는 조건을 먼저 지켜야 한다.

Ack는 Agent가 한 `Desired`의 `(contractVersion, desiredGeneration)` 필수 적용을 끝냈다고 자기 Pod에 남기는 확인 값이다. Contract는 operator와 Agent가 주고받는 `Desired`와 Ack의 형식·의미 계약이며, 상세 정본은 [Agent 계약](agent-contract.md)을 참조한다.

## 교체와 회수의 전체 흐름

교체 허가 사건은 역할별 Deployment를 새 목표로 수렴시킬 수 있게 한 번만 여는 입력이다. 이 문서는 그 허가를 받은 뒤 응답하지 않는 Pod를 제한적으로 회수할 때까지의 흐름을 다룬다. 시간 관리, 판단, 상태 커밋, Kubernetes 적용을 한 주체가 모두 맡으면 재시작이나 실패 때 어느 단계가 끝났는지 복원할 수 없다.

`status.collect.agentRollout`은 허가 시점의 목표 image·정책을 보존하고, Contract clean cutover라면 목표 Contract와 역할별 현행 `Desired`도 함께 고정하는 CR status 자리다. 이 문서에서는 승인 기록이라고 부른다.

그래서 실행 주체와 내구 상태를 다음처럼 나눈다.

```text
입력과 시간
  leader startup (`upgradeWindow` 없음) ───────────────┐
  Agent 교체 시각 관리자 (`operations.md` 정본)       │
    CR별 cron 발생 1회 ──> 교체 허가 사건 ────────────┤
  Deployment · Pod · Ack · Contract 관측 ─────────────┤
                                                       ▼
                                             CR별 control tick
                                                       │
                      Contract 정확 일치 ───────────────┤
                        │                              │
                        ├─ topology 전환 열림          │
                        │    일반 교체 중지, 전환 계속  │
                        │                              │
                        └─ 전환 닫힘                   │
                             승인된 일반 교체 진행      │
                                                       │
                      Contract 불일치 ──────────────────┤
                        ├─ 승인·cutover Desired 없음    │
                        │    외부 효과 동결·보고         │
                        └─ 승인과 역할별 Desired 있음    │
                             AgentCutoverOnly           │
                             reader Desired → image     │
                             → 수렴 → writer 반복        │
                                                       ▼
상태 저장                         status.collect.agentRollout 먼저 커밋
                                                       │ 실패
                                                       ├────> 외부 효과 없이 다음 tick
                                                       ▼ 성공
실행과 확인                         허가된 효과만 순서대로 실행
                                   revision · Ready · Ack tuple 확인
                                      │ 실패                    │ 수렴
                                      ▼                         ▼
                              Ready Pod를 남기고 정지      다음 역할 또는 승인 삭제
                              오류 상태·report·로그 유지
```

Topology 변화, Failover, Blue/Green, reader 증감, Pod watch, health 변화와 일반 `Reconcile`은 새 Agent 교체를 시작하지 못한다. Agent 교체가 Pod를 재시작시키기 때문에 이런 사건을 허가로 바꾸면 database가 흔들릴 때 data plane도 함께 흔들린다.

## 교체 허가 edge는 승인 status 커밋까지 유지한다

교체 허가 사건은 새 Agent 교체를 시작할 수 있게 하는 한 번성 edge다. runtime은 `{id, source, occurredAt}`을 CR별로 latch해 `Snapshot`에 넣고, status commit이 결과를 내구화하기 전에는 알림을 받았다는 이유만으로 지우지 않는다.

`spec.agent.upgradeWindow`가 비어 있으면 leader `Manager`가 시작할 때 startup edge를 한 번 만든다. 나중에 생긴 CR에 시작 사건을 복제하지 않는다. 값이 있으면 cron의 예정 시각이 event ID가 된다. cron 파싱, 최근 예정 시각 확인, 다음 발생 대기와 사건 전달의 실행 주체 정본은 [운영 모델의 Agent 교체 시각 관리자](operations.md#agent-교체-시각-관리자)다.

control은 edge를 받은 첫 판단에서 다음 중 하나를 status에 기록한다.

```text
승인
  status.collect.agentApproval에 event ID·Approved 기록
  status.collect.agentRollout에 approval ID·승인 당시 policy와 spec image 원문 기록
  target image·Contract·cutover Desired는 근거가 준비된 다음 tick에 채울 수 있음

최종 거절
  status.collect.agentApproval에 event ID·Rejected·reason 기록
  policy=none, 이미 승인 진행 중, Contract가 일치한 일반 topology 전환 중처럼 이번 edge를 쓰지 않는 결정
```

`Decision.ApprovalEvent=ConsumeAfterStatus`는 이 status 내용과 함께 나간다. runtime은 UID·resourceVersion 조건부 status commit이 성공한 뒤에만 latch를 비운다. 충돌·API 오류로 commit하지 못하면 같은 edge를 다음 tick에 다시 전달한다. target image나 `Fresh` 근거를 아직 얻지 못한 것은 승인 envelope를 취소하지 않으며, 내구 승인 아래에서 계속 기다린다.

cron event ID는 예정 시각으로 결정적이다. 새 leader는 startup에서 가장 최근 도래한 cron 시각을 `status.collect.agentApproval.id`와 비교해 아직 처리하지 않은 edge만 다시 만든 뒤 다음 발생 시각까지 잠든다. 잘못된 cron 표현식은 edge가 아니며, 같은 문자열을 매 tick 재파싱하지 않는다.

## 목표 Agent 구성을 안전하게 고른다

목표 Agent 구성은 이번 승인에서 Deployment가 수렴해야 할 image와 실행 설정이다. image 문자열 하나만 같다고 같은 구성으로 보면 주변 설정이 달라진 Pod를 수렴한 것으로 잘못 판단할 수 있다.

목표 image는 다음 순서로 고른다.

```text
spec.agent.image가 있음
    -> 그 CR이 명시한 image pin

spec.agent.image가 비어 있음
    -> 현재 leader Manager Pod가 실제로 실행 중인 image
```

Manager image를 기본값으로 쓸 때는 현재 Manager Pod의 소유 관계, Ready, Manager Deployment의 최신 revision 소속과 leader 여부를 모두 확인한다. Manager rollout 중 옛 Pod가 leader일 수 있으므로 이 조건이 없으면 옛 image로 모든 Agent를 되감을 수 있다.

Deployment template의 희망 image나 빌드 시점 상수는 실행 중인 release의 증거가 아니므로 목표로 쓰지 않는다. CR에 image pin이 있으면 Manager release가 바뀌어도 목표는 바뀌지 않는다.

새 목표를 고르기 전에는 image를 가져올 수 있는지 확인한다. Manager 기본 image의 근거를 읽지 못했거나 Manager가 최신 revision의 Ready leader가 아니면 Agent 교체와 CR 자원 변경을 시작하지 않고 원인을 보고한다.

## 승인 기록을 image 변경보다 먼저 남긴다

승인 기록은 허가 시점의 사용자 결정을 먼저 내구화하고, 실행 근거가 준비되면 같은 기록에 목표를 채워 재시작 뒤에도 이어 주는 상태다. edge와 image patch 사이를 상태 두 단계로 나누지 않으면 status 충돌이나 느린 관측이 일회성 허가를 잃게 만든다.

첫 status commit은 `status.collect.agentApproval`과 최소 `agentRollout` envelope를 함께 기록한다.

| 값 | 기록 시점 | 남기는 이유 |
|---|---|---|
| approval event ID·source·occurredAt | edge 승인·거절 시 | cron 재발행과 중복 소비를 막기 위해 |
| approval outcome·reason | edge 승인·거절 시 | 최종 거절도 명시적으로 닫기 위해 |
| 승인 시점의 `upgradePolicy` | 승인 시 | 진행 중 정책 변경이 순서를 바꾸지 못하게 하기 위해 |
| 승인 시점의 `spec.agent.image` 원문 | 승인 시 | 명시적 pin 변경과 기본 image 변경을 구별하기 위해 |
| 목표 Agent image | 준비 근거가 생긴 뒤 | Manager release가 바뀌어도 같은 목표로 끝내기 위해 |
| 목표 Contract | 준비 근거가 생긴 뒤 | release 변경과 wire cutover를 구별하기 위해 |
| Contract가 바뀔 때 역할별 cutover `Desired` | `Fresh` 근거와 렌더 입력이 준비된 뒤 | 이전 wire payload를 읽지 않고 현행 payload 전체를 재생하기 위해 |

```text
approval status commit 성공
    -> runtime이 edge latch 소비
    -> 근거가 부족하면 승인 envelope만 유지
    -> 목표와 cutover Desired를 준비한 status commit
    -> 새 Contract key 추가 또는 허가된 Deployment patch

어느 status commit이든 실패
    -> edge 또는 기존 승인 상태를 잃지 않음
    -> ConfigMap·image patch·Pod 회수 없음
    -> 다음 tick에서 실제 상태로 재판단
```

외부 patch를 승인·준비 status보다 먼저 보내면 일부 Pod만 바뀌었는데 재시작한 leader가 목표나 허가 신원을 알 수 없는 상태가 생긴다.

승인은 진행률이 아니다. 최소 envelope만 저장하고 target 준비 전에 Manager가 끝난 진행률 0도 정상적인 재개 대상이다. 교체 중 Manager 기본 image나 `upgradePolicy`가 바뀌어도 승인 당시 원문을 바꾸지 않으며, 사용자가 `spec.agent.image`를 명시적으로 바꾸면 새 입력으로 다시 판단한다.

## topology 전환이 교체보다 우선한다

일반 Agent release 교체와 topology 전환은 상태를 서로 다른 자리에 보존하지만 Pod를 바꾸는 실행은 상호 배제한다. rolling restart가 전환의 Ack를 주던 Pod를 없애면 전환이 멈출 수 있는 반면, Aurora의 역할 변화는 일반 교체가 끝날 때까지 기다리지 않기 때문이다.

다만 Contract가 이미 달라진 clean cutover는 예외다. 이 상태에서는 Manager가 기존 Agent와 같은 wire로 topology 효과를 계속할 수 없으므로 전환을 더 진행시키지 않고, 커밋된 `Receipt`와 관측 종류별 허용 간격 안의 완료 결과인 `Fresh` 근거를 보존한 채 cutover를 먼저 끝내야 교착되지 않는다.

| 관측 상태 | Agent 교체 행동 | topology 행동 |
|---|---|---|
| Contract 일치 · 승인 없음 · 전환 열림 · 허가 edge 도착 | `agentApproval`에 `Rejected/TopologyActive`를 commit하고 edge 소비. `agentRollout`은 만들지 않음 | 전환 계속 |
| Contract 일치 · 승인 있음 · 전환 열림 | 승인 목표·정책을 보존하고 새 image patch와 Pod 회수를 멈춤 | 전환 계속 |
| Contract 일치 · 교체 중 새 전환이 열림 | 진행 위치를 관측만 하고 더 진행하지 않음 | 즉시 전환 시작·계속 |
| Contract 불일치 · 승인 envelope 없음 · 허가 edge 없음 | image·`Desired`·Pod를 바꾸지 않고 불일치 보고 | 새 topology 효과도 동결 |
| Contract 불일치 · 허가 edge 도착 | topology cursor를 유지한 채 최소 승인 envelope를 commit하고 edge 소비 | 새 topology 효과는 계속 동결 |
| Contract 불일치 · envelope는 있으나 target 근거 대기 | 승인 유지, target image·cutover `Desired`를 준비 | cursor·Receipt와 관측 유지 |
| Contract 불일치 · cutover target 준비 완료 | `AgentCutoverOnly`로 reader부터 cutover 계속 | 새 topology 효과는 cutover 완료까지 대기 |
| 전환 닫힘 · 일반 승인 있음 | 저장한 목표·정책과 실제 Deployment·Pod 관측으로 재개 | 평상시 판단 |

전환 중에도 관측, status, condition, report와 오류 로그는 계속한다. 전환이 닫혔다는 사실은 승인 없이 새 교체를 시작하는 허가가 아니며, 기존 `agentRollout`이 있을 때만 이어 간다.

`status.transition`은 topology 전환의 위치를, `status.collect.agentRollout`은 Agent 교체의 승인과 cutover 게시물을 보존한다. clean cutover 동안에는 cursor를 뒤로 돌리거나 host·port·mode를 새로 고르지 않는다. 두 역할이 현행 tuple에 수렴하면 활성 `Receipt`의 의미는 그대로 두고 Contract·generation·수렴 tuple만 cutover 결과로 다시 묶어 같은 status 커밋에 기록한다. 그다음 tick부터 저장한 cursor와 실제 자원에서 전환을 계속한다.

## 정책은 대상 역할과 image 쓰기 권한을 정한다

`upgradePolicy`는 한 번 승인된 교체가 어느 역할의 Agent 구성을 바꿀지 정하는 정책이다. 일반 workload 수렴과 image 교체 권한을 나누지 않으면 잠깐 낡은 informer 관측이 현재 image를 목표로 둔갑시켜 진행 중인 교체를 되감을 수 있다.

| 정책 | 허가된 동작 |
|---|---|
| `none` | Agent 구성을 바꾸지 않는다. 차이는 Warning으로 보고한다 |
| `rollout` | writer와 reader Deployment를 같은 승인 교체의 대상으로 삼는다 |
| `smart` | reader Deployment를 먼저 수렴시키고, 그 뒤 writer Deployment를 대상으로 삼는다 |

`none`은 Agent 관리 전체를 끄지 않는다. serving Agent의 Ack가 Manager의 현행 Contract와 정확히 일치하는 동안 기존 `Desired`, topology, health와 Ack 관리는 계속하고 새 Agent image rollout만 시작하지 않는다.

한 tick에서는 `control`이 허가한 역할 집합만 Agent 구성 쓰기 권한을 가진다. `apply`와 일반 `Reconcile`은 권한이 없는 역할의 현재 Agent 구성을 그대로 보존한다. 관측된 image는 현재 상태를 이어 가기 위한 사실이지, 그 image를 다시 쓸 권한이 아니다.

Agent 구성 hash에는 init container와 sidecar의 image, command, environment, mount와 probe를 넣는다. 역할 ConfigMap의 `Desired` 내용과 generation은 넣지 않는다. `Desired`는 기존 Agent가 Pod 재시작 없이 적용하는 별도 경로이기 때문이다.

같은 tag에 다른 내용을 다시 밀면 Kubernetes 관측만으로 새 release를 구별할 수 없다. 새 release에는 새 tag나 digest reference를 사용한다. 이 문서는 registry 배포나 tag 불변성을 대신 보장하지 않는다.

## `smart`는 reader를 확인한 뒤 writer로 간다

`smart`는 고정 reader Deployment가 새 Agent로 실제 응답하는 것을 확인한 뒤 고정 writer Deployment를 바꾸는 순차 정책이다. Ready만 보고 writer로 넘어가면 reader Pod는 떠 있지만 Agent가 아직 현재 `Desired`와 Contract로 응답하지 않는 구간에 두 역할을 함께 흔들 수 있다.

순서는 다음과 같다.

```text
1. reader Deployment의 Agent 구성을 확인
2. Contract cutover면 reader ConfigMap에 desired.v<현행>.json key를 추가
3. 목표와 다르면 reader Agent image를 patch
4. 옛 reader Pod는 옛 key, 새 reader Pod는 현행 key로 계속 serving
5. reader가 현재 tuple과 목표 구성에 수렴하면 옛 reader key 정리
6. writer도 새 key 추가 → image patch → 수렴 → 옛 key 정리
7. 활성 topology Receipt의 tuple을 cutover 결과로 다시 묶음
8. 승인 기록 삭제
```

일반적으로 `rollout`은 두 역할을 같은 승인 대상으로 삼지만, Contract cutover는 `upgradePolicy`와 무관하게 reader 뒤 writer 순서를 지킨다. ConfigMap에는 Contract별 key를 함께 둔다. 옛 Agent는 자기 바이너리의 key를 계속 읽고, 새 Agent는 현행 key만 읽으므로 역할 하나의 Ready serving Pod를 남긴 채 순서대로 바꿀 수 있다.

새 Contract key를 추가한 뒤 Manager가 멈추거나 옛 ReplicaSet Pod가 다시 만들어져도 옛 key는 남아 있다. 옛 init은 자기 Contract payload로 정상 부팅한다. Agent image를 바꾸는 Deployment patch 자체가 새 바이너리와 새 key 선택을 함께 전환한다.

`serving Pod`는 Service 뒤에서 실제 요청을 처리하는 삭제 중이 아닌 역할 Pod다. 한 역할이 수렴하려면 다음 조건을 모두 만족해야 한다.

| 조건 | 확인하는 실패 |
|---|---|
| Deployment가 목표 Agent 구성 hash를 가짐 | template 일부가 옛 구성인 상태 |
| 최신 revision을 관측하고 원하는 replica가 모두 갱신됨 | controller만 새 template을 보고 Pod는 옛 revision인 상태 |
| 원하는 replica가 모두 Ready | 새 Pod가 요청을 받을 수 없는 상태 |
| serving Pod 전체가 현재 `Desired`의 `(contractVersion, desiredGeneration)`을 Ack | Ready지만 Agent 적용이 끝나지 않았거나 wire version이 다른 상태 |
| 옛 Contract image의 Pod가 0이고 옛 revision의 desired replica가 0 | 옛 key를 지운 뒤 옛 Pod가 다시 필요해지는 상태 |

한 조건이라도 맞지 않으면 다음 역할로 가지 않고 옛 Contract key도 지우지 않는다. 특히 Ready와 Ack는 같은 신호가 아니며, image field 하나만 맞는 것도 수렴이 아니다.

## 실패하면 serving Pod를 남기고 그 자리에서 멈춘다

교체 실패 처리는 기존 처리 경로를 보존한 채 더 큰 변경으로 번지지 않게 멈추는 정책이다. 실패를 고치겠다고 다음 역할까지 바꾸거나 이미 수렴한 역할을 되감으면 정상 Pod를 한 번 더 재시작시키고 장애 범위만 넓힌다.

| 실패 | 처리 |
|---|---|
| 승인 status 커밋 실패 | 새 Contract key·image patch·Pod 회수를 시작하지 않고 다음 tick에서 새 상태로 판단 |
| 목표 image 사전 확인 실패 | Deployment를 바꾸지 않고 원인을 condition·report·로그에 남김 |
| `ImagePullBackOff` 또는 `ErrImagePull` | 해당 역할에서 멈추고 완료로 표시하지 않음 |
| revision·Ready·Ack·Contract 미수렴 | 다음 역할로 가지 않고 현재 역할의 실제 상태를 계속 관측 |
| Manager가 최신 revision의 Ready leader가 아님 | Agent 교체와 CR 자원 변경을 진행하지 않음 |

`smart`의 reader가 실패하면 writer는 옛 구성을 유지한다. reader가 수렴한 뒤 writer가 실패하면 reader를 되감지 않는다. 모든 serving Pod가 현행 Contract를 정확히 Ack하는 동안 서로 다른 Agent release도 같은 wire 형식으로 기존 요청을 처리할 수 있기 때문이다.

Image pull 실패는 Ack 지연과 다르다. 새 image를 받지 못했다는 이유로 처리 중인 옛 Pod를 회수하거나 `PAUSE`·`KILL_CLIENT` 실패를 교체 실패와 합치지 않는다. Operator는 승인 목표를 임의로 바꾸거나 rollback하지 않고, Kubernetes가 보여 주는 실제 Deployment·Pod 상태에서 다시 판단한다.

clean cutover에서 새 key를 추가한 뒤 image pull이 실패해도 그 key를 옛 payload로 바꾸지 않는다. 옛 key와 옛 Pod를 함께 유지해 마지막 성공 설정으로 계속 serving하고, 같은 목표 image의 복구를 기다린다.

승인 기록은 실패했다고 지우지 않는다. 그래야 leader가 바뀌어도 다른 목표로 새 교체를 만들지 않고 같은 승인 작업을 관측할 수 있다. 수렴하지 않은 작업을 정상 완료로 표시하지 않으며, 오류와 현재 멈춘 역할을 계속 드러낸다.

## 진행 위치는 관측으로 복원하고 끝에서만 승인을 지운다

교체 진행 위치는 저장한 단계 번호가 아니라 Deployment와 Pod의 실제 상태다. 일반 교체의 진행률을 CR에 중복 저장하면 실제 자원과 어긋날 수 있으므로 승인 기록에는 통행 권한만 둔다. 다만 clean cutover의 목표 Contract와 역할별 현행 `Desired`는 옛 wire를 해석하지 않고 재시작 뒤 같은 payload를 재생해야 하므로 승인 기록에 내구화한다.

재시작한 tick은 다음처럼 해석한다.

| 승인 기록 | 관측 상태 | 판단 |
|---|---|---|
| 없음 | 일부 Pod만 목표 image | 사용자 drift. 다음 허가 전에는 이어 가지 않음 |
| 최소 envelope 있음 · target 없음 | 최신 revision의 Ready leader Manager·필요한 `Fresh` 관측 근거가 아직 없음 | 승인 당시 원문을 유지한 채 근거를 기다려 target 준비 |
| target 있음 | 모든 Pod가 옛 image | 진행률 0인 승인 교체. 첫 대상부터 계속 |
| target 있음 | reader 일부 또는 전부 수렴 | 실제 reader 상태부터 확인하고 `smart` 또는 cutover의 다음 행동 결정 |
| 승인 있음 | Contract 일치 · 전환 열림 | 승인 유지, 일반 교체 효과 중지 |
| 승인 있음 | Contract 불일치 · 전환 열림 | cursor를 유지하고 target이 준비됐을 때만 `AgentCutoverOnly` 진행 |

모든 대상 역할이 Agent 구성, 최신 revision, Ready와 현재 `Desired`의 `(contractVersion, desiredGeneration)`에 수렴하고 옛 Contract Pod가 없어야 `status.collect.agentRollout`을 지운다. 역할별 옛 key 정리도 이 수렴 확인 뒤에만 한다. 먼저 지우면 마지막 효과와 재시작이 겹쳤을 때 승인이나 부팅 입력을 잃는다.

반대로 수렴 뒤 기록을 남겨 두면 영구 허가가 된다. 나중에 같은 image가 일부 Pod에서 보여도 다음 cron 전에 continuation으로 잘못 읽을 수 있으므로 완료와 같은 status 커밋에서 지운다.

## Contract 변경은 승인된 clean cutover로 끝낸다

Contract 불일치는 Manager의 현행 wire version과 serving writer·reader Agent의 `Ack.contractVersion`이 정확히 같지 않은 상태다. 범위 교집합이나 직전 버전 정규화는 없다. 같은 key를 새 Contract payload로 덮으면 옛 Pod가 재시작할 수 없으므로 `AgentCutoverOnly`는 다음 효과만 허용한다.

```text
허용   역할 ConfigMap에 현행 Contract key 추가
       옛 serving Pod가 읽는 Contract key 보존
       승인된 역할의 Agent image patch
       역할 수렴 뒤 옛 key 정리
계속   observation · status · condition · report · 오류 로그
금지   새 topology 단계 · 일반 workload 변경 · Pod 회수
```

cutover를 시작하기 전에 control과 renderer는 역할별 최종 `Desired` 전체를 만들어 승인 기록에 함께 커밋한다. 활성 topology cursor에 `Receipt`가 있으면 그 host·port·mode를 사용하고, 안정 상태이면 `Fresh`한 SQL·monitor 근거와 현재 CR 설정으로 현재 최종 상태를 만든다. 필요한 근거가 없으면 추측하지 않고 cutover를 시작하지 않는다.

cutover `Desired`는 `desired.v<현행 Contract>.json` key에 generation `1`로 추가한다. 옛 key의 bytes를 읽거나 변환하지 않고 그대로 보존한다. 옛 Agent는 자기 key를 읽고, 새 image의 Agent는 현행 key를 계산해 적용한다.

reader 전체가 현행 tuple에 수렴하고 옛 reader Pod가 없어진 뒤 옛 reader key를 지운다. 그다음 writer를 같은 방식으로 바꾼다. cutover 도중 topology 변화가 관측돼도 새 topology 효과는 만들지 않고 cursor와 근거만 유지한다. 옛 key 제거를 요청한 같은 tick에는 승인 기록을 지우지 않는다. 다음 `Snapshot`이 두 역할의 옛 key 부재와 현행 Ack 수렴을 실제로 확인하면 활성 `Receipt`의 Contract·generation·수렴 tuple을 cutover 결과로 다시 묶고 `AgentCutoverOnly`를 끝낸다. 그다음 tick이 실제 자원과 저장된 cursor에서 topology 판단을 재개한다.

Contract key와 Pod의 수명을 시간축에 놓으면 역할별 key를 언제 추가하고 지울 수 있는지 다음처럼 드러난다.

```text
시간 ─────────────────────────────────────────────────────────────────────>

시작
reader ConfigMap  [옛 key 하나] <── 옛 reader Pod가 읽고 serving
writer ConfigMap  [옛 key 하나] <── 옛 writer Pod가 읽고 serving

reader cutover
1. reader ConfigMap  [옛 key] + [현행 key, generation 1]
2. reader Agent image patch
   옛 reader Pod ──> 옛 key를 읽고 계속 serving
   새 reader Pod ──> 현행 key를 읽고 현행 tuple Ack
3. reader가 현행 tuple에 수렴
   + 옛 reader Pod = 0
   + 옛 revision desired replica = 0
   └─> 옛 reader key 삭제

writer cutover: reader와 같은 순서 반복
1. writer ConfigMap  [옛 key] + [현행 key, generation 1]
2. writer Agent image patch
   옛 writer Pod ──> 옛 key를 읽고 계속 serving
   새 writer Pod ──> 현행 key를 읽고 현행 tuple Ack
3. writer가 현행 tuple에 수렴
   + 옛 writer Pod = 0
   + 옛 revision desired replica = 0
   └─> 옛 writer key 삭제

완료
두 역할의 현행 tuple 수렴
  └─> 활성 topology Receipt의 Contract·generation·수렴 tuple을 cutover 결과로 다시 묶음
      └─> 같은 완료 status commit에서 status.collect.agentRollout 삭제

중간 실패 예: 새 key 추가 뒤 image pull 실패
  └─> 해당 역할의 옛 key + 옛 Pod를 함께 남겨 마지막 성공 설정으로 serving
```

Contract 불일치 자체는 새 교체를 승인하지 않고 `upgradePolicy=none`도 뒤집지 않는다. 승인된 목표 image나 역할별 cutover `Desired`가 없으면 data plane을 유지한 채 동결 상태를 보고하고 다음 startup·cron 허가를 기다린다.

## 응답하지 않는 Pod는 처리 용량을 남기고 회수한다

Pod 회수는 현재 `Desired`의 `(contractVersion, desiredGeneration)`을 제한 시간 안에 Ack하지 못한 serving Pod를 같은 역할의 새 Pod로 바꾸는 복구 동작이다. 멈춘 Agent를 영원히 두면 수렴하지 않지만, 시계와 대상을 잘못 고르면 정상 data plane을 먼저 지울 수 있다.

회수 대상은 삭제 중이 아니며 자기 역할의 현재 `(Contract, generation)`을 Ack하지 않은 serving Pod다. Ack가 없거나 Contract·generation 중 하나가 다른 경우가 이에 해당한다.

Suspend 세대의 Ack는 필수 적용을 마치고 `PAUSE`를 시도했다는 뜻이므로 수렴으로 본다. `PAUSE`나 `KILL_CLIENT` 실패는 부가 적용의 실패로 보고하되, 그 사실만으로 Pod를 회수하지 않는다. 상세 적용 순서와 Ack 의미는 [Agent 계약](agent-contract.md)을 참조한다.

회수 제한 시간은 다음 두 시각 중 늦은 때부터 잰다.

```text
max(Pod 생성 시각, 역할 ConfigMap의 현재 게시 시각)
    + agent.podReclaimTimeout
```

Pod 나이만 보면 오래 정상 동작한 Pod를 새 `Desired`가 게시되자마자 지울 수 있다. 역할 ConfigMap의 게시 시각을 알 수 없으면 파괴적인 시계를 추측하지 않고 그 역할 전체의 회수를 건너뛴다. `agent.podReclaimTimeout`의 설정 의미와 값은 [설정 모델](configuration.md)을 참조한다.

회수할 때는 다음 안전 조건을 모두 지킨다.

| 안전 조건 | 막는 실패 |
|---|---|
| topology 전환이 닫혀 있음 | 전환 Ack를 주던 Pod 삭제 |
| Contract 불일치가 아님 | 확인하지 못한 wire 지시를 기준으로 한 삭제 |
| 역할마다 Ready serving Pod 하나 이상을 남김 | Service 뒤의 역할 data plane 전체 소실 |
| 관측한 Pod UID와 삭제 순간 UID가 같음 | 같은 이름으로 생긴 새 Pod 오삭제 |

Pod 이름만으로 삭제하지 않는다. `Decision.Reclaim`에 관측한 UID를 싣고 실제 삭제 순간 UID가 같을 때만 지운다. 이미 교체된 Pod라면 이전 Pod의 Ack 부재를 근거로 새 Pod를 삭제하지 않는다.

다음 Pod가 `agent.podReclaimTimeout`에 닿는 직후를 `Decision.NextTick` 후보로 돌려준다. 평상시 관측 주기가 더 길어도 회수 가능 시각을 오래 넘기지 않되, timeout 전에는 watch 알림이 왔다는 이유로 먼저 지우지 않는다.

## image, 구성, Contract와 CR API는 서로 다른 변경이다

교체 정책이 다루는 변경 축은 Agent release와 Pod 구성이다. Contract나 CR API까지 같은 사건으로 묶으면 image 하나를 바꿨다는 이유로 wire 의미나 사용자 schema를 승인 없이 바꾸게 된다.

| 변경 축 | 뜻 |
|---|---|
| Release 변경 | Agent 바이너리 배포 |
| Agent 구성 변경 | init container·sidecar의 설정과 image 변경 |
| Contract 변경 | `Desired`·Ack field 의미 또는 적용 순서 변경 |
| CR API 변경 | 사용자가 작성하는 `PgBouncerAurora` schema 변경 |

한 축이 바뀌어도 다른 축의 rollout이나 CR 변경을 자동으로 시작하지 않는다. Agent image 교체는 Manager와 Agent의 현행 Contract 정확 일치를 복구할 수 있지만, Contract 의미나 버전 자체를 이 문서에서 바꾸지 않는다.
