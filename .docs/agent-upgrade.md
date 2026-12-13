# Agent 교체와 Pod 회수
장르: 규범 · 수명: 업그레이드 정책이 바뀔 때

## 목차

- [교체와 회수의 전체 흐름](#교체와-회수의-전체-흐름)
- [교체 허가 edge는 승인 status 커밋까지 유지한다](#교체-허가-edge는-승인-status-커밋까지-유지한다)
- [목표 Agent 구성을 안전하게 고른다](#목표-agent-구성을-안전하게-고른다)
- [승인 기록을 image 변경보다 먼저 남긴다](#승인-기록을-image-변경보다-먼저-남긴다)
- [topology 전환이 교체보다 우선한다](#topology-전환이-교체보다-우선한다)
- [정책은 대상 그룹과 image 쓰기 권한을 정한다](#정책은-대상-그룹과-image-쓰기-권한을-정한다)
- [`smart`는 reader를 확인한 뒤 writer로 간다](#smart는-reader를-확인한-뒤-writer로-간다)
- [실패하면 serving Pod를 남기고 그 자리에서 멈춘다](#실패하면-serving-pod를-남기고-그-자리에서-멈춘다)
- [진행 위치는 관측으로 복원하고 끝에서만 승인을 지운다](#진행-위치는-관측으로-복원하고-끝에서만-승인을-지운다)
- [Contract 변경은 승인된 clean cutover로 끝낸다](#contract-변경은-승인된-clean-cutover로-끝낸다)
- [응답하지 않는 Pod는 처리 용량을 남기고 회수한다](#응답하지-않는-pod는-처리-용량을-남기고-회수한다)
- [image, 구성, Contract와 CR API는 서로 다른 변경이다](#image-구성-contract와-cr-api는-서로-다른-변경이다)

이 문서는 승인된 Agent 교체가 어떤 조건에서 시작되고, 응답하지 않는 Pod를 언제 어떻게 회수하는지 정한다.

Agent 구성은 PgBouncer Pod의 init container와 sidecar에 들어가는 image와 실행 설정을 합친 교체 단위다. Agent 교체는 그 구성을 승인된 목표로 바꾸는 작업이다.

Pod 회수는 현재 지시를 적용하지 못한 Pod를 안전 조건 아래 새 Pod로 바꾸는 복구 동작이다.

Topology 전환은 writer·reader가 연결할 데이터베이스 주소를 바꾸는 작업이다. Agent 교체와 Pod 회수는 Pod 수명에 영향을 주므로, topology 전환과 구별하고 요청을 처리하는 Pod를 남기는 조건을 먼저 지켜야 한다.

Ack는 Agent가 한 Desired의 목표 `(contractVersion, desiredGeneration)`에 대해 같은 Contract와 `appliedGeneration`을 자기 Pod에 남기는 확인 값이다. Contract는 Manager와 Agent가 주고받는 Desired와 Ack의 형식·의미 계약이며, 상세 정의는 [Agent 계약](agent-contract.md)을 참조한다.

## 교체와 회수의 전체 흐름

교체 허가 사건은 그룹별 Deployment를 새 목표로 수렴시킬 수 있게 한 번만 여는 입력이다. 이 문서는 그 허가를 받은 뒤 응답하지 않는 Pod를 제한적으로 회수할 때까지의 흐름을 다룬다. 시간 관리, 판단, 상태 커밋, Kubernetes 적용을 한 주체가 모두 맡으면 재시작이나 실패 때 어느 단계가 끝났는지 복원할 수 없다.

`status.collect.agentRollout`은 허가 시점의 목표 image·정책을 보존하고, Contract clean cutover라면 목표 Contract와 그룹별 현행 `Desired`도 함께 고정하는 CR status 자리다. 이 문서에서는 승인 기록이라고 부른다.

역할과 그룹은 서로 다른 축이다. **PAUSE·RESUME·cutover 의무는 그룹이 지는 `Role`이 정하고, 승인·cutover·회수가 다루는 대상 단위는 `PgBouncerGroup` 하나다.** `Agent`는 `EnvGroup`(`g.String()`)과 `EnvRole`을 함께 받으므로 그룹 문자열의 접두사를 파싱해 역할을 되짚지 않는다. 이 문서에서 그룹은 PgBouncer 워크로드 한 벌(`writer`·`reader`·`reader-<키>`)을 뜻하며, Blue/Green 배포 묶음은 그룹이라 부르지 않고 배포라고 쓴다.

그래서 실행 주체와 내구 상태를 다음처럼 나눈다.

```text
입력과 시간
  leader startup (`upgradeWindow` 없음) ───────────────┐
  Agent 교체 시각 관리자 (`operations.md` 참조)       │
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
                        └─ 승인과 그룹별 Desired 있음    │
                             AgentCutoverOnly           │
                             reader 그룹(키 정렬) → image │
                             → 수렴 → writer 그룹        │
                                                       ▼
상태 저장                         status.collect.agentRollout 먼저 커밋
                                                       │ 실패
                                                       ├────> 외부 효과 없이 다음 tick
                                                       ▼ 성공
실행과 확인                         허가된 효과만 순서대로 실행
                                   revision · Ready · (Contract, appliedGeneration) Ack 확인
                                      │ 실패                    │ 수렴
                                      ▼                         ▼
                              Ready Pod를 남기고 정지      다음 그룹 또는 승인 삭제
                              오류 상태·report·로그 유지
```

Topology 변화, Failover, Blue/Green, reader 증감, Pod watch, health 변화와 일반 `Reconcile`은 새 Agent 교체를 시작하지 못한다. Agent 교체가 Pod를 재시작시키기 때문에 이런 사건을 허가로 바꾸면 database가 흔들릴 때 data plane도 함께 흔들린다.

## 교체 허가 edge는 승인 status 커밋까지 유지한다

교체 허가 사건은 새 Agent 교체를 시작할 수 있게 하는 한 번성 edge다. runtime은 `{id, source, occurredAt}`을 CR별로 latch해 `Snapshot`에 넣고, status commit이 결과를 내구화하기 전에는 알림을 받았다는 이유만으로 지우지 않는다.

`spec.agent.upgradeWindow`가 비어 있으면 leader `Manager`가 시작할 때 startup edge를 한 번 만든다. 나중에 생긴 CR에 시작 사건을 복제하지 않는다. 값이 있으면 cron의 예정 시각이 event ID가 된다. cron 파싱, 최근 예정 시각 확인, 다음 발생 대기와 사건 전달은 [운영 모델의 Agent 교체 시각 관리자](operations.md#agent-교체-시각-관리자)가 소유한다.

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
| Contract가 바뀔 때 그룹별 cutover `Desired` | `Fresh` 근거와 렌더 입력이 준비된 뒤 | 이전 wire payload를 읽지 않고 현행 payload 전체를 재생하기 위해 |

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
| Contract 불일치 · cutover target 준비 완료 | `AgentCutoverOnly`로 키 정렬한 reader 그룹부터 cutover 계속 | 새 topology 효과는 cutover 완료까지 대기 |
| 전환 닫힘 · 일반 승인 있음 | 저장한 목표·정책과 실제 Deployment·Pod 관측으로 재개 | 평상시 판단 |

전환 중에도 관측, status, condition, report와 오류 로그는 계속한다. 전환이 닫혔다는 사실은 승인 없이 새 교체를 시작하는 허가가 아니며, 기존 `agentRollout`이 있을 때만 이어 간다.

`status.transition`은 topology 전환 위치와 활성 Receipt를, `status.collect.agentRollout`은 Agent 교체 허가와 cutover Desired를 보존한다. clean cutover 동안에는 cursor를 뒤로 돌리거나 Receipt의 host·port·mode를 새로 고르지 않는다.

모든 그룹이 현행 `(Contract, appliedGeneration)` Ack에 수렴하고 그룹마다 옛 key가 사라지면, 같은 조건부 status commit에서 활성 Receipt의 Contract·desiredGeneration과 수렴 기록을 cutover 결과로 다시 묶고 `agentRollout`을 지운다. 다음 tick부터 저장한 cursor와 실제 자원에서 topology 전환을 계속한다.

## 정책은 대상 그룹과 image 쓰기 권한을 정한다

`upgradePolicy`는 한 번 승인된 교체가 어느 그룹의 Agent 구성을 바꿀지 정하는 정책이다. 일반 workload 수렴과 image 교체 권한을 나누지 않으면 잠깐 낡은 informer 관측이 현재 image를 목표로 둔갑시켜 진행 중인 교체를 되감을 수 있다.

| 정책 | 허가된 동작 |
|---|---|
| `none` | Agent 구성을 바꾸지 않는다. 차이는 Warning으로 보고한다 |
| `rollout` | 모든 그룹의 Deployment를 같은 승인 교체의 대상으로 삼는다 |
| `smart` | reader 그룹을 `g.String()` 오름차순으로 먼저 수렴시키고, 그 뒤 writer 그룹을 대상으로 삼는다 |

`none`은 Agent 관리 전체를 끄지 않는다. serving Agent의 Ack가 Manager의 현행 Contract와 정확히 일치하는 동안 기존 `Desired`, topology, health와 Ack 관리는 계속하고 새 Agent image rollout만 시작하지 않는다.

한 tick에서는 `control`이 허가한 그룹 집합만 Agent 구성 쓰기 권한을 가진다. `apply`와 일반 `Reconcile`은 권한이 없는 그룹의 현재 Agent 구성을 그대로 보존한다. 관측된 image는 현재 상태를 이어 가기 위한 사실이지, 그 image를 다시 쓸 권한이 아니다.

Agent 구성 hash에는 init container와 sidecar의 image, command, environment, mount와 probe를 넣는다. 그룹 ConfigMap의 Desired 내용과 desiredGeneration은 넣지 않는다. Desired는 기존 Agent가 Pod 재시작 없이 적용하는 별도 경로이기 때문이다.

같은 tag에 다른 내용을 다시 밀면 Kubernetes 관측만으로 새 release를 구별할 수 없다. 새 release에는 새 tag나 digest reference를 사용한다. 이 문서는 registry 배포나 tag 불변성을 대신 보장하지 않는다.

## `smart`는 reader를 확인한 뒤 writer로 간다

`smart`는 고정 reader 그룹 Deployment가 새 Agent로 실제 응답하는 것을 확인한 뒤 고정 writer 그룹 Deployment를 바꾸는 순차 정책이다. Ready만 보고 writer 그룹으로 넘어가면 reader 그룹 Pod는 떠 있지만 Agent가 아직 현재 `Desired`와 Contract로 응답하지 않는 구간에 여러 그룹을 함께 흔들 수 있다.

아래 표의 앞 다섯 단계(그룹 준비·그룹 key 추가·그룹 image 교체·그룹 수렴·그룹 key 정리)는 그룹 하나를 끝내는 묶음이고, 같은 표의 `topology Receipt 재결속`과 `완료`는 그룹마다 도는 단계가 아니라 모든 그룹의 묶음이 끝난 뒤 한 번 도는 마무리다. reader 그룹을 `g.String()` 오름차순으로 돌고 writer 그룹을 마지막에 두며, 그룹 하나가 수렴하지 않으면 다음 그룹으로 가지 않는다. 그룹은 writer 하나와 reader 최대 다섯을 합쳐 최대 여섯이므로, 그룹이 여섯이면 앞 다섯 단계가 여섯 번 돈다. 예전처럼 writer·reader 두 그룹만 가정한 고정 순회는 쓰지 않고 spec이 정한 그룹 목록에서 이 순서를 만든다(D-86).

각 단계는 **status commit → 허가된 외부 효과 → 실제 관측**의 경계를 넘을 때만 진행한다.

| 단계 | 먼저 내구화하거나 확인할 것 | 허가된 외부 효과 | 다음 tick이 실제로 확인할 것 |
|---|---|---|---|
| 그룹 준비 | 승인 ID·target image·target Contract·그룹별 cutover Desired가 `agentRollout`에 커밋됨 | 아직 없음 | 같은 승인 target이 유지되는가 |
| 그룹 key 추가 | 위 status commit 성공 | 그 그룹의 현행 Contract key를 `desiredGeneration=1`로 추가, 옛 key 보존 | 새 key byte와 게시 시각 |
| 그룹 image 교체 | 새 key 존재 확인 | 그 그룹의 Deployment image patch | 최신 revision, 원하는 replica, Ready Pod |
| 그룹 수렴 | 없음 | 아직 옛 key를 지우지 않음 | 그룹의 serving Pod 전체가 `(Contract, appliedGeneration)` Ack, 옛 Pod·옛 revision 0 |
| 그룹 key 정리 | 그룹 수렴 확인 | 옛 그룹 key 삭제. `agentRollout`은 유지 | 옛 key 부재와 현행 Ack 수렴 |
| topology Receipt 재결속 | 모든 그룹의 옛 key 부재와 현행 Ack 수렴 확인 | 없음 | 같은 status commit에 넣을 cutover 결과 |
| 완료 | Receipt 재결속과 `agentRollout` 삭제를 같은 조건부 status commit에 기록 | 없음 | 다음 tick이 저장된 topology cursor와 실제 자원에서 재개 |

일반적으로 `rollout`은 모든 그룹을 같은 승인 대상으로 삼지만, Contract cutover는 `upgradePolicy`와 무관하게 **키 정렬한 reader 그룹을 먼저, writer 그룹을 마지막**에 둔다. 그룹 ConfigMap에는 Contract별 key를 함께 둔다. 옛 Agent는 자기 바이너리의 key를 계속 읽고, 새 Agent는 현행 key만 읽으므로 그룹 하나의 Ready serving Pod를 남긴 채 순서대로 바꿀 수 있다.

새 Contract key를 추가한 뒤 Manager가 멈추거나 옛 ReplicaSet Pod가 다시 만들어져도 옛 key는 남아 있다. 옛 init은 자기 Contract payload로 정상 부팅한다. Agent image를 바꾸는 Deployment patch 자체가 새 바이너리와 새 key 선택을 함께 전환한다.

`serving Pod`는 Service 뒤에서 실제 요청을 처리하는 삭제 중이 아닌 그룹 Pod다. 한 그룹이 수렴하려면 다음 조건을 모두 만족해야 한다.

| 조건 | 확인하는 실패 |
|---|---|
| Deployment가 목표 Agent 구성 hash를 가짐 | template 일부가 옛 구성인 상태 |
| 최신 revision을 관측하고 원하는 replica가 모두 갱신됨 | controller만 새 template을 보고 Pod는 옛 revision인 상태 |
| 원하는 replica가 모두 Ready | 새 Pod가 요청을 받을 수 없는 상태 |
| serving Pod 전체의 `(contractVersion, appliedGeneration)` Ack가 현재 Desired 목표와 일치 | Ready지만 Agent 적용이 끝나지 않았거나 wire version이 다른 상태 |
| 옛 Contract image의 Pod가 0이고 옛 revision의 desired replica가 0 | 옛 key를 지운 뒤 옛 Pod가 다시 필요해지는 상태 |

한 조건이라도 맞지 않으면 다음 그룹으로 가지 않고 옛 Contract key도 지우지 않는다. 특히 Ready와 Ack는 같은 신호가 아니며, image field 하나만 맞는 것도 수렴이 아니다.

## 실패하면 serving Pod를 남기고 그 자리에서 멈춘다

교체 실패 처리는 기존 처리 경로를 보존한 채 더 큰 변경으로 번지지 않게 멈추는 정책이다. 실패를 고치겠다고 다음 그룹까지 바꾸거나 이미 수렴한 그룹을 되감으면 정상 Pod를 한 번 더 재시작시키고 장애 범위만 넓힌다.

| 실패 | 처리 |
|---|---|
| 승인 status 커밋 실패 | 새 Contract key·image patch·Pod 회수를 시작하지 않고 다음 tick에서 새 상태로 판단 |
| 목표 image 사전 확인 실패 | Deployment를 바꾸지 않고 원인을 condition·report·로그에 남김 |
| `ImagePullBackOff` 또는 `ErrImagePull` | 해당 그룹에서 멈추고 완료로 표시하지 않음 |
| revision·Ready·Ack·Contract 미수렴 | 다음 그룹으로 가지 않고 현재 그룹의 실제 상태를 계속 관측 |
| Manager가 최신 revision의 Ready leader가 아님 | Agent 교체와 CR 자원 변경을 진행하지 않음 |

`smart`의 reader 그룹이 실패하면 writer 그룹은 옛 구성을 유지한다. 그룹 하나가 수렴한 뒤 다음 그룹이 실패하면 앞 그룹을 되감지 않는다. 모든 serving Pod가 현행 Contract를 정확히 Ack하는 동안 서로 다른 Agent release도 같은 wire 형식으로 기존 요청을 처리할 수 있기 때문이다.

Image pull 실패는 Ack 지연과 다르다. 새 image를 받지 못했다는 이유로 처리 중인 옛 Pod를 회수하거나 `PAUSE`·`KILL_CLIENT` 실패를 교체 실패와 합치지 않는다. Operator는 승인 목표를 임의로 바꾸거나 rollback하지 않고, Kubernetes가 보여 주는 실제 Deployment·Pod 상태에서 다시 판단한다.

clean cutover에서 새 key를 추가한 뒤 image pull이 실패해도 그 key를 옛 payload로 바꾸지 않는다. 옛 key와 옛 Pod를 함께 유지해 마지막 성공 설정으로 계속 serving하고, 같은 목표 image의 복구를 기다린다.

승인 기록은 실패했다고 지우지 않는다. 그래야 leader가 바뀌어도 다른 목표로 새 교체를 만들지 않고 같은 승인 작업을 관측할 수 있다. 수렴하지 않은 작업을 정상 완료로 표시하지 않으며, 오류와 현재 멈춘 그룹을 계속 드러낸다.

## 진행 위치는 관측으로 복원하고 끝에서만 승인을 지운다

교체 진행 위치는 저장한 단계 번호가 아니라 Deployment와 Pod의 실제 상태다. 일반 교체의 진행률을 CR에 중복 저장하면 실제 자원과 어긋날 수 있으므로 승인 기록에는 통행 권한만 둔다. 다만 clean cutover의 목표 Contract와 그룹별 현행 `Desired`는 옛 wire를 해석하지 않고 재시작 뒤 같은 payload를 재생해야 하므로 승인 기록에 내구화한다.

재시작한 tick은 다음처럼 해석한다.

| 승인 기록 | 관측 상태 | 판단 |
|---|---|---|
| 없음 | 일부 Pod만 목표 image | 사용자 drift. 다음 허가 전에는 이어 가지 않음 |
| 최소 envelope 있음 · target 없음 | 최신 revision의 Ready leader Manager·필요한 `Fresh` 관측 근거가 아직 없음 | 승인 당시 원문을 유지한 채 근거를 기다려 target 준비 |
| target 있음 | 모든 Pod가 옛 image | 진행률 0인 승인 교체. 첫 대상부터 계속 |
| target 있음 | reader 그룹 일부 또는 전부 수렴 | 실제 reader 그룹 상태부터 확인하고 `smart` 또는 cutover의 다음 행동 결정 |
| 승인 있음 | Contract 일치 · 전환 열림 | 승인 유지, 일반 교체 효과 중지 |
| 승인 있음 | Contract 불일치 · 전환 열림 | cursor를 유지하고 target이 준비됐을 때만 `AgentCutoverOnly` 진행 |

모든 대상 그룹이 Agent 구성, 최신 revision, Ready와 현재 Desired 목표에 수렴하고 옛 Contract Pod가 없어야 `status.collect.agentRollout`을 지운다. 수렴은 serving Pod의 `(contractVersion, appliedGeneration)` Ack를 현재 `(contractVersion, desiredGeneration)`과 비교한다. 그룹별 옛 key 정리도 이 수렴 확인 뒤에만 한다.

옛 key 제거를 요청한 tick에는 승인 기록을 유지한다. 다음 Snapshot이 key 부재와 현행 Ack 수렴을 확인한 뒤, Receipt 재결속과 `agentRollout` 삭제를 같은 status commit으로 끝낸다. 먼저 기록을 지우면 마지막 effect와 재시작이 겹쳤을 때 허가와 옛 Pod 부팅 입력을 잃고, 완료 뒤 기록을 남기면 다음 cron 전에도 영구 허가처럼 보일 수 있다.

## Contract 변경은 승인된 clean cutover로 끝낸다

Contract 불일치는 Manager의 현행 wire version과 serving writer·reader Agent의 `Ack.contractVersion`이 정확히 같지 않은 상태다. 범위 교집합이나 직전 버전 정규화는 없다. 같은 key를 새 Contract payload로 덮으면 옛 Pod가 재시작할 수 없으므로 `AgentCutoverOnly`는 다음 효과만 허용한다.

```text
허용   그룹 ConfigMap에 현행 Contract key 추가
       옛 serving Pod가 읽는 Contract key 보존
       승인된 그룹의 Agent image patch
       그룹 수렴 뒤 옛 key 정리
계속   observation · status · condition · report · 오류 로그
금지   새 topology 단계 · 일반 workload 변경 · Pod 회수
```

cutover를 시작하기 전에 control과 renderer는 그룹별 최종 `Desired` 전체를 만들어 승인 기록에 함께 커밋한다. 활성 topology cursor에 `Receipt`가 있으면 그 host·port·mode를 사용하고, 안정 상태이면 `Fresh`한 SQL·monitor 근거와 현재 CR 설정으로 현재 최종 상태를 만든다. 필요한 근거가 없으면 추측하지 않고 cutover를 시작하지 않는다.

승인 기록이 담은 그룹 목록이 그 교체의 계획이다. 승인 뒤에 spec에 새 그룹이 나타나도 그 그룹은 승인된 계획에 조용히 끼지 않는다(D-83). 승인이나 활성 cursor가 도는 동안에는 새 그룹의 Deployment·Service·PDB·ConfigMap을 만들지 않고(D-97), 기존 그룹의 관측·게시·Ack 의무는 그대로 둔다. 새 그룹은 승인이 끝난 뒤 자기 차례에 자기 key를 받는다.

cutover Desired는 `desired.v<현행 Contract>.json` key에 `desiredGeneration=1`로 추가한다. 옛 key의 byte를 읽거나 변환하지 않고 그대로 보존한다. 옛 Agent는 자기 key를 읽고 새 image의 Agent는 현행 key를 계산해 적용한다.

reader 그룹 하나가 현행 Ack에 수렴하고 옛 그룹 Pod·revision이 0이 되면 옛 그룹 key를 지운다. 이 tick에서는 agentRollout을 유지한다. 다음 Snapshot이 key 부재와 그룹 수렴을 확인한 뒤 키 정렬 순서의 다음 reader 그룹을 같은 경계로 바꾸고, 마지막 reader 그룹이 끝난 뒤 writer 그룹을 바꾼다.

모든 그룹의 옛 key 부재와 현행 Ack 수렴이 확인되면 같은 조건부 status commit에서 활성 Receipt의 host·port·mode는 유지한 채 Contract·desiredGeneration과 수렴 기록을 cutover 결과로 다시 묶고 agentRollout을 지운다. 그다음 tick이 실제 자원과 저장된 cursor에서 topology 판단을 재개한다. cutover 중 새 topology 효과는 만들지 않고 cursor와 관측 근거만 유지한다.

Contract key와 Pod의 수명을 시간축에 놓으면 그룹별 key를 언제 추가하고 지울 수 있는지 다음처럼 드러난다. 아래 시간축에 나오는 `additionalReaders`는 기본 reader 그룹 외에 더 만들 reader 그룹을 spec에 선언하는 map이다.

```text
시간 ─────────────────────────────────────────────────────────────────────>

시작
그룹마다 ConfigMap  [옛 key 하나] <── 그 그룹의 옛 Pod가 읽고 serving
  writer 그룹 하나 + reader 그룹(기본 reader 하나, `additionalReaders` 키마다 하나, 최대 다섯)

reader 그룹 cutover: `g.String()` 오름차순으로 그룹마다 반복
1. reader 그룹 ConfigMap  [옛 key] + [현행 key, desiredGeneration 1]
2. reader 그룹 Agent image patch
   옛 그룹 Pod ──> 옛 key를 읽고 계속 serving
   새 그룹 Pod ──> 현행 key를 읽고 (Contract, appliedGeneration) Ack
3. 그룹이 현행 Ack에 수렴
   + 옛 그룹 Pod = 0
   + 옛 revision desired replica = 0
   └─> 옛 그룹 key 삭제, agentRollout 유지
4. 다음 Snapshot이 옛 그룹 key 부재 확인
   └─> 수렴하면 키 정렬 순서의 다음 reader 그룹, 멈추면 그 그룹이 마지막 진행 지점

writer 그룹 cutover: reader 그룹이 모두 끝난 뒤 같은 네 단계를 한 번
1. writer 그룹 ConfigMap  [옛 key] + [현행 key, desiredGeneration 1]
2. writer 그룹 Agent image patch
   옛 그룹 Pod ──> 옛 key를 읽고 계속 serving
   새 그룹 Pod ──> 현행 key를 읽고 (Contract, appliedGeneration) Ack
3. 그룹이 현행 Ack에 수렴
   + 옛 그룹 Pod = 0
   + 옛 revision desired replica = 0
   └─> 옛 그룹 key 삭제, agentRollout 유지
4. 다음 Snapshot이 옛 그룹 key 부재 확인

완료
모든 그룹의 현행 Ack 수렴과 옛 key 부재
  └─> 같은 status commit에서 topology Receipt 재결속 + agentRollout 삭제

중간 실패 예: 새 key 추가 뒤 image pull 실패
  └─> 그 그룹의 옛 key + 옛 Pod를 함께 남겨 마지막 성공 설정으로 serving
```

Contract 불일치 자체는 새 교체를 승인하지 않고 `upgradePolicy=none`도 뒤집지 않는다. 승인된 목표 image나 그룹별 cutover `Desired`가 없으면 data plane을 유지한 채 동결 상태를 보고하고 다음 startup·cron 허가를 기다린다.

## 응답하지 않는 Pod는 처리 용량을 남기고 회수한다

Pod 회수는 현재 `Desired`의 `(contractVersion, desiredGeneration)`을 제한 시간 안에 Ack하지 못한 serving Pod를 같은 그룹의 새 Pod로 바꾸는 복구 동작이다. 멈춘 Agent를 영원히 두면 수렴하지 않지만, 시계와 대상을 잘못 고르면 정상 data plane을 먼저 지울 수 있다.

회수 대상은 삭제 중이 아니며 자기 그룹의 현재 `(Contract, desiredGeneration)`을 `appliedGeneration`으로 Ack하지 않은 serving Pod다. Ack가 없거나 contractVersion이 다르거나 appliedGeneration이 현재 desiredGeneration과 다르면 이에 해당한다.

Suspend 세대의 Ack는 필수 적용을 마치고 `PAUSE`를 시도했다는 뜻이므로 수렴으로 본다. `PAUSE`나 `KILL_CLIENT` 실패는 부가 적용의 실패로 보고하되, 그 사실만으로 Pod를 회수하지 않는다. 상세 적용 순서와 Ack 의미는 [Agent 계약](agent-contract.md)을 참조한다.

회수 제한 시간은 다음 두 시각 중 늦은 때부터 잰다.

```text
max(Pod 생성 시각, 그룹 ConfigMap의 현재 게시 시각)
    + agent.podReclaimTimeout
```

Pod 나이만 보면 오래 정상 동작한 Pod를 새 `Desired`가 게시되자마자 지울 수 있다. 그룹 ConfigMap의 게시 시각을 알 수 없으면 파괴적인 시계를 추측하지 않고 그 그룹의 회수를 건너뛴다. `agent.podReclaimTimeout`의 설정 의미와 값은 [설정 모델](configuration.md)을 참조한다.

회수할 때는 다음 안전 조건을 모두 지킨다.

| 안전 조건 | 막는 실패 |
|---|---|
| topology 전환이 닫혀 있음 | 전환 Ack를 주던 Pod 삭제 |
| Contract 불일치가 아님 | 확인하지 못한 wire 지시를 기준으로 한 삭제 |
| 그룹마다 Ready serving Pod 하나 이상을 남김 | 그룹 Service 뒤의 그룹 data plane 전체 소실 |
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
