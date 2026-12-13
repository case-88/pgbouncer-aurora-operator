# 실행·적용·렌더링
장르: 설계 · 수명: 적용 경계가 바뀔 때

## 목차

- [판단에서 실제 효과까지](#판단에서-실제-효과까지)
- [한 CR 버전에서 실행 입력을 한 번 만든다](#한-cr-버전에서-실행-입력을-한-번-만든다)
  - [`RenderInput`은 렌더에 필요한 불변 입력이다](#renderinput은-렌더에-필요한-불변-입력이다)
  - [`SpecFacts`는 판단에 필요한 설정만 남긴다](#specfacts는-판단에-필요한-설정만-남긴다)
- [잘못된 입력은 효과를 만들기 전에 거부한다](#잘못된-입력은-효과를-만들기-전에-거부한다)
  - [CRD는 저장 전 조건을 확인한다](#crd는-저장-전-조건을-확인한다)
  - [병합 검증은 소유권과 조합 오류를 확인한다](#병합-검증은-소유권과-조합-오류를-확인한다)
  - [CRD 기본값과 workload 정규화는 다르다](#crd-기본값과-workload-정규화는-다르다)
- [status 커밋이 외부 효과의 문을 연다](#status-커밋이-외부-효과의-문을-연다)
- [workload는 허가된 최종 상태만 렌더한다](#workload는-허가된-최종-상태만-렌더한다)
  - [Contract 불일치면 변경 효과를 멈춘다](#contract-불일치면-변경-효과를-멈춘다)
  - [사용자 소유와 operator 소유를 합친다](#사용자-소유와-operator-소유를-합친다)
  - [Service와 Deployment는 topology에 반응하지 않는다](#service와-deployment는-topology에-반응하지-않는다)
  - [자원 신원은 이름만으로 판단하지 않는다](#자원-신원은-이름만으로-판단하지-않는다)
- [그룹별 `Desired`는 게시 목표와 세대를 함께 보존한다](#그룹별-desired는-게시-목표와-세대를-함께-보존한다)
  - [generation은 그룹과 Contract에서 따로 흐른다](#generation은-그룹과-contract에서-따로-흐른다)
  - [`Started`는 재생하고 `Done`은 수렴을 확인한다](#started는-재생하고-done은-수렴을-확인한다)
  - [내용이 같으면 ConfigMap을 다시 쓰지 않는다](#내용이-같으면-configmap을-다시-쓰지-않는다)
  - [TLS 임시 변경도 최종 상태 게시다](#tls-임시-변경도-최종-상태-게시다)
- [Agent는 게시물을 결정적인 파일과 명령으로 바꾼다](#agent는-게시물을-결정적인-파일과-명령으로-바꾼다)
  - [Secret은 ConfigMap이 아니라 마운트 파일에서 읽는다](#secret은-configmap이-아니라-마운트-파일에서-읽는다)
  - [같은 입력은 같은 bytes를 만든다](#같은-입력은-같은-bytes를-만든다)
  - [파일 쓰기와 명령 적용은 서로 다른 멱등성이다](#파일-쓰기와-명령-적용은-서로-다른-멱등성이다)
  - [실패한 필수 적용은 같은 Desired를 다시 읽는다](#실패한-필수-적용은-같은-desired를-다시-읽는다)
- [status 뒤의 효과는 고정 순서로 실행한다](#status-뒤의-효과는-고정-순서로-실행한다)
- [부분 실패는 rollback하지 않고 실제 상태에서 수렴한다](#부분-실패는-rollback하지-않고-실제-상태에서-수렴한다)
- [Pod 회수는 이름과 UID를 함께 확인한다](#pod-회수는-이름과-uid를-함께-확인한다)
- [재시작은 내구 상태와 실제 객체에서 다시 시작한다](#재시작은-내구-상태와-실제-객체에서-다시-시작한다)

`Decision`은 control이 한 틱에 내린 최종 판단이다. 실행 계층은 그 결과를 다시 판단하지 않고 실제 효과로 옮긴다.

`Contract`는 Manager와 Agent가 공유하는 wire 형식 버전이고, Desired는 그룹마다 그 그룹의 Agent가 따라야 할 backend와 적용 방법을 담은 최종 목표다. `desiredGeneration`은 같은 그룹·Contract 안에서 Desired 내용 변경을 구분한다. Agent는 필수 적용을 끝낸 Desired 세대를 `appliedGeneration`으로 Ack에 기록한다. Contract·Desired·Ack의 wire 형식은 [agent-contract.md](agent-contract.md)가 정한다.

이 문서는 Decision을 CR status, Kubernetes workload, 그룹별 Desired, PgBouncer 설정과 명령으로 바꾸는 경로를 설명한다.

## 판단에서 실제 효과까지

실행 경로는 Manager의 `apply`와 Pod 안의 Agent라는 두 층으로 나뉜다. Manager는 Kubernetes에 내구 상태와 자원을 남기고, Agent는 자기 그룹의 게시물을 로컬 파일과 PgBouncer 명령으로 바꾼다.

두 층을 나누는 이유는 비밀과 소유권이 다르기 때문이다. Manager는 CR과 Kubernetes 자원을 볼 수 있지만 Pod에 마운트된 계정 Secret을 읽지 않는다. Agent는 Secret 파일과 PgBouncer 관리 소켓을 볼 수 있지만 writer·reader 주소나 적용 방식을 고르지 않는다.

`Snapshot`은 한 틱이 판단할 관측과 CR 사실을 복사한 불변 입력이고, `RenderInput`은 같은 CR 버전에서 만든 렌더 입력이다. `SpecFacts`는 그 렌더 입력 중 `control`이 판단에 쓸 사실만 추린 값이다.

`Ack`는 Agent가 `(Contract, appliedGeneration)`의 필수 적용을 끝냈다고 자기 Pod에 남기는 확인 값이다.

```text
PostgreSQL 관측 회차
  입력: endpoint · query · 관측 plan
  시간: operations.md의 관측 시간 계약
  실패: 완료된 실패 또는 결과 없음
        │
        ▼
Snapshot ──> control ──> Decision
                            │
                            ▼
CR별 runtime tick 하나
  입력: Decision + 같은 틱의 RenderInput
  시간: Decision.NextTick으로 다음 틱 예약
  저장: CR status
  실패: status 충돌이면 외부 효과 없이 다음 틱
        │
        ├──> Deployment · Service · PodDisruptionBudget(PDB)
        ├──> 허가된 Agent image
        └──> 그룹 ConfigMap의 data["desired.v<Contract>.json"]
                      │
                      ▼
                 Pod의 Agent
  입력: Desired + 마운트된 Secret 파일
  저장: pgbouncer.ini · userlist · 렌더 세대 마커 · Pod Ack
  실패: 필수 적용 실패면 Ack하지 않고 같은 (Contract, desiredGeneration)을 다시 적용
```

control·runtime·observe.Coordinator의 소유 경계와 plan 결정·적용의 구분은 [관측·제어·실행 경계](observation-control-execution.md)가 소유한다. 이 문서는 CR status 커밋이 성공한 Decision의 효과만 다룬다.

`--postgres-timeout`은 PostgreSQL 관측 회차의 시간 경계다. Kubernetes informer 읽기와 쓰기, status 커밋, workload 반영, ConfigMap 게시, Agent의 파일 쓰기와 PgBouncer 명령에는 걸리지 않는다. option과 시간은 [operations.md의 Tick과 관측](operations.md#tick과-관측)을 따른다.

## 한 CR 버전에서 실행 입력을 한 번 만든다

한 틱의 실행 입력은 같은 CR 사본에서 만든 `RenderInput`과 `SpecFacts` 한 쌍이다. 둘을 한 번만 만들면 `control`이 판단한 설정과 `apply`가 렌더한 자원이 서로 다른 CR 버전에서 나오는 일을 막을 수 있다.

```text
CR informer 사본
    │
    ├── 병합·검증 한 번 ──> RenderInput ──> workload와 Desired 렌더
    │
    └─────────────────────> SpecFacts ───> Snapshot ──> control

같은 CR UID · resourceVersion · 병합 결과가 한 틱 끝까지 이어진다
```

호출자인 `runtime`이 병합을 한 번 실행하고 두 결과를 필요한 계층에 나눈다. `control`은 Kubernetes 타입을 보지 않고, `apply`는 CR을 다시 읽거나 그룹별 설정을 다시 합치지 않는다.

### `RenderInput`은 렌더에 필요한 불변 입력이다

`RenderInput`은 Kubernetes 자원과 최종 PgBouncer 설정을 만드는 병합 완료 값이다. informer가 가진 포인터를 그대로 쓰면 다른 갱신과 한 틱의 입력이 섞일 수 있으므로, 틱 시작에 독립 사본을 만들고 그 뒤에는 바꾸지 않는다.

| 입력 | 쓰는 곳 | 의미 |
|---|---|---|
| CR 독립 사본 | workload 렌더 | Service, Secret 참조와 사용자 workload 설정 |
| 그룹별 `WorkloadSpec` | 그룹마다 workload 렌더 | 공통 값에 역할 override를 적용한 뒤 그룹 항목 override를 적용한 결과 |
| 그룹별 PgBouncer 설정 | 그룹 `Desired`와 Agent 렌더 | 공통 설정에 역할 override만 적용한 결과. 그룹 항목은 `config`를 받지 않는다 |
| `RuntimeSettings` | workload와 Agent 양쪽 | 두 층이 같은 포트·소켓·인증 파일 경로를 쓰게 하는 공통 값 |

공통값, 역할 override, 그룹 항목 override는 다음 순서로 한 번씩만 합친다. 그룹 항목 override는 `additionalReaders`(기본 reader 그룹 외에 더 만들 reader 그룹을 spec에 선언하는 map)의 항목마다 하나씩 있다.

```text
spec.pgbouncer 공통 workload·설정
                │
                ├─ 역할 override(writer·reader) ─ 설정(config)과 workload를 모두 덮는다
                ├─ 그룹 항목 override(additionalReaders) ─ workload만 덮고 config는 받지 않는다
                │
                ▼
         그룹별 병합 결과
          ├─ 검증 실패 ──> 거부 목록
          └─ 검증 성공 ──> 그룹 Deployment·Service·PDB·Desired
```

Map은 key 단위로 합친다. pointer 값은 적용되는 override가 있으면 바꾸고, `resources`처럼 한 덩어리인 값과 순서가 있는 목록은 그 override가 있으면 전체를 바꾼다. 같은 결과를 자원 렌더와 `control` 입력으로 나눌 뿐, 두 번째 병합은 하지 않는다.

### `SpecFacts`는 판단에 필요한 설정만 남긴다

`SpecFacts`는 `control`이 실제로 판단에 쓰는 CR 설정의 작은 사본이다. 판단과 무관한 Kubernetes 타입을 빼면 `control`이 rollout이나 Service 노출 방식을 다시 결정할 수 없다.

| 사실 | 판단에서 쓰는 뜻 |
|---|---|
| `Valid`와 정렬된 `Reject` 목록 | spec을 받아들일 수 있는가 |
| `DropOldWriterConnections` · `DropBlueConnections` · `SuspendBlueWrites` | 시나리오가 고를 수 있는 적용 축 |
| `BlueGreenEnabled` · `BackendPort` | topology 판단에 필요한 사용자 의도 |
| `UpgradePolicy` · `AgentImagePin` | Agent 교체 허가와 목표 |

Pod 사양, Service 타입, Secret 값은 `SpecFacts`에 넣지 않는다. 이 값들은 `apply`와 Agent가 사용할 렌더 입력이지 topology 판단의 근거가 아니다.

## 잘못된 입력은 효과를 만들기 전에 거부한다

입력 검증은 CR 저장 전에 알 수 있는 조건과 공통·역할 설정을 합친 뒤에만 알 수 있는 조건으로 나뉜다. 앞쪽 검증은 사용자가 잘못된 CR을 저장하지 못하게 하고, 뒤쪽 검증은 operator 소유 자원과 경로가 사용자 설정에 가려지는 일을 막는다.

### CRD는 저장 전 조건을 확인한다

CRD schema와 필드 관계 검증은 한 필드 또는 저장할 CR 전체만 보면 알 수 있는 조건을 맡는다. 오류를 API 서버에서 바로 돌려주면 실행 틱까지 잘못된 값이 들어오지 않는다.

```text
replicas >= 1
terminationGracePeriodSeconds >= 0
port 1..65535
strategy.type = RollingUpdate
unix_socket_mode 형식
PDB의 minAvailable · maxUnavailable 중 정확히 하나
selfResumeAfter > switchResumeTimeout
열거값과 문자열 형식
```

여기서 PDB는 자발적 Pod 퇴거 때 그룹별 가용 수를 지키는 `PodDisruptionBudget`이다. topology나 `Desired`의 내용을 판단하는 장치는 아니다.

### 병합 검증은 소유권과 조합 오류를 확인한다

병합 검증은 공통 값과 역할 값을 합친 실제 렌더 입력을 보고 판단하는 조건이다. 이 단계가 없으면 Kubernetes가 일부 자원을 거부한 뒤에야 오류가 드러나거나, 더 나쁘게는 operator 파일이 조용히 가려진다.

```text
operator 소유 label·annotation을 덮음
예약된 volume·container 이름을 사용함
operator 소유 mount 경로와 겹침
정의하지 않은 volume을 mount함
unix_socket_dir이 operator 경로와 겹침
공통 전용 PgBouncer key를 역할별로 다르게 적음
같은 username에 다른 password를 적음
Service type과 맞지 않는 field를 함께 적음
PDB unhealthyPodEvictionPolicy에 허용하지 않은 값을 적음
```

거부 결과는 한 오류 문자열이 아니라 CR 경로와 이유를 정렬한 목록이다. 사용자가 하나를 고친 뒤 다음 오류를 다시 만나는 대신, 한 번에 전체를 볼 수 있어야 한다.

```text
pgbouncer.reader.replicas
    must be at least 1

pgbouncer.writer.strategy.type
    Recreate is not allowed
```

`control`은 이 목록을 관측된 사실로 받는다. 거부된 틱은 `SpecAccepted=False`, `Workload=false`, 빈 `Publish`와 보고용 status를 만들며, Manager는 status와 Event만 남긴다. 사용자 입력 오류를 controller 재시도 오류로 바꾸거나 일부 자원을 먼저 고치지 않는다.

### CRD 기본값과 workload 정규화는 다르다

CRD 기본값은 CR 저장 때 schema marker가 채우는 사용자 표면이고, workload 정규화는 Kubernetes API가 Deployment·Pod·Volume에 채울 값을 렌더 결과에 미리 넣는 멱등 단계다. 둘을 같은 defaulting으로 부르면 사용자가 보는 spec과 서버가 돌려준 하위 객체의 차이를 구분할 수 없다.

| 단계 | 대상 | 이유 |
|---|---|---|
| CRD 기본값 | CR 필드 | `kubectl get` 결과와 실제 사용자 설정을 같게 유지 |
| workload 정규화 | Deployment·Pod·Volume 내부 | 서버 기본값 때문에 매 틱 patch가 생기는 일을 방지 |

정규화는 사용자 CR을 고쳐 쓰지 않는다. 같은 `RenderInput`에서 언제나 같은 workload 객체를 만드는 렌더 단계일 뿐이다.

## status 커밋이 외부 효과의 문을 연다

CR status 커밋은 “이 판단을 만들 때 읽은 CR이 아직 같은 객체와 버전인가”를 확인하는 조건부 쓰기다. 낡은 판단이 workload나 backend를 바꾸기 전에 API 서버가 마지막으로 유효성을 확인하는 문이다.

Manager는 커밋 전에 그룹 ConfigMap과 비교에 필요한 현재 객체를 읽어 실행 계획을 준비한다. 이 사전 확인은 읽기만 하며, 읽지 못하면 status와 외부 자원을 건드리지 않고 다음 틱으로 넘긴다.

```text
처음 읽은 UID와 다름
    -> 같은 이름으로 다시 만든 새 CR
    -> status를 쓰지 않음

처음 읽은 resourceVersion과 다름
    -> 같은 CR이 판단 뒤에 바뀜
    -> status를 쓰지 않음

둘 다 같음
    -> Decision.Status를 한 번 기록
```

`transition`은 여러 틱에 걸친 전환의 현재 위치와 게시 근거를 보존하는 status cursor다. `transition`, `collect`, `report`, `conditions`는 한 status 요청으로 함께 보낸다. cursor와 그 근거인 `collect`를 나누어 쓰면 한쪽만 남은 상태로 재시작할 수 있기 때문이다.

status 내용이 직전과 같아도 UID와 `resourceVersion` 조건은 확인한다. 이 확인은 새 상태 전이가 아니며 변경 시각을 갱신하지 않는다.

조건부 쓰기가 충돌하거나 CR이 사라지면 그 틱은 workload, `Desired`, Pod 회수와 worker 변경을 모두 건너뛴다. 새 CR을 읽어 옛 `Decision`을 억지로 실행하지 않고, 다음 틱에서 새 `Snapshot`과 `Decision`을 만든다.

pending Agent approval edge가 있으면 승인 envelope 또는 최종 거절 marker도 이 status 요청에 포함한다. `Decision.ApprovalEvent=ConsumeAfterStatus`여도 runtime은 commit 성공 응답 뒤에만 latch를 비운다. 충돌·오류면 같은 event를 유지하며, 승인 envelope의 target이 아직 비어 있는 동안에는 ConfigMap이나 Deployment를 바꾸지 않는다.

## workload는 허가된 최종 상태만 렌더한다

Workload 효과는 CR 하나에 고정된 writer·reader data plane과 그 보호 자원을 현재 `RenderInput`에 맞추는 일이다. topology가 바뀔 때 Pod 집합까지 흔들리지 않아야 PgBouncer가 backend 변경을 흡수할 수 있다.

`Decision.Workload=false`이면 이번 틱에 Deployment, Service와 PDB를 건드리지 않는다. 값이 참일 때만 같은 틱의 `RenderInput`으로 정규화한 객체를 만들고 현재 객체와 비교한다.

Agent 이미지는 일반 workload 허가와 별도 효과다. `Decision.AgentImage`에 항목이 있는 그룹만 이미지 변경을 허용하며, 맵에 없는 그룹은 현재 이미지를 보존한다. Contract clean cutover의 `Desired`와 승인된 image가 topology workload 변경과 섞이지 않게 하기 위해서다.

### Contract 불일치면 변경 효과를 멈춘다

Contract 불일치는 Manager의 현행 wire version과 serving Agent의 `Ack.contractVersion`이 정확히 같지 않은 상태다. 범위 교집합이나 직전 버전 호환은 없다. 일반 `Decision`은 topology를 전진시키지 않고 `Workload=false`, 빈 `Publish`, 빈 `Reclaim`을 내보낸다.

이미 승인된 clean cutover에 그룹별 고정 `Desired`가 있으면 `AgentCutoverOnly` gate가 새 Contract key 추가·옛 key 보존·안전한 key 정리와 Agent image patch만 허용한다. 관측, CR status, condition과 오류 보고는 계속하지만 새 topology 단계, 일반 workload 변경과 Pod 회수는 만들지 않는다.

apply는 Contract 버전을 다시 계산하거나 옛 payload를 변환하지 않는다. cutover Desired는 status 커밋 전에 현행 형식과 그룹별 `desiredGeneration=1`의 전체 byte로 이미 고정돼 있어야 한다. 현행 단일 버전과 승인 경계는 [Agent 계약](agent-contract.md)과 [Agent 교체 설계](agent-upgrade.md)가 정한다.

### 사용자 소유와 operator 소유를 합친다

Workload 렌더는 사용자가 고를 수 있는 배치·자원 정책을 보존하면서, data plane 신원과 설정 전달 경로는 operator가 고정하는 병합이다. 소유권을 나누지 않으면 Service가 엉뚱한 Pod를 고르거나 Agent가 다른 파일을 읽을 수 있다.

표의 두 열은 같은 행끼리 대응하는 목록이 아니다. 왼쪽은 사용자가 정할 수 있는 workload 표면, 오른쪽은 operator가 일관성을 위해 고정하는 표면을 각각 나열한다.

| 사용자 소유 | operator 소유 |
|---|---|
| 공통·그룹별 replicas | CR·그룹·관리 대상 label과 그룹 Service selector |
| Deployment·Pod metadata | 그룹 자원 이름과 그룹 Service·대표 Service(`<cr>-reader`) 이름, target port |
| 배치 조건과 resources | PgBouncer·Agent container 이름 |
| probe | config·Secret·socket volume과 mount 경로 |
| 추가 init container·sidecar·volume | Agent 환경 변수와 적용 경로 |
| Service metadata와 노출 방식 | ownerReference |
| PDB 정책 | 그룹별 `Desired` ConfigMap 위치 |

operator 소유 값을 사용자가 덮으면 렌더가 조용히 이기지 않고 병합 검증에서 거부한다. 사용자가 적은 값과 실제 동작이 달라지는 상태를 만들지 않기 위해서다.

### Service와 Deployment는 topology에 반응하지 않는다

Service는 애플리케이션이 연결하는 고정 주소이고, Deployment는 PgBouncer와 Agent Pod의 최종 사양이다. PgBouncer 그룹 하나가 그 둘을 한 벌씩 가지며 이름은 그룹마다 `<cr>-<g.String()>` 하나로 정해진다. 그룹 Service와 별개로, 편입한 reader 그룹들의 Pod를 함께 고르는 대표 Service 하나가 더 있고 이름은 `<cr>-reader`다. 편입은 그 그룹의 Pod를 대표 Service가 함께 고르게 하는 것이다. Aurora writer 이름과 그룹별 reader 목록은 이 둘의 selector, label, Pod template에 들어가지 않는다.

label이 쓰이는 자리는 다섯이고, 각 자리의 label 집합은 고정이다. Pod template만 사용자가 spec을 고칠 때 따라 바뀌는데, traffic 게이트(연결할 수 있는 host가 없는 그룹을 Service 라우팅에서 빼는 Pod label)가 쓰는 `LabelTraffic` 값은 그때도 `"true"` 그대로다.

```text
ReplicaSet selector(불변)   LabelName + LabelCR + LabelGroup
Pod template labels        위 셋 + LabelRole + LabelManagedBy
                           + LabelReaderService(편입 그룹만 "true")
                           + LabelTraffic(항상 "true")
그룹 Service selector       LabelName + LabelCR + LabelGroup + LabelTraffic="true"
대표 Service <cr>-reader    LabelName + LabelCR + LabelRole="reader"
                           + LabelReaderService="true" + LabelTraffic="true"
객체 metadata labels        LabelName + LabelCR + LabelGroup + LabelManagedBy
```

`LabelName`·`LabelManagedBy`는 `app.kubernetes.io` 계열 key이고 나머지 다섯은 `pgbouncer-aurora.io/` 접두사를 쓴다. ReplicaSet selector는 만든 뒤 바꿀 수 없으므로 `LabelName`·`LabelCR`·`LabelGroup` 셋만 넣는다. `LabelRole`은 Pod template에만 두고, `LabelReaderService`는 대표 Service에 편입한 그룹의 Pod에만 붙이며, `LabelTraffic`은 ReplicaSet selector에 넣지 않는다. 대표 Service와 그룹 Service의 selector 모두 `LabelTraffic="true"`를 요구하므로 게이트를 끈 그룹은 자기 전용 Service에서도 엔드포인트가 0이 된다(D-94).

traffic 게이트는 Pod template을 건드리지 않는다. template의 값을 바꾸면 새 ReplicaSet이 생겨 그 그룹의 Pod가 전부 교체되고, 회복할 때도 교체되므로 게이트가 오르내리면 롤아웃이 반복되기 때문이다. 그래서 `LabelTraffic`은 Pod template의 값을 **항상 `"true"`로 고정**하고, 게이트를 뒤집을 때는 **살아 있는 Pod만 patch**한다(D-92). Pod label 하나를 뒤집는 일은 Pod 재시작이나 Deployment revision 변경으로 번지지 않는다. 다만 살아 있는 Pod에 직접 붙인 label을 ReplicaSet이 되돌리지 않는다는 공식 문서 문장은 없으므로, 그 되돌림 여부는 live 하네스에서 실측할 항목이다.

```text
그룹 Service selector ──> 그룹의 PgBouncer Pod
그룹 Desired ──────────> PgBouncer가 연결할 Aurora backend
```

Backend host가 Pod template에 들어가면 failover마다 Deployment revision이 바뀌고 그 그룹의 PgBouncer Pod가 재시작한다. topology 변경은 그룹 ConfigMap과 Agent 명령으로만 전달한다.

`strategy.type=Recreate`는 그 그룹의 Pod를 먼저 종료해 writer data plane을 통째로 없앨 수 있으므로 거부한다. 그룹별 PDB는 설정했을 때만 만들고, 퇴거 가용성만 제한한다.

### 자원 신원은 이름만으로 판단하지 않는다

관리 자원은 CR을 가리키는 ownerReference를 가져야 한다. 같은 이름의 CR을 지웠다가 다시 만들 수 있으므로, 이름만 보고 옛 Deployment·Service·ConfigMap을 삭제하면 새 CR의 자원을 지울 수 있다.

그룹 집합은 spec만으로 정하므로 지우는 근거도 하나뿐이다. **spec에서 사라진 그룹의 자원만** 지우고(Service·PDB·Deployment·ConfigMap), 관측 결과로는 아무것도 지우지 않는다(D-91). 그룹의 멤버가 전부 사라지거나 게시 목록이 비어도 그 그룹이 spec에 남아 있으면 자원은 그대로 두고 traffic만 끊는다. 관측이 잠깐 흔들리는 tick에 Deployment가 사라져 살아 있는 연결이 끊기는 일을 만들지 않기 위해서다.

CR 삭제 때의 일반 정리는 Kubernetes garbage collector가 ownerReference를 따라 수행한다. 별도 정리가 필요하면 소유 UID를 확인해야 하며, 이름만으로 직접 삭제하지 않는다. 그룹 삭제도 같은 확인을 먼저 한다 — `ownerReferences`에 이 CR의 UID가 없으면 지우지 않고 오류로 남긴다. Pod 회수는 뒤의 UID 조건을 따르는 별도 효과다.

## 그룹별 `Desired`는 게시 목표와 세대를 함께 보존한다

`Desired`는 그룹 ConfigMap의 Contract별 `data["desired.vN.json"]` key에 들어가는 Agent 적용 목표다. 평상시에는 현행 key 하나만 사용한다. `Decision.Publish[g]`의 `Publication` 하나가 그룹 하나의 현행 `Desired` 후보가 되며, 맵에 없는 그룹의 ConfigMap은 건드리지 않는다.

`control`은 Kubernetes 타입과 PgBouncer 파일을 모르므로 `Desired`를 직접 만들지 않는다. `apply`가 `Publication`과 같은 틱의 `RenderInput`을 결합하고 `contractVersion`으로 게시 key를 계산한다.

```text
병합된 그룹별 PgBouncer 설정
    + RuntimeSettings
    + Publication.Hosts
    + Publication.Port
    + Publication.Mode
    + Publication.SkipReloadAfter
    + Publication.ServerTLSMode
    -> 그룹별 Desired 후보
```

| 게시 필드 | 의미 |
|---|---|
| `contractVersion` | Agent가 해석할 wire dialect |
| `desiredGeneration` | 이 그룹 ConfigMap에서 흐르는 적용 세대 |
| `role` | writer 또는 reader |
| `backendHosts` · `backendPort` | PgBouncer가 연결할 backend |
| `applyMode` | Agent가 수행할 적용 절차 |
| `settings` · `databases` · `users` | 최종 설정 렌더 입력 |

`backendHosts` 순서는 `control`이 결정한 그대로 둔다. `apply`와 Agent가 다시 정렬하면 같은 사실의 순서 소유자가 둘이 되고, 슬라이스 비교에서 불필요한 새 세대가 생길 수 있다.

### generation은 그룹과 Contract에서 따로 흐른다

그룹과 Contract마다 `desiredGeneration`이 독립적으로 흐른다. 같은 Contract에서는 내용이 바뀔 때 증가하며 writer 그룹의 게시가 reader 그룹의 세대를 올리지 않는다 — 같은 reader 역할 안에서도 그룹마다 세대가 따로 흐른다. 한 그룹의 부분 실패가 다른 그룹의 실제 게시를 되돌리지 않는다.

전환의 `Started` status에는 그룹별 `Receipt`가 들어간다. `Receipt`는 Contract, 게시할 세대, host 순서, port, mode와 TLS override를 보존해 status 커밋 뒤 Manager가 죽어도 같은 `Desired` 후보를 다시 만들게 한다.

`control`은 관측한 그룹의 현행 Contract 세대를 기준으로 다음 번호를 제안한다. `apply`는 번호를 다시 매기지 않고, 실제 ConfigMap의 같은 Contract key를 읽어 후보와 비교한 뒤 쓰기 여부만 정한다.

Contract가 바뀌는 clean cutover는 이전 key의 desiredGeneration을 읽거나 증가시키지 않고 새 key에서 그룹별 `desiredGeneration=1`로 시작한다. 따라서 게시 후보의 신원은 `(contractVersion, desiredGeneration)`으로 비교하고, Pod 적용 완료는 같은 값을 Ack의 `(contractVersion, appliedGeneration)`으로 확인한다.

번호는 매 tick 관측에서 다시 계산한다. `Receipt`가 보존하는 것은 게시할 내용(host 순서·port·mode·TLS override)이고, 번호는 그 tick에 관측한 현행 세대에서 나온다. 관측이 늦어 `Receipt`의 세대가 실제 key의 세대보다 낮거나 같아졌으면 내용은 그대로 두고 번호만 다시 매겨 status에 다시 커밋한다. 번호를 커서에 고정한 채 재생하면 실제 key가 앞서 있는 동안 게시가 영구히 거부된다.

`control`이 내용 변경을 판정하는 재료는 관측이 싣는다. 관측은 그룹마다 두 값을 함께 싣는다 — 실제 ConfigMap의 현행 key에서 backend 주소와 port를 걷어낸 나머지와, 같은 tick의 공개 입력으로 그 나머지를 다시 만든 값이다. 둘이 다르면 topology가 그대로여도 설정 내용이 바뀐 것이므로 `control`은 그룹의 다음 게시 번호를 제안한다. 이 재료가 있어야 `control`이 설정 병합이나 파일 렌더를 직접 하지 않고도 번호를 정할 수 있다.

### `Started`는 재생하고 `Done`은 수렴을 확인한다

`StepStarted`는 그룹별 Receipt를 status에 커밋했지만 그 `(Contract, desiredGeneration)`의 외부 적용은 아직 확인하지 않은 위치다. `StepDone`은 Pod Ack의 appliedGeneration이 그 목표에 수렴했음을 확인한 뒤 커밋하는 위치다. 이때 Receipt의 `convergedGeneration`에는 확인한 desiredGeneration을 남기며 Contract는 같은 Receipt의 contractVersion을 따른다.

두 위치를 나누는 이유는 ConfigMap 쓰기 성공과 Agent 적용 완료가 다른 사건이기 때문이다. API 요청이 성공했어도 Pod가 아직 자기 Contract key를 읽지 못했거나 필수 적용이 실패했을 수 있으므로, 쓰기 응답만으로 `Done`에 갈 수 없다.

```text
StepStarted + Receipt 커밋
    -> 같은 Receipt로 Contract key 게시 또는 게시 여부 확인
    -> Pod Ack의 (Contract, appliedGeneration)이 Receipt의 목표에 수렴할 때까지 다음 틱에서 확인
    -> StepDone + Receipt.convergedGeneration=desiredGeneration 커밋
```

Manager가 `StepStarted` 뒤에 재시작하면 최신 관측으로 payload를 다시 고르지 않고 같은 `Receipt`를 재생한다. `StepDone`이거나 끝난 전환이면 준비 게시를 되풀이하지 않는다.

### 내용이 같으면 ConfigMap을 다시 쓰지 않는다

게시 멱등성은 같은 Contract key 안에서 `desiredGeneration`을 제외한 내용 전체를 비교하는 규칙이다. 번호까지 비교하면 후보 번호가 늘 다르므로 매 틱 ConfigMap을 다시 쓰고 Agent가 계속 적용하게 된다.

```text
비교하는 내용
  ContractVersion · Role
  BackendHosts와 그 순서 · BackendPort
  ApplyMode · SkipReloadAfterGeneration
  TLS override가 반영된 Settings
  Databases · Users
```

내용이 같으면 해당 key의 기존 bytes, generation, key별 게시 시각과 SHA metadata를 유지한다. Agent 파일과 PgBouncer 명령도 새로 시작되지 않는다.

내용이 다르면 후보 generation과 함께 해당 Contract key의 `Desired` 전체를 한 번에 쓰되 다른 Contract key는 보존한다. host가 같아도 mode, TLS, database 또는 user 설정이 다르면 새 게시다. 게시 요청이 timeout으로 끝나 결과를 모를 때 멈출 효과와 그 뒤에도 실행할 순서는 [status 뒤의 효과는 고정 순서로 실행한다](#status-뒤의-효과는-고정-순서로-실행한다)와 [부분 실패는 rollback하지 않고 실제 상태에서 수렴한다](#부분-실패는-rollback하지-않고-실제-상태에서-수렴한다)가 정한다.

Contract clean cutover에서는 옛 key의 `Desired`를 현행 구조로 해석하지 않는다. ConfigMap의 owner UID와 `resourceVersion`을 확인하고 새 Contract key에 승인 기록의 고정 bytes를 추가한다. 옛 key를 읽어 변환하거나 같은 key에 일부를 섞는 호환 경로는 만들지 않는다. 옛 Contract Pod가 없어졌다는 수렴 근거가 확인된 뒤에만 그 key를 data map에서 제거한다.

`resume`은 렌더 파일이 같아도 `ApplyMode`가 다른 별도 게시다. 새 generation을 받은 Agent는 파일 쓰기 여부와 별개로 `RESUME`을 수행한다.

### TLS 임시 변경도 최종 상태 게시다

Blue/Green 전환에서 IP를 backend로 쓰는 동안에는 hostname 검증을 요구하는 `verify-full`을 그대로 사용할 수 없다. `Publication.ServerTLSMode`가 있으면 `settings["server_tls_sslmode"]`를 그 값으로 덮어 같은 `Desired`에 싣는다.

전환이 끝나면 override가 비고 그 시점의 사용자 설정을 다시 렌더한다. 전환 전 설정을 별도로 기억하거나 복구 명령을 만들지 않는다. host 변경과 TLS 복원 모두 현재 최종 상태를 게시하는 같은 경로를 탄다.

## Agent는 게시물을 결정적인 파일과 명령으로 바꾼다

이 절은 게시된 `Desired`와 Pod에 마운트된 Secret을 Agent가 파일과 PgBouncer 명령으로 바꾸는 경계를 다룬다. Manager가 Secret 평문을 ConfigMap으로 옮기지 않고 파일 쓰기와 명령 실행의 서로 다른 멱등성 축을 보존하려면 이 경계가 필요하다.

자기 그룹의 ConfigMap이나 Agent 자신의 Contract key가 아직 없으면 적용할 것이 없는 첫 기동 상태다. 자기 key가 있는데 JSON을 해석할 수 없으면 게시 오류이므로 조용히 “아직 없음”으로 바꾸지 않는다.


### Secret은 ConfigMap이 아니라 마운트 파일에서 읽는다

PgBouncer 관리 계정과 사용자 계정은 Pod에 마운트된 Secret 파일에 있다. Manager가 Secret을 읽어 `Desired`에 넣으면 비밀을 일반 ConfigMap으로 옮기게 되므로, Agent가 apply할 때마다 파일을 읽는다.

```text
manager Secret 파일
  admin_username · admin_password · stats_username · stats_password

user Secret 파일
  userlist.txt
  없으면 빈 사용자 목록
```

user Secret이 없어도 manager 계정은 렌더한다. 사용자와 manager가 같은 username과 같은 password를 쓰면 중복을 제거하고, password가 다르면 어느 쪽을 조용히 고르지 않고 그 generation 적용을 실패시킨다.

### 같은 입력은 같은 bytes를 만든다

결정적 렌더는 같은 `Desired`와 Secret 파일에서 언제나 같은 `pgbouncer.ini`와 `userlist` bytes를 만드는 규칙이다. bytes가 흔들리면 내용이 바뀌지 않았는데도 파일 쓰기와 `RELOAD`가 반복된다.

Map에서 온 설정 key와 user는 정렬한다. `backendHosts`만은 `control`이 준 순서를 그대로 둔다. init container와 sidecar는 같은 렌더 함수를 사용해 부팅 직후 불필요한 차이를 만들지 않는다.

renderer는 operator 고정값을 새로 선택하지 않는다. [configuration.md의 operator 고정값 표](configuration.md#operator가-고정하는-pgbouncer-설정)에서 검증한 `load_balance_hosts`, `server_round_robin`, `auth_file`과 backend host·port를 그대로 최종 설정에 넣는다. 이 문서는 그 값의 정의를 복제하지 않고 결정적인 byte 생성만 소유한다.

`auth_type`은 사용자가 적은 값이 기본값보다 우선한다. `admin_users`와 `stats_users`에는 manager 계정을 사용자 목록 뒤에 추가하고 중복을 제거한다. operator 고정 값은 렌더에서 몰래 덮지 않고 앞선 병합 검증에서 거부한다.

### 파일 쓰기와 명령 적용은 서로 다른 멱등성이다

파일 멱등성은 렌더 bytes와 mode가 같으면 파일을 다시 쓰지 않는 규칙이다. 바뀌었으면 같은 디렉터리에 temp 파일을 만들고 mode를 `0644`로 맞춘 뒤 rename해, PgBouncer가 반쯤 쓴 파일을 읽지 못하게 한다.

명령 멱등성은 같은 Pod가 이미 Ack한 `(Contract, appliedGeneration)`을 다시 받으면 명령을 반복하지 않는 규칙이다. 파일을 쓰지 않았다는 이유만으로 명령까지 건너뛰지 않는다. 같은 Contract의 새 resume desiredGeneration은 파일이 그대로여도 `RESUME`을 보내야 하기 때문이다.

init container가 남기는 렌더 marker는 파일이 어느 `(Contract, desiredGeneration)`으로 만들어졌는지만 뜻한다. sidecar는 이 값으로 불필요한 부팅 `RELOAD`를 건너뛸 수 있지만, 필수 적용 완료를 뜻하는 Ack로 사용하지 않는다.

### 실패한 필수 적용은 같은 Desired를 다시 읽는다

한 `(Contract, desiredGeneration)`의 필수 적용은 설정 파일 쓰기와 `RELOAD`, 또는 resume 세대의 `RESUME`이다. 필수 적용이 실패하면 Agent는 Ack하지 않고 자기 Contract key에 게시된 같은 Desired를 다음 사이클에 다시 적용한다. 별도 retry generation이나 메모리 상태를 만들지 않는다.

`PAUSE`와 `KILL_CLIENT` 같은 최선 적용의 실패는 Pod 표시 상태에 남기되 `(Contract, appliedGeneration)` 수렴을 막지 않는다. Ack는 필수 적용 성공과 최선 적용 시도를 뜻하며, 실제 PgBouncer 표시 상태와 섞지 않는다.

새 Pod도 자기 Contract key의 현재 게시를 최종 상태로 읽는다. suspend generation으로 부팅하면 파일을 만들고 `PAUSE`를 시도한 뒤 Ack한다. resume generation으로 부팅하면 풀어야 할 기존 정지 상태가 없으므로 Ack한다.

Agent의 로컬 안전 시간과 PgBouncer 명령 경계는 [Agent 계약](agent-contract.md)의 값이다.

## status 뒤의 효과는 고정 순서로 실행한다

커밋 뒤 효과 순서는 부분 실패가 생겨도 다음 틱이 무엇을 확인하고 어디서 다시 시작할지 정하는 계약이다. 같은 효과 집합을 매번 같은 순서로 실행해야 성공한 앞부분을 유지하고 남은 뒷부분만 수렴시킬 수 있다.

아래 목록은 `apply`가 맡는 사전 확인과 status 커밋, 커밋 뒤 효과의 실행 순서를 정한다. `Snapshot` 조립과 판단까지 포함한 틱 전체 순서는 [observation-control-execution.md](observation-control-execution.md)가 정한다.

`ObservationPlan`은 `control`이 정한 관측 worker 구성이고, `RefreshRDS`는 중앙 RDS worker의 회차를 앞당기는 비동기 요청이다. 두 값의 의미와 소유 경계는 [관측·제어·실행 경계](observation-control-execution.md)를 참조하고, 여기서는 status 커밋 뒤 전달 순서만 정한다.

```text
0. 그룹 ConfigMap과 비교 대상 사전 확인                실패 -> status 쓰지 않음
1. CR status 조건부 커밋                                실패 -> 외부 효과 없음
2. ConsumeAfterStatus이면 runtime approval latch 소비
3. writer workload -> reader workload                   허가된 경우
4. AgentCutoverOnly이면 허가된 그룹의 새 Contract key 추가  desiredGeneration=1, 옛 key 보존
5. 허가된 그룹의 Agent image patch
6. writer 그룹 Desired -> 키 정렬한 reader 그룹 Desired    일반 현행 Contract Publish
7. cutover 수렴 그룹의 옛 Contract key 정리             옛 Pod 0일 때만
8. Decision.Reclaim의 Pod를 UID 확인 뒤 회수             대상이 있는 경우
9. ObservationPlan을 Coordinator에 전달
10. RefreshRDS가 있으면 After를 중앙 RDS worker에 전달
11. NextTick으로 다음 틱 예약
```

일반 그룹 순서는 writer 그룹 다음 키 정렬한 reader 그룹으로 고정하지만, Contract clean cutover의 그룹 순서는 [Agent 교체 설계](agent-upgrade.md)에 따라 reader 그룹 다음 writer 그룹이다. 새 key 추가와 image patch는 순서가 있지만 옛 key를 유지하므로 중간 실패에도 옛 Pod가 부팅할 수 있다. 자원과 ConfigMap을 하나의 원자적 Kubernetes transaction으로 묶을 수 없으므로 각 경로의 복구 가능한 순서를 고정한다.


옛 key 정리와 승인 삭제는 같은 추측으로 묶지 않는다. 한 tick이 수렴을 관측해 옛 key 제거를 실행하더라도 `agentRollout`은 그대로 두고, 승인 기록을 지우는 시점과 그 status commit에서의 Receipt 재결속은 [Agent 교체 설계](agent-upgrade.md)의 topology Receipt 재결속이 정한다.

상태가 기록되기 전에는 ObservationPlan을 적용하지 않는다. 커밋하지 못한 계획으로 worker를 움직이면 다음 틱이 자신이 시작한 적 없는 관측을 보게 된다. plan 결정과 적용의 소유 경계는 [관측·제어·실행 경계](observation-control-execution.md)를 따른다.

status 커밋 뒤 workload, Agent image, `Desired` 또는 Pod 회수가 실패하거나 결과를 알 수 없어도 고정 tail인 `ObservationPlan`, `RefreshRDS`, `NextTick`은 실행한다. 관측과 다음 틱을 멈추면 실패한 mutation을 다시 판단하고 복구할 근거가 사라지기 때문이다.

## 부분 실패는 rollback하지 않고 실제 상태에서 수렴한다

부분 실패는 status 커밋 뒤 여러 Kubernetes 요청 중 앞 요청만 성공한 상태다. 이미 성공한 효과를 되돌리면 rollback 자체가 실패하거나 다음 틱과 다른 controller가 본 상태를 다시 흔들 수 있으므로, 성공한 앞부분을 유지한다.

| 처음 실패한 곳 | 이미 남은 것 | 그 틱에 멈추는 효과 | 다음 틱 |
|---|---|---|---|
| 병합 뒤 사용자 설정 거부 | 없음 | 모든 자원 변경과 게시 | 거부 목록을 status·Event로 보고 |
| 게시 사전 확인 | 읽은 현재 ConfigMap | status와 외부 변경 | 같은 틱 재판단 없이 새 입력 조립 |
| status 조건부 쓰기 | 없음 또는 동시 갱신된 status | workload·Desired·worker 변경 | 실제 CR을 다시 읽음 |
| cutover key 추가 뒤 image patch 실패 | 옛 key와 새 key | 다음 그룹과 옛 key 정리. 고정 tail은 계속 | 옛 Pod는 옛 key로 serving, 같은 목표 image patch 재시도 |
| writer workload 뒤 reader workload | writer 변경 | 남은 workload·Agent image·Desired·Pod 회수. 고정 tail은 계속 | writer 실제 상태를 유지하고 reader부터 다시 비교 |
| writer Desired 뒤 reader Desired | writer 게시 | 남은 reader Desired·Pod 회수. 고정 tail은 계속 | writer를 되돌리지 않고 reader 실제 상태를 다시 비교 |
| status 커밋 뒤 Kubernetes mutation timeout | 서버에 반영됐을 수도 있는 요청 | 남은 workload·Agent image·Desired·Pod 회수. 관측·RefreshRDS·NextTick tail은 계속 | 객체를 읽어 성공 여부 확인 |

다음 틱은 지난 틱의 로컬 성공 목록을 믿지 않는다. CR status, workload, 그룹 ConfigMap과 Pod Ack를 다시 읽어 새 `Snapshot`과 `Decision`을 만들며, 멱등 비교가 이미 맞는 앞부분을 건너뛴다.

## Pod 회수는 이름과 UID를 함께 확인한다

Pod 회수는 현행 Contract key의 최신 `(Contract, desiredGeneration)`을 Ack하지 않은 serving Pod를 새 Pod로 바꿔 필수 적용 실패에서 빠져나오는 파괴적 효과다. 단순히 Ack가 늦다는 이유만으로 삭제하면 그 그룹의 마지막 Ready Pod까지 잃을 수 있으므로 여러 조건을 함께 확인한다.

```text
삭제 중이 아님
자기 그룹의 현재 (Contract, desiredGeneration)을 appliedGeneration으로 Ack하지 않음
Pod 생성 시각과 현재 Contract key의 Desired 게시 시각 중 늦은 시각부터
podReclaimTimeout이 지남
그 그룹에 Ready Pod가 하나 이상 남음
실제 Pod UID가 Decision.Reclaim에 기록한 UID와 같음
```

현재 Contract key의 게시 시각을 모르면 회수 시계를 시작할 수 없으므로 그 그룹 회수를 건너뛴다. 파괴적 동작의 시간 근거를 추측하지 않는다.

`PAUSE`나 `KILL_CLIENT` 같은 최선 적용이 실패했다는 표시만으로 Pod를 회수하지 않는다. 그 tuple의 필수 적용이 끝나 Ack할 수 있다면 회수 대상이 아니다.

`podReclaimTimeout` 회수는 살아 있는 leader Manager가 다음 틱을 실행해야만 일어난다. operator가 멈춘 동안에는 시계가 지나도 Kubernetes가 스스로 Pod를 회수하지 않는다.

따라서 Pod 회수는 operator 부재 중 `PAUSE`를 푸는 안전장치가 아니다. 그 경계는 Agent의 `selfResumeAfter`가 맡는다.

## 재시작은 내구 상태와 실제 객체에서 다시 시작한다

재시작 복구는 메모리에 준비해 둔 명령을 재생하는 일이 아니라 Kubernetes에 남은 내구 상태와 실제 효과를 다시 읽어 수렴하는 일이다. 그래야 API timeout과 프로세스 종료 사이에 요청이 반영됐는지를 추측하지 않는다.

| 프로세스와 함께 사라지는 값 | Kubernetes에 남는 값 |
|---|---|
| `RenderInput` · `Snapshot` · `Decision` | CR status의 `transition` · `collect` |
| 게시 준비값 | 실제 그룹 ConfigMap의 Contract별 Desired key와 desiredGeneration |
| 관측 cache | 성공한 Deployment·Service·PDB |
| worker 연결·연속 횟수·timer | Pod `(Contract, appliedGeneration)` Ack와 객체 UID·resourceVersion |

활성 전환의 Receipt는 status 커밋 뒤 죽은 Manager가 같은 host 순서, Contract, desiredGeneration, mode와 TLS override를 다시 만들게 한다. 실제 Contract key가 이미 그 내용을 가지면 쓰기를 건너뛰고, 없거나 다르면 같은 후보를 게시한다.

Manager는 메모리의 준비 명령이나 지난 틱의 Decision을 그대로 실행하지 않는다. 끝난 전환의 게시를 재생하지도 않는다. 현재 CR, 실제 자원, 그룹 ConfigMap key와 Pod `(Contract, appliedGeneration)` Ack를 읽어 새 입력을 만들고, 활성 Receipt만 새 판단의 복구 근거로 사용한다.

Agent도 메모리 retry 상태를 복원하지 않는다. 자기 Contract key의 현재 Desired, 로컬 `(Contract, desiredGeneration)` 렌더 marker와 Pod `(Contract, appliedGeneration)` Ack를 비교해 필수 적용이 끝나지 않은 같은 Desired를 다시 수행한다.
