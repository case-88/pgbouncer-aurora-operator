# CRD 구조

**이 문서가 답하는 질문**: spec을 가르는 기준은 무엇이고, 새 필드는 어디로 가는가.

장르: 규범 · 수명: 갈래가 바뀔 때

**필드별 의미는 여기 없다.** `api/v1alpha1/types.go`의 주석이 정본이다. 이 문서가 그것을 표로 복사했더니 **존재하지 않는 필드가 표에 남아 있었다** — 오염 방지 2번("코드에 정본이 있는 것을 복사하지 않는다")을 이 문서가 위반했던 것이다. 이제 여기 있는 것은 **가르는 기준**과 **필드 하나로 표현되지 않는 규칙**뿐이다.

문서가 언급하는 CR 경로는 `internal/guard`의 문서 검사가 실제 json 태그와 대조한다 — 옮겨 간 필드도 여기서 걸린다 (E2).

무엇이 CR 필드이고 무엇이 operator 플래그인지는 [operator.md](operator.md)가 정한다 — **모든 CR에 같은 값이면 플래그, 클러스터마다 다르면 CR 필드.**

---

## 갈래와 그것이 답하는 질문

| 갈래 | 답하는 질문 |
|---|---|
| `operatorID` | **누가 이 CR을 맡는가** ([ADR 0010](../decisions/0010-ownership-is-declared-not-claimed.md)) |
| `secrets` | **무슨 자격으로 붙는가** |
| `discovery` | **클러스터를 어떻게 찾고 붙는가** |
| `pgbouncer` | **무엇을 배치하는가** |
| `services` | **client가 어디로 붙는가** ([ADR 0001](../decisions/0001-fixed-two-dataplanes.md)) |
| `topologyPolicy` | **Aurora가 변했을 때 어떻게 반응하는가** |
| `agent` | **누가 적용하는가** |

> 새 필드가 위 질문 중 **정확히 하나**에 답하지 않으면 갈래를 잘못 고른 것이다.

### 경계 판정

`discovery`와 `topologyPolicy`가 실제로 헷갈린다. 판정은 한 문장이다.

> **이 값이 없어도 operator가 Aurora에 붙을 수 있는가?**

붙을 수 있으면 `topologyPolicy`, 못 붙으면 `discovery`나 `secrets`다. `bluegreen`이 `discovery`에 있다가 옮겨 온 것이 이 판정이다 — 그것이 꺼져 있어도 접속은 되고 writer/reader 시나리오가 결국 따라간다. **연결의 조건이 아니라 반응의 방식이다.**

---

## `topologyPolicy`가 담는 것

| 층 | 무엇을 정하나 | 어디서 정하나 |
|---|---|---|
| 관측 해석 | 프로브 결과가 언제 목록을 바꾸는가 | [gates.md](gates.md) |
| 목록 산출 | writer를 reader 풀에 함께 넣는가 | [ADR 0009](../decisions/0009-reader-pool-is-never-empty.md) |
| 전환 감지·예산 | Blue/Green을 감지하는가, 얼마를 쓰는가 | [bluegreen.md](bluegreen.md) |
| 연결 처리 | 전환할 때 기존 연결을 끊는가 | [ADR 0013](../decisions/0013-host-change-is-two-axes.md) |

네 층이 한 갈래에 있는 이유는 **전부 "변화를 어떻게 해석하고 무엇을 할 것인가"** 이기 때문이다. 운영자가 이 operator를 튜닝할 때 보는 곳이 여기 하나여야 한다.

### 게이트 둘은 층이 다르다

health는 backend 목록에 넣고 빼는 것을, missing은 프로브 타겟으로 계속 둘지를 정한다. 게이트 셋은 모두 **`<조건>Threshold`(횟수) × `<조건>After`(지속)** 한 쌍이고 **둘을 AND로 묶는다** ([gates.md](gates.md)).

### 연결 정책은 축이 둘이다

| 옵션 | 어디 | 기본 | 무엇을 정하나 |
|---|---|---|---|
| `dropOldWriterConnections` | `topologyPolicy` | `false` | failover 때 붙들고 있는 client를 끊는가 |
| `bluegreen.dropBlueConnections` | `topologyPolicy.bluegreen` | **`true`** | 전환 때 blue를 붙들고 있는 client를 끊는가 |
| `bluegreen.suspendBlueWriteConnections` | `topologyPolicy.bluegreen` | **`true`** | 전환 동안 쓰기를 `PAUSE`로 멈추는가 |

**Blue/Green 쪽 둘은 비우면 켜진 값**이라 Go에서 포인터다. failover 쪽은 기본이 꺼짐이라 `bool`이다 — Aurora가 이미 연결을 끊었으므로 또 끊으면 그 사이 재연결한 client까지 끊는다.

**suspend는 Blue/Green 전용이다.** failover에는 멈출 쓰기가 남아 있지 않다. 그래서 failover는 네 메소드 중 둘만 쓴다 ([ADR 0013](../decisions/0013-host-change-is-two-axes.md)).

**`pool_mode`는 보지 않는다.** 조작을 가르는 것은 이 두 축뿐이고, control이 pgbouncer 설정을 해석하는 일은 없다.

### 전환 예산은 `bluegreen`의 두 타임아웃 하나뿐이다

`switchTimeout`·`switchResumeTimeout`이 플래그가 아니라 CR인 이유는 스위치 소요가 워크로드마다 다르고 Aurora 콘솔에서도 스위치마다 지정하기 때문이다.

**agent 쪽에 별도 예산을 두지 않는다.** `PAUSE`부터 `RESUME`까지의 상한도 이 둘에서 나온다 — 예산이 둘이면 어느 쪽이 먼저 터지는지가 설정에 좌우된다.

---

## 워크로드 표면은 전부가 아니다

`spec.pgbouncer`가 Deployment/Pod 표면을 넓게 노출하지만 **전부는 아니고, 노출한 것 중에도 거부하는 값이 있다.** 가르는 기준은 하나다.

> **operator가 그것을 소유하거나, 그 값이 이 operator의 보장을 깨는가.**

### 아예 노출하지 않는 것

| 필드 | 왜 |
|---|---|
| `restartPolicy` | Deployment는 `Always`뿐이다 |
| `hostNetwork` · `hostPID` · `hostIPC` · `shareProcessNamespace` | 사이드카 agent가 admin 소켓을 통해서만 PgBouncer를 만진다는 전제를 깬다 |
| `nodeName` | 스케줄러를 우회한다. `nodeSelector`·`affinity`로 표현한다 |
| `activeDeadlineSeconds` | data plane Pod가 시간이 지나 죽는 것은 이 operator의 모델이 아니다 |
| `automountServiceAccountToken` · `setHostnameAsFQDN` · `os` · `overhead` · `resourceClaims` · `schedulingGates` | 쓸 자리가 없다. **소비자가 생길 때 추가한다** |

`containers`·`initContainers`도 통째로는 노출하지 않는다. PgBouncer 컨테이너는 표준 필드만 열고(`command`·`env`·`resources`·probe 등), 추가 컨테이너는 `sidecars`·`extraInitContainers`로 받는다.

### 노출하지만 거부하는 값

| 거부 | 왜 |
|---|---|
| `strategy.type = Recreate` | **고정 data plane과 agent 수렴 보장을 깬다.** `RollingUpdate`만 받는다 |
| `replicas < 1` | 호스트 없는 풀은 모든 연결을 실패시킨다 |
| `terminationGracePeriodSeconds < 0` | |
| `deploymentMetadata.labels`·`podMetadata.labels`에 역할 label | **Service selector가 그것으로 client routing을 한다** ([I-2](invariants.md#i-2-client-routing과-database-routing을-나눈다)) |
| 예약 볼륨 이름 — `config` · `manager-secret` · `user-secret` · `socket` | operator가 만들고 마운트한다 |
| 예약 컨테이너 이름 — `pgbouncer` · `agent` · `agent-init` | 같음 |
| 예약 경로와 겹치는 `volumeMounts` — `/etc/pgbouncer` · secret 마운트 둘 · socket 디렉터리 | 겹치면 **agent가 쓰는 설정이 가려진다** |
| 정의되지 않은 볼륨을 참조하는 마운트 | Pod가 기동하지 못한다. 게시 전에 거부하는 편이 낫다 |
| `unix_socket_dir`가 operator 소유 경로와 겹침 | agent가 admin 소켓을 찾지 못한다 |
| `podDisruptionBudget`에 `minAvailable`·`maxUnavailable` 둘 다 또는 둘 다 아님 | 정확히 하나여야 한다 |
| Service `type = ExternalName` | **PgBouncer data plane이 아니다** |
| Service `protocol != TCP` | PgBouncer는 TCP다 |
| 타입과 안 맞는 Service 필드 — `nodePort`·`externalTrafficPolicy`·LB 필드·`healthCheckNodePort`·`sessionAffinityConfig` | Kubernetes가 나중에 거부하는 것을 먼저 거부한다 |

### 거부는 게시 전에 한다

**잘못된 값을 Deployment로 만들어 Kubernetes가 거부하게 두지 않는다.** 그러면 실패가 apply 시점에 흩어지고, 운영자는 CR이 왜 반영되지 않는지 Deployment 이벤트를 뒤져야 한다.

**역할별로 병합한 뒤 검증한다.** 공통이 멀쩡하고 override가 깨졌을 수도, 반대일 수도 있으므로 병합 결과를 본다.

### 거부의 층이 넷이고, 하나는 거부가 아니다

| 층 | 언제 | 무엇을 막나 | 실패 모양 |
|---|---|---|---|
| ① 스키마 pruning | 저장 전 | 스키마에 없는 필드 | **조용히 삭제된다** |
| ② validation 마커 | 저장 전 | 한 필드 안에서 판정되는 것 — `Minimum`·`Enum` | API 에러. 저장 안 됨 |
| ③ CEL `XValidation` | 저장 전 | **필드 사이 관계** — PDB 배타 등 | API 에러. 저장 안 됨 |
| ④ operator 검증 | 저장 **후** | **병합 뒤에만 아는 것** — 예약 이름·경로 겹침 | CR은 저장되고 반영만 안 된다 |

> **①은 거부가 아니다.** structural schema는 모르는 필드를 **조용히 지운다.** 사용자는 적용됐다고 믿고 저장된 CR에는 그 필드가 없다.

server-side field validation이 `kubectl apply`에서 에러를 내 주지만(k8s 1.25 기본 on), **API를 직접 부르는 클라이언트가 그것을 켜지 않으면 여전히 조용히 지워진다.** 그래서 *"노출하지 않는다"*는 방어가 아니라 **표면을 좁히는 것**이고, 실제 거부는 ②③④가 한다.

**`description`은 이 층 어디에도 관여하지 않는다.** CRD를 트림해도(아래) pruning과 validation은 바이트 단위로 동일하다 — 실측으로 확인했다.

**②③으로 올릴 수 있는 것을 ④에 두지 않는다.** ②③은 `kubectl apply`가 즉시 거부하므로 사용자가 실수를 바로 보고, ④는 CR이 멀쩡히 저장돼 **따로 알려 주지 않으면 모른다.**

---

## 필드 하나로 표현되지 않는 규칙

**`pgbouncer`의 워크로드 필드는 인라인이다.** 공개 CR이 Kubernetes의 평평한 Deployment 템플릿과 같아 보여야 하고, 역할 override는 **실제로 달라야 하는 것만** 노출한다 — 큰 Pod 스키마를 CRD에 두 번 넣지 않는다. 병합 순서는 **공통 → writer/reader**.

**`agent`의 `imagePullPolicy`·`resources`는 init과 sidecar 양쪽에 적용된다.** 둘은 구현 세부이지 별개 워크로드가 아니다.

---

## CRD는 server-side apply로 설치한다

워크로드 표면을 전부 노출하므로 생성된 CRD가 크다. **`kubectl apply -f`는 실패한다** — client-side apply가 `last-applied-configuration` annotation에 원본을 통째로 넣는데, 그 상한이 262144 bytes다.

```bash
kubectl apply --server-side -f config/crd/
```

Helm은 `crds/` 디렉터리를 create로 설치하므로 그대로 동작한다.

### 설명의 97%가 한 하위 트리에 있다

`spec.pgbouncer`는 Kubernetes Deployment/Pod 스키마를 그대로 펼친 것이고, **그 하위의 `description`이 전체 설명의 97%(475 KB / 492 KB)** 였다. 사용자는 같은 설명을 `kubectl explain deployment...`로 이미 볼 수 있으므로 **우리 CRD가 그것을 중복으로 나를 이유가 없다.**

`make generate`의 마지막 단계가 그 하위 트리의 설명만 지운다(`hack/trimcrd`).

| | 크기 |
|---|---|
| 트림 전 | 737 KB |
| **트림 후** | **272 KB** (63% 감소) |

**우리 필드 설명은 전부 남는다.** 그것이 필드 의미의 정본이고(이 문서 머리말) `kubectl explain`이 그것을 보여 주는 유일한 경로다. 전부 지우는 `crd:maxDescLen=0`을 쓰지 않는 이유다 — 240 KB까지 내려가지만 **정본을 사용자에게서 숨긴다.**

### 그래도 client-side 한계는 넘는다

272 KB로도 262144를 **10 KB 넘는다.** 설명을 다 지워도(240 KB) 여유가 21 KB뿐이고, **남은 250 KB는 순수 스키마**라 능력을 포기하지 않으면 줄지 않는다.

**그래서 한계 아래로 내려가는 것을 목표로 삼지 않는다.** 아슬아슬하게 통과시켜 놓으면 필드 하나 추가에 `kubectl apply -f`가 조용히 깨지고, **한때 되던 것이 안 되는 것이 처음부터 안 되는 것보다 나쁘다.** 설치 방식을 `--server-side`로 고정하고, 트림은 etcd·API server 부담과 가독성을 위해 한다. etcd 객체 상한(1.5MB)에는 여유가 있다.

---

## status

네 갈래로 나뉜다. **가르는 기준은 "판단에 쓰이는가"** 이고, 그것이 이름에서 읽혀야 한다 ([I-9](invariants.md#i-9-내구-상태의-의미는-하나다)).

| | 판단 입력 | 무엇이 들어가나 | 언제 쓰나 |
|---|---|---|---|
| `transition` | ✅ | 진행 중인 topology 전환의 커서 | 단계가 전진할 때만 |
| `upgrade` | ✅ | 진행 중인 agent 업그레이드의 커서 | 단계가 전진할 때만 |
| `collect` | ✅ | 다시 얻기 느려 기억해 두는 관측 — RDS 메타데이터, B/G 매핑 | 값이 바뀔 때만 |
| `report` | ❌ | 보고 — 현재 writer/readers, 게시된 hosts, 인스턴스 health, 담당 파드 | 값이 바뀔 때만 |
| `conditions` | ❌ | 표준 조건 배열 | 전이할 때만 |

**`report`는 control이 읽지 않는다.** 조립이 이것을 `Snapshot`에 넣지 않으므로 control은 볼 방법이 없다(E1). 이름이 그 사실을 미리 알려 준다(E3).

### 커서의 모양

```yaml
transition:
  scenario: writer      # 어느 전환인가
  phase: Switch
  step: Started         # Started | Done
  since: <시각>          # 이 단계에 들어온 시각. 만료 계산의 기준
  payload: {...}        # 재시작 후 같은 명령을 재생하는 데 필요한 것
```

전환이 없으면 `transition` 자체가 없다. `upgrade`도 같은 모양이며 **두 축은 서로를 막지 않는다** ([ADR 0011](../decisions/0011-agent-upgrade-is-a-separate-axis.md)).

### 시각은 전부 "마지막 변경 시각"이다

관측 시각을 저장하면 값이 매번 달라져 "바뀌지 않으면 쓰지 않는다"가 무력화되고 쓰기가 증폭된다. 판단에 필요한 관측 시각은 캐시에서 본다 ([state.md](state.md)).

---

## 미확정

- **어느 규칙을 ②③으로 올릴 것인가** — `strategy.type`(Enum) · `replicas`(Minimum) · PDB 배타(CEL) · `selfResumeAfter > switchResumeTimeout`(CEL)이 후보다. 올리면 저장 자체가 막히므로 ④의 알림 문제를 겪지 않는다. **`agent.md`의 교차 검증 항목이 이 항목의 일부다**
- **거부 condition의 `Type`·`Reason` 문자열** — ④를 어떻게 다루는지는 [ADR 0014](../decisions/0014-invalid-spec-is-a-fact.md)가 닫았다. 관측 부족과 구별되는 표시여야 하고, 정확한 값은 `conditions`를 쓰는 배치에서 정한다
- **`payload`의 필드** — 각 시나리오 배치에서 정한다. 지금 정하면 추측이다
- **`status`의 네 갈래가 아직 타입에 없다** — 지금은 `observedGeneration`과 `conditions`뿐이고, 각 갈래는 그것을 채우는 배치에서 더한다. 소비자 없는 필드를 미리 만들지 않는다
