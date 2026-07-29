# CRD 필드

**이 문서가 답하는 질문**: 각 spec/status 필드는 무엇을 뜻하는가.

장르: 규범 · 수명: 필드 추가 시 · 분량 상한 200줄

타입 정의와 validation 마커는 Go 코드가 정본이다. 이 문서는 **의미와 왜 그것이 CR에 있는지**만 갖는다.

무엇이 CR 필드이고 무엇이 operator 플래그인지는 [operator.md](operator.md)가 정한다 — **모든 CR에 같은 값이면 플래그, 클러스터마다 다르면 CR 필드.**

---

## spec

### operatorID

이 CR을 맡을 operator를 선언한다. operator의 `--operator-id`와 일치할 때만 관리된다. 비워 두면 `--operator-id` 없이 뜬 operator가 맡는다 — 빈 값도 값이다 ([ADR 0010](../decisions/0010-ownership-is-declared-not-claimed.md)).

### secrets

| 필드 | 의미 |
|---|---|
| `manager` | 기계 계정 — discovery/monitor의 DB 로그인, PgBouncer admin/stats 계정 |
| `user` | PgBouncer userlist |

### discovery

Aurora 클러스터를 어떻게 찾고 접속하는가. **주기와 타임아웃은 여기 없다** — 모든 CR에 같으므로 플래그다.

| 필드 | 의미 |
|---|---|
| `clusterName` | Aurora DB cluster 식별자이자 cluster endpoint의 첫 DNS 레이블 |
| `endpointDomain` | cluster prefix를 뺀 endpoint 접미사. writer·reader·instance endpoint를 이 안정적인 접미사에서 조합한다. 따로 흔들리는 URL을 각각 받지 않는 이유다 |
| `port` · `database` · `sslMode` | 접속 파라미터 |

#### discovery.bluegreen

Blue/Green 감지를 켜고 끈다. **꺼도 전환 자체는 된다** — writer/reader 시나리오가 결국 따라간다. 다만 backend 연결이 끊긴 시간이 길어진다 ([bluegreen.md](bluegreen.md)).

| 필드 | 의미 |
|---|---|
| `enabled` | 메타데이터 함수 수집과 Blue/Green 시나리오 |
| `switchTimeout` | 스위치 전체의 상한 |
| `switchResumeTimeout` | 승인된 writer hold가 Green writer 개방을 기다리는 상한 |

**타임아웃 둘이 플래그가 아니라 CR인 이유**: 스위치에 걸리는 시간이 워크로드마다 다르고, Aurora 콘솔에서도 스위치마다 지정한다.

**`PAUSE`부터 `RESUME`까지의 상한도 이 둘이 갖는다.** agent 쪽에 별도 PAUSE 예산을 두지 않는다 — 전환의 의미상 예산은 하나여야 하고, 둘로 나누면 어느 쪽이 먼저 터지는지가 설정에 좌우된다 ([ADR 0012](../decisions/0012-connection-handling-is-a-policy.md)).

전환할 때 **blue 연결을 끊을지**는 여기가 아니라 `topologyPolicy.dropBlueConnections`다. 이 절은 *어떻게 감지하는가*를 정하고, 연결 처리는 failover와 나란히 놓고 골라야 하는 *어떻게 적용하는가*이기 때문이다.

### agent

| 필드 | 의미 |
|---|---|
| `image` | 비우면 operator가 자기 이미지에 맞춘다 |
| `imagePullPolicy` · `resources` | init과 sidecar **양쪽에** 적용된다. 둘은 구현 세부이지 별개 워크로드가 아니다 |
| `logFormat` | `plain` \| `json` |
| `upgradePolicy` | `none` \| `rollout` \| `smart` ([ADR 0011](../decisions/0011-agent-upgrade-is-a-separate-axis.md)) |
| `upgradeWindow` | cron 표현식. 각 발생이 새 이미지 캠페인을 허가한다. 이미 허가된 캠페인을 중단시키지는 않는다. 비우면 프로세스 시작 시에만 허가 |
| `podReclaimTimeout` | Pod 회수 상한 |

### pgbouncer

PgBouncer Deployment 공통 설정과 역할별 override. 병합 순서는 **공통 → writer/reader**.

| 필드 | 의미 |
|---|---|
| `image` | |
| `config` | `[pgbouncer]` · `[databases]` · `[users]` · `[peers]` 섹션 |
| *(워크로드 필드 인라인)* | replicas · metadata · nodeSelector · affinity · tolerations · topologySpreadConstraints · resources · PDB 등 |
| `writer` · `reader` | 역할별 override |

워크로드 필드를 인라인으로 둔 이유는 공개 CR이 Kubernetes의 평평한 Deployment 템플릿 모양과 같아 보이게 하기 위해서다. 역할 override는 **실제로 달라야 하는 것만** 노출한다 — 큰 Pod 스키마를 CRD에 두 번 넣지 않는다.

### services

writer/reader 고정 Service의 설정. topology 변경으로는 절대 바뀌지 않는다 ([ADR 0001](../decisions/0001-fixed-two-dataplanes.md)).

### topologyPolicy

| 필드 | 기본 | 의미 |
|---|---|---|
| `unhealthyThreshold` | 3 | 연속 실패 횟수 |
| `unhealthyAfterSeconds` | 5 | 실패 지속 시간 |
| `healthyThreshold` | 2 | 연속 성공 횟수 — **복구 판정 전용** |
| `healthyAfterSeconds` | 5 | 성공 지속 시간 — 복구 판정 전용 |
| `removeAfterMissingCount` | 3 | discovery 목록에서 연속 미관측 횟수 |
| `removeAfterMissingSeconds` | 30 | 부재 지속 시간 |
| `writerIsAlsoReader` | false | writer를 reader 풀에 **함께** 넣는다 |
| `dropOldWriterConnections` | false | failover 때 기존 client 연결을 끊는다 |
| `dropBlueConnections` | **true** | Blue/Green 때 blue 연결을 끊는다 |

앞의 넷은 health 게이트, 다음 둘은 missing 게이트다. **둘 다 횟수와 시간을 AND로 묶는다.**

게이트가 둘인 이유는 층이 다르기 때문이다 — health는 backend 목록에 넣고 빼는 것을, missing은 프로브 타겟으로 계속 둘지를 정한다 ([gates.md](gates.md)).

`writerIsAlsoReader`는 writer가 실제 reader들과 함께 들어갈지를 정할 뿐, **읽기가 갈 곳을 가질지를 정하지 않는다.** reader 인스턴스가 없으면 옵션과 무관하게 writer를 가리킨다 ([I-11](invariants.md#i-11-reader-풀은-비지-않는다)).

#### 연결 policy 둘은 기본값이 반대다

`dropBlueConnections`만 **비우면 켜진 값**이라 Go에서 포인터다. 기본값이 반대인 이유는 상황이 다르기 때문이다 — Blue/Green에서는 blue를 잠그는 것이 목적 자체이고, failover에서는 Aurora가 **이미** 옛 writer 연결을 끊었다 ([ADR 0012](../decisions/0012-connection-handling-is-a-policy.md)).

**끊을 대상은 `pool_mode`가 아니라 `close_needed`가 정한다.** `RELOAD` 뒤에도 옛 설정을 붙들고 있는 server 연결만 pgbouncer가 그렇게 표시하므로, 그 연결에 붙은 client만 골라 끊는다. `pool_mode`를 읽어 분기하면 같은 사실을 두 경로로 판정하게 된다.

---

## CRD는 server-side apply로 설치한다

워크로드 표면을 전부 노출하므로 생성된 CRD가 크다. **`kubectl apply -f`는 실패한다** — client-side apply가 `last-applied-configuration` annotation에 원본을 통째로 넣는데, 그 상한이 262144 bytes다.

```bash
kubectl apply --server-side -f config/crd/
```

Helm은 `crds/` 디렉터리를 create로 설치하므로 그대로 동작한다.

**필드를 줄여서 피할 수 있는 문제가 아니다.** 역할 override에서 `affinity`와 `topologySpreadConstraints`를 빼면 23% 줄지만 여전히 상한을 넘는다. 능력을 통째로 포기하지 않는 한 내려가지 않으므로, 줄이는 대신 설치 방식을 고정한다. etcd 객체 상한(1.5MB)에는 여유가 있다.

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

`payload`의 정확한 필드는 각 시나리오 배치에서 정한다. 지금 정하면 추측이다.

### 시각은 전부 "마지막 변경 시각"이다

관측 시각을 저장하면 값이 매번 달라져 "바뀌지 않으면 쓰지 않는다"가 무력화되고 쓰기가 증폭된다. 판단에 필요한 관측 시각은 캐시에서 본다 ([state.md](state.md)).
