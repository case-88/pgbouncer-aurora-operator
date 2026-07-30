# 이전 빌드 대조

**이 문서가 답하는 질문**: 이전 빌드에 있는데 지금 설계에 없는 것은 무엇이고, 어디로 가야 하는가.

장르: 작업 · 수명: 이관이 끝나면 삭제 · 분량 제한 없음

기준은 **로컬 레포 `~/dev/pgbouncer-aurora-operator`(직전 빌드)** 다. Obsidian의 `README-new-pgbouncer-aurora-operator-ko.md`는 **그 이전 빌드**이고 Reader 구조가 다르므로(인스턴스별 PgBouncer + Service 라우팅) 참고만 한다.

---

## 먼저 정해진 것

### 지금 설계가 이긴 것 — 유지한다

사용자 판단이다. 이전 빌드에서 가져오지 않는다.

- **phase × step** — 강력한 이정표이고 `Decide`의 빠른 라우팅에 쓰인다
- **부문별 캐시 쓰기 → 조립 → CR 쓰기** 구조와 관측 설계
- **Blue/Green · writer · reader 시나리오** — 역사를 거쳐 완성됐다
- **관측 → 계획 → 실행**이 엄격하고, 각자 할 일이 명확하다
- **CR 읽기·쓰기 주체가 명확**하고 계층이 제각각 다 하려 들지 않는다
- **CRD 관리**
- **E2E/Live 테스트 준비**
- **관리 범위 설정** — Lease를 쓰지 않는다

여기에 더해 contract 쪽에서도 지금 것이 낫다.

- **host 변경 메소드 넷** (kill × suspend 두 축) — 이전은 `pause-kill-reload-resume` 같은 문자열 모드였다
- **세션 A/B/C 분리** — 이전엔 없다
- **어노테이션 세 키** (`ack`·`state`·`stats`)
- **세대별 완료 조건** — 아래 `hold` 항목

### 결정된 것

| | 결정 |
|---|---|
| PgBouncer 1.24 미만 | **지원하지 않는다.** requirements에 "1.24 이상" 명시. 이전 빌드의 `KILL_CLIENT` 유무 분기를 가져오지 않는다 |
| wire에 싣는 것 | **`method` 하나.** agent가 우리 바이너리이고 절차가 코드에 있으므로 세대별 `action`을 실을 필요가 없다. 세대 구분은 agent 자기 상태(`holding`)로 한다 |
| `apply`와 `runtime` | **합친다.** 둘 다 실행 계층이다. 걱정했던 *"워커가 CR을 쓸 수 있다"*는 패키지 분리 대신 **호출 지점 검사**로 잠근다 — `guard`가 이미 금지 호출을 스캔하므로 *"CR·ConfigMap 쓰기는 지정된 파일에서만"*이 E2가 된다 |
| `RuntimeSettings` | **`contract`에 둔다.** `listen_addr`·`listen_port`·`unix_socket_dir`·`unix_socket_mode`·`auth_file`을 operator(컨테이너 포트·Service targetPort·볼륨 경로)와 agent(ini·admin 소켓 경로)가 **같은 값으로 봐야 한다.** 어긋나면 PgBouncer가 Service가 안 가리키는 데서 listen 한다. 그것이 정확히 operator↔agent 공유 어휘다 |
| contract 버전 관리 | **직전 빌드 것을 가져온다** |
| `decisions/` | 유지한다. 다만 앞으로 새 결정은 주제 파일의 `## 왜`에 적는다 |
| Blue/Green | **스펙은 지금 정하고 구현은 맨 마지막**에 한다 |
| 문서 구조 | **주제 하나 = 파일 하나.** 장르(spec/modules/scenarios)로 나누지 않는다 |
| contract 불일치 | **업그레이드 정책이 정한다.** `none`이면 아무것도 하지 않고, `rollout`·`smart`면 topology 제어만 멈추고 **업그레이드 축은 계속 돈다** |

### 해소된 오해

- **`hold`가 무엇인가** — PAUSE·KILL·RELOAD 후 **RESUME을 일부러 하지 않는** 모드다. operator가 나중에 별도 `resume` 세대로 푼다. **지금 설계에 이미 있다** (`spec/agent.md`의 "hold 세대"/"resume 세대"). 게다가 지금 것이 낫다 — *"hold 세대는 `RESUME`을 기다리지 않는다. 기다리면 순환이 된다"*를 잡아 놨다
- **reader가 reload 전용인가** — reader는 **언제나 `Reload`**이고 writer만 다르다. `spec/agent.md`에 이미 있다

---

## 아직 안 정한 것

- **파일 목록이 20개가 맞는지** — 아래 훑기가 끝나야 확정된다
- **이관을 한 번에 할지 하나씩 할지** — 하나씩 하면 중간에 링크가 꼬인다. `guard`의 문서 검사가 잡아 준다
- **`spec/` 접두를 유지할지** — 장르가 하나뿐이면 의미가 없다
- **`defaults.go` 216줄이 CRD 마커로 다 되는지**

---

## 훑기 진행

| 대상 | 상태 |
|---|---|
| `CONTRACT.md` | ✅ |
| `internal/agent` — `secrets.go` · `files.go` · `render.go` · `init.go` | ✅ |
| `internal/apply` — `validate.go` 중심 | ✅ (부분) |
| `internal/control` — `gate.go` · `health.go` · `reclaim.go` · `status.go` | ✅ (부분) |
| `internal/runtime` — `schedule.go` · `upgrade.go` · `reconcile.go` | |
| `internal/observe` — `kube.go` · `rds.go` · `postgres.go` | |
| `internal/web` · `internal/logging` | |
| `api/v1alpha1/types.go` 대조 | |

---

## 찾은 것 — contract

`CONTRACT.md` 242줄.

### 버전 관리가 통째로 없다

```text
세 축        Release x.y.z / Contract vN / CR API — 하나의 숫자로 판단하지 않는다
dialect      같은 version의 필드 의미는 영구 불변
             새 지시 · 기존 필드 의미 변경 · apply sequence 변경은 새 version
지원 창      현재와 직전 둘, 최대 셋. v1 제거는 명시적 migration release
             지원 창보다 오래된 agent와 공통 version이 없으면 추정하지 않고 freeze
active 선택  operator 범위 ∩ 모든 live writer agent 범위 ∩ 모든 live reader agent 범위
             = CR 당 하나. writer와 reader에 다른 dialect를 섞지 않는다
freeze       공통 version이 없으면
               정지: topology control · Desired publish · reclaim · workload mutation
               계속: observe · status · condition · error log
```

**freeze 중에도 예외가 있다.** 이미 startup이나 cron으로 승인된 image campaign은 incompatible agent를 교체하기 위해 현재 대상 Deployment의 agent image만 patch할 수 있다. **contract mismatch 자체가 새 campaign을 시작시키지는 않는다.**

### wire 형식

```yaml
# Desired ConfigMap
contractVersion: 1
desiredGeneration: 8
role: reader
backendHosts: [db-0.example]
backendPort: 5432
applyMode: reload
settings: {pool_mode: transaction, listen_port: "6432"}
databases: {"*": {load_balance_hosts: round-robin}}
users: {}
peers: {}
```

```yaml
# Pod Ack
minSupportedContract: 1
maxSupportedContract: 2
appliedContractVersion: 1
appliedGeneration: 8
state: ready
```

- 범위는 **연속**이어야 한다. 중간 version을 건너뛰는 범위는 허용하지 않는다
- `state`는 `ready` · `applying` · `holding` · `error`
- legacy ack의 `supportedContractVersion`은 `v1..v1`로 정규화한다
- 입력에 version이 없는 과거 payload는 v1로 읽는다. 새 operator는 항상 명시해 발행한다

`skipReloadAfterGeneration`은 optional 필드다. 직전 one-shot을 plain `reload`로 정규화할 때 그 직전 generation을 기록하고, agent는 **같은 Pod가 그 generation을 실제로 적용했고 INI와 userlist가 모두 동일할 때만** `RELOAD`를 생략한다. 구 agent는 무시하고 한 번 더 `RELOAD`하므로 정확성은 유지된다.

### 코드 경계

```text
internal/contract  versioned wire schema · encoder · decoder · validation
internal/control   관측된 capability에서 active contract 선택. version 독립 intent 결정
internal/apply     선택된 dialect로 Desired publish. Deployment image intent만 실행
internal/agent     Desired dialect decode → 그 version의 apply semantics 실행 → capability와 applied dialect ack
```

> **version 분기는 contract와 agent adapter 경계에만 둔다.** control · apply · runtime에 version별 시나리오 조건문을 퍼뜨리지 않는다.

### image write authority

**일반 reconcile은 기존 Deployment의 `agent-init`/`agent` image를 소유하지 않는다.**

> 관측 image는 continuity fact일 뿐 write authority가 아니다. startup/cron campaign이 **현재 선택한 role에만** 명시적 image write authority를 부여하며, apply는 그 권한이 없는 role의 현재 image를 보존한다. 따라서 informer cache가 이전 image를 잠시 반환해도 일반 reconcile이 진행 중인 Smart rollout을 되돌리는 patch를 만들지 않는다.

### target image

`spec.agent.image`가 비면 target은 **현재 leader manager Pod의 실제 image**다. Deployment 템플릿의 희망 image도 build-time 상수도 아니다. **leader Pod가 Ready이고 owning Deployment의 최신 revision임이 확인된 뒤에만** 이 기본값을 쓴다 — 이전 revision의 leader가 다음 revision의 agent image를 rollout하는 것을 막는 게이트다.

`spec.agent.image`가 있으면 명시적 pin이고 위 기본값을 덮는다. **operator release 변경만으로 pin된 image가 바뀌지 않는다.**

### campaign 시작 조건

```text
upgradeWindow 비어 있음   leader process startup에서 한 번
upgradeWindow 있음        startup에서 target image/contract를 한 번 점검하되 시작하지 않고
                          다음 cron occurrence에만 시작
```

**failover · Blue/Green · reader change · Pod/Deployment watch · health change · 일반 reconcile · 스케줄러 틱은 campaign을 시작하지 못한다.** 이미 승인된 campaign의 수렴 관찰과 Smart의 reader → writer 진행은 continuation이지 새 시작이 아니다.

정책 셋: `None`(바꾸지 않음, drift는 Warning으로 관측) · `Rollout`(writer와 reader를 함께) · `Smart`(reader가 target image·최신 revision·healthy Pod·정확한 ack에 수렴한 뒤 writer 하나).

---

## 찾은 것 — agent 설정 생성

### Secret은 파일로 읽는다

```text
manager secret   플랫 키. 상수는 internal/contract에 있다
                 admin_username · admin_password · stats_username · stats_password
user secret      userlist.txt. 없으면 빈 목록 (manager 계정은 그래도 렌더된다)
```

**Secret API를 부르지 않는다.** Kubernetes가 키를 파일로 프로젝션하므로 마운트 디렉터리에서 읽는다. Pod마다 API 부하가 없고, kubelet이 rotation을 동기화하며, **사이드카가 매 apply마다 다시 읽어** `RELOAD`가 집어간다.

**admin 계정 이름은 하드코딩이 아니다.** manager Secret이 정의한 이름으로 콘솔에 로그인한다.

### ini는 agent가 렌더한다

> `[pgbouncer]`의 auth 설정을 agent가 소유하는 것은 **operator가 아니라 agent가 manager Secret을 읽기 때문**이다.

`auth_type`/`auth_file` 기본값을 agent가 넣고 **사용자 설정이 이긴다.** manager 콘솔 계정을 `admin_users`/`stats_users`에 접는다 — **`admin_users` 없이는 사이드카가 admin 명령을 못 하므로 계정은 언제나 덧붙인다.** 사용자 값 뒤에, 중복 제거.

렌더는 **순수·결정적**이다. 맵 절은 키 정렬, backend host는 control이 정한 순서 그대로. **init container와 사이드카가 같은 함수를 같은 계정으로 부른다.**

### operator 소유 설정 — wire에서 거절

```text
auth_file          거절. "operator-owned and cannot be configured"
listen_addr        빈 값 거절
listen_port        1~65535 정수
unix_socket_dir    절대경로. 루트 아님. 기본 /var/run/pgbouncer
unix_socket_mode   네 자리 8진수. 기본 0777
database의 host/port  거절 — control이 결정한 값이 주입된다
```

`RuntimeSettings`가 이것을 해석하고 **operator 워크로드 렌더와 agent INI 렌더가 같은 helper를 쓴다.**

### 파일 쓰기 규율

```text
원자적       같은 디렉터리 temp -> chmod 0644 -> rename
             PgBouncer가 RELOAD 중 부분 파일을 보지 않는다
안 바뀌면    쓰지 않는다. 두 렌더 파일이 같으면 admin 명령도 건너뛴다
             모드가 틀리면 변경으로 친다 — PgBouncer가 읽을 수 있어야 한다
```

### generation 마커와 init container

init container는 게시된 payload로 첫 `pgbouncer.ini`를 렌더하고 **generation 마커를 파일로 남긴 뒤 종료한다.** 사이드카는 그 마커로 applied generation을 시드해 **불필요한 기동 `RELOAD`를 건너뛴다.** payload가 아직 없으면 마커 `0`을 쓰고 baked-in 설정을 그대로 둔다. 마커가 없거나 비면 `0`이고 에러가 아니다.

**`--init`으로 같은 바이너리를 돌린다.** 별도 파일이 아니다.

### admin 연결은 셋

`AdminConnections`를 `DialPool`이 **3까지 강제로 올린다.** 지금 설계의 세션 A/B/C와 정확히 대응한다.

---

## 찾은 것 — apply

`validate.go` 298줄에 거부가 스무 개 넘는다. 지금 `spec/crd.md`에는 몇 줄뿐이다.

```text
워크로드       replicas >= 1
               terminationGracePeriodSeconds 음수 금지
               strategy.type은 RollingUpdate만            <- Recreate 거부
               operator 소유 label 설정 금지

볼륨           이름 필수 · operator 소유 이름 금지 · 중복 금지
추가 컨테이너   이름 필수 · operator 소유 이름 금지 · 중복 금지
               operator 소유 볼륨 마운트 금지
               정의되지 않은 볼륨 참조 금지 · 불완전한 마운트 금지

pgbouncer      volumeMounts가 operator 소유 볼륨 금지
               operator 소유 **경로와 겹치는** 마운트 금지   <- 경로 겹침 판정
PDB            minAvailable / maxUnavailable 정확히 하나
               unhealthyPodEvictionPolicy 값 검증

설정           unix_socket_dir이 operator 소유 경로와 겹치면 거부
               **공통 전용 키**를 역할 override에 쓰면 거부   <- 지금 설계에 개념이 없다
               unix_socket_mode 형식
```

**"공통 전용 키"라는 개념이 지금 설계에 없다.** 역할 override에 쓸 수 없는 키가 따로 있다.

`defaults.go`가 216줄이다. 지금 설계는 *"defaulting은 `+kubebuilder:default` 마커에 둔다"*([ADR 0014](../decisions/0014-invalid-spec-is-a-fact.md))로 끝내 놨는데, **216줄이 마커로 다 되는지 확인해야 한다.**

---

## 어디로 갈까 — 잠정

| 찾은 것 | 갈 곳 |
|---|---|
| 버전 축 · dialect · wire 형식 · 지원 창 · active 선택 · freeze | `contract` |
| image write authority · target image · campaign 시작 조건 · 정책 셋 | `upgrade` |
| Secret 파일 읽기 · ini 렌더 · userlist 합성 · 파일 쓰기 · 마커 · init container | `agent-config` (새로) |
| 거부 목록 · defaulting · operator 소유 이름/경로 · 공통 전용 키 | `workload` |
| `RuntimeSettings` — 렌더 양쪽이 같은 helper를 쓴다 | `contract` (구조 결정이므로) |


---

## 찾은 것 — control

`internal/control`이 15,664줄이다. Blue/Green 셋만 2,883줄이다.

### 게이트가 판정이 아니라 **쓰기 권한**이다

지금 설계와 축이 다르다. 지금은 판정 결과로 `Hold`를 내는데, 이전 빌드는 **판정은 그대로 하고 나가는 것만 막는다.**

```go
type GateMode string
const (
    GateOpen      GateMode = "Open"
    GateAgentOnly GateMode = "AgentOnly"
    GateClosed    GateMode = "Closed"
)

type GateVerdict struct {
    Mode                    GateMode
    PublishedReadIncomplete bool
    WorkloadReadIncomplete  bool
    ContractFreeze          bool
}
```

> 시나리오 판정은 그대로 두고, 게이트는 **모든 사실을 판정한 뒤 어떤 종류의 mutation이 control 밖으로 나갈 수 있는지만** 정한다.

판정 근거를 **필드로** 남긴다 — 자유 텍스트를 파싱하지 않는다.

우선순위가 있다.

```text
워크로드 읽기 불완전                        -> Closed
  agent image 수리도 완전한 Deployment/Pod 관측이 필요하다

contract freeze + 계획이 agent image를 바꿈   -> AgentOnly
  startup/cron 승인 campaign은 agent image 필드만 고칠 수 있다
  ConfigMap 읽기 실패가 이 좁은 patch를 무효화하지 않는다

게시 읽기 불완전 또는 contract freeze         -> Closed
```

`applyGate`가 **유일한 억제 지점**이다. `Publish`·`ReclaimPods`·`EnsureBase`·`SetAgentImages`를 끈다.

**이쪽이 낫다.** status와 report는 계속 정확하고 쓰기만 막힌다. 지금 설계는 `Hold`가 판정 자체를 덮어서 *"근거가 없다"*와 *"쓰면 안 된다"*가 같은 값이 된다.

### T2 Pod 회수 — 메커니즘은 있고 **안전 규칙이 없다**

지금 설계에도 있다. [spec/agent.md](../spec/agent.md)가 *"agent 쪽 데드라인을 두지 않는다. 응답이 아예 없으면 `podReclaimTimeout`이 Pod를 회수한다"*, *"operator가 살아 있어야 동작한다"*를 적어 놨다. 없는 것은 아래 가드 다섯이다.

```text
대상    serving(비삭제) Pod 중 자기 역할의 게시 generation을 ack 하지 않은 것
        ack 없음 · 옛 generation · error ack
        holding ack는 **수렴이다** — 건드리지 않는다. 막힌 pause는 비수렴으로 나타난다

시계    T2는 **Pod 생성 시각과 generation 게시 시각 중 늦은 쪽**부터 잰다
        Pod 나이만 보면 새 generation이 나오는 순간 한 시간 된 멀쩡한 Pod를 회수한다

fail-closed   게시 시각을 모르는 역할은 통째로 건너뛴다 — 파괴적 시계를 못 믿을 때는 아무것도 회수하지 않는다
가용성        역할마다 Ready Pod 최소 하나는 남긴다 — 모든 agent가 막힌 흔한 장애에서
              역할 전체가 무너지지 않게

삭제 안전   **UID로 지운다.** 같은 이름의 교체 Pod를 실수로 지우지 않게, apply는 UID가
            여전히 맞을 때만 삭제한다

되깨우기   다음 Pod가 T2를 넘기까지 남은 시간을 함께 돌려준다. discovery 주기가 더 길어도
           그 시각 직후에 다시 판단한다
```

### health 법칙 — **gap이 아니다.** 현 구조가 원인을 없앤다

이전 빌드는 health 카운터를 **CR status**에 두고 판정 패스가 전진시켰다. 현 구조는 캐시의 `Level{Check, Since, Count}`에 두고 **monitor 워커가 프로브 결과가 왔을 때만** 쓴다. 틱은 읽기만 한다.

| 이전 빌드의 법칙 | 현 구조에서 |
|---|---|
| 직접 확인한 host만 전진한다 | **생길 수 없다.** 워커는 결과가 있을 때만 쓴다. 갱신자 하나 규칙이 막는다 |
| 카운터를 임계에서 캡한다 | **막을 churn이 없다.** 카운터가 CR로 나가지 않는다 |
| 타임스탬프 갱신을 경계로 양자화한다 | 같은 이유. [spec/state.md](../spec/state.md)가 *"판단에 필요한 관측 시각은 캐시에서 본다"*로 이미 정했다 |
| `healthPhaseFresh` 공유 술어 | **일부러 거부했다.** *"얼마나 낡으면 못 쓰는가는 판정마다 다르다"* — 공유 술어는 모든 소비자에게 창 하나를 강요한다 |

가져올 것은 **하한이 필요한 이유** 둘뿐이다. 이건 Aurora 관측 사실이라 구조와 무관하다.

```text
강등 하한   Aurora가 스위치 중 짧은 프로브 딥을 보인다
복구 하한   DELETING 인스턴스가 종료 중에 잠깐 프로브에 답할 수 있다
            count만으로는 그 깜빡임을 다시 받아들인다
```

> **훑기 규칙**: 항목마다 *"현 구조에서 이 문제가 생기나?"*를 먼저 묻는다. 이전 빌드의 법칙 중 상당수는 **CR에 상태를 둔 결과**이고, 캐시로 옮긴 순간 원인이 사라진다. 기계적으로 diff만 뜨면 없어진 문제의 해법을 되가져오게 된다.

### 어디로 갈까

| 찾은 것 | 갈 곳 |
|---|---|
| `GateMode` · `GateVerdict` · `applyGate` | `구조` 또는 `control` 주제 — 시나리오 밖의 쓰기 권한이다 |
| T2 회수 규칙 전부 | `upgrade` (Pod 회수는 agent 수렴 문제다) |
| 하한이 필요한 이유 둘 (Aurora 관측 사실) | `monitor` |


---

## contract 불일치 — ADR 0011을 고쳐야 한다

[ADR 0011](../decisions/0011-agent-upgrade-is-a-separate-axis.md)의 한 줄이 자기모순이다.

> **contract 버전이 호환되지 않는 agent는 관리하지 않는다.** 로그를 한 번 남기고 그 CR을 그대로 둔다.

```text
관리하지 않는다  ->  업그레이드도 안 한다
                 ->  contract를 맞출 유일한 수단이 agent를 새 이미지로 바꾸는 것인데
                 ->  그걸 안 하면 영원히 안 맞는다        <- 데드락
```

**결정: 업그레이드 정책이 정한다.**

| `upgradePolicy` | contract 불일치일 때 |
|---|---|
| `none` | 아무것도 하지 않는다. 사용자가 `spec.agent.image`를 고쳐야 푼다 — **`none`은 "이미지를 건드리지 마라"는 명시적 선택이고, contract 불일치가 그것을 뒤집지 않는다** |
| `rollout` · `smart` | **topology 제어만 멈추고 업그레이드 축은 정책대로 돈다.** 이미 *"알아서 올려라"*를 고른 것이므로 복구도 그 안에 있다 |

즉 *"관리하지 않는다"*가 아니라 **"topology 제어는 멈추고 업그레이드 축은 정책대로 돈다"*다.

ADR은 수정하지 않으므로 **새 번호로 쓴다.** 0011을 supersede 하는 것이 아니라 *"두 축이 서로를 막지 않는다"*는 결론을 이 경우까지 넓히는 것이다 — [ADR 0015](../decisions/0015-judgment-has-a-priority.md)가 진입 타이밍에 대해 한 것과 같은 모양이다.

이전 빌드의 `GateAgentOnly`가 이 결정의 구현이다. 다만 이전 것은 *"승인된 campaign만"*이라는 조건이 붙어 있어, 정책 기반으로 바꾸면 그 조건이 필요한지 다시 봐야 한다.
