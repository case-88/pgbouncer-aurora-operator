# 파일 지도

**이 문서가 답하는 질문**: 어떤 파일이 있어야 하고, 각 파일이 무엇을 담당하는가.

장르: 규범 · 수명: 계층이 바뀔 때

**이 배치는 규범이다.** *"지금 이런 파일이 있다"*가 아니라 *"이런 파일이 있어야 한다"*이고, 어긋나면 코드가 틀린 것이다. 목표 등급 **E2** — 파일 목록과 이 표가 다르면 실패하는 검사([boundaries.md](boundaries.md)의 layout lock).

각 파일이 **무엇을 할 수 없는지**는 [boundaries.md](boundaries.md), **언제 도는지**는 [concurrency.md](concurrency.md)가 소유한다. 여기는 **어디에 무엇이 사는가**만 담는다.

**`(예정)`은 그 배치가 올 때 생긴다.** 미리 만들지 않는다.

---

## `internal/control` — 판단

아무것도 import하지 않는다. 시계도 네트워크도 인자로 들어온다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `control.go` | `Decide` · `Snapshot` · `Decision` · 기본 틱 | [control.md](control.md) |
| `evidence.go` *(예정)* | 정제 — 게이트를 한 번만 세고 주도권을 정한다 | [evidence.md](evidence.md) · [ADR 0015](decisions/0015-judgment-has-a-priority.md) |
| `plan.go` *(예정)* | `ObservationPlan` · `WorkerSpec` · `DialTarget` · `SubscriptionKey` | [control.md](control.md) |
| `status.go` *(예정)* | 커서 타입 — 내구 상태의 의미 | [control-status.md](control-status.md) |
| `writer.go` *(예정)* | writer failover 판정 | [writer.md](writer.md) |
| `reader.go` *(예정)* | reader 목록 판정 | [reader.md](reader.md) |
| `bluegreen.go` *(예정)* | Blue/Green 판정 | [bluegreen.md](bluegreen.md) |
| `upgrade.go` *(예정)* | agent 업그레이드 판정 | [upgrade.md](upgrade.md) |

**`<시나리오>.go` ↔ `<시나리오>.md`는 1:1이다** (E3, [README.md](PostgreSQL/pgBouncer/new-pgbouncer-aurora-operator/docs/archive/docs/README.md)). 시나리오를 추가하면 파일과 문서가 함께 생긴다.

**export하는 함수는 `Decide` 하나다** — `TestControlExportsOneFunction`이 잠근다.

## `internal/observe` — 관측

바깥 세계를 읽고 캐시에 담는다. control을 import하지만 반대는 없다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `cache.go` *(예정)* | 스토어 다섯과 슬롯. 갱신자 하나 규칙 | [observe-cache.md](observe-cache.md) |
| `worker.go` *(예정)* | 워커 골격 — 연결 수명·주기·정지 | [observe-worker.md](observe-worker.md) |
| `postgres.go` *(예정)* | `Dialer` · `Conn` — **`pgx` 를 무는 유일한 곳.** TLS·자격·타임아웃을 드라이버 설정으로 옮긴다 | [observe-worker.md](observe-worker.md) |
| `discovery.go` *(예정)* | SQL discovery 소스 · writer 판정 · host 조합 | [observe-discovery.md](observe-discovery.md) |
| `probe.go` *(예정)* | monitor 프로브 소스 · 엣지와 레벨 | [observe-probe.md](observe-probe.md) |
| `bluegreen_metadata.go` *(예정)* | **Blue/Green** 메타데이터 함수 소스 | [observe-bluegreen-metadata.md](observe-bluegreen-metadata.md) |
| `rds.go` *(예정)* | RDS 중앙 워커. CR별이 아니다 | [observe-rds.md](observe-rds.md) |
| `kube.go` *(예정)* | informer가 읽는 워크로드·게시물·manager | [observe-kube.md](observe-kube.md) |
| `coordinator.go` *(예정)* | 계획대로 워커 집합을 맞춘다 | [observe-coordinator.md](observe-coordinator.md) |
| `assemble.go` *(예정)* | 캐시와 CR을 `Snapshot`으로 **복사** | [observe-assemble.md](observe-assemble.md) |

**코디네이터는 여기 있다.** control이 아니다. control이 소유하는 것은 그것이 읽는 **계획 타입**이고, 그래야 import 방향이 한쪽으로 유지된다.

**`discovery`·`probe`·`bluegreen_metadata` 셋은 "무엇을 묻는가"만 안다.** 루프와 정지는 `worker.go` 가 공유한다 — 셋이 같은 모양이기 때문이다.

**`rds` 와 `kube` 는 그 골격을 쓰지 않는다.** RDS 는 CR 별이 아니라 전역 워커 하나이고([observe-rds.md](observe-rds.md)), kube 는 우리가 루프를 도는 것이 아니라 informer 가 밀어 준다([observe-kube.md](observe-kube.md)).

## `internal/apply` — 실행

`Decision`을 클러스터에 쓴다. CR과 ConfigMap을 쓰는 유일한 곳이다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `apply.go` *(예정)* | `Decision`을 받아 실행 | [boundaries.md](boundaries.md) · [workload.md](workload.md) |
| `render.go` *(예정)* | Deployment·Service·ConfigMap 렌더 | [workload.md](workload.md) |
| `merge.go` *(예정)* | spec 병합과 검증 — **runtime 이 부르고 결과를 조립과 apply 양쪽에 넘긴다** | [workload.md](workload.md) |
| `save.go` *(예정)* | **CR status 쓰기. 여기 말고는 `Status()` 호출이 없다** | [boundaries.md](boundaries.md) |

**병합은 한 곳뿐이다.** apply는 다시 병합하지 않는다.

**status 쓰기도 한 곳뿐이다.** 파일이 하나라 다른 데 생기면 diff 에 보인다 (E3).

## `internal/runtime` — 배선

전부 잇고 아무것도 판단하지 않는다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `manager.go` *(예정)* | manager · leader election · health/readiness · runnable 등록 | [runtime-manager.md](runtime-manager.md) |
| `tick.go` *(예정)* | 틱 펌프. 조립 → `Decide` → apply → `Sync` | [reconcile.md](reconcile.md) |

**다음 틱 간격을 스스로 정하지 않는다.** `Decision`이 준 숫자를 그대로 쓴다.

## `internal/agent` — 사이드카

`contract` 타입만 안다. 관측 타입도 결정 타입도 볼 수 없다.

| 파일 | 담당 | 문서 |
|---|---|---|
| `agent.go` *(예정)* | 게시를 읽고 ack를 쓴다 | [agent.md](agent.md) |
| `session.go` *(예정)* | admin 세션 A/B/C | [agent.md](agent.md) |
| `method.go` *(예정)* | `contract.ApplyMode` 넷의 절차 | [agent.md](agent.md) · [ADR 0013](decisions/0013-host-change-is-two-axes.md) |
| `secrets.go` *(예정)* | manager·user Secret 을 **파일로** 읽는다. Secret API 를 부르지 않는다 | [agent-config.md](agent-config.md) |
| `render.go` *(예정)* | `pgbouncer.ini` · `userlist.txt` 렌더. **순수·결정적** | [agent-config.md](agent-config.md) |
| `files.go` *(예정)* | 원자적 쓰기 — temp → chmod → rename. **안 바뀌면 안 쓴다** | [agent-config.md](agent-config.md) |
| `init.go` *(예정)* | `--init` 모드 — 첫 렌더와 generation 마커 | [agent-config.md](agent-config.md) |

**설정을 만드는 것이 agent 의 절반이다.** operator 가 아니라 agent 가 manager Secret 을 읽으므로 `[pgbouncer]` 의 auth 설정도 여기서 렌더된다 ([agent-config.md](agent-config.md)). **init container 와 사이드카가 같은 함수를 부른다** — `--init` 은 별도 바이너리가 아니다.

## `internal/contract` — operator ↔ agent

양쪽이 함께 아는 유일한 것.

| 파일 | 담당 | 문서 |
|---|---|---|
| `contract.go` *(예정)* | `Desired` · `Ack` · 세대 | [contract.md](contract.md) |
| `runtime.go` *(예정)* | `RuntimeSettings` — `listen_addr` · `listen_port` · `unix_socket_dir` · `unix_socket_mode` · `auth_file` | [contract.md](contract.md) |

**`RuntimeSettings` 가 여기 있는 이유**는 operator 의 워크로드 렌더(컨테이너 포트 · Service targetPort · 볼륨 경로)와 agent 의 INI 렌더가 **같은 값을 봐야 하기 때문**이다. 어긋나면 PgBouncer 가 Service 가 안 가리키는 데서 listen 한다 ([contract.md](contract.md)).

## `internal/config` — 플래그

operator 와 agent 가 각자 받는 것. **CR 필드와 가르는 기준은 [operator.md](operator.md)가 소유한다.**

| 파일 | 담당 | 문서 |
|---|---|---|
| `manager.go` *(예정)* | operator 플래그 **정의와 파싱** | [operator.md](operator.md) |
| `agent.go` *(예정)* | agent flag `--init` 하나. 경로는 operator 소유 | [operator.md](operator.md) |
| `validate.go` *(예정)* | **안전 조건 검증** — 양수 · enum · 주소 · 이름 문법 | [operator.md](operator.md) |

**정의·파싱과 검증을 나눈다.** operator 플래그가 서른 남짓이라 한 파일에 넣으면 *"이 값이 왜 거부됐나"* 를 찾으러 플래그 선언 사이를 뒤져야 한다. 나누면 **검증 테스트가 겨냥할 대상이 파일 하나**가 된다.

**진입점에 두지 않는다.** `cmd/` 안에 있으면 잘못된 값 거부를 테스트할 방법이 없다.

## `internal/logging` — 로그

| 파일 | 담당 | 문서 |
|---|---|---|
| `logging.go` *(예정)* | typed Event · 형식 둘 · context/data · `Component` 어휘 | [logging.md](logging.md) |

## `internal/metrics` — 메트릭

| 파일 | 담당 | 문서 |
|---|---|---|
| `metrics.go` *(예정)* | 지표 정의·라벨·series 생명주기. 기록은 각 계층이 한다 | [metrics.md](metrics.md) |

## `internal/web` — status 페이지

CR status 만 읽는다. **판정하지 않는다.**

| 파일 | 담당 | 문서 |
|---|---|---|
| `web.go` *(예정)* | 서빙 · 스냅샷 갱신 · last-known-good | [web.md](web.md) |

## `internal/guard` — 강제 장치

기능이 없다. 규범을 검사만 한다.

| 파일 | 담당 |
|---|---|
| `guard.go` | 금지 import·호출 스캔 · export 목록 · 문서의 금지 목록 파싱 |
| `docs.go` | 문서 체계 규칙 검사 |

---

## `internal` 밖

### `api/v1alpha1` — CRD 스키마

| 파일 | 담당 | 문서 |
|---|---|---|
| `groupversion.go` | scheme 등록. controller-gen 관례 | — |
| `spec.go` *(예정)* | `PgBouncerAuroraSpec` 과 갈래 여섯 | [crd.md](crd.md) |
| `status.go` *(예정)* | `PgBouncerAuroraStatus` — 네 갈래와 커서 | [crd.md](crd.md) · [control-status.md](control-status.md) |
| `workload.go` *(예정)* | `spec.pgbouncer` 워크로드 표면과 거부 마커 | [workload.md](workload.md) |
| `zz_generated.deepcopy.go` | 생성물. 손으로 고치지 않는다 | — |

**`types.go` 하나로 두지 않는다.** 지금 449 줄인데 **status 가 아직 비어 있다** — crd.md 의 네 갈래와 [control-status.md](control-status.md)의 커서를 넣으면 그 배가 된다.

**나누는 축은 크기가 아니라 소유 문서다.** 지금은 한 파일을 세 문서가 나눠 소유하고 있어서, 커서 타입을 고칠 때 워크로드 표면과 같은 파일을 열게 된다 — 문서 1:1 규칙([README.md](PostgreSQL/pgBouncer/new-pgbouncer-aurora-operator/docs/archive/docs/README.md))이 여기서만 깨져 있었다.

### 그 밖

| 경로 | 담당 | 문서 |
|---|---|---|
| `cmd/manager/main.go` *(예정)* | operator 진입점 — 플래그를 읽고 manager 를 띄운다 | [operator.md](operator.md) |
| `cmd/agent/main.go` *(예정)* | agent 진입점 — `--init` 이면 한 번 렌더하고 끝, 아니면 사이드카 | [agent.md](agent.md) |
| `hack/trimcrd/main.go` | 생성된 CRD에서 워크로드 description 제거 | [crd.md](crd.md) |
| `deploy/` | 설치 매니페스트. **한 겹이다**(아래) | [rbac.md](rbac.md) · [crd.md](crd.md) |
| `test/live/` | 실제 Aurora·k8s 하네스와 기록 | [ADR 0016](decisions/0016-recorded-not-authored-fakes.md) |

### `deploy/` 는 한 겹이다

> **`deploy/` 아래에 디렉터리를 만들지 않는다.** 파일만 둔다.

```text
deploy/crd.yaml              생성물. 손으로 고치지 않는다 (crd.md)
deploy/rbac.yaml             ServiceAccount · Role · Binding 둘 (rbac.md)
deploy/manager.yaml          operator Deployment
```

**kubebuilder 기본은 `config/{crd,rbac,manager,default}` 로 나누고 kustomize base/overlay 를 얹는다.** 그것을 안 따르는 이유는 **얹을 overlay 가 없기 때문**이다 — 이 operator 의 설치 변형은 `--watch-namespace` 하나이고, 그것은 매니페스트 구조가 아니라 **플래그**다 ([operator.md](operator.md)).

**한 겹이면 `kubectl apply -f deploy/` 가 그대로 된다.** 겹이 생기면 `-R` 이 필요해지고, 그때부터 *"무엇이 base 이고 무엇이 overlay 인가"* 를 설명해야 한다.

**파일 이름이 곧 그 파일의 전부다.** 나눌 만큼 커지면 그것은 디렉터리를 팔 신호가 아니라 **설치 표면이 늘었다는 신호**이고, 먼저 그것을 의심한다.

**`cmd/` 는 파일 하나씩으로 둔다.** 나눌 것이 없어서다 — 플래그 파싱은 `internal/config`, 배선은 `internal/runtime` 과 `internal/agent` 가 갖는다. `main` 에 로직이 생기면 그것이 나눌 신호가 아니라 **잘못된 자리에 놓였다는 신호**다.

---

## 파일이 새로 필요할 때

1. **어느 패키지인가** — [boundaries.md](boundaries.md)의 금지 목록이 답을 좁힌다
2. **이 표에 줄을 더한다** — 담당 한 줄과 정본 문서
3. **`<패키지>-<파일>.md`가 필요한가** — 시그니처에 담기지 않는 근거가 있으면 만든다 ([README.md](PostgreSQL/pgBouncer/new-pgbouncer-aurora-operator/docs/archive/docs/README.md))

**진입점은 `main` 하나씩이고 로직이 없다.** 플래그 파싱은 `internal/config`, 배선은 `internal/runtime` 과 `internal/agent` 다 — `main` 에 든 것은 테스트할 방법이 없다.

**표에 없는 파일을 만들지 않는다.** [concurrency.md](concurrency.md)가 실행 주체에 대해 같은 규칙을 갖는 것과 같은 이유다 — 어디에 사는지 말할 수 없는 것은 무엇을 하는지도 아직 모르는 것이다.
