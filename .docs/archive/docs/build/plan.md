# 배치 계획

**이 문서가 답하는 질문**: 다음에 무엇을 짜는가.

장르: 작업 · 수명: 끝나면 삭제 · 분량 제한 없음

한 배치 = 1 PR = **한 자리에서 diff를 전부 읽을 수 있는 크기.**

---

## 배치 하나를 여는 규칙

시작할 때 아래를 채울 수 있어야 한다. 못 채우면 배치가 너무 크거나 선행 결정이 안 났다.

```markdown
### B-NN  <제목>
- 잠그는 규범: <invariants ID> · <문서#앵커>
- 안 건드리는 것: <명시>
- RED: <테스트 이름>
- 예상 파일: <경로> (+N줄)
- 리뷰 포인트: <한 줄>
```

**규칙 넷**

1. **읽는 문서 합계 500줄 이하.** [invariants.md](../invariants.md) + 대상 문서 하나. 넘으면 **배치를** 쪼갠다 — 문서를 쪼개는 것이 아니다
2. **한 배치 = 한 의미 변경.** 구조 정리와 정책 변경을 섞지 않는다
3. **미확정에 의존하면 시작하지 않는다.** 답을 추측해서 진행한 코드가 이 프로젝트를 반복해서 망쳤다
4. **시그니처가 먼저다.** 아래를 보라

### 배치는 두 걸음이다

```text
① 설계   문서에 타입 · 시그니처 · 계약 · 근거   ->  합의
② 구현   문서를 옮기고 본문과 테스트를 채운다    ->  리뷰  ->  커밋
```

**①이 합의되기 전에 ②를 시작하지 않는다.**

이 프로젝트가 반복해서 망한 방식이 이것이다. 실측이나 조사를 하다가 그대로 구현으로 넘어가고, 타입 이름·연결 수명·정지 의미 같은 결정이 **논의 없이 코드에 박힌다.** 나중에 그것을 고치는 것이 곧 재작성이다.

②에서 문서에 없는 이름이 필요해지면 **멈추고 ①로 돌아간다.** 배치 안에서 조용히 확장하지 않는다.

| | 어디에 |
|---|---|
| 타입 · 시그니처 · 계약 | 그 파일 문서의 Go 블록 |
| 왜 그 모양인가 | 같은 문서의 산문 |
| 값이 맞는지 | 코드와 테스트 |

**강제 등급은 E4다** — 사람이 리뷰에서 본다. 질문 하나다: *"코드에 문서에 없는 이름이 있는가."*

## 배치 하나를 닫는 규칙

- [ ] RED 테스트가 먼저 있었고, 그것이 실제 결함 경계에서 실패했다
- [ ] `go test ./...` 통과
- [ ] 잠그는 규범 각각에 대해 **코드 위치**와 **테스트 이름**을 대응시켰다
- [ ] "안 건드리는 것"이 실제로 안 바뀌었다 (diff로 확인)
- [ ] 새로 생긴 실행 주체가 있다면 [concurrency.md](../concurrency.md) 대장에 같은 커밋으로 등재했다
- [ ] 문서에 "지금 이렇다" 서술을 추가하지 않았다
- [ ] 결정을 내렸다면 ADR을 남겼다
- [ ] E4로 남긴 규칙이 있다면 그렇게 표기했다

### 하지 않는 것

- 사용자 승인 없이 commit · push · build · deploy 로 넘어가지 않는다
- 계획에 없던 의미 변경이 필요해지면 **구현을 멈추고 보고한다**
- 이전 대화의 요약을 정본 대신 쓰지 않는다. 요약과 정본이 다르면 정본을 따르고 차이를 보고한다

---

## 지금 어디인가

```text
설계   D-21 까지 끝났다
코드   B-02b 까지 있다.  다음은 B-0a
```

**설계가 끝나야 코드가 시작된다.** 코드는 문서에 적힌 타입과 시그니처를 옮기는 것이고, 옮길 것이 없으면 짤 수 없다 ([README.md](../README.md)).

---

## 다음을 무엇으로 정하는가

```text
① 설계 배치에 ⛔ 가 있나          있으면 그것
② docGoPending 이 비었나          아니면 그 타입을 소유한 문서를 쓴다
③ 미확정에 닫을 수 있는 것이 있나   "실측이 필요하다" 가 아닌 것
④ 없으면 코드 배치 표의 다음 줄
```

②의 목록은 `internal/guard` 의 `docGoPending` 에 있다. **참조는 있는데 정의가 없는 타입**이 거기 이름과 사유로 적혀 있다.

---

## 설계 배치 (D)

문서에 타입·시그니처·계약을 적는다. 코드가 아니다.

| | 내용 | 산출물 |
|---|---|---|
| ✅ D-01 | 무엇을 진실로 삼는가 — writer 권위·신선도 | [evidence.md](../evidence.md) · ADR 0003 |
| ✅ D-02 | 틱·워커 실행 모델 | [concurrency.md](../concurrency.md) · ADR 0004 |
| ✅ D-03 | 근거 없을 때의 동작 | [I-10](../invariants.md) · ADR 0005 |
| ✅ D-04 | 내구 상태 의미 | [state.md](../state.md) · ADR 0006 |
| ✅ D-05 | RDS 호출 예산 | [concurrency.md](../concurrency.md) · ADR 0007 |
| ✅ D-06 | control 경계 시그니처 | [boundaries.md](../boundaries.md) · ADR 0008 |
| ✅ D-07 | leader 범위 — CR별 claim 이 불필요하다는 결론 | ADR 0010 |
| ✅ D-08 | 관측 소스별 입출력·타입·캐시 | [observe.md](../observe.md) 외 여덟 |
| ✅ D-09 | host 변경 메소드 넷 · 연결 처리 policy | ADR 0013 · [agent.md](../agent.md) |
| ✅ D-10 | 문서를 주제 하나 = 파일 하나로 | [README.md](../README.md) |
| ✅ D-11 | Blue/Green — 커서 · 역할군 · 점프 게이트 · 실패 처리 | [bluegreen.md](../bluegreen.md) |
| ✅ D-12 | 관측을 Go 파일과 1:1로 아홉 개 | [observe-cache.md](../observe-cache.md) 외 |
| ✅ D-13 | wire · agent 설정 · 업그레이드 · 렌더 · 틱 | [contract.md](../contract.md) · [agent-config.md](../agent-config.md) · [upgrade.md](../upgrade.md) · [workload.md](../workload.md) · [reconcile.md](../reconcile.md) |
| ✅ D-14 | `Snapshot` · `Decision` · `ObservationPlan` | [control.md](../control.md) |
| ✅ D-15 | 커서 타입 · `SpecFacts` · condition 어휘 | [control-status.md](../control-status.md) · [crd.md](../crd.md) |
| ✅ D-16 | **모니터 구조** — 이름을 IP 로 푸는 주체와 CR 교체 판별 | [observe-coordinator.md](../observe-coordinator.md) |
| ✅ D-17 | **번역 타입 다섯** — 관측 타입에서 무엇을 버리고 control 로 넘기는가 | [control.md](../control.md) |
| ✅ D-18 | 로그 어휘 · 메트릭 · status 페이지 | [logging.md](../logging.md) · [metrics.md](../metrics.md) · [web.md](../web.md) |
| ✅ D-19 | **관측 워커 개편** — discovery 가 클러스터 엔드포인트 둘을 동시에, monitor 는 연결과 확인을 나눔 | [observe-discovery.md](../observe-discovery.md) · [observe-worker.md](../observe-worker.md) · [observe-probe.md](../observe-probe.md) |

| ✅ D-21 | **급한 RDS 근거** — 별도 immediate 경로를 없애고 주기를 당기는 것으로 닫음 | [ADR 0020](../decisions/0020-rds-immediate-is-asynchronous.md) |
| ✅ D-22 | **갱신 파이프라인 하나** — 우편함·티켓을 없애고 하한 비교로 닫음 | [ADR 0021](../decisions/0021-rds-refresh-is-one-pipeline.md) |
| ✅ D-20 | **참조만 되고 정의가 없던 구조체 다섯** — 아래 | [observe-worker.md](../observe-worker.md) · [observe-cache.md](../observe-cache.md) · [observe-coordinator.md](../observe-coordinator.md) · [evidence.md](../evidence.md) |

### D-20 이 닫은 것

| 이름 | 어디 | 무엇으로 |
|---|---|---|
| `worker[R]` | [observe-worker.md](../observe-worker.md) | 제네릭. **discovery 워커에 프로브 슬롯을 넘기면 컴파일이 안 된다** (E1) |
| `source[R]` · `sink[R]` | 같음 | 소스는 *"무엇을 묻는가"* 만, 슬롯은 *"어떻게 담는가"* 만 안다 |
| `probeSlot` | [observe-cache.md](../observe-cache.md) | 맵을 안 든다 — 워커의 뜨거운 경로에 조회도 락도 없다 |
| `resolveLoop` | [observe-coordinator.md](../observe-coordinator.md) | `atomic.Pointer[[]string]` — 캐시 항목과 같은 논리로 락이 없다 |
| `blueGreenEvidence` | [evidence.md](../evidence.md) | 전이를 여는 관측 넷이 전부 `bool` 이다 |

**`specRejection` 은 새로 만들 것이 아니었다.** [workload.md](../workload.md)에 `SpecRejection{Path, Reason}` 이 이미 있었고 evidence.md 가 소문자 단수로 잘못 적고 있었다 — `evidenceSet.Reject []SpecRejection` 로 맞췄다.

**그리고 더 큰 것이 같이 나왔다.** control 쪽 문서가 observe 소유 타입 아홉을 쓰고 있었다(`Lane`·`Coordinate`·`Edge`·`RDSInstance` 등). control 은 observe 를 import 할 수 없으므로 **컴파일이 안 되는 상태**였다. 축은 control 로 옮기고, 구조체는 control 이 자기 좁은 쌍둥이(`EdgeFacts`·`InstanceFacts`·`ClusterFacts`·`BlueGreenDeploymentFacts`)를 갖게 했다 — [control.md](../control.md)의 *"무엇을 버리는가"* 표가 그것을 이미 요구하고 있었다.

**설계 배치가 끝났다.** `docGoPending` 은 비었고, 참조만 되고 정의가 없는 타입도 없다.

남은 미확정은 **Blue/Green 운영 표시의 `Reason` 의미** 하나이고 B-16 이 가져간다 ([bluegreen.md](../bluegreen.md)). **닫은 것을 여기 적지 않는다** — 이 줄이 *"더 볼 것 없다"* 로 읽혀 재검토를 막은 적이 있다.

### D-19 가 바꾼 것

| | 전 | 후 |
| --- | --- | --- |
| discovery 대상 | 인스턴스 엔드포인트 — 지도가 있어야 시작 | **클러스터 엔드포인트 둘.** 부트스트랩이 없다 |
| discovery 연결 | 하나 | **둘.** 매 사이클 동시에 던지고 writer 우선으로 하나를 고른다 |
| 신원 확인 | `aurora_db_instance_identifier()` 로 `here` | **없앴다.** master 행이 하나면 그것이 writer |
| 이상한 행이 왔을 때 | 억지로 고르는 규칙이 있었다 | **결과를 안 쓴다** |
| monitor 주기 쿼리 | 값 셋 | **`transaction_read_only` 하나.** 나머지는 연결할 때 |
| 연결 수명 | `--conn-max-lifetime 15m` | `--postgres-connect-interval 600s` |
| 재연결 | 즉시 | **즉시 + 실패하면 backoff·jitter** |
| 재연결 직후 | 주기를 기다림 | **즉시 한 번 던진다** |

---

## 코드 배치 (B)

순서는 **강제 장치 → 모두가 쓰는 것 → 기능**이다.

**강제 장치가 먼저인 이유**는 규범을 강제할 테스트가 없는 상태에서 구현을 먼저 하면 이전 빌드와 같아지기 때문이다.

**그다음이 로거와 플래그인 이유**는 예외 없이 모든 배치가 그것을 쓰기 때문이다. 나중에 넣으면 앞 배치들이 임시 값을 쓰고 그것을 전부 고치게 된다 — 특히 **실측 배치(B-06d·B-07)가 주기와 타임아웃 플래그를 필요로 한다.** 없으면 하네스가 자기 값을 갖고, 그 값이 정본과 어긋난다.

**`main.go` 를 먼저 짜는 것이 아니다.** `main` 에는 로직이 없어서 먼저 짤 것이 없다 — 플래그는 `internal/config`, 배선은 `internal/runtime` 이고, `main` 은 그 둘을 부르는 열 줄이다 ([map.md](../map.md)).

### 강제 장치

| | 배치 | 내용 | 잠그는 것 |
|---|---|---|---|
| ✅ | B-01 | 계층 골격 + 금지 import·금지 호출 검사 | I-4 · I-7 · I-8 (E2) |
| ✅ | B-02 | `Decide` 시그니처 + 평상시 target 산출 | I-1 · I-7 · I-8 · I-10 · I-11 |
| ✅ | B-02b | export 검사 · 금지 목록 문서 대조 | [boundaries.md](../boundaries.md) (E2) |

### 모두가 쓰는 것

| | 배치 | 내용 | 읽는 문서 | 잠그는 것 |
|---|---|---|---|---|
| | **B-0a** | logging 계약 — typed Event · plain/json · concrete Emitter | [logging.md](../logging.md) | component·context·data 외부 계약이 닫혀 있다 (E2) |
| | **B-0b** | metrics 계약 — descriptor · method · series 생명주기 | [metrics.md](../metrics.md) | 이름·종류·label 외부 계약이 닫혀 있다 (E2) |
| | **B-0c** | 플래그 — 정의·파싱·검증 (`manager` · `agent` · `validate`) | [operator.md](../operator.md) | 잘못된 값이 기동을 막는다 (E2) |
| | **B-0d** | `cmd/manager/main.go` + manager 배선 — leader election · health/readiness · runnable 등록 | [runtime-manager.md](../runtime-manager.md) · [concurrency.md](../concurrency.md) | 등록 subject가 대장 밖에 없다 (E2) |

**B-0d는 등록된 subject가 대장 밖에 없는지만 잠근다.** 아직 구현되지 않은 주체를 no-op으로 만들지 않는다. 각 subject 배치가 자기 등록을 acceptance로 잡고, 마지막 실행 주체 B-15a가 manager 등록 목록과 대장의 exact equality를 잠근다.

**B-0d가 끝나도 바이너리는 뜨기만 하고 아무것도 관측하지 않는다.** 그것이 이 배치의 정상 결과다 — 등록된 runnable이 없는 manager가 leader를 잡고 서 있는다.

**메트릭 기록은 각 계층이 자기 배치에서 한다.** B-0b는 지표와 label을 **정의만** 한다 ([map.md](../map.md)).

**B-0a와 B-0b는 adapter와 기록 call site를 만들지 않는다.** B-0a는 Event·encoder 계약을, B-0b는 주입받은 registry에 descriptor와 method를 낸다. manager·agent sink는 각 process 배치가, metric 기록은 각 생산자·소비자 배치가 붙인다.

`한 tick 한 줄`도 둘로 나뉜다. B-0a는 Event 하나가 물리적 한 줄인지 잠그고, B-04는 no-op tick 0줄·상태 변경 tick summary 최대 1줄을 잠근다. 존재하지 않는 tick을 B-0a에서 미리 만들지 않는다.

**B-0c에서 agent가 공개하는 flag는 `--init` 하나다.** Secret·config·socket·marker 경로는 workload render와 agent가 함께 소유한다. cadence의 상대 순서는 검증하지 않고 실행 불가능하거나 위험한 값만 거부한다.

**B-0d의 metrics server는 cluster HTTP `:8080`이고 `0`이면 꺼진다.** CR·member·Pod 이름을 내므로 public Service·Ingress는 만들지 않는다. TLS·Kubernetes auth는 요구가 생길 때 별도 설계한다.

**Lease identity는 operator-id에서 유도하고 readiness는 cache sync를 뜻한다.** follower도 cache가 준비된 정상 standby다. leadership을 readiness로 표시하지 않는다 ([ADR 0025](../decisions/0025-leader-lease-follows-operator-id.md) · [ADR 0026](../decisions/0026-readiness-means-cache-synced.md)).

### 순서는 의존이 정한다

**타입 → 생산자 → 소비자 → 통합** 이다. 단순 번호순이 아니다.

```text
계약 타입        contract · control 의 경계 타입
   │             (Decision 이 contract.Role · ApplyMode 를 쓰므로 먼저다)
   ▼
저장             캐시 스토어와 슬롯
   │
   ▼
생산자           워커 골격 → 소스 넷 → resolve · RDS
   │
   ▼
소비자           Snapshot · 조립 · 커서 · 정제
   │
   ▼
통합             틱 펌프 · 코디네이터 · apply
```

### 계약 타입

| | 배치 | 내용 | 읽는 문서 | 잠그는 것 |
|---|---|---|---|---|
| | **B-05** | `contract` — `Role` · `ApplyMode` · `Desired` · `Ack` · `RuntimeSettings` + golden | [contract.md](../contract.md) | wire 가 조용히 안 바뀐다 (E2) |
| | **B-03t** | `control` 경계 타입 — 축 · `WorkerSpec` · `DialTarget` · 번역 타입 | [control.md](../control.md) | control 이 observe 를 import 하지 않는다 (E1) |

| | **B-06t** | `observe` 관측 타입 — 소스 넷이 캐시에 넣는 것 전부 | [observe-discovery.md](../observe-discovery.md) · [observe-probe.md](../observe-probe.md) · [observe-bluegreen-metadata.md](../observe-bluegreen-metadata.md) · [observe-rds.md](../observe-rds.md) · [observe-kube.md](../observe-kube.md) | 캐시가 저장할 것이 먼저 있다 |

**B-05 가 맨 앞이다.** `Decision` 이 `contract.Role` 과 `contract.ApplyMode` 를 쓰므로 그것 없이는 `control` 타입을 옮길 수 없다.

**타입 배치가 셋인 것은 계층이 셋이기 때문이다.** `B-05`·`B-03t`·`B-06t` 가 각각 contract·control·observe 의 타입만 옮기고, 그 뒤 배치들이 그것을 채운다. **타입과 구현을 같은 배치에 두면 소비자가 생산자보다 앞서는 자리가 생긴다** — 캐시(B-06b)가 저장할 타입은 소스 배치(B-07b·c·d)에 있었다.

### 저장과 생산자

| | 배치 | 내용 | 읽는 문서 | 잠그는 것 |
|---|---|---|---|---|
| | B-06a | discovery writer 판정·host 조합 — **순수 함수** | [observe-discovery.md](../observe-discovery.md) | I-1 |
| | B-06b | 캐시 스토어 일곱 + 슬롯 + missing 누적 — **타입은 B-06t 가 냈다** | [observe-cache.md](../observe-cache.md) | 갱신자 하나 · 뜨거운 경로에 락 없음 |
| | B-06c | 워커 골격 — 연결 수명·주기·정지·backoff | [observe-worker.md](../observe-worker.md) | 정지는 동기 (E2) |
| | B-06d | discovery 소스 + 실측 | [observe-discovery.md](../observe-discovery.md) | I-6 (E1) |
| | B-07 | monitor 프로브 소스 + 실측 | [observe-probe.md](../observe-probe.md) | I-6 (E1) |
| | **B-07b** | **Blue/Green 메타데이터 소스** — 연결 둘 · green 우선 | [observe-bluegreen-metadata.md](../observe-bluegreen-metadata.md) | `Capable` 은 연결에 붙는다 |
| | **B-07c** | **RDS 중앙 워커** — 호출률 상한 · `Register`/`Unregister` | [observe-rds.md](../observe-rds.md) · [ADR 0021](../decisions/0021-rds-refresh-is-one-pipeline.md) · [ADR 0022](../decisions/0022-rds-calls-are-rate-limited-not-budgeted.md) | 시도와 성공을 나눠 든다 |
| | **B-07e** | **갱신 당김** — `Refresh(cr, after)` · 전역 직렬 회차 · 요청 합치기 | [observe-rds.md](../observe-rds.md) · [concurrency.md](../concurrency.md) | 두 회차가 동시에 안 돈다 (E2) |
| | **B-07f** | **실패 원자성과 백오프** — 반쪽 그림 금지 · 워커 지수 백오프 · 페이지마다 호출률 | [observe-rds.md](../observe-rds.md) | 실패가 직전 성공을 안 지운다 (E2) |
| | **B-07d** | **Kube informer** — 워크로드·게시물·manager | [observe-kube.md](../observe-kube.md) | 읽기 실패를 부재로 안 읽는다 |
| | B-00 | resolve 루프 + 코디네이터 — `Sync` 전체 spec 비교 | [observe-coordinator.md](../observe-coordinator.md) | spec 이 바뀌면 워커를 갈되 슬롯은 남긴다 |

**B-00 이 생산자 맨 뒤다.** 코디네이터는 워커 골격과 소스 넷이 다 있어야 켜고 끌 것이 생긴다.

### 소비자

| | 배치 | 내용 | 읽는 문서 | 잠그는 것 |
|---|---|---|---|---|
| | B-03b | 커서 — `OpenedAt` · `Receipt` · 전이 쌍 목록 | [control-status.md](../control-status.md) | I-9 (E1) · 커서 강제 여섯 |
| | B-03 | `Snapshot` · `Decision` · **조립** · **양방향 미사용 필드 검사** | [control.md](../control.md) · [observe-assemble.md](../observe-assemble.md) · [boundaries.md](../boundaries.md) | I-9 · ADR 0014 (E1) |
| | B-08 | 정제 — 게이트·주도권·좌표·missing | [evidence.md](../evidence.md) · [gates.md](../gates.md) | I-1 (E2) · I-7 |

### 통합

| | 배치 | 내용 | 읽는 문서 | 잠그는 것 |
|---|---|---|---|---|
| | B-09 | apply 계층 전체 — 병합·렌더·거절·클러스터 쓰기 | [workload.md](../workload.md) · [crd.md](../crd.md) | **I-2 (E1)** · I-3 (E2) |
| | B-04 | 틱 펌프 — 순서 · CR 별 뮤텍스 · `Refresh` 배선 | [reconcile.md](../reconcile.md) | 커밋 실패면 아무것도 안 나간다 |

**B-09 가 B-04 앞이다.** 틱이 `apply.Merge` 와 `apply.ApplyWorkload` 를 부르므로 그것들이 먼저 있어야 한다.

**B-03 은 B-09 를 기다리지 않는다.** 조립이 받는 것은 `control.SpecFacts` 이고 그 타입은 B-03t 가 냈다 — `apply.Merge` 는 그것을 **채우는** 쪽이므로 뒤에 와도 컴파일이 닫힌다 ([boundaries.md](../boundaries.md)).

### 그 위에 얹히는 것

| 배치 | 내용 | 읽는 문서 | 잠그는 것 |
|---|---|---|---|
| B-10 | agent — 세션 A/B/C · 메소드 넷 + `resume` 세대 · Secret · ini/userlist 렌더 · 원자적 쓰기 · `--init` | [agent.md](../agent.md) · [agent-config.md](../agent-config.md) | 파일 멱등과 명령 멱등의 분리 |
| B-11 | acceptance 하네스 — 멱등 케이스 자동 생성 · 실측 fixture 재생 | [../gates.md](../gates.md) · ADR 0016 | **I-5 (E2)** |
| B-12 | 시나리오 `writer` | [writer.md](../writer.md) | 커서 강제 여섯 |
| B-13 | 시나리오 `reader` | [reader.md](../reader.md) | I-11 |
| B-14 | 시나리오 `bluegreen` | [bluegreen.md](../bluegreen.md) | 전이 쌍 목록 |
| B-15a | **벽시계 스케줄러** — cron 파싱·다음 발생 캐시·허가 edge | [concurrency.md](../concurrency.md) 대장 6번 · [ADR 0018](../decisions/0018-cron-is-a-wall-clock-subject.md) | `Snapshot` 이 `UpgradeWindowOpen` 하나만 받는다 (E1) |
| B-15b | rollout 판정 — 시작 조건 · `Initializing`/`Running` · 대상 이미지 · 정책 셋 | [upgrade.md](../upgrade.md) | **이미지 쓰기 권한** · 최신 revision 게이트 |
| B-15c | **Pod 회수** — 안전 규칙 다섯 | [upgrade.md](../upgrade.md) | UID 삭제 · 역할마다 하나는 남긴다 |
| B-16 | 표시 — `status.report` · status 페이지 | [crd.md](../crd.md) · [web.md](../web.md) | `ReportFacts` |

**B-15 가 셋으로 나뉜다.** [upgrade.md](../upgrade.md)가 절 열 개짜리이고 안에 성격이 다른 셋이 들어 있다 — **벽시계 주체 하나**(대장에 등재된다), **rollout 판정**(순수), **Pod 삭제**(파괴적이고 안전 규칙이 다섯이다). 한 배치로 묶으면 읽는 문서가 500줄을 넘고 *"한 배치 = 한 의미 변경"* 도 깨진다.

**B-15a 가 나머지 둘보다 앞이다.** 허가 edge 가 없으면 rollout 이 시작될 자리가 없다.

**B-11 이 시나리오 넷보다 앞이다.** 하네스가 멱등 케이스를 자동 생성해야 하고, 개별 테스트 작성자에게 맡기면 빠뜨린 시나리오가 생기고 빠뜨린 줄도 모른다.

**B-10 이 B-14 앞이다.** Blue/Green acceptance 가 agent 메소드를 실제로 부른다.

---

## 왜 이 순서인가

### 관측이 `Snapshot` 보다 앞이다

설계에 **실측되지 않은 숫자가 남아 있다** — discovery 3s 주기가 충분한지, 프로브 왕복이 100ms 창에 들어오는지.

`Snapshot` 을 먼저 만들면 조립이 관측 타입을 control 모양으로 옮기는데, **실측이 관측 타입을 고치면 조립도 따라 고친다.**

대가는 **소비자 없는 생산자가 잠깐 존재하는 것**이다. 캐시에 쌓이는데 아무도 읽지 않는다. 그래서 B-06·B-07 의 종료 게이트에 **실측값을 그 관측 문서에 기록하는 것**을 넣는다 — 숫자가 나온 자리에 남아야 다음에 그것을 고칠 사람이 근거를 본다.

### B-06 이 넷으로 나뉜다

판정과 저장과 수명은 서로 다른 것이고, 한 배치에 넣으면 읽어야 할 문서가 셋이 된다.

| | 무엇이 새로 정해지나 | 앞 배치가 필요한가 |
|---|---|---|
| a | writer 판정과 host 조합이 코드가 된다 | 아니다. 순수 함수다 |
| b | 갱신자 하나 규칙이 자료구조가 된다 | 아니다 |
| c | 정지의 의미가 코드가 된다 | b — 슬롯에 넘길 것이 있어야 한다 |
| d | 쿼리와 실측 | a·b·c 전부 |

### 코디네이터가 B-06 에 없다

워커가 계획 없이도 켜지고 멈춰야 그 수명을 단독으로 시험할 수 있다. `d` 의 실측이 워커를 직접 켠다.

**대가는 `d` 가 끝나도 operator 가 아직 아무것도 관측하지 않는다는 것이다.** 켜 주는 주체가 B-03 뒤에 오기 때문이다.

**하네스는 `test/live/observe` 이고 k8s 없이 돈다** — operator 도 CR 도 agent 도 없이 Aurora 에 직접 붙는다. 전체 배선을 보는 `test/live/e2e` 는 B-05 뒤에 처음 돈다.

---

## 계획이 B-16 까지인 이유

**그 뒤로도 할 것이 있지만 설계가 없다.** 없는 설계를 배치로 적으면 그것이 곧 틀린 계획이다.

위 배치들은 전부 *"읽는 문서"* 가 채워져 있다. 그것이 설계가 있다는 증거다.

---

## 아직 주인이 없는 강제 장치

[invariants.md](../invariants.md)와 [boundaries.md](../boundaries.md)가 목표 등급을 적어 놨는데 배치가 가져가지 않은 것들이다.

| 규범 | 목표 | 붙을 자리 |
|---|---|---|
| I-1 권위 소스 | E2 | B-08. 소스가 불일치하는 fixture 로 table-driven |
| I-2 client/database routing 분리 | **E1** | B-09. Service 렌더 함수가 topology 타입을 인자로 받지 않게 한다 |
| I-3 topology change 가 rollout 을 만들지 않음 | E2 | B-09. topology 만 다른 두 입력의 `PodTemplateSpec` 이 byte-identical |
| I-5 멱등 | E2 | B-11 |
| I-6 관측 실패는 사실 | **E1** | B-06. `Observe` 의 반환 타입에 `error` 가 없게 한다 |
| apply 절·워커 절·조립 절의 E2 넷 | E2 | 각 층이 생기는 배치 |

---

## 배치 중에 답이 나오는 것

지금 정하면 추측이다. **해당 배치의 종료 게이트가 답을 문서에 적는다.**

### 실측이 필요한 것

| | 어느 배치에서 |
|---|---|
| 연결 유지가 실제로 이득인지 — discovery 왕복 p50 21ms 중 핸드셰이크가 얼마인지 | B-06d |
| 워커 기동·정지 비용 — 타겟이 자주 뜨고 지는 환경에서 goroutine 생성이 문제가 되는지 | B-06c |

**실측값은 그 배치의 종료 게이트에서 해당 문서에 적는다.** 여기 남기지 않는다.

---

## 릴리스 전에 되돌릴 것

| 항목 | 왜 |
|---|---|
| 주석을 영어로 전환 | 지금은 설계를 따라가기 쉽도록 한글로 쓴다. 공개 저장소이므로 릴리스 전에는 영어여야 한다 |
| CRD `description` 도 함께 | `api/v1alpha1/types.go` 주석이 그대로 CRD 로 들어가므로 `kubectl explain` 이 한글을 보여 준다 |
| `spec.pgbouncer` 안내 설명 | 하위 설명을 트림하므로 `kubectl explain pgba.spec.pgbouncer.affinity` 가 비어 보인다. 최상위 타입 주석에 *"하위는 `kubectl explain deployment` 를 보라"* 를 넣는다 |
