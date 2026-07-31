# operator 설정

**이 문서가 답하는 질문**: 무엇이 operator 플래그이고 무엇이 CR 필드인가.

장르: 규범 · 수명: 플래그 추가·삭제 시

---

## 가르는 기준 하나

> **모든 CR에 같은 값이면 플래그, 클러스터마다 다른 값이면 CR 필드다.**

주기·타임아웃·동시성은 운영 환경의 성질이지 클러스터의 성질이 아니다. 그래서 플래그다. 반대로 Blue/Green 스위치 타임아웃은 워크로드마다 달라 CR 필드다 ([bluegreen.md](bluegreen.md)).

이 기준을 어기면 같은 값을 CR마다 반복해 적게 되거나, 클러스터마다 달라야 할 값을 전역으로 강제하게 된다.

---

## 신원과 범위

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--operator-id` | 빈 값 | **소유 그룹.** CR의 `spec.operatorID`와 일치할 때만 관리한다. 빈 값도 값이다 ([ADR 0010](../decisions/0010-ownership-is-declared-not-claimed.md)) |
| `--watch-namespace` | 전체 | 감시 네임스페이스 제한 |
| `--watch-names` | 전체 | 감시할 CR 이름 목록 |
| `--leader-elect` | true | 같은 배포의 replica 중 하나만 활동 |

**인스턴스 신원은 플래그가 아니다.** 파드 이름을 downward API로 받고, 읽을 수 없으면 랜덤으로 채운다. 소유 판정에 쓰이지 않으며 로그·status 표시용이다.

부하가 문제가 되면 동시성을 조이는 대신 `--watch-namespace`/`--watch-names`로 **operator를 나눈다**.

---

## 틱

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--stable-tick` | 1s | 전환이 없을 때의 control 틱 간격 |
| `--fast-tick` | 100ms | 전환 중 간격 |

둘 다 **기본값**이다. 실제 간격은 매 틱 control이 정하고 runtime은 받은 숫자를 쓴다 ([ADR 0004](../decisions/0004-workers-observe-tick-decides.md)). CR이 덮어쓸 수 있다.

---

## 관측 주기와 타임아웃

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--discovery-interval` | 3s | `aurora_replica_status()` 주기 |
| `--discovery-timeout` | 1.5s | 시도당 타임아웃 |
| `--monitor-interval` | 10s | 백엔드 직접 프로브 주기 |
| `--monitor-fast-interval` | 100ms | failover 창 안에서의 프로브 주기 |
| `--monitor-timeout` | 1.5s | 프로브당 타임아웃 |
| `--conn-max-lifetime` | 15m | **관측 연결의 최대 수명.** discovery·monitor·메타데이터 셋 다 |

어느 주기를 쓸지는 control의 판정이다. 플래그는 각 모드의 값만 정한다.

**타임아웃 기본값이 1.5초인 이유는 실측이다.** 같은 VPC 안에서 정상 왕복이 p50 21ms · p95 32ms이고, **닿지 않는 대상은 약 1.3초에 스스로 실패한다.** 1.5초는 그 바로 위라 자연 실패를 자르지 않으면서, 매달리는 대상(강등 중 인스턴스)을 100ms 창이 감당할 수 있는 시간에 끊는다.

**`--conn-max-lifetime`은 낡은 것을 붙들고 있는 창을 자른다.** 오래된 연결은 인스턴스가 다른 IP로 떠도 옛 IP를, Secret이 rotate돼도 옛 비밀번호를 계속 쓴다. 둘 다 조용해서 관측이 실패로 알려 주지 않는다 ([../modules/observe-worker.md](../modules/observe-worker.md)).

**discovery 주기는 창 안에서도 올라가지 않는다.** 새 topology는 +6.2s에 보이고 3s 주기면 최악 +9.2s에 잡으므로, 더 조여도 Aurora가 더 일찍 알려 주지 않는다.

### Blue/Green 메타데이터 함수

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--bluegreen-metadata-func` | `pg_catalog.get_blue_green_fast_switchover_metadata` | 찾을 함수 이름 |
| `--bluegreen-metadata-func-timeout` | 1.5s | 호출당 타임아웃 |
| `--bluegreen-metadata-func-idle-interval` | 60s | deployment 없을 때 |
| `--bluegreen-metadata-func-prepared-interval` | 1s | deployment 있고 스위치 전 |
| `--bluegreen-metadata-func-window-interval` | 100ms | 스위치 진행 중 |

주기 값은 AWS JDBC wrapper와 같다. 근거는 [bluegreen.md](bluegreen.md).

**함수 이름이 플래그인 이유는 둘이다.** AWS가 이름을 바꾸면 operator 재배포 없이 넘길 자리가 필요하고, **없는 이름을 넣으면 미지원 환경이 재현된다** — `to_regproc`가 NULL을 돌려주므로 지원 버전이 아닐 때와 관측상 같아진다.

미지원 경로(의심 → RDS immediate → `Suspect` 커서)는 **함수가 있는 환경에서는 다른 방법으로 재현할 수 없다.** `REVOKE`는 듣지 않는다 — `pg_catalog`의 이 함수는 `PUBLIC`에 `EXECUTE`가 있어 특정 role에서 빼도 그 그랜트가 남는다.

**CR 필드로 두지 않는다.** 사용자가 정할 값이 아니고, 모든 CR에 같다 ([crd.md](crd.md)).

### RDS API

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--rds-api-region` | SDK 기본 | 모든 RDS 호출의 리전 |
| `--rds-api-interval` | 5m | periodic 벌크 describe 주기 |
| `--rds-api-timeout` | 1.5s | 호출당 타임아웃 |
| `--rds-api-per-second` | 10 | **토큰 버킷 충전율.** periodic·immediate 모두 호출 1회당 1장 |

버킷 용량은 충전율에서 유도한다(1~2초분). 별도 플래그를 두지 않는다 — 파라미터가 둘이면 상호작용을 설명해야 하고 아무도 튜닝하지 못한다 ([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)).

cluster·instance·bluegreen describe는 **한 주기에 한꺼번에** 돈다. 중간에 토큰이 떨어져 반쪽 스냅샷이 남는 것을 막기 위해 필요한 장수를 미리 확보한다.

---

## 서빙과 로그

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--workers` | 4 | `MaxConcurrentReconciles` |
| `--metrics-bind-address` | `:8080` | |
| `--health-probe-bind-address` | `:8081` | |
| `--status-refresh-interval` | — | status 페이지 스냅샷 주기 |
| `--log-format` | plain | `plain` \| `json` |
| `--log-development` | false | V(1) 진단 로그 |

---

## 두지 않는 플래그

| 없앤 것 | 왜 |
|---|---|
| `--base-interval` | 중앙 스케줄러가 due CR을 큐잉하던 값. 틱이 CR별 self-scheduled로 바뀌어 자리가 없다 |
| `--claim-ttl` · `--claim-renew` · `--leader-election-id` | Lease claim을 두지 않는다 ([ADR 0010](../decisions/0010-ownership-is-declared-not-claimed.md)) |
| `--max-workers` | 관측 동시성을 조이면 프로브가 큐잉되고 감지가 늦어진다. 연결 계층에서는 감지 지연이 부하보다 비싸다. 자원 상한은 파드 리소스 제한으로 건다 |
| `--rds-api-bluegreen-interval` | periodic 하나로 합쳤다 |
| `--rds-api-immediate-per-second` | 토큰 버킷 하나가 periodic과 immediate를 함께 통제한다 |

---

## 시간 파라미터의 접미사 규칙

전부 `metav1.Duration`이고, **의미에 따라 접미사가 다르다.**

| 접미사 | 의미 | 예 |
|---|---|---|
| `...After` | **이 상태가 이만큼 지속되면 판정한다** | `unhealthyAfter` · `missingAfter` · `selfResumeAfter` |
| `...Timeout` | **이만큼 지나면 포기한다** | `switchTimeout` · `podReclaimTimeout` |

`...Time`은 쓰지 않는다 — k8s에서 그 접미사는 `metav1.Time`(시각)이고, duration에 붙이면 `2026-07-30T02:48:54Z`를 기대하는 사용자가 `30s`로 거부당한다.

**접미사를 하나로 통일하는 것이 목표가 아니다.** 판정 임계와 포기 상한은 다른 것이고, 같은 접미사로 묶으면 그 구분이 사라진다.

