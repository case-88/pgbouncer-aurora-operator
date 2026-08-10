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
| `--operator-id` | 빈 값 | **소유 그룹.** CR의 `spec.operatorID`와 일치할 때만 관리한다. 빈 값도 값이다 ([ADR 0010](decisions/0010-ownership-is-declared-not-claimed.md)) |
| `--watch-namespace` | 전체 | 감시 네임스페이스 제한 |
| `--watch-names` | 전체 | 감시할 CR 이름 목록 |
| `--leader-elect` | true | 같은 배포의 replica 중 하나만 활동 |

**인스턴스 신원은 플래그가 아니다.** 파드 이름을 downward API로 받고, 읽을 수 없으면 랜덤으로 채운다. 소유 판정에 쓰이지 않으며 로그·status 표시용이다.

부하가 문제가 되면 동시성을 조이는 대신 `--watch-namespace`/`--watch-names`로 **operator를 나눈다**.

---

## 틱

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--reconcile-interval` | 1s | 전환이 없을 때의 틱 간격 |
| `--reconcile-fast-interval` | 100ms | 창에서의 틱 간격 |

둘 다 **기본값**이다. 실제 간격은 매 틱 control이 정하고 runtime은 받은 숫자를 쓴다 ([ADR 0004](decisions/0004-workers-observe-tick-decides.md)).

**CR 이 덮어쓰지 않는다.** 이전 초안은 덮어쓸 수 있다고 적었는데 **대응하는 CRD 필드가 없다** — 없는 표면을 문서가 약속하고 있었다. 클러스터마다 다른 틱이 필요해지면 그때 `crd.md` 와 함께 더한다.

### 주기 플래그는 규칙이 하나다

```text
--<대상>-interval             평상시
--<대상>-prepared-interval    Blue/Green 준비모드
--<대상>-fast-interval        창
```

**모드 접미가 셋뿐이고 대상마다 같은 이름을 쓴다.** 대상이 앞이므로 `--help` 가 알파벳순으로 뽑아도 같은 대상끼리 모인다.

**모드가 없는 대상도 있다.** `--discovery-interval` 은 창에서도 안 올라간다 — 새 topology 가 +6.2s 에 보이므로 더 조여도 Aurora 가 더 일찍 알려 주지 않는다.

**플래그가 아예 없는 대상도 있다.** resolve 루프는 **1s 고정**이다 — Aurora DNS zone TTL 이 5초라 더 빨리 돌려도 같은 답이 나오고, 5s 로 두면 최악 5초를 잃는다. 그 사이에서 사람이 고를 것이 없다 ([concurrency.md](concurrency.md) 대장 7번).

---

## 관측 주기와 타임아웃

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--discovery-interval` | 3s | `aurora_replica_status()` 주기 |
| **`--postgres-timeout`** | **1.5s** | **사이클 하나를 덮는다.** discovery·monitor·B/G 메타데이터 셋 다 |
| `--postgres-connect-interval` | 600s | **관측 연결 하나를 얼마나 오래 쓰나.** discovery·monitor·B/G 메타데이터 셋 다. 만료되면 즉시 재연결 |
| `--monitor-interval` | 10s | 살아 있는 연결에 `transaction_read_only` 를 묻는 주기 |
| `--monitor-prepared-interval` | 1s | Blue/Green 준비모드 |
| `--monitor-fast-interval` | 100ms | 창 |

어느 주기를 쓸지는 control의 판정이다. 플래그는 각 모드의 값만 정한다.

**`--postgres-timeout` 하나가 셋을 덮는다.** discovery·monitor·Blue/Green 메타데이터 함수는 **연결과 쿼리 구조가 같으므로** 예산을 따로 둘 이유가 없다. 손잡이가 셋이면 셋이 어긋난 채로 운영되고, 어느 것이 먼저 터지는지가 설정에 좌우된다.

**소스가 아니라 사이클을 덮는다.** 연결이 필요하면 그것까지 포함해 하나의 예산이다 — 연결과 쿼리에 따로 걸면 최악이 두 배가 되고, 그것이 곧 discovery 주기 전부다 ([observe-worker.md](observe-worker.md)).

**RDS 만 자기 타임아웃을 갖는다.** HTTP API 이고 왕복이 ~1초라 성격이 다르다 (아래).

**기본값 1.5초는 실측이다.** 같은 VPC 안에서 정상 왕복이 p50 21ms · p95 32ms이고, **닿지 않는 대상은 약 1.3초에 스스로 실패한다.** 1.5초는 그 바로 위라 자연 실패를 자르지 않으면서, 매달리는 대상(강등 중 인스턴스)을 100ms 창이 감당할 수 있는 시간에 끊는다.

**`--postgres-connect-interval` 은 낡은 것을 붙들고 있는 창을 자른다.** 오래된 연결은 인스턴스가 다른 IP로 떠도 옛 IP를, Secret이 rotate돼도 옛 비밀번호를 계속 쓴다. 둘 다 조용해서 관측이 실패로 알려 주지 않는다 ([observe-worker.md](observe-worker.md)).

**손잡이가 하나로 줄었다.** 이전 초안은 확인 주기와 연결 수명을 따로 뒀고, 둘의 관계를 읽는 사람이 머리로 합성해야 했다.

**셋이 같은 값을 쓴다.** 이 수명이 자르는 창은 **DNS 변경과 Secret rotation** 이고 그것은 소스와 무관하다 — 소스마다 다르게 둘 근거가 없고, 손잡이만 셋이 된다.

**600 초는 운영값이다.** ProxySQL 의 같은 성질 기본값이 120 초인데 그보다 넉넉하게 잡은 값이고, **프로덕션에서 그대로 쓰고 있다.** 120 초로 내려도 무방하다 — 짧을수록 낡은 것을 붙드는 창이 줄고 재연결 비용만 는다.

**만료에 지터를 준다.** 멤버들이 같은 순간에 몰려 재연결하지 않게 한다.

**재연결 실패는 backoff 를 탄다.** 죽은 대상을 쉬지 않고 두드리지 않게 지수적으로 늘리고 jitter 를 준다 ([observe-worker.md](observe-worker.md)).

**discovery 주기는 창 안에서도 올라가지 않는다.** 새 topology는 +6.2s에 보이고 3s 주기면 최악 +9.2s에 잡으므로, 더 조여도 Aurora가 더 일찍 알려 주지 않는다.

### Blue/Green 메타데이터 함수

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--bluegreen-metadata-func` | `pg_catalog.get_blue_green_fast_switchover_metadata` | 찾을 함수 이름 |
| `--bluegreen-metadata-func-interval` | 60s | deployment 없을 때 |
| `--bluegreen-metadata-func-prepared-interval` | 1s | deployment 있고 스위치 전 |
| `--bluegreen-metadata-func-fast-interval` | 100ms | 스위치 진행 중 |

주기 값은 AWS JDBC wrapper와 같다. 근거는 [bluegreen.md](bluegreen.md).

**함수 이름이 플래그인 이유는 둘이다.** AWS가 이름을 바꾸면 operator 재배포 없이 넘길 자리가 필요하고, **없는 이름을 넣으면 미지원 환경이 재현된다** — `to_regproc`가 NULL을 돌려주므로 지원 버전이 아닐 때와 관측상 같아진다.

미지원 경로(의심 → RDS 갱신 당김 → `Suspect` 커서)는 **함수가 있는 환경에서는 다른 방법으로 재현할 수 없다.** `REVOKE`는 듣지 않는다 — `pg_catalog`의 이 함수는 `PUBLIC`에 `EXECUTE`가 있어 특정 role에서 빼도 그 그랜트가 남는다.

**CR 필드로 두지 않는다.** 사용자가 정할 값이 아니고, 모든 CR에 같다 ([crd.md](crd.md)).

### RDS API

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--rds-api-region` | SDK 기본 | 모든 RDS 호출의 리전 |
| `--rds-api-interval` | 5m | periodic 벌크 describe 주기 |
| `--rds-api-timeout` | 1.5s | 호출당 타임아웃 |
| `--rds-api-per-second` | 10 | **describe 호출률 상한.** 주기든 당김이든 HTTP 왕복마다 센다 |

**burst 를 허용하지 않는다.** 용량 플래그를 따로 두지 않는다 — 파라미터가 둘이면 상호작용을 설명해야 하고 아무도 튜닝하지 못한다 ([ADR 0022](decisions/0022-rds-calls-are-rate-limited-not-budgeted.md)).

상한에 걸리면 **거부하지 않고 기다렸다 계속한다.** 회차가 조금 길어질 뿐 반쪽 스냅샷이 남지 않는다 — 페이지 수는 응답을 받아야 알기 때문에 미리 확보해 두는 것이 애초에 불가능하다.

---

## 서빙과 로그

| 플래그 | 기본 | 의미 |
|---|---|---|
| `--workers` | 4 | `MaxConcurrentReconciles` |
| `--metrics-bind-address` | `:8080` | |
| `--health-probe-bind-address` | `:8081` | |
| `--status-refresh-interval` | 5s | status 페이지 스냅샷 주기 ([web.md](web.md)) |
| `--log-format` | plain | `plain` \| `json` |
| `--log-development` | false | V(1) 진단 로그 |

---

## 두지 않는 플래그

| 없앤 것 | 왜 |
|---|---|
| `--base-interval` | 중앙 스케줄러가 due CR을 큐잉하던 값. 틱이 CR별 self-scheduled로 바뀌어 자리가 없다 |
| `--claim-ttl` · `--claim-renew` · `--leader-election-id` | Lease claim을 두지 않는다 ([ADR 0010](decisions/0010-ownership-is-declared-not-claimed.md)) |
| `--max-workers` | 관측 동시성을 조이면 프로브가 큐잉되고 감지가 늦어진다. 연결 계층에서는 감지 지연이 부하보다 비싸다. 자원 상한은 파드 리소스 제한으로 건다 |
| `--rds-api-bluegreen-interval` | periodic 하나로 합쳤다 |
| `--rds-api-immediate-per-second` | 갱신 경로가 하나뿐이라 나눌 것이 없다 |
| `--writer-change-timeout` | **AWS 가 failover 소요를 사용자에게 묻지 않는다.** 실측 8.8~13.7s 를 30s 상수가 전부 덮는다 ([crd.md](crd.md)) |

---

## 시간 파라미터의 접미사 규칙

전부 `metav1.Duration`이고, **의미에 따라 접미사가 다르다.**

| 접미사 | 의미 | 예 |
|---|---|---|
| `...After` | **이 상태가 이만큼 지속되면 판정한다** | `unhealthyAfter` · `missingAfter` · `selfResumeAfter` |
| `...Timeout` | **이만큼 지나면 포기한다** | `switchTimeout` · `podReclaimTimeout` |

`...Time`은 쓰지 않는다 — k8s에서 그 접미사는 `metav1.Time`(시각)이고, duration에 붙이면 `2026-07-30T02:48:54Z`를 기대하는 사용자가 `30s`로 거부당한다.

**접미사를 하나로 통일하는 것이 목표가 아니다.** 판정 임계와 포기 상한은 다른 것이고, 같은 접미사로 묶으면 그 구분이 사라진다.

