# 실행 주체 대장

**이 문서가 답하는 질문**: 어떤 실행 주체가 존재해도 되는가.

장르: 규범 · 수명: 거의 불변

---

## 규칙

> **이 표에 없는 실행 주체는 존재할 수 없다.**

"실행 주체"는 자기 수명을 가진 모든 것이다 — manager runnable, 배경 goroutine, ticker, worker pool, watch loop, informer 위에 얹은 별도 루프.

표의 열을 다 채우지 못하는 주체는 만들지 않는다. 채울 수 없다는 것은 그것이 무엇을 읽고 무엇을 쓰는지 아직 모른다는 뜻이고, 그 상태로 만든 워커가 이 프로젝트를 두 번 망쳤다.

- **강제 등급 목표 E2**: manager에 등록된 runnable 이름 목록이 이 표와 다르면 실패하는 테스트. `internal/guard`의 경계 검사와 같은 발상이다.
- 표를 고치는 것과 코드를 고치는 것은 **같은 커밋**에 들어간다. 문서를 나중에 맞추지 않는다.

---

## 대장

관측 소스는 **넷**이고 각자 별도 워커로 각자 주기로 돈다. 이들을 종합해 상황을 판정하는 **control 틱**이 따로 있다.

모든 주체는 leader에서만 돈다. 비-leader replica에서 워커가 돌면 관측이 중복되고 외부 호출이 배로 늘기 때문이다 — manager leader election에 묶인 runnable로 등록한다 ([ADR 0010](../decisions/0010-ownership-is-declared-not-claimed.md)).

| # | 주체 | 기동 조건 | 주기 | 수집/읽는 것 | 쓰는 곳 | leader | 종료 조건 |
|---|---|---|---|---|---|---|---|
| 1 | SQL discovery | 계획의 `SourceDiscovery`·`TargetDiscovery` | **3s** (기본) | `aurora_replica_status` | 캐시 | 필요 | 계획에서 빠짐 · CR 삭제 · ctx |
| 2 | monitor | 계획의 구독 하나 | **10s** 기본<br/>**1s** B/G 준비모드<br/>**100ms** failover 창 | healthy 판정 · writer 롤 · 읽기 전용 여부 · 인스턴스 이름 · IP/포트 | 캐시 | 필요 | **계획에서 빠짐** → 캐시 항목도 함께 삭제 |
| 3 | bluegreen metadata function | 계획의 `MetadataFunc`<br/>**Blue writer · Green writer 각각** | idle **60s**<br/>prepared **1s**<br/>window **100ms** | `get_blue_green_fast_switchover_metadata()` — endpoint · role · status · update_stamp | 캐시 | 필요 | 계획에서 빠짐 · CR 삭제 |
| 4 | RDS 중앙 워커<br/>**CR별이 아님** | manager 기동<br/>**옵션과 무관** | periodic: operator 옵션<br/>+ **startup 즉시 1회**<br/>immediate: control의 명령, **같은 틱 안 동기** | 리전 벌크 describe — cluster · instance · bluegreen | 캐시 | **필요** | ctx |
| 6 | **벽시계 스케줄러**<br/>agent 업그레이드 cron | manager 기동 | **1s** | `spec.agent.upgradeWindow` cron — 파싱과 다음 발생을 캐시한다 | 없음 — control 틱에 **허가 사건**만 넘긴다 | 필요 | ctx |
| 5 | control 틱 | 스스로 예약 | **1s** 기본 / **100ms** 고속<br/>(간격은 control이 정함) | 캐시 + CR | **CR 전부** · ConfigMap | 필요 | CR 삭제 · ctx |

**벽시계 스케줄러가 6번인 이유는 cron이 상태를 갖기 때문이다.** 조립은 틱의 첫 단계이고 상태가 없어서 파싱 캐시를 둘 자리가 없다 — 매 틱 파싱하게 되고, 100ms 창에서 잘못된 표현식이면 초당 열 번 실패한다. 그리고 허가는 **edge**다: *"다음 허가 시각"*만 넘기면 control이 그 시각 이후 매 틱 허가로 읽는다.

**워커는 캐시에만 쓴다. CR에 쓰는 주체는 control 틱 하나다.**

이유는 셋이다. ① CR 필드 소유를 가를 필요가 없어진다 — 쓰는 주체가 하나다. ② 워커가 CR에 쓰면 watch 이벤트가 발생해 reconcile을 깨우고, 준비모드처럼 1초 주기에서는 **자기가 쓴 것으로 자기를 깨우는 증폭 루프**가 된다. ③ **control이 판단에 실제로 쓴 근거를 phase 커밋과 같은 쓰기에 담을 수 있다** — 별도 주체가 자기 주기로 쓰면 근거와 결정의 시점이 어긋나 "왜 이때 바뀌었는지"를 설명하지 못한다.

재시작을 넘어야 하는 사실(RDS 메타데이터, B/G 매핑)도 control이 쓴다. **값이 바뀌지 않으면 쓰지 않는다.**

**캐시는 잠그지 않는다.** 항목마다 갱신자가 하나이므로 원자적 참조 교체로 끝난다 — 자료구조와 그 근거는 [modules/cache.md](../modules/cache.md)가 소유한다. 여기서 중요한 것은 **항목 간 원자성이 필요하지 않다**는 점뿐이다. 소스마다 관측 시점이 다른 것은 이미 받아들인 전제다.

**워커 주기는 모드에 따라 바뀌고, 모드를 판정하는 것은 워커가 아니라 control이다.** control이 **관측 계획에 주기를 담아** 내보내고 코디네이터가 그 주기로 워커를 돌린다 ([modules/control.md](../modules/control.md)).

**워커가 CR을 되읽어 주기를 맞추지 않는다.** 그러면 관측 계층이 판정 결과를 소비하게 되고, 그것이 옛 구현에서 코디네이터가 `status.blueGreen.phase`를 읽던 자리다. 워커가 스스로 상황을 판단해 주기를 바꾸는 것도 같은 이유로 막는다 ([I-7](../spec/invariants.md#i-7-판단-호출은-하나다)).

**가속은 그 CR의 워커에만 적용된다.** 모드는 CR별로 판정되고 CR별로 게시된다. 전역으로 올리면 CR 수만큼 CPU가 곱해진다 — 한 클러스터의 failover 때문에 나머지 전부가 100ms로 도는 것은 실제로 operator를 무겁게 만든다.

---

## 주체별 주석

아래는 **표 순서대로** 읽는다.

### 2번 monitor

**타겟별로 격리된 별도 워커다.** 인스턴스 하나의 지연이나 실패가 다른 인스턴스 관측을 막지 않는다. 실행 중인 개수는 계획에 따라 변하므로, 이 표는 인스턴스마다 행을 늘리지 않고 **한 행으로 유지한다.**

### 3번 bluegreen 메타데이터 함수

**이것도 타겟별로 격리된 별도 워커다.** Blue writer와 Green writer 양쪽을 **동시 병렬로** 쿼리한다. 함수 지원 여부가 **인스턴스 단위**이기 때문이다 — Blue가 미지원 버전인데 Green이 지원 버전일 수 있다. 어느 한쪽에서만 결과가 나와도 감지된다.

주기가 상황에 따라 셋인 이유는 **`aurora_replica_status()`가 Blue/Green 스위치를 인지하지 못하기 때문**이다. 다른 시나리오는 discovery가 3초마다 알려 주지만 여기는 알려 줄 사람이 없어, 스위치 창에서는 control 틱과 같은 100ms까지 내려간다. 상세는 [../spec/bluegreen.md](../spec/bluegreen.md).

**`spec.topologyPolicy.bluegreen.enabled`가 꺼져 있으면 이 워커는 아예 뜨지 않는다.**

### 4번 RDS 중앙 워커

**이것만 CR별이 아니라 하나다.** 리전 단위 벌크 조회라 CR이 몇 개든 호출 수가 늘지 않는다. 중복 호출을 막아야 하므로 leader에서만 돈다.

> **`bluegreen.enabled`가 꺼져도 이 워커는 뜬다.** 여러 CR이 공유하는 주체이므로 한 CR의 옵션으로 죽일 수 없다 — **Blue/Green describe 체인만 건너뛴다.** 3번과 다른 점이다.

#### RDS 호출 예산 — 토큰 버킷 하나

전역 버킷 하나가 **모든** RDS 호출을 통제한다. 충전율은 operator 옵션이고, 버킷 용량은 충전율의 1~2초분으로 잡아 짧은 burst만 허용한다. periodic이든 immediate든 **호출 1회당 1장**을 차감한다.

- **immediate 우선.** periodic은 여유가 있을 때만 실행한다. immediate는 control 틱이 블로킹된 채 기다리는 요청이고, periodic은 다음 주기에 다시 오면 된다. 반대로 두면 periodic이 immediate를 굶기고 → 캐시가 낡고 → immediate 수요가 더 느는 악순환이 된다
- **periodic은 필요한 장수를 한꺼번에 확보한다.** 중간에 떨어지면 cluster는 새 값인데 instance는 옛 값인 반쪽 스냅샷이 남는다. 확보하지 못하면 이번 주기를 통째로 건너뛴다
- **immediate가 거부되면 지연시키지 않고 즉시 "근거 없음"으로 돌려준다.** 대기시키면 그것이 곧 큐다. 재시도는 다음 틱(100ms)이 알아서 한다 — [I-10](../spec/invariants.md#i-10-근거가-부족하면-판단하지-않는다)이 그동안 기존 구성을 지킨다
- 별도의 최소 간격 파라미터를 두지 않는다. 버킷이 이미 그 일을 한다

**immediate는 periodic 주기를 당기지 않는다.** 두 경로는 결과 캐시만 공유한다.

**동시 요청을 합치지 않는다.** 틱이 CR별로 격리되어 있어 같은 순간에 두 CR의 immediate가 들어오는 것을 조율할 자리가 없다 — 합치려면 대기가 생기고 그것이 곧 큐다 ([ADR 0007](../decisions/0007-rds-central-worker-token-bucket.md)).

### 5번 control 틱

소스들을 종합적으로 보고 상황을 판정해 해당 시나리오로 진입한다.

---

## control 틱 한 번

```text
[조립]  캐시 + CR 을 읽어 Snapshot 하나로 복사한다      <- 주체가 아니다. control 밖이다
[판단]  Decide(Snapshot, now) -> Decision
[보강]  Decision이 RDS를 요구하면 동기로 부르고
        보강된 Snapshot으로 Decide 재실행 (한 틱에 최대 1회)
[커밋]  CR status (커서) 쓰기                          <- 실패하면 여기서 끝난다
[게시]  ConfigMap 쓰기
[관측]  Coordinator.Sync(cr, Decision.Observation)     <- 워커를 켜고 끈다
[예약]  Decision이 정한 간격으로 다음 틱 예약
```

**커밋이 게시보다 먼저다** ([../spec/state.md](../spec/state.md)) — stale 판단이면 `resourceVersion` 충돌로 거부되어 외부 동작까지 가지 않는다.

**`Sync`가 마지막이다.** 커서를 커밋하지 못한 판단으로 워커를 움직이면, **다음 틱이 자기가 시작한 적 없는 관측을 보게 된다.** 계획은 최종 상태형이므로 한 틱 늦어도 다음 틱이 같은 계획을 다시 낸다 ([../modules/control.md](../modules/control.md)).

**게시가 실패해도 `Sync`는 한다.** 워커 집합은 게시 결과가 아니라 **판단의 함수**이고, 관측을 멈추면 다음 판단의 근거가 사라진다.

**조립은 주체가 아니다.** 자기 주기를 갖지 않고 틱의 첫 단계로 실행된다. 조립에 주기가 생기면 control이 조립을 기다리게 되고, 그 지연이 시나리오 진입을 늦춘다.

**조립은 읽기가 아니라 복사다.** 캐시는 워커들이 계속 쓰고 있으므로, Snapshot이 캐시를 참조하면 control이 판단하는 도중에 값이 바뀐다. 앞부분은 옛 값으로 뒷부분은 새 값으로 판정하게 되고, 그건 재현되지 않아 테스트로 잡을 수 없다. **Snapshot은 값 복사본이며 틱 내내 불변이다.**

조립은 캐시와 CR을 읽으므로 순수하지 않다. 그래서 **control 패키지 밖에 있다** — control은 완성된 Snapshot을 인자로 받을 뿐 캐시를 알지 못한다.

**보강은 동기다.** 근거가 없으면 어차피 판단할 수 없으므로 틱을 넘기지 않는다. 비동기로 하면 "요청 발사 → 결과 대기 → 도착 확인"이라는 내구 상태기계가 생기는데, 그게 옛 설계의 queue/channel/gate가 자란 자리다. 대신 **호출은 반드시 짧은 타임아웃을 갖고, 타임아웃은 "근거 없음"으로 처리한다.**

**근거가 없으면 판단하지 않는다.** 모르면 현재 PgBouncer 구성을 건드리지 않는다. 다음 틱들을 돌다 보면 근거가 쌓이고 그때 맞춘다. 모든 소스에 공통이다.

## 이전 설계에서 넘어오지 않는 것

이전 문서에 있던 문장이다.

> RDS API를 위한 장기 queue, completion channel, evidence gate를 만들지 않는다. 허용되는 것은 두 경로뿐이다: leader-only 중앙 주기 워커, 그리고 티켓 승인을 받은 immediate 동기 호출.

이건 설계가 아니라 **흉터**다. 과거 사고를 금지문으로 봉합했고, 금지 목록은 다음 사고 때 또 늘어난다.

**금지문을 옮기지 않는다.** 대신 위 표를 채운다. 표가 채워지면 금지 목록이 필요 없다 — 표에 없으면 존재할 수 없기 때문이다. 그게 E4를 E2로 내리는 것의 실제 의미다.

`대장에 등재` 하나가 `queue 금지 + channel 금지 + gate 금지 + 워커 금지 + …`를 전부 대체한다.
