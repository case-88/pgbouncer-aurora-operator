# Blue/Green 감지

**이 문서가 답하는 질문**: Blue/Green 전환을 어떻게 알아채고 무엇으로 확정하는가.

장르: 규범 · 수명: 거의 불변

전환 **단계**는 `scenarios/bluegreen.md`가 소유한다. 이 문서는 **알아채는 것**까지만 다룬다.

***

## 왜 별도 감지가 필요한가

**`aurora_replica_status()`는 Blue/Green 스위치를 인지하지 못한다.** 다른 토폴로지 변경과 달리 이 전환은 writer 권위 소스([ADR 0003](../decisions/0003-sql-discovery-is-writer-authority.md))에 나타나지 않는다. 그래서 전용 감지 경로가 필요하다.

이것이 감지 주기가 100ms까지 내려가는 이유이기도 하다. 다른 시나리오는 discovery가 3초마다 알려주지만, 여기는 알려 줄 사람이 따로 없다.

***

## 지원 여부는 CR 옵션이다

`spec.topologyPolicy.bluegreen`이 수집과 지원을 켜고 끈다. Blue/Green을 아예 쓰지 않는 환경이 있다.

**꺼도 전환 자체는 된다.** Blue/Green 시나리오가 없어도 writer/reader 시나리오가 결국 새 토폴로지를 따라간다 — 다만 backend 연결이 끊긴 채로 있는 시간이 길어진다. 이 옵션이 사는 이유는 그 시간을 짧게 만드는 것이지, 전환을 가능하게 만드는 것이 아니다.

***

## 주 경로 — 메타데이터 함수

```sql
SELECT id, endpoint, port, role, status, update_stamp, version
FROM get_blue_green_fast_switchover_metadata('<client id>'); -- 인자는 null 혹은 빈값으로 사용 가능하다.
-- role: BLUE_GREEN_DEPLOYMENT_SOURCE | BLUE_GREEN_DEPLOYMENT_TARGET
```

**Blue writer와 Green writer 양쪽을 동시 병렬로** 쿼리한다. 함수 지원 여부가 인스턴스 단위이기 때문이다 — Blue가 미지원 버전인데 Green이 지원 버전일 수 있고, 그 반대도 가능하다. 어느 한쪽에서만 결과가 나와도 감지된다.

### 상태 값은 RDS API와 다르다

함수는 `SWITCHOVER_INITIATED`(임박)와 `SWITCHOVER_IN_POST_PROCESSING`(전환 후 정리)을 준다. **RDS API에는 없는 해상도**다 ([observation.md](observation.md)).

그래서 함수를 못 쓰면 잃는 것이 명확하다 — "곧 시작한다"와 "끝났지만 아직 정리 중"을 구별할 수 없어진다.

### 두 가지 관측을 섞지 않는다

**함수가 있는가**와 **deployment가 있는가**는 다른 질문이고 다른 방법으로 답한다.

```sql
-- ① 함수가 있는가 = 이 인스턴스가 지원 버전인가
SELECT to_regproc('pg_catalog.get_blue_green_fast_switchover_metadata');

-- ② deployment가 있는가 = 실제로 호출해 본다
SELECT * FROM pg_catalog.get_blue_green_fast_switchover_metadata(null);
-- deployment가 없으면 ERROR가 돌아온다. 함수는 멀쩡히 존재한다.
```

**②의 에러는 관측 실패가 아니라 "아직 deployment가 없다"는 사실이다** — [I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)이 말하는 그대로다. 에러로 취급해 호출을 건너뛰면 안 된다.

### 주기는 상황에 따라 셋이다

②를 이 주기로 계속 호출한다.

| 상황 | 주기 | 왜 |
|---|---|---|
| idle — deployment 없음 | **60s** | 계속 호출해야 생성을 알아챈다 |
| prepared — deployment 있음, 스위치 전 | **1s** | 언제 시작될지 모른다 |
| window — 스위치 진행 중 | **100ms** | 여기서 아낀 시간이 곧 연결 차단 시간이다 |

AWS JDBC wrapper가 쓰는 값과 같다.

**idle에서 호출을 멈추면 prepared로 넘어갈 수 없다.** 에러가 결과로 바뀌는 순간이 곧 deployment 생성이고, 그것을 알려 주는 다른 빠른 경로가 없다(RDS periodic도 알 수 있으나 5분이다). "없으니 안 부른다"는 최적화가 감지 자체를 없앤다.

호출 타임아웃은 operator 플래그(`--bluegreen-metadata-func-timeout`)로 공통 적용한다.

***

## 미지원일 때 — 의심 경로

Blue와 Green 양쪽 다 함수를 못 쓰면 아래를 쓴다.

```text
준비 --(Blue writer 쓰기 잠김)--> 의심 --(RDS immediate)--> 확정
```

**의심은 phase가 아니다.** RDS immediate가 같은 틱 안에서 동기로 끝나므로([ADR 0004](../decisions/0004-workers-observe-tick-decides.md)), 의심에서 확정까지 한 틱에 도달한다. [state.md](state.md)의 *"`Started`와* *`Done`이 같은 틱에 끝날 단계는 phase로 만들지 않는다"* 가 그대로 적용된다.

**의심을 CR에 커밋하지 않는다.** immediate가 실패하면 저장하는 대신 다음 틱에 같은 관측에서 다시 재유도한다. 커밋하면 확정 커서와 의심 커서 두 종류가 생기고, 의심이 틀렸을 때 **후퇴가 발생한다** — [ADR 0006](../decisions/0006-phase-is-a-transition-cursor.md)이 금지하는 것이다.

Green writer의 쓰기 개방 여부는 monitor가 수집한다([evidence.md](evidence.md)). 준비 모드에서는 monitor 주기도 함께 올라간다.

***

## 예산은 둘이고 재는 대상이 다르다

| 필드 | 무엇을 재나 | 기준 시각 | 기본 |
|---|---|---|---|
| `switchTimeout` | **관측이 고장났을 때 창을 강제로 닫는 시간** | `Switch`에 들어간 시각 | `2m` |
| `switchResumeTimeout` | **`PAUSE`의 최대 시간** — `Resume`으로 강제 진입시킨다 | `Switch/Done`에 들어간 시각 | `30s` |

**둘의 성격이 다르다.** `switchTimeout`은 *"관측을 못 믿게 됐으니 닫는다"*는 안전장치이고, `switchResumeTimeout`은 *"`PAUSE`를 이보다 오래 붙들지 않는다"*는 전이 타이머다. 만료 시 동작은 [../scenarios/bluegreen.md](../scenarios/bluegreen.md)가 phase별로 정한다.

기본값의 근거는 실측이다 — green writer 개방 **+11.2s**(→ 세 배가 `30s`), 이름 교체 완료 **+35.8s**, green 임시 이름 소멸 **+80~84s**. AWS wrapper가 `switchTimeout` 기본 3분을 쓴다.

### `agent.selfResumeAfter`와의 순서

```text
switchResumeTimeout (30s)  <  agent.selfResumeAfter (1m)  <  query_wait_timeout (120s)
```

**가운데가 왼쪽보다 작으면 안 된다.** agent의 자가 해제가 정상 전환 중에 발동해, 매니저가 green 개방을 검증하지 못한 상태로 트래픽을 흘려보낸다 ([../spec/agent.md](agent.md)).

**오른쪽보다 크면 의미가 없다.** pgbouncer가 큐를 오류로 풀어 버린 뒤에 복구를 시도하게 된다.

### 왜 플래그가 아니라 CR 필드인가

스위치에 걸리는 시간이 워크로드마다 다르고, Aurora 콘솔에서도 스위치 자체에 타임아웃을 지정한다. **클러스터마다 다른 값은 CR 필드이고, 모든 CR에 같은 값은 operator 플래그다** ([operator.md](operator.md)).
