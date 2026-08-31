# 0011. agent 업그레이드는 별도 축이고, contract가 맞지 않으면 관리하지 않는다

> **부분 Superseded** — cron 소유권은 [ADR 0018](0018-cron-is-a-wall-clock-subject.md)이, *"contract 가 맞지 않으면 관리하지 않는다"* 는 [ADR 0019](0019-contract-mismatch-is-unblocked-by-upgrade-policy.md)가 대체한다. 업그레이드가 별도 축이라는 결정은 유효하다.

날짜: 2026-07-29 · 상태: **범위 한정** — 두 커서는 독립이지만 **진입 타이밍은 전환에 양보한다** ([0015](0015-judgment-has-a-priority.md))

## 맥락

agent는 PgBouncer Deployment의 init container이자 sidecar다. 이미지는 CR이 지정하거나, 비워 두면 operator가 자기 이미지에 맞춘다. 관리 중인 CR의 agent 이미지가 낡으면 operator가 업그레이드한다.

정책은 셋이다 — `none`(그대로 둔다), `rollout`(Deployment를 패치해 롤아웃), `smart`(reader 먼저, 끝나면 writer). cron 창을 지정하면 그 시점에만 수행하고 그전까지는 `none`처럼 둔다.

**이미지가 달라도 그대로 둘 수 있는 이유는 contract 버전이 있기 때문이다.** 낡은 agent라도 계약이 호환되면 정상 동작한다.

## 결정

**agent 업그레이드는 topology 전환과 별도 축이다.** status에 `transition`과 나란히 `upgrade`를 둔다.

Aurora가 일으킨 사건이 아니라 **operator 자신의 배포 작업**이고, 진입 조건도 관측이 아니라 시각이다. `smart`가 순서를 가지므로 이쪽도 phase/step을 갖는 커서다.

**cron 때문에 벽시계 틱을 따로 두지 않는다.** control 틱이 이미 매초 `now`를 받으므로 정밀도는 충분하다. cron 문자열 파싱은 조립이 맡아 **"다음 허가 시각"** 하나로 환산하고, control은 `now`와 비교만 한다 — 그래야 순수성이 유지된다([I-8](../invariants.md#i-8-control은-비결정성을-직접-부르지-않는다)).

**업그레이드 중 reconcile을 차단하지 않는다.** [ADR 0002](0002-topology-moves-backend-only.md)가 topology는 ConfigMap으로, Pod spec 변경은 Deployment로 갈라 놓았으므로 두 경로가 겹치지 않는다.

**contract 버전이 호환되지 않는 agent는 관리하지 않는다.** 로그를 한 번 남기고 그 CR을 그대로 둔다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| 업그레이드를 `transition` 커서에 합침 | 축이 다르다. 합치면 failover가 진행 중일 때 cron 창을 놓치거나, 반대로 업그레이드가 topology 대응을 막는다 |
| cron 평가용 벽시계 틱을 따로 둠 | 실행 주체가 하나 늘어난다. control 틱이 매초 도는데 1초 정밀도면 cron에 차고 넘친다. 대장에 행을 추가할 근거가 없다 |
| control이 cron을 직접 파싱 | 파싱 자체는 결정적이지만 표현식·타임존 해석이 판단 안으로 들어온다. "다음 허가 시각" 하나로 환산해 넘기면 control은 비교만 하면 된다 |
| 업그레이드 중 reconcile 차단 | 그동안 topology 변경을 놓친다. 차단이 필요했을 이유(롤아웃 중 Deployment 재패치)는 ADR 0002가 이미 없앴다 |
| 비호환 agent를 강제 업그레이드 | 계약이 안 맞는 상대에게 desired를 게시하는 것이 되고, 그 결과를 예측할 수 없다. 그대로 두면 최소한 지금 동작은 유지된다 |
| 비호환을 조용히 무시 | 운영자가 왜 아무 일도 안 일어나는지 알 수 없다. 로그 한 번과 condition으로 드러낸다 |

## 결과

- **강제하는 것**: `status.upgrade`는 `status.transition`과 독립적으로 전진한다. 두 축이 서로를 막지 않는다
- **포기한 것**: 비호환 CR은 operator가 손대지 않으므로, 사용자가 로그나 condition을 보지 않으면 방치된 것을 모를 수 있다
- **틀렸다는 신호**: 업그레이드 롤아웃과 topology 전환이 실제로 서로를 방해하는 사례가 나올 때. 그것은 두 축을 합칠 신호가 아니라 **ADR 0002의 경계가 어딘가에서 새고 있다는 신호**다
