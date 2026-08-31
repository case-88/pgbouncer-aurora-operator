# 결정 기록 (ADR)

**이 문서가 답하는 질문**: 결정을 어떻게 기록하고, 어떻게 바꾸는가.

---

## 규칙

1. **한 번 머지된 ADR은 수정하지 않는다.** 오타 수정도 하지 않는다.
2. 결정이 바뀌면 **새 번호**로 쓰고, 옛 문서의 **상태 줄**만 고친다. 본문은 그대로 둔다. 상태 줄이 유일하게 허용되는 사후 편집이다.

   | 상태 | 뜻 |
   |---|---|
   | `유효` | 지금 이대로 간다 |
   | `범위 한정` | 조건이 붙었다. 무엇까지 유효한지 상태 줄에 적는다 |
   | `Superseded by NNNN` | 새 결정이 대체했다 |

   범위가 붙는 것과 대체되는 것은 다르다. 전자는 아직 유효하고 **언제 무효가 되는지 예고**하는 것이므로, 그 시점이 오기 전에 미리 supersede 하지 않는다.
3. ADR은 **왜**를 기록한다. **무엇을**은 주제 문서가 갖는다. 둘을 섞으면 spec을 고칠 때마다 ADR을 고치고 싶어진다.
4. 100줄을 넘으면 결정이 두 개 이상 섞인 것이다.

오염은 대부분 기존 문장을 고쳐 쓰다가 생긴다. ADR을 불변으로 두는 이유는 정직함이 아니라 **문서가 자기 과거와 싸우지 않게 하기 위해서**다.

## 언제 쓰는가

- 불변식을 추가·삭제할 때
- 어느 문서의 `## 미확정` 항목 하나를 닫을 때
- 이미 있는 결정을 뒤집을 때

배치 안의 일반적인 구현 판단에는 쓰지 않는다. 강제 등급을 올리는 것(E4 → E2)도 ADR 대상이 아니다 — 같은 규범을 더 잘 강제하는 것이지 결정 변경이 아니다.

## 목록

| 번호 | 제목 | 상태 |
|---|---|---|
| [0001](0001-fixed-two-dataplanes.md) | 고정된 두 개의 data plane | **범위 한정** — zone aware 까지 |
| [0002](0002-topology-moves-backend-only.md) | topology 변경은 backend host 교체로만 표현한다 | 유효 |
| [0003](0003-sql-discovery-is-writer-authority.md) | writer 권위는 SQL discovery다 | 유효 |
| [0004](0004-workers-observe-tick-decides.md) | 관측은 별도 워커가, 판단은 self-scheduled 틱이 한다 | **범위 한정** — 0020 |
| [0005](0005-no-evidence-no-action.md) | 근거가 없으면 판단하지 않는다 | 유효 |
| [0006](0006-phase-is-a-transition-cursor.md) | 내구 상태는 전환 커서다 | **범위 한정** — 0023 |
| [0007](0007-rds-central-worker-token-bucket.md) | RDS 호출은 중앙 워커의 토큰 버킷 하나로 통제한다 | **범위 한정** — 0020 · 0022 |
| [0008](0008-control-boundary-is-a-signature.md) | control 경계는 산문이 아니라 시그니처다 | 유효 |
| [0009](0009-reader-pool-is-never-empty.md) | reader 풀은 비지 않는다 | 유효 |
| [0010](0010-ownership-is-declared-not-claimed.md) | CR과 operator의 짝은 선언한다, 경쟁하지 않는다 | 유효 |
| [0011](0011-agent-upgrade-is-a-separate-axis.md) | agent 업그레이드는 별도 축이고, contract가 맞지 않으면 관리하지 않는다 | **범위 한정** — 0018·0019 |
| [0012](0012-connection-handling-is-a-policy.md) | 전환 시 기존 연결을 끊을지는 policy로 고른다 | **0013이 대체** |
| [0013](0013-host-change-is-two-axes.md) | 호스트 변경 조작은 kill 과 suspend 두 축의 합성이다 | 유효 |
| [0014](0014-invalid-spec-is-a-fact.md) | 잘못된 spec은 사실로 담고, 우회 스위치를 두지 않는다 | 유효 |
| [0015](0015-judgment-has-a-priority.md) | 판정에는 우선순위가 있다 | 유효 |
| [0016](0016-recorded-not-authored-fakes.md) | 검증은 네 층이고 fake는 손으로 쓰지 않는다 | 유효 |
| [0017](0017-control-exports-are-four.md) | control 이 export 하는 것은 넷이다 | 유효 |
| [0018](0018-cron-is-a-wall-clock-subject.md) | cron 은 벽시계 주체가 소유한다 | 유효 |
| [0019](0019-contract-mismatch-is-unblocked-by-upgrade-policy.md) | contract 불일치는 업그레이드 정책이 푼다 | 유효 |
| [0020](0020-rds-immediate-is-asynchronous.md) | RDS immediate 은 비동기다 | **0021 이 대체** |
| [0021](0021-rds-refresh-is-one-pipeline.md) | RDS 갱신은 파이프라인 하나다 | 유효 |
| [0022](0022-rds-calls-are-rate-limited-not-budgeted.md) | RDS 호출은 예산이 아니라 호출률로 통제한다 | 유효 |
| [0023](0023-ended-cursor-stays-as-the-record.md) | 끝난 커서는 지우지 않고 종착 기록으로 남는다 | 유효 |
| [0024](0024-telemetry-is-an-operational-contract.md) | telemetry 표면은 처음부터 운영 계약이다 | 유효 |
| [0025](0025-leader-lease-follows-operator-id.md) | leader Lease identity는 operator-id를 따른다 | 유효 |
| [0026](0026-readiness-means-cache-synced.md) | readiness는 cache sync를 뜻한다 | 유효 |
