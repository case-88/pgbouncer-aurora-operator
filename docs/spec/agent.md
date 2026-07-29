# agent — PgBouncer 조작 절차

**이 문서가 답하는 질문**: agent는 게시를 받아 PgBouncer에 무엇을 어떤 순서로 하는가.

장르: 규범 · 수명: 거의 불변 · 분량 상한 150줄

대응: `internal/agent/` · acceptance 한 묶음 (E2)

무엇을 끊을지 **고르는 정책**은 [../decisions/0012-connection-handling-is-a-policy.md](../decisions/0012-connection-handling-is-a-policy.md)가 정한다. 이 문서는 **어떻게 실행하는가**만 다룬다.

---

## `PAUSE`는 블로킹이다

> *"The command will not return before all server connections have been disconnected."* — pgbouncer 문서

**이 한 줄이 이 문서의 존재 이유다.** `PAUSE`를 보낸 연결은 모든 server 연결이 끊길 때까지 답을 받지 못한다. 그리고 붙들려 있는 client가 스스로 끝내지 않으면 **영원히 안 끝난다.**

그래서 `PAUSE`를 끝내는 것은 `PAUSE` 자신이 아니라 **다른 세션에서 날리는 `KILL_CLIENT`** 다.

```text
세션 A   PAUSE ─────────────────────(블로킹)─────────────▶ 반환
세션 B         SHOW CLIENTS → KILL_CLIENT → 반복 ↗
```

**`PAUSE`-그다음-`KILL`이 아니다.** 순차로 쓰면 `KILL`에 절대 도달하지 못한다.

## admin 연결은 최소 셋이다

| 연결 | 용도 |
|---|---|
| 1 | `PAUSE`가 블로킹하는 동안 점유 |
| 2 | sweep — `SHOW CLIENTS` · `KILL_CLIENT` |
| 3 | 주기 점검(`SHOW DATABASES`)이 굶지 않도록 |

**둘 이하면 sweep이 `PAUSE` 뒤에서 굶고, 그러면 자기가 풀어야 할 `PAUSE`에 스스로 막힌다.** 이것이 이 프로젝트에서 가장 조용한 교착이다 — 로그에는 "PAUSE 대기 중"만 남는다.

`RESUME`도 free 연결에서 나간다. `PAUSE`가 아직 다른 연결을 붙들고 있어도 비상 해제가 되어야 하기 때문이다.

---

## sweep은 `active`만 죽인다

```text
SHOW CLIENTS  →  state = 'active'  AND  database <> 'pgbouncer'  →  그 행의 id
KILL_CLIENT <id>
```

**`waiting` client는 절대 죽이지 않는다.** 그들이 바로 `PAUSE` 뒤에서 큐에 쌓인 요청이고, **그것을 살려서 새 host로 넘기는 것이 `PAUSE`의 목적 전부다.** 여기서 `waiting`을 죽이면 전환을 매끄럽게 하려고 한 일이 곧 장애가 된다.

`database <> 'pgbouncer'`는 admin 콘솔이다. 그것까지 끊으면 **이어서 `RESUME`을 보낼 손을 자른다.**

`KILL_CLIENT`는 `SHOW CLIENTS`의 **`id`** 를 받는다. `ptr`은 조인 키일 뿐 명령 인자가 아니다.

sweep의 오류는 무시하고 계속 돈다. 이미 사라진 client일 수 있고, 진짜로 막힌 것은 다음 라운드가 다시 잡는다.

### `KILL_CLIENT`가 없는 pooler

`KILL_CLIENT`는 **PgBouncer 1.24+** 다. `SHOW VERSION`으로 한 번 판정하고 모르면 있다고 본다 — 없는데 시도하면 client별 오류가 날 뿐이고, 아래 last resort가 정리한다.

| | 하는 일 |
|---|---|
| 1.24+ | `active`만 골라 끊는다 |
| 그 이하 | sweep을 건너뛰고 자연 드레인. **T1에 bare `KILL`** |

bare `KILL`은 그 데이터베이스의 **모든** 연결을 끊으므로 `waiting` client까지 희생된다. **1.24+ 에서는 절대 쓰지 않는다.**

---

## 데드라인은 둘이다

| | 무엇을 재나 | 넘기면 |
|---|---|---|
| **T1** | pause phase 전체(드레인 + sweep) | 구 pooler는 bare `KILL`로 격상 |
| **hard** | 모든 admin 명령 포함 | **오류 ack** — generation을 미적용으로 남긴다 |

hard가 T1보다 커야 한다. hard가 트리거되면 그 세대는 적용되지 않은 채로 남고, **operator가 Pod 회수로 받는다**(`podReclaimTimeout`).

**두 값은 CR 필드가 아니다.** 전환의 시간 예산은 `spec.discovery.bluegreen`의 `switchTimeout`/`switchResumeTimeout` 하나뿐이고, operator가 그 예산에서 남은 몫을 계산해 contract에 실어 보낸다. agent가 별도 예산을 갖게 하면 **어느 쪽이 먼저 터지는지가 설정에 좌우된다** ([ADR 0012](../decisions/0012-connection-handling-is-a-policy.md)).

**드레인 유예는 없다 — 즉시 sweep을 시작한다.** `PAUSE` 자체가 이미 진행 중 작업을 기다리므로, 그 앞에 유예를 두면 같은 대기를 두 번 만든다.

---

## apply 모드

| 모드 | 절차 |
|---|---|
| `reload` | 설정 쓰기 → `RELOAD` |
| `switch` | **pause phase** → 설정 쓰기 → `RELOAD` → `RESUME` |
| `hold` | **pause phase** → 설정 쓰기 → `RELOAD` → **`RESUME` 없음** |
| `resume` | 설정을 건드리지 않고 `RESUME`만 |

**`RELOAD`는 pause phase가 끝난 직후다.** `PAUSE` 동안 쌓인 요청이 어느 host로 갈지는 `RELOAD` 시점에 정해지므로 늦출수록 잘못된 큐가 자란다.

`hold`가 `RESUME`을 안 하는 이유는 green writer가 아직 안 열렸기 때문이다. operator가 나중에 `resume` generation으로 푼다 ([../scenarios/bluegreen.md](../scenarios/bluegreen.md)).

`resume`은 설정을 건드리지 않으므로, **hold 중에 재시작한 Pod는 unpaused로 부팅해 여기 들어오지 않고 ack만 한다.**

### 중간에 실패하면 반드시 푼다

pause phase 뒤 어느 단계가 실패해도 **best-effort `RESUME`을 보낸다.** 그러지 않으면 PgBouncer가 멈춘 채 남는다 — `Switch/Done`이 유일하게 "걸어 놓은 상태"인 것과 같은 이유다.

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestAgent_PauseRunsOnItsOwnConnection` | 연결 둘 이하면 교착한다는 것을 재현·방지 |
| `TestAgent_SweepKillsActiveOnly` | **`waiting` client가 살아남는다** |
| `TestAgent_SweepSparesAdminConsole` | `database = 'pgbouncer'`는 건드리지 않는다 |
| `TestAgent_LegacyPoolerUsesBareKillAtT1` | 1.24 미만 경로 |
| `TestAgent_ModernPoolerNeverUsesBareKill` | 1.24+ 는 `waiting`을 희생하지 않는다 |
| `TestAgent_HardDeadlineAcksError` | 미적용으로 남기고 오류 ack |
| `TestAgent_ReloadFollowsPauseImmediately` | 순서 |
| `TestAgent_HoldSkipsResume` | `hold`는 걸어 둔다 |
| `TestAgent_FailureAfterPauseAlwaysResumes` | 멈춘 채 남지 않는다 |

---

## 미확정

- **`switchTimeout`에서 T1·hard를 어떻게 쪼개는가** — 남은 예산을 어떤 비율로 나눌지, 아니면 T1을 고정값으로 둘지
- **sweep 간격** — 너무 짧으면 admin 콘솔을 때리고, 길면 `PAUSE`가 늦게 풀린다
