# agent — PgBouncer 조작 절차

**이 문서가 답하는 질문**: host 변경 메소드는 무엇이고 agent가 그것을 어떻게 실행하는가.

장르: 규범 · 수명: 거의 불변

대응: `internal/agent/` · acceptance 한 묶음 (E2)

**어느 메소드를 고르는지**는 [ADR 0013](../decisions/0013-host-change-is-two-axes.md)이 정한다. 이 문서는 **메소드 넷의 정의와 실행**만 다룬다.

---

## 메소드는 넷이고, 늘지 않는다

```go
type HostChangeMethod string

const (
    Reload                HostChangeMethod = "Reload"
    ReloadKill            HostChangeMethod = "ReloadKill"
    PauseReloadResume     HostChangeMethod = "PauseReloadResume"
    PauseReloadKillResume HostChangeMethod = "PauseReloadKillResume"
)
```

**시나리오는 이 넷 중 하나를 고를 뿐 조작을 조립하지 않는다** (E1). 새 조합이 필요해 보이면 그것은 새 메소드를 추가할 신호이고, 추가하려면 [ADR 0013](../decisions/0013-host-change-is-two-axes.md)의 축이 늘어났다는 뜻이다.

| 시나리오 | 고르는 방법 |
|---|---|
| [reader](../scenarios/reader.md) | **언제나 `Reload`** — 옛 reader도 살아 있다 |
| [writer](../scenarios/writer.md) (failover) | `kill` — **`PAUSE` 경로를 쓰지 않는다** |
| [bluegreen](../scenarios/bluegreen.md) | `kill` × `suspend` |

---

## `PAUSE`는 응답이 오지 않는다

> *"The command will not return before all server connections have been disconnected."* — pgbouncer 문서

**이 한 줄이 나머지 전부를 정한다.** `PAUSE`는 PgBouncer 서버에 **즉시 적용되지만** 명령의 응답은 붙들고 있는 transaction·session이 끝날 때까지 오지 않는다. 오래 걸리면 영원히 오지 않는다.

그래서 `PAUSE`를 보낸 연결로는 아무것도 더 할 수 없고, **조작이 여러 세션에 걸친 절차가 된다.**

## admin 세션은 셋이고 역할이 고정이다

| 세션 | 역할 |
|---|---|
| **A** | `PAUSE` 전용. 응답을 기다리며 점유된다. 장기화하면 **Go 컨텍스트 수준에서 닫아야 할 수 있다** |
| **B** | `RELOAD` · `KILL_CLIENT` · `RESUME` — A가 막혀 있는 동안 진행하는 모든 것 |
| **C** | 모니터링. `SHOW TOTALS`·`SHOW STATE`를 주기마다 읽어 **Pod annotation에 게시** |

**A와 B를 합칠 수 없다.** B가 하는 일이 곧 A를 풀어 주는 일인데, 같은 연결이면 자기가 풀어야 할 `PAUSE` 뒤에서 막힌다. 로그에는 "PAUSE 대기 중"만 남는 **가장 조용한 교착**이다.

C를 따로 두는 이유는 전환 중에도 게시가 끊기지 않아야 하기 때문이다. B에 얹으면 sweep이 도는 동안 관측이 멈춘다.

---

## 넷의 절차

### `Reload`

```text
① 설정 파일의 host 를 바꾼다
② A: RELOAD
```

### `ReloadKill`

```text
① 설정 파일의 host 를 바꾼다
② A: RELOAD
③ B: sweep (아래)
```

### `PauseReloadResume`

```text
① 설정 파일의 host 를 바꾼다
② A: PAUSE                       ← 응답을 기다린다
③ B: RELOAD
   ─── 여기서 세대가 끊긴다 ───
④ 매니저의 오픈 지시를 받고
   A: PAUSE 가 끝났는지 확인. 아직 응답이 없으면 명령을 취소한다
   B: RESUME
```

### `PauseReloadKillResume`

위와 같고 ③ 뒤에 **B: sweep**이 붙는다.

### sweep

```text
SHOW SERVERS  →  close_needed = 1 인 레코드의 ptr
SHOW CLIENTS  →  state = 'active' AND link = <ptr> 인 레코드의 id
KILL_CLIENT <id>   반복
```

---

## 순서의 근거

**`RELOAD`가 `KILL`보다 먼저다.** 두 가지 이유가 겹친다.

- `PAUSE` 동안 요청은 끊기지 않고 **큐에 쌓인다.** 그 큐가 어느 host로 나갈지는 `RELOAD` 시점에 정해지므로, 늦추면 **옛 host를 향한 큐**가 자란다
- `close_needed`는 `RELOAD`가 세우는 표시다. **`RELOAD` 전에는 끊을 대상을 특정할 수 없다**

**server에서 client 방향으로 찾는다.** 반대는 성립하지 않는다 — 실측에서 `close_needed = 1`이면서 `state = idle`인 server 레코드의 **`link`가 비어 있었다.**

**admin 콘솔은 이 경로에 나타나지 않는다.** `database = 'pgbouncer'`인 client는 backend server를 갖지 않아 `link`가 비어 있다. 필터로 막는 것이 아니라 **방향이 막는다** — 그것까지 끊으면 이어서 `RESUME`을 보낼 손을 자른다.

**`state = 'active'`만 끊는다.** `waiting` client는 `PAUSE` 뒤에서 큐에 쌓인 요청이고, **그것을 살려 새 host로 넘기는 것이 `PAUSE`의 목적 전부다.**

`KILL_CLIENT`는 `SHOW CLIENTS`의 **`id`** 를 받는다. `ptr`은 조인 키일 뿐 명령 인자가 아니다.

sweep의 오류는 무시하고 계속 돈다. 이미 사라진 client일 수 있고, 진짜로 막힌 것은 다음 라운드가 다시 잡는다.

---

## `RESUME`은 별도 지시로 온다

`PAUSE`를 건 세대와 `RESUME`을 내는 세대가 **다르다.** agent는 스스로 풀지 않는다 — green writer가 열렸는지는 매니저만 안다 ([../scenarios/bluegreen.md](../scenarios/bluegreen.md)).

**agent 쪽 데드라인을 두지 않는다.** 전환을 언제 포기할지는 창을 소유한 매니저의 판단이고, agent가 아예 응답하지 않으면 `agent.podReclaimTimeout`이 Pod를 회수한다.

`resume` 세대는 설정을 건드리지 않는다. 그래서 **hold 중에 재시작한 Pod는 unpaused로 부팅해 이 절차에 들어오지 않고 ack만 한다.**

### 취소했어도 `RESUME`은 보낸다

취소가 pooler 쪽 pause 상태를 지웠다는 보장이 없다. 이미 풀려 있는데 보내는 것은 무해하고, **안 보내서 멈춘 채 남는 것은 장애다.** 같은 이유로 `PAUSE`를 건 뒤 어느 단계가 실패해도 best-effort `RESUME`을 보낸다.

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestAgent_MethodsAreExactlyFour` | 시나리오가 조작을 조립하지 못한다 |
| `TestAgent_PauseHoldsItsOwnSession` | A와 B를 합치면 교착한다는 것을 재현·방지 |
| `TestAgent_ReloadPrecedesKill` | 큐가 옛 host로 가지 않고, `close_needed`가 세워진 뒤 끊는다 |
| `TestAgent_KillTargetsActiveOnly` | **`waiting` client가 살아남는다** |
| `TestAgent_KillSparesAdminConsole` | admin 콘솔은 경로에 없다 |
| `TestAgent_KillUsesClientID` | `ptr`이 아니라 `id`로 부른다 |
| `TestAgent_ResumeArrivesAsSeparateGeneration` | agent가 스스로 풀지 않는다 |
| `TestAgent_CancelledPauseStillResumes` | 취소했어도 `RESUME`을 보낸다 |
| `TestAgent_FailureAfterPauseAlwaysResumes` | 멈춘 채 남지 않는다 |
| `TestAgent_MonitorSurvivesSwitch` | C 세션의 게시가 전환 중에도 끊기지 않는다 |

---

## 미확정

- **`PAUSE` 취소의 구체 수단** — 쿼리 취소인지 연결 폐기인지. 후자면 A 세션을 다시 여는 비용과 그 사이의 공백을 정해야 한다
- **C 세션이 게시하는 필드** — `SHOW TOTALS`·`SHOW STATE`의 어느 값을 annotation에 올리는지. ack 페이로드와 함께 `spec/contract.md`에서 정한다
- **sweep 간격** — 너무 짧으면 admin 콘솔을 때리고, 길면 `PAUSE`가 늦게 풀린다
