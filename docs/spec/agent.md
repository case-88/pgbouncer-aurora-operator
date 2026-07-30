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

### 그 연결은 명령의 영수증일 뿐이다

> **`PAUSE`는 보내는 순간 PgBouncer process에 접수된다.** 우리 쪽 연결을 버려도 pause 상태는 그대로다.

이 사실이 설계를 정한다. 응답을 못 받는 연결을 **취소하려 하지 않고 버린다.** 되돌릴 수 없는 명령의 영수증을 붙들고 관리할 이유가 없다.

```text
dial        짧은 타임아웃      연결이 안 되면 그 조작은 실패다
PAUSE 명령  타임아웃 없음      포기 시점은 매니저가 정한다
버리기      즉시 · 무조건      ctx 취소 + TCP close 를 둘 다 한다
```

**`PAUSE`에 명령 타임아웃을 걸지 않는다.** 걸면 agent가 임의로 전환을 포기하는 것이고, 그 판단은 창을 소유한 매니저의 것이다.

**`ctx` 취소만으로는 부족하다.** 드라이버는 PostgreSQL `CancelRequest`를 보내지만 **pgbouncer admin 콘솔이 그것을 존중한다는 보장이 없다.** 그래서 밑단 TCP를 직접 닫는다 — 그것이 유일하게 확실한 탈출구다.

```go
// A 세션은 조작마다 새로 열고 끝나면 버린다.
type pauseHandle struct {
    conn    *pgx.Conn          // 풀이 아니다
    abandon context.CancelFunc
    done    chan error         // 받아 두지만 기다리지 않는다
}

func startPause(ctx context.Context, dsn string) (*pauseHandle, error) {
    dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
    defer cancel()
    conn, err := pgx.Connect(dialCtx, dsn)
    if err != nil {
        return nil, err
    }
    // 명령 자체에는 데드라인이 없다. 이 ctx 는 Abandon 과 프로세스 종료로만 끊긴다.
    cmdCtx, abandon := context.WithCancel(ctx)
    h := &pauseHandle{conn: conn, abandon: abandon, done: make(chan error, 1)}
    go func() { _, err := conn.Exec(cmdCtx, "PAUSE"); h.done <- err }()
    return h, nil
}

// Abandon 은 응답을 기다리지 않는다. 두 겹으로 끊는다.
func (h *pauseHandle) Abandon() {
    h.abandon()                        // 드라이버에게 알린다 (실패해도 무해)
    _ = h.conn.PgConn().Conn().Close() // TCP 를 닫는다 — 이것이 보장이다
}
```

**`Abandon`은 반드시 불린다.** 성공·실패·포기 어느 경로에서도 호출되어야 하므로 `defer`로 묶는다 (E1: 핸들을 만드는 함수가 `Abandon`을 함께 돌려주고, 그것 없이는 `PAUSE`를 시작할 수 없다).

`done`은 로그와 관측용이다. **판단에 쓰지 않는다** — 응답이 왔는지는 전환을 진행할지와 무관하다.

## admin 세션은 셋이고 역할이 고정이다

| 세션 | 역할 |
|---|---|
| **A** | `PAUSE` 전용. **조작마다 열고 버리는 1회용**이다 (위) |
| **B** | `RELOAD` · `KILL_CLIENT` · `RESUME` — A가 막혀 있는 동안 진행하는 모든 것 |
| **C** | 모니터링. `SHOW TOTALS`·`SHOW STATE`를 주기마다 읽어 **Pod annotation에 게시** |

**A와 B를 합칠 수 없다.** B가 하는 일이 곧 A를 풀어 주는 일인데, 같은 연결이면 자기가 풀어야 할 `PAUSE` 뒤에서 막힌다. 로그에는 "PAUSE 대기 중"만 남는 **가장 조용한 교착**이다.

C를 따로 두는 이유는 전환 중에도 게시가 끊기지 않아야 하기 때문이다. B에 얹으면 sweep이 도는 동안 관측이 멈춘다.

**B와 C만 장수 연결이다.** A를 미리 열어 두면 idle 끊김·재연결을 관리해야 하고, 정작 `PAUSE`할 때 쓸 수 있는지 확신할 수 없다. admin은 unix socket이라 dial 비용이 사실상 없다.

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
   A: 연결을 버린다 (응답이 왔든 안 왔든)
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

## generation 완료는 두 조각으로만 판정한다

> **설정 파일의 host 변경**과 **`RELOAD`**(`PAUSE` 계열이면 **`RESUME`**까지)만 성공하면 그 generation은 정상 완료다.

| 조각 | 실패하면 |
|---|---|
| 설정 파일 쓰기 | **완료 아님** — 재시작하면 옛 host로 부팅한다 |
| `RELOAD` | **완료 아님** — 라우팅이 안 바뀐다. 게시가 무효다 |
| `RESUME` | **완료 아님** — 멈춘 채 남는다 |
| `PAUSE` | 유감일 뿐. 원자성을 잃지만 전환은 된다 |
| `KILL` | 유감일 뿐. 옛 host를 붙든 연결이 남아 수렴이 늦다 |

**최선 조각의 실패는 오류가 아니라 사실로 ack에 담는다** ([I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)과 같은 형태). 운영자는 "kill이 실패했다"를 볼 수 있고, 전환은 그것과 무관하게 진행된다.

전부 성공해야 완료로 치면 **사용자가 고른 부가 옵션 하나가 전환 자체를 막는다.** kill은 impact를 줄이려고 켜는 것인데 그것이 전환을 실패시키면 목적이 뒤집힌다.

이 기준이 `PAUSE` 응답 문제도 함께 닫는다 — **응답이 오지 않는 것 자체가 실패가 아니다.** 연결을 버리고 `RESUME`을 보내면 완료다.

---

## 순서의 근거

**`RELOAD`가 `KILL`보다 먼저다.** `close_needed`는 `RELOAD`가 세우는 표시이므로, **그 전에는 끊을 대상을 특정할 수 없다.**

**`RELOAD`를 서두를 이유는 없다.** `PAUSE` 동안 요청은 waiting 큐에 쌓이고, `RELOAD`가 오면 **큐에 있던 것 전부가 새 host로 나간다.** `PAUSE`와 `RELOAD` 사이의 간격이 잘못된 큐를 만들지 않는다 — 순서만 지키면 된다.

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

### A를 버려도 `RESUME`은 반드시 보낸다

**연결을 버리는 것은 pause를 푸는 것이 아니다.** `PAUSE`가 이미 접수되었으므로 pooler는 여전히 멈춰 있다. `RESUME`만이 그것을 풀고, **그래서 `RESUME`은 필수 조각이다**(위).

이미 풀려 있는데 보내는 것은 무해하고, **안 보내서 멈춘 채 남는 것은 장애다.** 같은 이유로 `PAUSE`를 건 뒤 어느 단계가 실패해도 best-effort `RESUME`을 보낸다.

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestAgent_MethodsAreExactlyFour` | 시나리오가 조작을 조립하지 못한다 |
| `TestAgent_KillFailureStillAcksApplied` | 최선 조각이 실패해도 완료다 |
| `TestAgent_PauseFailureStillAcksApplied` | 같음 |
| `TestAgent_ReloadFailureAcksNotApplied` | 필수 조각은 완료를 막는다 |
| `TestAgent_ResumeFailureAcksNotApplied` | 같음 |
| `TestAgent_BestEffortFailureIsInAck` | 실패가 사실로 담긴다 |
| `TestAgent_PauseHoldsItsOwnSession` | A와 B를 합치면 교착한다는 것을 재현·방지 |
| `TestAgent_ReloadPrecedesKill` | `close_needed`가 세워진 뒤에 끊는다 |
| `TestAgent_KillTargetsActiveOnly` | **`waiting` client가 살아남는다** |
| `TestAgent_KillSparesAdminConsole` | admin 콘솔은 경로에 없다 |
| `TestAgent_KillUsesClientID` | `ptr`이 아니라 `id`로 부른다 |
| `TestAgent_ResumeArrivesAsSeparateGeneration` | agent가 스스로 풀지 않는다 |
| `TestAgent_PauseSessionIsPerOperation` | A를 재사용하지 않는다 |
| `TestAgent_AbandonClosesTCP` | `ctx` 취소만으로 끝내지 않는다 |
| `TestAgent_AbandonedPauseStillResumes` | 연결을 버려도 `RESUME`을 보낸다 |
| `TestAgent_FailureAfterPauseAlwaysResumes` | 멈춘 채 남지 않는다 |
| `TestAgent_MonitorSurvivesSwitch` | C 세션의 게시가 전환 중에도 끊기지 않는다 |

---

## 미확정

- **C 세션이 게시하는 필드** — `SHOW TOTALS`·`SHOW STATE`의 어느 값을 annotation에 올리는지. ack 페이로드와 함께 `spec/contract.md`에서 정한다
- **sweep 간격** — 너무 짧으면 admin 콘솔을 때리고, 길면 `PAUSE`가 늦게 풀린다
