# agent — PgBouncer 조작 절차

**이 문서가 답하는 질문**: host 변경 메소드는 무엇이고 agent가 그것을 어떻게 실행하는가.

장르: 규범 · 수명: 거의 불변

대응: `internal/agent/` · acceptance 한 묶음 (E2)

**어느 메소드를 고르는지**는 [ADR 0013](decisions/0013-host-change-is-two-axes.md)이 정한다. 이 문서는 **메소드 넷의 정의와 실행**만 다룬다.

---

## 메소드는 넷이고, 늘지 않는다

**타입을 따로 두지 않는다.** wire 에 실리는 [`contract.ApplyMode`](contract.md) 그대로 쓴다.

```go
// contract 가 소유한다. 다섯 값 중 앞 넷이 메소드다.
contract.ModeReload
contract.ModeReloadKill
contract.ModePauseReloadResume
contract.ModePauseReloadKillResume
contract.ModeResume   // 메소드가 아니다 — 파일을 안 바꾸는 generation 이다
```

**agent 쪽에 같은 넷을 다른 타입으로 또 두지 않는다.** agent 는 contract 타입만 알고([I-4](invariants.md#i-4-agent는-판단하지-않는다)), control 도 `Publication.Mode` 로 같은 타입을 쓴다 — 세 번째 표현을 만들면 **wire 값과 내부 값을 옮기는 자리가 생기고, 그 자리가 곧 오타가 조용히 사는 곳**이다 (E1).

**시나리오는 이 넷 중 하나를 고를 뿐 조작을 조립하지 않는다** (E1). 새 조합이 필요해 보이면 그것은 새 메소드를 추가할 신호이고, 추가하려면 [ADR 0013](decisions/0013-host-change-is-two-axes.md)의 축이 늘어났다는 뜻이다.

| 시나리오 | 고르는 방법 |
|---|---|
| [reader](reader.md) | **언제나 `reload`** — 옛 reader도 살아 있다 |
| [writer](writer.md) (failover) | `kill` — **`PAUSE` 경로를 쓰지 않는다** |
| [bluegreen](bluegreen.md) | `kill` × `suspend` |

---

## `PAUSE`는 응답이 오지 않는다

> *"The command will not return before all server connections have been disconnected."* — pgbouncer 문서

**이 한 줄이 나머지 전부를 정한다.** PgBouncer가 `PAUSE` 명령을 parse하면 pause 상태를 **즉시 설정하지만**, 명령의 응답은 붙들고 있는 transaction·session이 끝날 때까지 오지 않는다. 오래 걸리면 영원히 오지 않는다.

그래서 `PAUSE`를 보낸 연결로는 아무것도 더 할 수 없고, **조작이 여러 세션에 걸친 절차가 된다.**

### 그 연결은 명령의 영수증일 뿐이다

> **PgBouncer가 `PAUSE`를 parse한 뒤에는** 우리 쪽 연결을 버려도 pause 상태가 그대로다. 다만 agent가 `Exec`를 시작했다는 사실만으로 server-side parse까지 증명하지는 않는다. 이 증명을 기다리지 않는 이유는 아래에서 정한 대로 `PAUSE`가 best-effort이기 때문이다.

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
| **C** | 모니터링. `SHOW TOTALS`·`SHOW STATE`를 **10초마다 읽고 1분마다 게시**. 자가 해제 감시도 여기 (아래) |

**A와 B를 합칠 수 없다.** B가 하는 일이 곧 A를 풀어 주는 일인데, 같은 연결이면 자기가 풀어야 할 `PAUSE` 뒤에서 막힌다. 로그에는 "PAUSE 대기 중"만 남는 **가장 조용한 교착**이다.

C를 따로 두는 이유는 전환 중에도 게시가 끊기지 않아야 하기 때문이다. B에 얹으면 sweep이 도는 동안 관측이 멈춘다.

**B와 C만 장수 연결이다.** A를 미리 열어 두면 idle 끊김·재연결을 관리해야 하고, 정작 `PAUSE`할 때 쓸 수 있는지 확신할 수 없다. admin은 unix socket이라 dial 비용이 사실상 없다.

---

## 넷의 절차

### `reload`

```text
① 설정 파일의 host 를 바꾼다
② B: RELOAD
```

### `reloadKill`

```text
① 설정 파일의 host 를 바꾼다
② B: RELOAD
③ B: sweep (아래)
```

### `pauseReloadResume`

```text
① 설정 파일의 host 를 바꾼다
② A: PAUSE                       ← 응답을 기다린다
③ B: RELOAD
   ─── 여기서 세대가 끊긴다 ───
④ 매니저의 오픈 지시를 받고
   A: 연결을 버린다 (응답이 왔든 안 왔든)
   B: RESUME
```

### `pauseReloadKillResume`

위와 같고 ③ 뒤에 **B: sweep**이 붙는다.

### sweep

**100ms 마다 한 라운드다.** `PAUSE` 가 draining 하는 동안 남은 `ACTIVE` 클라이언트를 반복해 `KILL_CLIENT` 한다. 예산 전체가 `switchResumeTimeout`(30s)이므로 100ms 는 그 안에서 넉넉하다 — 더 짧으면 admin 콘솔만 때리고, 길면 `PAUSE` 가 늦게 풀린다.

```text
SHOW SERVERS  →  close_needed = 1 인 레코드의 ptr
SHOW CLIENTS  →  state = 'active' AND link = <ptr> 인 레코드의 id
KILL_CLIENT <id>   반복
```

---

## C 세션 — 읽기와 게시를 분리한다

| | 주기 | 왜 |
|---|---|---|
| 읽기 | **10s** | unix socket이라 사실상 공짜다 |
| 게시 | **1m** | 비용은 전부 annotation write 쪽이다 |

**`SHOW STATE`는 `yes`인 것만 게시한다.** `paused`가 목록에 없다는 것이 `paused: no`이므로 정보 손실이 없고, 평상시엔 `active` 한 줄이다. `RESUME`을 보냈는데 `paused`가 남아 있는 것이 정확히 보고 싶은 이상 상태다.

**`SHOW TOTALS`는 `total_*`만, 관측 시각과 함께 게시한다.** `avg_*`는 제외한다 — pgbouncer의 임의 윈도우라 해석이 애매하고, `total_*` 두 시점을 비교하면 원하는 구간으로 직접 낼 수 있다. **누적값만 보내면 소비자가 미분할 수 없으므로 시각이 함께 가야 한다.**

### annotation은 세 키로 나눈다

| 키 | 담는 것 | 빈도 | 판단 입력 |
|---|---|---|---|
| `pgbouncer-aurora.io/ack` | 세대 수렴 신호 | 저빈도, 전환 때만 | ✅ |
| `pgbouncer-aurora.io/state` | `SHOW STATE`의 `yes` + **조각 실패** + **적용한 dialect·host** | 바뀔 때만 | ❌ |
| `pgbouncer-aurora.io/stats` | `SHOW TOTALS`의 `total_*` + **host 별 연결 수** + 관측 시각 | **1분 고정** | ❌ |

```yaml
# pgbouncer-aurora.io/state
pgbouncer: ["active"]     # SHOW STATE 에서 yes 인 것만. 평상시 한 줄이다
failures: [kill]          # 마지막 세대에서 실패한 최선 조각. 없으면 빈 목록
appliedContract: 1        # 마지막으로 적용한 dialect
backendHosts: [db-0.example]   # 지금 설정 파일에 들어 있는 것

# pgbouncer-aurora.io/stats
observedAt: 2026-07-31T09:50:00Z
totals:
  total_xact_count: 12345
  total_query_count: 67890
  total_received: 1048576
  total_sent: 2097152
  total_xact_time: 4200
  total_query_time: 3900
  total_wait_time: 120
hosts:                        # SHOW DATABASES 롤업. host 마다 하나
  db-0.example: {current: 12, waiting: 0}
  db-1.example: {current: 8,  waiting: 0}
```

**`hosts` 는 `SHOW DATABASES` 를 host 별로 합친 것이다.** 한 host 가 `[databases]` 항목 여럿에 걸쳐 있으므로 그것들을 더한다.

**이것이 있어야 status 페이지가 *"이 backend 에 연결이 몇 개 붙어 있나"* 를 보여 준다.** operator 가 PgBouncer 에 직접 붙지 않고도 알 수 있는 유일한 경로다.

> **판단에는 쓰지 않는다.** 연결 수로 backend 를 고르기 시작하면 그것이 곧 라우팅 판정이 되고, 이 operator 의 backend 는 PgBouncer 가 고른다([reader.md](reader.md)). 그래서 `ack` 가 아니라 `stats` 다.

**`pgbouncer` 가 배열인 이유**는 `yes` 인 것만 담기 때문이다. `paused` 가 목록에 없다는 것이 곧 `paused: no` 이므로 정보 손실이 없다.

**`failures` 가 여기 있는 이유**는 그것이 **표시**이기 때문이다. `KILL`·`PAUSE` 가 실패해도 매니저는 다르게 행동하지 않으므로([아래](#generation-완료는-세대-종류가-정한다)) 판단 입력이 아니고, `ack` 에 두면 **판단이 안 쓰는 변화에 reconcile 이 깨어난다.**

**`appliedContract` 와 `backendHosts` 도 같은 이유로 여기다.** `appliedGeneration` 이 이미 *"그 세대를 적용했다"* 를 말하므로 판단이 이 둘을 볼 이유가 없고([contract.md](contract.md)), **어긋나 있으면 그것은 판단 재료가 아니라 버그의 증거**다.

**넷의 변동성이 같다.** 조각 실패도 `pgbouncer` 상태도 평상시 그대로이고, **바뀌었다는 것 자체가 신호**다 — 그래서 `stats` 가 아니라 여기다.

**`stats` 에 `observedAt` 이 함께 가는 이유**는 `total_*` 가 누적이라 **소비자가 미분할 수 없기** 때문이다.

`total_*`는 단조 증가하므로 **`stats`는 게시마다 반드시 바뀐다.** 한 키에 합치면 그 하트비트가 곧 1분 주기 reconcile 펌프가 된다.

`state`를 `stats`와 나누는 이유는 **변동성이 다르기 때문**이다. `state`는 평상시 `active` 하나로 며칠도 그대로이고, 바뀌었다는 것 자체가 신호다 — `stats`에 묻으면 그 신호가 매분 갱신에 섞여 사라진다.

> **`ack`에는 `state` 필드를 두지 않는다.** `AppliedGeneration`은 필수 조각이 성공했고 최선 조각을 시도했다는 뜻이지, 실제 `holding`을 증명하지 않는다. 실제 PgBouncer 상태는 `SHOW STATE`가 가져간다.
>
> 아래 부팅 규칙도 같은 계약을 지킨다. 부팅 Pod 역시 필수 조각을 적용하고 `PAUSE`를 시도한 뒤 ack한다.

`ack`가 담는 것은 **판단이 쓰는 것만**이다 — 지원 범위 · 적용한 generation · 자가 해제 사실, 넷뿐이다. 정확한 타입은 [contract.md](contract.md)가 소유한다.

**`KILL`·`PAUSE` 실패는 여기 없다.** 매니저가 그것으로 다르게 행동하지 않으므로 판단 입력이 아니고, `state` 키로 간다(위).

> **operator는 `ack` 키가 바뀔 때만 reconcile한다** (E2). watch predicate가 old/new annotation을 비교한다.

**watch 트래픽이 줄는 것이 아니다** — API server는 모든 update를 보낸다. 줄어드는 것은 reconcile 횟수뿐이고, 그것이 목적이다.

### annotation 은 Pod 에 쓴다 — template 이 아니다

```text
Pod.metadata.annotations                        ← 여기 쓴다
Deployment.spec.template.metadata.annotations   ← 절대 쓰지 않는다
```

후자에 쓰면 **Pod가 전부 재생성된다.** 1분마다 바뀌는 값을 거기 쓰면 1분마다 rolling restart다. 코드에서 한 글자 차이라 **E2로 잠근다.**

ArgoCD diff는 걱정하지 않아도 된다 — git에 있는 것은 CR 하나뿐이고 **Deployment와 Pod는 operator가 만들므로 desired에 없다.**

---

## `selfResumeAfter` — operator 부재를 견디는 유일한 장치

`podReclaimTimeout`은 **operator가 살아 있어야 동작한다.** 죽은 operator는 Pod를 회수하지 못한다.

> **operator 부재 + paused = 아무도 풀어 줄 수 없다.**

그래서 C 세션이 감시하고, `PAUSE`가 `selfResumeAfter`(기본 1m)를 넘기면 **agent가 스스로 `RESUME`한다.**

| 경로 | 타이머 기준 |
|---|---|
| 정상 | **`PAUSE`를 발행한 시각** — 자기가 보냈으므로 폴링으로 발견할 필요가 없다 |
| **agent만 재시작** | 부팅 직후 `SHOW STATE`를 1회 즉시 읽고, `paused`면 **그 시각부터** |

두 번째가 실제로 있는 경우다. agent는 사이드카이고 **pgbouncer는 별 컨테이너라, agent만 재시작하면 pgbouncer는 계속 멈춰 있는데 agent는 기억을 잃는다.** 언제부터 멈춰 있었는지 알 방법이 없으므로 **실제보다 늦게 잡는다** — 안전장치이므로 늦는 쪽이 맞다.

### 반드시 `switchResumeTimeout`보다 커야 한다

작으면 **정상 전환 중에 발동한다.** 매니저가 아직 green 개방을 검증하지 못한 상태로 트래픽이 흐르고, 큐에서 기다리던 것이 read-only 오류가 된다. 두 예산의 순서를 **검증으로 강제한다** — 그러면 함정이 아니라 불변식이다.

### 자가 해제는 반드시 보고한다

매니저가 돌아왔을 때 **자기가 걸어 놓은 pause가 이미 풀렸다는 것을 알아야 한다.** 모르면 `Resume` 세대를 다시 보내거나 걸려 있다고 착각한 채 판단한다. **`ack` 키에 그 사실을 담는다** — 이것은 보고가 아니라 매니저의 판단이 알아야 하는 사실이다.

### 이것은 판단이 아니다

**agent는 topology를 판단하지 않는다** ([I-4](invariants.md#i-4-agent는-판단하지-않는다)). 이것은 *"내가 걸어 놓은 것을 스스로 되돌리는"* 로컬 안전장치이고 **host를 고르지 않는다.** 그 구분을 적어 두지 않으면 "agent도 판단할 수 있다"의 선례가 된다.

참고로 pgbouncer `query_wait_timeout` 기본값이 120초라, **paused는 영구 정지가 아니라 2분 뒤 오류**다. 기본값 1분은 *"오류가 되기 전에 스스로 복구를 시도한다"*는 뜻이다.

---

## generation 완료는 세대 종류가 정한다

**"필수 조각"은 메소드가 아니라 세대 단위로 정해진다.** `pauseReloadKillResume`은 두 세대에 걸쳐 있고, 각 세대의 완료 조건이 다르다.

| 세대 | 필수 | 최선 |
|---|---|---|
| `reload`·`reloadKill` | 설정 파일 쓰기 · `RELOAD` | `KILL` |
| **`PAUSE` 계열의 앞 세대(suspend)** | 설정 파일 쓰기 · `RELOAD` | **`PAUSE`** · `KILL` |
| **`resume` 세대** | `RESUME` | — |

> **suspend 세대는 `RESUME`을 기다리지 않는다.** 기다리면 순환이 된다 — `RESUME`은 다음 세대가 내는 것이고, 그 세대를 내려면 suspend 세대의 ack가 필요하다.

이전 초안은 *"`PAUSE` 계열이면 `RESUME`까지 성공해야 완료"*라고 적었다. **hold는 `RESUME`을 하지 않으므로 영원히 미완료가 되고, 매니저는 ack를 못 받아 `resume` 세대를 낼 수 없다.**

**`PAUSE`가 최선 조각인 것이 그 순환을 끊는다.** 응답이 오지 않아도 ack하고, 그것이 *"응답은 판단에 쓰지 않는다"*(위)와 같은 규율이다.

| 조각 | 실패하면 |
|---|---|
| 설정 파일 쓰기 | **완료 아님** — 재시작하면 옛 host로 부팅한다 |
| `RELOAD` | **완료 아님** — 라우팅이 안 바뀐다. 게시가 무효다 |
| `RESUME` (`resume` 세대) | **완료 아님** — 멈춘 채 남는다 |
| `PAUSE` | 유감일 뿐. 원자성을 잃지만 전환은 된다 |
| `KILL` | 유감일 뿐. 옛 host를 붙든 연결이 남아 수렴이 늦다 |

### `PAUSE` 실패가 뒤를 세우지 않는다

**필수로 만들면 실패 하나가 전환 전체를 멈춘다.** 그런데 이 구간에서 멈추는 것이 흘려보내는 것보다 나쁘다 — blue 는 이미 쓰기가 닫혔거나 곧 닫히므로, 기다려 봐야 그 요청들은 애플리케이션 타임아웃에 걸린다. **`PAUSE` 는 원자성을 높이는 것이지 전환의 조건이 아니다.**

매니저와 agent 사이는 ConfigMap을 게시하고 agent가 읽어 ack를 남기는 약한 연결이다. 다만 아래 두 안전망은 **`PAUSE` 실패를 보상하는 장치가 아니다.**

```text
ack 가 아예 안 온다        podReclaimTimeout(5m) 이 그 Pod 를 지운다 ([upgrade.md](upgrade.md))
멈춘 채로 오래 남는다       자가 해제가 스스로 RESUME 한다 (아래)
```

**"이 Pod가 진짜 멈췄나"를 wire로 증명하지 않는 것은 의도적인 가용성 선택이다.** `podReclaimTimeout`은 필수 조각 실패 등으로 ack가 없는 Pod를 회수하고, 자가 해제는 실제로 paused인 Pod가 manager를 잃었을 때 푼다. `PAUSE` 자체가 실패한 Pod는 둘의 대상이 아니며, 실패 사실만 `state`에 남기고 전환은 계속한다.

> `SHOW STATE` 로 `paused=yes` 를 확인하고 ack 하자는 안이 나올 수 있다. **B 세션이 `PAUSE` 뒤에서 막히므로 C 세션이 읽어야 하고**(위), 그러면 세션 사이 순서 보장이 새로 필요하다. 얻는 것은 pgbouncer 가 명령을 받고도 무시하는 경우 하나뿐이고, 그것은 `state` 키에 보여 사람이 잡는다.

**필수 조각이 실패하면 같은 세대를 다시 시도한다.** ack 를 내지 않으므로 매니저는 그 Pod 를 미수렴으로 보고, agent 는 다음 사이클에 같은 payload 로 재시도한다 — **재시도 상태를 따로 들지 않는다.** 게시가 그대로 있으므로 다시 읽으면 같은 세대다.

**최선 조각의 실패는 오류가 아니라 사실이다** ([I-6](invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)과 같은 형태). 운영자는 "kill이 실패했다"를 볼 수 있고, 전환은 그것과 무관하게 진행된다.

**그 사실은 `state` 키가 담는다. `ack` 가 아니다.** 매니저는 그 값으로 **다르게 행동하지 않으므로** 판단 입력이 아니고, `ack` 는 바뀌면 reconcile 을 깨우므로([아래](#annotation은-세-키로-나눈다)) 표시 값을 거기 두면 **판단이 안 쓰는 변화에 틱이 깨어난다** ([contract.md](contract.md)).

전부 성공해야 완료로 치면 **사용자가 고른 부가 옵션 하나가 전환 자체를 막는다.** kill은 impact를 줄이려고 켜는 것인데 그것이 전환을 실패시키면 목적이 뒤집힌다.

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

`PAUSE`를 건 세대와 `RESUME`을 내는 세대가 **다르다.** agent는 스스로 풀지 않는다 — green writer가 열렸는지는 매니저만 안다 ([bluegreen.md](bluegreen.md)).

**agent 쪽 데드라인을 두지 않는다.** 전환을 언제 포기할지는 창을 소유한 매니저의 판단이고, agent가 아예 응답하지 않으면 `agent.podReclaimTimeout`이 Pod를 회수한다 — 그 회수의 안전 규칙은 [upgrade.md](upgrade.md)가 갖는다.

`resume` 세대는 설정을 건드리지 않는다. 그 세대로 부팅한 Pod 는 풀 것이 없으므로 `RESUME` 없이 ack 한다.

### 부팅한 Pod 도 그 세대의 절차를 밟는다

**게시는 최종 상태형이다.** 그것을 읽은 Pod 는 부팅 중이든 아니든 **그 상태로 수렴해야 한다.**

```text
suspend 세대로 부팅   ->  A 세션을 열어 PAUSE 를 보낸다.  그다음 ack
resume  세대로 부팅   ->  풀 것이 없다.  ack 만 한다
```

**멈출 트래픽이 없어도 보낸다.** `PAUSE` 는 이미 있는 것을 끊는 것이 아니라 **앞으로 올 것을 막는 것**이고, 부팅한 Pod 는 곧 트래픽을 받는다.

**응답을 못 받아도 상관없다.** A 세션은 원래 버리는 1회용이고 `Abandon` 이 있다(위). readiness 는 PgBouncer 컨테이너의 TCP probe 라 agent 가 무엇을 보내든 무관하다.

> **init marker 는 ack 세대를 시드하지 않는다.** 그것은 *"파일이 어느 세대로 렌더됐나"* 이고 **불필요한 기동 `RELOAD` 를 건너뛰는 근거일 뿐**이다 ([agent-config.md](agent-config.md)). 그것으로 ack 를 시드하면 **파일을 렌더한 것이 절차를 밟은 것으로 읽힌다** — 그러면 멈추지 않은 Pod 를 매니저가 *"멈췄다"* 로 본다.

### A를 버려도 `RESUME`은 반드시 보낸다

**연결을 버리는 것은 pause를 푸는 것이 아니다.** `PAUSE`가 이미 접수되었으므로 pooler는 여전히 멈춰 있다. `RESUME`만이 그것을 풀고, **그래서 `RESUME`은 필수 조각이다**(위).

이미 풀려 있는데 보내는 것은 무해하고, **안 보내서 멈춘 채 남는 것은 장애다.** 같은 이유로 `PAUSE`를 건 뒤 어느 단계가 실패해도 best-effort `RESUME`을 보낸다.

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestAgent_MethodsAreExactlyFour` | `ApplyMode` 다섯 중 절차가 있는 것은 넷이다 |
| `TestAgent_NoSecondMethodType` | agent 가 `ApplyMode` 를 자기 타입으로 옮기지 않는다 |
| `TestAgent_KillFailureStillAcksApplied` | 최선 조각이 실패해도 완료다 |
| `TestAgent_PauseFailureStillAcksApplied` | 같음 |
| `TestAgent_ReloadFailureAcksNotApplied` | 필수 조각은 완료를 막는다 |
| `TestAgent_ResumeFailureAcksNotApplied` | 같음 |
| `TestAgent_BestEffortFailureIsInState` | 최선 조각 실패는 `ack`가 아니라 `state`에 남는다 |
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
| `TestAgent_MonitorKeyDoesNotTriggerReconcile` | 1분 하트비트가 reconcile 펌프가 되지 않는다 |
| `TestAgent_NeverWritesPodTemplate` | rolling restart 를 유발하지 않는다 |
| `TestAgent_SelfResumeAfterThreshold` | 임계를 넘기면 스스로 푼다 |
| `TestAgent_SelfResumeTimerSurvivesAgentRestart` | 부팅 시 `paused` 를 발견하고 그 시각부터 센다 |
| `TestAgent_SelfResumeIsReported` | 매니저가 자가 해제를 알 수 있다 |
| `TestAgent_BootingPodPausesToo` | suspend 세대로 부팅해도 `PAUSE` 를 보낸다 |
| `TestAgent_MarkerDoesNotSeedAck` | 렌더 마커가 ack 세대를 만들지 않는다 |
| `TestAgent_RetriesRequiredPieceUntilAcked` | 필수 조각이 실패하면 같은 세대를 다시 시도한다 |

---

## contract 는 시간 값을 담지 않는다

agent 쪽 조작 데드라인을 두지 않으므로 전환마다 달라지는 시간이 없다. agent 가 쓰는 시간은 `selfResumeAfter`·C 세션 주기·dial 타임아웃 셋뿐이고 **전부 전환과 무관하게 고정**이라 env 로 준다. contract 는 *"무엇을 어떤 메소드로 적용하라"* 만 담는다.

---

## 미확정

*(없음)*
