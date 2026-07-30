# 0013. 호스트 변경 조작은 두 축의 합성이다

날짜: 2026-07-30 · 상태: 유효 · [0012](0012-connection-handling-is-a-policy.md)를 대체한다

## 맥락

backend host를 바꾸는 조작은 네 조각으로 되어 있다.

```text
[PAUSE]  RELOAD  [KILL]  [RESUME]
```

`RELOAD`만으로 끝나지 않는 이유는 **이미 열린 server 연결이 옛 host를 계속 붙들 수 있기** 때문이고, pgbouncer는 그것을 `SHOW SERVERS`의 `close_needed`로 표시한다.

[0012](0012-connection-handling-is-a-policy.md)는 이것을 상황(failover / Blue/Green) 하나로 갈랐다. **축이 둘인데 하나로 본 것이 틀렸다.**

* **kill** — 붙들고 있는 client를 끊는가
* **suspend** — 전환 동안 쓰기를 멈추는가. **Blue/Green 전용 선택이다**

둘은 독립이다. 끊지 않고 멈출 수도, 멈추지 않고 끊을 수도 있다.

**failover에는 suspend 선택이 없다.** Aurora가 이미 옛 writer 연결을 끊었으므로 멈출 쓰기가 남아 있지 않다 — 쓰기 공백은 이미 일어났고, 거기서 `PAUSE`를 걸면 공백만 늘린다.

## 결정

**조작은 두 규칙의 합성이다.**

```text
PAUSE·RESUME 으로 감싼다   ⟸  suspend
KILL 을 붙인다             ⟸  kill
```

`suspend`가 Blue/Green 전용이므로 **failover는 두 메소드만 쓴다.**

| 상황 | kill | suspend | 조작 |
|---|---|---|---|
| failover | ❌ | *(선택 없음)* | `RELOAD` |
| failover | ✅ | *(선택 없음)* | `RELOAD`→`KILL` |
| B/G | ❌ | ❌ | `RELOAD` |
| B/G | ❌ | ✅ | `PAUSE`→`RELOAD`→`RESUME` |
| B/G | ✅ | ❌ | `RELOAD`→`KILL` |
| B/G | ✅ | ✅ | `PAUSE`→`RELOAD`→`KILL`→`RESUME` |

**reader 목록 변경은 언제나 `RELOAD`다.** 붙들고 있는 연결이 옛 reader를 향해도 그 reader는 살아 있다.

### `pool_mode`를 보지 않는다

한때 `session` pooling에서 idle client가 server를 붙들어 `state = 'active'` 필터가 놓치는 것을 걱정했다. **그것은 조작을 가르는 근거가 되지 못한다.**

* **failover** — Aurora가 server 연결을 이미 끊었다. 붙들고 있을 대상 자체가 없다
* **Blue/Green** — 놓친 client가 남아도 blue는 아직 살아 있어 계속 동작한다. 수렴이 늦을 뿐 오류가 아니다

그래서 조립이 병합 후 `pool_mode`를 읽을 필요가 없다. **control은 pgbouncer 설정의 의미를 하나도 알지 않는다.**

### 끊을 대상은 server에서 client 방향으로 찾는다

```text
① SHOW SERVERS  →  close_needed = 1 인 레코드의 ptr
② SHOW CLIENTS  →  state = 'active' AND link = <① ptr> 인 레코드의 id
③ KILL_CLIENT <id>
```

`link`는 양방향이지만 **server의 `ptr`에서 client의 `link`로 간다.** 반대 방향은 성립하지 않는다 — 실측에서 `close_needed = 1`이면서 `state = idle`인 server 레코드의 `link`가 **비어 있었다.**

`KILL_CLIENT`는 `SHOW CLIENTS`의 **`id`** 를 받는다. `ptr`은 조인 키일 뿐 명령 인자가 아니다.

admin 콘솔(`database = 'pgbouncer'`)은 `link`가 비어 있어 이 경로에 애초에 나타나지 않는다. **필터로 막는 것이 아니라 방향이 막는다.**

### `PAUSE`는 agent가 스스로 포기하지 않는다

`PAUSE`는 응답이 오지 않는다. 그러나 **명령은 보내는 순간 PgBouncer process에 접수되므로** 우리 쪽 연결은 되돌릴 수 없는 명령의 영수증일 뿐이다.

그래서 취소하지 않고 **버린다.** 매니저의 오픈 지시를 받으면 응답이 왔든 안 왔든 그 연결을 폐기하고 `RESUME`을 보낸다 — **버리는 것은 pause를 푸는 것이 아니므로 `RESUME`은 반드시 나간다.** 절차는 [spec/agent.md](../spec/agent.md)가 소유한다.

agent 쪽 데드라인을 두지 않는다. 전환을 언제 포기할지는 창을 소유한 매니저의 판단이고, 응답이 아예 없으면 `agent.podReclaimTimeout`이 받는다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| 상황(failover/B/G) 하나로 조작을 정함 | **[0012](0012-connection-handling-is-a-policy.md)가 그렇게 했고 틀렸다.** 끊는 것과 멈추는 것은 다른 결정이다 — 연결을 보존하면서 전환을 짧게 하고 싶은 workload가 실재한다 |
| `pool_mode`로 조작을 분기 | 놓친 연결이 실제 문제가 되는 자리가 없다 — failover는 server가 이미 죽었고 B/G는 blue가 살아 있다. 분기하면 얻는 것 없이 경우가 배로 늘고, **control이 pgbouncer 설정을 해석하게 된다** |
| failover 에도 suspend 선택을 줌 | Aurora 가 이미 연결을 끊어 멈출 쓰기가 없다. **쓰기 공백을 늘리기만 한다** |
| client → server 방향 매핑 | `close_needed`인 idle server의 `link`가 비어 있다. **실측이 이 방향을 부정한다** |
| 드레인 유예를 두고 그 뒤 `KILL` | `PAUSE`가 이미 자연 종료를 기다린다. kill을 고르지 않았다면 끝까지 기다리는 것이 그 선택의 의미다 |
| agent 쪽 `PAUSE` 데드라인 | 전환 예산이 둘이 되어 어느 쪽이 먼저 터지는지가 설정에 좌우된다. 창을 소유한 쪽이 정한다 |
| `PAUSE` 를 취소해 되돌리기 | 되돌아가지 않는다. 명령은 이미 접수되었고 **`RESUME` 만이 푼다** — 취소로 착각하면 `RESUME` 을 건너뛰어 멈춘 채 남는다 |
| bare `KILL` | 그 데이터베이스의 모든 연결을 끊는다. 큐에서 기다리는 client까지 희생되고, 그들을 살려 새 host로 넘기는 것이 `PAUSE`의 목적이다 |
| 조작을 CR 필드로 직접 노출 | 사용자가 pgbouncer 내부 동작을 알아야 고를 수 있다. **정책은 "무엇을 우선하는가"여야지 "어떤 명령을 쏘는가"가 아니다** |

## 결과

* **강제하는 것**: `spec.topologyPolicy.dropOldWriterConnections`와 `spec.topologyPolicy.bluegreen`의 두 필드 (E1) · [spec/agent.md](../spec/agent.md)의 조작 표와 acceptance (E2)

* **포기한 것**: agent 조작이 단일 명령이 아니라 **여러 세션에 걸친 절차**가 된다. `SHOW SERVERS`·`SHOW CLIENTS`를 파싱해야 하고 `PAUSE` 경로는 두 세대에 걸치므로, contract가 "명령"이 아니라 **메소드 이름과 그 절차**를 담는다

* **틀렸다는 신호**: `dropOldWriterConnections`를 켠 사용자가 대다수일 때 — 기본값이 틀렸다는 뜻이다. 그리고 `session` pooling 사용자가 전환 뒤에도 옛 host로 가는 연결을 실제로 겪을 때 — 그때는 `pool_mode`가 다시 축이 된다
