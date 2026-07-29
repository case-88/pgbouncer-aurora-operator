# 0012. 전환 시 기존 연결을 끊을지는 policy로 고른다

날짜: 2026-07-29 (2026-07-30 조작 순서·선별 기준 정정) · 상태: 유효

## 맥락

host를 바꾸는 방법은 둘이다.

* **`RELOAD`** — 기존 backend 연결을 자연 드레인하면서 새 transaction만 새 host로 보낸다. client 연결이 끊기지 않는다
* **`PAUSE`-`RELOAD`-`RESUME`** — bounded·atomic하다. 언제 전환이 끝났는지 확정할 수 있다

어느 쪽이 옳은지는 **상황이 정한다.**

* **Blue/Green** — blue 쓰기를 일찍 잠글수록 logical replication catch-up이 짧아지고 전체 switchover 시간이 준다. AWS JDBC/Python wrapper가 `bgDropBlueConnections`로 같은 선택을 노출한다
* **failover** — Aurora가 이미 옛 writer 연결을 끊었다. 새 writer를 확인한 즉시 `RELOAD`하는 편이 client impact가 작다

**그리고 `RELOAD`가 끝이 아니다.** 이미 열려 있는 server 연결은 옛 host를 계속 붙들 수 있고, pgbouncer는 그것을 `SHOW SERVERS`의 **`close_needed`** 로 표시한다.

## 결정

**전환 조작을 policy로 고른다.**

| 상황 | 조작 | 끊는 기본값 |
|---|---|---|
| reader 목록 변경 | `RELOAD` | — |
| failover | `RELOAD` → (옵션) 선별 `KILL_CLIENT` | **안 끊음** |
| Blue/Green | `PAUSE` → `RELOAD` → (옵션) 선별 `KILL_CLIENT` → `RESUME` | **끊음** |

**기본값이 반대인 데는 이유가 있다.** Blue/Green에서는 blue를 잠그는 것이 목적 자체다. failover에서는 Aurora가 이미 끊었으므로 우리가 또 끊으면 **그 사이 새 writer로 재연결한 client까지** 끊는다.

### `RELOAD`가 먼저다

`PAUSE` 동안 쌓인 요청이 어느 host로 갈지는 **`RELOAD` 시점에 정해진다.** 늦추면 그동안의 대기 큐가 옛 host를 향해 쌓인다. 드레인이나 `KILL`을 앞에 두면 그만큼 잘못된 큐가 자란다.

### 끊을 대상은 `close_needed`가 정한다

```text
① RELOAD
② SHOW SERVERS  →  close_needed = 1 인 행의 ptr 집합
③ SHOW CLIENTS  →  link ∈ ②  AND  state = 'active'  AND  database <> 'pgbouncer'
④ ③ 의 client 에 KILL_CLIENT
```

**server 쪽을 먼저 좁힌다.** `close_needed = 1`이 곧 *"`RELOAD` 뒤에도 옛 설정을 붙들고 있는 연결"*의 정확한 정의이고, 그 집합은 전체 client 목록보다 훨씬 작다.

`pgbouncer` 데이터베이스는 admin 콘솔이다. 그것까지 끊으면 **agent가 이어서 `RESUME`을 보낼 손을 자른다.**

### `pool_mode`를 보지 않는다

`close_needed`가 이미 그 사실을 담고 있다. `transaction` mode의 긴 트랜잭션도 `session` mode의 오래 사는 client도 **같은 플래그로 드러난다.** 모드를 읽어 분기하면 같은 사실을 두 경로로 판정하게 되고, 두 경로는 언젠가 어긋난다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| `pool_mode`로 조작을 분기 | `close_needed`가 이미 아는 사실을 다시 판정한다. 게다가 조립이 역할별 override를 **병합한 뒤의** `pool_mode`를 읽어야 하므로, 병합 규칙이 apply와 조립 두 곳에 생긴다 |
| `SHOW CLIENTS`를 먼저 조회 | 대부분의 client는 `close_needed`와 무관하다. **큰 쪽을 먼저 훑고 작은 쪽으로 거르는 것은 순서가 거꾸로다** |
| `RELOAD`를 `KILL` 뒤에 | `PAUSE` 동안 쌓인 요청이 옛 host를 향해 큐에 들어간다. 끊어 놓고 잘못된 곳으로 보내는 셈이다 |
| 드레인 유예를 두고 그 뒤 `KILL` | `PAUSE`가 이미 진행 중 작업의 완료를 기다린다. 별도 유예는 같은 대기를 두 번 만든다 |
| bare `KILL` | 그 데이터베이스의 모든 연결을 끊는다. admin 콘솔이 포함되면 `RESUME`을 보낼 수 없다 |
| 언제나 `RELOAD`만 | `close_needed`가 남은 연결이 옛 host에 머문다. **게시는 성공했는데 라우팅이 안 바뀌는 상태가 조용히 생긴다** |
| Blue/Green도 기본을 "안 끊음"으로 | catch-up 시간이 client 연결 수명에 좌우된다. 전환 시간을 예측할 수 없으면 창 크기를 정할 수 없다 |
| 조작을 CR 필드로 직접 노출(`PAUSE`/`RELOAD` 선택) | 사용자가 pgbouncer 내부 동작을 알아야 고를 수 있다. **정책은 "무엇을 우선하는가"여야지 "어떤 명령을 쏘는가"가 아니다** |

## 결과

* **강제하는 것**: `spec.topologyPolicy`의 두 필드 (E1) · [scenarios/writer.md](../scenarios/writer.md)와 [scenarios/bluegreen.md](../scenarios/bluegreen.md)의 외부 동작 열 (E2)

* **포기한 것**: agent의 조작이 단일 명령이 아니라 **4단계 절차**가 된다. `SHOW SERVERS`·`SHOW CLIENTS`를 파싱해야 하므로 contract가 "명령"이 아니라 "절차"를 담는다. 그 대가로 `pool_mode` 해석이 control 쪽에서 사라졌다

* **틀렸다는 신호**: `dropOldWriterConnections`를 켠 사용자가 대다수일 때. 그것은 옵션이 필요하다는 뜻이 아니라 **기본값이 틀렸다는 뜻**이다
