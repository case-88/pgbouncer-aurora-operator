# 0012. 전환 시 기존 연결을 끊을지는 policy로 고른다

날짜: 2026-07-29 · 상태: 유효

## 맥락

host를 바꾸는 방법은 둘이다.

* **`RELOAD`** — 기존 backend 연결을 자연 드레인하면서 새 transaction만 새 host로 보낸다. client 연결이 끊기지 않는다
* **`PAUSE`-`KILL`-`RELOAD`-`RESUME`** — bounded·atomic하다. 언제 전환이 끝났는지 확정할 수 있다

어느 쪽이 옳은지는 **상황과 workload가 정한다.**

* **Blue/Green** — blue 쓰기를 일찍 잠글수록 logical replication catch-up이 짧아지고 전체 switchover 시간이 준다. AWS JDBC/Python wrapper가 `bgDropBlueConnections`로 같은 선택을 노출한다
* **failover** — Aurora가 이미 옛 writer 연결을 끊었다. 새 writer를 확인한 즉시 `RELOAD`하는 편이 client impact가 작다

그리고 **pgbouncer의 `pool_mode`가 `RELOAD`의 의미를 바꾼다.**

| pool_mode | `RELOAD` 후 |
|---|---|
| `statement` · `transaction` | 문장·transaction 경계에서 server 연결이 풀로 돌아가므로 **저절로 교체된다** |
| `session` | client가 연결을 끊을 때까지 server 연결이 유지된다. **오래 사는 client는 영원히 옛 host에 남는다** |

## 결정

**전환 조작을 policy로 고른다.**

| 상황 | 기본 | 옵션을 켜면 |
|---|---|---|
| Blue/Green | `PAUSE`-드레인-`KILL`-`RELOAD`-`RESUME` | `dropBlueConnections: false` → `KILL` 생략 |
| failover · `statement`/`transaction` | `RELOAD` | `dropOldWriterConnections: true` → 선별 `KILL_CLIENT` |
| failover · `session` | `PAUSE`-`RELOAD`-`RESUME` | 위 옵션이면 그 사이에 `KILL_CLIENT` |
| reader 목록 변경 | `RELOAD` | 없음 |

**끊는 기본값이 반대인 데는 이유가 있다.** Blue/Green에서는 blue를 잠그는 것이 목적 자체다. failover에서는 Aurora가 이미 끊었으므로 우리가 또 끊으면 **그 사이 새 writer로 재연결한 client까지** 끊는다.

**`KILL`은 선별적이다.**

```text
SHOW CLIENTS  →  state = 'active' AND database <> 'pgbouncer'  →  KILL_CLIENT
```

`pgbouncer` 데이터베이스는 admin 콘솔이다. 그것까지 끊으면 **agent가 이어서 `RESUME`을 보낼 손을 자른다.**

**골격이 길어지는 것이지 phase가 늘어나는 것이 아니다.** `session` mode의 failover도 `Switch/Started` 한 스텝 안에서 끝난다 — Aurora가 새 writer를 이미 열었으므로 `PAUSE`와 `RESUME` 사이에 기다릴 것이 없다. Blue/Green이 두 phase인 것은 green이 열리기를 기다려야 하기 때문이지 조작이 길어서가 아니다 ([ADR 0006](0006-phase-is-a-transition-cursor.md)).

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| 언제나 `RELOAD`만 | `session` mode에서 오래 사는 client가 옛 host에 남는다. **게시는 성공했는데 라우팅이 안 바뀌는 상태가 조용히 생긴다** — 관측으로도 안 보인다 |
| 언제나 `PAUSE`-`KILL` | failover에서 이미 새 writer로 재연결한 client까지 끊는다. Aurora가 이미 한 일을 우리가 반복하면서 impact만 두 배가 된다 |
| `pool_mode`를 사용자가 policy에 다시 선언 | 이미 `spec.pgbouncer.config`에 있는 사실이다. 두 곳에 적으면 어긋나고, 어긋나면 **게시가 조용히 무효**가 된다 |
| bare `KILL` | 그 데이터베이스의 모든 연결을 끊는다. admin 콘솔이 포함되면 `RESUME`을 보낼 수 없다 |
| Blue/Green도 기본을 "안 끊음"으로 | catch-up 시간이 client 연결 수명에 좌우된다. 전환 시간을 예측할 수 없으면 창 크기를 정할 수 없다 |
| 조작을 CR 필드로 직접 노출(`PAUSE`/`RELOAD` 선택) | 사용자가 pgbouncer 내부 동작을 알아야 고를 수 있다. **정책은 "무엇을 우선하는가"여야지 "어떤 명령을 쏘는가"가 아니다** |

## 결과

* **강제하는 것**: `spec.topologyPolicy`의 두 필드 (E1) · [scenarios/writer.md](../scenarios/writer.md)와 [scenarios/bluegreen.md](../scenarios/bluegreen.md)의 외부 동작 열 (E2)

* **포기한 것**: 조립이 병합 후 `pool_mode`를 읽어야 한다. **control이 pgbouncer 설정의 의미 하나를 알게 된다** — 설정 map을 해석 없이 통과시킨다는 단순함이 여기서 깨진다. 그 대가로 얻는 것은 `session` mode에서 게시가 무효가 되는 실패의 제거다

* **틀렸다는 신호**: `dropOldWriterConnections`를 켠 사용자가 대다수일 때. 그것은 옵션이 필요하다는 뜻이 아니라 **기본값이 틀렸다는 뜻**이다
