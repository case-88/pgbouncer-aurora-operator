# 0025. leader Lease identity는 operator-id를 따른다

날짜: 2026-08-26 · 상태: 유효

## 맥락

`operator-id`가 같은 replica는 같은 CR 소유 그룹이고 하나만 활동해야 한다. 다른 operator-id는 같은 namespace에서도 서로 다른 CR을 관리하므로 동시에 활동할 수 있어야 한다. Lease 이름을 전역 하나로 두면 독립 그룹이 서로를 막고, 별도 flag로 받으면 같은 소유 그룹이 다른 Lease를 써 leader가 둘 될 수 있다.

## 결정

Lease 이름은 `operator-id`에서 결정적으로 유도한다. 빈 값은 `pgba-leader-default`, 그 밖은 `pgba-leader-` 뒤에 operator-id SHA-256의 앞 16 hex를 붙인다. 알고리즘은 rolling update 중 두 Lease가 생기지 않도록 운영 계약으로 고정한다.

Lease namespace는 downward API의 operator Pod namespace다. leader election이 켜졌는데 namespace를 읽지 못하면 기동을 거부한다. 인스턴스 표시 신원처럼 random fallback을 쓰지 않는다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| namespace당 Lease 하나 | 다른 operator-id 소유 그룹도 한 leader 자리를 두고 경쟁한다 |
| `--leader-election-id` flag | operator-id와 어긋나면 같은 CR 소유 그룹에 leader가 둘 생긴다 |
| watch scope까지 hash에 포함 | scope 변경 rollout 중 Lease가 갈려 dual leader가 될 수 있다 |

## 결과

같은 operator-id는 watch filter가 달라도 하나의 ownership group으로 fencing된다. Lease 이름과 namespace는 B-0d manager 배선이 만들고 사용자는 별도 knob를 갖지 않는다.
