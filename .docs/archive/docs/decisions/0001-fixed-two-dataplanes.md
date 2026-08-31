# 0001. 고정된 두 개의 data plane

날짜: 2026-07-28 · 상태: **범위 한정** — zone aware/filter 도입 전까지 유효 ([reader.md](../reader.md))

## 맥락

operator는 Aurora cluster 앞에 PgBouncer를 둔다. Aurora topology는 failover, reader 증감, Blue/Green 전환으로 계속 바뀐다. 이 변화를 Kubernetes 리소스로 어떻게 표현할지가 첫 갈림길이었다.

이전 구현은 Aurora instance마다 Deployment와 Service를 만들었다. topology가 바뀌면 워크로드가 생기고 사라졌다.

## 결정

operator가 관리하는 워크로드는 CR당 **항상 둘**이다.

```text
<cr>-writer Service -> <cr>-writer Deployment -> Aurora writer 1개
<cr>-reader Service -> <cr>-reader Deployment -> Aurora readers N개
```

Aurora topology가 어떻게 바뀌어도 이 개수와 이름은 변하지 않는다. Service selector는 role별 고정 label만 본다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| instance마다 Deployment/Service | topology 변경이 워크로드 생성·삭제가 된다. client는 사라지는 endpoint를 향해 연결을 들고 있고, 전환 중 연결이 끊긴다. 게다가 "몇 개가 있어야 하는가"가 관측에 의존하므로 관측이 불완전할 때 워크로드를 지우는 위험이 생긴다 |
| 워크로드 1개 + PgBouncer 내부에서 read/write 분리 | writer와 reader는 pool 크기·타임아웃·연결 수명이 다르고, 장애 시 격리되어야 한다. 한 프로세스에 두면 reader 폭주가 writer를 죽인다 |
| Aurora cluster endpoint에 그대로 붙기 | reader endpoint의 DNS 기반 분산은 전환 지연이 크고, 어떤 instance로 갔는지 관측할 수 없다. failover 시 stale DNS로 read-only 오류가 새어 나간다 |

## 결과

- **강제하는 것**: [I-2](../invariants.md#i-2-client-routing과-database-routing을-나눈다) — client routing은 고정 Service가, database routing은 backend host가 맡는다
- **포기한 것**: instance 단위의 세밀한 Kubernetes 수준 제어. instance별 리소스 분리나 instance별 정책은 불가능하다
- **틀렸다는 신호**: reader 사이에 Kubernetes 수준에서 격리해야 할 요구(instance별 리소스 쿼터, instance별 네트워크 정책)가 실제로 생기는 경우. 그때는 role 축이 아니라 다른 축으로 나눠야 한다
