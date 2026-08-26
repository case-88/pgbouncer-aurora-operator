# 0026. readiness는 cache sync를 뜻한다

날짜: 2026-08-26 · 상태: 유효

## 맥락

controller-runtime 0.22.1 manager는 health·metrics server를 시작하고 모든 replica의 informer cache sync를 기다린 뒤 leader election을 시작한다. follower도 최신 cache를 가진 정상 standby다. readiness를 leadership과 같게 두면 replica 셋 중 둘이 항상 NotReady이고 rollout·alert가 정상 상태를 장애처럼 읽는다.

## 결정

`/healthz`는 process 생존, `/readyz`는 manager 시작과 informer cache sync 완료를 뜻한다. leader 여부는 readiness 조건이 아니다. cache sync 전에는 Ready가 아니고, sync 실패로 manager가 끝나면 health도 실패한다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| leader만 Ready | 정상 follower가 상시 NotReady이고 readiness가 leadership 표시가 된다 |
| HTTP server가 뜨면 즉시 Ready | 초기 list가 끝나기 전에 인계 가능하다고 거짓말한다 |
| 별도 follower warmup loop | controller-runtime이 이미 leader election 전에 cache를 sync한다 |

## 결과

leader 장애 때 follower는 새 list를 기다리지 않고 이미 sync된 cache로 leader runnable을 시작한다. Deployment Ready replica 수가 정상 standby를 포함한다.
