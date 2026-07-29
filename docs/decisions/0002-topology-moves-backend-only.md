# 0002. topology 변경은 backend host 교체로만 표현한다

날짜: 2026-07-28 · 상태: 유효

## 맥락

[0001](0001-fixed-two-dataplanes.md)로 워크로드는 고정됐다. 그러면 "writer가 바뀌었다"를 무엇으로 전달할 것인가가 남는다.

Kubernetes에는 이걸 표현할 수단이 여럿 있다 — Pod label 교체, Service selector 변경, Deployment env 변경, ConfigMap 갱신. 이전 구현은 앞의 두 개를 썼고, 전환 때마다 rollout과 endpoint 변동이 발생했다.

## 결정

topology 변경은 **Desired ConfigMap의 backend host 목록**으로만 전달한다. Pod 안의 config-agent가 그것을 읽어 PgBouncer를 reload 한다.

Deployment 변경은 image·resources·probe 같은 **Pod spec 자체가 바뀔 때만** 쓴다. topology는 Pod spec에 도달하지 않는다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| Pod label 교체 + Service selector 전환 | endpoint가 흔들려 client 연결이 끊긴다. 정확히 이 operator가 막으려는 것이다. 또 전환이 EndpointSlice 전파 속도에 묶여 통제 불가능해진다 |
| Deployment env로 host 주입 | env 변경은 PodTemplateSpec 변경이므로 rollout이 발생한다. topology 변경마다 전체 재기동이 된다 |
| PgBouncer가 DNS로 직접 해석 | 전환 시점을 operator가 통제할 수 없고, 언제 반영됐는지 확인할 방법이 없다. ack가 없으면 [I-5](../spec/invariants.md#i-5-모든-시나리오는-멱등하다)의 수렴 확인이 불가능하다 |
| agent 없이 operator가 admin console에 직접 접속 | operator가 모든 Pod의 개별 상태를 추적해야 하고, Pod 교체 시 경합한다. Pod 내부 부작용은 Pod 안에서 실행하는 편이 재시작 의미론이 단순하다 |

## 결과

- **강제하는 것**: [I-3](../spec/invariants.md#i-3-topology-change는-pod-rollout을-만들지-않는다) · [I-4](../spec/invariants.md#i-4-agent는-판단하지-않는다)
- **포기한 것**: Kubernetes 원시 기능만으로 끝내는 단순함. agent라는 두 번째 바이너리와 operator↔agent 계약이 영구적인 비용으로 남는다
- **틀렸다는 신호**: agent 계약이 desired/ack 이상으로 복잡해지기 시작할 때. agent가 판단을 요구하기 시작하면 경계가 잘못 그어진 것이다
