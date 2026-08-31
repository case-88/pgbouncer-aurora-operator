# runtime manager — process 배선

**이 문서가 답하는 질문**: manager가 어떤 신원과 순서로 시작하고 언제 Ready가 되는가.

장르: 규범 · 수명: manager 배선이 바뀔 때

대응: `internal/runtime/manager.go`

실행 주체의 목록은 [concurrency.md](concurrency.md), flag와 검증은 [operator.md](operator.md)가 소유한다.

---

## 입구

```go
type ManagerIdentity struct {
    PodName      string
    PodNamespace string
}

func ReadManagerIdentity(getenv func(string) string, random func() string) ManagerIdentity
func LeaderLeaseName(operatorID string) string
func RunManager(ctx context.Context, opts config.ManagerOptions, id ManagerIdentity) error
```

`RunManager`는 scheme·metrics·health/readiness·cache·leader election을 잇고 판단하지 않는다. `ManagerIdentity.PodName`은 로그·status 표시용이라 없으면 random fallback을 쓴다. `PodNamespace`는 Lease 위치라 `LeaderElect=true`인데 비면 기동을 거부한다.

---

## Lease identity는 ownership group에서 나온다

```text
operator-id=""      -> pgba-leader-default
operator-id=team-a  -> pgba-leader-<sha256(team-a)의 앞 16 hex>
```

같은 operator-id replica만 같은 Lease에서 경쟁한다 ([ADR 0025](decisions/0025-leader-lease-follows-operator-id.md)). watch namespace·name은 hash에 넣지 않는다 — rollout 중 filter가 바뀌면 Lease가 갈려 dual leader가 될 수 있다.

Lease namespace는 operator Pod namespace다. 별도 Lease ID·namespace flag를 두지 않는다. controller-runtime의 Lease duration·renew deadline·retry period 기본값을 쓰고 knob를 추가하지 않는다. `LeaderElectionReleaseOnCancel=true`로 두며 manager가 끝나면 process도 즉시 끝나는 구조를 유지한다.

---

## 시작 순서

controller-runtime 0.22.1의 실제 순서를 그대로 탄다.

```text
HTTP server (health · metrics)
-> informer cache 시작과 sync
-> non-leader runnable
-> leader election
-> leader runnable
```

cache를 leader 뒤로 옮기는 별도 warmup을 만들지 않는다. 모든 replica가 election 전에 같은 cache 준비 경계를 지난다.

### health와 readiness

```text
/healthz  process와 manager loop가 살아 있다
/readyz   informer cache sync가 끝났다
```

follower도 cache가 준비된 정상 standby라 Ready다 ([ADR 0026](decisions/0026-readiness-means-cache-synced.md)). leader 여부를 readiness로 노출하지 않는다. cache sync 전에는 Ready가 아니며 sync 실패로 manager가 끝나면 health도 실패한다.

---

## server 표면

```text
metrics  --metrics-bind-address, 기본 HTTP :8080, 0이면 없음
health   --health-probe-bind-address, 기본 :8081
```

metrics용 public Service·Ingress를 만들지 않는다. HTTPS·Kubernetes auth는 요구가 생길 때 별도 설계한다 ([operator.md](operator.md)).

---

## runnable 대장 lock

B-0d에는 아직 domain runnable이 없다. 미래 주체를 no-op으로 등록하지 않는다.

```text
B-0d   등록된 subject가 concurrency 대장 밖이면 실패
각 배치 구현한 subject의 실제 기동 acceptance
B-15a manager 등록 목록 == 최종 대장 exact equality
```

이것은 제품 선택이 아니라 불완성 구현을 만들지 않으면서 E2를 단계적으로 올리는 test mechanics다. 상세 목록은 [concurrency.md](concurrency.md)가 갖는다.

---

## B-0d의 완료 모양

```text
manager process 기동
metrics·health endpoint 기동
cache sync
leader election
등록된 domain runnable 0개
```

아무것도 관측하거나 CR·ConfigMap을 쓰지 않는다. 빈 manager가 leader를 잡고 서 있는 것이 이 배치의 정상 결과다.

---

## 미확정

*(없음)*

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestManager_LeaseNameDerivedFromOperatorID` | 같은 ownership group만 같은 Lease를 쓴다 |
| `TestManager_LeaseNameIsStableAndDNSValid` | hash 알고리즘이 rolling update에서 안 갈린다 |
| `TestManager_LeaderElectionNeedsPodNamespace` | fencing 위치를 random으로 꾸미지 않는다 |
| `TestManager_FollowerReadyAfterCacheSync` | 정상 standby를 장애로 표시하지 않는다 |
| `TestManager_NotReadyBeforeCacheSync` | 빈 판단 입력으로 인계 가능하다고 말하지 않는다 |
| `TestManager_MetricsZeroDisablesServer` | controller-runtime disable 의미를 보존한다 |
| `TestManager_RegisteredSubjectsAreDeclared` | 대장 밖 실행 주체가 없다 |
| `TestManager_B0dStartsNoDomainRunnable` | 미래 placeholder를 만들지 않는다 |
