# observe/assemble — 판단으로 넘기는 복사

**이 문서가 답하는 질문**: 캐시와 CR 을 어떻게 한 값으로 옮기는가.

장르: 규범 · 수명: 리팩터링 시

대응: `internal/observe/assemble.go`

---

## 조립은 여기 있지만 주체가 아니다

캐시와 CR을 읽어 `Snapshot` 하나로 복사하는 단계도 이 패키지에 있다. 자기 주기를 갖지 않고 control 틱의 첫 단계로 실행된다.

**복사이지 참조가 아니다.** 워커들이 계속 쓰는 중이므로, `Snapshot`이 캐시를 참조하면 control이 판단하는 도중에 값이 바뀐다. 그렇게 생긴 오류는 재현되지 않아 테스트로 잡을 수 없다.

---

***

## Snapshot에 담기는 것

조립이 위 전부를 한 값으로 복사한다.

| 묶음 | 내용 |
|---|---|
| 시각·자원 | `Now` · CR |
| **주기 사실** | `DiscoveryInterval` · `MonitorInterval` · B/G 타임아웃들 — **control이 순수 함수로 남으려면 주기도 인자여야 한다** |
| 트리거 | 업그레이드 트리거 |
| manager | 자기 관측 |
| 프로브 | **엣지 · 레벨 · 토큰** |
| SQL | discovery · target discovery · Blue/Green 메타데이터 함수 |
| **이름** | resolve — 이름 하나하나가 지금 가리키는 IP 와 그것을 언제 봤나 |
| RDS | **마지막 시도**와 **마지막 성공**을 따로 (아래) |
| Kubernetes | 워크로드 · 게시된 것 |

**주기가 Snapshot에 들어간다는 것이 중요하다.** control이 "이 관측이 낡았는가"를 판정하려면 정상 주기를 알아야 하는데, 그것을 밖에서 읽으면 순수성이 깨진다.

**target discovery는 source discovery와 독립이다.** 별도 lane이며 자기 deployment 신원을 반드시 갖는다.

```go
// epoch 은 이 틱의 RDSWorker.Register 가 준 값이다 ([reconcile.md](reconcile.md)).
func Assemble(c *Cache, cr CRKey, spec control.SpecFacts, epoch uint64, now time.Time) control.Snapshot
```

**RDS 사실은 등록 세대가 맞을 때만 담는다.**

```text
RDSEntry.RegistrationEpoch == epoch   ->  담는다
다르다                                ->  담지 않는다.  캐시에는 남겨 둔다
```

**게시 직전 대조로는 못 막는 것이 있다.** 그쪽은 **늦게 도착한 결과**를 막는데, 등록 A 의 결과가 **이미 캐시에 들어간 뒤** spec 이 B 로 바뀌면 그것은 늦게 온 것이 아니라 **먼저 와 있던 것**이다 ([observe-rds.md](observe-rds.md)).

**지우지 않고 가린다.** 다음 회차가 그 자리를 덮으므로 지울 이유가 없고, 지우면 실패가 이어질 때 되돌아갈 값도 없다.

**그래서 `Register` 가 조립보다 먼저다.** 대조할 `epoch` 이 그때 정해진다.

**RDS 는 시도와 성공이 따로 온다.** 조립이 `RDSEntry` 를 그대로 나눠 담는다 ([observe-cache.md](observe-cache.md)).

```text
LatestAttempt   ->  RDSFacts 의 결과·시각·오류.  표시와 진단이 쓴다
LastSuccess     ->  cluster · instances · Blue/Green 그림과 그 StartedAt
                    판정이 쓰는 것은 이쪽이다
```

**갱신을 누가 왜 요청했는지는 담지 않는다.** 요청은 `Decision` 이 내고 워커가 받으며, 조립이 읽는 것은 **결과 하나**다 — 요청 출처를 스냅샷에 실으면 판정이 그것을 보고 분기하게 되고, 그러면 전체 그림 하나라는 성질이 깨진다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestAssemble_CopiesNotReferences` | 조립 뒤 캐시를 바꿔도 Snapshot이 안 바뀐다 |
