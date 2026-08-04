# writer — failover

**이 문서가 답하는 질문**: writer가 바뀌면 무엇이 일어나야 하는가.

장르: 명세 · 수명: 요구사항 변경 시

대응: `internal/control/writer.go` · acceptance 한 묶음 (E3)

***

## 워크로드는 이 시나리오가 만들지 않는다

여기가 내놓는 것은 **backend host 목록 하나**다.

```text
writer.go  ->  Decision.Publish[writer].Hosts   ->  ConfigMap  ->  agent 가 RELOAD
```

Deployment·Service·PDB 는 `Decision.Workload` 가 나르고, 그것은 **spec 의 함수라 topology 와 축이 다르다** ([control.md](control.md)). topology 가 바뀌었다고 Pod 를 건드리면 failover 마다 데이터플레인이 재시작한다 ([I-3](invariants.md#i-3-topology-change는-pod-rollout을-만들지-않는다)).

---

## 왜 단계가 필요한가

writer 교체 자체는 한 번의 게시로 끝난다. 단계가 필요한 이유는 **reader 쪽**이다.

```text
전         writer=[w1]   reader=[r1, r2]
w1 죽음 → r1 승격
그냥 계산하면  writer=[r1]   reader=[r2]      ← reader가 2개에서 1개로
```

failover 직후 reader 하나가 writer로 빠져나가면 **남은 reader의 부하가 두 배**가 된다. 그런데 곧 돌아올 old writer가 그 자리를 채운다. 몇 초 뒤 되돌아올 축소를 지금 반영할 이유가 없다.

그래서 **창**을 연다 — old writer가 돌아올 때까지 reader 목록을 그대로 둔다.

```text
창 중      writer=[r1]   reader=[r1, r2]    ← reader 그대로. 게시할 것이 없다
w1 회복 후  writer=[r1]   reader=[w1, r2]    ← 여기서 한 번 스왑
```

**창의 정체는 "reader 축소 금지"다.** 그래서 reader ConfigMap은 창을 닫을 때 딱 한 번 바뀐다.

동결이 아니라 축소 금지인 이유는 **필요한 게시는 나가야 하기 때문**이다. 2멤버 클러스터처럼 실제 reader가 남지 않는 경우, fallback 목록은 `Switch`에서 writer와 **함께** 게시된다. 읽기가 갈 곳을 잃은 채로 창이 열려 있으면 안 된다 ([I-11](invariants.md#i-11-reader-풀은-비지-않는다)).

***

## 실측이 정하는 것

2멤버 클러스터에서 failover를 30회 반복해 1초 간격으로 관측한 값이다. `t0`은 RDS `Started failover` 이벤트다.

| t      | 사건                                                                                    | 이 시나리오에 주는 것      |
| ------ | ------------------------------------------------------------------------------------- | ----------------- |
| +6.2s  | 새 writer가 재시작 후 writer로 응답 시작. **`aurora_replica_status()`가 같은 순간 새 topology를 보여 준다** | 감지 가능한 가장 이른 시점   |
| +6.4s  | 구 writer 재시작 시작. **`aurora_replica_status()`에서 사라진다**                                 | 아래                |
| +15.3s | writer endpoint DNS가 새 writer로 전환                                                     | 우리는 여기까지 기다리지 않는다 |
| +16.8s | 구 writer가 reader로 복귀. 목록에 다시 나타난다                                                     | 창을 닫는 시점          |
| +41.6s | reader endpoint DNS가 구 writer로 전환 (최대 57.7s)                                          | 우리가 피하는 것         |

**`aurora_replica_status()`가 endpoint DNS보다 9\~35초 빠르다.** 이것이 topology 권위를 endpoint가 아니라 이 뷰로 잡은 이유이자([ADR 0003](decisions/0003-sql-discovery-is-writer-authority.md)), 이 operator가 빠른 이유다. discovery 3s 주기면 최악 +9.2s에 감지하므로 writer endpoint DNS(+15.3s)보다 앞선다.

그리고 endpoint에 그대로 맡기면 **reader 트래픽이 약 35초간 writer 인스턴스로 향한다**(+6.2s\~+41.6s). 이 시나리오가 존재하는 이유의 절반이 그것이다.

### 구 writer는 사라졌다가 돌아온다

+6.4s부터 +16.8s까지 **구 writer가** **`aurora_replica_status()`** **출력에서 아예 빠진다**(8.8\~13.7s). 2멤버 클러스터가 잠시 1멤버로 보인다.

**그래도 이 시나리오는 게시를 바꾸지 않는다.** 그 시점에 writer host 는 이미 바뀌었고 구 writer 는 애초에 reader host 목록에 없었다.

**하지만 프로브는 계속 돈다.** 부재 8.8\~13.7초는 missing 유예 30초 안이므로 **타겟 지도에 그대로 남는다** ([gates.md](gates.md)). 사라지자마자 빼면 missing 게이트가 할 일이 없어진다 — *"인정하면 프로브를 끄고 지운다"* 가 그 게이트의 정의다.

창을 닫는 조건이 그 덕을 본다 — **"구 writer 가 목록에 다시 나타나고, 그다음 프로브가 health 게이트를 통과"** 인데, **프로브가 이미 돌고 있으므로 나타난 직후부터 센다.** 껐다 켜면 `healthyThreshold` 를 처음부터 세게 되어 그만큼 창이 길어진다.

### 창은 주도권이다

주도권 계층은 [ADR 0015](decisions/0015-judgment-has-a-priority.md)가 소유한다. 그 판정은 **시나리오 밖**에서 내려오므로 `writer.go`가 `reader.go`를 알지 않는다.

창 동안 `reader.go`는 자기 판단으로 reader 목록을 **줄이지** 못한다. 그러지 않으면 승격된 인스턴스를 즉시 빼서, 이 시나리오가 막으려는 축소를 그대로 일으킨다. 늘리는 쪽(fallback, 복귀한 host)은 막지 않는다.

---

## fast mode

창이 열려 있는 동안 **control 틱과 monitor 프로브를 함께 100ms로 올린다. discovery만 원래 주기 그대로다.**

| | 창 밖 | 창 안 |
|---|---|---|
| control 틱 | 1s | **100ms** |
| monitor | 10s | **100ms** |
| discovery | 3s | **3s (그대로)** |

**control 틱을 올리는 이유는 "한 틱에 한 단계" 때문이다.** 이 시나리오는 네 번 커밋하므로, 1s 틱이면 아무 지연이 없어도 전환에만 4초가 든다. 100ms면 0.4초다. 틱 속도가 곧 전환 속도다 ([state.md](state.md)).

**monitor를 올리는 이유는 health 게이트 때문이다.** 새 writer가 재시작을 마치고 응답을 시작한 뒤 게이트를 통과해야 투입되는데, 10s 주기로는 `healthyThreshold`를 채우는 데만 수십 초가 걸린다. 100ms면 지속 시간 조건(`healthyAfter`)이 실질 기준이 되어 **5초 남짓에 통과**한다.

**discovery를 올리지 않는 이유는 이미 충분히 빠르기 때문이다.** 새 topology는 +6.2s에 보이고 3s 주기면 최악 +9.2s에 잡는다. 더 조여도 Aurora가 더 일찍 알려 주지 않는다.

2멤버 클러스터에서 이것이 특히 중요하다. 승격된 인스턴스가 곧 유일한 reader이므로, 그것이 healthy로 판정되는 시각이 곧 **읽기가 살아나는 시각**이다.

창은 `topologyPolicy.oldWriterWaitTimeout`(기본 **30초**)에 닫힌다 ([crd.md](crd.md)). 닫히면 두 주기 모두 원래대로 돌아간다.

**가속은 이 CR에만 걸린다.** 다른 CR의 워커와 틱은 그대로다.

***

## 진입

discovery가 확정한 writer가 직전에 게시된 writer와 다를 때 연다. 권위는 `aurora_replica_status()`이고, monitor 프로브는 writer를 확정하지 못한다 ([ADR 0003](decisions/0003-sql-discovery-is-writer-authority.md)).

근거가 부족하면 열지 않는다. 무엇이 부족인지는 [evidence.md](evidence.md)가 정한다.

***

## 단계

| (phase, step)    | 커밋하는 것                                | 외부 동작                   | 다음으로 가는 조건                                |
| ---------------- | ------------------------------------- | ----------------------- | ----------------------------------------- |
| `Switch/Started` | newWriter · oldWriter · 게시 generation | **writer ConfigMap 게시** | —                                         |
| `Switch/Done`    | 수렴한 generation                        | 없음                      | 게시 generation에 대한 agent ack 수렴            |
| `Settle/Started` | 스왑할 reader 목록 · 게시 generation         | **reader ConfigMap 게시** | —                                         |
| `Settle/Done`    | 수렴한 generation                        | 없음                      | 게시 generation에 대한 ack 수렴 → **커서 해제**      |

### 메소드를 고른다

`Switch/Started`가 게시할 때 [메소드 넷](agent.md) 중 하나를 고른다. **조작을 조립하지 않는다.**

| `dropOldWriterConnections` | 메소드 |
|---|---|
| `false` (기본) | `reload` |
| `true` | `reloadKill` |

**failover는 `PAUSE` 경로를 쓰지 않는다.** Aurora가 이미 옛 writer 연결을 끊었으므로 멈출 쓰기가 남아 있지 않고, 거기서 `PAUSE`를 걸면 쓰기 공백만 늘린다 ([ADR 0013](decisions/0013-host-change-is-two-axes.md)).

같은 이유로 **기본은 끊지 않는다.** 여기서 또 끊으면 그 사이 새 writer로 재연결한 client까지 끊는다.

`pool_mode`도 보지 않는다 — 붙들고 있을 server 연결 자체가 Aurora 쪽에서 이미 사라졌다.

**oldWriter가 `deleting`이면 기다리지 않는다.** unhealthy가 재시작인지 삭제인지는 프로브로 구별할 수 없으므로 RDS immediate로 확인한다. 삭제라면 돌아오지 않으므로 **만료를 기다리지 않고 창을 닫는다** — 2멤버에서 writer 인스턴스를 삭제한 경우가 이것이다.

**대기는 단계가 아니다.** `Switch/Done`에 머물면서 oldWriter가 목록에 다시 나타나고 health 게이트를 통과하기를 기다린다. 만료 시계의 기준은 `Switch/Done`의 `since`이며, 그것이 이미 재시작을 넘는다 — 대기 전용 phase를 두면 같은 사실을 두 번 커밋하게 된다 ([state.md](state.md)).

운영자에게 보이는 "대기 중"은 표시의 일이다. `report`와 로그가 맡는다.

`Settle`에서 게시하는 reader 목록은 두 갈래다.

* **회복** — reader에서 newWriter를 빼고 oldWriter를 넣는다

* **만료** — reader에서 newWriter만 뺀다. oldWriter는 넣지 않는다

만료는 실패가 아니다. oldWriter를 기다리는 것을 포기하고 정상 상태로 돌아가는 것이다.

***

## reader 목록은 reader가 만든다

`writer.go`는 "지금 창 중이다"라는 사실만 넘기고, 실제 목록은 `reader.go`가 만든다. reader 목록을 만드는 책임이 한 곳에 있어야 failover든 reader 사망이든 같은 규칙을 탄다.

[I-11](invariants.md#i-11-reader-풀은-비지-않는다)은 이 시나리오 안에서도 그대로다. 창 중이든 아니든 reader 풀은 비지 않는다.

***

## 중단과 재진입

**창 중에 writer가 또 바뀌면 이 전환을 버리고 새로 연다.** Aurora 토폴로지 변경은 단방향이고, 최신 사실이 항상 이긴다 ([ADR 0006](decisions/0006-phase-is-a-transition-cursor.md)).

버려도 안전한 이유는 **모든 step 경계가 그렇게 설계되어 있기 때문**이다. 이 시나리오는 걸어 놓고 나중에 푸는 상태를 만들지 않는다 — 게시는 그 자체로 완결이고, 기다리는 구간에는 부작용이 없다.

**근거가 부족해지면 아무것도 하지 않는다.** 커서는 그대로 두고 다음 틱을 기다린다 ([I-10](invariants.md#i-10-근거가-부족하면-판단하지-않는다)). 커서를 지우거나 되돌리지 않는다.

***

## acceptance

| 이름                                                | 잠그는 것                                  |
| ------------------------------------------------- | -------------------------------------- |
| `TestWriterChange_OpensWindowAndPublishesWriter`  | 진입과 첫 게시                               |
| `TestWriterChange_ReaderListDoesNotShrink`        | 창의 정의 — **줄지 않는다.** 늘어나는 것은 막지 않는다 |
| `TestWriterChange_FallbackPublishesDuringWindow`   | 2멤버에서 reader 가 없으면 창 안에서도 게시한다 |
| `TestWriterChange_SwapsOnOldWriterRecovery`       | 회복 경로 — 목록 복귀 + health 게이트 통과          |
| `TestWriterChange_ReaderCannotShrinkDuringWindow` | 창이 주도권을 갖는다                            |
| `TestWriterChange_SwapsOnExpiry`                  | 만료 경로 — oldWriter를 넣지 않는다              |
| `TestWriterChange_ExpiryClockSurvivesRestart`     | 만료 기준은 `Switch/Done`의 `since` |
| `TestWriterChange_SecondFailoverReplacesCursor`   | 최신 사실이 이긴다                             |
| `TestWriterChange_HoldsWhenEvidenceMissing`       | 커서를 유지한 채 아무것도 하지 않는다                  |
| `TestWriterChange_OneStepPerTick`                 | 한 틱에 한 단계                              |
| `TestWriterChange_PicksMethodByKillOption`        | 두 조합이 정확히 그 메소드를 고른다              |
| `TestWriterChange_NeverUsesPauseMethods`          | failover 는 `PAUSE` 경로를 고르지 않는다        |

재시작 시험은 phase를 직접 주입하지 않는다. 실제 커밋과 게시 경계를 통과시킨다 ([build/plan.md](build/plan.md)).
