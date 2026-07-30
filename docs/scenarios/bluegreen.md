### `KILL`이 `PAUSE`를 완료시킨다

`PAUSE`는 모든 server 연결이 끊길 때까지 **응답하지 않는다.** 붙들고 있는 client가 스스로 끝내지 않으면 영원히 안 끝나므로, **`PAUSE`를 끝내는 것은 다른 세션에서 날리는 `KILL_CLIENT`다.** 순차로 쓰면 `KILL`에 도달하지 못한다.

끊지 않기로 했으면(`dropBlueConnections: false`) 예산이 끝날 때 **그 쿼리를 취소한다** — `RESUME`으로는 못 푼다. 원자성을 잃을 뿐 전환은 완료된다.

`RELOAD`는 `PAUSE`가 반환된 **직후**다. `PAUSE` 동안 쌓인 요청이 어느 host로 갈지는 `RELOAD` 시점에 정해지므로 늦출수록 잘못된 큐가 자란다.

절차·admin 연결 풀·데드라인은 [../spec/agent.md](../spec/agent.md)가 소유한다.

### `KILL`이 기본인 이유

failover와 정반대다. 거기서는 Aurora가 이미 연결을 끊었지만, 여기서는 **아무도 끊지 않았고 blue를 잠그는 것이 목적 자체다.** blue 쓰기를 일찍 잠글수록 logical replication catch-up이 짧아진다.

끄면(`dropBlueConnections: false`) `PAUSE`가 client의 자연 종료만 기다리므로 **catch-up 시간이 client 연결 수명에 좌우되어** 창 크기를 예측할 수 없다. 그래도 전환 자체는 성립하므로 옵션으로 둔다 ([ADR 0012](../decisions/0012-connection-handling-is-a-policy.md)).

대상은 `state = 'active' AND database <> 'pgbouncer'`다. **`waiting` client는 죽이지 않는다** — 그들을 살려 새 host로 넘기는 것이 `PAUSE`의 목적이다.

# bluegreen — 전환 단계

**이 문서가 답하는 질문**: Blue/Green 스위치오버가 진행될 때 무엇이 일어나야 하는가.

장르: 명세 · 수명: 요구사항 변경 시 · 분량 상한 없음

대응: `internal/control/bluegreen.go` · acceptance 한 묶음 (E3)

**감지**는 [../spec/bluegreen.md](../spec/bluegreen.md)가 소유한다. 이 문서는 감지 뒤의 **단계와 좌표**를 다룬다. 이 시나리오만 상한이 없다 — 다른 시나리오를 다 합친 것보다 경우의 수가 많고, 줄이려다 놓친 조건이 실제로 사고를 냈다.

---

## 왜 다른 시나리오와 다른가

failover는 인스턴스가 역할을 바꾸는 것이지만, Blue/Green은 **이름이 가리키는 실체가 통째로 교체되는** 사건이다.

1. `aurora_replica_status()`가 이것을 인지하지 못한다
2. 호스트 이름이 살아 있는 채로 다른 인스턴스를 가리키게 된다 — stale DNS가 적이다
3. green에는 임시 이름이 있고, 그 이름은 나중에 죽는다
4. **Aurora 측에서 스위치 자체가 실패할 수 있고, 그러면 blue로 되돌아간다**

---

## 실측 타임라인

스위치오버 명령을 `t0`으로 둔 1회 추적이다.

| t | 사건 |
|---|---|
| +8.6s | **blue writer가 읽기 전용으로 잠긴다.** 연결은 아직 살아 있다 |
| +11.0s | blue 인스턴스 셧다운, 연결 끊김 |
| +11.2s | **green writer가 쓰기 허용으로 풀린다** |
| +24.6s | blue 클러스터 명단이 green 인스턴스로 바뀐다 |
| +35.8s | 이름 교체 완료 |
| +39.1s | 원래 이름으로 연결 복구 |
| +80~84s | green 임시 이름이 죽는다 |

**쓰기 공백은 약 2.6초**(+8.6s ~ +11.2s)다. 나머지 70여 초는 전부 이름과 DNS가 따라오는 시간이다.

---

## 좌표 — IP가 기본이고 이름은 폴백이다

**전환 창에서 새 물리로 가는 유일하게 안정적인 좌표는 IP다.**

| 좌표 | 창 동안 |
|---|---|
| green 인스턴스 **IP** | **끊기지 않는다** |
| green 임시 이름 | +80~84s에 죽는다 |
| blue 인스턴스 endpoint | 초기 다운 후 약 30초 사용 불가 |
| 표준명 | +39s에 복구되지만 그때까지 못 쓴다 |
| cluster endpoint | 전환을 따라가지 못한다. **참조하지 않는다** |

이름은 창의 **일부만** 덮는다. green 이름과 표준명의 교대에는 순서·간격 보장이 없다.

> 이전 초안은 "이름이 IP보다 빨리 복구된다"고 적었는데, 그 실측은 **폐기되는 blue 인스턴스의 IP**였다. 우리가 가야 할 green의 IP는 처음부터 끝까지 살아 있다.

**IP를 못 읽으면 green 엔드포인트 이름으로 폴백한다.** IP는 VPC 내부에서만 유효하고, operator 프로브 성공이 agent 도달성의 근사다.

### 2단 모니터

green 좌표는 바뀔 수 있으므로 두 겹으로 본다.

```text
① 엔드포인트 모니터  <green>.<domain>  →  현재 IP 발견
② 그 IP:port 를 직접 재프로브          →  도달성 검증
   ↳ 직접 도달 안 되면 좌표에서 IP를 버리고 이름으로 폴백
```

쓰기 개방 신호는 ①의 값을 보존한다. 폴백이 늘 안전하므로 단일 패스로 판정한다.

### 포트

`inet_server_port()`는 접속한 포트를 그대로 돌려주므로(tautology) **프로브로는 green 전용 포트를 알 수 없다.** `DescribeDBInstances`의 `Endpoint.Port`를 잡아 두고, 프로브 접속과 전환 좌표가 모두 그 값을 쓴다. green이 cluster 포트와 달라도 정확하다.

---

## 타겟 지도는 창이 열리면 고정된다

| | 타겟 지도 |
|---|---|
| 준비모드 | **가변** — green 멤버가 늘거나 줄면 따라간다 |
| 창 개방 후 | **고정** — 창을 열 때의 지도로 끝까지 간다 |

창 안에서 지도를 계속 갱신하면, 전환 중에 흔들리는 토폴로지를 쫓아다니며 검증되지 않은 좌표로 게시하게 된다. **창을 열 때 확인한 좌표로 그 전환을 끝낸다.**

green 멤버가 창 중에 바뀌었다면 그것은 다음 판정의 입력이지 이번 전환의 입력이 아니다.

---

## 창은 `SWITCHOVER_IN_PROGRESS`에서 연다

메타데이터 함수는 `SWITCHOVER_INITIATED`(임박)도 보여 주지만 **`SWITCHOVER_IN_PROGRESS`를 트리거로 삼는다.** RDS 경로도 같은 값을 본다.

`INITIATED`는 스위치 명령 직후에 뜬다. 실측으로 blue 쓰기가 잠기는 것은 **+8.6초**이므로, `INITIATED`에서 `PAUSE`하면 실제 쓰기 공백(2.6초)보다 훨씬 긴 시간을 막게 된다.

`INITIATED`는 관측하되 창을 열지 않는다 — 곧 온다는 예고이므로 폴링을 올릴 근거는 된다.

---

## 단계

| (phase, step) | 커밋하는 것 | 외부 동작 |
|---|---|---|
| `Switch/Started` | 대상 green 좌표 · 게시 generation | **`PAUSE` ‖ (옵션) `KILL_CLIENT` → `RELOAD`** |
| `Switch/Done` | 수렴한 generation | 없음 |
| `Resume/Started` | 게시 generation | **`RESUME`** |
| `Resume/Done` | 수렴한 generation | 없음 |
| `Settle/Started` | 표준명 좌표 · 게시 generation | **`RELOAD`만 — `PAUSE` 없음** |
| `Settle/Done` | 수렴한 generation | 없음 → **커서 해제** |

`Prepare`는 커서가 아니라 **모드**다. deployment가 있으면 폴링이 올라가고 그 상태로 며칠도 대기한다.

**대기는 단계가 아니다** ([../spec/state.md](../spec/state.md)). `Switch/Done`에 머물며 green 개방을, `Resume/Done`에 머물며 표준명 복귀를 기다린다. 각 대기의 기준 시계는 그 `Done`의 `since`다.

### `RELOAD`는 `PAUSE` 직후여야 한다

`PAUSE` 동안 client 요청은 끊기지 않고 **큐에 쌓인다.** 그 큐가 어느 host를 향할지는 `RELOAD` 시점에 정해지므로, `RELOAD`를 늦추면 그동안 쌓인 요청이 **옛 host를 향한 큐**가 된다.

그래서 드레인 유예나 `KILL`을 앞에 두지 않는다. `PAUSE`가 이미 진행 중 작업의 완료를 기다리므로 별도 유예는 같은 대기를 두 번 만들 뿐이다.

### `KILL`이 기본인 이유

failover와 정반대다. 거기서는 Aurora가 이미 연결을 끊었지만, 여기서는 **아무도 끊지 않았고 blue를 잠그는 것이 목적 자체다.** blue 쓰기를 일찍 잠글수록 logical replication catch-up이 짧아진다.

끄면(`dropBlueConnections: false`) catch-up 시간이 **client 연결 수명에 좌우되어** 창 크기를 예측할 수 없다. 그래도 `PAUSE`-`RELOAD`-`RESUME`만으로 전환은 성립하므로 옵션으로 둔다 ([ADR 0012](../decisions/0012-connection-handling-is-a-policy.md)).

**여기서 끊는 것은 backend가 아니라 client 연결 자체다.** `PAUSE`가 *"모든 server 연결이 끊길 때까지 반환하지 않으므로"*(pgbouncer 문서) 그 시점에 backend는 이미 없다. 남은 것은 큐에서 대기하는 client이고, 그것을 끊어 애플리케이션이 새로 붙게 만드는 것이 이 옵션의 의미다.

그래서 **failover의 `close_needed` 선별 기준을 여기 쓸 수 없다** — `PAUSE` 뒤에는 `close_needed`인 server 행이 존재할 수 없어 빈 집합을 고른다 ([ADR 0012](../decisions/0012-connection-handling-is-a-policy.md)).

`KILL_CLIENT`는 `SHOW CLIENTS`의 `id`를 받고, **`database = 'pgbouncer'`는 반드시 제외한다** — admin 콘솔을 끊으면 이어서 `RESUME`을 보낼 손이 없어진다.

### `Settle`에 `PAUSE`가 없는 이유

**같은 물리로의 이름 갈아타기**이기 때문이다. IP로 가던 것을 표준명으로 바꾸는 것뿐이라 연결을 끊을 이유가 없다.

정착은 급하지 않다. blue endpoint 부활과 green 이름 소멸의 순서에 보장이 없으므로 **타이밍을 맞추려 하지 않고 검증 통과를 기다린다** — 그동안 IP 경로가 트래픽을 계속 나른다.

검증은 표준명 endpoint를 프로브해 **주소가 기대 IP와 일치하고 role이 맞는지** 보는 것이다.

### RESUME은 역할별로 따로 푼다

| | RESUME 조건 |
|---|---|
| writer | **green writer의 read-write가 관측된 뒤** |
| reader | 즉시 — green reader는 처음부터 정상이다 |

**전체 배리어를 두지 않는다.** writer가 열리기를 기다리느라 reader 트래픽까지 멈출 이유가 없다. 그리고 green이 아직 안 열렸는데 writer를 풀면 대기자들이 에러만 받는다.

---

## 두 경로

전환을 **진행 중에** 잡았는지 **끝난 뒤에** 잡았는지로 갈린다.

| | 조작 | 커밋 |
|---|---|---|
| **두방** — 진행 중에 잡음 | `PAUSE`-`RELOAD`-`KILL` … `RESUME` | `Switch` → `Resume` → `Settle` |
| **한방** — 이미 끝난 뒤 | `PAUSE`-`RELOAD`-`KILL`-`RESUME` 한 번에 | `Switch` → `Settle` |

한방에 `Resume`이 없는 이유는 기다릴 것이 없기 때문이다. 이미 green이 열려 있다.

> **`Switch/Done`은 이 프로젝트에서 유일하게 "걸어 놓은 상태"다.** 두방 경로는 `RESUME`을 미룬 채 커밋하므로, 그 지점에서 커서를 버리면 PgBouncer가 멈춘 채 남는다. *"모든 step 경계는 버려도 안전하다"*([writer.md](writer.md))의 유일한 예외이며, **만료되어도 `RESUME`은 반드시 나가야 한다.**

---

## 함수를 못 쓰는 환경 — 의심 경로

```text
준비모드
  └─ monitor가 blue writer의 read_only=true 감지          (실측 +8.6s)
       └─ 의심 · fast mode 가속 · 아직 아무것도 게시하지 않는다
            ├─ RDS immediate 성공 → 스위치 시작 이후 확인 → Switch (두방)
            └─ immediate 거부·타임아웃
                 └─ green writer 쓰기 개방 관측            (실측 +11.2s)
                      → Switch (한방)
```

**의심 구간에는 아무것도 게시하지 않는다.** 활성 설정이 blue로 남아 있으므로 재시작해도 blue로 부팅하고, 만료되면 **되돌릴 것이 없다.**

**immediate가 실패해도 막히지 않는다.** green writer의 쓰기 개방은 그 자체로 강한 근거다 — 그것을 봤다는 것은 이미 전환이 끝났다는 뜻이므로 hold할 이유가 없다.

의심은 phase가 아니다. 커서를 열지 않고, 실패하면 다음 틱에 같은 관측에서 재유도한다.

---

## 창은 연장된다 — 만료는 컷오프가 아니다

스위치는 항상 짧지 않다. **장기 트랜잭션이 물려 있거나 복제 지연이 크면** green이 blue를 따라잡을 때까지 기다렸다가 전환하므로 창 바운드를 넘길 수 있다.

시계만 보고 닫으면 **진행 중인 전환을 놓친다.**

```text
만료 10초 전  →  스위치 상태 확인
                   ├─ 진행 중  →  30초 연장
                   └─ 완료·실패 →  그대로 닫는다
```

상태를 확인할 수단이 없으면 RDS 조회를 요청하되 **그 결과를 기다리느라 흐름을 막지 않는다.** 근거가 없다는 이유로 연장을 거부하지도 않는다.

`switchTimeout`과 `switchResumeTimeout`은 CR 필드다 — 스위치 소요가 워크로드마다 다르고 Aurora 콘솔에서도 지정한다.

---

## 실패와 롤백

**Aurora 측 스위치가 실패하면 blue로 되돌아간다.** 관측으로는 green writer가 read-write로 열리지 않거나 read-only로 되돌아가고, blue가 부활한다.

**전용 롤백 절차를 만들지 않는다.** 커서를 해제하면 정상 계산이 다시 blue를 가리키고, 같은 수렴 루프가 되돌린다 — 최신 사실이 이긴다.

이것은 [ADR 0006](../decisions/0006-phase-is-a-transition-cursor.md)의 "후퇴 없음"과 충돌하지 않는다. **phase가 뒤로 가는 것이 아니라 전환이 끝나는 것**이다. 되돌아가는 것은 호스트이지 커서가 아니다.

어느 시점에 죽어도 재시작 후 첫 틱이 **[커서 + 좌표 + 현재 generation + 프로브 관측]만으로** 같은 판단에 도달해야 한다.

---

## TLS 조건

**IP 직결은 hostname 검증과 양립하지 않는다.** 프로토콜 수준의 제약이며 AWS wrapper의 IP 치환도 같은 제약을 갖는다.

- 렌더 기본값은 `server_tls_sslmode=require` — 암호화는 유지하고 IP와 호환된다
- `verify-ca`도 IP와 호환된다(체인 검증만, hostname 비교 없음)
- 사용자가 `verify-full`을 명시하면 **준비모드부터 `require`로 낮춘다**. B/G 대응의 특이 사항으로 알린다

---

## 멤버 비대칭

blue와 green의 멤버 수는 다를 수 있다(사용자가 스위치 전 green에서 증설·감축).

- **쌍이 잡힌 멤버**: 각자의 green 좌표로 바꾼다. pair는 정적 값이 아니라 **매 갱신마다 현재 writer/reader 역할로 다시 정렬**한다 — 양쪽에서 failover가 나면 역할이 달라진다
- **green에만 있는 멤버**: 스위치 전에 아무것도 만들지 않는다. 스위치 후 discovery에 자기 이름으로 등장하면 **일반 reader 경로**가 받는다 ([reader.md](reader.md)). 스위치 직후 read 용량이 잠깐 비지만 정합성 문제는 없다
- **blue에만 있는 멤버**: 기존 missing 게이트가 정리한다

**전용 코드를 만들지 않는다.** 비대칭은 일반 경로가 흡수한다.

---

## transient green 이름을 새 호스트로 오인하지 않는다

스위치 중 `aurora_replica_status`에 자동 생성 green 이름(`<원본>-green-<6자>`)이 잠깐 뜬다. discovery가 이 접미사를 **표준명으로 정규화**하므로 목록에는 표준명만 들어간다 — 기존 backend를 갈아 끼우는 것이지 새 호스트가 생기는 것이 아니다.

사용자가 green에서 직접 추가한 멤버는 이 패턴이 아니므로 정규화되지 않고, 스위치 후 자기 이름으로 등장해 일반 reader 경로를 탄다.

---

## fast mode는 셋을 가속한다

| | 준비모드 | 창 |
|---|---|---|
| control 틱 | 1s | **100ms** |
| monitor | 1s | **100ms** |
| 메타데이터 함수 | 1s | **100ms** |
| discovery | 3s | 3s (그대로) |

**가속은 이 CR에만 걸린다.**

**B/G 창이 열려 있는 동안 failover 창은 억제한다.** 한 토폴로지 교란은 한 시나리오만 처리한다.

---

## 미확정

- **한방의 조작이 `RELOAD`만으로 충분한지** — 이름이 이미 green을 가리키므로 새 연결은 저절로 옳게 간다. 다만 기존 server 연결이 폐기될 blue IP를 붙들고 있을 수 있어 `KILL`이 필요한지 확인해야 한다
- **`switchTimeout`에서 agent 데드라인을 어떻게 쪼개는가** — `PAUSE`가 끝내 반환되지 않을 때의 경로는 [../spec/agent.md](../spec/agent.md)가 정한다. 남은 예산을 어떤 비율로 나눌지가 남았다
- **`RESUME` 포기 조건** — green writer가 끝내 열리지 않을 때 대기자를 언제 에러로 전환하는지
- **메타데이터 함수의 두 번의 단절** — 전환 중 조회 실패, 완료 후 함수 무효. 그 부재를 무엇으로 읽을지
- **연쇄 스위치오버** — 창 중에 또 다른 B/G가 시작되는 경우

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestBlueGreen_PrepareOpensNoCursor` | `Prepare`는 모드다 |
| `TestBlueGreen_SuspectPublishesNothing` | 의심 구간은 게시하지 않는다 |
| `TestBlueGreen_TargetMapFreezesAtWindowOpen` | 창 안에서 지도가 바뀌지 않는다 |
| `TestBlueGreen_UsesIPNotName` | 좌표는 IP가 기본 |
| `TestBlueGreen_FallsBackToNameWhenIPUnreachable` | IP 폴백 |
| `TestBlueGreen_TwoShotHoldsUntilGreenWritable` | 두방 경로 |
| `TestBlueGreen_OneShotSkipsResume` | 한방 경로 |
| `TestBlueGreen_ReaderResumesWithoutWaiting` | 역할별 개별 진행, 배리어 없음 |
| `TestBlueGreen_ResumeAlwaysRunsOnExpiry` | 걸어 놓은 것은 반드시 푼다 |
| `TestBlueGreen_WindowExtendsWhileInProgress` | 만료는 컷오프가 아니다 |
| `TestBlueGreen_SettleReloadsWithoutPause` | 이름 갈아타기에 `PAUSE`가 없다 |
| `TestBlueGreen_FailedSwitchConvergesBackToBlue` | 전용 롤백 없이 되돌아온다 |
| `TestBlueGreen_TransientGreenNameNormalized` | 새 호스트로 오인하지 않는다 |
| `TestBlueGreen_SuppressesFailoverWindow` | 한 교란에 한 시나리오 |
| `TestBlueGreen_AccelerationIsPerCR` | 다른 CR은 그대로 |
| `TestBlueGreen_OneStepPerTick` | 한 틱에 한 단계 |
