# bluegreen — 전환 단계

**이 문서가 답하는 질문**: Blue/Green 스위치오버가 진행될 때 무엇이 일어나야 하는가.

장르: 명세 · 수명: 요구사항 변경 시

대응: `internal/control/bluegreen.go` · acceptance 한 묶음 (E3)

**감지**는 [../spec/bluegreen.md](../spec/bluegreen.md)가 소유한다. 이 문서는 감지 뒤의 **단계와 좌표**를 다룬다. 이 시나리오만 상한이 없다 — 다른 시나리오를 다 합친 것보다 경우의 수가 많고, 줄이려다 놓친 조건이 실제로 사고를 냈다.

***

## 왜 다른 시나리오와 다른가

failover는 인스턴스가 역할을 바꾸는 것이지만, Blue/Green은 **이름이 가리키는 실체가 통째로 교체되는** 사건이다.

1. `aurora_replica_status()`가 이것을 인지하지 못한다
2. 호스트 이름이 살아 있는 채로 다른 인스턴스를 가리키게 된다 — stale DNS가 적이다
3. green에는 임시 이름이 있고, 그 이름은 나중에 죽는다
4. **Aurora 측에서 스위치 자체가 실패할 수 있고, 그러면 blue로 되돌아간다**

***

## 실측 타임라인

스위치오버 명령을 `t0`으로 둔 1회 추적이다.

| t        | 사건                                         |
| -------- | ------------------------------------------ |
| +8.6s    | **blue writer가 읽기 전용으로 잠긴다.** 연결은 아직 살아 있다 |
| +11.0s   | blue 인스턴스 셧다운, 연결 끊김                       |
| +11.2s   | **green writer가 쓰기 허용으로 풀린다**              |
| +24.6s   | blue 클러스터 명단이 green 인스턴스로 바뀐다              |
| +35.8s   | 이름 교체 완료                                   |
| +39.1s   | 원래 이름으로 연결 복구                              |
| +80\~84s | green 임시 이름이 죽는다                           |

**쓰기 공백은 약 2.6초**(+8.6s \~ +11.2s)다. 나머지 70여 초는 전부 이름과 DNS가 따라오는 시간이다.

***

## 좌표 — IP가 기본이고 이름은 폴백이다

**전환 창에서 새 물리로 가는 유일하게 안정적인 좌표는 IP다.**

| 좌표                 | 창 동안                       |
| ------------------ | -------------------------- |
| green 인스턴스 **IP**  | **끊기지 않는다**                |
| green 임시 이름        | +80\~84s에 죽는다              |
| blue 인스턴스 endpoint | 초기 다운 후 약 30초 사용 불가        |
| 표준명                | +39s에 복구되지만 그때까지 못 쓴다      |
| cluster endpoint   | 전환을 따라가지 못한다. **참조하지 않는다** |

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

***

## 타겟 지도는 창이 열리면 고정된다

|  | 타겟 지도                          |
| ------ | ------------------------------ |
| 준비모드   | **가변** — green 멤버가 늘거나 줄면 따라간다 |
| 창 개방 후 | **고정** — 창을 열 때의 지도로 끝까지 간다    |

창 안에서 지도를 계속 갱신하면, 전환 중에 흔들리는 토폴로지를 쫓아다니며 검증되지 않은 좌표로 게시하게 된다. **창을 열 때 확인한 좌표로 그 전환을 끝낸다.**

green 멤버가 창 중에 바뀌었다면 그것은 다음 판정의 입력이지 이번 전환의 입력이 아니다.

***

## 창은 `SWITCHOVER_IN_PROGRESS`에서 연다

메타데이터 함수는 `SWITCHOVER_INITIATED`(임박)도 보여 주지만 **`SWITCHOVER_IN_PROGRESS`를 트리거로 삼는다.** RDS 경로도 같은 값을 본다.

`INITIATED`는 스위치 명령 직후에 뜬다. 실측으로 blue 쓰기가 잠기는 것은 **+8.6초**이므로, `INITIATED`에서 `PAUSE`하면 실제 쓰기 공백(2.6초)보다 훨씬 긴 시간을 막게 된다.

`INITIATED`는 관측하되 창을 열지 않는다 — 곧 온다는 예고이므로 폴링을 올릴 근거는 된다.

***

## 단계

| (phase, step)    | 판단 조건                                                            | 커밋하는 것                      | 외부 동작                                                       |
| ---------------- | :--------------------------------------------------------------- | --------------------------- | ----------------------------------------------------------- |
| `Suspect/Started` **(옵셔널)** | 메타데이터를 못 씀 AND blue writer `read_only=true` 관측 | 의심 시각 · 근거 | **없음 — 아무것도 게시하지 않는다** |
| `Switch/Started` | (메타데이터 `IN_PROGRESS` **OR** `Suspect` 확정) AND 현재 호스트가 blue | 대상 green 좌표 · 게시 generation · **한방 여부** | 아래 — **한방/두방으로 갈린다** |
| `Switch/Done`    | `Switch/Started` 게시 generation에 **agent ack 수렴** | 수렴한 generation | 없음 |
| `Resume/Started` **(두방만)** | `Switch` 완료 AND (**green writer 쓰기 개방 관측** **OR** 메타데이터 `POST` **OR** `switchResumeTimeout` 만료) | 게시 generation | **`RESUME`** |
| `Resume/Done` **(두방만)** | `Resume/Started` 게시 generation에 ack 수렴 | 수렴한 generation | 없음 |
| `Settle/Started` | `Resume` 완료 AND **클러스터 writer·reader 엔드포인트 각각에 green IP 출현** | 표준명 좌표 · 게시 generation | **`RELOAD`만 — `PAUSE` 없음** |
| `Settle/Done`    | `Settle/Started` ack 수렴 AND (메타데이터 `COMPLETED` OR `switchTimeout` 만료) | 수렴한 generation | 없음 → **커서 해제** |

### 메타데이터에 의존하는 모든 자리에 `OR` 대안이 있다

| 단계 | 메타데이터 | 대안 |
|---|---|---|
| `Switch/Started` | `IN_PROGRESS` | **`Suspect` 확정** |
| `Resume/Started` | `POST` | **green 쓰기 개방 관측** · `switchResumeTimeout` 만료 |
| `Settle/Started` | *(안 쓴다)* | 클러스터 엔드포인트에 green IP |
| `Settle/Done` | `COMPLETED` | `switchTimeout` 만료 |

**이것이 이 시나리오의 견고함을 정한다.** 함수가 없어도, 전환 중에 에러를 내도, 완료 후 배포가 사라져도 **모든 단계가 진행된다.**

그래서 **부재의 종류를 구분하지 않는다** — 조회 실패인지 빈 결과인지 가르려면 에러 문자열을 파싱해야 하고, 그렇게 얻는 것이 없다 ([../spec/observation.md](../spec/observation.md)).

- `Switch/Started` — 함수를 못 쓰는 환경은 `IN_PROGRESS`를 **볼 수 없다.** `Suspect`가 그 길이다
- `Resume/Started` — `SWITCHOVER_IN_POST_PROCESSING`은 **함수에만 있고 RDS API에는 없다.** 함수 없는 환경이 `POST`만 기다리면 매번 `switchResumeTimeout`을 꽉 채운다. **green 쓰기 개방은 프로브로 보이고 실측 +11.2s로 더 빠르다**

`Prepare`는 커서가 아니라 **모드**다. deployment가 있으면 폴링이 올라가고 그 상태로 며칠도 대기한다.

**대기는 단계가 아니다** ([../spec/state.md](../spec/state.md)). `Switch/Done`에 머물며 green 개방을, `Resume/Done`에 머물며 표준명 복귀를 기다린다. 각 대기의 기준 시계는 그 `Done`의 `since`다.

### 한방인지 먼저 정한다

> **`Switch/Started` 진입 시점에 green writer 쓰기 개방이 이미 관측되었는가.**

그렇다면 **한방**이다 — 전환이 이미 끝났다는 뜻이다. `Suspect`에서 그것을 보고 들어오는 경로가 그것이다.

**한방은 `suspend`를 무시한다.** 이미 끝났으므로 blue에 **멈출 쓰기가 남아 있지 않다.** `PAUSE`를 걸어도 구하는 것이 없고 응답이 안 올 위험만 진다 — failover에 `PAUSE`를 붙이지 않는 것과 **정확히 같은 논리**다 ([ADR 0013](../decisions/0013-host-change-is-two-axes.md)).

그래서 `Resume` phase도 한방에는 없다. **거를 것이 아니라 애초에 생기지 않는다.**

### 메소드를 고른다

`Switch/Started`가 게시할 때 [메소드 넷](../spec/agent.md) 중 하나를 고른다. `pool_mode`는 보지 않는다.

| | `dropBlueConnections` | `suspendBlueWriteConnections` | 메소드 |
|---|---|---|---|
| **두방** | `false` | `false` | `Reload` |
| **두방** | `false` | **`true`** (기본) | `PauseReloadResume` |
| **두방** | **`true`** (기본) | `false` | `ReloadKill` |
| **두방** | **`true`** (기본) | **`true`** (기본) | `PauseReloadKillResume` |
| **한방** | `false` | *(무시)* | `Reload` |
| **한방** | **`true`** (기본) | *(무시)* | `ReloadKill` |

**둘 다 기본이 켜짐**이므로 두방의 기본 경로는 `PauseReloadKillResume`, 한방은 `ReloadKill`이다.

**`suspend`가 하는 일**은 전환 동안 쓰기를 멈춰 그 사이 요청을 큐에 담는 것이다. 끊기지 않고 새 host로 나가므로 logical replication catch-up이 짧아진다. 대가는 그 구간의 지연이다.

**`kill`이 하는 일**은 blue를 붙들고 있는 client를 끊어 놓아 주게 하는 것이다. 끄면 그 client는 자기 연결이 끝날 때까지 blue를 붙든다 — **blue는 아직 살아 있으므로 오류는 아니고 수렴이 늦을 뿐이다.** 그래서 `pool_mode`로 분기하지 않는다 ([ADR 0013](../decisions/0013-host-change-is-two-axes.md)).

**`RESUME`은 별도 세대로 온다.** green writer가 열렸는지는 매니저만 알기 때문이고, 그래서 `Resume` phase가 따로 있다.

### `Settle`에 `PAUSE`가 없는 이유

**같은 물리로의 이름 갈아타기**이기 때문이다. IP로 가던 것을 표준명으로 바꾸는 것뿐이라 연결을 끊을 이유가 없다.

정착은 급하지 않다. blue endpoint 부활과 green 이름 소멸의 순서에 보장이 없으므로 **타이밍을 맞추려 하지 않고 검증 통과를 기다린다** — 그동안 IP 경로가 트래픽을 계속 나른다.

검증은 표준명 endpoint를 프로브해 **주소가 기대 IP와 일치하고 role이 맞는지** 보는 것이다.

### RESUME은 역할별로 따로 푼다

|  | RESUME 조건                           |
| ------ | ----------------------------------- |
| writer | **green writer 쓰기 개방 관측 OR 메타데이터 `POST` OR `switchResumeTimeout` 만료** |
| reader | 즉시 — green reader는 처음부터 정상이다        |

**전체 배리어를 두지 않는다.** writer가 열리기를 기다리느라 reader 트래픽까지 멈출 이유가 없다. 그리고 green이 아직 안 열렸는데 writer를 풀면 대기자들이 에러만 받는다.

***

## 두 경로

전환을 **진행 중에** 잡았는지 **끝난 뒤에** 잡았는지로 갈린다.

|             | 판정                                    | 조작                                 | 커밋                             |
| ----------------- | ------------------------------------- | ---------------------------------- | ------------------------------ |
| **두방** — 진행 중에 잡음 | green 개방을 **아직 못 봤다**                  | `PAUSE`-`RELOAD`-`KILL` … `RESUME` | `Switch` → `Resume` → `Settle` |
| **한방** — 이미 끝난 뒤  | `Switch` 진입 시점에 green 개방을 **이미 봤다**    | `RELOAD`-`KILL` (**`PAUSE` 없음**)   | `Switch` → `Settle`            |

한방에 `Resume`이 없는 이유는 **`PAUSE`를 걸지 않기 때문**이다. 기다릴 것이 없어서 건너뛰는 것이 아니라, 멈출 쓰기가 없어서 애초에 멈추지 않는다.

**한방도 green IP를 게시한다.** 이름이 이미 green을 가리켜도 그것으로 충분하지 않다 — **이름이 green을 가리키는 것과 pgbouncer가 그 이름을 green IP로 해석하는 것은 다르다.** `dns_max_ttl` 동안 옛 IP가 pooler 안에 캐시돼 있을 수 있고, IP 직결이 그것을 우회한다.

문자열이 바뀌므로 `RELOAD`가 `close_needed`를 세우고 `KILL`이 대상을 찾을 수 있다. **게시하는 문자열이 그대로면 `RELOAD`는 아무 일도 하지 않는다** — 그것이 한방을 이름으로 처리하지 않는 실질적 이유다.

**`KILL` 여부는 한방에서도 사용자 선택이다.** `dropBlueConnections`가 정하고 한방 전용 예외는 없다.

> **`Switch/Done`은 이 프로젝트에서 유일하게 "걸어 놓은 상태"다.** 두방 경로만 그렇다 — `RESUME`을 미룬 채 커밋하므로 그 지점에서 커서를 버리면 PgBouncer가 멈춘 채 남는다. **한방은 `PAUSE`를 걸지 않으므로 이 위험이 없다.** *"모든 step 경계는 버려도 안전하다"*([writer.md](writer.md))의 유일한 예외이며, **만료되어도** **`RESUME`은 반드시 나가야 한다.**

***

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

**의심 구간에는 아무것도 게시하지 않는다.** 활성 설정이 blue로 남아 있으므로 재시작해도 blue로 부팅하고, 취소되면 **되돌릴 것이 없다.**

**immediate가 실패해도 막히지 않는다.** green writer의 쓰기 개방은 그 자체로 강한 근거다 — 그것을 봤다는 것은 이미 전환이 끝났다는 뜻이므로 hold할 이유가 없다.

### `Suspect`는 커서를 갖는다 — 옵셔널하고 후퇴 가능하다

**옵셔널이다.** 메타데이터를 쓸 수 있으면 `IN_PROGRESS`를 바로 보고 `Switch`로 직행하므로 이 phase를 거치지 않는다.

**커서를 갖는 이유는 재시작이다.** 커서가 없으면 재시작이 *"+8.6s에 read-only를 봤다"*는 사실과 가속을 함께 잃고, 다음 관측까지 다시 눈이 먼다. 실측에서 green 개방이 +11.2s이므로 **그 2.6초 구간을 잃는 것이 곧 전환을 놓치는 것이다.**

커밋하는 것은 **의심 시각과 근거**뿐이다. 게시 generation이 없다 — 게시하지 않으므로.

| 나가는 길 | 조건 |
|---|---|
| **`Switch`로 전진** | RDS immediate로 스위치 시작 확정 **OR** green writer 쓰기 개방 관측 |
| **취소** | blue writer가 `read_only=false`로 돌아옴 — 오판이었다 |
| **취소** | `switchTimeout` 만료 |

> **후퇴가 아니라 커서 해제다.** 다만 그 해제가 **완료가 아니라 취소**를 뜻하는 유일한 자리다.

[ADR 0006](../decisions/0006-phase-is-a-transition-cursor.md)의 "후퇴 없음"은 그대로다 — `Suspect`에서 `Switch`로만 가고 뒤로 가지 않는다. 커서 해제는 이미 그 규칙의 예외로 적혀 있다 ([../spec/state.md](../spec/state.md)).

**새로운 것은 해제의 의미가 둘로 갈린다는 점이다.**

| 해제 | 뜻 | 어디서 |
|---|---|---|
| 완료 | 전환이 끝났다 | `Settle/Done` |
| **취소** | **전환이 일어나지 않았다** | **`Suspect`** |

취소가 안전한 근거는 **부작용이 없다는 것 하나**다. `Suspect`는 게시하지 않으므로 커서를 버려도 세상에 아무 일도 일어나지 않는다. 다른 phase는 이미 게시했기 때문에 버리면 그 게시가 고아가 된다 — 그래서 그쪽 만료는 취소가 아니라 강행이다.

**오판이 실재한다.** blue writer의 `read_only=true`는 B/G 말고도 나온다 — 수동 설정 변경, failover 중 강등. 그때 `Switch`로 밀고 나가면 **일어나지 않은 전환을 실행한다.** 그래서 되돌아갈 길이 필요하고, 그 길이 안전한 것이 이 phase의 설계 조건이다.

**만료 동작이 `Switch` 이후와 반대인 것도 같은 이유다.** `Switch` 이후의 만료는 게시한 것을 마무리하려고 **강행**하지만, `Suspect`의 만료는 게시한 것이 없으니 **취소**한다.

***

## `switchTimeout`은 관측이 고장났을 때의 방어다

**창이 열려 있다는 것은 IP 좌표로 라우팅하고 있다는 뜻이다.** 그 상태에서 관측이 고장나면 — 메타데이터 함수도 RDS API도 답하지 않으면 — **DB는 정상인데 우리만 잘못된 host를 가리킨 채 영원히 남는다.**

그래서 `switchTimeout`은 컷오프가 아니라 **강제 종료**다.

> 만료되면 **스위치오버가 완료된 것으로 간주하고 창을 닫는다.**

AWS JDBC/Python wrapper가 기본 3분을 쓴다. 우리 기본값은 `2m`이다.

### 만료 시 phase별로 하는 일

목표는 하나다 — **가장 최근 원본 discovery의 인스턴스 엔드포인트로 게시하고 커서를 해제한다.** IP 좌표를 버리고 이름으로 돌아가는 것이며, `Settle`이 하려던 일을 검증 없이 강행하는 것이다.

| 만료 시 phase | 걸려 있는 것 | 하는 일 |
|---|---|---|
| `Suspect/Started` | **없음 — 게시한 것이 없다** | **취소.** 커서만 지운다 |
| `Switch/Started` | ack 대기 · suspend면 `PAUSE` | **`Resume`을 먼저 강제**하고 `Settle` 강행 |
| `Switch/Done` | suspend면 `PAUSE` | 같음. 다만 보통 `switchResumeTimeout`이 먼저 터진다 |
| `Resume/Started` · `Resume/Done` | 없음 | `Settle` 강행 |
| `Settle/Started` | ack 대기 | 이미 표준명을 게시했다. 커서만 해제한다 |

**`Suspect`만 강행이 아니라 취소다.** 게시한 것이 없으니 마무리할 것도 없다.

**강행한 게시의 ack 수렴은 기다리지 않는다.** `switchTimeout`이 지난 뒤에 또 기다리면 만료가 무력화된다. 기다리지 않아도 유실되는 것이 없다 — **host 게시는 커서가 풀린 뒤 정상 수렴 루프가 같은 표준명을 계속 추구하고, `RESUME`은 `agent.selfResumeAfter`가 받는다.** 두 안전망이 이미 있다.

**`PAUSE`가 걸려 있으면 무슨 일이 있어도 `RESUME`이 먼저 나간다.** 창을 닫으면서 멈춘 채 남기면 그것이 가장 나쁜 결말이다.

**`Settle` 강행은 health 게이트를 건너뛴다.** 관측을 믿을 수 없어 닫는 것이므로, 그 관측으로 healthy를 기다리면 영원히 끝나지 않는다. 표준 엔드포인트 이름은 DNS가 결국 옳은 곳을 가리키므로 **모르는 채로 이름에 맡기는 것이 IP를 붙들고 있는 것보다 안전하다.**

### 연장은 근거가 있을 때만 한다

장기 트랜잭션이나 큰 복제 지연으로 스위치가 실제로 오래 걸릴 수 있다. **진행 중임을 관측했다면** 창을 늘린다.

```text
만료 10초 전  →  스위치 상태 확인
                   ├─ 진행 중을 관측  →  30초 연장
                   ├─ 완료 · 실패     →  그대로 닫는다
                   └─ 근거 없음       →  연장하지 않는다
```

> 이전 초안은 *"근거가 없다는 이유로 연장을 거부하지 않는다"*고 적었다. **정확히 반대다** — 근거 없이 연장하면 관측 고장 시 창이 영원히 닫히지 않고, 그것이 `switchTimeout`이 막으려는 유일한 실패다.

상태 확인 수단이 없으면 RDS 조회를 요청하되 **그 결과를 기다리느라 흐름을 막지 않는다.** 못 받으면 연장 없이 닫힌다.

***

## `switchResumeTimeout`은 `Resume`을 강제하는 타이머다

**`PAUSE`의 최대 시간**이다. `Switch/Done`에서 green 개방을 기다리는 동안 이 시간이 되면 **개방을 못 봤어도 `Resume/Started`로 강제 진입한다.**

포기가 아니라 **전이**다. green이 아직 안 열렸다면 풀린 트래픽이 read-only 오류를 받지만, 계속 멈춰 있으면 `query_wait_timeout`에 걸려 어차피 오류가 되고 **그때는 회복 경로도 없다.**

`switchTimeout`(`2m`)보다 훨씬 짧은 `30s`인 이유다 — **`PAUSE`를 오래 붙들 이유가 없다.**

***

## 실패와 롤백

**Aurora 측 스위치가 실패하면 blue로 되돌아간다.** 관측으로는 green writer가 read-write로 열리지 않거나 read-only로 되돌아가고, blue가 부활한다.

**전용 롤백 절차를 만들지 않는다.** 커서를 해제하면 정상 계산이 다시 blue를 가리키고, 같은 수렴 루프가 되돌린다 — 최신 사실이 이긴다.

이것은 [ADR 0006](../decisions/0006-phase-is-a-transition-cursor.md)의 "후퇴 없음"과 충돌하지 않는다. **phase가 뒤로 가는 것이 아니라 전환이 끝나는 것**이다. 되돌아가는 것은 호스트이지 커서가 아니다.

어느 시점에 죽어도 재시작 후 첫 틱이 **\[커서 + 좌표 + 현재 generation + 프로브 관측]만으로** 같은 판단에 도달해야 한다.

***

## TLS 조건

**IP 직결은 hostname 검증과 양립하지 않는다.** 프로토콜 수준의 제약이며 AWS wrapper의 IP 치환도 같은 제약을 갖는다.

* 렌더 기본값은 `server_tls_sslmode=require` — 암호화는 유지하고 IP와 호환된다

* `verify-ca`도 IP와 호환된다(체인 검증만, hostname 비교 없음)

* 사용자가 `verify-full`을 명시하면 **준비모드부터** **`require`로 낮춘다**. B/G 대응의 특이 사항으로 알린다

***

## 멤버 비대칭

blue와 green의 멤버 수는 다를 수 있다(사용자가 스위치 전 green에서 증설·감축).

* **쌍이 잡힌 멤버**: 각자의 green 좌표로 바꾼다. pair는 정적 값이 아니라 **매 갱신마다 현재 writer/reader 역할로 다시 정렬**한다 — 양쪽에서 failover가 나면 역할이 달라진다

* **green에만 있는 멤버**: 스위치 전에 아무것도 만들지 않는다. 스위치 후 discovery에 자기 이름으로 등장하면 **일반 reader 경로**가 받는다 ([reader.md](reader.md)). 스위치 직후 read 용량이 잠깐 비지만 정합성 문제는 없다

* **blue에만 있는 멤버**: 기존 missing 게이트가 정리한다

**전용 코드를 만들지 않는다.** 비대칭은 일반 경로가 흡수한다.

***

## transient green 이름을 새 호스트로 오인하지 않는다

스위치 중 `aurora_replica_status`에 자동 생성 green 이름(`<원본>-green-<6자>`)이 잠깐 뜬다. discovery가 이 접미사를 **표준명으로 정규화**하므로 목록에는 표준명만 들어간다 — 기존 backend를 갈아 끼우는 것이지 새 호스트가 생기는 것이 아니다.

사용자가 green에서 직접 추가한 멤버는 이 패턴이 아니므로 정규화되지 않고, 스위치 후 자기 이름으로 등장해 일반 reader 경로를 탄다.

***

## fast mode는 셋을 가속한다

|     | 준비모드 | 창         |
| --------- | ---- | --------- |
| control 틱 | 1s   | **100ms** |
| monitor   | 1s   | **100ms** |
| 메타데이터 함수  | 1s   | **100ms** |
| discovery | 3s   | 3s (그대로)  |

**가속은 이 CR에만 걸린다.**

**B/G 창이 열려 있는 동안 failover 창은 억제한다.** 한 토폴로지 교란은 한 시나리오만 처리한다 — 계층과 근거는 [ADR 0015](../decisions/0015-judgment-has-a-priority.md).

***

## 미확정

*(비어 있음 — 열린 것이 생기면 여기 적는다)*

***

## acceptance

| 이름                                               | 잠그는 것                |
| ------------------------------------------------ | -------------------- |
| `TestBlueGreen_PrepareOpensNoCursor`             | `Prepare`는 모드다       |
| `TestBlueGreen_SuspectPublishesNothing`          | 의심 구간은 게시하지 않는다      |
| `TestBlueGreen_SuspectSurvivesRestart`           | 커서를 갖는 이유 — 가속과 근거가 남는다 |
| `TestBlueGreen_SuspectCancelsOnReadWriteReturn`  | 오판이면 되돌아간다           |
| `TestBlueGreen_SuspectCancelsOnExpiry`           | 만료는 강행이 아니라 취소다      |
| `TestBlueGreen_SuspectIsSkippedWhenMetadataWorks` | 옵셔널 phase 다          |
| `TestBlueGreen_TargetMapFreezesAtWindowOpen`     | 창 안에서 지도가 바뀌지 않는다    |
| `TestBlueGreen_UsesIPNotName`                    | 좌표는 IP가 기본           |
| `TestBlueGreen_FallsBackToNameWhenIPUnreachable` | IP 폴백                |
| `TestBlueGreen_TwoShotHoldsUntilGreenWritable`   | 두방 경로                |
| `TestBlueGreen_OneShotSkipsPause`                | 한방은 `PAUSE`를 걸지 않는다   |
| `TestBlueGreen_OneShotIgnoresSuspendOption`      | 이미 끝난 전환에 멈출 쓰기가 없다  |
| `TestBlueGreen_OneShotDecidedAtSwitchEntry`      | 한방 판정은 진입 시점의 관측이다   |
| `TestBlueGreen_ReaderResumesWithoutWaiting`      | 역할별 개별 진행, 배리어 없음    |
| `TestBlueGreen_ResumeAlwaysRunsOnExpiry`         | 걸어 놓은 것은 반드시 푼다      |
| `TestBlueGreen_WindowExtendsOnlyWithEvidence`    | 근거 없이 연장하지 않는다       |
| `TestBlueGreen_ExpiryForcesSettleWithoutHealth`  | 만료는 검증 없이 이름으로 돌아간다  |
| `TestBlueGreen_ExpiryResumesBeforeSettle`        | 멈춘 채 닫지 않는다           |
| `TestBlueGreen_ResumeEntersOnGreenWritable`      | `POST` 없이도 `Resume`에 든다 |
| `TestBlueGreen_SwitchEntersViaSuspectPath`       | 함수 없이도 창이 열린다         |
| `TestBlueGreen_SettleReloadsWithoutPause`        | 이름 갈아타기에 `PAUSE`가 없다 |
| `TestBlueGreen_FailedSwitchConvergesBackToBlue`  | 전용 롤백 없이 되돌아온다       |
| `TestBlueGreen_TransientGreenNameNormalized`     | 새 호스트로 오인하지 않는다      |
| `TestBlueGreen_SuppressesFailoverWindow`         | 한 교란에 한 시나리오         |
| `TestBlueGreen_AccelerationIsPerCR`              | 다른 CR은 그대로           |
| `TestBlueGreen_OneStepPerTick`                   | 한 틱에 한 단계            |
