# bluegreen — 전환 단계

**이 문서가 답하는 질문**: Blue/Green 스위치오버가 진행될 때 무엇이 일어나야 하는가.

장르: 명세 · 수명: 요구사항 변경 시 · 분량 상한 200줄

대응: `internal/control/bluegreen.go` · acceptance 한 묶음 (E3)

**감지**는 [../spec/bluegreen.md](../spec/bluegreen.md)가 소유한다. 이 문서는 감지한 뒤의 **단계**만 다룬다.

---

## 왜 다른 시나리오와 다른가

failover는 인스턴스가 역할을 바꾸는 것이지만, Blue/Green은 **이름이 가리키는 실체가 통째로 교체되는** 사건이다. 그래서 셋이 다르다.

1. **`aurora_replica_status()`가 이것을 인지하지 못한다** — 그래서 전용 감지 경로가 있다
2. **호스트 이름이 살아 있는 채로 다른 인스턴스를 가리키게 된다** — stale DNS가 적이다
3. **green에는 임시 이름이 있고, 그 이름은 나중에 죽는다**

---

## 실측 타임라인

스위치오버 명령을 `t0`으로 둔 1회 추적이다.

| t | 사건 |
|---|---|
| +8.6s | **blue writer가 읽기 전용으로 잠긴다.** 연결은 아직 살아 있다 |
| +11.0s | blue 인스턴스 셧다운 시작, 연결 끊김 |
| +11.2s | **green writer가 쓰기 허용으로 풀린다** |
| +11.4s | blue 클러스터 엔드포인트 조회 실패 시작 |
| +24.6s | blue 클러스터 명단이 green 인스턴스로 바뀐다 |
| +35.8s | **이름 교체 완료** — green이 원래 이름을 갖는다 |
| +39.1s | 원래 이름으로 연결 복구 (이제 green writer를 가리킨다) |
| +80~84s | **green 임시 이름이 죽는다** |

**쓰기 공백은 약 2.6초**(+8.6s ~ +11.2s)다. RDS 이벤트도 "약 3초"라 적는다. 나머지 수십 초는 전부 이름과 DNS가 따라오는 시간이다.

### 세 가지가 여기서 나온다

**① 쓰기 잠김이 green 개방보다 2.6초 앞선다.** 그 사이 blue로 보낸 쓰기는 실패한다. PgBouncer `PAUSE`가 그 구간을 흡수한다 — 클라이언트는 에러 대신 잠깐 느린 응답을 본다.

**② 이름이 IP보다 빨리 복구된다.** 원래 이름은 +39s에 살아나지만(살아남은 green을 가리키게 바뀌므로), 폐기되는 blue 인스턴스의 IP는 +52s까지 끊긴다. AWS wrapper는 클라이언트 위치라 IP 치환을 쓰지만, **우리는 이름을 쓴다.**

**③ green 임시 이름은 이름 교체 후 약 45초 더 산다.** green 이름으로 갈아탔다가 되돌릴 때 쓸 수 있는 여유다. 다만 1회 관측값이고 DNS 캐시 영향일 수 있어 **여유를 믿고 설계하지 않는다.**

---

## 단계

| (phase, step) | 의미 | 외부 동작 |
|---|---|---|
| `Prepare` | B/G deployment 존재 확인, 좌표 수집 | 없음 — 메타데이터 폴링만 |
| `Switch/Started` | 전환 시작을 확정, 창 개방 | **PgBouncer 조작** |
| `Switch/Done` | ack 수렴 확인 | 없음 |
| `Hold/Started` | green writer 쓰기 개방 대기 | 없음 |
| `Hold/Done` | 개방 확인 또는 만료 | 없음 |
| `Settle/Started` | 최종 호스트 게시, 창 닫기 | **PgBouncer 조작** |
| `Settle/Done` | ack 수렴 확인 → **커서 해제** |  |

`Prepare`는 커서가 아니라 **모드**다. deployment가 있으면 메타데이터 폴링이 1s로 올라가고([../spec/bluegreen.md](../spec/bluegreen.md)), 그 상태로 며칠도 대기할 수 있다. 커서는 `Switch/Started`에서 열린다.

---

## 두 경로 — Hold가 있는 것과 없는 것

전환을 **진행 중에** 잡았는지 **끝난 뒤에** 잡았는지에 따라 갈린다.

**끝난 뒤에 확정되면 `Hold`가 필요 없다.** 이미 이름 교체까지 끝났으므로 원래 이름이 green writer를 가리키고 있다. 기다릴 것이 없으니 한 번의 조작으로 끝낸다.

**진행 중에 잡으면 `Hold`를 거친다.** blue는 이미 쓰기가 잠겼고 green은 아직 열리지 않은 구간이 있기 때문이다.

> **미확정 — 각 경로의 PgBouncer 조작 순서**
>
> `PAUSE` → (`KILL`) → `RELOAD` → `RESUME` 을 한 번에 흘리는 경로와, `RELOAD` 뒤 `RESUME` 을 미뤘다가 green 개방을 확인하고 푸는 경로가 있다. 그리고 호스트를 **green 임시 이름으로 한 번, 이름 교체 후 원래 이름으로 다시** 바꾸는 2회 변경이 필요한 경우가 있다.
>
> 어느 경로가 몇 번의 조작이고 호스트를 몇 번 바꾸는지 확정해야 한다. `Hold/Started`가 커밋되는 이유가 여기 달려 있다 — **`RESUME`을 미룬 채 커밋한다면 그것은 "걸어 놓고 나중에 푸는 상태"이므로, 창을 버려도 안전하다는 규칙([writer.md](writer.md))의 유일한 예외가 된다.**

---

## 창은 유한하다

`switchTimeout`과 `switchResumeTimeout`은 CR 필드다 — 스위치에 걸리는 시간이 워크로드마다 다르고 Aurora 콘솔에서도 지정한다 ([../spec/crd.md](../spec/crd.md)).

만료되면 창을 닫는다. **완료로 간주하고 정상 운영으로 돌아간다.** AWS wrapper도 같은 선택을 한다 — 180초 제한을 넘기면 실패가 아니라 완료로 본다. 무한히 기다리는 것보다 낫다.

가속은 이 CR에만 걸린다.

---

## 미확정

- **PgBouncer 조작 순서와 호스트 변경 횟수** (위 상자)
- **`Hold`에서 `RESUME`을 미루는지** — 미룬다면 step 경계가 안전하다는 규칙의 예외를 명시해야 한다
- **green 임시 이름을 거치는지** — 거친다면 되돌리는 시한을 무엇으로 잡는지. 45초는 1회 관측값이라 근거로 쓰기 약하다
- **메타데이터 함수가 두 번 끊긴다** — 전환 중 조회 실패, 그리고 완료 후 함수 무효. 그 부재를 무엇으로 읽을지 정해야 한다

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestBlueGreen_PrepareRaisesPollingOnly` | `Prepare`는 커서를 열지 않는다 |
| `TestBlueGreen_SwitchOpensWindow` | 진입 |
| `TestBlueGreen_CompletedSwitchSkipsHold` | 끝난 뒤 확정이면 `Hold`가 없다 |
| `TestBlueGreen_HoldWaitsForGreenWritable` | 진행 중 확정이면 `Hold`를 거친다 |
| `TestBlueGreen_ClosesOnTimeout` | 만료는 완료로 취급 |
| `TestBlueGreen_MetadataGapDoesNotReopen` | 함수가 끊겨도 창을 다시 열지 않는다 |
| `TestBlueGreen_OneStepPerTick` | 한 틱에 한 단계 |
