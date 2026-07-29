# bluegreen — 전환 단계

**이 문서가 답하는 질문**: Blue/Green 스위치오버가 진행될 때 무엇이 일어나야 하는가.

장르: 명세 · 수명: 요구사항 변경 시 · 분량 상한 200줄

대응: `internal/control/bluegreen.go` · acceptance 한 묶음 (E3)

**감지**는 [../spec/bluegreen.md](../spec/bluegreen.md)가 소유한다. 이 문서는 감지 뒤의 **단계**만 다룬다.

---

## 왜 다른 시나리오와 다른가

failover는 인스턴스가 역할을 바꾸는 것이지만, Blue/Green은 **이름이 가리키는 실체가 통째로 교체되는** 사건이다.

1. `aurora_replica_status()`가 이것을 인지하지 못한다 — 전용 감지 경로가 있는 이유
2. 호스트 이름이 살아 있는 채로 다른 인스턴스를 가리키게 된다 — stale DNS가 적이다
3. green에는 임시 이름이 있고, 그 이름은 나중에 죽는다

---

## 실측 타임라인

스위치오버 명령을 `t0`으로 둔 1회 추적이다.

| t | 사건 |
|---|---|
| +8.6s | **blue writer가 읽기 전용으로 잠긴다.** 연결은 아직 살아 있다 |
| +11.2s | **green writer가 쓰기 허용으로 풀린다** |
| +24.6s | blue 클러스터 명단이 green 인스턴스로 바뀐다 |
| +35.8s | **이름 교체 완료** — green이 원래 이름을 갖는다 |
| +39.1s | 원래 이름으로 연결 복구 (이제 green writer를 가리킨다) |
| +80~84s | **green 임시 이름이 죽는다** |

**쓰기 공백은 약 2.6초**(+8.6s ~ +11.2s)다. 나머지 70여 초는 전부 이름과 DNS가 따라오는 시간이다.

### 세 가지가 여기서 나온다

**① 쓰기 잠김이 green 개방보다 2.6초 앞선다.** 그 사이 blue로 보낸 쓰기는 실패한다. PgBouncer `PAUSE`가 그 구간을 흡수해, 클라이언트는 에러 대신 잠깐 느린 응답을 본다.

**② 이름이 IP보다 빨리 복구된다.** 원래 이름은 +39s에 살아나지만(살아남은 green을 가리키게 바뀌므로), 폐기되는 blue 인스턴스의 IP는 +52s까지 끊긴다. AWS wrapper는 클라이언트 위치라 IP 치환을 쓰지만 **우리는 이름을 쓴다.**

**③ green 임시 이름은 이름 교체 후 약 45초 더 산다.** 되돌릴 여유이지만 1회 관측값이고 DNS 캐시 영향일 수 있어 **여유를 믿고 설계하지 않는다.**

---

## 단계

| (phase, step) | 커밋하는 것 | 외부 동작 |
|---|---|---|
| `Switch/Started` | 대상 호스트 · 게시 generation | **`PAUSE`-(`KILL`)-`RELOAD`** |
| `Switch/Done` | 수렴한 generation | 없음 |
| `Resume/Started` | 게시 generation | **`RESUME`** |
| `Resume/Done` | 수렴한 generation | 없음 |
| `Settle/Started` | 최종 호스트 · 게시 generation | **최종 호스트 게시** |
| `Settle/Done` | 수렴한 generation | 없음 → **커서 해제** |

`Prepare`는 커서가 아니라 **모드**다. deployment가 있으면 폴링이 올라가고 그 상태로 며칠도 대기할 수 있다. 커서는 `Switch/Started`에서 열린다.

**대기는 단계가 아니다** ([../spec/state.md](../spec/state.md)). `Switch/Done`에 머물며 green 개방을, `Resume/Done`에 머물며 이름 교체를 기다린다. 각 대기의 기준 시계는 그 `Done`의 `since`다.

---

## 두 경로

전환을 **진행 중에** 잡았는지 **끝난 뒤에** 잡았는지로 갈린다.

| | 조작 | 커밋 |
|---|---|---|
| **두방** — 진행 중에 잡음 | `PAUSE`-(`KILL`)-`RELOAD` … `RESUME` | `Switch` → `Resume` → `Settle` (6개) |
| **한방** — 이미 끝난 뒤 | `PAUSE`-(`KILL`)-`RELOAD`-`RESUME` 한 번에 | `Switch` (2개) |

**한방에 `Resume`과 `Settle`이 없는 이유**는 기다릴 것도, 두 번째 호스트 변경도 없기 때문이다. 이름 교체까지 끝났으므로 원래 이름이 이미 green writer를 가리킨다.

> **`Switch/Done`은 이 시나리오에서만 "걸어 놓은 상태"다.** 두방 경로는 `RESUME`을 미룬 채 커밋하므로, 그 지점에서 커서를 버리면 PgBouncer가 멈춘 채 남는다. *"모든 step 경계는 버려도 안전하다"*([writer.md](writer.md))의 **유일한 예외**이며, 그래서 `switchResumeTimeout`이 반드시 있어야 한다.

---

## 함수를 못 쓰는 환경 — 의심 경로

Blue와 Green 양쪽 다 메타데이터 함수를 못 쓰면 이렇게 간다.

```text
준비모드
  └─ monitor가 blue writer의 read_only=true 감지
       └─ 의심 · fast mode 가속
            ├─ RDS immediate 성공 → 스위치 시작 이후로 확인 → Switch (두방)
            └─ RDS immediate 거부·타임아웃
                 └─ green writer 쓰기 개방 관측 → Switch (한방)
```

**immediate가 실패해도 막히지 않는다.** green writer의 쓰기 개방은 그 자체로 강한 근거다 — 그것을 봤다는 것은 이미 +11.2s를 지났다는 뜻이므로 hold할 이유가 없다. 그래서 **한방**이다.

**의심은 phase가 아니다.** 커서를 열지 않고, immediate가 실패하면 다음 틱에 같은 관측에서 다시 재유도한다 ([../spec/bluegreen.md](../spec/bluegreen.md)).

---

## fast mode는 셋을 가속한다

| | 준비모드 | 창 |
|---|---|---|
| control 틱 | 1s | **100ms** |
| monitor | 1s | **100ms** |
| 메타데이터 함수 | 1s | **100ms** |
| discovery | 3s | 3s (그대로) |

**가속은 이 CR에만 걸린다.** 다른 CR의 워커와 틱은 그대로다.

---

## 창은 유한하다

`switchTimeout`과 `switchResumeTimeout`은 CR 필드다 — 스위치 소요가 워크로드마다 다르고 Aurora 콘솔에서도 지정한다 ([../spec/crd.md](../spec/crd.md)).

만료되면 **완료로 간주하고 정상 운영으로 돌아간다.** AWS wrapper도 같은 선택을 한다(180초 제한을 넘기면 실패가 아니라 완료). 무한히 기다리는 것보다 낫다. 다만 `Switch/Done`에서 만료되면 `RESUME`은 반드시 나가야 한다 — 걸어 놓은 것을 푸는 것은 포기할 수 없다.

---

## 미확정

- **한방의 조작이 `RELOAD`만으로 충분한지** — 이름이 이미 green을 가리키므로 새 연결은 저절로 옳게 간다. 다만 기존 server 연결이 폐기될 blue IP를 붙들고 있을 수 있어 `KILL`이 필요한지 확인이 필요하다
- **green 임시 이름을 거치는지** — 거친다면 되돌릴 시한의 근거. 45초는 1회 관측값이라 약하다
- **메타데이터 함수가 두 번 끊긴다** — 전환 중 조회 실패, 그리고 완료 후 함수 무효. 그 부재를 무엇으로 읽을지

---

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestBlueGreen_PrepareOpensNoCursor` | `Prepare`는 모드다 |
| `TestBlueGreen_TwoShotHoldsUntilGreenWritable` | 두방 경로 |
| `TestBlueGreen_OneShotSkipsResumeAndSettle` | 한방 경로 |
| `TestBlueGreen_SuspectFallsBackToGreenWritable` | immediate 실패 시 한방 |
| `TestBlueGreen_ResumeAlwaysRunsOnExpiry` | 걸어 놓은 것은 반드시 푼다 |
| `TestBlueGreen_WindowRaisesThreeCadences` | 가속 대상 |
| `TestBlueGreen_AccelerationIsPerCR` | 다른 CR은 그대로 |
| `TestBlueGreen_OneStepPerTick` | 한 틱에 한 단계 |
