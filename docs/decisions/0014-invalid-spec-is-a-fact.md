# 0014. 잘못된 spec은 사실로 담고, 우회 스위치를 두지 않는다

날짜: 2026-07-30 · 상태: 유효

## 맥락

거부의 층이 넷이고 그중 하나는 거부가 아니다 ([spec/crd.md](../spec/crd.md)).

```text
① 스키마 pruning     스키마에 없는 필드     조용히 삭제된다
② validation 마커    한 필드 안의 판정      API 에러
③ CEL XValidation    필드 사이 관계         API 에러
④ operator 검증      병합 뒤에만 아는 것    CR 은 저장되고 반영만 안 된다
```

예약 이름, 경로 겹침, 역할 label은 **병합 뒤에만** 판정된다. 병합이 우리 규칙이라 스키마가 모르므로 ②③으로 올릴 수 없고, **④는 CR이 멀쩡히 저장되므로 따로 알려 주지 않으면 사용자가 모른다.**

### 참고 — Percona MongoDB operator

실물을 확인했다. **admission webhook을 쓰지 않고** CEL은 네 개뿐이며, 나머지 ~30개 거부를 `CheckNSetDefaults` 한 함수에 담아 `Reconcile`이 그 에러를 돌려준다. `defer` 하나가 모든 실패를 status로 옮긴다. 위험한 값에는 `unsafeFlags`라는 우회 스위치를 준다.

**그들의 흉터가 코드 주석으로 남아 있다.**

> If the user created a cluster with finalizers and wrong options, it would be impossible to delete a cluster.
> TODO: Separate CheckNSetDefaults into two different methods "Check" and "SetDefaults".

검증과 defaulting을 한 함수에 두고 실패 시 일찍 리턴했더니 **finalizer 정리에 도달하지 못해 클러스터를 삭제할 수 없게 됐다.**

## 결정

### 우회 스위치를 두지 않는다

Percona의 것은 *쿼럼 미달·TLS 끄기* 처럼 **사용자가 감수할 수 있는 운영 위험**이다. 우리 거부 목록은 예약 이름·경로 겹침·역할 label·`Recreate` — **operator 소유 메커니즘**이라 성격이 다르다.

예약 볼륨 이름을 우회하면 *"위험을 감수한 구성"*이 아니라 **agent가 설정을 못 읽는 고장**이다. 감수할 대상이 아니다.

### 검증은 조립이 하고, 결과는 `Snapshot`의 사실이다

```text
조립  병합 → 검증 → Snapshot 에 사실로 담는다
Decide  그 사실을 보고 "게시하지 않고 보고만" 하는 Decision 을 낸다
apply  Decision 을 실행한다 — conditions 를 스스로 만들지 않는다
```

**[I-6](../spec/invariants.md#i-6-관측-실패는-에러가-아니라-사실이다)과 같은 모양이다.** 관측 실패를 에러로 던지지 않고 사실로 담는 것처럼, spec 오류도 던지지 않고 담는다.

**이것이 세 규칙을 동시에 지키는 유일한 배치다** — `Decide`가 순수하고(검증 결과가 인자로 온다), CR writer가 control 하나이고(보고도 `Decision`을 거친다), 병합이 한 곳이다(apply는 렌더만).

*"조립은 판정하지 않는다"*와 충돌해 보이지만 **spec 검증은 topology 판정이 아니다.** *"지금 writer가 누구인가"*가 아니라 *"이 입력이 성립하는가"*이고, 후자는 **번역의 전제 조건**이다.

### 거부는 대기가 아니라 정지다

거부 상태에서 **아무것도 게시하지 않고 이미 돌던 것은 그대로 둔다.** 부분 게시를 하지 않는다.

**재시도하지 않는다.** 사용자가 고칠 때까지 절대 성공하지 않는 것을 지수 백오프로 반복하는 것은 로그만 태운다.

**관측 부족과 구별해 보고한다.**

```text
근거 부족   →  기다리면 풀린다       →  조용히 대기 (I-10)
spec 오류   →  사용자가 고쳐야 한다   →  눈에 띄는 condition
```

같은 표시로 두면 **운영자가 기다려야 하는지 고쳐야 하는지 알 수 없다.**

### 거부가 삭제를 막지 않는다

검증 실패와 무관하게 CR 삭제 경로는 항상 도달 가능해야 한다. **Percona가 실제로 겪은 것이 이것이고**, 원인은 검증과 defaulting을 한 함수에 둔 것이다. 우리는 검증을 조립에, defaulting을 CRD 마커(`+kubebuilder:default`)에 둔다 — **애초에 섞이지 않는다.**

### 거부 메시지는 고치는 방법과 역할을 담는다

무엇이 틀렸는지만 말하지 않고 **무엇을 하라고** 말한다. 그리고 병합 뒤 검증이므로 **역할 접두가 없으면 공통을 고칠지 override를 고칠지 모른다.**

```text
writer 워크로드: volume "config" 는 operator 소유다. 다른 이름을 쓴다
```

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| admission webhook | 인증서 수명·가용성·업그레이드 순서를 짊어진다. **webhook이 죽으면 CR을 아예 못 쓴다.** ②③이 저장 전 거부의 대부분을 덮고, 널리 쓰이는 대형 operator도 쓰지 않는다 |
| `unsafeFlags`류 우회 | 우리 거부는 사용자의 위험 감수가 아니라 operator 소유 메커니즘이다. 게다가 **검사마다 분기가 생기고** 그 분기는 아무도 테스트하지 않는다 |
| 검증을 `Decide` 안에서 | 병합을 해야 하고, 병합은 `api/v1alpha1`의 값을 다뤄야 한다. control은 그것을 import하지 않는다 ([boundaries.md](../spec/boundaries.md)) |
| 검증을 apply에서 하고 apply가 conditions를 쓴다 | apply가 **요청받지 않은 것을 쓰게 된다.** *"Decision을 실행한다"*가 깨지고, 다음 틱의 control은 자기가 시키지 않은 status를 보게 된다 |
| 검증 실패를 `error`로 올려 controller-runtime이 재시도 | 사용자가 고칠 때까지 성공하지 않는다. **재시도할 것이 아니다** |
| 모든 실패를 한 status 상태로 | 관측 부족과 입력 오류는 운영자가 할 일이 정반대다 |
| 부분 게시 (검증 통과한 역할만) | 두 워크로드가 서로 다른 세대를 보게 된다. 반쪽 상태가 가장 설명하기 어렵다 |

## 결과

* **강제하는 것**: `Snapshot`에 검증 사실 필드 (E1) · `Decide`가 그 사실에서 "게시 없음 + 보고" `Decision`을 내는 acceptance (E2) · 거부 목록은 [spec/crd.md](../spec/crd.md)

* **포기한 것**: **잘못된 spec도 CR로 저장된다.** webhook 없이는 막을 수 없고, ②③으로 올릴 수 있는 것만 저장 전에 걸린다. 사용자는 `kubectl apply`가 성공한 뒤 status를 봐야 무엇이 틀렸는지 안다

* **틀렸다는 신호**: *"apply는 됐는데 왜 안 도나"*는 질문이 반복될 때. status를 보게 만드는 것으로 안 되면 그때 webhook을 도입한다
