# web — status 페이지

**이 문서가 답하는 질문**: 운영자에게 무엇을 어떻게 보여 주는가.

장르: 규범 · 수명: 표시 대상이 바뀔 때

대응: `internal/web/`

**무엇을 보여 줄지는 [crd.md](crd.md)의 `report` 가 정한다.** 여기는 **그것을 어떻게 서빙하는가**만 다룬다.

---

# 페이지는 관찰자이지 두 번째 계산기가 아니다

> **워크로드를 읽지 않고, Aurora 를 부르지 않고, control 결정을 재구성하지 않는다.**

노출 범위는 **CR 의 metadata 와 status**, 그리고 **표시 상자**뿐이다. 그것 말고 다른 입력을 받는 순간 **status 를 두 번 계산하는 코드**가 되고, 둘이 어긋나면 어느 쪽이 맞는지 말할 수 없다.

**표시 상자가 예외가 아닌 이유는 거기에 계산할 것이 없기 때문이다** ([observe-kube.md](observe-kube.md)). agent 가 쓴 문자열 둘이고, 화면이 그것을 파싱해 그리는 것이 전부다 — **판정은 하나도 들어 있지 않다.** 판단 결과는 여전히 CR status 에서만 온다.

**그것이 관측 캐시가 아닌 것도 중요하다.** 캐시를 열면 topology 도 probe 도 보이고, 그 순간 화면이 *"지금 writer 는 누구인가"* 를 스스로 답할 수 있게 된다.

## 모든 replica 가 서빙한다

**leader election 이 필요 없다.** 스냅샷을 보여 주는 데 리더십이 필요하지 않다.

leader 만 서빙하면 **비-leader 로 간 요청이 빈 페이지를 준다** — 그게 장애로 오인된다.

## Kubernetes 읽기는 틱당 CR list 한 번이다

`--status-refresh-interval` 로 스냅샷을 찍는다. **컨트롤러 watch 와 경쟁하지 않는다.**

**기본값은 플래그 배치가 정한다** ([operator.md](operator.md)). 페이지가 아직 없어도 정할 수 있는 값이고, 미뤄 두면 플래그를 기본값 없이 정의하게 된다.

## 진단 페이지가 manager 를 죽이지 않는다

```text
Reader 가 nil     ->  HTTP 에러로 표현한다.  panic 하지 않는다
스냅샷이 실패      ->  마지막으로 성공한 것을 그대로 보여 준다
```

**last-known-good 은 불변으로 유지한다.** 갱신 중에 반쯤 쓰인 것을 보여 주지 않는다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestWeb_ReadsOnlyCRStatus` | CR status 와 표시 상자 말고는 안 읽는다. **관측 캐시를 열지 않는다** |
| `TestWeb_ServesFromNonLeader` | 리더십이 필요 없다 |
| `TestWeb_NilReaderIsHTTPError` | manager 를 죽이지 않는다 |
| `TestWeb_KeepsLastKnownGood` | 갱신 실패에 빈 페이지를 안 준다 |
