# logging — 로그와 메트릭

**이 문서가 답하는 질문**: 무엇을 어떤 어휘로 남기고 무엇을 메트릭으로 내보내는가.

장르: 규범 · 수명: 어휘가 바뀔 때

대응: `internal/logging/` · `internal/metrics/`

**CR status 와 condition 은 [crd.md](crd.md)가, status 페이지는 [web.md](web.md)가 갖는다.** 여기는 **프로세스 밖으로 나가는 스트림 둘**만 다룬다.

---

# 로그

## 키를 예약한다

**같은 것을 두 이름으로 부르면 검색이 안 된다.** 아래 키는 이 뜻으로만 쓴다.

| 키 | 값 | 언제 |
|---|---|---|
| `cr` | `<namespace>/<name>` | CR 하나에 걸린 모든 줄 |
| `uid` | CR 의 UID | CR 교체를 가려야 할 때 ([reconcile.md](reconcile.md)) |
| `role` | `writer` · `reader` | 역할이 있는 것 |
| `lane` | `source` · `target` | 관측 |
| `member` | 인스턴스 식별자 | 멤버 하나에 걸린 것 |
| `transition` | `WriterChange` · `BlueGreen` · `AgentUpgrade` | 전환 중 |
| `phase` · `step` | 커서 ([control-status.md](control-status.md)) | 전환 중 |
| `generation` | 게시 세대 | 게시·수렴 |
| `outcome` | `ok` · `timeout` · `refused` · `conflict` | 밖을 건드린 결과 |

### `source` 는 이벤트가 정당하게 쓰는 이름이다

**`Event.Source` 는 의미 수준의 출처 어휘다** — 그 이벤트를 만든 시나리오나 서브시스템이지, 그것을 뱉은 펌프가 아니다.

그런데 **이벤트 데이터 자신도 `source` 를 쓴다** — Blue/Green 의 source 클러스터가 그렇다.

```text
로그 라이브러리의 필드 키   log.source 처럼 점 있는 예약 키
이벤트 데이터의 필드        source.  그대로 쓴다
```

**이전 빌드가 이것을 겪고 고쳤다.** 둘을 같은 키로 두면 한쪽이 다른 쪽을 덮는다.

### `Source` 어휘는 이 열다섯이다

**목록이 곧 스펙이다.** 여기 없는 이름을 쓰면 테스트가 실패한다 — 문서에 없는 어휘가 로그에 나타나면 그때부터 코드가 정본이 된다.

```text
판단     evidence · writer · reader · bluegreen · upgrade
관측     discovery · monitor · bg_metadata · dns · rds · kube
실행     reconcile · apply · agent
표시     web
```

`dns` 는 **이름을 IP 로 푸는 resolve 루프**다 ([observe-coordinator.md](observe-coordinator.md), 대장 7번). 붙지 않고 DNS 만 보므로 discovery·monitor 어느 쪽에도 속하지 않는다 — **로그에서는 하는 일로 부르고, 문서에서는 주체 이름인 `resolve 루프` 로 부른다.**

**그 이벤트를 만든 쪽의 이름이지 뱉은 쪽이 아니다.** 워커가 켜지고 꺼지는 줄은 `discovery` 이지 `tick` 이 아니다 — 코디네이터가 부른 것은 맞지만 그 사건의 주인은 워커다.

### plain 은 고정폭이다

**가장 긴 이름이 `bg_metadata`(11) 이므로 폭이 11 이다.** 런타임 테스트가 위 목록 전부를 그 폭에 넣어 본다 — 이름을 늘리면 정렬이 깨지고, 깨진 로그는 아무도 안 읽는다.

형식은 둘뿐이다 — `plain`(사람) · `json`(파이프라인). **중간 표현은 안정적인 용도가 없다.**

## 레벨은 셋이다

```text
Error   사람이 지금 봐야 한다. 자동 복구가 안 되는 것
Info    상태가 바뀐 것. 게시 · 커서 전이 · 워커 기동과 정지
V(1)    왜 그렇게 판단했는지. --log-development 로만 켠다
```

**주기적으로 도는 것은 Info 로 남기지 않는다.** 프로브가 100ms 마다 도는데 매번 한 줄이면 창 하나에 수천 줄이다. **바뀐 것만 남긴다.**

## 한 틱에 한 줄이 원칙이다

판단이 무엇을 했는지가 한 줄에 있어야 한다.

```text
level=info cr=ns/db transition=BlueGreen phase=Switch step=Started
  generation=8 hosts=3 outcome=ok
```

여러 줄로 흩으면 **틱 경계가 안 보이고**, 100ms 창에서 다른 CR 의 줄과 섞인다.

**아무것도 안 한 틱은 로그를 남기지 않는다.** 그것이 대부분이다.

---

# 메트릭

## 무엇을 세는가

| 이름 | 종류 | 라벨 | 무엇을 답하나 |
|---|---|---|---|
| `pgba_tick_duration_seconds` | histogram | `cr` | 틱이 예산 안에 도는가 |
| `pgba_tick_interval_seconds` | histogram | `cr` | **예약한 간격과 실제 간격이 다른가** |
| `pgba_observation_age_seconds` | gauge | `cr` `source` `lane` `member` | 관측이 낡았는가 |
| `pgba_worker_count` | gauge | `cr` `kind` | 계획과 실행이 맞는가 |
| `pgba_publish_total` | counter | `cr` `role` `outcome` | 게시가 성공하는가 |
| `pgba_transition_duration_seconds` | histogram | `cr` `transition` | 전환이 얼마나 걸리나 |
| `pgba_rds_call_total` | counter | `outcome` | 토큰 예산이 모자라는가 |
| `pgba_agent_ack_lag_seconds` | gauge | `cr` `role` | agent 가 따라오는가 |

## `tick_interval` 이 `tick_duration` 과 별개인 이유

**틱이 빨라도 간격이 밀릴 수 있다.** RDS immediate 를 쏘거나 CR 쓰기가 충돌하면 다음 틱이 늦는다.

```text
duration 짧다 + interval 김   ->  스케줄러가 밀렸다
duration 김                   ->  틱 자체가 무겁다
```

둘을 하나로 보면 **어느 쪽인지 구별할 수 없다.**

## 인스턴스 단위 라벨의 상한

**`lane` 과 `member` 는 있는 소스에만 붙는다.** discovery 는 lane 이 있고 프로브는 lane 과 member 가 다 있지만, **Blue/Green 메타데이터 함수와 resolve 는 CR 당 하나라 둘 다 없다** ([observe-cache.md](observe-cache.md)의 스토어 키와 같은 모양이다). 빈 문자열로 채우면 없는 축이 있는 것처럼 보인다.

`member` 라벨은 클러스터 멤버 수만큼 늘어난다. **CR 수 × 멤버 수 × lane 수**가 상한이고, 그것이 수천을 넘으면 라벨을 뺀다.

**멤버가 사라지면 그 시계열도 지운다** — 캐시 항목을 지우는 것과 같은 이유다. 없는 backend 의 `age` 가 영원히 남으면 알람이 거짓으로 운다 ([observe-cache.md](observe-cache.md)).

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestLog_SourceKeyIsReserved` | 이벤트 데이터의 `source` 와 충돌하지 않는다 |
| `TestLog_SourceVocabularyIsClosed` | 목록에 없는 `Source` 를 쓰면 실패한다 |
| `TestLog_SourceVocabularyFitsColumn` | plain 고정폭에 모든 이름이 들어간다 |
| `TestLog_OneLinePerTick` | 아무것도 안 한 틱은 안 남긴다 |
| `TestMetrics_MemberSeriesDroppedOnRemoval` | 사라진 멤버의 시계열이 남지 않는다 |
