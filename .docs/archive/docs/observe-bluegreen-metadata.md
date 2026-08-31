# observe/bluegreen_metadata — Blue/Green 메타데이터 함수

**이 문서가 답하는 질문**: Blue/Green 메타데이터 함수에 무엇을 묻고 무엇을 받는가.

장르: 규범 · 수명: 소스가 바뀔 때

대응: `internal/observe/bluegreen_metadata.go`

**이 값들로 무엇을 판정하는지는 [bluegreen.md](bluegreen.md)가 갖는다.** 여기는 원본만 담는다.

---

## 대상 — 워커 하나가 양쪽에 동시에 묻는다

**discovery 와 같은 구조다** ([observe-discovery.md](observe-discovery.md)). 워커 하나가 연결 둘을 들고 매 사이클 **비동기로 동시에** 던진 뒤 하나를 고른다.

```text
green 이 답했다              ->  green 결과를 쓴다
green 이 실패했거나 없다      ->  blue 결과를 쓴다
둘 다 실패                  ->  결과 없음
```

**함수를 못 쓰는 쪽에는 ②를 던지지 않는다.** 얻을 것이 없고 에러만 만든다. 그래서 고르기 전에 걸러지는 것이 하나 더 있다.

```text
green 이 함수를 쓸 수 있다   ->  green 에 ② 를 던진다
blue 가 함수를 쓸 수 있다    ->  blue 에 ② 를 던진다
```

### discovery 와 우선순위가 반대인 이유

discovery 는 writer 를 믿고 여기는 green 을 믿는다. **반대인 것이 맞다.**

```text
blue writer   +8.6s  읽기 전용으로 잠긴다
              +11.0s 셧다운된다
              → 우리가 가장 알고 싶은 순간에 답을 못 한다 (아래 실측)

green         창 내내 살아 있다 (bluegreen.md)
```

**blue 는 전환이 진행될수록 나빠지고 green 은 좋아진다.** 전환 상태를 묻는 함수인데 blue 를 우선하면 정확히 그 상태일 때 답을 잃는다.

### green 링크는 붙을 데가 생기면 붙는다

deployment 가 없으면 green 이라는 대상 자체가 없다. 그 주소를 알려 주는 것이 blue 쪽 `TARGET` 행이므로(아래) 순서가 이렇다.

```text
deployment 없음   blue 만 붙어 있다.  ②는 에러를 돌려준다        60s
deployment 생김   blue 의 TARGET 행이 green 주소를 준다
                 ->  green 링크가 붙는다.  여기가 준비모드다      1s
창                둘 다 붙어 있다.  green 우선.                 100ms
```

**준비모드는 며칠 간다** ([bluegreen.md](bluegreen.md)). green 링크는 그 며칠을 통째로 붙어 있으므로, green 이 무엇을 답하는지는 창이 열리기 한참 전부터 안다.

green 링크는 **주소가 생기면 붙고 사라지면 닫힌다.** 워커를 껐다 켜지 않는다 — 주기가 바뀌지 않는 한 같은 워커다 ([observe-worker.md](observe-worker.md)).

### 슬롯이 하나다

**결과 하나를 내므로 캐시 키가 `{CR}` 이다.** lane 이 키에 들어가지 않는다 — 갱신자가 하나이므로 덮어쓸 상대가 없다 ([observe-cache.md](observe-cache.md)).

---

## 함수가 무엇을 돌려주는가

### 던지는 것

```sql
-- ① 지원 여부 (버전 분기가 아니라 존재 확인)
SELECT to_regproc('pg_catalog.get_blue_green_fast_switchover_metadata') IS NOT NULL;

-- ② 상태와 좌표
SELECT endpoint, port, status
FROM pg_catalog.get_blue_green_fast_switchover_metadata(null)
WHERE role = 'BLUE_GREEN_DEPLOYMENT_TARGET'
LIMIT 1;
```

인자는 `null`로 호출할 수 있다 — wrapper 버전을 사칭할 필요가 없다.

**deployment가 없으면 ②는 에러를 돌려준다.** 함수는 멀쩡히 존재한다. 그 에러가 곧 "아직 없다"는 사실이다 ([bluegreen.md](bluegreen.md)).

### 받는 것 — `BlueGreenMetadataEntry`

```go
type BlueGreenMetadataEntry struct {
    Checked      bool // 확인을 시도했는가
    Capable      bool // CapableBlue || CapableGreen
    CapableBlue  bool // blue 에 함수가 있는가
    CapableGreen bool // green 에 함수가 있는가
    From         control.Lane // 이 결과를 준 쪽. green 우선이므로 대개 target 이다

    Status         control.SwitchStatus // TARGET 행의 상태. 모르는 값도 그대로 담는다
    TargetEndpoint string       // green 클러스터 엔드포인트
    TargetPort     int32
    ObservedAt     time.Time
    Err            string
}

// SwitchStatus 는 control 이 소유한다 ([control.md](control.md)) — 판정이 값을
// 비교하기 때문이다. RDS 쪽 DeploymentStatus 와 문자열이 겹치므로 타입이 다르다 (E1).
```

**`Status`를 열거형으로 좁히지 않는다.** 문자열 그대로 담고 아는 값만 판정에 쓴다 — Aurora가 값을 늘렸을 때 **모르는 값을 조용히 오판하는 것이 파싱 실패보다 나쁘다** (아래 `Status` 절).

**`From` 이 있는 이유는 `DiscoveryEntry.From` 과 같다.** 결과 하나만 남기면 *"이게 blue 말인가 green 말인가"* 를 나중에 물을 수 없다.

`Capable` 셋은 **링크가 붙을 때마다 다시 본다**(아래). 언제냐가 아니라 어느 연결이냐가 값을 정한다.

### 부재의 종류를 가르지 않는다

이 함수는 두 지점에서 값을 주지 못한다.

|  | 언제   | 왜                                                                                 |
| ------ | ---- | --------------------------------------------------------------------------------- |
| 조회 실패  | 전환 중 | blue writer 인스턴스가 읽기 전용으로 잠기고(+8.6s) 곧 셧다운된다(+11.0s). **실측에서 이 구간에 간헐적으로 에러가 난다** |
| 빈 결과   | 전환 후 | 배포가 삭제되어 조회할 것이 없다                                                                |

**둘을 구분하지 않는다.** 시나리오의 모든 단계가 메타데이터에 `OR` 대안을 갖고 있어, *"못 봤다"* 하나로 뭉개도 다른 쪽이 받는다 (아래 [단계](bluegreen.md#단계)). 구분하려면 에러 문자열을 파싱해야 하고, **그것은 Aurora 버전이 바뀌면 조용히 깨진다.**

### 지원 여부는 연결에 붙는다. 시각에 붙지 않는다

`Capable` 은 **그 링크가 붙을 때 ①을 한 번 던져 정한다.** 함수가 있느냐 없느냐는 스키마의 사실이라 연결이 살아 있는 동안 바뀌지 않는다 — 바뀌려면 상대 인스턴스가 바뀌어야 하고, 그러려면 재연결해야 한다.

> **프로브의 `Identity` 와 다르다.** 그쪽은 이름이 살아 있는 연결 위에서 바뀌므로 매번 읽는다 ([observe-probe.md](observe-probe.md)).

> **"준비모드에서 정하고 그 뒤엔 안 묻는다" 같은 시간 조건을 두지 않는다.** 그러면 *아직 안 봤다* 와 *없다* 가 같은 값이 된다. green 링크가 늦게 붙으면 `CapableGreen=false` 로 얼어붙고, **준비모드를 두는 이유가 통째로 무너진다** — 준비모드는 창에서 할 일을 미리 해 두는 구간인데, 거기서 얼려 버리면 미리 해 둔 것이 없는 것만 못하다.

**미지원인 링크에 ②를 안 던지는 것은 그대로다.** 그건 매 사이클의 라우팅이지 고정이 아니다 — 얻을 것이 없고 전환 중에 무의미한 에러만 만든다.

**양쪽 다 못 쓰면** 그 환경은 의심 경로로 간다 ([bluegreen.md](bluegreen.md)).

**지원 여부는 링크마다 따로 본다.** blue 가 구버전이고 green 이 최신일 수 있고, 그 반대도 된다.

```text
CapableBlue    blue 에 함수가 있는가
CapableGreen   green 에 함수가 있는가
Capable        둘 중 하나라도 있으면 true
```

**`Capable` 이 OR 인 이유는 그것을 읽는 쪽의 질문이 OR 이기 때문이다.** 판정이 묻는 것은 *"이 전환에서 함수를 쓸 수 있는가"* 하나다 — 어느 인스턴스에 있는지는 묻지 않는다. **blue 가 못 쓰고 green 이 쓸 수 있으면 쓸 수 있는 것이고**, 그 답은 green 에 던져서 얻는다.

**한 번 보고 끝내지 않는다.** green 링크가 나중에 붙을 수 있고 인스턴스가 업그레이드될 수도 있다. 값은 **연결마다** 정해지므로, 새 연결이 생기면 그 연결의 답이 곧바로 들어온다(위).

### `Status` 값 — RDS API와 어휘가 다르다

| 값                               | 뜻                | AWS wrapper 단계 |
| ------------------------------- | ---------------- | -------------- |
| `AVAILABLE`                     | 배포가 준비됨          | CREATED        |
| `SWITCHOVER_INITIATED`          | **스위치가 임박**      | PREPARATION    |
| `SWITCHOVER_IN_PROGRESS`        | 전환 중             | IN\_PROGRESS   |
| `SWITCHOVER_IN_POST_PROCESSING` | **전환은 끝났고 정리 중** | POST           |
| `SWITCHOVER_COMPLETED`          | 완료               | COMPLETED      |
| `SWITCHOVER_FAILED`             | 실패               | —              |

```go
const (
    SwitchAvailable        control.SwitchStatus = "AVAILABLE"
    SwitchInitiated        control.SwitchStatus = "SWITCHOVER_INITIATED"
    SwitchInProgress       control.SwitchStatus = "SWITCHOVER_IN_PROGRESS"
    SwitchInPostProcessing control.SwitchStatus = "SWITCHOVER_IN_POST_PROCESSING"
    SwitchCompleted        control.SwitchStatus = "SWITCHOVER_COMPLETED"
    SwitchFailed           control.SwitchStatus = "SWITCHOVER_FAILED"
)
```

**함수에만 있는 것**: `SWITCHOVER_INITIATED` · `SWITCHOVER_IN_POST_PROCESSING`
**RDS API에만 있는 것**: `PROVISIONING` · `INVALID_CONFIGURATION` · `DELETING`

둘은 보완적이다. **함수는 전환 구간이 세밀하고, RDS는 수명주기가 세밀하다.** 그래서 함수를 못 쓸 때 RDS로 대신하면 전환 중의 해상도를 잃는다 — 의심 경로가 거친 이유가 이것이다.

`SWITCHOVER_IN_POST_PROCESSING`은 **"전환은 끝났지만 이름과 DNS가 아직"** 인 구간을 정확히 가리킨다. 완료로 읽으면 안 된다.

**모르는 값은 관측하되 수명주기 판정에서 기권한다.** 값이 늘어나도 조용히 오판하지 않는다.

**TARGET 행이 green 클러스터 엔드포인트를 준다.** 이것이 target 쪽 SQL discovery의 1차 부트스트랩이고, RDS API는 그 대체 경로다.

**`TARGET` 행이 green 링크를 붙이는 방아쇠다**(위). 그래서 blue 조회가 한 번은 성공해야 green 을 볼 수 있고, 그것이 안 되면 RDS 체인이 대신 좌표를 준다 ([observe-rds.md](observe-rds.md)).

***

## 미확정

*(없음)*
***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestBlueGreenMetadata_UnknownStatusIsKept` | 모르는 상태 값을 버리지 않는다 |
| `TestBlueGreenMetadata_AbsenceIsNotFailure` | 빈 결과와 조회 실패를 같은 자리에 담는다 |
| `TestBlueGreenMetadata_PrefersGreen` | 둘 다 답하면 green 결과를 쓴다 |
| `TestBlueGreenMetadata_FallsBackToBlue` | green 이 실패하거나 없으면 blue 결과를 쓴다 |
| `TestBlueGreenMetadata_CapableIsEitherSide` | blue 가 못 써도 green 이 쓸 수 있으면 `Capable` 이다 |
| `TestBlueGreenMetadata_SkipsIncapableSide` | 함수 없는 쪽에는 ②를 안 던진다 |
| `TestBlueGreenMetadata_LateGreenLinkIsCapable` | 늦게 붙은 green 링크도 지원 여부를 바로 반영한다 |
