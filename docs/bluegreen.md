# Blue/Green

**이 문서가 답하는 질문**: Blue/Green 스위치오버를 어떻게 알아채고, 어떤 단계로 따라가는가.

장르: 규범 · 수명: 거의 불변 · 분량 제한 없음

대응: `internal/control/bluegreen.go` · acceptance 한 묶음 (E3)

**이 주제의 전부가 여기 있다.** 여럿이 공유하는 것만 밖에 둔다 — 워커 골격, 실행 주체 대장, 커서 모델, 조작 메소드.

***

## 왜 별도 취급인가

failover는 인스턴스가 역할을 바꾸는 것이지만, Blue/Green은 **이름이 가리키는 실체가 통째로 교체되는** 사건이다. 네 가지가 다르다.

1. **`aurora_replica_status()`가 이것을 인지하지 못한다** — writer 권위 소스([ADR 0003](decisions/0003-sql-discovery-is-writer-authority.md))에 나타나지 않으므로 전용 감지 경로가 필요하다
2. 호스트 이름이 살아 있는 채로 다른 인스턴스를 가리키게 된다 — stale DNS가 적이다
3. green에는 임시 이름이 있고, 그 이름은 나중에 죽는다
4. **Aurora 측에서 스위치 자체가 실패할 수 있고, 그러면 blue로 되돌아간다**

1번이 감지 주기가 100ms까지 내려가는 이유이기도 하다. 다른 시나리오는 discovery가 3초마다 알려 주지만 **여기는 알려 줄 사람이 따로 없다.**

***

## 지원 여부는 CR 옵션이다

`spec.topologyPolicy.bluegreen.enabled`이 수집과 지원을 켜고 끈다. Blue/Green을 아예 쓰지 않는 환경이 있다.

**꺼도 전환 자체는 된다.** Blue/Green 시나리오가 없어도 writer/reader 시나리오가 결국 새 토폴로지를 따라간다 — 다만 backend 연결이 끊긴 채로 있는 시간이 길어진다. 이 옵션이 사는 이유는 그 시간을 짧게 만드는 것이지, 전환을 가능하게 만드는 것이 아니다.

***

# 무엇으로 알아채나

## 주 경로 — 메타데이터 함수

**쿼리와 결과 타입은 [observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)가 갖는다.** 여기는 그 값을 어떻게 읽는지만 다룬다 ([observe.md](observe.md)의 원본 소유 규칙).

알아야 할 것은 셋이다.

```text
①  함수가 있는가       인스턴스 단위. 링크마다 따로 본다
②  deployment 가 있는가  실제로 호출해 본다. 없으면 에러가 온다
    그 에러는 관측 실패가 아니라 "아직 없다" 는 사실이다  (I-6)
③  워커는 하나다        blue·green 에 동시에 던지고 green 우선으로 하나를 고른다
```

**함수 지원 여부가 인스턴스 단위인 것이 중요하다.** blue 가 미지원 버전인데 green 이 지원 버전일 수 있고 그 반대도 된다. **한쪽만 지원해도 우리는 함수를 쓸 수 있다** — `Capable` 이 둘의 `OR` 인 이유다.

**함수 이름은 `--bluegreen-metadata-func` 로 바꿀 수 있다.** 없는 이름을 넣으면 미지원 환경이 재현되고, **그것이 의심 경로를 시험하는 유일한 방법이다.**

### 상태 값은 RDS API와 다르다

함수는 `SWITCHOVER_INITIATED`(임박)와 `SWITCHOVER_IN_POST_PROCESSING`(전환 후 정리)을 준다. **RDS API에는 없는 해상도**다 ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)).

그래서 함수를 못 쓰면 잃는 것이 명확하다 — "곧 시작한다"와 "끝났지만 아직 정리 중"을 구별할 수 없어진다.

### 주기는 상황에 따라 셋이다

호출을 이 주기로 계속 반복한다.

| 상황                              | 주기        | 왜                       |
| ------------------------------- | --------- | ----------------------- |
| 평상시 — deployment 없음           | **60s**   | 계속 호출해야 생성을 알아챈다        |
| prepared — deployment 있음, 스위치 전 | **1s**    | 언제 시작될지 모른다             |
| 창 — 스위치 진행 중                  | **100ms** | 여기서 아낀 시간이 곧 연결 차단 시간이다 |

AWS JDBC wrapper가 쓰는 값과 같다.

**평상시에 호출을 멈추면 준비모드로 넘어갈 수 없다.** 에러가 결과로 바뀌는 순간이 곧 deployment 생성이고, 그것을 알려 주는 다른 빠른 경로가 없다(RDS periodic도 알 수 있으나 5분이다). "없으니 안 부른다"는 최적화가 감지 자체를 없앤다.

호출 타임아웃은 `--postgres-timeout` 이다 — discovery·monitor 와 같은 값을 쓴다 ([operator.md](operator.md)).

***

## 후퇴를 어떻게 읽는가

관측은 **결과 하나**로 온다. 어느 쪽이 답했는지는 `From` 이 말해 준다 ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)).

**후퇴 판정은 `From` 이 같을 때만 한다.**

```text
직전도 target · 이번도 target · 이번이 더 뒤   ->  롤백이다
직전은 target · 이번은 source                ->  비교하지 않는다. 최고 수위를 유지
FAILED 를 봤다                              ->  롤백이다
```

**왜 `From` 이 다르면 비교하지 않나.** source 는 전환 중에 잠기고 죽고 개명되므로 **그쪽 값이 뒤처져 있는 것이 정상**이다. green 이 답하다가 실패해서 blue 로 폴백한 사이클은 값이 내려가지만 그것은 되돌려지고 있다는 뜻이 아니다.

**target 은 살아 있어야 정상이다.** 그래서 target 이 자기 직전보다 뒤로 갔다면 실제로 되돌려지고 있는 것이고, 거기에만 거부권을 준다.

| | |
|---|---|
| 롤백 판정 후 | 더 낮은 phase 만 받는다. `CREATED` 까지 후퇴 |
| 이미 `COMPLETED` 도달 | 이후 후퇴는 롤백으로 보지 않는다 |

**AWS wrapper는** **`FAILED`를 롤백 신호로 쓰지 않고 target 후퇴만 본다. 우리는 둘 다 본다** — `FAILED`를 봤거나 target이 후퇴했으면 롤백이다. 한쪽만 보면 놓치는 경로가 생긴다.

> **green 우선이라 대부분의 사이클에서 `From` 이 target 이다** — blue 로 내려가는 것은 green 이 실패한 사이클뿐이고, 그때는 비교를 쉰다.

***

## 미지원일 때 — 의심 경로

**들어오는 길이 둘이다.**

```text
준비모드
  ├─ monitor가 blue writer의 read_only=true 감지          (실측 +8.6s)
  └─ OR  green writer 쓰기 개방을 먼저 봤다               <- 신호를 놓쳤을 때
       └─ 의심 · fast mode 가속 · 아직 host 를 게시하지 않는다
            ├─ RDS immediate 성공 → 스위치 시작 이후 확인 → Switch (두방)
            └─ immediate 거부·타임아웃
                 └─ green writer 쓰기 개방 관측            (실측 +11.2s)
                      → Switch (한방)
```

**의심 구간에는 host 를 게시하지 않는다.** 활성 backend 가 blue로 남아 있으므로 재시작해도 blue로 부팅하고, 취소되면 **되돌릴 host 가 없다.** TLS 는 준비모드 진입에 이미 낮춰져 있고, 취소되면 준비모드가 끝날 때 복원된다(아래).

### green 개방을 먼저 보는 길이 왜 필요한가

blue 의 읽기 전용 구간은 **2.6초**다(실측 +8.6s \~ +11.2s). operator 가 그 사이에 죽어 있었거나 관측 공백이 있으면 **그 구간을 통째로 놓친다.**

깨어 보니 green writer 가 이미 쓰기 가능하다. 함수를 쓸 수 있으면 물어보면 되지만 **못 쓰는 환경에서는 물어볼 데가 없다.**

그래서 그 관측 하나로 `Suspect` 를 연다. **여는 것뿐이고 host 게시는 없다** — 그 뒤는 위와 같은 길이다. RDS immediate 가 답하면 확정되고, 못 답하면 취소 예산이 받는다.

> **`Confirm` 과 배타라는 규칙은 그대로다.** 함수를 쓸 수 있으면 `INITIATED` 를 보므로 이 조건까지 오지 않는다.

**immediate가 실패해도 막히지 않는다.** green writer의 쓰기 개방은 그 자체로 강한 근거다 — 그것을 봤다는 것은 이미 전환이 끝났다는 뜻이므로 hold할 이유가 없다.

### `Suspect`는 커서를 갖는다 — 옵셔널하고 후퇴 가능하다

**옵셔널이다.** 메타데이터를 쓸 수 있으면 `IN_PROGRESS`를 바로 보고 `Switch`로 직행하므로 이 phase를 거치지 않는다.

**커서를 갖는 이유는 재시작이다.** 커서가 없으면 재시작이 \*"+8.6s에 read-only를 봤다"\*는 사실과 가속을 함께 잃고, 다음 관측까지 다시 눈이 먼다. 실측에서 green 개방이 +11.2s이므로 **그 2.6초 구간을 잃는 것이 곧 전환을 놓치는 것이다.**

커밋하는 것은 **의심 시각과 근거**뿐이다. 게시 generation이 없다 — 게시하지 않으므로.

| 나가는 길            | 조건                                                    |
| ---------------- | ----------------------------------------------------- |
| **`Switch`로 전진** | RDS immediate로 스위치 시작 확정 **OR** green writer 쓰기 개방 관측 |
| **취소**           | blue writer가 `read_only=false`로 돌아옴 — 오판이었다           |
| **취소**           | `switchTimeout` 만료                                    |

> **후퇴가 아니라 커서 해제다.** 다만 그 해제가 **완료가 아니라 취소**를 뜻하는 유일한 자리다.

[ADR 0006](decisions/0006-phase-is-a-transition-cursor.md)의 "후퇴 없음"은 그대로다 — `Suspect`에서 `Switch`로만 가고 뒤로 가지 않는다. 커서 해제는 이미 그 규칙의 예외로 적혀 있다 ([state.md](state.md)).

**새로운 것은 해제의 의미가 둘로 갈린다는 점이다.**

| 해제     | 뜻                | 어디서           |
| ------ | ---------------- | ------------- |
| 완료     | 전환이 끝났다          | `Settle/Done` |
| **취소** | **전환이 일어나지 않았다** | **`Suspect`** |

취소가 안전한 근거는 **부작용이 없다는 것 하나**다. `Suspect`는 게시하지 않으므로 커서를 버려도 세상에 아무 일도 일어나지 않는다. 다른 phase는 이미 게시했기 때문에 버리면 그 게시가 고아가 된다 — 그래서 그쪽 만료는 취소가 아니라 강행이다.

**오판이 실재한다.** blue writer의 `read_only=true`는 B/G 말고도 나온다 — 수동 설정 변경, failover 중 강등. 그때 `Switch`로 밀고 나가면 **일어나지 않은 전환을 실행한다.** 그래서 되돌아갈 길이 필요하고, 그 길이 안전한 것이 이 phase의 설계 조건이다.

**만료 동작이** **`Switch`** **이후와 반대인 것도 같은 이유다.** `Switch` 이후의 만료는 게시한 것을 마무리하려고 **강행**하지만, `Suspect`의 만료는 게시한 것이 없으니 **취소**한다.

***

# 어디를 가리키나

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

### 좌표 둘은 준비모드부터 잡는다

```text
green 이 없다     좌표 하나 — 이름.  이름이 흔들릴 일이 없다
green 이 보인다   좌표 둘 — 이름과 IP.  양쪽 lane 다
```

**green deployment 가 있다는 것이 곧 언제든 창이 열릴 수 있다는 뜻이다.** `Suspect` 경로는 창이 갑자기 열리므로 그때 IP 를 확인하기 시작하면 늦고, 준비모드는 며칠 갈 수 있어 미리 잡아 둘 시간이 충분하다(위).

**대가는 프로브 워커가 두 배가 되는 것**이고, 준비모드가 며칠이면 그동안 계속 두 배다. 그것을 아끼려고 창이 열린 뒤에 잡으면 **가장 급한 순간에 사슬 하나를 더 돌게 된다.**

> 이전 초안은 "이름이 IP보다 빨리 복구된다"고 적었는데, 그 실측은 **폐기되는 blue 인스턴스의 IP**였다. 우리가 가야 할 green의 IP는 처음부터 끝까지 살아 있다.

**IP를 못 읽으면 green 엔드포인트 이름으로 폴백한다.** IP는 VPC 내부에서만 유효하고, operator 프로브 성공이 agent 도달성의 근사다.

### 좌표는 (이름, IP) 한 쌍이다

호스트를 IP로만도 이름으로만도 들고 다니지 않는다. **둘을 쌍으로 관리한다.**

```text
좌표 = (이름, IP, 그 IP를 언제 확인했나)
```

한 값만 들면 세 가지를 못 한다.

* **이름이 다른 물리로 옮겨간 것을 알 수 없다** — 비교 대상이 없다

* IP가 죽었을 때 되돌아갈 데가 없다

* **게시할 것과 관측할 것을 다르게 고를 수 없다**

게시는 쌍에서 하나를 고르지만 **관측은 늘 둘 다 본다.**

### 이름 푸는 것과 붙는 것은 주체가 다르다

blue도 green과 똑같이 IP로 프로브한다. 다만 **①과 ②를 다른 것이 한다.**

```text
① 이름을 resolve   <host>.<domain> → 지금의 IP   resolve 루프 (대장 7번). 붙지 않는다
                              ↓  캐시 → Snapshot.Resolve
                     control 이 계획의 Endpoint 에 IP 를 적는다
                              ↓
② IP:port 로 붙는다   그 물리가 살아 있나 · 무엇이라 답하나   monitor 워커
```

**한 틱을 거쳐 간다.** resolve 가 1초마다 새 IP 를 내고, 다음 control 틱이 그것을 계획에 실어야 monitor 가 그 IP 를 문다 — 관측 계층이 스스로 대상을 고르지 않는다는 규칙([control.md](control.md))이 여기서도 그대로다.

**다른 것은 ②가 어느 IP를 무는가 하나뿐이다.**

| lane              | ②가 무는 IP                | 그래서 얻는 것          |
| ----------------- | ----------------------- | ----------------- |
| **target(green)** | **①이 방금 준 IP**          | 가야 할 물리의 도달성      |
| **source(blue)**  | **적어 둔 IP** — 준비모드에서 고정 | **원본 물리의 관측 정체성** |

**이 한 줄이 울타리의 전부다.** green은 최신을 쫓고 blue는 처음 것을 붙든다. 왜 그래야 하는지는 [아래](#blue-ip는-도달성이-아니라-관측-정체성을-위한-것이다).

②가 실패하면 target은 **좌표에서 IP를 버리고 이름으로 폴백**한다. source는 폴백하지 않는다 — 이름으로 가면 울타리가 무너지므로 그냥 `unknown`이다.

### resolve 하나가 두 가지를 알려준다

```text
지금 IP  ==  적어 둔 IP   →  이 이름은 아직 원래 물리를 가리킨다
지금 IP  !=  적어 둔 IP   →  옮겨갔다
```

**blue 쪽 이 비교가** **`blueEndpointRepointed`다.** 별도 장치가 아니라 resolve 루프가 내놓는 지도(`Snapshot.Resolve`)를 정제가 읽는 것이고, ②가 죽어 있어도 계속 돈다 — **resolve는 붙지 않기 때문이다.**

**①은 매번 새로 resolve한다.** 캐시된 결과나 이미 붙어 있는 연결은 증거가 될 수 없다. 붙은 연결은 DNS가 바뀌어도 이전 서버를 계속 본다.

### 포트

**green 포트를** **`spec.discovery.port`로 가정하지 않는다.** 그 값은 blue 의 것이다.

```text
blue  1234    →    green 도 1234?   보장 없다. 콘솔에서 바꿀 수 있다
```

| green 포트 출처                                | 언제           |
| ------------------------------------------ | ------------ |
| 메타데이터 함수의 `TargetPort`                     | 함수를 쓸 수 있을 때 |
| RDS `DescribeDBInstances`의 `Endpoint.Port` | 함수를 못 쓸 때    |

프로브 접속과 전환 좌표가 모두 이 값을 쓴다. **평상시 인스턴스 포트는 클러스터 포트와 늘 같고 바뀌지 않으므로** **`spec.discovery.port`** **하나로 충분한데, green 은 그 규칙 밖이다** ([observe-discovery.md](observe-discovery.md)).

***

## blue IP는 도달성이 아니라 관측 정체성을 위한 것이다

두 IP의 목적이 다르다.

|        | 왜 IP인가                              |
| ------------ | ----------------------------------- |
| **green IP** | **트래픽 연속성.** 창 내내 살아 있는 유일한 좌표      |
| **blue IP**  | **관측 정체성.** 이름을 따라가면 원본을 보는 자리를 잃는다 |

source 모니터가 blue **이름**으로 재연결하면 두 가지가 생긴다.

1. 개명·전환 중 DNS가 잠깐 답하지 않는다
2. **DNS가 살아났는데 이미 green을 가리킨다** ← 이쪽이 더 위험하다

2번이 일어나면 source 모니터와 target 모니터가 **같은 물리를 관측한다.** 원본을 보는 관측 지점이 사라지고, 그 사실을 아무도 눈치채지 못한다 — 양쪽 다 정상 응답하기 때문이다.

**실측은 오히려 IP가 가장 오래 죽어 있다고 말한다.**

| 원래 blue 주소       | 연결 실패 구간      |
| ---------------- | ------------- |
| cluster endpoint | 약 12.9초       |
| 인스턴스 이름          | 약 28\~30초     |
| **옛 인스턴스 IP**    | **약 51\~52초** |

그러므로 이것은 \*"IP가 더 잘 닿아서"\*가 아니다. 이름이 먼저 살아나지만 **살아난 그 이름은 이미 다른 물리를 가리킨다.** blue IP는 가용성 장치가 아니라 **울타리**다.

> **잘못된 클러스터에 붙느니 잠시 관측 불가인 편을 고른다.**

원본 blue 노드가 셧다운되면 IP도 당연히 실패한다. 그때 source는 healthy도 unhealthy도 아닌 `unknown`이다 ([I-10](invariants.md)). **관측 불가를 "원본이 죽었다"로 읽지 않는다.**

blue IP는 **준비모드부터** 잡아 둔다. 창이 열린 뒤에 잡으려 하면 이미 이름이 흔들리고 있다.

**준비모드에 들어가면 source 모니터의 연결 대상이 이름에서 IP로 바뀐다.** 이때 재연결이 한 번 일어나고, 이후 끊길 때마다 **적어 둔 IP로만** 다시 붙는다. 이름으로는 돌아가지 않는다.

### 두 사실을 분리한다

| 사실                      | 뜻                            | 무엇으로 보나          |
| ----------------------- | ---------------------------- | ---------------- |
| `sourceReachable`       | 원본에 지금 SQL이 붙는가              | 연결·쿼리            |
| `blueEndpointRepointed` | 원래 blue 이름들이 이제 green을 가리키는가 | **DNS resolve만** |

**둘은 독립이다.** source 연결이 끊겨도 DNS 비교는 계속 전진한다. 하나로 합치면 **전환 완료 판정이 SQL 연결의 생존에 인질로 잡힌다** — 원본 노드가 일찍 셧다운되는 것이 정상 경로인데도.

### 그래서 repoint 관측은 SQL이 죽어도 전진한다

`blueEndpointRepointed`는 [resolve 루프](#이름-푸는-것과-붙는-것은-주체가-다르다)의 결과다. 붙지 않으므로 원본 노드가 셧다운돼도 계속 나온다.

```text
준비모드   원래 blue 이름들과 그때의 IP 를 쌍으로 적는다
매 관측    같은 이름들을 다시 resolve 한다
판정      전부 적어 둔 IP와 다르다  →  blueEndpointRepointed = true
```

**cluster endpoint를 좌표로 쓰지 않는 것과 증거로 보는 것은 다르다.** 게시하지 않지만 어디를 가리키는지는 본다.

***

## 1차만 고정하고 2차는 다시 고른다

|  | 무엇이 |
| ------ | ------------------------------ |
| **1차 점프 대상** | **커서에 고정된다.** 게시한 green IP 목록이 그대로 남는다 |
| **2차 점프 대상** | **그 시점에 다시 조립한다.** **이름과 IP 두 좌표가 다 healthy** 한 멤버만 고른다 |

**고정되는 것은 "이미 게시한 것"이고, 갱신되는 것은 "다음에 게시할 것"이다.**

### 두 좌표를 다 요구하는 것이 backend 게이트와 다르다

```text
멤버 health   어느 좌표로든 닿았나       OR    창 동안의 backend 목록이 이것을 쓴다
2차 점프 대상  이름과 IP 가 다 답했나     AND   여기서만 쓴다
```

**둘 다 Blue/Green 안의 이야기다.** 평상시에는 좌표가 이름 하나뿐이라([좌표 절](#좌표-둘은-준비모드부터-잡는다)) 합성할 것이 없다 — `OR` 이든 `AND` 든 같은 값이다.

**창 동안 backend 목록이 `OR` 인 이유**는 그때 게시하는 것이 **1차 점프, 즉 IP** 이기 때문이다. 이름 좌표가 아직 안 돌아왔다고 그 멤버를 빼면 **갈 곳이 있는데 안 보내게 된다** ([observe-probe.md](observe-probe.md)).

**2차 점프는 이름으로 갈아타는 일이다.** 그러므로 **그 이름이 실제로 그 물리를 가리키는지**를 확인해야 하고, 그것은 이름 좌표만 답할 수 있다.

```text
IP 만 healthy 인데 게시한다
   -> 표준명이 아직 blue 를 가리키는 구간이면 blue 로 트래픽을 보낸다
```

**그래서 `AND` 다.** 늦은 쪽이 게이트를 잡으며, 실측으로는 표준명 복구(+39s)가 인계 확인(+24.6s)보다 뒤다.

1차를 고정하는 이유는 **인계 판정이 그것을 비교 대상으로 쓰기 때문**이다 — 클러스터 엔드포인트에서 *"1차 점프 때 게시했던 바로 그 IP"* 가 나와야 인계가 끝난 것이다. 목록이 흔들리면 무엇과 비교할지가 사라진다.

2차를 다시 고르는 이유는 **그 사이에 상황이 바뀌기 때문**이다. 창은 수십 초이고 그동안 green 인스턴스가 죽어 다른 IP로 뜰 수 있다. **붙들지 않고 점프 직전에 고르는 것**이 [교체 후보를 두지 않는 이유](observe-probe.md)와 같은 논리다.

***

## green 은 쌍이 아니라 역할군이다

**blue 멤버와 green 멤버는 1:1로 대응하지 않는다.** 사용자가 스위치 전에 green 에서 증설하거나 감축할 수 있다.

```text
blue 2 (writer 1 + reader 1)  ->  green 3 (writer 1 + reader 2)
blue 3                        ->  green 2
```

그래서 **점프 계획은 green 을 writer/reader 역할로만 묶는다.** 우리가 게시하는 것은 *"blue-1 이 green-1 로 갔다"* 가 아니라 **"green 의 writer 는 누구고 reader 들은 누구인가"** 다.

`SwitchoverDetails` 의 쌍(`Relations`)은 **감사 사실일 뿐 라우팅에 쓰지 않는다** ([observe-rds.md](observe-rds.md)).

### 창 중에 blue 안에서 failover 가 나면

**discovery 가 source 역할을 계속 갱신한다.** B/G 가 그것을 다시 하지 않는다 — 역할 판정은 discovery 가 원래 하는 일이고, B/G 는 *"어디로 갈지"* 만 정한다.

일반 failover **창은 열지 않는다.** 게시 주도권은 B/G 가 갖고, 점프할 때마다 그 시점의 source 역할을 본다.

`Suspect` 가 열려 있는데 사실 failover 였다면 **곧 새 writer 가 read-write 로 뜨고 커서가 취소된다.** 그 경로가 이미 있다.

**2차 점프까지 끝난 뒤의 blue failover 는 신경 쓰지 않는다.** 그때는 만료나 `COMPLETED` 만 기다리는 상태이고, 이어질 일반 failover 시나리오가 받는다.

### 1차는 writer 만 기다린다

```text
게이트    green writer 에 도달 가능
reader    healthy 한 것만 담는다. 0대면 writer 를 reader 자리에도 쓴다
```

**reader 를 기다리지 않는다.** 창이 열렸다는 것은 blue writer 가 이미 잠겼거나 곧 죽는다는 뜻이고, 그때 **쓰기 다운타임을 reader 상태에 인질로 잡히게 하면 안 된다.**

reader 가 나중에 healthy 해지면 **다음 틱이 그냥 넣는다.**

### 2차는 healthy reader 하나를 본다

```text
게이트    인계 확인(위) AND healthy reader >= 1
예외      green 이 1 멤버면 writer 폴백. 기다릴 reader 가 없다
```

**여기서는 기다려도 잃는 것이 없다.** 이미 트래픽이 green 으로 가고 있고 이름으로 바꾸는 것뿐이다.

***

## green 좌표는 사슬로 얻되, 사슬을 매번 돌지 않는다

green 인스턴스도 프로브 타겟이 된다. 좌표는 한 번에 나오지 않는다.

```text
① 메타데이터 함수    →  green 클러스터 엔드포인트
② green discovery   →  green 인스턴스 이름·엔드포인트
③ 각 인스턴스 프로브 →  IP · port
④ 타겟 지도 등재     →  이름과 IP 를 모두
```

blue 쪽은 이미 discovery 가 돌고 있으므로 ②는 green 에만 필요하다. 함수를 못 쓰면 ①②를 **RDS Blue/Green 체인**이 대신한다 ([observe-rds.md](observe-rds.md)).

**메타데이터 함수는 writer 엔드포인트 하나만 준다.** target discovery 는 [엔드포인트 둘에 붙으므로](observe-discovery.md) reader 쪽을 접미사 규칙으로 유도한다 — `cluster-` 를 `cluster-ro-` 로 바꾸는 그 규칙이다. **RDS 경로는 둘 다 준다**(`TargetWriterEndpoint`·`TargetReaderEndpoint`).

**이름과 IP를 모두 넣는 이유**는 스위치오버가 없애는 것이 이름이지 인스턴스가 아니기 때문이다. green 임시 이름은 전환 뒤 죽지만 IP는 계속 산다.

### 사슬은 lane으로 나뉜다

메타데이터 함수는 1초마다 돈다. **그 결과로 매번 사슬 전체를 다시 돌면 틱이 그만큼 늘어난다.** 그래서 각 단계가 자기 자리에서 돌고 결과를 남긴다.

| 단계                  | 어디서                          | 남기는 곳             |
| ------------------- | ---------------------------- | ----------------- |
| 메타데이터 함수            | 워커 하나 (1s). blue·green 동시    | 캐시                |
| **green discovery** | **target lane 워커**           | **내구 checkpoint** |
| green 프로브           | 타겟별 워커                       | 좌표                |

**메타데이터 함수만 lane 으로 안 나뉜다.** 워커 하나가 양쪽에 동시에 묻고 **green 을 우선해 결과 하나를 낸다** ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)) — 전환이 진행될수록 blue 가 답을 못 하기 때문이다.

**틱이 하는 일은 checkpoint를 읽어 계획을 만드는 것뿐이다.** 순수 계산이라 싸고, 계획이 같으면 워커 집합도 그대로다.

green 멤버 목록이 내구 저장이어야 하는 이유는 **창 중에 재시작하면 좌표를 통째로 잃기 때문**이다. 다시 discovery를 도는 데 걸리는 시간이 곧 전환을 놓치는 시간이 된다. checkpoint는 **deployment 식별자로 울타리를 친다** — 이전 배포의 좌표를 이번 전환에 쓰지 않는다.

### 좌표는 둘이다 — IP와 이름

**검증된 IP를 먼저 dial하고, 무너지면 이름으로 내려온다.** 폴백 상태인 멤버는 매 패스 DNS로 IP를 다시 발견하므로 **실패한 IP를 계속 재시도하지 않는다.**

**교체 후보(`candidate`)는 두지 않는다.** 좌표를 미리 확정해 붙들지 않고 **게시 직전에 고르기** 때문이다 ([control.md](control.md)). 전이 규칙은 [observe.md](observe.md)에 있다.

### SQL이 빠뜨린 것이 타겟을 지우지 않는다

> 조용한 replica status 행은 죽음의 증거가 아니다. 내구 좌표는 계속 관측하고 **health만이 서빙을 결정한다.**

미싱 게이트를 green에도 그대로 적용한 것이다 ([gates.md](gates.md)).

**모든 Blue/Green 주기에 target 전체를 프로브한다.** writer만 보면 reader 목록이 낡는다 — 멤버십·health·좌표 이동은 전부 전환 사실이다.

***

## 이름을 정규화하지 않는다

스위치가 이름을 통째로 갈아 끼운다. green 은 `-green-<6자>` 접미사를 잃고 표준명을 가져가고, blue 는 `-oldN` 을 받는다. **어느 쪽도 접미사가 붙어 있으리라는 보장이 없다** — 배포 생성 뒤 사용자가 직접 추가한 멤버는 그 패턴이 아니다.

**그 흔들림을 이름 접기로 덮으려 하면 안 된다.**

```text
pg-1-green-fa49xd 을 pg-1 로 접는다
   -> 옛 구독의 기대 이름도 pg-1 이 된다
   -> 스위치 뒤 그 기계가 "pg-1" 이라고 답해도 불일치가 안 난다
   -> 꺼져야 할 옛 구독이 영원히 healthy 로 남는다
```

**흔들림은 좌표 둘이 견딘다**(위). 이름과 IP 를 각각 프로브하고, 신원은 `aurora_db_instance_identifier()` 가 판정한다 ([observe-probe.md](observe-probe.md)). 이름이 옮겨간 것을 **보는 것**이 목적이지 없애는 것이 아니다.

> AWS JDBC wrapper 의 Blue/Green 플러그인이 초기에 *"green DNS 가 사라지면 green 이름을 원래 이름으로 교체"* 하는 방식을 썼고, 지금은 **연결을 맺을 때 hostname 을 IP 로 치환하고 DNS 가 안정되면 치환을 중단하는** 방식으로 옮겨 갔다. 우리 1차 점프(green IP)와 2차 점프(표준명)가 같은 구조이며, **전환 완료 판정을 시각이 아니라 두 좌표가 다 답하는 것으로 한다**는 점이 다르다.

### 이름이 바뀌면 구독이 갈린다

**코디네이터는 여기서 새로 하는 일이 없다.** 계획이 바뀌면 워커 집합을 맞출 뿐이고([observe-coordinator.md](observe-coordinator.md)), 새 이름은 새 구독 키이며 바뀐 IP 는 다른 `ProbeSpec` 주소다. **`Sync` 의 기존 동작에서 그대로 나온다.**

```text
스위치  ->  discovery 목록에 새 이름이 뜬다

  새 이름                이름 좌표와 그 resolve IP 좌표로 구독 둘이 생긴다
  이전 이름               missing 게이트가 붙들어 당장 안 지운다.  프로브를 계속한다
                         그 기계는 이제 새 이름을 답하므로 **신원 불일치**가 쌓인다
                         이름 좌표는 DNS 가 죽으면 dial 실패로도 쌓인다
                         유예가 차면 계획에서 빠지고 워커가 멎는다

  2차 점프 대상           새 이름의 두 좌표가 다 healthy 해질 때 등재된다 (위)
                         단, 클러스터 엔드포인트에 1차 점프 대상 green IP 가 나온 뒤다
```

**blue 쪽도 같은 방식으로 갈린다.** `-oldN` 이 붙어 그 기계가 자기 이름이 바뀐 것을 말해 주므로, 이름이 green 으로 넘어가도 **IP 좌표가 신원 불일치를 잡는다.** 표준명 하나만 보면 *"source 와 target 이 같은 물리를 관측하는데 아무도 눈치채지 못하는"*(위) 상황이 되는데, 좌표가 둘이라 잡힌다.

**옛 이름을 붙드는 판단은 관측이 아니라 정제의 것이다** — missing 게이트가 임계와 비교한다 ([evidence.md](evidence.md)).

***

***

# 어떤 순서로 넘어가나

## 준비모드가 창을 미리 만들어 둔다

green deployment가 보이면 준비모드다. **`Prepare`는 커서가 아니라 모드다** — 며칠도 대기한다.

**host 는 게시하지 않는다.** 활성 backend 는 blue 그대로이고, 그래서 재시작해도 blue 로 부팅하고 취소되면 되돌릴 것이 없다.

**TLS 는 게시한다.** 진입할 때 `server_tls_sslmode` 를 `require` 로 낮추는 것이 여기다 ([아래](#tls-조건)) — host 가 그대로여도 `settings` 가 달라지므로 새 generation 이 나가고 agent 가 `RELOAD` 한다 ([workload.md](workload.md)).

```text
Prepare 진입   Hosts=blue 그대로  ·  server_tls_sslmode=require   ← 게시가 나간다
Prepare 종료   Hosts=blue 그대로  ·  사용자 값 복원              ← 또 나간다
```

**미리 낮추는 이유는 `Suspect` 이 갑자기 열리기 때문이다.** 창이 열린 뒤에 낮추면 1차 점프 앞에 게시가 하나 더 붙고, 그 사이 IP 로 붙는 연결이 `verify-full` 에 막힌다.

그동안 셋을 해 둔다.

|              | 무엇을                               | 왜 미리                                  |
| ------------------ | --------------------------------- | ------------------------------------- |
| **target lane 기동** | green의 discovery·monitor 워커, 그리고 메타데이터 워커의 **green 링크** | 창에서 켜면 첫 관측이 주기만큼 늦다                  |
| **IP 확인**          | 각 멤버의 IP 로 실제로 붙어 둔다              | 창에서 확인하면 `확인 → 판정 → 점프` 사슬이 점프 앞에 붙는다 |
| **blue IP 고정**     | source가 붙을 IP를 적어 둔다              | 창이 열린 뒤엔 이미 이름이 흔들리고 있다               |

**게시는 여전히 이름이다.** 준비모드는 창이 아니다.

### 워커가 느는 시점은 창이 아니라 여기다

```text
평상시    discovery 1 + monitor 2 + 메타데이터 1 + resolve 1   =  5
             │ green deployment 발견
준비모드   discovery 2 + monitor 4 + 메타데이터 1 + resolve 1   =  8   ← 여기서 는다
             │ 창 개방
창        같음                                                =  8   ← 안 는다. 주기만 100ms 로
```

**메타데이터는 평상시에도 돌고 준비모드에도 하나다.** 워커 하나가 blue·green 연결 둘을 들기 때문이다 — 늘어나는 것은 워커가 아니라 그 워커의 연결이다. resolve 도 CR 하나에 하나로 고정이다.

**창은 워커를 늘리지 않는다.** 이미 도는 것들의 주기를 올릴 뿐이다.

그래서 부하로 볼 것은 창이 아니라 **준비모드가 며칠 동안 8개를 돌리는 것**인데, 그때 주기는 1초라 실제 비용은 낮다.

### `Suspect` 경로가 이 준비를 특히 필요로 한다

메타데이터 함수를 못 쓰면 `INITIATED`를 볼 수 없다. **창이 예고 없이 열린다.** 그 순간 IP 검증부터 시작하면 1차 점프가 그만큼 늦는다.

***

## 가속은 `INITIATED`에서, 게시는 `IN_PROGRESS`에서

둘을 가른다. **아는 것과 손대는 것이 다르다.**

```text
SWITCHOVER_INITIATED     스위치 명령 직후에 뜬다
                         -> 고속으로 올린다. 아무것도 게시하지 않는다     Confirm/Started
SWITCHOVER_IN_PROGRESS   실제로 진행 중이다
                         -> 창을 열고 1차 점프를 게시한다                Switch/Started
```

`INITIATED`에서 `PAUSE`하면 안 되는 이유는 실측이다. **blue 쓰기가 잠기는 것은 +8.6초**인데 실제 쓰기 공백은 2.6초뿐이다 — `INITIATED`에서 멈추면 없는 공백을 6초 더 만든다.

**그런데 그때 고속으로 올리지 않을 이유도 없다.** `IN_PROGRESS`를 60초 주기로 기다리면 최악 60초를 잃는다. AWS wrapper가 이 방향으로 가고 성능이 좋다.

그래서 `Confirm`은 **`Suspect`와 같은 층위의 커서**다 — 게시하지 않고, 가속과 근거만 다음 틱에 넘긴다.

|  | `Suspect`                       | `Confirm`                     |
| ------ | ------------------------------- | ----------------------------- |
| 언제     | 메타데이터를 **못 쓸 때** blue 쓰기 잠김을 봤다 | 메타데이터로 **`INITIATED`를 봤다**    |
| 확신     | 추측이다. 오판이 실재한다                  | **확정이다.** Aurora가 그렇게 말했다     |
| 게시     | 없음                              | 없음                            |
| 나가는 길  | `Switch` 전진 · 취소                | `Switch` 전진 · 취소(`FAILED`·만료) |

**둘은 배타적이다.** 메타데이터를 쓸 수 있으면 `Confirm`으로 가고 `Suspect`는 없다. 못 쓰면 반대다.

`Confirm`도 **취소될 수 있다** — 게시한 것이 없기 때문이다. Aurora가 `SWITCHOVER_FAILED`를 주거나 만료되면 커서만 버린다.

## 단계

| (phase, step)                   | 판단 조건                                                                                           | 커밋하는 것                                  | 외부 동작                              |
| ------------------------------- | :---------------------------------------------------------------------------------------------- | --------------------------------------- | ---------------------------------- |
| `Confirm/Started` **(함수 있을 때)** | 메타데이터 `INITIATED`                                                                               | 확인 시각 · 근거                              | **없음 — 고속으로만 올린다**                 |
| `Suspect/Started` **(함수 없을 때)** | 메타데이터를 못 씀 AND blue writer `read_only=true` 관측                                                  | 의심 시각 · 근거                              | **없음 — 아무것도 게시하지 않는다**             |
| `Switch/Started`                | (메타데이터 `IN_PROGRESS` **OR** `Suspect` 확정) AND 현재 게시 중인 호스트가 blue 다. `Confirm` 을 거쳤으면 그 커서에서 전진한다 | 대상 green 좌표 · 게시 generation · **한방 여부** | 아래 — **한방/두방으로 갈린다**               |
| `Switch/Done`                   | `Switch/Started` 게시 generation에 **agent ack 수렴** — 필수 조각 성공과 `PAUSE` 시도이며 실제 holding 증명은 아니다 | 수렴한 generation                          | 없음                                 |
| `Resume/Started` **(두방만)**      | `Switch` 완료 AND (**green writer 쓰기 개방 관측** **OR** 메타데이터 `POST` **OR** `switchResumeTimeout` 만료) | 게시 generation                           | **`RESUME`**                       |
| `Resume/Done` **(두방만)**         | `Resume/Started` 게시 generation에 ack 수렴 AND Reader도 한방 Generation ack 수렴                         | 수렴한 generation                          | 없음                                 |
| `Settle/Started`                | **역할 적용 완료**(아래) AND **클러스터 writer·reader 엔드포인트에 1차 점프 대상 green IP 출현**                         | 표준명 좌표 · 게시 generation                  | **`RELOAD`만 —** **`PAUSE`** **없음** |
| `Settle/Done`                   | `Settle/Started` ack 수렴 AND (메타데이터 `COMPLETED` OR `switchTimeout` 만료)                           | 수렴한 generation                          | 없음 → **커서 해제**                     |

### `Settle` 앞의 완료점은 경로마다 다르다

`Resume`은 **두방에만 있는 단계**다. `Settle`의 선행 조건을 `Resume` 완료로 적으면 **한방은 영원히** **`Settle`에 닿지 못한다.**

```text
역할 적용 완료 =
  writer 두방  →  Resume generation ack 수렴
  writer 한방  →  Switch generation ack 수렴
  reader      →  reader 한방 generation ack 수렴   (항상 한방)
```

**선행 phase가 아니라 "그 역할의 마지막 게시가 수렴했는가"로 적는다.** 경로가 늘어도 이 문장은 안 바뀐다.

### 메타데이터에 의존하는 모든 자리에 `OR` 대안이 있다

| 단계               | 메타데이터         | 대안                                            |
| ---------------- | ------------- | --------------------------------------------- |
| `Switch/Started` | `IN_PROGRESS` | **`Suspect`** **확정**                          |
| `Resume/Started` | `POST`        | **green 쓰기 개방 관측** · `switchResumeTimeout` 만료 |
| `Settle/Started` | *(안 쓴다)*      | 클러스터 엔드포인트에 green IP                          |
| `Settle/Done`    | `COMPLETED`   | `switchTimeout` 만료                            |

**이것이 이 시나리오의 견고함을 정한다.** 함수가 없어도, 전환 중에 에러를 내도, 완료 후 배포가 사라져도 **모든 단계가 진행된다.**

그래서 **부재의 종류를 구분하지 않는다** — 조회 실패인지 빈 결과인지 가르려면 에러 문자열을 파싱해야 하고, 그렇게 얻는 것이 없다 ([observe-bluegreen-metadata.md](observe-bluegreen-metadata.md)).

* `Switch/Started` — 함수를 못 쓰는 환경은 `IN_PROGRESS`를 **볼 수 없다.** `Suspect`가 그 길이다

* `Resume/Started` — `SWITCHOVER_IN_POST_PROCESSING`은 **함수에만 있고 RDS API에는 없다.** 함수 없는 환경이 `POST`만 기다리면 매번 `switchResumeTimeout`을 꽉 채운다. **green 쓰기 개방은 프로브로 보이고 실측 +11.2s로 더 빠르다**

`Prepare`는 커서가 아니라 **모드**다. deployment가 있으면 폴링이 올라가고 그 상태로 며칠도 대기한다.

**대기는 단계가 아니다** ([state.md](state.md)). `Switch/Done`에 머물며 green 개방을, `Resume/Done`에 머물며 표준명 복귀를 기다린다. 각 대기의 기준 시계는 그 `Done`의 `since`다.

### 인계 판정과 게시 대상 선택은 다른 일이다

둘이 붙어 있어서 한 조건처럼 보이는데, 하는 일이 다르다.

**언제 닫는가 — 클러스터 엔드포인트가 정한다.**
writer·reader 엔드포인트 각각에서 **1차 점프 때 게시했던 바로 그 green IP들**이 나오면 인계가 끝난 것이다. 그 IP 목록은 `Switch/Started` 커서에 남아 있으므로 비교 대상이 이미 있다.

> **reader 엔드포인트에서 green writer IP가 나올 수 있다.** reader 폴백 중이면 정상이고, 그것도 인계로 친다.

**무엇을 게시하는가 — 정제가 정한다.**
2차 점프 대상은 최신 discovery 로 갱신된 타겟 지도에서 고른다. 캐시는 **좌표마다 따로** 구독을 들고 있으므로(`{CR, lane, member, coordinate}`), *"이 멤버가 어느 좌표로든 닿는가"* 는 **정제가 합성한다** ([evidence.md](evidence.md)의 `memberEvidence.Healthy`).

게시 대상은 **그 합성이 healthy 이고, 지금 게시 중인 호스트인 멤버**다.

**그래서** **`AND`다.** 앞은 게이트, 뒤는 선택이다. 인계가 끝나도 게시할 healthy 항목이 없으면 못 게시하고, healthy 항목이 있어도 인계 전이면 게시하면 안 된다.

### 한방인지 두방인지는 `PAUSE`가 정한다

> **두방은** **`PAUSE`와** **`RESUME`** **사이에 별도 관측을 끼우는 것이다.**

그래서 갈래는 **선택한 메소드에** **`PAUSE`가 있느냐** 하나로 정해진다. 언제 잡았느냐가 아니다.

| `Switch` 진입 시 green writer | `suspendBlueWriteConnections` | `dropBlueConnections` | 메소드                     |  |
| -------------------------- | ----------------------------- | --------------------- | ----------------------- | ------ |
| 미개방                        | `false`                       | `false`               | `reload`                | **한방** |
| 미개방                        | `false`                       | **`true`** (기본)       | `reloadKill`            | **한방** |
| 미개방                        | **`true`** (기본)               | `false`               | `pauseReloadResume`     | **두방** |
| 미개방                        | **`true`** (기본)               | **`true`** (기본)       | `pauseReloadKillResume` | **두방** |
| **이미 개방**                  | *(무시)*                        | `false`               | `reload`                | **한방** |
| **이미 개방**                  | *(무시)*                        | **`true`** (기본)       | `reloadKill`            | **한방** |

**둘 다 기본이 켜짐**이므로 기본 경로는 두방의 `pauseReloadKillResume`이고, 이미 개방된 것을 보고 들어오면 `reloadKill`이다.

한방이 되는 길이 둘이다.

* **이미 끝난 뒤에 잡았다** — 멈출 쓰기가 blue에 남아 있지 않다. `PAUSE`를 걸어도 구하는 것이 없고 응답이 안 올 위험만 진다. failover에 `PAUSE`를 붙이지 않는 것과 **정확히 같은 논리**다 ([ADR 0013](decisions/0013-host-change-is-two-axes.md))

* **사용자가** **`suspend`를 껐다** — green이 아직 안 열렸어도 붙들지 않는다. 그 사이 요청이 오류가 될 수 있는 것은 **사용자가 고른 정책의 대가**다

`Resume` phase는 **선택한 메소드가** **`PAUSE`를 포함할 때만** 존재한다. 거를 것이 아니라 애초에 생기지 않는다.

**`dropBlueConnections`는 갈래를 정하지 않는다.** host를 바꾼 뒤 blue를 붙든 client를 끊을지만 정한다. 끄면 그 client는 자기 연결이 끝날 때까지 blue를 붙든다 — **blue는 아직 살아 있으므로 오류는 아니고 수렴이 늦을 뿐이다.** 그래서 `pool_mode`로 분기하지 않는다.

**`suspend`의 목적**은 전환 동안 쓰기를 멈춰 그 사이 요청을 큐에 담는 것이다. 성공하면 요청이 끊기지 않고 새 host로 나가므로 logical replication catch-up 구간을 넘길 수 있다. 다만 `PAUSE`는 best-effort라 실패해도 전환을 막지 않으며, 그 경우 이 원자성 이점은 잃는다.

**`RESUME`은 별도 세대로 온다.** green writer가 열렸는지는 매니저만 알기 때문이고, 그래서 `Resume` phase가 따로 있다.

### `Settle`에 `PAUSE`가 없는 이유

**같은 물리로의 이름 갈아타기**이기 때문이다. IP로 가던 것을 표준명으로 바꾸는 것뿐이라 연결을 끊을 이유가 없다.

정착은 급하지 않다. blue endpoint 부활과 green 이름 소멸의 순서에 보장이 없으므로 **타이밍을 맞추려 하지 않고 검증 통과를 기다린다** — 그동안 IP 경로가 트래픽을 계속 나른다.

검증은 표준명 endpoint를 프로브해 **주소가 기대 IP와 일치하고 role이 맞는지** 보는 것이다.

### RESUME은 역할별로 따로 푼다

|  | RESUME 조건                                                                             |
| ------ | ------------------------------------------------------------------------------------- |
| writer | **green writer 쓰기 개방 관측 OR 메타데이터** **`POST`** **OR** **`switchResumeTimeout`** **만료** |
| reader | 즉시 — green reader는 처음부터 정상이다                                                          |

**전체 배리어를 두지 않는다.** writer가 열리기를 기다리느라 reader 트래픽까지 멈출 이유가 없다. 그리고 green이 아직 안 열렸는데 writer를 풀면 대기자들이 에러만 받는다.

***

## 두 경로

**선택한 메소드에** **`PAUSE`가 있는지**로 갈린다. 잡은 시점은 그 입력 중 하나일 뿐이다.

|  | 판정                              | 조작                                   | 커밋                             |
| ------ | ------------------------------- | ------------------------------------ | ------------------------------ |
| **두방** | green 개방을 못 봤고 `suspend`가 켜져 있다 | `PAUSE`-`RELOAD`-`KILL` … `RESUME`   | `Switch` → `Resume` → `Settle` |
| **한방** | 개방을 이미 봤거나 `suspend`가 꺼져 있다     | `RELOAD`-`KILL` (**`PAUSE`** **없음**) | `Switch` → `Settle`            |

한방에 `Resume`이 없는 이유는 **`PAUSE`를 걸지 않기 때문**이다. 기다릴 것이 없어서 건너뛰는 것이 아니라 애초에 멈추지 않는다.

**한방도 green IP를 게시한다.** 이름이 이미 green을 가리켜도 그것으로 충분하지 않다 — **이름이 green을 가리키는 것과 pgbouncer가 그 이름을 green IP로 해석하는 것은 다르다.** `dns_max_ttl` 동안 옛 IP가 pooler 안에 캐시돼 있을 수 있고, IP 직결이 그것을 우회한다.

문자열이 바뀌므로 `RELOAD`가 `close_needed`를 세우고 `KILL`이 대상을 찾을 수 있다. **게시하는 문자열이 그대로면** **`RELOAD`는 아무 일도 하지 않는다** — 그것이 한방을 이름으로 처리하지 않는 실질적 이유다.

**`KILL`** **여부는 한방에서도 사용자 선택이다.** `dropBlueConnections`가 정하고 한방 전용 예외는 없다.

> **`Switch/Done`은 이 프로젝트에서 유일하게 `PAUSE`가 걸렸을 가능성을 보존해야 하는 상태다.** Ack는 실제 holding을 증명하지 않지만, 일부 또는 전부가 paused일 수 있다. 따라서 두방 경로는 성공 여부와 무관하게 `RESUME`을 반드시 내보낸 뒤 커서를 해제한다. **한방은** `PAUSE`를 시도하지 않으므로 이 회수 의무가 없다. *"모든 step 경계는 버려도 안전하다"*([writer.md](writer.md))의 유일한 예외다.

***

***

# 얼마나 기다리나

## 예산은 둘이고 재는 대상이 다르다

| 필드                    | 무엇을 재나                                   | 기준 시각                 | 기본    |
| --------------------- | ---------------------------------------- | --------------------- | ----- |
| `switchTimeout`       | **관측이 고장났을 때 창을 강제로 닫는 시간**              | `Switch`에 들어간 시각      | `2m`  |
| `switchResumeTimeout` | **`PAUSE`의 최대 시간** — `Resume`으로 강제 진입시킨다 | `Switch/Done`에 들어간 시각 | `30s` |

**둘의 성격이 다르다.** `switchTimeout`은 \*"관측을 못 믿게 됐으니 닫는다"\*는 안전장치이고, `switchResumeTimeout`은 \*"`PAUSE`를 이보다 오래 붙들지 않는다"\*는 전이 타이머다. 만료 시 동작은 아래 [만료 시 phase별로 하는 일](#만료-시-phase별로-하는-일)이 정한다.

기본값의 근거는 실측이다 — green writer 개방 **+11.2s**(→ 세 배가 `30s`), 이름 교체 완료 **+35.8s**, green 임시 이름 소멸 **+80\~84s**. AWS wrapper가 `switchTimeout` 기본 3분을 쓴다.

### `agent.selfResumeAfter`와의 순서

```text
switchResumeTimeout (30s)  <  agent.selfResumeAfter (1m)  <  query_wait_timeout (120s)
```

**가운데가 왼쪽보다 작으면 안 된다.** agent의 자가 해제가 정상 전환 중에 발동해, 매니저가 green 개방을 검증하지 못한 상태로 트래픽을 흘려보낸다 ([agent.md](agent.md)).

**오른쪽보다 크면 의미가 없다.** pgbouncer가 큐를 오류로 풀어 버린 뒤에 복구를 시도하게 된다.

### 왜 플래그가 아니라 CR 필드인가

스위치에 걸리는 시간이 워크로드마다 다르고, Aurora 콘솔에서도 스위치 자체에 타임아웃을 지정한다. **클러스터마다 다른 값은 CR 필드이고, 모든 CR에 같은 값은 operator 플래그다** ([operator.md](operator.md)).

***

## `switchTimeout`은 관측이 고장났을 때의 방어다

**창이 열려 있다는 것은 IP 좌표로 라우팅하고 있다는 뜻이다.** 그 상태에서 관측이 고장나면 — 메타데이터 함수도 RDS API도 답하지 않으면 — **DB는 정상인데 우리만 잘못된 host를 가리킨 채 영원히 남는다.**

그래서 `switchTimeout`은 컷오프가 아니라 **강제 종료**다.

> 만료되면 **스위치오버가 완료된 것으로 간주하고 창을 닫는다.**

AWS JDBC/Python wrapper가 기본 3분을 쓴다. 우리 기본값은 `2m`이다.

### 시계는 첫 커서에서 시작한다

`Switch` 진입이 아니라 **창이 처음 열린 시각**이다.

```text
함수 있음   Confirm/Started 가 생긴 시각
함수 없음   Suspect/Started 가 생긴 시각
둘 다 없음  Switch/Started 가 생긴 시각   (INITIATED 를 못 보고 IN_PROGRESS 를 먼저 본 경우)
```

**셋 중 먼저 온 것이 기준이다.** `Switch` 기준으로 두면 `Confirm`과 `Suspect`에 시계가 없어 무한정 남는다 — 그 둘은 게시가 없어서 아무도 눈치채지 못한다.

### 만료 시 phase별로 하는 일

목표는 하나다 — **가장 최근 원본 discovery의 인스턴스 엔드포인트로 게시하고 커서를 해제한다.** IP 좌표를 버리고 이름으로 돌아가는 것이며, `Settle`이 하려던 일을 검증 없이 강행하는 것이다.

| 만료 시 phase                       | 걸려 있는 것                   | 하는 일                                    |
| -------------------------------- | ------------------------- | --------------------------------------- |
| `Suspect/Started`                | **없음 — 게시한 것이 없다**        | **취소.** 커서만 지운다                         |
| `Switch/Started`                 | ack 대기 · suspend면 `PAUSE` | **`Resume`을 먼저 강제**하고 `Settle` 강행       |
| `Switch/Done`                    | suspend면 `PAUSE`          | 같음. 다만 보통 `switchResumeTimeout`이 먼저 터진다 |
| `Resume/Started` · `Resume/Done` | 없음                        | `Settle` 강행                             |
| `Settle/Started`                 | ack 대기                    | 이미 표준명을 게시했다. 커서만 해제한다                  |

**`Suspect`만 강행이 아니라 취소다.** 게시한 것이 없으니 마무리할 것도 없다.

**강행한 게시의 ack 수렴은 기다리지 않는다.** `switchTimeout`이 지난 뒤에 또 기다리면 만료가 무력화된다. 기다리지 않아도 유실되는 것이 없다 — **host 게시는 커서가 풀린 뒤 정상 수렴 루프가 같은 표준명을 계속 추구하고,** **`RESUME`은** **`agent.selfResumeAfter`가 받는다.** 두 안전망이 이미 있다.

**`PAUSE`가 걸려 있으면 무슨 일이 있어도** **`RESUME`이 먼저 나간다.** 창을 닫으면서 멈춘 채 남기면 그것이 가장 나쁜 결말이다.

**`Started`는 의도 체크포인트이지 게시 완료가 아니다.** `Settle/Started`를 커밋하고 ConfigMap을 쓰기 전에 operator가 죽을 수 있다. 그래서 만료가 건너뛸 수 있는 것과 없는 것을 가른다.

| 만료가 건너뛰는 것   | 만료도 건너뛸 수 없는 것                                        |
| ------------ | ----------------------------------------------------- |
| health 게이트   | **target desired의 durable write**                     |
| agent ack 수렴 | **`PAUSE`** **가능성이 있을 때** **`RESUME`의 durable write** |

**둘 다 재생 가능해야 한다** — 같은 generation을 다시 써도 결과가 같으므로 이미 게시됐는지 확인할 필요가 없다.

**`Settle`** **강행은 health 게이트를 건너뛴다.** 관측을 믿을 수 없어 닫는 것이므로, 그 관측으로 healthy를 기다리면 영원히 끝나지 않는다. 표준 엔드포인트 이름은 DNS가 결국 옳은 곳을 가리키므로 **모르는 채로 이름에 맡기는 것이 IP를 붙들고 있는 것보다 안전하다.**

### `switchTimeout` 은 고정이다

**`switchTimeout`을 도입한 이유가 연장을 없애는 것이다.** 상태를 보고 창을 늘리는 경로를 두면 \*"닫히지 않을 수 있는 창"\*이 되고, 그러면 이 예산이 막으려던 유일한 실패가 되살아난다.

전환이 실제로 오래 걸리는 환경이면 **CR의** **`switchTimeout`** **값을 늘린다.** 그건 운영자가 미리 정하는 것이지 우리가 창 안에서 판단할 것이 아니다.

만료가 손해가 아닌 이유도 있다 — 만료는 **표준 엔드포인트 이름으로 게시하고 닫는 것**이다. 그때 이름이 아직 blue를 가리키면 blue로 돌아간 셈이고, 전환이 끝나면 DNS가 green을 가리키므로 다음 수렴이 자연히 따라온다. **닫아서 잃는 것이 없다.**

## `switchResumeTimeout`은 `Resume`을 강제하는 타이머다

**`PAUSE`의 최대 시간**이다. `Switch/Done`에서 green 개방을 기다리는 동안 이 시간이 되면 **개방을 못 봤어도** **`Resume/Started`로 강제 진입한다.**

포기가 아니라 **전이**다. green이 아직 안 열렸다면 풀린 트래픽이 read-only 오류를 받지만, 계속 멈춰 있으면 `query_wait_timeout`에 걸려 어차피 오류가 되고 **그때는 회복 경로도 없다.**

`switchTimeout`(`2m`)보다 훨씬 짧은 `30s`인 이유다 — **`PAUSE`를 오래 붙들 이유가 없다.**

***

***

# 어긋날 때

## 실패는 메타데이터로만 안다

`SWITCHOVER_FAILED`는 RDS API와 함수가 **둘 다 주는 상태 값**이다. 무엇이 실패했는지는 알려주지 않는다 — `IN_PROGRESS`에서 blue와 green 사이 전환이 실패한 상황으로만 추정한다.

> **메타데이터를 모르면 실패도 모른다.**

함수도 못 쓰고 RDS 조회도 안 되면 `FAILED`를 **영영 볼 수 없다.** 그 경로는 `switchTimeout`이 받는다 — 실패를 알아채고 닫는 것이 아니라 **모르는 채로 닫는 것**이다. 롤백 판정은 [target 후퇴](#후퇴를-어떻게-읽는가)로도 들어온다.

### phase마다 하는 일

| `FAILED`를 본 phase                | 걸려 있는 것     | 하는 일                                     |
| -------------------------------- | ----------- | ---------------------------------------- |
| `Confirm` · `Suspect`            | **없음**      | **창만 닫는다.** 아무것도 안 했으니 되돌릴 것도 없다         |
| `Switch/Started` · `Switch/Done` | `PAUSE` 가능성 | **`RESUME`을 먼저** 내고 blue 주소로 되돌린 뒤 닫는다   |
| `Resume/Started` · `Resume/Done` | 없음          | blue 주소로 되돌리고 닫는다                        |
| `Settle/*`                       | —           | 여기까지 왔으면 전환은 이미 끝났다. `FAILED`가 올 자리가 아니다 |

**blue가 아직 read-only여도 주소를 되돌린다.** Aurora가 복구해 blue를 정상화시킬 것을 믿는다. 되돌리기 전에 blue의 쓰기 개방을 기다리면 그 관측이 오지 않는 동안 **우리는 실패한 green을 가리킨 채 남는다.** 그쪽이 확실히 더 나쁘다.

**종료 규칙은 만료와 같다** — `RESUME`이 먼저 나가고, 게시의 ack 수렴은 기다리지 않는다.

### 되돌리는 것도 게시 하나다

되돌림은 **커서를 해제하는 것**이다. 해제하면 정상 계산이 다시 blue를 가리키고 같은 수렴 루프가 되돌린다 — 최신 사실이 이긴다. 롤백 전용 게시를 만들지 않는다.

이것은 [ADR 0006](decisions/0006-phase-is-a-transition-cursor.md)의 "후퇴 없음"과 충돌하지 않는다. **phase가 뒤로 가는 것이 아니라 전환이 끝나는 것**이다. 되돌아가는 것은 호스트이지 커서가 아니다.

### 다만 `PAUSE`가 나갔을 가능성이 있으면 커서를 그냥 못 지운다

```text
Switch/Started 커밋
→ 일부 writer Pod가 PAUSE + green RELOAD 적용
→ 나머지 Pod는 아직 적용 전이거나 ack 전
→ Aurora가 SWITCHOVER_FAILED
→ blue가 다시 쓰기 가능해진다
```

여기서 커서만 해제하면 정상 계산은 blue로 수렴하지만 **이미 멈춘 Pod에게 풀라고 말할 주체가 사라진다.** 다음 게시가 `RELOAD`뿐이면 그 Pod는 멈춘 채 남는다.

> **불변식:** **`PAUSE`가 실행됐을 가능성이 있으면, 실패든 만료든 커서 해제 전에** **`RESUME`** **의무를 남긴다.**

`agent.selfResumeAfter`는 **manager 부재를 위한 최후 안전망**이지 정상 실패 경로의 대체가 아니다. 그것에 기대면 복구가 `selfResumeAfter`만큼 늦어진다.

어느 시점에 죽어도 재시작 후 첫 틱이 **\[커서 + 좌표 + 현재 generation + 프로브 관측]만으로** 같은 판단에 도달해야 한다.

***

## TLS 조건

**IP 직결은 hostname 검증과 양립하지 않는다.** 프로토콜 수준의 제약이며 AWS wrapper의 IP 치환도 같은 제약을 갖는다.

* 렌더 기본값은 `server_tls_sslmode=require` — 암호화는 유지하고 IP와 호환된다

* `verify-ca`도 IP와 호환된다(체인 검증만, hostname 비교 없음)

* 사용자가 `verify-full`을 명시하면 **준비모드부터** **`require`로 낮춘다**. B/G 대응의 특이 사항으로 알린다

  > **낮춘 값은 게시로 나간다.** `Publication.ServerTLSMode` 가 그것을 나르고([control.md](control.md)), 빈 값이면 사용자 설정 그대로다. 별도 경로를 두지 않는 이유는 **강등과 복원이 backend host 교체와 같은 generation 에 실려야** 하기 때문이다 — 따로 나가면 host 는 green 인데 TLS 는 아직 `verify-full` 인 구간이 생긴다.

**강등은 B/G 동안만이고 끝나면 되돌린다.** IP 좌표를 쓰는 것이 B/G 대응 전용이므로, 그 사유가 사라지면 사용자가 지정한 값으로 복원한다.

```text
낮춘다   준비모드 진입 (green deployment 발견)
되돌린다  창이 닫히고 준비모드도 끝났을 때 — 완료·실패·취소 어느 쪽이든
```

**복원도 generation과** **`RELOAD`가 필요하다.** 낮출 때와 같은 경로이고, 낮춘 사실과 되돌린 사실이 각각 게시 generation을 갖는다.

***

## 멤버 비대칭

blue 와 green 의 멤버 수는 다를 수 있다. **그래서 쌍으로 계획하지 않는다**([위](#green-은-쌍이-아니라-역할군이다)).

RDS 가 알려 주는 `MISSING_SOURCE`·`MISSING_TARGET` 은 **비대칭이 있다는 사실**이지 우리가 처리할 예외가 아니다 — 게시는 green 의 역할군에서 나오므로 blue 쪽에 짝이 없어도 계획이 성립한다.

## fast mode는 셋을 가속한다

|     | 준비모드 | `Confirm`·`Suspect` | 창         |
| --------- | ---- | ------------------- | --------- |
| control 틱 | 1s   | **100ms**           | **100ms** |
| monitor   | 1s   | **100ms**           | **100ms** |
| 메타데이터 함수  | 1s   | **100ms**           | **100ms** |
| discovery | 3s   | 3s                  | 3s (그대로)  |

**`Confirm`과** **`Suspect`가 창과 같은 속도인 것이 핵심이다.** 둘 다 \*"곧 온다"\*를 아는 상태이고, 그 앎의 값은 **다음 신호를 빨리 잡는 것**뿐이다. 게시는 하지 않는다.

**가속은 이 CR에만 걸린다.**

**B/G 창이 열려 있는 동안 failover 창은 억제한다.** 한 토폴로지 교란은 한 시나리오만 처리한다 — 계층과 근거는 [ADR 0015](decisions/0015-judgment-has-a-priority.md).

***

## 참고 — AWS 쪽 상수

우리가 정하지 않는 값들이다. 판단 근거로 쓰지 말고 맞춰야 할 상대로만 본다.

|               |                                                                |
| ------------------- | -------------------------------------------------------------------- |
| RDS switchover 타임아웃 | 30s~3600s, **기본 300s.** 우리 `switchTimeout` 2m 보다 길 수 있다              |
| 전환 중 blue 쿼리        | `AdminShutdown: terminating connection due to administrator command` |
| green writer 쓰기 잠금  | `default_transaction_read_only=on`. 승격 완료까지 유지                       |
| Aurora DNS zone TTL | 5s. cluster endpoint 가 green 주소를 내는 시점의 하한                           |
| 전환 후 이름             | blue 는 `-old{n}` 으로 개명되고 읽기 전용 고정. deployment 를 지워도 유지               |

두 번째가 \*"전환 중 blue writer 프로브가 가끔 에러난다"\*의 정체이고, 세 번째가 *"green writer 쓰기 개방"* 신호의 실제 메커니즘이다.

출처: [Switching a blue/green deployment](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/blue-green-deployments-switching.html).

## 미확정

이웃 리뷰에서 나온 것들이다. **강제된 정정 셋(한방의** **`Settle`** **진입 ·** **`Started`의 의미 ·** **`PAUSE`** **회수 불변식)은 이미 위에 반영했다.** 여기 남은 것은 답이 갈리는 것들이다.

### 구현 전에 닫아야 하는 것

*(없음)*

### 설계 확정 전에 정할 것

**무엇을 보여 줄지는 정해졌다** — 아래가 어디로 나가는지 전부 자리가 있다 ([crd.md](crd.md)).

```text
phase · step                    status.transition
무엇이 방아쇠였나                 phase 이름이 답한다 — Confirm 이면 메타데이터, Suspect 이면 원본 잠김
writer · reader 메소드            Receipt.Mode
한방/두방                        BlueGreenCursor.OneShot
IP 인가 이름인가                  BlueGreenCursor.TargetWriter 의 좌표
강제 Resume · Settle · FAILED    Cursor.Exit
agent 자가 해제                  report.SelfResumed + Ready 의 Reason
TLS 강등과 복원                  Receipt.ServerTLSMode
메타데이터 오류                   report.metadata.bluegreen.metadataFunction
```

|                    | 무엇이 갈리나                                                                                     |
| ------------------ | ------------------------------------------------------------------------------------------- |
| **B/G 고유 `Reason`** | 위 사실들을 condition 의 `Reason` 으로 얼마나 올릴 것인가. 지금 올린 것은 `SelfResumed` 하나다 — 나머지는 `report` 에만 있어 알림을 걸 수 없다. **B-16 이 가져간다** |

***

## acceptance

| 이름                                                     | 잠그는 것                   |
| ------------------------------------------------------ | ----------------------- |
| `TestBlueGreen_PrepareOpensNoCursor`                   | `Prepare`는 모드다          |
| `TestBlueGreen_TLSOnlyChangeBumpsGeneration` | host 가 같아도 강등이 새 generation 을 만든다 |
| `TestBlueGreen_RestoresTLSOnCompletion` | 정상 완료에 사용자 값이 돌아온다 |
| `TestBlueGreen_RestoresTLSOnFailedOrCancel` | FAILED · 취소에도 돌아온다 |
| `TestBlueGreen_SuspectPublishesNothing`                | 의심 구간은 게시하지 않는다         |
| `TestBlueGreen_SuspectSurvivesRestart`                 | 커서를 갖는 이유 — 가속과 근거가 남는다 |
| `TestBlueGreen_SuspectCancelsOnReadWriteReturn`        | 오판이면 되돌아간다              |
| `TestBlueGreen_SuspectCancelsOnExpiry`                 | 만료는 강행이 아니라 취소다         |
| `TestBlueGreen_SuspectIsSkippedWhenMetadataWorks`      | 옵셔널 phase 다             |
| `TestBlueGreen_FirstJumpTargetIsFixed`                 | 1차 점프 대상만 커서에 고정된다      |
| `TestBlueGreen_SecondJumpRechoosesFromMap`             | 2차는 그때의 healthy 에서 다시 고른다 |
| `TestBlueGreen_UsesIPNotName`                          | 좌표는 IP가 기본              |
| `TestBlueGreen_FallsBackToNameWhenIPUnreachable`       | IP 폴백                   |
| `TestBlueGreen_TwoShotDefersResumeUntilGreenWritable` | 두방은 green 개방 또는 timeout까지 `RESUME` 게시를 미룬다 |
| `TestBlueGreen_PauseFailureDoesNotBlockSwitch`        | `PAUSE` 실패는 표시만 남기고 `Switch` 수렴을 막지 않는다 |
| `TestBlueGreen_OneShotSkipsPause`                      | 한방은 `PAUSE`를 걸지 않는다     |
| `TestBlueGreen_OneShotIgnoresSuspendOption`            | 이미 끝난 전환에 멈출 쓰기가 없다     |
| `TestBlueGreen_OneShotDecidedAtSwitchEntry`            | 한방 판정은 진입 시점의 관측이다      |
| `TestBlueGreen_ReaderResumesWithoutWaiting`            | 역할별 개별 진행, 배리어 없음       |
| `TestBlueGreen_ResumeAlwaysRunsOnExpiry`               | 걸어 놓은 것은 반드시 푼다         |
| `TestBlueGreen_WindowNeverExtends`                     | 어떤 근거로도 연장하지 않는다        |
| `TestBlueGreen_ExpiryForcesSettleWithoutHealth`        | 만료는 검증 없이 이름으로 돌아간다     |
| `TestBlueGreen_ExpiryResumesBeforeSettle`              | 멈춘 채 닫지 않는다             |
| `TestBlueGreen_ResumeEntersOnGreenWritable`            | `POST` 없이도 `Resume`에 든다 |
| `TestBlueGreen_ConfirmAcceleratesWithoutPublishing`    | `INITIATED`는 올리기만 한다    |
| `TestBlueGreen_ConfirmAndSuspectAreExclusive`          | 함수가 되면 의심 경로가 없다        |
| `TestBlueGreen_ConfirmCancelsOnFailed`                 | 게시가 없으니 커서만 버린다         |
| `TestBlueGreen_OneShotReachesSettleWithoutResume`      | 한방의 `Settle` 진입         |
| `TestBlueGreen_SettleStartedCrashBeforePublishReplays` | `Started`는 의도 체크포인트다    |
| `TestBlueGreen_TimeoutSkipsAckButNotDesiredWrite`      | 만료가 게시를 건너뛰지 않는다        |
| `TestBlueGreen_FailedAfterPartialPauseResumesFirst`    | `PAUSE` 회수 불변식          |
| `TestBlueGreen_SourceMonitorStaysOnBlueIP`             | 이름을 따라 green에 붙지 않는다    |
| `TestBlueGreen_RepointIsIndependentOfSourceReach`      | 두 사실이 분리돼 있다            |
| `TestBlueGreen_RepointUsesFreshResolve`                | 캐시된 resolve를 증거로 쓰지 않는다 |
| `TestBlueGreen_SwitchEntersViaSuspectPath`             | 함수 없이도 창이 열린다           |
| `TestBlueGreen_SettleReloadsWithoutPause`              | 이름 갈아타기에 `PAUSE`가 없다    |
| `TestBlueGreen_FailedSwitchConvergesBackToBlue`        | 전용 롤백 없이 되돌아온다          |
| `TestBlueGreen_RenamedMemberDropsOldSubscription`      | 옛 이름이 신원 불일치로 꺼진다        |
| `TestBlueGreen_SuppressesFailoverWindow`               | 한 교란에 한 시나리오            |
| `TestBlueGreen_AccelerationIsPerCR`                    | 다른 CR은 그대로              |
| `TestBlueGreen_OneStepPerTick`                         | 한 틱에 한 단계               |
