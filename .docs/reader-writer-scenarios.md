# Reader와 Writer 시나리오
장르: 명세 · 수명: 시나리오 요구가 바뀔 때

이 문서는 Aurora의 일반적인 구성 변화와 장애 조치를 `Manager`가 어떻게 처리하는지 설명한다.

이 문서의 전제는 CR 하나가 고정된 writer PgBouncer와 고정된 reader PgBouncer를 한 벌씩 가진다는 것이다. Writer와 reader의 Kubernetes Service·Deployment는 topology가 바뀌어도 그대로다. 이 문서가 바꾸는 것은 각 PgBouncer의 backend 주소 목록과 그 주소를 바꾸는 적용 방법이다.

```text
쓰기 client -> writer Service -> 고정 writer Deployment -> writer Desired -> Aurora writer
읽기 client -> reader Service -> 고정 reader Deployment -> reader Desired -> Aurora reader 목록
```

먼저 두 시나리오의 차이를 분명히 한다.

```text
reader 시나리오
    지금 건강한 reader 목록을 계산해 한 번 게시한다
    중간에 기다리거나 여러 단계로 외부 상태를 바꾸지 않는다
    topology 커서가 없다

writer 시나리오
    writer가 바뀌고 이전 writer가 돌아오거나 사라지는 시간을 다룬다
    reader 목록이 잠시 줄어들지 않도록 여러 틱에 걸쳐 진행한다
    topology 커서가 있다
```

한 틱에 topology 판단은 하나만 실행한다. Blue/Green 전환이 진행 중이면 이 문서의 writer·reader 판단을 억제하고, Blue/Green이 없고 writer 전환이 진행 중이면 reader 시나리오를 억제한다.

## 공통 배경: 어떤 목록을 만드는가

`SQL discovery`는 `aurora_replica_status()`로 현재 cluster의 writer와 reader 구성원을 찾는다. `monitor`는 각 인스턴스에 직접 연결해 건강 상태를 확인한다.

```text
SQL discovery       누가 writer이고 어떤 인스턴스가 구성원인가
monitor probe       그 인스턴스의 주소가 지금 연결되는가
```

`monitor`는 SQL discovery가 정한 writer를 대신 선택하지 않는다. SQL discovery가 writer라고 한 인스턴스가 직접 확인에서 읽기 전용이라고 답하면 그 writer 게시를 막는 거부 근거로만 쓴다.

Reader 목록은 `monitor`가 확인한 좌표별 상태를 `control`이 인스턴스별로 합친 결과에서 만든다. 관측 cache에는 좌표 하나의 상태만 있으므로, 같은 인스턴스의 이름 좌표와 IP 좌표 중 어느 하나라도 연결되는지는 `control`이 한 번 계산한다.

## Reader 목록 시나리오

### 이 시나리오가 담당하는 것

Reader 시나리오는 다음 reader backend 목록 하나를 만든다.

- 현재 건강한 reader 인스턴스
- `writerIsAlsoReader`가 켜졌을 때 건강한 writer
- reader가 하나도 없을 때의 writer 대체 주소

Deployment·Service·PDB를 만들거나 바꾸는 것은 이 시나리오의 책임이 아니다. 그것은 CR의 workload 설정을 반영하는 `Decision.Workload`가 담당한다.

### Reader에는 topology 커서가 없다

Reader 추가·삭제는 현재 사실로 목록을 다시 만들고 ConfigMap 한 번을 게시하면 끝난다. 게시한 뒤 반드시 다른 게시를 해야 하는 중간 상태가 없으므로, 여러 틱을 이어 주는 커서를 만들지 않는다.

```text
현재 사실 읽기
    -> reader 목록 계산
    -> reader Desired 한 번 게시
    -> 다음 틱에 현재 상태 확인
```

Reader 목록 계산은 매 틱 다시 할 수 있다. Writer나 Blue/Green 커서가 활성화되면 Reader 시나리오 자체가 실행되지 않는다.

### 후보는 SQL 목록이 아니라 관측 계획의 대상이다

SQL discovery 목록에 나타났다고 바로 reader backend가 되지 않는다.

```text
새 인스턴스 발견
    -> monitor 대상에 등록
    -> health 조건을 통과
    -> reader backend 후보
```

반대로 SQL discovery에서 잠시 사라졌다고 바로 monitor 대상에서 지우지 않는다.

```text
SQL 목록에서 사라짐
    -> missing 조건을 세는 동안 monitor 유지
    -> monitor가 실패하면 health 조건으로 backend에서 제외
    -> missing 조건까지 모두 넘으면 monitor 중지와 cache 항목 삭제
```

이렇게 두 게이트를 나누는 이유는 Aurora 장애 조치 때 이전 writer가 잠시 목록에서 사라졌다가 reader로 돌아오기 때문이다. 관측을 끊지 않고 계속 확인해야 돌아온 직후부터 건강 조건을 셀 수 있다.

### Reader 목록 계산

```text
reader가 있음, writerIsAlsoReader=false
    -> reader만

reader가 있음, writerIsAlsoReader=true
    -> reader와 writer

reader가 없음
    -> writer 하나
```

결과는 인스턴스 이름을 기준으로 정렬한다. map이나 SQL 행이 반환한 순서에 의존하지 않는다.

`writerIsAlsoReader`는 writer를 실제 reader와 함께 넣을지 정하는 값이다. reader 풀이 비어도 writer를 가리킬지 말지를 정하는 값이 아니다.

### Reader 풀이 비지 않는 이유

어떤 topology와 옵션 조합에서도 reader `Desired`의 주소 목록을 빈 목록으로 만들지 않는다.

```text
reader가 모두 사라짐
    -> writer 주소를 reader 자리에 넣음
```

마지막 host가 건강하지 않더라도 그 host를 제거하지 않는다. 빈 목록은 모든 읽기 연결을 실패시키며, host가 회복했을 때 자동으로 돌아올 경로도 없앤다.

이 규칙은 `writerIsAlsoReader=false`일 때도 적용된다. 옵션은 “정상 reader가 있을 때 writer를 추가할지”만 정한다.

### Reader가 추가되는 경우

새 reader가 SQL discovery에 나타난다.

```text
1. discovery가 새 인스턴스 이름을 반환한다
2. control이 그 인스턴스를 monitor 대상에 넣는다
3. monitor가 health 조건을 세기 시작한다
4. 조건을 통과하면 reader 목록에 넣는다
5. reader Desired를 게시한다
```

새 인스턴스가 발견된 것과 건강한 것으로 확인된 것은 다르다. health 조건을 기다리는 동안 기존 reader 목록은 유지한다.

새 reader의 가용 영역처럼 SQL discovery만으로 알 수 없는 값이 필요한 경우에는 RDS 중앙 worker에 `Refresh(cr, After)`를 요청한다. 이 문제는 topology 전환을 여러 단계로 기다리는 일이 아니므로 별도 커서를 만들지 않는다. 나머지 reader 목록은 멈추지 않는다.

### Reader가 사라지는 경우

기존 reader가 SQL discovery 목록에서 사라진다.

```text
1. discovery 성공 회차에서 부재 횟수와 최초 부재 시각을 누적한다
2. missingThreshold와 missingAfter를 모두 넘기 전까지 monitor를 유지한다
3. monitor가 계속 healthy면 backend 목록에서 바로 빼지 않는다
4. health가 unhealthy 조건을 통과하면 backend에서는 뺄 수 있다
5. missing 조건을 모두 넘기면 monitor와 cache 항목을 지운다
```

SQL discovery 회차 자체가 실패한 경우에는 부재를 세지 않는다. 조회 실패를 인스턴스 삭제로 읽으면 살아 있는 reader를 제거하게 된다.

### Reader health 게이트

한 번의 실패로 reader를 빼지 않는다.

```text
unhealthy
    연속 실패 횟수 >= unhealthyThreshold
    AND 실패 지속 시간 >= unhealthyAfter

recovered
    현재 unhealthy
    AND 연속 성공 횟수 >= healthyThreshold
    AND 성공 지속 시간 >= healthyAfter
```

성공과 실패가 번갈아 나오면 어느 조건도 넘지 않아 현재 목록을 유지한다. 복구 조건은 이미 unhealthy인 인스턴스를 다시 넣을 때만 사용한다.

마지막 reader host는 unhealthy여도 남긴다. 이것이 reader 목록을 항상 비우지 않는 규칙과 health 게이트가 만나는 지점이다.

### Reader 목록의 순서와 게시

현재 건강한 후보를 인스턴스 이름의 결정적인 순서로 만든다.

Writer 전환 창 안에서 Reader 목록을 다시 계산할 때는 현재 ConfigMap에 게시된 순서를 먼저 보존하고 새 후보만 뒤에 붙인다.

```text
현재 게시       [r2, r1]
현재 건강 후보  [r1, r3]
결과            [r2, r1, r3]
```

기존 reader를 창 중에 제거하지 않는 것이 writer 시나리오의 책임이다. Reader 시나리오의 `readerList`는 현재 건강 후보만 만든다. 두 책임을 합치지 않는다.

### Reader 시나리오의 재시작과 반복

Reader 시나리오는 CR 상태의 topology 커서를 읽거나 만들지 않는다. Manager가 재시작하면 cache가 비어 있을 수 있으므로 health와 discovery 근거가 다시 쌓일 때까지 현재 `Desired`를 유지한다.

같은 사실과 같은 현재 `Desired`로 다시 계산하면 두 번째 게시는 외부 변경을 만들지 않는다.

## Writer 장애 조치 시나리오

### 왜 reader 목록까지 함께 다루는가

Writer가 바뀌면 Aurora가 이전 writer를 잠시 cluster 목록에서 뺀다. 두 인스턴스 cluster라면 그 짧은 동안 실제 reader가 0개처럼 보인다.

```text
장애 조치 전
    writer = old-writer
    reader = [reader-1]

새 writer 승격
    writer = reader-1
    reader = []

이전 writer 복귀
    writer = reader-1
    reader = [old-writer]
```

이 변화만 매 틱 그대로 게시하면 새 writer를 writer로 바꾸는 순간 reader 목록도 줄어든다. 곧 돌아올 이전 writer를 기다리지 않고 reader를 줄이면 남은 reader 하나에 부하가 몰린다.

Writer 시나리오의 창은 “reader 목록을 당장 줄이지 않는다”는 뜻이다.

```text
창 안
    writer는 새 writer로 게시할 수 있음
    reader 목록은 현재 게시 목록을 유지

창 종료
    이전 writer가 돌아오면 새 목록으로 교체
    돌아오지 않으면 이전 writer 없이 새 목록으로 교체
```

필요한 fallback은 창 안에도 게시한다. 두 인스턴스 cluster에서 reader가 없으면 writer를 reader 목록에 넣어 빈 pool을 막는다.

### 장애 조치가 실제로 보이는 시간

관측된 대표 흐름은 다음과 같다.

```text
t0       장애 조치 시작
t0+6.2s  새 writer가 writer로 보이기 시작
t0+6.4s  이전 writer가 discovery 목록에서 사라짐
t0+15.3s writer endpoint DNS가 새 writer로 전환
t0+16.8s 이전 writer가 reader로 돌아옴
t0+41.6s reader endpoint DNS가 이전 writer를 반환
```

이 오퍼레이터는 endpoint DNS가 따라올 때까지 기다리지 않고 SQL discovery가 새 writer를 보이면 반응한다. 이전 writer의 8.8초에서 13.7초 부재는 기본 missing 유예 30초 안이다.

### 진입 조건

`SQL discovery`가 확정한 현재 writer가 이전에 게시된 writer와 달라졌을 때 창을 연다. writer 권위는 SQL discovery에 있고, monitor의 역할 결과만으로 창을 열지 않는다.

근거가 부족하면 창을 열지 않는다. 이전 게시를 유지하고 다음 틱에서 다시 확인한다.

### Writer 창의 단계

```text
Switch/Started
    새 writer를 writer ConfigMap에 게시하기 직전
    새 writer·이전 writer·게시 세대를 커서에 기록

Switch/Done
    writer ConfigMap 세대의 Agent Ack 수렴 확인

Settle/Started
    reader 목록을 새 사실로 다시 만들기 직전
    reader 게시 세대와 목록을 커서에 기록

Settle/Done
    reader ConfigMap 세대의 Ack 수렴 확인
    writer·reader가 안정된 뒤 전환 종료
```

`Started`는 외부 게시 직전의 커밋이고, `Done`은 그 게시가 역할 Pod에 적용됐음을 확인한 커밋이다. 한 틱에 phase와 step을 두 단계씩 건너뛰지 않는다.

`OpenedAt`은 전환 창이 처음 열린 시각을 기록하지만, 일반 장애 조치의 `writerChangeTimeout`은 그 시각부터 재지 않는다. `writerChangeTimeout` 30초는 `Switch/Done`에 들어온 시각인 cursor의 `Since`부터 잰다. writer 게시와 Agent Ack에 걸린 시간은 이전 writer를 기다리는 시간에 포함하지 않는다.

### Writer 게시 방법

Failover는 Aurora가 이미 이전 writer 연결을 끊는 사건이다. 그래서 `PAUSE`를 사용하지 않는다.

```text
 dropOldWriterConnections=false  -> reload
 dropOldWriterConnections=true   -> reloadKill
```

`reloadKill`은 설정을 다시 읽은 뒤 `close_needed`인 이전 server 연결의 client를 찾아 `KILL_CLIENT`한다. `PAUSE`를 사용하면 이미 끊겼거나 새 writer로 재연결한 client까지 다시 멈출 수 있다.

Writer 장애 조치의 `Switch`는 writer ConfigMap만 바꾼다. reader ConfigMap은 창 중에 줄이지 않는다. 다만 reader가 하나도 없어 writer fallback이 필요하면 writer 목록과 함께 게시한다.

### 창의 빠른 주기

창 안에서는 이 CR의 control 틱과 monitor를 100밀리초로 올린다. `SQL discovery`는 3초를 유지한다.

```text
                    평상시   창 안
control 틱           1s       100ms
monitor              10s      100ms
SQL discovery        3s       3s
```

Control 틱을 빠르게 하는 이유는 단계 하나를 한 틱에 하나씩 커밋하기 때문이다. Monitor를 빠르게 하는 이유는 새 writer와 돌아온 이전 writer의 health 조건을 짧은 시간에 확인하기 위해서다. SQL discovery를 빠르게 해도 Aurora가 새 topology를 더 일찍 보여 주지는 않는다.

가속은 이 CR에만 적용한다. 다른 CR의 관측과 틱을 100밀리초로 올리지 않는다.

### 이전 writer가 잠시 사라진 동안

이전 writer가 discovery 목록에서 사라져도 missing 유예가 끝나기 전까지 해당 monitor 대상을 유지한다.

```text
목록에서 사라짐
    -> 이전 writer를 target map에서 즉시 지우지 않음
    -> monitor 계속 실행
    -> 돌아오면 health 조건 확인
```

돌아온 이전 writer가 health 조건을 통과하면 `Settle`에서 reader 목록에 다시 넣는다. 이미 monitor가 돌고 있어 새로 health 횟수를 처음부터 세지 않는다.

### 이전 writer가 실제로 삭제된 경우

이전 writer가 재시작 중인지 삭제된 것인지는 SQL discovery와 monitor만으로 구별하기 어렵다. 이전 writer가 목록에서 사라진 것을 본 틱에 RDS 중앙 worker에 `Refresh`를 요청한다.

```text
Refresh(cr, After = 이전 writer가 사라진 것을 관측한 시각)
```

RDS 결과가 요청 뒤에 시작한 회차에서 다음을 보여 주면 삭제로 인정할 수 있다.

- 해당 instance가 `DELETING` 상태임
- 해당 instance가 완성된 inventory에서 사라짐

요청보다 먼저 시작한 회차가 요청 뒤에 끝났다는 이유만으로 새 근거로 인정하지 않는다. `LastSuccess.StartedAt > After`를 확인한다.

삭제가 확인되면 이전 writer가 돌아오기를 더 기다리지 않고 `Settle`로 간다. 결과는 이전 writer를 reader 목록에 넣지 않는 만료 경로와 같다.

RDS가 답하지 않거나 너무 일찍 `AVAILABLE`을 반환하면 창을 계속 유지한다. RDS는 창을 닫는 유일한 근거가 아니라 `Switch/Done`의 `Since`부터 재는 30초를 앞당기는 보조 경로다. 확인하지 못하면 내부 `writerChangeTimeout` 30초가 그 시각부터 창을 닫는다.

### `Settle`에서 목록을 다시 만든다

`Settle`은 이전 reader 목록에 주소 하나를 덧붙이거나 하나를 빼는 델타 계산이 아니다. 그 시점의 `readerList`를 다시 만든다.

```text
이전 writer가 돌아옴
    -> 새 writer를 reader 후보에서 제외
    -> 돌아온 이전 writer와 창 중 새로 건강해진 reader를 포함

이전 writer가 삭제되거나 창 만료
    -> 새 writer를 reader 후보에서 제외
    -> 이전 writer는 넣지 않음
    -> reader가 없으면 writer fallback
```

창 중에 새 reader가 생겼을 수 있으므로 전체 목록을 다시 만들어야 한다. 기존 목록과의 차이만 계산하면 창 중에 생긴 reader를 놓친다.

### Writer 창의 종료

`Settle/Done`은 reader 게시 세대의 Ack가 수렴했을 때 끝난다. 이전 writer가 돌아오지 않아도 `Switch/Done`의 `Since`부터 센 `writerChangeTimeout` 30초가 만료되면 정상 상태로 돌아간다. 만료는 장애 오류가 아니라 이전 writer를 기다리지 않기로 한 안전한 종료다.

전환이 끝나면 control 틱과 monitor 주기를 평상시로 되돌린다.

### Writer 시나리오가 억제되는 경우

- Blue/Green 커서가 활성화됨
- `SQL discovery` writer가 유일하지 않음
- 필요한 관측이 부족함
- writer 후보가 monitor에서 읽기 전용이라고 확인됨
- 현재 CR이 삭제 중이거나 소유 대상이 아님

근거가 부족해진 경우 커서를 뒤로 돌리거나 종료 기록을 새로 찍지 않는다. 같은 단계에 머물며 다음 틱을 기다린다.

### Writer 창에서 다시 writer가 바뀌는 경우

창이 열린 동안 최신 SQL discovery가 또 다른 writer를 확정하면 기존 전환을 그대로 이어서 새 writer를 덮어 게시하지 않는다. 기존 전환을 끝내고 새 writer change를 새 전환으로 연다.

서로 다른 `Transition`의 phase 순서를 비교하지 않는다. `BlueGreen/Settle/Done` 다음에 `WriterChange/Switch/Started`가 오는 것은 후퇴가 아니라 별도 전환이 시작된 것이다.

### Writer 재시작

Manager가 창 중간에 재시작하면 다음 값은 CR에 남아 있다.

```text
transition
    Transition=WriterChange
    Phase와 Step
    Since와 OpenedAt
    writer·reader Receipt
```

새 Manager는 현재 ConfigMap과 Pod Ack를 직접 읽는다. 메모리에 있던 준비된 명령이나 타이머를 재생하지 않는다.

`Switch/Started`의 Receipt가 이미 있으면 같은 writer payload와 세대를 다시 적용할 수 있다. `Settle/Started`의 reader Receipt가 있으면 같은 reader payload를 다시 적용한다. 실제 ConfigMap이 이미 같은 내용이면 적용기는 쓰기를 생략한다.

`Receipt`가 없으면 최신 관측에서 게시할 payload를 다시 고르지 않는다. `Started` 커밋에는 재생에 필요한 host·port·mode·generation이 함께 있어야 한다.

### Writer 시나리오의 규칙

- writer 권위는 `SQL discovery`에 있다.
- failover는 `PAUSE`를 사용하지 않는다.
- writer 변경은 Pod 롤아웃이 아니라 writer ConfigMap 게시다.
- 창 중 reader 목록은 줄이지 않는다.
- reader 목록이 비면 writer fallback을 사용한다.
- 이전 writer가 사라졌다고 즉시 monitor를 끄지 않는다.
- 이전 writer 삭제 확인은 RDS `Refresh`로 앞당길 수 있지만 RDS를 기다려 창을 무한히 유지하지 않는다.
- `Settle`은 현재 전체 reader 목록을 다시 만든다.
- 한 틱에 하나의 phase·step만 전진한다.
- 게시한 내용을 마무리하지 않은 채 커서를 끝내지 않는다.
- 성공한 게시를 되돌리지 않는다.
- 근거가 부족하면 현재 게시와 커서를 유지한다.
- 같은 현재 상태를 다시 처리하면 외부 변경을 만들지 않는다.

## 두 시나리오가 공유하는 판정 규칙

### health와 missing은 서로 다른 층이다

```text
health
    이 인스턴스를 backend 주소 목록에 둘 것인가

missing
    이 인스턴스를 monitor 대상에 계속 둘 것인가
```

Failover 중 이전 writer처럼 목록에서 잠시 사라진 인스턴스를 계속 확인해야 하므로 두 층을 합치지 않는다.

### 관측 실패는 부재가 아니다

`SQL discovery`나 RDS 조회에 실패한 것을 empty 결과로 바꾸지 않는다. 실패는 “이번에 답을 얻지 못함”이라는 관측 사실이고, empty는 “답을 얻었으며 실제로 없음”이라는 다른 사실이다.

### 게시 주소는 게시하는 틱에서 고른다

전환 중 미리 고정한 건강 후보를 오래 들고 있지 않는다. 실제 주소를 바꾸는 틱의 정제된 사실에서 주소를 선택한다. 다만 Blue/Green 1차 점프처럼 재시작 뒤 같은 게시를 재생해야 하는 값은 `Receipt`에 남긴다.

### 확인해야 할 동작

```text
reader 목록은 항상 비지 않는다
reader 목록 순서는 결정적이다
reader missing 유예 중 monitor는 계속 돈다
reader health 조건 전에는 목록을 흔들지 않는다
writer 창은 reader 목록을 줄이지 않는다
writer 창은 monitor를 빠르게 하고 discovery는 그대로 둔다
writer는 dropOldWriterConnections에 따라 reload 또는 reloadKill을 쓴다
writer는 PAUSE 경로를 쓰지 않는다
이전 writer가 돌아오면 Settle에서 목록을 다시 만든다
이전 writer가 삭제되면 RDS Refresh로 창을 앞당길 수 있다
RDS가 없으면 `Switch/Done`의 `Since`부터 센 내부 `writerChangeTimeout` 30초가 창을 닫는다
창 중 새로운 writer가 나오면 새 전환으로 교체한다
재시작 뒤 Receipt와 실제 ConfigMap으로 같은 게시를 재생한다
같은 상태의 두 번째 틱은 외부 변경을 만들지 않는다
```

## 이 문서의 범위 밖

가용 영역별 reader Deployment, filter별 여러 reader pool, instance별 Kubernetes 자원 분리는 현재 고정된 두 data plane 전제를 바꾼다. 그런 기능을 추가할 때는 이 문서의 reader 목록 계산에 옵션 하나를 더하는 방식으로 처리하지 않고, 새로운 자원 수명과 routing 규칙을 별도로 결정한다.