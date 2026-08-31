# live 하네스

**이 문서가 답하는 질문**: 실제 Aurora와 실제 k8s로 무엇을 확인하고, 어떻게 돌리는가.

장르: 작업 · 수명: 하네스가 바뀌면

---

## 두 층이고 도착 시점이 다르다

검증은 네 층이고 여기 있는 것이 뒤의 둘이다.

| 층 | 하네스 | 주기 | 언제부터 |
|---|---|---|---|
| 판단 로직 | 표 테스트 + 재생 fixture | 매 커밋 | 지금 |
| agent ↔ PgBouncer 절차 | docker postgres + 실제 pgbouncer | 매 커밋 | agent 배치 |
| **관측이 Aurora를 제대로 읽는가** | **`observe/`** | 배치마다 | **B-06·B-07** |
| **전체 배선** | **`e2e/`** | 마일스톤마다 | **B-05 뒤** |

**`observe/`는 k8s가 없어도 돈다.** operator 프로세스도, CR도, agent도, ConfigMap도 필요 없다. Go 바이너리와 자격증명과 네트워크면 끝이고, `kind` 절은 쳐다보지 않는다.

**`e2e/`는 그것들이 다 있어야 처음 돈다.** `Snapshot`·`Decision`(B-03), 틱 펌프(B-04), contract(B-05), apply, agent. 그래서 한참 뒤다.

설정은 **하나를 공유한다.** `aws`·`host`·`aurora`를 둘 다 쓰므로 파일을 나누면 같은 ARN을 두 번 적게 된다.

---

## `observe/` — 실측

**산출물은 pass/fail이 아니라 숫자다.**

설계 문서에 실측되지 않은 값이 남아 있다. discovery 3s 주기가 충분한지, 프로브 왕복이 100ms 창에 들어오는지, RDS API가 얼마나 걸리는지 ([관측 설계 문서](../../.docs/observation-control-execution.md)에 `모름`으로 있다).

`failover`가 여기서 특히 값이 크다. **게시가 없어도 관측만으로 설계의 핵심 숫자가 검증된다** — writer 강등 재시작 8.8\~13.7s, 새 topology +6.2s, green writer 개방 +11.2s. 전부 관측 층에서 나온 숫자다.

그래서 이 층의 종료 게이트는 **실측값을 [관측 설계 문서](../../.docs/observation-control-execution.md)에 적는 것**이다. 코드만 돌고 숫자가 안 남으면 이 층을 만든 이유가 없어진다.

## `e2e/` — 배선

앞의 셋이 **원리적으로** 못 잡는 것만 잡는다.

- **배선** — 워커가 안 켜진다. 계획이 코디네이터에 안 간다. 단위 테스트는 배선을 mock으로 지운다
- **시간과 경합** — informer 캐시 지연, 늦게 온 ack, leader 전환. fake는 동기라 이게 없다
- **k8s의 실제 거부** — `resourceVersion` 충돌, 스키마 pruning, validation

세 번째가 특히 그렇다. **fake client는 pruning을 하지 않는다.** 스키마 밖 필드를 쓰는 코드가 모든 테스트를 통과하고 실제 API 서버에서만 조용히 사라진다.

---

## fake를 손으로 쓰지 않는다

이전 빌드는 수천 줄짜리 `acceptance_test.go`가 통과하는데도 배포하면 오작동이 났다. 원인은 줄 수가 아니었다.

**fake를 내가 썼기 때문이다.** fake에 "Aurora가 이렇게 응답할 것이다"를 적고, 그 다음 판단 코드가 그 모델과 일치하는지 봤다. 통과한다 — 같은 사람이 양쪽을 썼으니까. 프로덕션은 코드와 싸우는 게 아니라 **모델과 싸운다.**

그래서 두 층 모두 **raw 응답을 파일로 남긴다.** 그 파일이 위 표 첫 줄의 재생 fixture가 되고, 그러면 fixture가 가정이 아니라 실제로 온 것의 사본이 된다.

```text
나쁜 것   "PAUSE 를 받으면 이렇게 응답한다" 를 구현한다      -> 또 가정이다
좋은 것   "그때 실제로 이 행들이 이 순서로 왔다" 를 재생한다  -> 사실이다
```

**테스트 로직은 얇고 fixture가 두꺼워야 한다.** 수천 줄짜리 테스트 로직은 그 자체가 냄새고, 수천 줄짜리 기록 파일은 괜찮다.

---

## 왜 VPC 안의 EC2인가

랩탑에서는 private subnet의 Aurora에 닿지 못한다. `observe/`도 마찬가지다 — 그것도 Aurora에 직접 붙는다.

| | |
|---|---|
| Aurora를 publicly accessible로 열고 SG에 내 IP | 닿지만 공개 노출이고, 회사 DB 접근 통제와 부딪힐 소지가 있다 |
| **같은 VPC의 EC2 한 대** | 전부 VPC 안. `observe/`는 여기서 바로 돌고 `e2e/`는 여기에 kind를 올린다 |
| EKS | 더 진짜지만 비싸고 세팅이 크다 |

접속은 SSM으로 한다. SSH 키를 만들지 않는다.

## Aurora 클러스터는 하네스가 만들지 않는다

클러스터 생성이 10분 단위라 매 실행마다 만들면 반복이 불가능해진다. 미리 만들어 두고 설정이 가리킨다.

최소 2멤버여야 한다. failover로 역할이 바뀌는 것을 봐야 하기 때문이다. 1멤버 클러스터는 reader 풀이 writer를 가리키는 경로([overview.md](../../.docs/overview.md))만 확인한다.

**멤버 목록은 설정에 받지 않는다.** RDS API의 `DBClusterMembers`가 권위이고, failover하면 적어 둔 값이 그 순간 낡는다.

---

## 설정

`config.example.yaml`을 `config.yaml`로 복사해서 채운다. `config.yaml`은 gitignore된다 — 이 저장소는 공개되고 VPC·subnet·SG ID가 들어가기 때문이다.

**비밀번호를 적을 자리가 없다.** 일부러 그렇게 만들었다. 자격증명은 Secrets Manager ARN으로만 가리킨다.

## 메타데이터 함수는 두 번 돌린다

`--bluegreen-metadata-func`에 없는 이름을 넣어 한 번 더 돌린다.

| | 무엇이 돌아가나 |
|---|---|
| 실제 이름 | Blue/Green 주 경로 |
| 없는 이름 | 의심 경로 — RDS immediate과 `Suspect` 커서 |

의심 경로는 함수를 못 쓸 때만 도는 보조 경로인데, 그래서 오히려 **실환경에서 한 번도 안 돌아 본 채로 남기 쉽다.** 일부러 틀린 이름으로 돌려야 한다.

`REVOKE`로는 안 된다. `pg_catalog`의 이 함수는 `PUBLIC`에 `EXECUTE`가 있어 특정 role에서 빼도 그 그랜트가 남는다.

---

## 아직 없는 것

지금은 `config.example.yaml`과 이 문서뿐이다.

| | 무엇 | 언제 |
|---|---|---|
| `bootstrap/` | EC2 준비 · Secrets → k8s Secret · kind · 이미지 load · teardown | B-06 부터 필요한 것만 |
| `observe/` | 실측 러너. `go test -tags live` | B-06·B-07 |
| `e2e/` | 시나리오 러너 | B-05 뒤 |
| `testdata/recorded/` | 기록 | **커밋 여부는 크기를 보고 정한다.** 마스킹이 먼저다 |

`timeouts` 절의 숫자는 지금 **설계 문서의 가정**이다. 실측하면 여기가 아니라 [관측 설계 문서](../../.docs/observation-control-execution.md)가 갱신돼야 한다.
