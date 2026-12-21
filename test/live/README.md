# live 하네스

**이 문서가 답하는 질문**: 실제 Aurora와 실제 k8s로 무엇을 확인하고, 어떻게 돌리는가.

장르: 작업 · 수명: 하네스가 바뀌면

---

## 빠른 시작

랩탑에서 바로 돈다. **EC2도 VPN 설정도 필요 없다** — 사내망이 이미 VPC로 라우팅되기
때문이다. 자세한 것은 [네트워크 전제](#네트워크-전제).

### 1단계 · 접속 정보

`psql` 표준 환경변수를 쓴다. 하네스 전용 규약을 따로 만들지 않았다.

```sh
export PGHOST=<cluster>.cluster-<endpointDomain>
export PGPORT=<port> PGUSER=<user> PGDATABASE=postgres PGSSLMODE=require
```

**비밀번호는 마지막에, 화면에 찍히지 않게 넣는다.** 셸 히스토리에도 남지 않는다.

```sh
read -rs PGPASSWORD && export PGPASSWORD
```

### 2단계 · 경로 확인

```sh
cd test/live && ./check.sh
```

1분 안에 답이 나온다. 이름 해석 → 도달 → PostgreSQL 확인 → 경로 MTU 순으로 보고,
**막힌 지점에서 무엇을 해야 하는지까지 찍는다.**

```text
① 이름 해석
  OK   10.x.x.x
       사설 주소다. 정상

② 도달
  OK   10.x.x.x:5432 열림
  OK   대조군 통과 (닫힌 포트는 닫혀 보인다)

③ PostgreSQL 확인
  OK   PostgreSQL (SSL 지원)

④ 경로 MTU
  OK   MSS 1338 (경로 MTU 1378)
       1500 보다 작다. 경로에 터널이 있다는 뜻이고 정상이다

결과
  통과 5 · 실패 0
```

**대조군이 같이 도는 것이 중요하다.** 닫힌 포트가 열렸다고 나오면 중간의 무엇인가가
가짜 응답을 주고 있다는 뜻이고, 그 뒤 결과는 전부 믿을 수 없다.

여기까지 통과하면 **경로 문제는 없다.** 이후 막히는 것은 자격증명이나 권한이다.

### 3단계 · 관측

```sh
./check.sh --query
```

로그인해서 관측 쿼리 네 개를 돌린다 — 서버 버전, 역할(`pg_is_in_recovery`),
토폴로지(`aurora_replica_status`), Blue/Green 메타데이터 함수 존재 여부.

**`observe/` 러너가 자동화할 내용과 같다.** 러너가 생기기 전까지 이것이 관측 층의
수동 대역이다.

### e2e까지 가려면

여기까지가 4층(관측)이고 k8s가 필요 없다. 5층은 `./setup.sh` 하나로 선다 —
[e2e setup](#e2e-setup).

---

## 네트워크 전제

### 도달 경로

랩탑의 라우팅 테이블에 Aurora 대역이 없다. 그런데 닿는다. 갈 곳이 지정되지 않은 주소는
전부 기본 경로(default route)로 나가고, 그 끝의 사내 게이트웨이가 VPC로 넘겨 주기
때문이다.

```text
pod ──▶ Docker Desktop(vpnkit) ──▶ 랩탑 en0 ──▶ 사내 게이트웨이 ──터널──▶ Aurora
        컨테이너의 TCP 를 가로채       기본 경로        경로 MTU 1378
        호스트에서 다시 connect()                      (터널이 있다는 증거)
```

**pod까지 닿는 것은 vpnkit 덕이다.** Docker Desktop은 컨테이너의 TCP 연결을 가로채
호스트에서 다시 `connect()`를 건다. 그래서 컨테이너 트래픽이 랩탑 자신의 트래픽으로
나가고, **랩탑이 닿는 곳은 pod도 닿는다.**

부수 효과로 **경로 MTU 문제가 사라진다.** 랩탑에서 본 경로 MTU는 1378이지만 pod가 보는
값은 1488이고 목적지와 무관하게 같다 — vpnkit이 TCP를 끊어 주므로 pod는 터널의 MTU에
노출되지 않는다.

### 전제 조건과 미확인 사항

| | |
|---|---|
| **조건** | 랩탑이 사내 네트워크에 있어야 한다 |
| **[모름]** | 재택·외부망에서도 되는지. 확인한 적 없다 |
| **[모름]** | 게이트웨이 너머가 Site-to-Site VPN인지 Direct Connect인지. MTU 1378이라 VPN 쪽으로 보이지만 traceroute가 1홉 뒤로 막힌다 |

**안 되는 날이 있을 수 있다.** 그때는 `./check.sh`가 먼저 실패하므로 바로 안다.

VPC 안에서 돌려야 하는 상황이 되면 같은 설정으로 EC2 한 대에 올린다. `minikube` 절만
그 장비를 가리키게 바꾸면 나머지는 그대로 돈다.

---

## 검증 층

### 다섯 층에서의 위치

| | 층 | 하네스 | 주기 | k8s | Aurora |
|---|---|---|---|---|---|
| 1 | 판단 로직 | 표 테스트 + 재생 fixture | 매 커밋 | — | — |
| 2 | agent ↔ PgBouncer 절차 | docker postgres + 실제 pgbouncer | 매 커밋 | — | — |
| 3 | `apply` · `runtime` | **envtest** — 진짜 API 서버, 노드 없음 | 매 커밋 | 일부 | — |
| 4 | **관측의 정확성** | **`observe/`** | 배치마다 | — | **실제** |
| 5 | **전체 배선** | **`e2e/`** | 마일스톤마다 | **실제** | **실제** |

**여기(`test/live/`)에 있는 것은 4·5다.** 1\~3은 저장소 안의 일반 테스트로 돈다.

### 3층 · envtest

이 디렉터리 밖에서 도는 층인데, **여기 적는 이유는 5층의 경계가 여기서 정해지기
때문이다.**

`envtest`는 실제 `kube-apiserver`와 `etcd`를 로컬 프로세스로 띄운다. `controller-runtime`에
들어 있어 의존성을 더 받을 것이 없다. **kubelet도 노드도 없다.**

```text
잡히는 것    스키마 pruning · validation · resourceVersion 충돌
             informer 캐시 전파 · CRD 적용 · leader election(진짜 Lease)
             = API 서버의 성질

안 잡히는 것 pod 가 뜨는 것 (kubelet 이 없어 Pending 에 머문다)
             agent ack · PgBouncer 의 실제 반응
```

**`internal/apply`와 `internal/runtime`이 이 층에 속한다.** 둘 다 k8s client를 쓰는데
(`executor.go`·`reconciler.go`·`actor.go`·`refresher.go`), fake client로만 검증하면
[기록 원칙](#기록-원칙)이 지적하는 함정에 그대로 걸린다 — **fake client는 pruning을 하지
않아서, 스키마 밖 필드를 쓰는 코드가 전부 통과하고 실제 API 서버에서만 조용히 사라진다.**

준비물은 apiserver·etcd 바이너리 하나뿐이다. `go.mod`의 tool 지시자가 `controller-gen`과
함께 `setup-envtest`를 고정하고, `make test`가 그 바이너리 경로를 `KUBEBUILDER_ASSETS`에
넣어 돌린다.

**이 층은 이미 있다.** `internal/apply`는 `executor_test.go`의 `TestMain`이,
`internal/runtime`은 `runtime_test.go`의 `TestMain`이 `deploy/`의 CRD를 올린 envtest API
서버를 띄우고, k8s에 쓰는 테스트가 그 client로 돈다. 저장소에서 `fake.NewClientBuilder()`를
쓰는 곳은 `cmd/manager/facts_test.go` 하나다.

### 4층 · observe

**k8s가 없어도 돈다.** operator 프로세스도, CR도, agent도, ConfigMap도 필요 없다.
Aurora와 자격증명과 네트워크면 끝이고, 설정의 `minikube` 절은 쳐다보지 않는다.

**산출물은 pass/fail이 아니라 숫자다.** 설계 문서에 실측되지 않은 값이 남아 있다 —
discovery 3s 주기가 충분한지, 프로브 왕복이 100ms 창에 들어오는지, RDS API가 얼마나
걸리는지([관측 설계 문서](../../.docs/observation-control-execution.md)에 `모름`으로 있다).

`failover`가 여기서 특히 값이 크다. **게시가 없어도 관측만으로 설계의 핵심 숫자가
검증된다** — writer 강등 재시작 8.8\~13.7s, 새 topology +6.2s, green writer 개방
+11.2s. 전부 이 층에서 나오는 숫자다.

그래서 이 층의 종료 게이트는 **실측값을 [관측 설계 문서](../../.docs/observation-control-execution.md)에
적는 것**이다. 코드만 돌고 숫자가 안 남으면 이 층을 만든 이유가 없어진다.

### 5층 · e2e

**앞의 넷이 원리적으로 못 잡는 것만 잡는다.** 3층이 API 서버의 성질을 이미 잡으므로,
여기 남는 것은 **실제로 프로세스가 뜨고 서로 붙는 것**뿐이다.

- **pod가 진짜 뜨는가** — 이미지가 돌아가는가, 아키텍처가 맞는가
- **agent ack** — pod가 있어야 나온다. envtest에는 없다
- **PgBouncer의 실제 반응** — PAUSE/RESUME, 연결 끊김
- **관측 → 판단 → 게시 → 적용이 한 줄로 이어지는가** — 실제 Aurora와 함께

**minikube로 충분하고 노드를 늘릴 이유도 없다** — 우리가 보는 것은 스케줄링이 아니다.

---

## e2e setup

**`./setup.sh` 하나로 선다.** `config.yaml`을 읽어 아래를 순서대로 하고, 막히면 그 지점에서
무엇을 해야 하는지 찍는다. **사람이 손으로 칠 것은 없다.**

```sh
cp config.example.yaml config.yaml   # 값을 채운다 (gitignore 된다)
./setup.sh                           # 세운다
./setup.sh --teardown                # 지운다
```

`setup.sh`는 `python3`와 PyYAML로 `config.yaml`을 읽고 매니페스트를 렌더한다. PyYAML이
없으면 설정을 읽기 전에 멈추고 `python3 -m pip install pyyaml`을 안내한다.

이것은 배포가 아니라 **테스트의 setup**이다. e2e 러너가 생기면 이 순서가 그대로 러너 안으로
들어간다 — 지금은 셸로 된 참조 구현이다.

| | 단계 | 하는 일 |
|---|---|---|
| 1 | 설정 검증 | 필수값이 비어 있으면 즉시 멈춘다 |
| 2 | Aurora 도달 | `check.sh`를 부른다. 실패하면 진행하지 않는다 |
| 3 | AWS 세션 | `sts get-caller-identity`. 없으면 `aws sso login`을 안내 |
| 4 | minikube | 없으면 만들고 **있으면 재사용한다** |
| 5 | pod에서 Aurora 도달 | 랩탑이 닿는 것과 별개다 |
| 6 | namespace | CR용과 manager용 둘 |
| 7 | AWS 자격증명 Secret | `export-credentials` → Secret. `AWS_REGION`까지 넣는다 |
| 8 | DB Secret | Aurora 관측용 `discovery_*`와 PgBouncer 콘솔용 `admin_*`, `stats_*`를 따로 받는다. 각 계정에 `username`과 `password`가 필요하다. |
| 9 | 이미지 | `make image` → `minikube image load` |
| 10 | CRD와 manager | **`envFrom: aws-creds`를 넣어** 적용하고 `rollout restart` |
| 11 | CR | `example-cr.yaml`을 config 값으로 렌더 |

**teardown은 `minikube delete` 하나다.** AWS 자원은 건드리지 않는다 — 되돌리기가 한 줄인
것이 이 설계의 이점이다.

### 10단계가 두 가지를 더 하는 이유

**`envFrom` 주입** — `deploy/manager.yaml`에는 자격증명을 받을 자리가 없다. `env:`에
`POD_NAME`·`POD_NAMESPACE`·`PGSSLROOTCERT`뿐이고 manager는 `LoadDefaultConfig`를 쓴다.
setup이 apply 직전에 `envFrom: {secretRef: aws-creds}`를 끼워 넣는다. **원본 매니페스트는
건드리지 않는다.**

> **[결정 필요]** 이 주입을 `deploy/manager.yaml` 자체에 넣을지, setup의 몫으로 둘지.
> 프로덕션은 IRSA를 쓸 테니 지금은 setup에 두었다.

**`rollout restart`** — 이미지 태그가 그대로면 `apply`만으로는 새 이미지가 안 뜬다.
Deployment spec이 안 바뀌어서 k8s가 변화를 못 본다. **코드를 고쳐도 반영이 안 되는 함정이라
setup이 매번 재시작시킨다.**

### namespace가 둘인 이유

```text
pgbouncer-aurora-system   manager · aws-creds        deploy/manager.yaml 이 고정
<minikube.namespace>      CR · DB Secret · agent RBAC
```

manager는 `--watch-namespace` 없이 cluster 범위로 돌기 때문에 둘이 갈려도 된다. **자격증명
Secret은 manager 쪽에, DB Secret은 CR 쪽에** 있어야 한다.

---

## 설정 파일

`config.example.yaml`을 `config.yaml`로 복사해서 채운다. `config.yaml`은 gitignore된다 —
이 저장소는 공개되고 VPC·subnet·SG ID가 들어가기 때문이다.

**비밀번호를 적을 자리가 없다.** 일부러 그렇게 만들었다. DB 자격증명은 k8s Secret으로
직접 만들고, 이 파일에는 그 **이름만** 적는다.

**두 층이 이 파일 하나를 공유한다.** `observe/`는 `aws`·`aurora`만 보고, `e2e/`가
`minikube` 절을 더 본다. 파일을 나누면 같은 값을 두 번 적게 된다.

### Aurora 클러스터

**하네스가 만들지 않는다.** 클러스터 생성이 10분 단위라 매 실행마다 만들면 반복이
불가능해진다. 미리 만들어 두고 설정이 가리킨다.

**전용 클러스터여야 하고 최소 2멤버여야 한다.** failover로 역할이 바뀌는 것을 봐야 하고,
Blue/Green switchover는 **엔드포인트 이름을 바꿔 남의 연결을 끊는다.**

**멤버 목록은 설정에 받지 않는다.** RDS API의 `DBClusterMembers`가 권위이고, failover하면
적어 둔 값이 그 순간 낡는다.

---

## 시나리오

> **[결정 필요] 하네스가 AWS를 조작할 것인가.**
>
> 아래 표의 앞 셋은 AWS 자원을 바꾼다. 그러면 하네스가 `rds:FailoverDBCluster` 같은
> 쓰기 권한을 갖고, 실패했을 때 되돌리는 것도 하네스 몫이 된다. 대안은 **하네스를
> 읽기 전용으로 두고 AWS 조작은 사람이 치는 것**이다.
>
> **아직 정하지 않았다.** 러너를 만들기 전에 정한다 — 아래는 그때까지의 초안이다.

`scenarios` 절에서 켠다. **`observeOnly: true`부터 통과시킨다** — 아무것도 바꾸지 않고
관측만 도는 것이 가장 먼저 통과해야 하고, 그것만으로 설계의 핵심 숫자 상당수가 나온다.

아래는 **AWS 자원을 실제로 바꾼다.** 요금과 시간이 들고, 매 PR이 아니라 마일스톤마다
손으로 돌린다.

| 시나리오 | 무엇이 바뀌나 | 무엇을 알 수 있나 |
|---|---|---|
| `failover` | writer가 강등되고 재시작한다 | 강등 재시작 시간, 새 topology 반영 시각 |
| `readerAddDelete` | 인스턴스가 생겼다 사라진다 | 멤버 등장·소멸이 discovery에 보이는 시각 |
| `blueGreen` | green 사본이 뜨고 switchover한다 | 2차 점프, PAUSE/RESUME |
| `agentUpgrade` | agent 이미지가 바뀐다 | 업그레이드 축과 전환의 충돌 |

### 메타데이터 함수의 두 경로

Blue/Green 메타데이터 함수를 못 쓸 때 도는 **의심 경로**가 따로 있다. 그런데 함수가
멀쩡히 있으면 그 경로는 **실환경에서 한 번도 안 돌아 본 채 남는다.**

그래서 manager의 `--bluegreen-metadata-func` 플래그에 **없는 이름**을 넣어 한 번 더 돌린다.
`setup.sh`는 이 플래그를 넘기지 않는다. manager Deployment의 `args`에 직접 더한다.

| 값 | 무엇이 돌아가나 |
|---|---|
| 플래그 없음 | 실제 이름. Blue/Green 주 경로 |
| 없는 이름 | 의심 경로 — RDS immediate과 `Suspect` 커서 |

`REVOKE`로는 안 된다. `pg_catalog`의 이 함수는 `PUBLIC`에 `EXECUTE`가 있어 특정 role에서
빼도 그 그랜트가 남는다.

---

## 실측 기록

2026-09-04 실측. 랩탑에서 직접, 그리고 minikube pod 안에서 각각 확인했다.
**[확인된 사실]**

| 항목 | 결과 |
|---|---|
| 도달 | writer · reader · 인스턴스 엔드포인트 전부 |
| TLS | TLSv1.3 / AES-256-GCM |
| 서버 | PostgreSQL 17.9 on aarch64 |
| 역할 판정 | writer 엔드포인트 `in_recovery = f`, reader 엔드포인트 `t` |
| `aurora_replica_status()` | 동작한다. 슈퍼유저(`rolsuper`)가 아닌 계정으로 됐다 |
| Blue/Green 메타데이터 함수 | 17.9에 있다. `to_regproc`가 이름을 돌려준다 |
| 대량 전송 | 10MB 0.59s · 50MB 2.10s |

**[모름] `aurora_replica_status()`에 필요한 최소 권한.** 확인에 쓴 계정은 슈퍼유저는
아니었지만 조직의 admin role이 붙어 있었다. 어디까지 줄여도 되는지는 재지 못했다 —
운영 계정을 만들 때 따로 확인해야 한다.

### `last_update_timestamp`의 NULL

`aurora_replica_status()`가 실제로 돌려준 모양이다.

```text
 server_id   session_id            replica_lag   last_update_timestamp
 <writer>    MASTER_SESSION_ID        (NULL)          (NULL)      <- 자기 행
 <reader>    <uuid>                     12         2026-... +00
```

**자기 자신을 가리키는 행은 lag과 timestamp가 둘 다 비어 있다.**

[관측 설계 문서](../../.docs/observation-control-execution.md)의 discovery 쿼리는
*"5분 안에 갱신된 행"* 필터에 `OR last_update_timestamp IS NULL`과
`OR session_id = 'MASTER_SESSION_ID'`를 함께 둔다. **그 대비가 실제로 필요하다는 것이
확인됐다** — 5분 필터만 있으면 writer 행이 매번 떨어진다. writer 행은 `session_id` 조건이
timestamp와 무관하게 남기고, NULL 조건은 timestamp가 빈 나머지 행을 남긴다.

---

### e2e 첫 기동 (2026-09-07)

`./setup.sh` 11단계 전부 통과. **manager가 실제로 뜨고 CR을 처리하는 것까지 확인했다.**

| 확인 | 결과 |
|---|---|
| pod → Aurora | 닿는다 |
| AWS 자격증명 주입 | `AWS_ACCESS_KEY_ID`·`SECRET_ACCESS_KEY`·`SESSION_TOKEN`·`REGION` |
| manager 기동 | 2/2 Running · leader election 동작 |
| CR 처리 | `status.conditions[AgentCompatible] = True` (`ContractMatch`) |
| agent 이미지 | `status.collect.agentRollout.image`가 manager 이미지 — **D-50 실증** |

#### 5층이 첫 실행에서 버그를 잡았다

`Dockerfile`의 `USER nonroot:nonroot`와 `deploy/manager.yaml`의 `runAsNonRoot: true`가
부딪혀 컨테이너가 아예 뜨지 못했다.

```text
Error: container has runAsNonRoot and image has non-numeric user (nonroot),
       cannot verify user is non-root
```

kubelet은 `runAsNonRoot: true`일 때 이미지 USER가 **숫자가 아니면 non-root임을 검증하지
못해 거부한다.** `USER 65532:65532`로 고쳤다 — distroless의 `nonroot`와 같은 사용자이고,
kubebuilder 스캐폴드도 숫자를 쓴다.

**이건 envtest로는 못 잡는다.** kubelet이 없으면 이 검사가 아예 돌지 않는다.
[5층](#5층--e2e)의 첫 항목이 *"pod가 진짜 뜨는가"*인 이유다.


## 기록 원칙

이전 빌드는 수천 줄짜리 `acceptance_test.go`가 통과하는데도 배포하면 오작동이 났다.
원인은 줄 수가 아니었다.

**fake를 우리가 썼기 때문이다.** fake에 "Aurora가 이렇게 응답할 것이다"를 적고, 판단
코드가 그 모델과 맞는지 봤다. 통과한다 — 같은 사람이 양쪽을 썼으니까. 프로덕션은 코드와
싸우는 게 아니라 **모델과 싸운다.**

그래서 두 층 모두 **raw 응답을 파일로 남긴다.** 그 파일이 [다섯 층 표](#다섯-층에서의-위치)
첫 줄의 재생 fixture가 되고, fixture가 가정이 아니라 실제로 온 것의 사본이 된다.

```text
나쁜 것   "PAUSE 를 받으면 이렇게 응답한다" 를 구현한다      -> 또 가정이다
좋은 것   "그때 실제로 이 행들이 이 순서로 왔다" 를 재생한다  -> 사실이다
```

**테스트 로직은 얇고 fixture가 두꺼워야 한다.** 수천 줄짜리 테스트 로직은 그 자체가
냄새고, 수천 줄짜리 기록 파일은 괜찮다.

---

## 남은 작업

지금 있는 것은 `config.example.yaml`, `check.sh`, `setup.sh`, 이 문서다.

| 만들 것 | 무엇 | 언제 |
|---|---|---|
| `observe/` | 실측 러너. `go test -tags live` | B-06·B-07 |
| `e2e/` | 시나리오 러너 | B-05 뒤 |
| `testdata/recorded/` | 기록 | **커밋 여부는 크기를 보고 정한다.** 마스킹이 먼저다 |

`timeouts` 절의 숫자는 지금 **설계 문서의 가정**이다. 실측하면 여기가 아니라
[관측 설계 문서](../../.docs/observation-control-execution.md)가 갱신돼야 한다.
