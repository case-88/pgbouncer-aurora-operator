# agent-config — agent 가 만드는 설정 파일

**이 문서가 답하는 질문**: agent 가 무엇을 읽어 무슨 파일을 어떻게 쓰는가.

장르: 규범 · 수명: 렌더 대상이 바뀔 때

대응: `internal/agent/secrets.go` · `render.go` · `files.go` · `init.go`

**agent 가 게시를 받아 무슨 명령을 어떤 순서로 보내는지는 [agent.md](agent.md)가 갖는다.** 여기는 그 앞 단계 — 파일을 만드는 것만 다룬다.

---

# 왜 operator 가 아니라 agent 가 렌더하나

> **agent 가 manager Secret 을 읽기 때문이다.**

`[pgbouncer]` 의 `auth_type`·`auth_file`·`admin_users`·`stats_users` 는 계정 이름을 알아야 쓸 수 있다. 그 계정은 Secret 에 있고, **Secret 은 Pod 에 마운트되어 있지 operator 에 있지 않다.**

operator 가 렌더하려면 Secret 을 API 로 읽어 ConfigMap 에 적어야 하는데, 그것은 **비밀을 ConfigMap 으로 옮기는 것**이다.

---

# Secret 은 파일로 읽는다

```text
manager secret   플랫 키
                 admin_username · admin_password · stats_username · stats_password

user secret      userlist.txt 하나
                 없으면 빈 목록 — manager 계정은 그래도 렌더된다
```

**Secret API 를 부르지 않는다.** Kubernetes 가 키를 파일로 프로젝션하므로 마운트 디렉터리에서 읽는다. 얻는 것이 셋이다.

| | |
| --- | --- |
| Pod 마다 API 부하가 없다 | 사이드카가 수백 개여도 API 서버가 모른다 |
| rotation 을 kubelet 이 동기화한다 | 우리가 watch 를 걸 필요가 없다 |
| **매 apply 마다 다시 읽는다** | 그래서 `RELOAD` 가 새 비밀번호를 집어간다 |

**admin 계정 이름을 하드코딩하지 않는다.** manager Secret 이 정한 이름으로 콘솔에 로그인한다.

---

# 렌더는 순수하고 결정적이다

> 같은 입력이면 언제나 같은 바이트가 나온다.

```text
맵으로 오는 절     키를 정렬한다
backend host      control 이 준 순서 그대로 둔다
```

**backend 를 여기서 정렬하지 않는 이유는 의미가 아니라 소유권이다.** 순서를 결정적으로 만드는 것은 control 의 일이고([evidence.md](evidence.md)), agent 가 한 번 더 정렬하면 **같은 사실을 두 곳에서 보장**하게 된다 — 한쪽을 고치면 다른 쪽이 조용히 덮는다.

> `load_balance_hosts` 는 **round-robin 으로 고정**이므로([아래](#operator-가-고정하는-pgbouncer-옵션)) 분배는 순서를 타지 않는다. 순서를 지키는 이유는 **비교가 슬라이스를 보기 때문**이다 ([workload.md](workload.md)).

결정적이어야 하는 이유는 **안 바뀌면 안 쓰기** 위해서다(아래). 같은 입력에 다른 바이트가 나오면 매번 쓰고 매번 `RELOAD` 한다.

## 사용자 설정이 이긴다 — 예외 둘

`auth_type` 의 기본값을 agent 가 넣고 사용자가 준 값이 그것을 덮는다.

**`auth_file` 은 예외다.** operator 소유이므로 검증 단계에서 거절되고([아래](#operator-가-소유한-설정은-wire-에서-거절한다)) 렌더에 사용자 값이 도달하지 않는다 — agent 가 만든 파일을 가리켜야 하는데 사용자가 다른 경로를 주면 **manager 계정이 없는 userlist 를 읽게 되고 사이드카가 admin 명령을 못 한다.**

**`admin_users` 와 `stats_users` 는 덮이되 덧붙는다.** manager 콘솔 계정을 **사용자 값 뒤에 덧붙이고 중복을 지운다.**

> **`admin_users` 에 우리 계정이 없으면 사이드카가 admin 명령을 못 한다.** 그러면 이 operator 가 아무것도 못 한다.

### 같은 이름에 다른 비밀번호면 거부한다

userlist 는 **username 으로 중복을 지운다.** 사용자 줄이 먼저 오고 우리 계정이 뒤에 붙는다.

```text
같은 이름 · 같은 비밀번호   중복을 버린다
같은 이름 · 다른 비밀번호   에러. 렌더하지 않는다
```

**조용히 한쪽을 고르면 어느 쪽이 이겼는지 아무도 모른다.** 사용자가 manager 계정과 같은 이름을 썼다면 설정 실수이고, 그 사실이 보여야 한다.

## init container 와 사이드카가 같은 함수를 부른다

같은 계정으로 같은 함수를 부른다. **다르면 기동 직후 한 번 불필요한 `RELOAD` 가 난다** — init 이 쓴 것과 사이드카가 만든 것이 달라서.

---

# operator 가 고정하는 PgBouncer 옵션

> **이 operator 가 성립하려면 이 값이어야 하는 것들이다.** 사용자가 적어도 받지 않는다.

| 옵션 | 값 | 왜 고정인가 |
|---|---|---|
| `load_balance_hosts` | `round-robin` | backend 목록을 **여러 host 로 주는 것**이 이 operator 의 방식이다. 다른 값이면 목록의 첫 항목만 쓰여 **reader 를 여러 대 게시하는 의미가 사라진다** |
| `server_round_robin` | `1` | 서버 연결을 LIFO 로 재사용하면 목록 앞쪽에 쏠린다. 위와 짝이다 |
| `auth_file` | operator 경로 | agent 가 만든 userlist 를 가리켜야 한다. 다른 경로면 **manager 계정이 없는 파일**을 읽어 사이드카가 admin 명령을 못 한다 |
| database 의 `host`·`port` | control 이 주입 | 이 operator 가 하는 일 자체다 |

**고정과 기본값은 다르다.** `auth_type` 은 기본값이라 사용자가 덮을 수 있고([위](#사용자-설정이-이긴다-예외-둘)), 여기 넷은 덮을 수 없다.

**거절은 검증 단계다** — 렌더까지 가지 않는다(아래).

> **순서와 무관하다.** `round-robin` 이므로 host 목록의 순서는 분배에 영향을 주지 않는다. 순서를 결정적으로 두는 이유는 따로 있다 — 게시물 비교가 슬라이스를 보기 때문이다([workload.md](workload.md)).

# operator 가 소유한 설정은 wire 에서 거절한다

사용자가 CR 에 적어도 받지 않는다. **렌더 단계가 아니라 검증 단계에서 막는다** ([workload.md](workload.md)).

```text
auth_file           거절 — "operator-owned and cannot be configured"
load_balance_hosts  거절 — round-robin 고정 (위)
server_round_robin  거절 — 1 고정 (위)
listen_addr         빈 값 거절
listen_port         1~65535 정수
unix_socket_dir     절대경로 · 루트 아님 · 기본 /var/run/pgbouncer
unix_socket_mode    네 자리 8진수 · 기본 0777
database 의 host/port  거절 — control 이 정한 값이 주입된다
```

이 값들을 [`RuntimeSettings`](contract.md) 가 해석하고, **워크로드 렌더와 INI 렌더가 같은 helper 를 쓴다.**

# 파일 쓰기 규율

## 원자적으로 쓴다

```text
같은 디렉터리에 temp  ->  chmod 0644  ->  rename
```

**같은 디렉터리여야 한다.** 다른 파일시스템이면 rename 이 원자적이지 않다.

이유는 하나다 — **`RELOAD` 중인 PgBouncer 가 반쯤 쓰인 파일을 보면 안 된다.**

## 안 바뀌면 안 쓴다 — 파일에만 걸리는 규칙이다

```text
두 렌더 결과가 이전과 같다  ->  쓰지 않는다
모드가 틀리다              ->  변경으로 친다
```

**모드를 변경으로 치는 이유**는 PgBouncer 가 읽을 수 있어야 하기 때문이다. 내용이 맞아도 못 읽으면 소용이 없다.

> **파일을 안 썼다고 명령까지 건너뛰지 않는다.**

이 둘을 묶으면 **`resume` generation 에서 `RESUME` 이 사라진다** — 그 generation 은 설정 파일을 바꾸지 않으므로 렌더 결과가 이전과 같고, 그러면 멈춘 채로 남는다. **가장 나쁜 결말이 조용히 만들어진다.**

```text
파일 멱등    같은 입력이면 안 쓴다.        판정 기준은 렌더 결과
명령 멱등    같은 generation 을 두 번 받으면 두 번째는 건너뛴다.
             판정 기준은 적용한 generation
```

`RELOAD` 를 건너뛸 수 있는 것은 [`skipReloadAfterGeneration`](contract.md) 이 명시적으로 허락할 때뿐이고, 그때도 **같은 Pod 가 그 generation 을 실제로 적용했고 파일이 둘 다 같을 때만**이다.

---

# init container 와 generation 마커

```text
init container   게시된 payload 로 첫 pgbouncer.ini 를 렌더
                 **렌더 세대** 마커를 파일로 남기고 종료

사이드카         그 마커로 "파일이 이미 이 세대다" 를 안다
                 -> 불필요한 기동 RELOAD 를 건너뛴다
```

> **마커는 ack 세대가 아니다.** *"파일이 어느 세대로 렌더됐나"* 일 뿐이고, **절차를 밟았는지는 사이드카가 밟고 나서 답한다** ([agent.md](agent.md)). 둘을 같은 숫자로 두면 **부팅만 한 Pod 가 절차를 밟았다고 말한다.**

**payload 가 아직 없으면 마커에 `0` 을 쓰고 baked-in 설정을 그대로 둔다.** 마커가 없거나 비어 있어도 `0` 이고 **에러가 아니다** — 첫 기동이 그렇다.

## 같은 바이너리를 `--init` 으로 돌린다

별도 파일도 별도 이미지도 아니다. **렌더 함수가 하나여야 한다**는 위 규칙이 이것을 강제한다 — 바이너리가 둘이면 둘이 어긋날 수 있다.

---

# admin 연결은 셋이다

`AdminConnections` 를 dial 하는 쪽이 **3 으로 강제로 올린다.** [세션 A/B/C](agent.md) 와 정확히 대응한다 — 설정으로 낮출 수 있게 두면 `PAUSE` 를 보낸 세션과 `RESUME` 을 보낼 세션이 같아지고, 그 순간 `PAUSE` 가 자기를 못 푼다.

---

***

## 미확정

*(없음)*

***

## acceptance

| 이름 | 잠그는 것 |
|---|---|
| `TestRenderIsDeterministic` | 같은 입력이면 같은 바이트 |
| `TestRenderKeepsBackendOrder` | backend 만 정렬하지 않는다 |
| `TestRenderAlwaysAddsAdminUser` | 사용자가 지워도 우리 계정이 남는다 |
| `TestRenderUserlistConflictIsError` | 같은 이름 다른 비밀번호는 거부 |
| `TestRenderUserSettingWins` | `auth_type` 은 사용자 값이 이긴다 |
| `TestWriteIsAtomic` | 반쯤 쓰인 파일이 보이지 않는다 |
| `TestWriteSkippedWhenUnchanged` | 렌더 결과가 같으면 안 쓴다 |
| `TestResumeGenerationStillSendsResume` | **파일이 그대로여도 명령은 나간다** |
| `TestWriteOnWrongModeRewrites` | 모드가 틀리면 다시 쓴다 |
| `TestInitWritesMarkerZeroWithoutPayload` | 첫 기동이 에러가 아니다 |
| `TestSidecarSeedsFromMarker` | 기동 `RELOAD` 를 건너뛴다 |
| `TestSecretsReadFromFilesNotAPI` | Secret API 를 부르지 않는다 |
