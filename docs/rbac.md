# RBAC 와 IAM — 무엇을 허용해야 도는가

**이 문서가 답하는 질문**: operator 와 데이터플레인이 각각 무슨 권한을 필요로 하는가.

장르: 규범 · 수명: 만지는 자원이 바뀔 때

대응: `config/rbac/`

**권한은 코드가 만지는 자원의 함수다.** 여기 없는 동사가 필요해졌다면 그것은 RBAC 문제가 아니라 **경계가 바뀐 것**이다 ([boundaries.md](boundaries.md)).

---

# 신원이 둘이다

```text
operator        manager Deployment 가 쓴다.  판정하고 게시한다
데이터플레인      PgBouncer Pod 가 쓴다.  agent 사이드카가 자기 Pod 에 ack 를 쓴다
```

**둘을 한 ServiceAccount 로 묶지 않는다.** agent 는 CR 도 Deployment 도 만지지 않는데, 묶으면 **데이터플레인 Pod 하나가 뚫리면 클러스터의 워크로드를 쓸 수 있다.**

---

# operator 가 필요한 것

| 자원 | 동사 | 왜 |
|---|---|---|
| `pgbouncerauroras` | `get` `list` `watch` | 판단 입력 |
| `pgbouncerauroras/status` | `get` `update` `patch` | 커서·collect·report ([control-status.md](control-status.md)) |
| `pgbouncerauroras/finalizers` | `update` | 소유 자원 정리 |
| `deployments` | `get` `list` `watch` `create` `update` `patch` | 데이터플레인 둘 ([workload.md](workload.md)) |
| `services` | `get` `list` `watch` `create` `update` `patch` | client routing ([I-2](invariants.md#i-2-client-routing과-database-routing을-나눈다)) |
| `configmaps` | `get` `list` `watch` `create` `update` `patch` | 게시물 ([contract.md](contract.md)) |
| `poddisruptionbudgets` | `get` `list` `watch` `create` `update` `patch` | 선택 필드가 있을 때만 만든다 |
| `pods` | `get` `list` `watch` | ack · 이미지 · Ready ([observe-kube.md](observe-kube.md)) |
| `pods` | `delete` | **회수 하나뿐이다** ([upgrade.md](upgrade.md)) |
| `secrets` | `get` `list` `watch` | **관측 연결의 자격** ([observe-worker.md](observe-worker.md)). 아래 |
| `events` | `create` `patch` | 운영자에게 보이는 사건 ([logging.md](logging.md)) |
| `leases` | `get` `list` `watch` `create` `update` | leader election |

**`delete` 가 `pods` 에만 있다.** Deployment·Service·ConfigMap 은 **지우지 않는다** — CR 이 사라지면 ownerReference 로 garbage collector 가 지운다. 우리가 `delete` 를 들면 **버그 하나가 데이터플레인을 지울 수 있다.**

**`create` 가 `pods` 에 없다.** Pod 는 Deployment 가 만든다. 우리가 만들면 그것은 롤아웃 밖의 Pod 이고 아무도 관리하지 않는다.

## `secrets` 는 읽되 나르지 않는다

**둘은 다른 일이다.**

```text
읽는다   CR 이 가리킨 manager Secret 에서 계정을 꺼내 **우리 연결을 연다**
나른다   그 값을 게시물에 적어 남에게 넘긴다   <- 이것을 안 한다
```

[agent-config.md](agent-config.md)가 금지하는 것은 **뒤쪽**이다 — operator 가 INI 를 렌더하면 `admin_users` 를 쓰려고 Secret 값을 **ConfigMap 에 적게 되고**, 그것이 비밀을 평문 자원으로 옮기는 것이다. 그래서 렌더를 agent 가 한다.

**앞쪽은 막을 이유가 없다.** discovery·monitor·Blue/Green 메타데이터가 전부 SQL 이라 **자격 없이는 아무것도 관측하지 못한다.** 그리고 CR 마다 다른 Secret 을 가리키므로([crd.md](crd.md)의 `secrets`) **API 로 읽는 것 말고 방법이 없다** — 마운트는 Pod 기동 시점에 고정이라 CR 이 늘 때마다 operator 재기동이 된다.

**값은 연결에서 끝난다.** `AuthRef` 가 값이 아니라 **위치**만 드는 것이 그 강제다([control.md](control.md)) — 값을 담으면 `Snapshot` 과 로그와 status 로 번진다.

```text
데이터플레인   Secret 을 볼륨으로 마운트한다.  agent 가 파일로 읽는다
operator      API 로 읽어 연결에만 쓴다.  어디에도 다시 쓰지 않는다
```

**`list` `watch` 가 함께 필요한 이유**는 rotate 다. 값이 바뀐 것을 알아야 `--postgres-connect-interval` 이 자르는 창을 기다리지 않고 다시 연다 ([observe-worker.md](observe-worker.md)).

## 범위는 감시 범위를 따라간다

```text
--watch-namespace 없음   ClusterRole + ClusterRoleBinding
--watch-namespace 있음   Role + RoleBinding 을 그 네임스페이스마다
```

**CRD 자신은 언제나 클러스터 자원**이라 `pgbouncerauroras` 는 어느 쪽이든 클러스터 범위 정의를 본다. 좁히는 것은 **인스턴스에 대한 권한**이다.

**부하를 이유로 넓히지 않는다.** 그것은 `--watch-namespace`/`--watch-names` 로 operator 를 나누는 문제다 ([operator.md](operator.md)).

---

# 데이터플레인이 필요한 것

| 자원 | 동사 | 왜 |
|---|---|---|
| `pods` | `get` `patch` | **자기 Pod 의 annotation 셋** ([agent.md](agent.md)) |

**그게 전부다.** agent 는 PgBouncer 를 admin 소켓으로 만지고 설정은 마운트된 ConfigMap 에서 읽는다 — **API 로 가져올 것이 없다.**

**"자기 Pod 만" 은 RBAC 으로 표현되지 않는다.** Kubernetes 에 그런 범위가 없으므로 **네임스페이스 안의 `pods patch`** 가 된다. 그것이 이 신원을 데이터플레인 전용으로 좁게 유지해야 하는 이유다.

> **`get` 이 왜 필요한가.** patch 전에 현재 annotation 을 읽어 **세 키 중 자기 것만 갈아 끼우기** 위해서다. 통째로 쓰면 다른 키가 지워진다.

---

# AWS IAM

**읽기 셋뿐이다.** 이 operator 는 RDS 에 아무것도 쓰지 않는다 — 스위치오버를 시작하지도, 인스턴스를 만들지도 않는다.

```json
{
  "Effect": "Allow",
  "Action": [
    "rds:DescribeDBClusters",
    "rds:DescribeDBInstances",
    "rds:DescribeBlueGreenDeployments"
  ],
  "Resource": "*"
}
```

**`Resource: "*"` 인 이유는 `Describe*` 가 리소스 수준 조건을 안 받기 때문이다.** 좁히려면 태그 조건을 쓰는데, **Blue/Green 의 green 클러스터는 우리가 만들지 않아 태그를 보장할 수 없다** — 조건을 걸면 전환 도중에 눈이 먼다.

**`rds:*` 를 주지 않는다.** 위 셋 말고는 부를 코드가 없고([observe-rds.md](observe-rds.md)의 `RDSAPI`), 더 있으면 **인터페이스 밖에서 부르고 있다는 뜻**이다.

**자격은 IRSA 로 준다.** 액세스 키를 Secret 에 넣지 않는다 — 회전이 사람 일이 되고, 위의 *"비밀을 우리가 나르지 않는다"* 와 어긋난다.

---

***

## 미확정

*(없음)*
