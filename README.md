# pgbouncer-aurora-operator

Aurora PostgreSQL의 writer/reader 토폴로지를 감시하고, 두 개의 고정
PgBouncer data plane에 backend host 목록만 반영하는 Kubernetes operator입니다.

```text
application
  |-- <cr>-writer Service -> <cr>-writer Deployment -> current Aurora writer
  `-- <cr>-reader Service -> <cr>-reader Deployment -> Aurora reader host list
```

Topology change는 Service selector, Pod label, Deployment replica를 바꾸지
않습니다. operator가 Desired ConfigMap generation을 발행하면 in-pod
config-agent가 PgBouncer의 backend 설정을 적용합니다.

## 구조

코드는 다음 네 계층을 지킵니다.

```text
observe -> control -> apply -> runtime
facts      pure plan   writes   pump/schedule
```

- `observe`는 Kubernetes, SQL discovery, direct monitor, RDS API의 사실만
  모읍니다.
- `control`은 순수 함수로 하나의 Decision을 만들고, failover, reader set,
  fallback, blue/green의 우선순위를 결정합니다.
- `apply`는 ConfigMap, fixed Deployment/Service/PDB, status만 반영합니다.
- `runtime`은 `load -> observe -> control -> apply` 순서와 scheduler를
  실행할 뿐 topology를 다시 판단하지 않습니다.

## 관측과 health

SQL discovery와 direct monitor는 독립 lane입니다.

- discovery는 `spec.discovery.clusterName`과 `endpointDomain`에서 writer
  cluster endpoint를 만들고, 실패하면 reader cluster endpoint로
  `aurora_replica_status()`를 재시도합니다. 기본 cadence는 `3s`입니다.
- monitor는 durable `status.topology.writer/readers` cache의 instance를
  직접 probe합니다. 기본 cadence는 `10s`입니다.
- `spec.topologyPolicy.failureThreshold`과 `recoveryThreshold`는 한 backend가
  `Unknown -> Healthy -> Unhealthy`로 이동하는 연속 probe 횟수입니다.
  기본값은 `3`과 `2`이며 counters는 status에 저장됩니다.
- failover/blue-green window는 control이 100ms fast direct-monitor 요청을
  낼 수 있습니다. RDS가 먼저 발견한 writer 후보 endpoint는 probe를
  가속할 뿐, probe 또는 SQL corroboration 전에는 routing target이 아닙니다.

`--workers`는 동시에 reconcile하는 CR 수입니다. 관측 I/O는 reconcile 밖의
coordinator가 실행합니다. `--max-workers`(기본 128)는 direct 공용,
direct critical 전용, fresh SQL executor 각각의 worker 상한입니다. 공용
worker는 critical을 우선하고 normal도 처리하며, critical 전용 worker는 normal
포화가 critical 시작을 막지 않게 합니다. fresh SQL은 direct와 슬롯을 공유하지
않습니다.

RDS API는 모든 CR에 대해 operator가 관리합니다. 중앙 RDS worker가
`status.rds` cache를 채우고, immediate reader admission/Blue/Green 확인도
같은 operator-wide ticket 아래 수행합니다. 현재 판단이 즉시 확인을
요청하면 같은 reconcile에서 동기 호출하고, 새 사실로 한 번만 다시 판단한
뒤 최종 Decision만 적용합니다. `--rds-api-immediate-per-second`는
cluster별 즉시 호출 속도를, `--rds-api-immediate-timeout`은 호출 전체
제한 시간을 정합니다. API timeout, rate-limit, 실패는 관측 결과이지
topology를 자동 freeze하라는 명령이 아닙니다.

## 설치

`deploy/`는 namespace-scoped 예시입니다. 실제 image와 Secret placeholder를
바꾼 뒤 다음 순서로 적용합니다.

```bash
kubectl apply -f deploy/crd.yaml
kubectl apply -f deploy/serviceaccount.yaml
kubectl apply -f deploy/role.yaml
kubectl apply -f deploy/rolebinding.yaml
kubectl apply -f deploy/agent-rbac.yaml
kubectl apply -f deploy/secrets.yaml
kubectl apply -f deploy/operator.yaml
kubectl apply -f deploy/cr.yaml
```

`deploy/cr.yaml`은 모든 현재 CR field를 기본값 또는 주석 예시로 담습니다.
Deployment/Pod/PgBouncer container 옵션은 `spec.pgbouncer` 바로 아래에 두며
`workload` 중첩 block은 없습니다. `writer`/`reader`는 `config`, `replicas`,
Deployment/Pod metadata, resources, placement(node selector, affinity,
tolerations, topology spread), PDB만 role override로 지원합니다. 나머지
workload field는 공통 설정입니다. operator-owned selector, role label,
required container/mount, ConfigMap/Secret/socket volume은 덮어쓸 수 없습니다.
충돌은 부분 적용 없이 reconcile error로 끝납니다.

`spec.pgbouncer.config`는 `pgbouncer`, `databases`, `users`, `peers` 네 section을
구조화해 받습니다. 모든 option 값은 문자열입니다. `auth_file`과 database
entry의 `host`/`port`는 operator가 소유하며 사용자 설정을 거절합니다.
`listen_addr`, `listen_port`, `unix_socket_dir`, `unix_socket_mode`, `pidfile`은
common config에서만 바꿀 수 있습니다. effective `listen_port`는 container,
probe, agent admin 연결에 함께 적용되고, Service의 공개 `port`는 별도입니다.

## Agent와 contract

agent image와 contract dialect는 별개입니다.

- `spec.agent.image`가 비어 있으면 leader manager Pod의 실제 image를 target으로
  사용합니다.
- `spec.agent.imagePullPolicy`와 `spec.agent.resources`는 고정된 agent-init와
  agent 컨테이너에 공통 적용됩니다. 두 컨테이너의 command, env, mount,
  security policy는 operator가 소유합니다.
- `spec.agent.logFormat`은 agent-init와 sidecar 로그를 함께 `plain` 또는
  `json`으로 설정합니다. 기본값은 `plain`이며, 변경하면 두 role
  Deployment의 Pod template이 바뀌어 rollout됩니다.
- `None`은 기존 Deployment image를 바꾸지 않습니다. image drift는 Warning으로
  보이지만 공통 contract가 있으면 topology control은 계속합니다.
- `Rollout`은 승인된 campaign에서 writer와 reader를 함께 Kubernetes rollout합니다.
- `Smart`은 reader가 image, latest revision, Pod readiness, Desired ack에
  수렴한 뒤 writer를 rollout합니다.
- campaign 시작은 process startup 한 번 또는 `upgradeWindow` cron occurrence뿐입니다.
  topology event, Pod watch, health 변화는 새 campaign을 시작하지 못합니다.
- live agent와 operator가 공통 contract dialect를 찾지 못하면 Desired publish와
  일반 mutation은 freeze합니다. observe와 status는 계속합니다.

지원 contract window, versioning, upgrade 의미의 정본은
[CONTRACT.md](CONTRACT.md)입니다.

## 상태와 로그

operator는 `/status`, `/status/`, `/status.json`을 제공합니다. `status`에는
arbitrated topology, per-instance health counter, active transition, RDS cache,
Desired generation, agent convergence가 투영됩니다. phase는 관측용이며,
health/missing counter와 active window coordinate만 restart-safe decision fact입니다.

manager와 agent 로그는 `plain`이 기본이며 수집기용 `json`을 선택할 수 있습니다.
정상 steady pass는 로그를 만들지 않고, state change, published generation,
hold/freeze, observation failure처럼 운영자가 행동할 사건만 구조화 field와 함께
기록합니다. `plain`은 `source`와 `[cr-name]`을 앞에 두며, Error보다 높은 zap
level도 운영 출력에서는 모두 `ERROR`로 표시합니다.

## 운영 오너십 (multi-operator)

같은 namespace에 shared operator와 dedicated operator를 섞어 배포할 수 있습니다.
Kubernetes ownerReference는 CR과 자식 리소스의 관계이고, 그 위에 CR별
**runtime ownership claim**(Lease)이 어느 operator Deployment가 그 CR의 observe
워커·RDS 호출·status/child write를 실행하는지 정합니다.

- 같은 Deployment의 replica들은 Deployment별 leader-election Lease를 공유해
  leader 하나만 scheduler/reconcile을 실행합니다. 서로 다른 Deployment는 서로
  다른 leader-election Lease로 각각 정상 기동합니다.
- operator identity는 Pod가 아니라 Deployment입니다
  (`<pod namespace>/<deployment name>`, Pod→ReplicaSet→Deployment owner chain에서
  자동 유도). rolling update의 old/new Pod는 같은 identity라 claim handoff가
  없습니다. chain을 읽지 못하면 `--operator-id`와 `--leader-election-id`를 둘 다
  명시해야 하며, 아니면 startup error입니다(`--leader-elect=false`도 거부).
- CR claim Lease는 `<cr>-claim`(TTL 60s, renew 10s)이고 CR의 controller
  ownerReference와 `pgbouncer-aurora.io/claim=true` label을 가집니다. holder가
  아닌 operator는 그 CR에 대해 enqueue도 RDS 호출도 write도 하지 않습니다.
  `status.operatorClaim`은 마지막 acquire/takeover 기록일 뿐 판단 입력이
  아니고, heartbeat renew는 status를 건드리지 않습니다.
- **handoff**: watch 범위가 겹치면 먼저 유효 claim을 가진 Deployment가 계속
  관리합니다. 수동 인계는 기존 Deployment를 중지하거나 해당 CR을 watch 범위에서
  뺀 뒤 `kubectl -n <cr-namespace> delete lease <cr>-claim`을 실행합니다. 다른
  operator는 다음 `--claim-renew` tick(기본 10초)에서 삭제를 다시 확인해 claim을
  가져옵니다. 비정상 종료 시 최대 인계 지연은 TTL + scheduler tick입니다.
  `--watch-names`가 의도한 관리 범위의 1차 경계이고 Lease는 중복 write를 막는
  최종 안전장치입니다.

## 개발

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

CRD는 `api/v1alpha1`의 kubebuilder marker에서 생성합니다. 다음 고정 버전의
출력이 `deploy/crd.yaml`과 같아야 합니다.

```bash
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.19.0 \
  crd:crdVersions=v1,maxDescLen=0 paths=./api/v1alpha1 output:stdout > deploy/crd.yaml
```

`maxDescLen=0`은 CRD의 중복 설명문만 생략합니다. schema validation은 그대로
유지하며 상세 설명은 API 주석과 full configuration인 `deploy/cr.yaml`에서
관리합니다. 생성 CRD는 256KiB, 6,000줄 예산을 넘으면 테스트가 실패합니다.

상세 동작과 코드 경계는 이 README, [CONTRACT.md](CONTRACT.md), 공개 API 주석,
그리고 회귀 테스트에 함께 기록합니다.
