# pg-poc 테스트 배포

`dev-main-eks`의 `db-pgbouncer` 네임스페이스에서 `pg-poc` Aurora
클러스터를 관리하는 매니페스트 세트입니다. `40-secrets.yaml`에는 실제
크리덴셜이 있으므로 git에 커밋하지 않습니다.

## 구성

| 파일 | 내용 |
|---|---|
| `00-namespace.yaml` | `db-pgbouncer` 네임스페이스 |
| `10-crd.yaml` | 현재 `deploy/crd.yaml`과 같은 CRD |
| `20-rbac.yaml` | operator와 config-agent의 namespace RBAC |
| `30-operator.yaml` | operator Deployment, status Service, NetworkPolicy |
| `40-secrets.yaml` | manager와 application userlist Secret |
| `50-pgbounceraurora.yaml` | 모든 공개 옵션을 담은 `pg-poc` CR |
| `apply.sh` / `dry-run.sh` / `status.sh` | 적용, 검증, 상태 확인 |

## 현재 값

- Kubernetes context: `dev-main-eks`
- namespace: `db-pgbouncer`
- Aurora cluster: `pg-poc`
- Aurora/PgBouncer port: `32133`
- operator image: `v0.3.0-alpha-test.52`
- operator watch scope: `pg-poc` 한 개
- data plane: `<cr>-writer`, `<cr>-reader` 두 고정 Deployment/Service
- replicas: writer 2, reader 2
- Services: 내부 NLB
- agent image: 빈 값. leader manager의 현재 image를 따름
- agent upgrade policy: `Smart`

PgBouncer writer에는 Aurora writer host 하나가, reader에는 healthy Aurora
reader host 목록이 게시됩니다. Aurora topology 변경은 ConfigMap generation과
PgBouncer reload로 반영하며 Kubernetes Service selector를 바꾸지 않습니다.

## 실행

이전 프로젝트의 CR 스키마와 child resource 모델은 호환되지 않습니다. 최초
전환은 old operator를 멈추고 `pg-poc` CR과 그 owner resource만 삭제한 뒤
새 CR을 만듭니다. 같은 namespace의 다른 workload는 삭제하지 않습니다.

```bash
cd /Users/jongeun/dev/new-pgbouncer-aurora-operator/example/pg-poc

# 최초 구 스키마 -> 새 스키마 전환
RESET_CR=true ./apply.sh

# 이후 동일 스키마 갱신
./apply.sh

# 상태 확인
./status.sh
```

다른 context를 명시해야 할 때만 `KUBECTL_CONTEXT=<context>`를 붙입니다.

## Secret

- `pgbouncer-manager`: discovery/monitor DB 계정과 PgBouncer admin/stats 계정
- `pgba-pg-poc-userlist`: application account `userlist.txt`

agent는 mounted Secret과 role ConfigMap을 읽어 로컬 `pgbouncer.ini`와
`userlist.txt`를 만들고, 적용 generation을 자기 Pod annotation으로 ack합니다.
