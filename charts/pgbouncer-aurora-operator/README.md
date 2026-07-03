# pgbouncer-aurora-operator Helm chart

Helm chart for installing only the namespace-scoped
`pgbouncer-aurora-operator` runtime.

This chart does **not** install the `PgBouncerAurora` CRD and does **not**
create `PgBouncerAurora` custom resources or DB credential Secrets.

## Scope

The chart installs:

- ServiceAccount
- namespace-scoped Role and RoleBinding
- operator Deployment
- metrics and `/status` Service
- status/metrics NetworkPolicy

The chart intentionally keeps RBAC namespaced. Cluster-wide watch mode is not
supported.

## Install

Install the CRD first:

```bash
helm install pgbouncer-aurora-crds charts/pgbouncer-aurora-crds
```

Then install the shared operator:

```bash
helm install pgbouncer-aurora-operator charts/pgbouncer-aurora-operator \
  --namespace pgbouncer-aurora --create-namespace
```

## Watch Scope

By default, the operator watches every `PgBouncerAurora` CR in the release
namespace:

```yaml
watch:
  namespace: "" # defaults to .Release.Namespace
  names: "*"
```

For mixed shared/dedicated deployments, set `watch.names` to an explicit
comma-separated include list and exclude CRs managed by dedicated operators.
The operator also uses per-CR `coordination.k8s.io/Lease` ownership claims to
prevent duplicate writes. Treat the claim as the safety rail and `watch.names`
as the intended management boundary.

## Leader Election

The operator binary default remains the stable built-in lease ID, but this
chart injects a release-scoped `--leader-election-id` by default:

```yaml
leaderElectionId: "" # defaults to the chart fullname
```

This prevents lease collisions when multiple operator releases run in the same
namespace.

## Ownership Claims

Each `PgBouncerAurora` CR gets a claim Lease named `pgba-claim-<cr-name>`.
The operator ID defaults to the detected Kubernetes Deployment identity through
`POD_NAME` and `POD_NAMESPACE`; set `operatorId` only when you need an explicit
override. Claim heartbeat settings are controlled by
`controller.operatorClaimTTL` and `controller.operatorClaimRenewInterval`.

For handoff, stop or exclude the old operator and delete the claim Lease:

```bash
kubectl -n <namespace> delete lease pgba-claim-<cr-name>
```

## Values

| Value | Default | Description |
|---|---|---|
| `replicaCount` | `2` | Number of operator replicas. Leader election is enabled by default. |
| `image.repository` | `quay.io/case-88/pgbouncer-aurora-operator` | Operator image repository. |
| `image.tag` | `""` | Operator image tag. Empty uses Chart.yaml `appVersion`. |
| `leaderElectionId` | `""` | Lease name for leader election. Empty uses the chart fullname. |
| `operatorId` | `""` | Optional identity for CR ownership claims. Empty uses Deployment auto-detection. |
| `serviceAccount.annotations` | `{}` | ServiceAccount annotations, for example IRSA. |
| `watch.namespace` | `""` | Namespace to watch. Empty uses the release namespace. |
| `watch.names` | `"*"` | `*` or comma-separated `PgBouncerAurora` names to watch. |
| `aws.region` | `ap-northeast-2` | AWS region for RDS metadata lookup. |
| `aws.apiQPS` | `1` | Defensive AWS API limiter QPS. |
| `aws.apiBurst` | `1` | Defensive AWS API limiter burst. |
| `controller.maxConcurrentReconciles` | `64` | Maximum concurrent reconciles across CRs. |
| `controller.reconcileMinInterval` | `1s` | Per-CR heavy reconcile minimum interval. |
| `controller.rdsMetadataRefreshInterval` | `1m` | Shared RDS metadata refresh interval. |
| `controller.workersPerCR` | `10` | Maximum concurrent backend monitor probes per CR. |
| `controller.k8sApiTimeout` | `10s` | Timeout for short-lived Kubernetes API requests. |
| `controller.operatorClaimTTL` | `60s` | Lease duration for per-CR ownership claims. |
| `controller.operatorClaimRenewInterval` | `10s` | Renew interval for per-CR ownership claims. |
| `status.refreshMinInterval` | `5s` | Minimum `/status` snapshot refresh interval. |
| `status.recentWindow` | `1m` | Recent-change highlight window for `/status`. |
| `metrics.service.enabled` | `true` | Create the metrics and `/status` Service. |
| `networkPolicy.enabled` | `true` | Create the namespace-local NetworkPolicy. |
| `extraArgs` | `[]` | Additional manager args. |
| `extraEnv` | `[]` | Additional manager env entries. |
| `extraVolumeMounts` | `[]` | Additional manager container volume mounts. |
| `extraVolumes` | `[]` | Additional pod volumes. |

## Validation

```bash
helm lint charts/pgbouncer-aurora-operator
helm template pgbouncer-aurora-operator charts/pgbouncer-aurora-operator \
  --namespace pgbouncer-aurora
```
