# pgbouncer-aurora-operator

[![License](https://img.shields.io/github/license/case-88/pgbouncer-aurora-operator)](LICENSE)
[![Go](https://img.shields.io/badge/go-1.27-00ADD8?logo=go&logoColor=white)](go.mod)
[![Kubernetes](https://img.shields.io/badge/kubernetes-1.34%20API-326CE5?logo=kubernetes&logoColor=white)](#requirements)
[![Status](https://img.shields.io/badge/version-v0.3.0-blue)](#project-status)

`pgbouncer-aurora-operator` runs PgBouncer in front of **Aurora PostgreSQL** and keeps PgBouncer's backend hosts in step with the cluster's actual topology.

- **Stable endpoints.** Applications connect to fixed Writer and Reader Services. Backends change in place through PgBouncer's `RELOAD`, `PAUSE`/`RESUME` and `KILL_CLIENT`, without restarting Pods.
- **Follows Aurora.** Failovers, added or removed readers, and Blue/Green switchovers update the backend lists automatically.
- **Confirmed changes.** A change counts as done only when every PgBouncer Pod reports that it has loaded it.

> [!NOTE]
> **v0.3.0.** Covered by unit and envtest suites and exercised on one Aurora test cluster, but not yet used in production. Please validate it on a cluster shaped like yours before relying on it.

## Table of contents

- [Why it exists](#why-it-exists)
- [How it works](#how-it-works)
- [Limitations](#limitations)
- [Reference measurements](#reference-measurements)
- [Recommended settings](#recommended-settings)
- [Requirements](#requirements)
- [Installation](#installation)
- [Configuration](#configuration)
- [Observability](#observability)
- [Development](#development)
- [Project status](#project-status)
- [License](#license)

## Why it exists

PgBouncer in front of Aurora's DNS endpoints leaves three gaps:

1. **The reader endpoint does not spread a pool.** It picks one instance when the name is resolved, and long-lived pool connections stay there.
2. **Endpoint DNS lags behind failover.** Cached records can keep PgBouncer on the old writer.
3. **Instance endpoints need manual upkeep.** Listing them fixes the first two gaps, but every new reader, replaced instance or Blue/Green switchover then needs a configuration edit and a rollout.

The operator reads the topology from Aurora itself (`aurora_replica_status()`), builds explicit instance lists for the writer and reader pools, and applies them in place.

## How it works

The **Manager** is a controller that decides which Aurora instances each group of PgBouncer Pods points at. The **Agent** is a sidecar in every PgBouncer Pod that applies the decision.

```mermaid
flowchart LR
  subgraph Cluster[Kubernetes]
    CR[PgBouncerAurora]
    subgraph Manager[Manager · leader]
      Observe[observe<br/>SQL · RDS · metadata]
      Decide[control<br/>pure decision]
      Apply[apply<br/>Kubernetes writes]
    end
    CM[(Group ConfigMap<br/>hosts + config)]
    subgraph Pod[PgBouncer Pod]
      Agent[Agent sidecar]
      PGB[PgBouncer]
    end
    SvcW[Writer Service]
    SvcR[Reader Service]
  end
  Aurora[(Aurora PostgreSQL)]
  RDS[AWS RDS API]
  App[Applications]

  CR --> Decide
  Observe --> Decide --> Apply
  Apply --> CM
  Apply --> CR
  CM -- watch --> Agent
  Agent -- RELOAD · PAUSE · RESUME --> PGB
  Agent -. Ack annotation .-> Decide
  Observe --> Aurora
  Observe --> RDS
  App --> SvcW & SvcR --> PGB --> Aurora
```

The Manager works in *ticks*: every second, and every 100 ms during a failover or switchover.

| Step | Component | What happens |
|---|---|---|
| **Observe** | Manager (`internal/observe`) | Background workers run SQL discovery, probe each instance, poll the RDS API and read Blue/Green metadata. Each result is cached with the time it was taken. |
| **Decide** | Manager (`internal/control`) | A pure function turns the cached facts into the hosts each group publishes, how they are applied, which Pods get traffic, and the status. When a needed fact is missing or stale, the current hosts stay. |
| **Publish** | Manager (`internal/apply`) | The status is written first, conditional on the resource's `resourceVersion`; ConfigMaps, Deployments, Services and PodDisruptionBudgets are written only after that succeeds. |
| **Apply** | Agent (`internal/agent`) | The Agent watches its group's ConfigMap, renders `pgbouncer.ini`, runs the PgBouncer Admin commands, and writes an *Ack* to its Pod annotation. |

Each publication carries a *generation* number that grows with every change; an Ack names the generation the Agent applied. A safety *gate* stops changes while the spec is rejected, the Kubernetes state cannot be read, or the Agents speak a different *wire contract* (the Manager–Agent message format) without an approved upgrade. Observation and status updates continue, and a pending Blue/Green `RESUME` is still sent.

### Groups and Services

Each `PgBouncerAurora` (`<cr>` below) creates a fixed set of PgBouncer **groups**. A group is one Deployment, one ConfigMap and one Service, all named `<cr>-<group>`.

| Group | Backends | Notes |
|---|---|---|
| `writer` | The current writer | Always present. |
| `reader` | Every healthy reader | Falls back to the writer when no reader is healthy (`ReaderFallback` condition). Disable with `spec.pgbouncer.reader.enabled: false`. |
| `reader-<key>` | Readers filtered by `zone`, `include` and `exclude` | Up to four, under `spec.pgbouncer.additionalReaders`. No writer fallback. |

`<cr>-reader` is the **shared reader Service**: it selects the default `reader` group and every additional group with `inReaderService: true`, and is removed when no group joins it.

When none of a reader group's hosts is reachable, the operator sets `pgbouncer-aurora.io/traffic=false` on that group's running Pods so that Services skip them, unless every reader group is in that state. The Deployment template keeps `true`, so this never triggers a rollout.

### What the operator reacts to

| Event | Response |
|---|---|
| **Writer failover** | Publishes the new writer as soon as SQL discovery reports it as the only writer, unless a probe finds it read-only. Reader lists can grow but not shrink until the old writer returns, is confirmed gone, or 30 s pass. With `dropOldWriterConnections`, clients still on the old writer are disconnected after `RELOAD`. |
| **Reader added** | Joins after `healthyThreshold` successful probes spanning `healthyAfter`. |
| **Reader removed** | Leaves once SQL discovery no longer reports it. |
| **Reader failing** | Leaves after `unhealthyThreshold` failed probes spanning `unhealthyAfter`. |
| **Blue/Green switchover** | Points every group at green's IP addresses, pausing writes (`PAUSE`) until green accepts them, then returns to the original instance names once they resolve to green. If the switchover fails before that, the operator releases any pause (`RESUME`) and points back to blue. If `switchTimeout` passes after the IP switch, it resumes writes and keeps waiting for the original names (`HandoverStalled`). |
| **Spec change** | Merged and validated. A rejected spec closes the gate and reports `SpecAccepted=False`. |
| **Agent upgrade** | A new Agent image or wire contract rolls out after an approval: the cron window `spec.agent.upgradeWindow`, or each Manager leader start when it is empty. |

## Limitations

PgBouncer is a connection pooler, not a high-availability proxy. The operator changes where PgBouncer points; it cannot keep a connection alive across a database role change.

- **Failover interrupts in-flight work.** Open transactions fail when Aurora restarts instances to change the writer.
- **Applications must reconnect.** Retrying and choosing a role per query stay with the application and its driver. PgBouncer accepts logins itself, so a reconnect can succeed while the first query still fails.
- **Reads may go to the writer.** Without a healthy reader, the default reader group serves from the writer. Role-checking clients must accept a primary on read connections (pgjdbc: `targetServerType=preferSecondary` or `any`).
- **Write pauses are bounded.** The Manager sends `RESUME` at most `bluegreen.switchResumeTimeout` (default `30s`) after `PAUSE`; if it is unreachable, the Agent resumes on its own after `spec.agent.selfResumeAfter` (default `1m`).
- **One transition at a time.** While a Blue/Green switchover is open, writer failovers are not followed, and Agent upgrades, Pod reclaim and new reader groups wait. A switchover still waiting for the original names after `switchTimeout` reports `Ready=False` with reason `HandoverStalled`.

## Reference measurements

**Setup.** Aurora PostgreSQL 17.9 with 3 instances (1 writer, 2 readers, `db.t4g.medium`, two AZs), PgBouncer 1.25.2 with `server_login_retry = 1`, 2 writer and 4 reader PgBouncer Pods, and the operator on minikube. Eleven driver clients each held three connections to each Service; each connection probes its role every second and holds a 10-second transaction in turn. Connect timeout is 3 s, statement timeout 30 s, and any error discards the connection and retries after 1 s. **Recovery** is the time a connection spent failing (from each failure to the next successful query, summed); a writer query counts only when it reached the writer.

> These numbers come from one small test cluster and these clients. Your recovery depends on your pool, timeouts, validation, retry policy and workload.

**Writer failover.** Three forced failovers (`aws rds failover-db-cluster`; two cross-AZ, one same-AZ).

- The operator published the new writer, and every writer Pod acknowledged it, within about 2 s of Aurora's `Completed failover` event. Aurora restarted both the promoted replica and the old writer (RDS events `DB instance restarted`, `Restarting database as a reader`).
- Each affected writer connection failed once. Reader connections failed only on the promoted replica; 13 of them failed twice, about 5–10 s apart. Clients retrying every second reconnected two to four times per failover.

**Blue/Green switchover.** One `aws rds switchover-blue-green-deployment` (`--switchover-timeout 300`) with the default `bluegreen` settings (`suspendBlueWriteConnections` and `dropBlueConnections` on). Times from RDS events and the operator's published generations:

| Time (UTC) | Event |
|---|---|
| 06:30:09.4 | RDS: switchover started |
| 06:30:15 | Operator: writer paused (`PAUSE`), writer and readers pointed at the green IPs, clients on blue disconnected (`KILL_CLIENT`) |
| 06:30:17.4 | RDS: sequence sync completed |
| 06:30:18 | Operator: `RESUME` |
| 06:30:19.0 | RDS: green accepts reads and writes |
| 06:30:45–58 | RDS: switchover completed, instances renamed |
| 06:30:55 | Operator: original names (`pg-poc-1`, …) published again once they resolve to green and answer as green |

- Each interrupted connection failed once, between 06:30:14 and 06:30:20; none reached the old blue instance, and none failed again after the rename.
- Writes cannot resume before Aurora opens green for writes, so most of the writer recovery is Aurora's own switchover; the rest is the clients' 1-second retry.

**Results per client.** Average recovery of the connections that failed, with *affected* connections in parentheses: of 9 per client for failover (3 runs × 3), of 3 for Blue/Green.

| Client | Driver | Failover writer | Failover reader | Blue/Green writer | Blue/Green reader |
|---|---|---:|---:|---:|---:|
| `c-libpq` | libpq 15.20 | 4.2 s (6/9) | 2.5 s (4/9) | 5.1 s (3/3) | 1.1 s (3/3) |
| `go-libpq` | `lib/pq` 1.12.3 | 4.1 s (8/9) | 1.3 s (4/9) | 4.2 s (3/3) | 1.2 s (3/3) |
| `go-pgx` | `pgx/v5` 5.5.5 | 4.8 s (7/9) | 3.3 s (6/9) | 5.3 s (3/3) | 1.1 s (1/3) |
| `java-pgjdbc` | pgjdbc 42.7.7 | 4.6 s (7/9) | 2.3 s (7/9) | 5.5 s (2/3) | 1.2 s (3/3) |
| `node-pg` | `pg` 8.23.1 | 4.4 s (9/9) | 2.1 s (7/9) | 4.6 s (3/3) | 1.1 s (3/3) |
| `node-pg-native` | `pg-native` 3.9.1 | 3.7 s (8/9) | 1.3 s (5/9) | 5.2 s (3/3) | 1.1 s (3/3) |
| `php-pgsql` | PHP 8.2.36 `pgsql` | 3.9 s (8/9) | 1.5 s (5/9) | 4.8 s (3/3) | 1.1 s (3/3) |
| `python-asyncpg` | asyncpg 0.32.0 | 3.8 s (9/9) | 1.5 s (3/9) | 4.4 s (3/3) | 1.1 s (3/3) |
| `python-psycopg3` | psycopg 3.3.10 | 3.8 s (9/9) | 1.9 s (6/9) | 4.2 s (3/3) | 1.1 s (3/3) |
| `ruby-pg` | `pg` 1.7.1 | 3.6 s (8/9) | 1.3 s (5/9) | 3.8 s (3/3) | 1.1 s (3/3) |
| `rust-tokio-postgres` | tokio-postgres 0.7.18 | 4.6 s (9/9) | 2.2 s (8/9) | 4.8 s (2/3) | 1.1 s (3/3) |
| **All clients** | | **4.1 s** (median 4.3, worst 5.9) | **2.0 s** (median 1.4, worst 6.1) | **4.7 s** (worst 5.6; 31/33) | **1.1 s** (worst 1.3; 31/33) |

## Recommended settings

**Applications** (starting points; tune them for your workload):

- **Pool:** validate or keep connections alive so closed ones are discarded before use, cap their lifetime (around 15 minutes), keep idle timeouts shorter than any server-side idle cleanup, and keep `application instances × pool size` well below PgBouncer's `max_client_conn`.
- **Timeouts and retries:** a 2–3 second login timeout so a brief database pause fails fast, a short backoff when acquiring a connection, and transaction retries only when the transaction is idempotent.

**PgBouncer:** set `server_login_retry: "1"` under `spec.pgbouncer.config.pgbouncer`, as in [`deploy/example-cr.yaml`](deploy/example-cr.yaml). After a failed server login, PgBouncer waits this many seconds before retrying, and a `RELOAD` that changes the host does not reset the wait. With the default `15`, writes stayed blocked for about 16 s after a failover in testing, although the new writer was published within 4 s. The operator does not change PgBouncer defaults on its own.

## Requirements

| Component | Requirement | Notes |
|---|---|---|
| Kubernetes | 1.34 | Built with `client-go` v0.34 and `controller-runtime` v0.22; tested against a 1.34.1 API server (envtest). Older versions are untested. |
| Aurora PostgreSQL | `aurora_replica_status()`, `aurora_db_instance_identifier()` | Discovery reads the topology with the first; probes check each instance's identity with the second. |
| PgBouncer | 1.25.0 or later (tested with 1.25.2) | The Agent checks `SHOW VERSION` and does not acknowledge on older releases, which can report a successful `RELOAD` after failing to load the file. Pin the image by digest. |
| AWS IAM | `rds:DescribeDBClusters`, `rds:DescribeDBInstances`, `rds:DescribeBlueGreenDeployments` | See [`deploy/iam-policy.json`](deploy/iam-policy.json); IRSA is recommended on EKS. RDS API failures do not stop SQL discovery. |
| Network | Manager and PgBouncer Pods reach Aurora | `sslMode` defaults to `require`. The image's AWS RDS CA bundle (`PGSSLROOTCERT`) is used only with `verify-ca` or `verify-full`. |
| Build | Go 1.27.2, Docker Buildx | `controller-gen` and `setup-envtest` are pinned as Go tools in `go.mod`. `make helm-check` needs Helm 4 and yq v4. |

## Installation

One image contains both binaries, `/manager` and `/agent`. Release tags publish the image to `quay.io/case-88/pgbouncer-aurora-operator` and the charts to `oci://quay.io/case-88/charts`; v0.3.0 is not published yet, so build the image and install from a checkout.

### Install with manifests

```bash
# 1. Build and push the image for linux/amd64 and linux/arm64 (PLATFORMS overrides the list)
make image-push IMAGE=quay.io/case-88/pgbouncer-aurora-operator:<tag>

# 2. Install the CRD (server-side: it is too large for client-side apply) and the Manager.
#    `make deploy-manifests IMAGE=…` runs the same two commands.
kubectl apply --server-side -f deploy/crd.yaml
sed 's#image: IMAGE#image: quay.io/case-88/pgbouncer-aurora-operator:<tag>#' deploy/manager.yaml | kubectl apply -f -

# 3. Grant the Agent permissions in every namespace that holds a PgBouncerAurora
kubectl -n db apply -f deploy/agent-rbac.yaml

# 4. Create the Secrets
kubectl -n db create secret generic orders-manager \
  --from-literal=admin_username=pgbouncer_admin --from-literal=admin_password='…' \
  --from-literal=stats_username=pgbouncer_stats --from-literal=stats_password='…'
kubectl -n db create secret generic orders-user --from-file=userlist.txt

# 5. Create the resource (edit the images, cluster name and endpoint domain first) and check its conditions
kubectl apply -f deploy/example-cr.yaml
kubectl -n db get pgbounceraurora orders -o jsonpath='{.status.conditions}' | jq
```

- **The Manager install** creates the `pgbouncer-aurora-system` namespace, the Manager's RBAC, a two-replica Manager Deployment with leader election (Pod Security Standards `restricted`), and a PodDisruptionBudget that keeps one replica available.
- **The Agent RBAC** lets the Agent `get`/`watch` ConfigMaps and `get`/`patch` Pods in its namespace. It cannot read Secrets through the API.
- **Connect applications** to `<cr>-writer` for writes and `<cr>-reader` for reads (port `spec.services.*.port`, default `6432`), for example `postgresql://orders-writer.db.svc.cluster.local:6432/app`.

**Optional: restrict Agent Pod patches.** RBAC lets the Agent patch any Pod in its namespace. `deploy/agent-admission-policy.yaml` (Kubernetes 1.30+) limits it to `pgbouncer-aurora.io/` annotations on its own Pod, which it identifies from the Pod name that the API server attaches to Pod-bound tokens such as the default projected token. With a legacy Secret token or a manually issued token, every Agent patch is denied and no Pod can record its Ack. After `kubectl apply -f deploy/agent-admission-policy.yaml`, confirm that each Agent Pod's `pgbouncer-aurora.io/ack` annotation keeps updating.

### Install with Helm

A cluster runs one release each of the CRD and operator charts, and one instance release per Aurora cluster ([`charts/`](charts/)).

| Chart | Installs |
|---|---|
| `pgbouncer-aurora-crds` | The CRD, as a regular template so that `helm upgrade` updates the schema. Kept on `helm uninstall` (`resourcePolicy.keep: true`). |
| `pgbouncer-aurora-operator` | The Manager: ServiceAccount, ClusterRole and binding, Deployment (2 replicas, leader election), PodDisruptionBudget. `agentAdmissionPolicy.enabled=true` adds the optional Agent admission policy, which needs Pod-bound Agent tokens. |
| `pgbouncer-aurora` | One `PgBouncerAurora`, its Secrets, and the Agent ServiceAccount and Role of its namespace. |

```bash
CHARTS=charts            # once published: oci://quay.io/case-88/charts with --version <chart version>
OPERATOR_NS=pgbouncer-aurora-system

# 1. CRD
helm upgrade --install pgbouncer-aurora-crds ${CHARTS}/pgbouncer-aurora-crds

# 2. Operator; the IAM role needs the three rds:Describe* permissions in deploy/iam-policy.json
helm upgrade --install pgbouncer-aurora-operator ${CHARTS}/pgbouncer-aurora-operator \
  --namespace ${OPERATOR_NS} --create-namespace \
  --set image.tag=<tag> \
  --set-string serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::<account>:role/<role>

# 3. One release per Aurora cluster
helm upgrade --install orders ${CHARTS}/pgbouncer-aurora --namespace db --create-namespace -f orders-values.yaml
```

Manager flags go under the operator chart's `args` as `name: value` (for example `--set args.workers=8`); the chart rejects unknown flags. In the instance chart, `spec` takes the resource's `spec` fields, described under Configuration, and the chart fills in `spec.secrets`:

```yaml
# orders-values.yaml
secrets:
  manager:
    source: existing          # Secret orders-manager, created beforehand
  user:
    source: existing          # Secret orders-user, holding userlist.txt
spec:
  discovery:
    clusterName: orders-aurora
    endpointDomain: abc123.ap-northeast-2.rds.amazonaws.com
  pgbouncer:
    image: ghcr.io/cloudnative-pg/pgbouncer:1.25.2
    config:
      pgbouncer:
        pool_mode: transaction
        server_login_retry: "1"
      databases:
        "*": {}
```

Each Secret (`secrets.manager`, `secrets.user`) takes a `source`:

- **`existing`** (default, recommended for production): managed outside the chart and named `<cr>-manager` / `<cr>-user` unless `secrets.<secret>.name` is set; `<cr>` defaults to the release name.
- **`create`**: created from `data` (manager: `admin_username`, `admin_password`, `stats_username`, `stats_password`) or `userlist`. The values are stored in your values files and the release history, so use it for development only.
- **`externalSecret`**: rendered as an external-secrets.io `ExternalSecret` from `remoteRefs` / `remoteRef` and `externalSecret.secretStoreRef`.
- **`none`** (user Secret only): no userlist; only the manager accounts can log in.

Examples for `existing`, `create` and `externalSecret` are in [`charts/pgbouncer-aurora/ci/`](charts/pgbouncer-aurora/ci/). Releases in one namespace share the Agent ServiceAccount: set `agentRBAC.create=true` in exactly one of them and keep it installed while the others exist.

- **Upgrade** in installation order: the CRD chart, the operator (`--reuse-values`), then each instance.
- **Uninstall** in reverse order. The CRD stays unless `resourcePolicy.keep=false` is set first; deleting it deletes every `PgBouncerAurora` and the objects created for them.
- **Moving from the manifests:** Helm refuses objects applied from `deploy/`. Adopt them with `--take-ownership` (Helm 3.17+) on the first install of each chart, or delete them first.

## Configuration

A complete example is in [`deploy/example-cr.yaml`](deploy/example-cr.yaml). Defaults come from the CRD.

### `spec.discovery`

| Field | Default | Description |
|---|---|---|
| `clusterName` | — | Aurora cluster identifier. Cluster endpoints are `<clusterName>.cluster[-ro]-<endpointDomain>`, instance endpoints `<instance>.<endpointDomain>`. |
| `endpointDomain` | — | For example `abc123.ap-northeast-2.rds.amazonaws.com`. |
| `port` | `5432` | Aurora port. |
| `database` | `postgres` | Database used for discovery and probes. |
| `sslMode` | `require` | TLS mode of the Manager's connections. While a Blue/Green deployment is tracked, `verify-ca`/`verify-full` drop to `require`, and PgBouncer's `server_tls_sslmode` is set to `require`. |

### `spec.pgbouncer`

| Field | Default | Description |
|---|---|---|
| `image` | — | PgBouncer image, 1.25.0 or later. |
| `config.pgbouncer` / `databases` / `users` | — | The three INI sections; `[databases]` needs at least one entry. Keys the operator controls are rejected (`auth_file`, `conffile`, `load_balance_hosts`, `server_round_robin`, and each database's `host`, `port` and `load_balance_hosts`), as are malformed values such as a `listen_port` that is not a plain decimal, or line breaks and NUL. |
| `replicas`, `resources`, `affinity`, `tolerations`, `nodeSelector`, probes, `env`, `volumes`, `sidecars`, … | `replicas: 1` | Workload settings shared by every group. |
| `podDisruptionBudget` | — | One PodDisruptionBudget per group when set. |
| `writer`, `reader` | — | Per-group overrides (`config`, `replicas`, `resources`, …). `reader.enabled` (default `true`) turns the default reader group on or off. |
| `additionalReaders.<key>` | — | Up to four extra reader groups: `zone`, `include`, `exclude`, `inReaderService` (default `false`) and workload overrides. They use the reader group's PgBouncer configuration. Keys are RFC 1123 labels other than `writer` and `reader`. |
| `zoneNodeLabel` | `topology.kubernetes.io/zone` | Node label used to place zone-pinned groups. |

### `spec.services`

`writer` and `reader` take the standard Service settings: `type` (`ClusterIP`, `NodePort` or `LoadBalancer`; default `ClusterIP`), `port` (default `6432`), labels and annotations, node ports, traffic policies, session affinity and load-balancer options. Only `reader` accepts `trafficDistribution: PreferSameZone` (not with `internalTrafficPolicy: Local`). The `reader` settings apply to the shared reader Service and to each additional group's Service, but a fixed `nodePort` or `healthCheckNodePort` only to the shared one.

### `spec.topologyPolicy`

| Field | Default | Description |
|---|---|---|
| `unhealthyThreshold` / `unhealthyAfter` | `3` / `5s` | Consecutive failed probes, and the minimum time they span, before a reader leaves a list. |
| `healthyThreshold` / `healthyAfter` | `2` / `5s` | Consecutive successful probes, and the minimum time they span, before a reader joins or returns. |
| `missingThreshold` / `missingAfter` | `3` / `30s` | Discovery rounds, and the minimum time, an instance must be absent before probing stops. |
| `writerIsAlsoReader` | `false` | Also list the writer in the default reader group while healthy readers exist. |
| `dropOldWriterConnections` | `false` | After a failover, disconnect clients still on the old writer (`KILL_CLIENT`). |
| `bluegreen.enabled` | `true` | Track Blue/Green deployments of this cluster. |
| `bluegreen.switchTimeout` | `2m` | Time allowed for a switchover. Before the IP switch, expiry keeps blue; after it, writes resume and `HandoverStalled` is reported until the original names return. |
| `bluegreen.switchResumeTimeout` | `30s` | Longest time writes stay paused before `RESUME`. |
| `bluegreen.suspendBlueWriteConnections` | `true` | Pause writes (`PAUSE`) while green does not accept writes yet. |
| `bluegreen.dropBlueConnections` | `true` | Disconnect clients still on blue after the hosts change (`KILL_CLIENT`). |

### `spec.agent`

| Field | Default | Description |
|---|---|---|
| `image` | Manager image | Agent image. Empty means the leading Manager's image at approval time. |
| `imagePullPolicy`, `resources` | — | Applied to the Agent's init container and sidecar. |
| `logFormat` | `plain` | `plain` or `json`. |
| `upgradePolicy` | `rollout` | After an approval, `rollout` updates every group at once, `smart` one group at a time (readers first, writer last), `none` never. A wire-contract change always moves one group at a time. |
| `upgradeWindow` | — | Cron expression that approves upgrades (`0 3 * * *`, `CRON_TZ=Asia/Seoul 0 3 * * *`, `@daily`; `@every` is rejected). Empty means one approval each time a Manager becomes leader. |
| `selfResumeAfter` | `1m` | The Agent sends `RESUME` on its own if a pause lasts this long. Must exceed `bluegreen.switchResumeTimeout`. |
| `podReclaimTimeout` | `5m` | A Pod that has not acknowledged the current configuration for this long is deleted. |

### Secrets

| Secret | Keys | Used by |
|---|---|---|
| `spec.secrets.manager` | `admin_username`, `admin_password`, `stats_username`, `stats_password` | The Manager logs in to Aurora with `admin_*` for discovery and probes. The Agent mounts the Secret to reach PgBouncer's Admin console. |
| `spec.secrets.user` (optional) | `userlist.txt` | Rendered into PgBouncer's `auth_file`. Without it, only the manager accounts can log in. |

### Manager flags

| Flag | Default | Description |
|---|---|---|
| `--watch-namespace` / `--watch-names` | all / all | Namespace and resource names (comma-separated) to manage. |
| `--leader-elect` | `true` | Only the elected replica makes changes. |
| `--workers` | `4` | Resources reconciled concurrently. |
| `--reconcile-interval` / `--reconcile-fast-interval` | `1s` / `100ms` | Tick interval: normal / during a failover or switchover. |
| `--discovery-interval` | `3s` | SQL discovery cadence. |
| `--monitor-interval` / `--monitor-prepared-interval` / `--monitor-fast-interval` | `10s` / `1s` / `100ms` | Probe cadence: normal / Blue/Green deployment prepared / during a failover or switchover. |
| `--postgres-timeout` | `1.5s` | Time limit for one observation round. |
| `--rds-api-region` / `--rds-api-interval` | SDK default / `5m` | RDS API region and polling cadence. |
| `--metrics-bind-address` / `--health-probe-bind-address` | `:8080` / `:8081` | Metrics and `/status`; `/healthz` and `/readyz`. |
| `--log-format` | `plain` | `plain` or `json`. |

`/manager --help` lists every flag, including the Blue/Green metadata, RDS rate-limit and status-refresh settings.

## Observability

**Conditions.** Every resource reports five conditions.

| Condition | `True` when |
|---|---|
| `Ready` | Every Pod has acknowledged the current configuration. Otherwise the reason is `PendingAck` (not yet acknowledged), `EvidenceUnknown` (a needed fact is missing or stale), `ContractMismatch` (an Agent speaks a different wire contract), `SelfResumed` (an Agent resumed on its own) or `HandoverStalled` (a Blue/Green switchover passed `switchTimeout` before returning to the original names). |
| `SpecAccepted` | The spec merged and validated. Otherwise `SpecRejected` lists every violation. |
| `AgentCompatible` | Every running Agent speaks the current wire contract. |
| `ReaderFallback` | The default reader group is serving from the writer. |
| `Transitioning` | A writer change or Blue/Green switchover is in progress. |

**Status fields.** `status.transition` holds the active writer change or switchover, `status.collect` the last Agent approval and rollout, and `status.report` what each group publishes and which Pods acknowledged it. `status.report.gate` and `gateReasons` show whether the safety gate is stopping changes, and why.

**Status screen.** Every Manager replica, leader or not, serves a snapshot of all managed resources and their Agent annotations. It returns `503` until the first snapshot. It shows resource, instance and Pod names, so do not expose it through a Service or Ingress.

```bash
kubectl -n pgbouncer-aurora-system port-forward deploy/pgbouncer-aurora-operator 8080:8080
curl -s localhost:8080/status | jq '.TakenAt, (.Items | length)'
```

**Events.** Condition changes, gate reason changes, invalid `upgradeWindow` expressions, removal of the shared reader Service and recovered tick panics are recorded as Kubernetes events.

## Development

```bash
make build            # bin/manager and bin/agent
make test             # go vet and go test -race, with envtest
make check-generated  # regenerate deepcopy code and the CRD (and its chart copy); fail if they differ from the commit
make helm-check       # lint the charts and compare their default render with deploy/
make image IMAGE=… PLATFORM=linux/arm64   # single-platform image in the local Docker daemon
```

The live test harness for a dedicated Aurora cluster is in [`test/live/`](test/live/README.md) (in Korean).

## Project status

| Area | Verified by |
|---|---|
| Decision logic (writer change, reader lists, Blue/Green, Agent rollout) | Unit tests with `-race` |
| Kubernetes writes (status commit, publication, workloads, traffic label, group deletion, cutover, Pod reclaim) | envtest against a 1.34.1 API server |
| Agent apply sequences (`PAUSE`/`RELOAD`/`KILL_CLIENT`/`RESUME`, self-resume) | Tests against a fake PgBouncer Admin console on a Unix socket |
| Build, generated files, image, charts | CI: `make test`, `make check-generated`, multi-platform image build, `make helm-check` |
| End-to-end | minikube with a 3-instance Aurora PostgreSQL 17.9 test cluster: failover, reader add and delete, Blue/Green switchover |
| Production use | None yet |

## License

[ISC](LICENSE)
