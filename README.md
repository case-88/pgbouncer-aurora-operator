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
- [Operating recommendations and limitations](#operating-recommendations-and-limitations)
- [Reference measurements](#reference-measurements)
- [Recommended settings](#recommended-settings)
  - [Application settings](#application-settings)
  - [Connecting applications](#connecting-applications)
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

## Operating recommendations and limitations

The operator detects topology changes and updates where connections go, and it tries to keep client connections alive where it can. Its scope is as follows.

### High availability

PgBouncer is a lightweight connection pooler, not a high-availability proxy that preserves connections, and this operator does not change that. Instead it detects Aurora role changes quickly and keeps the fixed writer and reader Service addresses leading to the right instances.

> [!NOTE]
> An Aurora failover or Blue/Green switchover restarts instances and closes their connections. Active transactions always fail, and no proxy can avoid that interruption. Aurora instances can also stop without notice because of host failures, hardware replacement or zone outages. Applications must tolerate these interruptions whatever the cause.

- **Writer change:** on a failover the operator changes the writer PgBouncer's host with `RELOAD`. With `pool_mode = transaction`, a transaction already running finishes on its current server connection, which is then closed, while new transactions go to the new writer. With `dropOldWriterConnections: true`, clients still on the old writer are disconnected (`KILL_CLIENT`).
- **Multiple PgBouncer Pods:** run at least two replicas per group so there is no window without a Pod to connect to. Deployments use the RollingUpdate strategy, and a PodDisruptionBudget (`spec.pgbouncer.podDisruptionBudget`) keeps Pods available during node maintenance.
- **Reader fallback is built in:** availability comes first, so when no reader is healthy the default reader group serves from the writer. This cannot be turned off. Applications with a role check should use `targetServerType=preferSecondary` or `any` on read connections. It matters most on a two-instance cluster (one writer, one reader).
- **Blue/Green switchover:** when a Blue/Green deployment appears, the operator prepares for the switch. As soon as the switchover starts, every PgBouncer is pointed at the green instances, briefly paused with `PAUSE` and resumed (at most `bluegreen.switchResumeTimeout`, default `30s`; the Agent resumes on its own after `spec.agent.selfResumeAfter`, default `1m`). While a switchover is open, writer failovers are not followed, and Agent upgrades, Pod reclaim and new reader groups wait.

If you need failover that fully preserves existing connections, consider a layer built for that purpose, such as RDS Proxy, Pgpool-II or PgCat.

### What the application is responsible for

Detecting disconnects, reconnecting, retrying, and choosing which role (writer or reader) to use stay with the application. High availability, zero-downtime failover, in-flight transaction recovery and query-time role selection are outside this project's scope.

The operator updates Kubernetes Services and PgBouncer configuration when the topology changes; it does not move established application-to-PgBouncer connections to another Pod. An existing connection keeps using its PgBouncer process until the application or PgBouncer closes it, or until that Pod is drained and terminated; how long that takes depends on PgBouncer's shutdown and `spec.pgbouncer.terminationGracePeriodSeconds` (default 30). PgBouncer accepts logins itself, so a reconnect can succeed while the first query still fails until the new path is ready.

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

### Blue/Green without the fast-switchover function

A second switchover ran on Aurora PostgreSQL 16.8, which does not provide `get_blue_green_fast_switchover_metadata()`. The operator then detects the switch from RDS and its own probes, and moves PgBouncer without `PAUSE`. Same clients, one run.

| Phase | Time |
|---|---:|
| Aurora: first client failure → green accepts writes | about 22 s |
| Operator: green accepts writes → writer moved to green | about 2 s |
| Writer recovery, average (worst) | 23.6 s (24.6 s); 29 of 33 connections |
| Reader recovery, average (worst) | 18.2 s (19.1 s); 33 of 33 connections |

Most of the interruption is Aurora's own switchover, which took about 26 s from start to sequence sync on 16.8, compared with about 8 s on 17.9 above. From one run each, the engine version and the switchover path cannot be told apart.

## Recommended settings

### Application settings

> Conservative starting points. The right values depend on your driver, pool, workload and timeout policies; tune them from what you observe.

| Item | Recommendation |
|---|---|
| Connection validation / keepalive | Use your driver's or pool's validation, keepalive or ping. If you split writer and reader connections, consider a role check such as `targetServerType`. |
| Idle connection check | Validate idle pooled connections periodically, so connections closed by the server or network are discarded before the application gets them. |
| Maximum connection lifetime | Keep it finite (for example, about 15 minutes) and reopen connections after they return to the pool. |
| Idle timeout | Shorter than any server-side idle cleanup such as `idle_session_timeout` (for example, 10–15 minutes). |
| Reconnect / retry | Short backoff retries on connection-acquisition failures. Retry transactions automatically only when they are idempotent. |
| Pool size | Fixed and finite. `application instances × pool size` should stay well below PgBouncer's `max_client_conn`. |
| DNS cache TTL | No infinite DNS caching; keep the TTL short (about 30 seconds or less). |
| Connection / login timeout | Short (for example, 2–3 seconds), so a brief database pause fails fast and the application recovers quickly. |

### Connecting applications

The operator creates two fixed Services per resource, `<cr>-writer` and `<cr>-reader`, on port `6432` (`spec.services.*.port`). Their names never change; the operator moves what is behind them.

**Option 1 — separate writer and reader datasources (simplest)**

```text
# read-write datasource
postgresql://orders-writer.db.svc.cluster.local:6432/app
# read-only datasource
postgresql://orders-reader.db.svc.cluster.local:6432/app
```

- Natural fit when the application already splits read and write datasources. No driver host-list or `targetServerType` support is needed.
- After a failover the writer Service leads to the new writer, so the address stays the same.

**Option 2 — both Services as a host-list with a role check**

```text
postgresql://orders-writer.db.svc.cluster.local:6432,orders-reader.db.svc.cluster.local:6432/app?targetServerType=primary
```

- The driver picks the Service whose role matches when it opens a connection. Use `primary` for writes, and `preferSecondary` or `any` for reads, so the reader fallback to the writer stays usable while no reader is healthy.

**Option 3 — additional reader group Services as a host-list**

```text
postgresql://orders-reader-zone-a.db.svc.cluster.local:6432,orders-reader-zone-c.db.svc.cluster.local:6432/app?targetServerType=preferSecondary
```

- Each additional reader group (`spec.pgbouncer.additionalReaders.<key>`) has its own Service, `<cr>-reader-<key>`. Listing them lets the driver walk the groups, for example to prefer readers in the application's zone.
- **Groups do not follow scale-out on their own:** a new reader joins a group only if it matches the group's `zone`, `include` and `exclude`. Options 1 and 2 follow every topology change automatically.

> Connect to PgBouncer's port (`listen_port`, `6432` by default), not Aurora's (`5432`).

### PgBouncer settings

Set `server_login_retry: "1"` under `spec.pgbouncer.config.pgbouncer`, as in [`deploy/example-cr.yaml`](deploy/example-cr.yaml). After a failed server login, PgBouncer waits this many seconds before retrying, and a `RELOAD` that changes the host does not reset the wait. With the default `15`, writes stayed blocked for about 16 s after a failover in testing, although the new writer was published within 4 s. The operator does not change PgBouncer defaults on its own.

### Reference: AWS fast failover best practices

The application settings above follow [Best practices with Amazon Aurora PostgreSQL fast failover](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraPostgreSQL.BestPractices.FastFailover.html). Its main recommendations:

- Aggressive timeouts: `loginTimeout=2`, `connectTimeout=2`, `cancelSignalTimeout=1`, and a low `socketTimeout` for short queries.
- `tcpKeepAlive=true`, and `loadBalanceHosts=true` with a host-list.
- DNS TTL under 30 seconds (JVM: `networkaddress.cache.ttl=1`, `networkaddress.cache.negative.ttl=3`).
- The target role through `targetServerType` (`primary`, `secondary`, `preferSecondary`, `any`).

AWS suggests listing individual instances in a host-list for the fastest failover, at the cost of updating the list by hand on every topology change. The writer and reader Services make that update automatic.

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

Three charts are published to `oci://quay.io/case-88/charts`. A cluster runs one CRD release and one operator release, plus one instance release per Aurora cluster.

| Chart | Installs |
|---|---|
| `pgbouncer-aurora-crds` | The `PgBouncerAurora` CRD. Kept on `helm uninstall` (`resourcePolicy.keep: true`). |
| `pgbouncer-aurora-operator` | The Manager: ServiceAccount, ClusterRole and binding, Deployment (2 replicas, leader election), PodDisruptionBudget. |
| `pgbouncer-aurora` | One `PgBouncerAurora`, optionally its Secrets, and the Agent ServiceAccount and Role of its namespace. |

```bash
HELM_CHART_REPO=oci://quay.io/case-88/charts
HELM_CHART_VERSION=0.3.0
OPERATOR_NS=pgbouncer-aurora-system
NAMESPACE=db
```

**1. CRD**

```bash
helm upgrade --install pgbouncer-aurora-crds ${HELM_CHART_REPO}/pgbouncer-aurora-crds \
  --version ${HELM_CHART_VERSION}
```

**2. Operator** — the image defaults to `quay.io/case-88/pgbouncer-aurora-operator:v0.3.0`. The IAM role needs the three `rds:Describe*` permissions in [`deploy/iam-policy.json`](deploy/iam-policy.json).

```bash
helm upgrade --install pgbouncer-aurora-operator ${HELM_CHART_REPO}/pgbouncer-aurora-operator \
  --version ${HELM_CHART_VERSION} --namespace ${OPERATOR_NS} --create-namespace \
  --set-string serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::<account>:role/<role>
```

Manager flags go under `args` as `name: value`, for example `--set args.workers=8`; the chart rejects unknown flags.

**3. Secrets** — by default the instance chart uses existing Secrets named `<release>-manager` and `<release>-user`:

```bash
kubectl create namespace ${NAMESPACE}
kubectl -n ${NAMESPACE} create secret generic orders-manager \
  --from-literal=admin_username=<db user> --from-literal=admin_password=<db password> \
  --from-literal=stats_username=<stats user> --from-literal=stats_password=<stats password>
kubectl -n ${NAMESPACE} create secret generic orders-user --from-file=userlist.txt
```

**4. One release per Aurora cluster**

```bash
helm upgrade --install orders ${HELM_CHART_REPO}/pgbouncer-aurora \
  --version ${HELM_CHART_VERSION} --namespace ${NAMESPACE} \
  --set spec.discovery.clusterName=orders-aurora \
  --set spec.discovery.endpointDomain=abc123.ap-northeast-2.rds.amazonaws.com \
  --set spec.pgbouncer.image=ghcr.io/cloudnative-pg/pgbouncer:1.25.2
```

For anything beyond a few fields, use a values file. `spec` takes the resource's `spec` exactly as described under [Configuration](#configuration); the chart fills in `spec.secrets`:

```yaml
# orders-values.yaml
spec:
  discovery:
    clusterName: orders-aurora
    endpointDomain: abc123.ap-northeast-2.rds.amazonaws.com
  pgbouncer:
    image: ghcr.io/cloudnative-pg/pgbouncer:1.25.2
    replicas: 2
    config:
      pgbouncer:
        pool_mode: transaction
        max_client_conn: "2000"
        server_login_retry: "1"
  services:
    writer:
      type: ClusterIP
    reader:
      type: ClusterIP
```

```bash
helm upgrade --install orders ${HELM_CHART_REPO}/pgbouncer-aurora \
  --version ${HELM_CHART_VERSION} --namespace ${NAMESPACE} -f orders-values.yaml
```

To source the Secrets from external-secrets.io instead of creating them by hand:

```yaml
secrets:
  manager:
    source: externalSecret
    remoteRefs:
      admin_username: { key: db/pgbouncer/orders, property: admin_username }
      admin_password: { key: db/pgbouncer/orders, property: admin_password }
      stats_username: { key: db/pgbouncer/orders, property: stats_username }
      stats_password: { key: db/pgbouncer/orders, property: stats_password }
  user:
    source: externalSecret
    remoteRef: { key: db/pgbouncer/orders-userlist }
externalSecret:
  secretStoreRef:
    name: aws-secrets-manager
    kind: ClusterSecretStore
```

Each Secret's `source` is one of:

- **`existing`** (default, recommended for production): created outside the chart. Override the name with `secrets.<manager|user>.name`.
- **`create`**: created from `secrets.manager.data` or `secrets.user.userlist`. The values end up in your values files and the release history, so use it for development only.
- **`externalSecret`**: rendered as an `ExternalSecret`, as above.
- **`none`** (user Secret only): no userlist; only the manager accounts can log in.

More examples are in [`charts/pgbouncer-aurora/ci/`](charts/pgbouncer-aurora/ci/). Releases in one namespace share the Agent ServiceAccount: keep `agentRBAC.create=true` in exactly one of them (`--set agentRBAC.create=false` on the others).

**5. Verify**

```bash
kubectl -n ${NAMESPACE} get pgbouncerauroras
kubectl -n ${NAMESPACE} get pods,svc -l app.kubernetes.io/managed-by=pgbouncer-aurora-operator
```

The `Ready` column turns `True` once every PgBouncer Pod has applied the published configuration. Point applications at `orders-writer` and `orders-reader` on port `6432`.

**Upgrade** in the same order:

```bash
helm upgrade pgbouncer-aurora-crds ${HELM_CHART_REPO}/pgbouncer-aurora-crds --version <new version>
helm upgrade pgbouncer-aurora-operator ${HELM_CHART_REPO}/pgbouncer-aurora-operator \
  --version <new version> --namespace ${OPERATOR_NS} --reuse-values
helm upgrade orders ${HELM_CHART_REPO}/pgbouncer-aurora --version <new version> --namespace ${NAMESPACE} --reuse-values
```

**Uninstall** in reverse order. The CRD stays unless `resourcePolicy.keep=false` is set first; deleting it deletes every `PgBouncerAurora` and the objects created for them.

```bash
helm uninstall orders --namespace ${NAMESPACE}
helm uninstall pgbouncer-aurora-operator --namespace ${OPERATOR_NS}
helm uninstall pgbouncer-aurora-crds
```

**Moving from the manifests:** Helm refuses objects applied from `deploy/`. Adopt them with `--take-ownership` (Helm 3.17+) on the first install of each chart, or delete them first. The optional Agent admission policy is `agentAdmissionPolicy.enabled=true` on the operator chart; it needs Pod-bound Agent tokens.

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
