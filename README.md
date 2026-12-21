# pgbouncer-aurora-operator

[![License](https://img.shields.io/github/license/case-88/pgbouncer-aurora-operator)](LICENSE)
[![Go](https://img.shields.io/badge/go-1.27-00ADD8?logo=go&logoColor=white)](go.mod)
[![Kubernetes](https://img.shields.io/badge/kubernetes-1.34%20API-326CE5?logo=kubernetes&logoColor=white)](#requirements)
[![Status](https://img.shields.io/badge/version-v0.3.1-blue)](#project-status)

`pgbouncer-aurora-operator` runs PgBouncer in front of **Aurora PostgreSQL** and keeps PgBouncer's backend hosts in step with the cluster's actual topology.

- **Stable endpoints.** Applications connect to fixed Writer and Reader Services. Backends change in place through PgBouncer's `RELOAD`, `PAUSE`/`RESUME` and `KILL_CLIENT`, without restarting Pods.
- **Follows Aurora.** Failovers, added or removed readers, and Blue/Green switchovers update the backend lists automatically.
- **Confirmed changes.** A change counts as done only when every PgBouncer Pod reports that it has loaded it.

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
| `reader` | Every healthy reader | When no reader is healthy, uses the writer by default (`ReaderFallback` condition). Set `spec.topologyPolicy.noHealthyReader: allReaders` to list every reader from the last successful SQL discovery instead. Disable with `spec.pgbouncer.reader.enabled: false`. |
| `reader-<key>` | Readers filtered by `zone`, `include` and `exclude` | Up to four, under `spec.pgbouncer.additionalReaders`. When none of its readers is healthy, lists all of them. When no reader matches its zone, follows `noZoneMatch`. No writer fallback. |

`<cr>-reader` is the **shared reader Service**: it selects the default `reader` group and every additional group with `inReaderService: true`, and is removed when no group joins it. Changing `inReaderService` rolls out the affected group's Pods. When you set it to `false`, replacement Pods no longer match the shared Service but remain available through the group's own Service.

If a reader becomes the writer, the operator excludes any additional reader group that still lists it from both the shared and group Services. This applies even when no other reader is available. The default reader group retains its writer fallback.

A Service change only stops new connections, so the operator also removes the writer from that group's list. If the group has other readers, it lists them. If it has none, it publishes an empty list: PgBouncer closes the group's client connections and rejects new ones with `no such database` until a reader matches the group again.

Neither change happens at the moment of promotion. The operator acts once SQL discovery reports the new writer, or once a probe sees the promoted instance accept writes. Kubernetes then propagates the label change. A new connection opened in those few seconds can still reach the new writer. If a read connection must never run on the writer, add a role check such as `targetServerType=secondary` on the client.

The operator also excludes a group when none of its listed hosts is reachable, or when no reader matches an additional group's `zone`, `include` and `exclude`. If that would exclude every reader group, those groups stay in service. When switching groups, it enables incoming Pods before disabling outgoing Pods. Kubernetes propagates these changes asynchronously. This affects new connections, not existing sessions.

`status.report.groups.<group>.traffic` shows the reader group's routing decision (`true` or `false`); `trafficReason` explains it. Writer groups have no traffic gate. Check the `pgbouncer-aurora.io/traffic` Pod labels and Service EndpointSlices for the actual routing state.

### What the operator reacts to

| Event | Response |
|---|---|
| **Writer failover** | Publishes the new writer as soon as SQL discovery reports it as the only writer, unless a probe finds it read-only. If an additional reader group still lists the new writer, the operator publishes its replacement list in the same step: the group's other eligible readers, or an empty list when there are none. It waits for the excluded Ready Pods to acknowledge that list before reopening the group. A default reader group that listed only the old writer as its fallback moves to the new writer immediately. Other lists can grow but do not shrink until the old writer returns, is confirmed gone, or 30 s pass. With `dropOldWriterConnections`, clients still on the old writer are disconnected after `RELOAD`. |
| **Reader added** | Joins after `healthyThreshold` successful probes spanning `healthyAfter`. |
| **Reader removed** | Leaves once SQL discovery no longer reports it. |
| **Reader failing** | Leaves after `unhealthyThreshold` failed probes spanning `unhealthyAfter`. If no reader in the default group stays healthy, the group follows `noHealthyReader`. An additional group lists all its readers. A reader listed this way counts as healthy again only after the `healthyThreshold` and `healthyAfter` check. |
| **SQL discovery fails** | Keeps using the last successful result. A failed query never removes readers or starts a writer change. If the last successful result names a different writer than the published one, reader lists also stay unchanged until a query succeeds. After a Manager restart, published lists stay unchanged until the first successful query. |
| **Blue/Green switchover** | Points every group at green's IP addresses, then returns to the original instance names once they resolve to green. An additional reader group with no matching name stays on its current list instead of listing the writer, and is updated after the switchover ends. Whether writes are paused and blue clients disconnected depends on `bluegreen.suspendBlueWriteConnections` and `dropBlueConnections`. If the switchover fails before that, the operator releases any pause (`RESUME`) and points back to blue. If `switchTimeout` passes after the IP switch, it resumes writes and keeps waiting for the original names (`HandoverStalled`). |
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
- **Reader outage:** when no reader is healthy, the default reader group serves from the writer unless `noHealthyReader` is `allReaders`. Additional groups never use the writer. A group whose only reader becomes the writer is closed until a reader matches it again, so keep a reader in each zone or set `noZoneMatch: anyZone`. Applications with a role check should use `targetServerType=preferSecondary` or `any` on read connections. Aurora PostgreSQL 12.14, 13.10, 14.7, 15.2, 16.1 and later keep readers serving while the writer restarts. On older versions the readers restart with the writer, so a writer restart can move reads to the writer; set `allReaders` to avoid that.
- **Blue/Green switchover:** when a Blue/Green deployment appears, the operator prepares for the switch. As soon as the switchover starts, every PgBouncer is pointed at the green instances; whether writes are paused and blue clients disconnected is set by `spec.topologyPolicy.bluegreen` (see Configuration). While a switchover is open, writer failovers are not followed, and Agent upgrades, Pod reclaim and new reader groups wait.

If you need failover that fully preserves existing connections, consider a layer built for that purpose, such as RDS Proxy, Pgpool-II or PgCat.

### What the application is responsible for

Detecting disconnects, reconnecting, retrying, and choosing which role (writer or reader) to use stay with the application. High availability, zero-downtime failover, in-flight transaction recovery and query-time role selection are outside this project's scope.

The operator updates Kubernetes Services and PgBouncer configuration when the topology changes; it does not move established application-to-PgBouncer connections to another Pod. An existing connection keeps using its PgBouncer process until the application or PgBouncer closes it, or until that Pod is drained and terminated; how long that takes depends on PgBouncer's shutdown and `spec.pgbouncer.terminationGracePeriodSeconds` (default 30). PgBouncer accepts logins itself, so a reconnect can succeed while the first query still fails until the new path is ready.

## Reference measurements

| Setup | |
|---|---|
| Aurora | PostgreSQL 17.9, 1 writer + 2 readers, `db.t4g.medium`, 2 AZs |
| PgBouncer | 1.25.2, `server_login_retry = 1`, 2 writer + 4 reader Pods |
| Clients | 11 drivers × 3 connections per Service; each connection probes every second and holds a 10-second transaction in turn |
| Unavailable | Time no new query could succeed: from the first failed query to the first success after the last failure |

> One small test cluster. Your numbers depend on your pool, timeouts and workload.

Time no new query could succeed:

| Driver | Failover writer | Failover reader | Blue/Green writer | Blue/Green reader |
|---|---:|---:|---:|---:|
| C libpq 15.20 | 3.1 s | 0 s | 4.4 s | 0 s |
| Go `lib/pq` 1.12.3 | 3.3 s | 0 s | 3.8 s | 0 s |
| Go `pgx/v5` 5.5.5 | 3.3 s | 0 s | 4.4 s | 0 s |
| Java pgjdbc 42.7.7 | 3.4 s | 0 s | 3.8 s | 0 s |
| Node.js `pg` 8.23.1 | 3.3 s | 0 s | 4.1 s | 0 s |
| Node.js `pg-native` 3.9.1 | 2.4 s | 0 s | 4.6 s | 0 s |
| PHP `pgsql` 8.2.36 | 2.7 s | 0 s | 3.9 s | 0 s |
| Python asyncpg 0.32.0 | 2.9 s | 0 s | 4.0 s | 0 s |
| Python psycopg 3.3.10 | 3.0 s | 0 s | 3.9 s | 0 s |
| Ruby `pg` 1.7.1 | 3.0 s | 0 s | 3.8 s | 0 s |
| Rust tokio-postgres 0.7.18 | 3.8 s | 0 s | 3.8 s | 0 s |
| **All drivers** | **3.3 s** (2.3–4.1) | **0 s** | **about 4 s** | **0 s** |

- **Failover** (3 runs): average per driver. The new writer was published within about 2 s of Aurora's `Completed failover`. One reader query failed in three runs.
- **Blue/Green** (1 run, default settings, engine with `get_blue_green_fast_switchover_metadata()`): writes are held, not failed, while paused, so the writer time runs from `PAUSE` (06:30:15) to the first success. Aurora opened green for writes at 06:30:19.0; no connection reached the old blue instance.
- **Transactions in flight still fail** when the instance changes: failover cut 75 writer and 73 reader transactions over three runs (reader: 57 by the promoted replica's restart, 16 by recovery conflicts on the other replica); Blue/Green cut 31 and 31.
- Waiting before the first failure (connect timeout) is not included in the failover times.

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

- The driver picks the Service whose role matches when it opens a connection. Use `primary` for writes, and `preferSecondary` or `any` for reads, so reads still work while the default reader group falls back to the writer.

**Option 3 — additional reader group Services as a host-list**

```text
postgresql://orders-reader-zone-a.db.svc.cluster.local:6432,orders-reader-zone-c.db.svc.cluster.local:6432/app?targetServerType=preferSecondary
```

- Each additional reader group (`spec.pgbouncer.additionalReaders.<key>`) has its own Service, `<cr>-reader-<key>`. Listing them lets the driver walk the groups, for example to prefer readers in the application's zone.
- **Groups do not follow scale-out on their own:** a new reader joins a group only if it matches the group's `zone`, `include` and `exclude`. Options 1 and 2 follow every topology change automatically.

> Connect to the Service port (`spec.services.*.port`, `6432` by default), not Aurora's (`5432`). The Service forwards to PgBouncer's `listen_port`.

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
| Kubernetes | 1.34 | The Agent uses [streaming lists](https://kubernetes.io/docs/reference/using-api/api-concepts/#streaming-lists) to read the current ConfigMap and subsequent changes on one watch. Keep the API server's `WatchList` feature enabled (the default in 1.34). |
| Aurora PostgreSQL | `aurora_replica_status()`, `aurora_db_instance_identifier()` | Discovery reads the topology with the first; probes check each instance's identity with the second. |
| Aurora PostgreSQL, Blue/Green | 17.5, 16.9, 15.13, 14.18, 13.21 or later for `get_blue_green_fast_switchover_metadata()` | With the function, the operator sees a switchover start from SQL, usually before green accepts writes, so writes can be paused before the move. Without it, the switch is detected later from RDS and probes, often after green already accepts writes, and then no pause is needed. AWS documents shorter switchover downtime from 17.7, 16.11, 15.15, 14.20 and 13.23 ([AWS Advanced Wrapper: Blue/Green](https://aws.github.io/aws-advanced-wrapper-docs/rust/using-plugins/blue-green#known-limitation)). |
| PgBouncer | 1.25.0 or later (tested with 1.25.2) | The Agent checks `SHOW VERSION` and does not acknowledge on older releases, which can report a successful `RELOAD` after failing to load the file. Pin the image by digest. |
| AWS IAM | `rds:DescribeDBClusters`, `rds:DescribeDBInstances`, `rds:DescribeBlueGreenDeployments` | See [`deploy/iam-policy.json`](deploy/iam-policy.json); IRSA is recommended on EKS. RDS API failures do not stop SQL discovery. |
| Network | Manager and PgBouncer Pods reach Aurora | `sslMode` defaults to `require`. The image's AWS RDS CA bundle (`PGSSLROOTCERT`) is used only with `verify-ca` or `verify-full`. |
| Build | Go 1.27.2, Docker Buildx | `controller-gen` and `setup-envtest` are pinned as Go tools in `go.mod`. `make helm-check` needs Helm 4 and yq v4. |

## Installation

One image contains both binaries, `/manager` and `/agent`. Release tags publish the image to `quay.io/case-88/pgbouncer-aurora-operator` and the charts to `oci://quay.io/case-88/charts`.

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
  --from-literal=discovery_username=aurora_monitor --from-literal=discovery_password='…' \
  --from-literal=admin_username=pgbouncer_admin --from-literal=admin_password='…' \
  --from-literal=stats_username=pgbouncer_stats --from-literal=stats_password='…'
kubectl -n db create secret generic orders-user --from-file=userlist.txt

# 5. Create the resource (edit the images, cluster name and endpoint domain first) and check its conditions
kubectl apply -f deploy/example-cr.yaml
kubectl -n db get pgbounceraurora orders -o jsonpath='{.status.conditions}' | jq
```

- **The Manager install** creates the `pgbouncer-aurora-system` namespace, the Manager's RBAC, a two-replica Manager Deployment with leader election (Pod Security Standards `restricted`), and a PodDisruptionBudget that keeps one replica available.
- **The Agent RBAC** allows `get`/`watch` on ConfigMaps and `get`/`patch` on Pods in its namespace. The Agent uses only `watch` for ConfigMaps. The Role keeps `get` so older Agents can reconnect while awaiting rollout. The Agent cannot read Secrets through the API.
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
HELM_CHART_VERSION=0.3.1
OPERATOR_NS=pgbouncer-aurora-system
NAMESPACE=db
```

**1. CRD**

```bash
helm upgrade --install pgbouncer-aurora-crds ${HELM_CHART_REPO}/pgbouncer-aurora-crds \
  --version ${HELM_CHART_VERSION}
```

**2. Operator** — the image defaults to `quay.io/case-88/pgbouncer-aurora-operator:v0.3.1`. The IAM role needs the three `rds:Describe*` permissions in [`deploy/iam-policy.json`](deploy/iam-policy.json).

```bash
helm upgrade --install pgbouncer-aurora-operator ${HELM_CHART_REPO}/pgbouncer-aurora-operator \
  --version ${HELM_CHART_VERSION} --namespace ${OPERATOR_NS} --create-namespace \
  --set-string serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::<account>:role/<role>
```

Manager flags go under `args` as `name: value`, for example `--set args.workers=8`; the chart rejects unknown flags and `health-probe-bind-address`, because its probes use port `8081`.

**3. Secrets** — by default the instance chart uses existing Secrets named `<release>-manager` and `<release>-user`:

```bash
kubectl create namespace ${NAMESPACE}
kubectl -n ${NAMESPACE} create secret generic orders-manager \
  --from-literal=discovery_username=aurora_monitor --from-literal=discovery_password='…' \
  --from-literal=admin_username=pgbouncer_admin --from-literal=admin_password='…' \
  --from-literal=stats_username=pgbouncer_stats --from-literal=stats_password='…'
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
      discovery_username: { key: db/pgbouncer/orders, property: discovery_username }
      discovery_password: { key: db/pgbouncer/orders, property: discovery_password }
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
- **`none`** (user Secret only): the userlist contains only the PgBouncer admin and stats accounts.

More examples are in [`charts/pgbouncer-aurora/ci/`](charts/pgbouncer-aurora/ci/). Releases in one namespace share the Agent ServiceAccount: keep `agentRBAC.create=true` in exactly one of them (`--set agentRBAC.create=false` on the others).

**5. Verify**

```bash
kubectl -n ${NAMESPACE} get pgbouncerauroras
kubectl -n ${NAMESPACE} get pods,svc -l app.kubernetes.io/managed-by=pgbouncer-aurora-operator
```

The `Ready` column turns `True` once every PgBouncer Pod has applied the published configuration. Point applications at `orders-writer` and `orders-reader` on port `6432`.

**Upgrade** — if coming from v0.3.0, prepare the [manager Secret](#secrets) first. For chart-managed Secrets, include the new values in the instance upgrade instead of relying on `--reuse-values` alone.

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
| `additionalReaders.<key>` | — | Up to four extra reader groups: `zone`, `include`, `exclude`, `noZoneMatch`, `inReaderService` (default `false`) and workload overrides. They use the reader group's PgBouncer configuration. Keys are RFC 1123 labels other than `writer` and `reader`. |
| `additionalReaders.<key>.noZoneMatch` | `exclude` | Requires `zone`. When no reader passes the group's filters, `exclude` keeps the group out of its Services and empties its list if that list holds the writer. `anyZone` picks readers from any zone that pass `include` and `exclude`. While the AZ of any such reader is still unknown, it does not widen and only removes the writer from the current list, which empties the list if the writer was its only host. Keeping a reader in each zone is up to you. |
| `zoneNodeLabel` | `topology.kubernetes.io/zone` | Node label used to place zone-pinned groups. |

### `spec.services`

`writer` and `reader` take the standard Service settings: `type` (`ClusterIP`, `NodePort` or `LoadBalancer`; default `ClusterIP`), `port` (default `6432`), labels and annotations, node ports, traffic policies, session affinity and load-balancer options. Only `reader` accepts `trafficDistribution: PreferSameZone` (not with `internalTrafficPolicy: Local`). The `reader` settings apply to the shared reader Service and to each additional group's Service, but `trafficDistribution` and a fixed `nodePort` or `healthCheckNodePort` only to the shared one.

### `spec.topologyPolicy`

| Field | Default | Description |
|---|---|---|
| `unhealthyThreshold` / `unhealthyAfter` | `3` / `5s` | Consecutive failed probes, and the minimum time they span, before a reader leaves a list. |
| `healthyThreshold` / `healthyAfter` | `2` / `5s` | Consecutive successful probes, and the minimum time they span, before a reader joins or returns. |
| `missingThreshold` / `missingAfter` | `3` / `30s` | Discovery rounds, and the minimum time, an instance must be absent before probing stops. |
| `writerIsAlsoReader` | `false` | Also list the writer in the default reader group while healthy readers exist. |
| `noHealthyReader` | `writer` | What the default reader group lists when no reader is healthy: the writer (`writer`) or every reader from the last successful SQL discovery (`allReaders`). With `writer`, a read-only or unreachable writer falls back to every reader. A writer that is already listed stays until its probes fail `unhealthyThreshold` times over `unhealthyAfter`. |
| `dropOldWriterConnections` | `false` | After a failover, disconnect clients still on the old writer (`KILL_CLIENT`). |
| `bluegreen.enabled` | `true` | Track Blue/Green deployments of this cluster. |
| `bluegreen.switchTimeout` | `2m` | Before the IP switch, expiry keeps blue. After the IP switch, writes resume. Once the original names are published, expiry skips waiting for Agent Acks, but the operator still checks the instance names and switchover completion. |
| `bluegreen.switchResumeTimeout` | `30s` | Longest time writes stay paused before `RESUME`. |
| `bluegreen.suspendBlueWriteConnections` | `true` | If green does not accept writes yet when the switchover is detected, pause the writer (`PAUSE`) until it does. Readers are never paused. |
| `bluegreen.dropBlueConnections` | `true` | After moving to green, disconnect clients still using blue (`KILL_CLIENT`), writer and readers. |

How the writer group switches, decided once when the switchover is detected:

| Green accepts writes? | `suspendBlueWriteConnections` | `dropBlueConnections` | Writer | Readers |
|---|---|---|---|---|
| Not yet | `true` (default) | `true` (default) | `PAUSE` → move → disconnect blue clients → `RESUME` | move → disconnect |
| Not yet | `true` | `false` | `PAUSE` → move → `RESUME` | move |
| Not yet | `false` | `true` | move → disconnect blue clients | move → disconnect |
| Not yet | `false` | `false` | move | move |
| Already | either | `true` | move → disconnect blue clients | move → disconnect |
| Already | either | `false` | move | move |

The writer stays paused for at most `switchResumeTimeout`; if the Manager cannot send `RESUME`, the Agent resumes on its own after `spec.agent.selfResumeAfter`. With the fast-switchover function the switchover is usually detected before green accepts writes; without it, usually after.

### `spec.agent`

| Field | Default | Description |
|---|---|---|
| `image` | Manager image | Agent image. Empty means the leading Manager's image at approval time. |
| `imagePullPolicy`, `resources` | — | Applied to the Agent's init container and sidecar. |
| `logFormat` | `plain` | `plain` or `json`. |
| `upgradePolicy` | `rollout` | After an approval, `rollout` updates every group at once, `smart` one group at a time (readers first, writer last), `none` never. A wire-contract change always moves one group at a time. |
| `upgradeWindow` | — | Cron expression that approves upgrades (`0 3 * * *`, `CRON_TZ=Asia/Seoul 0 3 * * *`, `@daily`). Invalid schedules, including a time zone without a schedule or `@every`, produce a warning and grant no approval. Empty means one approval each time a Manager becomes leader. |
| `selfResumeAfter` | `1m` | The Agent sends `RESUME` on its own if a pause lasts this long. Must exceed `bluegreen.switchResumeTimeout`. |
| `podReclaimTimeout` | `5m` | A Pod that has not acknowledged the current configuration for this long is deleted. |

During a wire-contract upgrade, the Manager keeps each group's published configuration and generation if the current key already exists. A Manager that cannot decode the approved configuration pauses the upgrade and preserves the original data. Restore a compatible Manager to continue.

### Secrets

| Secret | Keys | Used by |
|---|---|---|
| `spec.secrets.manager` | `discovery_username`, `discovery_password` | The Manager queries Aurora for topology, health and Blue/Green metadata. The Agent does not mount these keys. |
| `spec.secrets.manager` | `admin_username`, `admin_password`, `stats_username`, `stats_password` | The Agent uses these accounts for the PgBouncer console and adds them to the userlist. |
| `spec.secrets.user` (optional) | `userlist.txt` | Application accounts for PgBouncer. Do not include the Aurora monitoring account. |

Account names and passwords must not contain line breaks or NUL. A trailing newline counts, for example one left by `--from-file` on a file that ends with a newline. The Agent reports such a value as a render error and does not start PgBouncer with it.

**Upgrading from v0.3.0:** Use a dedicated Aurora monitoring account for `discovery_*`. The Manager no longer falls back to `admin_*`. If either discovery key is missing or empty, a new Manager cannot start SQL observation.

Old Pods mount the entire manager Secret. To keep the new credentials off those Pods, prepare a new Secret with all six keys, upgrade the Manager, then point `spec.secrets.manager` at the new Secret. Once the old Pods are gone, rotate any credentials previously shared between Aurora and PgBouncer.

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
