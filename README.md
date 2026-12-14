# pgbouncer-aurora-operator

[![License](https://img.shields.io/github/license/case-88/pgbouncer-aurora-operator)](LICENSE)
[![Go](https://img.shields.io/badge/go-1.27-00ADD8?logo=go&logoColor=white)](go.mod)
[![Kubernetes](https://img.shields.io/badge/kubernetes-1.34%20API-326CE5?logo=kubernetes&logoColor=white)](#requirements)
[![Status](https://img.shields.io/badge/status-v0.3.0--alpha-orange)](#project-status)

`pgbouncer-aurora-operator` runs PgBouncer in front of **Aurora PostgreSQL** and keeps its backend hosts in step with the cluster's real topology. Applications connect to fixed Writer and Reader Services. When Aurora fails over, scales its readers, or switches a Blue/Green deployment, the operator decides the new backend list, publishes it to each PgBouncer group, and waits until every serving Pod proves it has loaded that exact version.

The names your applications use never change. Only the path behind them does — and it changes through PgBouncer's own `RELOAD`, `PAUSE`/`RESUME` and `KILL_CLIENT` instead of Pod restarts.

> [!NOTE]
> **v0.3.0-alpha** is a ground-up rewrite. Each layer is covered by unit and envtest suites, and it has been rehearsed on one small Aurora test cluster (failover, reader add/delete, Blue/Green switchover). It has not run in production — see [Project status](#project-status).

## Table of contents

- [Why it exists](#why-it-exists)
- [How it works](#how-it-works)
  - [Key features](#key-features)
  - [Groups and Services](#groups-and-services)
  - [What happens on a topology change](#what-happens-on-a-topology-change)
- [Limitations and operating assumptions](#limitations-and-operating-assumptions)
  - [Failover reference measurements](#failover-reference-measurements)
  - [Blue/Green switchover reference measurement](#bluegreen-switchover-reference-measurement)
- [Requirements](#requirements)
- [Installation](#installation)
  - [Install with Helm](#install-with-helm)
- [Configuration](#configuration)
  - [PgBouncerAurora resource](#pgbounceraurora-resource)
  - [Secrets](#secrets)
  - [Manager flags](#manager-flags)
- [Observability](#observability)
- [Development](#development)
- [Project status](#project-status)
- [License](#license)

## Why it exists

A plain "PgBouncer in front of Aurora" setup breaks down in three places.

1. **The Aurora reader endpoint does not spread a pool.** It picks an instance once, at DNS resolution. A long-lived pool connection stays pinned there, so reads pile onto one reader.
2. **Endpoint DNS lags behind failover.** After a failover the cluster endpoint points at the new writer, but cached records can keep PgBouncer talking to the old one long after the switch.
3. **Topology changes need a human.** Pointing PgBouncer at instance endpoints fixes the first two problems but freezes the instance list: new readers, replaced instances and Blue/Green switchovers all need someone to edit and roll the configuration.

This operator closes that gap. It reads the topology from Aurora itself (`aurora_replica_status()`), turns it into an explicit list of instance hosts per PgBouncer group, and applies that list in place — without renaming Services or restarting Pods.

## How it works

```mermaid
flowchart LR
  subgraph Cluster[Kubernetes]
    CR[PgBouncerAurora]
    subgraph Manager[Manager · leader]
      Observe[observe<br/>SQL · RDS · metadata]
      Decide[control<br/>pure decision]
      Apply[apply<br/>Kubernetes writes]
    end
    CM[(Group ConfigMap<br/>desired.vN.json)]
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

Every reconcile tick follows the same four steps.

| Step | Who | What happens |
|---|---|---|
| **Observe** | Manager (`internal/observe`) | SQL discovery through the cluster endpoints, per-instance health probes, a leader-wide RDS poller, and Blue/Green switchover metadata. Results land in an in-memory cache, each with the time it was taken. |
| **Decide** | Manager (`internal/control`) | One pure function turns the snapshot into a decision: which hosts each group publishes, how to apply them, which Pods receive traffic, and what to write to status. Facts that are stale or missing close the gate rather than guessing. |
| **Publish** | Manager (`internal/apply`) | The status is committed first (conditional on `resourceVersion`); only then are ConfigMaps, Deployments, Services and PDBs written. A failed commit stops the tick, so nothing is ever published that status does not record. |
| **Apply & Ack** | Agent (`internal/agent`) | The sidecar watches its group's ConfigMap, renders `pgbouncer.ini`, runs the requested Admin-console sequence, and writes an **Ack** to its Pod annotation. The next tick sees the Ack and only then treats the change as done. |

### Key features

- **Fixed names, moving backends.** Services and Deployments keep their identity; only the `[databases]` host list changes.
- **Proof of application.** A publication counts as converged only when every serving Pod has Acked its exact generation — not when the ConfigMap was written.
- **Fast writer failover.** On a writer change the tick rate drops to 100 ms, monitors speed up, and the new writer is published as soon as discovery confirms it and a probe reaches it.
- **Directional health gate for readers.** A reader leaves the list after consecutive failures over a minimum time, and returns only after consecutive successes. One probe blip never flaps the list.
- **Blue/Green switchover with connection pausing.** Before AWS flips the endpoints, PgBouncer is paused on the blue writer, re-pointed to green IPs with `RESUME`, then handed over to the canonical names. If the switchover fails, the operator resumes and rolls back to blue.
- **Zone-aware reader groups.** Additional reader groups can pin to an AZ, include or exclude instances, and join a shared reader Service with `trafficDistribution: PreferSameZone`.
- **Safe Agent upgrades.** Agent image changes and wire-contract changes roll out only after an approval (a cron window or a leader start). `smart` moves one group at a time with the writer last; a wire-contract change always cuts over group by group.
- **No hidden second brain.** The status screen and every reported condition come from the same decision the operator acts on.

### Groups and Services

Each `PgBouncerAurora` produces a small, fixed set of PgBouncer **groups**. A group is one Deployment, one ConfigMap and one Service.

| Group | Objects | Backends |
|---|---|---|
| `writer` | `<cr>-writer` | The current writer instance. Always present. |
| `reader` (default) | `<cr>-reader` | Every healthy reader. Falls back to the writer when no reader is healthy (`ReaderFallback` condition). Disable with `spec.pgbouncer.reader.enabled: false`. |
| `reader-<key>` | `<cr>-reader-<key>` | Readers filtered by `zone`, `include` and `exclude` from `spec.pgbouncer.additionalReaders.<key>`. Up to four. |

The **representative reader Service** `<cr>-reader` selects the default reader group plus every additional group with `inReaderService: true`. Reader Pods carry a `pgbouncer-aurora.io/traffic` label that the operator flips to `false` on live Pods when a group must not take traffic (for example, nothing it could serve is healthy), so the Service stops routing there. The Deployment template always says `true`, so the flip never triggers a rollout.

### What happens on a topology change

| Event | Operator response |
|---|---|
| **Writer failover** | Opens a writer-change window (100 ms ticks, 30 s budget). Publishes the new writer as soon as live discovery confirms it, waits for every writer Pod to Ack, then refreshes the reader lists. With `dropOldWriterConnections`, clients still holding the old writer are killed after `RELOAD`. |
| **Reader added** | Joins the reader lists once its probes pass the healthy gate. |
| **Reader removed or failing** | Leaves the lists after `unhealthyThreshold` failures over `unhealthyAfter`, or after `missingThreshold` absences over `missingAfter`. |
| **Blue/Green switchover** | Prepare → Switch (target IPs, optional `PAUSE`) → Resume → Settle (canonical names) → done. Timeouts and failures always publish `RESUME` first, then roll back to blue. |
| **Spec change** | Merged and validated; a rejected spec closes the gate and reports `SpecAccepted=False` instead of publishing anything. |

## Limitations and operating assumptions

**PgBouncer is a connection pooler, not a high-availability proxy.** This operator updates where PgBouncer points; it cannot keep a connection alive across a database role change.

- **Failover still drops connections.** When the Aurora writer changes, transactions running on the old writer fail. No proxy layer removes that.
- **Blue/Green pausing is bounded.** `PAUSE` holds new queries while endpoints flip. The Agent releases it on its own after `spec.agent.selfResumeAfter` (default `1m`) even if the Manager is unreachable.
- **Reader fallback is built in.** With no healthy reader, the default reader group serves from the writer. If your application checks roles, read connections should accept a primary (`targetServerType=preferSecondary` or `any`).
- **Reconnects are the application's job.** Detecting disconnects, retrying, and choosing a role per query stay in the application and its driver.

### Failover reference measurements

Measured on a test cluster: Aurora PostgreSQL 17.9, **3 instances** (1 writer, 2 readers, `db.t4g.medium`, two AZs), PgBouncer 1.25.2 with `server_login_retry = 1`, 2 writer and 4 reader PgBouncer Pods, the operator on minikube. Three forced failovers (`aws rds failover-db-cluster`, two cross-AZ and one same-AZ) were run while eleven driver clients held three connections each against both Services.

Each client connection probes its role every second and holds a 10-second transaction in turn. Connect timeout is 3 seconds, statement timeout 30 seconds, and any error discards the connection and retries after 1 second. **Recovery** is the time a connection spent failing: from each failure to the next successful query, summed when a connection was interrupted more than once. A writer query counts only when it reached the writer. Values are averages over the connections that failed in the three runs; *affected* is how many of the nine connections (3 runs × 3) failed at all.

| Client | Driver | Writer recovery (affected) | Reader recovery (affected) |
|---|---|---:|---:|
| `c-libpq` | libpq 15.20 | 4.2 s (6/9) | 2.5 s (4/9) |
| `go-libpq` | `lib/pq` 1.12.3 | 4.1 s (8/9) | 1.3 s (4/9) |
| `go-pgx` | `pgx/v5` 5.5.5 | 4.8 s (7/9) | 3.3 s (6/9) |
| `java-pgjdbc` | pgjdbc 42.7.7 | 4.6 s (7/9) | 2.3 s (7/9) |
| `node-pg` | `pg` 8.23.1 | 4.4 s (9/9) | 2.1 s (7/9) |
| `node-pg-native` | `pg-native` 3.9.1 | 3.7 s (8/9) | 1.3 s (5/9) |
| `php-pgsql` | PHP 8.2.36 `pgsql` | 3.9 s (8/9) | 1.5 s (5/9) |
| `python-asyncpg` | asyncpg 0.32.0 | 3.8 s (9/9) | 1.5 s (3/9) |
| `python-psycopg3` | psycopg 3.3.10 | 3.8 s (9/9) | 1.9 s (6/9) |
| `ruby-pg` | `pg` 1.7.1 | 3.6 s (8/9) | 1.3 s (5/9) |
| `rust-tokio-postgres` | tokio-postgres 0.7.18 | 4.6 s (9/9) | 2.2 s (8/9) |

Across all clients, writer recovery averaged 4.1 s (median 4.3 s, worst 5.9 s) and reader recovery 2.0 s (median 1.4 s, worst 6.1 s). Every writer connection was interrupted once; 13 reader connections were interrupted twice, about 5–10 s apart. The operator published the new writer and every writer Pod acknowledged it within about 2 seconds of Aurora's `Completed failover` event.

- **In-flight transactions fail.** Aurora restarts both the promoted replica and the old writer (RDS events `DB instance restarted`, `Restarting database as a reader`), so in-flight work fails no matter what sits in front of it.
- **A reconnect does not mean the database is back.** PgBouncer accepts the client login itself, so a client can reconnect, fail its first query while no writer is reachable, and reconnect again. Clients that retry every second logged two to four reconnects per failover; this is expected.
- **Readers mostly stay up.** Reader connections fail only on the replica that gets promoted (it restarts); the other replica keeps serving.

> These are reference numbers from one small test cluster and these test clients. Real recovery depends on your pool, timeouts, validation, retry policy and workload. They measure how fast new work succeeds again; existing connections and in-flight transactions are still interrupted.

### Blue/Green switchover reference measurement

Same cluster and clients as above, one `aws rds switchover-blue-green-deployment` (switchover timeout 300 s, `dropBlueConnections` off). Timeline from RDS events and the operator's published generations:

| Time (UTC) | Event |
|---|---|
| 06:30:09.4 | RDS: switchover started |
| 06:30:15 | Operator: `PAUSE`, writer and readers pointed at the green IPs, clients on blue killed |
| 06:30:17.4 | RDS: sequence sync completed |
| 06:30:18 | Operator: `RESUME` |
| 06:30:19.0 | RDS: green accepts reads and writes |
| 06:30:45–58 | RDS: switchover completed, instances renamed |
| 06:30:55 | Operator: canonical names (`pg-poc-1`, …) published again once they resolve to green and answer as green |

| | Writer | Reader |
|---|---:|---:|
| Connections interrupted | 31 of 33 | 31 of 33 |
| Recovery, average | 4.7 s | 1.1 s |
| Recovery, worst | 5.6 s | 1.3 s |

| Client | Writer recovery (affected) | Reader recovery (affected) |
|---|---:|---:|
| `c-libpq` | 5.1 s (3/3) | 1.1 s (3/3) |
| `go-libpq` | 4.2 s (3/3) | 1.2 s (3/3) |
| `go-pgx` | 5.3 s (3/3) | 1.1 s (1/3) |
| `java-pgjdbc` | 5.5 s (2/3) | 1.2 s (3/3) |
| `node-pg` | 4.6 s (3/3) | 1.1 s (3/3) |
| `node-pg-native` | 5.2 s (3/3) | 1.1 s (3/3) |
| `php-pgsql` | 4.8 s (3/3) | 1.1 s (3/3) |
| `python-asyncpg` | 4.4 s (3/3) | 1.1 s (3/3) |
| `python-psycopg3` | 4.2 s (3/3) | 1.1 s (3/3) |
| `ruby-pg` | 3.8 s (3/3) | 1.1 s (3/3) |
| `rust-tokio-postgres` | 4.8 s (2/3) | 1.1 s (3/3) |

Driver versions are those in the failover table. Every connection was interrupted once, between 06:30:14 and 06:30:20; none reached the old blue instance and none failed again after the rename. Writes cannot resume before Aurora opens green for writes, so most of the writer figure is Aurora's own switchover; the rest is the clients' 1-second retry.

### Recommended application settings

> Conservative starting points. Tune them against your own workload and timeouts.

| Item | Recommendation |
|---|---|
| Connection validation | Use your pool's validation or keepalive so closed connections are caught before the application receives them. |
| Maximum lifetime | Finite pool connection lifetime (around 15 minutes). |
| Idle timeout | Shorter than any server-side idle cleanup. |
| Retry | Short backoff on connection acquisition. Retry transactions only when they are idempotent. |
| Pool size | `application instances × pool size` comfortably below PgBouncer's `max_client_conn`. |
| Login timeout | 2–3 seconds, so a brief database pause fails fast. |

### Recommended PgBouncer settings

| Setting | Recommendation | Why |
|---|---|---|
| `server_login_retry` | `"1"` | After a failed server login PgBouncer waits this long before trying again, and a `RELOAD` that changes the host does not reset the wait. With the default `15`, writes stayed blocked about 16 s after an Aurora failover in a live test although the new writer was published within 4 s; with `1`, see the [measurements](#failover-reference-measurements) above. |

Set it under `spec.pgbouncer.config.pgbouncer` (see [`deploy/example-cr.yaml`](deploy/example-cr.yaml)). The operator does not change PgBouncer defaults on its own.

Point write traffic at `<cr>-writer` and read traffic at `<cr>-reader` (port `spec.services.*.port`, default `6432`):

```text
postgresql://orders-writer.db.svc.cluster.local:6432/app
postgresql://orders-reader.db.svc.cluster.local:6432/app
```

## Requirements

### Runtime

| Component | Requirement | Notes |
|---|---|---|
| Kubernetes | 1.34 API | The code targets `client-go v0.34` / `controller-runtime v0.22` and is tested against an envtest 1.34.1 API server. Older clusters are not yet verified. |
| Aurora PostgreSQL | `aurora_replica_status()` available | Discovery and the instance identity check depend on it. |
| PgBouncer | **1.25.2** baseline, 1.25.0 minimum | The Agent checks `SHOW VERSION` and does not acknowledge a generation on older releases (1.24.x can report a successful `RELOAD` after failing to load the file). Pin the image by digest after checking `pgbouncer --version`. |
| AWS IAM | `rds:DescribeDBClusters`, `rds:DescribeDBInstances`, `rds:DescribeBlueGreenDeployments` | See [`deploy/iam-policy.json`](deploy/iam-policy.json). IRSA is recommended on EKS. RDS failures never block SQL discovery. |
| Network | Manager and PgBouncer Pods reach Aurora | `sslMode` defaults to `require`. The AWS RDS global CA bundle in the image (`PGSSLROOTCERT`) is used only when you choose `verify-ca`/`verify-full`. |

### Build and test

| Tool | Version |
|---|---|
| Go | 1.27.2 (from `go.mod`) |
| Docker Buildx | Recent BuildKit, for `make image` |
| kubectl | Matching your cluster |
| `controller-gen`, `setup-envtest` | Pinned as Go tools in `go.mod`; no separate install |
| Helm, yq | Helm 4 and yq v4, for `make helm-check` |

## Installation

The operator ships as one image that contains both binaries (`/manager` and `/agent`). Build it, then install in this order.

**1. Build and push the image**

```bash
make image-push IMAGE=quay.io/case-88/pgbouncer-aurora-operator:<tag>   # linux/amd64 + linux/arm64
```

`PLATFORMS` overrides the architecture list. `make image` builds a single `PLATFORM` (default `linux/arm64`) into the local Docker daemon for development.

**2. Install the CRD and the Manager**

```bash
kubectl apply --server-side -f deploy/crd.yaml   # the CRD is too large for client-side apply
sed 's#image: IMAGE#image: quay.io/case-88/pgbouncer-aurora-operator:<tag>#' deploy/manager.yaml \
  | kubectl apply -f -
```

This creates the `pgbouncer-aurora-system` namespace, the Manager ServiceAccount and ClusterRole, a two-replica Deployment with leader election (spread across nodes, Pod Security Standards `restricted`), and a PodDisruptionBudget that keeps one replica up.

**Optional: restrict Agent Pod patches.** `deploy/agent-admission-policy.yaml` is a ValidatingAdmissionPolicy and binding that let the Agent ServiceAccount change only `pgbouncer-aurora.io/` annotations on the Pod its token is bound to. It is not part of the default install. It requires Kubernetes 1.30+ and Agent tokens whose user info carries the extra `authentication.kubernetes.io/pod-name`. The Kubernetes API server adds that extra for Pod-bound tokens, such as the automatically mounted projected token. This is expected to be the default on 1.30+, but it has not been verified on a live cluster. Check it on your cluster before applying: a legacy Secret token or a manually issued token has no Pod claim, so every Agent patch would be denied and no Pod could record its Ack.

```bash
kubectl apply -f deploy/agent-admission-policy.yaml
# then confirm each Agent Pod's pgbouncer-aurora.io/ack annotation keeps updating
```

**3. Grant the Agent RBAC in every namespace that holds a `PgBouncerAurora`**

```bash
kubectl -n db apply -f deploy/agent-rbac.yaml
```

The Agent can only `get`/`watch` ConfigMaps and `get`/`patch` Pods in its own namespace; the optional admission policy from step 2 narrows `patch` to its own Pod's annotations. It never reads Secrets through the API.

**4. Create the Secrets** (see [Secrets](#secrets))

```bash
kubectl -n db create secret generic orders-manager \
  --from-literal=admin_username=pgbouncer_admin --from-literal=admin_password='…' \
  --from-literal=stats_username=pgbouncer_stats --from-literal=stats_password='…'
kubectl -n db create secret generic orders-user --from-file=userlist.txt
```

**5. Create the resource**

```bash
kubectl apply -f deploy/example-cr.yaml   # edit images, cluster name and endpoint domain first
kubectl -n db get pgbounceraurora orders -o jsonpath='{.status.conditions}' | jq
```

### Install with Helm

The Helm packaging is split into three charts under [`charts/`](charts/):

| Chart | Installs | Notes |
|---|---|---|
| `pgbouncer-aurora-crds` | The `PgBouncerAurora` CRD only | A byte copy of `deploy/crd.yaml` rendered as a regular template, so `helm upgrade` updates the schema. Kept on `helm uninstall` (`resourcePolicy.keep: true`). |
| `pgbouncer-aurora-operator` | The Manager: ServiceAccount, ClusterRole/Binding, Deployment (2 replicas, leader election), PodDisruptionBudget | Installs no CRD and no resource. `agentAdmissionPolicy.enabled=true` adds the optional admission policy from step 2, under the same precondition. |
| `pgbouncer-aurora` | One `PgBouncerAurora`, its Secrets (existing, created from values, or an external-secrets.io `ExternalSecret`), and the Agent ServiceAccount/Role of its namespace | Install one release per resource. |

The default topology is one operator for the whole cluster and one instance release per Aurora cluster:

```text
crds chart -> one operator chart -> N pgbouncer-aurora instance releases
```

Images are published to `quay.io/case-88/pgbouncer-aurora-operator` and charts to `oci://quay.io/case-88/charts` on release tags; neither is published yet for this version. Until then install from a checkout:

```bash
CHARTS=charts            # once published: oci://quay.io/case-88/charts with --version <chart version>
OPERATOR_NS=pgbouncer-aurora-system
```

**1. CRD**

```bash
helm upgrade --install pgbouncer-aurora-crds ${CHARTS}/pgbouncer-aurora-crds
```

**2. Operator**

```bash
helm upgrade --install pgbouncer-aurora-operator ${CHARTS}/pgbouncer-aurora-operator \
  --namespace ${OPERATOR_NS} --create-namespace \
  --set image.tag=<tag> \
  --set-string serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::<account>:role/<role>
```

The role needs the RDS read permissions listed in [Requirements](#requirements). Manager flags go under `args` as `name: value` (rendered as `--name=value`, for example `--set args.workers=8`); the chart's schema rejects unknown flags.

**3. One release per Aurora cluster**

Put the resource in a values file. `spec` is the resource's `spec` exactly as in [Configuration](#configuration); the chart fills in `spec.secrets`:

```yaml
# orders-values.yaml
secrets:
  manager:
    source: existing          # Secret orders-manager already exists (step 4)
  user:
    source: existing          # Secret orders-user holds userlist.txt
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

```bash
helm upgrade --install orders ${CHARTS}/pgbouncer-aurora --namespace db --create-namespace -f orders-values.yaml
```

Secret sources, per Secret (`secrets.manager`, `secrets.user`):

| `source` | Behaviour |
|---|---|
| `existing` (default) | The Secret is managed outside the chart, named `<release>-manager` / `<release>-user` unless `name` is set. Recommended for production. |
| `create` | The chart creates it from `data` (manager: `admin_username`, `admin_password`, `stats_username`, `stats_password`) or `userlist`. Values end up in your values files and the Helm release history: development only. |
| `externalSecret` | The chart renders an `ExternalSecret` from `remoteRefs` / `remoteRef` and `externalSecret.secretStoreRef`. |
| `none` (user only) | No userlist; only the manager accounts can log in. |

The Agent ServiceAccount is per namespace. When several releases share a namespace, keep `agentRBAC.create=true` in exactly one of them and keep that release installed while the others exist. Examples for each mode are in [`charts/pgbouncer-aurora/ci/`](charts/pgbouncer-aurora/ci/).

**Upgrade.** Upgrade the CRD chart first, then the operator, then the instances:

```bash
helm upgrade pgbouncer-aurora-crds ${CHARTS}/pgbouncer-aurora-crds
helm upgrade pgbouncer-aurora-operator ${CHARTS}/pgbouncer-aurora-operator --namespace ${OPERATOR_NS} --reuse-values
helm upgrade orders ${CHARTS}/pgbouncer-aurora --namespace db -f orders-values.yaml
```

**Uninstall.** Remove instance releases before the operator. The CRD stays unless you set `resourcePolicy.keep=false` before uninstalling; deleting it deletes every `PgBouncerAurora`.

**Moving from the manifests.** Objects already applied from `deploy/` are not owned by Helm, and `helm install` refuses them. With Helm 3.17 or later, adopt them with `--take-ownership` on the first install of each chart, or delete and reinstall.

## Configuration

### PgBouncerAurora resource

A complete example is in [`deploy/example-cr.yaml`](deploy/example-cr.yaml). Defaults below come from the CRD.

#### `spec.discovery` — where Aurora lives

| Field | Default | Description |
|---|---|---|
| `clusterName` | — | Aurora cluster identifier. Endpoints are built as `<clusterName>.cluster[-ro]-<endpointDomain>`. |
| `endpointDomain` | — | e.g. `abc123.ap-northeast-2.rds.amazonaws.com`. |
| `port` | `5432` | Aurora port. |
| `database` | `postgres` | Database used for discovery and probes. |
| `sslMode` | `require` | TLS mode for the Manager's own connections. `verify-ca`/`verify-full` are lowered to `require` while a Blue/Green deployment is observed. |

#### `spec.pgbouncer` — groups, configuration and workload

| Field | Default | Description |
|---|---|---|
| `image` | — | PgBouncer image. See [Requirements](#requirements). |
| `config.pgbouncer` / `databases` / `users` | — | The three INI sections. Keys the operator owns (`auth_file`, `conffile`, `load_balance_hosts`, `server_round_robin`, and each database's `host`, `port`, `load_balance_hosts`) are rejected, `[databases]` needs at least one entry, `listen_port` must be a plain decimal, and names, keys and values may not contain line breaks or NUL. |
| `replicas`, `resources`, `affinity`, `tolerations`, `nodeSelector`, probes, `env`, `volumes`, `sidecars`, … | `replicas: 1` | Workload settings shared by every group. |
| `podDisruptionBudget` | — | One PDB per group when set. |
| `writer`, `reader` | — | Per-role overrides (`replicas`, `resources`, `config`, …). `reader.enabled` (default `true`) turns the default reader group on or off. |
| `additionalReaders.<key>` | — | Extra reader groups: `zone`, `include`, `exclude`, `inReaderService` (default `false`). Keys are RFC 1123 labels other than `writer`/`reader`. |
| `zoneNodeLabel` | `topology.kubernetes.io/zone` | Node label used to place zone-pinned groups. |

#### `spec.services` — the Writer and Reader Services

`writer` and `reader` each take `type` (default `ClusterIP`), `port` (default `6432`), `labels`, `annotations`, `nodePort`, `externalTrafficPolicy`, `internalTrafficPolicy`, `trafficDistribution` (`PreferSameZone`), `sessionAffinity`, `loadBalancerClass`, `loadBalancerSourceRanges` and `allocateLoadBalancerNodePorts`. A fixed `nodePort` applies only to the representative reader Service.

#### `spec.topologyPolicy` — how fast lists change

| Field | Default | Description |
|---|---|---|
| `unhealthyThreshold` / `unhealthyAfter` | `3` / `5s` | Consecutive failures and minimum time before a reader leaves a list. |
| `healthyThreshold` / `healthyAfter` | `2` / `5s` | Consecutive successes and minimum time before it returns. |
| `missingThreshold` / `missingAfter` | `3` / `30s` | Absences from discovery before an instance is treated as gone. |
| `writerIsAlsoReader` | `false` | Also list the writer in the default reader group while real readers exist. |
| `dropOldWriterConnections` | `false` | `KILL_CLIENT` clients still on the old writer after a failover publish. |
| `bluegreen.enabled` | `true` | Track Blue/Green deployments for this cluster. |
| `bluegreen.switchTimeout` | `2m` | Budget for the whole switchover before recovery starts. |
| `bluegreen.switchResumeTimeout` | `30s` | Longest pause before `RESUME` in a two-step switch. |
| `bluegreen.suspendBlueWriteConnections` | `true` | Hold writes with `PAUSE` while the green writer is not yet writable. |
| `bluegreen.dropBlueConnections` | `true` | `KILL_CLIENT` clients still connected to blue after the hosts change. |

#### `spec.agent` — the PgBouncer sidecar

| Field | Default | Description |
|---|---|---|
| `image` | Manager image | Pin for the Agent image. Empty means "the image the leading Manager runs". |
| `imagePullPolicy`, `resources` | — | Applied to both the init container and the sidecar. |
| `logFormat` | `plain` | `plain` or `json`. |
| `upgradePolicy` | `rollout` | After an approval, `rollout` replaces the Agent image in every group, `smart` one group at a time (readers first, writer last), `none` never. |
| `upgradeWindow` | — | Cron expression (`0 3 * * *`, `CRON_TZ=Asia/Seoul 0 3 * * *`, `@daily`) that opens an approval. Empty means one approval per leader start. `@every` is rejected. |
| `selfResumeAfter` | `1m` | The Agent's own safety net: `RESUME` if a pause outlives this. |
| `podReclaimTimeout` | `5m` | How long a serving Pod may fail to Ack the current publication before the operator deletes it. |

### Secrets

| Secret | Keys | Used by |
|---|---|---|
| `spec.secrets.manager` | `admin_username`, `admin_password`, `stats_username`, `stats_password` | The Manager uses `admin_*` for discovery and probes (the account needs those privileges). The Agent mounts the file to reach PgBouncer's Admin console. |
| `spec.secrets.user` (optional) | `userlist.txt` | Rendered into PgBouncer's `auth_file`. Without it only the manager accounts are listed. |

### Manager flags

| Flag | Default | Description |
|---|---|---|
| `--watch-namespace` | all | Namespace to manage. |
| `--watch-names` | all | Comma-separated CR names. |
| `--leader-elect` | `true` | Only one replica changes the world. |
| `--reconcile-interval` / `--reconcile-fast-interval` | `1s` / `100ms` | Tick interval when stable / inside a failover or switchover window. |
| `--discovery-interval` | `3s` | SQL discovery cadence. |
| `--monitor-interval` / `-prepared-` / `-fast-` | `10s` / `1s` / `100ms` | Probe cadence: normal, Blue/Green prepared, switching. |
| `--postgres-timeout` | `1.5s` | Limit for one observation round. |
| `--postgres-connect-interval` | `10m` | Observation connection lifetime and reconnect backoff cap. |
| `--bluegreen-metadata-func` | `pg_catalog.get_blue_green_fast_switchover_metadata` | Switchover metadata function. |
| `--rds-api-region` / `--rds-api-interval` | SDK default / `5m` | RDS poller region and cadence. |
| `--rds-api-timeout` / `--rds-api-per-second` | `1.5s` / `10` | Per-call limit and page-rate cap. |
| `--metrics-bind-address` | `:8080` | Metrics and `/status`. |
| `--health-probe-bind-address` | `:8081` | `/healthz` and `/readyz`. |
| `--status-refresh-interval` | `5s` | Status screen refresh. |
| `--log-format` | `plain` | `plain` or `json`. |

Run `/manager --help` for the full list.

## Observability

**Conditions.** Every CR reports five conditions:

| Condition | Meaning when `True` |
|---|---|
| `Ready` | Every group's publication is Acked by every serving Pod. Otherwise the reason says why: `PendingAck`, `EvidenceUnknown`, `ContractMismatch`, `SelfResumed`. |
| `SpecAccepted` | The spec merged and validated. `SpecRejected` lists every violation. |
| `AgentCompatible` | Serving Agents speak the current wire contract. |
| `ReaderFallback` | The default reader group is serving from the writer. |
| `Transitioning` | A writer change or Blue/Green switchover is in progress. |

`status.transition`, `status.collect` and `status.report` carry the active window, the last approval and Agent rollout, and a per-group report of what is published and acknowledged.

**Status screen.** Every replica — leader or not — serves an uninterpreted snapshot of all managed CRs and their Agent annotations:

```bash
kubectl -n pgbouncer-aurora-system port-forward deploy/pgbouncer-aurora-operator 8080:8080
curl -s localhost:8080/status | jq '.TakenAt, (.Items | length)'
```

It returns `503` until the first snapshot is taken, so "no CRs" and "not read yet" never look alike. It exposes CR, instance and Pod names — do not put a Service or Ingress in front of it.

**Events.** Invalid `upgradeWindow` expressions, condition changes and a removed representative reader Service are reported as Kubernetes events.

## Development

```bash
make build      # bin/manager and bin/agent
make test       # go vet + go test -race, with envtest wired in
make check      # generate + test + diagram check + "generated files are committed"
make helm-check # lint the charts and compare their default render with deploy/
make image IMAGE=… PLATFORM=linux/arm64
```

The live harness for a dedicated Aurora cluster lives in [`test/live/`](test/live/README.md).

## Project status

| Area | Verified by |
|---|---|
| Decision logic (writer change, reader lists, Blue/Green, Agent rollout) | Unit tests, `-race` |
| Kubernetes writes (status commit, publication, workloads, traffic gate, group deletion, cutover, Pod reclaim) | envtest against a real 1.34.1 API server |
| Agent apply sequences (`PAUSE`/`RELOAD`/`KILL_CLIENT`/`RESUME`, self-resume, no `CancelRequest`) | Fakes plus a real Unix-socket test |
| Build, image, CRD generation | `make check`, `make image` |
| Real cluster install and Aurora rehearsals | minikube against a 3-instance Aurora PostgreSQL 17.9 test cluster: failover (4 runs), reader delete and add, Blue/Green switchover (3 runs; defects found in the first two were fixed) |
| **Production use** | **None yet** |

Treat this release as alpha and do not point it at production until it has run on a cluster shaped like yours.

## License

[Apache 2.0](LICENSE)
