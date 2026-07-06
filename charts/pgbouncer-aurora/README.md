# pgbouncer-aurora Helm chart

Installs one `PgBouncerAurora` custom resource and its related credential
Secret or ExternalSecret resources.

This chart can optionally install a dedicated operator through the
`pgbouncer-aurora-operator` subchart. The operator templates are not copied
into this chart; the operator chart remains the single source.

## Prerequisites

Install the CRD first:

```bash
helm install pgbouncer-aurora-crds charts/pgbouncer-aurora-crds
```

For `externalSecret.enabled=true`, install external-secrets.io CRDs first.

## Shared Operator Mode

Use one operator for many CRs:

```bash
helm install pgbouncer-aurora-operator charts/pgbouncer-aurora-operator \
  --namespace db-pgbouncer --create-namespace

helm dependency build charts/pgbouncer-aurora --skip-refresh

helm install pg-poc charts/pgbouncer-aurora \
  --namespace db-pgbouncer \
  --set skipCRDCheck=true \
  --set discovery.clusterName=pg-poc \
  --set discovery.domainName=xxxx.ap-northeast-2.rds.amazonaws.com \
  --set pgbouncer.image=db/pgbouncer:1.25.2
```

In shared mode, keep:

```yaml
operator:
  enabled: false
```

If you also run dedicated operators in the same namespace, configure the shared
operator with an explicit `watch.names` include list and exclude dedicated CRs.
Per-CR Lease claims prevent duplicate writes, but `watch.names` is still the
intended operator selection boundary.

## Dedicated Operator Mode

Install one operator per CR:

```bash
helm dependency build charts/pgbouncer-aurora --skip-refresh

helm install pg-poc charts/pgbouncer-aurora \
  --namespace db-pgbouncer --create-namespace \
  --set skipCRDCheck=true \
  --set operator.enabled=true \
  --set discovery.clusterName=pg-poc \
  --set discovery.domainName=xxxx.ap-northeast-2.rds.amazonaws.com \
  --set pgbouncer.image=db/pgbouncer:1.25.2
```

When `operator.enabled=true`, the subchart's `watch.names` is empty by default
and resolves to the CR name. The subchart also uses a release-scoped
leader-election ID so multiple dedicated operators in one namespace do not
share one Lease. The operator ID is auto-detected from the dedicated operator
Deployment unless `operator.operatorId` is set.

## Secret Modes

`operatorAuth` and `userlist` are independent. Each supports exactly one mode:

- `create: true`: create a plain Kubernetes Secret from values. Development only.
- `existingSecretName`: reference an existing Secret. Production recommended.
- `externalSecret.enabled: true`: render an external-secrets.io ExternalSecret.

If more than one mode is enabled for the same Secret, rendering fails.

For ExternalSecret remote references:

- `operatorAuth` usually reads `username` and `password` from properties inside
  a structured remote secret, so set `remoteRefs.username.property` and
  `remoteRefs.password.property`.
- `userlist` reads the PgBouncer `userlist.txt` file content as the entire
  remote secret value. Set only `userlist.externalSecret.remoteRefs.userlist.key`;
  `property` is not supported for the userlist ExternalSecret mode.

## CRD Checks

The chart fails with a clear message when it needs to render a
`PgBouncerAurora` CR but Helm cannot see the CRD.

Set `skipCRDCheck=true` for:

- `helm template`
- CI lint/template jobs
- Argo CD or Flux sync waves where the CRD chart is installed separately

This flag only disables the Helm Capabilities check. It does not skip CR
rendering.

## Values

The values file is intentionally close to `deploy/cr.yaml`:

- `discovery.*` renders `spec.discovery`
- `monitor.*` renders `spec.monitor`
- `pgbouncer.*` renders `spec.pgbouncer`
- `services.*` renders `spec.services`
- `topologyPolicy.removeAfterMissingCount` renders `spec.topologyPolicy.removeAfterMissingCount`
- `topologyPolicy.removeAfterMissingSeconds` renders `spec.topologyPolicy.removeAfterMissingSeconds`
- `topologyPolicy.removedInstanceRetention` renders `spec.topologyPolicy.removedInstanceRetention`

`pgbouncer.image` is required. The project publishes the operator image, not a
bundled PgBouncer image.
