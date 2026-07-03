# pgbouncer-aurora-crds Helm chart

Installs only the `PgBouncerAurora` CustomResourceDefinition.

The CRD is placed under `templates/` instead of Helm's special `crds/`
directory so `helm upgrade` can update the CRD schema.

## Install

```bash
helm install pgbouncer-aurora-crds charts/pgbouncer-aurora-crds
```

## Upgrade

```bash
helm upgrade pgbouncer-aurora-crds charts/pgbouncer-aurora-crds
```

## Delete

By default, the rendered CRD has:

```yaml
helm.sh/resource-policy: keep
```

This prevents `helm uninstall` from deleting the CRD. Keep this default unless
you deliberately want to delete every `PgBouncerAurora` custom resource.

To opt out:

```bash
helm upgrade pgbouncer-aurora-crds charts/pgbouncer-aurora-crds \
  --set resourcePolicy.keep=false
```

Then uninstall the release only after all `PgBouncerAurora` CRs are removed or
backed up.
