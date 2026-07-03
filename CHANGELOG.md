# Changelog

## v0.1.1 - Unreleased

### Changed

- Removed `spec.topologyPolicy.writerChangeConnectionHandling`. Writer changes now always roll the old/new Writer PgBouncer Deployments through role-based Pod template labels.
- Reader fallback now uses fresh confirmed Reader health. Preserved or missing Readers do not block Writer fallback when no Reader has been confirmed by the current Monitor result.
- PgBouncer Pods now render `terminationGracePeriodSeconds` with a default of `30` seconds. Set `spec.pgbouncer.terminationGracePeriodSeconds` to a lower value only when you intentionally want a shorter stale-connection tail during Writer-change rollouts.

### Migration

- Remove `spec.topologyPolicy.writerChangeConnectionHandling` from existing `PgBouncerAurora` manifests. Strict validation or GitOps pipelines can reject the removed field.
- Review PgBouncer rollout drain expectations before lowering `spec.pgbouncer.terminationGracePeriodSeconds`; shorter values reduce stale app→PgBouncer connection tail at the cost of a shorter graceful drain window.
