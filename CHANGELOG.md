# Changelog

## v0.1.1 - Unreleased

### Changed

- Removed `spec.topologyPolicy.writerChangeConnectionHandling`. Writer changes now always roll the old/new Writer PgBouncer Deployments through role-based Pod template labels.
- Reader fallback now uses fresh confirmed Reader health. Preserved or missing Readers do not block Writer fallback when no Reader has been confirmed by the current Monitor result.
- PgBouncer Pods now render `terminationGracePeriodSeconds` with a default of `10` seconds. Set `spec.pgbouncer.terminationGracePeriodSeconds` to a higher value if your workload needs longer graceful drain during rollouts.

### Migration

- Remove `spec.topologyPolicy.writerChangeConnectionHandling` from existing `PgBouncerAurora` manifests. Strict validation or GitOps pipelines can reject the removed field.
- Review PgBouncer rollout drain expectations. The default stale app→PgBouncer connection tail is now bounded by a 10-second Pod termination grace instead of the Kubernetes default 30 seconds.
