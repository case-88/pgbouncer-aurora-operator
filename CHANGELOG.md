# Changelog

## v0.1.1 - 2026-07-04

### Changed

- Operator leader election ID now defaults to the running Deployment identity when it can be detected from the Pod owner chain.
- Operators now claim each `PgBouncerAurora` CR through a per-CR `coordination.k8s.io/Lease` before running discovery, monitor, metadata refresh, status updates, or child-resource writes.
- Removed `spec.topologyPolicy.writerChangeConnectionHandling`. Writer changes now always roll the old/new Writer PgBouncer Deployments through role-based Pod template labels.
- Reader fallback now uses fresh confirmed Reader health. Preserved or missing Readers do not block Writer fallback when no Reader has been confirmed by the current Monitor result.
- Reader Service traffic membership now follows monitor health thresholds. Confirmed unhealthy Readers are removed from the Reader Service even if topology still reports them as Readers, while Writer-transition handling keeps the demoted old Writer path available during failover.
- Role labels no longer revive Reader traffic membership by themselves. A retained or recreated Pod must still be part of the planned traffic membership before it receives the `member-reader`/`member-writer` Service labels.
- PgBouncer Pods now render `terminationGracePeriodSeconds` with a default of `30` seconds. Set `spec.pgbouncer.terminationGracePeriodSeconds` to a lower value only when you intentionally want a shorter stale-connection tail during Writer-change rollouts.
- Monitor unhealthy observations are logged as state changes instead of repeated error stack traces when the scheduler is carrying cached health.

### Migration

- Rolling upgrade note: older Pods used the built-in leader election ID while this version auto-detects the Deployment identity. If you need a strictly single-leader transition during upgrade, scale the operator to one replica first or pin `--leader-election-id` to the old value for the transition.
- If you move a CR between operator Deployments, stop or exclude the old operator and delete the per-CR claim Lease (`pgba-claim-<cr-name>`) for immediate handoff; otherwise takeover happens after the claim TTL.
- Remove `spec.topologyPolicy.writerChangeConnectionHandling` from existing `PgBouncerAurora` manifests. Strict validation or GitOps pipelines can reject the removed field.
- Review PgBouncer rollout drain expectations before lowering `spec.pgbouncer.terminationGracePeriodSeconds`; shorter values reduce stale app→PgBouncer connection tail at the cost of a shorter graceful drain window.
