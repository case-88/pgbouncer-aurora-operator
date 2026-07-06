# Changelog

## v0.2.0 - 2026-07-07

### Changed

- Traffic routing rebuilt around explicit Pod labels: `member-writer`/`member-reader` membership plus a `traffic` label (`true`/`false`/`none`). Role Services select membership and `traffic="true"` together, and every Pod carries `member-any` for Reader fallback.
- Reconcile pipeline refactored into observe → decide → apply layers: snapshot assembly, a pure planner with per-scenario decision files, and a controller apply layer that owns all Kubernetes writes.
- Reader fallback to the Writer is now built-in and always on. When no healthy Reader exists, the Reader Service selector switches to `member-any` without a rollout.
- `healthy` now means exactly that the monitor probe succeeded. PgBouncer Pod readiness is tracked as a separate signal, and a Reader serves traffic only when both hold.
- Missing-instance debounce now requires both `removeAfterMissingCount` and the new `spec.topologyPolicy.removeAfterMissingSeconds` before an instance loses traffic.
- Fresh RDS metadata reporting an instance as `deleting` skips the missing debounce and detaches traffic immediately. Completed RDS metadata refreshes also pull the next discovery forward instead of waiting for the periodic interval.
- Operator logs overhauled into human-readable one-line messages: failover window open/close, health transitions, reader fallback start/end, topology changes, and deleting-instance detection.
- CR status now reports the active failover window (`status.failoverWindow`) and per-instance monitor failure kind.
- Status page lists EndpointSlices once per refresh and filters them per resource.

### Removed

- `spec.topologyPolicy.zoneAware` (zone-aware placement) has been removed.
- `spec.topologyPolicy.readerEmptyFallback` has been removed; Reader fallback is always enabled.

### Migration

- Apply the v0.2.0 CRD before upgrading the operator.
- Remove `spec.topologyPolicy.zoneAware` and `spec.topologyPolicy.readerEmptyFallback` from existing `PgBouncerAurora` manifests. Strict validation or GitOps pipelines can reject the removed fields.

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
