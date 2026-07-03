# Design Notes

## Role Labels And Reader Fallback

The v0.1.1 failover model follows one rule:

> Trust declared roles; validate only the exceptions created by the operator.

That gives the system three separate concepts:

1. Pod template labels are role declarations. A template with `member-reader`
   means the instance is currently declared as an Aurora Reader. The operator
   does not remove that role-derived Reader label merely because the backend is
   restarting or not yet confirmed by the monitor.
2. Live Pod label patches manage exceptions. The main exception is a Writer Pod
   that temporarily also carries `member-reader` while Reader fallback is active.
3. Reader fallback is a temporary substitute. When a fresh monitor probe shows
   zero confirmed Readers, the current Writer is added to the Reader Service if
   `readerEmptyFallback.enabled=true`. When a real Reader is confirmed again,
   the Writer fallback label is removed after a real Reader Pod is observed.

## ReaderEmptyFallback Contract

`readerEmptyFallback` is an application contract, not just an operator switch.

- `enabled: true` prioritizes availability. The Reader Service stays non-empty
  by temporarily including the Writer when no Reader is confirmed. During that
  window a read connection can reach a Writer, so client target settings must
  allow `any` or `prefer-*` behavior rather than strict read-only/secondary.
- `enabled: false` prioritizes read-only purity. The operator never adds the
  Writer to the Reader Service. Strict read-only/secondary clients can use this
  mode, but connection attempts can fail while no Reader is confirmed or while
  the only Reader-role backend is still restarting.

In both modes, a declared Reader-role Pod can remain in the Reader Service while
its backend is down. With fallback enabled, the fallback Writer provides the live
path. With fallback disabled, applications must retry through that failure
window.

## Fallback Invariant

Fallback labels are reconciled from observed state on every reconcile:

> While, and only while, a fresh monitor observation reports zero confirmed
> Readers, Writer Pods carry the temporary `member-reader` fallback label.

Confirmed means:

- a monitor probe ran in this reconcile,
- the raw probe result was healthy,
- the observed role is Reader,
- the instance is not disabled.

If health is cached and no fresh probe ran, fallback is not newly created or
removed. This avoids fallback flapping from stale data.

Removal is add-first expressed as an idempotent condition: the operator removes
the Writer's fallback label only after it observes a real Reader Pod path. If it
crashes after observing the Reader but before removing the fallback, the next
reconcile repeats the same diff and converges. If a partial patch succeeds for
some Writer Pods and fails for others, the next reconcile removes the remaining
labels without rolling back the successful patches.

Status fields such as `ReaderFallback` and
`serviceSummary.reader.fallbackFromWriter` are records of the observed state.
They are not sequencing inputs. If status update timing differs from label patch
timing, the next reconcile recalculates from Pod labels, topology, and probe
results.
