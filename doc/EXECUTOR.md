# Executor

Function notes for [src/executor.js](../src/executor.js), in source order.
Trivial initialization and queue helpers are omitted.

## `drain`

Runs queued tasks until no runnable work remains.

### findings

no findings

## `after`

Schedules a cancellable one-time or repeating task on the protocol clock.

### findings

no findings

## `run`

Processes one ordered protocol input with its runnable work and due timers.

### findings

- **Accepted: input work takes priority over due timers.** A reply or heartbeat
  can cancel or renew an already-due deadline before its callback runs. This
  deliberately allows queueing grace because Gate timestamps inputs at dispatch,
  rather than message arrival. Ft Rust preserves the same behavior.
