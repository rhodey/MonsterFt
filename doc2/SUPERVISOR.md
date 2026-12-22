# Supervisor

Function notes for [src2/supervisor.js](../src2/supervisor.js), in source order.

## `Supervisor._loop`

Runs supervision attempts for the `'node'` and `'apply'` children, coordinating
startup, bidirectional heartbeats, repair restarts, and teardown.

### findings

- **Accepted (failed `_stopRun` / `setup.cleanup()` leaves `isClosed === false` without emitting `'close'`):**
  When `_stopRun(run)` throws inside `_loop()`'s `finally` block (for example, when
  `setup.cleanup()` fails after `open()`), `Supervisor` sets `isStopped = true`,
  emits `'error'`, and returns from `_loop()` while intentionally leaving
  `isClosed = false` and omitting `'close'`. This matches v1 (`src/supervisor.js`) so
  the supervisor does not falsely claim clean closure when cleanup failed, and so a
  subsequent `await supervisor.close()` still surfaces the retained cleanup error
  rather than silently resolving.
