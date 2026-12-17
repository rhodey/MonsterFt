# Supervisor

Function notes for [src/supervisor.js](../src/supervisor.js), in source order.
Trivial getters and promise helpers are omitted.

## `constructor`

Configures supervision of Gate and its child processes using a host-provided
setup callback.

### findings

no findings

## `_emitSafe`

Delivers lifecycle events and local diagnostics without allowing one listener
failure to prevent later listeners from running.

### findings

no findings

## `open`

Starts supervision and waits for its first successful startup. Repeated calls
share that initial wait; stopped supervisors cannot reopen.

### findings

no findings

## `_fail`

Marks the current supervision attempt as failed and stops Gate.

### findings

no findings

## `_delay`

Waits between attempts, allowing explicit shutdown to cancel the delay.

### findings

no findings

## `_validate`

Checks the setup result and normalizes the four child launch descriptions.

### findings

no findings

## `_spawn`

Launches and monitors a child process for the current supervision attempt.

### findings

no findings

## `_start`

Completes any approved repair before starting Gate and its database owners.

### findings

no findings

## `_stopRun`

Stops a supervision attempt and waits for child termination and host cleanup.
On ungraceful teardown without an existing repair reason, briefly drains
in-flight local `REPAIR_CORRUPT` replies before closing the local transport so a
child exit (`SIGCHLD`) racing ahead of IPC cannot hide corruption.
Optional graceful shutdown gives the database owners a chance to close first;
forced cleanup still runs if that fails.

### findings

no findings

## `close`

Permanently stops supervision and waits for the current attempt to shut down.
`close(true)` requests graceful owner closure first; `close()` remains forceful.
The first call selects the shutdown mode, and failures are retained without retries.

### findings

no findings

## `drainCmd`

Drains commands through the current Gate and shuts down supervision.

### findings

no findings

## `_loop`

Supervises node startup and runtime, arranging ordinary restarts or approved
automatic repair after owner shutdown. On a runtime `REPAIR_CORRUPT` reported
by a `Proc`, attempts one ordinary local restart at the current `(term, commitSeq)`
so local 2-of-3 DB1 self-healing can recover a single damaged DB1 before
escalating to online cluster repair.

### findings

no findings
