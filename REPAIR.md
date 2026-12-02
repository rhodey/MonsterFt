# MonsterFt online repair

Online repair is enabled by default. Pass `repairPages` and `repairTimeout` to
`MonsterProc` to change its hash-group size and total attempt timeout:

```js
const procOptions = {
  repairPages: 256,
  repairTimeout: 900_000,
}
```

Both options must be positive, or both must be zero to disable repair. Size the
databases and configure retention so copying and validating them, followed by
normal replication catch-up, can finish before required history is discarded.

`Supervisor` handles repair after a repair fence or an unreadable database stops
startup. It first stops and reaps the previous owners. An optional Gate callback
can then decline the attempt:

```js
const gateOptions = {
  beforeRepair({ id, reason }) {
    console.warn(`${id}: online repair requested`, reason)
    return true
  },
}
```

The callback may return a Promise. Returning false leaves the node stopped;
throwing reports an error and also leaves it stopped. Disabled repair does not
call the callback. Each new attempt has a fresh total deadline; retries within
an attempt do not extend it.

Owner error handlers should give coordinated shutdown time to complete for the
`REPAIR_NO_QUORUM`, `REPAIR_OUTSIDE`, `REPAIR_NO_REPL`, and `REPAIR_STARTUP` error
codes. `REPAIR_STARTUP` identifies startup database failures; the original message,
local stack, and SQLite `sqlCode` remain available. The process examples allow
five seconds before exiting themselves.

The target remains outside Raft during repair. The leader supplies DB1 and
coordinates DB2 page agreement among healthy members. In a three-member cluster,
both remaining members must agree. A successful installation is validated before
normal owners reopen and the node resumes ordinary Raft operation. If an attempt
fails or expires, Supervisor can start another attempt after cleanup and the
callback. An interrupted installation remains marked for repair across restarts.

Hosts managing owners without `Supervisor` must stop and reap all old owners,
then call `await oldGate.prepareAutoRepair()`. A non-null result can be passed to
`await freshGate.repair(context)` on a fresh transport before launching any
replacement owners. After that resolves, launch the owners and call
`await freshGate.open()` normally.

There is no offline `certify` API. Automatic repair requires a healthy leader and
enough remaining members to agree on the donated DB2 pages. Recovery of a cluster
that cannot form this agreement remains an operator task.

## Copyright
LOCK HOST, INC. 2026. GNU AGPLv3.

Commercial license contact: hello@lock.host.
