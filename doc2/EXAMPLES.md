# Examples

Notes for [example1/](../example1/), [example2/](../example2/), and [example3/](../example3/).

## `example2/` and `example3/`

Concise 4-node Tier-1 BFT supervised cluster demos using `MonsterNode`, `MonsterApply`,
`Supervisor`, `TcpCluster`, and `UdxRouter`.

### findings

- **Accepted (concise UDS socket wiring in `example2/` and `example3/`):**
  `node.js` and `apply.js` intentionally keep `localSend` and UDS socket handlers
  minimal (direct `.write(frame)` without extra `canSend()` backpressure wrappers or
  secondary socket-close scaffolding). Broken local sockets already terminate the child
  via `'error'` / `'close'` handlers or bidirectional `Supervisor` heartbeats. Keep the
  example code short and readable rather than adding production transport boilerplate.
- **Accepted (`example3/server.js` demo-only external service trust model):**
  `example3/server.js` is a local demo HTTP service illustrating idempotent external
  side effects (`POST` reports with `MonsterFt-Node-Id` header and `GET` frozen
  observations) for a 4-node (`Q = 3`) cluster. It intentionally omits production
  authentication (such as mTLS or Ed25519 request signatures on external HTTP calls)
  to keep the example concise.
