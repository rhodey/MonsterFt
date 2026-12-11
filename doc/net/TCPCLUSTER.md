# TCP cluster transport

Function notes for [src/net/tcpcluster.js](../../src/net/tcpcluster.js), in source order.
Trivial getters and forwarding methods are omitted.

## `constructor`

Configures peer addresses and connection lifecycle for a cluster transport.

### findings

no findings

## `_cancel`

Cancels pending connection work and stops peer routing.

### findings

no findings

## `_connectionError`

Reports framing and socket errors on accepted connections as local warnings.

### findings

no findings

## `send`

Sends a frame to a peer or drops it when disconnected or overloaded.

### findings

- Accepted: outbound byte and message limits (`maxQueuedBytes` / `maxQueuedMessages`) apply per peer connection, so worst-case outbound buffering scales as `(N - 1) × maxQueuedBytes` across `N` peers. Tune `FT_MAX_QUEUED_BYTES` and `FT_NET_MAX_QUEUED_MESSAGES` if deploying with many peers.

## `_retry`

Schedules a peer reconnection attempt.

### findings

no findings

## `_installOutgoing`

Installs the connection for sends to a peer and schedules a new dial when it closes.

### findings

no findings

## `_connect`

Attempts to establish an outgoing peer connection.

### findings

no findings

## `_start`

Starts listening and connecting to peers, delivering received frames without
waiting for every peer to be online.

### findings

no findings
