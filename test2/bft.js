import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'tape'
import * as C from '../src2/crypto.js'
import { Executor } from '../src2/executor.js'
import { ProtocolStore } from '../src2/storage.js'
import { BftEngine, LEADER } from '../src2/bft.js'
import * as wire from '../src2/wire.js'

function createBftCluster(n, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-bft-'))
  const peers = {}
  const secrets = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 1))
    peers[id] = kp.publicKey
    secrets.set(id, kp.secretKey)
  }
  const { nodes, pubKeys } = C.normalizePeers(peers)
  const cid = C.clusterId(pubKeys)
  const queue = []
  const instances = new Map()
  const isolated = new Set()
  let now = 0

  for (const id of nodes) {
    const store = new ProtocolStore(path.join(dir, id))
    store.open()
    const executor = new Executor()
    const events = []
    const host = {
      id,
      nodes,
      pubKeys,
      secretKey: secrets.get(id),
      store,
      executor,
      output(to, message) {
        // Round-trip through MessagePack framing to catch any serialization bug.
        const frame = wire.encodeFrame({ to, message })
        queue.push({ from: id, to, frame })
      },
      emitEvent(type, payload) { events.push({ type, payload }) },
      warn(err) { events.push({ type: 'warn', payload: err }) },
    }
    const engine = new BftEngine(host, opts)
    instances.set(id, { id, host, store, executor, engine, events })
  }

  function stepAll(dt = 0) {
    now += dt
    for (const inst of instances.values()) {
      if (isolated.has(inst.id)) { continue }
      inst.store.inTransaction(() => {
        inst.executor.run(now, () => {})
      })
    }
    let guard = 0
    while (queue.length > 0 && guard++ < 5_000) {
      const pkt = queue.shift()
      if (isolated.has(pkt.from) || isolated.has(pkt.to)) { continue }
      const target = instances.get(pkt.to)
      const decoded = wire.decodeFrame(pkt.frame)
      target.store.inTransaction(() => {
        target.executor.run(now, () => target.engine.onMessage(decoded.message))
      })
    }
  }

  function start() {
    for (const inst of instances.values()) {
      inst.store.inTransaction(() => inst.executor.run(now, () => inst.engine.start()))
    }
    stepAll(0)
  }

  function leader() {
    for (const inst of instances.values()) {
      if (!isolated.has(inst.id) && inst.engine.state === LEADER) { return inst }
    }
    return null
  }

  function close() {
    for (const inst of instances.values()) {
      inst.engine.stop()
      inst.store.close()
    }
    fs.rmSync(dir, { recursive: true, force: true })
  }

  return { dir, nodes, peers, pubKeys, cid, secrets, instances, isolated, queue, stepAll, start, leader, close, get now() { return now } }
}

test('bft: N=4, N=7, N=10 genesis seq=0, 2-round commits, and backward hash-chain catch-up', (t) => {
  for (const n of [4, 7, 10]) {
    const c = createBftCluster(n, { viewTimeout: 1_000, rpcMax: 4 })
    try {
      c.start()
      const ldr = c.leader()
      t.ok(ldr, `N=${n}: view 0 leader elected`)
      t.equal(ldr.engine.commitSeq, 0n, `N=${n}: genesis seq=0 committed automatically`)

      // Isolate one replica while committing 12 entries (multi-page catch-up at rpcMax=4).
      const laggingId = c.nodes[n - 1]
      c.isolated.add(laggingId)
      for (let i = 1; i <= 12; i++) {
        ldr.store.inTransaction(() => {
          ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from(`entry-${i}`)))
        })
        c.stepAll(5)
      }
      t.equal(ldr.engine.commitSeq, 12n, `N=${n}: leader committed seq 12 with 1 replica offline`)
      t.equal(c.instances.get(laggingId).engine.commitSeq, 0n, `N=${n}: isolated replica stayed at 0`)

      // Reconnect lagging replica; heartbeat triggers backward hash-chain catch-up across 3 pages!
      c.isolated.delete(laggingId)
      c.stepAll(400)
      c.stepAll(50)
      const caught = c.instances.get(laggingId).engine
      t.equal(caught.commitSeq, 12n, `N=${n}: lagging replica caught up backwards to seq 12`)
      for (let s = 0n; s <= 12n; s++) {
        t.ok(
          caught.log.get(s).entryHash.equals(ldr.engine.log.get(s).entryHash),
          `N=${n}: hash at seq ${s} matches leader`,
        )
      }
    } finally {
      c.close()
    }
  }
  t.end()
})

export { createBftCluster }
