import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterEngine } from '../src2/monster.js'

function makeRetentionCluster(n, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-ret-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 61))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const nodes = new Map()
  const dropped = new Set()

  const send = (from) => (to, frame) => {
    if (dropped.has(from) || dropped.has(to)) { return }
    const target = nodes.get(to)
    if (target) { setImmediate(() => target.onReceive(frame)) }
  }

  const apply = (db, data, _view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE log_kv (k INTEGER PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const v = data.toString('utf8')
    db.prepare('INSERT INTO log_kv (k, v) VALUES (?, ?)').run(seq, v)
    return v
  }

  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), path.join(dir, id), apply, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 400,
      viewChangeTimeout: 200,
      heartbeatInterval: 60,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: 3_000,
      tickInterval: 10,
      keepTarget: opts.keepTarget ?? 4,
      keepTrigger: opts.keepTrigger ?? 6,
      engineClass: MonsterEngine,
    })
    node.on('error', () => {})
    nodes.set(id, node)
  }

  return {
    nodes,
    dropped,
    async openAll() {
      await Promise.all([...nodes.values()].map((node) => node.open()))
    },
    async closeAll() {
      await Promise.allSettled([...nodes.values()].map((node) => node.close()))
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('retention: keepTarget/keepTrigger prunes bft_log and lagging replica halts with REPAIR_NO_REPL', async (t) => {
  const cluster = makeRetentionCluster(4, { keepTarget: 4, keepTrigger: 6 })
  try {
    cluster.dropped.add('n3')
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)

    for (let i = 1; i <= 8; i++) {
      const [seq] = await cluster.nodes.get('n0').append(Buffer.from(`v${i}`))
      t.equal(seq, BigInt(i), `committed seq ${i}`)
    }

    // All 3 online nodes should have pruned older bft_log entries while keeping >= 4 entries.
    const begin0 = cluster.nodes.get('n0').store.log.begin
    t.ok(begin0 >= 3n, `leader pruned log.begin to ${begin0}`)
    t.ok(cluster.nodes.get('n0').commitSeq - begin0 + 1n >= 4n, 'retained at least keepTarget entries')

    // Reconnect n3 (which is still at commitSeq = -1): f+1 = 2 peers respond forgot=true -> REPAIR_NO_REPL!
    const n3ErrPromise = new Promise((resolve) => cluster.nodes.get('n3').once('error', resolve))
    cluster.dropped.delete('n3')
    const err = await n3ErrPromise
    t.equal(err.code, Err.REPAIR_NO_REPL, 'pruned-behind replica halts with REPAIR_NO_REPL')
    t.equal(cluster.nodes.get('n3').repairNeeded, true, 'n3 marks repairNeeded')
  } finally {
    await cluster.closeAll()
  }
})

test('retention: drainCmd finishes in-flight command and rejects new appends with DRAINING', async (t) => {
  const cluster = makeRetentionCluster(4, { keepTarget: 0 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)

    const p1 = cluster.nodes.get('n0').append(Buffer.from('in-flight'))
    const drainPromise = cluster.nodes.get('n0').drainCmd()

    let drainErr = null
    try {
      await cluster.nodes.get('n0').append(Buffer.from('after-drain'))
    } catch (err) {
      drainErr = err
    }
    t.equal(drainErr?.code, Err.DRAINING, 'append after drainCmd rejected with DRAINING')

    const [seq1, val1] = await p1
    t.equal(seq1, 1n, 'in-flight command finished cleanly')
    t.equal(val1, 'in-flight', 'in-flight result intact')
    await drainPromise
    t.pass('drainCmd resolved once in-flight command completed')
  } finally {
    await cluster.closeAll()
  }
})
