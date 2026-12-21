import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import * as wire from '../src2/wire.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterEngine } from '../src2/monster.js'

function makeCluster(n, applyFn, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-cp-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 41))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const nodes = new Map()
  let intercept = null

  const send = (from) => (to, frame) => {
    const target = nodes.get(to)
    if (!target) { return }
    if (intercept) {
      const msg = wire.decodeFrame(frame)
      const res = intercept(from, to, msg)
      if (res === false) { return }
      if (res && typeof res === 'object') {
        setImmediate(() => target.onReceive(wire.encodeFrame(res)))
        return
      }
    }
    setImmediate(() => target.onReceive(frame))
  }

  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), path.join(dir, id), applyFn, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 400,
      viewChangeTimeout: 200,
      heartbeatInterval: 80,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: opts.appendTimeout ?? 2_000,
      tickInterval: 10,
      engineClass: MonsterEngine,
    })
    node.on('error', () => {})
    nodes.set(id, node)
  }

  return {
    peers,
    nodes,
    setIntercept(fn) { intercept = fn },
    async openAll() {
      await Promise.all([...nodes.values()].map((node) => node.open()))
    },
    async closeAll() {
      await Promise.allSettled([...nodes.values()].map((node) => node.close()))
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

const batchApply = (db, data, _view, seq) => {
  if (seq === 0n) {
    db.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT')
    return null
  }
  const op = JSON.parse(data.toString('utf8'))
  db.prepare('INSERT INTO items (id, name) VALUES (?, ?)').run(op.id, op.name)
  if (op.failAfterInsert) {
    throw new Err.ErrorWithCode('simulated app failure', Err.APPLY_ERROR)
  }
  return { inserted: op.id }
}

test('client-proof: appendBatch savepoint isolation, appendWithProof, and off-host verifyClientReceipt', async (t) => {
  const cluster = makeCluster(4, batchApply)
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    await cluster.nodes.get('n1').awaitLeader(true)

    // 1. appendBatchWithProof on leader: item 2 fails after INSERT -> rolled back by SAVEPOINT!
    const [seq1, outcomes1, qc1] = await cluster.nodes.get('n0').appendBatchWithProof([
      Buffer.from(JSON.stringify({ id: 1, name: 'ok1' })),
      Buffer.from(JSON.stringify({ id: 2, name: 'rollback_me', failAfterInsert: true })),
      Buffer.from(JSON.stringify({ id: 3, name: 'ok3' })),
    ])
    t.equal(seq1, 1n, 'batch committed at seq 1')
    t.equal(outcomes1[0].status, 'fulfilled', 'item 0 fulfilled')
    t.deepEqual(outcomes1[0].value, { inserted: 1 }, 'item 0 value')
    t.equal(outcomes1[1].status, 'rejected', 'item 1 rejected')
    t.equal(outcomes1[1].reason.message, 'simulated app failure', 'item 1 error preserved')
    t.equal(outcomes1[2].status, 'fulfilled', 'item 2 fulfilled')
    t.deepEqual(outcomes1[2].value, { inserted: 3 }, 'item 2 value')

    // Off-host client verifies SyncQC using ONLY cluster public keys!
    t.equal(C.verifyClientReceipt(cluster.peers, 3, seq1, outcomes1, qc1), true, 'off-host verifyClientReceipt passes')
    const tamperedOutcomes = [{ status: 'fulfilled', value: { inserted: 999 } }, outcomes1[1], outcomes1[2]]
    t.equal(C.verifyClientReceipt(cluster.peers, 3, seq1, tamperedOutcomes, qc1), false, 'tampered outcome rejected')

    // Verify SQLite SAVEPOINT rolled back item 2 across all 4 replicas!
    for (const [id, node] of cluster.nodes) {
      const rows = node.applyRunner.db.prepare('SELECT id, name FROM items ORDER BY id').all()
        .map((r) => ({ id: Number(r.id), name: r.name }))
      t.deepEqual(rows, [{ id: 1, name: 'ok1' }, { id: 3, name: 'ok3' }], `${id} rolled back item 2 via SAVEPOINT`)
    }

    // 2. appendWithProof forwarded through non-leader replica n1!
    const [seq2, val2, qc2] = await cluster.nodes.get('n1').appendWithProof(
      Buffer.from(JSON.stringify({ id: 4, name: 'via_replica' })),
    )
    t.equal(seq2, 2n, 'forwarded appendWithProof committed at seq 2')
    t.deepEqual(val2, { inserted: 4 }, 'forwarded result matches')
    t.equal(
      C.verifyClientReceipt(cluster.peers, 3, seq2, [{ status: 'fulfilled', value: val2 }], qc2),
      true,
      'forwarded SyncQC verifies off-host',
    )
  } finally {
    await cluster.closeAll()
  }
})

test('client-proof: replica rejects Byzantine leader tampered forward_ack SyncQC', async (t) => {
  const cluster = makeCluster(4, batchApply, { appendTimeout: 250 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    await cluster.nodes.get('n1').awaitLeader(true)

    const warns = []
    cluster.nodes.get('n1').on('warn', (err) => warns.push(err))

    // Intercept leader's forward_ack to n1 and tamper with the returned outcome!
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n1' && msg.type === 'forward_ack') {
        return {
          ...msg,
          results: [[0, { inserted: 999999 }]],
        }
      }
      return true
    })

    let caught = null
    try {
      await cluster.nodes.get('n1').append(Buffer.from(JSON.stringify({ id: 10, name: 'honest' })))
    } catch (err) {
      caught = err
    }
    t.equal(caught?.code, Err.APPEND_TIMEOUT, 'replica never accepted tampered forward_ack (timed out safely)')
    t.equal(warns.some((w) => w.code === Err.QC_INVALID), true, 'replica warned QC_INVALID on tampered forward_ack')
  } finally {
    await cluster.closeAll()
  }
})
