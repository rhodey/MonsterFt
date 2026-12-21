import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import * as wire from '../src2/wire.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterEngine } from '../src2/monster.js'

function makeTestCluster(n, applyFactory, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-m-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 21))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const nodes = new Map()
  const dropped = new Set()
  let intercept = null

  const send = (from) => (to, frame) => {
    if (dropped.has(from) || dropped.has(to)) { return }
    const target = nodes.get(to)
    if (!target) { return }
    if (intercept) {
      const msg = wire.decodeFrame(frame)
      const res = intercept(from, to, msg, frame)
      if (res === false) { return }
      if (Buffer.isBuffer(res)) {
        setImmediate(() => target.onReceive(res))
        return
      }
      if (res && typeof res === 'object') {
        setImmediate(() => target.onReceive(wire.encodeFrame(res)))
        return
      }
    }
    setImmediate(() => target.onReceive(frame))
  }

  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const dbPath = path.join(dir, id)
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), dbPath, applyFactory(id), {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 300,
      viewChangeTimeout: 150,
      heartbeatInterval: 60,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: 3_000,
      tickInterval: 10,
      engineClass: MonsterEngine,
      ...opts,
    })
    node.on('error', () => {})
    nodes.set(id, node)
  }

  return {
    dir,
    peers,
    keys,
    nodes,
    dropped,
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

function kvApply(hooks = {}) {
  return (id) => (db, data, view, seq, index) => {
    if (hooks.onCall) { hooks.onCall(id, data, view, seq, index) }
    if (seq === 0n) {
      db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    if (hooks.override) {
      const res = hooks.override(id, db, op, view, seq, index)
      if (res !== undefined) { return res }
    }
    if (op.fail) { throw new Error(op.fail) }
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}=${op.v}@${view}:${seq}`
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitUntil(pred, timeoutMs = 5_000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    if (pred()) { return true }
    await sleep(15)
  }
  return false
}

test('monster: genesis seq=0, CMD -> Apply -> SyncQC, and catch-up replay', async (t) => {
  const cluster = makeTestCluster(4, kvApply())
  try {
    // Isolate n3 before opening so it catches up backwards later.
    cluster.dropped.add('n3')
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    t.equal(cluster.nodes.get('n0').commitSeq, 0n, 'genesis seq=0 committed')

    const [seq1, v1] = await cluster.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'a', v: '1' })))
    const [seq2, v2] = await cluster.nodes.get('n1').append(Buffer.from(JSON.stringify({ k: 'b', v: '2' })))
    t.equal(seq1, 1n, 'first CMD at seq 1')
    t.equal(v1, 'a=1@0:1', 'leader append returned apply result')
    t.equal(seq2, 2n, 'forwarded CMD at seq 2')
    t.equal(v2, 'b=2@0:2', 'forwarded append returned apply result')

    // Reconnect n3 and verify it catches up backwards AND replays Apply forward!
    cluster.dropped.delete('n3')
    const caught = await waitUntil(() => cluster.nodes.get('n3').engine.appliedSeq === 2n)
    t.equal(caught, true, 'n3 caught up and replayed Apply to seq 2')

    for (const [id, node] of cluster.nodes) {
      const rows = node.applyRunner.db.prepare('SELECT k, v FROM kv ORDER BY k').all()
        .map((r) => ({ k: r.k, v: r.v }))
      t.deepEqual(rows, [{ k: 'a', v: '1' }, { k: 'b', v: '2' }], `${id} DB2 state matches`)
    }
  } finally {
    await cluster.closeAll()
  }
})

test('monster: view change mid-CMD executes apply() EXACTLY ONCE per replica', async (t) => {
  const execCounts = new Map()
  const cluster = makeTestCluster(4, kvApply({
    onCall: (id, _data, _view, seq) => {
      if (seq === 1n) { execCounts.set(id, (execCounts.get(id) ?? 0) + 1) }
    },
  }))
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    const synced0 = await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 0n))
    t.equal(synced0, true, 'all 4 nodes completed genesis seq 0')

    // Drop all messages to n3 and drop sync_votes for seq 1 so PrepareQC(0, 1) completes
    // on n0, n1, n2 (they run apply() for seq 1!) WITHOUT committing SyncQC(0, 1).
    cluster.setIntercept((from, to, msg) => {
      if (msg.seq === 1n && msg.view === 0n) {
        if (to === 'n3') { return false }
        if (msg.type === 'sync_vote') { return false }
      }
      return true
    })

    const appendPromise = cluster.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'once', v: 'yes' })))
    appendPromise.catch(() => {}) // Will reject with NOT_LEADER when n0 crashes.

    const prepared = await waitUntil(() =>
      cluster.nodes.get('n1').engine.pendingCommand?.seq === 1n &&
      cluster.nodes.get('n2').engine.pendingCommand?.seq === 1n,
    )
    t.equal(prepared, true, 'n1 and n2 executed Apply after PrepareQC(0, 1)')
    t.equal(cluster.nodes.get('n1').commitSeq, 0n, 'seq 1 not yet committed in view 0')
    t.equal(execCounts.get('n1'), 1, 'n1 executed seq 1 once before view change')
    t.equal(execCounts.get('n3') ?? 0, 0, 'n3 has not executed seq 1 yet')

    // Crash n0 (old leader) and lift intercept; n1 becomes view 1 leader and completes seq 1!
    cluster.dropped.add('n0')
    cluster.setIntercept(null)

    const recovered = await waitUntil(() =>
      cluster.nodes.get('n1').engine.appliedSeq >= 1n &&
      cluster.nodes.get('n2').engine.appliedSeq >= 1n &&
      cluster.nodes.get('n3').engine.appliedSeq >= 1n,
    )
    t.equal(recovered, true, 'view 1 leader completed locked seq 1 across survivors')
    t.equal(execCounts.get('n1'), 1, 'n1 did NOT re-execute apply() on view change!')
    t.equal(execCounts.get('n2'), 1, 'n2 did NOT re-execute apply() on view change!')
    t.equal(execCounts.get('n3'), 1, 'n3 executed apply() exactly once in view 1!')

    for (const id of ['n1', 'n2', 'n3']) {
      const rows = cluster.nodes.get(id).applyRunner.db.prepare('SELECT k, v FROM kv').all()
        .map((r) => ({ k: r.k, v: r.v }))
      t.deepEqual(rows, [{ k: 'once', v: 'yes' }], `${id} has committed locked row`)
    }
  } finally {
    await cluster.closeAll()
  }
})

test('monster: local DB2 divergence fences corrupted replica with REPAIR_OUTSIDE while cluster survives', async (t) => {
  const cluster = makeTestCluster(4, kvApply({
    override: (id, db, op) => {
      if (id === 'n3' && op.k === 'corrupt_me') {
        // Simulate silent local hardware bit-flip producing wrong DB2 write on n3.
        db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, 'BITFLIP')
        return 'CORRUPTED'
      }
      return undefined
    },
  }))
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    const n3Error = new Promise((resolve) => cluster.nodes.get('n3').once('error', resolve))

    const [seq1, val1] = await cluster.nodes.get('n0').append(
      Buffer.from(JSON.stringify({ k: 'corrupt_me', v: 'good' })),
    )
    t.equal(seq1, 1n, 'healthy quorum Q=3 committed CMD despite n3 divergence')
    t.equal(val1, 'corrupt_me=good@0:1', 'healthy leader returned honest outcome')

    const err = await n3Error
    t.equal(err.code, Err.REPAIR_OUTSIDE, 'divergent replica fenced itself with REPAIR_OUTSIDE')
    t.equal(cluster.nodes.get('n3').repairNeeded, true, 'n3 marked repairNeeded')

    // Healthy cluster continues serving commands cleanly.
    const [seq2] = await cluster.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'after', v: 'ok' })))
    t.equal(seq2, 2n, 'healthy 3-node quorum keeps committing')
  } finally {
    await cluster.closeAll()
  }
})

test('monster: forged NoQuorumProof ignored; genuine f+1 divergence halts with REPAIR_NO_QUORUM', async (t) => {
  const cluster = makeTestCluster(4, kvApply({
    override: (id, db, op) => {
      if (op.k === 'split') {
        // Non-deterministic execution: every node produces a distinct value!
        db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, id)
        return id
      }
      return undefined
    },
  }))
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)

    // Inject a forged NoQuorumProof with only f=1 dissenting vote to n1 -> must be ignored!
    const hFake = Buffer.alloc(16, 7)
    const dA = Buffer.alloc(16, 1)
    const dB = Buffer.alloc(16, 2)
    const forged = {
      type: 'no_quorum',
      from: 'n0',
      proof: {
        kind: 'no_quorum',
        view: 0n,
        seq: 1n,
        entryHash: hFake,
        votes: [
          ['n0', dA, C.signSyncVote(0n, 1n, hFake, dA, cluster.keys.get('n0').secretKey)],
          ['n3', dB, C.signSyncVote(0n, 1n, hFake, dB, cluster.keys.get('n3').secretKey)],
        ],
      },
    }
    cluster.nodes.get('n1').onReceive(wire.encodeFrame(forged))
    await sleep(40)
    t.equal(cluster.nodes.get('n1').isOpen, true, 'n1 ignored forged NoQuorumProof with only f=1 conflict')

    // Now trigger genuine divergence across all 4 nodes -> verified NoQuorumProof halts cluster!
    const errs = Promise.all([...cluster.nodes.values()].map(
      (node) => new Promise((resolve) => node.once('error', resolve)),
    ))
    let appendErr = null
    try {
      await cluster.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'split', v: 'x' })))
    } catch (err) {
      appendErr = err
    }
    t.equal(appendErr?.code, Err.REPAIR_NO_QUORUM, 'append rejected with REPAIR_NO_QUORUM')
    const nodeErrs = await errs
    for (let i = 0; i < 4; i++) {
      t.equal(nodeErrs[i].code, Err.REPAIR_NO_QUORUM, `n${i} verified NoQuorumProof and halted`)
    }
  } finally {
    await cluster.closeAll()
  }
})
