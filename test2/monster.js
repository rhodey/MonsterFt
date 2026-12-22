import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import * as wire from '../src2/wire.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterApply } from '../src2/apply.js'
import { MonsterEngine, commandBytes } from '../src2/monster.js'
import { ProtocolStore, databasePaths } from '../src2/storage.js'
import * as util from '../src2/util.js'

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
  const { pubKeys } = C.normalizePeers(peers)
  const cid = C.clusterId(pubKeys)
  const nodes = new Map()
  const applies = new Map()
  const dropped = new Set()
  let intercept = null

  const send = (from) => (to, frame) => {
    if (dropped.has(from) || dropped.has(to)) { return }
    const target = nodes.get(to)
    if (!target) { return }
    if (intercept) {
      const msg = C.decodeSignedFrame(frame, pubKeys)
      const res = intercept(from, to, msg, frame)
      if (res === false) { return }
      if (Buffer.isBuffer(res)) {
        setImmediate(() => target.onReceive(res))
        return
      }
      if (res && typeof res === 'object') {
        const signer = res.from ?? from
        setImmediate(() => target.onReceive(C.encodeSignedFrame(res, keys.get(signer).secretKey, cid)))
        return
      }
    }
    setImmediate(() => target.onReceive(frame))
  }

  const createNode = (id, nodeOpts = {}, customApply = null, customSend = null) => {
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, customSend ?? send(id), (to, frame) => {
      local.get(to)?.onReceive(frame, 'node')
    }, dbPath, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 300,
      heartbeatInterval: 60,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: 3_000,
      tickInterval: 10,
      engineClass: MonsterEngine,
      ...opts,
      ...nodeOpts,
    })
    const applyProc = new MonsterApply(id, (to, frame) => {
      local.get(to)?.onReceive(frame, 'apply')
    }, dbPath, customApply ?? applyFactory(id), { walCheckpoint: false })
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    nodes.set(id, node)
    applies.set(id, applyProc)
    return node
  }

  for (let i = 0; i < n; i++) {
    createNode(`n${i}`, { firstEver: true })
  }

  return {
    dir,
    peers,
    pubKeys,
    cid,
    keys,
    nodes,
    applies,
    dropped,
    createNode,
    async closeNode(id) {
      await Promise.allSettled([nodes.get(id)?.close(), applies.get(id)?.close()])
    },
    setIntercept(fn) { intercept = fn },
    async openAll() {
      await Promise.all([...nodes.values()].map((node) => node.open()))
    },
    async closeAll() {
      await Promise.allSettled([
        ...[...nodes.values()].map((node) => node.close()),
        ...[...applies.values()].map((a) => a.close()),
      ])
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

    for (const [id, applyProc] of cluster.applies) {
      const rows = applyProc.db.prepare('SELECT k, v FROM kv ORDER BY k').all()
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
      const rows = cluster.applies.get(id).db.prepare('SELECT k, v FROM kv').all()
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
    let syncObservedOpen = null
    let syncObservedRepair = null
    cluster.nodes.get('n3').on('sync', (ev) => {
      if (ev.cmdSeq === 1n) {
        syncObservedOpen = cluster.nodes.get('n3').isOpen
        syncObservedRepair = cluster.nodes.get('n3').repairNeeded
      }
    })
    const n3Error = new Promise((resolve) => cluster.nodes.get('n3').once('error', resolve))

    const [seq1, val1] = await cluster.nodes.get('n0').append(
      Buffer.from(JSON.stringify({ k: 'corrupt_me', v: 'good' })),
    )
    t.equal(seq1, 1n, 'healthy quorum Q=3 committed CMD despite n3 divergence')
    t.equal(val1, 'corrupt_me=good@0:1', 'healthy leader returned honest outcome')

    const err = await n3Error
    t.equal(err.code, Err.REPAIR_OUTSIDE, 'divergent replica fenced itself with REPAIR_OUTSIDE')
    t.equal(cluster.nodes.get('n3').repairNeeded, true, 'n3 marked repairNeeded')
    t.equal(syncObservedOpen, false, 'C-11: sync listener on fatal node observed isOpen === false')
    t.equal(syncObservedRepair, true, 'C-11: sync listener on fatal node observed repairNeeded === true')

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
        prepareQc: null,
        votes: [
          ['n0', dA, C.signSyncVote(0n, 1n, hFake, dA, cluster.keys.get('n0').secretKey, cluster.cid)],
          ['n3', dB, C.signSyncVote(0n, 1n, hFake, dB, cluster.keys.get('n3').secretKey, cluster.cid)],
        ],
      },
    }
    cluster.nodes.get('n1').onReceive(C.encodeSignedFrame(forged, cluster.keys.get('n0').secretKey, cluster.cid))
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

test('monster: deferred DB2 COMMIT rolls back aborted PrepareQC cleanly on view change with zero phantom rows (P1/C1)', async (t) => {
  const cluster = makeTestCluster(4, kvApply(), { viewTimeout: 250, heartbeatInterval: 50 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    t.equal(await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 0n)), true, 'all 4 synced genesis')

    // Exact PoC 2 scenario: let n0 assemble PrepareQC(0, 1, CMD1) and stage Apply(CMD1) on DB2,
    // while dropping ALL `prepare` and `sync_vote` frames so n1, n2, n3 NEVER lock PrepareQC(0, 1)!
    cluster.setIntercept((from, to, msg) => {
      if (msg.type === 'prepare' && msg.prepareQc?.seq === 1n) { return false }
      if (msg.type === 'sync_vote' && msg.seq === 1n) { return false }
      return true
    })

    const append1 = cluster.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'phantom', v: 'MUST_ROLLBACK' })))
    append1.catch(() => {})

    // Wait until n0 has staged CMD1 on DB2 via PrepareQC(0, 1)!
    const staged = await waitUntil(() =>
      cluster.nodes.get('n0').engine.pendingCommand?.seq === 1n &&
      cluster.applies.get('n0')._runner._staged !== null,
    )
    t.equal(staged, true, 'n0 staged CMD1 uncommitted in DB2 on PrepareQC(0, 1)')
    t.equal(cluster.nodes.get('n1').engine.lockedQc.seq, 0n, 'n1 did not lock seq 1')

    // Partition n0 and lift intercept: n1, n2, n3 view-change to view 1 and commit empty NOOP at seq 1!
    cluster.dropped.add('n0')
    cluster.setIntercept(null)

    const view1Ready = await waitUntil(() =>
      cluster.nodes.get('n1').state === 'leader' &&
      cluster.nodes.get('n1').commitView === 1n &&
      cluster.nodes.get('n1').commitSeq === 1n,
    )
    t.equal(view1Ready, true, 'n1, n2, n3 view-changed to view 1 and committed empty no-op at seq 1')

    // Reconnect n0: n0 catches up to view 1 empty no-op -> MUST roll back uncommitted CMD1!
    cluster.dropped.delete('n0')
    const n0CaughtUp = await waitUntil(() =>
      cluster.nodes.get('n0').commitSeq === 1n &&
      cluster.nodes.get('n0').engine.appliedSeq === 1n &&
      cluster.applies.get('n0')._runner._staged === null,
    )
    t.equal(n0CaughtUp, true, 'n0 caught up to seq 1 empty no-op and rolled back staged CMD1!')

    // Now commit CMD2 at seq 2 across all 4 nodes!
    const [seq2] = await cluster.nodes.get('n1').append(Buffer.from(JSON.stringify({ k: 'real', v: 'committed' })))
    t.equal(seq2, 2n, 'CMD2 committed at seq 2')
    t.equal(await waitUntil(() => cluster.nodes.get('n0').engine.appliedSeq === 2n), true, 'n0 applied CMD2 cleanly')

    // Restart n0 from disk (firstEver=false) and verify ZERO phantom rows in DB2!
    await cluster.closeNode('n0')
    const reopenedN0 = cluster.createNode('n0', { firstEver: false }, kvApply()('n0'))
    await reopenedN0.open()

    // Also verify applied_patchset_hash persisted across restart (C21)!
    t.ok(reopenedN0.store.loadMeta().applied_patchset_hash !== null, 'C21: applied_patchset_hash persisted across restart')

    for (const [id, applyProc] of cluster.applies) {
      const rows = applyProc.db.prepare('SELECT k, v FROM kv ORDER BY k').all().map((r) => ({ k: r.k, v: r.v }))
      t.deepEqual(rows, [{ k: 'real', v: 'committed' }], `P1/C1: ${id} DB2 has ZERO phantom CMD1 rows!`)
    }
  } finally {
    await cluster.closeAll()
  }
})

test('monster: rejects malformed proposals (C2), forged repairComplete (C3), null-digest sync_vote (C11), illegal scrub (C12), and checks C19/C21', async (t) => {
  // C19: commandBytes reserves sufficient headroom even for N=10!
  t.ok(commandBytes([Buffer.alloc(100)], 10) >= 16_384 + 100, 'C19: commandBytes reserves >= 16 KiB headroom for N=10 QCs')

  const cluster = makeTestCluster(4, kvApply(), { viewTimeout: 600, heartbeatInterval: 100 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    t.equal(await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 0n)), true, 'all 4 synced genesis')

    const n0 = cluster.nodes.get('n0')
    const n1 = cluster.nodes.get('n1')
    const n1Warns = []
    n1.on('warn', (err) => n1Warns.push(err))

    const prevHash = n0.store.log.get(0n).entryHash
    const prevDigest = n0.engine.commitQc.localDigest
    const sendEvilPropose = (rawEntry) => {
      const h = C.entryHash(1n, 0n, prevHash, prevDigest, rawEntry)
      const msg = {
        type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
        prevHash, prevDigest, entry: rawEntry, entryHash: h,
        parentQc: n0.engine.commitQc, newView: null,
      }
      n1.onReceive(C.encodeSignedFrame(msg, cluster.keys.get('n0').secretKey, cluster.cid))
    }

    // C2: Corrupt MessagePack, empty cmd items, unknown control type
    sendEvilPropose(Buffer.from([0xc4, 0x05, 0x01]))
    sendEvilPropose(wire.encodePayload({ type: 'cmd', items: [] }))
    sendEvilPropose(wire.encodePayload({ type: 'bogus_control' }))
    // C3: Forged repairComplete kill-switch
    sendEvilPropose(wire.encodePayload({ type: 'cmd', items: [], repairComplete: 'n1' }))
    // C12: Unbounded scrub when disabled
    sendEvilPropose(wire.encodePayload({ type: 'cmd', items: [], scrub: { start: 1, count: 999999, cycleEnd: 999999 } }))

    await sleep(60)
    t.equal(n1.isOpen, true, 'C2/C3/C12: honest replica survived all 5 malicious proposals without crashing')
    t.ok(n1Warns.filter((w) => w.code === Err.RPC_ILLEGAL).length >= 5, 'C2/C3/C12: all 5 illegal proposals rejected with warn(RPC_ILLEGAL)')

    // C11: Byzantine replica sends signed sync_vote(localDigest: null) WHILE leader's activeProposal is live ->
    // leader MUST reject with warn(RPC_ILLEGAL), never poison NoQuorumProof, and commit cleanly!
    const n0Warns = []
    let heldN2Vote = null
    const flushN2 = () => {
      if (heldN2Vote) {
        const msg = heldN2Vote
        heldN2Vote = null
        setImmediate(() => n0.onReceive(C.encodeSignedFrame(msg, cluster.keys.get('n2').secretKey, cluster.cid)))
      }
    }
    n0.on('warn', (err) => {
      n0Warns.push(err)
      if (err.code === Err.RPC_ILLEGAL) { flushN2() }
    })
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n2' && to === 'n0' && msg.type === 'sync_vote' && !n0Warns.some((w) => w.code === Err.RPC_ILLEGAL)) {
        heldN2Vote = msg
        return false
      }
      if (from === 'n3' && to === 'n0' && msg.type === 'sync_vote') {
        return {
          ...msg,
          localDigest: null,
          sig: C.signSyncVote(msg.view, msg.seq, msg.entryHash, null, cluster.keys.get('n3').secretKey, cluster.cid),
        }
      }
      return true
    })
    const [seq1, val1] = await n0.append(Buffer.from(JSON.stringify({ k: 'c11', v: 'safe' })))
    t.equal(seq1, 1n, 'C11: leader committed despite null-digest sync_vote from n3')
    t.equal(val1, 'c11=safe@0:1', 'C11: outcome intact')
    t.equal(n0.isOpen, true, 'C11: leader stayed open (did not self-halt with REPAIR_NO_QUORUM)')
    t.equal(n0Warns.some((w) => w.code === Err.RPC_ILLEGAL), true, 'C11: null-digest sync_vote warned RPC_ILLEGAL')
    cluster.setIntercept(null)

    // C21: Forwarded append rejects promptly with VIEW_DIFF on leader change (and C6 silent-heartbeat defense)!
    cluster.setIntercept((from, to, msg) => {
      // Byzantine n0 drops all forwarded commands while still sending heartbeats!
      if (to === 'n0' && msg.type === 'forward') { return false }
      return true
    })
    const pFwd1 = n1.append(Buffer.from(JSON.stringify({ k: 'stall1', v: '1' })))
    const pFwd2 = cluster.nodes.get('n2').append(Buffer.from(JSON.stringify({ k: 'stall2', v: '2' })))
    const [r1, r2] = await Promise.allSettled([pFwd1, pFwd2])
    t.equal(r1.status, 'rejected', 'forwarded append on n1 rejected when leader changed')
    t.equal(r1.reason?.code, Err.VIEW_DIFF, 'C21: forwarded append rejected promptly with VIEW_DIFF (not APPEND_TIMEOUT)')
    t.equal(r2.reason?.code, Err.VIEW_DIFF, 'C21: forwarded append on n2 rejected with VIEW_DIFF')

    // C6: Stalled forwarded appends caused view rotation off silent-heartbeat n0 onto honest n1!
    cluster.setIntercept(null)
    const rotated = await waitUntil(() => n1.state === 'leader' && n1.commitView >= 1n)
    t.equal(rotated, true, 'P4/C6: silent-heartbeat leader n0 was deposed by stalled replicas -> n1 elected!')
    const [, vAfter] = await n1.append(Buffer.from(JSON.stringify({ k: 'recovered', v: 'ok' })))
    t.equal(vAfter.startsWith('recovered=ok@1:'), true, 'new leader n1 serves writes cleanly')
    void util
  } finally {
    await cluster.closeAll()
  }
})

test('monster: P-7 asymmetric N=5 Q=4 transient NoQuorumProof (< b+1 conflicts) does NOT brick honest DB1 disks; Crash B reconciliation + async apply()', async (t) => {
  // 1. P-7: On N=5 Q=4 (c=1, b=2, b+1=3), 2 Byzantine dissenters (n3, n4) produce c+1=2 < b+1=3 conflicts ->
  //    nodes halt transiently with REPAIR_NO_QUORUM, roll back staged DB2, and leave DB1 repair_state = 0!
  const c5 = makeTestCluster(5, kvApply({
    override: (id, db, op) => {
      if (op.k === 'asym_split' && (id === 'n3' || id === 'n4')) {
        db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, 'BYZ')
        return 'BYZ'
      }
      return undefined
    },
  }), { quorum: 4 })
  try {
    await c5.openAll()
    await c5.nodes.get('n0').awaitLeader(true)
    const errPromises = ['n0', 'n1', 'n2'].map((id) => new Promise((r) => c5.nodes.get(id).once('error', r)))
    let appErr = null
    try {
      await c5.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'asym_split', v: 'HONEST' })))
    } catch (err) {
      appErr = err
    }
    t.equal(appErr?.code, Err.REPAIR_NO_QUORUM, 'P-7: N=5 Q=4 failed closed with REPAIR_NO_QUORUM when c+1=2 peers dissented')
    const errs = await Promise.all(errPromises)
    t.equal(errs.every((e) => e.code === Err.REPAIR_NO_QUORUM), true, 'P-7: honest nodes halted transiently')
    for (const id of ['n0', 'n1', 'n2']) {
      const node = c5.nodes.get(id)
      const meta = node.store.loadMeta()
      t.equal(meta.repair_state, 0, `P-7: ${id} DB1 repair_state stayed 0 (NOT permanently bricked by b=2 conflicts)`)
      t.equal(node.repairNeeded, false, `F-03: ${id} kept node.repairNeeded = false on transient N=5 Q=4 NoQuorumProof!`)
      await c5.applies.get(id).close()
      const checkDb = new DatabaseSync(databasePaths(node.databasePath).db2, { readBigInts: true })
      try {
        const rows = checkDb.prepare('SELECT COUNT(*) AS n FROM kv').get()
        t.equal(rows.n, 0n, `P-7: ${id} rolled back staged DB2 cleanly`)
      } finally {
        checkDb.close()
      }
    }
  } finally {
    await c5.closeAll()
  }

  // 2. Async apply() callback + Crash B recovery (DB2 committed seq before DB1 persisted monsterft_meta)!
  const asyncApply = () => async (db, data, view, seq) => {
    await sleep(5)
    if (seq === 0n) {
      db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}=${op.v}@${view}:${seq}`
  }
  const cAsync = makeTestCluster(4, asyncApply)
  try {
    await cAsync.openAll()
    await cAsync.nodes.get('n0').awaitLeader(true)
    const [s1, v1] = await cAsync.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'async1', v: 'ok' })))
    const [s2, v2] = await cAsync.nodes.get('n1').append(Buffer.from(JSON.stringify({ k: 'async2', v: 'fwd' })))
    t.equal(s1, 1n, 'async apply(): seq 1 committed')
    t.equal(v1, 'async1=ok@0:1', 'async apply(): leader value matches')
    t.equal(s2, 2n, 'async apply(): seq 2 committed')
    t.equal(v2, 'async2=fwd@0:2', 'async apply(): forwarded value matches')
    t.equal(await waitUntil(() => [...cAsync.nodes.values()].every((n) => n.engine.appliedSeq === 2n)), true, 'all 4 applied async seq 2')

    // Simulate Crash B on n2: roll back DB1 monsterft_meta.applied_seq/receipt_seq to 1 while DB2 already committed seq 2!
    const oldN2 = cAsync.nodes.get('n2')
    const n2Path = oldN2.databasePath
    const row1 = oldN2.store.log.get(1n)
    await cAsync.closeNode('n2')

    const crashBStore = new ProtocolStore(n2Path)
    crashBStore.open()
    try {
      crashBStore.inTransaction(() => {
        crashBStore.updateMeta({
          applied_seq: 1n,
          applied_entry_hash: row1.entryHash,
          receipt_seq: 1n,
          receipt_entry_hash: row1.entryHash,
          pending_cmd_seq: null,
        })
      })
    } finally {
      crashBStore.close()
    }

    const reopenedN2 = cAsync.createNode('n2', { firstEver: false }, asyncApply())
    const crashBSyncs = []
    reopenedN2.on('sync', (ev) => crashBSyncs.push(ev))
    await reopenedN2.open()
    t.equal(await waitUntil(() => reopenedN2.engine.appliedSeq === 2n), true, 'Crash B: reopened n2 reconciled DB2 ahead of DB1 cleanly to seq 2')
    const sync2 = crashBSyncs.find((ev) => ev.cmdSeq === 2n)
    t.ok(sync2, 'S-8: Crash B emitted sync event for seq 2')
    t.equal(sync2?.syncQc?.patchsetHash ?? null, null, 'S-8: Crash B cleared stale seq-1 applied_patchset_hash instead of attaching wrong patchsetHash to seq-2 syncQc!')
    t.equal(reopenedN2.store.loadMeta().applied_patchset_hash, null, 'S-8: monsterft_meta.applied_patchset_hash cleared to NULL on Crash B reconciliation')

    const [s3] = await cAsync.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'async3', v: 'post-crash-b' })))
    t.equal(s3, 3n, 'cluster committed seq 3 after Crash B recovery')
    t.equal(await waitUntil(() => reopenedN2.engine.appliedSeq === 3n), true, 'Crash B: n2 applied seq 3 seamlessly')
  } finally {
    await cAsync.closeAll()
  }
})

test('monster: H-1 fast-restarted leader with persisted votedSeq > commitSeq rotates cleanly instead of stalling writes', async (t) => {
  const c = makeTestCluster(4, kvApply(), { viewTimeout: 300 })
  try {
    await c.openAll()
    await c.nodes.get('n0').awaitLeader(true)
    t.equal(await waitUntil(() => [...c.nodes.values()].every((n) => n.engine.appliedSeq === 0n)), true, 'all 4 synced genesis seq 0')

    // Simulate n0 crashing right after persisting votedView=0, votedSeq=1, votedHash=H(A) before PrepareQC formed!
    const oldN0 = c.nodes.get('n0')
    const n0Path = oldN0.databasePath
    await c.closeNode('n0')

    const h1Store = new ProtocolStore(n0Path)
    h1Store.open()
    try {
      h1Store.inTransaction(() => {
        h1Store.log.saveState({ votedView: 0n, votedSeq: 1n, votedHash: Buffer.alloc(16, 0x77) })
      })
    } finally {
      h1Store.close()
    }

    // Reopen n0 quickly in view 0 (before followers time out view 0).
    const restartedN0 = c.createNode('n0', { firstEver: false }, kvApply()('n0'))
    await restartedN0.open()

    // H-1 Option A: n0 immediately detects its persisted votedSeq=1 > commitSeq=0 in view 0 and triggers
    // view rotation to view >= 1 so writes never stall behind the unrecoverable slot!
    const rotated = await waitUntil(() => c.nodes.get('n1').commitView >= 1n && c.nodes.get('n1').state === 'leader')
    t.equal(rotated, true, 'H-1: cluster rotated cleanly from view 0 to view 1 leader n1')

    const [seq, val] = await c.nodes.get('n1').append(Buffer.from(JSON.stringify({ k: 'after-h1', v: 'ok' })))
    t.ok(seq >= 1n, 'H-1: write committed cleanly after automatic view rotation')
    t.equal(val, `after-h1=ok@1:${seq}`, 'H-1: returned value matches')
    t.equal(await waitUntil(() => restartedN0.engine.appliedSeq >= seq), true, 'H-1: restarted n0 caught up and applied post-rotation write')
  } finally {
    await c.closeAll()
  }
})

test('monster: C-7 persists REPAIR_CORRUPT on ApplyRunner corruption, C-8 maxInbox append burst + internal event, C-9 TypedArray rejected, C-12 old-view forward_ack', async (t) => {
  // --- 1. C-7: ApplyRunner SQLITE_CORRUPT persists repair_state=REPAIR_CORRUPT to DB1 so reopen fails closed! ---
  const c7 = makeTestCluster(4, kvApply({
    override: (id, _db, op) => {
      if (id === 'n3' && op.k === 'corrupt-db2') {
        throw new Err.ErrorWithCode('database disk image is malformed', Err.SQLITE_ERROR, 11)
      }
    },
  }))
  try {
    await c7.openAll()
    await c7.nodes.get('n0').awaitLeader(true)
    const n3 = c7.nodes.get('n3')
    const n3Path = n3.databasePath
    let n3Err = null
    n3.on('error', (err) => { if (!n3Err) { n3Err = err } })

    await c7.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'corrupt-db2', v: 'boom' })))
    t.equal(await waitUntil(() => n3Err !== null), true, 'C-7: n3 halted on ApplyRunner SQLITE_CORRUPT')
    t.equal(n3Err?.code, Err.REPAIR_CORRUPT, 'C-7: n3 classified SQLITE_CORRUPT as REPAIR_CORRUPT')
    await c7.closeNode('n3')

    // Reopen n3 with firstEver=false -> MUST fail closed with REPAIR_CORRUPT (NOT reopen cleanly!)
    const reopenedN3 = c7.createNode('n3', { firstEver: false }, kvApply()('n3'), () => {})
    let reopenErr = null
    try { await reopenedN3.open() } catch (err) { reopenErr = err } finally { await c7.closeNode('n3') }
    t.equal(reopenErr?.code, Err.REPAIR_CORRUPT, 'C-7: persisted REPAIR_CORRUPT fence forced repair across restart!')
  } finally {
    await c7.closeAll()
  }

  // --- 2. C-8: Bursting maxInbox synchronous appends + internal event NEVER fatally crashes node ---
  const prevInbox = process.env.FT_MAX_INBOX
  process.env.FT_MAX_INBOX = '4'
  const c8 = makeTestCluster(4, kvApply())
  try {
    await c8.openAll()
    await c8.nodes.get('n0').awaitLeader(true)
    const n0 = c8.nodes.get('n0')
    const n0Errors = []
    n0.on('error', (err) => n0Errors.push(err))
    const promises = []
    for (let i = 0; i < 6; i++) {
      promises.push(n0.append(Buffer.from(JSON.stringify({ k: `burst-${i}`, v: `${i}` }))).catch((e) => e))
    }
    // Enqueue a synthetic internal event right while _queue is at maxInbox capacity!
    n0._enqueue({ type: 'repair_pinned_local' })
    await Promise.all(promises)
    t.equal(n0Errors.length, 0, 'C-8: ZERO fatal crashes when maxInbox append burst coincides with internal event!')
    t.equal(n0.isOpen, true, 'C-8: node remained completely healthy and open')
  } finally {
    if (prevInbox === undefined) { delete process.env.FT_MAX_INBOX }
    else { process.env.FT_MAX_INBOX = prevInbox }
    await c8.closeAll()
  }

  // --- 3. C-9: Non-Uint8Array TypedArray outcome rejected cleanly with APPLY_ERROR ---
  const c9 = makeTestCluster(4, kvApply({
    override: (_id, _db, op) => {
      if (op.k === 'typed') { return new Int32Array([1, 2, 3]) }
    },
  }))
  try {
    await c9.openAll()
    await c9.nodes.get('n0').awaitLeader(true)
    let c9Err = null
    try {
      await c9.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'typed', v: 'bad' })))
    } catch (err) {
      c9Err = err
    }
    t.equal(c9Err?.code, Err.APPLY_ERROR, 'C-9: non-Uint8Array TypedArray outcome rejected cleanly with APPLY_ERROR!')
    t.equal(c9.nodes.get('n0').isOpen, true, 'C-9: cluster stayed healthy after rejecting TypedArray outcome')
  } finally {
    await c9.closeAll()
  }

  // --- 4. C-12: _onForwardAck rejects valid SyncQC from an older view (syncQc.view < pending.view) ---
  const c12 = makeTestCluster(4, kvApply(), { viewTimeout: 1_500, appendTimeout: 400 })
  try {
    await c12.openAll()
    await c12.nodes.get('n0').awaitLeader(true)
    const n1 = c12.nodes.get('n1')
    await n1.awaitLeader(true)
    const warns = []
    n1.on('warn', (w) => warns.push(w))

    const payload = Buffer.from(JSON.stringify({ k: 'c12-oldview', v: '1' }))
    let savedAckV0 = null
    c12.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n1' && msg.type === 'forward_ack' && !savedAckV0) {
        savedAckV0 = msg
      }
      return true
    })
    await n1.append(payload)
    t.ok(savedAckV0 !== null, 'C-12: captured valid view-0 forward_ack')

    // Advance cluster to view 1 (leader n1) and submit on lagging n2 in view 1 while replaying savedAckV0 (view 0)!
    c12.setIntercept(null)
    const n0 = c12.nodes.get('n0')
    n0.store.inTransaction(() => n0.executor.run(n0._nextTimems(), () => n0.engine._executeExileAdvance()))
    t.equal(await waitUntil(() => c12.nodes.get('n2').view === 1n && c12.nodes.get('n2').leader === 'n1'), true, 'C-12: n2 entered view 1')
    const n2 = c12.nodes.get('n2')
    const n2Warns = []
    n2.on('warn', (w) => n2Warns.push(w))
    // Force n2's submittedCommitSeq back to 0n (simulating lagging replica) and drop its forward, then replay view-0 SyncQC!
    let n2FwdCid = null
    c12.setIntercept((from, to, msg) => {
      if (from === 'n2' && to === 'n1' && msg.type === 'forward') {
        n2FwdCid = msg.cid
        return false
      }
      return true
    })
    n2.engine.commitSeq = 0n
    n2.engine.highestSeenCommitQc = null
    const p2 = n2.append(payload)
    setTimeout(() => {
      if (n2FwdCid !== null) {
        n2.onReceive(C.encodeSignedFrame({ ...savedAckV0, from: 'n1', cid: n2FwdCid }, c12.keys.get('n1').secretKey, c12.cid))
      }
    }, 30)
    let err2 = null
    try { await p2 } catch (err) { err2 = err }
    t.equal(err2?.code, Err.APPEND_TIMEOUT, 'C-12: lagging n2 in view 1 rejected valid view-0 SyncQC in forward_ack!')
    t.equal(n2Warns.some((w) => w.code === Err.QC_INVALID), true, 'C-12: old-view forward_ack emitted QC_INVALID')
  } finally {
    await c12.closeAll()
  }

  // --- 5. Round-6: S-3 (Map/Set/RegExp/Error/class rejected; Date+Buffer+plain round-trip verified),
  //        S-6 (forward_err carries request's msg.view), S-12 (_forwardDedup byte cap),
  //        S-1 (honest async Apply suppresses propose_req until appliedSeq === commitSeq) ---
  class CustomBox { constructor(x) { this.x = x } }
  const cs3 = makeTestCluster(4, kvApply({
    override: (_id, _db, op) => {
      if (op.k === 'bad_map') { return new Map([['a', 1]]) }
      if (op.k === 'bad_set') { return new Set([1, 2]) }
      if (op.k === 'bad_re') { return /abc/gi }
      if (op.k === 'bad_err') { return new Error('fulfilled-error') }
      if (op.k === 'bad_cls') { return new CustomBox(42) }
      if (op.k === 'bad_proto') { return JSON.parse('{"__proto__": 42, "a": 1}') }
      if (op.k === 'bad_fn') { return () => 1 }
      if (op.k === 'bad_sym') { return Symbol('s') }
      if (op.k === 'bad_nan_date') { return new Date(Number.NaN) }
      if (op.k === 'good_plain') { return { when: new Date(1700000000000), bytes: Buffer.from([1, 2, 3]), n: 9n } }
    },
  }), { viewTimeout: 1_500, appendTimeout: 1_500 })
  try {
    await cs3.openAll()
    await cs3.nodes.get('n0').awaitLeader(true)
    const n1 = cs3.nodes.get('n1')
    await n1.awaitLeader(true)

    for (const key of ['bad_map', 'bad_set', 'bad_re', 'bad_err', 'bad_cls', 'bad_proto', 'bad_fn', 'bad_sym', 'bad_nan_date']) {
      let err = null
      try { await n1.append(Buffer.from(JSON.stringify({ k: key, v: 'x' }))) } catch (e) { err = e }
      t.equal(err?.code, Err.APPLY_ERROR, `S-3/F-11/S-08: ${key} rejected cleanly with APPLY_ERROR`)
    }
    const [seqOk, valOk, qcOk] = await n1.appendWithProof(Buffer.from(JSON.stringify({ k: 'good_plain', v: 'y' })))
    t.equal(valOk.when instanceof Date, true, 'S-3: Date round-tripped cleanly across forward_ack')
    t.equal(valOk.n, 9n, 'S-3: BigInt round-tripped cleanly across forward_ack')
    t.equal(
      C.verifyClientReceipt(cs3.peers, 3, seqOk, [{ status: 'fulfilled', value: valOk }], qcOk, [Buffer.from(JSON.stringify({ k: 'good_plain', v: 'y' }))]),
      true,
      'S-3: plain object + Date + Buffer + BigInt passed off-host verifySyncQc!',
    )

    // S-12: Leader _forwardDedup enforces byte cap alongside entry count cap!
    const n0 = cs3.nodes.get('n0')
    n0.engine._maxForwardDedupBytes = 4_096
    for (let i = 0; i < 6; i++) {
      await n1.append(Buffer.from(JSON.stringify({ k: `big-${i}`, v: 'Z'.repeat(800) })))
    }
    t.ok(n0.engine._forwardDedupBytes <= 4_096, `S-12: _forwardDedupBytes=${n0.engine._forwardDedupBytes} stayed <= 4096 byte cap`)
    t.ok(n0.engine._forwardDedup.size < 6, 'S-12: evicted oldest cached forward_ack entries to enforce byte cap')

    // S-6: Leader moves to view 1 while lagging n3 in view 0 sends forward(view=0) ->
    // leader replies forward_err(view=0, NOT_LEADER) and n3 fails fast with ZERO RPC_ILLEGAL warnings!
    const n3 = cs3.nodes.get('n3')
    await waitUntil(() => n3.engine.appliedSeq === n0.engine.commitSeq)
    const n3Warns = []
    n3.on('warn', (w) => n3Warns.push(w))
    // Isolate n3 from view-1 messages so n3 stays in view 0 (leader=n0) while {n0, n1, n2} advance to view 1!
    cs3.setIntercept((from, to, msg) => {
      if (to === 'n3' && msg.type !== 'forward_err') { return false }
      return true
    })
    n0.store.inTransaction(() => n0.executor.run(n0._nextTimems(), () => n0.engine._executeExileAdvance()))
    t.equal(await waitUntil(() => n0.view >= 1n && n0.state === 'replica'), true, 'S-6: n0 stepped down into view 1')
    let fwdErr = null
    try {
      await n3.append(Buffer.from(JSON.stringify({ k: 's6-stale', v: '1' })))
    } catch (e) {
      fwdErr = e
    }
    t.equal(fwdErr?.code, Err.NOT_LEADER, 'S-6: lagging replica accepted forward_err(view=0, NOT_LEADER) immediately instead of APPEND_TIMEOUT!')
    t.equal(n3Warns.some((w) => w.code === Err.RPC_ILLEGAL), false, 'S-6: zero RPC_ILLEGAL warnings on legitimate view-transition forward_err')
  } finally {
    await cs3.closeAll()
  }

  // S-1 (Layer 2 honest async Apply): while n3 is mid-async-Apply(seq 1), Prepare(seq 2) sends 0 propose_req until Apply finishes!
  let holdN3Apply = null
  const slowN3Apply = (id) => async (db, data, view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    if (id === 'n3' && seq === 1n) {
      await new Promise((resolve) => { holdN3Apply = resolve })
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}=${op.v}@${view}:${seq}`
  }
  const cAsyncS1 = makeTestCluster(4, slowN3Apply, { viewTimeout: 1_500, retryMs: 25 })
  try {
    await cAsyncS1.openAll()
    await cAsyncS1.nodes.get('n0').awaitLeader(true)
    let proposeReqsDuringApply = 0
    let droppedSeq2Propose = false
    let released = false
    cAsyncS1.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n3' && msg.type === 'propose' && msg.seq === 2n && !droppedSeq2Propose) {
        droppedSeq2Propose = true
        return false
      }
      if (from === 'n3' && msg.type === 'propose_req' && !released) {
        proposeReqsDuringApply++
      }
      return true
    })
    await cAsyncS1.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'a1', v: '1' })))
    t.equal(await waitUntil(() => holdN3Apply !== null), true, 'S-1: n3 paused mid-async-Apply(seq 1)')
    await cAsyncS1.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 'a2', v: '2' })))
    await sleep(60)
    t.equal(proposeReqsDuringApply, 0, 'S-1: honest replica mid-async-Apply sent 0 propose_req messages!')
    released = true
    holdN3Apply()
    t.equal(await waitUntil(() => cAsyncS1.nodes.get('n3').engine.appliedSeq === 2n), true, 'S-1: n3 resumed and converged to seq 2 after Apply finished!')
  } finally {
    await cAsyncS1.closeAll()
  }

  // F-13.5: Timed-out unproposed local leader append() is dequeued via cancel_append and NEVER executed!
  let holdSeq1 = null
  const holdSeq1Apply = () => async (db, data, view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    if (seq === 1n && holdSeq1 === null) {
      await new Promise((resolve) => { holdSeq1 = resolve })
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}=${op.v}@${view}:${seq}`
  }
  const cCancel = makeTestCluster(4, holdSeq1Apply, { viewTimeout: 2_000, appendTimeout: 120 })
  try {
    await cCancel.openAll()
    const n0 = cCancel.nodes.get('n0')
    await n0.awaitLeader(true)
    const p1 = n0.append(Buffer.from(JSON.stringify({ k: 'hold1', v: '1' }))).catch(() => {})
    t.equal(await waitUntil(() => holdSeq1 !== null), true, 'F-13.5: seq 1 held mid-Apply while slot 1 is in flight')
    // Queue a 2nd local leader append behind slot 1 and let it time out BEFORE slot 1 finishes!
    let cancelErr = null
    try {
      await n0.append(Buffer.from(JSON.stringify({ k: 'cancelled_cmd', v: 'never' })))
    } catch (err) {
      cancelErr = err
    }
    t.equal(cancelErr?.code, Err.APPEND_TIMEOUT, 'F-13.5: queued local append timed out with APPEND_TIMEOUT')
    // Give cancel_append 1 tick to dequeue, then release slot 1!
    await sleep(30)
    holdSeq1()
    await p1
    t.equal(await waitUntil(() => n0.engine.appliedSeq >= 1n && n0.engine.pendingCommand === null), true, 'F-13.5: slot 1 settled')
    const [nextSeq] = await n0.append(Buffer.from(JSON.stringify({ k: 'after_cancel', v: 'ok' })))
    t.equal(nextSeq, 2n, 'F-13.5: cancelled unproposed command was dequeued (next command took seq 2, not seq 3!)')
    const ghost = cCancel.applies.get('n0').db.prepare('SELECT v FROM kv WHERE k = ?').get('cancelled_cmd')
    t.equal(ghost, undefined, 'F-13.5: timed-out unproposed local append was NEVER executed!')

    // S-09: Timed-out forwarded append on replica cancels engine.forwarded entry and retryTimer via cancel_append!
    const n1 = cCancel.nodes.get('n1')
    await waitUntil(() => n1.engine.appliedSeq === 2n)
    cCancel.setIntercept((from, to, msg) => {
      if (from === 'n1' && to === 'n0' && msg.type === 'forward') { return false }
      return true
    })
    let fwdToErr = null
    try {
      await n1.append(Buffer.from(JSON.stringify({ k: 'fwd_cancel', v: 'x' })))
    } catch (err) {
      fwdToErr = err
    }
    cCancel.setIntercept(null)
    t.equal(fwdToErr?.code, Err.APPEND_TIMEOUT, 'S-09: forwarded append on replica timed out with APPEND_TIMEOUT')
    await sleep(30)
    t.equal(n1.engine.forwarded.size, 0, 'S-09: cancel_append immediately removed timed-out entry from replica engine.forwarded!')
  } finally {
    await cCancel.closeAll()
  }

  // Round-8 Part III #10: Crash-B recovery on a CMD immediately following a post-view-change no-op (applied_seq > receipt_seq)!
  const cNoopCrashB = makeTestCluster(4, kvApply(), { viewTimeout: 300 })
  try {
    await cNoopCrashB.openAll()
    const n0 = cNoopCrashB.nodes.get('n0')
    await n0.awaitLeader(true)
    t.equal(await waitUntil(() => [...cNoopCrashB.nodes.values()].every((n) => n.engine.appliedSeq === 0n)), true, 'Noop-CrashB: all 4 synced seq 0')
    // Rotate view 0 -> view 1 so seq 1 is the post-view-change no-op (applied_seq=1, receipt_seq=0)!
    n0.store.inTransaction(() => n0.executor.run(n0._nextTimems(), () => n0.engine._executeExileAdvance()))
    t.equal(await waitUntil(() => cNoopCrashB.nodes.get('n1').commitView === 1n && cNoopCrashB.nodes.get('n1').commitSeq === 1n), true, 'Noop-CrashB: rotated to view 1 with post-view-change no-op at seq 1')
    t.equal(await waitUntil(() => [...cNoopCrashB.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'Noop-CrashB: all 4 applied view-1 no-op at seq 1')
    const [cmdSeq] = await cNoopCrashB.nodes.get('n1').append(Buffer.from(JSON.stringify({ k: 'post_noop', v: 'ok' })))
    t.equal(cmdSeq, 2n, 'Noop-CrashB: committed CMD at seq 2 right after no-op')
    t.equal(await waitUntil(() => [...cNoopCrashB.nodes.values()].every((n) => n.engine.appliedSeq === 2n)), true, 'Noop-CrashB: all 4 applied seq 2')

    const oldN2 = cNoopCrashB.nodes.get('n2')
    const n2Path = oldN2.databasePath
    const row0 = oldN2.store.log.get(0n)
    const row1 = oldN2.store.log.get(1n)
    await cNoopCrashB.closeNode('n2')
    // Simulate Crash B right after no-op: DB1 meta rolled back to (applied_seq=1, receipt_seq=0) while DB2 committed seq 2!
    const st = new ProtocolStore(n2Path)
    st.open()
    try {
      st.inTransaction(() => {
        st.updateMeta({
          applied_seq: 1n,
          applied_entry_hash: row1.entryHash,
          receipt_seq: 0n,
          receipt_entry_hash: row0.entryHash,
          pending_cmd_seq: null,
        })
      })
    } finally {
      st.close()
    }
    const reopenedN2 = cNoopCrashB.createNode('n2', { firstEver: false }, kvApply()('n2'))
    await reopenedN2.open()
    t.equal(reopenedN2.engine.appliedSeq, 2n, 'Noop-CrashB: reconciled DB2(seq 2) ahead of DB1(applied=1, receipt=0) cleanly!')
    t.equal(reopenedN2.engine.receiptSeq, 2n, 'Noop-CrashB: updated receiptSeq to 2n')
    const [s3] = await cNoopCrashB.nodes.get('n1').append(Buffer.from(JSON.stringify({ k: 'post_noop_3', v: 'yes' })))
    t.equal(s3, 3n, 'Noop-CrashB: cluster committed seq 3 cleanly')
    t.equal(await waitUntil(() => reopenedN2.engine.appliedSeq === 3n), true, 'Noop-CrashB: reopened n2 applied seq 3 seamlessly')
  } finally {
    await cNoopCrashB.closeAll()
  }
})

test('monster: B5 applyTimeout: null honored (not collapsed via ??) and slow seq===0 genesis apply() causes zero view changes', async (t) => {
  // Slow genesis (seq === 0 takes 450ms > 2 * viewTimeout=200ms) AND slow CMD (550ms > 2.5 * viewTimeout)
  // with explicit applyTimeout: null!
  const slowGenesisAndCmdApply = () => async (db, data, view, seq) => {
    if (seq === 0n) {
      await sleep(450)
      db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    if (op.delayMs) { await sleep(op.delayMs) }
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}=${op.v}@${view}:${seq}`
  }

  const c = makeTestCluster(4, slowGenesisAndCmdApply, {
    viewTimeout: 200,
    heartbeatInterval: 40,
    retryMs: 25,
    appendTimeout: 4_000,
    applyTimeout: null,
  })
  try {
    await c.openAll()
    await c.nodes.get('n0').awaitLeader(true)
    t.equal(c.nodes.get('n0').view, 0n, 'B5b: slow genesis seq===0 (450ms > 2*viewTimeout) committed cleanly in view 0!')
    t.equal(c.nodes.get('n0').commitView, 0n, 'B5b: commitView is 0n after slow genesis')

    const [seq1, val1] = await c.nodes.get('n0').append(
      Buffer.from(JSON.stringify({ k: 'slow_null_to', v: 'ok', delayMs: 550 })),
    )
    t.equal(seq1, 1n, 'B5a: slow CMD (550ms > 2.5*viewTimeout) with applyTimeout: null committed at seq 1')
    t.equal(val1, 'slow_null_to=ok@0:1', 'B5a: outcome intact')
    t.equal(c.nodes.get('n0').view, 0n, 'B5a: ZERO spurious view changes with applyTimeout: null')

    // Forwarded slow CMD via replica n1 also stays in view 0!
    const [seq2, val2] = await c.nodes.get('n1').append(
      Buffer.from(JSON.stringify({ k: 'slow_fwd_null', v: 'ok', delayMs: 550 })),
    )
    t.equal(seq2, 2n, 'B5a: forwarded slow CMD with applyTimeout: null committed at seq 2')
    t.equal(val2, 'slow_fwd_null=ok@0:2', 'B5a: forwarded outcome intact')
    t.equal(c.nodes.get('n0').view, 0n, 'B5a: ZERO spurious view changes on forwarded slow CMD')
  } finally {
    await c.closeAll()
  }
})
