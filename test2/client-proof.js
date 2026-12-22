import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterApply } from '../src2/apply.js'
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
  const { pubKeys } = C.normalizePeers(peers)
  const cid = C.clusterId(pubKeys)
  const nodes = new Map()
  const applies = new Map()
  let intercept = null

  const send = (from) => (to, frame) => {
    const target = nodes.get(to)
    if (!target) { return }
    if (intercept) {
      const msg = C.decodeSignedFrame(frame, pubKeys)
      const res = intercept(from, to, msg)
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

  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), (to, frame) => {
      local.get(to)?.onReceive(frame, 'node')
    }, dbPath, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: opts.viewTimeout ?? 400,
      heartbeatInterval: 80,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: opts.appendTimeout ?? 2_000,
      tickInterval: 10,
      ...(opts.repairPages !== undefined ? { repairPages: opts.repairPages } : {}),
      engineClass: MonsterEngine,
    })
    const applyProc = new MonsterApply(id, (to, frame) => {
      local.get(to)?.onReceive(frame, 'apply')
    }, dbPath, applyFn, { walCheckpoint: false })
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    nodes.set(id, node)
    applies.set(id, applyProc)
  }

  return {
    peers,
    pubKeys,
    cid,
    keys,
    nodes,
    applies,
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
    const batchItems = [
      Buffer.from(JSON.stringify({ id: 1, name: 'ok1' })),
      Buffer.from(JSON.stringify({ id: 2, name: 'rollback_me', failAfterInsert: true })),
      Buffer.from(JSON.stringify({ id: 3, name: 'ok3' })),
    ]
    const [seq1, outcomes1, qc1] = await cluster.nodes.get('n0').appendBatchWithProof(batchItems)
    t.equal(seq1, 1n, 'batch committed at seq 1')
    t.equal(outcomes1[0].status, 'fulfilled', 'item 0 fulfilled')
    t.deepEqual(outcomes1[0].value, { inserted: 1 }, 'item 0 value')
    t.equal(outcomes1[1].status, 'rejected', 'item 1 rejected')
    t.equal(outcomes1[1].reason.message, 'simulated app failure', 'item 1 error preserved')
    t.equal(outcomes1[2].status, 'fulfilled', 'item 2 fulfilled')
    t.deepEqual(outcomes1[2].value, { inserted: 3 }, 'item 2 value')

    // Off-host client verifies SyncQC using ONLY cluster public keys (items required, P3)!
    t.equal(C.verifyClientReceipt(cluster.peers, 3, seq1, outcomes1, qc1), false, 'P3: omitting items rejected by verifyClientReceipt')
    t.equal(C.verifyClientReceipt(cluster.peers, 3, seq1, outcomes1, qc1, batchItems), true, 'off-host verifyClientReceipt binds input items (C10/P3)')
    t.equal(
      C.verifyClientReceipt(cluster.peers, 3, seq1, outcomes1, qc1, [Buffer.from('wrong-item')]),
      false,
      'tampered input items rejected by verifyClientReceipt (C10)',
    )
    t.equal(
      C.verifyClientReceipt(cluster.peers, 2, seq1, outcomes1, qc1, batchItems),
      false,
      'unsafe quorum Q=2 on N=4 rejected by verifyClientReceipt (C10)',
    )
    const tamperedOutcomes = [{ status: 'fulfilled', value: { inserted: 999 } }, outcomes1[1], outcomes1[2]]
    t.equal(C.verifyClientReceipt(cluster.peers, 3, seq1, tamperedOutcomes, qc1, batchItems), false, 'tampered outcome rejected')

    // Verify SQLite SAVEPOINT rolled back item 2 across all 4 replicas!
    const deadlineAll = Date.now() + 3_000
    while (![...cluster.nodes.values()].every((n) => n.engine.appliedSeq >= 1n) && Date.now() < deadlineAll) {
      await new Promise((r) => setTimeout(r, 15))
    }
    for (const [id, applyProc] of cluster.applies) {
      const rows = applyProc.db.prepare('SELECT id, name FROM items ORDER BY id').all()
        .map((r) => ({ id: Number(r.id), name: r.name }))
      t.deepEqual(rows, [{ id: 1, name: 'ok1' }, { id: 3, name: 'ok3' }], `${id} rolled back item 2 via SAVEPOINT`)
    }

    // 2. appendWithProof forwarded through non-leader replica n1!
    const fwdPayload = Buffer.from(JSON.stringify({ id: 4, name: 'via_replica' }))
    const [seq2, val2, qc2] = await cluster.nodes.get('n1').appendWithProof(fwdPayload)
    t.equal(seq2, 2n, 'forwarded appendWithProof committed at seq 2')
    t.deepEqual(val2, { inserted: 4 }, 'forwarded result matches')
    t.equal(
      C.verifyClientReceipt(cluster.peers, 3, seq2, [{ status: 'fulfilled', value: val2 }], qc2, [fwdPayload]),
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

test('client-proof: rejects stale SyncQC replay (C10), spoofed/non-leader forward_err (C-4/P-4), and duplicate cmdSeq settlement (C-5)', async (t) => {
  const cluster = makeCluster(4, batchApply, { viewTimeout: 1_500, appendTimeout: 400 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    await cluster.nodes.get('n1').awaitLeader(true)

    const n1 = cluster.nodes.get('n1')
    const warns = []
    n1.on('warn', (err) => warns.push(err))

    // Capture a legitimate forward_ack for seq 1.
    let savedAck = null
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n1' && msg.type === 'forward_ack' && !savedAck) {
        savedAck = msg
      }
      return true
    })
    const [seq1] = await n1.append(Buffer.from(JSON.stringify({ id: 50, name: 'first' })))
    t.equal(seq1, 1n, 'initial forwarded append committed at seq 1')
    t.ok(savedAck !== null, 'captured valid forward_ack for seq 1')

    // Wait until n1 has committed seq 1 so submittedCommitSeq >= 1n on next append!
    const deadline = Date.now() + 2_000
    while (n1.commitSeq < 1n && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15))
    }
    t.equal(n1.commitSeq >= 1n, true, 'n1 observed commitSeq >= 1')

    // Attack 1 (P-4): Tampered raw-frame forward_err -> rejected with SIG_INVALID!
    // Attack 2 (C-4): Validly signed forward_err from NON-LEADER n3 (and wrong-view from n0) -> rejected with RPC_ILLEGAL!
    // Attack 3 (C10): Leader replays seq 1's valid SyncQC with the new cid -> rejected with QC_INVALID!
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n1' && to === 'n0' && msg.type === 'forward') {
        setImmediate(() => {
          const badSigFrame = C.encodeSignedFrame({
            type: 'forward_err',
            from: 'n0',
            cid: msg.cid,
            view: 0n,
            error: { code: Err.NOT_LEADER, message: 'spoofed' },
          }, cluster.keys.get('n3').secretKey, cluster.cid)
          n1.onReceive(badSigFrame)

          // C-4: Validly signed by non-leader n3
          n1.onReceive(C.encodeSignedFrame({
            type: 'forward_err',
            from: 'n3',
            cid: msg.cid,
            view: 0n,
            error: { code: Err.NOT_LEADER, message: 'non-leader error' },
          }, cluster.keys.get('n3').secretKey, cluster.cid))

          // C-4: Validly signed by leader n0 with wrong view
          n1.onReceive(C.encodeSignedFrame({
            type: 'forward_err',
            from: 'n0',
            cid: msg.cid,
            view: 5n,
            error: { code: Err.NOT_LEADER, message: 'wrong-view error' },
          }, cluster.keys.get('n0').secretKey, cluster.cid))

          // C10: Stale SyncQC replay (cmdSeq <= submittedCommitSeq)
          n1.onReceive(C.encodeSignedFrame({
            ...savedAck,
            cid: msg.cid,
          }, cluster.keys.get('n0').secretKey, cluster.cid))
        })
        return false
      }
      return true
    })

    let replayErr = null
    try {
      await n1.append(Buffer.from(JSON.stringify({ id: 51, name: 'second' })))
    } catch (err) {
      replayErr = err
    }
    t.equal(replayErr?.code, Err.APPEND_TIMEOUT, 'replica rejected spoofed/non-leader forward_err AND replayed stale SyncQC')
    t.equal(warns.some((w) => w.code === Err.SIG_INVALID), true, 'P-4: tampered-frame forward_err emitted SIG_INVALID')
    t.equal(warns.filter((w) => w.code === Err.RPC_ILLEGAL).length >= 2, true, 'C-4: non-leader and wrong-view forward_err emitted RPC_ILLEGAL')
    t.equal(warns.some((w) => w.code === Err.QC_INVALID), true, 'stale cmdSeq <= submittedCommitSeq emitted QC_INVALID (C10)')
  } finally {
    await cluster.closeAll()
  }
})

test('client-proof: C-5 concurrent identical forwarded appends cannot reuse the same cmdSeq SyncQC', async (t) => {
  const cluster = makeCluster(4, batchApply, { viewTimeout: 1_500, appendTimeout: 400 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    const n1 = cluster.nodes.get('n1')
    await n1.awaitLeader(true)
    const warns = []
    n1.on('warn', (err) => warns.push(err))

    const dupItem = Buffer.from(JSON.stringify({ id: 60, name: 'dup' }))
    const fwdCids = []
    let blockedCid = null
    let firstAck = null
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n1' && to === 'n0' && msg.type === 'forward') {
        if (!fwdCids.includes(msg.cid)) { fwdCids.push(msg.cid) }
        if (fwdCids.length >= 2 && blockedCid === null) { blockedCid = fwdCids[1] }
        if (msg.cid === blockedCid) { return false } // drop 2nd forward (and all retries) so leader only runs 1st!
      }
      if (from === 'n0' && to === 'n1' && msg.type === 'forward_ack' && !firstAck) {
        firstAck = msg
        // Replay the exact same cmdSeq SyncQC onto the 2nd pending forward cid AFTER cid1 delivers!
        setTimeout(() => {
          if (fwdCids.length >= 2) {
            n1.onReceive(C.encodeSignedFrame({ ...firstAck, cid: fwdCids[1] }, cluster.keys.get('n0').secretKey, cluster.cid))
          }
        }, 15)
      }
      return true
    })

    const pA = n1.append(dupItem)
    const pB = n1.append(dupItem)
    const [resA, resB] = await Promise.allSettled([pA, pB])
    t.equal(resA.status, 'fulfilled', 'C-5: first concurrent append succeeded legitimately')
    t.equal(resB.status, 'rejected', 'C-5: second concurrent append rejected (did NOT reuse same cmdSeq SyncQC!)')
    t.equal(resB.reason?.code, Err.APPEND_TIMEOUT, 'C-5: second append timed out safely instead of double-settling')
    t.equal(warns.some((w) => w.code === Err.QC_INVALID), true, 'C-5: reused cmdSeq emitted QC_INVALID')
  } finally {
    await cluster.closeAll()
  }
})

test('client-proof: H-2 consumed forward cmdSeq is retained across appliedSeq advance while older forward is still pending', async (t) => {
  const cluster = makeCluster(4, batchApply, { viewTimeout: 1_500, appendTimeout: 500 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    const n0 = cluster.nodes.get('n0')
    const n1 = cluster.nodes.get('n1')
    await n1.awaitLeader(true)
    const warns = []
    n1.on('warn', (err) => warns.push(err))

    const dupItem = Buffer.from(JSON.stringify({ id: 70, name: 'h2-dup' }))
    const fwdCids = []
    let blockedCid = null
    let firstAck = null
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n1' && to === 'n0' && msg.type === 'forward') {
        if (!fwdCids.includes(msg.cid)) { fwdCids.push(msg.cid) }
        if (fwdCids.length >= 2 && blockedCid === null) { blockedCid = fwdCids[1] }
        if (msg.cid === blockedCid) { return false } // drop 2nd forward (and retries) so pB remains pending at submittedCommitSeq=0
      }
      if (from === 'n0' && to === 'n1' && msg.type === 'forward_ack' && !firstAck) {
        firstAck = msg
      }
      return true
    })

    const pA = n1.append(dupItem)
    const pB = n1.append(dupItem)
    const [seqA] = await pA
    t.equal(seqA, 1n, 'H-2: first concurrent forward committed at seq 1')

    // Commit an independent command directly on leader n0 at seq 2 and wait for n1.appliedSeq >= 2n!
    // Previously _pruneConsumedForwardSeqs pruned <= appliedSeq (wiping seq 1!), enabling replay onto pB.
    const [seq2] = await n0.append(Buffer.from(JSON.stringify({ id: 71, name: 'advance-applied' })))
    t.equal(seq2, 2n, 'H-2: independent write committed at seq 2')
    const deadline = Date.now() + 3_000
    while (n1.engine.appliedSeq < 2n && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15))
    }
    t.ok(n1.engine.appliedSeq >= 2n, 'H-2: n1 advanced appliedSeq >= 2 while pB is still pending')

    // Now replay firstAck (cmdSeq = 1) onto pB's cid — MUST still be rejected with QC_INVALID!
    n1.onReceive(C.encodeSignedFrame({ ...firstAck, cid: fwdCids[1] }, cluster.keys.get('n0').secretKey, cluster.cid))

    let errB = null
    try {
      await pB
    } catch (err) {
      errB = err
    }
    t.equal(errB?.code, Err.APPEND_TIMEOUT, 'H-2: pB rejected replayed seq 1 SyncQC even after appliedSeq advanced to 2')
    t.equal(warns.some((w) => w.code === Err.QC_INVALID), true, 'H-2: replayed cmdSeq emitted QC_INVALID')
  } finally {
    await cluster.closeAll()
  }
})

test('client-proof: S-3 dropped forward & forward_ack recover via retry + leader dedup without exile; S-5 sequential replay blocked while lagging', async (t) => {
  // --- 1. S-3: Dropped forward + dropped forward_ack recover cleanly with ZERO duplicate execution & ZERO exile! ---
  const c1 = makeCluster(4, batchApply, { viewTimeout: 300, retryMs: 30, appendTimeout: 2_000 })
  try {
    await c1.openAll()
    await c1.nodes.get('n0').awaitLeader(true)
    const n1 = c1.nodes.get('n1')
    await n1.awaitLeader(true)

    let droppedFwd = false
    let droppedAck = false
    c1.setIntercept((from, to, msg) => {
      if (from === 'n1' && to === 'n0' && msg.type === 'forward' && !droppedFwd) {
        droppedFwd = true
        return false
      }
      if (from === 'n0' && to === 'n1' && msg.type === 'forward_ack' && !droppedAck) {
        droppedAck = true
        return false
      }
      return true
    })

    const [seq, val] = await n1.append(Buffer.from(JSON.stringify({ id: 80, name: 'retry-once' })))
    t.equal(droppedFwd, true, 'S-3: dropped initial forward frame')
    t.equal(droppedAck, true, 'S-3: dropped initial forward_ack frame')
    t.equal(seq, 1n, 'S-3: retried forward committed exactly once at seq 1')
    t.deepEqual(val, { inserted: 80 }, 'S-3: leader dedup re-sent cached forward_ack without double-executing!')
    t.equal(n1.state, 'replica', 'S-3: replica n1 stayed REPLICA (NOT exiled into VIEW_CHANGE!)')
    t.equal(n1.view, 0n, 'S-3: view stayed cleanly at 0')
  } finally {
    await c1.closeAll()
  }

  // --- 2. S-5: Sequential identical forward_ack replay blocked while replica still lags at commitSeq = 0 ---
  const c2 = makeCluster(4, batchApply, { viewTimeout: 2_000, appendTimeout: 450 })
  try {
    await c2.openAll()
    await c2.nodes.get('n0').awaitLeader(true)
    const n1 = c2.nodes.get('n1')
    await n1.awaitLeader(true)
    const warns = []
    n1.on('warn', (err) => warns.push(err))

    const dupItem = Buffer.from(JSON.stringify({ id: 90, name: 's5-once' }))
    let firstAck = null
    let secondCid = null
    let firstCid = null
    // Keep n1 lagging at commitSeq = 0 by dropping commit / heartbeat / catchup_res / propose(seq>=1) to n1!
    c2.setIntercept((from, to, msg) => {
      if (to === 'n1' && (msg.type === 'commit' || msg.type === 'heartbeat' || msg.type === 'catchup_res' ||
          (msg.type === 'propose' && msg.seq >= 1n))) {
        return false
      }
      if (from === 'n1' && to === 'n0' && msg.type === 'forward') {
        if (firstCid === null) {
          firstCid = msg.cid
        } else if (msg.cid !== firstCid) {
          secondCid = msg.cid
          return false // drop 2nd sequential forward so leader never executes it!
        }
      }
      if (from === 'n0' && to === 'n1' && msg.type === 'forward_ack' && !firstAck) {
        firstAck = msg
      }
      return true
    })

    // 1st sequential append succeeds via forward_ack(seq=1), dropping forwarded.size back to 0 while n1.commitSeq === 0n!
    const [seq1] = await n1.append(dupItem)
    t.equal(seq1, 1n, 'S-5: first sequential append committed at seq 1')
    t.equal(n1.commitSeq, 0n, 'S-5: n1 still lags at commitSeq = 0')
    t.equal(n1.engine.forwarded.size, 0, 'S-5: forwarded map returned to size 0')

    // 2nd sequential append: replay firstAck (cmdSeq = 1) onto its cid -> MUST reject with QC_INVALID!
    const p2 = n1.append(dupItem)
    setTimeout(() => {
      if (secondCid !== null && firstAck !== null) {
        n1.onReceive(C.encodeSignedFrame({ ...firstAck, cid: secondCid }, c2.keys.get('n0').secretKey, c2.cid))
      }
    }, 30)
    let err2 = null
    try { await p2 } catch (err) { err2 = err }
    t.equal(err2?.code, Err.APPEND_TIMEOUT, 'S-5: sequential second append rejected replayed seq 1 SyncQC even after forwarded.size dropped to 0!')
    t.equal(warns.some((w) => w.code === Err.QC_INVALID), true, 'S-5: sequential replay emitted QC_INVALID')
  } finally {
    await c2.closeAll()
  }
})

test('client-proof: I-03 oversize apply() single/batch results and oversize thrown Errors fail with APPLY_ERROR without crash-looping or truncating normal errors', async (t) => {
  const prevMaxFrame = process.env.FT_MAX_FRAME_BYTES
  let c = null
  try {
    process.env.FT_MAX_FRAME_BYTES = '65536' // 64 KiB frame limit -> maxFulfilledBytes = 32 KiB, maxRejectedBytes = 48 KiB
    const oversizeApply = (db, data, _view, seq) => {
      if (seq === 0n) {
        db.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT NOT NULL) STRICT')
        return null
      }
      const op = JSON.parse(data.toString('utf8'))
      db.prepare('INSERT INTO items (id, tag) VALUES (?, ?)').run(op.id, op.tag)
      if (op.mode === 'return_bytes') {
        return Buffer.alloc(op.size, 0x41)
      }
      if (op.mode === 'throw_huge') {
        throw new Error('X'.repeat(op.size))
      }
      if (op.mode === 'throw_normal') {
        throw new Error('keep-full-message-and-stack')
      }
      return { ok: op.id }
    }

    c = makeCluster(4, oversizeApply, { viewTimeout: 2_000, appendTimeout: 4_000, repairPages: 4 })
    await c.openAll()
    await c.nodes.get('n0').awaitLeader(true)
    const n1 = c.nodes.get('n1')
    await n1.awaitLeader(true)

    // 1. Single item returning 65,000 B (< maxFrameBytes - 16, previously passed assertEncodable & crash-looped apply_exec_res!).
    let errSingle = null
    try {
      await n1.append(Buffer.from(JSON.stringify({ id: 1, tag: 'single-big', mode: 'return_bytes', size: 65_000 })))
    } catch (err) { errSingle = err }
    t.equal(errSingle?.code, Err.APPLY_ERROR, 'I-03: single oversize return value rejected cleanly with APPLY_ERROR')
    t.match(errSingle?.message, /exceeds frame limit/, 'I-03: clear frame-limit APPLY_ERROR message')

    // 2. Cumulative 2-item appendBatch: each item returns 24 KiB (< 32 KiB individually, 48 KiB > 32 KiB combined!).
    const batchItems = [
      Buffer.from(JSON.stringify({ id: 2, tag: 'batch-ok', mode: 'return_bytes', size: 24_000 })),
      Buffer.from(JSON.stringify({ id: 3, tag: 'batch-overflow', mode: 'return_bytes', size: 24_000 })),
    ]
    const [batchSeq, outcomes, batchQc] = await n1.appendBatchWithProof(batchItems)
    t.equal(outcomes.length, 2, 'I-03: batch returned 2 outcomes via forward_ack without crashing')
    t.equal(outcomes[0].status, 'fulfilled', 'I-03: batch item 0 fulfilled cleanly')
    t.equal(outcomes[0].value.length, 24_000, 'I-03: batch item 0 preserved full 24 KiB payload')
    t.equal(outcomes[1].status, 'rejected', 'I-03: batch item 1 rejected on cumulative budget overflow')
    t.equal(outcomes[1].reason?.code, Err.APPLY_ERROR, 'I-03: batch item 1 rejected with APPLY_ERROR')
    t.equal(C.verifyClientReceipt(c.peers, 3, batchSeq, outcomes, batchQc, batchItems), true, 'I-03: off-host verifySyncQc passed on cumulative batch')

    // 3. Oversize thrown Error fails with APPLY_ERROR; normal Error keeps full message and stack untouched!
    const errBatch = [
      Buffer.from(JSON.stringify({ id: 4, tag: 'huge-err', mode: 'throw_huge', size: 70_000 })),
      Buffer.from(JSON.stringify({ id: 5, tag: 'normal-err', mode: 'throw_normal' })),
    ]
    const [, errOutcomes] = await n1.appendBatch(errBatch)
    t.equal(errOutcomes[0].status, 'rejected', 'I-03: huge thrown Error rejected cleanly')
    t.equal(errOutcomes[0].reason?.code, Err.APPLY_ERROR, 'I-03: huge thrown Error converted to APPLY_ERROR without crash')
    t.equal(errOutcomes[1].status, 'rejected', 'I-03: normal Error rejected cleanly')
    t.equal(errOutcomes[1].reason?.message, 'keep-full-message-and-stack', 'I-03: normal Error message preserved verbatim')
    t.equal(typeof errOutcomes[1].reason?.stack === 'string' && errOutcomes[1].reason.stack.length > 0, true, 'I-03: normal Error stack preserved untouched')

    // 4. Verify savepoints rolled back rejected items and cluster remains 100% healthy!
    const [okSeq, okVal] = await n1.append(Buffer.from(JSON.stringify({ id: 6, tag: 'after-ok', mode: 'ok' })))
    t.deepEqual(okVal, { ok: 6 }, 'I-03: cluster stayed healthy and committed subsequent commands')
    const deadline = Date.now() + 4_000
    while (Date.now() < deadline && ![...c.nodes.values()].every((n) => n.engine.appliedSeq >= okSeq)) {
      await new Promise((r) => setTimeout(r, 15))
    }
    t.equal([...c.nodes.values()].every((n) => n.engine.appliedSeq >= okSeq), true, 'I-03: all 4 nodes converged')
    const ids = c.applies.get('n0').db.prepare('SELECT id FROM items ORDER BY id').all().map((r) => Number(r.id))
    t.deepEqual(ids, [2, 6], 'I-03: SQLite SAVEPOINT rolled back rejected oversize items (only ids 2 and 6 persisted)')
  } finally {
    if (prevMaxFrame === undefined) { delete process.env.FT_MAX_FRAME_BYTES }
    else { process.env.FT_MAX_FRAME_BYTES = prevMaxFrame }
    if (c) { await c.closeAll() }
  }
})
