import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
import * as wire from '../src2/wire.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterApply } from '../src2/apply.js'
import { databasePaths } from '../src2/storage.js'

function hasDbpage() {
  const db = new DatabaseSync(':memory:')
  try {
    db.prepare('SELECT pgno FROM sqlite_dbpage LIMIT 1').all()
    return true
  } catch {
    return false
  } finally {
    db.close()
  }
}

const DBPAGE_OK = hasDbpage()
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
async function waitUntil(pred, timeoutMs = 8_000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    if (pred()) { return true }
    await sleep(20)
  }
  return false
}

function makeByzantineRepairCluster(n, extraOpts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-rbyz-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 121))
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

  const apply = (db, data, _view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO t (k, v) VALUES (?, ?)').run(op.k, op.v)
    return op.k
  }

  const createNode = (id, firstEver) => {
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), (to, frame) => {
      local.get(to)?.onReceive(frame, 'node')
    }, dbPath, {
      firstEver,
      walCheckpoint: false,
      viewTimeout: 400,
      heartbeatInterval: 60,
      retryMs: 30,
      rpcTimeout: 250,
      appendTimeout: 4_000,
      tickInterval: 10,
      scrubPages: 0,
      repairPages: 4,
      repairTimeout: 10_000,
      ...extraOpts,
    })
    const applyProc = new MonsterApply(id, (to, frame) => {
      local.get(to)?.onReceive(frame, 'apply')
    }, dbPath, apply, { walCheckpoint: false })
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    nodes.set(id, node)
    applies.set(id, applyProc)
    return node
  }

  for (let i = 0; i < n; i++) { createNode(`n${i}`, true) }

  return {
    dir,
    peers,
    pubKeys,
    cid,
    keys,
    nodes,
    applies,
    createNode,
    async closeNode(id) {
      await Promise.allSettled([nodes.get(id)?.close(), applies.get(id)?.close()])
    },
    setIntercept(fn) { intercept = fn },
    async openAll() { await Promise.all([...nodes.values()].map((n) => n.open())) },
    async closeAll() {
      await Promise.allSettled([
        ...[...nodes.values()].map((n) => n.close()),
        ...[...applies.values()].map((a) => a.close()),
      ])
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('repair-byzantine: rejects forged RepairManifestQC (< f+1 sigs) and fails over past tampered DB1 log & DB2 page donor', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const cluster = makeByzantineRepairCluster(4) // N=4, Q=3, f=1 -> requires >= 2 agreeing signed reports!
  try {
    await cluster.openAll()
    const leader = cluster.nodes.get('n0')
    await leader.awaitLeader(true)
    await leader.append(Buffer.from(JSON.stringify({ k: 1, v: 'alpha' })))
    await leader.append(Buffer.from(JSON.stringify({ k: 2, v: 'beta' })))
    t.equal(await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 2n)), true, 'synced to seq 2')

    const oldN3 = cluster.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cluster.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // --- Attack 1: Byzantine leader tries to poison deduplicated RepairManifestQC (only f=1 sig!) ---
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n3' && msg.type === 'repair_ack' && msg.pending === false && msg.manifestQc) {
        const m = msg.manifestQc
        const poisonedHashes = Buffer.from(m.sharedHashes)
        poisonedHashes[0] ^= 0xff
        const forgedSig = C.signRepairReport(
          msg.session, m.receipt, m.scrubMeta, m.db2Info, poisonedHashes,
          cluster.keys.get('n0').secretKey, cluster.cid,
        )
        return {
          ...msg,
          manifestQc: {
            ...m,
            sharedHashes: poisonedHashes,
            signers: [{ from: 'n0', sig: forgedSig, diffs: [] }],
          },
        }
      }
      return true
    })

    const probeN3 = cluster.createNode('n3', false)
    const probeWarns = []
    probeN3.on('warn', (err) => probeWarns.push(err))
    await probeN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    cluster.setIntercept(null)
    t.equal(probeWarns.some((w) => w.code === Err.QC_INVALID), true, 'target rejected Byzantine poisoned deduplicated RepairManifestQC with QC_INVALID')
    t.equal(cluster.nodes.get('n1').commitView >= 1n, true, 'P-5/S-6: target escalated forged manifestQc and rotated Byzantine n0 out to view >= 1!')
    await probeN3.open()
    await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine?.donor === null))
    await cluster.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // --- Attack 2: Byzantine donor n0 tampers with BOTH repair_read_db1_log AND repair_read_db2! ---
    let corruptedDb1Log = false
    let corruptedDb2Pages = false
    let honestDb1Fallback = false
    let honestDb2Fallback = false
    cluster.setIntercept((from, to, msg) => {
      if (to === 'n3' && msg.type === 'repair_ack') {
        if (Array.isArray(msg.entries)) {
          if (from === 'n0') {
            corruptedDb1Log = true
            const badEntries = msg.entries.map((r, idx) => idx === 0
              ? { ...r, entry: Buffer.from('POISONED-LOG-ROW') }
              : r)
            return { ...msg, entries: badEntries }
          }
          honestDb1Fallback = true
        } else if (Array.isArray(msg.pages)) {
          if (from === 'n0') {
            corruptedDb2Pages = true
            const badPages = msg.pages.map((p, idx) => {
              if (idx !== 0) { return p }
              const buf = Buffer.from(p.canonical)
              buf[buf.length - 1] ^= 0xff
              return { ...p, canonical: buf }
            })
            return { ...msg, pages: badPages }
          }
          honestDb2Fallback = true
        }
      }
      return true
    })

    const targetN3 = cluster.createNode('n3', false)
    const warns = []
    targetN3.on('warn', (err) => warns.push(err))
    await targetN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })

    t.equal(corruptedDb1Log, true, 'Byzantine donor n0 served tampered logical bft_log row')
    t.equal(honestDb1Fallback, true, 'target failed over to honest donor for DB1 log')
    t.equal(corruptedDb2Pages, true, 'Byzantine donor n0 served tampered DB2 pages')
    t.equal(honestDb2Fallback, true, 'target failed over to honest donor for DB2 pages')
    t.equal(warns.filter((w) => w.code === Err.QC_INVALID).length >= 2, true, 'target warned QC_INVALID on both DB1 log & DB2 page tampering')

    cluster.setIntercept(null)
    await targetN3.open()
    const rows = cluster.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'alpha' }, { k: 2, v: 'beta' }], 'repaired target recovered 100% authentic DB1 + DB2 despite Byzantine donor')
  } finally {
    await cluster.closeAll()
  }
})

test('repair-byzantine: N=5 Q=4 enforces b+1=3 for RepairManifestQC & DB1 done (P2/C4), blocks unsigned repair_report_ack (C8) and forged repair_begin (C12)', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const cluster = makeByzantineRepairCluster(5, { quorum: 4 }) // N=5, Q=4 -> c=1, b=2, b+1=3!
  try {
    await cluster.openAll()
    const leader = cluster.nodes.get('n0')
    await leader.awaitLeader(true)
    await leader.append(Buffer.from(JSON.stringify({ k: 1, v: 'one' })))
    await leader.append(Buffer.from(JSON.stringify({ k: 2, v: 'two' })))
    await leader.append(Buffer.from(JSON.stringify({ k: 3, v: 'three' })))
    t.equal(await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 3n)), true, 'all 5 synced to seq 3')

    // --- C12: Reject repair_begin with missing/forged target requestSig OR mismatched repairPages! ---
    const n1 = cluster.nodes.get('n1')
    const n1Warns = []
    n1.on('warn', (err) => n1Warns.push(err))
    const prevHash = leader.store.log.get(3n).entryHash
    const prevDigest = leader.engine.commitQc.localDigest
    const attempt = Buffer.alloc(32, 0x77)
    const sendBadRepairBegin = (payload) => {
      const raw = wire.encodePayload(payload)
      const h = C.entryHash(4n, 0n, prevHash, prevDigest, raw)
      n1.onReceive(C.encodeSignedFrame({
        type: 'propose', from: 'n0', view: 0n, seq: 4n, entryView: 0n,
        prevHash, prevDigest, entry: raw, entryHash: h,
        parentQc: leader.engine.commitQc, newView: null,
      }, cluster.keys.get('n0').secretKey, cluster.cid))
    }
    // Missing requestSig
    sendBadRepairBegin({
      type: 'repair_begin',
      session: { attempt, leader: 'n0', target: 'n4', view: 0n, seq: 4n },
      repairPages: 4,
    })
    // Valid signature for repairPages=1, mismatched with local repairPages=4
    sendBadRepairBegin({
      type: 'repair_begin',
      session: { attempt, leader: 'n0', target: 'n4', view: 0n, seq: 4n },
      repairPages: 1,
      requestSig: C.signRepairRequest(0n, attempt, 1, cluster.keys.get('n4').secretKey, cluster.cid),
    })
    await sleep(50)
    t.ok(n1Warns.filter((w) => w.code === Err.RPC_ILLEGAL).length >= 2, 'C12: rejected forged and mismatched-repairPages repair_begin before voting')
    t.equal(n1.isOpen, true, 'C12: honest replica stayed healthy')

    // Close and wipe n4 (blank disk).
    const oldN4 = cluster.nodes.get('n4')
    const n4Base = oldN4.databasePath
    await cluster.closeNode('n4')
    util.deleteSQLiteFiles(databasePaths(n4Base).db1)
    util.deleteSQLiteFiles(databasePaths(n4Base).db2)

    // --- P2/C4 Attack 1: 2 Byzantine signers (n0, n1 = b=2) forge poisoned RepairManifestQC on N=5 Q=4 -> MUST reject! ---
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n4' && msg.type === 'repair_ack' && msg.pending === false && msg.manifestQc) {
        const m = msg.manifestQc
        const poisonedHashes = Buffer.from(m.sharedHashes)
        poisonedHashes[0] ^= 0xaa
        return {
          ...msg,
          manifestQc: {
            ...m,
            sharedHashes: poisonedHashes,
            signers: ['n0', 'n1'].map((id) => ({
              from: id,
              sig: C.signRepairReport(msg.session, m.receipt, m.scrubMeta, m.db2Info, poisonedHashes, cluster.keys.get(id).secretKey, cluster.cid),
              diffs: [],
            })),
          },
        }
      }
      return true
    })
    const probeN4 = cluster.createNode('n4', false)
    const p2Warns = []
    probeN4.on('warn', (err) => p2Warns.push(err))
    await probeN4.repair({
      id: 'n4',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n4Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    cluster.setIntercept(null)
    t.equal(p2Warns.some((w) => w.code === Err.QC_INVALID), true, 'P2/C4: N=5 Q=4 target rejected 2-signer (b=2) poisoned RepairManifestQC with QC_INVALID')
    t.equal(cluster.nodes.get('n1').commitView >= 1n, true, 'P-5/S-6: N=5 Q=4 target rotated Byzantine n0 out and recovered on view >= 1')
    await probeN4.open()
    await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine?.donor === null))
    await cluster.closeNode('n4')
    util.deleteSQLiteFiles(databasePaths(n4Base).db1)
    util.deleteSQLiteFiles(databasePaths(n4Base).db2)

    // --- C8 & P2/C4 Attack 2: Spoofed unsigned repair_report_ack(stale: true) rejected, AND 2 Byzantine peers sending
    //     early done:true on repair_read_db1_log cannot truncate DB1 (requires b+1=3)! ---
    const survId = ['n0', 'n1', 'n2', 'n3'].find((id) => cluster.nodes.get(id).state === 'replica')
    const survNode = cluster.nodes.get(survId)
    const survWarns = []
    survNode.on('warn', (err) => survWarns.push(err))
    const wrongSigner = ['n0', 'n1', 'n2', 'n3'].find((id) => id !== survId && cluster.nodes.get(id).state === 'replica')
    let injectedSpoofAck = false
    let earlyDoneCount = 0
    cluster.setIntercept((from, to, msg) => {
      // P-4: Once survId sends a real repair_report, spoof a forged-signature repair_report_ack(stale: true) to survId!
      if (!injectedSpoofAck && from === survId && msg.type === 'repair_report') {
        injectedSpoofAck = true
        setImmediate(() => {
          survNode.onReceive(C.encodeSignedFrame({
            type: 'repair_report_ack',
            from: to,
            cid: msg.cid,
            session: msg.session,
            stale: true,
          }, cluster.keys.get(wrongSigner).secretKey, cluster.cid))
        })
      }
      // P2/C4: Both Byzantine n0 and n1 lie with early done:true (returning only the head row) on repair_read_db1_log!
      if ((from === 'n0' || from === 'n1') && to === 'n4' && msg.type === 'repair_ack' && Array.isArray(msg.entries)) {
        earlyDoneCount++
        return {
          ...msg,
          entries: msg.entries.slice(0, 1),
          done: true,
        }
      }
      return true
    })

    const targetN4 = cluster.createNode('n4', false)
    await targetN4.repair({
      id: 'n4',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n4Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    cluster.setIntercept(null)

    t.equal(injectedSpoofAck, true, 'C8: injected spoofed unsigned repair_report_ack(stale: true)')
    t.equal(survWarns.some((w) => w.code === Err.SIG_INVALID), true, 'C8: survivor rejected unsigned repair_report_ack with SIG_INVALID')
    t.ok(earlyDoneCount >= 1, 'P2/C4: Byzantine peers attempted early done:true DB1 truncation')

    await targetN4.open()
    t.equal(targetN4.store.log.begin, 0n, 'P2/C4: target resisted b=2 early done:true and recovered full DB1 from seq 0!')
    const rows = cluster.applies.get('n4').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'one' }, { k: 2, v: 'two' }, { k: 3, v: 'three' }], 'N=5 Q=4 target recovered authentic DB1 + DB2')
  } finally {
    await cluster.closeAll()
  }
})

test('repair-byzantine: C-3 spoofed repair_installed(blankDisk:true) ignored, P-3 sticky leader rotated out, M-6 corrupt donor fences itself', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }

  // --- 1. C-3: Forged repair_installed(blankDisk: true) from any peer MUST NOT trigger view rotation! ---
  const c3 = makeByzantineRepairCluster(4, { viewTimeout: 500 })
  try {
    await c3.openAll()
    const leader = c3.nodes.get('n0')
    await leader.awaitLeader(true)
    await leader.append(Buffer.from(JSON.stringify({ k: 1, v: 'c3' })))
    t.equal(await waitUntil(() => [...c3.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'C-3: all 4 synced seq 1')

    // Inject forged repair_installed(blankDisk: true) with an unknown session directly to leader n0!
    leader.onReceive(C.encodeSignedFrame({
      type: 'repair_installed',
      from: 'n3',
      cid: 99n,
      blankDisk: true,
      session: {
        attempt: 'f'.repeat(32),
        leader: 'n0',
        target: 'n3',
        view: 0n,
        seq: 1n,
        hash: Buffer.alloc(16, 0x22),
      },
    }, c3.keys.get('n3').secretKey, c3.cid))

    await sleep(200)
    t.equal(leader.state, 'leader', 'C-3: leader n0 ignored forged repair_installed(blankDisk: true) and stayed leader')
    t.equal(leader.commitView, 0n, 'C-3: forged repair_installed(blankDisk: true) did NOT rotate cluster out of view 0!')
  } finally {
    await c3.closeAll()
  }

  // --- 2. P-3 Option A: Sticky Byzantine leader dropping repair_request gets rotated out by escalated replicas! ---
  const cp3 = makeByzantineRepairCluster(4, { viewTimeout: 350, rpcTimeout: 200 })
  try {
    await cp3.openAll()
    await cp3.nodes.get('n0').awaitLeader(true)
    await cp3.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'p3-one' })))
    await cp3.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 2, v: 'p3-two' })))
    t.equal(await waitUntil(() => [...cp3.nodes.values()].every((n) => n.engine.appliedSeq === 2n)), true, 'P-3: all 4 synced seq 2')

    const oldN3 = cp3.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cp3.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // Faulty leader n0 silently drops all repair_request & repair_forward while still heartbeating normally!
    let droppedForN0 = 0
    let escalationsSeen = 0
    cp3.setIntercept((from, to, msg) => {
      if (to === 'n0' && (msg.type === 'repair_request' || msg.type === 'repair_forward')) {
        droppedForN0++
        return false
      }
      if (from === 'n3' && msg.type === 'repair_request' && msg.escalate === true && to !== 'n0') {
        escalationsSeen++
      }
      return true
    })

    const targetN3 = cp3.createNode('n3', false)
    await targetN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 200,
      deadline: Date.now() + 10_000,
    })
    cp3.setIntercept(null)

    t.ok(droppedForN0 >= 1, 'P-3: faulty leader n0 dropped repair_request / repair_forward')
    t.ok(escalationsSeen >= 1, 'P-3: RepairTarget escalated signed repair_request(escalate: true) to replicas')
    t.ok(cp3.nodes.get('n1').commitView >= 1n, 'P-3: honest replicas rotated sticky leader n0 out to view >= 1!')
    await targetN3.open()
    const rows = cp3.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'p3-one' }, { k: 2, v: 'p3-two' }], 'P-3: n3 completed online repair cleanly on rotated view!')
  } finally {
    await cp3.closeAll()
  }

  // --- 3. M-6: Donor hitting LOG_CORRUPT during repair_read_db1_log self-fences with REPAIR_CORRUPT ---
  const cm6 = makeByzantineRepairCluster(4, { viewTimeout: 500, rpcTimeout: 250 })
  try {
    await cm6.openAll()
    await cm6.nodes.get('n0').awaitLeader(true)
    await cm6.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'm6-one' })))
    await cm6.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 2, v: 'm6-two' })))
    t.equal(await waitUntil(() => [...cm6.nodes.values()].every((n) => n.engine.appliedSeq === 2n)), true, 'M-6: all 4 synced seq 2')

    const n1 = cm6.nodes.get('n1')
    let n1Fatal = null
    n1.on('error', (err) => { if (!n1Fatal) { n1Fatal = err } })

    // Corrupt n1's DB1 bft_log entry at seq 1 on disk BEFORE n3 triggers RepairBegin!
    const rawN1Db1 = new DatabaseSync(databasePaths(n1.databasePath).db1, { readBigInts: true })
    try {
      rawN1Db1.prepare('UPDATE bft_log SET entry = ? WHERE seq = 1').run(Buffer.from('corrupt-m6-bytes'))
    } finally {
      rawN1Db1.close()
    }

    const oldN3 = cm6.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cm6.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // Ensure n3 queries n1 first for repair_read_db1_log by dropping n0's first read until n1 has been hit.
    let n1ReadHit = false
    cm6.setIntercept((from, to, msg) => {
      if (from === 'n3' && msg.type === 'repair_read_db1_log') {
        if (to === 'n1') { n1ReadHit = true }
        else if (!n1ReadHit && to === 'n0') { return false }
      }
      return true
    })

    const targetN3 = cm6.createNode('n3', false)
    await targetN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    cm6.setIntercept(null)

    t.equal(n1ReadHit, true, 'M-6: n3 sent repair_read_db1_log to corrupted donor n1')
    t.equal(await waitUntil(() => n1Fatal !== null), true, 'M-6: corrupted donor n1 emitted fatal error')
    t.equal(n1Fatal?.code, Err.REPAIR_CORRUPT, 'M-6: corrupted donor n1 fenced itself with REPAIR_CORRUPT')
    t.equal(n1.repairNeeded, true, 'M-6: corrupted donor n1 marked repairNeeded')
    t.equal(n1.isOpen, false, 'M-6: corrupted donor n1 closed cleanly')
    // S-9 Option A: Persisted REPAIR_CORRUPT (10022) is a valid stored repair state across readMeta(), repairError(), and restart!
    t.equal(n1.engine.repairError().code, Err.REPAIR_CORRUPT, 'S-9: n1.engine.repairError() returns REPAIR_CORRUPT (not MONSTER_ILLEGAL)')
    await cm6.closeNode('n1')
    const reopenedBadN1 = cm6.createNode('n1', false)
    let reopenErr = null
    try { await reopenedBadN1.open() } catch (err) { reopenErr = err } finally { await cm6.closeNode('n1') }
    t.equal(reopenErr?.code, Err.REPAIR_CORRUPT, 'S-9: restarting fenced donor cleanly reports stored REPAIR_CORRUPT fence!')
    await targetN3.open()
    const rows = cm6.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'm6-one' }, { k: 2, v: 'm6-two' }], 'M-6: target n3 failed over to honest donors and repaired cleanly')
  } finally {
    await cm6.closeAll()
  }

  // --- 4. S-6: (a) 2nd candidate view in admit() cannot reset stall timer; (b) dropped repair_status escalates & rotates! ---
  const cs6 = makeByzantineRepairCluster(4, { viewTimeout: 300, rpcTimeout: 200 })
  try {
    await cs6.openAll()
    await cs6.nodes.get('n0').awaitLeader(true)
    await cs6.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 's6-ok' })))
    t.equal(await waitUntil(() => [...cs6.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'S-6: all 4 synced seq 1')

    const oldN3 = cs6.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cs6.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // S-6a: Leader n0 drops repair_request/repair_forward while n2 advertises bogus unverified view 98n!
    let escalatedA = false
    cs6.setIntercept((from, to, msg) => {
      if (from === 'n2' && to === 'n3' && msg.type === 'repair_ack' && msg.view !== undefined && msg.accepted === undefined) {
        return { type: 'repair_ack', from: 'n2', cid: msg.cid, view: 98n, commitQc: null, timeoutQc: null }
      }
      if (to === 'n0' && (msg.type === 'repair_request' || msg.type === 'repair_forward')) {
        return false
      }
      if (from === 'n3' && msg.type === 'repair_request' && msg.escalate === true && to !== 'n0') {
        escalatedA = true
      }
      return true
    })
    const n3a = cs6.createNode('n3', false)
    await n3a.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 200,
      deadline: Date.now() + 10_000,
    })
    cs6.setIntercept(null)
    t.equal(escalatedA, true, 'S-6a: RepairTarget escalated despite 2nd unverified candidate view 98n!')
    t.ok(cs6.nodes.get('n1').commitView >= 1n, 'S-6a: rotated sticky n0 out to view >= 1')
    await n3a.open()
    await waitUntil(() => [...cs6.nodes.values()].every((n) => n.engine?.donor === null))

    // S-6b: Now current leader (n1 or n2) accepts repair_request and commits RepairBegin, then DROPS every repair_status!
    const badLeaderId = cs6.nodes.get('n3').leader
    const badLeaderView = cs6.nodes.get('n3').view
    await cs6.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    let droppedStatus = 0
    cs6.setIntercept((from, to, msg) => {
      if (from === 'n3' && to === badLeaderId && msg.type === 'repair_status') {
        droppedStatus++
        return false
      }
      return true
    })
    const n3b = cs6.createNode('n3', false)
    await n3b.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 200,
      deadline: Date.now() + 10_000,
    })
    cs6.setIntercept(null)
    t.ok(droppedStatus >= 1, 'S-6b: faulty leader dropped repair_status')
    await n3b.open()
    t.ok(n3b.view > badLeaderView, 'S-6b: awaitManifest watchdog escalated & rotated past leader dropping repair_status!')
    const rows = cs6.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 's6-ok' }], 'S-6b: repaired cleanly after rotating off dropped-repair_status leader')
  } finally {
    await cs6.closeAll()
  }

  // --- 5. C-5 & C-6: (a) Fast leader restart dropping donor session rotates attempt UUID cleanly (no 60-min hang);
  //        (b) Faulty leader lying with REPAIR_BUSY in admit() escalates and gets rotated out! ---
  const cc56 = makeByzantineRepairCluster(4, { viewTimeout: 300, rpcTimeout: 150 })
  try {
    await cc56.openAll()
    await cc56.nodes.get('n0').awaitLeader(true)
    await cc56.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'c56-ok' })))
    t.equal(await waitUntil(() => [...cc56.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'C-5/C-6: all 4 synced seq 1')

    const oldN3 = cc56.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cc56.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // C-5: On first repair_status to n0, drop n0's in-memory donor & release followers (populating retiredAttempts!).
    let simulatedRestart = false
    cc56.setIntercept((from, to, msg) => {
      if (from === 'n3' && to === 'n0' && msg.type === 'repair_status' && !simulatedRestart) {
        const n0 = cc56.nodes.get('n0')
        if (n0.engine.donor?.session) {
          simulatedRestart = true
          // Simulate fast leader restart losing donor in RAM while retiring old attempt on followers!
          n0.engine._endDonorSession(false)
        }
      }
      return true
    })
    const n3c5 = cc56.createNode('n3', false)
    await n3c5.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 8_000,
      rpcTimeout: 150,
      deadline: Date.now() + 8_000,
    })
    cc56.setIntercept(null)
    t.equal(simulatedRestart, true, 'C-5: simulated fast leader restart losing donor & retiring first attempt')
    await n3c5.open()
    await n3c5.awaitLeader(true)
    await waitUntil(() => [...cc56.nodes.values()].every((n) => n.engine?.donor === null))

    // C-6: Now wipe n3 again; current sticky leader lies with REPAIR_BUSY to every repair_request while no repair is active!
    const lyingLeader = n3c5.leader
    const lyingView = n3c5.view
    await cc56.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    let busySent = 0
    cc56.setIntercept((from, to, msg) => {
      if (from === 'n3' && to === lyingLeader && msg.type === 'repair_request') {
        busySent++
        return {
          type: 'repair_err',
          from: lyingLeader,
          cid: msg.cid,
          error: { message: 'fake busy', code: Err.REPAIR_BUSY, sqlCode: null },
        }
      }
      if (to === lyingLeader && msg.type === 'repair_forward') {
        return false
      }
      return true
    })
    const n3c6 = cc56.createNode('n3', false)
    await n3c6.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 150,
      deadline: Date.now() + 10_000,
    })
    cc56.setIntercept(null)
    t.ok(busySent >= 1, 'C-6: lying sticky leader replied REPAIR_BUSY to repair_request')
    await n3c6.open()
    t.ok(n3c6.view > lyingView, 'C-6: RepairTarget.admit() escalated REPAIR_BUSY and rotated lying leader out!')
    const rows = cc56.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'c56-ok' }], 'C-6: repaired cleanly on rotated view!')
  } finally {
    await cc56.closeAll()
  }

  // --- 6. Round-6: S-2 (sticky leader returning accepted=true then REPAIR_FAILED on repair_status rotates out
  //        instead of hanging for 1 hr!) & S-5 (isValidRepairBegin rejects spoofed session.leader !== leaderOf) ---
  const utilr = await import('../src2/repair/utilr.js')
  const { default: crypto } = await import('node:crypto')
  const s5Nodes = ['n0', 'n1', 'n2', 'n3']
  const s5Peers = {}
  const s5Keys = new Map()
  for (let i = 0; i < 4; i++) {
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 121))
    s5Peers[`n${i}`] = kp.publicKey
    s5Keys.set(`n${i}`, kp)
  }
  const { pubKeys: s5Pub } = C.normalizePeers(s5Peers)
  const s5Cid = C.clusterId(s5Pub)
  const s5Attempt = crypto.randomUUID()
  const s5Sig = C.signRepairRequest(0n, s5Attempt, 4, s5Keys.get('n3').secretKey, s5Cid)
  t.equal(
    utilr.isValidRepairBegin({
      type: 'repair_begin',
      session: { target: 'n3', leader: 'n2', attempt: s5Attempt, view: 0n },
      repairPages: 4,
      requestSig: s5Sig,
    }, s5Nodes, 0n, s5Pub, 4),
    false,
    'S-5: isValidRepairBegin rejected spoofed session.leader n2 !== leaderOf(nodes, 0n) (n0)!',
  )
  t.equal(
    utilr.isValidRepairBegin({
      type: 'repair_begin',
      session: { target: 'n3', leader: 'n0', attempt: s5Attempt, view: 0n },
      repairPages: 4,
      requestSig: s5Sig,
    }, s5Nodes, 0n, s5Pub, 4),
    true,
    'S-5: isValidRepairBegin accepted genuine session.leader n0 === leaderOf(nodes, 0n)',
  )

  const cs2 = makeByzantineRepairCluster(4, { viewTimeout: 250, rpcTimeout: 120 })
  try {
    await cs2.openAll()
    await cs2.nodes.get('n0').awaitLeader(true)
    await cs2.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 's2-ok' })))
    t.equal(await waitUntil(() => [...cs2.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'S-2: all 4 synced seq 1')

    const oldN3 = cs2.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cs2.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // Faulty sticky leader n0 accepts every repair_request in view 0 without committing RepairBegin,
    // and replies REPAIR_FAILED to every repair_status in view 0 (dropping repair_forward too)!
    let fakeAccepts = 0
    let fakeFails = 0
    let escalations = 0
    cs2.setIntercept((from, to, msg) => {
      if (from === 'n3' && msg.type === 'repair_request' && msg.escalate === true) {
        escalations++
      }
      if (from === 'n3' && to === 'n0' && msg.type === 'repair_request' && msg.view === 0n) {
        fakeAccepts++
        const reply = {
          type: 'repair_ack', from: 'n0', cid: msg.cid,
          accepted: true, attempt: msg.attempt, leader: 'n0', view: 0n,
        }
        setImmediate(() => cs2.nodes.get('n3')?.onReceive(C.encodeSignedFrame(reply, cs2.keys.get('n0').secretKey, cs2.cid)))
        return false
      }
      if (from === 'n3' && to === 'n0' && msg.type === 'repair_status' && msg.view === 0n) {
        fakeFails++
        const reply = {
          type: 'repair_err', from: 'n0', cid: msg.cid,
          error: { message: 'fake failed', code: Err.REPAIR_FAILED, sqlCode: null },
        }
        setImmediate(() => cs2.nodes.get('n3')?.onReceive(C.encodeSignedFrame(reply, cs2.keys.get('n0').secretKey, cs2.cid)))
        return false
      }
      if (to === 'n0' && msg.type === 'repair_forward' && msg.view === 0n) {
        return false
      }
      return true
    })

    const n3s2 = cs2.createNode('n3', false)
    await n3s2.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 120,
      deadline: Date.now() + 10_000,
    })
    cs2.setIntercept(null)
    t.ok(fakeAccepts >= 2 && fakeFails >= 2, 'S-2: sticky leader n0 repeatedly accepted & returned REPAIR_FAILED')
    t.ok(escalations >= 1, 'S-2: RepairTarget escalated on repeated REPAIR_FAILED despite attempt rotation!')
    await n3s2.open()
    t.ok(n3s2.view >= 1n, 'S-2: cluster rotated past sticky REPAIR_FAILED leader n0 (did not deadlock until repairTimeout!)')
    const rows = cs2.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 's2-ok' }], 'S-2: repaired cleanly on view >= 1!')
  } finally {
    await cs2.closeAll()
  }

  // --- Round-7: F-01 (drop unverified repair_discover future view) & F-06 (pending:true resets hadStatusError + per-target escalation backoff) ---
  const cr7 = makeByzantineRepairCluster(4, { viewTimeout: 250, rpcTimeout: 30 })
  try {
    await cr7.openAll()
    await cr7.nodes.get('n0').awaitLeader(true)
    await cr7.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'r7-ok' })))
    t.equal(await waitUntil(() => [...cr7.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'R7: all 4 synced seq 1')

    const oldN3 = cr7.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cr7.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    let droppedFirstDiscover = new Set()
    let droppedFirstStatus = false
    let spoofPendingUntil = 0
    let f01FakeDiscoverSent = 0
    let statusErrorsAfterPending = 0
    let pendingRepliesSent = 0

    cr7.setIntercept((from, to, msg) => {
      if (from === 'n3' && msg.type === 'repair_request' && msg.statusError === true && pendingRepliesSent >= 1) {
        statusErrorsAfterPending++
      }
      // F-01: On round 1 of repair_discover, drop honest n0/n1 so ONLY Byzantine n2's unverified view=999_996n arrives!
      if (from === 'n3' && (to === 'n0' || to === 'n1') && msg.type === 'repair_discover' && !droppedFirstDiscover.has(to)) {
        droppedFirstDiscover.add(to)
        return false
      }
      if (from === 'n3' && to === 'n2' && msg.type === 'repair_discover') {
        f01FakeDiscoverSent++
        const fake = {
          type: 'repair_ack', from: 'n2', cid: msg.cid,
          view: 999_996n, leader: 'n2', commitQc: null, timeoutQc: null,
        }
        setImmediate(() => cr7.nodes.get('n3')?.onReceive(C.encodeSignedFrame(fake, cr7.keys.get('n2').secretKey, cr7.cid)))
        return false
      }
      // F-06a: Drop the VERY FIRST repair_status request to n0 (causing 1 bulkTimeout=600ms RPC_TIMEOUT),
      //        then reply clean pending:true until 1_500ms (> 600ms + 3*viewTimeout=750ms) so we prove
      //        pending:true resets hadStatusError and stops sending statusError:true escalations!
      if (from === 'n3' && to === 'n0' && msg.type === 'repair_status') {
        if (!droppedFirstStatus) {
          droppedFirstStatus = true
          spoofPendingUntil = Date.now() + 1_500
          return false
        }
        if (Date.now() < spoofPendingUntil) {
          pendingRepliesSent++
          const pend = { type: 'repair_ack', from: 'n0', cid: msg.cid, pending: true }
          setImmediate(() => cr7.nodes.get('n3')?.onReceive(C.encodeSignedFrame(pend, cr7.keys.get('n0').secretKey, cr7.cid)))
          return false
        }
      }
      return true
    })

    const n3r7 = cr7.createNode('n3', false)
    await n3r7.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 30,
      deadline: Date.now() + 10_000,
    })
    cr7.setIntercept(null)
    t.ok(f01FakeDiscoverSent >= 1 && droppedFirstDiscover.size === 2, 'F-01: round-1 discover saw ONLY faulty n2 unverified view=999_996n')
    t.equal(droppedFirstStatus, true, 'F-06a: injected 1 transient repair_status RPC_TIMEOUT')
    t.ok(pendingRepliesSent >= 2, `F-06a: served ${pendingRepliesSent} clean pending:true replies past 3*viewTimeout`)
    t.equal(statusErrorsAfterPending, 0, 'F-06a: clean pending:true cleared hadStatusError (0 statusError:true escalations after pending:true!)')
    await n3r7.open()
    t.ok(n3r7.view <= 2n, `F-01 + F-06a: repaired cleanly in low view=${n3r7.view} (ignored fake view=999_996n!)`)
    const rowsR7 = cr7.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rowsR7, [{ k: 1, v: 'r7-ok' }], 'F-01 + F-06a: restored authentic DB2 state')

    // F-06b: Per-target exponential backoff on RepairEngine prevents 1 faulty target from thrashing honest leaders!
    await waitUntil(() => [...cr7.nodes.values()].every((n) => n.engine.localRepair === null) &&
      [...cr7.nodes.values()].some((n) => n.state === 'replica' && n.id !== 'n3'))
    const rep = [...cr7.nodes.values()].find((n) => n.state === 'replica' && n.id !== 'n3').engine
    rep._repairEscalateBackoff.clear()
    const baseNow = rep.now
    rep.pendingRepairStalls.set('n3', { view: rep.view, since: baseNow - rep.opts.viewTimeout - 10 })
    t.equal(rep.hasStalledClientWork(), true, 'F-06b: first stalled escalation triggers hasStalledClientWork()')
    rep.store.inTransaction(() => rep.executor.run(baseNow, () => rep.onLeaderChanged()))
    t.equal(rep._repairEscalateBackoff.get('n3')?.count, 1, 'F-06b: onLeaderChanged recorded per-target escalation backoff (count=1)')
    rep.pendingRepairStalls.set('n3', { view: rep.view, since: baseNow - rep.opts.viewTimeout - 10 })
    t.equal(rep.hasStalledClientWork(), false, 'F-06b: subsequent escalation from backed-off target suppressed (0 thrashing!)')
    // Completed repair clears backoff immediately!
    rep._repairEscalateBackoff.delete('n3')
    t.equal(rep.hasStalledClientWork(), true, 'F-06b: clearing backoff restores immediate escalation responsiveness')
    rep.pendingRepairStalls.clear()

    // S-04 + S-11 + S-14.7: Reject duplicate active & retired RepairBegin, validate _onRepairRelease session,
    // and honor reportAckGrace >= max(2*viewTimeout, 8*retryMs)!
    const curView = rep.view
    const curLdr = util.leaderOf(rep.nodes, curView)
    const dupAtt = 'd'.repeat(32)
    const dupSig = C.signRepairRequest(curView, dupAtt, 4, cr7.keys.get('n3').secretKey, cr7.cid)
    const dupEntry = {
      type: 'repair_begin',
      session: { target: 'n3', leader: curLdr, attempt: dupAtt, view: curView },
      repairPages: 4,
      requestSig: dupSig,
    }
    const fakeMsg = { from: curLdr, entryView: curView }
    t.equal(rep.isValidControlEntry(fakeMsg, dupEntry, false), true, 'S-04: fresh RepairBegin accepted')
    rep.localRepair = {
      session: { ...dupEntry.session, seq: 1n, hash: Buffer.alloc(16, 1) },
      report: { ok: true },
      reportAcked: false,
      reportReadyAt: rep.now - rep.opts.viewTimeout - 10,
      statusStalled: false,
    }
    t.equal(rep.isValidControlEntry(fakeMsg, dupEntry, false), false, 'S-04: duplicate active RepairBegin rejected when !isLockedReproposal')
    t.equal(rep.isValidControlEntry(fakeMsg, dupEntry, true), true, 'S-04: locked reproposal of active RepairBegin still accepted for safety')
    t.equal(rep.hasStalledClientWork(), false, 'S-11: unacked report at 1*viewTimeout does NOT falsely stall before reportAckGrace!')
    rep.localRepair = null
    rep.retiredAttempts.add(utilr.attemptKey(dupEntry.session))
    t.equal(rep.isValidControlEntry(fakeMsg, dupEntry, false), false, 'S-04: already-retired RepairBegin rejected when !isLockedReproposal')

    const repWarns = []
    const origWarn = rep.warn.bind(rep)
    rep.warn = (err) => repWarns.push(err)
    rep._onRepairRelease({ from: curLdr, session: { leader: curLdr, target: 123 } })
    rep.warn = origWarn
    t.equal(repWarns.some((w) => w.code === Err.RPC_ILLEGAL), true, 'S-14.7: _onRepairRelease rejected malformed session with RPC_ILLEGAL')
  } finally {
    await cr7.closeAll()
  }

  // --- Round-8 S-01 (REPAIR_FAILED after replicas pinned localRepair + reportAcked breaks deadlock cleanly!)
  //     and S-03 (MonsterNode.close() awaits active _repairWork before resolving!) ---
  const cs01 = makeByzantineRepairCluster(4, { viewTimeout: 250, rpcTimeout: 80 })
  try {
    await cs01.openAll()
    await cs01.nodes.get('n0').awaitLeader(true)
    await cs01.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 's01-ok' })))
    t.equal(await waitUntil(() => [...cs01.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'S-01: all 4 synced seq 1')

    const oldN3 = cs01.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cs01.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // S-03: Start a repair on n3 and abort via await n3.close() -> _repairWork MUST settle before close() resolves!
    const n3CloseRace = cs01.createNode('n3', false)
    let repairSettled = false
    cs01.setIntercept((from, to, msg) => {
      if (from === 'n3' && msg.type === 'repair_discover') { return false } // keep repair() active until close()
      return true
    })
    const repP = n3CloseRace.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 80,
      deadline: Date.now() + 10_000,
    }).then(() => { repairSettled = true }, () => { repairSettled = true })
    await sleep(40)
    await cs01.closeNode('n3')
    t.equal(repairSettled, true, 'S-03: MonsterNode.close() awaited active _repairWork settlement before resolving!')
    await repP

    // S-01: Faulty sticky leader n0 lets attempt_1 commit RepairBegin AND acks survivor reports (so n1/n2 have
    // localRepair !== null && reportAcked === true!), then returns REPAIR_FAILED on repair_status WITHOUT releasing
    // replicas and returns REPAIR_BUSY on attempt_2!
    let pinnedAttempt = null
    let failedStatusSent = 0
    let busyOnRotated = 0
    cs01.setIntercept((from, to, msg) => {
      if (from === 'n3' && to === 'n0' && msg.type === 'repair_request' && msg.view === 0n) {
        if (pinnedAttempt === null) {
          pinnedAttempt = msg.attempt
          return true // let honest RepairBegin(attempt_1) commit on replicas!
        }
        if (msg.attempt !== pinnedAttempt) {
          busyOnRotated++
          const busy = {
            type: 'repair_err', from: 'n0', cid: msg.cid,
            error: { message: 'busy on attempt_1', code: Err.REPAIR_BUSY, sqlCode: null },
          }
          setImmediate(() => cs01.nodes.get('n3')?.onReceive(C.encodeSignedFrame(busy, cs01.keys.get('n0').secretKey, cs01.cid)))
          return false
        }
      }
      if (from === 'n3' && to === 'n0' && msg.type === 'repair_status' && msg.view === 0n) {
        const n1Pinned = cs01.nodes.get('n1').engine.localRepair?.reportAcked === true
        const n2Pinned = cs01.nodes.get('n2').engine.localRepair?.reportAcked === true
        if (n1Pinned && n2Pinned) {
          failedStatusSent++
          const failReply = {
            type: 'repair_err', from: 'n0', cid: msg.cid,
            error: { message: 'stuck repair failed', code: Err.REPAIR_FAILED, sqlCode: null },
          }
          setImmediate(() => cs01.nodes.get('n3')?.onReceive(C.encodeSignedFrame(failReply, cs01.keys.get('n0').secretKey, cs01.cid)))
          return false
        }
        // Hold back manifest until BOTH n1 and n2 have pinned localRepair + reportAcked === true!
        const pend = { type: 'repair_ack', from: 'n0', cid: msg.cid, pending: true }
        setImmediate(() => cs01.nodes.get('n3')?.onReceive(C.encodeSignedFrame(pend, cs01.keys.get('n0').secretKey, cs01.cid)))
        return false
      }
      return true
    })

    const n3s01 = cs01.createNode('n3', false)
    await n3s01.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 80,
      deadline: Date.now() + 10_000,
    })
    cs01.setIntercept(null)
    t.ok(failedStatusSent >= 1, 'S-01: faulty sticky leader n0 returned REPAIR_FAILED AFTER replicas pinned localRepair + reportAcked!')
    await n3s01.open()
    t.ok(n3s01.view >= 1n, `S-01: cluster rotated past pinned-session sticky leader n0 (view=${n3s01.view}, busyOnRotated=${busyOnRotated}) instead of 1hr deadlock!`)
    const rowsS01 = cs01.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rowsS01, [{ k: 1, v: 's01-ok' }], 'S-01: completed repair cleanly after rotating off faulty sticky leader!')
  } finally {
    await cs01.closeAll()
  }
})

test('repair-byzantine: B3 (mid-install VIEW_DIFF retry + transient bulk timeout retry), B4 (short/retired attempt), and B6 (multi-target pendingRepairStalls)', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }

  // --- 1. B4: Short attempt ("x") AND replayed retired attempt MUST NOT stall or depose honest leader! ---
  const cb4 = makeByzantineRepairCluster(4, { viewTimeout: 300, rpcTimeout: 100 })
  try {
    await cb4.openAll()
    const n0 = cb4.nodes.get('n0')
    await n0.awaitLeader(true)
    await n0.append(Buffer.from(JSON.stringify({ k: 1, v: 'b4-ok' })))
    t.equal(await waitUntil(() => [...cb4.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'B4: synced seq 1')

    const replicaWarns = []
    for (const id of ['n1', 'n2', 'n3']) {
      cb4.nodes.get(id).on('warn', (e) => { if (e.code === Err.RPC_ILLEGAL) { replicaWarns.push([id, e.message]) } })
    }
    const errReplies = []
    cb4.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n3' && msg.type === 'repair_err') { errReplies.push(msg) }
      return true
    })

    // Part A: Short attempt="x" signed by n3 -> leader MUST reject immediately without admitting!
    const shortSig = C.signRepairRequest(0n, 'x', 4, cb4.keys.get('n3').secretKey, cb4.cid)
    n0.onReceive(C.encodeSignedFrame({
      type: 'repair_request', from: 'n3', cid: 11n, view: 0n, attempt: 'x', repairPages: 4, sig: shortSig,
    }, cb4.keys.get('n3').secretKey, cb4.cid))

    // Part B: Valid 32-char attempt that is already in leader's retiredAttempts -> leader MUST reject with REPAIR_FAILED!
    const retiredAtt = 'r'.repeat(36)
    const utilr = await import('../src2/repair/utilr.js')
    n0.engine.retiredAttempts.add(utilr.attemptKey({ target: 'n3', attempt: retiredAtt, leader: 'n0', view: 0n }))
    const retSig = C.signRepairRequest(0n, retiredAtt, 4, cb4.keys.get('n3').secretKey, cb4.cid)
    n0.onReceive(C.encodeSignedFrame({
      type: 'repair_request', from: 'n3', cid: 12n, view: 0n, attempt: retiredAtt, repairPages: 4, sig: retSig,
    }, cb4.keys.get('n3').secretKey, cb4.cid))

    await sleep(400)
    t.equal(n0.view, 0n, 'B4: honest leader stayed in view 0 (NOT deposed by short or retired attempt!)')
    t.equal(n0.engine.donor, null, 'B4: leader did not admit short or retired attempt into donor')
    t.equal(replicaWarns.length, 0, 'B4: zero replica RPC_ILLEGAL warnings from invalid RepairBegin')
    t.equal(errReplies.some((m) => m.cid === 11n && m.error?.code === Err.SIG_INVALID), true, 'B4: short attempt rejected at signature verification')
    t.equal(errReplies.some((m) => m.cid === 12n && m.error?.code === Err.REPAIR_FAILED), true, 'B4: retired attempt rejected cleanly with REPAIR_FAILED')

    // --- 2. B6: Multi-target pendingRepairStalls while localRepair active MUST NOT depose leader on release! ---
    const n1 = cb4.nodes.get('n1')
    const fakeActiveSession = { target: 'n2', attempt: 'a'.repeat(36), leader: 'n0', view: 0n, seq: 1n, hash: Buffer.alloc(16, 1) }
    n1.engine.localRepair = {
      session: fakeActiveSession,
      pages: 4,
      receipt: null,
      scrubMeta: null,
      boundarySyncQc: null,
      blocked: false,
      report: null,
      reportReadyAt: null,
      reportCids: new Set(),
      reportAcked: false,
      reportAckedAt: null,
      statusStalled: false,
      timer: null,
    }
    const attB = 'b'.repeat(36)
    const sigB = C.signRepairRequest(0n, attB, 4, cb4.keys.get('n3').secretKey, cb4.cid)
    n1.onReceive(C.encodeSignedFrame({
      type: 'repair_request', from: 'n3', cid: 99n, view: 0n, attempt: attB, repairPages: 4, sig: sigB, escalate: true,
    }, cb4.keys.get('n3').secretKey, cb4.cid))
    await sleep(40)
    t.equal(n1.engine.pendingRepairStalls.has('n3'), false, 'B6: replica did NOT record stale pendingRepairStalls for target B while target A localRepair was active!')
    n1.engine._releaseLocal(fakeActiveSession)
    t.equal(n1.engine.pendingRepairStalls.size, 0, 'B6: pendingRepairStalls cleared on _releaseLocal')
  } finally {
    await cb4.closeAll()
  }

  // --- 3. B3: Mid-install VIEW_DIFF retries automatically (falling back to full DB2) + transient bulk drop retries! ---
  const cb3 = makeByzantineRepairCluster(4, { viewTimeout: 300, rpcTimeout: 60, repairPages: 1 })
  try {
    await cb3.openAll()
    const leader = cb3.nodes.get('n0')
    await leader.awaitLeader(true)
    for (let k = 1; k <= 8; k++) {
      await leader.append(Buffer.from(JSON.stringify({ k, v: `b3-row-${k}-${'Z'.repeat(600)}` })))
    }
    t.equal(await waitUntil(() => [...cb3.nodes.values()].every((n) => n.engine.appliedSeq === 8n)), true, 'B3: all 4 synced seq 8')

    // Keep DB2 on disk (partial repair) and flip 1 byte so DB2 install actually runs, then trigger:
    //   (a) mid-install VIEW_DIFF after the 1st DB2 group read (by voluntarily advancing n0 view 0 -> 1!)
    //   (b) 1 transient dropped repair_read_db1_log AND 1 dropped repair_read_db2 on EVERY donor in view 1 (bulk retry!)
    const oldN3 = cb3.nodes.get('n3')
    const n3Base = oldN3.databasePath
    cb3.applies.get('n3').db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    await cb3.closeNode('n3')
    const n3Db2 = databasePaths(n3Base).db2
    const raw = fs.readFileSync(n3Db2)
    const off = raw.indexOf(Buffer.from('b3-row-1-ZZZZ'))
    const fd = fs.openSync(n3Db2, 'r+')
    try { fs.writeSync(fd, Buffer.from([raw[off + 5] ^ 0xff]), 0, 1, off + 5); fs.fsyncSync(fd) } finally { fs.closeSync(fd) }

    let triggeredViewDiffMidInstall = false
    const droppedDb1Once = new Set()
    const droppedDb2Once = new Set()
    cb3.setIntercept((from, to, msg) => {
      // (a) Right as target fetches DB2 group in view 0, advance cluster view 0 -> 1 so VIEW_DIFF aborts mid-install!
      if (!triggeredViewDiffMidInstall && from === 'n3' && msg.type === 'repair_read_db2' && msg.session?.view === 0n) {
        triggeredViewDiffMidInstall = true
        setImmediate(() => {
          const n0 = cb3.nodes.get('n0')
          if (n0?.isOpen && n0.view === 0n) {
            n0.store.inTransaction(() => n0.executor.run(n0._nextTimems(), () => n0.engine._executeExileAdvance()))
          }
        })
        return true
      }
      // (b) On the retried view >= 1 install, drop the FIRST DB1 read and FIRST DB2 read across ALL donors once!
      if (from === 'n3' && msg.session?.view >= 1n) {
        if (msg.type === 'repair_read_db1_log' && !droppedDb1Once.has(to)) {
          droppedDb1Once.add(to)
          return false
        }
        if (msg.type === 'repair_read_db2' && !droppedDb2Once.has(to)) {
          droppedDb2Once.add(to)
          return false
        }
      }
      return true
    })

    const repairedN3 = cb3.createNode('n3', false)
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('bitflip', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 1,
      repairTimeout: 12_000,
      rpcTimeout: 60,
      deadline: Date.now() + 12_000,
    })
    cb3.setIntercept(null)

    t.equal(triggeredViewDiffMidInstall, true, 'B3c: triggered mid-install VIEW_DIFF after DB2 partial write began')
    t.ok(droppedDb1Once.size >= 2, `B3b: dropped initial DB1 log read across ${droppedDb1Once.size} donors (retried cleanly!)`)
    t.ok(droppedDb2Once.size >= 2, `B3b: dropped initial DB2 group read across ${droppedDb2Once.size} donors (retried cleanly!)`)

    await repairedN3.open()
    const rows = cb3.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.equal(rows.length, 8, 'B3: mid-install VIEW_DIFF retry (fullDb2 fallback) + transient bulk retries recovered all 8 rows cleanly!')
    t.equal(rows[0].v.startsWith('b3-row-1-ZZZZ'), true, 'B3: corrupted row 1 restored identically!')
  } finally {
    await cb3.closeAll()
  }

  // --- 4. I-02: Byzantine sticky leader retires RepairBegin on replicas while answering pending:true
  //        (including repeat whack-a-mole retirements) AND 1 Byzantine replica's fake retired:true is ignored! ---
  const ci02 = makeByzantineRepairCluster(4, { viewTimeout: 250, rpcTimeout: 60 })
  try {
    await ci02.openAll()
    await ci02.nodes.get('n0').awaitLeader(true)
    await ci02.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'i02-ok' })))
    t.equal(await waitUntil(() => [...ci02.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'I-02: all 4 synced seq 1')

    const oldN3 = ci02.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await ci02.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    const retiredSessions = new Set()
    let pendingBlackholeReplies = 0
    let retiredAcksSeen = 0
    let injectedSingleSpoof = false

    ci02.setIntercept((from, to, msg) => {
      // Faulty view-0 leader n0 immediately retires each committed attempt on replicas via stale:true
      // AND drops its own donor state (whack-a-mole!) so it re-admits & retires A1, A2, ...
      // while answering target n3's repair_status with pending:true forever!
      if (from !== 'n0' && to === 'n0' && msg.type === 'repair_report' && msg.session?.view === 0n) {
        const key = `${msg.session.attempt}`
        retiredSessions.add(key)
        const n0Eng = ci02.nodes.get('n0')?.engine
        if (n0Eng?.donor && n0Eng.donor.session.attempt === msg.session.attempt) {
          n0Eng.executor.cancel(n0Eng.donor.timer)
          n0Eng.donor = null
        }
        const staleAck = { type: 'repair_report_ack', from: 'n0', cid: msg.cid, session: msg.session, stale: true }
        setImmediate(() => ci02.nodes.get(from)?.onReceive(C.encodeSignedFrame(staleAck, ci02.keys.get('n0').secretKey, ci02.cid)))
        return false
      }
      if (from === 'n3' && to === 'n0' && msg.type === 'repair_status' && msg.view === 0n) {
        pendingBlackholeReplies++
        const pend = { type: 'repair_ack', from: 'n0', cid: msg.cid, pending: true }
        setImmediate(() => ci02.nodes.get('n3')?.onReceive(C.encodeSignedFrame(pend, ci02.keys.get('n0').secretKey, ci02.cid)))
        return false
      }
      if (to === 'n3' && msg.type === 'repair_ack' && msg.retired === true) {
        retiredAcksSeen++
      }
      // Once rotated to honest view >= 1, inject 1 fake retired:true from a single Byzantine peer n0 (< b+1 = 2)
      // to verify 1 faulty replica CANNOT abort an honest leader's repair!
      if (!injectedSingleSpoof && from === 'n3' && msg.type === 'repair_status' && msg.view >= 1n) {
        injectedSingleSpoof = true
        const spoof = { type: 'repair_ack', from: 'n0', cid: 999_999n, retired: true, view: msg.view, attempt: msg.attempt }
        setImmediate(() => ci02.nodes.get('n3')?.onReceive(C.encodeSignedFrame(spoof, ci02.keys.get('n0').secretKey, ci02.cid)))
      }
      return true
    })

    const n3i02 = ci02.createNode('n3', false)
    await n3i02.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 60,
      deadline: Date.now() + 10_000,
    })
    ci02.setIntercept(null)

    t.ok(retiredSessions.size >= 2, `I-02: faulty leader n0 retired ${retiredSessions.size} attempts on replicas in view 0`)
    t.ok(pendingBlackholeReplies >= 2, `I-02: faulty leader n0 served ${pendingBlackholeReplies} pending:true blackhole replies`)
    t.ok(retiredAcksSeen >= 2, `I-02: honest replicas replied with ${retiredAcksSeen} retired:true acks`)
    t.equal(injectedSingleSpoof, true, 'I-02: injected 1 Byzantine retired:true spoof in honest view >= 1 without aborting')
    await n3i02.open()
    t.ok(n3i02.view >= 1n, `I-02: cluster rotated past retiredAttempts+pending:true blackhole leader to view ${n3i02.view}!`)
    const rows = ci02.applies.get('n3').db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'i02-ok' }], 'I-02: repaired cleanly on view >= 1!')
  } finally {
    await ci02.closeAll()
  }
})
