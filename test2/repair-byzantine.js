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
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), path.join(dir, id), apply, {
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
    node.on('error', () => {})
    nodes.set(id, node)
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
    createNode,
    setIntercept(fn) { intercept = fn },
    async openAll() { await Promise.all([...nodes.values()].map((n) => n.open())) },
    async closeAll() {
      await Promise.allSettled([...nodes.values()].map((n) => n.close()))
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
    await oldN3.close()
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
    let poisonErr = null
    try {
      await probeN3.repair({
        id: 'n3',
        reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
        databasePath: n3Base,
        repairPages: 4,
        repairTimeout: 10_000,
        rpcTimeout: 250,
        deadline: Date.now() + 10_000,
      })
    } catch (err) {
      poisonErr = err
    } finally {
      await probeN3.close()
    }
    t.equal(poisonErr?.code, Err.QC_INVALID, 'target rejected Byzantine poisoned deduplicated RepairManifestQC with QC_INVALID')

    await waitUntil(() => leader.engine.donor === null)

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
    const rows = targetN3.applyRunner.db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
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
    await oldN4.close()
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
    let p2Err = null
    try {
      await probeN4.repair({
        id: 'n4',
        reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
        databasePath: n4Base,
        repairPages: 4,
        repairTimeout: 10_000,
        rpcTimeout: 250,
        deadline: Date.now() + 10_000,
      })
    } catch (err) { p2Err = err } finally { await probeN4.close() }
    t.equal(p2Err?.code, Err.QC_INVALID, 'P2/C4: N=5 Q=4 target rejected 2-signer (b=2) poisoned RepairManifestQC with QC_INVALID')
    await waitUntil(() => leader.engine.donor === null)

    // --- C8 & P2/C4 Attack 2: Spoofed unsigned repair_report_ack(stale: true) rejected, AND 2 Byzantine peers sending
    //     early done:true on repair_read_db1_log cannot truncate DB1 (requires b+1=3)! ---
    let injectedSpoofAck = false
    let earlyDoneCount = 0
    cluster.setIntercept((from, to, msg) => {
      // P-4: Once n1 sends a real repair_report, spoof a forged-signature repair_report_ack(stale: true) to n1!
      if (!injectedSpoofAck && from === 'n1' && msg.type === 'repair_report') {
        injectedSpoofAck = true
        setImmediate(() => {
          n1.onReceive(C.encodeSignedFrame({
            type: 'repair_report_ack',
            from: 'n0',
            cid: msg.cid,
            session: msg.session,
            stale: true,
          }, cluster.keys.get('n2').secretKey, cluster.cid))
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
    t.equal(n1Warns.some((w) => w.code === Err.SIG_INVALID), true, 'C8: survivor n1 rejected unsigned repair_report_ack with SIG_INVALID')
    t.ok(earlyDoneCount >= 1, 'P2/C4: Byzantine peers attempted early done:true DB1 truncation')

    await targetN4.open()
    t.equal(targetN4.store.log.begin, 0n, 'P2/C4: target resisted b=2 early done:true and recovered full DB1 from seq 0!')
    const rows = targetN4.applyRunner.db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'one' }, { k: 2, v: 'two' }, { k: 3, v: 'three' }], 'N=5 Q=4 target recovered authentic DB1 + DB2')
  } finally {
    await cluster.closeAll()
  }
})
