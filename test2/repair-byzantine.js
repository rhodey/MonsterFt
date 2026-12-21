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

function makeByzantineRepairCluster(n) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-rbyz-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 121))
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
      viewChangeTimeout: 200,
      heartbeatInterval: 60,
      retryMs: 30,
      rpcTimeout: 250,
      appendTimeout: 4_000,
      tickInterval: 10,
      scrubPages: 0,
      repairPages: 4,
      repairTimeout: 10_000,
    })
    node.on('error', () => {})
    nodes.set(id, node)
    return node
  }

  for (let i = 0; i < n; i++) { createNode(`n${i}`, true) }

  return {
    dir,
    peers,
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

test('repair-byzantine: target rejects poisoned DB1 manifest with < f+1 sigs, and fails over past corrupted donor on DB1 & DB2 reads', async (t) => {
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

    // --- Attack 1: Byzantine leader tries to poison db1Digest in repair_status (only f=1 forged sig!) ---
    cluster.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n3' && msg.type === 'repair_ack' && msg.pending === false && msg.manifestQc) {
        const fakeDigest = util.hash(Buffer.from('POISONED-DB1'))
        const first = msg.manifestQc.reports[0]
        const forgedSig = C.signRepairReport(
          msg.session, first.receipt, first.db1Info, fakeDigest, first.db2Info, first.db2GroupHashes,
          cluster.keys.get('n0').secretKey,
        )
        return {
          ...msg,
          manifestQc: {
            reports: [{
              ...first,
              from: 'n0',
              db1Digest: fakeDigest,
              sig: forgedSig,
            }],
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
    t.equal(poisonErr?.code, Err.QC_INVALID, 'target rejected Byzantine poisoned RepairManifestQC with QC_INVALID!')

    // Wait for leader to clear cancelled session.
    await waitUntil(() => leader.engine.donor === null)

    // --- Attack 2: Byzantine donor n0 corrupts bytes on direct repair_read_db1 AND repair_read_db2! ---
    // Target MUST reject n0's bad bytes and seamlessly fail over to agreeing honest donors (n1 / n2)!
    let corruptedDb1FromN0 = false
    let corruptedDb2FromN0 = false
    let honestDb1Fallback = false
    let honestDb2Fallback = false
    cluster.setIntercept((from, to, msg) => {
      if (to === 'n3' && msg.type === 'repair_ack' && Array.isArray(msg.pages)) {
        if (from === 'n0') {
          const poisonedPages = msg.pages.map((p, idx) => {
            if (idx !== 0) { return p }
            const buf = Buffer.from(p.canonical)
            buf[buf.length - 1] ^= 0xff
            return { ...p, canonical: buf }
          })
          if (!corruptedDb1FromN0) { corruptedDb1FromN0 = true }
          else { corruptedDb2FromN0 = true }
          return { ...msg, pages: poisonedPages }
        } else {
          if (!honestDb1Fallback) { honestDb1Fallback = true }
          else { honestDb2Fallback = true }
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

    t.equal(corruptedDb1FromN0, true, 'Byzantine donor n0 served poisoned pages')
    t.equal(honestDb1Fallback, true, 'target failed over to honest agreeing donor')
    t.equal(warns.some((w) => w.code === Err.QC_INVALID), true, 'target warned QC_INVALID on Byzantine donor bytes')

    cluster.setIntercept(null)
    await targetN3.open()
    const rows = targetN3.applyRunner.db.prepare('SELECT k, v FROM t ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'alpha' }, { k: 2, v: 'beta' }], 'repaired target recovered 100% authentic DB2 despite Byzantine donor!')
  } finally {
    await cluster.closeAll()
  }
})
