import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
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

function makeRepairCluster(n, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-rep-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 101))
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
      db.exec('CREATE TABLE items (k INTEGER PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO items (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}:${op.v}`
  }

  const createNode = (id, nodeOpts = {}) => {
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), path.join(dir, id), apply, {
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
      ...opts,
      ...nodeOpts,
    })
    node.on('error', () => {})
    nodes.set(id, node)
    return node
  }

  for (let i = 0; i < n; i++) {
    createNode(`n${i}`, { firstEver: true })
  }

  return {
    dir,
    peers,
    keys,
    nodes,
    dropped,
    createNode,
    async openAll() { await Promise.all([...nodes.values()].map((n) => n.open())) },
    async closeAll() {
      await Promise.allSettled([...nodes.values()].map((n) => n.close()))
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('repair-engine: blank-disk recovery via quorum-verified RepairManifestQC + direct donor fetching', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const cluster = makeRepairCluster(4)
  try {
    await cluster.openAll()
    const leader = cluster.nodes.get('n0')
    await leader.awaitLeader(true)

    for (let i = 1; i <= 5; i++) {
      await leader.append(Buffer.from(JSON.stringify({ k: i, v: `val-${i}` })))
    }
    t.equal(await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 5n)), true, 'all 4 synced to seq 5')

    // Stop n3 and completely wipe its DB1 & DB2 files (simulating blank NVMe swap)!
    const oldN3 = cluster.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await oldN3.close()
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    // Opening with firstEver=false MUST fail closed with REPAIR_OUTSIDE!
    const failedN3 = cluster.createNode('n3', { firstEver: false })
    let openErr = null
    try { await failedN3.open() } catch (err) { openErr = err }
    t.equal(openErr?.code, Err.REPAIR_OUTSIDE, 'blank disk fails closed with REPAIR_OUTSIDE')
    t.equal(failedN3.repairNeeded, true, 'blank-disk node marks repairNeeded')

    const repairCtx = await failedN3.prepareAutoRepair()
    t.ok(repairCtx !== null, 'prepareAutoRepair returned context')
    await failedN3.close()

    // Fresh MonsterNode runs online repair directly against agreeing donors!
    const repairedN3 = cluster.createNode('n3', { firstEver: false })
    await repairedN3.repair(repairCtx)
    t.pass('quorum-verified online repair succeeded on blank disk')

    // Commit another write while n3 is opening to verify seamless catch-up + rejoin!
    await repairedN3.open()
    await leader.append(Buffer.from(JSON.stringify({ k: 6, v: 'post-repair' })))

    const synced = await waitUntil(() => repairedN3.engine.appliedSeq === leader.engine.appliedSeq)
    t.equal(synced, true, 'repaired n3 rejoined and caught up to post-repair writes')

    // Verify all 6 rows match on repaired n3!
    const rowsN0 = leader.applyRunner.db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    const rowsN3 = repairedN3.applyRunner.db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rowsN3, rowsN0, 'repaired n3 DB2 matches leader bit-for-bit across all 6 rows')

    // Verify leader released repair session cleanly after repair_installed!
    const released = await waitUntil(() => leader.engine.donor === null && leader.engine.localRepair === null)
    t.equal(released, true, 'leader released donor session & snapshots after repair_installed')
  } finally {
    await cluster.closeAll()
  }
})
