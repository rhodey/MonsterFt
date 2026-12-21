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
  let onMessage = null

  const send = (from) => (to, frame) => {
    if (dropped.has(from) || dropped.has(to)) { return }
    const target = nodes.get(to)
    if (!target) { return }
    if (onMessage) { onMessage(from, to, wire.decodeFrame(frame)) }
    setImmediate(() => target.onReceive(frame))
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
    setOnMessage(fn) { onMessage = fn },
    createNode,
    async openAll() { await Promise.all([...nodes.values()].map((n) => n.open())) },
    async closeAll() {
      await Promise.allSettled([...nodes.values()].map((n) => n.close()))
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('repair-engine: blank-disk recovery succeeds via logical DB1 reconstruction even when ALL survivors have different physical DB1 page layouts', async (t) => {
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

    // Simulate physical DB1 divergence across ALL 3 survivors (as happens after aborted
    // view-change proposals leaving different freelist / overflow page layouts)!
    // Every survivor keeps identical logical rows 0..5, but distinct DB1 page_count & freelist_count!
    const divergePhysicalDb1 = (node, extraBlobBytes) => {
      const db = node.store.db
      const big = Buffer.alloc(extraBlobBytes, 0xaa)
      const fakeHash = C.entryHash(999n, 0n, util.ZERO_HASH, util.ZERO_HASH, big)
      db.exec('BEGIN IMMEDIATE')
      db.prepare('INSERT INTO bft_log (seq, entry_view, prev_hash, prev_digest, entry, entry_hash) VALUES (?, ?, ?, ?, ?, ?)')
        .run(999n, 0n, util.ZERO_HASH, util.ZERO_HASH, big, fakeHash)
      db.exec('COMMIT')
      db.exec('BEGIN IMMEDIATE')
      db.prepare('DELETE FROM bft_log WHERE seq = 999').run()
      db.exec('COMMIT')
      node.store.log.readHead()
    }
    divergePhysicalDb1(cluster.nodes.get('n1'), 16_384)
    divergePhysicalDb1(cluster.nodes.get('n2'), 49_152)

    const pc0 = Number(cluster.nodes.get('n0').store.db.prepare('PRAGMA page_count').get().page_count)
    const pc1 = Number(cluster.nodes.get('n1').store.db.prepare('PRAGMA page_count').get().page_count)
    const pc2 = Number(cluster.nodes.get('n2').store.db.prepare('PRAGMA page_count').get().page_count)
    t.ok(pc0 < pc1 && pc1 < pc2, `survivors have 3 completely distinct physical DB1 pageCounts (${pc0}, ${pc1}, ${pc2})`)

    // Stop n3 and completely wipe its DB1 & DB2 files (blank NVMe swap)!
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

    // Capture the deduplicated RepairManifestQC from repair_status to verify compact wire format!
    let seenManifest = null
    cluster.setOnMessage((_from, to, msg) => {
      if (to === 'n3' && msg.type === 'repair_ack' && msg.pending === false && msg.manifestQc) {
        seenManifest = msg.manifestQc
      }
    })

    const repairedN3 = cluster.createNode('n3', { firstEver: false })
    await repairedN3.repair(repairCtx)
    t.pass('logical DB1 + physical DB2 online repair succeeded despite zero physical DB1 agreement!')

    // Verify deduplicated RepairManifestQC format: single sharedHashes buffer + compact empty-diff signers!
    t.ok(seenManifest !== null, 'captured deduplicated RepairManifestQC')
    t.ok(seenManifest.sharedHashes instanceof Uint8Array, 'manifestQc carries ONE sharedHashes buffer')
    t.ok(seenManifest.signers.length >= 2, 'manifestQc carries >= f+1 compact signers')
    t.equal(seenManifest.signers.every((s) => Array.isArray(s.diffs) && s.diffs.length === 0), true, 'agreeing signers carry empty diffs[]')

    // Reopen repaired n3 and commit another write to verify seamless catch-up + rejoin!
    await repairedN3.open()
    await leader.append(Buffer.from(JSON.stringify({ k: 6, v: 'post-repair' })))

    const synced = await waitUntil(() => repairedN3.engine.appliedSeq === leader.engine.appliedSeq)
    t.equal(synced, true, 'repaired n3 rejoined and caught up to post-repair writes')

    const rowsN0 = leader.applyRunner.db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    const rowsN3 = repairedN3.applyRunner.db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rowsN3, rowsN0, 'repaired n3 DB2 matches leader bit-for-bit across all 6 rows')

    // Verify repaired n3's rebuilt DB1 is pristine (not bloated like n2)!
    const pc3 = Number(repairedN3.store.db.prepare('PRAGMA page_count').get().page_count)
    t.ok(pc3 <= pc0 + 2, `rebuilt DB1 is compact/unfragmented (${pc3} pages vs bloated n2=${pc2})`)

    const released = await waitUntil(() => leader.engine.donor === null && leader.engine.localRepair === null)
    t.equal(released, true, 'leader released donor session & snapshots after repair_installed')
  } finally {
    await cluster.closeAll()
  }
})

test('repair-engine: partial DB2 repair fetches only differing groups and survives rolling-restart scrubPageCount drift (C9, F1)', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const cluster = makeRepairCluster(4, { repairPages: 2 })
  try {
    await cluster.openAll()
    const leader = cluster.nodes.get('n0')
    await leader.awaitLeader(true)

    // Write enough data across 12 rows to span multiple 2-page DB2 repair groups.
    for (let i = 1; i <= 12; i++) {
      const fill = String.fromCharCode(65 + (i % 26)).repeat(3000)
      await leader.append(Buffer.from(JSON.stringify({ k: i, v: `row-${i}-${fill}` })))
    }
    t.equal(await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 12n)), true, 'all 4 synced to seq 12')

    // C9: Simulate rolling-restart scrubPageCount drift across ALL 3 survivors!
    cluster.nodes.get('n0').engine.scrubPageCount = 3
    cluster.nodes.get('n1').engine.scrubPageCount = 77
    cluster.nodes.get('n2').engine.scrubPageCount = 199

    // Stop n3 cleanly, keep DB1 & DB2 on disk, and flip 1 single byte in one payload of n3's DB2!
    const oldN3 = cluster.nodes.get('n3')
    const n3Base = oldN3.databasePath
    oldN3.applyRunner.db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    await oldN3.close()

    const n3Db2 = databasePaths(n3Base).db2
    const raw = fs.readFileSync(n3Db2)
    const totalGroups = Math.ceil((raw.length / 4096) / 2)
    t.ok(totalGroups >= 4, `DB2 spans ${totalGroups} groups (>= 4) for partial repair test`)

    const needle = Buffer.from('row-1-BBBB')
    const offset = raw.indexOf(needle)
    t.ok(offset !== -1, 'located target payload byte in n3 DB2')
    const fd = fs.openSync(n3Db2, 'r+')
    try {
      fs.writeSync(fd, Buffer.from([raw[offset + 7] ^ 0xff]), 0, 1, offset + 7)
      fs.fsyncSync(fd)
    } finally {
      fs.closeSync(fd)
    }

    // Count repair_read_db2 requests issued by target n3 during partial repair.
    const fetchedGroups = []
    cluster.setOnMessage((from, _to, msg) => {
      if (from === 'n3' && msg.type === 'repair_read_db2') {
        fetchedGroups.push(msg.group)
      }
    })

    const repairedN3 = cluster.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('single-page corruption', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 2,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })

    t.ok(fetchedGroups.length >= 1 && fetchedGroups.length < totalGroups, `F1: partial DB2 repair fetched only ${fetchedGroups.length} of ${totalGroups} groups`)
    await repairedN3.open()
    const rowsN0 = leader.applyRunner.db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    const rowsN3 = repairedN3.applyRunner.db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rowsN3, rowsN0, 'C9+F1: partially repaired n3 DB2 matches leader bit-for-bit')
  } finally {
    await cluster.closeAll()
  }
})

test('repair-engine: self-verifiable repair_nominee fences dissenting survivor while honest survivor ignores spoofed nominee (C3/C17)', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const cluster = makeRepairCluster(4, { repairPages: 4 })
  try {
    await cluster.openAll()
    const leader = cluster.nodes.get('n0')
    await leader.awaitLeader(true)

    for (let i = 1; i <= 4; i++) {
      await leader.append(Buffer.from(JSON.stringify({ k: i, v: `data-${i}-${'X'.repeat(500)}` })))
    }
    t.equal(await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.appliedSeq === 4n)), true, 'all 4 synced to seq 4')

    // Silently corrupt a cold DB2 byte on survivor n2 (so n2 will dissent from honest {n0, n1} during n3's repair!).
    const n2 = cluster.nodes.get('n2')
    n2.applyRunner.db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    const n2Db2 = databasePaths(n2.databasePath).db2
    const raw2 = fs.readFileSync(n2Db2)
    const off2 = raw2.indexOf(Buffer.from('data-1-XXXX'))
    t.ok(off2 !== -1, 'found cold payload on survivor n2 DB2')
    const fd2 = fs.openSync(n2Db2, 'r+')
    try {
      fs.writeSync(fd2, Buffer.from([raw2[off2 + 8] ^ 0xff]), 0, 1, off2 + 8)
      fs.fsyncSync(fd2)
    } finally {
      fs.closeSync(fd2)
    }
    // Flush SQLite's page cache on n2 so its pinned RepairDb2 snapshot reads the corrupted byte from disk.
    n2.applyRunner.db.exec('PRAGMA shrink_memory')

    // Capture the repair_nominee sent to n2 so we can also replay it at honest n1!
    let capturedNominee = null
    cluster.setOnMessage((_from, to, msg) => {
      if (to === 'n2' && msg.type === 'repair_nominee') {
        capturedNominee = msg
      }
    })

    const n2ErrPromise = new Promise((resolve) => n2.once('error', resolve))

    // Wipe n3 and repair n3 from the cluster!
    const oldN3 = cluster.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await oldN3.close()
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    const repairedN3 = cluster.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })

    const n2Err = await Promise.race([n2ErrPromise, sleep(2_000).then(() => null)])
    t.ok(capturedNominee !== null, 'C3/C17: leader sent self-verifiable repair_nominee to dissenting survivor n2')
    t.equal(n2Err?.code, Err.REPAIR_OUTSIDE, 'C3/C17: dissenting survivor n2 verified repair_nominee and self-fenced with REPAIR_OUTSIDE')
    t.equal(n2.repairNeeded, true, 'dissenting survivor n2 marked repairNeeded')

    // Now spoof/replay that exact valid repair_nominee to honest matching survivor n1 -> MUST be ignored!
    const n1 = cluster.nodes.get('n1')
    n1.onReceive(wire.encodeFrame(capturedNominee))
    await sleep(60)
    t.equal(n1.isOpen, true, 'C3: honest matching survivor n1 ignored spoofed repair_nominee and stayed open!')
    t.equal(n1.repairNeeded, false, 'honest n1 was NOT falsely fenced')
  } finally {
    await cluster.closeAll()
  }
})
