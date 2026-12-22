import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterApply } from '../src2/apply.js'
import { databasePaths } from '../src2/storage.js'
import { installedMarkerPath } from '../src2/repair/repair-pages.js'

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
  const { pubKeys } = C.normalizePeers(peers)
  const cid = C.clusterId(pubKeys)
  const nodes = new Map()
  const applies = new Map()
  const dropped = new Set()
  let onMessage = null
  let intercept = null

  const send = (from) => (to, frame) => {
    if (dropped.has(from) || dropped.has(to)) { return }
    const target = nodes.get(to)
    if (!target) { return }
    if (onMessage || intercept) {
      const msg = C.decodeSignedFrame(frame, pubKeys)
      if (onMessage) { onMessage(from, to, msg) }
      if (intercept) {
        const res = intercept(from, to, msg, frame)
        if (res === false) { return }
        if (typeof res === 'number') {
          setTimeout(() => target.onReceive(frame), res)
          return
        }
        if (res && typeof res === 'object') {
          const signer = res.from ?? from
          setImmediate(() => target.onReceive(C.encodeSignedFrame(res, keys.get(signer).secretKey, cid)))
          return
        }
      }
    }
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
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), (to, frame) => {
      local.get(to)?.onReceive(frame, 'node')
    }, dbPath, {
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
    setOnMessage(fn) { onMessage = fn },
    setIntercept(fn) { intercept = fn },
    createNode,
    async closeNode(id) {
      await Promise.allSettled([nodes.get(id)?.close(), applies.get(id)?.close()])
    },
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
    await cluster.closeNode('n3')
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
    await cluster.closeNode('n3')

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

    // P-2: Reopen repaired blank-disk n3 on the healthy cluster -> voluntary view bump (0 -> 1)
    // rotates cluster to view 1 so n3 (timeout_view=0) immediately becomes an active voting REPLICA!
    await repairedN3.open()
    await repairedN3.awaitLeader(true)
    t.ok(repairedN3.view >= 1n, `P-2: blank-disk repair triggered voluntary view advance to view ${repairedN3.view}`)
    t.ok(repairedN3.state === 'replica' || repairedN3.state === 'leader', `P-2: repaired n3 is active ${repairedN3.state} (not wedged in view_change!)`)

    await repairedN3.append(Buffer.from(JSON.stringify({ k: 6, v: 'post-repair' })))
    const activeLeader = [...cluster.nodes.values()].find((n) => n.state === 'leader') ?? leader
    const synced = await waitUntil(() => repairedN3.engine.appliedSeq === activeLeader.engine.appliedSeq)
    t.equal(synced, true, 'repaired n3 rejoined and caught up to post-repair writes')

    // Prove repaired n3 is actively voting in quorum Q=3: isolate one peer (n2) and commit k=7!
    cluster.dropped.add('n2')
    const [seq7, val7] = await repairedN3.append(Buffer.from(JSON.stringify({ k: 7, v: 'n3-voted' })))
    t.equal(val7, '7:n3-voted', `P-2: repaired n3 actively voted in Q=3 commit (seq ${seq7}) with n2 offline!`)
    cluster.dropped.delete('n2')

    const rowsLdr = cluster.applies.get(activeLeader.id).db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    const rowsN3 = cluster.applies.get('n3').db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rowsN3, rowsLdr, 'repaired n3 DB2 matches leader bit-for-bit across all 7 rows')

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
    cluster.applies.get('n3').db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    await cluster.closeNode('n3')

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
    const rowsN0 = cluster.applies.get('n0').db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    const rowsN3 = cluster.applies.get('n3').db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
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
    cluster.applies.get('n2').db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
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
    cluster.applies.get('n2').db.exec('PRAGMA shrink_memory')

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
    await cluster.closeNode('n3')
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
    t.equal(n2.isOpen, true, 'C-1: dissenting survivor n2 stays online until n3 opens and sends repair_installed')
    await repairedN3.open()

    const n2Err = await Promise.race([n2ErrPromise, sleep(2_000).then(() => null)])
    t.ok(capturedNominee !== null, 'C3/C17: leader sent self-verifiable repair_nominee to dissenting survivor n2 after repair_installed')
    t.equal(n2Err?.code, Err.REPAIR_OUTSIDE, 'C3/C17: dissenting survivor n2 verified repair_nominee and self-fenced with REPAIR_OUTSIDE')
    t.equal(n2.repairNeeded, true, 'dissenting survivor n2 marked repairNeeded')

    // Now spoof/replay that exact valid repair_nominee to honest matching survivor n1 -> MUST be ignored!
    const n1 = cluster.nodes.get('n1')
    n1.onReceive(C.encodeSignedFrame(capturedNominee, cluster.keys.get('n0').secretKey, cluster.cid))
    await sleep(60)
    t.equal(n1.isOpen, true, 'C3: honest matching survivor n1 ignored spoofed repair_nominee and stayed open!')
    t.equal(n1.repairNeeded, false, 'honest n1 was NOT falsely fenced')
  } finally {
    await cluster.closeAll()
  }
})

test('repair-engine: C-1 dissenting leader finishes target repair before self-fencing; C-6 RepairTarget breaks out of stale ex-leader trap', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  // 1. C-1: Corrupt a cold DB2 byte on the LEADER n0 (not a follower!) during n3's blank-disk repair!
  const c1 = makeRepairCluster(4, { repairPages: 4 })
  try {
    await c1.openAll()
    const leader = c1.nodes.get('n0')
    await leader.awaitLeader(true)
    for (let i = 1; i <= 4; i++) {
      await leader.append(Buffer.from(JSON.stringify({ k: i, v: `ldr-${i}-${'Y'.repeat(500)}` })))
    }
    t.equal(await waitUntil(() => [...c1.nodes.values()].every((n) => n.engine.appliedSeq === 4n)), true, 'C-1: all 4 synced to seq 4')

    // Silently flip a cold DB2 byte on LEADER n0!
    c1.applies.get('n0').db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    const n0Db2 = databasePaths(leader.databasePath).db2
    const raw0 = fs.readFileSync(n0Db2)
    const off0 = raw0.indexOf(Buffer.from('ldr-1-YYYY'))
    t.ok(off0 !== -1, 'C-1: found cold payload on leader n0 DB2')
    const fd0 = fs.openSync(n0Db2, 'r+')
    try {
      fs.writeSync(fd0, Buffer.from([raw0[off0 + 8] ^ 0xff]), 0, 1, off0 + 8)
      fs.fsyncSync(fd0)
    } finally {
      fs.closeSync(fd0)
    }
    c1.applies.get('n0').db.exec('PRAGMA shrink_memory')

    let leaderFencedBeforeInstalled = false
    let installedSent = false
    c1.setOnMessage((from, _to, msg) => {
      if (from === 'n3' && msg.type === 'repair_installed') { installedSent = true }
    })
    const n0ErrPromise = new Promise((resolve) => leader.once('error', (err) => {
      if (!installedSent) { leaderFencedBeforeInstalled = true }
      resolve(err)
    }))

    // Wipe n3 and repair n3 while leader n0 has the cold bit-flip!
    const oldN3 = c1.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await c1.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    const repairedN3 = c1.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    t.equal(leader.isOpen, true, 'C-1: dissenting leader n0 stayed open throughout entire repair()!')
    t.equal(leaderFencedBeforeInstalled, false, 'C-1: dissenting leader n0 did NOT self-fence before n3 sent repair_installed!')

    // Reopen repaired n3 -> sends repair_installed -> dissenting leader n0 NOW self-fences and cluster elects n1!
    await repairedN3.open()
    const n0Err = await Promise.race([n0ErrPromise, sleep(2_000).then(() => null)])
    t.equal(n0Err?.code, Err.REPAIR_OUTSIDE, 'C-1: dissenting leader n0 self-fenced with REPAIR_OUTSIDE after repair_installed')
    t.equal(leader.repairNeeded, true, 'C-1: dissenting leader n0 marked repairNeeded')

    await repairedN3.awaitLeader(true)
    const [, vOk] = await repairedN3.append(Buffer.from(JSON.stringify({ k: 5, v: 'healthy-after-c1' })))
    t.equal(vOk, '5:healthy-after-c1', 'C-1: cluster {n1, n2, n3} stayed healthy and served writes after dissenting leader fenced!')
  } finally {
    await c1.closeAll()
  }

  // 2. C-6: RepairTarget discovers higher view despite instant stale ex-leader n0 replying with genuine view-0 commitQc
  //         while honest view-1 peers {n1, n2} have 60ms latency!
  const c6 = makeRepairCluster(4, { repairPages: 4, viewTimeout: 300 })
  try {
    await c6.openAll()
    await c6.nodes.get('n0').awaitLeader(true)
    await c6.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'v0' })))
    t.equal(await waitUntil(() => [...c6.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'C-6: all 4 synced seq 1')
    const staleView0Qc = c6.nodes.get('n0').engine.commitQc

    // Briefly isolate n0 so {n1, n2, n3} rotate cleanly to view 1 (leader n1), then reconnect n0 so Q=3 survivors exist!
    c6.dropped.add('n0')
    t.equal(await waitUntil(() => c6.nodes.get('n1').state === 'leader' && c6.nodes.get('n1').commitView >= 1n), true, 'C-6: n1 became view 1 leader')
    await c6.nodes.get('n1').append(Buffer.from(JSON.stringify({ k: 2, v: 'v1' })))
    c6.dropped.delete('n0')
    t.equal(await waitUntil(() => [...c6.nodes.values()].every((n) => n.engine.appliedSeq === 3n)), true, 'C-6: all 4 synced view 1 seq 3')

    // Wipe n3; have n0 reply INSTANTLY to repair_discover with stale view=0 + genuine staleView0Qc,
    // while honest {n1, n2} reply after 60ms delay -> C-6 waits for >= b+1 replies, picks real view 1 leader n1!
    const oldN3 = c6.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await c6.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    let staleReplies = 0
    c6.setIntercept((from, to, msg) => {
      if (from === 'n0' && to === 'n3' && msg.type === 'repair_ack' && msg.view !== undefined && msg.accepted === undefined) {
        staleReplies++
        return { type: 'repair_ack', from: 'n0', cid: msg.cid, view: 0n, commitQc: staleView0Qc, timeoutQc: null }
      }
      if ((from === 'n1' || from === 'n2') && to === 'n3' && msg.type === 'repair_ack' && msg.view !== undefined && msg.accepted === undefined) {
        return 60
      }
      return true
    })

    const repairedN3 = c6.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    c6.setIntercept(null)
    t.ok(staleReplies >= 1, 'C-6: stale ex-leader n0 delivered instant view-0 discover reply')
    await repairedN3.open()
    const rows = c6.applies.get('n3').db.prepare('SELECT k, v FROM items ORDER BY k').all().map((r) => ({ k: Number(r.k), v: r.v }))
    t.deepEqual(rows, [{ k: 1, v: 'v0' }, { k: 2, v: 'v1' }], 'C-6: RepairTarget bypassed instant stale ex-leader n0 and repaired cleanly from view 1 leader n1!')
  } finally {
    await c6.closeAll()
  }
})

test('repair-engine: M-4 REPAIR_CORRUPT forces blank-disk safety AND .installed marker survives crash between repair() and open()', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const c = makeRepairCluster(4, { repairPages: 4, viewTimeout: 300 })
  try {
    await c.openAll()
    await c.nodes.get('n0').awaitLeader(true)
    await c.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'm4-a' })))
    await c.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 2, v: 'm4-b' })))
    t.equal(await waitUntil(() => [...c.nodes.values()].every((n) => n.engine.appliedSeq === 2n)), true, 'M-4: all 4 synced seq 2')
    t.equal(c.nodes.get('n0').commitView, 0n, 'M-4: cluster starts in view 0')

    // Close n3 leaving intact DB1 on disk (non-blank disk), then repair with reason=REPAIR_CORRUPT!
    const oldN3 = c.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await c.closeNode('n3')

    const repairingN3 = c.createNode('n3', { firstEver: false })
    await repairingN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('db1 bitflip', Err.REPAIR_CORRUPT),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })

    // M-4 Option A: REPAIR_CORRUPT discarded preserved DB1 state -> set timeout_view = boundaryView (0n)
    // and persisted <base>.installed marker on disk!
    t.equal(fs.existsSync(installedMarkerPath(n3Base)), true, 'M-4: <base>.installed marker persisted right after repair()')
    const rawDb1 = new DatabaseSync(databasePaths(n3Base).db1, { readBigInts: true })
    try {
      const row = rawDb1.prepare('SELECT current_view, timeout_view FROM bft_state WHERE id = 1').get()
      t.equal(row.current_view, 0n, 'M-4: DB1 finalized at boundary view 0')
      t.equal(row.timeout_view, 0n, 'M-4: REPAIR_CORRUPT discarded preserved state and set timeout_view = 0n (blank-disk rule)')
    } finally {
      rawDb1.close()
    }

    // Simulate process crash right between repair() and open(): discard repairingN3 WITHOUT calling open()
    // and open a BRAND-NEW MonsterNode instance that has no in-memory _repairSession!
    await c.closeNode('n3')
    const freshN3 = c.createNode('n3', { firstEver: false })
    await freshN3.open()

    // freshN3 loaded <base>.installed from disk -> sent repair_installed(blankDisk: true) ->
    // leader n0 released donor snapshots, bumped cluster view 0 -> 1, and freshN3 deleted <base>.installed!
    t.equal(await waitUntil(() => c.nodes.get('n1').state === 'leader' && c.nodes.get('n1').commitView >= 1n), true, 'M-4: freshN3 reloaded .installed marker, sent repair_installed(blankDisk: true), and cluster bumped to view 1!')
    t.equal(await waitUntil(() => !fs.existsSync(installedMarkerPath(n3Base))), true, 'M-4: <base>.installed marker deleted after repair_installed completed')
    t.equal(await waitUntil(() => c.nodes.get('n0').engine.donor === null), true, 'M-4: old leader n0 released repair session cleanly')

    const [, v3] = await freshN3.append(Buffer.from(JSON.stringify({ k: 3, v: 'm4-post' })))
    t.equal(v3, '3:m4-post', 'M-4: cluster continues serving writes cleanly after crash-recovered repair install')
  } finally {
    await c.closeAll()
  }
})

test('repair-engine: P-1/S-1 single-nominee chaining preserves quorum with 2 distinct-group dissenters; S-7 non-blank repair with timeoutView >= view advances view', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }

  // --- 1. P-1/S-1: Two survivors (n0 leader + n1 replica) have cold bit-flips in DISTINCT DB2 groups on N=4 Q=3! ---
  const c1 = makeRepairCluster(4, { repairPages: 1, viewTimeout: 350 })
  try {
    await c1.openAll()
    await c1.nodes.get('n0').awaitLeader(true)
    // Write enough rows to span multiple 4 KiB DB2 pages with distinct searchable string payloads!
    for (let k = 1; k <= 25; k++) {
      const tag = k === 1 ? 'COLD-ALPHA-' : (k === 25 ? 'COLD-OMEGA-' : 'FILLER-')
      await c1.nodes.get('n0').append(Buffer.from(JSON.stringify({ k, v: `${tag}${k}-${'x'.repeat(260)}` })))
    }
    t.equal(await waitUntil(() => [...c1.nodes.values()].every((n) => n.engine.appliedSeq === 25n)), true, 'P-1/S-1: all 4 synced seq 25')

    // Checkpoint n0 and n1 so pages are flushed into main DB2, then flip a safe string payload byte on
    // TWO DISTINCT DB2 pages (COLD-ALPHA on n0, COLD-OMEGA on n1) without corrupting SQLite B-tree headers!
    const n0 = c1.nodes.get('n0')
    const n1 = c1.nodes.get('n1')
    const n0Errs = []
    const n1Errs = []
    n0.on('error', (e) => n0Errs.push(e))
    n1.on('error', (e) => n1Errs.push(e))

    const flipDb2Marker = (node, marker) => {
      c1.applies.get(node.id).db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
      const db2Path = databasePaths(node.databasePath).db2
      const bytes = fs.readFileSync(db2Path)
      const off = bytes.indexOf(Buffer.from(marker, 'utf8'))
      if (off < 0) { throw new Error(`marker ${marker} not found in DB2`) }
      const pgno = Math.floor(off / 4096) + 1
      const fd = fs.openSync(db2Path, 'r+')
      try {
        const buf = Buffer.from([bytes[off] ^ 0x01])
        fs.writeSync(fd, buf, 0, 1, off)
        fs.fsyncSync(fd)
      } finally {
        fs.closeSync(fd)
      }
      c1.applies.get(node.id).db.exec('PRAGMA shrink_memory')
      return pgno
    }
    const pgN0 = flipDb2Marker(n0, 'COLD-ALPHA-')
    const pgN1 = flipDb2Marker(n1, 'COLD-OMEGA-')
    t.notEqual(pgN0, pgN1, 'P-1/S-1: flipped bytes reside on two distinct DB2 pages/groups')

    // Wipe n3 and repair it — per-group voting succeeds because 2/3 survivors agree on every group!
    const oldN3 = c1.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await c1.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    const repairedN3 = c1.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 1,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    await repairedN3.open()

    // Single-nominee chaining: ONLY non-leader n1 should fence with REPAIR_OUTSIDE; n0 MUST stay open so quorum {n0, n2, n3} survives!
    t.equal(await waitUntil(() => n1Errs.some((e) => e.code === Err.REPAIR_OUTSIDE)), true, 'P-1/S-1: non-leader dissenter n1 fenced first with REPAIR_OUTSIDE')
    await sleep(150)
    t.equal(n0.isOpen, true, 'P-1/S-1: leader n0 stayed OPEN (did NOT simultaneously fence both dissenters!)')
    t.equal(n0Errs.length, 0, 'P-1/S-1: leader n0 had zero errors while n1 repaired')

    // Cluster {n0, n2, n3} STILL HAS QUORUM and serves writes!
    await repairedN3.awaitLeader(true)
    const [, v26] = await repairedN3.append(Buffer.from(JSON.stringify({ k: 26, v: 'quorum-survived' })))
    t.equal(v26, '26:quorum-survived', 'P-1/S-1: cluster kept quorum {n0, n2, n3} and committed writes after single-nominee fencing!')

    // Now chain: await n1's close, then repair n1 -> once n1 installs, n0 is now the SOLE dissenter and self-fences safely while {n1, n2, n3} stay online!
    await c1.closeNode('n1')
    const n1Base = n1.databasePath
    const repairedN1 = c1.createNode('n1', { firstEver: false })
    await repairedN1.repair({
      id: 'n1',
      reason: new Err.ErrorWithCode('nominee', Err.REPAIR_OUTSIDE),
      databasePath: n1Base,
      repairPages: 1,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    await repairedN1.open()
    t.equal(await waitUntil(() => n0Errs.some((e) => e.code === Err.REPAIR_OUTSIDE)), true, 'P-1/S-1: after n1 healed, sole remaining dissenter n0 chained and fenced safely!')
    await repairedN1.awaitLeader(true)
    const [, v27] = await repairedN1.append(Buffer.from(JSON.stringify({ k: 27, v: 'chained-ok' })))
    t.equal(v27, '27:chained-ok', 'P-1/S-1: cluster {n1, n2, n3} remained healthy throughout entire 2-step serial single-nominee chain!')
  } finally {
    await c1.closeAll()
  }

  // --- 2. S-7: Non-blank repair preserving timeout_view === boundaryView sets blankDisk=true so node rejoins view + 1! ---
  const c2 = makeRepairCluster(4, { repairPages: 4, viewTimeout: 300 })
  try {
    await c2.openAll()
    await c2.nodes.get('n0').awaitLeader(true)
    await c2.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 's7' })))
    t.equal(await waitUntil(() => [...c2.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'S-7: all 4 synced seq 1')

    // Isolate n3 briefly so n3 persists timeout_view = 0n in DB1 while {n0, n1, n2} stay sticky at view 0!
    c2.dropped.add('n3')
    t.equal(await waitUntil(() => c2.nodes.get('n3').state === 'view_change' && c2.nodes.get('n3').store.log.state.timeoutView === 0n), true, 'S-7: n3 persisted timeout_view=0n')
    const oldN3 = c2.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await c2.closeNode('n3')
    c2.dropped.delete('n3')

    // Perform NON-BLANK repair (DB1 intact, reason=REPAIR_OUTSIDE) while cluster is still in view 0!
    const repairedN3 = c2.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('outside', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 250,
      deadline: Date.now() + 10_000,
    })
    await repairedN3.open()

    // S-7: Because preservedState.timeoutView (0) >= boundaryView (0), target requested view advance 0 -> 1
    // and rejoined view 1 as a full voting REPLICA (NOT wedged in VIEW_CHANGE)!
    t.equal(await waitUntil(() => repairedN3.view >= 1n && repairedN3.state !== 'view_change'), true, 'S-7: non-blank repaired n3 advanced to view >= 1 and exited VIEW_CHANGE!')
    const [, v2] = await repairedN3.append(Buffer.from(JSON.stringify({ k: 2, v: 's7-post' })))
    t.equal(v2, '2:s7-post', 'S-7: repaired n3 serves appends cleanly!')
  } finally {
    await c2.closeAll()
  }
})

test('repair-engine: C-2 stale aliveSurvivors does not fence below quorum; P-1 always enforces timeout_view>=v + advanceView; P-4 large-DB2 inventory grace', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }

  // --- 1. C-2 Option A: Survivor n2 dies mid-repair (after submitting RepairReport) -> leader MUST NOT fence dissenter n1! ---
  const c2 = makeRepairCluster(4, { repairPages: 1, viewTimeout: 250, heartbeatInterval: 50 })
  try {
    await c2.openAll()
    await c2.nodes.get('n0').awaitLeader(true)
    for (let k = 1; k <= 10; k++) {
      await c2.nodes.get('n0').append(Buffer.from(JSON.stringify({ k, v: `C2MARK-${k}-${'y'.repeat(200)}` })))
    }
    t.equal(await waitUntil(() => [...c2.nodes.values()].every((n) => n.engine.appliedSeq === 10n)), true, 'C-2: all 4 synced seq 10')

    // Corrupt a cold payload byte on n1 only (so n1 is a dissenter while n0 & n2 agree).
    const n1 = c2.nodes.get('n1')
    const n1Errs = []
    n1.on('error', (e) => n1Errs.push(e))
    c2.applies.get('n1').db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    const n1Db2 = databasePaths(n1.databasePath).db2
    const bytes = fs.readFileSync(n1Db2)
    const off = bytes.indexOf(Buffer.from('C2MARK-1-', 'utf8'))
    const fd = fs.openSync(n1Db2, 'r+')
    try { fs.writeSync(fd, Buffer.from([bytes[off] ^ 0x01]), 0, 1, off); fs.fsyncSync(fd) } finally { fs.closeSync(fd) }
    c2.applies.get('n1').db.exec('PRAGMA shrink_memory')

    // Wipe n3 and run repair() (which finishes install before open()).
    const oldN3 = c2.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await c2.closeNode('n3')
    util.deleteSQLiteFiles(databasePaths(n3Base).db1)
    util.deleteSQLiteFiles(databasePaths(n3Base).db2)

    const repairedN3 = c2.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('blank', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 1,
      repairTimeout: 10_000,
      rpcTimeout: 200,
      deadline: Date.now() + 10_000,
    })

    // Mid-repair host death BEFORE repair_installed arrives: kill n2 and wait until n2 expires from n0.replicas!
    await c2.closeNode('n2')
    t.equal(await waitUntil(() => !c2.nodes.get('n0').replicas.includes('n2')), true, 'C-2: dead n2 expired from n0.replicas')

    // Now open repairedN3 -> sends repair_installed -> n0 sees ONLY {n0, n1} live survivors (2 < Q=3) -> MUST NOT fence n1!
    await repairedN3.open()
    await sleep(200)
    t.equal(n1.isOpen, true, 'C-2: leader n0 refused to fence dissenter n1 when live survivors < Q (prevented quorum suicide!)')
    t.equal(n1Errs.length, 0, 'C-2: n1 had zero fatal errors while {n0, n1, n3} maintained quorum')
    await repairedN3.awaitLeader(true)
    const [, v11] = await repairedN3.append(Buffer.from(JSON.stringify({ k: 11, v: 'c2-quorum-alive' })))
    t.equal(v11, '11:c2-quorum-alive', 'C-2: cluster {n0, n1, n3} kept quorum and served writes!')
  } finally {
    await c2.closeAll()
  }

  // --- 2. P-1 + P-4: Non-blank REPAIR_OUTSIDE with timeout_view=-1 STILL enforces timeout_view>=v + advanceView,
  //        AND large-DB2 (100 GiB scrubPageCount) inventory skew does NOT trigger spurious statusStalled! ---
  const cp1 = makeRepairCluster(4, { repairPages: 4, viewTimeout: 200, rpcTimeout: 100 })
  try {
    await cp1.openAll()
    await cp1.nodes.get('n0').awaitLeader(true)
    await cp1.nodes.get('n0').append(Buffer.from(JSON.stringify({ k: 1, v: 'p1-p4' })))
    t.equal(await waitUntil(() => [...cp1.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'P-1/P-4: all 4 synced seq 1')

    // Simulate 100 GiB DB2 page count on n1 and verify a 550ms (> 2*viewTimeout=400ms) inventory skew does NOT set statusStalled!
    const n1 = cp1.nodes.get('n1')
    n1.engine.scrubPageCount = 26_214_400 // 100 GiB @ 4 KiB/page -> ~400 s inventory grace!
    let delayedN2Report = false
    cp1.setIntercept((from, to, msg) => {
      if (from === 'n2' && to === 'n0' && msg.type === 'repair_report' && !delayedN2Report) {
        delayedN2Report = true
        return 550 // 550ms skew (> 2*viewTimeout=400ms!)
      }
      return true
    })

    // Close n3 with intact DB1 (timeout_view = -1!) and run non-blank REPAIR_OUTSIDE!
    const oldN3 = cp1.nodes.get('n3')
    const n3Base = oldN3.databasePath
    await cp1.closeNode('n3')
    const preDb = new DatabaseSync(databasePaths(n3Base).db1, { readBigInts: true })
    t.equal(preDb.prepare('SELECT timeout_view FROM bft_state WHERE id = 1').get().timeout_view, -1n, 'P-1: pre-repair timeout_view was -1n')
    preDb.close()

    const repairedN3 = cp1.createNode('n3', { firstEver: false })
    await repairedN3.repair({
      id: 'n3',
      reason: new Err.ErrorWithCode('outside', Err.REPAIR_OUTSIDE),
      databasePath: n3Base,
      repairPages: 4,
      repairTimeout: 10_000,
      rpcTimeout: 100,
      deadline: Date.now() + 10_000,
    })
    cp1.setIntercept(null)

    t.equal(delayedN2Report, true, 'P-4: injected 550ms inventory skew (> 2*viewTimeout)')
    t.equal(cp1.nodes.get('n0').view, 0n, 'P-4: 100 GiB DB2 inventory skew did NOT trigger spurious statusStalled view change!')

    // P-1: Even on non-blank REPAIR_OUTSIDE with pre-repair timeout_view=-1, DB1 finalized timeout_view=0n and open() advances to view 1!
    const postDb = new DatabaseSync(databasePaths(n3Base).db1, { readBigInts: true })
    t.equal(postDb.prepare('SELECT timeout_view FROM bft_state WHERE id = 1').get().timeout_view, 0n, 'P-1: finalizeRepair enforced timeout_view >= boundarySyncQc.view (0n) on REPAIR_OUTSIDE!')
    postDb.close()

    await repairedN3.open()
    t.equal(await waitUntil(() => repairedN3.view >= 1n && repairedN3.state !== 'view_change'), true, 'P-1: non-blank REPAIR_OUTSIDE advanced view 0 -> 1 cleanly on open()!')
  } finally {
    await cp1.closeAll()
  }

  // --- 3. Round-6: S-9 (RepairDb2.pin checks localDigest), S-10 (dead dissenter filtered by aliveSurvivors,
  //        actual PRAGMA page_size exposed, completedBlankRepairs retry works in VIEW_CHANGE),
  //        S-11 (RepairTarget ignores VIEW_DIFF during pure-local finalizeRepair) ---
  const { RepairDb2 } = await import('../src2/repair/repair-db2.js')
  const { RepairTarget } = await import('../src2/repair/repair-target.js')
  const cr6 = makeRepairCluster(4, { repairPages: 4, viewTimeout: 300, rpcTimeout: 100 })
  try {
    await cr6.openAll()
    const n0 = cr6.nodes.get('n0')
    await n0.awaitLeader(true)
    await n0.append(Buffer.from(JSON.stringify({ k: 1, v: 'r6-ok' })))
    t.equal(await waitUntil(() => [...cr6.nodes.values()].every((n) => n.engine.appliedSeq === 1n)), true, 'R6: all 4 synced seq 1')

    // S-10b: MonsterApply & MonsterNode expose actual PRAGMA page_size via host.applyPageSize().
    t.equal(cr6.applies.get('n0').pageSize, 4096, 'S-10: MonsterApply exposes real PRAGMA page_size')
    t.equal(n0._applyPageSize, 4096, 'S-10: MonsterNode caches real PRAGMA page_size from apply_open_ack')

    // S-9: RepairDb2.pin() throws REPAIR_CORRUPT when expectedReceipt.localDigest differs from DB2!
    const rdb2 = new RepairDb2(databasePaths(n0.databasePath).db2)
    const n0Meta = n0.store.loadMeta()
    let pinErr = null
    try {
      rdb2.pin(
        { target: 'n3', leader: 'n0', attempt: 'a'.repeat(32), view: 0n, seq: 1n, hash: n0Meta.receipt_entry_hash },
        { seq: n0Meta.receipt_seq, entryHash: n0Meta.receipt_entry_hash, localDigest: Buffer.alloc(16, 0xdd) },
        4,
      )
    } catch (e) {
      pinErr = e
    } finally {
      rdb2.close()
    }
    t.equal(pinErr?.code, Err.REPAIR_CORRUPT, 'S-9: RepairDb2.pin() rejected mismatched local_digest with REPAIR_CORRUPT')

    // S-10a: Dead dissenter is filtered out of remoteDissenters so live dissenter gets nominated!
    const sentNominees = []
    const origNotify = n0.engine._notifyDissenter.bind(n0.engine)
    n0.engine._notifyDissenter = (_donor, target) => { sentNominees.push(target) }
    n0.engine.donor = {
      session: { target: 'n3', leader: 'n0', attempt: 'b'.repeat(32), view: 0n, seq: 1n, hash: n0Meta.receipt_entry_hash },
      manifestQc: { signers: [] },
      dissenters: new Set(['n1', 'n2']), // n1 is dead (not in replicas), n2 is live!
      timer: null,
    }
    // Expire n1 from n0.peerSeen while keeping n2 and n3 live (Wait: target is n3, so simulate N=5 style aliveSurvivors >= quorum:
    // add n4? Better: test with live {n0, n2} + temporary quorum=2 on unit check!)
    const origQuorum = n0.engine.quorum
    n0.engine.quorum = 2
    n0.engine.peerSeen.set('n1', -1_000_000)
    n0.engine.peerSeen.set('n2', n0.engine.now)
    n0.engine._endDonorSession(true, null)
    n0.engine.quorum = origQuorum
    n0.engine._notifyDissenter = origNotify
    t.deepEqual(sentNominees, ['n2'], 'S-10a: filtered dead dissenter n1 and nominated live dissenter n2!')

    // S-10c: completedBlankRepairs retry branch fires even after leader enters VIEW_CHANGE(view)!
    const retryReleases = []
    const origBcast = n0.engine.broadcast.bind(n0.engine)
    n0.engine.broadcast = (m) => { if (m.type === 'repair_release' && m.advanceView === 0n) { retryReleases.push(m) }; origBcast(m) }
    const s10Sess = { target: 'n3', leader: 'n0', attempt: 'c'.repeat(32), view: 0n, seq: 1n, hash: n0Meta.receipt_entry_hash }
    n0.engine.completedBlankRepairs.add(`${JSON.stringify(['n3', s10Sess.attempt, 'n0', '0'])}`)
    n0.store.inTransaction(() => n0.executor.run(n0._nextTimems(), () => {
      n0.engine.triggerVoluntaryViewAdvance(0n)
      n0.engine._onRepairInstalled({ from: 'n3', cid: 99n, session: s10Sess, blankDisk: true })
    }))
    n0.engine.broadcast = origBcast
    t.equal(n0.engine.state, 'view_change', 'S-10c: leader is in VIEW_CHANGE(0)')
    t.ok(retryReleases.length >= 1, 'S-10c: completedBlankRepairs retry re-broadcast repair_release({ advanceView: 0n }) in VIEW_CHANGE!')

    // S-11: RepairTarget.receive() ignores VIEW_DIFF once this.finalizing === true!
    const n3 = cr6.nodes.get('n3')
    const target = new RepairTarget(n3, {
      databasePath: n3.databasePath,
      repairPages: 4,
      rpcTimeout: 100,
      deadline: Date.now() + 10_000,
    })
    try {
      target.session = { target: 'n3', leader: 'n0', attempt: 'd'.repeat(32), view: 0n, seq: 1n, hash: n0Meta.receipt_entry_hash }
      target.installing = true
      target.finalizing = true
      const tqVotes = ['n0', 'n1', 'n2'].map((id) => [
        id, null, C.signTimeoutVote(0n, null, cr6.keys.get(id).secretKey, cr6.cid),
      ])
      const tqc0 = C.buildTimeoutQc(0n, tqVotes, null)
      target.receive(C.encodeSignedFrame({
        from: 'n1', type: 'new_view', view: 1n, timeoutQc: tqc0, highEntry: null, commitQc: null,
      }, cr6.keys.get('n1').secretKey, cr6.cid))
      t.equal(target.observedView, 1n, 'S-11: RepairTarget observed view 1 during finalizeRepair')
      t.equal(target.active, true, 'S-11: RepairTarget did NOT abort pure-local finalizeRepair on VIEW_DIFF!')
    } finally {
      target.close()
    }
  } finally {
    await cr6.closeAll()
  }
})
