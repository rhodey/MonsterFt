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
import { databasePaths, computeMetaHash } from '../src2/storage.js'
import { computeBftStateHash } from '../src2/log.js'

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

function makeScrubCluster(n, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-scrub-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 81))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const nodes = new Map()
  const applies = new Map()
  const send = (from) => (to, frame) => {
    const target = nodes.get(to)
    if (target) { setImmediate(() => target.onReceive(frame)) }
  }
  const apply = (db, data, _view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO blobs (id, payload) VALUES (?, ?)').run(op.id, Buffer.alloc(op.size ?? 100, op.fill ?? 65))
    return op.id
  }
  const { scrubReader, ...nodeOpts } = opts
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), (to, frame) => {
      local.get(to)?.onReceive(frame, 'node')
    }, dbPath, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 400,
      heartbeatInterval: 80,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: 3_000,
      tickInterval: 10,
      ...nodeOpts,
    })
    const applyProc = new MonsterApply(id, (to, frame) => {
      local.get(to)?.onReceive(frame, 'apply')
    }, dbPath, apply, {
      walCheckpoint: false,
      ...(scrubReader ? { scrubReader } : {}),
    })
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    nodes.set(id, node)
    applies.set(id, applyProc)
  }
  return {
    dir,
    peers,
    keys,
    nodes,
    applies,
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

test('scrub: command cadence runs DB2 scrubs and detects silent cold-page bit-flip -> REPAIR_OUTSIDE', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const cluster = makeScrubCluster(4, {
    scrubPages: 2,
    scrubIntervalCmd: 2,
    scrubIntervalMs: 0,
  })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)
    const leader = cluster.nodes.get('n0')

    // Insert enough rows to create multiple SQLite pages in DB2.
    await leader.append(Buffer.from(JSON.stringify({ id: 1, size: 3000, fill: 0x41 })))
    await leader.append(Buffer.from(JSON.stringify({ id: 2, size: 3000, fill: 0x42 })))
    // After 2 user commands, scrubIntervalCmd=2 fires a scrub automatically!
    const scrubbed = await waitUntil(() => [...cluster.nodes.values()].every((n) => n.engine.scrubNextPage > 1 || n.engine.appliedSeq >= 3n))
    t.equal(scrubbed, true, 'scrub fired after 2 user commands across cluster')
    t.equal([...cluster.nodes.values()].every((n) => n.isOpen), true, 'all healthy nodes stay open after scrub')

    // Checkpoint n3's DB2 to main file and flip a silent data byte on a user data page!
    const n3 = cluster.nodes.get('n3')
    const n3Db2 = databasePaths(n3.databasePath).db2
    cluster.applies.get('n3').db.exec('PRAGMA wal_checkpoint(TRUNCATE)')

    const raw = fs.readFileSync(n3Db2)
    const offset = raw.indexOf(Buffer.alloc(32, 0x41))
    t.ok(offset !== -1, 'found cold payload bytes on DB2 data page')
    const fd = fs.openSync(n3Db2, 'r+')
    try {
      const flipped = Buffer.from([raw[offset] ^ 0xff])
      fs.writeSync(fd, flipped, 0, 1, offset)
      fs.fsyncSync(fd)
    } finally {
      fs.closeSync(fd)
    }

    const n3ErrPromise = new Promise((resolve) => n3.once('error', resolve))

    // Trigger scrubs across the entire DB2 page range until the corrupted page is scrubbed!
    let k = 10
    for (let round = 0; round < 8 && n3.isOpen; round++) {
      await leader.append(Buffer.from(JSON.stringify({ id: k++, size: 64, fill: 0x43 })))
      await leader.append(Buffer.from(JSON.stringify({ id: k++, size: 64, fill: 0x44 })))
      await sleep(80)
    }

    const err = await Promise.race([n3ErrPromise, sleep(2000).then(() => null)])
    t.equal(err?.code, Err.REPAIR_OUTSIDE, 'silent cold-page bit-flip caught by scrub -> REPAIR_OUTSIDE')
    t.equal(n3.repairNeeded, true, 'n3 marked repairNeeded')
    t.equal(leader.isOpen, true, 'healthy quorum remains online')

    // C-8: Byzantine leader proposing absurd scrub.cycleEnd = 0xfffffffe on a new scrub cycle MUST be rejected with RPC_ILLEGAL!
    const n1 = cluster.nodes.get('n1')
    const n1Warns = []
    n1.on('warn', (e) => n1Warns.push(e))
    n1.engine.scrubCycleEnd = 0
    n1.engine.scrubNextPage = 1
    const cid = C.clusterId(C.normalizePeers(cluster.peers).pubKeys)
    const nextSeq = leader.commitSeq + 1n
    const prevHash = leader.store.log.get(leader.commitSeq).entryHash
    const prevDigest = leader.engine.commitQc.localDigest
    const evilScrub = wire.encodePayload({
      type: 'cmd',
      items: [],
      scrub: { start: 1, count: 2, cycleEnd: 0xfffffffe },
    })
    const evilHash = C.entryHash(nextSeq, leader.view, prevHash, prevDigest, evilScrub)
    n1.onReceive(C.encodeSignedFrame({
      type: 'propose', from: leader.id, view: leader.view, seq: nextSeq, entryView: leader.view,
      prevHash, prevDigest, entry: evilScrub, entryHash: evilHash,
      parentQc: leader.engine.commitQc, newView: null,
    }, cluster.keys.get(leader.id).secretKey, cid))
    await sleep(50)
    t.equal(n1Warns.some((w) => w.code === Err.RPC_ILLEGAL), true, 'C-8: rejected scrub with unbounded cycleEnd=0xfffffffe on cycle start')
    t.equal(n1.isOpen, true, 'C-8: honest replica stayed open after rejecting illegal scrub cycleEnd')

    // H-3: Byzantine leader trying to suppress cold DB2 scrubbing with cycleEnd=1 or count=1 MUST be rejected with RPC_ILLEGAL!
    const warnsBeforeH3 = n1Warns.filter((w) => w.code === Err.RPC_ILLEGAL).length
    const sendScrub = (scrubObj) => {
      const rawScrub = wire.encodePayload({ type: 'cmd', items: [], scrub: scrubObj })
      const h = C.entryHash(nextSeq, leader.view, prevHash, prevDigest, rawScrub)
      n1.onReceive(C.encodeSignedFrame({
        type: 'propose', from: leader.id, view: leader.view, seq: nextSeq, entryView: leader.view,
        prevHash, prevDigest, entry: rawScrub, entryHash: h,
        parentQc: leader.engine.commitQc, newView: null,
      }, cluster.keys.get(leader.id).secretKey, cid))
    }
    sendScrub({ start: 1, count: 1, cycleEnd: 1 }) // cycleEnd suppression
    sendScrub({ start: 1, count: 1, cycleEnd: cluster.applies.get('n1')._runner.pageCount() }) // count=1 crawl when scrubPages=2
    await sleep(50)
    t.ok(
      n1Warns.filter((w) => w.code === Err.RPC_ILLEGAL).length >= warnsBeforeH3 + 2,
      'H-3: rejected both cycleEnd=1 scrub suppression AND undersized count=1 crawl with RPC_ILLEGAL',
    )
    t.equal(n1.isOpen, true, 'H-3: honest replica stayed healthy')
  } finally {
    await cluster.closeAll()
  }
})

test('scrub: Option 1 local non-consensus DB1 scrubber catches cold bft_log & bft_state corruption, respects scrubPages=0, prune(), and command cadence', async (t) => {
  const { Db1Scrubber } = await import('../src2/repair/scrub-db1.js')
  const stubScrubReader = DBPAGE_OK
    ? undefined
    : (db) => ({ hash: Buffer.alloc(16), pageCount: Number(db.prepare('PRAGMA page_count').get().page_count) })

  // 1. Timer cadence (scrubIntervalMs): catches cold bft_log bit-flip AND corrupted bft_state QC locally on replicas!
  const c1 = makeScrubCluster(4, {
    scrubPages: 4,
    scrubIntervalCmd: 0,
    scrubIntervalMs: 80,
    keepTarget: 0,
    ...(stubScrubReader ? { scrubReader: stubScrubReader } : {}),
  })
  try {
    await c1.openAll()
    const leader = c1.nodes.get('n0')
    await leader.awaitLeader(true)
    for (let i = 1; i <= 10; i++) {
      await leader.append(Buffer.from(JSON.stringify({ id: i, size: 64, fill: 0x50 + i })))
    }
    t.equal(
      await waitUntil(() => [...c1.nodes.values()].every((n) => n.engine.appliedSeq >= 10n && n.engine.db1Scrubber.completedCycles >= 1)),
      true,
      'DB1 scrub: all 4 nodes completed >= 1 clean local DB1 scrub cycle on timer cadence',
    )

    // Silently corrupt a cold historical bft_log row (seq = 2) on replica n3 -> local DB1 scrubber halts n3 with REPAIR_CORRUPT!
    const n3 = c1.nodes.get('n3')
    const n3ErrP = new Promise((resolve) => n3.once('error', resolve))
    const ext3 = new DatabaseSync(databasePaths(n3.databasePath).db1, { readBigInts: true })
    try {
      ext3.prepare('UPDATE bft_log SET entry = ? WHERE seq = 2').run(Buffer.from('cold-bit-flip'))
    } finally {
      ext3.close()
    }
    const err3 = await Promise.race([n3ErrP, sleep(3_000).then(() => null)])
    t.equal(err3?.code, Err.REPAIR_CORRUPT, 'DB1 scrub: cold bft_log bit-flip caught locally -> REPAIR_CORRUPT')
    t.equal(n3.repairNeeded, true, 'DB1 scrub: n3 marked repairNeeded')
    const check3 = new DatabaseSync(databasePaths(n3.databasePath).db1, { readBigInts: true })
    try {
      t.equal(Number(check3.prepare('SELECT repair_state FROM monsterft_meta WHERE id = 1').get().repair_state), Err.REPAIR_CORRUPT, 'DB1 scrub: persisted REPAIR_CORRUPT in DB1')
    } finally {
      check3.close()
    }
    t.equal(leader.isOpen && c1.nodes.get('n1').isOpen && c1.nodes.get('n2').isOpen, true, 'DB1 scrub: healthy 3-node quorum remained online')

    // Stop leader DB2 scrub commits (drain leader) so bft_state sits untouched on n2's disk while n2's
    // local non-consensus DB1 scrubber keeps running on its 80ms timer -> catches cold bft_state.last_timeout_qc corruption!
    await leader.drainCmd()
    await waitUntil(() => c1.nodes.get('n2').engine.appliedSeq === leader.commitSeq)
    const n2 = c1.nodes.get('n2')
    const n2ErrP = new Promise((resolve) => n2.once('error', resolve))
    const ext2 = new DatabaseSync(databasePaths(n2.databasePath).db1, { readBigInts: true })
    try {
      const badTimeoutQc = {
        kind: 'timeout',
        view: 0n,
        highQc: null,
        votes: [
          ['n0', null, Buffer.alloc(64, 0xaa)],
          ['n1', null, Buffer.alloc(64, 0xbb)],
          ['n2', null, Buffer.alloc(64, 0xcc)],
        ],
      }
      ext2.prepare('UPDATE bft_state SET last_timeout_qc = ? WHERE id = 1').run(wire.encodePayload(badTimeoutQc))
    } finally {
      ext2.close()
    }
    const err2 = await Promise.race([n2ErrP, sleep(3_000).then(() => null)])
    t.equal(err2?.code, Err.REPAIR_CORRUPT, 'DB1 scrub: corrupted cold bft_state.last_timeout_qc caught locally -> REPAIR_CORRUPT')
    t.equal(n2.repairNeeded, true, 'DB1 scrub: n2 marked repairNeeded')

    // Multi-step pacing, live prune() mid-cycle safety, interior gap detection, and commit_qc verify directly on Db1Scrubber:
    const n1 = c1.nodes.get('n1')
    const { pubKeys } = C.normalizePeers(c1.peers)
    const cid = C.clusterId(pubKeys)
    const db1Path = databasePaths(n1.databasePath).db1
    const gen1 = n1.store.generation
    const origCommitQc = n1.engine.commitQc
    // Close cluster first so we can test multi-step walk, prune, gap, and commit_qc deterministically on n1's DB1 file.
    await Promise.allSettled([...c1.nodes.values()].map((n) => n.close()))
    const scrubber = new Db1Scrubber(db1Path, {
      id: 'n1', pubKeys, quorum: 3, clusterId: cid, expectedGeneration: gen1, allowNullDigest: false,
    })
    try {
      let steps = 0
      while (true) {
        const res = scrubber.step({ maxRows: 3, maxBytes: 1024 * 1024 })
        steps++
        if (res.cycleComplete) { break }
      }
      t.ok(steps >= 3, `DB1 scrub: multi-step backward scan walked full bft_log in ${steps} paced steps`)
      t.equal(scrubber.completedCycles, 1, 'DB1 scrub: recorded 1 completed cycle')

      // Start a 2nd cycle (leaving 4 rows above midCursor), then prune <= midCursor -> finishes cleanly with ZERO false error!
      const s1 = scrubber.step({ maxRows: 4, maxBytes: 1024 * 1024 })
      t.equal(s1.cycleComplete, false, 'DB1 scrub: paused mid-cycle')
      const midCursor = scrubber.cursorSeq
      const wdb = new DatabaseSync(db1Path, { readBigInts: true })
      try {
        wdb.prepare('DELETE FROM bft_log WHERE seq <= ?').run(midCursor)
      } finally {
        wdb.close()
      }
      const s2 = scrubber.step({ maxRows: 4, maxBytes: 1024 * 1024 })
      t.equal(s2.cycleComplete, true, 'DB1 scrub: live prune() advancing log.begin past cursorSeq finishes cycle cleanly!')

      // Now delete an interior row (creating a gap above log.begin) -> Db1Scrubber MUST throw LOG_CORRUPT!
      const g1 = new DatabaseSync(db1Path, { readBigInts: true })
      try {
        const rows = g1.prepare('SELECT seq FROM bft_log ORDER BY seq ASC').all()
        t.ok(rows.length >= 3, `DB1 scrub: ${rows.length} rows remain above pruned begin for interior gap test`)
        g1.prepare('DELETE FROM bft_log WHERE seq = ?').run(rows[1].seq)
      } finally {
        g1.close()
      }
      t.throws(
        () => scrubber.step({ maxRows: 100, maxBytes: 1024 * 1024 }),
        (err) => err.code === Err.LOG_CORRUPT,
        'DB1 scrub: interior bft_log gap detected and rejected with LOG_CORRUPT!',
      )

      // Also verify Db1Scrubber catches a corrupted bft_state.commit_qc signature on cycle start!
      scrubber.cursorSeq = null
      scrubber.expectedHash = null
      const g2 = new DatabaseSync(db1Path, { readBigInts: true })
      try {
        const badCommitQc = {
          ...origCommitQc,
          signatures: origCommitQc.signatures.map(([id, sig], idx) => [id, idx === 0 ? Buffer.alloc(64, 0xaa) : sig]),
        }
        g2.prepare('UPDATE bft_state SET commit_qc = ? WHERE id = 1').run(wire.encodePayload(badCommitQc))
      } finally {
        g2.close()
      }
      t.throws(
        () => scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 }),
        (err) => err.code === Err.LOG_CORRUPT,
        'DB1 scrub: corrupted bft_state.commit_qc signature rejected with LOG_CORRUPT!',
      )

      // F-05: Restore valid commit_qc + row_hash, then verify Db1Scrubber catches silent scalar flips in bft_state & monsterft_meta
      //       AND mismatched monsterft_meta.applied_entry_hash vs bft_log (even with valid row_hash)!
      const g3 = new DatabaseSync(db1Path, { readBigInts: true })
      try {
        // Restore commit_qc & valid bft_state.row_hash, then flip timeout_view silently!
        g3.prepare('UPDATE bft_state SET commit_qc = ? WHERE id = 1').run(wire.encodePayload(origCommitQc))
        const goodSt = g3.prepare('SELECT * FROM bft_state WHERE id = 1').get()
        g3.prepare('UPDATE bft_state SET row_hash = ? WHERE id = 1').run(computeBftStateHash(goodSt))
        g3.prepare('UPDATE bft_state SET timeout_view = 99 WHERE id = 1').run()
      } finally {
        g3.close()
      }
      t.throws(
        () => scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 }),
        (err) => err.code === Err.LOG_CORRUPT,
        'F-05 DB1 scrub: silent scalar flip in bft_state.timeout_view caught via row_hash -> LOG_CORRUPT!',
      )

      const g4 = new DatabaseSync(db1Path, { readBigInts: true })
      try {
        g4.prepare('UPDATE bft_state SET timeout_view = -1 WHERE id = 1').run()
        const goodSt2 = g4.prepare('SELECT * FROM bft_state WHERE id = 1').get()
        g4.prepare('UPDATE bft_state SET row_hash = ? WHERE id = 1').run(computeBftStateHash(goodSt2))
        // Flip monsterft_meta.scrub_next_page silently without updating row_hash!
        g4.prepare('UPDATE monsterft_meta SET scrub_next_page = 777 WHERE id = 1').run()
      } finally {
        g4.close()
      }
      t.throws(
        () => scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 }),
        (err) => err.code === Err.MONSTER_CORRUPT,
        'F-05 DB1 scrub: silent scalar flip in monsterft_meta caught via row_hash -> MONSTER_CORRUPT!',
      )

      const g5 = new DatabaseSync(db1Path, { readBigInts: true })
      try {
        // Recompute valid monsterft_meta.row_hash, but point applied_entry_hash to wrong hash vs bft_log!
        g5.prepare('UPDATE monsterft_meta SET scrub_next_page = 1, applied_entry_hash = ? WHERE id = 1').run(Buffer.alloc(16, 0xdd))
        const badAppliedMeta = g5.prepare('SELECT * FROM monsterft_meta WHERE id = 1').get()
        g5.prepare('UPDATE monsterft_meta SET row_hash = ? WHERE id = 1').run(computeMetaHash(badAppliedMeta))
      } finally {
        g5.close()
      }
      t.throws(
        () => scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 }),
        (err) => err.code === Err.MONSTER_CORRUPT,
        'F-05 DB1 scrub: mismatched monsterft_meta.applied_entry_hash vs bft_log caught -> MONSTER_CORRUPT!',
      )
    } finally {
      scrubber.close()
    }
  } finally {
    await c1.closeAll()
  }

  // 2. scrubPages: 0 disables BOTH DB2 and DB1 scrubbing; scrubIntervalCmd triggers DB1 scrub on command cadence!
  const cOff = makeScrubCluster(4, { scrubPages: 0, scrubIntervalCmd: 0, scrubIntervalMs: 0 })
  try {
    await cOff.openAll()
    await cOff.nodes.get('n0').awaitLeader(true)
    t.equal(cOff.nodes.get('n0').engine.db1Scrubber, null, 'DB1 scrub: scrubPages=0 disables local DB1 scrubbing too')
  } finally {
    await cOff.closeAll()
  }

  const cCmd = makeScrubCluster(4, {
    scrubPages: 4_096,
    scrubIntervalCmd: 2,
    scrubIntervalMs: 0,
    ...(stubScrubReader ? { scrubReader: stubScrubReader } : {}),
  })
  try {
    await cCmd.openAll()
    await cCmd.nodes.get('n0').awaitLeader(true)
    await cCmd.nodes.get('n0').append(Buffer.from(JSON.stringify({ id: 1, size: 32, fill: 0x41 })))
    await cCmd.nodes.get('n0').append(Buffer.from(JSON.stringify({ id: 2, size: 32, fill: 0x42 })))
    t.equal(
      await waitUntil(() => [...cCmd.nodes.values()].every((n) => n.engine.db1Scrubber.completedCycles >= 1)),
      true,
      'DB1 scrub: command cadence (scrubIntervalCmd=2, scrubIntervalMs=0) triggered DB1 scrub across all 4 nodes!',
    )
  } finally {
    await cCmd.closeAll()
  }
})

test('scrub: B2 rolled-back staged DB2-growing CMD does NOT poison _applyPageCount or livelock scrub with 1 node offline', async (t) => {
  const stubScrubReader = DBPAGE_OK
    ? undefined
    : (db) => ({ hash: Buffer.alloc(16), pageCount: Number(db.prepare('PRAGMA page_count').get().page_count) })

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-b2-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 171))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const { pubKeys } = C.normalizePeers(peers)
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
      if (intercept(from, to, msg) === false) { return }
    }
    setImmediate(() => target.onReceive(frame))
  }
  const apply = (db, data, _v, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO blobs (id, payload) VALUES (?, ?)').run(op.id, Buffer.alloc(op.size ?? 100, 0x41))
    return op.id
  }
  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), (to, frame) => {
      local.get(to)?.onReceive(frame, 'node')
    }, dbPath, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 250,
      heartbeatInterval: 50,
      retryMs: 25,
      rpcTimeout: 100,
      appendTimeout: 3_000,
      tickInterval: 10,
      scrubPages: 4,
      scrubIntervalCmd: 1,
      scrubIntervalMs: 0,
    })
    const applyProc = new MonsterApply(id, (to, frame) => {
      local.get(to)?.onReceive(frame, 'apply')
    }, dbPath, apply, {
      walCheckpoint: false,
      ...(stubScrubReader ? { scrubReader: stubScrubReader } : {}),
    })
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    nodes.set(id, node)
    applies.set(id, applyProc)
  }

  try {
    await Promise.all([...nodes.values()].map((n) => n.open()))
    await nodes.get('n0').awaitLeader(true)
    t.equal(await waitUntil(() => [...nodes.values()].every((n) => n.engine.appliedSeq === 0n)), true, 'B2: all 4 synced genesis')

    const initialPc = nodes.get('n0')._applyPageCount
    // Drop prepare & sync_vote for seq 1 so ONLY n0 stages a DB2-growing 24 KiB CMD uncommitted!
    intercept = (_from, _to, msg) => {
      if (msg.type === 'prepare' && msg.prepareQc?.seq === 1n) { return false }
      if (msg.type === 'sync_vote' && msg.seq === 1n) { return false }
      return true
    }
    const pAbort = nodes.get('n0').append(Buffer.from(JSON.stringify({ id: 1, size: 24_000 }))).catch(() => {})
    t.equal(
      await waitUntil(() => applies.get('n0')._runner._staged !== null),
      true,
      'B2: n0 staged 24 KiB DB2-growing CMD uncommitted',
    )
    t.equal(nodes.get('n0')._applyPageCount, initialPc, 'B2: staged apply_exec_res did NOT overwrite committed _applyPageCount!')

    // Partition n0 so {n1, n2, n3} rotate to view 1 and commit empty no-op at seq 1, then reconnect n0 & roll back!
    dropped.add('n0')
    intercept = null
    await pAbort
    t.equal(await waitUntil(() => nodes.get('n1').state === 'leader' && nodes.get('n1').commitView === 1n), true, 'B2: n1 took view 1')
    dropped.delete('n0')
    t.equal(
      await waitUntil(() => nodes.get('n0').engine.appliedSeq >= 1n && applies.get('n0')._runner._staged === null),
      true,
      'B2: n0 caught up and rolled back staged DB2 tx',
    )
    t.equal(nodes.get('n0')._applyPageCount, nodes.get('n1')._applyPageCount, 'B2: n0._applyPageCount matches n1 after rollback!')

    // Now crash n3 (0 Byzantine, 1 crash!) and verify scrubs + user writes commit with ZERO RPC_ILLEGAL warns!
    dropped.add('n3')
    const warns = []
    for (const id of ['n0', 'n1', 'n2']) {
      nodes.get(id).on('warn', (e) => { if (e.code === Err.RPC_ILLEGAL) { warns.push([id, e.message]) } })
    }
    const [s1] = await nodes.get('n1').append(Buffer.from(JSON.stringify({ id: 2, size: 64 })))
    const [s2] = await nodes.get('n1').append(Buffer.from(JSON.stringify({ id: 3, size: 64 })))
    t.ok(s2 > s1, 'B2: user commands and triggered scrubs committed cleanly with n3 offline!')
    t.equal(warns.length, 0, `B2: ZERO scrub RPC_ILLEGAL warnings (got ${JSON.stringify(warns)})`)

    // I-04: Verify Db1Scrubber pacing uses rpcMax (not hardcoded 128 cap) when db1RowCount / db2Steps > 128.
    const eng = nodes.get('n1').engine
    let seenMaxRows = null
    const origStep = eng.db1Scrubber.step.bind(eng.db1Scrubber)
    eng.db1Scrubber.step = (opts) => {
      seenMaxRows = opts.maxRows
      return { done: true, checkedRows: 0 }
    }
    const origCommitSeq = eng.commitSeq
    const origScrubPages = eng.scrub.pages
    const origScrubPageCount = eng.scrubPageCount
    eng.commitSeq = eng.log.begin + 299n // 300 DB1 rows
    eng.scrub.pages = 4_096
    eng.scrubPageCount = 4 // db2Steps = 1 -> ceil(300 / 1) = 300 > 128 (<= rpcMax=1000)
    eng._db1ScrubRunning = false
    eng._scheduleDb1ScrubStep()
    await waitUntil(() => seenMaxRows !== null, 1_000)
    eng.commitSeq = origCommitSeq
    eng.scrub.pages = origScrubPages
    eng.scrubPageCount = origScrubPageCount
    eng.db1Scrubber.step = origStep
    t.equal(seenMaxRows, 300, 'I-04: Db1Scrubber maxRows uses rpcMax (300) without hardcoded 128 clamp!')
  } finally {
    await Promise.allSettled([
      ...[...nodes.values()].map((n) => n.close()),
      ...[...applies.values()].map((a) => a.close()),
    ])
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
