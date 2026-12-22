import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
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
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), path.join(dir, id), apply, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 400,
      heartbeatInterval: 80,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: 3_000,
      tickInterval: 10,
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
    async openAll() { await Promise.all([...nodes.values()].map((n) => n.open())) },
    async closeAll() {
      await Promise.allSettled([...nodes.values()].map((n) => n.close()))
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
    n3.applyRunner.db.exec('PRAGMA wal_checkpoint(TRUNCATE)')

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
    sendScrub({ start: 1, count: 1, cycleEnd: n1.applyRunner.pageCount() }) // count=1 crawl when scrubPages=2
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
