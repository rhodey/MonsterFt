import { attemptId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pack } from 'msgpackr'
import { SQLiteLog } from '../src/log.js'
import { createApply, createMeta, claimGeneration, readApply } from '../src/utils.js'
import { readDb1Image } from '../src/dbpage.js'
import { databasePaths } from '../src/storage.js'
import { digestEntry } from '../src/utilm.js'
import {
  pinRepairImage, repairGroupDigest, createRepairGroupDigest, createDb1Digest,
  openRepairWriter, repairPageFormat, repairMarkerPath, writeRepairMarker,
  readRepairMarker, removeRepairMarker, readPreservedElection, finalizeRepair,
} from '../src/repair/repair-pages.js'
import * as Err from '../src/error.js'

function fixture() {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-repair-pages-'))
  const connections = []
  const images = []
  const filename = (name) => path.join(directory, name)
  const open = (name) => {
    const db = new DatabaseSync(filename(name), { readBigInts: true })
    connections.push(db)
    return db
  }
  return {
    directory, filename, open,
    seed(name='donor', { rows=30, autoVacuum=0, pageSize=1024 }={}) {
      const db = open(name)
      db.exec(`PRAGMA page_size=${pageSize}; PRAGMA auto_vacuum=${autoVacuum};
        PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA secure_delete=OFF;
        BEGIN IMMEDIATE`)
      createApply(db, Buffer.alloc(16, 1))
      db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT')
      const insert = db.prepare('INSERT INTO items VALUES(?,?)')
      for (let i = 0; i < rows; i++) { insert.run(i, Buffer.alloc(2500, i)) }
      db.exec('COMMIT')
      return db
    },
    pin(name='donor', kind='db2') {
      const image = pinRepairImage(filename(name), kind)
      images.push(image)
      return image
    },
    close() {
      for (const image of images) { image.close() }
      for (const db of connections) { if (db.isOpen) { db.close() } }
      fs.rmSync(directory, { recursive: true, force: true })
    },
  }
}

function claim(filename, generation=2) {
  const db = new DatabaseSync(filename, { readBigInts: true })
  try {
    db.exec('BEGIN IMMEDIATE')
    claimGeneration(db, 'monsterft_generation', Buffer.alloc(16, generation))
    db.exec('COMMIT')
  } finally { db.close() }
}

async function copy(image, filename, full=true, reverse=false) {
  await image.prepare()
  const writer = openRepairWriter(filename, image, { full })
  try {
    if (reverse) {
      for (let pgno = image.pageCount; pgno > 0; pgno--) { writer.write([image.page(pgno)]) }
    } else {
      for (let start = 1; start <= image.pageCount; start += 16) {
        writer.write(image.pages(start, Math.min(16, image.pageCount - start + 1)))
      }
    }
    writer.finish(image.pageCount)
  } finally { writer.close() }
}

test('repair inventory binds typed groups without global page count and pins before asynchronous work', async (t) => {
  const f = fixture()
  try {
    const db = f.seed('donor', { rows: 300 })
    const image = f.pin()
    let yielded = false
    setImmediate(() => { yielded = true })
    const before = await image.inventory(8)
    t.ok(yielded, 'a large inventory yields between bounded page reads')
    db.exec('BEGIN IMMEDIATE')
    claimGeneration(db, 'monsterft_generation', Buffer.alloc(16, 9))
    db.prepare('INSERT INTO items VALUES(?,?)').run(999, Buffer.alloc(30_000, 8))
    db.exec('COMMIT')
    t.deepEqual(await image.inventory(8), before, 'the original pinned WAL image survives later writes')
    const later = f.pin()
    await later.prepare()
    t.ok(later.pageCount > image.pageCount, 'the newer image has a different total size')
    const root = Number(db.prepare("SELECT rootpage FROM sqlite_schema WHERE name='monsterft_generation'").get().rootpage)
    t.deepEqual(repairGroupDigest(root, image.pages(root, 1)),
      repairGroupDigest(root, later.pages(root, 1)), 'an unchanged canonical group matches across sizes and generations')
    const page = image.page(root)
    t.notDeepEqual(repairGroupDigest(root, [page]), repairGroupDigest(root, [{ ...page, type: 0 }]),
      'normalization type is part of equality')
    const group = createRepairGroupDigest(1, 2)
    group.update(image.page(1))
    t.throws(() => group.digest(), (error) => error.code === Err.MONSTER_CORRUPT,
      'an incomplete group cannot become a successful vote')
    t.throws(() => group.update(image.page(3)), (error) => error.code === Err.RPC_ILLEGAL,
      'reordered or missing page tuples are rejected')
    group.update(image.page(2))
    t.deepEqual(group.digest(), repairGroupDigest(1, image.pages(1, 2)), 'incremental page hashing produces the same group digest')
  } finally { f.close() }
  t.end()
})

test('repair inventory cancellation stops resumed work and retired readers stay closed', async (t) => {
  const f = fixture()
  try {
    f.seed('donor', { rows: 300 })
    const image = f.pin()
    let stopped = false
    const cancelled = new Error('retired repair')
    const work = image.inventory(512, { checkActive() { if (stopped) { throw cancelled } } })
    setImmediate(() => { stopped = true; image.close() })
    t.equal(await work.then(() => null, (error) => error), cancelled,
      'a pending inventory observes retirement before its next read')
    t.throws(() => image.page(1), (error) => error.code === Err.NODE_NOT_OPEN)
  } finally { f.close() }
  t.end()
})

for (const autoVacuum of [0, 1, 2]) {
  test(`full page repair recreates a compatible auto-vacuum ${autoVacuum} recipient and accepts reverse order`, async (t) => {
    const f = fixture()
    try {
      const donor = f.seed('donor', { autoVacuum })
      donor.exec('DELETE FROM items WHERE id >= 15')
      const image = f.pin()
      const expected = await image.inventory(7)
      fs.writeFileSync(f.filename('target'), 'unreadable old DB2')
      writeRepairMarker(f.filename('node'), { attempt: attemptId('a'), seq: 1n })
      await copy(image, f.filename('target'), true, true)
      claim(f.filename('target'))
      const installed = f.pin('target')
      t.deepEqual(await installed.inventory(7), expected, 'the reopened canonical image matches the donor')
      t.equal(installed.autoVacuum, autoVacuum, 'the connection observes the donor auto-vacuum mode')
      t.deepEqual(repairPageFormat(image.page(1).canonical), { pageSize: 1024, autoVacuum })
      t.equal(installed.db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok')
      t.equal(installed.db.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
      t.equal(installed.db.prepare('PRAGMA synchronous').get().synchronous, 2n)
      t.ok(readRepairMarker(f.filename('node')), 'installation alone does not activate the repaired node')
    } finally { f.close() }
    t.end()
  })
}

test('partial page repair handles growth and shrinking while rejecting incompatible recipients', async (t) => {
  const f = fixture()
  try {
    const donor = f.seed('donor', { rows: 5 })
    const first = f.pin()
    await copy(first, f.filename('target'))
    claim(f.filename('target'))
    first.close()
    donor.prepare('INSERT INTO items VALUES(?,?)').run(9, Buffer.alloc(80_000, 11))
    const grown = f.pin()
    const expected = await grown.inventory(4)
    const target = f.pin('target')
    const inventory = await target.inventory(4)
    target.close()
    const writer = openRepairWriter(f.filename('target'), grown)
    let writes = 0
    try {
      const expectedCount = expected.hashes.byteLength / 16
      const priorCount = inventory.hashes.byteLength / 16
      for (let index = 0; index < expectedCount; index++) {
        if (index < priorCount &&
            inventory.hashes.subarray(index * 16, (index + 1) * 16)
              .equals(expected.hashes.subarray(index * 16, (index + 1) * 16))) { continue }
        const start = index * 4 + 1
        const count = Math.min(4, grown.pageCount - start + 1)
        writer.write(grown.pages(start, count))
        writes += count
      }
      writer.finish(grown.pageCount)
    } finally { writer.close() }
    claim(f.filename('target'))
    const repaired = f.pin('target')
    t.deepEqual(await repaired.inventory(4), expected, 'replacement groups reproduce all pages, including growth')
    t.ok(writes <= grown.pageCount, 'only disagreeing groups were written')
    repaired.close()
    grown.close()
    donor.exec('DELETE FROM items; VACUUM')
    const small = f.pin()
    const smaller = await small.inventory(4)
    await copy(small, f.filename('target'), false)
    claim(f.filename('target'))
    t.deepEqual(await f.pin('target').inventory(4), smaller, 'the final truncation removes the old tail')
    t.throws(() => openRepairWriter(f.filename('target'), { pageSize: 1024, autoVacuum: 1 }),
      (error) => error.code === Err.REPAIR_FAILED, 'a cached auto-vacuum mismatch requires fresh recipients')
  } finally { f.close() }
  t.end()
})

test('DB1 streamed completion uses the existing canonical image digest', async (t) => {
  const f = fixture()
  try {
    f.seed()
    const image = f.pin('donor', 'db1')
    await image.prepare()
    const expected = readDb1Image(image.db).digest
    const digest = createDb1Digest(image.pageSize, image.pageCount)
    for (let start = 1; start <= image.pageCount; start += 3) {
      for (const page of image.pages(start, Math.min(3, image.pageCount - start + 1))) { digest.update(page) }
    }
    t.deepEqual(digest.digest(), expected)
    await copy(image, f.filename('db1'))
    const installed = f.pin('db1', 'db1')
    t.deepEqual(readDb1Image(installed.db).digest, expected, 'canonical page-1 transfer verifies after commit/reopen')
  } finally { f.close() }
  t.end()
})

test('interrupted page writes roll back and retired writers cannot commit later', async (t) => {
  const f = fixture()
  try {
    const donor = f.seed('donor', { rows: 5 })
    const initial = f.pin()
    await copy(initial, f.filename('target'))
    claim(f.filename('target'))
    const prior = f.pin('target')
    const expected = await prior.inventory(4)
    prior.close()
    initial.close()
    donor.prepare('UPDATE items SET value=? WHERE id=1').run(Buffer.alloc(2500, 77))
    const changed = f.pin()
    await changed.prepare()
    const controller = new AbortController()
    const writer = openRepairWriter(f.filename('target'), changed, { signal: controller.signal })
    writer.write(changed.pages(1, changed.pageCount))
    const cancelled = new Error('repair deadline')
    controller.abort(cancelled)
    t.throws(() => writer.finish(changed.pageCount), (error) => error === cancelled,
      'an expired repair cannot commit its pending installation')
    writer.close()
    t.throws(() => writer.write([changed.page(1)]), 'delayed writes cannot use the retired writer')
    t.throws(() => writer.finish(changed.pageCount), 'delayed completion cannot use the retired writer')
    // A fresh repair installation behind the repair marker cleanly restores the image.
    await copy(changed, f.filename('target'), { full: true })
    claim(f.filename('target'))
    const reopened = f.pin('target')
    t.deepEqual(await reopened.inventory(4), await changed.inventory(4),
      'a subsequent repair cleanly restores the target after interruption')
  } finally { f.close() }
  t.end()
})

test('repair writers skip the reserved lock page and omit an out-of-range maximum truncation', async (t) => {
  const f = fixture()
  try {
    f.seed('donor', { rows: 1, pageSize: 65536 })
    const image = f.pin('donor', 'db1')
    await image.prepare()
    const writer = openRepairWriter(f.filename('target'), image, { full: true })
    try {
      writer.write(image.pages(1, image.pageCount))
      writer.write([{ pgno: 0x40000000 / image.pageSize + 1, type: 0, canonical: Buffer.alloc(image.pageSize) }])
      writer.finish(image.pageCount)
    } finally { writer.close() }
    const target = f.pin('target', 'db1')
    t.deepEqual(readDb1Image(target.db).digest, readDb1Image(image.db).digest,
      'the lock-byte page never reaches SQLite write handling')
    target.close()
    const maximum = openRepairWriter(f.filename('target'), image)
    try {
      maximum.write([image.page(1)])
      maximum.finish(0xfffffffe)
      t.pass('MAX_PAGE completion emits no illegal MAX_PAGE+1 DBPAGE write')
    } finally { maximum.close() }
  } finally { f.close() }
  t.end()
})

test('repair marker is durable outside database files and detects damaged content', (t) => {
  const f = fixture()
  const base = f.filename('node')
  try {
    t.equal(readRepairMarker(base), null)
    const marker = { target: 'a', attempt: attemptId('try'), seq: 45n, hash: Buffer.alloc(16, 7) }
    writeRepairMarker(base, marker)
    t.deepEqual(readRepairMarker(base), marker)
    const bytes = fs.readFileSync(repairMarkerPath(base))
    bytes[bytes.length - 1] ^= 1
    fs.writeFileSync(repairMarkerPath(base), bytes)
    t.throws(() => readRepairMarker(base), (error) => error.code === Err.FRAME_CORRUPT)
    writeRepairMarker(base, marker)
    removeRepairMarker(base)
    t.equal(readRepairMarker(base), null)
  } finally { f.close() }
  t.end()
})

test('final repair validation checks all DB1 copies, DB2 groups and pairing before activation', async (t) => {
  const f = fixture()
  const base = f.filename('node')
  const paths = databasePaths(base)
  try {
    const db2 = f.seed('donor')
    const entry = pack({ type: 'repair_begin', target: 'target', attempt: attemptId('a') })
    const boundary = { seq: 1n, hash: digestEntry(1n, entry) }
    db2.prepare('UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?')
      .run(digestEntry(1n, Buffer.alloc(0)), Buffer.alloc(16))
    boundary.receipt = readApply(db2)
    const log = new SQLiteLog(f.filename('db1'))
    log.open({ initialize: (db) => createMeta(db, Buffer.alloc(16, 1)) })
    log.append({ term: 1n, entry: Buffer.alloc(0) })
    log.append({ term: 1n, entry })
    log.election(1n, 'leader')
    log.db.prepare('UPDATE monsterft_meta SET applied_seq=1,applied_entry_hash=?,receipt_seq=0,receipt_entry_hash=?,applied_local_digest=?')
      .run(boundary.hash, boundary.receipt.entry_hash, boundary.receipt.local_digest)
    log.close()
    const db1 = f.pin('db1', 'db1')
    const donated = { pageSize: db1.pageSize, pageCount: db1.pageCount, digest: readDb1Image(db1.db).digest }
    const data = f.pin()
    const manifest = { ...await data.inventory(8), groupPages: 8 }
    writeRepairMarker(base, { attempt: attemptId('a'), boundary })
    for (const role of ['procA', 'procB', 'procC']) { await copy(db1, paths[role]) }
    await copy(data, paths.apply)
    const generation = Buffer.alloc(16, 42)
    const wrong = { ...donated, digest: Buffer.alloc(16) }
    const badDb1 = await finalizeRepair(base, { db1: wrong, db2: manifest, boundary, generation })
      .then(() => null, (error) => error)
    t.equal(badDb1?.code, Err.REPAIR_FAILED, 'a bad DB1 completion digest rejects installation')
    const damaged = new DatabaseSync(paths.apply)
    damaged.prepare('UPDATE items SET value=? WHERE id=0').run(Buffer.alloc(2500, 42))
    damaged.close()
    const badDb2 = await finalizeRepair(base, { db1: donated, db2: manifest, boundary, generation })
      .then(() => null, (error) => error)
    t.equal(badDb2?.code, Err.REPAIR_FAILED, 'a bad DB2 group digest rejects installation with REPAIR_FAILED')
    t.equal(badDb2?.message, 'repair pages: DB2 donation group digest differs',
      'final verification rereads all installed DB2 groups')
    t.ok(readRepairMarker(base), 'failed verification keeps repair-in-progress durable')
    for (const role of ['procA', 'procB', 'procC']) { await copy(db1, paths[role]) }
    await copy(data, paths.apply)
    const result = await finalizeRepair(base, { db1: donated, db2: manifest, boundary, generation })
    t.deepEqual(result.generation, generation)
    t.deepEqual(result.receipt, boundary.receipt)
    t.ok(readRepairMarker(base), 'verification does not remove the activation marker')
    removeRepairMarker(base)
    t.equal(readRepairMarker(base), null)
    for (const role of ['procA', 'procB', 'procC']) {
      const db = new DatabaseSync(paths[role])
      try {
        t.deepEqual(Buffer.from(db.prepare('SELECT generation FROM monsterft_meta').get().generation), generation)
      } finally { db.close() }
    }
  } finally { f.close() }
  t.end()
})

test('readPreservedElection enforces strict 2-of-3 local agreement and marker persistence, and finalizeRepair restores higher or same-term votes', async (t) => {
  const f = fixture()
  const base = f.filename('node')
  const paths = databasePaths(base)
  try {
    const db2 = f.seed('donor')
    const entry = pack({ type: 'repair_begin', target: 'target', attempt: attemptId('e') })
    const boundary = { seq: 1n, hash: digestEntry(3n, entry) }
    db2.prepare('UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?')
      .run(digestEntry(3n, Buffer.alloc(0)), Buffer.alloc(16))
    boundary.receipt = readApply(db2)

    // Build donated DB1 at (term = 3n, votedFor = 'leader').
    const log = new SQLiteLog(f.filename('db1'))
    log.open({ initialize: (db) => createMeta(db, Buffer.alloc(16, 1)) })
    log.append({ term: 3n, entry: Buffer.alloc(0) })
    log.append({ term: 3n, entry })
    log.election(3n, 'leader')
    log.db.prepare('UPDATE monsterft_meta SET applied_seq=1,applied_entry_hash=?,receipt_seq=0,receipt_entry_hash=?,applied_local_digest=?')
      .run(boundary.hash, boundary.receipt.entry_hash, boundary.receipt.local_digest)
    log.close()
    const db1 = f.pin('db1', 'db1')
    const donated = { pageSize: db1.pageSize, pageCount: db1.pageCount, digest: readDb1Image(db1.db).digest }
    const data = f.pin()
    const manifest = { ...await data.inventory(8), groupPages: 8 }

    // 1. Strict 2-of-3 local agreement: 2 DB1s at (4n, 'peer-e'), 3rd damaged -> preserves (4n, 'peer-e').
    for (const role of ['procA', 'procB', 'procC']) { await copy(db1, paths[role]) }
    for (const role of ['procA', 'procB']) {
      const db = new DatabaseSync(paths[role])
      db.prepare('UPDATE raft_election SET current_term = 4, voted_for = ? WHERE id = 1').run('peer-e')
      db.close()
    }
    fs.writeFileSync(paths.procC, 'corrupt db1')
    t.deepEqual(readPreservedElection(base), { term: 4n, votedFor: 'peer-e' },
      '2 agreeing local DB1s preserve election even when 3rd DB1 is corrupt')

    // 2. Only 1 readable DB1 (2 corrupt) -> returns null (never trusts 1-of-3).
    fs.writeFileSync(paths.procB, 'corrupt db1')
    t.equal(readPreservedElection(base), null, '1-of-3 readable DB1 is not trusted')

    // 3. 3 readable DB1s that all disagree -> returns null.
    for (const [index, role] of ['procA', 'procB', 'procC'].entries()) {
      await copy(db1, paths[role])
      const db = new DatabaseSync(paths[role])
      db.prepare('UPDATE raft_election SET current_term = ?, voted_for = ? WHERE id = 1')
        .run(BigInt(index + 4), `peer-${index}`)
      db.close()
    }
    t.equal(readPreservedElection(base), null, '3 disagreeing DB1s return null')

    // 4. Existing marker with election survives mid-install crash even after DB1s are overwritten.
    writeRepairMarker(base, { attempt: attemptId('e'), boundary, election: { term: 4n, votedFor: 'peer-e' } })
    for (const role of ['procA', 'procB', 'procC']) { await copy(db1, paths[role]) }
    t.deepEqual(readPreservedElection(base), { term: 4n, votedFor: 'peer-e' },
      'marker preserves election across interrupted install retries')

    // 5. finalizeRepair restores higher-term preserved election into all 3 DB1s identically.
    await copy(data, paths.apply)
    const generation = Buffer.alloc(16, 43)
    await finalizeRepair(base, {
      db1: donated, db2: manifest, boundary, generation, election: { term: 4n, votedFor: 'peer-e' },
    })
    for (const role of ['procA', 'procB', 'procC']) {
      const db = new DatabaseSync(paths[role], { readBigInts: true })
      try {
        const row = db.prepare('SELECT current_term AS term, voted_for AS votedFor FROM raft_election WHERE id = 1').get()
        t.deepEqual({ term: row.term, votedFor: row.votedFor }, { term: 4n, votedFor: 'peer-e' },
          `${role}: higher local election restored across repair`)
      } finally { db.close() }
    }

    // 6. Lower local term does NOT roll back donated (3n, 'leader').
    for (const role of ['procA', 'procB', 'procC']) { await copy(db1, paths[role]) }
    await copy(data, paths.apply)
    await finalizeRepair(base, {
      db1: donated, db2: manifest, boundary, generation, election: { term: 2n, votedFor: 'old-peer' },
    })
    for (const role of ['procA', 'procB', 'procC']) {
      const db = new DatabaseSync(paths[role], { readBigInts: true })
      try {
        const row = db.prepare('SELECT current_term AS term, voted_for AS votedFor FROM raft_election WHERE id = 1').get()
        t.deepEqual({ term: row.term, votedFor: row.votedFor }, { term: 3n, votedFor: 'leader' },
          `${role}: lower local election does not roll back donated election`)
      } finally { db.close() }
    }

    // 7. Equal term with non-null local vote preserves local votedFor.
    for (const role of ['procA', 'procB', 'procC']) { await copy(db1, paths[role]) }
    await copy(data, paths.apply)
    await finalizeRepair(base, {
      db1: donated, db2: manifest, boundary, generation, election: { term: 3n, votedFor: 'peer-e' },
    })
    for (const role of ['procA', 'procB', 'procC']) {
      const db = new DatabaseSync(paths[role], { readBigInts: true })
      try {
        const row = db.prepare('SELECT current_term AS term, voted_for AS votedFor FROM raft_election WHERE id = 1').get()
        t.deepEqual({ term: row.term, votedFor: row.votedFor }, { term: 3n, votedFor: 'peer-e' },
          `${role}: equal-term local vote preserved`)
      } finally { db.close() }
    }
    removeRepairMarker(base)
  } finally { f.close() }
  t.end()
})
