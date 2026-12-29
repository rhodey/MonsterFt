import { attemptId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pack } from 'msgpackr'
import { SQLiteLog, computeElectionHash } from '../src/log.js'
import { createApply, createMeta, claimGeneration, readApply, updateMeta } from '../src/utils.js'
import { databasePaths } from '../src/storage.js'
import { entryHash } from '../src/utilm.js'
import { ZERO_HASH } from '../src/util.js'
import {
  pinRepairImage, repairGroupDigest, createRepairGroupDigest, openDb1LogWriter,
  openRepairWriter, repairPageFormat, repairMarkerPath, writeRepairMarker,
  readRepairMarker, removeRepairMarker, readPreservedElection, finalizeRepair,
} from '../src/repair/repair-pages.js'
import * as Err from '../src/error.js'

function writeLogCopy(srcFilename, dstFilename) {
  const src = new SQLiteLog(srcFilename)
  src.open()
  const writer = openDb1LogWriter(dstFilename)
  try {
    const rows = src.db.prepare(
      'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log ORDER BY seq DESC',
    ).all().map((r) => ({
      seq: r.seq, term: r.term, prevHash: Buffer.from(r.prev_hash),
      entry: Buffer.from(r.entry), entryHash: Buffer.from(r.entry_hash),
    }))
    if (rows.length > 0) { writer.writeBatch(rows) }
    writer.finish()
  } finally { writer.close(); src.close() }
}

function setElection(filename, term, votedFor) {
  const db = new DatabaseSync(filename, { readBigInts: true })
  try {
    db.prepare('UPDATE raft_election SET current_term = ?, voted_for = ?, row_hash = ? WHERE id = 1')
      .run(term, votedFor, computeElectionHash({ current_term: term, voted_for: votedFor }))
  } finally { db.close() }
}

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

test('openDb1LogWriter streams descending raft_log rows into a fresh DB1', (t) => {
  const f = fixture()
  try {
    const log = new SQLiteLog(f.filename('src-db1'))
    log.open({ initialize: (db) => createMeta(db, Buffer.alloc(16, 1)) })
    log.append({ term: 1n, entry: Buffer.alloc(0) })
    log.append({ term: 1n, entry: Buffer.from('one') })
    log.append({ term: 2n, entry: Buffer.from('two') })
    log.close()
    writeLogCopy(f.filename('src-db1'), f.filename('dst-db1'))
    const installed = new SQLiteLog(f.filename('dst-db1'))
    installed.open()
    try {
      t.equal(installed.seq, 2n)
      t.equal(installed.term, 2n)
      t.deepEqual(installed.get(1n).entry, Buffer.from('one'))
      t.deepEqual(installed.get(2n).entry, Buffer.from('two'))
    } finally { installed.close() }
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
    const image = f.pin('donor', 'db2')
    await image.prepare()
    const expected = await image.inventory(8)
    const writer = openRepairWriter(f.filename('target'), image, { full: true })
    try {
      writer.write(image.pages(1, image.pageCount))
      writer.write([{ pgno: 0x40000000 / image.pageSize + 1, type: 0, canonical: Buffer.alloc(image.pageSize) }])
      writer.finish(image.pageCount)
    } finally { writer.close() }
    claim(f.filename('target'))
    const target = f.pin('target', 'db2')
    t.deepEqual(await target.inventory(8), expected,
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

test('final repair validation checks both DB1 copies, DB2 groups and pairing before activation', async (t) => {
  const f = fixture()
  const base = f.filename('node')
  const paths = databasePaths(base)
  try {
    const db2 = f.seed('donor')
    const setupHash = entryHash(0n, 1n, ZERO_HASH, Buffer.alloc(0))
    const entry = pack({ type: 'repair_begin', target: 'target', attempt: attemptId('a') })
    const boundaryHash = entryHash(1n, 1n, setupHash, entry)
    const boundary = { seq: 1n, term: 1n, hash: boundaryHash }
    db2.prepare('UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?')
      .run(setupHash, Buffer.alloc(16))
    boundary.receipt = readApply(db2)
    const log = new SQLiteLog(f.filename('db1'))
    log.open({ initialize: (db) => createMeta(db, Buffer.alloc(16, 1)) })
    log.append({ term: 1n, entry: Buffer.alloc(0) })
    log.append({ term: 1n, entry })
    log.election(1n, 'leader')
    updateMeta(log.db, {
      applied_seq: 1n, applied_entry_hash: boundary.hash,
      receipt_seq: 0n, receipt_entry_hash: boundary.receipt.entry_hash,
      applied_local_digest: boundary.receipt.local_digest,
    })
    log.close()
    const data = f.pin()
    const manifest = { ...await data.inventory(8), groupPages: 8 }
    writeRepairMarker(base, { attempt: attemptId('a'), boundary })
    for (const role of ['procA', 'procB']) { writeLogCopy(f.filename('db1'), paths[role]) }
    await copy(data, paths.apply)
    const generation = Buffer.alloc(16, 42)
    const damaged = new DatabaseSync(paths.apply)
    damaged.prepare('UPDATE items SET value=? WHERE id=0').run(Buffer.alloc(2500, 42))
    damaged.close()
    const badDb2 = await finalizeRepair(base, { db2: manifest, boundary, generation })
      .then(() => null, (error) => error)
    t.equal(badDb2?.code, Err.REPAIR_FAILED, 'a bad DB2 group digest rejects installation with REPAIR_FAILED')
    t.equal(badDb2?.message, 'repair pages: DB2 donation group digest differs',
      'final verification rereads all installed DB2 groups')
    t.ok(readRepairMarker(base), 'failed verification keeps repair-in-progress durable')
    for (const role of ['procA', 'procB']) { writeLogCopy(f.filename('db1'), paths[role]) }
    await copy(data, paths.apply)
    const result = await finalizeRepair(base, { db2: manifest, boundary, generation })
    t.deepEqual(result.generation, generation)
    t.deepEqual(result.receipt, boundary.receipt)
    t.ok(readRepairMarker(base), 'verification does not remove the activation marker')
    removeRepairMarker(base)
    t.equal(readRepairMarker(base), null)
    for (const role of ['procA', 'procB']) {
      const db = new DatabaseSync(paths[role])
      try {
        t.deepEqual(Buffer.from(db.prepare('SELECT generation FROM monsterft_meta').get().generation), generation)
      } finally { db.close() }
    }
  } finally { f.close() }
  t.end()
})

test('readPreservedElection safely merges 2-Proc elections and finalizeRepair restores higher or conflicting votes', async (t) => {
  const f = fixture()
  const base = f.filename('node')
  const paths = databasePaths(base)
  try {
    const db2 = f.seed('donor')
    const setupHash = entryHash(0n, 3n, ZERO_HASH, Buffer.alloc(0))
    const entry = pack({ type: 'repair_begin', target: 'target', attempt: attemptId('e') })
    const boundaryHash = entryHash(1n, 3n, setupHash, entry)
    const boundary = { seq: 1n, term: 3n, hash: boundaryHash }
    db2.prepare('UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?')
      .run(setupHash, Buffer.alloc(16))
    boundary.receipt = readApply(db2)

    const log = new SQLiteLog(f.filename('db1'))
    log.open({ initialize: (db) => createMeta(db, Buffer.alloc(16, 1)) })
    log.append({ term: 3n, entry: Buffer.alloc(0) })
    log.append({ term: 3n, entry })
    log.election(3n, 'leader')
    updateMeta(log.db, {
      applied_seq: 1n, applied_entry_hash: boundary.hash,
      receipt_seq: 0n, receipt_entry_hash: boundary.receipt.entry_hash,
      applied_local_digest: boundary.receipt.local_digest,
    })
    log.close()
    const data = f.pin()
    const manifest = { ...await data.inventory(8), groupPages: 8 }

    // 1. Single surviving verified DB1 preserves its election when peer DB1 is corrupt.
    for (const role of ['procA', 'procB']) { writeLogCopy(f.filename('db1'), paths[role]) }
    setElection(paths.procA, 4n, 'peer-e')
    fs.writeFileSync(paths.procB, 'corrupt db1')
    t.deepEqual(readPreservedElection(base), { term: 4n, votedFor: 'peer-e' },
      'verified surviving DB1 preserves election when the other DB1 is corrupt')

    // 2. Both DB1s unreadable -> returns null.
    fs.writeFileSync(paths.procA, 'corrupt db1')
    t.equal(readPreservedElection(base), null, 'two unreadable DB1s return null')

    // 3. Same-term conflicting non-null votes -> bumps term + 1n with null vote.
    for (const role of ['procA', 'procB']) { writeLogCopy(f.filename('db1'), paths[role]) }
    setElection(paths.procA, 4n, 'peer-a')
    setElection(paths.procB, 4n, 'peer-b')
    t.deepEqual(readPreservedElection(base), { term: 5n, votedFor: null },
      'same-term conflicting votes advance term so Raft cannot double-vote')

    // 4. Existing marker with election survives mid-install crash even after DB1s are overwritten.
    writeRepairMarker(base, { attempt: attemptId('e'), boundary, election: { term: 4n, votedFor: 'peer-e' } })
    for (const role of ['procA', 'procB']) { writeLogCopy(f.filename('db1'), paths[role]) }
    t.deepEqual(readPreservedElection(base), { term: 4n, votedFor: 'peer-e' },
      'marker preserves election across interrupted install retries')

    // 5. finalizeRepair restores higher-term preserved election into both DB1s identically.
    await copy(data, paths.apply)
    const generation = Buffer.alloc(16, 43)
    await finalizeRepair(base, {
      db2: manifest, boundary, generation, election: { term: 4n, votedFor: 'peer-e' },
    })
    for (const role of ['procA', 'procB']) {
      const db = new DatabaseSync(paths[role], { readBigInts: true })
      try {
        const row = db.prepare('SELECT current_term AS term, voted_for AS votedFor FROM raft_election WHERE id = 1').get()
        t.deepEqual({ term: row.term, votedFor: row.votedFor }, { term: 4n, votedFor: 'peer-e' },
          `${role}: higher local election restored across repair`)
      } finally { db.close() }
    }

    // 6. Lower local term does NOT roll back donated (3n, null).
    for (const role of ['procA', 'procB']) { writeLogCopy(f.filename('db1'), paths[role]) }
    await copy(data, paths.apply)
    await finalizeRepair(base, {
      db2: manifest, boundary, generation, election: { term: 2n, votedFor: 'old-peer' },
    })
    for (const role of ['procA', 'procB']) {
      const db = new DatabaseSync(paths[role], { readBigInts: true })
      try {
        const row = db.prepare('SELECT current_term AS term, voted_for AS votedFor FROM raft_election WHERE id = 1').get()
        t.deepEqual({ term: row.term, votedFor: row.votedFor }, { term: 3n, votedFor: null },
          `${role}: lower local election does not roll back boundary term`)
      } finally { db.close() }
    }

    // 7. Equal term with non-null local vote preserves local votedFor.
    for (const role of ['procA', 'procB']) { writeLogCopy(f.filename('db1'), paths[role]) }
    await copy(data, paths.apply)
    await finalizeRepair(base, {
      db2: manifest, boundary, generation, election: { term: 3n, votedFor: 'peer-e' },
    })
    for (const role of ['procA', 'procB']) {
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

test('targetInventory isolates single-group read corruption while strict inventory fails', async (t) => {
  const f = fixture()
  try {
    f.seed('target', { rows: 40 })
    const image = f.pin('target')
    const strict = await image.inventory(4)
    const groupCount = strict.hashes.byteLength / 16
    t.ok(groupCount >= 3, 'fixture spans multiple groups')

    const realPage = image.page
    const badPgno = 5 // first page of group 1 (pages 5..8)
    image.page = (pgno) => {
      if (pgno === badPgno) {
        throw new Err.ErrorWithCode('injected EIO', Err.SQLITE_ERROR, 10)
      }
      return realPage(pgno)
    }

    await image.inventory(4).then(
      () => t.fail('strict inventory must reject unreadable page'),
      (err) => t.equal(err.sqlCode, 10, 'strict inventory throws corruption error'),
    )
    const lenient = await image.targetInventory(4)
    t.equal(lenient.pageCount, strict.pageCount)
    t.equal(lenient.hashes.length, groupCount)
    for (let i = 0; i < groupCount; i++) {
      if (i === 1) {
        t.equal(lenient.hashes[i], null, 'unreadable group marked null')
      } else {
        t.deepEqual(
          lenient.hashes[i],
          strict.hashes.subarray(i * 16, (i + 1) * 16),
          `group ${i} hash matches strict inventory`,
        )
      }
    }

    // Non-corruption errors still abort targetInventory.
    image.page = (pgno) => {
      if (pgno === badPgno) {
        throw new Err.ErrorWithCode('non-corruption busy', Err.SQLITE_ERROR, 5)
      }
      return realPage(pgno)
    }
    await image.targetInventory(4).then(
      () => t.fail('targetInventory must rethrow non-corruption error'),
      (err) => t.equal(err.sqlCode, 5, 'non-corruption error propagated'),
    )
  } finally { f.close() }
  t.end()
})
