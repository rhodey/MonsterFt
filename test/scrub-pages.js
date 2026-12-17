import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { createApply, claimGeneration } from '../src/utils.js'
import { readGeneration } from '../src/generation.js'
import { readDb2Image, readDb2Range } from '../src/dbpage.js'
import { hash } from '../src/util.js'
import * as Err from '../src/error.js'

function fixture() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-scrub-pages-'))
  const connections = []
  const filename = (name) => path.join(dir, name)
  const open = (name, options={}) => {
    const db = new DatabaseSync(name === ':memory:' ? name : filename(name),
      { readBigInts: true, ...options })
    connections.push(db)
    return db
  }
  return {
    filename, open,
    seed(name='db', generation=1) {
      const db = open(name)
      db.exec(`PRAGMA page_size=1024; PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL; PRAGMA secure_delete=OFF; BEGIN IMMEDIATE`)
      createApply(db, Buffer.alloc(16, generation))
      db.exec(`CREATE TABLE a(id INTEGER PRIMARY KEY, value BLOB);
        CREATE TABLE b(id INTEGER PRIMARY KEY, value BLOB);
        INSERT INTO a VALUES(1,zeroblob(200)); INSERT INTO b VALUES(1,zeroblob(200));
        CREATE TABLE bulk(id INTEGER PRIMARY KEY, value BLOB)`)
      const insert = db.prepare('INSERT INTO bulk VALUES(?, ?)')
      for (let i = 0; i < 100; i++) { insert.run(i, Buffer.alloc(2000, i)) }
      db.exec('DELETE FROM bulk WHERE id >= 20; COMMIT')
      return db
    },
    close() {
      for (const db of connections) { if (db.isOpen) { db.close() } }
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

const root = (db, name) => Number(db.prepare('SELECT rootpage FROM sqlite_schema WHERE name=?').get(name).rootpage)
const pageCount = (db) => Number(db.prepare('PRAGMA page_count').get().page_count)
const step = (db, start, count=1) => ({ start, count, cycleEnd: Math.max(pageCount(db), start + count - 1) })
function range(db, selection, schema='main') {
  db.exec('BEGIN')
  try { return readDb2Range(db, selection, schema) }
  finally { db.exec('ROLLBACK') }
}
function image(db) {
  db.exec('BEGIN')
  try {
    const result = readDb2Image(db)
    return { ...result, pages: [...result.pages()] }
  } finally { db.exec('ROLLBACK') }
}

// Keep SQLite's actual schema and pager, while inspecting or changing only the
// DBPAGE responses. SQL reads of application tables are never needed by a scrub.
function observed(db, visits, transform=(pgno, bytes) => bytes) {
  return {
    get isTransaction() { return db.isTransaction },
    prepare(sql) {
      if (/integrity_check|quick_check/i.test(sql)) { throw new Error('scrub ran a full integrity scan') }
      if (/\bmonsterft_meta_apply\b/i.test(sql)) { throw new Error('scrub queried the receipt separately') }
      const statement = db.prepare(sql)
      if (!sql.includes('sqlite_dbpage')) { return statement }
      return {
        get(schema, pgno) {
          visits.push(pgno)
          const result = statement.get(schema, pgno)
          return result && { data: transform(pgno, Buffer.from(result.data)) }
        },
      }
    },
  }
}

test('DB2 scrub hashes receipt contents only when their page is selected', (t) => {
  const f = fixture()
  try {
    const db = f.seed()
    const selected = step(db, root(db, 'a'))
    t.throws(() => readDb2Range(db, selected), (err) => err.code === Err.MONSTER_ILLEGAL,
      'scrub requires a caller-owned transaction')
    const before = range(db, selected)
    db.prepare('UPDATE b SET value=?').run(Buffer.alloc(200, 7))
    t.deepEqual(range(db, selected), before, 'a different active page is outside this step')
    db.prepare('UPDATE a SET value=?').run(Buffer.alloc(200, 8))
    t.notDeepEqual(range(db, selected).digest, before.digest, 'selected data changes are detected')
    const after = range(db, selected)
    const receiptRange = step(db, root(db, 'monsterft_meta_apply'))
    const receiptBefore = range(db, receiptRange)
    db.prepare('UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?')
      .run(Buffer.alloc(16, 9), Buffer.alloc(16, 10))
    t.deepEqual(range(db, selected).digest, after.digest,
      'receipt changes outside the selected range do not change its hash')
    t.notDeepEqual(range(db, receiptRange).digest, receiptBefore.digest,
      'the receipt page participates like any other selected page')
    t.notDeepEqual(range(db, { ...selected, cycleEnd: selected.cycleEnd + 1 }).digest,
      range(db, selected).digest, 'the fixed cycle boundary is bound')
  } finally { f.close() }
  t.end()
})

test('DB2 scrub reads selected pages and classification metadata without a full scan', (t) => {
  const f = fixture()
  try {
    const db = f.seed()
    const selected = step(db, root(db, 'a'))
    const generation = readGeneration(db).root
    const allowed = new Set([1, generation, selected.start])
    let trunk = Buffer.from(db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno=1').get().data).readUInt32BE(32)
    while (trunk) {
      allowed.add(trunk)
      trunk = Buffer.from(db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno=?').get(trunk).data).readUInt32BE(0)
    }
    const visits = []
    db.exec('BEGIN')
    const actual = readDb2Range(observed(db, visits), selected)
    db.exec('ROLLBACK')
    t.deepEqual(actual, range(db, selected))
    t.ok(visits.every((pgno) => allowed.has(pgno)), 'only selected, header, generation and freelist trunk pages are read')
    t.ok(visits.length < pageCount(db) / 10, 'a one-page step does not traverse all active/free-leaf pages')
  } finally { f.close() }
  t.end()
})

test('DB2 scrub normalizes generation, header counters and whole freelist leaves', (t) => {
  const f = fixture()
  try {
    const db = f.seed()
    const snapshot = image(db)
    const leaf = snapshot.pages.find((page) => page.type === 3).pgno
    const selected = step(db, 1, pageCount(db))
    const before = range(db, selected)
    for (let generation = 2; generation <= 9; generation++) {
      db.exec('BEGIN IMMEDIATE')
      claimGeneration(db, 'monsterft_generation', Buffer.alloc(16, generation))
      db.exec('COMMIT')
      if (generation % 2 === 0) { db.exec('PRAGMA wal_checkpoint(TRUNCATE)') }
    }
    t.deepEqual(range(db, selected).digest, before.digest, 'unequal local claim/checkpoint counts preserve the canonical range')
    const visits = []
    db.exec('BEGIN')
    const changed = readDb2Range(observed(db, visits, (pgno, bytes) => {
      if (pgno === 1) { bytes.fill(0x55, 24, 28); bytes.fill(0x77, 92, 96) }
      if (pgno === leaf) { bytes.fill(0x88) }
      return bytes
    }), selected)
    const changedVersion = readDb2Range(observed(db, [], (pgno, bytes) => {
      if (pgno === 1) { bytes[99] ^= 1 }
      return bytes
    }), selected)
    db.exec('ROLLBACK')
    t.deepEqual(changed.digest, before.digest, 'only the agreed counter fields and free-leaf bytes are masked')
    t.notDeepEqual(changedVersion.digest, before.digest,
      'writer-version bytes participate in page hashing without a version guard')
    t.ok(visits.includes(leaf), 'free-leaf page is read from disk while hashing its zero template')
  } finally { f.close() }
  t.end()
})

test('DB2 scrub detects page classification disagreement even for zero page bytes', (t) => {
  const f = fixture()
  try {
    const db = f.seed()
    const header = Buffer.from(db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno=1').get().data)
    const trunk = header.readUInt32BE(32)
    const trunkData = Buffer.from(db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno=?').get(trunk).data)
    const leaf = trunkData.readUInt32BE(8)
    const selected = step(db, leaf)
    const before = range(db, selected)
    const visits = []
    db.exec('BEGIN')
    t.deepEqual(readDb2Range(observed(db, visits), selected), before,
      'reading a FREE_LEAF page preserves its zero canonical hash')
    db.exec('ROLLBACK')
    t.ok(visits.includes(leaf), 'scrub reads FREE_LEAF page from disk to surface media IOERR')
    db.exec('BEGIN')
    t.throws(() => readDb2Range(observed(db, [], (pgno, bytes) => {
      if (pgno === leaf) {
        throw Object.assign(new Error('disk I/O error'), { code: 'ERR_SQLITE_ERROR', errcode: 10 })
      }
      return bytes
    }), selected), (err) => err.errcode === 10, 'IOERR on a FREE_LEAF page surfaces during scrub')
    db.exec('ROLLBACK')
    db.exec('BEGIN')
    const different = readDb2Range(observed(db, [], (pgno, bytes) => {
      if (pgno === 1) { bytes.writeUInt32BE(bytes.readUInt32BE(36) - 1, 36) }
      if (pgno === trunk) {
        const count = bytes.readUInt32BE(4)
        bytes.copyWithin(8, 12, 8 + count * 4)
        bytes.writeUInt32BE(count - 1, 4)
      }
      if (pgno === leaf) { bytes.fill(0) }
      return bytes
    }), selected)
    db.exec('ROLLBACK')
    t.notDeepEqual(different.digest, before.digest, 'a page reclassified as ordinary cannot match the free-leaf tuple')
    db.exec('BEGIN')
    t.throws(() => readDb2Range(observed(db, [], (pgno, bytes) => {
      if (pgno === trunk) { bytes.writeUInt32BE(trunk, 0) }
      return bytes
    }), selected), (err) => err.code === Err.MONSTER_CORRUPT, 'cyclic allocation metadata is rejected')
    db.exec('ROLLBACK')
  } finally { f.close() }
  t.end()
})

test('DB2 scrub encodes every selected page beyond a truncated image as missing', (t) => {
  const f = fixture()
  try {
    const db = f.seed()
    const snapshot = image(db)
    const selected = step(db, snapshot.pageCount, 3)
    const result = range(db, selected)
    const dimensions = Buffer.alloc(20)
    for (const [index, value] of [snapshot.pageSize, result.pageCount,
      selected.start, selected.count, selected.cycleEnd].entries()) {
      dimensions.writeUInt32BE(value, index * 4)
    }
    const pages = [snapshot.pages.at(-1),
      { pgno: selected.start + 1, type: 4, canonical: Buffer.alloc(snapshot.pageSize) },
      { pgno: selected.start + 2, type: 4, canonical: Buffer.alloc(snapshot.pageSize) }]
    const tuples = pages.flatMap((page) => {
      const identity = Buffer.alloc(5)
      identity.writeUInt32BE(page.pgno)
      identity[4] = page.type
      return [identity, page.canonical]
    })
    t.deepEqual(result.digest, hash(Buffer.concat([
      Buffer.from('monsterft:db2:scrub:v1\0'), dimensions, ...tuples,
    ])), 'missing pages participate in the ordered multi-page hash with their own type')
    t.notDeepEqual(result.digest, range(db, { ...selected, count: 1 }).digest,
      'missing pages are never silently dropped from the selection')
    const unchanged = step(db, root(db, 'a'))
    const prior = range(db, unchanged)
    db.exec('INSERT INTO bulk VALUES(1000,zeroblob(400000))')
    t.notDeepEqual(range(db, unchanged).digest, prior.digest,
      'actual page-count growth participates even when the selected page is unchanged')
  } finally { f.close() }
  t.end()
})

test('DB2 scrub stays on its transaction snapshot and reads the requested attached schema', (t) => {
  const f = fixture()
  try {
    const writer = f.seed()
    const selected = step(writer, root(writer, 'a'))
    const reader = f.open('db', { readOnly: true })
    reader.exec('BEGIN')
    const before = readDb2Range(reader, selected)
    writer.prepare('UPDATE a SET value=?').run(Buffer.alloc(200, 15))
    t.deepEqual(readDb2Range(reader, selected), before, 'later WAL writes do not change an existing read transaction')
    reader.exec('ROLLBACK')
    const after = range(reader, selected)
    t.notDeepEqual(after.digest, before.digest, 'a fresh transaction sees the changed range')
    const attached = f.open(':memory:')
    attached.prepare('ATTACH DATABASE ? AS donor').run(f.filename('db'))
    t.deepEqual(range(attached, selected, 'donor'), after, 'generation and page reads use the attached schema')
    t.equal(writer.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
    t.equal(writer.prepare('PRAGMA synchronous').get().synchronous, 2n)
  } finally { f.close() }
  t.end()
})

test('DB2 scrub validates range bounds and rejects generation root listed on freelist', (t) => {
  const f = fixture()
  try {
    const db = f.seed()
    for (const bad of [
      { start: 0, count: 1, cycleEnd: 1 },
      { start: 1, count: 0, cycleEnd: 1 },
      { start: 2, count: 2, cycleEnd: 2 },
      { start: 1, count: 1, cycleEnd: 0xffffffff },
    ]) {
      t.throws(() => range(db, bad), (err) => err.code === Err.MONSTER_ILLEGAL,
        `invalid scrub range ${JSON.stringify(bad)} is rejected`)
    }
    const genRoot = readGeneration(db).root
    const header = Buffer.from(db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno=1').get().data)
    const trunk = header.readUInt32BE(32)
    t.ok(trunk > 1, 'seeded DB2 has a freelist trunk')
    const selected = step(db, genRoot, 1)
    db.exec('BEGIN')
    try {
      t.throws(() => readDb2Range(observed(db, [], (pgno, bytes) => {
        if (pgno === trunk) {
          const copy = Buffer.from(bytes)
          copy.writeUInt32BE(genRoot, 8)
          return copy
        }
        return bytes
      }), selected), (err) => err.code === Err.MONSTER_CORRUPT,
      'generation root listed as freelist leaf is rejected during scrub')
    } finally { db.exec('ROLLBACK') }
  } finally { f.close() }
  t.end()
})
