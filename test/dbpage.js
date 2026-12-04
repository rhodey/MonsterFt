import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { readDb1Image, writeDb1Image } from '../src/dbpage.js'
import { collectDb1Image } from './fixtures/dbpage-image.js'
import { hash } from '../src/util.js'
import * as Err from '../src/error.js'

function fixture() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-dbpage-'))
  const connections = []
  const open = (filename, options={}) => {
    const db = new DatabaseSync(filename, { readBigInts: true, ...options })
    connections.push(db)
    return db
  }
  return {
    path: (name) => path.join(dir, name),
    open,
    seed(name, rows=8, pageSize=1024, table='items') {
      const filename = path.join(dir, name)
      const db = open(filename)
      db.exec(`PRAGMA page_size=${pageSize}; PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0;
        PRAGMA secure_delete=OFF;
        CREATE TABLE generation(id INTEGER PRIMARY KEY, generation BLOB NOT NULL);
        INSERT INTO generation VALUES(1,zeroblob(16));
        CREATE TABLE ${table}(id INTEGER PRIMARY KEY, value BLOB);
        CREATE INDEX item_size ON ${table}(length(value));
        CREATE TABLE scratch(value BLOB); BEGIN IMMEDIATE;`)
      const insert = db.prepare(`INSERT INTO ${table} VALUES(?, ?)`)
      for (let i = 0; i < rows; i++) { insert.run(i, Buffer.alloc(100 + i % 7 * 300, i)) }
      const scratch = db.prepare('INSERT INTO scratch VALUES(?)')
      for (let i = 0; i < 16; i++) { scratch.run(Buffer.alloc(6000, 0x70 + i)) }
      db.exec('DELETE FROM scratch; COMMIT')
      return db
    },
    controller(filename) {
      const db = open(':memory:', { defensive: false })
      db.prepare('ATTACH DATABASE ? AS repair').run(filename)
      db.exec('PRAGMA repair.journal_mode=WAL; PRAGMA repair.synchronous=FULL; ' +
        'PRAGMA repair.wal_autocheckpoint=0; PRAGMA repair.cache_size=5;')
      return db
    },
    cleanup() {
      for (const db of connections) {
        if (db.isOpen) { db.close() }
      }
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

function image(db, schema='main') {
  db.exec('BEGIN')
  try { return collectDb1Image(db, schema) }
  finally { if (db.isTransaction) { db.exec('ROLLBACK') } }
}

function writePages(f, filename, pages) {
  const controller = f.controller(filename)
  controller.exec('BEGIN IMMEDIATE')
  const insert = controller.prepare(
    'INSERT INTO main.sqlite_dbpage(pgno,data,schema) VALUES(?,?,?)',
  )
  for (const [pgno, bytes] of pages) { insert.run(pgno, bytes, 'repair') }
  controller.exec('COMMIT')
  controller.close()
}

test('DB1 page manifest pins WAL content and binds complete typed page tuples', (t) => {
  const f = fixture()
  try {
    const writer = f.seed('source')
    const reader = f.open(f.path('source'), { readOnly: true })
    t.throws(() => readDb1Image(reader), (err) => err.code === Err.MONSTER_ILLEGAL,
      'page comparison requires a caller-owned transaction')
    reader.exec('BEGIN')
    const before = readDb1Image(reader)
    const pages = [...before.pages()]
    t.equal(before.pageCount, pages.length, 'the manifest covers every pager page')
    t.deepEqual(pages.map((p) => p.pgno),
      Array.from({ length: before.pageCount }, (_, i) => i + 1), 'page identities are ordered')
    const dimensions = Buffer.alloc(8)
    dimensions.writeUInt32BE(before.pageSize, 0)
    dimensions.writeUInt32BE(before.pageCount, 4)
    const tuples = pages.flatMap((page) => {
      const identity = Buffer.alloc(5)
      identity.writeUInt32BE(page.pgno)
      identity[4] = page.type
      return [identity, page.canonical]
    })
    const encoded = Buffer.concat([
      Buffer.from('monsterft:db1:canonical:v1\0'), dimensions, ...tuples,
    ])
    t.deepEqual(before.digest, hash(encoded), 'version, DB1 identity, dimensions, types and bytes are bound')
    writer.prepare('UPDATE items SET value=? WHERE id=1').run(Buffer.from('later WAL content'))
    t.deepEqual(readDb1Image(reader).digest, before.digest, 'a pinned read remains at its earlier WAL snapshot')
    t.deepEqual([...before.pages()], pages, 'repeated page passes read the same pinned snapshot')
    reader.exec('ROLLBACK')
    t.throws(() => [...before.pages()], (err) => err.code === Err.MONSTER_ILLEGAL,
      'streaming pages requires keeping the donor transaction open')
    t.notDeepEqual(image(reader).digest, before.digest, 'a fresh snapshot observes later committed pages')
    const committed = image(reader)
    writer.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    t.deepEqual(image(reader).digest, committed.digest, 'WAL checkpointing preserves the canonical pager view')
    t.equal(writer.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
    t.equal(writer.prepare('PRAGMA synchronous').get().synchronous, 2n)
  } finally { f.cleanup() }
  t.end()
})

test('streamed installation rereads its pinned donor after later writes change allocation', (t) => {
  const f = fixture()
  try {
    const writer = f.seed('donor')
    f.seed('target', 1, 1024, 'old_items').close()
    const reader = f.open(f.path('donor'), { readOnly: true })
    reader.exec('BEGIN')
    const donor = readDb1Image(reader)
    const expectedRows = reader.prepare('SELECT id, value FROM items ORDER BY id').all()
    const freeBefore = Number(reader.prepare('PRAGMA freelist_count').get().freelist_count)

    writer.exec('BEGIN IMMEDIATE')
    writer.prepare('UPDATE items SET value=? WHERE id=1').run(Buffer.from('newer donor value'))
    const insert = writer.prepare('INSERT INTO items VALUES(?, ?)')
    for (let id = 8; id < 100; id++) { insert.run(id, Buffer.alloc(6000, id)) }
    writer.exec('COMMIT')
    const newer = image(writer)
    t.notDeepEqual(newer.digest, donor.digest, 'the donor file advances after the initial hash')
    t.ok(newer.pageCount > donor.pageCount, 'later writes exhaust free space and grow the live donor')
    t.ok(freeBefore > Number(writer.prepare('PRAGMA freelist_count').get().freelist_count),
      'the later transaction changes which pages are free')

    const controller = f.controller(f.path('target'))
    controller.exec('BEGIN IMMEDIATE')
    writeDb1Image(controller, donor)
    controller.exec('COMMIT')
    controller.close()
    reader.exec('ROLLBACK')

    const reopened = f.open(f.path('target'))
    const installed = image(reopened)
    t.deepEqual(installed.digest, donor.digest, 'copy and readback both use the original donor snapshot')
    t.equal(installed.pageCount, donor.pageCount, 'newer donor pages are not copied')
    t.deepEqual(reopened.prepare('SELECT id, value FROM items ORDER BY id').all(), expectedRows,
      'the installed database contains only the rows authorized by the initial hash')
  } finally { f.cleanup() }
  t.end()
})

test('DB1 canonicalization masks only both header counters and complete validated free leaves', (t) => {
  const f = fixture()
  try {
    const db = f.seed('source')
    const before = image(db)
    const header = before.pages[0]
    const masked = Buffer.from(header.raw)
    masked.fill(0, 24, 28)
    masked.fill(0, 92, 96)
    t.equal(header.type, 1)
    t.deepEqual(header.canonical, masked, 'no other header byte is excluded')
    const leaves = before.pages.filter((page) => page.type === 3)
    t.ok(leaves.length > 1, 'the fixture has multiple freelist leaves')
    t.ok(leaves.every((page) => page.canonical.equals(Buffer.alloc(before.pageSize))),
      'each free leaf is normalized in full')
    t.ok(before.pages.filter((page) => page.type === 0).every((page) => page.canonical.equals(page.raw)),
      'ordinary pages, including freelist trunks, are unchanged')
    db.close()
    writePages(f, f.path('source'), [[leaves[0].pgno, Buffer.alloc(before.pageSize, 0xa9)]])
    const changed = f.open(f.path('source'))
    const after = image(changed)
    t.notDeepEqual(after.pages[leaves[0].pgno - 1].raw, leaves[0].raw, 'unused leaf bytes really differ')
    t.deepEqual(after.digest, before.digest, 'unused leaf content does not create false disagreement')
    changed.exec('PRAGMA user_version=19')
    t.notDeepEqual(image(changed).digest, before.digest, 'an unmasked header field still changes agreement')
    const generationBefore = image(changed)
    changed.prepare('UPDATE generation SET generation=?').run(Buffer.alloc(16, 9))
    t.notDeepEqual(image(changed).digest, generationBefore.digest, 'DB1 generation is fully compared')
  } finally { f.cleanup() }
  t.end()
})

test('attached DBPAGE installation grows and truncates images across schema changes in WAL/FULL', (t) => {
  for (const [sourceRows, targetRows, pageSize] of [[180, 1, 1024], [1, 180, 1024], [9, 1, 65536]]) {
    const f = fixture()
    try {
      const donor = f.seed('donor', sourceRows, pageSize)
      const target = f.seed('target', targetRows, pageSize, 'old_items')
      donor.exec('BEGIN')
      const expected = readDb1Image(donor)
      const old = image(target)
      target.close()
      const controller = f.controller(f.path('target'))
      controller.exec('BEGIN IMMEDIATE')
      t.deepEqual(readDb1Image(controller, 'repair').digest, old.digest,
        'the attached target can be independently validated before replacement')
      writeDb1Image(controller, expected)
      t.ok(controller.isTransaction, 'the caller still owns commit or rollback')
      controller.exec('COMMIT')
      controller.close()
      donor.exec('ROLLBACK')
      const reopened = f.open(f.path('target'))
      const installed = image(reopened)
      t.deepEqual(installed.digest, expected.digest, 'the reopened complete canonical image matches the donor')
      t.equal(installed.pageCount, expected.pageCount, 'installation sets the exact donor page count')
      t.equal(reopened.prepare('SELECT count(*) AS n FROM items').get().n, BigInt(sourceRows),
        'SQL observes the donor schema and contents')
      t.throws(() => reopened.prepare('SELECT * FROM old_items'), /no such table/,
        'old schema entries do not survive replacement')
      t.equal(reopened.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
      t.equal(reopened.prepare('PRAGMA synchronous').get().synchronous, 2n)
      reopened.exec('CREATE TABLE continued(id INTEGER PRIMARY KEY); INSERT INTO continued VALUES(1)')
      t.equal(reopened.prepare('SELECT id FROM continued').get().id, 1n, 'ordinary SQL continues after reopening')
    } finally { f.cleanup() }
  }
  t.end()
})

test('DBPAGE partial installation and final truncation both roll back with their transaction', (t) => {
  for (const failure of ['partial', 'readback', 'after-truncation']) {
    const f = fixture()
    try {
      const donor = f.seed('donor', 1)
      const target = f.seed('target', 180, 1024, 'old_items')
      donor.exec('BEGIN')
      const expected = readDb1Image(donor)
      const old = image(target)
      target.close()
      const controller = f.controller(f.path('target'))
      t.throws(() => writeDb1Image(controller, expected), (err) => err.code === Err.MONSTER_ILLEGAL)
      controller.exec('BEGIN IMMEDIATE')
      if (failure !== 'after-truncation') {
        const original = controller.prepare.bind(controller)
        const corruptPage = expected.pages().find((page) => page.type === 0).pgno
        let writes = 0
        controller.prepare = (statement) => {
          const prepared = original(statement)
          if (!statement.startsWith('INSERT INTO main.sqlite_dbpage')) { return prepared }
          return { run(...args) {
            writes++
            if (failure === 'partial' && writes === 3) { throw new Error('interrupted page install') }
            if (failure === 'readback' && args[0] === corruptPage) {
              args[1] = Buffer.from(args[1])
              args[1][args[1].length - 1] ^= 1
            }
            return prepared.run(...args)
          } }
        }
        t.throws(() => writeDb1Image(controller, expected),
          failure === 'partial' ? /interrupted page install/ : /installed page .* differs from the donor/)
        t.equal(writes, failure === 'partial' ? 3 : expected.pageCount + 1,
          'failure is detected after the intended writes, before the caller commits')
      } else {
        writeDb1Image(controller, expected)
      }
      controller.exec('ROLLBACK')
      controller.close()
      donor.exec('ROLLBACK')
      const reopened = f.open(f.path('target'))
      t.deepEqual(image(reopened).digest, old.digest, 'rollback preserves the entire pre-install image')
      t.equal(reopened.prepare('SELECT count(*) AS n FROM old_items').get().n, 180n)
    } finally { f.cleanup() }
  }
  t.end()
})

test('DBPAGE commit regenerates page-1 counters from normalized transfer bytes', (t) => {
  const f = fixture()
  try {
    const donor = f.seed('donor')
    f.seed('target', 1, 1024, 'old_items').close()
    donor.exec('BEGIN')
    const expected = readDb1Image(donor)
    const transferred = {
      ...expected,
      pages: function* () {
        for (const page of expected.pages()) {
          yield page.pgno === 1 ? { ...page, raw: page.canonical } : page
        }
      },
    }
    const controller = f.controller(f.path('target'))
    controller.exec('BEGIN IMMEDIATE')
    writeDb1Image(controller, transferred)
    controller.exec('COMMIT')
    controller.close()
    const installed = image(f.open(f.path('target')))
    t.deepEqual(installed.digest, expected.digest, 'the reopened canonical image matches')
    const header = installed.pages[0].raw
    t.notEqual(header.readUInt32BE(24), 0, 'SQLite supplies the recipient change counter')
    t.equal(header.readUInt32BE(92), header.readUInt32BE(24), 'version-valid-for matches that counter')
    donor.exec('ROLLBACK')
  } finally { f.cleanup() }
  t.end()
})

test('DB1 page validation rejects unusable freelists and active-page misclassification', (t) => {
  const f = fixture()
  try {
    const source = f.seed('seed')
    const baseline = image(source)
    const active = Number(source.prepare("SELECT rootpage FROM sqlite_schema WHERE name='items'").get().rootpage)
    source.close()
    const trunkNumber = baseline.pages[0].raw.readUInt32BE(32)
    for (const fault of ['cycle', 'bounds', 'duplicate', 'count', 'overfull', 'active', 'writer-version', 'reserved', 'truncated']) {
      const filename = f.path(fault)
      fs.copyFileSync(f.path('seed'), filename)
      const header = Buffer.from(baseline.pages[0].raw)
      const trunk = Buffer.from(baseline.pages[trunkNumber - 1].raw)
      if (fault === 'cycle') { trunk.writeUInt32BE(trunkNumber, 0) }
      if (fault === 'bounds') { trunk.writeUInt32BE(baseline.pageCount + 1, 8) }
      if (fault === 'duplicate') { trunk.writeUInt32BE(trunk.readUInt32BE(8), 12) }
      if (fault === 'count') { header.writeUInt32BE(header.readUInt32BE(36) - 1, 36) }
      if (fault === 'overfull') { trunk.writeUInt32BE(baseline.pageSize / 4, 4) }
      if (fault === 'active') { trunk.writeUInt32BE(active, 8) }
      writePages(f, filename, [[1, header], [trunkNumber, trunk]])
      if (fault === 'writer-version' || fault === 'reserved') {
        // Alter only closed, checkpointed files. SQLite regenerates the writing
        // version on commit; nonzero reserved bytes are outside our format.
        const fd = fs.openSync(filename, 'r+')
        try {
          if (fault === 'writer-version') { fs.writeSync(fd, Buffer.from([0, 0, 0, 1]), 0, 4, 96) }
          else { fs.writeSync(fd, Buffer.from([1]), 0, 1, 20) }
        }
        finally { fs.closeSync(fd) }
      }
      if (fault === 'truncated') {
        // Remove active B-tree pages, not merely unused free-leaf contents.
        fs.truncateSync(filename, 2 * baseline.pageSize)
      }
      t.throws(() => {
        const damaged = f.open(filename, { readOnly: true })
        try { image(damaged) } finally { damaged.close() }
      }, fault === 'active' ? /integrity_check/ :
        (err) => err.code === Err.MONSTER_CORRUPT || err.code === 'ERR_SQLITE_ERROR',
      `${fault}: unusable metadata must abort instead of hiding pages`)
    }
  } finally { f.cleanup() }
  t.end()
})
