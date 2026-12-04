import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { readDb1Image, writeDb1Image } from '../src/dbpage.js'

// A valid database spanning the lock-byte boundary without allocating a GiB of
// data. Page 2 is an empty table; all other usable pages belong to the freelist.
function sparseDatabase(filename, pageSize, pageCount) {
  const seed = new DatabaseSync(filename)
  seed.exec(`PRAGMA page_size=${pageSize}; PRAGMA journal_mode=WAL; CREATE TABLE t(x)`)
  seed.close()
  const lockPage = 0x40000000 / pageSize + 1
  const fd = fs.openSync(filename, 'r+')
  const metadata = [1, 2]
  try {
    const header = Buffer.alloc(pageSize)
    fs.readSync(fd, header, 0, pageSize, 0)
    header.writeUInt32BE(pageCount, 28)
    header.writeUInt32BE(3, 32)
    header.writeUInt32BE(pageCount - 2 - Number(pageCount >= lockPage), 36)
    fs.ftruncateSync(fd, pageCount * pageSize)
    fs.writeSync(fd, header, 0, pageSize, 0)
    let trunk = 3
    while (trunk <= pageCount) {
      const bytes = Buffer.alloc(pageSize)
      let next = trunk + 1
      let count = 0
      while (count < pageSize / 4 - 8 && next <= pageCount) {
        if (next !== lockPage) { bytes.writeUInt32BE(next, 8 + 4 * count++) }
        next++
      }
      if (next === lockPage) { next++ }
      bytes.writeUInt32BE(next <= pageCount ? next : 0, 0)
      bytes.writeUInt32BE(count, 4)
      fs.writeSync(fd, bytes, 0, pageSize, (trunk - 1) * pageSize)
      metadata.push(trunk)
      trunk = next
    }
    if (pageCount >= lockPage) {
      // DBPAGE must return zeros even when the physical reserved bytes differ.
      fs.writeSync(fd, Buffer.from([0x5a]), 0, 1, 0x40000000)
    }
  } finally { fs.closeSync(fd) }
  return metadata
}

function controller(filename) {
  const db = new DatabaseSync(':memory:', { defensive: false })
  db.prepare('ATTACH ? AS repair').run(filename)
  db.exec('PRAGMA repair.journal_mode=WAL; PRAGMA repair.synchronous=FULL; BEGIN IMMEDIATE')
  return db
}

function page(db, pgno, schema='main') {
  const raw = Buffer.from(db.prepare(
    'SELECT data FROM main.sqlite_dbpage WHERE schema=? AND pgno=?',
  ).get(schema, pgno).data)
  const canonical = Buffer.from(raw)
  if (pgno === 1) { canonical.fill(0, 24, 28); canonical.fill(0, 92, 96) }
  return { pgno, type: pgno === 1 ? 1 : 0, raw, canonical }
}

for (const pageSize of [4096, 65536]) {
  test(`DBPAGE skips the reserved data page and verifies its zero view (${pageSize} bytes)`, (t) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-lock-page-'))
    const filename = path.join(dir, 'db')
    const lockPage = 0x40000000 / pageSize + 1
    let db, reopened
    try {
      sparseDatabase(filename, pageSize, lockPage + 1)
      db = controller(filename)
      // Exercise actual SQLite writes and readback around the boundary. These
      // three pages isolate the regression without performing a full GiB copy.
      const pages = [lockPage - 1, lockPage, lockPage + 1].map((pgno) => page(db, pgno, 'repair'))
      t.ok(pages[1].raw.equals(Buffer.alloc(pageSize)), 'SQLite synthesizes zero reserved-page bytes')
      for (const [i, value] of [[0, 0x31], [2, 0x32]]) {
        pages[i].canonical.fill(value)
        pages[i].raw.fill(value)
      }
      t.doesNotThrow(() => writeDb1Image(db, {
        pageSize, pageCount: lockPage + 1, pages: () => pages.values(),
      }), 'installation and readback cross the reserved page without SQLITE_CORRUPT')
      db.exec('COMMIT')
      db.close()
      reopened = new DatabaseSync(filename)
      t.equal(reopened.prepare('PRAGMA integrity_check').get().integrity_check, 'ok')
      t.ok(page(reopened, lockPage - 1).raw.equals(pages[0].raw), 'the preceding page is written')
      t.ok(page(reopened, lockPage + 1).raw.equals(pages[2].raw), 'the following page is written')
      t.ok(page(reopened, lockPage).raw.equals(Buffer.alloc(pageSize)), 'the reserved page remains readable as zeros')
      t.equal(reopened.prepare('PRAGMA page_count').get().page_count, lockPage + 1)
      t.equal(reopened.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
    } finally {
      if (db?.isOpen) { db.close() }
      reopened?.close()
      fs.rmSync(dir, { recursive: true, force: true })
    }
    t.end()
  })

  test(`DBPAGE preserves a NULL truncation marker at the reserved page (${pageSize} bytes)`, (t) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-lock-truncate-'))
    const donorPath = path.join(dir, 'donor')
    const targetPath = path.join(dir, 'target')
    const lockPage = 0x40000000 / pageSize + 1
    let donor, db, reopened
    try {
      const metadata = sparseDatabase(donorPath, pageSize, lockPage - 1)
      sparseDatabase(targetPath, pageSize, lockPage + 1)
      donor = new DatabaseSync(donorPath, { readOnly: true })
      donor.exec('BEGIN')
      db = controller(targetPath)
      // Only allocation metadata differs; the untouched free leaves are zeros.
      // Copying these pages keeps this real commit/truncation test small.
      writeDb1Image(db, {
        pageSize, pageCount: lockPage - 1,
        pages: function* () { for (const pgno of metadata) { yield page(donor, pgno) } },
      })
      db.exec('COMMIT')
      db.close()
      reopened = new DatabaseSync(targetPath)
      t.equal(reopened.prepare('PRAGMA page_count').get().page_count, lockPage - 1)
      t.equal(reopened.prepare('PRAGMA integrity_check').get().integrity_check, 'ok')
      reopened.close()
      t.equal(fs.statSync(targetPath).size, 0x40000000, 'the reserved page and physical tail are truncated')
    } finally {
      if (db?.isOpen) { db.close() }
      if (reopened?.isOpen) { reopened.close() }
      donor?.close()
      fs.rmSync(dir, { recursive: true, force: true })
    }
    t.end()
  })
}

test('a complete streamed DB1 image retains the reserved page in its canonical view', (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-lock-image-'))
  const filename = path.join(dir, 'db')
  const pageSize = 65536
  const lockPage = 0x40000000 / pageSize + 1
  let db
  try {
    sparseDatabase(filename, pageSize, lockPage + 1)
    db = new DatabaseSync(filename, { readOnly: true })
    db.exec('BEGIN')
    const image = readDb1Image(db)
    t.equal(image.pageCount, lockPage + 1, 'the validated and hashed image crosses 1 GiB')
    let count = 0
    for (const page of image.pages()) {
      count++
      if (page.pgno !== lockPage) { continue }
      t.equal(page.type, 0, 'the reserved page retains the ordinary hash representation')
      t.ok(page.raw.equals(Buffer.alloc(pageSize)), 'raw DBPAGE data is zero')
      t.ok(page.canonical.equals(page.raw), 'canonical hashing keeps that zero page')
    }
    t.equal(count, image.pageCount, 'the stream includes every page number, including the reserved page')
  } finally {
    db?.close()
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})
