import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { writeDb1Image } from '../src/dbpage.js'

const MAX_PAGE_COUNT = 0xfffffffe

for (const pageSize of [4096, 65536]) {
  test(`DBPAGE accepts the maximum page without an out-of-range truncation (${pageSize} bytes)`, (t) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-page-limit-'))
    const filename = path.join(dir, 'db')
    let db, reopened
    try {
      const seed = new DatabaseSync(filename)
      seed.exec(`PRAGMA page_size=${pageSize}; PRAGMA journal_mode=WAL; CREATE TABLE t(x)`)
      seed.close()
      const originalSize = fs.statSync(filename).size
      db = new DatabaseSync(':memory:', { defensive: false })
      db.prepare('ATTACH ? AS repair').run(filename)
      db.exec(`PRAGMA repair.synchronous=FULL; PRAGMA repair.cache_size=1;
        PRAGMA repair.cache_spill=ON; BEGIN IMMEDIATE`)
      t.throws(() => db.prepare(
        'INSERT INTO main.sqlite_dbpage(pgno,data,schema) VALUES(?,?,?)',
      ).run(MAX_PAGE_COUNT + 1, null, 'repair'), /bad page number/,
      'SQLite rejects a truncation marker beyond its maximum page number')

      const tail = Buffer.alloc(pageSize, 0x6d)
      const zero = Buffer.alloc(pageSize)
      // Exercise the real upper-bound write without constructing a multi-TiB
      // image. Later small writes spill the tail into WAL, then we roll back.
      const boundary = {
        pageSize, pageCount: MAX_PAGE_COUNT,
        pages: function* () {
          yield { pgno: MAX_PAGE_COUNT, type: 0, raw: tail, canonical: tail }
          for (let pgno = 3; pgno <= 34; pgno++) {
            yield { pgno, type: 0, raw: zero, canonical: zero }
          }
        },
      }
      t.doesNotThrow(() => writeDb1Image(db, boundary), 'the installer accepts the last legal page')
      t.ok(db.isTransaction, 'the caller still controls commit or rollback')
      const wal = fs.readFileSync(`${filename}-wal`)
      let storedTail
      for (let offset = 32; offset + 24 + pageSize <= wal.length; offset += 24 + pageSize) {
        if (wal.readUInt32BE(offset) === MAX_PAGE_COUNT) {
          storedTail = wal.subarray(offset + 24, offset + 24 + pageSize)
        }
      }
      t.deepEqual(storedTail, tail, 'SQLite actually writes the maximum-numbered page into WAL')
      t.equal(fs.statSync(filename).size, originalSize, 'uncommitted tail writes do not enlarge the main file')
      db.exec('ROLLBACK')
      db.close()
      reopened = new DatabaseSync(filename)
      t.equal(reopened.prepare('PRAGMA integrity_check').get().integrity_check, 'ok')
      t.equal(reopened.prepare('PRAGMA page_count').get().page_count, 2, 'rollback preserves the original image')
      t.equal(fs.statSync(filename).size, originalSize)
    } finally {
      if (db?.isOpen) { db.close() }
      reopened?.close()
      fs.rmSync(dir, { recursive: true, force: true })
    }
    t.end()
  })
}
