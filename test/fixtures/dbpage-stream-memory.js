import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { readDb1Image, writeDb1Image } from '../../src/dbpage.js'

const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-dbpage-memory-'))
const donorPath = path.join(directory, 'donor')
const targetPath = path.join(directory, 'target')
const connections = []
const prepare = DatabaseSync.prototype.prepare
const open = (filename, options = {}) => {
  const db = new DatabaseSync(filename, { readBigInts: true, ...options })
  connections.push(db)
  db.exec('PRAGMA cache_size=-256; PRAGMA mmap_size=0')
  return db
}

try {
  const seed = open(donorPath)
  seed.exec(`PRAGMA page_size=4096; PRAGMA auto_vacuum=NONE;
    PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
    PRAGMA secure_delete=OFF;
    CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL);
    BEGIN IMMEDIATE`)
  const insert = seed.prepare('INSERT INTO items VALUES(?, ?)')
  const payload = Buffer.alloc(8000, 0x5a)
  for (let id = 1; id <= 4608; id++) { insert.run(id, payload) }
  seed.exec('DELETE FROM items WHERE id % 4 = 0; COMMIT')
  seed.close()

  // A same-sized recipient makes precommit readback visit the entire image.
  fs.copyFileSync(donorPath, targetPath)
  const old = open(targetPath)
  old.exec('UPDATE items SET value=zeroblob(8000) WHERE id=1')
  old.close()

  const donor = open(donorPath, { readOnly: true })
  const controller = open(':memory:', { defensive: false })
  controller.prepare('ATTACH DATABASE ? AS repair').run(targetPath)
  controller.exec(`PRAGMA repair.journal_mode=WAL; PRAGMA repair.synchronous=FULL;
    PRAGMA repair.cache_size=-256; PRAGMA repair.mmap_size=0`)
  donor.exec('BEGIN')
  const freePages = Number(donor.prepare('PRAGMA freelist_count').get().freelist_count)

  global.gc()
  const baseline = process.memoryUsage().arrayBuffers
  const peakPageBuffers = { hash: 0, 'copy and readback': 0, 'reopened verification': 0 }
  let phase = 'hash'
  let reads = 0
  const sample = () => {
    // Collection separates live page retention from ordinary allocation churn.
    global.gc()
    peakPageBuffers[phase] = Math.max(peakPageBuffers[phase],
      process.memoryUsage().arrayBuffers - baseline)
  }
  const read = () => { if (++reads % 256 === 0) { sample() } }
  DatabaseSync.prototype.prepare = function (sql) {
    const statement = prepare.call(this, sql)
    if (!/FROM (?:main\.)?sqlite_dbpage\b/i.test(sql)) { return statement }
    const get = statement.get
    statement.get = function (...args) {
      const row = get.apply(this, args)
      read()
      return row
    }
    const iterate = statement.iterate
    statement.iterate = function* (...args) {
      for (const row of iterate.apply(this, args)) {
        read()
        yield row
      }
    }
    return statement
  }

  const image = readDb1Image(donor)
  sample()
  phase = 'copy and readback'
  controller.exec('BEGIN IMMEDIATE')
  writeDb1Image(controller, image)
  sample()
  controller.exec('COMMIT')
  controller.close()
  donor.exec('ROLLBACK')

  phase = 'reopened verification'
  const reopened = open(targetPath)
  reopened.exec('BEGIN')
  const installed = readDb1Image(reopened)
  sample()
  const rowCount = Number(reopened.prepare('SELECT count(*) AS n FROM items').get().n)
  reopened.exec('ROLLBACK')
  console.log(JSON.stringify({ databaseBytes: image.pageSize * image.pageCount,
    freePages, peakPageBuffers, matched: installed.digest.equals(image.digest), rowCount }))
} finally {
  DatabaseSync.prototype.prepare = prepare
  for (const db of connections) { if (db.isOpen) { db.close() } }
  fs.rmSync(directory, { recursive: true, force: true })
}
