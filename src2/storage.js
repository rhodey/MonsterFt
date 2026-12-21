import fs from 'node:fs'
import crypto from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import * as Err from './error.js'
import * as util from './util.js'
import { BftLog } from './log.js'

function databasePaths(base) {
  if (typeof base !== 'string' || base.length === 0 || base === ':memory:') {
    throw new Err.ErrorWithCode('databasePath must be a non-empty file path', Err.ARGUMENT_ILLEGAL)
  }
  return { db1: `${base}1`, db2: `${base}2` }
}

function fileExists(filePath) {
  try {
    if (!fs.statSync(filePath).isFile()) {
      throw new Err.ErrorWithCode(`database is not a file: ${filePath}`, Err.MONSTER_CORRUPT)
    }
    return true
  } catch (err) {
    if (err.code === 'ENOENT') { return false }
    throw Err.wrapError(err, Err.FS_ERROR)
  }
}

function createMetaTable(db) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS monsterft_meta (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      applied_seq INTEGER NOT NULL,
      applied_entry_hash BLOB,
      receipt_seq INTEGER NOT NULL,
      receipt_entry_hash BLOB,
      repair_state INTEGER NOT NULL,
      pending_cmd_seq INTEGER,
      applied_local_digest BLOB,
      scrub_next_page INTEGER NOT NULL,
      scrub_cycle_end INTEGER NOT NULL,
      scrub_cmd_count INTEGER NOT NULL,
      scrub_page_count INTEGER NOT NULL
    ) STRICT;
  `)
  const row = db.prepare('SELECT id FROM monsterft_meta WHERE id = 1').get()
  if (!row) {
    db.prepare(`
      INSERT INTO monsterft_meta (
        id, applied_seq, applied_entry_hash, receipt_seq, receipt_entry_hash,
        repair_state, pending_cmd_seq, applied_local_digest,
        scrub_next_page, scrub_cycle_end, scrub_cmd_count, scrub_page_count
      ) VALUES (1, -1, NULL, -1, NULL, 0, NULL, NULL, 1, 0, 0, 1)
    `).run()
  }
}

function readMeta(db) {
  const row = db.prepare('SELECT * FROM monsterft_meta WHERE id = 1').get()
  if (!row) {
    throw new Err.ErrorWithCode('monsterft_meta row is missing', Err.MONSTER_CORRUPT)
  }
  return {
    applied_seq: row.applied_seq,
    applied_entry_hash: util.asBuffer(row.applied_entry_hash),
    receipt_seq: row.receipt_seq,
    receipt_entry_hash: util.asBuffer(row.receipt_entry_hash),
    repair_state: Number(row.repair_state),
    pending_cmd_seq: row.pending_cmd_seq,
    applied_local_digest: util.asBuffer(row.applied_local_digest),
    scrub_next_page: Number(row.scrub_next_page),
    scrub_cycle_end: Number(row.scrub_cycle_end),
    scrub_cmd_count: row.scrub_cmd_count,
    scrub_page_count: Number(row.scrub_page_count),
  }
}

function createApplyTables(db) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS monsterft_generation (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      generation BLOB NOT NULL CHECK (length(generation) = 16)
    ) STRICT;
    CREATE TABLE IF NOT EXISTS monsterft_meta_apply (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      seq INTEGER NOT NULL,
      entry_hash BLOB,
      local_digest BLOB
    ) STRICT;
  `)
  if (!db.prepare('SELECT id FROM monsterft_generation WHERE id = 1').get()) {
    const gen = crypto.randomBytes(16)
    if (!gen.some((b) => b !== 0)) { gen[0] = 1 }
    db.prepare('INSERT INTO monsterft_generation (id, generation) VALUES (1, ?)').run(gen)
  }
  if (!db.prepare('SELECT id FROM monsterft_meta_apply WHERE id = 1').get()) {
    db.prepare('INSERT INTO monsterft_meta_apply (id, seq, entry_hash, local_digest) VALUES (1, -1, NULL, NULL)').run()
  }
}

function readApply(db) {
  const row = db.prepare('SELECT seq, entry_hash, local_digest FROM monsterft_meta_apply WHERE id = 1').get()
  if (!row) {
    throw new Err.ErrorWithCode('monsterft_meta_apply row is missing', Err.MONSTER_CORRUPT)
  }
  return {
    seq: row.seq,
    entryHash: row.entry_hash === null ? null : Buffer.from(util.asBuffer(row.entry_hash)),
    localDigest: row.local_digest === null ? null : Buffer.from(util.asBuffer(row.local_digest)),
  }
}

function writeReceipt(db, receipt) {
  const changes = db.prepare(`
    UPDATE monsterft_meta_apply SET seq = ?, entry_hash = ?, local_digest = ? WHERE id = 1
  `).run(
    receipt.seq,
    receipt.entryHash === null ? null : util.asBuffer(receipt.entryHash),
    receipt.localDigest === null ? null : util.asBuffer(receipt.localDigest),
  ).changes
  if (changes !== 1n) {
    throw new Err.ErrorWithCode('DB2 receipt update failed', Err.SQLITE_ERROR)
  }
}

function openApplyDatabase(db2Path) {
  util.createSQLiteDirectory(db2Path)
  const db = new DatabaseSync(db2Path, { readBigInts: true })
  try {
    db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 0;')
    db.exec('BEGIN IMMEDIATE')
    createApplyTables(db)
    db.exec('COMMIT')
    return db
  } catch (err) {
    try { if (db.isTransaction) { db.exec('ROLLBACK') } } catch {}
    try { db.close() } catch {}
    throw Err.wrapError(err, null, '(DB2 open) ')
  }
}

class ProtocolStore {
  constructor(databasePath) {
    this.paths = databasePaths(databasePath)
    this.log = new BftLog(this.paths.db1)
  }

  get db() { return this.log.db }
  get isOpen() { return this.log.isOpen }

  open() {
    this.log.open((db) => createMetaTable(db))
  }

  loadMeta() {
    return readMeta(this.db)
  }

  inTransaction(fn) {
    const db = this.db
    db.exec('BEGIN IMMEDIATE')
    try {
      const result = fn()
      db.exec('COMMIT')
      return result
    } catch (err) {
      try { if (db.isTransaction) { db.exec('ROLLBACK') } } catch {}
      // Reload in-memory log/state snapshot so rolled-back mutations never linger in RAM.
      try { this.log.readHead() } catch {}
      throw err
    }
  }

  close() {
    this.log.close()
  }
}

export {
  databasePaths,
  fileExists,
  createMetaTable,
  readMeta,
  createApplyTables,
  readApply,
  writeReceipt,
  openApplyDatabase,
  ProtocolStore,
}
