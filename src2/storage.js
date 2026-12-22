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
    if (err instanceof Err.ErrorWithCode) { throw err }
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
      applied_patchset_hash BLOB,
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
        repair_state, pending_cmd_seq, applied_local_digest, applied_patchset_hash,
        scrub_next_page, scrub_cycle_end, scrub_cmd_count, scrub_page_count
      ) VALUES (1, -1, NULL, -1, NULL, 0, NULL, NULL, NULL, 1, 0, 0, 1)
    `).run()
  }
}

const VALID_STORED_REPAIR_STATES = new Set([
  Err.REPAIR_NONE,
  Err.REPAIR_OUTSIDE,
  Err.REPAIR_NO_QUORUM,
  Err.REPAIR_NO_REPL,
  Err.REPAIR_CORRUPT,
])

function readMeta(db) {
  const row = db.prepare('SELECT * FROM monsterft_meta WHERE id = 1').get()
  if (!row) {
    throw new Err.ErrorWithCode('monsterft_meta row is missing', Err.MONSTER_CORRUPT)
  }
  const repairState = Number(row.repair_state)
  if (!Number.isSafeInteger(repairState) || !VALID_STORED_REPAIR_STATES.has(repairState)) {
    throw new Err.ErrorWithCode(`monsterft_meta repair_state is corrupt (${row.repair_state})`, Err.MONSTER_CORRUPT)
  }
  const appliedHash = row.applied_entry_hash === null ? null : util.asBuffer(row.applied_entry_hash)
  const receiptHash = row.receipt_entry_hash === null ? null : util.asBuffer(row.receipt_entry_hash)
  const appliedDigest = row.applied_local_digest === null ? null : util.asBuffer(row.applied_local_digest)
  const appliedPatchset = row.applied_patchset_hash === null || row.applied_patchset_hash === undefined
    ? null
    : util.asBuffer(row.applied_patchset_hash)
  const scrubNextPage = Number(row.scrub_next_page)
  const scrubCycleEnd = Number(row.scrub_cycle_end)
  const scrubPageCount = Number(row.scrub_page_count)

  if (!util.isSeq(row.applied_seq) || !util.isSeq(row.receipt_seq) ||
      (row.applied_seq >= 0n ? !util.isHash(appliedHash) : appliedHash !== null) ||
      (row.receipt_seq >= 0n ? !util.isHash(receiptHash) : receiptHash !== null) ||
      (row.pending_cmd_seq !== null && !util.isNonNegSeq(row.pending_cmd_seq)) ||
      (appliedDigest !== null && !util.isHash(appliedDigest)) ||
      (appliedPatchset !== null && !util.isHash(appliedPatchset)) ||
      !Number.isSafeInteger(scrubNextPage) || scrubNextPage < 1 ||
      !Number.isSafeInteger(scrubCycleEnd) || scrubCycleEnd < 0 ||
      typeof row.scrub_cmd_count !== 'bigint' || row.scrub_cmd_count < 0n || row.scrub_cmd_count > util.MAX_INT ||
      !Number.isSafeInteger(scrubPageCount) || scrubPageCount < 1) {
    throw new Err.ErrorWithCode('monsterft_meta row has corrupt fields', Err.MONSTER_CORRUPT)
  }
  return {
    applied_seq: row.applied_seq,
    applied_entry_hash: appliedHash,
    receipt_seq: row.receipt_seq,
    receipt_entry_hash: receiptHash,
    repair_state: repairState,
    pending_cmd_seq: row.pending_cmd_seq,
    applied_local_digest: appliedDigest,
    applied_patchset_hash: appliedPatchset,
    scrub_next_page: scrubNextPage,
    scrub_cycle_end: scrubCycleEnd,
    scrub_cmd_count: row.scrub_cmd_count,
    scrub_page_count: scrubPageCount,
  }
}

function randomGeneration() {
  const gen = crypto.randomBytes(16)
  if (!gen.some((b) => b !== 0)) { gen[0] = 1 }
  return gen
}

function isGeneration(value) {
  return Buffer.isBuffer(value) && value.length === 16 && value.some((b) => b !== 0)
}

function claimGeneration(db, table, generation) {
  if (!isGeneration(generation)) {
    throw new Err.ErrorWithCode('generation must be a nonzero 16-byte Buffer', Err.MONSTER_ILLEGAL)
  }
  if (!db.isTransaction) {
    throw new Err.ErrorWithCode('generation claim requires a transaction', Err.MONSTER_ILLEGAL)
  }
  if (db.prepare(`UPDATE ${table} SET generation = ? WHERE id = 1`).run(generation).changes !== 1n) {
    throw new Err.ErrorWithCode(`${table} row is missing`, Err.MONSTER_CORRUPT)
  }
}

function checkGeneration(db, table, generation, statement = null) {
  const row = (statement ?? db.prepare(`SELECT generation FROM ${table} WHERE id = 1`)).get()
  const name = table === 'bft_state' ? 'DB1' : 'DB2'
  const raw = row?.generation ? util.asBuffer(row.generation) : null
  if (!raw || raw.length !== 16 || !raw.some((b) => b !== 0)) {
    throw new Err.ErrorWithCode(`${name} generation is illegal`, Err.MONSTER_CORRUPT)
  }
  if (!raw.equals(generation)) {
    throw new Err.ErrorWithCode(`${name} generation different`, Err.GENERATION_DIFF)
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
    db.prepare('INSERT INTO monsterft_generation (id, generation) VALUES (1, ?)').run(randomGeneration())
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
  const entryHash = row.entry_hash === null ? null : Buffer.from(util.asBuffer(row.entry_hash))
  const localDigest = row.local_digest === null ? null : Buffer.from(util.asBuffer(row.local_digest))
  if (!util.isSeq(row.seq)) {
    throw new Err.ErrorWithCode('monsterft_meta_apply seq is corrupt', Err.MONSTER_CORRUPT)
  }
  if (row.seq >= 0n) {
    if (!util.isHash(entryHash) || !util.isHash(localDigest)) {
      throw new Err.ErrorWithCode('monsterft_meta_apply hashes are corrupt', Err.MONSTER_CORRUPT)
    }
  } else if (entryHash !== null || localDigest !== null) {
    throw new Err.ErrorWithCode('monsterft_meta_apply hashes present at seq -1', Err.MONSTER_CORRUPT)
  }
  return { seq: row.seq, entryHash, localDigest }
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

function openApplyDatabase(db2Path, generation = null, { requireExisting = false } = {}) {
  if (generation !== null && !isGeneration(generation)) {
    throw new Err.ErrorWithCode('generation must be a nonzero 16-byte Buffer', Err.MONSTER_ILLEGAL)
  }
  if (requireExisting) {
    let size = 0
    try { size = fs.statSync(db2Path).size } catch {}
    if (size === 0) {
      throw new Err.ErrorWithCode('DB2 file is missing or empty', Err.REPAIR_CORRUPT)
    }
  }
  util.createSQLiteDirectory(db2Path)
  const db = new DatabaseSync(db2Path, { readBigInts: true })
  try {
    db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 0;')
    db.exec('BEGIN IMMEDIATE')
    if (requireExisting) {
      const genTbl = db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'monsterft_generation'").get()
      const appTbl = db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'monsterft_meta_apply'").get()
      if (!genTbl || !appTbl ||
          !db.prepare('SELECT id FROM monsterft_generation WHERE id = 1').get() ||
          !db.prepare('SELECT id FROM monsterft_meta_apply WHERE id = 1').get()) {
        throw new Err.ErrorWithCode('DB2 is missing required metadata tables or rows', Err.REPAIR_CORRUPT)
      }
    } else {
      createApplyTables(db)
    }
    if (generation !== null) {
      claimGeneration(db, 'monsterft_generation', generation)
    }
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
    this._generation = null
    this._generationGet = null
  }

  get db() { return this.log.db }
  get isOpen() { return this.log.isOpen }
  get generation() { return this._generation }

  open(generation = null, { requireExisting = false } = {}) {
    if (generation !== null && !isGeneration(generation)) {
      throw new Err.ErrorWithCode('generation must be a nonzero 16-byte Buffer', Err.MONSTER_ILLEGAL)
    }
    this.log.open((db) => {
      if (requireExisting) {
        const metaTbl = db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'monsterft_meta'").get()
        if (!metaTbl || !db.prepare('SELECT id FROM monsterft_meta WHERE id = 1').get()) {
          throw new Err.ErrorWithCode('DB1 missing monsterft_meta table or row', Err.REPAIR_CORRUPT)
        }
      } else {
        createMetaTable(db)
      }
      if (generation !== null) {
        claimGeneration(db, 'bft_state', generation)
      }
    }, { requireExisting })
    this._generation = generation === null ? null : Buffer.from(generation)
    this._generationGet = generation === null
      ? null
      : this.db.prepare('SELECT generation FROM bft_state WHERE id = 1')
  }

  checkGeneration() {
    if (this._generation === null) { return }
    checkGeneration(this.db, 'bft_state', this._generation, this._generationGet)
  }

  loadMeta() {
    return readMeta(this.db)
  }

  inTransaction(fn) {
    const db = this.db
    db.exec('BEGIN IMMEDIATE')
    try {
      this.checkGeneration()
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
    this._generation = null
    this._generationGet = null
    this.log.close()
  }
}

export {
  databasePaths,
  fileExists,
  randomGeneration,
  isGeneration,
  claimGeneration,
  checkGeneration,
  createMetaTable,
  readMeta,
  createApplyTables,
  readApply,
  writeReceipt,
  openApplyDatabase,
  ProtocolStore,
}
