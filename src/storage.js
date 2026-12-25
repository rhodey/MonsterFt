import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { pack } from 'msgpackr'
import { SQLiteLog } from './log.js'
import * as Err from './error.js'
import * as util from './util.js'
import * as sql from './utils.js'
import { readDb1Image, writeDb1Image } from './dbpage.js'
import { configureManagedWal } from './wal/checkpoint.js'

const PROCS = ['procA', 'procB', 'procC']
const TABLES = ['raft_log', 'raft_election', 'monsterft_meta']
const asBuffer = (value) => value === null ? null :
  Buffer.from(value.buffer, value.byteOffset, value.byteLength)

const corrupt = (message) => {
  throw new Err.ErrorWithCode(message, Err.MONSTER_CORRUPT)
}

function databasePaths(base) {
  if (typeof base !== 'string' || base.length === 0 || base === ':memory:') {
    throw new Err.ErrorWithCode(
      'databasePath must be a non-empty file path', Err.ARGUMENT_ILLEGAL)
  }
  return {
    procA: `${base}1a`, procB: `${base}1b`, procC: `${base}1c`, apply: `${base}2`,
  }
}

function fileExists(path) {
  try {
    if (!fs.statSync(path).isFile()) { corrupt(`database is not a file: ${path}`) }
    return true
  } catch (err) {
    if (err.code === 'ENOENT') { return false }
    throw err
  }
}

function schema(db) {
  return db.prepare('SELECT name, type FROM sqlite_schema').all()
}

function receiptDigest(receipt) {
  return util.hash(pack([
    receipt.seq, asBuffer(receipt.entry_hash), asBuffer(receipt.local_digest),
  ]))
}

function stateDigest(state) {
  const { election, meta, head } = state
  return util.hash(pack([
    election.term, election.votedFor,
    meta.applied_seq, asBuffer(meta.applied_entry_hash),
    meta.receipt_seq, asBuffer(meta.receipt_entry_hash),
    meta.repair_state,
    meta.pending_cmd_seq, asBuffer(meta.pending_local_digest), asBuffer(meta.applied_local_digest),
    meta.scrub_next_page, meta.scrub_cycle_end, meta.scrub_cmd_count, meta.scrub_page_count,
    head === null ? null : [head.seq, head.term, head.entry],
  ]))
}

function readDatabase(path, read) {
  if (!fileExists(path)) { corrupt(`database is missing: ${path}`) }
  const db = new DatabaseSync(path, { readOnly: true, readBigInts: true })
  let result
  try {
    db.exec('BEGIN')
    result = read(db)
    db.exec('COMMIT')
  } catch (err) {
    try { db.close() } catch { }
    throw err
  }
  db.close()
  return result
}

function closeReaders(readers) {
  let failure
  while (readers.length) {
    const db = readers.pop()
    try { db.close() } catch (err) { failure ??= err }
  }
  if (failure) { throw failure }
}

function readState(db) {
  const tables = schema(db)
  for (const name of TABLES) {
    if (!tables.some((row) => row.type === 'table' && row.name === name)) {
      const code = name === 'monsterft_meta' ? Err.MONSTER_CORRUPT : Err.LOG_CORRUPT
      throw new Err.ErrorWithCode(`${name} table is missing`, code)
    }
  }
  const election = db.prepare(`
    SELECT id, current_term AS term, voted_for AS votedFor FROM raft_election
  `).all()
  if (election.length !== 1 || election[0].id !== 1n) {
    throw new Err.ErrorWithCode('election row is missing or not singleton', Err.LOG_CORRUPT)
  }
  util.validate(util.logSchemas.election, election[0], 'stored election', Err.LOG_CORRUPT)
  const { term, votedFor } = election[0]
  const head = db.prepare('SELECT seq, term, entry FROM raft_log ORDER BY seq DESC LIMIT 1').get()
  const first = db.prepare('SELECT seq FROM raft_log ORDER BY seq LIMIT 1').get()
  if (head !== undefined) {
    util.validate(util.logSchemas.row, head, 'stored log head', Err.LOG_CORRUPT)
    util.validate(util.schemas.nonnegativeSeq, first.seq, 'stored log begin', Err.LOG_CORRUPT)
    head.entry = asBuffer(head.entry)
  }
  const meta = sql.readMeta(db)
  return { election: { term, votedFor }, meta, head: head ?? null }
}

function readDb1Format(db) {
  const pageSize = Number(Object.values(db.prepare('PRAGMA page_size').get())[0])
  const autoVacuum = Number(Object.values(db.prepare('PRAGMA auto_vacuum').get())[0])
  return { pageSize, autoVacuum }
}

function resetDamagedDb1(filename, { pageSize, autoVacuum }) {
  for (const suffix of ['', '-wal', '-shm', '-journal']) {
    fs.rmSync(filename + suffix, { force: true })
  }
  util.createSQLiteDirectory(filename)
  const fresh = new DatabaseSync(filename, { readBigInts: true })
  try {
    fresh.exec(`PRAGMA page_size = ${pageSize}; PRAGMA auto_vacuum = ${autoVacuum};
      PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;
      CREATE TABLE monsterft_heal_seed(value); DROP TABLE monsterft_heal_seed;`)
  } finally { fresh.close() }
}

// Resume interrupted initialization only while all existing local databases
// are still pristine. Once established, tolerate at most one missing, empty,
// or corrupt DB1 when DB2 exists and the other two DB1s pass full canonical
// page-image validation and agree.
function checkLocals(paths, firstEver = true) {
  let applyIncomplete = false
  let applyPristine = true
  if (!fileExists(paths.apply)) {
    applyIncomplete = true
  } else {
    readDatabase(paths.apply, (db) => {
      const tables = schema(db)
      if (tables.length === 0) {
        applyIncomplete = true
        return
      }
      const receipt = sql.readApply(db)
      applyPristine = receipt.seq === -1n && tables.every((row) =>
        row.type === 'table' && ['monsterft_generation', 'monsterft_meta_apply'].includes(row.name))
    })
  }
  const healthy = []
  const missing = []
  const damaged = []
  for (const role of PROCS) {
    const path = paths[role]
    if (!fileExists(path)) {
      missing.push(role)
      continue
    }
    try {
      const info = readDatabase(path, (db) => {
        const tables = schema(db)
        if (tables.length === 0) { return { empty: true } }
        const state = readState(db)
        const pristine = state.head === null &&
          state.election.term === 0n && state.election.votedFor === null &&
          state.meta.applied_seq === -1n && state.meta.repair_state === BigInt(Err.REPAIR_NONE) &&
          state.meta.scrub_next_page === 1n && state.meta.scrub_cycle_end === 0n &&
          state.meta.scrub_cmd_count === 0n && state.meta.scrub_page_count === 0n &&
          tables.every((row) => row.type === 'table' && TABLES.includes(row.name))
        const generation = asBuffer(db.prepare('SELECT generation FROM monsterft_meta WHERE id = 1').get().generation)
        return {
          empty: false, role, pristine, state, generation, digest: stateDigest(state), format: readDb1Format(db),
        }
      })
      if (info.empty) { missing.push(role) }
      else { healthy.push(info) }
    } catch (err) {
      if (!Err.isStartupCorruptionError(Err.wrapError(err))) { throw err }
      damaged.push({ role, err })
    }
  }
  if (missing.length === 0 && damaged.length === 0) {
    if (applyIncomplete && (!firstEver || !healthy.every((entry) => entry.pristine))) {
      corrupt('missing database or schema beside established state')
    }
    return { heal: null, format: null }
  }
  if (firstEver && damaged.length === 0 && applyPristine && healthy.every((entry) => entry.pristine)) {
    return { heal: null, format: null }
  }
  if (!applyIncomplete && healthy.length === 2 && missing.length + damaged.length === 1) {
    const [a, b] = healthy
    if (a.digest.equals(b.digest) &&
        a.format.pageSize === b.format.pageSize &&
        a.format.autoVacuum === b.format.autoVacuum) {
      const imgA = readDatabase(paths[a.role], (db) => readDb1Image(db))
      const imgB = readDatabase(paths[b.role], (db) => readDb1Image(db))
      if (!a.generation.equals(b.generation) || imgA.digest.equals(imgB.digest)) {
        return { heal: damaged[0]?.role ?? missing[0], format: a.format }
      }
      corrupt('DB1 states have no majority')
    }
  }
  if (damaged.length > 0) { throw damaged[0].err }
  corrupt('missing database or schema beside established state')
}

function openApplyDatabase(base, generation, firstEver = true) {
  if (!util.isSeed(generation)) {
    throw new Err.ErrorWithCode('generation must be a nonzero 16-byte Buffer', Err.MONSTER_ILLEGAL)
  }
  const paths = databasePaths(base)
  checkLocals(paths, firstEver)
  util.createSQLiteDirectory(paths.apply)
  const db = new DatabaseSync(paths.apply, { readBigInts: true })
  try {
    db.exec('PRAGMA journal_mode = WAL')
    db.exec('PRAGMA synchronous = FULL')
    configureManagedWal(db)
    db.exec('BEGIN IMMEDIATE')
    if (schema(db).length === 0) { sql.createApply(db, generation) }
    sql.readApply(db)
    sql.claimGeneration(db, 'monsterft_generation', generation)
    db.exec('COMMIT')
    return db
  } catch (err) {
    try { db.close() } catch { }
    throw err
  }
}

function copyDb1Into(db1, donor, donorDigest) {
  if (!db1.isTransaction) {
    throw new Err.ErrorWithCode('DB1 copy requires a transaction', Err.MONSTER_ILLEGAL)
  }
  const state = readState(donor)
  if (!stateDigest(state).equals(donorDigest)) { corrupt('DB1 donor changed after capture') }
  db1.exec('DELETE FROM raft_log; DELETE FROM raft_election')
  const insert = db1.prepare('INSERT INTO raft_log (seq, term, entry) VALUES (?, ?, ?)')
  let next = null
  for (const row of donor.prepare('SELECT seq, term, entry FROM raft_log ORDER BY seq').iterate()) {
    util.validate(util.logSchemas.row, row, 'stored log', Err.LOG_CORRUPT)
    if (next !== null && row.seq !== next) {
      throw new Err.ErrorWithCode('stored log row is corrupt', Err.LOG_CORRUPT)
    }
    insert.run(row.seq, row.term, row.entry.byteLength ? row.entry : Buffer.alloc(0))
    next = row.seq + 1n
  }
  db1.prepare(`
    INSERT INTO raft_election (id, current_term, voted_for) VALUES (1, ?, ?)
  `).run(state.election.term, state.election.votedFor)
  const meta = state.meta
  // Generation is local to this file, not part of the donor's protocol state.
  const result = db1.prepare(`
    UPDATE monsterft_meta SET applied_seq = ?, applied_entry_hash = ?,
      receipt_seq = ?, receipt_entry_hash = ?,
      repair_state = ?, pending_cmd_seq = ?, pending_local_digest = ?, applied_local_digest = ?,
      scrub_next_page = ?, scrub_cycle_end = ?, scrub_cmd_count = ?, scrub_page_count = ?
    WHERE id = 1
  `).run(meta.applied_seq, meta.applied_entry_hash,
    meta.receipt_seq, meta.receipt_entry_hash,
    meta.repair_state, meta.pending_cmd_seq, meta.pending_local_digest, meta.applied_local_digest, meta.scrub_next_page,
    meta.scrub_cycle_end, meta.scrub_cmd_count, meta.scrub_page_count)
  if (result.changes !== 1n) { corrupt('meta row is missing') }
  if (!stateDigest(readState(db1)).equals(donorDigest)) {
    corrupt('adopted DB1 state does not match majority')
  }
}

class ProtocolStore {
  constructor(role, base, opts={}) {
    if (!PROCS.includes(role)) {
      throw new Err.ErrorWithCode('Proc role is illegal', Err.ARGUMENT_ILLEGAL)
    }
    this.role = role
    this.paths = databasePaths(base)
    this.log = new SQLiteLog(this.paths[role], opts)
    this._captured = null
    this._donorSnapshot = null
    this._adopted = false
    this._generation = null
    this._generationGet = null
  }

  get db() { return this.log.db }

  load() { return sql.readMeta(this.db) }

  checkGeneration() {
    sql.checkGeneration(this.db, 'monsterft_meta', this._generation, this._generationGet)
  }

  close() {
    let failure
    try { this._releaseDonor() } catch (err) { failure = err }
    try { this.log.close() } catch (err) { failure ??= err }
    this._generation = null
    this._generationGet = null
    this._captured = null
    this._adopted = false
    if (failure) { throw failure }
  }

  _releaseDonor() {
    const snapshot = this._donorSnapshot
    this._donorSnapshot = null
    snapshot?.db.close()
  }

  open(generation, firstEver = true) {
    if (!util.isSeed(generation)) {
      throw new Err.ErrorWithCode('generation must be a nonzero 16-byte Buffer', Err.MONSTER_ILLEGAL)
    }
    if (this.log.isOpen) {
      if (this._generation === null || !generation.equals(this._generation)) {
        throw new Err.ErrorWithCode('DB1 generation different', Err.GENERATION_DIFF)
      }
      this.checkGeneration()
      return
    }
    const local = checkLocals(this.paths, firstEver)
    // Proc owns teardown if startup fails; only roll back any open transaction here
    // so native db.close() is attempted once and cleanup failures are not swallowed.
    try {
      if (local.heal === this.role) { resetDamagedDb1(this.paths[this.role], local.format) }
      this.log.open({ initialize: (db1) => sql.createMeta(db1, generation) })
      configureManagedWal(this.db)
      this.db.exec('BEGIN IMMEDIATE')
      sql.readMeta(this.db)
      sql.claimGeneration(this.db, 'monsterft_meta', generation)
      this.log.readHead()
      // Generation checks run on the hot path, so cache the prepared query.
      this._generationGet = this.db.prepare('SELECT generation FROM monsterft_meta WHERE id = 1')
      this.db.exec('COMMIT')
      this._generation = generation
    } catch (err) {
      if (this.db?.isTransaction) { try { this.db.exec('ROLLBACK') } catch { } }
      throw err
    }
  }

  capture() {
    this.log._assertOpen()
    this._captured = null
    this._adopted = false
    this._releaseDonor()
    const readers = []
    try {
      const entries = PROCS.map((role) => {
        const path = this.paths[role]
        if (!fileExists(path)) { return null }
        let db = null
        try {
          db = new DatabaseSync(path, { readOnly: true, readBigInts: true })
          db.exec('BEGIN')
          sql.checkGeneration(db, 'monsterft_meta', this._generation)
          readState(db)
          const image = readDb1Image(db)
          readers.push(db)
          return { db, image }
        } catch (err) {
          if (db !== null) { try { db.close() } catch { } }
          if (!Err.isStartupCorruptionError(Err.wrapError(err))) { throw err }
          return null
        }
      })
      const winner = entries.findIndex((entry) => entry !== null &&
        entries.filter((peer) => peer !== null && entry.image.digest.equals(peer.image.digest)).length >= 2)
      if (winner < 0) { corrupt('DB1 states have no majority') }
      const receipt = readDatabase(this.paths.apply, (db2) => {
        sql.checkGeneration(db2, 'monsterft_generation', this._generation)
        return sql.readApply(db2)
      })
      const selectedDigest = entries[winner].image.digest
      const donorRole = PROCS[winner]
      const own = entries[PROCS.indexOf(this.role)]
      if (own === null || !own.image.digest.equals(selectedDigest)) {
        // Adoption streams the image already approved by this capture.
        const donorDb = entries[winner].db
        const readerIndex = readers.indexOf(donorDb)
        if (readerIndex >= 0) { readers.splice(readerIndex, 1) }
        this._donorSnapshot = { db: donorDb, image: entries[winner].image }
      }
      closeReaders(readers)
      this._captured = { selectedDigest, receipt }
      return { state: selectedDigest, receipt: receiptDigest(receipt), donor: donorRole }
    } catch (err) {
      try { closeReaders(readers) } catch { }
      try { this._releaseDonor() } catch { }
      throw err
    }
  }

  adopt() {
    const captured = this._captured
    if (captured === null) {
      throw new Err.ErrorWithCode('DB1 state has not been captured', Err.MONSTER_ILLEGAL)
    }
    const { selectedDigest } = captured
    try {
      if (this._donorSnapshot !== null) {
        const donorImage = this._donorSnapshot.image
        const installer = new DatabaseSync(':memory:', { readBigInts: true, defensive: false })
        try {
          installer.prepare('ATTACH DATABASE ? AS repair').run(this.paths[this.role])
          installer.exec('PRAGMA repair.journal_mode = WAL; PRAGMA repair.synchronous = FULL; BEGIN IMMEDIATE')
          sql.checkGeneration(installer, 'monsterft_meta', this._generation,
            installer.prepare('SELECT generation FROM repair.monsterft_meta WHERE id = 1'))
          writeDb1Image(installer, donorImage)
          installer.exec('COMMIT')
        } catch (err) {
          try { installer.close() } catch { }
          throw err
        }
        installer.close()
        // Discard schema, prepared statements and log caches after page replacement.
        this.log.close()
        this._generationGet = null
        this.log.open()
        configureManagedWal(this.db)
        this._generationGet = this.db.prepare('SELECT generation FROM monsterft_meta WHERE id = 1')
        if (!this.pageDigest().equals(selectedDigest)) {
          corrupt('adopted DB1 state does not match majority')
        }
      } else {
        this.checkGeneration()
      }
      this.log.readHead()
    } catch (err) {
      this._captured = null
      this._adopted = false
      try { this._releaseDonor() } catch { }
      throw err
    }
    this._releaseDonor()
    this._adopted = true
  }

  pageDigest() {
    this.db.exec('BEGIN')
    try {
      this.checkGeneration()
      const digest = readDb1Image(this.db).digest
      this.db.exec('COMMIT')
      return digest
    } catch (err) {
      if (this.db.isTransaction) { try { this.db.exec('ROLLBACK') } catch { } }
      throw err
    }
  }

  reconcile() {
    if (!this._adopted) {
      throw new Err.ErrorWithCode('DB1 state has not been adopted', Err.MONSTER_ILLEGAL)
    }
    this.db.exec('BEGIN IMMEDIATE')
    try {
      this.checkGeneration()
      const meta = sql.reconcileReceipt(this.db, this._captured.receipt)
      this.db.exec('COMMIT')
      return meta
    } catch (err) {
      if (this.db.isTransaction) { try { this.db.exec('ROLLBACK') } catch { } }
      throw err
    }
  }
}

export {
  ProtocolStore, databasePaths, openApplyDatabase,
  readDatabase, readState, stateDigest, receiptDigest, copyDb1Into,
}
