import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { pack } from 'msgpackr'
import { SQLiteLog, computeElectionHash } from './log.js'
import * as Err from './error.js'
import * as util from './util.js'
import * as sql from './utils.js'
import { entryHash } from './utilm.js'
import { configureManagedWal } from './wal/checkpoint.js'

const PROCS = ['procA', 'procB']
const TABLES = ['raft_log', 'raft_election', 'monsterft_meta']
const VERIFY_BATCH = 1024
const asBuffer = (value) => value === null || value === undefined ? null :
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
    procA: `${base}1a`, procB: `${base}1b`, apply: `${base}2`,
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
  const { election, meta, head, begin } = state
  return util.hash(pack([
    election.term, election.votedFor,
    meta.rev,
    meta.applied_seq, asBuffer(meta.applied_entry_hash),
    meta.receipt_seq, asBuffer(meta.receipt_entry_hash),
    meta.repair_state,
    meta.pending_cmd_seq, asBuffer(meta.pending_local_digest), asBuffer(meta.applied_local_digest),
    meta.scrub_next_page, meta.scrub_cycle_end, meta.scrub_page_count,
    begin ?? -1n,
    head === null ? null : [head.seq, head.term, asBuffer(head.prev_hash), asBuffer(head.entry_hash)],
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

function verifyLogRow(row, expectedSeq = undefined) {
  util.validate(util.logSchemas.row, row, 'stored log', Err.LOG_CORRUPT)
  if (expectedSeq !== undefined && row.seq !== expectedSeq) {
    throw new Err.ErrorWithCode(`stored log gap: expected seq ${expectedSeq}, got ${row.seq}`, Err.LOG_CORRUPT)
  }
  const prevHash = asBuffer(row.prev_hash)
  const entry = asBuffer(row.entry)
  const storedHash = asBuffer(row.entry_hash)
  if (row.seq === 0n && !prevHash.equals(util.ZERO_HASH)) {
    throw new Err.ErrorWithCode('stored genesis prev_hash must be zero', Err.LOG_CORRUPT)
  }
  if (!entryHash(row.seq, row.term, prevHash, entry).equals(storedHash)) {
    throw new Err.ErrorWithCode(`stored log hash mismatch at seq ${row.seq}`, Err.LOG_CORRUPT)
  }
  return { seq: row.seq, term: row.term, prev_hash: prevHash, entry, entry_hash: storedHash }
}

function readState(db) {
  const tables = schema(db)
  for (const name of TABLES) {
    if (!tables.some((row) => row.type === 'table' && row.name === name)) {
      const code = name === 'monsterft_meta' ? Err.MONSTER_CORRUPT : Err.LOG_CORRUPT
      throw new Err.ErrorWithCode(`${name} table is missing`, code)
    }
  }
  const elections = db.prepare(`
    SELECT id, current_term, voted_for, row_hash FROM raft_election
  `).all()
  if (elections.length !== 1 || elections[0].id !== 1n) {
    throw new Err.ErrorWithCode('election row is missing or not singleton', Err.LOG_CORRUPT)
  }
  util.validate(util.logSchemas.electionRow, elections[0], 'stored election', Err.LOG_CORRUPT)
  if (!computeElectionHash(elections[0]).equals(asBuffer(elections[0].row_hash))) {
    throw new Err.ErrorWithCode('stored election row_hash mismatch', Err.LOG_CORRUPT)
  }
  const rawHead = db.prepare(
    'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log ORDER BY seq DESC LIMIT 1',
  ).get()
  const first = db.prepare('SELECT seq FROM raft_log ORDER BY seq LIMIT 1').get()
  let head = null
  let begin = -1n
  if (rawHead !== undefined) {
    head = verifyLogRow(rawHead)
    util.validate(util.schemas.nonnegativeSeq, first?.seq, 'stored log begin', Err.LOG_CORRUPT)
    begin = first.seq
  }
  const meta = sql.readMeta(db)
  return {
    election: { term: elections[0].current_term, votedFor: elections[0].voted_for },
    meta,
    head,
    begin,
  }
}

// Self-verifying logical DB1 check (no PRAGMA integrity_check needed): verifies
// metadata row hashes, cross-table invariants, and walks the entire retained
// raft_log hash chain backwards from head to begin.
function verifyDb1Full(db) {
  const state = readState(db)
  const { meta, head, begin } = state
  if (head === null) {
    if (meta.applied_seq !== -1n || meta.pending_cmd_seq !== null) {
      corrupt('applied state exists without raft_log rows')
    }
    return state
  }
  if (meta.applied_seq >= 0n) {
    if (meta.applied_seq > head.seq) {
      corrupt('applied_seq exceeds raft_log head')
    }
    if (meta.applied_seq >= begin) {
      sql.verifyEntry(db, meta.applied_seq, meta.applied_entry_hash, 'applied')
    }
  }
  if (meta.pending_cmd_seq !== null) {
    if (meta.pending_cmd_seq < begin) {
      corrupt('pending command log entry is before log begin')
    }
    const row = db.prepare(
      'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq = ?',
    ).get(meta.pending_cmd_seq)
    if (row === undefined) { corrupt('pending command log entry not found') }
    verifyLogRow(row, meta.pending_cmd_seq)
  }
  const rangeDesc = db.prepare(
    'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?',
  )
  let expSeq = head.seq
  let expHash = head.entry_hash
  while (expSeq >= begin && expSeq >= 0n) {
    const rows = rangeDesc.all(expSeq, VERIFY_BATCH)
    if (rows.length === 0) {
      throw new Err.ErrorWithCode(`stored log gap at seq ${expSeq}`, Err.LOG_CORRUPT)
    }
    for (const raw of rows) {
      const row = verifyLogRow(raw, expSeq)
      if (!row.entry_hash.equals(expHash)) {
        throw new Err.ErrorWithCode(`stored log hash chain broken at seq ${row.seq}`, Err.LOG_CORRUPT)
      }
      expSeq = row.seq - 1n
      expHash = row.prev_hash
    }
  }
  return state
}

function isConsistentWithDb2(db1, state, receipt) {
  sql.validateReceipt(receipt)
  const { meta, begin } = state
  if (receipt.seq > meta.applied_seq) {
    if (receipt.seq !== meta.applied_seq + 1n) {
      corrupt('apply receipt is more than one entry ahead of DB1 checkpoint')
    }
    if (meta.pending_cmd_seq !== null) {
      corrupt('apply receipt is ahead of DB1 checkpoint while a CMD is pending')
    }
    if (meta.repair_state !== BigInt(Err.REPAIR_NONE) && meta.repair_state !== BigInt(Err.REPAIR_NO_REPL)) {
      corrupt('apply receipt is ahead of DB1 checkpoint while a repair fence is set')
    }
    sql.verifyEntry(db1, receipt.seq, receipt.entry_hash, 'apply')
    return true
  }
  if (receipt.seq === -1n) {
    if (meta.applied_seq !== -1n) {
      corrupt('apply receipt seq is -1 but DB1 applied_seq is not')
    }
    return true
  }
  if (meta.pending_cmd_seq !== null &&
      receipt.seq === meta.pending_cmd_seq &&
      receipt.seq > meta.receipt_seq) {
    if (meta.repair_state !== BigInt(Err.REPAIR_NONE) && meta.repair_state !== BigInt(Err.REPAIR_NO_REPL)) {
      corrupt('apply receipt is ahead of DB1 receipt while a repair fence is set')
    }
    if (!asBuffer(meta.pending_local_digest).equals(asBuffer(receipt.local_digest))) {
      corrupt('apply local digest does not match pending CMD digest')
    }
    sql.verifyEntry(db1, receipt.seq, receipt.entry_hash, 'apply')
    return true
  }
  if (receipt.seq !== meta.receipt_seq) {
    corrupt('apply receipt sequence does not match')
  }
  if (!asBuffer(meta.receipt_entry_hash).equals(asBuffer(receipt.entry_hash))) {
    corrupt('apply receipt entry hash does not match')
  }
  if (!asBuffer(meta.applied_local_digest).equals(asBuffer(receipt.local_digest))) {
    corrupt('apply local digest does not match')
  }
  if (begin >= 0n && receipt.seq >= begin) {
    sql.verifyEntry(db1, receipt.seq, receipt.entry_hash, 'apply')
  }
  return true
}

function canRollForward(winnerDb, winner, loser) {
  if (winner.meta.rev !== loser.meta.rev + 1n) {
    corrupt('DB1 revisions are not adjacent')
  }
  if (winner.election.term < loser.election.term) {
    corrupt('DB1 newer revision regressed election term')
  }
  if (winner.election.term === loser.election.term &&
      loser.election.votedFor !== null &&
      winner.election.votedFor !== loser.election.votedFor) {
    corrupt('DB1 newer revision changed same-term voted_for')
  }
  if (winner.meta.applied_seq < loser.meta.applied_seq) {
    corrupt('DB1 newer revision regressed applied_seq')
  }
  if (winner.meta.receipt_seq < loser.meta.receipt_seq) {
    corrupt('DB1 newer revision regressed receipt_seq')
  }
  if (loser.meta.repair_state !== BigInt(Err.REPAIR_NONE) &&
      winner.meta.repair_state !== loser.meta.repair_state) {
    corrupt('DB1 newer revision cleared repair fence')
  }
  if (loser.meta.applied_seq >= 0n && winner.begin >= 0n && loser.meta.applied_seq >= winner.begin) {
    sql.verifyEntry(winnerDb, loser.meta.applied_seq, loser.meta.applied_entry_hash, 'roll-forward')
  }
  return true
}

function resetDamagedDb1(filename) {
  util.deleteSQLiteFiles(filename)
}

// Resume interrupted initialization only while all existing local databases
// are still pristine. With 2 Procs, tolerate one missing, empty, or corrupt DB1
// when DB2 exists and the surviving DB1 passes full logical hash-chain verification.
const corruptHintPath = (filename) => `${filename}.corrupt`

function checkLocals(paths, firstEver = true) {
  let applyIncomplete = false
  let applyPristine = true
  let applyReceipt = null
  if (!fileExists(paths.apply)) {
    applyIncomplete = true
  } else {
    readDatabase(paths.apply, (db) => {
      const tables = schema(db)
      if (tables.length === 0) {
        applyIncomplete = true
        return
      }
      applyReceipt = sql.readApply(db)
      applyPristine = applyReceipt.seq === -1n && tables.every((row) =>
        row.type === 'table' && ['monsterft_generation', 'monsterft_meta_apply'].includes(row.name))
    })
  }
  const verifyFull = PROCS.some((role) => fs.existsSync(corruptHintPath(paths[role])))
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
        const state = verifyFull ? verifyDb1Full(db) : readState(db)
        const pristine = state.head === null &&
          state.election.term === 0n && state.election.votedFor === null &&
          state.meta.rev === 0n &&
          state.meta.applied_seq === -1n && state.meta.repair_state === BigInt(Err.REPAIR_NONE) &&
          state.meta.scrub_next_page === 1n && state.meta.scrub_cycle_end === 0n &&
          state.meta.scrub_page_count === 0n &&
          tables.every((row) => row.type === 'table' && TABLES.includes(row.name))
        return {
          empty: false, role, pristine, state, digest: stateDigest(state),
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
    return { heal: null, survivor: null }
  }
  if (firstEver && damaged.length === 0 && applyPristine && healthy.every((entry) => entry.pristine)) {
    return { heal: null, survivor: null }
  }
  if (!applyIncomplete && healthy.length === 1 && missing.length + damaged.length === 1) {
    const survivor = healthy[0]
    readDatabase(paths[survivor.role], (db) => {
      const verified = verifyDb1Full(db)
      if (applyReceipt !== null) {
        isConsistentWithDb2(db, verified, applyReceipt)
      }
    })
    return { heal: damaged[0]?.role ?? missing[0], survivor: survivor.role }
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
  const insert = db1.prepare(
    'INSERT INTO raft_log (seq, term, prev_hash, entry, entry_hash) VALUES (?, ?, ?, ?, ?)',
  )
  let next = null
  let prevExpected = null
  for (const raw of donor.prepare(
    'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log ORDER BY seq',
  ).iterate()) {
    const row = verifyLogRow(raw, next ?? undefined)
    if (prevExpected !== null && !row.prev_hash.equals(prevExpected)) {
      throw new Err.ErrorWithCode(`stored log hash chain broken at seq ${row.seq}`, Err.LOG_CORRUPT)
    }
    insert.run(row.seq, row.term, row.prev_hash, row.entry.byteLength ? row.entry : Buffer.alloc(0), row.entry_hash)
    next = row.seq + 1n
    prevExpected = row.entry_hash
  }
  const electionRowHash = computeElectionHash({
    current_term: state.election.term,
    voted_for: state.election.votedFor,
  })
  db1.prepare(`
    INSERT INTO raft_election (id, current_term, voted_for, row_hash) VALUES (1, ?, ?, ?)
  `).run(state.election.term, state.election.votedFor, electionRowHash)
  const localMeta = sql.readMetaRaw(db1)
  const meta = state.meta
  // Generation is local to this file, not part of the donor's protocol state.
  sql.writeMetaRow(db1, {
    ...meta,
    generation: localMeta.generation,
  })
  if (!stateDigest(readState(db1)).equals(donorDigest)) {
    corrupt('adopted DB1 state does not match selected donor')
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
    this.dirty = false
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
    this.dirty = false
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
      if (local.heal === this.role) { resetDamagedDb1(this.paths[this.role]) }
      this.log.open({
        initialize: (db1) => {
          sql.createMeta(db1, generation)
          if (local.heal === this.role && local.survivor !== null) {
            readDatabase(this.paths[local.survivor], (donorDb) => {
              const donorState = verifyDb1Full(donorDb)
              copyDb1Into(db1, donorDb, stateDigest(donorState))
            })
          }
        },
      })
      configureManagedWal(this.db)
      this.db.exec('BEGIN IMMEDIATE')
      sql.readMeta(this.db)
      sql.claimGeneration(this.db, 'monsterft_meta', generation)
      this.log.readHead()
      // Generation checks run on the hot path, so cache the prepared query.
      this._generationGet = this.db.prepare('SELECT generation FROM monsterft_meta WHERE id = 1')
      this.db.exec('COMMIT')
      this._generation = generation
      try { fs.rmSync(corruptHintPath(this.paths[this.role]), { force: true }) } catch { }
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
          const state = readState(db)
          readers.push(db)
          return { role, db, state, digest: stateDigest(state) }
        } catch (err) {
          if (db !== null) { try { db.close() } catch { } }
          if (!Err.isStartupCorruptionError(Err.wrapError(err))) { throw err }
          return null
        }
      })
      const receipt = readDatabase(this.paths.apply, (db2) => {
        sql.checkGeneration(db2, 'monsterft_generation', this._generation)
        return sql.readApply(db2)
      })
      const [a, b] = entries
      let winner = null
      if (a && b) {
        if (a.state.meta.rev === b.state.meta.rev) {
          if (!a.digest.equals(b.digest)) {
            corrupt('DB1 states disagree at the same revision')
          }
          winner = a
        } else if (a.state.meta.rev === b.state.meta.rev + 1n) {
          verifyDb1Full(a.db)
          verifyDb1Full(b.db)
          canRollForward(a.db, a.state, b.state)
          isConsistentWithDb2(a.db, a.state, receipt)
          winner = a
        } else if (b.state.meta.rev === a.state.meta.rev + 1n) {
          verifyDb1Full(b.db)
          verifyDb1Full(a.db)
          canRollForward(b.db, b.state, a.state)
          isConsistentWithDb2(b.db, b.state, receipt)
          winner = b
        } else {
          corrupt('DB1 revisions diverged by more than one step')
        }
      } else if (a || b) {
        const survivor = a ?? b
        verifyDb1Full(survivor.db)
        isConsistentWithDb2(survivor.db, survivor.state, receipt)
        winner = survivor
      } else {
        corrupt('DB1 states are both unavailable')
      }
      const selectedDigest = winner.digest
      const donorRole = winner.role
      const own = entries[PROCS.indexOf(this.role)]
      if (own === null || !own.digest.equals(selectedDigest)) {
        const donorDb = winner.db
        const readerIndex = readers.indexOf(donorDb)
        if (readerIndex >= 0) { readers.splice(readerIndex, 1) }
        this._donorSnapshot = { db: donorDb, digest: selectedDigest }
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
        this.db.exec('BEGIN IMMEDIATE')
        try {
          this.checkGeneration()
          copyDb1Into(this.db, this._donorSnapshot.db, selectedDigest)
          this.db.exec('COMMIT')
        } catch (err) {
          if (this.db.isTransaction) { try { this.db.exec('ROLLBACK') } catch { } }
          throw err
        }
        this.log.readHead()
      } else {
        this.checkGeneration()
        this.log.readHead()
      }
    } catch (err) {
      this._captured = null
      this._adopted = false
      try { this._releaseDonor() } catch { }
      throw err
    }
    this._releaseDonor()
    this._adopted = true
  }

  stateDigest() {
    this.db.exec('BEGIN')
    try {
      this.checkGeneration()
      const digest = stateDigest(readState(this.db))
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
  PROCS, ProtocolStore, databasePaths, openApplyDatabase,
  readDatabase, readState, verifyDb1Full, verifyLogRow,
  isConsistentWithDb2, canRollForward, stateDigest, receiptDigest, copyDb1Into,
}
