import { DatabaseSync } from 'node:sqlite'
import * as Err from '../error.js'
import * as util from '../util.js'
import { computeElectionHash } from '../log.js'
import { checkGeneration, readMeta } from '../utils.js'
import { entryHash } from '../utilm.js'

const asBuffer = (value) => Buffer.from(value.buffer, value.byteOffset, value.byteLength)

// Local, non-consensus background DB1 scrubber (cycle-coupled to DB2 scrub settings,
// zero new config options). Uses a dedicated read-only SQLite connection that evicts
// clean PCache pages via PRAGMA shrink_memory before each short read snapshot so reads
// check backing storage instead of stale cache.
class Db1Scrubber {
  constructor(db1Path, { expectedGeneration = null } = {}) {
    this.db1Path = db1Path
    this.expectedGeneration = expectedGeneration
    this.db = null
    this._stmts = null
    this.cursorSeq = null
    this.expectedHash = null
    this.cycleCheckedRows = 0
    this.completedCycles = 0
    this.closed = false
  }

  _open() {
    if (this.closed) {
      throw new Err.ErrorWithCode('DB1 scrubber is closed', Err.NODE_NOT_OPEN)
    }
    if (this.db !== null) { return }
    const db = new DatabaseSync(this.db1Path, { readOnly: true, readBigInts: true })
    try {
      db.exec('PRAGMA busy_timeout = 0;')
      this._stmts = {
        electionGet: db.prepare('SELECT id, current_term, voted_for, row_hash FROM raft_election'),
        begin: db.prepare('SELECT seq FROM raft_log ORDER BY seq ASC LIMIT 1'),
        rowGet: db.prepare('SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq = ?'),
        rangeDesc: db.prepare(
          'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?',
        ),
        rangeAbove: db.prepare(
          'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq > ? ORDER BY seq ASC',
        ),
      }
      this.db = db
    } catch (err) {
      try { db.close() } catch { }
      throw err
    }
  }

  _verifyRowHash(row) {
    util.validate(util.logSchemas.row, row, 'DB1 scrub log row', Err.LOG_CORRUPT)
    const prevHash = asBuffer(row.prev_hash)
    const entry = asBuffer(row.entry)
    const storedHash = asBuffer(row.entry_hash)
    if (row.seq === 0n && !prevHash.equals(util.ZERO_HASH)) {
      throw new Err.ErrorWithCode('DB1 scrub found non-zero genesis prev_hash', Err.LOG_CORRUPT)
    }
    if (!entryHash(row.seq, row.term, prevHash, entry).equals(storedHash)) {
      throw new Err.ErrorWithCode(`DB1 scrub hash mismatch at seq ${row.seq}`, Err.LOG_CORRUPT)
    }
    return { seq: row.seq, term: row.term, prevHash, entry, entryHash: storedHash }
  }

  _verifyElection() {
    const rows = this._stmts.electionGet.all()
    if (rows.length !== 1 || rows[0].id !== 1n) {
      throw new Err.ErrorWithCode('DB1 scrub found missing or non-singleton raft_election row', Err.LOG_CORRUPT)
    }
    util.validate(util.logSchemas.electionRow, rows[0], 'DB1 scrub election', Err.LOG_CORRUPT)
    if (!computeElectionHash(rows[0]).equals(asBuffer(rows[0].row_hash))) {
      throw new Err.ErrorWithCode('DB1 scrub found raft_election row_hash mismatch', Err.LOG_CORRUPT)
    }
  }

  _verifyUncommittedTail(appliedSeq, anchorHash) {
    const above = this._stmts.rangeAbove.all(appliedSeq)
    let expSeq = appliedSeq + 1n
    let expPrev = anchorHash
    for (let i = 0; i < above.length; i++) {
      const r = this._verifyRowHash(above[i])
      if (r.seq !== expSeq || !r.prevHash.equals(expPrev)) {
        throw new Err.ErrorWithCode(`DB1 scrub found broken uncommitted tail at seq ${r.seq}`, Err.LOG_CORRUPT)
      }
      expSeq = r.seq + 1n
      expPrev = r.entryHash
    }
  }

  step({ maxRows = 64, maxBytes = 256 * 1024 } = {}) {
    this._open()
    this.db.exec('PRAGMA shrink_memory')
    this.db.exec('BEGIN')
    try {
      if (this.expectedGeneration !== null) {
        checkGeneration(this.db, 'monsterft_meta', this.expectedGeneration)
      }
      if (this.cursorSeq === null) {
        this._verifyElection()
        const meta = readMeta(this.db)
        if (meta.applied_seq < 0n) {
          this._verifyUncommittedTail(-1n, util.ZERO_HASH)
          this.completedCycles++
          return { done: true, checkedRows: 0, cycleComplete: true }
        }
        const beginRowAtStart = this._stmts.begin.get()
        const startBegin = beginRowAtStart ? beginRowAtStart.seq : -1n
        if (startBegin < 0n) {
          throw new Err.ErrorWithCode('DB1 scrub found empty raft_log despite applied state', Err.LOG_CORRUPT)
        }
        if (meta.applied_seq >= startBegin) {
          const appliedRow = this._stmts.rowGet.get(meta.applied_seq)
          if (!appliedRow) {
            throw new Err.ErrorWithCode('DB1 scrub missing raft_log row for applied_seq', Err.MONSTER_CORRUPT)
          }
          const verifiedApplied = this._verifyRowHash(appliedRow)
          if (!verifiedApplied.entryHash.equals(asBuffer(meta.applied_entry_hash))) {
            throw new Err.ErrorWithCode('DB1 scrub applied_entry_hash mismatch with raft_log', Err.MONSTER_CORRUPT)
          }
        }
        if (meta.pending_cmd_seq !== null) {
          if (meta.pending_cmd_seq < startBegin) {
            throw new Err.ErrorWithCode('DB1 scrub pending_cmd_seq precedes log begin', Err.MONSTER_CORRUPT)
          }
          const pendingRow = this._stmts.rowGet.get(meta.pending_cmd_seq)
          if (!pendingRow) {
            throw new Err.ErrorWithCode('DB1 scrub missing raft_log row for pending_cmd_seq', Err.MONSTER_CORRUPT)
          }
          this._verifyRowHash(pendingRow)
        }
        const anchorHash = Buffer.from(asBuffer(meta.applied_entry_hash))
        this._verifyUncommittedTail(meta.applied_seq, anchorHash)
        this.cursorSeq = meta.applied_seq
        this.expectedHash = anchorHash
        this.cycleCheckedRows = 0
      }

      const beginRow = this._stmts.begin.get()
      const logBegin = beginRow ? beginRow.seq : -1n
      if (logBegin < 0n) {
        throw new Err.ErrorWithCode('DB1 scrub found empty raft_log despite applied state', Err.LOG_CORRUPT)
      }
      if (this.cursorSeq < logBegin) {
        this.cursorSeq = null
        this.expectedHash = null
        this.completedCycles++
        return { done: true, checkedRows: 0, cycleComplete: true }
      }

      const limit = Math.max(1, maxRows)
      const rows = this._stmts.rangeDesc.all(this.cursorSeq, limit)
      if (rows.length === 0) {
        throw new Err.ErrorWithCode(`DB1 scrub missing raft_log row at seq ${this.cursorSeq}`, Err.LOG_CORRUPT)
      }

      let checked = 0
      let bytes = 0
      let expSeq = this.cursorSeq
      let expHash = this.expectedHash
      for (let i = 0; i < rows.length; i++) {
        const r = this._verifyRowHash(rows[i])
        if (r.seq !== expSeq) {
          throw new Err.ErrorWithCode(`DB1 scrub found raft_log gap: expected seq ${expSeq}, got ${r.seq}`, Err.LOG_CORRUPT)
        }
        if (!r.entryHash.equals(expHash)) {
          throw new Err.ErrorWithCode(`DB1 scrub found broken raft_log hash chain at seq ${r.seq}`, Err.LOG_CORRUPT)
        }
        checked++
        this.cycleCheckedRows++
        expSeq = r.seq - 1n
        expHash = Buffer.from(r.prevHash)
        bytes += r.entry.length + 128
        if (checked >= 1 && bytes >= maxBytes) { break }
      }

      if (expSeq < 0n || expSeq < logBegin) {
        this.cursorSeq = null
        this.expectedHash = null
        this.completedCycles++
        return { done: true, checkedRows: checked, cycleComplete: true }
      }
      this.cursorSeq = expSeq
      this.expectedHash = expHash
      return { done: false, checkedRows: checked, cycleComplete: false }
    } finally {
      try { if (this.db?.isTransaction) { this.db.exec('ROLLBACK') } } catch { }
    }
  }

  close() {
    this.closed = true
    this._stmts = null
    const db = this.db
    this.db = null
    if (db) {
      try { if (db.isOpen) { db.close() } } catch { }
    }
  }
}

export { Db1Scrubber }
