import { DatabaseSync } from 'node:sqlite'
import * as Err from '../error.js'
import * as util from '../util.js'
import * as wire from '../wire.js'
import * as C from '../crypto.js'
import { checkGeneration, readMeta } from '../storage.js'
import { computeBftStateHash } from '../log.js'

// Local, non-consensus background DB1 scrubber (Option 1: cycle-coupled to DB2 scrub config).
// Uses a dedicated read-only SQLite connection that evicts clean PCache pages via
// PRAGMA shrink_memory before each short read transaction (never blocking WAL checkpoints),
// verifies bft_state cryptographic QCs & monsterft_meta at each cycle start, and walks
// bft_log backwards from commit_qc.entryHash verifying XXH3-128 row digests and prev_hash linkage.
class Db1Scrubber {
  constructor(db1Path, opts) {
    this.db1Path = db1Path
    this.id = opts.id
    this.pubKeys = opts.pubKeys
    this.quorum = opts.quorum
    this.clusterId = opts.clusterId
    this.expectedGeneration = opts.expectedGeneration ?? null
    this.allowNullDigest = opts.allowNullDigest === true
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
      // B11 Option A: Never stall the consensus event loop synchronously; RepairEngine retries SQLITE_BUSY cleanly.
      db.exec('PRAGMA busy_timeout = 0;')
      this._stmts = {
        stateGet: db.prepare('SELECT * FROM bft_state WHERE id = 1'),
        begin: db.prepare('SELECT seq FROM bft_log ORDER BY seq ASC LIMIT 1'),
        rowGet: db.prepare('SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log WHERE seq = ?'),
        rangeDesc: db.prepare(
          'SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?',
        ),
        rangeAbove: db.prepare(
          'SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log WHERE seq > ? ORDER BY seq ASC',
        ),
      }
      this.db = db
    } catch (err) {
      try { db.close() } catch {}
      throw err
    }
  }

  _decodeBlob(blob, label) {
    if (blob === null || blob === undefined) { return null }
    try {
      return wire.decodePayload(Buffer.from(util.asBuffer(blob)))
    } catch (err) {
      throw Err.wrapError(err, Err.LOG_CORRUPT, `DB1 scrub ${label} decode `)
    }
  }

  _verifyStateRow(row) {
    if (!row || row.id !== 1n) {
      throw new Err.ErrorWithCode('DB1 scrub found missing bft_state row', Err.LOG_CORRUPT)
    }
    const gen = util.asBuffer(row.generation)
    const rowHash = row.row_hash === null || row.row_hash === undefined ? null : util.asBuffer(row.row_hash)
    const votedHash = row.voted_hash === null ? null : util.asBuffer(row.voted_hash)
    if (!util.isHash(gen) || !util.isHash(rowHash) || !util.isView(row.current_view) ||
        !util.isSeq(row.voted_view) || !util.isSeq(row.voted_seq) ||
        !util.isSeq(row.timeout_view) || !util.isSeq(row.commit_seq) || !util.isSeq(row.commit_view)) {
      throw new Err.ErrorWithCode('DB1 scrub found corrupt bft_state scalars', Err.LOG_CORRUPT)
    }
    // F-05: Verify XXH3-128 row checksum over all bft_state columns!
    if (!computeBftStateHash(row).equals(rowHash)) {
      throw new Err.ErrorWithCode('DB1 scrub found bft_state row_hash mismatch', Err.LOG_CORRUPT)
    }
    if (row.voted_view > row.current_view || row.timeout_view > row.current_view ||
        row.commit_view > row.current_view) {
      throw new Err.ErrorWithCode('DB1 scrub found bft_state view invariant violation', Err.LOG_CORRUPT)
    }
    if (row.voted_view >= 0n) {
      if (!util.isNonNegSeq(row.voted_seq) || !util.isHash(votedHash)) {
        throw new Err.ErrorWithCode('DB1 scrub found inconsistent bft_state voted fields', Err.LOG_CORRUPT)
      }
    } else if (row.voted_seq !== -1n || votedHash !== null) {
      throw new Err.ErrorWithCode('DB1 scrub found voted fields with voted_view -1', Err.LOG_CORRUPT)
    }

    const lockedQc = this._decodeBlob(row.locked_qc, 'locked_qc')
    const commitQc = this._decodeBlob(row.commit_qc, 'commit_qc')
    const lastTimeoutQc = this._decodeBlob(row.last_timeout_qc, 'last_timeout_qc')
    const lastHighEntry = this._decodeBlob(row.last_high_entry, 'last_high_entry')
    const highestCommitQc = this._decodeBlob(row.highest_commit_qc, 'highest_commit_qc')
    const timeoutVote = this._decodeBlob(row.timeout_vote, 'timeout_vote')

    if (lockedQc !== null && (!C.verifyPrepareQc(lockedQc, this.pubKeys, this.quorum) || lockedQc.view > row.current_view)) {
      throw new Err.ErrorWithCode('DB1 scrub found invalid locked_qc', Err.LOG_CORRUPT)
    }
    if (row.commit_seq >= 0n) {
      if (!util.isView(row.commit_view) || !commitQc ||
          commitQc.seq !== row.commit_seq || commitQc.view !== row.commit_view ||
          (!this.allowNullDigest && commitQc.localDigest === null) ||
          !C.verifySyncQc(commitQc, this.pubKeys, this.quorum)) {
        throw new Err.ErrorWithCode('DB1 scrub found invalid commit_qc', Err.LOG_CORRUPT)
      }
    } else if (commitQc !== null) {
      throw new Err.ErrorWithCode('DB1 scrub found commit_qc with commit_seq -1', Err.LOG_CORRUPT)
    }
    if (lastTimeoutQc !== null && !C.verifyTimeoutQc(lastTimeoutQc, this.pubKeys, this.quorum)) {
      throw new Err.ErrorWithCode('DB1 scrub found invalid last_timeout_qc', Err.LOG_CORRUPT)
    }
    if (lastHighEntry !== null) {
      if (!lastTimeoutQc?.highQc || !util.isView(lastHighEntry.entryView) ||
          !(lastHighEntry.entry instanceof Uint8Array)) {
        throw new Err.ErrorWithCode('DB1 scrub found corrupt last_high_entry', Err.LOG_CORRUPT)
      }
      const hqc = lastTimeoutQc.highQc
      const h = C.entryHash(hqc.seq, lastHighEntry.entryView, hqc.prevHash, hqc.prevDigest, util.asBuffer(lastHighEntry.entry))
      if (!h.equals(util.asBuffer(hqc.entryHash))) {
        throw new Err.ErrorWithCode('DB1 scrub found mismatched last_high_entry hash', Err.LOG_CORRUPT)
      }
    }
    if (highestCommitQc !== null && (
      (!this.allowNullDigest && highestCommitQc.localDigest === null) ||
      !C.verifySyncQc(highestCommitQc, this.pubKeys, this.quorum)
    )) {
      throw new Err.ErrorWithCode('DB1 scrub found invalid highest_commit_qc', Err.LOG_CORRUPT)
    }
    if (timeoutVote !== null) {
      const selfPk = this.pubKeys.get(this.id)
      const validShape = typeof timeoutVote === 'object' && util.isView(timeoutVote.view) &&
        (timeoutVote.highQc === null ||
          (C.verifyPrepareQc(timeoutVote.highQc, this.pubKeys, this.quorum) &&
            timeoutVote.highQc.view <= timeoutVote.view))
      if (!validShape || !selfPk ||
          !C.verifyTimeoutVote(timeoutVote.view, C.highQcRef(timeoutVote.highQc), timeoutVote.sig, selfPk, this.clusterId)) {
        throw new Err.ErrorWithCode('DB1 scrub found invalid timeout_vote', Err.LOG_CORRUPT)
      }
    }

    return { commitSeq: row.commit_seq, commitQc }
  }

  _verifyRowHash(r) {
    if (!util.isNonNegSeq(r.seq) || !util.isView(r.entry_view) ||
        !util.isHash(r.prev_hash) || !util.isHash(r.prev_digest) || !util.isHash(r.entry_hash)) {
      throw new Err.ErrorWithCode('DB1 scrub found corrupt bft_log row fields', Err.LOG_CORRUPT)
    }
    const prevHash = util.asBuffer(r.prev_hash)
    const prevDigest = util.asBuffer(r.prev_digest)
    const entry = util.asBuffer(r.entry)
    const entryHash = util.asBuffer(r.entry_hash)
    const computed = C.entryHash(r.seq, r.entry_view, prevHash, prevDigest, entry)
    if (!computed.equals(entryHash)) {
      throw new Err.ErrorWithCode(`DB1 scrub found bft_log hash mismatch at seq ${r.seq}`, Err.LOG_CORRUPT)
    }
    if (r.seq === 0n && !prevHash.equals(util.ZERO_HASH)) {
      throw new Err.ErrorWithCode('DB1 scrub found non-zero genesis prev_hash', Err.LOG_CORRUPT)
    }
    return { prevHash, entry, entryHash: computed }
  }

  _verifyUncommittedTail(commitSeq, anchorHash) {
    const above = this._stmts.rangeAbove.all(commitSeq)
    let expSeq = commitSeq + 1n
    let expPrev = anchorHash
    for (let i = 0; i < above.length; i++) {
      const r = above[i]
      const { prevHash, entryHash } = this._verifyRowHash(r)
      if (r.seq !== expSeq || !prevHash.equals(expPrev)) {
        throw new Err.ErrorWithCode(`DB1 scrub found broken uncommitted tail at seq ${r.seq}`, Err.LOG_CORRUPT)
      }
      expSeq = r.seq + 1n
      expPrev = entryHash
    }
  }

  step({ maxRows = 64, maxBytes = 4 * 1024 * 1024 } = {}) {
    this._open()
    // Evict clean SQLite PCache pages before opening a short read snapshot so reads check backing pages.
    this.db.exec('PRAGMA shrink_memory')
    this.db.exec('BEGIN')
    try {
      if (this.expectedGeneration !== null) {
        checkGeneration(this.db, 'bft_state', this.expectedGeneration)
      }
      if (this.cursorSeq === null) {
        const st = this._verifyStateRow(this._stmts.stateGet.get())
        const meta = readMeta(this.db)
        // F-05: Enforce cross-table invariants between monsterft_meta, bft_state, and bft_log!
        if (meta.applied_seq > st.commitSeq) {
          throw new Err.ErrorWithCode('DB1 scrub found applied_seq > commit_seq', Err.MONSTER_CORRUPT)
        }
        if (st.commitSeq < 0n) {
          this._verifyUncommittedTail(-1n, util.ZERO_HASH)
          this.completedCycles++
          return { done: true, checkedRows: 0, cycleComplete: true }
        }
        const beginRowAtStart = this._stmts.begin.get()
        const startBegin = beginRowAtStart ? beginRowAtStart.seq : -1n
        if (meta.applied_seq >= 0n && startBegin >= 0n && meta.applied_seq >= startBegin) {
          const appliedRow = this._stmts.rowGet.get(meta.applied_seq)
          if (!appliedRow) {
            throw new Err.ErrorWithCode('DB1 scrub missing bft_log row for applied_seq', Err.MONSTER_CORRUPT)
          }
          const verifiedApplied = this._verifyRowHash(appliedRow)
          if (!verifiedApplied.entryHash.equals(util.asBuffer(meta.applied_entry_hash))) {
            throw new Err.ErrorWithCode('DB1 scrub applied_entry_hash mismatch with bft_log', Err.MONSTER_CORRUPT)
          }
        }
        const anchorHash = Buffer.from(util.asBuffer(st.commitQc.entryHash))
        this._verifyUncommittedTail(st.commitSeq, anchorHash)
        this.cursorSeq = st.commitSeq
        this.expectedHash = anchorHash
        this.cycleCheckedRows = 0
      }

      const beginRow = this._stmts.begin.get()
      const logBegin = beginRow ? beginRow.seq : -1n
      if (logBegin < 0n) {
        throw new Err.ErrorWithCode('DB1 scrub found empty bft_log despite committed state', Err.LOG_CORRUPT)
      }
      if (this.cursorSeq < logBegin) {
        // Live prune() cleanly advanced log.begin past our backward cursor: cycle complete!
        this.cursorSeq = null
        this.expectedHash = null
        this.completedCycles++
        return { done: true, checkedRows: 0, cycleComplete: true }
      }

      const limit = Math.max(1, maxRows)
      const rows = this._stmts.rangeDesc.all(this.cursorSeq, limit)
      if (rows.length === 0) {
        throw new Err.ErrorWithCode(`DB1 scrub missing bft_log row at seq ${this.cursorSeq}`, Err.LOG_CORRUPT)
      }

      let checked = 0
      let bytes = 0
      let expSeq = this.cursorSeq
      let expHash = this.expectedHash
      for (let i = 0; i < rows.length; i++) {
        const r = rows[i]
        const { prevHash, entry, entryHash } = this._verifyRowHash(r)
        if (r.seq !== expSeq) {
          throw new Err.ErrorWithCode(`DB1 scrub found bft_log gap: expected seq ${expSeq}, got ${r.seq}`, Err.LOG_CORRUPT)
        }
        if (!entryHash.equals(expHash)) {
          throw new Err.ErrorWithCode(`DB1 scrub found broken bft_log hash chain at seq ${r.seq}`, Err.LOG_CORRUPT)
        }
        checked++
        this.cycleCheckedRows++
        expSeq = r.seq - 1n
        expHash = Buffer.from(prevHash)
        bytes += entry.length + 160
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
      try { if (this.db?.isTransaction) { this.db.exec('ROLLBACK') } } catch {}
    }
  }

  close() {
    this.closed = true
    this._stmts = null
    const db = this.db
    this.db = null
    if (db) {
      try { if (db.isOpen) { db.close() } } catch {}
    }
  }
}

export { Db1Scrubber }
