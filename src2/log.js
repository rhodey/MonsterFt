import crypto from 'node:crypto'
import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import * as Err from './error.js'
import * as wire from './wire.js'
import * as util from './util.js'
import { entryHash } from './crypto.js'

const EMPTY_ENTRY = Buffer.alloc(0)
const BFT_STATE_DOMAIN = Buffer.from('monsterft:bft_state:v1\0')

function computeBftStateHash(row) {
  return util.hashParts(
    BFT_STATE_DOMAIN,
    wire.encodePayload([
      util.asBuffer(row.generation),
      row.current_view,
      row.voted_view,
      row.voted_seq,
      row.voted_hash === null || row.voted_hash === undefined ? null : util.asBuffer(row.voted_hash),
      row.timeout_view,
      row.locked_qc === null || row.locked_qc === undefined ? null : util.asBuffer(row.locked_qc),
      row.commit_seq,
      row.commit_view,
      row.commit_qc === null || row.commit_qc === undefined ? null : util.asBuffer(row.commit_qc),
      row.last_timeout_qc === null || row.last_timeout_qc === undefined ? null : util.asBuffer(row.last_timeout_qc),
      row.last_high_entry === null || row.last_high_entry === undefined ? null : util.asBuffer(row.last_high_entry),
      row.highest_commit_qc === null || row.highest_commit_qc === undefined ? null : util.asBuffer(row.highest_commit_qc),
      row.timeout_vote === null || row.timeout_vote === undefined ? null : util.asBuffer(row.timeout_vote),
    ]),
  )
}

// Single-owner hash-chained BFT log (DB1).
// `bft_log` stores ZERO per-row SyncQCs so canonical DB1 pages stay 100%
// identical across all honest replicas even after view changes.
class BftLog {
  constructor(databasePath) {
    if (typeof databasePath !== 'string' || databasePath.length === 0 || databasePath === ':memory:') {
      throw new Err.ErrorWithCode('BftLog requires a non-empty file path', Err.ARGUMENT_ILLEGAL)
    }
    this.path = databasePath
    this.db = null
    this._stmts = null
    this._open = false
    this.seq = -1n
    this.begin = -1n
    this.headHash = util.ZERO_HASH
    this.headView = -1n
    this.state = null
  }

  get isOpen() { return this._open }

  _assertOpen() {
    if (!this._open) { throw new Err.ErrorWithCode('log not open', Err.LOG_NOT_OPEN) }
  }

  _decodeRow(row) {
    if (!row) { return null }
    const prevHash = util.asBuffer(row.prev_hash)
    const prevDigest = util.asBuffer(row.prev_digest)
    const entry = util.asBuffer(row.entry)
    const hashBuf = util.asBuffer(row.entry_hash)
    if (!util.isNonNegSeq(row.seq) || !util.isView(row.entry_view) ||
        !util.isHash(prevHash) || !util.isHash(prevDigest) || !util.isHash(hashBuf)) {
      throw new Err.ErrorWithCode('stored bft_log row is corrupt', Err.LOG_CORRUPT)
    }
    const expected = entryHash(row.seq, row.entry_view, prevHash, prevDigest, entry)
    if (!expected.equals(hashBuf)) {
      throw new Err.ErrorWithCode(`stored bft_log hash mismatch at seq ${row.seq}`, Err.LOG_CORRUPT)
    }
    return {
      seq: row.seq,
      entryView: row.entry_view,
      prevHash: Buffer.from(prevHash),
      prevDigest: Buffer.from(prevDigest),
      entry: Buffer.from(entry),
      entryHash: Buffer.from(hashBuf),
    }
  }

  _decodeState(row) {
    if (!row || row.id !== 1n) {
      throw new Err.ErrorWithCode('bft_state row is missing', Err.LOG_CORRUPT)
    }
    const gen = util.asBuffer(row.generation)
    const rowHash = row.row_hash === null || row.row_hash === undefined ? null : util.asBuffer(row.row_hash)
    if (!util.isHash(gen) || !util.isHash(rowHash) ||
        !util.isView(row.current_view) ||
        !util.isSeq(row.voted_view) || !util.isSeq(row.voted_seq) ||
        !util.isSeq(row.timeout_view) || !util.isSeq(row.commit_seq) || !util.isSeq(row.commit_view)) {
      throw new Err.ErrorWithCode('bft_state row is corrupt', Err.LOG_CORRUPT)
    }
    // F-05: Verify XXH3-128 row checksum over all bft_state columns (catches silent scalar flips!).
    if (!computeBftStateHash(row).equals(rowHash)) {
      throw new Err.ErrorWithCode('bft_state row_hash mismatch', Err.LOG_CORRUPT)
    }
    const votedHash = row.voted_hash === null ? null : Buffer.from(util.asBuffer(row.voted_hash))
    let lockedQc = null
    let commitQc = null
    let lastTimeoutQc = null
    let lastHighEntry = null
    let highestCommitQc = null
    let timeoutVote = null
    try {
      if (row.locked_qc !== null) {
        lockedQc = wire.decodePayload(Buffer.from(util.asBuffer(row.locked_qc)))
      }
      if (row.commit_qc !== null) {
        commitQc = wire.decodePayload(Buffer.from(util.asBuffer(row.commit_qc)))
      }
      if (row.last_timeout_qc !== null && row.last_timeout_qc !== undefined) {
        lastTimeoutQc = wire.decodePayload(Buffer.from(util.asBuffer(row.last_timeout_qc)))
      }
      if (row.last_high_entry !== null && row.last_high_entry !== undefined) {
        lastHighEntry = wire.decodePayload(Buffer.from(util.asBuffer(row.last_high_entry)))
      }
      if (row.highest_commit_qc !== null && row.highest_commit_qc !== undefined) {
        highestCommitQc = wire.decodePayload(Buffer.from(util.asBuffer(row.highest_commit_qc)))
      }
      if (row.timeout_vote !== null && row.timeout_vote !== undefined) {
        timeoutVote = wire.decodePayload(Buffer.from(util.asBuffer(row.timeout_vote)))
      }
    } catch (err) {
      throw Err.wrapError(err, Err.LOG_CORRUPT, 'bft_state qc decode ')
    }
    if (timeoutVote !== null && (typeof timeoutVote !== 'object' ||
        !util.isView(timeoutVote.view) || !(timeoutVote.sig instanceof Uint8Array))) {
      throw new Err.ErrorWithCode('bft_state timeout_vote is corrupt', Err.LOG_CORRUPT)
    }
    // F-05: Enforce cross-field safety invariants across bft_state scalars and QCs.
    if (row.voted_view > row.current_view || row.timeout_view > row.current_view ||
        row.commit_view > row.current_view) {
      throw new Err.ErrorWithCode('bft_state view invariants violated', Err.LOG_CORRUPT)
    }
    if (lockedQc !== null && (!util.isView(lockedQc.view) || lockedQc.view > row.current_view)) {
      throw new Err.ErrorWithCode('bft_state locked_qc view exceeds current_view', Err.LOG_CORRUPT)
    }
    if (row.voted_view >= 0n) {
      if (!util.isNonNegSeq(row.voted_seq) || !util.isHash(votedHash)) {
        throw new Err.ErrorWithCode('bft_state voted fields are inconsistent', Err.LOG_CORRUPT)
      }
    } else if (row.voted_seq !== -1n || votedHash !== null) {
      throw new Err.ErrorWithCode('bft_state voted fields present with voted_view -1', Err.LOG_CORRUPT)
    }
    if (row.commit_seq >= 0n && (!util.isView(row.commit_view) || commitQc === null)) {
      throw new Err.ErrorWithCode('bft_state commit fields are inconsistent', Err.LOG_CORRUPT)
    }
    return {
      generation: Buffer.from(gen),
      currentView: row.current_view,
      votedView: row.voted_view,
      votedSeq: row.voted_seq,
      votedHash,
      timeoutView: row.timeout_view,
      lockedQc,
      commitSeq: row.commit_seq,
      commitView: row.commit_view,
      commitQc,
      lastTimeoutQc,
      lastHighEntry,
      highestCommitQc,
      timeoutVote,
    }
  }

  open(initTables = null, { requireExisting = false } = {}) {
    if (this._open) { throw new Err.ErrorWithCode('log already open', Err.LOG_OPEN) }
    if (requireExisting) {
      let size = 0
      try { size = fs.statSync(this.path).size } catch {}
      if (size === 0) {
        throw new Err.ErrorWithCode('DB1 file is missing or empty', Err.REPAIR_CORRUPT)
      }
    }
    util.createSQLiteDirectory(this.path)
    const db = new DatabaseSync(this.path, { readBigInts: true })
    try {
      db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 0;')
      db.exec('BEGIN IMMEDIATE')
      if (requireExisting) {
        const tbl = db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'bft_state'").get()
        if (!tbl) {
          throw new Err.ErrorWithCode('DB1 missing bft_state table', Err.REPAIR_CORRUPT)
        }
        const existing = db.prepare('SELECT id FROM bft_state WHERE id = 1').get()
        if (!existing) {
          throw new Err.ErrorWithCode('DB1 missing bft_state row', Err.REPAIR_CORRUPT)
        }
        db.exec(`
          CREATE TABLE IF NOT EXISTS bft_catchup_stage (
            seq INTEGER PRIMARY KEY,
            entry_view INTEGER NOT NULL,
            prev_hash BLOB NOT NULL,
            prev_digest BLOB NOT NULL,
            entry BLOB NOT NULL,
            entry_hash BLOB NOT NULL
          ) STRICT;
        `)
        db.exec('DELETE FROM bft_catchup_stage')
      } else {
        db.exec(`
          CREATE TABLE IF NOT EXISTS bft_log (
            seq INTEGER PRIMARY KEY,
            entry_view INTEGER NOT NULL,
            prev_hash BLOB NOT NULL,
            prev_digest BLOB NOT NULL,
            entry BLOB NOT NULL,
            entry_hash BLOB NOT NULL
          ) STRICT;
          CREATE TABLE IF NOT EXISTS bft_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            generation BLOB NOT NULL,
            current_view INTEGER NOT NULL,
            voted_view INTEGER NOT NULL,
            voted_seq INTEGER NOT NULL,
            voted_hash BLOB,
            timeout_view INTEGER NOT NULL,
            locked_qc BLOB,
            commit_seq INTEGER NOT NULL,
            commit_view INTEGER NOT NULL,
            commit_qc BLOB,
            last_timeout_qc BLOB,
            last_high_entry BLOB,
            highest_commit_qc BLOB,
            timeout_vote BLOB,
            row_hash BLOB NOT NULL
          ) STRICT;
          CREATE TABLE IF NOT EXISTS bft_catchup_stage (
            seq INTEGER PRIMARY KEY,
            entry_view INTEGER NOT NULL,
            prev_hash BLOB NOT NULL,
            prev_digest BLOB NOT NULL,
            entry BLOB NOT NULL,
            entry_hash BLOB NOT NULL
          ) STRICT;
        `)
        db.exec('DELETE FROM bft_catchup_stage')
        const existing = db.prepare('SELECT id FROM bft_state WHERE id = 1').get()
        if (!existing) {
          const gen = crypto.randomBytes(16)
          if (!gen.some((b) => b !== 0)) { gen[0] = 1 }
          const initRow = {
            generation: gen,
            current_view: 0n,
            voted_view: -1n,
            voted_seq: -1n,
            voted_hash: null,
            timeout_view: -1n,
            locked_qc: null,
            commit_seq: -1n,
            commit_view: -1n,
            commit_qc: null,
            last_timeout_qc: null,
            last_high_entry: null,
            highest_commit_qc: null,
            timeout_vote: null,
          }
          db.prepare(`
            INSERT INTO bft_state (
              id, generation, current_view, voted_view, voted_seq, voted_hash,
              timeout_view, locked_qc, commit_seq, commit_view, commit_qc,
              last_timeout_qc, last_high_entry, highest_commit_qc, timeout_vote, row_hash
            ) VALUES (1, ?, 0, -1, -1, NULL, -1, NULL, -1, -1, NULL, NULL, NULL, NULL, NULL, ?)
          `).run(gen, computeBftStateHash(initRow))
        }
      }
      if (initTables) { initTables(db) }
      db.exec('COMMIT')
    } catch (err) {
      try { if (db.isTransaction) { db.exec('ROLLBACK') } } catch {}
      try { db.close() } catch {}
      throw Err.wrapError(err, null, '(bft_log open) ')
    }

    try {
      this.db = db
      this._stmts = {
        head: db.prepare('SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log ORDER BY seq DESC LIMIT 1'),
        begin: db.prepare('SELECT seq FROM bft_log ORDER BY seq ASC LIMIT 1'),
        get: db.prepare('SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log WHERE seq = ?'),
        rangeAsc: db.prepare('SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log WHERE seq >= ? AND seq <= ? ORDER BY seq ASC LIMIT ?'),
        rangeDesc: db.prepare('SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?'),
        insert: db.prepare('INSERT OR REPLACE INTO bft_log (seq, entry_view, prev_hash, prev_digest, entry, entry_hash) VALUES (?, ?, ?, ?, ?, ?)'),
        trimAfter: db.prepare('DELETE FROM bft_log WHERE seq > ?'),
        pruneBefore: db.prepare('DELETE FROM bft_log WHERE seq < ?'),
        stageClear: db.prepare('DELETE FROM bft_catchup_stage'),
        stageInsert: db.prepare('INSERT OR REPLACE INTO bft_catchup_stage (seq, entry_view, prev_hash, prev_digest, entry, entry_hash) VALUES (?, ?, ?, ?, ?, ?)'),
        stagePromote: db.prepare('INSERT INTO bft_log (seq, entry_view, prev_hash, prev_digest, entry, entry_hash) SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_catchup_stage ORDER BY seq ASC'),
        stateGet: db.prepare('SELECT * FROM bft_state WHERE id = 1'),
        statePut: db.prepare(`
          UPDATE bft_state SET
            current_view = ?, voted_view = ?, voted_seq = ?, voted_hash = ?,
            timeout_view = ?, locked_qc = ?, commit_seq = ?, commit_view = ?, commit_qc = ?,
            last_timeout_qc = ?, last_high_entry = ?, highest_commit_qc = ?, timeout_vote = ?,
            row_hash = ?
          WHERE id = 1
        `),
      }
      this._open = true
      this.readHead()
    } catch (err) {
      this._open = false
      this._stmts = null
      this.db = null
      try { db.close() } catch {}
      throw err
    }
  }

  readHead() {
    this._assertOpen()
    const head = this._decodeRow(this._stmts.head.get())
    const begin = this._stmts.begin.get()
    this.state = this._decodeState(this._stmts.stateGet.get())
    if (head) {
      this.seq = head.seq
      this.headView = head.entryView
      this.headHash = head.entryHash
      this.begin = begin ? begin.seq : head.seq
    } else {
      this.seq = -1n
      this.headView = -1n
      this.headHash = util.ZERO_HASH
      this.begin = -1n
    }
  }

  get(seq) {
    this._assertOpen()
    if (!util.isNonNegSeq(seq)) { return null }
    return this._decodeRow(this._stmts.get.get(seq))
  }

  rangeAsc(fromSeq, toSeq, limit) {
    this._assertOpen()
    return this._stmts.rangeAsc.all(fromSeq, toSeq, limit).map((r) => this._decodeRow(r))
  }

  // Backward hash-chain catch-up page query: returns rows in descending seq order
  // starting at `toSeq`, capped by both `maxEntries` and `maxBytes` (at least 1 row).
  rangeReverse(toSeq, maxEntries, maxBytes) {
    this._assertOpen()
    if (!util.isNonNegSeq(toSeq) || !Number.isSafeInteger(maxEntries) || maxEntries < 1) {
      return []
    }
    const raw = this._stmts.rangeDesc.all(toSeq, maxEntries)
    const inRetainedRange = this.begin >= 0n && toSeq >= this.begin && toSeq <= this.seq
    if (raw.length === 0) {
      if (inRetainedRange) {
        throw new Err.ErrorWithCode(`stored bft_log missing retained row at seq ${toSeq}`, Err.LOG_CORRUPT)
      }
      return []
    }
    const rows = []
    let bytes = 0
    for (let i = 0; i < raw.length; i++) {
      const row = this._decodeRow(raw[i])
      const expectedSeq = toSeq - BigInt(i)
      if (row.seq !== expectedSeq) {
        if (inRetainedRange && expectedSeq >= this.begin) {
          throw new Err.ErrorWithCode(`stored bft_log interior gap at seq ${expectedSeq}`, Err.LOG_CORRUPT)
        }
        if (i === 0) { return [] }
        break
      }
      const size = row.entry.length + 160
      if (rows.length > 0 && bytes + size > maxBytes) { break }
      bytes += size
      rows.push(row)
    }
    return rows
  }

  putEntry(record) {
    this._assertOpen()
    const entryBuf = record.entry.length === 0 ? EMPTY_ENTRY : util.asBuffer(record.entry)
    const computed = entryHash(
      record.seq, record.entryView, record.prevHash, record.prevDigest, entryBuf,
    )
    if (record.entryHash && !computed.equals(util.asBuffer(record.entryHash))) {
      throw new Err.ErrorWithCode('entryHash does not match record contents', Err.BFT_ILLEGAL)
    }
    const prevHashBuf = util.asBuffer(record.prevHash)
    if (record.seq === 0n && !prevHashBuf.equals(util.ZERO_HASH)) {
      throw new Err.ErrorWithCode('genesis prevHash must be ZERO_HASH', Err.BFT_ILLEGAL)
    }
    if (record.seq === this.seq + 1n) {
      if (this.seq >= 0n && !prevHashBuf.equals(this.headHash)) {
        throw new Err.ErrorWithCode('prevHash breaks hash chain', Err.BFT_ILLEGAL)
      }
    } else if (record.seq <= this.seq) {
      if (record.seq <= this.state.commitSeq) {
        const existing = this.get(record.seq)
        if (existing && existing.entryHash.equals(computed)) { return existing }
        throw new Err.ErrorWithCode('cannot overwrite committed log slot', Err.BFT_ILLEGAL)
      }
      if (record.seq > 0n) {
        const pred = this.get(record.seq - 1n)
        if (!pred || !prevHashBuf.equals(pred.entryHash)) {
          throw new Err.ErrorWithCode('prevHash breaks hash chain on overwrite', Err.BFT_ILLEGAL)
        }
      }
      this._stmts.trimAfter.run(record.seq - 1n)
    } else {
      throw new Err.ErrorWithCode(`gap in log append: seq ${record.seq} > head ${this.seq} + 1`, Err.BFT_ILLEGAL)
    }
    this._stmts.insert.run(
      record.seq, record.entryView, util.asBuffer(record.prevHash),
      util.asBuffer(record.prevDigest), entryBuf, computed,
    )
    this.seq = record.seq
    this.headView = record.entryView
    this.headHash = computed
    if (this.begin < 0n) { this.begin = record.seq }
    return {
      seq: record.seq,
      entryView: record.entryView,
      prevHash: Buffer.from(util.asBuffer(record.prevHash)),
      prevDigest: Buffer.from(util.asBuffer(record.prevDigest)),
      entry: Buffer.from(entryBuf),
      entryHash: computed,
    }
  }

  clearCatchupStage() {
    this._assertOpen()
    this._stmts.stageClear.run()
  }

  stageCatchupRows(rows) {
    this._assertOpen()
    for (const r of rows) {
      const entryBuf = r.entry.length === 0 ? EMPTY_ENTRY : util.asBuffer(r.entry)
      this._stmts.stageInsert.run(
        r.seq,
        r.entryView,
        util.asBuffer(r.prevHash),
        util.asBuffer(r.prevDigest),
        entryBuf,
        util.asBuffer(r.entryHash),
      )
    }
  }

  promoteCatchupStage(commitSeq) {
    this._assertOpen()
    // Atomically trim any stale uncommitted tail > commitSeq and promote all
    // hash-chain-verified staged rows inside SQLite without loading them into JS RAM.
    this._stmts.trimAfter.run(commitSeq)
    this._stmts.stagePromote.run()
    this._stmts.stageClear.run()
    this.readHead()
  }

  // Atomically trims any uncommitted entries above `fromSeq - 1` and installs a
  // contiguous ascending array of already-verified entries.
  installVerifiedSlice(entries) {
    this._assertOpen()
    if (entries.length === 0) { return }
    const firstSeq = entries[0].seq
    if (firstSeq <= this.state.commitSeq) {
      throw new Err.ErrorWithCode('cannot replace committed prefix', Err.BFT_ILLEGAL)
    }
    if (this.seq >= firstSeq) {
      this._stmts.trimAfter.run(firstSeq - 1n)
    }
    for (const row of entries) {
      const entryBuf = row.entry.length === 0 ? EMPTY_ENTRY : util.asBuffer(row.entry)
      this._stmts.insert.run(
        row.seq, row.entryView, util.asBuffer(row.prevHash),
        util.asBuffer(row.prevDigest), entryBuf, util.asBuffer(row.entryHash),
      )
    }
    this.readHead()
  }

  pruneBefore(minSeq) {
    this._assertOpen()
    if (!util.isNonNegSeq(minSeq)) { return }
    this._stmts.pruneBefore.run(minSeq)
    const begin = this._stmts.begin.get()
    this.begin = begin ? begin.seq : -1n
  }

  saveState(patch) {
    this._assertOpen()
    const next = { ...this.state, ...patch }
    if (next.currentView < this.state.currentView) {
      throw new Err.ErrorWithCode('currentView cannot regress', Err.BFT_ILLEGAL)
    }
    if (next.timeoutView < this.state.timeoutView) {
      throw new Err.ErrorWithCode('timeoutView cannot regress', Err.BFT_ILLEGAL)
    }
    if (next.commitSeq < this.state.commitSeq) {
      throw new Err.ErrorWithCode('commitSeq cannot regress', Err.BFT_ILLEGAL)
    }
    const votedHash = next.votedHash === null ? null : util.asBuffer(next.votedHash)
    const lockedQcBytes = next.lockedQc === null ? null : wire.encodePayload(next.lockedQc)
    const commitQcBytes = next.commitQc === null ? null : wire.encodePayload(next.commitQc)
    const lastTimeoutQcBytes = next.lastTimeoutQc === null || next.lastTimeoutQc === undefined ? null : wire.encodePayload(next.lastTimeoutQc)
    const lastHighEntryBytes = next.lastHighEntry === null || next.lastHighEntry === undefined ? null : wire.encodePayload(next.lastHighEntry)
    const highestCommitQcBytes = next.highestCommitQc === null || next.highestCommitQc === undefined ? null : wire.encodePayload(next.highestCommitQc)
    const timeoutVoteBytes = next.timeoutVote === null || next.timeoutVote === undefined ? null : wire.encodePayload(next.timeoutVote)
    const rowHash = computeBftStateHash({
      generation: next.generation,
      current_view: next.currentView,
      voted_view: next.votedView,
      voted_seq: next.votedSeq,
      voted_hash: votedHash,
      timeout_view: next.timeoutView,
      locked_qc: lockedQcBytes,
      commit_seq: next.commitSeq,
      commit_view: next.commitView,
      commit_qc: commitQcBytes,
      last_timeout_qc: lastTimeoutQcBytes,
      last_high_entry: lastHighEntryBytes,
      highest_commit_qc: highestCommitQcBytes,
      timeout_vote: timeoutVoteBytes,
    })
    this._stmts.statePut.run(
      next.currentView,
      next.votedView,
      next.votedSeq,
      votedHash,
      next.timeoutView,
      lockedQcBytes,
      next.commitSeq,
      next.commitView,
      commitQcBytes,
      lastTimeoutQcBytes,
      lastHighEntryBytes,
      highestCommitQcBytes,
      timeoutVoteBytes,
      rowHash,
    )
    this.state = next
  }

  close() {
    if (!this._open) { return }
    this._open = false
    this._stmts = null
    try { this.db.close() } finally { this.db = null }
  }
}

export { BftLog, computeBftStateHash }
