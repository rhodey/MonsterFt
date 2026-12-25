import { DatabaseSync } from 'node:sqlite'
import * as Err from './error.js'
import * as util from './util.js'
import * as wire from './wire.js'
import { entryHash } from './utilm.js'

const MAX_SEQ = 9_223_372_036_854_775_807n
// node:sqlite can bind zero-byte ArrayBuffer views as NULL instead of an empty BLOB.
const EMPTY_ENTRY = Buffer.alloc(0)
const ELECTION_DOMAIN = Buffer.from('monsterft:election:v1\0')

const asBuffer = (value) => Buffer.from(value.buffer, value.byteOffset, value.byteLength)

function computeElectionHash(row) {
  return util.hashParts(
    ELECTION_DOMAIN,
    wire.encodePayload([row.current_term, row.voted_for]),
  )
}

const defaults = {
  // fetch records in batches of N when iterating
  iterStepSize: 1024,
}

class SQLiteLog {
  constructor(databasePath, opts={}) {
    if (typeof databasePath !== 'string' || databasePath.length <= 0 ||
        databasePath === ':memory:') {
      throw new Err.ErrorWithCode(
        'SQLiteLog DB path must be a non-empty file path', Err.ARGUMENT_ILLEGAL)
    }

    const iterStepSize = opts?.iterStepSize === undefined ? defaults.iterStepSize : opts.iterStepSize
    if (!Number.isSafeInteger(iterStepSize) || iterStepSize <= 0) {
      throw new Err.ErrorWithCode(
        'iterStepSize must be int > 0', Err.ARGUMENT_ILLEGAL)
    }

    this.path = databasePath
    this.iterStepSize = iterStepSize
    this.db = null
    this._statements = null
    this.term = null
    this._prevTerm = null
    this.head = null
    this.headHash = util.ZERO_HASH
    this.seq = null
    this.begin = null
    this.elec = { term: null, votedFor: null }
    this.dirty = false
    this._open = false
  }

  get isOpen() {
    return this._open
  }

  _wrapError(err, operation) {
    return Err.wrapError(err, null, `(log ${operation}) `)
  }

  _assertOpen() {
    if (!this.isOpen) {
      throw new Err.ErrorWithCode('log not open', Err.LOG_NOT_OPEN)
    }
  }

  _validateSeq(seq, empty=false, code=Err.RAFT_ILLEGAL, name='seq') {
    const min = empty ? -1n : 0n
    if (typeof seq !== 'bigint') {
      throw new Err.ErrorWithCode(`${name} must be bigint`, code)
    }
    if (seq < min) {
      throw new Err.ErrorWithCode(`${name} must be >= ${min}`, code)
    }
    if (seq > MAX_SEQ) {
      throw new Err.ErrorWithCode(`${name} must be <= ${MAX_SEQ}`, code)
    }
  }

  _validateEntry(data, code=Err.RAFT_ILLEGAL) {
    if (data === null || typeof data !== 'object' || Array.isArray(data)) {
      throw new Err.ErrorWithCode('data must be object', code)
    }
    this._validateSeq(data.term, false, code, 'term')
    if (!Buffer.isBuffer(data.entry)) {
      throw new Err.ErrorWithCode('entry must be buffer', code)
    }
  }

  _validateElection(term, votedFor, code=Err.RAFT_ILLEGAL) {
    this._validateSeq(term, false, code, 'term')
    if (votedFor !== null &&
        (typeof votedFor !== 'string' || votedFor.length <= 0)) {
      throw new Err.ErrorWithCode(
        'votedFor must be null or a non-empty string', code)
    }
  }

  _entryFromRow(row, expected=undefined) {
    util.validate(util.logSchemas.row, row, 'stored log', Err.LOG_CORRUPT)
    if (expected !== undefined && row.seq !== expected) {
      throw new Err.ErrorWithCode(`seq ${row.seq} !== ${expected}`, Err.LOG_CORRUPT)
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
    return { seq: row.seq, term: row.term, prevHash, entry, entryHash: storedHash }
  }

  sizes(seq, limit) {
    try {
      this._assertOpen()
      this._validateSeq(seq)
      if (!Number.isSafeInteger(limit) || limit <= 0) {
        throw new Err.ErrorWithCode(
          'limit must be int > 0', Err.RAFT_ILLEGAL)
      }
      return this._statements.sizes.all(seq, this.seq, limit).map((row, idx) => {
        const expected = seq + BigInt(idx)
        if (row.seq !== expected) {
          throw new Err.ErrorWithCode(`seq ${row.seq} !== ${expected}`, Err.LOG_CORRUPT)
        }
        if (typeof row.bytes !== 'bigint' || row.bytes < 0n || row.bytes > BigInt(Number.MAX_SAFE_INTEGER)) {
          throw new Err.ErrorWithCode('stored log size is illegal', Err.LOG_CORRUPT)
        }
        return Number(row.bytes)
      })
    } catch (err) {
      throw this._wrapError(err, 'sizes')
    }
  }

  readHead() {
    const row = this._statements.head.get()
    let seq = -1n
    let term = -1n
    let head = null
    let headHash = util.ZERO_HASH

    if (row !== undefined) {
      const data = this._entryFromRow(row)
      seq = row.seq
      term = data.term
      head = data.entry
      headHash = data.entryHash
    }

    const election = this._statements.electionGet.get()
    if (election === undefined) {
      throw new Err.ErrorWithCode('election row is missing', Err.LOG_CORRUPT)
    }
    util.validate(util.logSchemas.electionRow, election, 'stored election', Err.LOG_CORRUPT)
    if (!computeElectionHash(election).equals(asBuffer(election.row_hash))) {
      throw new Err.ErrorWithCode('stored election row_hash mismatch', Err.LOG_CORRUPT)
    }

    const begin = this._statements.begin.get()
    let beginSeq = -1n
    if (begin !== undefined) {
      util.validate(util.schemas.nonnegativeSeq, begin.seq, 'stored log begin', Err.LOG_CORRUPT)
      beginSeq = begin.seq
    }

    this.seq = seq
    this.term = term
    this._prevTerm = -1n
    this.head = head
    this.headHash = headHash
    this.begin = beginSeq
    this.elec.term = election.current_term
    this.elec.votedFor = election.voted_for
  }

  get(seq) {
    try {
      this._assertOpen()
      if (typeof seq !== 'bigint') {
        throw new Err.ErrorWithCode('seq must be bigint', Err.RAFT_ILLEGAL)
      }
      if (seq < 0n || seq > this.seq || seq < this.begin) {
        return null
      }
      const row = this._statements.get.get(seq)
      if (row === undefined) {
        return null
      }
      return this._entryFromRow(row, seq)
    } catch (err) {
      throw this._wrapError(err, 'get')
    }
  }

  termAt(seq) {
    try {
      this._assertOpen()
      if (typeof seq !== 'bigint') {
        throw new Err.ErrorWithCode('seq must be bigint', Err.RAFT_ILLEGAL)
      }
      if (seq < 0n || seq > this.seq || seq < this.begin) {
        return null
      }
      if (seq === this.seq) {
        return this.term
      }
      if (this._prevTerm >= 0n && seq === this.seq - 1n) {
        return this._prevTerm
      }
      const row = this._statements.get.get(seq)
      if (row === undefined) {
        return null
      }
      return this._entryFromRow(row, seq).term
    } catch (err) {
      throw this._wrapError(err, 'termAt')
    }
  }

  iter(seq=0n, opts={}) {
    try {
      this._assertOpen()
      this._validateSeq(seq)

      const iterStepSize = opts.iterStepSize ?? this.iterStepSize
      if (!Number.isSafeInteger(iterStepSize) || iterStepSize <= 0) {
        throw new Err.ErrorWithCode(
          'iterStepSize must be int > 0', Err.RAFT_ILLEGAL)
      }

      const log = this
      const last = this.seq
      return (function*() {
        let next = seq
        try {
          while (next <= last) {
            log._assertOpen()
            const rows = log._statements.range.all(next, last, iterStepSize)
            if (rows.length <= 0) { return }

            for (const row of rows) {
              const entry = log._entryFromRow(row, next)
              next++
              yield entry
            }
          }
        } catch (err) {
          throw log._wrapError(err, 'iter')
        }
      })()
    } catch (err) {
      throw this._wrapError(err, 'iter')
    }
  }

  election(currentTerm, votedFor) {
    try {
      this._assertOpen()
      this._validateElection(currentTerm, votedFor)

      const rowHash = computeElectionHash({ current_term: currentTerm, voted_for: votedFor })
      this._statements.electionUpsert.run(currentTerm, votedFor, rowHash)
      this.elec.term = currentTerm
      this.elec.votedFor = votedFor
      this.dirty = true
      return [currentTerm, votedFor]
    } catch (err) {
      throw this._wrapError(err, 'election')
    }
  }

  trim(seq=-1n) {
    try {
      this._assertOpen()
      this._validateSeq(seq, true)
      if (this.seq <= seq) { return }

      this._statements.trim.run(seq)
      this.readHead()
      this.dirty = true
    } catch (err) {
      throw this._wrapError(err, 'trim')
    }
  }

  pruneBefore(minSeq) {
    try {
      this._assertOpen()
      this._validateSeq(minSeq)
      if (this.begin < 0n || this.begin >= minSeq) { return }
      this._statements.pruneBefore.run(minSeq)
      this.readHead()
      this.dirty = true
    } catch (err) {
      throw this._wrapError(err, 'pruneBefore')
    }
  }

  append(data, seq=null) {
    try {
      this._assertOpen()
      const next = this.seq + 1n
      seq = seq !== null ? seq : next
      this._validateSeq(seq)
      this._validateEntry(data)
      if (next !== seq) {
        throw new Err.ErrorWithCode(
          `next ${next} !== ${seq}`, Err.RAFT_ILLEGAL)
      }

      const { term, entry: head } = data
      const prevHash = this.seq < 0n ? util.ZERO_HASH : this.headHash
      const entryBuf = head.length ? head : EMPTY_ENTRY
      const hash = entryHash(seq, term, prevHash, entryBuf)
      this._statements.insert.run(seq, term, prevHash, entryBuf, hash)
      this._prevTerm = this.seq >= 0n ? this.term : -1n
      this.term = term
      this.head = head
      this.headHash = hash
      this.seq = seq
      if (this.begin < 0n) { this.begin = seq }
      this.dirty = true
      return seq
    } catch (err) {
      throw this._wrapError(err, 'append')
    }
  }

  appendBatch(data, seq=null) {
    try {
      this._assertOpen()
      if (!Array.isArray(data)) {
        throw new Err.ErrorWithCode('data must be array', Err.RAFT_ILLEGAL)
      }
      if (data.length <= 0) {
        throw new Err.ErrorWithCode(
          'data must be array with length > 0', Err.RAFT_ILLEGAL)
      }
      data.forEach((entry) => this._validateEntry(entry))

      const next = this.seq + 1n
      seq = seq !== null ? seq : next
      this._validateSeq(seq)
      if (next !== seq) {
        throw new Err.ErrorWithCode(
          `next ${next} !== ${seq}`, Err.RAFT_ILLEGAL)
      }

      const end = seq + BigInt(data.length - 1)
      this._validateSeq(end)
      const last = data[data.length - 1]
      const { term, entry: head } = last

      if (!this.db.isTransaction) {
        throw new Err.ErrorWithCode('appendBatch requires a transaction', Err.RAFT_ILLEGAL)
      }
      let prevHash = this.seq < 0n ? util.ZERO_HASH : this.headHash
      data.forEach(({ term, entry }, idx) => {
        const entrySeq = seq + BigInt(idx)
        const entryBuf = entry.length ? entry : EMPTY_ENTRY
        const hash = entryHash(entrySeq, term, prevHash, entryBuf)
        this._statements.insert.run(entrySeq, term, prevHash, entryBuf, hash)
        prevHash = hash
      })

      this._prevTerm = data.length >= 2
        ? data[data.length - 2].term
        : (this.seq >= 0n ? this.term : -1n)
      this.term = term
      this.head = head
      this.headHash = prevHash
      this.seq = end
      if (this.begin < 0n) { this.begin = seq }
      this.dirty = true
      return seq
    } catch (err) {
      throw this._wrapError(err, 'appendBatch')
    }
  }

  close() {
    if (!this._open) { return }

    try {
      this.db.close()
    } catch (err) {
      throw this._wrapError(err, 'close')
    }

    this.db = null
    this._statements = null
    this.term = null
    this._prevTerm = null
    this.head = null
    this.headHash = util.ZERO_HASH
    this.seq = null
    this.begin = null
    this.elec.term = null
    this.elec.votedFor = null
    this.dirty = false
    this._open = false
  }

  del() {
    try {
      if (this._open) {
        throw new Err.ErrorWithCode('log is open', Err.LOG_OPEN)
      }
      util.deleteSQLiteFiles(this.path)
    } catch (err) {
      throw this._wrapError(err, 'del')
    }
  }

  open({ initialize=null }={}) {
    if (this._open) { return }
    const { path: databasePath } = this
    let db = null
    try {
      util.createSQLiteDirectory(databasePath)
      db = new DatabaseSync(databasePath, { readBigInts: true })

      db.exec('PRAGMA journal_mode = WAL')
      db.exec('PRAGMA synchronous = FULL')

      const schema = db.prepare('SELECT name, type FROM sqlite_schema').all()
      if (schema.length === 0) {
        const initElectionHash = computeElectionHash({ current_term: 0n, voted_for: null })
        db.exec(`
          BEGIN IMMEDIATE;
          CREATE TABLE raft_log (
            seq INTEGER PRIMARY KEY,
            term INTEGER NOT NULL,
            prev_hash BLOB NOT NULL CHECK (length(prev_hash) = ${util.HASH_BYTES}),
            entry BLOB NOT NULL,
            entry_hash BLOB NOT NULL CHECK (length(entry_hash) = ${util.HASH_BYTES})
          ) STRICT;

          CREATE TABLE raft_election (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            current_term INTEGER NOT NULL,
            voted_for TEXT CHECK (voted_for IS NULL OR voted_for <> ''),
            row_hash BLOB NOT NULL CHECK (length(row_hash) = ${util.HASH_BYTES})
          ) STRICT;
        `)
        db.prepare(`
          INSERT INTO raft_election (id, current_term, voted_for, row_hash)
          VALUES (1, 0, NULL, ?)
        `).run(initElectionHash)
        if (initialize !== null) { initialize(db) }
        db.exec('COMMIT')
      } else {
        for (const name of ['raft_log', 'raft_election']) {
          if (!schema.some((row) => row.type === 'table' && row.name === name)) {
            throw new Err.ErrorWithCode(`${name} table is missing`, Err.LOG_CORRUPT)
          }
        }
      }

      this.db = db
      this._statements = {
        insert: db.prepare('INSERT INTO raft_log (seq, term, prev_hash, entry, entry_hash) VALUES (?, ?, ?, ?, ?)'),
        head: db.prepare('SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log ORDER BY seq DESC LIMIT 1'),
        begin: db.prepare('SELECT seq FROM raft_log ORDER BY seq LIMIT 1'),
        get: db.prepare('SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq = ?'),
        range: db.prepare(`
          SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log
          WHERE seq >= ? AND seq <= ?
          ORDER BY seq
          LIMIT ?
        `),
        sizes: db.prepare(`
          SELECT seq, length(entry) AS bytes FROM raft_log
          WHERE seq >= ? AND seq <= ?
          ORDER BY seq
          LIMIT ?
        `),
        trim: db.prepare('DELETE FROM raft_log WHERE seq > ?'),
        pruneBefore: db.prepare('DELETE FROM raft_log WHERE seq < ?'),
        electionGet: db.prepare(`
          SELECT current_term, voted_for, row_hash
          FROM raft_election WHERE id = 1
        `),
        electionUpsert: db.prepare(`
          INSERT INTO raft_election (id, current_term, voted_for, row_hash) VALUES (1, ?, ?, ?)
          ON CONFLICT (id) DO UPDATE SET
            current_term = excluded.current_term,
            voted_for = excluded.voted_for,
            row_hash = excluded.row_hash
        `),
      }
      this.readHead()
      this._open = true
    } catch (err) {
      this.db = null
      this._statements = null
      this.term = null
      this._prevTerm = null
      this.head = null
      this.headHash = util.ZERO_HASH
      this.seq = null
      this.begin = null
      this.elec.term = null
      this.elec.votedFor = null
      this.dirty = false
      this._open = false
      if (db) {
        try { db.close() } catch (_) {}
      }
      throw this._wrapError(err, 'open')
    }
  }
}

export { SQLiteLog, computeElectionHash }
