import { DatabaseSync } from 'node:sqlite'
import * as Err from '../error.js'
import * as util from '../util.js'
import { checkGeneration } from '../utils.js'
import { entryHash } from '../utilm.js'
import * as utilr from './utilr.js'

const asBuffer = (value) => Buffer.from(value.buffer, value.byteOffset, value.byteLength)

// Pinned read-only logical snapshot of DB1's hash-chained raft_log at repair_begin.
// Live DB1 pruning continues normally; this snapshot serves verified descending
// raft_log slices backwards from boundary.seq until repair_release / timeout.
class RepairDb1 {
  constructor(proc) {
    this.proc = proc
    this.active = null
    this.retired = new Set()
  }

  pin(session) {
    const key = utilr.attemptKey(session)
    if (this.retired.has(key)) { return null }
    this.close()
    const db = new DatabaseSync(this.proc.store.paths[this.proc.role], {
      readOnly: true, readBigInts: true,
    })
    try {
      db.exec('BEGIN')
      checkGeneration(db, 'monsterft_meta', this.proc.store._generation)
      const head = db.prepare('SELECT seq, entry_hash FROM raft_log WHERE seq = ?').get(session.seq)
      if (!head || !asBuffer(head.entry_hash).equals(asBuffer(session.hash))) {
        throw new Err.ErrorWithCode('DB1 snapshot missing repair boundary row', Err.LOG_CORRUPT)
      }
      const beginRow = db.prepare('SELECT seq FROM raft_log ORDER BY seq ASC LIMIT 1').get()
      const begin = beginRow ? beginRow.seq : -1n
      const rangeDesc = db.prepare(
        'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?',
      )
      const state = { key, session, db, begin, rangeDesc }
      this.active = state
      return state
    } catch (err) {
      try { db.close() } catch { }
      throw err
    }
  }

  readLog(session, toSeq, maxEntries, maxBytes) {
    const state = this.active
    if (!state || !utilr.sameSession(state.session, session)) {
      throw new Err.ErrorWithCode('DB1 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    if (!util.isSeq(toSeq) || toSeq < 0n || toSeq > session.seq ||
        !Number.isSafeInteger(maxEntries) || maxEntries < 1 ||
        !Number.isSafeInteger(maxBytes) || maxBytes < 1) {
      throw new Err.ErrorWithCode('DB1 logical read range is illegal', Err.RPC_ILLEGAL)
    }
    if (state.begin < 0n || toSeq < state.begin) {
      return { entries: [], done: true }
    }
    const rawRows = state.rangeDesc.all(toSeq, maxEntries)
    if (rawRows.length === 0) {
      throw new Err.ErrorWithCode(`DB1 donor snapshot missing retained row at seq ${toSeq}`, Err.LOG_CORRUPT)
    }
    const entries = []
    let bytes = 0
    for (let i = 0; i < rawRows.length; i++) {
      const r = rawRows[i]
      const expectedSeq = toSeq - BigInt(i)
      util.validate(util.logSchemas.row, r, 'DB1 donor snapshot row', Err.LOG_CORRUPT)
      if (r.seq !== expectedSeq) {
        throw new Err.ErrorWithCode(`DB1 donor snapshot gap at seq ${expectedSeq}`, Err.LOG_CORRUPT)
      }
      const prevHash = Buffer.from(asBuffer(r.prev_hash))
      const entry = Buffer.from(asBuffer(r.entry))
      const storedHash = Buffer.from(asBuffer(r.entry_hash))
      if (r.seq === 0n && !prevHash.equals(util.ZERO_HASH)) {
        throw new Err.ErrorWithCode('DB1 donor snapshot genesis prev_hash must be zero', Err.LOG_CORRUPT)
      }
      if (!entryHash(r.seq, r.term, prevHash, entry).equals(storedHash)) {
        throw new Err.ErrorWithCode(`DB1 donor snapshot hash mismatch at seq ${r.seq}`, Err.LOG_CORRUPT)
      }
      const rowBytes = entry.length + 128
      if (entries.length > 0 && bytes + rowBytes > maxBytes) { break }
      entries.push({
        seq: r.seq,
        term: r.term,
        prevHash,
        entry,
        entryHash: storedHash,
      })
      bytes += rowBytes
    }
    const lastSeq = entries.length > 0 ? entries[entries.length - 1].seq : -1n
    const done = entries.length === 0 || lastSeq <= state.begin
    return { entries, done }
  }

  release(session) {
    const key = utilr.attemptKey(session)
    this.retired.add(key)
    if (this.active?.key === key) { this.close() }
  }

  close() {
    const state = this.active
    this.active = null
    if (state) {
      try { if (state.db.isOpen) { state.db.close() } } catch { }
    }
  }
}

export { RepairDb1 }
