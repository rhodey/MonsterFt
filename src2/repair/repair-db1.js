import { DatabaseSync } from 'node:sqlite'
import * as Err from '../error.js'
import * as util from '../util.js'
import * as C from '../crypto.js'
import * as utilr from './utilr.js'
import { checkGeneration } from '../storage.js'

// Pinned read-only logical snapshot of DB1's hash-chained bft_log at RepairBegin.
// Live DB1 pruning continues normally; this read-only snapshot serves verified
// logical bft_log slices backwards from boundary.seq until repair_release / timeout.
class RepairDb1 {
  constructor(db1Path) {
    this.db1Path = db1Path
    this.active = null
    this.retired = new util.BoundedSet(1_024)
  }

  pin(session, expectedGeneration = null) {
    const key = utilr.attemptKey(session)
    if (this.retired.has(key)) { return null }
    this.close()
    const db = new DatabaseSync(this.db1Path, { readOnly: true, readBigInts: true })
    try {
      db.exec('BEGIN')
      if (expectedGeneration !== null) {
        checkGeneration(db, 'bft_state', expectedGeneration)
      }
      const head = db.prepare('SELECT seq, entry_hash FROM bft_log WHERE seq = ?').get(session.seq)
      if (!head || !util.asBuffer(head.entry_hash).equals(util.asBuffer(session.hash))) {
        throw new Err.ErrorWithCode('DB1 snapshot missing repair boundary row', Err.LOG_CORRUPT)
      }
      const beginRow = db.prepare('SELECT seq FROM bft_log ORDER BY seq ASC LIMIT 1').get()
      const begin = beginRow ? beginRow.seq : -1n
      const rangeDesc = db.prepare(
        'SELECT seq, entry_view, prev_hash, prev_digest, entry, entry_hash FROM bft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?',
      )
      const state = { key, session, db, begin, rangeDesc }
      this.active = state
      return state
    } catch (err) {
      try { db.close() } catch {}
      throw err
    }
  }

  readLog(session, toSeq, maxEntries, maxBytes) {
    const state = this.active
    if (!state || !utilr.sameSession(state.session, session)) {
      throw new Err.ErrorWithCode('DB1 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    if (!util.isNonNegSeq(toSeq) || toSeq > session.seq ||
        !Number.isSafeInteger(maxEntries) || maxEntries < 1 ||
        !Number.isSafeInteger(maxBytes) || maxBytes < 1) {
      throw new Err.ErrorWithCode('DB1 logical read range is illegal', Err.RPC_ILLEGAL)
    }
    if (state.begin < 0n || toSeq < state.begin) {
      return { entries: [], done: true }
    }
    const rawRows = state.rangeDesc.all(toSeq, maxEntries)
    // S-02: Since state.begin <= toSeq <= session.seq, an empty result or missing row at toSeq
    // is an interior DB1 corruption gap, NOT legitimately pruned history!
    if (rawRows.length === 0) {
      throw new Err.ErrorWithCode(`DB1 donor snapshot missing retained row at seq ${toSeq}`, Err.LOG_CORRUPT)
    }
    const entries = []
    let bytes = 0
    for (let i = 0; i < rawRows.length; i++) {
      const r = rawRows[i]
      const expectedSeq = toSeq - BigInt(i)
      if (!util.isNonNegSeq(r.seq) || !util.isView(r.entry_view) ||
          !util.isHash(r.prev_hash) || !util.isHash(r.prev_digest) || !util.isHash(r.entry_hash)) {
        throw new Err.ErrorWithCode('DB1 donor snapshot row is corrupt', Err.LOG_CORRUPT)
      }
      if (r.seq !== expectedSeq) {
        throw new Err.ErrorWithCode(`DB1 donor snapshot gap at seq ${expectedSeq}`, Err.LOG_CORRUPT)
      }
      const entry = Buffer.from(util.asBuffer(r.entry))
      const prevHash = Buffer.from(util.asBuffer(r.prev_hash))
      const prevDigest = Buffer.from(util.asBuffer(r.prev_digest))
      const entryHash = Buffer.from(util.asBuffer(r.entry_hash))
      const computed = C.entryHash(r.seq, r.entry_view, prevHash, prevDigest, entry)
      if (!computed.equals(entryHash)) {
        throw new Err.ErrorWithCode(`DB1 donor snapshot hash mismatch at seq ${r.seq}`, Err.LOG_CORRUPT)
      }
      const rowBytes = entry.length + 160
      if (entries.length > 0 && bytes + rowBytes > maxBytes) { break }
      entries.push({
        seq: r.seq,
        entryView: r.entry_view,
        prevHash,
        prevDigest,
        entry,
        entryHash,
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
      try { if (state.db.isOpen) { state.db.close() } } catch {}
    }
  }
}

export { RepairDb1 }
