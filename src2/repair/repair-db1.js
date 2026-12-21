import { DatabaseSync } from 'node:sqlite'
import * as Err from '../error.js'
import * as util from '../util.js'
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
        throw new Err.ErrorWithCode('DB1 snapshot missing repair boundary row', Err.MONSTER_CORRUPT)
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
    const entries = []
    let bytes = 0
    for (const r of rawRows) {
      const entry = Buffer.from(util.asBuffer(r.entry))
      const rowBytes = entry.length + 128
      if (entries.length > 0 && bytes + rowBytes > maxBytes) { break }
      entries.push({
        seq: r.seq,
        entryView: r.entry_view,
        prevHash: Buffer.from(util.asBuffer(r.prev_hash)),
        prevDigest: Buffer.from(util.asBuffer(r.prev_digest)),
        entry,
        entryHash: Buffer.from(util.asBuffer(r.entry_hash)),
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
