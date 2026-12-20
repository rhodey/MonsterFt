import { parentPort, workerData } from 'node:worker_threads'
import { DatabaseSync } from 'node:sqlite'

const INIT = 0
const OPEN = 1
const CLOSED = 4

const { path, intervalMs, journalSizeLimit, state } = workerData

let db = null
try {
  if (Atomics.compareExchange(state, 0, INIT, OPEN) === INIT) {
    db = new DatabaseSync(path, { readBigInts: true })
    db.exec(`PRAGMA journal_size_limit = ${journalSizeLimit}`)
    const checkpoint = db.prepare('PRAGMA wal_checkpoint(PASSIVE)')
    while (Atomics.load(state, 0) === OPEN) {
      Atomics.wait(state, 0, OPEN, intervalMs)
      if (Atomics.load(state, 0) !== OPEN) { break }
      checkpoint.get()
    }
  }
} catch (err) {
  if (Atomics.load(state, 0) === OPEN) {
    parentPort?.postMessage({
      type: 'error',
      message: err?.message ?? String(err),
      errcode: err?.errcode ?? null,
    })
    process.exitCode = 1
  }
} finally {
  if (db !== null) {
    try { db.close() } catch { }
  }
  Atomics.store(state, 0, CLOSED)
  Atomics.notify(state, 0)
}
