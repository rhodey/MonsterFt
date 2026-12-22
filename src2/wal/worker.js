import { parentPort, workerData } from 'node:worker_threads'
import { DatabaseSync } from 'node:sqlite'

const INIT = 0
const OPEN = 1
const CLOSED = 4
const RESET_THRESHOLD_FRAMES = 1_000n
const CONVERGE_DELTA_FRAMES = 1_000n
const MAX_CONVERGE_PASSES = 8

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
      const { busy, log, checkpointed } = checkpoint.get()
      if (busy !== 0n || checkpointed < log) {
        Atomics.store(state, 1, 0)
      } else if (log >= RESET_THRESHOLD_FRAMES) {
        let prevLog = log
        let converged = false
        for (let i = 0; i < MAX_CONVERGE_PASSES; i++) {
          if (Atomics.load(state, 0) !== OPEN) { break }
          const next = checkpoint.get()
          if (next.busy !== 0n || next.checkpointed < next.log) {
            Atomics.store(state, 1, 0)
            break
          }
          if (next.log <= prevLog) {
            converged = true
            break
          }
          const delta = next.log - prevLog
          prevLog = next.log
          if (delta <= CONVERGE_DELTA_FRAMES) {
            converged = true
            break
          }
        }
        if (converged && Atomics.load(state, 0) === OPEN) {
          Atomics.store(state, 1, 1)
        }
      }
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
