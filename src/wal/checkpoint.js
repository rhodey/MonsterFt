import { Worker } from 'node:worker_threads'
import * as Err from '../error.js'
import { envPositiveInt, oneShot } from '../util.js'

const DEFAULT_WAL_CHECKPOINT_MS = 100
const DEFAULT_WAL_JOURNAL_BYTES = 67_108_864
const DEFAULT_WORKER_URL = new URL('./worker.js', import.meta.url)

const INIT = 0
const OPEN = 1
const STOP_BEFORE_OPEN = 2
const STOP_OPEN = 3
const CLOSED = 4

function walCheckpointIntervalMs() {
  return envPositiveInt('FT_WAL_CHECKPOINT_MS', DEFAULT_WAL_CHECKPOINT_MS)
}

function walJournalBytes() {
  return envPositiveInt('FT_WAL_JOURNAL_BYTES', DEFAULT_WAL_JOURNAL_BYTES)
}

function configureManagedWal(db, journalBytes = walJournalBytes()) {
  if (!Number.isSafeInteger(journalBytes) || journalBytes < 1) {
    throw new Err.ErrorWithCode('WAL journal size limit must be a positive safe integer', Err.ARGUMENT_ILLEGAL)
  }
  db.exec(`PRAGMA wal_autocheckpoint = 0; PRAGMA journal_size_limit = ${journalBytes}`)
}

function workerFailure(msg) {
  const sqlCode = Number.isSafeInteger(msg?.errcode) ? msg.errcode : null
  const err = new Err.ErrorWithCode(
    `WAL checkpointer ${msg?.message ?? 'failed'}`,
    Err.SQLITE_ERROR,
    sqlCode,
  )
  return Err.isCorruptionError(err) ? Err.wrapError(err, Err.REPAIR_CORRUPT) : err
}

class WalCheckpointer {
  constructor(databasePath, {
    intervalMs = walCheckpointIntervalMs(),
    journalBytes = walJournalBytes(),
    onError = null,
    workerUrl = DEFAULT_WORKER_URL,
  } = {}) {
    if (typeof databasePath !== 'string' || databasePath.length === 0 || databasePath === ':memory:') {
      throw new Err.ErrorWithCode('WAL checkpointer requires a database file', Err.ARGUMENT_ILLEGAL)
    }
    if (!Number.isSafeInteger(intervalMs) || intervalMs < 1) {
      throw new Err.ErrorWithCode('WAL checkpoint interval must be a positive safe integer', Err.ARGUMENT_ILLEGAL)
    }
    if (!Number.isSafeInteger(journalBytes) || journalBytes < 1) {
      throw new Err.ErrorWithCode('WAL journal size limit must be a positive safe integer', Err.ARGUMENT_ILLEGAL)
    }
    if (onError !== null && typeof onError !== 'function') {
      throw new Err.ErrorWithCode('WAL checkpointer onError must be a function', Err.ARGUMENT_ILLEGAL)
    }
    this._onError = onError
    this._stopping = false
    this._failed = false
    this._exited = false
    this._exitWait = oneShot()
    this._state = new Int32Array(new SharedArrayBuffer(8))
    this._worker = new Worker(workerUrl, {
      execArgv: [],
      workerData: {
        path: databasePath,
        intervalMs,
        journalSizeLimit: journalBytes,
        state: this._state,
      },
    })
    this._worker.unref()
    this._worker.on('message', (msg) => {
      if (msg?.type === 'error') {
        this._fail(workerFailure(msg))
      }
    })
    this._worker.on('error', (err) => {
      this._fail(Err.wrapError(err, Err.SQLITE_ERROR, 'WAL checkpointer '))
    })
    this._worker.on('exit', (code) => {
      Atomics.store(this._state, 0, CLOSED)
      Atomics.notify(this._state, 0)
      this._exited = true
      this._exitWait.resolve()
      if (!this._stopping) {
        this._fail(new Err.ErrorWithCode(
          `WAL checkpointer exited unexpectedly (${code})`,
          Err.SQLITE_ERROR,
        ))
      }
    })
  }

  _fail(err) {
    if (this._stopping || this._failed) { return }
    this._failed = true
    this.stop()
    this._onError?.(err)
  }

  stop() {
    this._stopping = true
    if (Atomics.compareExchange(this._state, 0, INIT, STOP_BEFORE_OPEN) === INIT) { return }
    if (Atomics.compareExchange(this._state, 0, OPEN, STOP_OPEN) === OPEN) {
      Atomics.notify(this._state, 0)
    }
  }

  stopSync() {
    this.stop()
    while (Atomics.load(this._state, 0) === STOP_OPEN) {
      Atomics.wait(this._state, 0, STOP_OPEN, 50)
    }
  }

  maybeFinishReset(db) {
    if (Atomics.exchange(this._state, 1, 0) !== 1) { return }
    db.prepare('PRAGMA wal_checkpoint(PASSIVE)').get()
  }

  close() {
    this.stop()
    if (this._exited) { return Promise.resolve() }
    this._worker.ref()
    return this._exitWait.promise
  }
}

export {
  DEFAULT_WAL_CHECKPOINT_MS,
  DEFAULT_WAL_JOURNAL_BYTES,
  walCheckpointIntervalMs,
  walJournalBytes,
  configureManagedWal,
  WalCheckpointer,
}
