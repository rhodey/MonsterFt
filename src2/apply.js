import * as Err from './error.js'
import * as util from './util.js'
import * as wire from './wire.js'
import * as C from './crypto.js'
import { databasePaths, openApplyDatabase, readApply, writeReceipt, checkGeneration } from './storage.js'
import { WalCheckpointer, configureManagedWal } from './wal/checkpoint.js'

const EMPTY_PATCHSET_HASH = util.hash(Buffer.alloc(0))
const MAX_RESULT_DEPTH = wire.MAX_DEPTH - 16

function checkResultDepth(value, depth = 0) {
  if (depth >= MAX_RESULT_DEPTH) {
    throw new Err.ErrorWithCode('apply result nesting exceeds protocol limit', Err.APPLY_ERROR)
  }
  if (typeof value === 'function' || typeof value === 'symbol') {
    throw new Err.ErrorWithCode('apply result cannot contain functions or symbols', Err.APPLY_ERROR)
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new Err.ErrorWithCode('apply result cannot contain invalid Date(NaN)', Err.APPLY_ERROR)
    }
    return
  }
  if (value === null || typeof value !== 'object' || value instanceof Uint8Array) {
    return
  }
  // C-9 + S-3: Only MessagePack-round-trip-safe plain values (primitives, Uint8Array/Buffer, Date,
  // Array, and plain Objects) are permitted in apply() return values — Map, Set, RegExp, fulfilled
  // Error instances, non-Uint8Array TypedArrays, and custom class instances fail wire round-trip
  // digest verification even on homogeneous clusters.
  if (ArrayBuffer.isView(value)) {
    throw new Err.ErrorWithCode('apply result TypedArray/DataView must be Buffer or Uint8Array', Err.APPLY_ERROR)
  }
  if (Array.isArray(value)) {
    for (const item of value) { checkResultDepth(item, depth + 1) }
    return
  }
  const proto = Object.getPrototypeOf(value)
  if (proto !== Object.prototype && proto !== null) {
    throw new Err.ErrorWithCode('apply result must be plain values (no Map, Set, RegExp, Error, or class instances)', Err.APPLY_ERROR)
  }
  for (const key of Object.keys(value)) {
    if (key === '__proto__') {
      throw new Err.ErrorWithCode('apply result cannot contain own __proto__ key', Err.APPLY_ERROR)
    }
    checkResultDepth(value[key], depth + 1)
  }
}

function assertEncodable(value) {
  checkResultDepth(value)
  try {
    wire.encodePayload(value)
  } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    throw new Err.ErrorWithCode('apply result is not MessagePack-encodable', Err.APPLY_ERROR)
  }
}

function outcomesToWire(outcomes, includeStack = true) {
  return outcomes.map((outcome) => {
    if (outcome.status === 'fulfilled') { return [0, outcome.result] }
    const { message, code, sqlCode, stack } = outcome.error
    const item = [1, message, code, sqlCode]
    if (includeStack && typeof stack === 'string') { item.push(stack) }
    return item
  })
}

function wireToPublicOutcomes(outcomes) {
  return outcomes.map((item) => {
    if (item[0] === 0) { return { status: 'fulfilled', value: item[1] } }
    return {
      status: 'rejected',
      reason: Err.wrapError({
        message: item[1],
        code: item[2],
        sqlCode: item[3],
        stack: item[4],
      }),
    }
  })
}

function stripOutcomeStacks(outcomesWire) {
  return outcomesWire.map((item) => item[0] === 0 ? item : item.slice(0, 4))
}

function isValidWireOutcomes(outcomes, expectedLength = null) {
  if (!Array.isArray(outcomes)) { return false }
  if (expectedLength !== null && outcomes.length !== expectedLength) { return false }
  for (const item of outcomes) {
    if (!Array.isArray(item)) { return false }
    if (item[0] === 0) {
      if (item.length !== 2) { return false }
    } else if (item[0] === 1) {
      if (item.length !== 4 && item.length !== 5) { return false }
      if (typeof item[1] !== 'string') { return false }
      if (item[2] !== null && !Number.isSafeInteger(item[2])) { return false }
      if (item[3] !== null && !Number.isSafeInteger(item[3])) { return false }
      if (item.length === 5 && typeof item[4] !== 'string') { return false }
    } else {
      return false
    }
  }
  return true
}

class ApplyRunner {
  constructor(id, databasePath, apply, opts = {}) {
    if (typeof id !== 'string' || id.length === 0) {
      throw new Err.ErrorWithCode('id must be non-empty string', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof apply !== 'function') {
      throw new Err.ErrorWithCode('apply must be a function', Err.ARGUMENT_ILLEGAL)
    }
    this.id = id
    this.databasePath = databasePath
    this.db2Path = databasePaths(databasePath).db2
    this._apply = apply
    this._scrubReader = opts.scrubReader ?? null
    this._onWarn = opts.onWarn ?? (() => {})
    this._onError = opts.onError ?? (() => {})
    this._useWalCheckpointer = opts.walCheckpoint !== false
    this.db = null
    this._pageSize = 4096
    this._generation = null
    this._generationGet = null
    this._staged = null
    this._checkpointer = null
    this._work = null
    this._stopped = false
    this._closeWork = null
  }

  get isOpen() { return this.db !== null && !this._stopped }
  get generation() { return this._generation }
  get pageSize() { return this._pageSize }

  setScrubReader(fn) {
    this._scrubReader = fn
  }

  open(generation = null, opts = {}) {
    if (this._stopped) {
      throw new Err.ErrorWithCode('ApplyRunner is stopped', Err.NODE_NOT_OPEN)
    }
    if (this.db !== null) {
      throw new Err.ErrorWithCode('ApplyRunner is already open', Err.MONSTER_ILLEGAL)
    }
    this.db = openApplyDatabase(this.db2Path, generation, opts)
    this._pageSize = Number(this.db.prepare('PRAGMA page_size').get()?.page_size) || 4096
    this._generation = generation === null ? null : Buffer.from(generation)
    this._generationGet = generation === null
      ? null
      : this.db.prepare('SELECT generation FROM monsterft_generation WHERE id = 1')
    if (this._useWalCheckpointer) {
      configureManagedWal(this.db)
      this._checkpointer = new WalCheckpointer(this.db2Path, {
        onError: (err) => this._onError(err),
      })
    }
  }

  checkGeneration() {
    if (this._generation === null) { return }
    checkGeneration(this.db, 'monsterft_generation', this._generation, this._generationGet)
  }

  readReceipt() {
    if (!this.db) {
      throw new Err.ErrorWithCode('ApplyRunner is not open', Err.NODE_NOT_OPEN)
    }
    this.checkGeneration()
    return readApply(this.db)
  }

  pageCount() {
    if (!this.db) {
      throw new Err.ErrorWithCode('ApplyRunner is not open', Err.NODE_NOT_OPEN)
    }
    try {
      return Number(this.db.prepare('PRAGMA page_count').get().page_count)
    } catch (err) {
      throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB2 page count ')
    }
  }

  _throwIfStopped() {
    if (this._stopped) {
      throw new Err.ErrorWithCode('ApplyRunner is stopped', Err.NODE_NOT_OPEN)
    }
  }

  async execute(task) {
    this._throwIfStopped()
    if (!this.db) {
      throw new Err.ErrorWithCode('ApplyRunner is not open', Err.NODE_NOT_OPEN)
    }
    if (this._work !== null) {
      throw new Err.ErrorWithCode('ApplyRunner is already executing', Err.MONSTER_ILLEGAL)
    }
    const work = this._runTask(task)
    this._work = work
    try {
      return await work
    } finally {
      if (this._work === work) { this._work = null }
    }
  }

  async _runTask({ entryView, seq, entryHash, items, scrub = null, deferCommit = false }) {
    const db = this.db
    const entryHashBuf = Buffer.from(util.asBuffer(entryHash))

    if (this._staged !== null) {
      if (this._staged.seq === seq && this._staged.entryHash.equals(entryHashBuf)) {
        const matched = this._staged
        if (!deferCommit) {
          this.commitStaged(seq, entryHashBuf)
          return {
            receipt: matched.receipt,
            outcomes: matched.outcomes,
            patchsetHash: matched.patchsetHash,
            alreadyApplied: false,
            staged: false,
          }
        }
        return {
          receipt: matched.receipt,
          outcomes: matched.outcomes,
          patchsetHash: matched.patchsetHash,
          alreadyApplied: false,
          staged: true,
        }
      }
      this.rollbackStaged()
    }

    if (scrub) {
      // Drop clean SQLite PCache pages before BEGIN IMMEDIATE pins Page 1.
      db.exec('PRAGMA shrink_memory')
    }

    db.exec('BEGIN IMMEDIATE')
    try {
      this.checkGeneration()
      const previous = readApply(db)
      if (previous.seq === seq) {
        if (previous.entryHash && previous.entryHash.equals(entryHashBuf)) {
          db.exec('ROLLBACK')
          return {
            receipt: previous,
            outcomes: null,
            patchsetHash: null,
            alreadyApplied: true,
            staged: false,
          }
        }
        throw new Err.ErrorWithCode('DB2 receipt hash conflicts with log entry', Err.MONSTER_CORRUPT)
      }
      if (seq < previous.seq || (previous.seq === -1n && seq !== 0n)) {
        throw new Err.ErrorWithCode('Apply sequence is not advancing', Err.MONSTER_ILLEGAL)
      }

      const outcomes = []
      let patchsetHash = util.ZERO_HASH
      let localDigest = util.ZERO_HASH

      if (seq === 0n) {
        await this._apply(db, null, entryView, 0n, 0)
        this._throwIfStopped()
        if (!db.isTransaction) {
          throw new Err.ErrorWithCode('DB2 seq0 transaction ended', Err.SQLITE_ERROR)
        }
      } else {
        const session = db.createSession({ db: 'main' })
        let patchset = null
        try {
          if (scrub) {
            if (typeof this._scrubReader !== 'function') {
              throw new Err.ErrorWithCode('scrub reader not configured', Err.MONSTER_ILLEGAL)
            }
            let result
            try {
              result = this._scrubReader(db, scrub)
            } catch (err) {
              err = Err.wrapError(err)
              if (err.code === Err.MONSTER_CORRUPT || err.code === Err.SQLITE_ERROR) {
                throw Err.wrapError(err, Err.REPAIR_OUTSIDE, 'DB2 scrub ')
              }
              throw err
            }
            outcomes.push({ status: 'fulfilled', result })
          }

          const list = items ?? []
          for (let index = 0; index < list.length; index++) {
            this._throwIfStopped()
            db.exec('SAVEPOINT monsterft_item')
            let value = null
            try {
              value = await this._apply(db, list[index], entryView, seq, index)
              assertEncodable(value)
            } catch (err) {
              this._throwIfStopped()
              err = Err.wrapError(err)
              if (Err.isCorruptionError(err)) { throw err }
              const warning = Err.wrapError({
                message: err.message,
                sqlCode: err.sqlCode,
                stack: err.stack,
              }, Err.APPLY_ERROR)
              this._onWarn(warning)
              this._throwIfStopped()
              if (!db.isTransaction) { throw err }
              try {
                db.exec('ROLLBACK TO monsterft_item')
                db.exec('RELEASE monsterft_item')
              } catch (rollbackErr) {
                throw Err.wrapError(rollbackErr, Err.SQLITE_ERROR, 'DB2 item rollback ')
              }
              outcomes.push({ status: 'rejected', error: err })
              continue
            }
            this._throwIfStopped()
            db.exec('RELEASE monsterft_item')
            outcomes.push({ status: 'fulfilled', result: value })
          }
          patchset = util.asBuffer(session.patchset())
        } finally {
          session.close()
        }

        patchsetHash = util.hash(patchset)
        const canonicalWire = outcomesToWire(outcomes, false)
        const outcomesHash = C.digestOutcomes(canonicalWire)
        localDigest = C.digestCmd(entryView, seq, entryHashBuf, patchsetHash, outcomesHash)
      }

      this._throwIfStopped()
      this.checkGeneration()
      const receipt = { seq, entryHash: entryHashBuf, localDigest }
      writeReceipt(db, receipt)
      this._throwIfStopped()

      const wireOutcomes = outcomesToWire(outcomes, true)
      if (deferCommit) {
        // Hold SQLite DB2 write transaction open until SyncQC permanently commits (seq, entryHash, localDigest).
        this._staged = {
          seq,
          entryHash: entryHashBuf,
          receipt,
          outcomes: wireOutcomes,
          patchsetHash,
        }
        return {
          receipt,
          outcomes: wireOutcomes,
          patchsetHash,
          alreadyApplied: false,
          staged: true,
        }
      }

      db.exec('COMMIT')
      this._checkpointer?.maybeFinishReset(db)
      return {
        receipt,
        outcomes: wireOutcomes,
        patchsetHash,
        alreadyApplied: false,
        staged: false,
      }
    } catch (err) {
      this._staged = null
      if (db.isTransaction) {
        try { db.exec('ROLLBACK') } catch {}
      }
      err = Err.wrapError(err)
      if (Err.isCorruptionError(err)) {
        throw Err.wrapError(err, Err.REPAIR_CORRUPT)
      }
      throw err
    }
  }

  commitStaged(seq, entryHash) {
    this._throwIfStopped()
    if (!this.db) {
      throw new Err.ErrorWithCode('ApplyRunner is not open', Err.NODE_NOT_OPEN)
    }
    const staged = this._staged
    if (!staged || staged.seq !== seq || !staged.entryHash.equals(util.asBuffer(entryHash))) {
      throw new Err.ErrorWithCode('no matching staged DB2 transaction to commit', Err.MONSTER_ILLEGAL)
    }
    try {
      this.checkGeneration()
      this.db.exec('COMMIT')
      this._staged = null
      this._checkpointer?.maybeFinishReset(this.db)
    } catch (err) {
      this._staged = null
      if (this.db.isTransaction) {
        try { this.db.exec('ROLLBACK') } catch {}
      }
      err = Err.wrapError(err)
      if (Err.isCorruptionError(err)) {
        throw Err.wrapError(err, Err.REPAIR_CORRUPT)
      }
      throw err
    }
  }

  rollbackStaged() {
    const staged = this._staged
    this._staged = null
    if (this.db && this.db.isTransaction) {
      try { this.db.exec('ROLLBACK') } catch {}
    }
    return staged !== null
  }

  stop() {
    this._stopped = true
    this._checkpointer?.stop()
  }

  close() {
    if (this._closeWork !== null) { return this._closeWork }
    this._stopped = true
    const active = this._work
    const checkpointer = this._checkpointer
    this._checkpointer = null
    this._closeWork = Promise.all([
      Promise.resolve(active).catch(() => {}),
      checkpointer ? checkpointer.close().catch(() => {}) : Promise.resolve(),
    ]).then(() => {
      if (this.db !== null) {
        const db = this.db
        this.db = null
        this._staged = null
        this._generation = null
        this._generationGet = null
        try {
          if (db.isTransaction) { try { db.exec('ROLLBACK') } catch {} }
          db.close()
        } catch (err) {
          throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB2 close ')
        }
      }
    })
    return this._closeWork
  }
}

export {
  EMPTY_PATCHSET_HASH,
  assertEncodable,
  outcomesToWire,
  wireToPublicOutcomes,
  stripOutcomeStacks,
  isValidWireOutcomes,
  ApplyRunner,
}
