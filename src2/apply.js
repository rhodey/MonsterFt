import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import * as util from './util.js'
import * as wire from './wire.js'
import * as C from './crypto.js'
import { databasePaths, openApplyDatabase, readApply, writeReceipt, checkGeneration } from './storage.js'
import { WalCheckpointer, configureManagedWal } from './wal/checkpoint.js'
import { readDb2Range } from './dbpage.js'
import { RepairDb2 } from './repair/repair-db2.js'

const noop = () => {}
const DEFAULT_SUPERVISOR_HB_INTERVAL = 1_000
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

function encodeOutcomeItem(outcome, includeStack = true) {
  if (outcome.status === 'fulfilled') { return [0, outcome.result] }
  const { message, code, sqlCode, stack } = outcome.error
  const item = [1, message, code, sqlCode]
  if (includeStack && typeof stack === 'string') { item.push(stack) }
  return item
}

function encodedOutcomeBytes(outcome, includeStack = true) {
  try {
    return wire.encodePayload(encodeOutcomeItem(outcome, includeStack)).length
  } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    return null
  }
}

function assertEncodable(value, maxBytes = null) {
  checkResultDepth(value)
  let packed
  try {
    packed = wire.encodePayload([0, value])
  } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    const msg = err?.message === 'message exceeds frame limit'
      ? 'apply result exceeds frame limit'
      : 'apply result is not MessagePack-encodable'
    throw new Err.ErrorWithCode(msg, Err.APPLY_ERROR)
  }
  if (maxBytes !== null && packed.length > maxBytes) {
    throw new Err.ErrorWithCode('apply result exceeds frame limit', Err.APPLY_ERROR)
  }
  return packed.length
}

function outcomesToWire(outcomes, includeStack = true) {
  return outcomes.map((outcome) => encodeOutcomeItem(outcome, includeStack))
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
        // I-03: Enforce cumulative outcome byte budget inside SAVEPOINT so oversize fulfilled results
        // or huge error messages never crash-loop apply_exec_res / forward_ack (never truncating errors or stacks).
        const maxFrame = wire.maxFrameBytes()
        const envelopeReserve = Math.min(Math.floor(maxFrame / 2), 65_536)
        const hardReserve = Math.min(Math.floor(maxFrame / 4), 16_384)
        const maxFulfilledBytes = Math.max(0, maxFrame - envelopeReserve)
        const maxRejectedBytes = Math.max(0, maxFrame - hardReserve)
        let canonicalBytes = 5
        let wireBytes = 5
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
            const scrubOutcome = { status: 'fulfilled', result }
            const scrubBytes = encodedOutcomeBytes(scrubOutcome, false) ?? 0
            canonicalBytes += scrubBytes
            wireBytes += scrubBytes
            outcomes.push(scrubOutcome)
          }

          const list = items ?? []
          for (let index = 0; index < list.length; index++) {
            this._throwIfStopped()
            db.exec('SAVEPOINT monsterft_item')
            let value = null
            let itemBytes = 0
            try {
              value = await this._apply(db, list[index], entryView, seq, index)
              const remaining = Math.min(maxFulfilledBytes - canonicalBytes, maxRejectedBytes - wireBytes)
              itemBytes = assertEncodable(value, remaining)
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
              const rejOutcome = { status: 'rejected', error: err }
              const rejCanBytes = encodedOutcomeBytes(rejOutcome, false)
              const rejWireBytes = encodedOutcomeBytes(rejOutcome, true)
              if (rejCanBytes === null || rejWireBytes === null ||
                  canonicalBytes + rejCanBytes > maxRejectedBytes ||
                  wireBytes + rejWireBytes > maxRejectedBytes) {
                const oversizeErr = new Err.ErrorWithCode('apply error exceeds frame limit', Err.APPLY_ERROR)
                const fbOutcome = { status: 'rejected', error: oversizeErr }
                const fbCanBytes = encodedOutcomeBytes(fbOutcome, false)
                const fbWireBytes = encodedOutcomeBytes(fbOutcome, true)
                if (fbCanBytes === null || fbWireBytes === null ||
                    canonicalBytes + fbCanBytes > maxRejectedBytes ||
                    wireBytes + fbWireBytes > maxRejectedBytes) {
                  throw oversizeErr
                }
                canonicalBytes += fbCanBytes
                wireBytes += fbWireBytes
                outcomes.push(fbOutcome)
              } else {
                canonicalBytes += rejCanBytes
                wireBytes += rejWireBytes
                outcomes.push(rejOutcome)
              }
              continue
            }
            this._throwIfStopped()
            db.exec('RELEASE monsterft_item')
            canonicalBytes += itemBytes
            wireBytes += itemBytes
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

class MonsterApply extends EventEmitter {
  constructor(id, localSend, databasePath, apply, opts = {}) {
    super()
    if (typeof id !== 'string' || id.length === 0) {
      throw new Err.ErrorWithCode('id must be non-empty string', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof localSend !== 'function') {
      throw new Err.ErrorWithCode('localSend must be a function', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof databasePath !== 'string' || databasePath.length === 0 || databasePath === ':memory:') {
      throw new Err.ErrorWithCode('MonsterApply requires a non-empty database file path', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof apply !== 'function') {
      throw new Err.ErrorWithCode('apply must be a function', Err.ARGUMENT_ILLEGAL)
    }
    if (!opts || typeof opts !== 'object') {
      throw new Err.ErrorWithCode('MonsterApply options must be an object', Err.ARGUMENT_ILLEGAL)
    }
    const supHbInterval = opts.supervisorHeartbeatInterval ?? DEFAULT_SUPERVISOR_HB_INTERVAL
    if (!Number.isSafeInteger(supHbInterval) || supHbInterval < 1) {
      throw new Err.ErrorWithCode('supervisorHeartbeatInterval must be a positive integer', Err.ARGUMENT_ILLEGAL)
    }

    this.id = id
    this.databasePath = databasePath
    this._localSend = localSend
    this._apply = apply
    this._supervised = Boolean(opts.supervised)
    this._supHbInterval = supHbInterval
    this._supHbTimeout = Math.round(supHbInterval * 3)
    this._hbTimer = null
    this._hbSeq = 0
    this._supLastHb = 0
    this._supStarted = false
    this._stopped = false
    this._closed = false
    this._closeWork = null
    this._fatalError = null
    this._queue = []
    this._draining = false
    this._busy = false
    this._bgPromises = new Set()

    this._runner = new ApplyRunner(id, databasePath, apply, {
      scrubReader: opts.scrubReader ?? readDb2Range,
      walCheckpoint: opts.walCheckpoint !== false,
      onWarn: (warnErr) => {
        this._emitSafe('warn', warnErr)
        this._sendBestEffort('node', { type: 'apply_warn', error: wire.errorToWire(warnErr) })
      },
      onError: (err) => this._fatal(err),
    })
    this._repairDb2 = new RepairDb2(databasePaths(databasePath).db2)
  }

  get isOpen() { return this._runner.isOpen && !this._stopped }
  get isStopped() { return this._stopped }
  get db() { return this._runner.db }
  get pageSize() { return this._runner.pageSize }
  get generation() { return this._runner.generation }

  _emitSafe(type, value) {
    for (const listener of this.rawListeners(type)) {
      try { listener.call(this, value) }
      catch (err) {
        if (type !== 'error') {
          if (this._stopped) { this._emitSafe('error', Err.wrapError(err)) }
          else { this._fatal(err) }
        }
      }
    }
  }

  _send(to, msg) {
    if (this._stopped) { return }
    try {
      const work = this._localSend(to, wire.encodeFrame(msg))
      Promise.resolve(work).catch((err) => {
        if (!this._stopped) { this._fatal(Err.wrapError(err, Err.SEND_ERROR, `Apply send(${to}) `)) }
      })
    } catch (err) {
      if (!this._stopped) { this._fatal(Err.wrapError(err, Err.SEND_ERROR, `Apply send(${to}) `)) }
    }
  }

  _sendBestEffort(to, msg) {
    try {
      const work = this._localSend(to, wire.encodeFrame(msg))
      Promise.resolve(work).catch(noop)
    } catch {}
  }

  _trackBg(promise) {
    const wrapped = promise.catch(noop)
    this._bgPromises.add(wrapped)
    wrapped.finally(() => this._bgPromises.delete(wrapped))
    return wrapped
  }

  start() {
    if (this._stopped || this._supStarted) { return }
    this._supStarted = true
    if (!this._supervised) { return }
    this._supLastHb = Date.now()
    this._hbLastTick = this._supLastHb
    this._send('super', { type: 'sup_hello', role: 'apply', id: this.id, pid: process.pid })
    this._hbTimer = setInterval(() => {
      if (this._stopped) { return }
      const now = Date.now()
      // I-05: Detect dead supervisor during async apply() without false-firing right after a long
      // synchronous CPU/SQLite burst before Node's poll phase drains queued sup_hb frames.
      if (this._busy && now - this._hbLastTick >= this._supHbTimeout) {
        this._supLastHb = now
      }
      this._hbLastTick = now
      if (now - this._supLastHb >= this._supHbTimeout) {
        this._fatal(new Err.ErrorWithCode('supervisor heartbeat timeout', Err.SUPERVISOR_ERROR))
        return
      }
      this._hbSeq++
      this._send('super', { type: 'sup_hb', seq: this._hbSeq })
    }, this._supHbInterval)
    this._hbTimer.unref?.()
  }

  onReceive(frame, from) {
    if (from !== 'node' && from !== 'super') {
      if (this._stopped) { return }
      this._emitSafe('warn', new Err.ErrorWithCode(`MonsterApply illegal sender '${from}'`, Err.RPC_ILLEGAL))
      return
    }
    let msg
    try {
      msg = wire.decodeFrame(frame)
    } catch (err) {
      if (!this._stopped) { this._fatal(Err.wrapError(err, Err.FRAME_CORRUPT, 'Apply decode ')) }
      return
    }
    if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string') {
      if (!this._stopped) { this._fatal(new Err.ErrorWithCode('Apply received illegal message', Err.RPC_ILLEGAL)) }
      return
    }

    if (from === 'super') {
      if (msg.type === 'sup_hb') {
        this._supLastHb = Date.now()
        return
      }
      if (msg.type === 'sup_stop') {
        const cid = msg.cid
        this.close().then(
          () => { if (cid !== undefined) { this._sendBestEffort('super', { type: 'sup_stop_ack', cid }) } },
          () => { if (cid !== undefined) { this._sendBestEffort('super', { type: 'sup_stop_ack', cid }) } },
        )
        return
      }
      if (!this._stopped) {
        this._emitSafe('warn', new Err.ErrorWithCode(`Apply unknown super message '${msg.type}'`, Err.RPC_ILLEGAL))
      }
      return
    }

    // Immediate non-mutating / shutdown messages from 'node':
    if (msg.type === 'apply_close') {
      const cid = msg.cid
      this.close().then(
        () => { if (cid !== undefined) { this._sendBestEffort('node', { type: 'apply_close_ack', cid }) } },
        (err) => {
          if (cid !== undefined) {
            this._sendBestEffort('node', { type: 'apply_err', cid, error: wire.errorToWire(err), fatal: true })
          }
        },
      )
      return
    }
    if (this._stopped) { return }

    if (msg.type === 'repair_release_db2') {
      if (msg.session) { this._repairDb2.release(msg.session) }
      return
    }
    if (msg.type === 'repair_read_db2') {
      try {
        const { pages } = this._repairDb2.read(msg.session, msg.group)
        this._send('node', { type: 'repair_read_db2_res', cid: msg.cid, pages })
      } catch (err) {
        const wrapped = Err.wrapError(err)
        const isCorrupt = Err.isCorruptionError(wrapped)
        const finalErr = isCorrupt ? Err.wrapError(wrapped, Err.REPAIR_CORRUPT) : wrapped
        const fatal = isCorrupt || finalErr.code === Err.GENERATION_DIFF
        this._sendBestEffort('node', {
          type: 'apply_err', cid: msg.cid, error: wire.errorToWire(finalErr), fatal,
        })
        if (fatal) { this._fatal(finalErr) }
      }
      return
    }

    // Strict FIFO queue for all DB2 state-mutating operations (open, exec, commit, rollback, pin).
    this._queue.push(msg)
    if (!this._draining) {
      this._draining = true
      this._trackBg(this._drainQueue())
    }
  }

  async _drainQueue() {
    try {
      while (!this._stopped && this._queue.length > 0) {
        const msg = this._queue.shift()
        await this._handleNodeMsg(msg)
      }
    } finally {
      this._draining = false
      if (!this._stopped && this._queue.length > 0) {
        this._draining = true
        this._trackBg(this._drainQueue())
      }
    }
  }

  async _handleNodeMsg(msg) {
    if (this._stopped) { return }
    const cid = msg.cid
    try {
      if (msg.type === 'apply_open') {
        const gen = msg.generation === null || msg.generation === undefined
          ? null
          : Buffer.from(util.asBuffer(msg.generation))
        if (msg.walCheckpoint !== undefined) {
          this._runner._useWalCheckpointer = Boolean(msg.walCheckpoint)
        }
        this._runner.open(gen, { requireExisting: Boolean(msg.requireExisting) })
        const receipt = this._runner.readReceipt()
        const pageCount = this._runner.pageCount()
        this._send('node', {
          type: 'apply_open_ack',
          cid,
          receipt,
          pageSize: this._runner.pageSize,
          pageCount,
        })
        return
      }
      if (msg.type === 'apply_exec') {
        this._busy = true
        if (this._supervised && this._supStarted) {
          this._sendBestEffort('super', { type: 'sup_busy', busy: true })
        }
        let result
        try {
          result = await this._runner.execute({
            entryView: msg.entryView,
            seq: msg.seq,
            entryHash: msg.entryHash,
            items: msg.items,
            scrub: msg.scrub ?? null,
            deferCommit: Boolean(msg.deferCommit),
          })
        } finally {
          this._busy = false
          this._supLastHb = Date.now()
          this._hbLastTick = this._supLastHb
          if (this._supervised && this._supStarted && !this._stopped) {
            this._sendBestEffort('super', { type: 'sup_busy', busy: false })
          }
        }
        if (this._stopped) { return }
        const pageCount = this._runner.isOpen ? this._runner.pageCount() : 0
        this._send('node', {
          type: 'apply_exec_res',
          cid,
          result,
          pageCount,
        })
        return
      }
      if (msg.type === 'apply_commit') {
        this._runner.commitStaged(msg.seq, msg.entryHash)
        const pageCount = this._runner.isOpen ? this._runner.pageCount() : 0
        this._send('node', { type: 'apply_commit_ack', cid, pageCount })
        return
      }
      if (msg.type === 'apply_rollback') {
        this._runner.rollbackStaged()
        const pageCount = this._runner.isOpen ? this._runner.pageCount() : 0
        this._send('node', { type: 'apply_rollback_ack', cid, pageCount })
        return
      }
      if (msg.type === 'repair_pin_db2') {
        const gen = msg.generation === null || msg.generation === undefined
          ? null
          : Buffer.from(util.asBuffer(msg.generation))
        // Pin synchronously in FIFO queue order BEFORE any subsequent apply_exec(boundary.seq + 1)!
        const pinned = this._repairDb2.pin(msg.session, msg.receipt, msg.repairPages, gen)
        if (!pinned) {
          this._send('node', { type: 'repair_pin_db2_res', cid, retired: true })
          return
        }
        // Compute DB2 group hashes asynchronously off the FIFO queue so live applies proceed immediately!
        const session = msg.session
        this._trackBg(this._repairDb2.prepareInventory(session).then(
          (inv) => {
            if (this._stopped) { return }
            this._send('node', {
              type: 'repair_pin_db2_res',
              cid,
              retired: false,
              info: inv.info,
              hashes: inv.hashes,
            })
          },
          (err) => {
            if (this._stopped) { return }
            const wrapped = Err.wrapError(err)
            const isCorrupt = Err.isCorruptionError(wrapped)
            const finalErr = isCorrupt ? Err.wrapError(wrapped, Err.REPAIR_CORRUPT) : wrapped
            const fatal = isCorrupt || finalErr.code === Err.GENERATION_DIFF
            this._sendBestEffort('node', {
              type: 'apply_err', cid, error: wire.errorToWire(finalErr), fatal,
            })
            if (fatal) { this._fatal(finalErr) }
          },
        ))
        return
      }
      throw new Err.ErrorWithCode(`Apply unknown node message '${msg.type}'`, Err.RPC_ILLEGAL)
    } catch (err) {
      if (this._stopped) { return }
      let wrapped = Err.wrapError(err)
      const isOpen = msg.type === 'apply_open'
      const isCorrupt = isOpen ? Err.isStartupCorruptionError(wrapped) : Err.isCorruptionError(wrapped)
      if (isCorrupt) {
        wrapped = Err.wrapError(wrapped, Err.REPAIR_CORRUPT)
      }
      const isScrubOutside = msg.type === 'apply_exec' && Boolean(msg.scrub) && wrapped.code === Err.REPAIR_OUTSIDE
      const isRepairPinErr = msg.type === 'repair_pin_db2' && !isCorrupt && wrapped.code !== Err.GENERATION_DIFF
      const fatal = !isScrubOutside && !isRepairPinErr
      if (cid !== undefined) {
        this._sendBestEffort('node', {
          type: 'apply_err', cid, error: wire.errorToWire(wrapped), fatal,
        })
      }
      if (fatal) {
        this._fatal(wrapped)
      }
    }
  }

  _fatal(err) {
    if (this._stopped) { return }
    const wrapped = Err.wrapError(err)
    this._fatalError = wrapped
    this.stop()
    this._emitSafe('error', wrapped)
    if (this._supervised && this._supStarted) {
      this._sendBestEffort('super', { type: 'sup_fatal', role: 'apply', error: wire.errorToWire(wrapped) })
    }
    this.close().catch(noop)
  }

  stop() {
    if (this._stopped) { return }
    this._stopped = true
    clearInterval(this._hbTimer)
    this._hbTimer = null
    this._queue.length = 0
    this._repairDb2.close()
    this._runner.stop()
  }

  close() {
    if (this._closeWork !== null) { return this._closeWork }
    this.stop()
    this._closeWork = Promise.resolve().then(async () => {
      await Promise.allSettled([...this._bgPromises])
      this._repairDb2.close()
      await this._runner.close()
      this._closed = true
      this._emitSafe('close')
    })
    this._closeWork.catch(noop)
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
  MonsterApply,
}
