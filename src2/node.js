import fs from 'node:fs'
import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import * as util from './util.js'
import * as wire from './wire.js'
import * as C from './crypto.js'
import { Executor } from './executor.js'
import { ProtocolStore, databasePaths, fileExists, randomGeneration } from './storage.js'
import { ApplyRunner, wireToPublicOutcomes } from './apply.js'
import { MonsterEngine, commandBytes } from './monster.js'
import { LEADER, REPLICA } from './bft.js'
import { readDb2Range } from './dbpage.js'
import { RepairEngine } from './repair/repair-engine.js'
import { RepairTarget, RepairInstalled } from './repair/repair-target.js'
import { readInstalledMarker } from './repair/repair-pages.js'
import * as utilr from './repair/utilr.js'
import { WalCheckpointer, configureManagedWal } from './wal/checkpoint.js'

const noop = () => {}
const DEFAULT_MAX_INBOX = 1_024
const REPAIR_CODES = new Set([
  Err.REPAIR_OUTSIDE,
  Err.REPAIR_NO_QUORUM,
  Err.REPAIR_NO_REPL,
  Err.REPAIR_CORRUPT,
])

const nodeClosed = () => new Err.ErrorWithCode('node not open', Err.NODE_NOT_OPEN)
const illegal = (message) => new Err.ErrorWithCode(message, Err.ARGUMENT_ILLEGAL)

let defaultEngineClass = RepairEngine
let defaultRepairTargetClass = RepairTarget
let defaultScrubReader = readDb2Range

function registerRepairLayer({ EngineClass, RepairTargetClass, scrubReader }) {
  if (EngineClass) { defaultEngineClass = EngineClass }
  if (RepairTargetClass) { defaultRepairTargetClass = RepairTargetClass }
  if (scrubReader) { defaultScrubReader = scrubReader }
}

function countDatabaseFiles(databasePath) {
  const { db1, db2 } = databasePaths(databasePath)
  let count = 0
  for (const filePath of [db1, db2]) {
    try {
      const st = fs.lstatSync(filePath)
      if (!st.isFile()) {
        throw new Err.ErrorWithCode(`database path is not a file: ${filePath}`, Err.MONSTER_CORRUPT)
      }
      count++
    } catch (err) {
      if (err instanceof Err.ErrorWithCode) { throw err }
      if (err.code !== 'ENOENT') { throw Err.wrapError(err, Err.FS_ERROR) }
    }
  }
  return count
}

function hasRepairMarker(databasePath) {
  try {
    fs.lstatSync(`${databasePath}.repair`)
    return true
  } catch (err) {
    if (err.code === 'ENOENT') { return false }
    throw Err.wrapError(err, Err.FS_ERROR)
  }
}

class MonsterNode extends EventEmitter {
  constructor(id, peers, secretKey, send, databasePath, apply, opts = {}) {
    super()
    if (!opts || typeof opts !== 'object') {
      throw illegal('options must be an object')
    }
    if (typeof id !== 'string' || id.length === 0) {
      throw illegal('id must be non-empty string')
    }
    const { nodes, pubKeys } = C.normalizePeers(peers)
    if (!pubKeys.has(id)) {
      throw illegal('peers must include this node id')
    }
    const skBuf = util.asBuffer(secretKey)
    if (!skBuf || skBuf.length !== C.SECRET_KEY_BYTES) {
      throw illegal(`secretKey must be ${C.SECRET_KEY_BYTES} bytes`)
    }
    const derivedPk = C.publicKeyFromSecret(skBuf)
    if (!derivedPk.equals(pubKeys.get(id))) {
      throw illegal('secretKey does not match peer publicKey for id')
    }
    if (typeof send !== 'function') {
      throw illegal('send must be a function')
    }
    if (typeof apply !== 'function') {
      throw illegal('apply must be a function')
    }
    databasePaths(databasePath)

    const bftOpts = util.normalizeBftOptions(opts)
    const quorum = util.validateQuorum(nodes.length, opts.quorum ?? util.defaultQuorum(nodes.length))
    util.normalizeKeepOptions(opts)

    if (opts.beforeRepair !== undefined && typeof opts.beforeRepair !== 'function') {
      throw illegal('beforeRepair must be a function')
    }
    if (opts.firstEver !== undefined && typeof opts.firstEver !== 'boolean') {
      throw illegal('firstEver must be a boolean')
    }
    const tickInterval = opts.tickInterval ?? 10
    const applyTimeout = opts.applyTimeout === undefined ? 2 * bftOpts.appendTimeout : opts.applyTimeout
    if (!Number.isSafeInteger(tickInterval) || tickInterval < 1) {
      throw illegal('tickInterval must be a positive safe integer')
    }
    if (applyTimeout !== null && (!Number.isSafeInteger(applyTimeout) || applyTimeout < 1)) {
      throw illegal('applyTimeout must be a positive safe integer')
    }
    const { repairPages, repairTimeout } = utilr.normalizeRepairOptions(opts)
    utilr.normalizeScrubOptions(opts)

    this.id = id
    this.nodes = nodes
    this.pubKeys = pubKeys
    this.clusterId = C.clusterId(this.pubKeys)
    this.secretKey = Buffer.from(skBuf)
    this.quorum = quorum
    this.f = util.crashTolerance(nodes.length, quorum)
    this.b = util.byzantineTolerance(nodes.length, quorum)
    this.databasePath = databasePath
    this.opts = { ...bftOpts, quorum, repairPages, repairTimeout }
    this.tickInterval = tickInterval
    this.applyTimeout = applyTimeout
    this.maxInbox = util.envPositiveInt('FT_MAX_INBOX', DEFAULT_MAX_INBOX)
    this.maxWaiters = util.envPositiveInt('FT_MAX_WAITERS', 1_024)

    this._send = send
    this._apply = apply
    this._beforeRepair = opts.beforeRepair
    this._firstEver = opts.firstEver ?? util.envFlag('FT_FIRST_EVER', false)
    this._useWalCheckpointer = opts.walCheckpoint !== false
    this._engineClass = opts.engineClass ?? defaultEngineClass
    this._repairTargetClass = opts.repairTargetClass ?? defaultRepairTargetClass
    this._scrubReader = opts.scrubReader ?? defaultScrubReader

    // Public consensus state mirrored from engine.
    this.state = REPLICA
    this.leader = null
    this.view = 0n
    this.seq = -1n
    this.commitSeq = -1n
    this.commitView = -1n
    this.replicas = []

    this.store = null
    this.applyRunner = null
    this._generation = null
    this.executor = null
    this.engine = null
    this._db1Checkpointer = null

    this._open = false
    this._opening = false
    this._stopped = false
    this._closed = false
    this._openWork = null
    this._closeWork = null
    this._drainWork = null
    this._shutdownError = null
    this._repairReason = null
    this._repairTarget = null
    this._repairWork = null
    this._repairSession = null
    this._repairInstalled = null

    this._clockStart = null
    this._timems = 0
    this._tickTimer = null
    this._tickQueued = false
    this._internalQueue = [] // C-8: priority O(1)-in-flight queue for apply_done & repair_* callbacks
    this._queue = []
    this._pumping = false
    this._pumpScheduled = false

    this._nextClientId = 1n
    this._clients = new Map()
    this._eventWaiters = new Set()
    this._closeWaiters = new Set()
    this._applyTimers = new Map()
    this._bgPromises = new Set()
  }

  get isOpen() { return this._open && !this._stopped }
  get repairNeeded() { return this._repairReason !== null }

  _emitSafe(type, value) {
    for (const listener of this.rawListeners(type)) {
      try {
        listener.call(this, value)
      } catch (err) {
        if (type === 'error') { continue }
        if (this._stopped) { this._emitSafe('error', Err.wrapError(err)) }
        else { this._fatal(err) }
      }
    }
  }

  _sendFrame(to, msg, frameCache = null) {
    try {
      let frame = frameCache ? frameCache.get(msg) : undefined
      if (!frame) {
        frame = C.encodeSignedFrame(msg, this.secretKey, this.clusterId)
        if (frameCache) { frameCache.set(msg, frame) }
      }
      const sent = this._send(to, frame)
      Promise.resolve(sent).catch((err) => {
        if (this.isOpen) {
          this._emitSafe('warn', Err.wrapError(err, Err.SEND_ERROR, '(send) '))
        }
      })
    } catch (err) {
      if (this.isOpen) {
        this._emitSafe('warn', Err.wrapError(err, Err.SEND_ERROR, '(send) '))
      }
    }
  }

  _nextTimems() {
    const nowNs = process.hrtime.bigint()
    if (this._clockStart === null) {
      this._clockStart = nowNs
      this._timems = 0
      return 0
    }
    const elapsed = Number((nowNs - this._clockStart) / 1_000_000n)
    if (elapsed > this._timems) { this._timems = elapsed }
    return this._timems
  }

  _syncPublicStatus() {
    if (!this.engine) { return }
    const st = this.engine.status()
    this.state = st.state
    this.leader = st.leader
    this.view = st.view
    this.seq = st.seq
    this.commitSeq = st.commitSeq
    this.commitView = st.commitView
    this.replicas = st.replicas
  }

  // --- Opening & DB1/DB2 Reconciliation ---
  open() {
    if (this._repairTarget !== null) {
      return Promise.reject(new Err.ErrorWithCode('repair installation has not completed', Err.MONSTER_ILLEGAL))
    }
    if (this._stopped) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._openWork !== null) { return this._openWork }
    this._opening = true

    this._openWork = Promise.resolve().then(async () => {
      try {
        this._openSync()
      } catch (err) {
        const wrapped = Err.wrapError(err)
        const finalErr = Err.isStartupCorruptionError(wrapped)
          ? Err.wrapError(wrapped, Err.REPAIR_CORRUPT)
          : wrapped
        this._fatal(finalErr)
        // M-3: Await async resource cleanup on startup failure so an immediate repair() never races WAL workers.
        const closes = []
        if (this._db1Checkpointer) {
          const cp = this._db1Checkpointer
          this._db1Checkpointer = null
          closes.push(cp.close().catch(noop))
        }
        if (this.applyRunner) {
          const ar = this.applyRunner
          this.applyRunner = null
          closes.push(ar.close().catch(noop))
        }
        if (this.store) {
          const st = this.store
          this.store = null
          try { st.close() } catch {}
        }
        if (closes.length > 0) {
          await Promise.allSettled(closes)
        }
        throw finalErr
      }
    })
    return this._openWork
  }

  _openSync() {
    if (hasRepairMarker(this.databasePath)) {
      const err = new Err.ErrorWithCode('incomplete repair requires retry', Err.REPAIR_OUTSIDE)
      this._repairReason = err
      throw err
    }

    const existing = countDatabaseFiles(this.databasePath)
    if (existing === 0 && !this._firstEver) {
      const err = new Err.ErrorWithCode('blank disk requires online repair', Err.REPAIR_OUTSIDE)
      this._repairReason = err
      throw err
    }
    if (existing === 1) {
      const err = new Err.ErrorWithCode('incomplete database files require repair', Err.REPAIR_CORRUPT)
      this._repairReason = err
      throw err
    }
    if (existing === 2 && this._firstEver) {
      throw new Err.ErrorWithCode(
        'firstEver cannot be set when database files already exist',
        Err.MONSTER_ILLEGAL,
      )
    }

    const requireExisting = !this._firstEver
    this._generation = randomGeneration()
    this.store = new ProtocolStore(this.databasePath)
    this.store.open(this._generation, { requireExisting })
    if (this._useWalCheckpointer) {
      configureManagedWal(this.store.db)
      this._db1Checkpointer = new WalCheckpointer(this.store.paths.db1, {
        onError: (err) => this._fatal(err),
      })
    }

    this.applyRunner = new ApplyRunner(this.id, this.databasePath, this._apply, {
      scrubReader: this._scrubReader,
      walCheckpoint: this._useWalCheckpointer,
      onWarn: (err) => this._emitSafe('warn', err),
      onError: (err) => this._fatal(err),
    })
    this.applyRunner.open(this._generation, { requireExisting })
    // F-08: Verify repairPages * pageSize fits inside FT_MAX_FRAME_BYTES before opening consensus!
    if (this.opts.repairPages > 0) {
      const maxPayload = wire.maxFrameBytes() - 64
      if (this.opts.repairPages * (this.applyRunner.pageSize + 64) + 4_096 > maxPayload) {
        throw new Err.ErrorWithCode(
          `repairPages (${this.opts.repairPages}) * pageSize (${this.applyRunner.pageSize}) exceeds FT_MAX_FRAME_BYTES`,
          Err.ARGUMENT_ILLEGAL,
        )
      }
    }
    this.store.checkGeneration()

    // Reconcile DB1 and DB2 receipts before starting protocol engine.
    this._reconcileReceipts()

    const initialPageCount = this.applyRunner.pageCount()
    this.executor = new Executor()
    this._activeTurn = null

    const host = {
      id: this.id,
      nodes: this.nodes,
      pubKeys: this.pubKeys,
      secretKey: this.secretKey,
      store: this.store,
      executor: this.executor,
      databasePath: this.databasePath,
      initialPageCount,
      repairSession: this._repairSession,
      output: (to, msg) => {
        if (this._activeTurn) { this._activeTurn.frames.push([to, msg]) }
        else { this._sendFrame(to, msg) }
      },
      emitEvent: (type, payload) => {
        if (this._activeTurn) { this._activeTurn.events.push([type, payload]) }
        else { this._dispatchEvent(type, payload) }
      },
      warn: (err) => {
        if (this._activeTurn) { this._activeTurn.warns.push(err) }
        else { this._emitSafe('warn', err) }
      },
      clientReply: (clientId, err, payload) => {
        if (this._activeTurn) { this._activeTurn.clientReplies.push([clientId, err, payload]) }
        else { this._settleClient(clientId, err, payload) }
      },
      runApply: (task) => {
        if (this._activeTurn) { this._activeTurn.applyTasks.push(task) }
        else { this._launchApply(task) }
      },
      commitApply: (seq, entryHash) => {
        this.applyRunner.commitStaged(seq, entryHash)
      },
      rollbackApply: () => {
        this.applyRunner.rollbackStaged()
      },
      applyPageCount: () => (this.applyRunner ? this.applyRunner.pageCount() : 0),
      applyPageSize: () => (this.applyRunner ? this.applyRunner.pageSize : 4096),
      runAsync: (fn) => {
        if (this._activeTurn) { this._activeTurn.asyncTasks.push(fn) }
        else { this._launchAsync(fn) }
      },
      enqueueInternal: (input) => {
        this._enqueue(input)
      },
      onFatal: (err) => {
        if (this._activeTurn) { this._activeTurn.fatalError = err }
        else { this._fatal(err) }
      },
    }

    const EngineClass = this._engineClass
    this.engine = new EngineClass(host, this.opts)

    // Run engine.start() transactionally so genesis proposal/state persists before open() resolves.
    this._open = true
    this._opening = false
    this._runTurn({ type: 'start' })
    if (this._stopped) {
      throw this._shutdownError ?? nodeClosed()
    }
    // M-4: Recover pending repair_installed notification across crash between removeRepairMarker and open().
    if (this._repairSession === null) {
      const persisted = readInstalledMarker(this.databasePath)
      if (persisted && persisted.target === this.id) {
        this._repairSession = persisted
      }
    }
    if (this._repairSession !== null) {
      this._repairInstalled = new RepairInstalled(this, this._repairSession, this.opts)
      this._repairInstalled.start()
      this._repairSession = null
    }
    this._startTickLoop()
  }

  _reconcileReceipts() {
    const db2Receipt = this.applyRunner.readReceipt()
    const meta = this.store.loadMeta()

    const sameHash = (a, b) => (a === null && b === null) ||
      (a !== null && b !== null && util.asBuffer(a).equals(util.asBuffer(b)))

    if (db2Receipt.seq === meta.receipt_seq) {
      if (!sameHash(db2Receipt.entryHash, meta.receipt_entry_hash) ||
          !sameHash(db2Receipt.localDigest, meta.applied_local_digest)) {
        throw new Err.ErrorWithCode('DB1/DB2 receipt entry_hash or local_digest mismatch', Err.REPAIR_CORRUPT)
      }
      return
    }

    // Power-loss recovery: DB2 committed a prepared CMD just before DB1 recorded pending_cmd_seq.
    if (db2Receipt.seq > meta.receipt_seq) {
      const row = this.store.log.get(db2Receipt.seq)
      if (!row || !db2Receipt.entryHash || !row.entryHash.equals(db2Receipt.entryHash) ||
          !util.isHash(db2Receipt.localDigest) || meta.pending_cmd_seq !== null) {
        throw new Err.ErrorWithCode('DB2 receipt ahead of DB1 without matching log entry', Err.REPAIR_CORRUPT)
      }
      this.store.inTransaction(() => {
        this.store.updateMeta({
          receipt_seq: db2Receipt.seq,
          receipt_entry_hash: db2Receipt.entryHash,
          pending_cmd_seq: db2Receipt.seq,
          applied_local_digest: db2Receipt.localDigest,
          applied_patchset_hash: null,
        })
      })
      return
    }

    throw new Err.ErrorWithCode('DB2 receipt lags DB1 receipt_seq', Err.REPAIR_CORRUPT)
  }

  // --- Serialized Transactional Turn Pump ---
  _startTickLoop() {
    if (this._stopped || this._tickTimer !== null) { return }
    const schedule = () => {
      if (this._stopped) { return }
      this._tickTimer = setTimeout(() => {
        this._tickTimer = null
        if (this._stopped) { return }
        if (!this._tickQueued) {
          this._tickQueued = true
          this._enqueue({ type: 'tick' })
        }
        schedule()
      }, this.tickInterval)
    }
    schedule()
  }

  _enqueue(input) {
    if (this._stopped || !this._open) { return }
    // C-8: Never let client append bursts starve or crash internal engine callbacks (apply_done, repair_*).
    if (input.type !== 'cluster_message' && input.type !== 'tick' &&
        input.type !== 'append' && input.type !== 'drain') {
      this._internalQueue.push(input)
      this._schedulePump()
      return
    }
    if (this._queue.length >= this.maxInbox) {
      if (input.type === 'cluster_message') { return }
      if (input.type === 'tick') { this._tickQueued = false; return }
      const dropIdx = this._queue.findIndex((x) => x.type === 'cluster_message' || x.type === 'tick')
      if (dropIdx !== -1) {
        if (this._queue[dropIdx].type === 'tick') { this._tickQueued = false }
        this._queue.splice(dropIdx, 1)
      } else {
        this._fatal(new Err.ErrorWithCode('node input queue capacity exhausted', Err.SEND_ERROR))
        return
      }
    }
    this._queue.push(input)
    this._schedulePump()
  }

  _schedulePump() {
    if (this._pumpScheduled || this._pumping || !this.isOpen) { return }
    this._pumpScheduled = true
    queueMicrotask(() => {
      this._pumpScheduled = false
      this._drainQueue()
    })
  }

  _drainQueue() {
    if (this._pumping || !this.isOpen) { return }
    this._pumping = true
    try {
      while (this.isOpen && (this._internalQueue.length > 0 || this._queue.length > 0)) {
        const input = this._internalQueue.length > 0 ? this._internalQueue.shift() : this._queue.shift()
        if (input.type === 'tick') { this._tickQueued = false }
        this._runTurn(input)
      }
    } finally {
      this._pumping = false
    }
  }

  _runTurn(input) {
    if (this._stopped || !this.store || !this.engine) { return }
    const turn = {
      frames: [],
      events: [],
      warns: [],
      clientReplies: [],
      applyTasks: [],
      asyncTasks: [],
      fatalError: null,
    }
    this._activeTurn = turn
    const now = this._nextTimems()
    try {
      this.store.inTransaction(() => {
        this.executor.run(now, () => {
          switch (input.type) {
            case 'start':
              this.engine.start()
              break
            case 'tick':
              break
            case 'cluster_message': {
              this.engine.onMessage(input.msg)
              break
            }
            case 'append':
              this.engine.submit(input.clientId, input.items)
              break
            case 'cancel_append':
              this.engine.cancelLocalCommand?.(input.clientId)
              break
            case 'drain':
              this.engine.drain(input.clientId)
              break
            case 'apply_done':
              this.engine.onApplyDone(input.cid, input.err, input.result)
              break
            default:
              if (typeof this.engine.onInternalInput === 'function') {
                this.engine.onInternalInput(input)
              }
              break
          }
        })
      })
      this._db1Checkpointer?.maybeFinishReset(this.store.db)
      this.engine.afterCommit?.()
    } catch (err) {
      this._activeTurn = null
      this._fatal(err)
      return
    }
    this._activeTurn = null
    this._syncPublicStatus()

    // Flush side effects strictly AFTER DB1 COMMIT succeeded.
    const frameCache = new Map()
    for (const [to, msg] of turn.frames) {
      if (this._stopped) { break }
      this._sendFrame(to, msg, frameCache)
    }
    if (turn.fatalError) {
      // C-11 + M-3: Transition stopped/repairNeeded state BEFORE dispatching warns, clientReplies,
      // and final sync events so listeners never observe stale isOpen=true / repairNeeded=false.
      const fatalErr = this._stopFatal(turn.fatalError)
      for (const warnErr of turn.warns) {
        this._emitSafe('warn', warnErr)
      }
      for (const [clientId, err, payload] of turn.clientReplies) {
        this._settleClient(clientId, err, payload)
      }
      for (const [type, payload] of turn.events) {
        this._dispatchEvent(type, payload)
      }
      if (fatalErr) { this._emitSafe('error', fatalErr) }
      return
    }
    for (const warnErr of turn.warns) {
      this._emitSafe('warn', warnErr)
    }
    for (const [clientId, err, payload] of turn.clientReplies) {
      this._settleClient(clientId, err, payload)
    }
    for (const [type, payload] of turn.events) {
      this._dispatchEvent(type, payload)
    }
    for (const task of turn.applyTasks) {
      if (this._stopped) { break }
      this._launchApply(task)
    }
    for (const fn of turn.asyncTasks) {
      if (this._stopped) { break }
      this._launchAsync(fn)
    }
  }

  _dispatchEvent(type, payload) {
    if (type === 'change') {
      this._syncPublicStatus()
      this._emitSafe('change', payload)
    } else if (type === 'sync') {
      this._emitSafe('sync', {
        ...payload,
        outcomes: payload.outcomes === null ? null : wireToPublicOutcomes(payload.outcomes),
      })
    } else {
      this._emitSafe(type, payload)
    }
  }

  _launchApply(task) {
    let settled = false
    let timer = null
    const finish = (err, result) => {
      if (settled) { return }
      settled = true
      if (timer !== null) { clearTimeout(timer); timer = null }
      this._applyTimers.delete(task.cid)
      if (this._stopped) { return }
      this._enqueue({ type: 'apply_done', cid: task.cid, err, result })
    }
    if (this.applyTimeout !== null) {
      timer = setTimeout(() => {
        finish(new Err.ErrorWithCode('apply execution timeout', Err.APPLY_TIMEOUT), null)
      }, this.applyTimeout)
      this._applyTimers.set(task.cid, timer)
    }
    const work = this.applyRunner.execute(task).then(
      (result) => finish(null, result),
      (err) => finish(err, null),
    )
    this._trackBg(work)
  }

  _launchAsync(fn) {
    const work = Promise.resolve().then(fn).catch((err) => {
      if (!this._stopped) { this._fatal(err) }
    })
    this._trackBg(work)
  }

  _trackBg(promise) {
    this._bgPromises.add(promise)
    promise.finally(() => this._bgPromises.delete(promise))
  }

  // --- Network Ingress ---
  onReceive(frame) {
    if (this._repairTarget !== null) {
      this._repairTarget.receive(frame)
      return
    }
    if (this._stopped || !this._open) { return }
    let msg
    try {
      msg = C.decodeSignedFrame(frame, this.pubKeys)
    } catch (err) {
      this._emitSafe('warn', Err.wrapError(err, null, 'cluster frame: '))
      return
    }
    // S-14.2: Decode signed frame once and let RepairInstalled consume its own ack/err before cluster dispatch.
    if (this._repairInstalled?.handleMessage(msg)) {
      return
    }
    this._enqueue({ type: 'cluster_message', msg })
  }

  // --- Client APIs ---
  _settleClient(clientId, err, payload) {
    const entry = this._clients.get(clientId)
    if (!entry) { return }
    this._clients.delete(clientId)
    if (entry.timer !== null) { clearTimeout(entry.timer) }
    if (err) { entry.reject(Err.wrapError(err)) }
    else { entry.resolve(payload) }
  }

  _clientCall(type, fields = {}) {
    if (!this.isOpen) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._clients.size >= this.maxInbox || this._queue.length >= this.maxInbox) {
      return Promise.reject(new Err.ErrorWithCode('node command capacity exhausted', Err.SEND_ERROR))
    }
    const clientId = this._nextClientId
    this._nextClientId = clientId === util.MAX_UINT64 ? 1n : clientId + 1n
    return new Promise((resolve, reject) => {
      let timer = null
      if (type === 'append') {
        timer = setTimeout(() => {
          this._settleClient(clientId, new Err.ErrorWithCode('append timeout', Err.APPEND_TIMEOUT), null)
          // F-13: Drop unproposed queued command on leader so timed-out calls don't execute later.
          if (this.isOpen) { this._enqueue({ type: 'cancel_append', clientId }) }
        }, this.opts.appendTimeout)
      }
      this._clients.set(clientId, { resolve, reject, timer })
      this._enqueue({ type, clientId, ...fields })
    })
  }

  async _appendRaw(items) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    if (this._drainWork !== null) { throw new Err.ErrorWithCode('node draining', Err.DRAINING) }
    if (!Array.isArray(items) || items.length === 0) {
      throw illegal('data must be non-empty array of buffers')
    }
    for (let i = 0; i < items.length; i++) {
      if (!Object.hasOwn(items, i) || !Buffer.isBuffer(items[i])) {
        throw illegal('data must be non-empty array of buffers')
      }
    }
    if (commandBytes(items, this.nodes.length) > wire.maxFrameBytes()) {
      throw illegal('command items exceed frame limit')
    }
    return this._clientCall('append', { items })
  }

  async append(data) {
    if (!Buffer.isBuffer(data)) { throw illegal('data must be buffer') }
    const result = await this._appendRaw([data])
    const [outcome] = wireToPublicOutcomes(result.results)
    if (outcome.status === 'rejected') { throw outcome.reason }
    return [result.cmdSeq, outcome.value]
  }

  async appendBatch(items) {
    const result = await this._appendRaw(items)
    return [result.cmdSeq, wireToPublicOutcomes(result.results)]
  }

  async appendWithProof(data) {
    if (!Buffer.isBuffer(data)) { throw illegal('data must be buffer') }
    const result = await this._appendRaw([data])
    const [outcome] = wireToPublicOutcomes(result.results)
    if (outcome.status === 'rejected') { throw outcome.reason }
    return [result.cmdSeq, outcome.value, result.syncQc]
  }

  async appendBatchWithProof(items) {
    const result = await this._appendRaw(items)
    return [result.cmdSeq, wireToPublicOutcomes(result.results), result.syncQc]
  }

  drainCmd() {
    if (this._drainWork !== null) { return this._drainWork }
    if (!this.isOpen) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    this._drainWork = this._clientCall('drain').then(() => {})
    return this._drainWork
  }

  awaitEvent(type, matches = () => true) {
    const isClose = type === 'close'
    if (!isClose && !this.isOpen) {
      return Promise.reject(this._shutdownError ?? nodeClosed())
    }
    const waiters = isClose ? this._closeWaiters : this._eventWaiters
    if (waiters.size >= this.maxWaiters) {
      return Promise.reject(new Err.ErrorWithCode('node waiter capacity exhausted', Err.SEND_ERROR))
    }
    const wait = util.oneShot()
    const finish = (settle, value) => {
      if (!settle(value)) { return }
      this.removeListener(type, listener)
      waiters.delete(fail)
    }
    const fail = (err) => finish(wait.reject, err)
    const listener = (value) => {
      try {
        if (matches(value)) { finish(wait.resolve, value) }
      } catch (err) { fail(err) }
    }
    waiters.add(fail)
    this.on(type, listener)
    if (isClose && this._closed) { listener() }
    else if (isClose && this._closeWork !== null) { this._closeWork.catch(fail) }
    return wait.promise
  }

  async awaitLeader(commit = false) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    const ready = () => (this.state === LEADER ||
      (this.state === REPLICA && this.leader !== null)) &&
      (!commit || this.commitView === this.view)
    if (ready()) { return }
    await this.awaitEvent('change', ready)
  }

  // --- Repair Hooks ---
  async prepareAutoRepair() {
    if (!this.repairNeeded || this.opts.repairPages === 0) { return null }
    const context = { id: this.id, reason: this._repairReason }
    if (this._beforeRepair !== undefined) {
      const allowed = await this._beforeRepair(context)
      if (typeof allowed !== 'boolean') { throw illegal('beforeRepair must return a boolean') }
      if (!allowed) { return null }
    }
    return {
      ...context,
      databasePath: this.databasePath,
      repairPages: this.opts.repairPages,
      repairTimeout: this.opts.repairTimeout,
      rpcTimeout: this.opts.rpcTimeout,
      retryMs: this.opts.retryMs,
      deadline: Date.now() + this.opts.repairTimeout,
    }
  }

  repair(context) {
    if (this._repairWork !== null) { return this._repairWork }
    if (this._opening || this._open || this._stopped || context?.id !== this.id) {
      return Promise.reject(new Err.ErrorWithCode('repair requires a fresh MonsterNode for the same id', Err.MONSTER_ILLEGAL))
    }
    // S-14.5: Validate repair context fields up front.
    if (typeof context.databasePath !== 'string' || context.databasePath.length === 0 ||
        context.databasePath === ':memory:' ||
        !Number.isSafeInteger(context.repairPages) || context.repairPages < 1 ||
        typeof context.deadline !== 'number' || !Number.isFinite(context.deadline)) {
      return Promise.reject(new Err.ErrorWithCode('repair context has illegal databasePath, repairPages, or deadline', Err.ARGUMENT_ILLEGAL))
    }
    if (!this._repairTargetClass) {
      return Promise.reject(new Err.ErrorWithCode('RepairTarget not registered', Err.MONSTER_ILLEGAL))
    }
    this._repairReason = context.reason ?? null
    const target = new this._repairTargetClass(this, context)
    this._repairTarget = target
    this._repairWork = target.run().then((session) => {
      this._repairSession = session
      this._repairReason = null
      this._firstEver = false
    }).finally(() => {
      target.close()
      if (this._repairTarget === target) { this._repairTarget = null }
    })
    this._trackBg(this._repairWork.catch(noop))
    return this._repairWork
  }

  // --- Shutdown ---
  _stop(err) {
    if (this._stopped) { return }
    this._stopped = true
    this._open = false
    this._opening = false
    this._shutdownError = err
    clearTimeout(this._tickTimer)
    this._tickTimer = null
    this._tickQueued = false
    for (const timer of this._applyTimers.values()) { clearTimeout(timer) }
    this._applyTimers.clear()
    this._internalQueue.length = 0
    this._queue.length = 0
    this._repairTarget?.close(err)
    this._repairInstalled?.close()
    this._repairInstalled = null
    this.engine?.stop()
    this.applyRunner?.stop()
    this._db1Checkpointer?.stop()
    for (const clientId of [...this._clients.keys()]) {
      this._settleClient(clientId, err, null)
    }
    for (const fail of [...this._eventWaiters]) { fail(err) }
  }

  stop() {
    if (!this._stopped) { this._stop(nodeClosed()) }
  }

  _stopFatal(error) {
    const wrapped = Err.wrapError(error)
    const err = Err.isCorruptionError(wrapped)
      ? Err.wrapError(wrapped, Err.REPAIR_CORRUPT)
      : wrapped
    // F-03: On asymmetric UpRight tiers (b > c), transient NoQuorumProof leaves DB1 repair_state = 0;
    // keep node.repairNeeded = false so Supervisor restarts intact nodes instead of trapping them in RepairTarget!
    const isTransientNoQuorum = err.code === Err.REPAIR_NO_QUORUM &&
      this.engine && this.engine.repairState === Err.REPAIR_NONE
    if (REPAIR_CODES.has(err.code) && !isTransientNoQuorum && this._repairReason === null) {
      this._repairReason = err
    }
    if (this._stopped) { return null }
    // C-7: Best-effort persist REPAIR_CORRUPT to DB1 when halting on corruption outside a rolled-back turn
    // (e.g., _onCatchupReq LOG_CORRUPT) so restarting the process still forces online repair.
    if (err.code === Err.REPAIR_CORRUPT && this.store?.isOpen && !this.store.db?.isTransaction) {
      try {
        this.store.inTransaction(() => {
          this.store.updateMeta({ repair_state: Err.REPAIR_CORRUPT, pending_cmd_seq: null })
        })
      } catch {}
    }
    this._stop(err)
    return err
  }

  _fatal(error) {
    const err = this._stopFatal(error)
    if (err) { this._emitSafe('error', err) }
  }

  close() {
    if (this._closeWork !== null) { return this._closeWork }
    const err = this._shutdownError ?? nodeClosed()
    this._stop(err)
    this._closeWork = Promise.resolve().then(async () => {
      await Promise.allSettled([...this._bgPromises])
      const errors = []
      if (this._db1Checkpointer) {
        const cp = this._db1Checkpointer
        this._db1Checkpointer = null
        try { await cp.close() } catch (e) { errors.push(e) }
      }
      if (this.applyRunner) {
        const ar = this.applyRunner
        this.applyRunner = null
        try { await ar.close() } catch (e) { errors.push(e) }
      }
      if (this.store) {
        const st = this.store
        this.store = null
        try { st.close() } catch (e) { errors.push(e) }
      }
      this._closed = true
      if (errors.length > 0) {
        const closeErr = Err.wrapError(errors[0])
        this._emitSafe('error', closeErr)
        for (const fail of [...this._closeWaiters]) { fail(closeErr) }
        throw closeErr
      }
      this._emitSafe('close')
    })
    this._closeWork.catch(noop)
    return this._closeWork
  }
}

export {
  MonsterNode,
  registerRepairLayer,
  countDatabaseFiles,
  hasRepairMarker,
}
