import { EventEmitter } from 'node:events'
import fs from 'node:fs'
import * as Err from './error.js'
import { isCid } from './util.js'
import * as utilm from './utilm.js'
import { ProtocolStore } from './storage.js'
import { Executor } from './executor.js'
import { ProcStartup } from './startup.js'
import * as wire from './wire.js'
import { RepairDb1 } from './repair/repair-db1.js'
import { Db1Scrubber } from './repair/scrub-db1.js'
import * as sql from './utils.js'
import { WalCheckpointer } from './wal/checkpoint.js'

class MonsterProc extends EventEmitter {
  constructor(role, id, nodes, localSend, databasePath, opts={}) {
    super()
    opts = typeof opts === 'function' ? opts() : opts
    if (typeof id !== 'string' || id.length === 0) {
      throw new Err.ErrorWithCode('id must be non-empty string', Err.ARGUMENT_ILLEGAL)
    }
    if (!Array.isArray(nodes) || !nodes.every((node) =>
      typeof node === 'string' && node.length > 0)) {
      throw new Err.ErrorWithCode('nodes must be non-empty string array', Err.ARGUMENT_ILLEGAL)
    }
    if (!nodes.includes(id) || new Set(nodes).size < 3) {
      throw new Err.ErrorWithCode('nodes must contain at least 3 ids including its id', Err.ARGUMENT_ILLEGAL)
    }
    if (nodes.some((node) => ['procA', 'procB', 'apply', 'gate'].includes(node))) {
      throw new Err.ErrorWithCode('node ids must not name local destinations', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof localSend !== 'function') {
      throw new Err.ErrorWithCode('localSend must be a function', Err.ARGUMENT_ILLEGAL)
    }
    this.localTimeout = opts.localTimeout ?? 1_000
    if (!Number.isSafeInteger(this.localTimeout) || this.localTimeout < 1) {
      throw new Err.ErrorWithCode('localTimeout must be a positive safe integer', Err.ARGUMENT_ILLEGAL)
    }
    this.role = role
    this.id = id
    this.nodes = [...new Set(nodes)].sort()
    this.tickCount = 0n
    this.store = new ProtocolStore(role, databasePath, opts)
    this.executor = new Executor()
    this.engine = null
    this.random = null
    this._localSend = localSend
    this._startup = new ProcStartup(this, databasePath, opts)
    this._maxTimeStep = Math.max(10 * this._startup.opts.electionTimeout, 2 * this.localTimeout)
    this._outputs = null
    this._localEvents = null
    this._watchdog = null
    this._stopped = false
    this._fenced = false
    this._closeError = null
    this._fatalError = null
    this._checkpointer = null
    this._repair1 = new RepairDb1(this)
    this._db1Scrubber = null
    this._db1ScrubTimer = null
    this._db1ScrubRunning = false
    this._db1ScrubCmdCount = 0n
  }

  _stopDb1Scrub() {
    clearTimeout(this._db1ScrubTimer)
    this._db1ScrubTimer = null
    this._db1ScrubRunning = false
    this._db1Scrubber?.close()
    this._db1Scrubber = null
  }

  _scheduleDb1ScrubTimer() {
    clearTimeout(this._db1ScrubTimer)
    this._db1ScrubTimer = null
    const scrub = this.engine?.scrub
    if (this._stopped || this._fenced || this.engine?.draining ||
        this.engine?.repairState !== Err.REPAIR_NONE ||
        !scrub || !this._db1Scrubber || scrub.intervalMs === null) { return }
    this._db1ScrubTimer = setTimeout(() => {
      this._db1ScrubTimer = null
      this._scheduleDb1ScrubStep()
    }, scrub.intervalMs)
  }

  _noteDb1ScrubCmd() {
    const scrub = this.engine?.scrub
    if (!scrub || scrub.intervalCmd === null || !this._db1Scrubber) { return }
    this._db1ScrubCmdCount++
    if (this._db1ScrubCmdCount >= scrub.intervalCmd) {
      this._scheduleDb1ScrubStep()
    }
  }

  _scheduleDb1ScrubStep() {
    const scrub = this.engine?.scrub
    if (this._stopped || this._fenced || this.engine?.draining ||
        this.engine?.repairState !== Err.REPAIR_NONE ||
        !scrub || !this._db1Scrubber || this._db1ScrubRunning) { return }
    const db2Pages = Math.max(1, this.engine.scrubPageCount || 1)
    const db2Steps = Math.max(1, Math.ceil(db2Pages / scrub.pages))
    const db1RowCount = (this.engine.appliedSeq >= 0n && this.log.begin >= 0n &&
        this.engine.appliedSeq >= this.log.begin)
      ? Number(this.engine.appliedSeq - this.log.begin + 1n)
      : 0
    const maxRows = Math.max(1, Math.min(this.engine.opts.rpcMax, Math.ceil(db1RowCount / db2Steps)))
    const maxBytes = Math.min(this.engine.opts.rpcMaxBytes, Math.max(256 * 1024, scrub.pages * 4096))
    this._db1ScrubCmdCount = 0n
    this._db1ScrubRunning = true
    const scrubber = this._db1Scrubber
    setImmediate(() => {
      if (this._stopped || this._fenced || scrubber.closed || this._db1Scrubber !== scrubber) {
        this._db1ScrubRunning = false
        return
      }
      try {
        scrubber.step({ maxRows, maxBytes })
        this._db1ScrubRunning = false
        this._scheduleDb1ScrubTimer()
      } catch (err) {
        this._db1ScrubRunning = false
        if (this._stopped || this._fenced || scrubber.closed) { return }
        const wrapped = Err.wrapError(err)
        const sqlBase = wrapped.sqlCode !== null ? (wrapped.sqlCode & 0xff) : null
        if (sqlBase === 5 || sqlBase === 6) {
          this._scheduleDb1ScrubTimer()
          return
        }
        if (wrapped.code === Err.GENERATION_DIFF) {
          this._stopDb1Scrub()
          return
        }
        if (Err.isCorruptionError(wrapped)) {
          const repairErr = Err.wrapError(wrapped, Err.REPAIR_CORRUPT)
          try { fs.writeFileSync(`${this.store.paths[this.role]}.corrupt`, '') } catch { }
          this._sendBestEffort({ type: 'db1_scrub_error', error: wire.errorToWire(repairErr) })
          this._fatal(repairErr)
          return
        }
        this._fatal(wrapped)
      }
    })
  }

  get isOpen() { return this._startup === null && !this._stopped }
  get log() { return this.store.log }
  get db() { return this.store.db }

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

  _fatal(err, reply = null) {
    if (this._stopped) { return }
    err = Err.wrapError(err)
    this._fatalError = err
    try { this._close(err, reply) } catch { }
  }

  _send(message) {
    try {
      const work = this._localSend('gate', wire.encodeFrame(message))
      Promise.resolve(work).catch((err) => {
        this._fatal(Err.wrapError(err, Err.SEND_ERROR, 'Proc send '))
      })
    } catch (err) {
      this._fatal(Err.wrapError(err, Err.SEND_ERROR, 'Proc send '))
    }
  }

  _sendBestEffort(message) {
    try {
      const work = this._localSend('gate', wire.encodeFrame(message))
      Promise.resolve(work).catch(() => {})
    } catch { }
  }

  _ack(message, fields={}) {
    this._send({ type: 'ack', cid: message.cid, ...fields })
  }

  _armWatchdog() {
    clearTimeout(this._watchdog)
    this._watchdog = setTimeout(() => {
      this._watchdog = null
      this._fatal(new Err.ErrorWithCode('Gate communication timeout', Err.LOCAL_TIMEOUT))
    }, this.localTimeout)
  }

  queueLocalEvent(type, error) {
    if (this._localEvents === null) {
      throw new Err.ErrorWithCode('Proc local event is outside its input', Err.MONSTER_ILLEGAL)
    }
    this._localEvents.push({ type, error })
  }

  output(to, message) {
    if (this._outputs === null || !this.executor.running || !this.db?.isTransaction) {
      throw new Err.ErrorWithCode('Proc output is outside its input', Err.MONSTER_ILLEGAL)
    }
    const payload = wire.encodePayload({ to, message })
    if (this.role === 'procA') {
      this._outputs.push(payload)
    } else {
      this._outputs.push(wire.checksum(payload))
    }
  }

  close() { this._close() }

  _close(error = null, reply = null) {
    if (this._stopped) {
      if (this._closeError !== null) { throw this._closeError }
      return
    }
    this._stopped = true
    clearTimeout(this._watchdog)
    this._watchdog = null
    this._outputs = null
    this._localEvents = null
    this._checkpointer?.stopSync()
    this._checkpointer = null
    this._stopDb1Scrub()
    const failures = []
    try { this._repair1.close() } catch (err) { failures.push(Err.wrapError(err)) }
    try {
      this.engine?.stop()
    } catch (err) {
      failures.push(Err.wrapError(err))
    }
    this.executor.clear()
    try {
      this.store.close()
    } catch (err) {
      failures.push(Err.wrapError(err))
    }
    this._closeError = failures[0] ?? null
    // Send best-effort fatal ERR after closing storage and before local error
    // listeners run (a child owner may exit synchronously inside an error listener).
    if (reply !== null) { this._sendBestEffort(reply) }
    if (error !== null) { this._emitSafe('error', error) }
    for (const failure of failures) { this._emitSafe('error', failure) }
    if (this._closeError !== null) { throw this._closeError }
    this._emitSafe('close')
  }

  _input(message, parsed) {
    if (message.tickCount !== this.tickCount + 1n || !(message.timems >= this.executor.timems)) {
      throw new Err.ErrorWithCode('Proc input order is illegal', Err.MONSTER_ILLEGAL)
    }
    if (this.tickCount >= 1n && !(message.timems - this.executor.timems <= this._maxTimeStep)) {
      throw new Err.ErrorWithCode('Proc clock step exceeded bound', Err.MONSTER_ILLEGAL)
    }
    this.tickCount = message.tickCount
    this.engine.tickCount = message.tickCount
    this._outputs = []
    this._localEvents = []
    this.store.dirty = false
    this.log.dirty = false
    this.db.exec('BEGIN IMMEDIATE')
    this.store.checkGeneration()
    let repairError = null
    this.executor.run(message.timems, () => {
      switch (message.type) {
        case 'start': this.engine.start(parsed.pageCount); break
        case 'cluster_message':
          if (parsed.warning) { this.engine.warn(parsed.warning) }
          else { this.engine.receive(parsed.clusterMessage.from, parsed.clusterMessage) }
          break
        case 'append': this.engine.submit(message.clientId, message.items); break
        case 'drain': this.engine.drain(message.clientId); break
        case 'apply_result': this.engine.receiveApply(parsed.applyReply); break
        case 'apply_commit_result': this.engine.receiveApplyCommit(parsed.applyReply); break
        case 'apply_rollback_result': this.engine.receiveApplyRollback(parsed.applyReply); break
        case 'repair_db2_pin_result': this.engine.receiveRepairDb2PinResult(parsed.repairReply); break
        case 'repair_db2_inventory_result': this.engine.receiveRepairDb2InventoryResult(parsed.repairReply); break
        case 'repair_db2_read_result': this.engine.receiveRepairDb2ReadResult(parsed.repairReply); break
        case 'repair_db2_release_result': this.engine.receiveRepairDb2ReleaseResult(parsed.repairReply); break
        case 'tick': break
      }
    }, () => {
      this.engine.change()
      const error = this.engine.fatalError
      if (error?.code === Err.REPAIR_OUTSIDE || error?.code === Err.REPAIR_NO_QUORUM ||
          error?.code === Err.REPAIR_NO_REPL) {
        repairError = error
        this.output('gate', { type: 'fence', code: error.code })
      }
    })
    if (this.store.dirty || this.log.dirty) {
      sql.bumpRev(this.db)
      this.store.dirty = false
      this.log.dirty = false
    }
    this.db.exec('COMMIT')
    if (!this.engine.fatalError) {
      this._checkpointer?.maybeFinishReset(this.db)
    }
    this.engine.afterCommit?.()
    const outputs = this._outputs
    const localEvents = this._localEvents
    const tickCount = this.tickCount
    const fatalError = this.engine.fatalError
    this._outputs = null
    this._localEvents = null
    if (fatalError && repairError === null) {
      let err = Err.wrapError(fatalError)
      if (Err.isCorruptionError(err)) { err = Err.wrapError(err, Err.REPAIR_CORRUPT) }
      const reply = isCid(message?.cid)
        ? { type: 'err', cid: message.cid, ...wire.errorToWire(err, false) } : null
      this._fatal(err, reply)
      return
    }
    if (repairError !== null) {
      // Remain alive for Gate's two-Proc agreement and Supervisor cleanup.
      this._fenced = true
      this._stopDb1Scrub()
      try { this.engine.stop() } catch (err) {
        localEvents.push({ type: 'error', error: Err.wrapError(err) })
      }
      this.executor.clear()
    }
    // Complete startup after commit, before synchronous ACK delivery can reenter.
    if (message.type === 'start') {
      this._startup = null
      if (!this._stopped && !this._fenced) {
        this._checkpointer = new WalCheckpointer(this.store.paths[this.role], {
          onError: (err) => this._fatal(err),
        })
        if (this.engine.scrub !== null && this.engine.repairState === Err.REPAIR_NONE) {
          this._db1Scrubber = new Db1Scrubber(this.store.paths[this.role], {
            expectedGeneration: this.store._generation,
          })
          this._scheduleDb1ScrubTimer()
        }
      }
    }
    this._armWatchdog()
    // After commit, attempt the completion ACK before running local listeners,
    // which may throw or close Proc.
    this._ack(message, { tickCount, outputs })
    for (const { type, error } of localEvents) { this._emitSafe(type, error) }
    if (repairError !== null) { this._emitSafe('error', repairError) }
  }

  onReceive(frame, from) {
    if (from !== 'gate') {
      if (this._stopped) { return }
      this._emitSafe('warn', new Err.ErrorWithCode(
        `Proc sender ${from} is illegal, expected gate`, Err.RPC_ILLEGAL,
      ))
      return
    }
    let message = null
    try {
      message = wire.decodeFrame(frame)
      if (message?.type === 'close' && isCid(message.cid)) {
        try {
          this.close()
          this._ack(message)
        } catch (err) {
          this._send({ type: 'err', cid: message.cid, ...wire.errorToWire(err) })
        }
        return
      }
      if (this._stopped || this._fenced) { return }
      const parsed = utilm.parseProcRequest(message, this.id, this.nodes)
      if (this._startup !== null) {
        this._startup.receive(parsed)
      } else {
        if (!utilm.isInputType(message.type) || message.type === 'start') {
          throw new Err.ErrorWithCode('Proc startup is complete', Err.MONSTER_ILLEGAL)
        }
        this._input(message, parsed)
      }
    } catch (err) {
      if (this._stopped) { return }
      err = Err.wrapError(err)
      this._outputs = null
      this._localEvents = null
      const startupDb = this._startup !== null &&
        ['open', 'capture', 'adopt', 'reconcile'].includes(message?.type)
      if (startupDb ? Err.isStartupCorruptionError(err) : Err.isCorruptionError(err)) {
        err = Err.wrapError(err, Err.REPAIR_CORRUPT)
      }
      const reply = isCid(message?.cid)
        ? { type: 'err', cid: message.cid, ...wire.errorToWire(err, false) } : null
      this._fatal(err, reply)
    }
  }
}

export { MonsterProc }
