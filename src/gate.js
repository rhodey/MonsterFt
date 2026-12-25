import fs from 'node:fs'
import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import * as wire from './wire.js'
import * as utilm from './utilm.js'
import { oneShot, envPositiveInt, envFlag, MAX_UINT64 } from './util.js'
import { FOLLOWER, LEADER } from './raft.js'
import { databasePaths } from './storage.js'
import { RepairTarget, RepairInstalled } from './repair/repair-target.js'
import { readRepairMarker } from './repair/repair-pages.js'
import * as utilr from './repair/utilr.js'

const PROCS = ['procA', 'procB', 'procC']
const COMPONENTS = [...PROCS, 'apply']
const DEFAULT_MAX_INBOX = 1_024
const noop = () => {}
const nodeClosed = () => new Err.ErrorWithCode('node not open', Err.NODE_NOT_OPEN)
const illegal = (message) => new Err.ErrorWithCode(message, Err.ARGUMENT_ILLEGAL)
const rpcIllegal = (message) => new Err.ErrorWithCode(message, Err.RPC_ILLEGAL)
const monsterIllegal = (message) => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)

function countDatabaseFiles(databasePath) {
  const paths = databasePaths(databasePath)
  let count = 0
  for (const role of COMPONENTS) {
    try {
      fs.lstatSync(paths[role])
      count++
    } catch (err) {
      if (err.code !== 'ENOENT') { throw Err.wrapError(err, Err.FS_ERROR) }
    }
  }
  return count
}

class Gate extends EventEmitter {
  constructor(id, nodes, send, localSend, opts = {}) {
    super()
    opts = typeof opts === 'function' ? opts() : opts
    if (!opts || typeof opts !== 'object') {
      throw illegal('options must be an object')
    }
    if (typeof id !== 'string' || id.length === 0) {
      throw illegal('id must be non-empty string')
    }
    if (!Array.isArray(nodes) || !nodes.every((node) =>
      typeof node === 'string' && node.length > 0)) {
      throw illegal('nodes must be non-empty string array')
    }
    this.nodes = [...new Set(nodes)].sort()
    if (this.nodes.length < 3 || !this.nodes.includes(id)) {
      throw illegal('nodes must contain at least 3 ids including its id')
    }
    if (this.nodes.some((node) => [...COMPONENTS, 'gate'].includes(node))) {
      throw illegal('node ids must not name local destinations')
    }
    if (typeof send !== 'function' || typeof localSend !== 'function') {
      throw illegal('send and localSend must be functions')
    }
    this.id = id
    this.tickInterval = opts.tickInterval ?? 10
    this.localTimeout = opts.localTimeout ?? 1_000
    this.applyTimeout = opts.applyTimeout ?? null
    this.startupTimeout = opts.startupTimeout ?? null
    this.maxInbox = envPositiveInt('FT_MAX_INBOX', DEFAULT_MAX_INBOX)
    this.maxWaiters = envPositiveInt('FT_MAX_WAITERS', 1_024)
    this._appendTimeout = null
    if (opts.beforeRepair !== undefined && typeof opts.beforeRepair !== 'function') {
      throw illegal('beforeRepair must be a function')
    }
    this._beforeRepair = opts.beforeRepair
    if (opts.firstEver !== undefined && typeof opts.firstEver !== 'boolean') {
      throw illegal('firstEver must be a boolean')
    }
    this._firstEver = opts.firstEver ?? envFlag('FT_FIRST_EVER', false)
    for (const name of ['tickInterval', 'localTimeout', 'applyTimeout', 'startupTimeout']) {
      if ((name === 'applyTimeout' || name === 'startupTimeout') && this[name] === null) { continue }
      if (!Number.isSafeInteger(this[name]) || this[name] < 1) {
        throw illegal(`${name} must be a positive safe integer`)
      }
    }
    this.tickCount = 0n
    this.timems = 0
    this._clockStart = null
    this.state = FOLLOWER
    this.leader = null
    this.term = 0n
    this.seq = -1n
    this.commitSeq = -1n
    this.commitTerm = -1n
    this.followers = []
    this._send = send
    this._localSend = localSend
    this._open = false
    this._opening = false
    this._stopped = false
    this._closed = false
    this._openWork = null
    this._closeWork = null
    this._drainWork = null
    this._shutdownError = null
    this._stoppedWait = oneShot()
    this._requests = new Map()
    this._stoppedRequests = new Map()
    this._repairNotice = null
    this._clients = new Map()
    this._eventWaiters = new Set()
    this._closeWaiters = new Set()
    this._helloDone = new Set()
    this._queue = []
    this._current = null
    this._pumpQueued = false
    this._tickQueued = false
    this._tickTimer = null
    this._seed = null
    this._repairSettings = null
    this._repairReason = null
    this._localRepairCandidate = false
    this._repairTarget = null
    this._repairWork = null
    this._repairInstalled = null
    this._repairSession = null
    this._db1PrepareWork = new Map()
    this._nextCid = 1n
    this._nextClient = 1n
  }

  _nextLocalCid() {
    const cid = this._nextCid
    this._nextCid = cid === MAX_UINT64 ? 1n : cid + 2n
    return cid
  }

  _nextClientId() {
    const id = this._nextClient
    this._nextClient = id === MAX_UINT64 ? 1n : id + 1n
    return id
  }

  get isOpen() { return this._open && !this._stopped }
  get repairNeeded() { return this._repairReason !== null }

  _clearFirstEver() { this._firstEver = false }

  async prepareAutoRepair() {
    if (!this.repairNeeded || this._repairSettings?.repairPages === 0 || !this._repairSettings) {
      return null
    }
    const context = { id: this.id, reason: this._repairReason }
    if (this._beforeRepair !== undefined) {
      const allowed = await this._beforeRepair(context)
      if (typeof allowed !== 'boolean') { throw illegal('beforeRepair must return a boolean') }
      if (!allowed) { return null }
    }
    return { ...context, ...this._repairSettings,
      deadline: Date.now() + this._repairSettings.repairTimeout }
  }

  repair(context) {
    if (this._repairWork !== null) { return this._repairWork }
    if (this._opening || this._open || this._stopped || context?.id !== this.id) {
      return Promise.reject(monsterIllegal('repair requires a fresh Gate for the same node'))
    }
    this._repairSettings = context
    this._repairReason = context.reason
    const target = new RepairTarget(this, context)
    this._repairTarget = target
    this._repairWork = target.run().then((session) => {
      this._repairSession = session
      this._repairReason = null
    }).finally(() => {
      target.close()
      if (this._repairTarget === target) { this._repairTarget = null }
    })
    return this._repairWork
  }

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

  _sendFailure(err) {
    if (this.isOpen) {
      this._emitSafe('warn', Err.wrapError(err, Err.SEND_ERROR, '(send) '))
    }
  }

  _emitEvent(value) {
    utilm.validateEvent(value, this.nodes, this.id)
    const { status, ...message } = value
    for (const key of ['state', 'leader', 'term', 'seq', 'commitSeq', 'commitTerm', 'followers']) {
      this[key] = status[key]
    }
    if (message.type === 'change') {
      this._emitSafe('change', status)
    } else if (message.type === 'commit') {
      this._emitSafe('commit', message.seq)
    } else if (message.type === 'sync') {
      this._emitSafe('sync', {
        ...message,
        outcomes: message.outcomes === null ? null : utilm.outcomesPublic(message.outcomes),
      })
    } else {
      this._emitSafe(message.type, message)
    }
  }

  _clientResult(message) {
    utilm.validateClientAckErr(message)
    const pending = this._clients.get(message.clientId)
    if (!pending) { return }
    if (message.type === 'ack' && pending.type === 'append') {
      utilm.validateCommandResult(message, pending.itemCount)
    }
    const finish = () => {
      if (message.type === 'err') { pending.finish(wire.errorFromWire(message.error ?? message)) }
      else { pending.finish(null, message) }
    }
    // Finish drain after publishing this input's remaining outputs.
    if (pending.type === 'drain' && message.type === 'ack') {
      this._current.afterComplete.push(finish)
    } else { finish() }
  }

  _evictDroppable() {
    const clusterIndex = this._queue.findIndex((entry) => entry.input.type === 'cluster_message')
    if (clusterIndex !== -1) {
      this._queue.splice(clusterIndex, 1)
      return true
    }
    const tickIndex = this._queue.findIndex((entry) => entry.input.type === 'tick')
    if (tickIndex !== -1) {
      this._queue.splice(tickIndex, 1)
      this._tickQueued = false
      return true
    }
    return false
  }

  _enqueue(input) {
    if (this._stopped) { return }
    if (this._queue.length >= this.maxInbox) {
      if (input.type === 'cluster_message') { return }
      if (input.type === 'tick') { this._tickQueued = false; return }
      if (!this._evictDroppable()) {
        this._fatal(new Err.ErrorWithCode('Gate ordered input capacity is exhausted', Err.SEND_ERROR))
        return
      }
    }
    this._queue.push({ input, resolve: noop, reject: noop })
    this._schedulePump()
  }

  _clientApiCall(type, fields = {}) {
    if (!this.isOpen) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._queue.length >= this.maxInbox || this._clients.size >= this.maxInbox) {
      return Promise.reject(new Err.ErrorWithCode('Gate command capacity is exhausted', Err.SEND_ERROR))
    }
    const clientId = this._nextClientId()
    return new Promise((resolve, reject) => {
      if (this._clients.has(clientId)) {
        reject(monsterIllegal('duplicate client id'))
        return
      }
      let timer = null
      const finish = (err, result) => {
        if (!this._clients.delete(clientId)) { return }
        clearTimeout(timer)
        err ? reject(err) : resolve(result)
      }
      this._clients.set(clientId, { finish, type, itemCount: fields.items?.length })
      if (type === 'append') {
        timer = setTimeout(() => finish(new Err.ErrorWithCode('append timeout', Err.APPEND_TIMEOUT)),
          this._appendTimeout)
      }
      this._enqueue({ type, clientId, ...fields })
    })
  }

  async append(data) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    if (this._drainWork !== null) { throw new Err.ErrorWithCode('node draining', Err.DRAINING) }
    if (!Buffer.isBuffer(data)) { throw illegal('data must be buffer') }
    if (utilm.commandBytes([data], this.nodes) > wire.maxFrameBytes()) {
      throw illegal('command items are illegal')
    }
    const result = await this._clientApiCall('append', { items: [data] })
    const [outcome] = utilm.outcomesPublic(result.results)
    if (outcome.status === 'rejected') { throw outcome.reason }
    return [result.cmdSeq, outcome.value]
  }

  async appendBatch(items) {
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
    if (utilm.commandBytes(items, this.nodes) > wire.maxFrameBytes()) {
      throw illegal('command items are illegal')
    }
    const result = await this._clientApiCall('append', { items })
    return [result.cmdSeq, utilm.outcomesPublic(result.results)]
  }

  awaitEvent(type, matches = () => true) {
    const isClose = type === 'close'
    if (!isClose && !this.isOpen) {
      return Promise.reject(this._shutdownError ?? nodeClosed())
    }
    const waiters = isClose ? this._closeWaiters : this._eventWaiters
    if (waiters.size >= this.maxWaiters) {
      return Promise.reject(new Err.ErrorWithCode('Gate waiter capacity is exhausted', Err.SEND_ERROR))
    }
    const wait = oneShot()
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
    try {
      waiters.add(fail)
      this.on(type, listener)
      if (isClose && this._closed) { listener() }
      else if (isClose && this._closeWork !== null) { this._closeWork.catch(fail) }
    } catch (err) {
      waiters.delete(fail)
      wait.reject(err)
    }
    return wait.promise
  }

  async awaitLeader(commit = false) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    const ready = () => (this.state === LEADER ||
      (this.state === FOLLOWER && this.leader !== null)) &&
      (!commit || this.commitTerm === this.term)
    if (ready()) { return }
    await this.awaitEvent('change', ready)
  }

  _waitRepairNotice(timeoutMs = 25) {
    if (this._repairReason !== null || this._stoppedRequests.size === 0) {
      return Promise.resolve()
    }
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer)
        if (this._repairNotice === done) { this._repairNotice = null }
        resolve()
      }
      const timer = setTimeout(done, timeoutMs)
      this._repairNotice = done
    })
  }

  _stop(err) {
    const wasOpen = this._open && !this._opening
    this._stopped = true
    this._open = false
    this._opening = false
    this._shutdownError = err
    this._stoppedWait.resolve(err)
    this._repairTarget?.close(err)
    this._repairInstalled?.close()
    this._repairInstalled = null
    this._db1PrepareWork.clear()
    clearTimeout(this._tickTimer)
    this._tickTimer = null
    if (this._repairReason === null) {
      for (const [key, request] of this._requests) {
        if (request.message.type !== 'close') {
          this._stoppedRequests.set(key, { message: request.message, wasOpen })
        }
      }
    }
    for (const request of [...this._requests.values()]) { request.finish(err) }
    for (const pending of [...this._clients.values()]) { pending.finish(err) }
    for (const fail of [...this._eventWaiters]) { fail(err) }
    for (const work of this._queue.splice(0)) { work.reject(err) }
  }

  stop() {
    if (!this._stopped) { this._stop(nodeClosed()) }
  }

  _fatal(error) {
    if (this._stopped) { return }
    const err = Err.wrapError(error)
    if ([Err.REPAIR_OUTSIDE, Err.REPAIR_NO_QUORUM, Err.REPAIR_NO_REPL, Err.REPAIR_CORRUPT].includes(err.code)) {
      this._repairReason = err
    }
    this._stop(err)
    this._emitSafe('error', err)
  }

  _request(to, message, timeout = this.localTimeout, frame = null) {
    if (this._stopped && message.type !== 'close') {
      return Promise.reject(this._shutdownError ?? nodeClosed())
    }
    const cid = message.cid ?? this._nextLocalCid()
    message = { ...message, cid }
    const key = `${to}:${cid}`
    return new Promise((resolve, reject) => {
      if (this._requests.has(key)) {
        reject(monsterIllegal('duplicate local request cid'))
        return
      }
      const finish = (err, reply) => {
        const request = this._requests.get(key)
        if (request?.finish !== finish) { return }
        this._requests.delete(key)
        clearTimeout(request.timer)
        err ? reject(err) : resolve(reply)
      }
      const code = message.type === 'execute' ? Err.APPLY_TIMEOUT : Err.LOCAL_TIMEOUT
      const timer = setTimeout(() => finish(new Err.ErrorWithCode(
        `${to} ${message.type} timeout`, code,
      )), timeout)
      this._requests.set(key, { finish, timer, message })
      try {
        const sent = this._localSend(to, frame ?? wire.encodeFrame(message))
        Promise.resolve(sent).catch((err) => finish(Err.wrapError(
          err, Err.SEND_ERROR, '(localSend) ',
        )))
      } catch (err) {
        finish(Err.wrapError(err, Err.SEND_ERROR, '(localSend) '))
      }
    })
  }

  _startupRequest(type, components = PROCS, timeout = this.localTimeout) {
    return Promise.all(components.map((to) => this._request(to, { type }, timeout)))
  }

  async _hello(to) {
    while (!this._stopped) {
      try {
        const message = { type: 'hello', seed: this._seed }
        const reply = await this._request(to, message)
        this._helloDone.add(to)
        return reply
      } catch (err) {
        if (err.code !== Err.LOCAL_TIMEOUT || this._stopped) { throw err }
      }
    }
    throw this._shutdownError ?? nodeClosed()
  }

  _closeComponents() {
    if (this._closeWork !== null) { return this._closeWork }
    this._stoppedRequests.clear()
    this._repairNotice?.()
    // Publish the promise before synchronous owner listeners can call close again.
    this._closeWork = Promise.resolve().then(async () => {
      if (this._repairWork !== null) { await this._repairWork.catch(noop) }
      const results = await Promise.allSettled([...this._helloDone].map((to) =>
        this._request(to, { type: 'close' }, this.startupTimeout ?? this.localTimeout)))
      const rejected = results.find((result) => result.status === 'rejected')
      if (rejected) { throw rejected.reason }
      this._closed = true
      this._emitSafe('close')
    }).catch((err) => {
      for (const fail of [...this._closeWaiters]) { fail(err) }
      throw err
    })
    return this._closeWork
  }

  close() {
    this.stop()
    return this._closeComponents()
  }

  drainCmd() {
    if (this._drainWork !== null) { return this._drainWork }
    if (!this.isOpen) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._queue.length >= this.maxInbox || this._clients.size >= this.maxInbox) {
      return Promise.reject(new Err.ErrorWithCode('Gate command capacity is exhausted', Err.SEND_ERROR))
    }
    this._drainWork = this._clientApiCall('drain').then(() => this.close())
    this._drainWork.catch(noop)
    return this._drainWork
  }

  _scheduleTick() {
    if (!this.isOpen) { return }
    this._tickTimer = setTimeout(() => {
      this._tickTimer = null
      if (!this.isOpen) { return }
      if (!this._tickQueued) {
        this._tickQueued = true
        this._enqueue({ type: 'tick' })
      }
      this._scheduleTick()
    }, this.tickInterval)
  }

  _release(payload, hash) {
    const { to, message } = utilm.parseOutput(payload)
    if (to === 'apply') {
      if (message.type.startsWith('repair_')) {
        utilm.validateApplyRequest(message)
        if (message.type === 'repair_db2_release') {
          for (const [cid, work] of this._db1PrepareWork) {
            if (utilr.sameAttempt(work.message.session, message.session)) { this._db1PrepareWork.delete(cid) }
          }
        }
        this._request('apply', message, this.localTimeout,
          wire.framePayload(payload, hash)).then((replyFrame) => {
          if (this._stopped || replyFrame === null) { return }
          this._enqueue({ type: `${message.type}_result`, frame: replyFrame })
        }, (err) => this._fatal(err))
        return
      }
      if (message.type === 'commit' || message.type === 'rollback') {
        utilm.validateApplyTx(message)
        const inputType = message.type === 'commit' ? 'apply_commit_result' : 'apply_rollback_result'
        this._request('apply', message, this.localTimeout,
          wire.framePayload(payload, hash)).then((replyFrame) => {
          if (this._stopped) { return }
          this._enqueue({ type: inputType, frame: replyFrame })
        }, (err) => { if (!this._stopped) { this._fatal(err) } })
        return
      }
      utilm.validateExecute(message)
      if (message.seq > 0n && message.matchIndex.length !== this.nodes.length) {
        throw rpcIllegal('Apply matchIndex has illegal length')
      }
      // The pending request exists before sending, including synchronous transports.
      this._request('apply', message, this.applyTimeout,
        wire.framePayload(payload, hash)).then((replyFrame) => {
        if (this._stopped) { return }
        this._enqueue({ type: 'apply_result', frame: replyFrame })
      }, (err) => this._fatal(err))
    } else if (to === 'gate') {
      if (message.type === 'repair_db1_prepare') {
        utilr.validateRepairProcRequest(message)
        this._db1PrepareWork.set(message.cid, { message, ready: new Set() })
        Promise.all(PROCS.map((role) => this._request(role, message))).catch((err) => this._fatal(err))
      } else if (message.type === 'fence') {
        utilr.validateFence(message)
        throw new Err.ErrorWithCode('repair required', message.code)
      } else if (message.type === 'ack' || message.type === 'err') { this._clientResult(message) }
      else { this._emitEvent(message) }
    } else if (this.nodes.includes(to) && to !== this.id) {
      try {
        const sent = this._send(to, wire.framePayload(payload, hash))
        Promise.resolve(sent).catch((err) => this._sendFailure(err))
      } catch (err) {
        this._sendFailure(err)
      }
    } else {
      throw rpcIllegal('output has invalid destination')
    }
  }

  _receiveRepairDb1Prepare(from, message) {
    utilr.validateRepairProcResult(message)
    const work = this._db1PrepareWork.get(message.cid)
    if (!work) { return }
    if (!utilr.sameSession(message.session, work.message.session)) {
      throw new Err.ErrorWithCode('DB1 preparation session disagrees', Err.LOCAL_DISAGREE)
    }
    work.ready.add(from)
    if (work.ready.size !== PROCS.length) { return }
    this._db1PrepareWork.delete(message.cid)
    this._enqueue({ type: 'repair_db1_prepare_finish', reply: {
      cid: work.message.cid, session: work.message.session,
    } })
  }

  async _runInput(input) {
    let frame
    try { frame = wire.encodeFrame(input) }
    catch (err) { throw Err.wrapError(err, Err.SEND_ERROR, '(localSend) ') }
    try {
      const [a, b, c] = await Promise.all(PROCS.map((to) =>
        this._request(to, input, this.localTimeout, frame)))
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      if (a.outputs.length !== b.outputs.length || a.outputs.length !== c.outputs.length) {
        throw new Err.ErrorWithCode('Proc outputs disagree', Err.LOCAL_DISAGREE)
      }
      // Check the complete list before releasing any output. The outgoing
      // checksum comes only from B and C, never from Gate's comparison hash.
      const hashes = a.outputs.map((payload, i) => {
        const hash = Buffer.concat([b.outputs[i], c.outputs[i]])
        if (!wire.checksum(payload).equals(hash)) {
          throw new Err.ErrorWithCode('Proc outputs disagree', Err.LOCAL_DISAGREE)
        }
        return hash
      })
      for (let i = 0; i < a.outputs.length; i += 1) {
        if (this._stopped) { break }
        this._release(a.outputs[i], hashes[i])
      }
    } catch (err) {
      this._fatal(err)
      throw err
    }
  }

  _nextTimems() {
    const nowNs = process.hrtime.bigint()
    if (this._clockStart === null) {
      if (this.tickCount !== 1n) { throw monsterIllegal('Gate monotonic clock start is missing') }
      this._clockStart = nowNs
    }
    const elapsedNs = nowNs - this._clockStart
    if (elapsedNs < 0n) { throw monsterIllegal('Gate monotonic clock regressed') }
    const now = Number(elapsedNs / 1_000_000n)
    if (!Number.isSafeInteger(this.timems) || this.timems < 0 ||
        !Number.isSafeInteger(now) || now < this.timems) {
      throw monsterIllegal('Gate monotonic clock regressed')
    }
    const maxStep = Math.max(10 * this._appendTimeout, 2 * this.localTimeout)
    if (this.tickCount > 1n && !(now - this.timems <= maxStep)) {
      throw monsterIllegal('Gate clock step exceeded bound')
    }
    this.timems = now
    return now
  }

  _schedulePump() {
    if (!this.isOpen || this._current !== null || this._pumpQueued) { return }
    this._pumpQueued = true
    queueMicrotask(() => {
      this._pumpQueued = false
      if (!this.isOpen || this._current !== null) { return }
      const work = this._queue.shift()
      if (!work) { return }
      work.afterComplete = []
      this._current = work
      if (work.input.type === 'tick') { this._tickQueued = false }
      this.tickCount += 1n
      let timems
      try {
        timems = this._nextTimems()
      } catch (err) {
        work.reject(err)
        this._current = null
        this._fatal(err)
        return
      }
      const input = {
        cid: this._nextLocalCid(), tickCount: this.tickCount,
        timems, ...work.input,
      }
      this._runInput(input).then(() => {
        work.resolve()
        this._current = null
        for (const finish of work.afterComplete) { finish() }
        this._schedulePump()
      }, (err) => {
        work.reject(err)
        this._current = null
        this._fatal(err)
      })
    })
  }

  onReceive(frame, from = null) {
    if (from !== null) { return this._receiveLocal(frame, from) }
    if (this._repairTarget !== null) { this._repairTarget.receive(frame); return }
    if (this._repairInstalled?.receive(frame)) { return }
    if (this._stopped || (!this._opening && !this._open)) { return }
    try {
      wire.verifyFrame(frame)
    } catch (err) {
      this._emitSafe('warn', Err.wrapError(err, null, 'cluster frame: '))
      return
    }
    this._enqueue({ type: 'cluster_message', frame })
  }

  _receiveLocal(frame, from) {
    const canCaptureLateRepair = this._stopped && this._repairReason === null && this._stoppedRequests.size > 0
    if (this._stopped && this._requests.size === 0 && !canCaptureLateRepair) { return }
    if (!this._opening && !this._open && !this._stopped) { return }
    if (!COMPONENTS.includes(from)) {
      this._emitSafe('warn', rpcIllegal('local reply has invalid sender'))
      return
    }
    try {
      const message = wire.decodeFrame(frame)
      if (from !== 'apply' && message.type === 'repair_db1_prepare_result') {
        if (this._stopped) { return }
        this._receiveRepairDb1Prepare(from, message)
        return
      }
      if (from === 'apply' && message.type === 'repair_db2_inventory_result') {
        if (this._stopped) { return }
        utilr.validateRepairInventoryResult(message)
        this._enqueue({ type: 'repair_db2_inventory_result', frame: utilm.asBuffer(frame) })
        return
      }
      utilm.validateAckErr(message)
      const key = `${from}:${message.cid}`
      const request = this._requests.get(key)
      if (!request) {
        if (canCaptureLateRepair) {
          const stopped = this._stoppedRequests.get(key)
          if (stopped && message.type === 'err') {
            utilm.validateLocalAckErr(message, stopped.message, from)
            const error = wire.errorFromWire(message.error ?? message)
            if (error.code === Err.REPAIR_CORRUPT) {
              this._stoppedRequests.delete(key)
              this._repairReason = error
              if (stopped.wasOpen && PROCS.includes(from)) {
                this._localRepairCandidate = true
              }
              this._repairNotice?.()
            }
          }
        }
        return
      }
      utilm.validateLocalAckErr(message, request.message, from)
      if (request.message.type === 'hello' && message.type === 'ack') { this._helloDone.add(from) }
      if (from === 'apply' && request.message.type === 'ready' && message.type === 'ack') {
        // Ready ACK forwards Apply's raw checksummed frame so Procs verify pageCount directly.
        request.finish(null, utilm.asBuffer(frame))
        return
      }
      if (from === 'apply' && (request.message.type === 'execute' ||
          request.message.type === 'commit' || request.message.type === 'rollback' ||
          request.message.type.startsWith('repair_'))) {
        if (request.message.type === 'execute' && message.type === 'err') {
          const error = wire.errorFromWire(message.error ?? message)
          if (error.code !== Err.REPAIR_OUTSIDE) {
            if (error.code === Err.REPAIR_CORRUPT) { this._repairReason = error }
            request.finish(error, message)
            return
          }
        }
        if ((request.message.type === 'commit' || request.message.type === 'rollback') && message.type === 'err') {
          const error = wire.errorFromWire(message.error ?? message)
          if (error.code === Err.REPAIR_CORRUPT) { this._repairReason = error }
          request.finish(error, message)
          return
        }
        if (request.message.type === 'repair_db2_inventory' && message.type === 'ack') {
          request.finish(null, null)
          return
        }
        // Execution and repair replies forward Apply's raw checksummed frame so Procs verify it directly.
        request.finish(null, utilm.asBuffer(frame))
        return
      }
      const error = message.type === 'err' ? wire.errorFromWire(message.error ?? message) : null
      if (error?.code === Err.REPAIR_CORRUPT) {
        this._repairReason = error
        if (this._open && !this._opening && PROCS.includes(from)) {
          this._localRepairCandidate = true
        }
      }
      request.finish(error, message)
    } catch (err) {
      if (this._stopped && this._requests.size === 0) { return }
      this._fatal(err)
    }
  }

  open() {
    if (this._repairTarget !== null) {
      return Promise.reject(monsterIllegal('repair installation has not completed'))
    }
    if (this._stopped) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._openWork !== null) { return this._openWork }
    this._opening = true
    do { this._seed = crypto.randomBytes(16) } while (this._seed.every((byte) => byte === 0))
    this._openWork = (async () => {
      const hellos = await Promise.all(COMPONENTS.map((to) => this._hello(to)))
      const settings = hellos.slice(0, PROCS.length)
      const encoded = settings.map(({ appendTimeout, repair }) => wire.encodePayload({ appendTimeout, repair }))
      if (!encoded.every((value) => value.equals(encoded[0]))) {
        throw new Err.ErrorWithCode('local startup settings disagree', Err.LOCAL_DISAGREE)
      }
      this._appendTimeout = settings[0].appendTimeout
      this.applyTimeout ??= 2 * this._appendTimeout
      this.startupTimeout ??= 10 * this.applyTimeout
      if (settings[0].repair !== undefined) {
        this._repairSettings = settings[0].repair
        let marker
        try { marker = readRepairMarker(this._repairSettings.databasePath) }
        catch (err) {
          this._repairReason = Err.wrapError(err)
          throw err
        }
        if (marker !== null) {
          const error = new Err.ErrorWithCode('incomplete repair requires retry', Err.REPAIR_OUTSIDE)
          this._repairReason = error
          throw error
        }
        const existing = countDatabaseFiles(this._repairSettings.databasePath)
        if (existing === 0 && !this._firstEver) {
          const error = new Err.ErrorWithCode(
            'blank disk requires online repair',
            Err.REPAIR_OUTSIDE,
          )
          this._repairReason = error
          throw error
        }
        if (existing === COMPONENTS.length && this._firstEver) {
          throw monsterIllegal(
            'FT_FIRST_EVER=1 cannot be set when database files already exist',
          )
        }
      }
      // Opening inspects peer files; do not overlap those reads with fresh
      // schema creation or another owner's switch into WAL mode.
      for (const to of COMPONENTS) {
        await this._request(to, { type: 'open', firstEver: this._firstEver }, this.startupTimeout)
      }
      // New readers can contend while SQLite recovers the shared WAL index.
      const captured = []
      for (const to of PROCS) {
        captured.push(await this._request(to, { type: 'capture' }, this.startupTimeout))
      }
      const selections = captured.map((reply) => wire.encodePayload(reply.selection))
      if (!selections.every((selection) => selection.equals(selections[0]))) {
        throw new Err.ErrorWithCode('startup selections disagree', Err.LOCAL_DISAGREE)
      }
      await this._startupRequest('adopt', PROCS, this.startupTimeout)
      const reconciled = await this._startupRequest('reconcile', PROCS, this.startupTimeout)
      if (!reconciled.every((reply) => reply.state.equals(reconciled[0].state))) {
        throw new Err.ErrorWithCode('reconciled DB1 pages disagree', Err.LOCAL_DISAGREE)
      }
      const [readyFrame] = await this._startupRequest('ready', ['apply'])
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      if (this._queue.length >= this.maxInbox && !this._evictDroppable()) {
        throw new Err.ErrorWithCode('Gate ordered input capacity is exhausted', Err.SEND_ERROR)
      }
      this._open = true
      await new Promise((resolve, reject) => {
        this._queue.unshift({ input: { type: 'start', frame: readyFrame }, resolve, reject })
        this._schedulePump()
      })
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      this._opening = false
      this._scheduleTick()
      if (this._repairSession !== null) {
        this._repairInstalled = new RepairInstalled(this, this._repairSession, this._repairSettings)
        this._repairInstalled.start()
      }
    })().catch((err) => {
      this._fatal(err)
      throw err
    })
    return this._openWork
  }
}

export { Gate }
