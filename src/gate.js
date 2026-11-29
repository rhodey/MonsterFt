import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import * as wire from './wire.js'
import * as utilm from './utilm.js'
import { oneShot } from './util.js'
import { FOLLOWER, LEADER } from './raft.js'

const PROCS = ['procA', 'procB', 'procC']
const COMPONENTS = [...PROCS, 'apply']
const noop = () => {}
const nodeClosed = () => new Err.ErrorWithCode('node not open', Err.NODE_NOT_OPEN)
const illegal = (message) => new Err.ErrorWithCode(message, Err.ARGUMENT_ILLEGAL)
const rpcIllegal = (message) => new Err.ErrorWithCode(message, Err.RPC_ILLEGAL)
const monsterIllegal = (message) => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)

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
    this.applyTimeout = opts.applyTimeout ?? 5_000
    for (const name of ['tickInterval', 'localTimeout', 'applyTimeout']) {
      if (!Number.isSafeInteger(this[name]) || this[name] < 1) {
        throw illegal(`${name} must be a positive safe integer`)
      }
    }
    this.tickCount = 0n
    this.timems = 0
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
    this._requests = new Map()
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
  }

  get isOpen() { return this._open && !this._stopped }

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

  _enqueue(input) {
    if (this._stopped) { return }
    this._queue.push({ input, resolve: noop, reject: noop })
    this._schedulePump()
  }

  _clientApiCall(type, fields = {}) {
    if (!this.isOpen) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    const clientId = crypto.randomUUID()
    return new Promise((resolve, reject) => {
      if (this._clients.has(clientId)) {
        reject(monsterIllegal('duplicate client id'))
        return
      }
      const finish = (err, result) => {
        if (!this._clients.delete(clientId)) { return }
        err ? reject(err) : resolve(result)
      }
      this._clients.set(clientId, { finish, type, itemCount: fields.items?.length })
      this._enqueue({ type, clientId, ...fields })
    })
  }

  async append(data) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    if (this._drainWork !== null) { throw new Err.ErrorWithCode('node draining', Err.DRAINING) }
    if (!Buffer.isBuffer(data)) { throw illegal('data must be buffer') }
    const result = await this._clientApiCall('append', { items: [data] })
    const [outcome] = utilm.outcomesPublic(result.results)
    if (outcome.status === 'rejected') { throw outcome.reason }
    return [result.cmdSeq, outcome.value]
  }

  async appendBatch(items) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    if (this._drainWork !== null) { throw new Err.ErrorWithCode('node draining', Err.DRAINING) }
    if (!Array.isArray(items) || items.length === 0 ||
        !items.every((item) => Buffer.isBuffer(item))) {
      throw illegal('data must be non-empty array of buffers')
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

  _stop(err) {
    this._stopped = true
    this._open = false
    this._opening = false
    this._shutdownError = err
    clearTimeout(this._tickTimer)
    this._tickTimer = null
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
    this._stop(err)
    this._emitSafe('error', err)
  }

  _request(to, message, timeout = this.localTimeout, frame = null) {
    if (this._stopped && message.type !== 'close') {
      return Promise.reject(this._shutdownError ?? nodeClosed())
    }
    const cid = message.cid ?? crypto.randomUUID()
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

  _startupRequest(type, components = PROCS) {
    return Promise.all(components.map((to) => this._request(to, { type })))
  }

  async _hello(to) {
    while (!this._stopped) {
      try {
        const message = { type: 'hello', seed: this._seed }
        await this._request(to, message)
        this._helloDone.add(to)
        return
      } catch (err) {
        if (err.code !== Err.LOCAL_TIMEOUT || this._stopped) { throw err }
      }
    }
    throw this._shutdownError ?? nodeClosed()
  }

  _closeComponents() {
    if (this._closeWork !== null) { return this._closeWork }
    // Publish the promise before synchronous owner listeners can call close again.
    this._closeWork = Promise.resolve().then(async () => {
      const results = await Promise.allSettled([...this._helloDone].map((to) =>
        this._request(to, { type: 'close' })))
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
      utilm.validateExecute(message)
      if (message.seq > 0n && message.matchIndex.length !== this.nodes.length) {
        throw rpcIllegal('Apply matchIndex has illegal length')
      }
      // The pending request exists before sending, including synchronous transports.
      this._request('apply', message, this.applyTimeout,
        wire.framePayload(payload, hash)).then((reply) => {
        if (this._stopped) { return }
        this._enqueue({ type: 'apply_result', reply })
      }, (err) => this._fatal(err))
    } else if (to === 'gate') {
      if (message.type === 'fence') {
        utilm.validateFence(message)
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
      this.timems = Math.max(this.timems, Date.now())
      const input = {
        cid: crypto.randomUUID(), tickCount: this.tickCount,
        timems: this.timems, ...work.input,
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
    if (this._stopped && this._requests.size === 0) { return }
    if (!this._opening && !this._open && !this._stopped) { return }
    if (!COMPONENTS.includes(from)) {
      this._emitSafe('warn', rpcIllegal('local reply has invalid sender'))
      return
    }
    try {
      const message = wire.decodeFrame(frame)
      utilm.validateAckErr(message)
      const request = this._requests.get(`${from}:${message.cid}`)
      if (!request) { return }
      utilm.validateLocalAckErr(message, request.message, from)
      if (request.message.type === 'hello' && message.type === 'ack') { this._helloDone.add(from) }
      request.finish(message.type === 'err'
        ? wire.errorFromWire(message.error ?? message) : null, message)
    } catch (err) {
      this._fatal(err)
    }
  }

  open() {
    if (this._stopped) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._openWork !== null) { return this._openWork }
    this._opening = true
    do { this._seed = crypto.randomBytes(16) } while (this._seed.every((byte) => byte === 0))
    this._openWork = (async () => {
      await Promise.all(COMPONENTS.map((to) => this._hello(to)))
      // Opening inspects peer files; do not overlap those reads with fresh
      // schema creation or another owner's switch into WAL mode.
      for (const to of COMPONENTS) { await this._request(to, { type: 'open' }) }
      const captured = await this._startupRequest('capture')
      const selections = captured.map((reply) => wire.encodePayload(reply.selection))
      if (!selections.every((selection) => selection.equals(selections[0]))) {
        throw new Err.ErrorWithCode('startup selections disagree', Err.LOCAL_DISAGREE)
      }
      await this._startupRequest('adopt')
      const reconciled = await this._startupRequest('reconcile')
      if (!reconciled.every((reply) => reply.state.equals(reconciled[0].state))) {
        throw new Err.ErrorWithCode('reconciled DB1 pages disagree', Err.LOCAL_DISAGREE)
      }
      const [ready] = await this._startupRequest('ready', ['apply'])
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      this._open = true
      await new Promise((resolve, reject) => {
        this._queue.unshift({ input: { type: 'start', pageCount: ready.pageCount }, resolve, reject })
        this._schedulePump()
      })
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      this._opening = false
      this._scheduleTick()
    })().catch((err) => {
      this._fatal(err)
      throw err
    })
    return this._openWork
  }
}

export { Gate }
