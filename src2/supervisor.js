import { EventEmitter } from 'node:events'
import { spawn } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import * as Err from './error.js'
import * as util from './util.js'
import * as wire from './wire.js'

// Each MonsterNode startup claims a random 16-byte generation in DB1 and DB2.
// Even if supervision leaves an old child process briefly alive across a kill
// race, the replacement's claim makes any stale writer fail with GENERATION_DIFF.

const ROLES = ['node', 'apply']
const DEFAULT_HEARTBEAT_INTERVAL = 1_000
const DEFAULT_APPLY_TIMEOUT = 30_000
const noop = () => {}
const closedErr = () => new Err.ErrorWithCode('supervisor is stopped', Err.NODE_NOT_OPEN)
const supErr = (message) => new Err.ErrorWithCode(message, Err.SUPERVISOR_ERROR)

// 2-child ('node' + 'apply') BFT MonsterFt Supervisor with bidirectional
// 'super' heartbeats (derived timeout = heartbeatInterval * 3) and
// localSend-coordinated auto-repair.
class Supervisor extends EventEmitter {
  constructor(setup, opts = {}) {
    super()
    if (typeof setup !== 'function' || !opts || typeof opts !== 'object') {
      throw new Err.ErrorWithCode('Supervisor arguments are illegal', Err.ARGUMENT_ILLEGAL)
    }
    this.restartDelay = opts.restartDelay ?? 1_000
    this.startupTimeout = opts.startupTimeout ?? 60_000
    this.heartbeatInterval = opts.heartbeatInterval ?? DEFAULT_HEARTBEAT_INTERVAL
    this._explicitApplyTimeout = opts.applyTimeout !== undefined
    this._defaultApplyTimeout = opts.applyTimeout === undefined ? DEFAULT_APPLY_TIMEOUT : opts.applyTimeout
    if (!Number.isSafeInteger(this.restartDelay) || this.restartDelay < 0 ||
        !Number.isSafeInteger(this.startupTimeout) || this.startupTimeout < 1 ||
        !Number.isSafeInteger(this.heartbeatInterval) || this.heartbeatInterval < 1 ||
        (this._defaultApplyTimeout !== null &&
          (!Number.isSafeInteger(this._defaultApplyTimeout) || this._defaultApplyTimeout < 1))) {
      throw new Err.ErrorWithCode('Supervisor timeouts are illegal', Err.ARGUMENT_ILLEGAL)
    }
    if (opts.firstEver !== undefined && typeof opts.firstEver !== 'boolean') {
      throw new Err.ErrorWithCode('Supervisor firstEver must be a boolean', Err.ARGUMENT_ILLEGAL)
    }
    this.heartbeatTimeout = Math.round(this.heartbeatInterval * 3)
    this._firstEver = opts.firstEver ?? util.envFlag('FT_FIRST_EVER', false)
    this._setup = setup
    this._run = null
    this._openWait = null
    this._loopWork = null
    this._closing = null
    this._closeWork = null
    this._closeStarted = false
    this._drainWork = null
    this._stopped = false
    this._closed = false
    this._wake = null
    this._attempt = 0
    this._nextCid = 1n
  }

  get isStopped() { return this._stopped }
  get isClosed() { return this._closed }
  get applyTimeout() { return this._run ? this._run.applyTimeout : this._defaultApplyTimeout }

  _emitSafe(type, value) {
    for (const listener of this.rawListeners(type)) {
      try { listener.call(this, value) }
      catch (err) {
        if (type !== 'error') { this._emitSafe('error', Err.wrapError(err)) }
      }
    }
  }

  _send(run, to, msg) {
    if (!run || run.stopping) { return }
    try {
      const work = run.setup.localSend(to, wire.encodeFrame(msg))
      Promise.resolve(work).catch((err) => {
        this._fail(run, Err.wrapError(err, Err.SUPERVISOR_ERROR, `super send(${to}) `))
      })
    } catch (err) {
      this._fail(run, Err.wrapError(err, Err.SUPERVISOR_ERROR, `super send(${to}) `))
    }
  }

  _sendBestEffort(run, to, msg) {
    try {
      const work = run?.setup?.localSend?.(to, wire.encodeFrame(msg))
      Promise.resolve(work).catch(noop)
    } catch {}
  }

  open() {
    if (this._stopped) { return Promise.reject(closedErr()) }
    if (this._openWait !== null) { return this._openWait.promise }
    this._openWait = util.oneShot()
    this._loopWork = Promise.resolve().then(() => this._loop())
    return this._openWait.promise
  }

  onReceive(frame, from) {
    const run = this._run
    if (!run) { return }
    if (from !== 'node' && from !== 'apply') {
      if (!run.stopping) {
        this._emitSafe('error', new Err.ErrorWithCode(`Supervisor illegal sender '${from}'`, Err.RPC_ILLEGAL))
      }
      return
    }
    let msg
    try {
      msg = wire.decodeFrame(frame)
    } catch (err) {
      this._fail(run, Err.wrapError(err, Err.FRAME_CORRUPT, `Supervisor decode(${from}) `))
      return
    }
    if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string') {
      this._fail(run, new Err.ErrorWithCode(`Supervisor received illegal message from ${from}`, Err.RPC_ILLEGAL))
      return
    }

    const hb = run.hb.get(from)
    if (hb) { hb.lastSeen = Date.now() }

    if (msg.type === 'sup_hb') { return }
    if (msg.type === 'sup_busy' && from === 'apply') {
      if (hb) {
        hb.busy = Boolean(msg.busy)
        hb.busySince = hb.busy ? Date.now() : 0
      }
      return
    }
    if (msg.type === 'sup_hello') {
      if (from === 'node') {
        if (!this._explicitApplyTimeout &&
            (msg.applyTimeout === null || (Number.isSafeInteger(msg.applyTimeout) && msg.applyTimeout >= 1))) {
          run.applyTimeout = msg.applyTimeout
        }
        run.nodeHello.resolve(msg)
      } else if (from === 'apply') {
        run.applyHello.resolve(msg)
      }
      return
    }
    if (msg.type === 'sup_open' && from === 'node') {
      run.nodeOpen.resolve(msg)
      return
    }
    if (msg.type === 'sup_repair_done' && from === 'node') {
      run.repairDone.resolve({ done: true })
      return
    }
    if (msg.type === 'sup_repair_aborted' && from === 'node') {
      const err = msg.error ? wire.errorFromWire(msg.error) : supErr('repair aborted')
      run.repairAborted = true
      // B7: Mark supervisor stopped BEFORE emitting 'error' so listeners checking supervisor.isStopped see true!
      this._stopped = true
      run.repairDone.reject(err)
      this._fail(run, err)
      return
    }
    if (msg.type === 'sup_fatal') {
      const err = msg.error ? wire.errorFromWire(msg.error) : supErr(`${from} fatal error`)
      if (from === 'node' && msg.repairNeeded) {
        run.repairNeeded = true
        run.repairReason = msg.repairReason ? wire.errorFromWire(msg.repairReason) : err
      }
      this._fail(run, err)
      return
    }
    if (msg.type === 'sup_drain_ack' && from === 'node') {
      const w = run.drainWaits.get(msg.cid)
      if (w) {
        run.drainWaits.delete(msg.cid)
        if (msg.error) { w.reject(wire.errorFromWire(msg.error)) }
        else { w.resolve(undefined) }
      }
      return
    }
    if (msg.type === 'sup_stop_ack') {
      run.stopAcks.get(from)?.resolve(undefined)
    }
  }

  _fail(run, error, report = true) {
    if (this._run !== run || run.stopping || run.error !== null) { return }
    const err = Err.wrapError(error, report ? Err.SUPERVISOR_ERROR : null)
    run.error = err
    run.failed.resolve(err)
    if (report) { this._emitSafe('error', err) }
  }

  _delay() {
    if (this._stopped || this.restartDelay === 0) { return Promise.resolve() }
    return new Promise((resolve) => {
      const finish = () => {
        clearTimeout(timer)
        this._wake = null
        resolve()
      }
      const timer = setTimeout(finish, this.restartDelay)
      this._wake = finish
    })
  }

  _validate(setup) {
    if (!setup || typeof setup !== 'object' ||
        typeof setup.localSend !== 'function' ||
        (setup.ready !== undefined && typeof setup.ready !== 'function') ||
        (setup.failed !== undefined && typeof setup.failed?.then !== 'function') ||
        (setup.stop !== undefined && typeof setup.stop !== 'function') ||
        (setup.cleanup !== undefined && typeof setup.cleanup !== 'function')) {
      throw supErr('setup requires localSend, children.{node,apply}, and optional ready/failed/stop/cleanup')
    }
    const entries = new Map()
    for (const role of ROLES) {
      const child = setup.children?.[role]
      const file = child?.file instanceof URL ? fileURLToPath(child.file) : child?.file
      const args = child?.args ?? []
      if (typeof file !== 'string' || file.length === 0 ||
          !Array.isArray(args) || !args.every((arg) => typeof arg === 'string')) {
        throw supErr(`${role} child must provide a file path/URL and string arguments`)
      }
      entries.set(role, { file, args, env: child.env })
    }
    return entries
  }

  _spawn(run, role, entry) {
    const child = spawn(process.execPath, [entry.file, role, ...entry.args], {
      stdio: ['ignore', 'inherit', 'inherit'],
      ...(entry.env ? { env: entry.env } : {}),
    })
    const record = { child, ended: false, exited: util.oneShot(), killFailed: util.oneShot() }
    run.records.set(role, record)
    run.children.set(role, child)
    child.on('error', (err) => {
      if (child.pid === undefined) {
        record.ended = true
        record.exited.resolve(null)
      } else if (run.stopping) {
        record.killFailed.resolve(Err.wrapError(err, Err.SUPERVISOR_ERROR, `${role} kill `))
        return
      }
      this._fail(run, Err.wrapError(err, Err.SUPERVISOR_ERROR, `${role} process `))
    })
    child.once('exit', (code, signal) => {
      record.ended = true
      record.exited.resolve(null)
      if (!run.stopping && !run.repairCompleted) {
        this._fail(run, supErr(`${role} exited (${signal ?? code})`))
      }
    })
  }

  _startHeartbeat(run) {
    if (run.hbTimer !== null || run.stopping) { return }
    let seq = 0
    run.hbTimer = setInterval(() => {
      if (run.stopping || this._run !== run) { return }
      const now = Date.now()
      seq++
      for (const [role, state] of run.hb.entries()) {
        const effApplyTimeout = run.applyTimeout
        const limit = (role === 'apply' && state.busy)
          ? (effApplyTimeout === null ? Infinity : effApplyTimeout + this.heartbeatTimeout)
          : this.heartbeatTimeout
        if (now - state.lastSeen >= limit) {
          this._fail(run, supErr(`${role} heartbeat timeout`))
          return
        }
        if (role === 'apply' && state.busy && effApplyTimeout !== null &&
            state.busySince > 0 && now - state.busySince >= effApplyTimeout + this.heartbeatTimeout) {
          this._fail(run, supErr('apply busy timeout'))
          return
        }
        this._send(run, role, { type: 'sup_hb', seq })
      }
    }, this.heartbeatInterval)
    run.hbTimer.unref?.()
  }

  async _start(run, entries, repairReason, firstEver) {
    // Always spawn 'node' first so it binds its direct 'node'<->'apply' listener before 'apply' starts!
    this._spawn(run, 'node', entries.get('node'))
    await run.setup.ready?.(['node'], run.children)
    if (run.stopping || this._stopped || run.error !== null) { throw run.error ?? closedErr() }

    run.hb.set('node', { lastSeen: Date.now(), busy: false, busySince: 0 })
    this._startHeartbeat(run)
    this._send(run, 'node', { type: 'sup_hb', seq: 0 })

    await run.nodeHello.promise
    if (run.stopping || this._stopped || run.error !== null) { throw run.error ?? closedErr() }

    if (repairReason !== null) {
      // Repair run: keep 'apply' unspawned so DB2 has zero concurrent writers during RepairTarget!
      clearTimeout(run.timer)
      run.timer = null
      this._emitSafe('repair', repairReason)
      this._send(run, 'node', {
        type: 'sup_repair',
        reason: wire.errorToWire(repairReason),
      })
      await run.repairDone.promise
      run.repairCompleted = true
      return { repaired: true }
    }

    // Normal run: spawn 'apply' now that 'node' is ready, wait for hello, then instruct 'node' to open!
    this._spawn(run, 'apply', entries.get('apply'))
    await run.setup.ready?.(['apply'], run.children)
    if (run.stopping || this._stopped || run.error !== null) { throw run.error ?? closedErr() }

    run.hb.set('apply', { lastSeen: Date.now(), busy: false, busySince: 0 })
    this._send(run, 'apply', { type: 'sup_hb', seq: 0 })

    await run.applyHello.promise
    if (run.stopping || this._stopped || run.error !== null) { throw run.error ?? closedErr() }

    this._send(run, 'node', { type: 'sup_start', firstEver })
    await run.nodeOpen.promise
    if (run.stopping || this._stopped || run.error !== null) { throw run.error ?? closedErr() }
    return { repaired: false }
  }

  _stopRun(run, graceful = false) {
    if (run.stopWork !== null) { return run.stopWork }
    run.stopping = true
    clearTimeout(run.timer)
    run.timer = null
    clearInterval(run.hbTimer)
    run.hbTimer = null
    run.failed.resolve(closedErr())
    for (const w of run.drainWaits.values()) { w.reject(closedErr()) }
    run.drainWaits.clear()

    // Publish stopWork before stopping transports or killing children to prevent reentry (v1 lesson).
    run.stopWork = Promise.resolve().then(async () => {
      if (graceful && run.hb.size > 0) {
        const waits = []
        for (const role of run.hb.keys()) {
          const rec = run.records.get(role)
          if (!rec || rec.ended) { continue }
          const ack = util.oneShot()
          run.stopAcks.set(role, ack)
          this._sendBestEffort(run, role, { type: 'sup_stop', cid: this._nextCid++ })
          waits.push(Promise.race([ack.promise, rec.exited.promise]))
        }
        if (waits.length > 0) {
          let graceTimer = null
          await Promise.race([
            Promise.allSettled(waits),
            new Promise((resolve) => { graceTimer = setTimeout(resolve, this.heartbeatTimeout) }),
          ])
          clearTimeout(graceTimer)
        }
      }

      let stopError = null
      try {
        if (typeof run.setup?.stop === 'function') { run.setup.stop() }
      } catch (err) {
        stopError = Err.wrapError(err, Err.SUPERVISOR_ERROR)
      }

      for (const record of run.records.values()) {
        if (record.ended) { continue }
        try { record.child.kill('SIGKILL') }
        catch (err) { record.killFailed.resolve(Err.wrapError(err, Err.SUPERVISOR_ERROR, 'child kill ')) }
      }
      const results = await Promise.all([...run.records.values()].map((record) =>
        record.ended ? null : Promise.race([record.exited.promise, record.killFailed.promise])))
      const killErr = results.find((r) => r !== null)
      if (killErr) { throw killErr }

      if (typeof run.setup?.cleanup === 'function') { await run.setup.cleanup() }
      if (stopError !== null) { throw stopError }
      if (this._run === run) { this._run = null }
    }).catch((err) => {
      run.reportStopError = true
      throw Err.wrapError(err, Err.SUPERVISOR_ERROR)
    })
    return run.stopWork
  }

  _finishClose(graceful) {
    if (this._closeStarted) { return this._closeWork }
    this._closeStarted = true
    const closing = this._closing ?? util.oneShot()
    this._closing = closing
    this._closeWork = closing.promise
    const stopping = this._run === null ? null : this._stopRun(this._run, graceful)
    const finish = async () => {
      await stopping
      await this._loopWork
      if (this._run !== null) { await this._stopRun(this._run, graceful) }
      this._closed = true
      this._emitSafe('close')
    }
    finish().then(closing.resolve, closing.reject)
    return this._closeWork
  }

  close(graceful = false) {
    this._stopped = true
    this._openWait?.reject(closedErr())
    this._wake?.()
    if (this._closeStarted) { return this._closeWork }
    if (this._drainWork !== null && graceful) {
      if (this._closing === null) {
        this._closing = util.oneShot()
        this._closeWork = this._closing.promise
      }
      return this._closeWork
    }
    if (this._closed) { return Promise.resolve() }
    return this._finishClose(graceful)
  }

  drainCmd() {
    if (this._drainWork !== null) { return this._drainWork }
    const run = this._run
    this._stopped = true
    this._openWait?.reject(closedErr())
    this._wake?.()
    const draining = util.oneShot()
    this._drainWork = draining.promise
    this._drainWork.catch(noop)

    let work
    if (!run || !run.opened || run.stopping) {
      work = Promise.resolve()
    } else {
      const cid = this._nextCid++
      const w = util.oneShot()
      run.drainWaits.set(cid, w)
      this._send(run, 'node', { type: 'sup_drain', cid })
      work = Promise.race([
        w.promise,
        run.failed.promise.then((err) => { throw err ?? closedErr() }),
      ])
    }

    const finish = async () => {
      let error = null
      try { await work } catch (err) { error = err }
      try { await this._finishClose(true) }
      catch (err) { if (error === null) { error = err } }
      if (error !== null) { throw error }
    }
    finish().then(draining.resolve, draining.reject)
    return this._drainWork
  }

  async _loop() {
    let pendingRepair = null
    let openedOnce = false

    while (!this._stopped) {
      const attempt = ++this._attempt
      let setup
      try {
        setup = await this._setup(attempt)
      } catch (err) {
        if (!this._stopped) {
          this._emitSafe('error', Err.wrapError(err, Err.SUPERVISOR_ERROR, 'Supervisor setup '))
        }
        await this._delay()
        continue
      }

      const run = {
        attempt,
        setup,
        applyTimeout: this._defaultApplyTimeout,
        children: new Map(),
        records: new Map(),
        hb: new Map(),
        hbTimer: null,
        nodeHello: util.oneShot(),
        applyHello: util.oneShot(),
        nodeOpen: util.oneShot(),
        repairDone: util.oneShot(),
        drainWaits: new Map(),
        stopAcks: new Map(),
        failed: util.oneShot(),
        error: null,
        stopping: false,
        stopWork: null,
        reportStopError: false,
        stopReported: false,
        timer: null,
        opened: false,
        repairCompleted: false,
        repairAborted: false,
        repairNeeded: false,
        repairReason: null,
      }
      run.repairDone.promise.catch(noop)
      this._run = run

      if (setup?.failed !== undefined) {
        Promise.resolve(setup.failed).catch((err) => this._fail(run, err, false))
      }

      try {
        const entries = this._validate(setup)
        if (this._stopped) { continue }

        run.timer = setTimeout(() => {
          this._fail(run, supErr('supervisor startup timeout'))
        }, this.startupTimeout)

        const startRes = await Promise.race([
          this._start(run, entries, pendingRepair, !openedOnce && this._firstEver)
            .then((res) => ({ ok: true, res }), (err) => ({ ok: false, err })),
          run.failed.promise.then((err) => ({ ok: false, err })),
        ])
        clearTimeout(run.timer)
        run.timer = null
        if (!startRes.ok) { throw startRes.err }
        if (this._stopped) { continue }

        if (startRes.res.repaired) {
          pendingRepair = null
          openedOnce = true
          continue
        }

        run.opened = true
        openedOnce = true
        pendingRepair = null
        this._openWait.resolve()
        this._emitSafe('open', run.children)
        await run.failed.promise
      } catch (err) {
        if (!this._stopped) { this._fail(run, err) }
      } finally {
        try {
          await this._stopRun(run, run.repairCompleted)
        } catch (err) {
          this._stopped = true
          this._openWait.reject(err)
          if (run.reportStopError && !run.stopReported) {
            run.stopReported = true
            this._emitSafe('error', err)
          }
          return
        }
      }

      if (run.repairAborted) {
        this._stopped = true
        this._openWait.reject(run.error ?? closedErr())
        // B7: Clean permanent exit after _stopRun succeeded -> mark closed & emit 'close'.
        if (!this._closeStarted && !this._closed) {
          this._closed = true
          this._emitSafe('close')
        }
        return
      }
      if (!this._stopped && run.repairNeeded) {
        pendingRepair = run.repairReason ?? supErr('repair needed')
      }
      if (!this._stopped && !run.repairCompleted) {
        await this._delay()
      }
    }
  }
}

export { Supervisor }
