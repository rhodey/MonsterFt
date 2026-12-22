import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import { oneShot } from './util.js'
import { MonsterNode } from './node.js'

const noop = () => {}
const closedErr = () => new Err.ErrorWithCode('supervisor is stopped', Err.NODE_NOT_OPEN)
const supErr = (message) => new Err.ErrorWithCode(message, Err.SUPERVISOR_ERROR)

// Single-process BFT MonsterNode Supervisor: handles automatic crash restarts
// and online quorum-verified auto-repair (prepareAutoRepair -> repair -> open).
class Supervisor extends EventEmitter {
  constructor(setup, opts = {}) {
    super()
    if (typeof setup !== 'function' || !opts || typeof opts !== 'object') {
      throw new Err.ErrorWithCode('Supervisor arguments are illegal', Err.ARGUMENT_ILLEGAL)
    }
    this.restartDelay = opts.restartDelay ?? 1_000
    this.startupTimeout = opts.startupTimeout ?? 60_000
    if (!Number.isSafeInteger(this.restartDelay) || this.restartDelay < 0 ||
        !Number.isSafeInteger(this.startupTimeout) || this.startupTimeout < 1) {
      throw new Err.ErrorWithCode('Supervisor timeouts are illegal', Err.ARGUMENT_ILLEGAL)
    }
    this._setup = setup
    this._node = null
    this._run = null
    this._openWait = null
    this._loopWork = null
    this._closeWork = null
    this._drainWork = null
    this._stopped = false
    this._closed = false
    this._wake = null
    this._attempt = 0
  }

  get node() { return this._node }
  get isStopped() { return this._stopped }

  _emitSafe(type, value) {
    for (const listener of this.rawListeners(type)) {
      try { listener.call(this, value) }
      catch (err) {
        if (type !== 'error') { this._emitSafe('error', Err.wrapError(err)) }
      }
    }
  }

  open() {
    if (this._stopped) { return Promise.reject(closedErr()) }
    if (this._openWait !== null) { return this._openWait.promise }
    this._openWait = oneShot()
    this._loopWork = Promise.resolve().then(() => this._loop())
    return this._openWait.promise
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

  async _loop() {
    let pendingRepair = null
    let firstStart = true

    while (!this._stopped) {
      if (!firstStart) {
        await this._delay()
        if (this._stopped) { break }
      }
      firstStart = false
      const attempt = ++this._attempt

      let cfg
      try {
        cfg = await this._setup(attempt, { repairing: pendingRepair !== null })
        if (!cfg || !(cfg.node instanceof MonsterNode) || cfg.node.isOpen) {
          throw supErr('setup must return { node } with a fresh unopened MonsterNode')
        }
      } catch (err) {
        const wrapped = Err.wrapError(err, Err.SUPERVISOR_ERROR)
        this._emitSafe('error', wrapped)
        continue
      }

      const node = cfg.node
      const run = {
        cfg,
        node,
        failed: oneShot(),
        stopWork: null,
        error: null,
      }
      this._run = run

      const onError = (err) => {
        if (run.stopWork !== null) { return }
        if (run.error === null) {
          run.error = Err.wrapError(err)
          node.stop()
          run.failed.resolve(run.error)
          this._emitSafe('error', run.error)
        }
      }
      node.on('error', onError)
      if (cfg.failed && typeof cfg.failed.then === 'function') {
        cfg.failed.then(
          () => onError(supErr('node transport failed')),
          (err) => onError(err),
        )
      }

      const failAbort = run.failed.promise.then((err) => { throw err })
      failAbort.catch(noop)

      let timer = null
      try {
        if (pendingRepair !== null) {
          this._emitSafe('repair', pendingRepair)
          await Promise.race([node.repair(pendingRepair), failAbort])
          if (this._stopped || run.error !== null) { throw run.error ?? closedErr() }
          pendingRepair = null
        }

        if (typeof cfg.ready === 'function') { await cfg.ready(node) }
        if (this._stopped || run.error !== null) { throw run.error ?? closedErr() }

        timer = setTimeout(() => onError(supErr('supervisor startup timeout')), this.startupTimeout)
        await Promise.race([node.open(), failAbort])
        clearTimeout(timer)
        timer = null

        if (this._stopped || run.error !== null) { throw run.error ?? closedErr() }
        this._node = node
        this._openWait?.resolve(node)
        this._emitSafe('ready', node)

        // Wait until node fails or supervisor stops.
        await run.failed.promise
      } catch (err) {
        clearTimeout(timer)
        timer = null
        if (run.error === null && !this._stopped) {
          run.error = Err.wrapError(err)
          this._emitSafe('error', run.error)
        }
      }

      // Stop and clean up this run.
      this._node = null
      node.removeListener('error', onError)
      await this._stopRun(run)

      if (this._stopped) { break }

      // Determine whether the next restart should perform quorum-verified online repair.
      try {
        if (pendingRepair === null && node.repairNeeded) {
          pendingRepair = await node.prepareAutoRepair()
        } else if (pendingRepair !== null && Date.now() >= pendingRepair.deadline) {
          pendingRepair = null
        }
      } catch (err) {
        this._emitSafe('error', Err.wrapError(err, Err.SUPERVISOR_ERROR))
        pendingRepair = null
      }
    }

    this._openWait?.reject(closedErr())
    this._closed = true
    this._emitSafe('close')
  }

  _stopRun(run) {
    if (run.stopWork !== null) { return run.stopWork }
    run.failed.resolve(closedErr())
    run.stopWork = Promise.resolve().then(async () => {
      try { await run.node.close() } catch {}
      try { if (typeof run.cfg.stop === 'function') { await run.cfg.stop() } } catch {}
      try { if (typeof run.cfg.cleanup === 'function') { await run.cfg.cleanup() } } catch {}
      if (this._run === run) { this._run = null }
    })
    return run.stopWork
  }

  async drainCmd() {
    if (this._drainWork !== null) { return this._drainWork }
    const node = this._node
    const run = this._run
    this._stopped = true
    this._wake?.()
    this._drainWork = Promise.resolve().then(async () => {
      try {
        if (node && node.isOpen) { await node.drainCmd() }
      } finally {
        if (run) { await this._stopRun(run) }
        await this._loopWork
        if (!this._closed) {
          this._closed = true
          this._emitSafe('close')
        }
      }
    })
    return this._drainWork
  }

  close() {
    if (this._closeWork !== null) { return this._closeWork }
    this._stopped = true
    this._wake?.()
    if (this._run) {
      this._run.failed.resolve(closedErr())
      this._run.node.stop()
    }
    this._closeWork = Promise.resolve().then(async () => {
      await this._loopWork
      if (this._run) { await this._stopRun(this._run) }
      if (!this._closed) {
        this._closed = true
        this._emitSafe('close')
      }
    })
    this._closeWork.catch(noop)
    return this._closeWork
  }
}

export { Supervisor }
