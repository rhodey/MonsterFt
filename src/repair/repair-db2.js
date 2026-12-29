import { Worker } from 'node:worker_threads'
import * as Err from '../error.js'
import * as utilr from './utilr.js'
import { oneShot } from '../util.js'
import { errorToWire } from '../wire.js'

const DEFAULT_WORKER_URL = new URL('./db2-worker.js', import.meta.url)

const equalBytes = (a, b) => Buffer.from(a).equals(Buffer.from(b))
const asBuffer = (bytes) => Buffer.isBuffer(bytes)
  ? bytes
  : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
const stopped = () => new Err.ErrorWithCode('repair snapshot is retired', Err.NODE_NOT_OPEN)

function deserializeError(raw) {
  const err = new Err.ErrorWithCode(
    raw?.message ?? 'repair DB2 worker failed',
    raw?.code ?? Err.SQLITE_ERROR,
    Number.isSafeInteger(raw?.sqlCode) ? raw.sqlCode : null,
  )
  return err
}

class RepairDb2 {
  constructor(owner, { workerUrl = DEFAULT_WORKER_URL } = {}) {
    this.owner = owner
    this._workerUrl = workerUrl
    this.snapshot = null
    this.retired = new Set()
    this._pinning = null
    this._gen = 0
    this._nextId = 1
    this._pending = new Map()
    this._state = new Int32Array(new SharedArrayBuffer(12))
    this._worker = null
    this._stopping = false
    this._exited = true
    this._exitWait = null
  }

  get isReaderOpen() {
    return Atomics.load(this._state, 1) === 1
  }

  _ensureWorker() {
    if (this._worker !== null) { return this._worker }
    if (this._stopping) { throw stopped() }
    this._exited = false
    this._exitWait = oneShot()
    const worker = new Worker(this._workerUrl, {
      execArgv: [],
      workerData: { state: this._state },
    })
    worker.unref()
    worker.on('message', (msg) => {
      const handler = this._pending.get(msg.id)
      if (!handler) { return }
      this._pending.delete(msg.id)
      handler(msg)
    })
    worker.on('error', (err) => {
      this._workerFailed(Err.wrapError(err, Err.SQLITE_ERROR, 'repair DB2 worker '))
    })
    worker.on('exit', (code) => {
      Atomics.store(this._state, 1, 0)
      Atomics.notify(this._state, 1)
      Atomics.store(this._state, 2, 0)
      Atomics.notify(this._state, 2)
      this._exited = true
      const exitWait = this._exitWait
      if (this._worker === worker) {
        this._worker = null
      }
      if (!this._stopping && this._pending.size > 0) {
        this._workerFailed(new Err.ErrorWithCode(
          `repair DB2 worker exited unexpectedly (${code})`,
          Err.SQLITE_ERROR,
        ))
      }
      exitWait?.resolve()
    })
    this._worker = worker
    return worker
  }

  _workerFailed(err) {
    this.snapshot = null
    this._pinning = null
    const pending = [...this._pending.values()]
    this._pending.clear()
    const error = {
      message: err.message,
      code: err.code ?? Err.SQLITE_ERROR,
      sqlCode: err.sqlCode ?? null,
    }
    for (const handler of pending) {
      handler({ error })
    }
  }

  _post(msg, handler) {
    const worker = this._ensureWorker()
    const id = this._nextId++
    this._pending.set(id, handler)
    worker.postMessage({ ...msg, id })
    return id
  }

  _bumpGen() {
    this._gen += 1
    Atomics.store(this._state, 0, this._gen)
    return this._gen
  }

  _sendErr(message, err) {
    if (this.owner._stopped) { return }
    this.owner._send({
      type: 'err',
      cid: message.cid,
      ...(message.session !== undefined ? { session: message.session } : {}),
      ...errorToWire(err, false),
    })
  }

  close() {
    this._stopping = true
    const snapshot = this.snapshot
    if (snapshot !== null) {
      this.retired.add(snapshot.key)
      this.snapshot = null
    }
    if (this._pinning !== null) {
      this.retired.add(this._pinning.key)
      this._pinning = null
    }
    this._pending.clear()
    Atomics.store(this._state, 0, -1)
    if (this._worker !== null && !this._exited) {
      try { this._worker.postMessage({ type: 'shutdown' }) } catch { }
      while (!this._exited &&
          (Atomics.load(this._state, 1) === 1 || Atomics.load(this._state, 2) === 1)) {
        const current = Atomics.load(this._state, 1) === 1 ? 1 : 2
        Atomics.wait(this._state, current, 1, 50)
      }
    }
  }

  waitWorkerExit() {
    if (this._worker === null || this._exited) { return Promise.resolve() }
    this._worker.ref()
    return this._exitWait?.promise ?? Promise.resolve()
  }

  closeWorker() {
    this.close()
    return this.waitWorkerExit()
  }

  active(snapshot) {
    if (this.owner._stopped || this.snapshot !== snapshot) { throw stopped() }
  }

  find(session) {
    const snapshot = this.snapshot
    if (snapshot === null || snapshot.key !== utilr.attemptKey(session)) { throw stopped() }
    if (snapshot.session.seq !== session.seq || !equalBytes(snapshot.session.hash, session.hash)) {
      throw new Err.ErrorWithCode('repair snapshot boundary differs', Err.MONSTER_ILLEGAL)
    }
    return snapshot
  }

  _handlePin(message) {
    const key = utilr.attemptKey(message.session)
    if (this.retired.has(key)) { throw stopped() }
    if (this.snapshot !== null) {
      const snapshot = this.find(message.session)
      if (snapshot.pages !== message.pages ||
          snapshot.info.receipt.seq !== message.receipt.seq ||
          !equalBytes(snapshot.info.receipt.entry_hash, message.receipt.entry_hash)) {
        throw new Err.ErrorWithCode('repair snapshot parameters differ', Err.MONSTER_ILLEGAL)
      }
      this.owner._ack(message, { session: message.session, ...snapshot.info })
      return
    }
    if (this._pinning !== null) {
      throw new Err.ErrorWithCode('repair pin overlaps unfinished Apply work', Err.MONSTER_ILLEGAL)
    }
    if (this.owner._work !== null || this.owner._staged !== null) {
      throw new Err.ErrorWithCode('repair pin overlaps unfinished Apply work', Err.MONSTER_ILLEGAL)
    }
    const gen = this._bumpGen()
    const pinning = { key, gen, session: message.session }
    this._pinning = pinning
    this._post({
      type: 'pin',
      gen,
      databasePath: this.owner._databasePath,
      seed: this.owner._seed,
      receipt: message.receipt,
      pages: message.pages,
    }, (reply) => {
      if (this._pinning === pinning) {
        this._pinning = null
      }
      if (this.owner._stopped || this.retired.has(key) || Atomics.load(this._state, 0) !== gen) {
        if (!this.owner._stopped) {
          this._sendErr(message, stopped())
        }
        return
      }
      if (reply.cancelled) {
        this._sendErr(message, stopped())
        return
      }
      if (reply.error) {
        this._sendErr(message, deserializeError(reply.error))
        return
      }
      const info = {
        receipt: {
          seq: reply.result.receipt.seq,
          entry_hash: asBuffer(reply.result.receipt.entry_hash),
          local_digest: asBuffer(reply.result.receipt.local_digest),
        },
        pageCount: reply.result.pageCount,
        pageSize: reply.result.pageSize,
        autoVacuum: reply.result.autoVacuum,
      }
      this.snapshot = {
        key,
        gen,
        session: message.session,
        pages: message.pages,
        info,
        inventory: null,
      }
      this.owner._ack(message, { session: message.session, ...info })
    })
  }

  _handleRelease(message) {
    const key = utilr.attemptKey(message.session)
    this.retired.add(key)
    const matchesSnapshot = this.snapshot?.key === key
    const matchesPinning = this._pinning?.key === key
    if (!matchesSnapshot && !matchesPinning) {
      this.owner._ack(message, { session: message.session })
      return
    }
    const gen = matchesSnapshot ? this.snapshot.gen : this._pinning.gen
    if (matchesSnapshot) { this.snapshot = null }
    if (matchesPinning) { this._pinning = null }
    this._bumpGen()
    if (this._worker === null || this._exited) {
      this.owner._ack(message, { session: message.session })
      return
    }
    this._post({ type: 'release', gen }, () => {
      if (this.owner._stopped) { return }
      this.owner._ack(message, { session: message.session })
    })
  }

  _handleInventory(message) {
    const snapshot = this.find(message.session)
    this.owner._ack(message, { accepted: true })
    if (snapshot.inventory === null) {
      snapshot.inventory = new Promise((resolve, reject) => {
        this._post({ type: 'inventory', gen: snapshot.gen }, (reply) => {
          if (this.owner._stopped || this.snapshot !== snapshot || reply.cancelled) {
            reject(stopped())
            return
          }
          if (reply.error) {
            reject(deserializeError(reply.error))
            return
          }
          resolve({
            pageCount: reply.result.pageCount,
            hashes: asBuffer(reply.result.hashes),
          })
        })
      })
    }
    snapshot.inventory.then(
      (result) => {
        if (this.owner._stopped || this.snapshot !== snapshot) { return }
        this.owner._send({
          type: 'repair_db2_inventory_result',
          reply: { cid: message.cid, session: message.session, result },
        })
      },
      (err) => {
        if (this.owner._stopped || this.snapshot !== snapshot) { return }
        this.owner._send({
          type: 'repair_db2_inventory_result',
          reply: { cid: message.cid, session: message.session, error: errorToWire(err, false) },
        })
      },
    )
  }

  _handleRead(message) {
    const snapshot = this.find(message.session)
    const groupCount = Math.ceil(snapshot.info.pageCount / snapshot.pages)
    if (message.group >= groupCount) {
      throw new Err.ErrorWithCode('Apply repair group is outside the snapshot', Err.RPC_ILLEGAL)
    }
    this._post({ type: 'read', gen: snapshot.gen, group: message.group }, (reply) => {
      if (this.owner._stopped) { return }
      if (this.snapshot !== snapshot || reply.cancelled) {
        this._sendErr(message, stopped())
        return
      }
      if (reply.error) {
        this._sendErr(message, deserializeError(reply.error))
        return
      }
      this.owner._ack(message, {
        session: message.session,
        start: reply.result.start,
        count: reply.result.count,
        kinds: asBuffer(reply.result.kinds),
        pages: asBuffer(reply.result.pages),
      })
    })
  }

  receive(message) {
    try {
      if (message.type === 'repair_db2_release') {
        this._handleRelease(message)
        return
      }
      if (message.type === 'repair_db2_pin') {
        this._handlePin(message)
        return
      }
      if (message.type === 'repair_db2_read') {
        this._handleRead(message)
        return
      }
      if (message.type === 'repair_db2_inventory') {
        this._handleInventory(message)
        return
      }
      throw new Err.ErrorWithCode('unknown Apply repair request', Err.RPC_ILLEGAL)
    } catch (err) {
      this._sendErr(message, err)
    }
  }
}

export { RepairDb2 }
