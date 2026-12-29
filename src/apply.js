import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import { isCid, HASH_BYTES, hash } from './util.js'
import {
  asBuffer, assertEncodable, digestCmd, outcomesWire, validateApplyRequest,
} from './utilm.js'
import { databasePaths, openApplyDatabase } from './storage.js'
import { readApply, checkGeneration } from './utils.js'
import { decodeFrame, encodeFrame, errorToWire } from './wire.js'
import { readDb2Range } from './dbpage.js'
import { RepairDb2 } from './repair/repair-db2.js'
import { WalCheckpointer } from './wal/checkpoint.js'

const noop = () => {}

class MonsterApply extends EventEmitter {
  constructor(id, localSend, databasePath, apply) {
    super()
    if (typeof id !== 'string' || id.length === 0) {
      throw new Err.ErrorWithCode('id must be non-empty string', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof localSend !== 'function') {
      throw new Err.ErrorWithCode('localSend must be a function', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof apply !== 'function') {
      throw new Err.ErrorWithCode('apply must be a function', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof databasePath !== 'string' || databasePath.length === 0 ||
        databasePath === ':memory:') {
      throw new Err.ErrorWithCode('Apply requires a database file', Err.ARGUMENT_ILLEGAL)
    }
    this.id = id
    this.tickCount = 0n
    this.db = null
    this._localSend = localSend
    this._databasePath = databasePath
    this._apply = apply
    this._seed = null
    this._pastHello = false
    this._ready = false
    this._stopped = false
    this._closeWork = null
    this._work = null
    this._staged = null
    this._fatalError = null
    this._checkpointer = null
    this._repair = new RepairDb2(this)
  }

  get isOpen() { return this.db !== null && !this._stopped }

  _throwIfStopped() {
    if (this._stopped) {
      throw new Err.ErrorWithCode('Apply is stopped', Err.NODE_NOT_OPEN)
    }
  }

  _emitSafe(type, value) {
    for (const listener of this.rawListeners(type)) {
      try {
        listener.call(this, value)
      } catch (err) {
        if (type !== 'error') {
          if (this._stopped) { this._emitSafe('error', Err.wrapError(err)) }
          else { this._fatal(err) }
        }
      }
    }
  }

  _closeResources() {
    this._checkpointer?.stopSync()
    this._checkpointer = null
    let repairErr = null
    try {
      this._repair.close()
    } catch (err) {
      repairErr = Err.wrapError(err)
    }
    let dbErr = null
    if (this.db !== null) {
      this._staged = null
      try {
        if (this.db.isTransaction) {
          try { this.db.exec('ROLLBACK') } catch {}
        }
        this.db.close()
        this.db = null
      } catch (err) {
        dbErr = Err.wrapError(err, Err.SQLITE_ERROR, 'DB2 close ')
      }
    }
    return repairErr ?? dbErr
  }

  _finishClose(closeErr) {
    if (closeErr !== null) {
      this._emitSafe('error', closeErr)
      throw closeErr
    }
    this._emitSafe('close')
  }

  close() {
    if (this._closeWork !== null) { return this._closeWork }
    this._stopped = true
    this._ready = false
    const active = this._work
    const checkpointer = this._checkpointer
    this._checkpointer = null
    this._closeWork = Promise.resolve().then(() => {
      let repairErr = null
      try {
        this._repair.close()
      } catch (err) {
        repairErr = Err.wrapError(err)
      }
      return Promise.all([
        Promise.resolve(active).catch(noop),
        checkpointer ? checkpointer.close().catch(noop) : Promise.resolve(),
        this._repair.waitWorkerExit().catch(noop),
      ]).then(() => repairErr)
    }).then((repairErr) => {
      let dbErr = null
      if (this.db !== null) {
        this._staged = null
        try {
          if (this.db.isTransaction) {
            try { this.db.exec('ROLLBACK') } catch {}
          }
          this.db.close()
          this.db = null
        } catch (err) {
          dbErr = Err.wrapError(err, Err.SQLITE_ERROR, 'DB2 close ')
        }
      }
      this._finishClose(repairErr ?? dbErr)
    })
    this._closeWork.catch(noop)
    return this._closeWork
  }

  _fatal(err, reply = null) {
    if (this._stopped) { return }
    err = Err.wrapError(err)
    this._fatalError = err
    if (this._work === null && this._closeWork === null) {
      this._stopped = true
      this._ready = false
      const closeErr = this._closeResources()
      this._closeWork = Promise.resolve().then(() => this._finishClose(closeErr))
      this._closeWork.catch(noop)
      // Send best-effort fatal ERR after closing DB2 and before local error
      // listeners run (a child owner may exit synchronously inside an error listener).
      if (reply !== null) { this._sendBestEffort(reply) }
      this._emitSafe('error', err)
      return
    }
    const closing = this.close()
    if (reply !== null) { this._sendBestEffort(reply) }
    this._emitSafe('error', err)
    closing.catch(noop)
  }

  _send(msg) {
    try {
      const work = this._localSend('gate', encodeFrame(msg))
      Promise.resolve(work).catch((err) => this._fatal(Err.wrapError(
        err, Err.SEND_ERROR, 'Apply send ',
      )))
    } catch (err) {
      this._fatal(Err.wrapError(err, Err.SEND_ERROR, 'Apply send '))
    }
  }

  _sendBestEffort(msg) {
    try {
      const work = this._localSend('gate', encodeFrame(msg))
      Promise.resolve(work).catch(noop)
    } catch {}
  }

  _ack(msg, extra={}) {
    const reply = { type: 'ack', cid: msg.cid }
    if (msg.tickCount !== undefined) { reply.tickCount = msg.tickCount }
    this._send({ ...reply, ...extra })
  }

  _writeReceipt(receipt) {
    try {
      const result = this.db.prepare(`
        UPDATE monsterft_meta_apply SET seq = ?, entry_hash = ?, local_digest = ?
        WHERE id = 1 AND seq < ?
      `).run(receipt.seq, receipt.entry_hash, receipt.local_digest, receipt.seq)
      if (result.changes !== 1n) {
        throw new Err.ErrorWithCode('update count not one', Err.SQLITE_ERROR)
      }
    } catch (err) {
      throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB2 write apply ')
    }
  }

  async _execute(msg, deferCommit) {
    this._throwIfStopped()
    const db = this.db
    const receipt = {
      seq: msg.seq,
      entry_hash: msg.entryHash,
      local_digest: null,
    }
    const outcomes = []
    let patchsetHash = Buffer.alloc(HASH_BYTES)
    if (msg.seq === 0n) {
      await this._apply(db, null, msg.term, 0n, 0, null)
      this._throwIfStopped()
      if (!db.isTransaction) {
        throw new Err.ErrorWithCode('DB2 seq0 transaction ended', Err.SQLITE_ERROR)
      }
      receipt.local_digest = Buffer.alloc(HASH_BYTES)
    } else {
      const session = db.createSession({ db: 'main' })
      let patchset = null
      try {
        if (msg.scrub) {
          let result
          try {
            result = readDb2Range(db, msg.scrub)
          } catch (err) {
            err = Err.wrapError(err)
            if (err.code === Err.MONSTER_CORRUPT || err.code === Err.SQLITE_ERROR) {
              throw Err.wrapError(err, Err.REPAIR_OUTSIDE, 'DB2 scrub ')
            }
            throw err
          }
          outcomes.push({ status: 'fulfilled', result })
        } else if (msg.repairComplete !== undefined) {
          outcomes.push({ status: 'fulfilled', result: this.id === msg.repairComplete ? 1 : 0 })
        }
        for (let index = 0; index < msg.items.length; index++) {
          this._throwIfStopped()
          db.exec('SAVEPOINT monsterft_item')
          let value = null
          try {
            value = await this._apply(
              db, msg.items[index], msg.term, msg.seq, index, msg.matchIndex,
            )
            assertEncodable(value)
          } catch (err) {
            this._throwIfStopped()
            err = Err.wrapError(err)
            if (Err.isCorruptionError(err)) { throw err }
            const warning = Err.wrapError({
              message: err.message, sqlCode: err.sqlCode, stack: err.stack,
            }, Err.APPLY_ERROR)
            this._emitSafe('warn', warning)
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
        patchset = asBuffer(session.patchset())
      } finally {
        session.close()
      }
      patchsetHash = hash(patchset)
      receipt.local_digest = digestCmd(msg.term, msg.seq, patchsetHash, outcomes)
    }
    this._throwIfStopped()
    this._writeReceipt(receipt)
    this._throwIfStopped()
    if (deferCommit) {
      if (!db.isTransaction) {
        throw new Err.ErrorWithCode('DB2 transaction ended before staging', Err.SQLITE_ERROR)
      }
      this._staged = { seq: msg.seq, entryHash: Buffer.from(asBuffer(msg.entryHash)) }
      return { receipt, outcomes: outcomesWire(outcomes), patchsetHash }
    }
    db.exec('COMMIT')
    this._checkpointer?.maybeFinishReset(db)
    return { receipt, outcomes: outcomesWire(outcomes), patchsetHash }
  }

  async onReceive(frame, from) {
    if (from !== 'gate') {
      if (this._stopped) { return }
      this._emitSafe('warn', new Err.ErrorWithCode(
        `Apply sender ${from} is illegal, expected gate`, Err.RPC_ILLEGAL,
      ))
      return
    }
    let msg = null
    try {
      msg = decodeFrame(frame)
      if (msg?.to === 'apply') { msg = msg.message }
      if (msg?.type === 'close' && isCid(msg.cid)) {
        try {
          await this.close()
          this._ack(msg)
        } catch (err) {
          this._send({ type: 'err', cid: msg.cid, ...errorToWire(err) })
        }
        return
      }
      if (this._stopped) { return }
      validateApplyRequest(msg)
      if (msg.type === 'hello') {
        if (this._pastHello) {
          throw new Err.ErrorWithCode('Apply received hello after startup', Err.MONSTER_ILLEGAL)
        }
        this._seed = msg.seed
        this._ack(msg)
        return
      }
      if (this._seed === null) {
        throw new Err.ErrorWithCode('Apply has not received hello', Err.MONSTER_ILLEGAL)
      }
      this._pastHello = true
      if (msg.type === 'open') {
        if (this.db !== null) {
          throw new Err.ErrorWithCode('Apply is already open', Err.MONSTER_ILLEGAL)
        }
        this.db = openApplyDatabase(this._databasePath, this._seed, msg.firstEver ?? true)
        this._ack(msg)
        return
      }
      if (msg.type === 'ready') {
        if (this.db === null || this._ready) {
          throw new Err.ErrorWithCode('Apply startup is illegal', Err.MONSTER_ILLEGAL)
        }
        checkGeneration(this.db, 'monsterft_generation', this._seed)
        let pageCount
        try {
          pageCount = Number(this.db.prepare('PRAGMA page_count').get().page_count)
        } catch (err) {
          throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB2 page count ')
        }
        this._ready = true
        this._checkpointer = new WalCheckpointer(databasePaths(this._databasePath).apply, {
          onError: (err) => this._fatal(err),
        })
        this._ack(msg, { pageCount })
        return
      }
      if (!this._ready) {
        throw new Err.ErrorWithCode('Apply is not ready', Err.MONSTER_ILLEGAL)
      }
      if (msg.type.startsWith('repair_')) {
        this._repair.receive(msg)
        return
      }
      if (this._work !== null) {
        throw new Err.ErrorWithCode('Apply is already executing', Err.MONSTER_ILLEGAL)
      }
      if (msg.type === 'commit' || msg.type === 'rollback') {
        if (msg.tickCount <= this.tickCount) {
          throw new Err.ErrorWithCode('Apply execution tickCount is not advancing', Err.MONSTER_ILLEGAL)
        }
        const staged = this._staged
        if (staged === null || staged.seq !== msg.seq || !staged.entryHash.equals(asBuffer(msg.entryHash))) {
          throw new Err.ErrorWithCode(`no matching staged DB2 transaction to ${msg.type}`, Err.MONSTER_ILLEGAL)
        }
        this.tickCount = msg.tickCount
        if (msg.type === 'rollback') {
          this._staged = null
          try {
            if (this.db.isTransaction) { this.db.exec('ROLLBACK') }
          } catch (err) {
            err = Err.wrapError(err)
            if (Err.isCorruptionError(err)) { throw Err.wrapError(err, Err.REPAIR_CORRUPT) }
            throw Err.wrapError(err, err.code ?? Err.APPLY_ERROR, '(apply) ')
          }
          this._ack(msg)
          return
        }
        try {
          if (!this.db.isTransaction) {
            throw new Err.ErrorWithCode('DB2 staged transaction ended before commit', Err.MONSTER_ILLEGAL)
          }
          checkGeneration(this.db, 'monsterft_generation', this._seed)
          this.db.exec('COMMIT')
          this._staged = null
          this._checkpointer?.maybeFinishReset(this.db)
        } catch (err) {
          this._staged = null
          if (this.db.isTransaction) {
            try { this.db.exec('ROLLBACK') } catch {}
          }
          err = Err.wrapError(err)
          if (Err.isCorruptionError(err)) { throw Err.wrapError(err, Err.REPAIR_CORRUPT) }
          throw Err.wrapError(err, err.code ?? Err.APPLY_ERROR, '(apply) ')
        }
        this._ack(msg)
        return
      }
      if (this._staged !== null) {
        throw new Err.ErrorWithCode('Apply already has a staged transaction', Err.MONSTER_ILLEGAL)
      }
      if (msg.tickCount <= this.tickCount) {
        throw new Err.ErrorWithCode('Apply execution tickCount is not advancing', Err.MONSTER_ILLEGAL)
      }
      const deferCommit = msg.deferCommit ?? (msg.seq > 0n)
      if (msg.seq === 0n && deferCommit) {
        throw new Err.ErrorWithCode('Apply setup cannot defer commit', Err.RPC_ILLEGAL)
      }
      this.tickCount = msg.tickCount
      if (msg.scrub) {
        // Drop clean SQLite PCache pages before BEGIN IMMEDIATE pins Page 1.
        this.db.exec('PRAGMA shrink_memory')
      }
      // Hold the generation check, receipt read, and callback in one write
      // transaction so a replacement cannot claim DB2 during execution.
      this.db.exec('BEGIN IMMEDIATE')
      checkGeneration(this.db, 'monsterft_generation', this._seed)
      const previous = readApply(this.db)
      if (msg.seq <= previous.seq || (previous.seq === -1n && msg.seq !== 0n)) {
        throw new Err.ErrorWithCode('Apply sequence is not advancing', Err.MONSTER_ILLEGAL)
      }
      const work = Promise.resolve().then(() => this._execute(msg, deferCommit))
      this._work = work
      try {
        const result = await work
        this._throwIfStopped()
        this._work = null
        this._ack(msg, result)
      } catch (err) {
        this._staged = null
        if (this.db?.isTransaction) {
          try { this.db.exec('ROLLBACK') } catch {}
        }
        this._throwIfStopped()
        err = Err.wrapError(err)
        if (Err.isCorruptionError(err)) {
          throw Err.wrapError(err, Err.REPAIR_CORRUPT)
        }
        if (!msg.scrub || err.code !== Err.REPAIR_OUTSIDE) {
          throw Err.wrapError(err, err.code ?? Err.APPLY_ERROR, '(apply) ')
        }
        // No scrub receipt is committed. Proc persists the repair fence before
        // Gate coordinates shutdown, so Apply stays alive for that cleanup.
        this._send({ type: 'err', cid: msg.cid, tickCount: msg.tickCount,
          ...errorToWire(err, false) })
      } finally {
        if (this._work === work) { this._work = null }
      }
    } catch (err) {
      if (this._stopped) { return }
      err = Err.wrapError(err)
      const startupDb = !this._ready && ['open', 'ready'].includes(msg?.type)
      if (startupDb ? Err.isStartupCorruptionError(err) : Err.isCorruptionError(err)) {
        err = Err.wrapError(err, Err.REPAIR_CORRUPT)
      }
      let reply = null
      if (isCid(msg?.cid)) {
        reply = { type: 'err', cid: msg.cid, ...errorToWire(err, false) }
        if (msg.tickCount !== undefined) { reply.tickCount = msg.tickCount }
      }
      this._fatal(err, reply)
    }
  }
}

export { MonsterApply, MonsterApply as Apply }
