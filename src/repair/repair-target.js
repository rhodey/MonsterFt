import crypto from 'node:crypto'
import * as Err from '../error.js'
import * as wire from '../wire.js'
import { raftSchemas, MAX_UINT64, ZERO_HASH } from '../util.js'
import { entryHash } from '../utilm.js'
import * as utilr from './utilr.js'
import { PROCS, databasePaths } from '../storage.js'
import {
  pinRepairImage, openRepairWriter, openDb1LogWriter, packedGroupDigest,
  writeRepairMarker, removeRepairMarker, readPreservedElection, finalizeRepair,
} from './repair-pages.js'

const DB2_READ_CONCURRENCY = 4

const error = (message, code) => new Err.ErrorWithCode(message, code)
const same = (a, b) => wire.encodePayload(a).equals(wire.encodePayload(b))
const noop = () => {}
const randomRpcCid = () => {
  const value = crypto.randomBytes(8).readBigUInt64LE(0)
  return value === 0n ? 1n : value
}

function envelope(gate, frame) {
  const value = wire.decodeFrame(frame)
  if (value?.to !== gate.id || !gate.nodes.includes(value.message?.from) ||
      value.message.from === gate.id) {
    throw error('repair envelope is illegal', Err.RPC_ILLEGAL)
  }
  return value.message
}

// Runs only after all previous owners have stopped. This object is the only
// owner of target maintenance writers; retiring it prohibits later page work.
class RepairTarget {
  constructor(gate, settings) {
    this.gate = gate
    this.settings = settings
    this.attempt = crypto.randomUUID()
    this.session = null
    this.admission = null
    this.observedTerm = -1n
    this.active = true
    this.requests = new Map()
    this.waiters = new Set()
    this.writers = []
    this.failure = null
    this.nextCid = randomRpcCid()
    this.timer = setTimeout(() => this.close(
      error('online repair deadline expired', Err.REPAIR_TIMEOUT),
    ), Math.max(0, settings.deadline - Date.now()))
  }

  nextRpcCid() {
    const cid = this.nextCid
    this.nextCid = cid === MAX_UINT64 ? 1n : cid + 1n
    return cid
  }

  checkActive = () => {
    if (!this.active) { throw this.failure ?? error('repair is retired', Err.NODE_NOT_OPEN) }
    if (Date.now() >= this.settings.deadline) {
      const failure = error('online repair deadline expired', Err.REPAIR_TIMEOUT)
      this.close(failure)
      throw failure
    }
  }

  close(reason = null) {
    if (!this.active) { return }
    this.active = false
    this.failure = reason ?? error('repair is retired', Err.NODE_NOT_OPEN)
    clearTimeout(this.timer)
    for (const request of [...this.requests.values()]) { request.finish(this.failure) }
    for (const finish of [...this.waiters]) { finish(this.failure) }
    for (const writer of this.writers.splice(0)) {
      try { writer.close() } catch (err) { this.gate._emitSafe('warn', Err.wrapError(err)) }
    }
  }

  wait() {
    this.checkActive()
    return new Promise((resolve, reject) => {
      const finish = (err) => {
        if (!this.waiters.delete(finish)) { return }
        clearTimeout(timer)
        err ? reject(err) : resolve()
      }
      const timer = setTimeout(finish, this.settings.retryms)
      this.waiters.add(finish)
    })
  }

  receive(frame) {
    if (!this.active) { return }
    let message
    try { message = envelope(this.gate, frame) }
    catch (err) { this.gate._emitSafe('warn', Err.wrapError(err)); return }
    const session = this.session ?? this.admission
    const schema = message.type === 'append' ? raftSchemas.append
      : message.type === 'vote_request' ? raftSchemas.voteRequest
      : message.type === 'commit' ? raftSchemas.commit : null
    if (schema?.safeParse(message).success) {
      if (message.term > this.observedTerm) { this.observedTerm = message.term }
      if (session && message.term > session.term) {
        this.close(error('repair term changed', Err.TERM_DIFF))
        return
      }
    }
    const request = this.requests.get(message.cid)
    if (!request || request.to !== message.from) { return }
    if (message.type !== 'ack' && message.type !== 'err') {
      request.finish(error('repair response type is illegal', Err.RPC_ILLEGAL))
      return
    }
    request.finish(message.type === 'err' ? wire.errorFromWire(message.error ?? message) : null, message)
  }

  async request(to, type, fields, retry = true) {
    const pages = type === 'repair_read_db1' || type === 'repair_read_db2'
    const timeout = this.settings.rpcTimeout * (pages ? this.gate.nodes.length : 1)
    while (true) {
      this.checkActive()
      try {
        return await new Promise((resolve, reject) => {
          const cid = this.nextRpcCid()
          const finish = (err, reply) => {
            const pending = this.requests.get(cid)
            if (!pending) { return }
            this.requests.delete(cid)
            clearTimeout(pending.timer)
            err ? reject(err) : resolve(reply)
          }
          const timer = setTimeout(() => finish(error(`${type} timeout`, Err.RPC_TIMEOUT)),
            Math.min(timeout, this.settings.deadline - Date.now()))
          this.requests.set(cid, { to, finish, timer })
          try {
            Promise.resolve(this.gate._send(to, wire.encodeFrame({ to, message: {
              from: this.gate.id, type, cid, ...fields,
            } }))).catch((err) => finish(Err.wrapError(err, Err.SEND_ERROR)))
          } catch (err) { finish(Err.wrapError(err, Err.SEND_ERROR)) }
        })
      } catch (err) {
        if (!retry || ![Err.RPC_TIMEOUT, Err.SEND_ERROR].includes(err.code)) { throw err }
        await this.wait()
      }
    }
  }

  async inventory() {
    let image
    try {
      image = pinRepairImage(databasePaths(this.settings.databasePath).apply, 'db2')
      const result = await image.targetInventory(this.settings.repairPages, { checkActive: this.checkActive })
      return { ...result, pageSize: image.pageSize, autoVacuum: image.autoVacuum }
    } catch (err) {
      this.checkActive()
      return null
    } finally { image?.close() }
  }

  async admit() {
    while (true) {
      this.checkActive()
      const responses = await Promise.allSettled(this.gate.nodes.filter((id) => id !== this.gate.id)
        .map((id) => this.request(id, 'repair_discover', {}, false)))
      const byLeader = new Map()
      for (const item of responses) {
        if (item.status !== 'fulfilled') { continue }
        const { leader, term } = item.value
        if (!this.gate.nodes.includes(leader) || leader === this.gate.id ||
            typeof term !== 'bigint' || term < 0n) { continue }
        const existing = byLeader.get(leader)
        if (existing === undefined || term > existing) { byLeader.set(leader, term) }
      }
      const leaders = [...byLeader.entries()].map(([leader, term]) => ({ leader, term }))
        .sort((a, b) => a.term > b.term ? -1 : a.term < b.term ? 1 : a.leader.localeCompare(b.leader))
      for (const { leader, term } of leaders) {
        if (term < this.observedTerm) { continue }
        try {
          const reply = await this.request(leader, 'repair_request', {
            term, attempt: this.attempt, repairPages: this.settings.repairPages,
          })
          this.checkActive()
          if (reply.accepted !== true || reply.attempt !== this.attempt ||
              reply.leader !== leader || reply.term !== term) {
            throw error('repair admission response is illegal', Err.RPC_ILLEGAL)
          }
          if (term < this.observedTerm) { continue }
          this.admission = { target: this.gate.id, attempt: this.attempt, leader, term }
          return reply
        } catch (err) {
          if (![Err.NOT_LEADER, Err.TERM_DIFF, Err.REPAIR_BUSY].includes(err.code)) { throw err }
        }
      }
      await this.wait()
    }
  }

  async status(admission) {
    while (true) {
      const reply = await this.request(admission.leader, 'repair_status', {
        attempt: this.attempt, term: admission.term,
      })
      if (reply.pending === true) { await this.wait(); continue }
      const parsed = utilr.repairStatusSchema.safeParse(reply)
      if (!parsed.success) { throw error('repair status is illegal', Err.RPC_ILLEGAL) }
      const { session, boundary, db2 } = reply
      if (session.target !== this.gate.id || session.attempt !== this.attempt ||
          session.leader !== admission.leader || session.term !== admission.term ||
          boundary.seq !== session.seq || !same(boundary.hash, session.hash) ||
          (db2.pageSize & (db2.pageSize - 1)) !== 0 ||
          db2.repairPages !== this.settings.repairPages ||
          utilr.hashCount(db2.hashes) !== Math.ceil(db2.pageCount / db2.repairPages)) {
        throw error('repair status is illegal', Err.RPC_ILLEGAL)
      }
      this.session = session
      return { session, boundary, db2 }
    }
  }

  async readDb2(group, start, count, pageSize, expectedHash) {
    const reply = await this.request(this.session.leader, 'repair_read_db2', {
      session: this.session, group,
    })
    if (!utilr.sameSession(reply.session, this.session) ||
        !utilr.packedPagesSchema.safeParse(reply).success ||
        reply.start !== start || reply.count !== count ||
        reply.pages.byteLength !== count * pageSize) {
      throw error('repair page response is illegal', Err.RPC_ILLEGAL)
    }
    const digest = packedGroupDigest(reply.start, reply.count, reply.kinds, reply.pages)
    if (!digest.equals(Buffer.from(expectedHash))) {
      throw error('repair group digest mismatch', Err.RPC_ILLEGAL)
    }
    return reply
  }

  async readLog(toSeq) {
    const reply = await this.request(this.session.leader, 'repair_read_db1', {
      session: this.session,
      toSeq,
      maxEntries: this.settings.rpcMax,
      maxBytes: this.settings.rpcMaxBytes,
    })
    if (!utilr.sameSession(reply.session, this.session) ||
        typeof reply.done !== 'boolean' ||
        !Array.isArray(reply.entries)) {
      throw error('repair DB1 log response is illegal', Err.RPC_ILLEGAL)
    }
    return reply
  }

  async install(inventory, status) {
    const { db2, boundary } = status
    this.checkActive()
    const election = readPreservedElection(this.settings.databasePath)
    writeRepairMarker(this.settings.databasePath, { session: this.session, boundary, election })
    const paths = databasePaths(this.settings.databasePath)
    const options = { checkActive: this.checkActive }
    const db1Writers = PROCS.map((role) => {
      const writer = openDb1LogWriter(paths[role], options)
      this.writers.push(writer)
      return writer
    })
    const full = inventory === null || inventory.pageSize !== db2.pageSize ||
      inventory.autoVacuum !== db2.autoVacuum
    const db2Writer = openRepairWriter(paths.apply, db2, { full, ...options })
    this.writers.push(db2Writer)
    let toSeq = boundary.seq
    let expectedHash = Buffer.from(boundary.hash)
    let receivedBoundary = false
    while (true) {
      this.checkActive()
      const reply = await this.readLog(toSeq)
      if (reply.entries.length === 0) {
        if (!receivedBoundary || !reply.done) {
          throw error('DB1 repair log ended prematurely', Err.RPC_ILLEGAL)
        }
        break
      }
      let expectedSeq = toSeq
      const batch = []
      for (const raw of reply.entries) {
        const parsed = utilr.db1LogEntrySchema.safeParse(raw)
        if (!parsed.success) { throw error('DB1 repair log entry is illegal', Err.RPC_ILLEGAL) }
        const row = parsed.data
        const prevHash = Buffer.from(row.prevHash)
        const entry = Buffer.from(row.entry)
        const storedHash = Buffer.from(row.entryHash)
        if (row.seq !== expectedSeq) {
          throw error('DB1 repair log sequence gap', Err.RPC_ILLEGAL)
        }
        if (row.seq === 0n && !prevHash.equals(ZERO_HASH)) {
          throw error('DB1 repair genesis prev_hash must be zero', Err.RPC_ILLEGAL)
        }
        if (!entryHash(row.seq, row.term, prevHash, entry).equals(storedHash)) {
          throw error('DB1 repair log entry hash mismatch', Err.RPC_ILLEGAL)
        }
        if (!storedHash.equals(expectedHash)) {
          throw error('DB1 repair log hash chain mismatch', Err.RPC_ILLEGAL)
        }
        batch.push({ seq: row.seq, term: row.term, prevHash, entry, entryHash: storedHash })
        receivedBoundary = true
        expectedSeq = row.seq - 1n
        expectedHash = prevHash
      }
      for (const writer of db1Writers) { writer.writeBatch(batch) }
      if (reply.done || expectedSeq < 0n) { break }
      toSeq = expectedSeq
    }
    if (!receivedBoundary) {
      throw error('DB1 repair boundary entry was not received', Err.RPC_ILLEGAL)
    }
    for (const writer of db1Writers) { writer.finish() }
    const groupCount = utilr.hashCount(db2.hashes)
    const oldCount = full ? 0 : inventory.hashes.length
    const groups = []
    for (let index = 0; index < groupCount; index++) {
      const localHash = index < oldCount ? inventory.hashes[index] : null
      if (full || localHash === null || !utilr.hashSlice(db2.hashes, index).equals(localHash)) {
        groups.push(index)
      }
    }
    let next = 0
    const workerCount = Math.min(DB2_READ_CONCURRENCY, groups.length)
    await Promise.all(Array.from({ length: workerCount }, async () => {
      while (next < groups.length) {
        const group = groups[next++]
        const start = group * db2.repairPages + 1
        const count = Math.min(db2.repairPages, db2.pageCount - start + 1)
        const expectedHash = utilr.hashSlice(db2.hashes, group)
        const reply = await this.readDb2(group, start, count, db2.pageSize, expectedHash)
        this.checkActive()
        db2Writer.writePacked(reply.start, reply.count, reply.pages)
      }
    }))
    db2Writer.finish(db2.pageCount)
    this.writers.length = 0
    await finalizeRepair(this.settings.databasePath, {
      db2: { ...db2, groupPages: db2.repairPages }, boundary, election,
    }, options)
    this.checkActive()
    this.close()
    removeRepairMarker(this.settings.databasePath)
  }

  async run() {
    let inventoryPromise = null
    try {
      const admission = await this.admit()
      inventoryPromise = this.inventory()
      const [inventory, status] = await Promise.all([inventoryPromise, this.status(admission)])
      await this.install(inventory, status)
      return this.session
    } catch (err) {
      const session = this.session ?? this.admission
      if (session !== null) {
        try {
          Promise.resolve(this.gate._send(session.leader, wire.encodeFrame({
            to: session.leader, message: {
              from: this.gate.id, type: 'repair_cancel', cid: this.nextRpcCid(), session,
            },
          }))).catch(noop)
        } catch { }
      }
      this.close(err)
      if (inventoryPromise !== null) { await inventoryPromise.catch(noop) }
      throw err
    }
  }
}

// Activation is final. This notifier can restore donor replication and release
// snapshots, but it never has access to installation writers or the marker.
class RepairInstalled {
  constructor(gate, session, settings) {
    this.gate = gate
    this.session = session
    this.settings = settings
    this.cid = null
    this.nextCid = randomRpcCid()
    this.timer = null
    this.active = true
    this.change = (status) => {
      if (status.term > session.term || (status.term === session.term &&
          status.leader !== null && status.leader !== session.leader)) { this.close() }
    }
  }

  start() {
    this.gate.on('change', this.change)
    this.change(this.gate)
    this.send()
  }

  nextRpcCid() {
    const cid = this.nextCid
    this.nextCid = cid === MAX_UINT64 ? 1n : cid + 1n
    return cid
  }

  send() {
    if (!this.active || !this.gate.isOpen) { return }
    const cid = this.cid = this.nextRpcCid()
    const retry = () => { if (this.cid === cid) { this.retry() } }
    this.timer = setTimeout(retry, this.settings.rpcTimeout)
    try {
      Promise.resolve(this.gate._send(this.session.leader, wire.encodeFrame({
        to: this.session.leader, message: {
          from: this.gate.id, type: 'repair_installed', cid, session: this.session,
        },
      }))).catch(retry)
    } catch { retry() }
  }

  retry() {
    if (!this.active) { return }
    clearTimeout(this.timer)
    this.cid = null
    this.timer = setTimeout(() => this.send(), this.settings.retryms)
  }

  receive(frame) {
    if (!this.active) { return false }
    let message
    try { message = envelope(this.gate, frame) } catch { return false }
    if (message.cid !== this.cid || message.from !== this.session.leader) { return false }
    if (message.type === 'ack') { this.close() }
    else if (message.type === 'err') {
      const code = (message.error ?? message).code
      if ([Err.NOT_LEADER, Err.TERM_DIFF, Err.REPAIR_FAILED].includes(code)) { this.close() }
      else { this.retry() }
    } else { return false }
    return true
  }

  close() {
    if (!this.active) { return }
    this.active = false
    this.cid = null
    clearTimeout(this.timer)
    this.gate.removeListener('change', this.change)
  }
}

export { RepairTarget, RepairInstalled }
