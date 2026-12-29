import { parentPort, workerData } from 'node:worker_threads'
import * as Err from '../error.js'
import { readApply, checkGeneration } from '../utils.js'
import { databasePaths } from '../storage.js'
import { pinRepairImage } from './repair-pages.js'

const { state } = workerData
const equalBytes = (a, b) => Buffer.from(a).equals(Buffer.from(b))

let active = null

function isCurrent(gen) {
  return Atomics.load(state, 0) === gen
}

function checkActive(gen) {
  if (!isCurrent(gen)) {
    throw new Err.ErrorWithCode('repair snapshot is retired', Err.NODE_NOT_OPEN)
  }
}

function closeActive() {
  const prev = active
  active = null
  if (prev !== null) {
    try { prev.image.close() } catch { }
  }
  Atomics.store(state, 1, 0)
  Atomics.notify(state, 1)
}

function serializeError(err) {
  const wrapped = Err.wrapError(err)
  return {
    message: wrapped.message,
    code: wrapped.code ?? null,
    sqlCode: wrapped.sqlCode ?? null,
  }
}

function isOwnedBuffer(buf) {
  return buf instanceof Uint8Array &&
    buf.byteOffset === 0 &&
    buf.byteLength === buf.buffer.byteLength &&
    buf.buffer instanceof ArrayBuffer
}

function handleMessage(msg) {
  if (msg.type === 'shutdown') {
    closeActive()
    Atomics.store(state, 2, 0)
    Atomics.notify(state, 2)
    parentPort?.close()
    return
  }

  Atomics.store(state, 2, 1)
  try {
    if (msg.type === 'release') {
      if (active !== null && (msg.gen === null || active.gen <= msg.gen)) {
        closeActive()
      }
      parentPort?.postMessage({ id: msg.id, result: {} })
      return
    }

    if (msg.type === 'pin') {
      if (!isCurrent(msg.gen)) {
        parentPort?.postMessage({ id: msg.id, cancelled: true })
        return
      }
      closeActive()
      const image = pinRepairImage(databasePaths(msg.databasePath).apply, 'db2')
      try {
        checkActive(msg.gen)
        checkGeneration(image.db, 'monsterft_generation', msg.seed)
        const receipt = readApply(image.db)
        if (receipt.seq !== msg.receipt.seq ||
            !equalBytes(receipt.entry_hash, msg.receipt.entry_hash)) {
          throw new Err.ErrorWithCode('repair receipt coordinates differ', Err.MONSTER_ILLEGAL)
        }
        checkActive(msg.gen)
        active = { gen: msg.gen, pages: msg.pages, image }
        Atomics.store(state, 1, 1)
        const result = {
          receipt: {
            seq: receipt.seq,
            entry_hash: Buffer.from(receipt.entry_hash),
            local_digest: Buffer.from(receipt.local_digest),
          },
          pageCount: image.pageCount,
          pageSize: image.pageSize,
          autoVacuum: image.autoVacuum,
        }
        parentPort?.postMessage({ id: msg.id, result })
      } catch (err) {
        try { image.close() } catch { }
        Atomics.store(state, 1, 0)
        Atomics.notify(state, 1)
        if (!isCurrent(msg.gen)) {
          parentPort?.postMessage({ id: msg.id, cancelled: true })
        } else {
          parentPort?.postMessage({ id: msg.id, error: serializeError(err) })
        }
      }
      return
    }

    if (msg.type === 'inventory') {
      if (active === null || active.gen !== msg.gen || !isCurrent(msg.gen)) {
        parentPort?.postMessage({ id: msg.id, cancelled: true })
        return
      }
      const snapshot = active
      try {
        const result = snapshot.image.inventorySync(snapshot.pages, {
          checkActive: () => checkActive(msg.gen),
        })
        if (!isCurrent(msg.gen) || active !== snapshot) {
          parentPort?.postMessage({ id: msg.id, cancelled: true })
          return
        }
        const transfer = isOwnedBuffer(result.hashes) ? [result.hashes.buffer] : []
        parentPort?.postMessage({ id: msg.id, result }, transfer)
      } catch (err) {
        if (!isCurrent(msg.gen) || active !== snapshot) {
          parentPort?.postMessage({ id: msg.id, cancelled: true })
        } else {
          parentPort?.postMessage({ id: msg.id, error: serializeError(err) })
        }
      }
      return
    }

    if (msg.type === 'read') {
      if (active === null || active.gen !== msg.gen || !isCurrent(msg.gen)) {
        parentPort?.postMessage({ id: msg.id, cancelled: true })
        return
      }
      const snapshot = active
      const groupCount = Math.ceil(snapshot.image.pageCount / snapshot.pages)
      if (!Number.isInteger(msg.group) || msg.group < 0 || msg.group >= groupCount) {
        parentPort?.postMessage({
          id: msg.id,
          error: serializeError(new Err.ErrorWithCode(
            'Apply repair group is outside the snapshot',
            Err.RPC_ILLEGAL,
          )),
        })
        return
      }
      try {
        snapshot.image.prepareSync({ checkActive: () => checkActive(msg.gen) })
        const start = msg.group * snapshot.pages + 1
        const count = Math.min(snapshot.pages, snapshot.image.pageCount - start + 1)
        const result = snapshot.image.pagesPacked(start, count)
        if (!isCurrent(msg.gen) || active !== snapshot) {
          parentPort?.postMessage({ id: msg.id, cancelled: true })
          return
        }
        const transfer = []
        if (isOwnedBuffer(result.kinds)) { transfer.push(result.kinds.buffer) }
        if (isOwnedBuffer(result.pages)) { transfer.push(result.pages.buffer) }
        parentPort?.postMessage({ id: msg.id, result }, transfer)
      } catch (err) {
        if (!isCurrent(msg.gen) || active !== snapshot) {
          parentPort?.postMessage({ id: msg.id, cancelled: true })
        } else {
          parentPort?.postMessage({ id: msg.id, error: serializeError(err) })
        }
      }
      return
    }

    parentPort?.postMessage({
      id: msg.id,
      error: serializeError(new Err.ErrorWithCode('unknown DB2 worker request', Err.RPC_ILLEGAL)),
    })
  } finally {
    Atomics.store(state, 2, 0)
    Atomics.notify(state, 2)
  }
}

parentPort?.on('message', handleMessage)
