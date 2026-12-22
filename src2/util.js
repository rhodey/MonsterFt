import fs from 'node:fs'
import path from 'node:path'
import xxhash from 'xxhash-addon'
import * as Err from './error.js'

const { XXHash128 } = xxhash
const HASH_BYTES = 16
const ZERO_HASH = Buffer.alloc(HASH_BYTES)
const MAX_INT = 9_223_372_036_854_775_807n
const MAX_UINT64 = 18_446_744_073_709_551_615n

const DEFAULT_RPL_MAX = 1_024
const DEFAULT_RPL_MAX_BYTES = 32 * 1024 * 1024

const isCid = (cid) => typeof cid === 'bigint' && cid >= 1n && cid <= MAX_UINT64
const isView = (view) => typeof view === 'bigint' && view >= 0n && view <= MAX_INT
const isSeq = (seq) => typeof seq === 'bigint' && seq >= -1n && seq <= MAX_INT
const isNonNegSeq = (seq) => typeof seq === 'bigint' && seq >= 0n && seq <= MAX_INT
const isHash = (buf) => buf instanceof Uint8Array && buf.length === HASH_BYTES
const isAttempt = (attempt) => typeof attempt === 'string' && attempt.length >= 32

class BoundedSet {
  constructor(maxSize = 1_024) {
    this._max = maxSize
    this._set = new Set()
  }
  get size() { return this._set.size }
  has(value) { return this._set.has(value) }
  add(value) {
    if (this._set.has(value)) {
      this._set.delete(value)
      this._set.add(value)
      return this
    }
    if (this._set.size >= this._max) {
      const oldest = this._set.values().next().value
      this._set.delete(oldest)
    }
    this._set.add(value)
    return this
  }
  clear() { this._set.clear() }
}

const asBuffer = (bytes) => {
  if (bytes === null || bytes === undefined) { return null }
  if (Buffer.isBuffer(bytes)) { return bytes }
  if (!(bytes instanceof Uint8Array)) { return null }
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
}

// XXH3-128, seed zero, canonical big-endian 16-byte Buffer output.
const hash = (bytes) => XXHash128.hash(asBuffer(bytes))

function hashParts(...parts) {
  const hasher = new XXHash128(Buffer.alloc(8))
  for (const part of parts) { hasher.update(asBuffer(part)) }
  return hasher.digest()
}

function defaultQuorum(n) {
  if (!Number.isSafeInteger(n) || n < 4) {
    throw new Err.ErrorWithCode('cluster must contain at least 4 nodes', Err.ARGUMENT_ILLEGAL)
  }
  return n - Math.floor((n - 1) / 3)
}

function validateQuorum(n, quorum) {
  if (!Number.isSafeInteger(n) || n < 4) {
    throw new Err.ErrorWithCode('cluster must contain at least 4 nodes', Err.ARGUMENT_ILLEGAL)
  }
  const minSafe = Math.floor(n / 2) + 1
  if (!Number.isSafeInteger(quorum) || quorum < minSafe || quorum > n || 2 * quorum - n < 2) {
    throw new Err.ErrorWithCode(
      `quorum must satisfy 2*quorum - N >= 2 and quorum <= N (got Q=${quorum} for N=${n})`,
      Err.ARGUMENT_ILLEGAL,
    )
  }
  return quorum
}

function leaderOf(nodes, view) {
  if (!Array.isArray(nodes) || nodes.length === 0 || !isView(view)) {
    throw new Err.ErrorWithCode('leaderOf arguments are illegal', Err.ARGUMENT_ILLEGAL)
  }
  return nodes[Number(view % BigInt(nodes.length))]
}

const byzantineTolerance = (n, quorum) => 2 * quorum - n - 1
const crashTolerance = (n, quorum) => n - quorum

function normalizeBftOptions(opts = {}) {
  const viewTimeout = opts.viewTimeout ?? 1_500
  const appendTimeout = opts.appendTimeout ?? 3_000
  const rpcMax = opts.rpcMax ?? DEFAULT_RPL_MAX
  const rpcMaxBytes = opts.rpcMaxBytes ?? DEFAULT_RPL_MAX_BYTES
  const heartbeatInterval = opts.heartbeatInterval ?? Math.max(10, Math.floor(viewTimeout * 0.3))
  const retryMs = opts.retryMs ?? Math.max(5, Math.floor(viewTimeout * 0.1))
  const rpcTimeout = opts.rpcTimeout ?? Math.max(10, Math.floor(viewTimeout * 0.3))

  for (const [name, value] of Object.entries({
    viewTimeout, appendTimeout, rpcMax, rpcMaxBytes,
    heartbeatInterval, retryMs, rpcTimeout,
  })) {
    if (!Number.isSafeInteger(value) || value < 1) {
      throw new Err.ErrorWithCode(`${name} is illegal`, Err.ARGUMENT_ILLEGAL)
    }
  }
  // Strictly derived from viewTimeout (never a public override).
  const viewChangeTimeout = Math.max(1, Math.floor(viewTimeout / 3))

  return {
    ...opts,
    viewTimeout,
    viewChangeTimeout,
    appendTimeout,
    rpcMax,
    rpcMaxBytes,
    heartbeatInterval,
    retryMs,
    rpcTimeout,
  }
}

function normalizeKeepOptions(opts = {}) {
  const target = opts.keepTarget === undefined ? 400_000 : opts.keepTarget
  if (!Number.isSafeInteger(target) || target < 0) {
    throw new Err.ErrorWithCode('keepTarget is illegal', Err.ARGUMENT_ILLEGAL)
  }
  if (target === 0) { return null }
  if (target < 2) {
    throw new Err.ErrorWithCode('keepTarget must be 0 or >= 2', Err.ARGUMENT_ILLEGAL)
  }
  const trigger = opts.keepTrigger === undefined ? target + 10_000 : opts.keepTrigger
  if (!Number.isSafeInteger(trigger) || trigger <= target) {
    throw new Err.ErrorWithCode('keepTrigger must exceed keepTarget', Err.ARGUMENT_ILLEGAL)
  }
  return { target: BigInt(target), trigger: BigInt(trigger) }
}

const oneShot = () => {
  let resolvePromise = null
  let rejectPromise = null
  let settled = false
  const promise = new Promise((resolve, reject) => {
    resolvePromise = resolve
    rejectPromise = reject
  })
  return {
    get settled() { return settled },
    resolve(value) {
      if (settled) { return false }
      settled = true
      resolvePromise(value)
      return true
    },
    reject(err) {
      if (settled) { return false }
      settled = true
      rejectPromise(err)
      return true
    },
    promise,
  }
}

const createSQLiteDirectory = (databasePath) => {
  try {
    fs.mkdirSync(path.dirname(databasePath), { recursive: true })
  } catch (err) {
    throw Err.wrapError(err, Err.FS_ERROR)
  }
}

const deleteSQLiteFiles = (databasePath) => {
  const files = [
    databasePath,
    `${databasePath}-journal`,
    `${databasePath}-wal`,
    `${databasePath}-shm`,
  ]
  try {
    for (const file of files) { fs.rmSync(file, { force: true }) }
  } catch (err) {
    throw Err.wrapError(err, Err.FS_ERROR)
  }
}

function envFlag(name, fallback = false) {
  const value = process.env[name]
  if (value === undefined) { return fallback }
  if (value === '0') { return false }
  if (value === '1') { return true }
  throw new Err.ErrorWithCode(`${name} must be 0 or 1`, Err.ARGUMENT_ILLEGAL)
}

function envPositiveInt(name, fallback) {
  const value = process.env[name]
  if (value === undefined) { return fallback }
  if (!/^[1-9]\d*$/.test(value)) {
    throw new Err.ErrorWithCode(`${name} must be a positive safe integer`, Err.ARGUMENT_ILLEGAL)
  }
  const parsed = Number(value)
  if (!Number.isSafeInteger(parsed)) {
    throw new Err.ErrorWithCode(`${name} must be a positive safe integer`, Err.ARGUMENT_ILLEGAL)
  }
  return parsed
}

export {
  HASH_BYTES,
  ZERO_HASH,
  MAX_INT,
  MAX_UINT64,
  DEFAULT_RPL_MAX,
  DEFAULT_RPL_MAX_BYTES,
  isCid,
  isView,
  isSeq,
  isNonNegSeq,
  isHash,
  isAttempt,
  BoundedSet,
  asBuffer,
  hash,
  hashParts,
  defaultQuorum,
  validateQuorum,
  leaderOf,
  byzantineTolerance,
  crashTolerance,
  normalizeBftOptions,
  normalizeKeepOptions,
  oneShot,
  createSQLiteDirectory,
  deleteSQLiteFiles,
  envFlag,
  envPositiveInt,
}
