import fs from 'node:fs'
import path from 'node:path'
import xxhash from 'xxhash-addon'
import { z } from 'zod'
import * as Err from './error.js'

const { XXHash128 } = xxhash
const HASH_BYTES = 16
const ZERO_HASH = Buffer.alloc(HASH_BYTES)
const MAX_INT = 9_223_372_036_854_775_807n
const MAX_UINT64 = 18_446_744_073_709_551_615n

// Maximum log entries per replication page.
const DEFAULT_RPL_MAX = 1024
// Payload bytes per page (32 MiB); one oversized entry is allowed.
const DEFAULT_RPL_MAX_BYTES = 32 * 1024 * 1024

const isCid = (cid) => typeof cid === 'bigint' && cid >= 1n && cid <= MAX_UINT64
const isAttempt = (attempt) => typeof attempt === 'string' && attempt.length >= 32
const isTerm = (term) => typeof term === 'bigint' && term >= 0n && term <= MAX_INT
const isSeq = (seq) => typeof seq === 'bigint' && seq >= -1n && seq <= MAX_INT
const isSeed = (seed) => Buffer.isBuffer(seed) && seed.length === 16 &&
  seed.some((byte) => byte !== 0)

const isRpc = (msg) => msg !== null && typeof msg === 'object' &&
  !Array.isArray(msg) && !(msg instanceof Uint8Array) &&
  typeof msg.type === 'string'

const schemas = {
  id: z.string().min(1),
  cid: z.custom(isCid),
  attempt: z.custom(isAttempt),
  term: z.bigint().min(0n).max(MAX_INT),
  seq: z.bigint().min(-1n).max(MAX_INT),
  nonnegativeSeq: z.bigint().min(0n).max(MAX_INT),
  tickCount: z.bigint().min(0n).max(MAX_INT),
  timems: z.number().int().min(0),
  buffer: z.custom(Buffer.isBuffer),
  bytes: z.custom((value) => value instanceof Uint8Array),
  digest: z.custom((value) => value instanceof Uint8Array && value.length === HASH_BYTES),
  hash: z.custom((value) => Buffer.isBuffer(value) && value.length === HASH_BYTES),
  seed: z.custom(isSeed),
  rpc: z.custom(isRpc),
}

const logRecordSchema = z.looseObject({ term: schemas.term, entry: schemas.bytes })
const logSchemas = {
  record: logRecordSchema,
  row: logRecordSchema.extend({
    seq: schemas.nonnegativeSeq,
    prev_hash: schemas.digest,
    entry_hash: schemas.digest,
  }),
  election: z.looseObject({ term: schemas.term, votedFor: schemas.id.nullable() }),
  electionRow: z.looseObject({
    current_term: schemas.term,
    voted_for: schemas.id.nullable(),
    row_hash: schemas.digest,
  }),
}

const ack_err = z.looseObject({
  type: z.enum(['ack', 'err']), cid: schemas.cid, term: schemas.term,
})
const raftSchemas = {
  ack_err,
  voteRequest: z.looseObject({
    type: z.literal('vote_request'), term: schemas.term,
    termP: schemas.seq, seqP: schemas.seq,
  }).refine((msg) => (msg.seqP === -1n) === (msg.termP === -1n), { path: ['seqP'] }),
  vote: z.looseObject({
    type: z.literal('vote'), term: schemas.term, voteGranted: z.boolean(),
    termP: schemas.seq, seqP: schemas.seq,
  }),
  commit: z.looseObject({
    type: z.literal('commit'), term: schemas.term, seq: schemas.nonnegativeSeq,
  }),
  append: z.looseObject({
    type: z.literal('append'), cid: schemas.cid, term: schemas.term,
    termP: schemas.seq, seqP: schemas.seq, commitSeq: schemas.seq,
    data: z.array(z.looseObject({ term: schemas.term, entry: schemas.buffer })).min(1).optional(),
    replCancelled: z.boolean().optional(),
  }).refine((msg) => msg.data === undefined
    ? msg.replCancelled !== undefined : msg.replCancelled === undefined,
  { path: ['replCancelled'] }).refine((msg) => msg.seqP < MAX_INT &&
    (msg.data === undefined || msg.seqP + BigInt(msg.data.length) <= MAX_INT),
  { path: ['seqP'] }),
}

function normalizeRaftOptions(opts = {}) {
  const options = {
    ...opts,
    electionTimeout: opts.electionTimeout === undefined ? 1500 : opts.electionTimeout,
    appendTimeout: opts.appendTimeout === undefined ? 3000 : opts.appendTimeout,
    rpcMax: opts.rpcMax === undefined ? DEFAULT_RPL_MAX : opts.rpcMax,
    rpcMaxBytes: opts.rpcMaxBytes === undefined ? DEFAULT_RPL_MAX_BYTES : opts.rpcMaxBytes,
  }
  for (const name of ['electionTimeout', 'appendTimeout', 'rpcMax', 'rpcMaxBytes']) {
    if (!Number.isSafeInteger(options[name]) || options[name] < (name === 'electionTimeout' ? 10 : 1)) {
      throw new Err.ErrorWithCode(`${name} is illegal`, Err.ARGUMENT_ILLEGAL)
    }
  }
  return options
}

const raftRetryMs = (electionTimeout) => Math.max(2, electionTimeout * 0.1)
const raftRpcTimeout = (electionTimeout) => electionTimeout * 0.3

// The native addon requires Buffers. Preserve the exact view without copying.
const asBuffer = (bytes) => Buffer.isBuffer(bytes) ? bytes :
  Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)

// XXH3-128, seed zero, canonical big-endian output.
const hash = (bytes) => XXHash128.hash(asBuffer(bytes))

function hashParts(...parts) {
  const hasher = new XXHash128(Buffer.alloc(8))
  for (const part of parts) { hasher.update(asBuffer(part)) }
  return hasher.digest()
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
    get settled() {
      return settled
    },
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
    `${databasePath}.corrupt`,
  ]
  try {
    for (const file of files) {
      fs.rmSync(file, { force: true })
    }
  } catch (err) {
    throw Err.wrapError(err, Err.FS_ERROR)
  }
}

function firstIssue(issues) {
  const issue = issues[0]
  if (issue.code !== 'invalid_union' || !issue.errors?.length) { return issue }
  // Prefer the branch whose literal tags matched before reporting its field.
  const branch = issue.errors.find((errors) =>
    !errors.some((error) => error.code === 'invalid_value')) ?? issue.errors[0]
  const nested = firstIssue(branch)
  return { ...nested, path: [...issue.path, ...nested.path] }
}

function validate(schema, value, label, code = Err.RPC_ILLEGAL) {
  if (schema.validate(value)) { return value }
  const issue = firstIssue(schema.safeParse(value).error.issues)
  const path = issue.path.reduce((text, key) => {
    if (typeof key === 'number') { return `${text}[${key}]` }
    const separator = text ? '.' : ''
    return `${text}${separator}${String(key)}`
  }, '')
  const problem = code === Err.LOG_CORRUPT || code === Err.MONSTER_CORRUPT ? 'corrupt' : 'illegal'
  const location = path ? `${label} ${path}` : label
  throw new Err.ErrorWithCode(`${location} is ${problem}`, code)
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
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new Err.ErrorWithCode(`${name} must be a positive safe integer`, Err.ARGUMENT_ILLEGAL)
  }
  return parsed
}

export {
  MAX_UINT64,
  isCid, isAttempt, isTerm, isSeq, isSeed,
  isRpc,
  schemas, logSchemas, raftSchemas, validate,
  normalizeRaftOptions, raftRetryMs, raftRpcTimeout,
  HASH_BYTES, ZERO_HASH, hash, hashParts,
  oneShot, envFlag, envPositiveInt,
  createSQLiteDirectory,
  deleteSQLiteFiles,
}
