import { z } from 'zod'
import * as Err from '../error.js'
import { schemas, validate } from '../util.js'
import { errorFromWire, errorToWire } from '../wire.js'

const page = z.number().int().min(1).max(0xfffffffe)
const scrubSchema = z.object({
  start: page, count: page, cycleEnd: page,
}).refine((range) => range.start + range.count - 1 <= range.cycleEnd)
const scrubResultSchema = z.object({
  pageCount: page,
  digest: schemas.digest,
})
const fenceSchema = z.looseObject({
  type: z.literal('fence'),
  code: z.union([z.literal(Err.REPAIR_NO_QUORUM), z.literal(Err.REPAIR_OUTSIDE), z.literal(Err.REPAIR_NO_REPL)]),
})
const format = z.looseObject({
  pageCount: page, pageSize: z.number().int().min(512).max(65536),
  autoVacuum: z.number().int().min(0).max(2),
})
const toBuffer = (bytes) => Buffer.isBuffer(bytes)
  ? bytes
  : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
const hashesSchema = schemas.bytes.refine((bytes) => bytes.byteLength % 16 === 0)
const hashCount = (hashes) => hashes.byteLength / 16
const hashSlice = (hashes, index) => toBuffer(hashes).subarray(index * 16, (index + 1) * 16)
const hashHexAt = (hashes, index) => toBuffer(hashes).toString('hex', index * 16, (index + 1) * 16)
const hashEqualsAt = (left, right, index) => hashSlice(left, index).equals(hashSlice(right, index))
const hashesEqual = (left, right) => toBuffer(left).equals(toBuffer(right))
const copyHash = (src, dst, index) => toBuffer(src).copy(dst, index * 16, index * 16, (index + 1) * 16)
const attemptSchema = z.object({
  target: schemas.id, attempt: schemas.attempt, leader: schemas.id, term: schemas.term,
})
const sessionSchema = attemptSchema.extend({ seq: schemas.nonnegativeSeq, hash: schemas.digest })
const request = z.looseObject({ cid: schemas.cid })
const sessionRequest = request.extend({ session: sessionSchema })
const scrubMetaSchema = z.object({
  nextPage: page,
  cycleEnd: z.number().int().min(0).max(0xfffffffe),
})
const db1LogEntrySchema = z.object({
  seq: schemas.nonnegativeSeq,
  term: schemas.term,
  prevHash: schemas.digest,
  entry: schemas.bytes,
  entryHash: schemas.digest,
})
const readRequest = sessionRequest.extend({
  toSeq: schemas.nonnegativeSeq,
  maxEntries: z.number().int().min(1),
  maxBytes: z.number().int().min(1),
})
const groupRequest = sessionRequest.extend({ group: z.number().int().min(0) })
const receiptSchema = z.object({
  seq: schemas.nonnegativeSeq, entry_hash: schemas.digest, local_digest: schemas.digest,
})
const errorSchema = z.looseObject({
  message: z.string(), code: z.number().int().nullable().optional(),
  sqlCode: z.number().int().nullable().optional(),
})
const releaseRequest = request.extend({ session: z.union([sessionSchema, attemptSchema]) })
const repairBeginSchema = z.object({
  type: z.literal('repair_begin'), session: attemptSchema, repairPages: page,
})
const reportSchema = format.extend({
  receipt: receiptSchema,
  hashes: hashesSchema,
})
const clusterRequests = {
  repair_discover: request,
  repair_request: request.extend({ term: schemas.term, attempt: schemas.attempt, repairPages: page }),
  repair_status: request.extend({ attempt: schemas.attempt, term: schemas.term }),
  repair_read_db1: readRequest,
  repair_read_db2: groupRequest,
  repair_installed: sessionRequest,
  repair_cancel: releaseRequest,
  repair_release: releaseRequest,
  repair_pinned: sessionRequest.extend({
    receipt: receiptSchema,
    pageCount: page,
  }),
  repair_report: sessionRequest.extend({ report: reportSchema.optional(), error: z.looseObject({ message: z.string() }).optional() })
    .refine((message) => (message.report !== undefined) !== (message.error !== undefined)),
  repair_fetch: groupRequest,
}

const localApplyRequests = {
  repair_db2_pin: sessionRequest.extend({ receipt: receiptSchema, pages: page }),
  repair_db2_inventory: sessionRequest,
  repair_db2_read: groupRequest,
  repair_db2_release: releaseRequest,
}
const resultReply = (identity, result) => z.union([
  identity.extend({ result, error: z.undefined().optional() }),
  identity.extend({ result: z.undefined().optional(), error: errorSchema }),
])
const inventoryResult = resultReply(sessionRequest, z.object({
  pageCount: page, hashes: hashesSchema,
}))
const repairPagesSchema = z.array(z.object({
  pgno: page, type: z.number().int().min(0).max(3), canonical: schemas.bytes,
}))
const packedPagesSchema = z.object({
  start: page,
  count: page,
  kinds: schemas.bytes,
  pages: schemas.bytes,
}).refine((data) => {
  if (data.start + data.count - 1 > 0xfffffffe) { return false }
  if (data.kinds.byteLength !== data.count) { return false }
  if (data.pages.byteLength === 0 || data.pages.byteLength % data.count !== 0) { return false }
  const pageSize = data.pages.byteLength / data.count
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0) { return false }
  for (let i = 0; i < data.count; i++) {
    if (data.kinds[i] > 3) { return false }
  }
  return true
})
const repairStatusSchema = z.looseObject({
  session: sessionSchema,
  boundary: z.looseObject({
    seq: schemas.nonnegativeSeq,
    hash: schemas.digest,
    term: schemas.term,
    receipt: receiptSchema,
    scrubMeta: scrubMetaSchema,
  }),
  db2: format.extend({
    repairPages: page,
    hashes: hashesSchema,
  }),
})
const repairReplySchemas = {
  repair_db2_pin_result: resultReply(sessionRequest, format.extend({ receipt: receiptSchema })),
  repair_db2_inventory_result: inventoryResult,
  repair_db2_read_result: resultReply(sessionRequest, packedPagesSchema),
  repair_db2_release_result: resultReply(releaseRequest, z.object({})),
}
const repairInputSchemas = {
  repair_db2_pin_result: z.object({ frame: schemas.buffer }),
  repair_db2_inventory_result: z.object({ frame: schemas.buffer }),
  repair_db2_read_result: z.object({ frame: schemas.buffer }),
  repair_db2_release_result: z.object({ frame: schemas.buffer }),
}
const inventoryResultSchema = z.object({
  type: z.literal('repair_db2_inventory_result'),
  reply: inventoryResult,
})

const normalizeScrubOptions = (opts) => {
  const { scrubPages = 4_096, scrubInterval = 4_000 } = opts
  if (scrubPages === 0) { return null }
  for (const [name, value] of Object.entries({ scrubPages, scrubInterval })) {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new Err.ErrorWithCode(`${name} must be a nonnegative safe integer`, Err.ARGUMENT_ILLEGAL)
    }
  }
  if (scrubPages > 0xfffffffe || scrubInterval === 0) {
    throw new Err.ErrorWithCode(
      'scrub requires scrubPages <= 4294967294 and a positive scrubInterval', Err.ARGUMENT_ILLEGAL,
    )
  }
  return {
    pages: scrubPages,
    interval: scrubInterval,
  }
}

const normalizeRepairOptions = ({ repairPages = 1_024, repairTimeout = 3_600_000 }) => {
  if (!Number.isSafeInteger(repairPages) || repairPages < 0 || repairPages > 0xfffffffe ||
      !Number.isSafeInteger(repairTimeout) || repairTimeout < 0 ||
      (repairPages === 0) !== (repairTimeout === 0)) {
    throw new Err.ErrorWithCode('repairPages and repairTimeout must both be positive or both zero', Err.ARGUMENT_ILLEGAL)
  }
  return { repairPages, repairTimeout }
}

const attemptKey = (session) => JSON.stringify([
  session.target, session.attempt, session.leader, String(session.term),
])
const sameAttempt = (left, right) => left && right && attemptKey(left) === attemptKey(right)
const sameSession = (left, right) => sameAttempt(left, right) && left.seq === right.seq &&
  left.hash instanceof Uint8Array && right.hash instanceof Uint8Array &&
  Buffer.from(left.hash).equals(Buffer.from(right.hash))
const validateFence = (message) => validate(fenceSchema, message, 'repair fence')
const validateRepairMessage = (message) => {
  const type = message?.type
  const schema = typeof type === 'string' && Object.hasOwn(clusterRequests, type) ? clusterRequests[type] : null
  if (!schema) { throw new Err.ErrorWithCode('unknown repair request', Err.RPC_ILLEGAL) }
  return validate(schema, message, type)
}
const validateRepairApplyRequest = (message) => {
  const type = message?.type
  const schema = typeof type === 'string' && Object.hasOwn(localApplyRequests, type) ? localApplyRequests[type] : null
  if (!schema) { throw new Err.ErrorWithCode('unknown Apply repair request', Err.RPC_ILLEGAL) }
  return validate(schema, message, type)
}
const validateRepairInventoryResult = (message) =>
  validate(inventoryResultSchema, message, 'DB2 repair inventory result')
function parseRepairApplyReply(type, message) {
  if (type === 'repair_db2_inventory_result' && message?.type === 'repair_db2_inventory_result') {
    return validate(inventoryResultSchema, message, 'Proc repair_db2_inventory_result').reply
  }
  if (message?.type !== 'ack' && message?.type !== 'err') {
    throw new Err.ErrorWithCode(`Proc ${type} is illegal`, Err.RPC_ILLEGAL)
  }
  if (type === 'repair_db2_inventory_result' && message.type === 'ack') {
    throw new Err.ErrorWithCode('Proc repair_db2_inventory_result ack is illegal', Err.RPC_ILLEGAL)
  }
  const reply = { cid: message.cid, session: message.session }
  if (message.type === 'err') {
    reply.error = errorToWire(errorFromWire(message.error ?? message), false)
  } else {
    const { type: _type, cid: _cid, session: _session, ...result } = message
    reply.result = result
  }
  return validate(repairReplySchemas[type], reply, `Proc ${type}`)
}
const validateRepairBegin = (entry, nodes, term) => {
  validate(repairBeginSchema, entry, 'repair boundary', Err.MONSTER_CORRUPT)
  if (!nodes.includes(entry.session.target) || !nodes.includes(entry.session.leader) ||
      entry.session.target === entry.session.leader || entry.session.term !== term) {
    throw new Err.ErrorWithCode('repair boundary membership or term is corrupt', Err.MONSTER_CORRUPT)
  }
  return entry
}
export {
  normalizeScrubOptions, normalizeRepairOptions, scrubSchema, scrubResultSchema, validateFence,
  attemptKey, sameAttempt, sameSession,
  hashesSchema, hashCount, hashSlice, hashHexAt, hashEqualsAt, hashesEqual, copyHash,
  validateRepairMessage, validateRepairBegin, sessionSchema, reportSchema,
  validateRepairApplyRequest,
  validateRepairInventoryResult, parseRepairApplyReply, repairInputSchemas,
  repairPagesSchema, packedPagesSchema, repairStatusSchema, db1LogEntrySchema, scrubMetaSchema,
}
