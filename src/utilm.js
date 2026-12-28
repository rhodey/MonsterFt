import { z } from 'zod'
import * as Err from './error.js'
import { schemas, validate, HASH_BYTES, hash, hashParts } from './util.js'
import * as wire from './wire.js'
import { FOLLOWER, CANDIDATE, LEADER } from './raft.js'
import * as utilr from './repair/utilr.js'

const requestSchema = z.looseObject({ type: z.string(), cid: schemas.cid })
const helloSchema = requestSchema.extend({ type: z.literal('hello'), seed: schemas.seed })
const requestSchemas = {
  Proc: requestSchema.extend({
    type: z.enum(['open', 'capture', 'adopt', 'reconcile', 'close']),
    firstEver: z.boolean().optional(),
    verifyDb1: z.boolean().optional(),
  }),
  Apply: requestSchema.extend({
    type: z.enum(['open', 'ready', 'close']),
    firstEver: z.boolean().optional(),
  }),
}
const ackErrSchema = requestSchema.extend({ type: z.enum(['ack', 'err']) })
const clientAckErrSchema = z.looseObject({
  type: z.enum(['ack', 'err']), clientId: schemas.cid,
})
const applyReplySchema = requestSchema.extend({
  type: z.enum(['ack', 'err']), tickCount: schemas.tickCount,
})
const readyAckSchema = requestSchema.extend({
  type: z.literal('ack'), pageCount: z.number().int().min(1).max(0xfffffffe),
})
const completionSchema = z.looseObject({ tickCount: schemas.tickCount })
const outcomeCode = z.number().int().nullable()
const outcomeSchema = z.union([
  z.tuple([z.literal(0), z.unknown()]),
  z.tuple([z.literal(1), z.string(), outcomeCode, outcomeCode]),
  z.tuple([z.literal(1), z.string(), outcomeCode, outcomeCode, z.string()]),
])
const outcomesSchema = z.array(outcomeSchema)
const commandResultSchema = z.looseObject({
  cmdSeq: schemas.nonnegativeSeq, results: outcomesSchema,
})
const matchIndexSchema = z.array(schemas.seq)
const pageCountSchema = z.number().int().min(1).max(0xfffffffe)
const cmdFieldsSchema = z.looseObject({
  type: z.literal('cmd'), matchIndex: matchIndexSchema,
})
const cmdSchema = z.union([
  cmdFieldsSchema.extend({ items: z.array(schemas.bytes).min(1), scrub: z.undefined().optional(), repairComplete: z.undefined().optional() }),
  cmdFieldsSchema.extend({ items: z.array(schemas.bytes).length(0), scrub: utilr.scrubSchema, repairComplete: z.undefined().optional() }),
  cmdFieldsSchema.extend({ items: z.array(schemas.bytes).length(0), scrub: z.undefined().optional(), repairComplete: schemas.id }),
])
const nodeIdsSchema = z.array(schemas.id)
const syncFieldsSchema = z.looseObject({
  type: z.literal('sync'), cmdSeq: schemas.nonnegativeSeq,
  agree: nodeIdsSchema, disagree: nodeIdsSchema,
})
const syncSchema = z.union([
  syncFieldsSchema.extend({ quorum: z.literal(true), digest: schemas.digest }),
  syncFieldsSchema.extend({ quorum: z.literal(false), agree: nodeIdsSchema.length(0) }),
])
const executeSchema = requestSchema.extend({
  type: z.literal('execute'), term: schemas.term, seq: schemas.nonnegativeSeq,
  tickCount: schemas.tickCount, entryHash: schemas.digest,
  deferCommit: z.boolean().optional(),
})
const applyTxSchema = requestSchema.extend({
  type: z.enum(['commit', 'rollback']),
  tickCount: schemas.tickCount,
  seq: schemas.nonnegativeSeq.refine((value) => value > 0n),
  entryHash: schemas.digest,
})
const setupSchema = executeSchema.extend({
  items: z.null(), matchIndex: z.null(),
})
const executeCmdSchema = executeSchema.extend({
  items: z.array(schemas.buffer).min(1), matchIndex: matchIndexSchema,
  scrub: z.undefined().optional(),
  repairComplete: z.undefined().optional(),
})
const executeScrubSchema = executeSchema.extend({
  items: z.array(schemas.buffer).length(0), matchIndex: matchIndexSchema,
  scrub: utilr.scrubSchema,
  repairComplete: z.undefined().optional(),
})
const executeRepairSchema = executeSchema.extend({
  items: z.array(schemas.buffer).length(0), matchIndex: matchIndexSchema,
  scrub: z.undefined().optional(), repairComplete: schemas.id,
})
const inputSchema = requestSchema.extend({
  tickCount: schemas.tickCount, timems: schemas.timems,
})
const inputSchemas = {
  start: inputSchema.extend({ frame: schemas.buffer }), tick: inputSchema,
  cluster_message: inputSchema.extend({ frame: schemas.buffer }),
  append: inputSchema.extend({
    clientId: schemas.cid, items: z.array(schemas.buffer).min(1),
  }),
  drain: inputSchema.extend({ clientId: schemas.cid }),
  apply_result: inputSchema.extend({ frame: schemas.buffer }),
  apply_commit_result: inputSchema.extend({ frame: schemas.buffer }),
  apply_rollback_result: inputSchema.extend({ frame: schemas.buffer }),
  ...Object.fromEntries(Object.entries(utilr.repairInputSchemas).map(([type, schema]) =>
    [type, inputSchema.extend(schema.shape)])),
}
const envelopeSchema = z.looseObject({ to: schemas.id, message: schemas.rpc })
const outputCompletionSchema = completionSchema.extend({ outputs: z.array(schemas.buffer) })
const checksumCompletionSchema = completionSchema.extend({
  outputs: z.array(z.custom((value) => Buffer.isBuffer(value) && value.length === HASH_BYTES)),
})
const captureSchema = z.looseObject({ selection: z.looseObject({
  state: schemas.hash, receipt: schemas.hash, donor: z.enum(['procA', 'procB']),
}) })
const reconciledSchema = z.looseObject({ state: schemas.hash })
const statusSchema = z.looseObject({
  state: z.enum([FOLLOWER, CANDIDATE, LEADER]), leader: schemas.id.nullable(),
  term: schemas.term, seq: schemas.seq, commitSeq: schemas.seq,
  commitTerm: schemas.seq, followers: nodeIdsSchema,
})
const eventSchema = z.looseObject({
  type: z.enum(['change', 'commit', 'cmd', 'sync']), status: statusSchema,
})
const eventSchemas = {
  change: eventSchema,
  commit: eventSchema.extend({ seq: schemas.nonnegativeSeq }),
  cmd: eventSchema.extend({ cmdSeq: schemas.nonnegativeSeq, cmdCount: z.number().int().min(0) }),
  sync: eventSchema.extend({
    cmdSeq: schemas.nonnegativeSeq, syncSeq: schemas.nonnegativeSeq,
    quorum: z.boolean(), agree: nodeIdsSchema, disagree: nodeIdsSchema,
    outcomes: outcomesSchema.nullable(),
  }),
}
const monsterSchemas = {
  outcome: outcomeSchema, outcomes: outcomesSchema, commandResult: commandResultSchema,
  cmd: cmdSchema, sync: syncSchema,
  forwarded: z.looseObject({
    cid: schemas.cid, term: schemas.term, items: z.array(schemas.bytes).min(1),
  }),
  outcomeRequest: z.looseObject({ cmdSeq: schemas.nonnegativeSeq }),
  outcomeReport: z.looseObject({ cmdSeq: schemas.nonnegativeSeq, digest: schemas.digest }),
}

const fail = (message, code = Err.RPC_ILLEGAL) => {
  throw new Err.ErrorWithCode(message, code)
}

const asBuffer = (value) => {
  if (value === null || value === undefined) { return value }
  return Buffer.isBuffer(value)
    ? value
    : Buffer.from(value.buffer, value.byteOffset, value.byteLength)
}

const isInputType = (type) => typeof type === 'string' && Object.hasOwn(inputSchemas, type)

const isDigest = (digest) => digest instanceof Uint8Array &&
  digest.byteLength === HASH_BYTES

const isOutcomeTuple = (item) => outcomeSchema.validate(item)

const isOutcomes = (outcomes, count) => outcomesSchema.validate(outcomes) &&
  outcomes.length === count

const isFwdCmdMsg = (msg) => monsterSchemas.forwarded.validate(msg)

const isFwdCmdAck = (msg, resultCount) => {
  return commandResultSchema.validate(msg) && msg.results.length === resultCount
}

const MAX_RESULT_DEPTH = wire.MAX_DEPTH - 16

function checkResultDepth(value, depth = 0) {
  if (depth >= MAX_RESULT_DEPTH) {
    throw new Err.ErrorWithCode('apply result nesting exceeds protocol limit', Err.APPLY_ERROR)
  }
  if (value === null || typeof value !== 'object' ||
      value instanceof Uint8Array || value instanceof Date || value instanceof RegExp) {
    return
  }
  if (Array.isArray(value)) {
    for (const item of value) { checkResultDepth(item, depth + 1) }
    return
  }
  if (value instanceof Map) {
    for (const [k, v] of value) {
      checkResultDepth(k, depth + 1)
      checkResultDepth(v, depth + 1)
    }
    return
  }
  if (value instanceof Set) {
    for (const item of value) { checkResultDepth(item, depth + 1) }
    return
  }
  for (const key of Object.keys(value)) {
    checkResultDepth(value[key], depth + 1)
  }
}

const assertEncodable = (value) => {
  checkResultDepth(value)
  try { wire.encodePayload(value) } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    throw new Err.ErrorWithCode(
      'apply result is not MessagePack-encodable', Err.APPLY_ERROR,
    )
  }
}

const outcomesWire = (outcomes, includeStack=true) => outcomes.map((outcome) => {
  if (outcome.status === 'fulfilled') { return [0, outcome.result] }
  const { message, code, sqlCode, stack } = outcome.error
  const item = [1, message, code, sqlCode]
  if (includeStack && typeof stack === 'string') { item.push(stack) }
  return item
})

const outcomesPublic = (outcomes) => outcomes.map((item) => {
  if (item[0] === 0) { return { status: 'fulfilled', value: item[1] } }
  return {
    status: 'rejected',
    reason: Err.wrapError({
      message: item[1], code: item[2], sqlCode: item[3], stack: item[4],
    }),
  }
})

const ENTRY_DOMAIN = Buffer.from('monsterft:entry:v1\0')
const entryHash = (seq, term, prevHash, entry) => hashParts(
  ENTRY_DOMAIN,
  wire.encodePayload([seq, term, asBuffer(prevHash), asBuffer(entry)]),
)

const EMPTY_PATCHSET_HASH = hash(Buffer.alloc(0))
const digestCmd = (term, seq, patchsetHash, outcomes) =>
  hash(wire.encodePayload([term, seq, patchsetHash, outcomesWire(outcomes, false)]))

const digestWireCmd = (term, seq, patchsetHash, outcomes) => hash(wire.encodePayload([
  term, seq, patchsetHash,
  outcomes.map((item) => item[0] === 0 ? item : item.slice(0, 4)),
]))

const normalizeKeepOptions = (opts) => {
  const { keepTarget = 400_000, keepTrigger = 410_000 } = opts
  if (keepTarget === 0) { return null }
  for (const [name, value] of Object.entries({ keepTarget, keepTrigger })) {
    if (!Number.isSafeInteger(value)) {
      throw new Err.ErrorWithCode(
        `${name} must be a safe integer`,
        Err.ARGUMENT_ILLEGAL,
      )
    }
  }
  const target = BigInt(keepTarget)
  const trigger = BigInt(keepTrigger)
  if (target < 2n) {
    throw new Err.ErrorWithCode(
      'keepTarget must be >= 2',
      Err.ARGUMENT_ILLEGAL,
    )
  }
  if (target >= trigger) {
    throw new Err.ErrorWithCode(
      'keepTarget must be < keepTrigger',
      Err.ARGUMENT_ILLEGAL,
    )
  }
  return { target, trigger }
}

const validateAckErr = (message) => validate(ackErrSchema, message, 'local ack_err')
const validateClientAckErr = (message) => validate(clientAckErrSchema, message, 'client ack_err')

const validateOutcomeRequestMsg = (msg) =>
  validate(monsterSchemas.outcomeRequest, msg, 'outcome request')

const validateOutcomeMsg = (msg) =>
  validate(monsterSchemas.outcomeReport, msg, 'outcome')

function commandBytes(items, nodes) {
  let maxNodeIdBytes = 0
  for (const id of nodes) {
    const bytes = Buffer.byteLength(id, 'utf8')
    if (bytes > maxNodeIdBytes) { maxNodeIdBytes = bytes }
  }
  return items.reduce(
    (total, item) => total + item.byteLength + 5,
    256 + 2 * maxNodeIdBytes + 9 * nodes.length,
  )
}

function validateCommandResult(message, count, lengthCode = Err.MONSTER_ILLEGAL) {
  validate(commandResultSchema, message, 'command result')
  if (message.results.length !== count) {
    fail('command result results has illegal length', lengthCode)
  }
  return message
}

const validateRequest = (message, owner) => {
  const hello = message?.type === 'hello'
  return validate(hello ? helloSchema : requestSchemas[owner],
    message, `${owner} ${hello ? 'hello' : 'request'}`)
}

function validateExecute(message) {
  const setup = message?.seq === 0n
  let schema
  if (setup) {
    schema = setupSchema
  } else if (message?.repairComplete !== undefined) {
    schema = executeRepairSchema
  } else if (message?.scrub === undefined) {
    schema = executeCmdSchema
  } else {
    schema = executeScrubSchema
  }
  validate(schema, message, setup ? 'Apply setup' : 'Apply command')
  if (setup && message.deferCommit === true) {
    fail('Apply setup cannot defer commit')
  }
  if (!setup && !message.matchIndex.every((seq) => seq < message.seq)) {
    fail('Apply command matchIndex is illegal')
  }
  return message
}

const validateApplyTx = (message) =>
  validate(applyTxSchema, message, 'Apply transaction')

const validateApplyRequest = (message) => {
  if (typeof message?.type === 'string' && message.type.startsWith('repair_')) {
    return utilr.validateRepairApplyRequest(message)
  }
  if (message?.type === 'execute') { return validateExecute(message) }
  if (message?.type === 'commit' || message?.type === 'rollback') {
    return validateApplyTx(message)
  }
  return validateRequest(message, 'Apply')
}

function validateLocalAckErr(message, request, role) {
  // Gate has validated type/cid and matched the sender and cid to a request.
  // ERR needs no completion fields; Gate normalizes its error details.
  if (message.type === 'err') { return message }
  const procInput = isInputType(request.type)
  if (procInput) {
    validate(role === 'procA' ? outputCompletionSchema : checksumCompletionSchema,
      message, 'Proc completion')
  } else if (request.type === 'execute' || request.type === 'commit' || request.type === 'rollback') {
    validate(completionSchema, message, 'Apply ACK')
  } else if (request.type === 'capture') {
    validate(captureSchema, message, 'capture ACK')
  } else if (request.type === 'reconcile') {
    validate(reconciledSchema, message, 'reconcile ACK')
  } else if (request.type === 'ready') {
    validate(pageCountSchema, message.pageCount, 'Apply ready page count')
  }
  if ((procInput || request.type === 'execute' || request.type === 'commit' || request.type === 'rollback') &&
      message.tickCount !== request.tickCount) {
    fail(`${procInput ? 'Proc' : 'Apply'} completion tickCount is illegal`, Err.MONSTER_ILLEGAL)
  }
  return message
}

const parseOutput = (payload) => validate(envelopeSchema, wire.decodePayload(payload), 'output')

function decodeEntry(buffer) {
  let entry
  try { entry = wire.decodePayload(asBuffer(buffer)) } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    throw Err.wrapError(err, Err.MONSTER_CORRUPT, 'entry decode ')
  }
  if (entry?.type !== 'cmd' && entry?.type !== 'sync' && entry?.type !== 'repair_begin') {
    fail('entry type is corrupt', Err.MONSTER_CORRUPT)
  }
  return entry
}

const validateNodes = (node, nodes, name, minimum=0) => {
  if (nodes.length < minimum) {
    throw new Err.ErrorWithCode(
      `SYNC entry ${name} has corrupt length`,
      Err.MONSTER_CORRUPT,
    )
  }
  const sorted = [...new Set(nodes)].sort()
  if (sorted.length !== nodes.length ||
      !nodes.every((id) => node.nodes.includes(id)) ||
      !nodes.every((id, index) => id === sorted[index])) {
    throw new Err.ErrorWithCode(
      `SYNC entry ${name} has corrupt id`,
      Err.MONSTER_CORRUPT,
    )
  }
  return sorted
}

const validateCmdEntry = (node, entry, seq) => {
  validate(cmdSchema, entry, 'CMD entry', Err.MONSTER_CORRUPT)
  if (entry.matchIndex.length !== node.nodes.length) {
    throw new Err.ErrorWithCode(
      'CMD entry matchIndex has corrupt length',
      Err.MONSTER_CORRUPT,
    )
  }
  if (!entry.matchIndex.every((match) => match < seq)) {
    throw new Err.ErrorWithCode(
      'CMD entry matchIndex has corrupt seq',
      Err.MONSTER_CORRUPT,
    )
  }
  if (entry.repairComplete !== undefined && !node.nodes.includes(entry.repairComplete)) {
    fail('CMD repair nominee is corrupt', Err.MONSTER_CORRUPT)
  }
}

const validateSyncEntry = (node, entry) => {
  validate(syncSchema, entry, 'SYNC entry', Err.MONSTER_CORRUPT)
  const agree = validateNodes(
    node, entry.agree, 'agree',
    entry.quorum ? node.quorum : 0,
  )
  const disagree = validateNodes(node, entry.disagree, 'disagree')
  if (agree.some((id) => disagree.includes(id))) {
    fail('SYNC entry agree and disagree overlap', Err.MONSTER_CORRUPT)
  }
  return { agree, disagree }
}

function validateEvent(message, nodes, id) {
  const type = message?.type
  const schema = typeof type === 'string' && Object.hasOwn(eventSchemas, type)
    ? eventSchemas[type] : eventSchema
  validate(schema, message, 'event')
  const { leader, followers } = message.status
  if (leader !== null && !nodes.includes(leader)) { fail('event status.leader is illegal') }
  if (!followers.every((peer, index) => peer !== id && nodes.includes(peer) &&
      (index === 0 || followers[index - 1] < peer))) {
    fail('event status.followers is illegal')
  }
  if (message.type === 'sync') {
    for (const name of ['agree', 'disagree']) {
      if (!message[name].every((peer, index) => nodes.includes(peer) &&
          (index === 0 || message[name][index - 1] < peer))) {
        fail(`sync event ${name} is illegal`)
      }
    }
    if ((!message.quorum && message.agree.length > 0) ||
        message.agree.some((peer) => message.disagree.includes(peer))) {
      fail('sync event decision is illegal')
    }
    if (!message.quorum && message.outcomes !== null) {
      fail('sync event outcomes require quorum')
    }
  }
  return message
}

function parseProcRequest(message, id, nodes) {
  const parsed = {
    message, clusterMessage: null, applyReply: null, repairReply: null, pageCount: null, warning: null,
  }
  if (!isInputType(message?.type)) {
    validateRequest(message, 'Proc')
    return parsed
  }
  validate(inputSchemas[message.type], message, 'Proc input')
  if (message.type === 'start') {
    // Gate has checked this frame already; a later checksum failure is local.
    const payload = wire.verifyFrame(message.frame)
    const reply = validate(readyAckSchema, wire.decodePayload(payload), 'Proc start ready')
    parsed.pageCount = reply.pageCount
    return parsed
  }
  if (message.type === 'apply_result' || message.type === 'apply_commit_result' ||
      message.type === 'apply_rollback_result') {
    // Gate has checked this frame already; a later checksum failure is local.
    const payload = wire.verifyFrame(message.frame)
    parsed.applyReply = validate(applyReplySchema, wire.decodePayload(payload), `Proc ${message.type}`)
    return parsed
  }
  if (message.type.startsWith('repair_db2_') && message.type.endsWith('_result')) {
    // Gate has checked this frame already; a later checksum failure is local.
    const payload = wire.verifyFrame(message.frame)
    parsed.repairReply = utilr.parseRepairApplyReply(message.type, wire.decodePayload(payload))
    return parsed
  }
  if (message.type !== 'cluster_message') { return parsed }
  // Gate has checked this frame already; a later checksum failure is local.
  const payload = wire.verifyFrame(message.frame)
  try {
    const envelope = validate(envelopeSchema, wire.decodePayload(payload), 'Proc cluster envelope')
    const from = envelope.message.from
    if (envelope.to !== id || !nodes.includes(from) || from === id) {
      fail('Proc cluster envelope is illegal')
    }
    parsed.clusterMessage = envelope.message
  } catch (err) {
    parsed.warning = Err.wrapError(err, null, 'cluster frame: ')
  }
  return parsed
}

export {
  monsterSchemas, validateApplyRequest, validateApplyTx, validateAckErr, validateClientAckErr,
  parseProcRequest, validateExecute, validateLocalAckErr,
  parseOutput, validateEvent, validateCommandResult, commandBytes, decodeEntry,
  asBuffer, outcomesWire, outcomesPublic, EMPTY_PATCHSET_HASH, digestCmd, digestWireCmd, assertEncodable,
  entryHash, isDigest, isInputType,
  validateOutcomeRequestMsg, validateOutcomeMsg,
  validateCmdEntry, validateSyncEntry,
  isFwdCmdMsg, isFwdCmdAck, isOutcomeTuple, isOutcomes,
  normalizeKeepOptions,
}
