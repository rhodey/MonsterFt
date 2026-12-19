import test from 'tape'
import { rpcId, attemptId } from './fixtures/rpc-id.js'
import { pack } from 'msgpackr'
import * as utilm from '../src/utilm.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'
import * as utilr from '../src/repair/utilr.js'

const nodes = ['a', 'b', 'c']
const isError = (code) => (err) => err instanceof Err.ErrorWithCode && err.code === code
const input = (type, fields = {}) => ({
  type, cid: rpcId('ordered'), tickCount: 1n, timems: 0, ...fields,
})
const execute = (fields = {}) => ({
  type: 'execute', cid: rpcId('execution'), tickCount: 2n, term: 1n, seq: 1n,
  entryHash: Buffer.alloc(16), items: [Buffer.from('item')], matchIndex: [-1n, 0n, 0n],
  ...fields,
})

const orderedRequests = () => [
  input('start', { frame: wire.encodeFrame({ type: 'ack', cid: rpcId('ready'), pageCount: 4 }) }), input('tick'),
  input('append', { clientId: rpcId('public'), items: [Buffer.from('item')] }),
  input('drain', { clientId: rpcId('draining') }),
  input('cluster_message', { frame: wire.encodeFrame({
    to: 'a', message: { from: 'b', type: 'vote', term: 2n, termP: 1n, seqP: 0n, voteGranted: true },
  }) }),
  input('apply_result', { frame: wire.encodeFrame({
    type: 'ack', cid: rpcId('executed'), tickCount: 0n,
  }) }),
]

test('local message validators preserve originals and allow extra fields', (t) => {
  const extra = { value: Buffer.from('extra') }
  const request = { type: 'hello', cid: rpcId('hello'), seed: Buffer.alloc(16, 1), extra }
  t.equal(utilm.parseProcRequest(request, 'a', nodes).message, request)
  t.equal(utilm.validateApplyRequest(request), request)
  const message = input('append', { clientId: rpcId('public'), items: [Buffer.from('item')], extra })
  const bytes = wire.encodePayload(message)
  const parsed = utilm.parseProcRequest(message, 'a', nodes)
  t.equal(parsed.message, message)
  t.equal(parsed.message.items, message.items)
  t.equal(parsed.message.items[0], message.items[0], 'validation does not copy payloads')
  t.equal(parsed.message.extra, extra, 'extension fields remain available')
  t.deepEqual(wire.encodePayload(message), bytes, 'validation leaves encoded bytes unchanged')
  for (const bad of [
    null, { cid: rpcId('no-type') }, { type: 1, cid: rpcId('number-type') },
    { type: 'hello', cid: '', seed: request.seed },
    input('tick', { cid: undefined }), input('tick', { cid: '' }),
    input({ toString: null }),
    input('append', { clientId: rpcId('public'), items: [] }),
    input('append', { clientId: '', items: [Buffer.alloc(0)] }),
    input('append', { clientId: rpcId('public'), items: [new Uint8Array(1)] }),
    input('drain'), input('tick', { timems: NaN }),
  ]) {
    t.throws(() => utilm.parseProcRequest(bad, 'a', nodes), isError(Err.RPC_ILLEGAL))
  }
  t.end()
})

test('client results and RPC replies require their own identifiers', (t) => {
  for (const type of ['ack', 'err']) {
    const rpc = { type, cid: rpcId('rpc-call') }
    const client = { type, clientId: rpcId('public-call') }
    t.equal(utilm.validateAckErr(rpc), rpc)
    t.equal(utilm.validateClientAckErr(client), client)
    t.throws(() => utilm.validateClientAckErr(rpc), isError(Err.RPC_ILLEGAL),
      'RPC cid cannot stand in for a client ID')
    t.throws(() => utilm.validateAckErr(client), isError(Err.RPC_ILLEGAL),
      'client ID cannot stand in for an RPC cid')
    for (const clientId of [undefined, null, '', 'a', 'a'.repeat(31), 1, []]) {
      t.throws(() => utilm.validateClientAckErr({ ...rpc, clientId }),
        isError(Err.RPC_ILLEGAL), 'malformed client ID is rejected even with a valid cid')
    }
  }
  t.end()
})

test('repair commands and sessions separate member IDs from request identifiers', (t) => {
  const command = { type: 'cmd', items: [], matchIndex: [0n, 0n, 0n], repairComplete: 'b' }
  t.doesNotThrow(() => utilm.validateCmdEntry({ nodes, quorum: 2 }, command, 1n),
    'a repair nomination names a member with a short ID')
  const execution = execute({ items: [], repairComplete: 'b' })
  t.equal(utilm.validateApplyRequest(execution), execution, 'Apply receives the same nominated member ID')
  t.throws(() => utilm.validateApplyRequest({ ...execution, repairComplete: '' }), isError(Err.RPC_ILLEGAL))
  t.throws(() => utilm.validateCmdEntry({ nodes, quorum: 2 }, { ...command, repairComplete: 'z' }, 1n),
    isError(Err.MONSTER_CORRUPT), 'the nomination must still name a cluster member')

  const session = { target: 'b', leader: 'a', attempt: attemptId('attempt'), term: 1n, seq: 2n, hash: Buffer.alloc(16) }
  const request = { type: 'repair_read_db2', cid: 1n, session, group: 0 }
  const apply = { ...request, cid: rpcId('read'), type: 'repair_db2_read' }
  t.equal(utilr.validateRepairMessage(request), request, 'repair RPCs accept short target and leader IDs')
  t.equal(utilm.validateApplyRequest(apply), apply, 'Apply repair work accepts the same member IDs')
  for (const cid of [0n, 1, '', 'a', 'a'.repeat(32)]) {
    t.throws(() => utilr.validateRepairMessage({ ...request, cid }), isError(Err.RPC_ILLEGAL))
    t.throws(() => utilm.validateApplyRequest({ ...apply, cid }), isError(Err.RPC_ILLEGAL))
  }
  for (const changed of [{ target: '' }, { leader: '' }, { attempt: 'a' }]) {
    t.throws(() => utilr.validateRepairMessage({ ...request, session: { ...session, ...changed } }),
      isError(Err.RPC_ILLEGAL))
    t.throws(() => utilm.validateApplyRequest({ ...apply, session: { ...session, ...changed } }),
      isError(Err.RPC_ILLEGAL))
  }
  t.end()
})

test('local request types are validated independently of lifecycle state', (t) => {
  const hello = { type: 'hello', cid: rpcId('hello'), seed: Buffer.alloc(16, 1) }
  for (const request of [hello, ...['open', 'capture', 'adopt', 'reconcile', 'close']
    .map((type) => ({ type, cid: rpcId(type) })), ...orderedRequests()]) {
    t.equal(utilm.parseProcRequest(request, 'a', nodes).message, request,
      `Proc accepts the ${request.type} protocol operation`)
  }
  for (const request of [hello, ...['open', 'ready', 'close']
    .map((type) => ({ type, cid: rpcId(type) })), execute()]) {
    t.equal(utilm.validateApplyRequest(request), request,
      `Apply accepts the ${request.type} protocol operation`)
  }
  for (const type of ['unknown', 'ready', 'execute', 'ack', 'err', 'toString', '__proto__']) {
    t.throws(() => utilm.parseProcRequest({ type, cid: rpcId('request') }, 'a', nodes),
      isError(Err.RPC_ILLEGAL), `Proc rejects unsupported ${type}`)
  }
  for (const type of ['unknown', 'capture', 'adopt', 'reconcile', 'start', 'tick',
    'append', 'drain', 'cluster_message', 'apply_result', 'ack', 'err', 'toString', '__proto__']) {
    t.throws(() => utilm.validateApplyRequest({ type, cid: rpcId('request') }),
      isError(Err.RPC_ILLEGAL), `Apply rejects unsupported ${type}`)
  }
  t.end()
})

test('repair local requests and typed results have separate validation from cluster requests', (t) => {
  const session = { target: 'b', leader: 'a', attempt: attemptId('attempt'), term: 1n, seq: 2n, hash: Buffer.alloc(16) }
  const identity = { cid: rpcId('repair-work'), session }
  const receipt = { seq: 1n, entry_hash: Buffer.alloc(16), local_digest: Buffer.alloc(16) }
  const prepare = { type: 'repair_db1_prepare', ...identity }
  const prepared = { type: 'repair_db1_prepare_result', ...identity }
  t.equal(utilr.validateRepairProcRequest(prepare), prepare)
  t.equal(utilr.validateRepairProcResult(prepared), prepared)
  for (const request of [
    { type: 'repair_db2_pin', ...identity, receipt, pages: 64 },
    { type: 'repair_db2_inventory', ...identity },
    { type: 'repair_db2_read', ...identity, group: 0 },
    { type: 'repair_db2_release', ...identity },
  ]) {
    t.equal(utilm.validateApplyRequest(request), request)
    t.throws(() => utilr.validateRepairMessage(request), isError(Err.RPC_ILLEGAL),
      `${request.type} is local, not a cluster request`)
  }
  const inventory = { type: 'repair_db2_inventory_result', reply: {
    ...identity, result: { pageCount: 1, hashes: Buffer.alloc(16) },
  } }
  t.equal(utilr.validateRepairInventoryResult(inventory), inventory)
  const results = [
    input('repair_db1_prepare_finish', { reply: identity }),
    input('repair_db2_pin_result', { frame: wire.encodeFrame({
      type: 'ack', ...identity, receipt, pageCount: 1, pageSize: 4096, autoVacuum: 0,
    }) }),
    input('repair_db2_inventory_result', { frame: wire.encodeFrame(inventory) }),
    input('repair_db2_read_result', { frame: wire.encodeFrame({
      type: 'ack', ...identity, pages: [{ pgno: 1, type: 1, canonical: Buffer.alloc(4096) }],
    }) }),
    input('repair_db2_release_result', { frame: wire.encodeFrame({ type: 'ack', ...identity }) }),
  ]
  for (const result of results) {
    t.equal(utilm.parseProcRequest(result, 'a', nodes).message, result)
    if (result.type === 'repair_db1_prepare_finish') { continue }
    const errorFrame = wire.encodeFrame(result.type === 'repair_db2_inventory_result'
      ? { type: 'repair_db2_inventory_result', reply: { ...identity, error: { message: 'operation failed', code: Err.SQLITE_ERROR } } }
      : { type: 'err', ...identity, message: 'operation failed', code: Err.SQLITE_ERROR })
    const error = { ...result, frame: errorFrame }
    t.equal(utilm.parseProcRequest(error, 'a', nodes).message, error)
    const tampered = Buffer.from(result.frame)
    tampered[tampered.length - 1] ^= 0xff
    t.throws(() => utilm.parseProcRequest({ ...result, frame: tampered }, 'a', nodes),
      isError(Err.FRAME_CORRUPT), `${result.type}: tampered frame fails checksum verification`)
    if (result.type === 'repair_db2_inventory_result') {
      t.throws(() => utilm.parseProcRequest({ ...result, frame: wire.encodeFrame({
        type: 'repair_db2_inventory_result', reply: identity,
      }) }, 'a', nodes), isError(Err.RPC_ILLEGAL), 'a DB2 result must contain a result or error')
      t.throws(() => utilm.parseProcRequest({ ...result, frame: wire.encodeFrame({
        type: 'repair_db2_inventory_result',
        reply: { ...inventory.reply, error: { message: 'operation failed', code: Err.SQLITE_ERROR } },
      }) }, 'a', nodes), isError(Err.RPC_ILLEGAL), 'success and failure are mutually exclusive')
      t.throws(() => utilm.parseProcRequest({ ...result, frame: wire.encodeFrame({
        type: 'ack', ...identity, accepted: true,
      }) }, 'a', nodes), isError(Err.RPC_ILLEGAL), 'sync inventory ack cannot stand in for a completion')
    } else {
      t.throws(() => utilm.parseProcRequest({ ...result, frame: wire.encodeFrame({
        type: 'unknown', ...identity,
      }) }, 'a', nodes), isError(Err.RPC_ILLEGAL), 'unknown reply type is rejected')
    }
  }
  t.throws(() => utilr.validateRepairInventoryResult({ ...inventory, reply: { ...identity, result: { pages: [] } } }),
    isError(Err.RPC_ILLEGAL), 'a page read cannot stand in for an inventory result')
  for (const type of ['repair_result', 'repair_reply']) {
    t.notOk(utilm.isInputType(type), 'generic repair inputs are no longer routed')
  }
  t.end()
})

test('one type selects ordered input validation and ignores unrelated extension fields', (t) => {
  for (const request of orderedRequests()) {
    t.ok(utilm.isInputType(request.type), `${request.type}: recognized ordered input`)
    const extended = { ...request, kind: 'close' }
    t.equal(utilm.parseProcRequest(extended, 'a', nodes).message, extended,
      `${request.type}: extra kind neither changes routing nor copies the message`)
    for (const changed of [
      { tickCount: undefined }, { tickCount: 1 }, { tickCount: -1n },
      { timems: undefined }, { timems: -1 }, { timems: 0.5 },
    ]) {
      t.throws(() => utilm.parseProcRequest({ ...request, ...changed }, 'a', nodes),
        isError(Err.RPC_ILLEGAL), `${request.type}: ordered clock fields remain required`)
    }
  }
  for (const type of [
    'hello', 'open', 'capture', 'adopt', 'reconcile', 'close', 'execute', 'ack', 'err',
    'input', 'rpc', 'apply', 'toString', 'constructor', '__proto__',
    undefined, null, 0, {}, Symbol('tick'),
  ]) {
    t.equal(utilm.isInputType(type), false, `${String(type)} is not an ordered input type`)
  }
  for (const bad of [
    input('append', { items: [Buffer.alloc(0)] }),
    input('append', { clientId: rpcId('public') }), input('drain'),
    input('cluster_message'), input('apply_result'),
    input('apply_result', { frame: wire.encodeFrame({ type: 'ack', cid: rpcId('executed') }) }),
    input('apply_result', { frame: wire.encodeFrame({ type: 'err', cid: rpcId('executed') }) }),
    input('apply_result', { frame: wire.encodeFrame({ type: 'unknown', cid: rpcId('executed'), tickCount: 0n }) }),
  ]) {
    t.throws(() => utilm.parseProcRequest(bad, 'a', nodes), isError(Err.RPC_ILLEGAL),
      `${bad.type}: operation-specific fields remain required`)
  }
  const corrupt = Buffer.from(wire.encodeFrame({ type: 'ack', cid: rpcId('executed'), tickCount: 0n }))
  corrupt[corrupt.length - 1] ^= 0xff
  t.throws(() => utilm.parseProcRequest(input('apply_result', { frame: corrupt }), 'a', nodes),
    isError(Err.FRAME_CORRUPT), 'corrupted apply_result frame throws FRAME_CORRUPT')
  const error = input('apply_result', { frame: wire.encodeFrame({
    type: 'err', cid: rpcId('executed'), tickCount: 0n,
    code: Err.REPAIR_OUTSIDE, message: 'DB2 scrub failed',
  }) })
  t.equal(utilm.parseProcRequest(error, 'a', nodes).message, error,
    'a failed scrub carries its error through the ordered input without a receipt')
  t.end()
})

test('every ordered request requires its tick-correlated Proc output completion', (t) => {
  for (const request of orderedRequests()) {
    for (const role of ['procA', 'procB', 'procC']) {
      const reply = { type: 'ack', cid: request.cid, tickCount: request.tickCount, outputs: [] }
      t.equal(utilm.validateLocalAckErr(reply, request, role), reply,
        `${request.type}/${role}: accepts a matching empty completion`)
      for (const changed of [
        { tickCount: undefined }, { tickCount: 2 }, { tickCount: -1n }, { outputs: undefined },
        { outputs: role === 'procA' ? [new Uint8Array(8)] : [Buffer.alloc(16)] },
      ]) {
        t.throws(() => utilm.validateLocalAckErr({ ...reply, ...changed }, request, role),
          isError(Err.RPC_ILLEGAL), `${request.type}/${role}: rejects malformed completion fields`)
      }
      t.throws(() => utilm.validateLocalAckErr({ ...reply, tickCount: 2n }, request, role),
        isError(Err.MONSTER_ILLEGAL), `${request.type}/${role}: completion must match the request tick`)
      const err = { type: 'err', cid: request.cid, message: 'failed', code: Err.SQLITE_ERROR }
      t.equal(utilm.validateLocalAckErr(err, request, role), err,
        `${request.type}/${role}: error replies do not require completion fields`)
    }
  }
  t.end()
})

test('ordered input parsing distinguishes remote invalid messages from local corruption', (t) => {
  const envelope = { to: 'a', message: { from: 'b', type: 'vote', term: 2n, termP: 1n, seqP: 0n, voteGranted: true } }
  const parsed = utilm.parseProcRequest(input('cluster_message', {
    frame: wire.encodeFrame(envelope),
  }), 'a', nodes)
  t.deepEqual(parsed.clusterMessage, envelope.message)
  t.equal(parsed.warning, null)
  const malformed = Buffer.from([0xdb, 0, 0, 0, 10, 65])
  const badPayload = wire.framePayload(malformed, wire.checksum(malformed))
  const ignored = utilm.parseProcRequest(input('cluster_message', { frame: badPayload }), 'a', nodes)
  t.equal(ignored.clusterMessage, null)
  t.equal(ignored.warning.code, Err.FRAME_CORRUPT)
  t.match(ignored.warning.message, /^cluster frame:/)
  const corrupt = Buffer.from(badPayload)
  corrupt[0] ^= 1
  t.throws(() => utilm.parseProcRequest(input('cluster_message', { frame: corrupt }), 'a', nodes),
    isError(Err.FRAME_CORRUPT), 'nested checksum failures are never downgraded')
  for (const changed of [
    null,
    { to: 'a' },
    { ...envelope, to: 'c' },
    ...['a', 'unknown', 'gate', 'procA', 'apply', undefined].map(from =>
      ({ ...envelope, message: { ...envelope.message, from } })),
    { ...envelope, message: { from: 'b' } },
  ]) {
    const ignored = utilm.parseProcRequest(input('cluster_message', {
      frame: wire.encodeFrame(changed),
    }), 'a', nodes)
    t.equal(ignored.clusterMessage, null, 'invalid remote envelope is discarded')
    t.equal(ignored.warning.code, Err.RPC_ILLEGAL)
    t.match(ignored.warning.message, /^cluster frame:/)
  }
  const other = { ...envelope.message, from: 'c' }
  const received = utilm.parseProcRequest(input('cluster_message', {
    frame: wire.encodeFrame({ to: 'a', message: other }),
  }), 'a', nodes)
  t.deepEqual(received.clusterMessage, other, 'remote member identity comes from the frame')
  t.end()
})

test('Apply validation retains setup, command, and byte-view contracts', (t) => {
  const setup = execute({ seq: 0n, items: null, matchIndex: null })
  t.equal(utilm.validateApplyRequest(setup), setup)
  const message = execute({ extra: true, entryHash: new Uint8Array(16) })
  t.equal(utilm.validateApplyRequest(message), message, 'receipt hashes retain Uint8Array support')
  t.equal(message.entryHash.constructor, Uint8Array, 'hash is not converted during validation')
  for (const bad of [
    execute({ cid: undefined }), execute({ cid: '' }), execute({ type: 1 }),
    execute({ seq: 0n }), execute({ items: null, matchIndex: null }),
    execute({ items: [] }), execute({ items: [new Uint8Array(1)] }),
    execute({ matchIndex: [-2n, 0n, 0n] }), execute({ matchIndex: [0n, 1n, 0n] }),
  ]) {
    t.throws(() => utilm.validateApplyRequest(bad), isError(Err.RPC_ILLEGAL))
  }
  const ack = { type: 'ack', cid: message.cid, tickCount: message.tickCount }
  t.equal(utilm.validateLocalAckErr(ack, message, 'apply'), ack)
  t.throws(() => utilm.validateLocalAckErr({ ...ack, tickCount: 3n }, message, 'apply'),
    isError(Err.MONSTER_ILLEGAL))
  for (const tickCount of [undefined, 3, -1n]) {
    t.throws(() => utilm.validateLocalAckErr({ ...ack, tickCount }, message, 'apply'),
      isError(Err.RPC_ILLEGAL), 'malformed Apply completion ticks remain message errors')
  }
  const error = { type: 'err', cid: message.cid, error: { message: 7, code: 'native' } }
  t.equal(utilm.validateLocalAckErr(error, message, 'apply'), error,
    'operation errors preserve normalization instead of requiring success fields')
  t.end()
})

test('Proc completion validation requires checksum halves without changing their bytes', (t) => {
  const request = input('tick')
  for (const role of ['procB', 'procC']) {
    const part = Buffer.from('0123456789abcdef', 'hex')
    const reply = { type: 'ack', cid: request.cid, tickCount: request.tickCount,
      outputs: [part], extra: true }
    const bytes = wire.encodePayload(reply)
    t.equal(utilm.validateLocalAckErr(reply, request, role), reply)
    t.equal(reply.outputs[0], part, `${role}: validation retains the original checksum half`)
    t.deepEqual(wire.encodePayload(reply), bytes, 'validation leaves completion encoding unchanged')
    t.doesNotThrow(() => utilm.validateLocalAckErr({ ...reply, outputs: [] }, request, role),
      'empty output lists remain valid')
    for (const value of [undefined, null, 'checksum', new Uint8Array(8),
      Buffer.alloc(0), Buffer.alloc(7), Buffer.alloc(9), Buffer.alloc(16)]) {
      t.throws(() => utilm.validateLocalAckErr({ ...reply, outputs: [value] }, request, role),
        isError(Err.RPC_ILLEGAL), `${role}: only eight-byte Buffer contributions are accepted`)
    }
  }
  const payload = wire.encodePayload({ to: 'b', message: { type: 'append' } })
  const a = { type: 'ack', cid: request.cid, tickCount: request.tickCount, outputs: [payload] }
  t.equal(utilm.validateLocalAckErr(a, request, 'procA'), a, 'A still sends complete payload bytes')
  t.equal(a.outputs[0], payload)
  t.end()
})

test('shared command-result validation keeps successful values opaque', (t) => {
  const opaque = { nested: [Buffer.from('binary'), new Date(0), { any: true }] }
  const results = [[0, opaque], [0, undefined], [1, 'rejected', null, null],
    [1, 'coded', 123, 456, 'original stack']]
  const reply = { cmdSeq: 9n, results, extra: Buffer.from('extension') }
  const before = wire.encodePayload(reply)
  t.equal(utilm.validateCommandResult(reply, results.length), reply)
  t.equal(reply.results, results)
  t.equal(reply.results[0][1], opaque)
  t.ok(utilm.isOutcomes(results, results.length))
  t.ok(utilm.isFwdCmdAck(reply, results.length))
  t.deepEqual(wire.encodePayload(reply), before, 'tuple validation does not alter wire bytes')
  const publicResults = utilm.outcomesPublic(results)
  t.equal(publicResults[0].value, opaque)
  t.equal(publicResults[3].reason.stack, 'original stack')
  for (const tuple of [[0], [0, 1, 2], [1, 'failed', null], [1, 3, null, null],
    [1, 'failed', NaN, null], [1, 'failed', null, null, 0]]) {
    t.notOk(utilm.isOutcomeTuple(tuple), 'malformed tuple rejected')
    t.throws(() => utilm.validateCommandResult({ cmdSeq: 1n, results: [tuple] }, 1),
      isError(Err.RPC_ILLEGAL))
  }
  t.throws(() => utilm.validateCommandResult(reply, 1), isError(Err.MONSTER_ILLEGAL),
    'result count remains tied to the request')
  t.end()
})

test('Monster message and entry validation preserves contextual checks', (t) => {
  const node = { nodes, quorum: 2 }
  const cmd = { type: 'cmd', items: [new Uint8Array([1, 2])], matchIndex: [-1n, 0n, 1n], extra: true }
  t.doesNotThrow(() => utilm.validateCmdEntry(node, cmd, 2n))
  t.deepEqual(utilm.decodeEntry(pack(cmd)), { ...cmd, items: cmd.items.map((bytes) => Buffer.from(bytes)) },
    'decoding retains extension fields and payload bytes')
  t.ok(utilm.isFwdCmdMsg({ type: 'fwd_cmd', cid: 1n, term: 0n, items: cmd.items }))
  t.notOk(utilm.isFwdCmdMsg({ cid: 1n, term: 0n, items: [] }))
  t.doesNotThrow(() => utilm.validateOutcomeMsg({ cmdSeq: 1n, digest: new Uint8Array(16) }))
  t.throws(() => utilm.validateOutcomeMsg({ cmdSeq: 1n, digest: Buffer.alloc(15) }), isError(Err.RPC_ILLEGAL))
  t.throws(() => utilm.validateOutcomeRequestMsg({ cmdSeq: -1n }), isError(Err.RPC_ILLEGAL))
  t.throws(() => utilm.validateCmdEntry(node, { ...cmd, matchIndex: [-1n] }, 2n),
    isError(Err.MONSTER_CORRUPT))
  t.throws(() => utilm.validateCmdEntry(node, { ...cmd, matchIndex: [-1n, 0n, 2n] }, 2n),
    isError(Err.MONSTER_CORRUPT))
  const sync = { type: 'sync', cmdSeq: 2n, quorum: true,
    agree: ['a', 'b'], disagree: ['c'], digest: new Uint8Array(16), extra: true }
  t.deepEqual(utilm.validateSyncEntry(node, sync), { agree: ['a', 'b'], disagree: ['c'] })
  for (const changed of [
    { agree: ['b', 'a'] }, { agree: ['a', 'a'] }, { agree: ['a', 'z'] },
    { agree: ['a'] }, { digest: Buffer.alloc(17) }, { quorum: false },
  ]) {
    t.throws(() => utilm.validateSyncEntry(node, { ...sync, ...changed }), isError(Err.MONSTER_CORRUPT))
  }
  t.doesNotThrow(() => utilm.validateSyncEntry(node, {
    type: 'sync', cmdSeq: 2n, quorum: false, agree: [], disagree: nodes,
  }), 'quorum-impossible SYNC does not require an agreed digest')
  t.throws(() => utilm.validateSyncEntry(node, { ...sync, disagree: ['a', 'c'] }),
    isError(Err.MONSTER_CORRUPT), 'overlapping SYNC agree and disagree are rejected')
  t.throws(() => utilm.decodeEntry(Buffer.from([0xdb, 0, 0, 0, 10, 65])), isError(Err.MONSTER_CORRUPT))

  // assertEncodable rejects excessive nesting and circular objects with APPLY_ERROR.
  let deep = 1
  for (let i = 0; i < 120; i++) { deep = [deep] }
  t.throws(() => utilm.assertEncodable(deep), isError(Err.APPLY_ERROR))
  const circular = {}
  circular.self = circular
  t.throws(() => utilm.assertEncodable(circular), isError(Err.APPLY_ERROR))

  // decodeEntry uses wire.decodePayload (rejects trailing bytes, accepts Uint8Array).
  const trailingEntry = Buffer.concat([pack(cmd), Buffer.from([0x01])])
  t.throws(() => utilm.decodeEntry(trailingEntry), isError(Err.MONSTER_CORRUPT))
  t.equal(utilm.decodeEntry(new Uint8Array(pack(cmd))).type, 'cmd')

  // utilr validators reject Object.prototype keys with RPC_ILLEGAL (not TypeError).
  for (const fn of [
    utilr.validateRepairMessage,
    utilr.validateRepairApplyRequest,
    utilr.validateRepairProcRequest,
  ]) {
    t.throws(() => fn({ type: 'toString' }), isError(Err.RPC_ILLEGAL))
    t.throws(() => fn({ type: 'constructor' }), isError(Err.RPC_ILLEGAL))
  }

  // validateEvent rejects overlapping agree/disagree and !quorum with non-empty agree.
  const status = {
    state: 'leader', leader: 'a', term: 1n, seq: 2n,
    commitSeq: 2n, commitTerm: 1n, followers: ['b', 'c'],
  }
  t.throws(() => utilm.validateEvent({
    type: 'sync', status, cmdSeq: 1n, syncSeq: 2n, quorum: true,
    agree: ['a', 'b'], disagree: ['b'], outcomes: null,
  }, nodes, 'a'), isError(Err.RPC_ILLEGAL))
  t.throws(() => utilm.validateEvent({
    type: 'sync', status, cmdSeq: 1n, syncSeq: 2n, quorum: false,
    agree: ['a'], disagree: ['b', 'c'], outcomes: null,
  }, nodes, 'a'), isError(Err.RPC_ILLEGAL))
  t.throws(() => utilm.validateEvent({
    type: 'sync', status, cmdSeq: 1n, syncSeq: 2n, quorum: false,
    agree: [], disagree: ['a', 'b', 'c'], outcomes: [[0, 'ok']],
  }, nodes, 'a'), isError(Err.RPC_ILLEGAL))
  t.end()
})
