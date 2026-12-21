import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import { Gate } from '../src/gate.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'
import * as utilm from '../src/utilm.js'
const { isInputType } = utilm

const procs = ['procA', 'procB', 'procC']
const contribution = (role, payload) => wire.checksum(payload).subarray(
  role === 'procB' ? 0 : 8, role === 'procB' ? 8 : 16)
const frame = (payload) => wire.framePayload(payload, wire.checksum(payload))
const immediate = () => new Promise((resolve) => setImmediate(resolve))
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const status = (fields = {}) => ({
  state: 'leader', leader: 'a', term: 1n, seq: 3n,
  commitSeq: 3n, commitTerm: 1n, followers: ['b'], ...fields,
})
const execution = (cid, tickCount = 2n) => ({
  type: 'execute', cid, tickCount, term: 1n, seq: 1n,
  entryHash: Buffer.alloc(16), items: [Buffer.from('work')], matchIndex: [0n, 0n, 0n],
})
const executionReply = (message) => ({
  type: 'ack', cid: message.cid, tickCount: message.tickCount,
  receipt: { seq: message.seq, entry_hash: message.entryHash, local_digest: Buffer.alloc(16) },
  outcomes: message.items?.map(() => [0, 'ok']) ?? [],
})

function harness(options = {}) {
  const requests = []
  const sent = []
  const errors = []
  const warnings = []
  let gate
  const reply = (from, message) => gate.onReceive(wire.encodeFrame(message), from)
  const complete = (from, input, outputs = []) => reply(from, {
    type: 'ack', cid: input.cid, tickCount: input.tickCount,
    outputs: from === 'procA' ? outputs : outputs.map((output) => contribution(from, output)),
  })
  const localSend = (to, frame) => {
    const decoded = wire.decodeFrame(frame)
    const message = decoded.to === 'apply' ? decoded.message : decoded
    requests.push({ to, message, frame })
    if (options.local?.({ to, message, frame, reply, complete })) { return }
    if (message.type === 'hello' && procs.includes(to)) {
      reply(to, { type: 'ack', cid: message.cid, appendTimeout: options.appendTimeout ?? 1_500 })
    } else if (message.type === 'capture') {
      reply(to, {
        type: 'ack', cid: message.cid,
        selection: { state: Buffer.alloc(16), receipt: Buffer.alloc(16), donor: 'procA' },
      })
    } else if (message.type === 'reconcile') {
      reply(to, { type: 'ack', cid: message.cid, state: Buffer.alloc(16) })
    } else if (message.type === 'ready') {
      reply(to, { type: 'ack', cid: message.cid, pageCount: 4 })
    } else if (isInputType(message.type)) {
      complete(to, message, options.outputs?.(message) ?? [])
    } else {
      reply(to, { type: 'ack', cid: message.cid })
    }
  }
  gate = new Gate(options.id ?? 'a', options.nodes ?? ['a', 'b', 'c'], (to, frame) => {
    sent.push({ to, frame })
    return options.send?.(to, frame)
  }, localSend, {
    tickInterval: 10_000, localTimeout: 250, applyTimeout: 250,
    ...options.opts,
  })
  gate.on('error', (err) => errors.push(err))
  gate.on('warn', (err) => warnings.push(err))
  return { gate, requests, sent, errors, warnings, reply, complete }
}

const client = (input, values = input.items.map((buf) => [0, buf.toString()])) =>
  wire.encodePayload({
    to: 'gate', message: { type: 'ack', clientId: input.clientId, cmdSeq: 3n, results: values },
  })

const fence = (code = Err.REPAIR_NO_QUORUM) => wire.encodePayload({
  to: 'gate', message: { type: 'fence', code },
})

test('Gate releases preserved outputs then stops on three matching repair completions', async (t) => {
  for (const code of [Err.REPAIR_NO_QUORUM, Err.REPAIR_OUTSIDE]) {
    for (const order of [procs, [...procs].reverse()]) {
      const pending = new Map()
      const events = []
      const h = harness({
        local({ to, message, complete }) {
          if (message.type !== 'append') { return false }
          const outputs = [
            wire.encodePayload({ to: 'b', message: { type: 'append', cid: rpcId('final-replication') } }),
            wire.encodePayload({ to: 'gate', message: { type: 'commit', seq: 3n, status: status() } }),
            wire.encodePayload({ to: 'gate', message: {
              type: 'err', clientId: message.clientId,
              error: wire.errorToWire(new Err.ErrorWithCode('original command repair error', code)),
            } }),
            fence(code),
          ]
          pending.set(to, { message, outputs, complete: () => complete(to, message, outputs) })
          return true
        },
        send() { events.push('remote') },
      })
      h.gate.on('commit', () => events.push('commit'))
      h.gate.on('error', () => {
        t.notOk(h.gate.isOpen, 'Supervisor observes an already stopped Gate')
        events.push('shutdown')
      })
      try {
        await h.gate.open()
        const work = h.gate.append(Buffer.from('one')).catch((err) => err)
        const queued = h.gate.append(Buffer.from('two')).catch((err) => err)
        await immediate()
        const first = pending.get(order[0])
        h.complete(order[0], { ...first.message, cid: rpcId('old-input') }, first.outputs)
        await immediate()
        t.deepEqual(events, [], 'stale fence completion does not count')
        for (const role of order.slice(0, 2)) {
          pending.get(role).complete()
          pending.get(role).complete()
          await immediate()
          t.ok(h.gate.isOpen, 'one or two replies, including duplicates, cannot stop Gate')
          t.deepEqual(events, [], 'ordinary outputs wait for all three too')
        }
        pending.get(order[2]).complete()
        const result = await work
        t.equal(result.code, code)
        t.equal(result.message, 'original command repair error', 'preceding client result is preserved')
        const stopped = await queued
        t.equal(stopped.code, code, 'queued work fails with the agreed repair reason')
        t.deepEqual(events, ['remote', 'commit', 'shutdown'], 'fence follows preserved outputs in order')
        t.deepEqual(h.errors, [stopped], 'one agreed shutdown notification reaches Supervisor')
        t.equal(h.requests.filter(({ message }) => message.type === 'append').length, 3,
          'queued work never reaches the Procs')
        t.notOk(h.requests.some(({ message }) => message.type === 'close'),
          'the agreed stop does not require a local close acknowledgement')
        await h.gate.close()
        t.equal(h.requests.filter(({ message }) => message.type === 'close').length, 4,
          'explicit cleanup remains available after the fence')
      } finally { await h.gate.close() }
    }
  }
  t.end()
})

test('Gate checks fence agreement before release and validates its code when routing', async (t) => {
  const prefix = wire.encodePayload({ to: 'b', message: { type: 'append', cid: rpcId('ordinary-output') } })
  const cases = [
    ['invalid repair code', fence(Err.SQLITE_ERROR), Err.RPC_ILLEGAL, 1],
    ['repair code disagreement', fence(), Err.LOCAL_DISAGREE, 0],
  ]
  for (const [name, notice, code, sentCount] of cases) {
    const h = harness({ local({ to, message, complete }) {
      if (message.type !== 'append') { return false }
      const value = name === 'repair code disagreement' && to === 'procB'
        ? fence(Err.REPAIR_OUTSIDE) : notice
      complete(to, message, [prefix, value])
      return true
    } })
    try {
      await h.gate.open()
      const err = await h.gate.append(Buffer.from('one')).catch((err) => err)
      t.equal(err.code, code, name)
      t.equal(h.sent.length, sentCount, name === 'repair code disagreement'
        ? 'checksum disagreement prevents preceding output release'
        : 'ordinary output precedes routing validation')
      t.deepEqual(h.errors, [err], `${name}: one failure notification`)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate rejects fenced startup through its ordinary three-Proc completion path', async (t) => {
  for (const code of [Err.REPAIR_NO_QUORUM, Err.REPAIR_OUTSIDE]) {
    const h = harness({ outputs: (message) => message.type === 'start' ? [fence(code)] : [] })
    try {
      const err = await h.gate.open().catch((err) => err)
      t.equal(err.code, code, 'startup returns the persisted repair reason')
      t.notOk(h.gate.isOpen)
      t.deepEqual(h.errors, [err])
      t.equal(h.requests.filter(({ message }) => message.type === 'start').length, 3)
      t.equal(h.gate._requests.size, 0, 'startup leaves no pending requests')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate retains its normal timeout when fewer than three fence completions arrive', async (t) => {
  for (const count of [1, 2]) {
    const h = harness({ opts: { localTimeout: 30 }, local({ to, message, complete }) {
      if (message.type !== 'append') { return false }
      if (procs.indexOf(to) < count) { complete(to, message, [fence()]) }
      return true
    } })
    try {
      await h.gate.open()
      const err = await h.gate.append(Buffer.from('one')).catch((err) => err)
      t.equal(err.code, Err.LOCAL_TIMEOUT, `${count} replies: missing completion is an ordinary timeout`)
      t.deepEqual(h.errors, [err])
      t.equal(h.sent.length, 0)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('a remote fence-shaped frame cannot directly shut down Gate', async (t) => {
  const h = harness()
  try {
    await h.gate.open()
    h.gate.onReceive(wire.encodeFrame({ to: 'gate', message: {
      type: 'fence', code: Err.REPAIR_NO_QUORUM,
    } }))
    await immediate()
    t.ok(h.gate.isOpen)
    t.deepEqual(h.errors, [])
    t.equal(h.requests.filter(({ message }) => message.type === 'cluster_message').length, 3,
      'remote input is delegated to the Procs rather than treated as local agreement')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate defaults Apply timeout to twice Proc appendTimeout and permits an override', async (t) => {
  for (const applyTimeout of [undefined, 12_000]) {
    const h = harness({ appendTimeout: 2_300, opts: { applyTimeout } })
    try {
      t.equal(h.gate.applyTimeout, applyTimeout ?? null, 'omitted timeout is unresolved before startup')
      await h.gate.open()
      t.equal(h.gate.applyTimeout, applyTimeout ?? 4_600,
        'startup resolves the default without changing an explicit override')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate requires local agreement on appendTimeout before opening databases', async (t) => {
  const h = harness({ local({ to, message, reply }) {
    if (to !== 'procC' || message.type !== 'hello') { return false }
    reply(to, { type: 'ack', cid: message.cid, appendTimeout: 2_000 })
    return true
  } })
  try {
    await assert.rejects(h.gate.open(), { code: Err.LOCAL_DISAGREE })
    t.notOk(h.requests.some(({ message }) => message.type === 'open'),
      'disagreeing deadlines cannot select runtime settings or open a database')
    t.equal(h.errors[0].code, Err.LOCAL_DISAGREE)
  } finally { await h.gate.close() }
  t.end()
})

test('Gate hello retries use fresh CIDs and one seed before opening', async (t) => {
  let release
  let old
  const h = harness({
    opts: { localTimeout: 30 },
    local({ to, message, reply }) {
      if (to !== 'procB' || message.type !== 'hello') { return false }
      if (!old) { old = message; return true }
      release = () => reply(to, { type: 'ack', cid: message.cid, appendTimeout: 1_500 })
      reply(to, { type: 'ack', cid: old.cid, appendTimeout: 1_500 })
      return true
    },
  })
  const opening = h.gate.open()
  while (!release) { await delay(2) }
  t.equal(h.requests.filter((r) => r.message.type === 'open').length, 0,
    'expired ACK cannot finish hello')
  release()
  await opening
  const hellos = h.requests.filter((r) => r.message.type === 'hello')
  const seeds = hellos.map((r) => r.message.seed)
  t.ok(seeds.every((seed) => seed.length === 16 && seed.equals(seeds[0])), 'all attempts share one seed')
  const b = hellos.filter((r) => r.to === 'procB')
  t.notEqual(b[0].message.cid, b[1].message.cid, 'retry has a fresh CID')
  t.deepEqual(h.requests.filter((r) => r.to === 'procA').map((r) => r.message.type),
    ['hello', 'open', 'capture', 'adopt', 'reconcile', 'start'], 'startup requests stay ordered')
  t.equal(h.gate.tickCount, 1n, 'runtime start is first ordered input')
  await h.gate.close()
  t.end()
})

test('Gate opens database owners one at a time before capture', async (t) => {
  let release
  const h = harness({
    local({ to, message, reply }) {
      if (to !== 'procA' || message.type !== 'open') { return false }
      release = () => reply(to, { type: 'ack', cid: message.cid })
      return true
    },
  })
  const opening = h.gate.open()
  await immediate()
  const open = h.requests.find(({ to, message }) => to === 'procA' && message.type === 'open')
  h.gate.onReceive(wire.encodeFrame({ type: 'ack', from: 'procA', cid: open.message.cid }))
  await immediate()
  t.deepEqual(h.requests.filter((r) => r.message.type === 'open').map((r) => r.to), ['procA'],
    'a remote frame claiming procA cannot complete its pending local open')
  t.notOk(h.requests.some((r) => r.message.type === 'capture'), 'capture has not started')
  release()
  await opening
  t.deepEqual(h.requests.filter((r) => r.message.type === 'open').map((r) => r.to),
    ['procA', 'procB', 'procC', 'apply'], 'all owners finish opening in fixed order')
  t.equal(h.requests.filter((r) => r.message.type === 'capture').length, 3,
    'all three Procs then independently capture the stable files')
  await h.gate.close()
  t.end()
})

test('Gate finishes each capture before opening the next Proc reader', async (t) => {
  const captures = []
  const h = harness({
    local({ to, message, reply }) {
      if (message.type !== 'capture') { return false }
      captures.push({ to, release: () => reply(to, {
        type: 'ack', cid: message.cid,
        selection: { state: Buffer.alloc(16), receipt: Buffer.alloc(16), donor: 'procA' },
      }) })
      return true
    },
  })
  try {
    const opening = h.gate.open()
    for (let index = 0; index < procs.length; index++) {
      await immediate()
      t.deepEqual(captures.map(({ to }) => to), procs.slice(0, index + 1),
        'later readers wait for the current capture to finish')
      t.notOk(h.requests.some(({ message }) => message.type === 'adopt'),
        'adoption waits for all three independent selections')
      captures[index].release()
    }
    await opening
    t.ok(h.gate.isOpen)
    t.deepEqual(h.errors, [])
    await h.gate.close()
  } finally { h.gate.stop() }
  t.end()
})

test('Gate sends each ordered operation directly in its type field', async (t) => {
  const remote = wire.encodeFrame({ to: 'a', message: {
    type: 'vote_request', from: 'b', term: 1n, termP: -1n, seqP: -1n,
  } })
  const h = harness({
    opts: { tickInterval: 2 },
    local({ to, message, reply }) {
      if (message.type !== 'execute') { return false }
      reply(to, executionReply(message))
      return true
    },
    outputs(input) {
      if (input.type === 'append') {
        return [wire.encodePayload({ to: 'apply', message: execution(rpcId('operation-type'), input.tickCount) }), client(input)]
      }
      if (input.type === 'drain') {
        return [wire.encodePayload({ to: 'gate', message: { type: 'ack', clientId: input.clientId } })]
      }
      return []
    },
  })
  try {
    await h.gate.open()
    t.deepEqual(await h.gate.append(Buffer.from('work')), [3n, 'work'])
    h.gate.onReceive(remote)
    await delay(10)
    await h.gate.drainCmd()
    const inputs = h.requests.filter(({ to, message }) => to === 'procA' && isInputType(message.type))
    t.deepEqual([...new Set(inputs.map(({ message }) => message.type))].sort(),
      ['append', 'apply_result', 'cluster_message', 'drain', 'start', 'tick'])
    t.ok(inputs.every(({ message }) => !Object.hasOwn(message, 'kind')), 'ordered frames have no kind field')
    t.ok(inputs.every(({ message }, index) => message.tickCount === BigInt(index + 1)),
      'all operation types share the ordered tick sequence')
    t.deepEqual(inputs.find(({ message }) => message.type === 'cluster_message').message.frame,
      remote, 'cluster message retains the original remote frame')
    const apply = inputs.find(({ message }) => message.type === 'apply_result').message
    t.equal(wire.decodeFrame(apply.frame).type, 'ack', 'Apply completion keeps its own checksummed ACK frame')
    t.deepEqual(h.errors, [])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate correlates later client results independently of input RPC calls', async (t) => {
  let first
  const h = harness({ outputs(input) {
    if (input.type !== 'append') { return [] }
    if (!first) { first = input }
    if (input.cid === first.cid) { return [] }
    return [input, first].map((pending) => wire.encodePayload({
      to: 'gate', message: {
        type: 'ack', clientId: pending.clientId,
        cid: pending === first ? input.cid : first.cid,
        cmdSeq: 3n, results: pending.items.map((item) => [0, item.toString()]),
      },
    }))
  } })
  try {
    await h.gate.open()
    const one = h.gate.append(Buffer.from('one'))
    one.catch(() => {})
    await immediate()
    t.notEqual(first.clientId, first.cid, 'public operation and input RPC have different IDs')
    t.equal(h.gate._requests.size, 0, 'all three Procs completed the first input')
    t.ok(h.gate._clients.has(first.clientId), 'the public operation is still pending')
    const two = h.gate.append(Buffer.from('two'))
    t.deepEqual(await Promise.all([one, two]), [[3n, 'one'], [3n, 'two']],
      'out-of-order results select callers by clientId, ignoring unrelated cid fields')
    t.equal(h.gate._clients.size, 0)
    t.deepEqual(h.errors, [])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate append deadline includes its input queue while timed-out work keeps the supplied buffers', async (t) => {
  let release
  const h = harness({
    appendTimeout: 30,
    outputs: (input) => input.type === 'append' ? [client(input)] : [],
    local({ to, message, complete }) {
      if (to !== 'procC' || message.type !== 'cluster_message') { return false }
      release = () => complete(to, message)
      return true
    },
  })
  try {
    await h.gate.open()
    h.gate.onReceive(wire.encodeFrame({ to: 'a', message: {
      from: 'b', type: 'vote_request', term: 1n, termP: -1n, seqP: -1n,
    } }))
    await immediate()
    t.equal(typeof release, 'function', 'an earlier input is held at the three-Proc barrier')
    const bytes = Buffer.from('original')
    const items = [bytes]
    const error = await h.gate.appendBatch(items).catch((err) => err)
    t.equal(error.code, Err.APPEND_TIMEOUT, 'the caller times out before its input can run')
    t.equal(h.requests.filter(({ message }) => message.type === 'append').length, 0,
      'no Proc has received the queued append')
    t.equal(h.gate._queue.filter(({ input }) => input.type === 'append').length, 1,
      'the timed-out append remains queued')
    t.equal(h.gate._clients.size, 0, 'the expired caller no longer waits for a result')
    t.ok(h.gate.isOpen, 'a public append deadline does not stop Gate')

    const queued = h.gate._queue.find(({ input }) => input.type === 'append').input
    t.equal(queued.items, items, 'the queued append retains ownership of the supplied array')
    t.equal(queued.items[0], bytes, 'timeout does not copy the submitted buffer')
    release()
    await immediate()
    const dispatched = h.requests.filter(({ message }) => message.type === 'append')
    t.equal(dispatched.length, 3, 'the retained append executes once on each Proc')
    t.ok(dispatched.every(({ message }) => message.items.length === 1 &&
      message.items[0].equals(Buffer.from('original'))),
    'the queued command still executes after its caller timed out')
    t.deepEqual(h.errors, [], 'the late agreed result is ignored without a fatal error')
    t.deepEqual(await h.gate.append(Buffer.from('next')), [3n, 'next'],
      'a subsequent append still receives its own result')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate duplicate client IDs reject the new call without replacing or queuing it', async (t) => {
  const completions = []
  const h = harness({
    local({ to, message, complete }) {
      if (message.type !== 'append') { return false }
      completions.push(() => complete(to, message, [client(message)]))
      return true
    },
  })
  try {
    await h.gate.open()
    let first
    let duplicate
    const nextClientId = h.gate._nextClientId
    try {
      h.gate._nextClientId = () => rpcId('same-client-id')
      first = h.gate.append(Buffer.from('first'))
      duplicate = h.gate.appendBatch([Buffer.from('duplicate')])
    } finally { h.gate._nextClientId = nextClientId }
    first.catch(() => {})
    await assert.rejects(duplicate, { code: Err.MONSTER_ILLEGAL, message: 'duplicate client id' })
    await immediate()
    t.equal(h.gate._clients.size, 1, 'the original caller remains pending')
    t.deepEqual(h.requests.filter(({ message }) => message.type === 'append')
      .map(({ message }) => message.items[0].toString()), ['first', 'first', 'first'],
    'only the original call reaches the three Procs')
    for (const complete of completions) { complete() }
    t.deepEqual(await first, [3n, 'first'], 'the original caller still receives its result')
    t.equal(h.gate._clients.size, 0)
    t.ok(h.gate.isOpen)
    t.deepEqual(h.errors, [])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate duplicate local CIDs reject the new request without replacing or sending it', async (t) => {
  const h = harness({
    local: ({ message }) => message.type === 'execute',
  })
  try {
    await h.gate.open()
    const message = execution(rpcId('same-local-cid'))
    const first = h.gate._request('apply', message)
    first.catch(() => {})
    const pending = h.gate._requests.get(`apply:${message.cid}`)
    await assert.rejects(h.gate._request('apply', message), {
      code: Err.MONSTER_ILLEGAL, message: 'duplicate local request cid',
    })
    t.equal(h.gate._requests.get(`apply:${message.cid}`), pending,
      'the original request and timeout remain registered')
    t.equal(h.requests.filter(({ message }) => message.type === 'execute').length, 1,
      'the duplicate is never sent')
    t.ok(h.gate.isOpen, 'rejecting the duplicate alone does not stop Gate')
    t.deepEqual(h.errors, [])
    const completion = executionReply(message)
    h.reply('apply', completion)
    t.deepEqual(wire.decodeFrame(await first), completion, 'the original request still receives its reply frame')
    t.equal(h.gate._requests.size, 0)
  } finally { await h.gate.close() }
  t.end()
})

test('Gate duplicate Apply request CIDs from agreed outputs remain fatal', async (t) => {
  const h = harness({
    local: ({ message }) => message.type === 'execute',
    outputs: (input) => input.type === 'append'
      ? [0, 1].map(() => wire.encodePayload({
        to: 'apply', message: execution(rpcId('same-output-cid'), input.tickCount),
      })) : [],
  })
  let closed = false
  h.gate.on('close', () => { closed = true })
  try {
    await h.gate.open()
    await assert.rejects(h.gate.append(Buffer.from('work')), {
      code: Err.MONSTER_ILLEGAL, message: 'duplicate local request cid',
    })
    t.notOk(h.gate.isOpen)
    t.equal(h.errors.length, 1, 'the local request collision is reported once')
    t.equal(h.errors[0].code, Err.MONSTER_ILLEGAL)
    t.equal(h.requests.filter(({ message }) => message.type === 'execute').length, 1,
      'only the first Apply request is sent')
    t.equal(h.gate._requests.size, 0, 'fatal stop settles the original request')
    t.notOk(closed, 'fatal stop does not emit close')
    t.notOk(h.requests.some(({ message }) => message.type === 'close'),
      'fatal stop leaves cleanup explicit')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate repeated open waits for the same startup result', async (t) => {
  for (const finish of ['complete', 'timeout', 'close']) {
    let releaseC
    const h = harness({
      local({ to, message, complete }) {
        if (to !== 'procC' || message.type !== 'start') { return false }
        releaseC = () => complete(to, message)
        return true
      },
    })
    try {
      const opening = h.gate.open().then(() => null, (err) => err)
      await immediate()
      t.equal(typeof releaseC, 'function', `${finish}: final startup completion is held`)
      let settled = false
      const repeated = h.gate.open().then(() => null, (err) => err)
        .then((result) => { settled = true; return result })
      await immediate()
      t.notOk(settled, `${finish}: repeated open remains pending`)
      if (finish === 'complete') { releaseC() }
      if (finish === 'close') { await h.gate.close() }
      const [first, second] = await Promise.all([opening, repeated])
      if (finish === 'complete') {
        t.equal(first, null, 'startup succeeds after all three complete')
        await h.gate.open()
      } else {
        t.equal(first.code, finish === 'timeout' ? Err.LOCAL_TIMEOUT : Err.NODE_NOT_OPEN)
      }
      t.equal(second, first, `${finish}: both callers receive the same result`)
      t.equal(h.requests.filter((r) => r.message.type === 'open').length, 4,
        `${finish}: owners are opened only once`)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate holds every output until all three complete in any arrival order', async (t) => {
  const orders = [
    ['procA', 'procB', 'procC'], ['procA', 'procC', 'procB'],
    ['procB', 'procA', 'procC'], ['procB', 'procC', 'procA'],
    ['procC', 'procA', 'procB'], ['procC', 'procB', 'procA'],
  ]
  for (const delayed of [false, true]) {
    for (const order of orders) {
      const completions = new Map()
      let outputs
      const h = harness({
        local({ to, message, complete, reply }) {
          if (message.type === 'execute') {
            reply(to, executionReply(message))
            return true
          }
          if (message.type !== 'append') { return false }
          outputs = [
            wire.encodePayload({ to: 'b', message: { type: 'append', data: Buffer.from('remote') } }),
            wire.encodePayload({ to: 'apply', message: execution(rpcId('barrier'), message.tickCount) }),
            wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
            client(message),
          ]
          completions.set(to, () => complete(to, message, outputs))
          return true
        },
      })
      let changes = 0
      h.gate.on('change', () => { changes++ })
      try {
        await h.gate.open()
        let settled = false
        const pending = h.gate.append(Buffer.from('one')).then((value) => {
          settled = true
          return value
        })
        await immediate()
        h.gate.onReceive(wire.encodeFrame({ to: 'a', message: { type: 'append' } }))
        for (let i = 0; i < order.length; i++) {
          if (delayed) { setImmediate(completions.get(order[i])) }
          else { completions.get(order[i])() }
          await immediate()
          if (i === 2) { break }
          t.equal(h.sent.length, 0, `${order.join('/')}: remote output waits`)
          t.notOk(h.requests.some(({ message }) => message.type === 'execute'), 'Apply request waits')
          t.equal(changes, 0, 'events wait')
          t.notOk(settled, 'caller result waits')
          t.notOk(h.requests.some(({ message }) => message.type === 'cluster_message'), 'next input waits')
        }
        t.deepEqual(await pending, [3n, 'one'])
        await immediate()
        t.equal(h.sent.length, 1, 'remote output releases once')
        t.equal(changes, 1, 'event releases once')
        const apply = h.requests.find(({ message }) => message.type === 'execute')
        for (const [sent, payload] of [[h.sent[0].frame, outputs[0]], [apply.frame, outputs[1]]]) {
          t.equal(sent.length, payload.length + 16, 'frame retains a 16-byte checksum header')
          t.deepEqual(sent.subarray(0, 8), contribution('procB', payload), 'prefix comes from B')
          t.deepEqual(sent.subarray(8, 16), contribution('procC', payload), 'suffix comes from C')
          t.deepEqual(wire.verifyFrame(sent), payload, 'receiver verifies exact original payload bytes')
        }
        t.equal(h.requests.filter(({ message }) => message.type === 'cluster_message').length, 3,
          'next input fans out after all three complete')
        t.deepEqual(h.errors, [])
      } finally { await h.gate.close() }
    }
  }
  t.end()
})

test('Gate shares one stable input frame across synchronous and delayed fanout', async (t) => {
  for (const delayed of [false, true]) {
    const saved = []
    const h = harness({
      local({ to, message, frame, complete }) {
        if (!isInputType(message.type)) { return false }
        saved.push({ frame, bytes: Buffer.from(frame), message })
        const respond = () => complete(to, message,
          message.type === 'append' ? [client(message)] : [])
        if (delayed) { setImmediate(respond) } else { respond() }
        return true
      },
    })
    try {
      await h.gate.open()
      t.deepEqual(await h.gate.append(Buffer.from('one')), [3n, 'one'])
      t.deepEqual(await h.gate.append(Buffer.from('two')), [3n, 'two'])
      await immediate()
      const inputs = h.requests.filter((request) =>
        request.to === 'procA' && isInputType(request.message.type))
      t.equal(inputs.length, 3, 'startup and both commands complete')
      for (const input of inputs) {
        const fanout = saved.filter(({ message }) => message.cid === input.message.cid)
        t.equal(fanout.length, 3, 'every Proc receives the input')
        t.ok(fanout.every(({ frame }) => frame === input.frame),
          'all Procs receive the same encoded Buffer')
        t.ok(fanout.every(({ frame, bytes }) => frame.equals(bytes)),
          'interleaved replies and later inputs cannot overwrite retained frames')
      }
      t.equal(h.errors.length, 0)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate does not rehash output bytes damaged after agreement', async (t) => {
  for (const destination of ['b', 'apply']) {
    const marker = Buffer.from('amount=1')
    const original = wire.encodePayload({ to: destination, message: destination === 'apply'
      ? { ...execution(rpcId('damaged-after-agreement')), items: [marker] }
      : { type: 'append', data: marker } })
    const applyFrames = []
    let aPayload
    const h = harness({
      local({ to, message }) {
        if (message.type !== 'append') { return false }
        const outputs = [
          wire.encodePayload({ to: 'gate', message: { type: 'commit', seq: 3n, status: status() } }),
          original,
          client(message),
        ]
        const response = wire.encodeFrame({ type: 'ack', cid: message.cid, tickCount: message.tickCount,
          outputs: to === 'procA' ? outputs : outputs.map((payload) => contribution(to, payload)),
        })
        if (to === 'procA') { aPayload = wire.decodeFrame(response).outputs[1] }
        h.gate.onReceive(response, to)
        return true
      },
    })
    const localSend = h.gate._localSend
    h.gate._localSend = (to, bytes) => {
      if (to === 'apply' && wire.decodePayload(bytes.subarray(16)).to === 'apply') {
        applyFrames.push(bytes)
        return
      }
      return localSend(to, bytes)
    }
    h.gate.on('commit', () => {
      const index = aPayload.indexOf(marker)
      assert.ok(index >= 0)
      aPayload[index + marker.length - 1] ^= 1
    })
    try {
      await h.gate.open()
      await h.gate.append(Buffer.from('work'))
      const frames = destination === 'apply' ? applyFrames : h.sent.map(({ frame }) => frame)
      t.equal(frames.length, 1, `${destination}: one frame reaches the receiving boundary`)
      t.deepEqual(frames[0].subarray(0, 16), wire.checksum(original), 'original B/C checksum is retained')
      t.notDeepEqual(frames[0].subarray(16), original, 'fault changed the agreed payload')
      t.throws(() => wire.verifyFrame(frames[0]), (err) => err.code === Err.FRAME_CORRUPT,
        'receiver rejects damage instead of accepting a recomputed checksum')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate waits for A before comparing the independent checksum halves', async (t) => {
  let releaseA
  const h = harness({
    local({ to, message, reply, complete }) {
      if (message.type !== 'append') { return false }
      if (to === 'procA') { releaseA = () => complete(to, message, [client(message)]) }
      else {
        reply(to, { type: 'ack', cid: message.cid, tickCount: message.tickCount,
          outputs: [Buffer.alloc(8, to === 'procB' ? 1 : 2)] })
      }
      return true
    },
  })
  try {
    await h.gate.open()
    const pending = h.gate.append(Buffer.from('bad')).catch((err) => err)
    await immediate()
    t.deepEqual(h.errors, [], 'different halves alone cannot be compared')
    t.ok(h.gate.isOpen)
    releaseA()
    t.equal((await pending).code, Err.LOCAL_DISAGREE)
    t.equal(h.errors[0].code, Err.LOCAL_DISAGREE)
    t.notOk(h.gate.isOpen)
  } finally { await h.gate.close() }
  t.end()
})

test('Gate rejects different output counts and preserves received error stacks', async (t) => {
  const h = harness({
    local({ to, message, complete }) {
      if (message.type !== 'append') { return false }
      complete(to, message, to === 'procA' ? [client(message)] : [])
      return true
    },
  })
  await h.gate.open()
  await assert.rejects(h.gate.append(Buffer.alloc(0)), { code: Err.LOCAL_DISAGREE })
  await h.gate.close()
  const second = harness({ outputs: (input) => input.type === 'append'
    ? [client(input, [[1, 'apply failed', Err.APPLY_ERROR, null, 'original application stack']])] : [] })
  await second.gate.open()
  try { await second.gate.append(Buffer.alloc(0)); t.fail('expected rejection') } catch (err) {
    t.equal(err.message, 'apply failed')
    t.equal(err.stack, 'original application stack')
    t.equal(err.code, Err.APPLY_ERROR)
  }
  await second.gate.close()
  t.end()
})

test('Gate assigns monotonic timestamps and counts every ordered input', async (t) => {
  const hrtime = process.hrtime.bigint
  let clock = 10_000_000_000n
  const h = harness({ outputs: (input) => input.type === 'append' ? [client(input)] : [] })
  try {
    process.hrtime.bigint = () => clock
    await h.gate.open()
    clock += 50_000_000n
    await h.gate.append(Buffer.from('second'))
    clock += 100_000_000n
    await h.gate.appendBatch([Buffer.from('third'), Buffer.from('fourth')])
    const a = h.requests.filter((r) => r.to === 'procA' && isInputType(r.message.type))
    t.deepEqual(a.map((r) => r.message.tickCount), [1n, 2n, 3n])
    t.deepEqual(a.map((r) => r.message.timems), [0, 50, 150])
    for (const input of a) {
      t.equal(h.requests.filter((r) => r.message.cid === input.message.cid &&
        r.message.timems === input.message.timems).length, 3, 'fanout shares timestamp')
    }
  } finally {
    process.hrtime.bigint = hrtime
    await h.gate.close()
  }
  t.end()
})

test('Gate fails fatally on monotonic clock regression or upper-bit timems corruption', async (t) => {
  const hrtime = process.hrtime.bigint
  let clock = 20_000_000_000n
  const h1 = harness({ outputs: (input) => input.type === 'append' ? [client(input)] : [] })
  try {
    process.hrtime.bigint = () => clock
    await h1.gate.open()
    clock += 50_000_000n
    await h1.gate.append(Buffer.from('ok'))
    h1.gate.timems += 2 ** 40
    clock += 10_000_000n
    const err = await h1.gate.append(Buffer.from('after-flip')).catch((e) => e)
    t.equal(err.code, Err.MONSTER_ILLEGAL, 'corrupted high timems fails fast instead of freezing')
    t.equal(h1.errors[0].code, Err.MONSTER_ILLEGAL)
    t.notOk(h1.gate.isOpen)
  } finally {
    process.hrtime.bigint = hrtime
    await h1.gate.close()
  }

  const h2 = harness({
    opts: { localTimeout: 200 },
    outputs: (input) => input.type === 'append' ? [client(input)] : [],
  })
  try {
    clock = 30_000_000_000n
    process.hrtime.bigint = () => clock
    await h2.gate.open()
    clock += BigInt(Math.max(10 * h2.gate._appendTimeout, 2 * h2.gate.localTimeout) + 1) * 1_000_000n
    const err = await h2.gate.append(Buffer.from('huge-step')).catch((e) => e)
    t.equal(err.code, Err.MONSTER_ILLEGAL, 'oversized forward step fails fast')
    t.equal(h2.errors[0].code, Err.MONSTER_ILLEGAL)
    t.notOk(h2.gate.isOpen)
  } finally {
    process.hrtime.bigint = hrtime
    await h2.gate.close()
  }
  t.end()
})

test('Gate coalesces ticks while a Proc completion is delayed', async (t) => {
  let releaseC
  const h = harness({
    opts: { tickInterval: 2 },
    outputs: (input) => input.type === 'append' ? [client(input)] : [],
    local({ to, message, complete }) {
      if (to !== 'procC' || message.type !== 'append') { return false }
      releaseC = () => complete(to, message, [client(message)])
      return true
    },
  })
  await h.gate.open()
  const pending = h.gate.append(Buffer.from('hold'))
  await delay(15)
  t.equal(h.gate._queue.filter((work) => work.input.type === 'tick').length, 1,
    'only one clock input waits')
  const sentBefore = Number((process.hrtime.bigint() - h.gate._clockStart) / 1_000_000n)
  releaseC()
  await pending
  await immediate()
  const tick = h.requests.find((r) => r.to === 'procA' && r.message.type === 'tick')
  t.ok(tick.message.timems >= sentBefore, 'tick gets current time at dispatch')
  await h.gate.close()
  t.end()
})

test('Gate Apply watchdog expires while a later input waits for a third Proc', async (t) => {
  const execute = wire.encodePayload({ to: 'apply', message: execution(rpcId('apply-timeout')) })
  const h = harness({
    opts: { applyTimeout: 30 },
    outputs: (input) => input.type === 'append' ? [execute] : [],
    local({ to, message }) {
      return message.type === 'execute' || (to === 'procC' && message.type === 'cluster_message')
    },
  })
  try {
    await h.gate.open()
    const pending = h.gate.append(Buffer.from('item')).catch((err) => err)
    await immediate()
    h.gate.onReceive(wire.encodeFrame({ to: 'a', message: { type: 'append' } }))
    await immediate()
    t.ok(h.requests.some(({ to, message }) => to === 'procC' && message.type === 'cluster_message'),
      'a later input is waiting for its third completion')
    t.equal((await pending).code, Err.APPLY_TIMEOUT)
    t.equal(h.errors[0].code, Err.APPLY_TIMEOUT, 'native watchdog runs independently of barrier')
    const request = h.requests.find((r) => r.message.type === 'execute')
    t.ok(request.frame.subarray(16).equals(execute), 'Apply receives unchanged agreed bytes')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate cancels Apply timeout when reply arrives before queued delivery', async (t) => {
  let clientId
  let replyApply
  let releaseC
  const execute = wire.encodePayload({ to: 'apply', message: execution(rpcId('apply-fast')) })
  const h = harness({
    opts: { applyTimeout: 25 },
    outputs(input) {
      if (input.type === 'append') { clientId = input.clientId; return [execute] }
      if (input.type === 'apply_result') {
        return [client({ clientId, items: [Buffer.from('done')] })]
      }
      return []
    },
    local({ to, message, reply, complete }) {
      if (message.type === 'execute') {
        replyApply = () => reply(to, { ...executionReply(message), warnings: [{
          message: 'item rejected', code: Err.APPLY_ERROR, sqlCode: null, stack: 'user trace',
        }] })
        return true
      }
      if (to === 'procC' && message.type === 'cluster_message') {
        releaseC = () => complete(to, message)
        return true
      }
      return false
    },
  })
  try {
    await h.gate.open()
    const pending = h.gate.append(Buffer.from('work'))
    await immediate()
    h.gate.onReceive(wire.encodeFrame({ to: 'a', message: { type: 'append' } }))
    await immediate()
    replyApply()
    await delay(40)
    t.equal(h.errors.length, 0, 'reply arrival cancels timeout despite delayed delivery')
    t.equal(h.warnings.length, 0, 'Gate does not emit diagnostics bundled in an Apply reply')
    t.equal(h.requests.filter((r) => r.message.type === 'apply_result').length, 0)
    releaseC()
    t.deepEqual(await pending, [3n, 'done'])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate stop cancels local work without coordinating owner shutdown', async (t) => {
  const h = harness({
    local({ message }) { return message.type === 'append' },
  })
  try {
    await h.gate.open()
    const command = h.gate.append(Buffer.from('pending')).catch((err) => err)
    const queued = h.gate.append(Buffer.from('queued')).catch((err) => err)
    const changed = h.gate.awaitEvent('change').catch((err) => err)
    let closed = false
    const closing = h.gate.awaitEvent('close').then(() => { closed = true })
    await immediate()
    h.gate.stop()
    t.notOk(h.gate.isOpen, 'stopping is immediate')
    t.equal(h.gate._requests.size, 0, 'stop finishes every outstanding RPC')
    t.equal(h.gate._clients.size, 0, 'each pending or queued client removes itself during stop')
    t.equal(h.gate._eventWaiters.size, 0, 'event waits remove themselves during stop')
    t.equal((await command).code, Err.NODE_NOT_OPEN)
    t.equal((await queued).code, Err.NODE_NOT_OPEN)
    t.equal((await changed).code, Err.NODE_NOT_OPEN)
    h.gate.stop()
    t.notOk(closed, 'close wait still requires coordinated cleanup')
    t.deepEqual(h.errors, [], 'explicit stop emits no error')
    t.equal(h.requests.filter(({ message }) => message.type === 'close').length, 0,
      'stop sends no close requests')
    const reopened = await h.gate.open().catch((err) => err)
    t.equal(reopened.code, Err.NODE_NOT_OPEN, 'stopped Gate cannot reopen')
    await h.gate.close()
    await closing
    t.ok(closed, 'explicit coordinated close remains available')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate stop preserves an earlier fatal error', async (t) => {
  const h = harness()
  await h.gate.open()
  h.gate.onReceive(Buffer.alloc(17), 'procA')
  const failure = h.errors[0]
  h.gate.stop()
  h.gate.stop()
  const rejected = await h.gate.append(Buffer.from('late')).catch((err) => err)
  t.equal(rejected, failure)
  t.equal(rejected.code, Err.FRAME_CORRUPT)
  t.equal(h.errors.length, 1)
  await h.gate.close()
  t.end()
})

test('Gate rejects corrupt or malformed local replies and closes pending public work', async (t) => {
  const checksum = wire.encodeFrame({ type: 'ack', cid: rpcId('corrupt-local-reply') })
  checksum[checksum.length - 1] ^= 1
  const invalid = [
    ['checksum', checksum, Err.FRAME_CORRUPT],
    ['decode', frame(Buffer.from([0xc4, 2, 0x61])), Err.FRAME_CORRUPT],
    ['header', wire.encodeFrame({ type: 'ack', cid: 3 }), Err.RPC_ILLEGAL],
  ]
  for (const [label, frame, code] of invalid) {
    const h = harness()
    let closed = false
    let fatals = 0
    h.gate.on('close', () => { closed = true })
    h.gate.on('fatal', () => { fatals++ })
    await h.gate.open()
    const pending = h.gate.append(Buffer.from('pending')).catch((err) => err)
    h.gate.onReceive(frame, 'procA')
    t.equal((await pending).code, code, `${label}: pending work rejects`)
    t.equal(h.errors[0].code, code)
    t.notOk(h.gate.isOpen, 'fatal failure stops Gate')
    t.notOk(closed, 'stopping Gate does not claim component shutdown')
    t.equal(fatals, 0, 'fatal handling is internal')
    t.notOk(h.requests.some((r) => r.message.type === 'close'), 'fatal path sends no close requests')
    await h.gate.close()
    t.ok(closed, 'explicit close waits for owner completion')
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 4)
  }
  t.end()
})

test('Gate treats an omitted, undefined, or null sender as remote', async (t) => {
  const h = harness()
  try {
    await h.gate.open()
    const frame = wire.encodeFrame({ to: 'a', message: { type: 'append', from: 'b' } })
    h.gate.onReceive(frame, 'b')
    await immediate()
    t.deepEqual(h.warnings.map((err) => err.code), [Err.RPC_ILLEGAL])
    t.notOk(h.requests.some(({ message }) => message.type === 'cluster_message'),
      'an unknown local sender cannot queue a cluster message')
    h.gate.onReceive(frame)
    h.gate.onReceive(frame, undefined)
    h.gate.onReceive(frame, null)
    await immediate()
    const delivered = h.requests.filter(({ message }) => message.type === 'cluster_message')
    t.deepEqual(delivered.map(({ to }) => to), [...procs, ...procs, ...procs],
      'all three calls deliver the frame to every Proc')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate drops corrupt remote frames without cancelling pending commands', async (t) => {
  const completions = []
  const h = harness({
    local({ to, message, complete }) {
      if (message.type !== 'append') { return false }
      completions.push(() => complete(to, message, [client(message)]))
      return true
    },
  })
  try {
    await h.gate.open()
    let settled = false
    const pending = h.gate.append(Buffer.from('pending')).then(
      (value) => { settled = true; return value },
      (error) => { settled = true; return error },
    )
    await immediate()
    const tickCount = h.gate.tickCount
    const good = wire.encodeFrame({ to: 'a', message: { type: 'append', from: 'b' } })
    const badChecksum = Buffer.from(good)
    badChecksum[0] ^= 1
    const badPayload = Buffer.from(good)
    badPayload[badPayload.length - 1] ^= 1
    const frames = [badChecksum, badPayload, Buffer.alloc(0), Buffer.alloc(16), null]
    for (const [index, frame] of frames.entries()) {
      h.gate.onReceive(frame)
      t.equal(h.warnings.length, index + 1, 'one warning per rejected frame')
      t.equal(h.warnings[index].code, Err.FRAME_CORRUPT)
      t.match(h.warnings[index].message, /^cluster frame: frame (checksum differs|is incomplete)$/)
    }
    await immediate()
    t.deepEqual(h.errors, [], 'remote corruption emits no error')
    t.ok(h.gate.isOpen, 'Gate stays open')
    t.notOk(settled, 'pending command remains pending')
    t.equal(h.gate.tickCount, tickCount, 'rejected frames do not advance the ordered clock')
    t.equal(h.sent.length, 0, 'corrupt requests receive no response')
    for (const complete of completions) { complete() }
    t.deepEqual(await pending, [3n, 'pending'], 'healthy completion still resolves the command')
    await immediate()
    t.notOk(h.requests.some(({ message }) => message.type === 'cluster_message'), 'corrupt frames are never fanned out')
    h.gate.onReceive(good)
    await immediate()
    const delivered = h.requests.filter(({ message }) => message.type === 'cluster_message')
    t.equal(delivered.length, 3, 'a subsequent valid frame reaches all Procs')
    t.ok(delivered.every(({ message }) => message.frame.equals(good)), 'valid frame bytes are preserved')
  } finally { await h.gate.close() }
  t.end()
})

test('remote checksum warning listeners may close Gate or fail fatally', async (t) => {
  for (const action of ['close', 'throw']) {
    const h = harness()
    const failure = new Error('warning listener failed')
    let closing
    try {
      await h.gate.open()
      h.gate.on('warn', () => {
        if (action === 'throw') { throw failure }
        closing = h.gate.close()
      })
      h.gate.onReceive(Buffer.alloc(17))
      t.equal(h.warnings.length, 1)
      t.notOk(h.gate.isOpen, `${action}: listener stops Gate`)
      t.equal(h.errors.length, action === 'throw' ? 1 : 0)
      if (action === 'throw') { t.equal(h.errors[0].stack, failure.stack) }
      await closing
      t.notOk(h.requests.some(({ message }) => message.type === 'cluster_message'), 'no work follows the warning')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate transport failures warn and close cancels awaiting leader', async (t) => {
  const h = harness({
    outputs(input) {
      return input.type === 'append' ? [wire.encodePayload({ to: 'b', message: { type: 'append' } }), client(input)] : []
    },
    send() { throw new Error('lost transport') },
  })
  await h.gate.open()
  t.deepEqual(await h.gate.append(Buffer.from('one')), [3n, 'one'])
  t.equal(h.warnings[0].code, Err.SEND_ERROR)
  const waiting = h.gate.awaitLeader().catch((err) => err)
  await h.gate.close()
  t.equal((await waiting).code, Err.NODE_NOT_OPEN)
  t.equal(h.errors.length, 0)
  t.end()
})

test('Gate close waits observe successful cleanup across lifecycle states', async (t) => {
  let release
  const h = harness({
    local({ to, message, reply }) {
      if (to !== 'procC' || message.type !== 'close') { return false }
      release = () => reply(to, { type: 'ack', cid: message.cid })
      return true
    },
  })
  let resolved = 0
  let closes = 0
  let reentrant
  const wait = () => h.gate.awaitEvent('close').then((value) => { resolved++; return value })
  h.gate.once('close', () => { closes++; reentrant = wait() })
  try {
    const before = wait()
    await immediate()
    t.equal(resolved, 0, 'waiting before open stays pending')
    t.equal(h.requests.length, 0, 'waiting does not start or close components')
    await h.gate.open()
    const running = wait()
    const closing = h.gate.close()
    const during = wait()
    await immediate()
    t.equal(typeof release, 'function', 'one owner has not acknowledged close')
    t.equal(resolved, 0, 'all close waits survive stopping Gate until cleanup succeeds')
    t.equal(h.gate._eventWaiters.size, 0, 'close waits are not shutdown cancellations')
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 4,
      'only explicit close sends requests')
    h.gate.stop()
    t.equal(h.gate.close(), closing, 'stop during cleanup preserves the existing close attempt')
    t.equal(h.gate._requests.size, 1, 'the delayed close RPC remains pending after repeated stop')
    release()
    await closing
    t.equal(h.gate._requests.size, 0, 'the close ACK removes the final RPC')
    t.deepEqual(await Promise.all([before, running, during, reentrant]),
      [undefined, undefined, undefined, undefined], 'all lifecycle waits resolve without a value')
    t.equal(resolved, 4, 'registration inside a close listener resolves too')
    t.equal(h.gate.listenerCount('close'), 0, 'completed waits remove their listeners')
    const requests = h.requests.length
    t.equal(await h.gate.awaitEvent('close'), undefined, 'late registration resolves immediately')
    await h.gate.close()
    t.equal(h.requests.length, requests, 'late waits and repeated close send no requests')
    t.equal(closes, 1, 'successful shutdown emits close once')
    await assert.rejects(h.gate.open(), { code: Err.NODE_NOT_OPEN })
    t.equal(h.requests.length, requests, 'a stopped Gate cannot reopen')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate close waits survive fatal stop until explicit cleanup', async (t) => {
  const h = harness()
  await h.gate.open()
  let resolved = 0
  const before = h.gate.awaitEvent('close').then(() => { resolved++ })
  const ordinary = h.gate.awaitEvent('cmd').catch((err) => err)
  h.gate.onReceive(Buffer.alloc(0), 'procA')
  const after = h.gate.awaitEvent('close').then(() => { resolved++ })
  await immediate()
  t.equal(resolved, 0, 'neither existing nor new close waits resolve on fatal stop')
  t.equal((await ordinary), h.errors[0], 'ordinary waits reject with the fatal error')
  t.equal(h.errors[0].code, Err.FRAME_CORRUPT)
  t.notOk(h.requests.some((r) => r.message.type === 'close'), 'fatal stop and waits send no close requests')
  await h.gate.close()
  await Promise.all([before, after])
  t.equal(resolved, 2, 'explicit successful cleanup resolves both waits')
  t.equal(h.gate.listenerCount('close'), 0, 'resolved waits leave no listeners')
  t.end()
})

test('Gate close waits reject permanently after owner errors or timeouts', async (t) => {
  for (const failure of ['err', 'timeout']) {
    let failing = true
    let lateReply
    const reason = new Err.ErrorWithCode('owner close failed', Err.SQLITE_ERROR)
    const h = harness({
      opts: { localTimeout: 15 },
      local({ to, message, reply }) {
        if (!failing || to !== 'apply' || message.type !== 'close') { return false }
        if (failure === 'err') {
          reply(to, { type: 'err', cid: message.cid, error: wire.errorToWire(reason) })
        }
        lateReply = () => reply(to, { type: 'ack', cid: message.cid })
        return true
      },
    })
    let closes = 0
    let matches = 0
    h.gate.on('close', () => { closes++ })
    const wait = () => h.gate.awaitEvent('close', () => { matches++; return false })
      .then(() => null, (err) => err)
    const before = wait()
    await h.gate.open()
    const running = wait()
    const closing = h.gate.close()
    const during = wait()
    t.equal(h.gate.close(), closing, 'concurrent calls share the first attempt')
    const error = await closing.then(() => null, (err) => err)
    t.equal(error?.code, failure === 'err' ? Err.SQLITE_ERROR : Err.LOCAL_TIMEOUT,
      `${failure}: explicit close still rejects`)
    if (failure === 'err') {
      t.equal(error.message, reason.message, 'owner close error message is preserved')
      t.equal(error.stack, reason.stack, 'owner close error stack is preserved')
    }
    for (const waiting of [before, running, during, wait()]) {
      t.equal(await waiting, error, `${failure}: every close wait receives the cleanup failure`)
    }
    t.equal(matches, 0, 'failed cleanup rejects without invoking a close condition')
    t.equal(closes, 0, `${failure}: unsuccessful cleanup emits no close`)
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 4,
      `${failure}: waiting does not retry cleanup`)
    failing = false
    t.equal(h.gate.close(), closing, 'later calls retain the failed attempt')
    t.equal(await h.gate.close().catch((err) => err), error, 'the original failure is retained')
    lateReply()
    await immediate()
    t.equal(closes, 0, 'a late ACK cannot turn failed cleanup into success')
    t.equal(h.requests.filter((r) => r.message.type === 'close').length, 4,
      'recovering transport does not trigger another close request')
    t.equal(h.gate.listenerCount('close'), 1, `${failure}: only the persistent listener remains`)
    t.equal(h.gate._closeWaiters.size, 0, 'failed close waiters are removed')
    t.equal(h.errors.length, 0, `${failure}: Gate does not duplicate owner diagnostics`)
  }
  t.end()
})

test('Gate close waits retain condition behavior before and after cleanup', async (t) => {
  const h = harness()
  const error = new Error('close condition failed')
  const captureThrow = (reason) => h.gate.awaitEvent('close', () => { throw reason }).then(
    () => ({ fulfilled: true }),
    (error) => ({ error }),
  )
  let calls = 0
  let resolved = false
  const rejectMatch = (value) => {
    t.equal(value, undefined, 'close conditions receive no payload')
    calls++
    return false
  }
  h.gate.awaitEvent('close', rejectMatch).then(() => { resolved = true })
  const early = [captureThrow(undefined), captureThrow(error)]
  await h.gate.close()
  for (const [index, reason] of [undefined, error].entries()) {
    t.deepEqual(await early[index], { error: reason }, 'early condition rejects unchanged')
    t.deepEqual(await captureThrow(reason), { error: reason }, 'late condition rejects unchanged')
  }
  h.gate.awaitEvent('close', rejectMatch).then(() => { resolved = true })
  t.equal(await h.gate.awaitEvent('close', () => 'match'), undefined, 'truthy condition resolves late wait')
  await h.gate.close()
  t.notOk(resolved, 'false conditions remain pending after successful close')
  t.equal(calls, 2, 'each false condition runs once without a synthetic close event')
  t.equal(h.gate.listenerCount('close'), 2, 'only unmatched conditions retain listeners')
  t.equal(h.gate._eventWaiters.size, 0, 'close conditions never register shutdown cancellation')
  t.equal(h.errors.length, 0, 'condition failures are returned only to their callers')
  h.gate.removeAllListeners('close')
  t.end()
})

test('Gate awaitEvent preserves every thrown value', async (t) => {
  const h = harness({
    outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { type: 'cmd', cmdSeq: 3n, cmdCount: 1, status: status() },
    }), client(input)] : [],
  })
  const error = new Error('condition failed')
  const stack = error.stack
  const coded = new Err.ErrorWithCode('coded condition failure', Err.ARGUMENT_ILLEGAL)
  try {
    await h.gate.open()
    for (const reason of [undefined, null, false, 0, 0n, '', NaN, error, coded]) {
      const label = `${typeof reason}: ${String(reason)}`
      const waiting = h.gate.awaitEvent('cmd', () => { throw reason }).then(
        (value) => ({ status: 'fulfilled', value }),
        (error) => ({ status: 'rejected', error }),
      )
      await h.gate.append(Buffer.from('work'))
      const result = await waiting
      t.equal(result.status, 'rejected', `${label}: rejects`)
      t.ok(Object.is(result.error, reason), `${label}: preserves the exact thrown value`)
      t.equal(h.gate.listenerCount('cmd'), 0, `${label}: removes the listener`)
      t.equal(h.gate._eventWaiters.size, 0, `${label}: removes the shutdown wait`)
    }
    t.equal(error.stack, stack, 'original stack is unchanged')
    t.equal(h.errors.length, 0, 'condition failures belong to the waiting caller')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate awaitEvent filters events and rejects if its condition closes Gate', async (t) => {
  const h = harness({
    outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { type: 'cmd', cmdSeq: 3n, cmdCount: 1, status: status() },
    }), client(input)] : [],
  })
  try {
    await h.gate.open()
    let calls = 0
    let matched
    const waiting = h.gate.awaitEvent('cmd', (event) => {
      calls++
      if (calls === 1) { return false }
      matched = event
      return true
    })
    await h.gate.append(Buffer.from('skip'))
    t.equal(h.gate.listenerCount('cmd'), 1, 'unmatched event keeps waiting')
    await h.gate.append(Buffer.from('match'))
    t.equal(await waiting, matched, 'returns the exact matching event')
    await h.gate.append(Buffer.from('later'))
    t.equal(calls, 2, 'completed condition is not called again')
    t.equal(h.gate._eventWaiters.size, 0)

    const closing = h.gate.awaitEvent('cmd', () => {
      h.gate.close()
      return true
    })
    const rejected = assert.rejects(closing, { code: Err.NODE_NOT_OPEN })
    await assert.rejects(h.gate.append(Buffer.from('close')), { code: Err.NODE_NOT_OPEN })
    await rejected
    t.equal(h.gate.listenerCount('cmd'), 0, 'shutdown removes the listener')
    t.equal(h.gate._eventWaiters.size, 0, 'shutdown removes the wait')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate rejects differing startup selections before adoption', async (t) => {
  const h = harness({
    local({ to, message, reply }) {
      if (message.type !== 'capture') { return false }
      reply(to, { type: 'ack', cid: message.cid, selection: {
        state: Buffer.alloc(16, to === 'procC' ? 1 : 0), receipt: Buffer.alloc(16), donor: 'procA',
      } })
      return true
    },
  })
  await assert.rejects(h.gate.open(), { code: Err.LOCAL_DISAGREE })
  t.notOk(h.requests.some((r) => r.message.type === 'adopt'), 'no DB is changed by adoption')
  t.equal(h.requests.filter((r) => r.message.type === 'close').length, 0,
    'failed open leaves owner cleanup to the caller')
  await h.gate.close()
  t.equal(h.requests.filter((r) => r.message.type === 'close').length, 4,
    'explicit close still coordinates all owners after failed open')
  t.end()
})

test('Gate requires matching complete DB1 images after receipt reconciliation', async (t) => {
  for (const malformed of [false, true]) {
    const h = harness({ local({ to, message, reply }) {
      if (message.type !== 'reconcile') { return false }
      reply(to, { type: 'ack', cid: message.cid,
        state: to === 'procC' ? Buffer.alloc(malformed ? 15 : 16, 1) : Buffer.alloc(16),
      })
      return true
    } })
    try {
      await assert.rejects(h.gate.open(), {
        code: malformed ? Err.RPC_ILLEGAL : Err.LOCAL_DISAGREE,
      })
      t.notOk(h.requests.some(({ message }) => message.type === 'ready' || message.type === 'start'),
        'no Apply readiness or protocol execution precedes image agreement')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate missing completion or stop releases none of the waiting outputs', async (t) => {
  for (const missing of procs) {
    for (const finish of ['timeout', 'stop']) {
      let late
      const h = harness({
        opts: { localTimeout: 15 },
        local({ to, message, complete }) {
          if (message.type !== 'append') { return false }
          const outputs = [
            wire.encodePayload({ to: 'b', message: { type: 'append' } }),
            wire.encodePayload({ to: 'apply', message: execution(rpcId('missing')) }),
            wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
            client(message),
          ]
          if (to === missing) { late = () => complete(to, message, outputs) }
          else { complete(to, message, outputs) }
          return true
        },
      })
      let changed = false
      h.gate.on('change', () => { changed = true })
      try {
        await h.gate.open()
        const pending = h.gate.append(Buffer.from('wait')).catch((err) => err)
        await immediate()
        if (finish === 'stop') { h.gate.stop() }
        t.equal((await pending).code, finish === 'timeout' ? Err.LOCAL_TIMEOUT : Err.NODE_NOT_OPEN)
        t.equal(h.requests.filter((r) => r.to === missing && r.message.type === 'append').length, 1,
          `${missing}/${finish}: no input retry`)
        t.equal(h.gate._requests.size, 0, 'shutdown clears the remaining requests')
        late()
        await immediate()
        t.equal(h.sent.length, 0, 'no remote send, even after a late completion')
        t.notOk(h.requests.some(({ message }) => message.type === 'execute'), 'no Apply execution')
        t.notOk(changed, 'no event publication')
        t.equal(h.errors.length, finish === 'timeout' ? 1 : 0)
      } finally { await h.gate.close() }
    }
  }
  t.end()
})

test('Gate registers synchronous close before hello continuation resumes', async (t) => {
  const h = harness()
  const opening = h.gate.open().catch((err) => err)
  await h.gate.close()
  t.equal((await opening).code, Err.NODE_NOT_OPEN)
  t.equal(h.requests.filter((r) => r.message.type === 'close').length, 4)
  t.notOk(h.requests.some((r) => r.message.type === 'open'), 'closed Gate does not start DB work')
  t.end()
})

test('Gate drain closes owners after agreed drain result and rejects new commands', async (t) => {
  let release
  const events = []
  const h = harness({
    appendTimeout: 20,
    local({ to, message, complete }) {
      if (message.type !== 'drain') { return false }
      const outputs = [
        wire.encodePayload({ to: 'gate', message: { type: 'ack', clientId: message.clientId } }),
        wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
      ]
      if (to === 'procB') { release = () => complete(to, message, outputs) }
      else { complete(to, message, outputs) }
      return true
    },
  })
  h.gate.on('change', () => {
    events.push('change')
    t.ok(h.gate.isOpen, 'remaining event is delivered before drain stops Gate')
    t.notOk(h.requests.some(({ message }) => message.type === 'close'), 'owners have not been asked to close')
  })
  h.gate.on('close', () => events.push('close'))
  await h.gate.open()
  const draining = h.gate.drainCmd()
  let settled = false
  draining.then(() => { settled = true }, () => { settled = true })
  await assert.rejects(h.gate.append(Buffer.alloc(0)), { code: Err.DRAINING })
  await delay(40)
  t.notOk(settled, 'the public append deadline does not expire a drain request')
  t.equal(h.requests.filter((r) => r.message.type === 'close').length, 0,
    'drain waits for the final completion before closing owners')
  release()
  await draining
  t.notOk(h.gate.isOpen)
  t.equal(h.gate._clients.size, 0, 'successful drain removes its pending client')
  t.equal(h.requests.filter((r) => r.message.type === 'close').length, 4)
  t.deepEqual(events, ['change', 'close'])
  t.end()
})

test('Gate stop during drain output delivery takes precedence over deferred success', async (t) => {
  const h = harness({ outputs: (input) => input.type === 'drain' ? [
    wire.encodePayload({ to: 'gate', message: { type: 'ack', clientId: input.clientId } }),
    wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
  ] : [] })
  h.gate.on('change', () => h.gate.stop())
  try {
    await h.gate.open()
    await assert.rejects(h.gate.drainCmd(), { code: Err.NODE_NOT_OPEN })
    await immediate()
    t.equal(h.gate._clients.size, 0, 'shutdown settles the client before deferred success runs')
    t.notOk(h.requests.some(({ message }) => message.type === 'close'),
      'the cancelled success does not initiate owner cleanup')
    t.deepEqual(h.errors, [])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate warning listener may throw or close without dispatching later Apply work', async (t) => {
  const h = harness({
    outputs(input) {
      if (input.type !== 'append') { return [] }
      return [
        wire.encodePayload({ to: 'b', message: { type: 'append' } }),
        wire.encodePayload({ to: 'apply', message: execution(rpcId('warn-close')) }),
      ]
    },
    send() { throw new Error('transport failed') },
  })
  h.gate.on('warn', () => { throw new Error('listener failed') })
  h.gate.on('warn', () => { h.gate.close().catch(() => {}) })
  await h.gate.open()
  await assert.rejects(h.gate.append(Buffer.from('work')), { message: 'listener failed' })
  await h.gate.close()
  t.equal(h.warnings.length, 1)
  t.equal(h.warnings[0].code, Err.SEND_ERROR, 'Gate reports its own transport warning')
  t.equal(h.errors[0].message, 'listener failed')
  t.equal(h.requests.filter((r) => r.message.type === 'execute').length, 0)
  t.end()
})

test('Gate listener failures stop work before reporting and preserve later listeners', async (t) => {
  for (const type of ['change', 'warn']) {
    const h = harness({
      outputs: (input) => input.type === 'append' ? [wire.encodePayload({
        to: type === 'warn' ? 'b' : 'gate', message: { type: type === 'warn' ? 'append' : 'change', status: status() },
      }), client(input)] : [],
      send() { throw new Error('transport warning') },
    })
    const original = new Error(`${type} listener failed`)
    let delivered = 0
    h.gate.prependListener('error', () => { throw new Error('error listener failed') })
    h.gate.on('error', () => {
      t.notOk(h.gate.isOpen, 'error listeners see stopped admission')
      h.gate.close().catch(() => {})
    })
    h.gate.once(type, () => { throw original })
    h.gate.on(type, () => { delivered++ })
    try {
      await h.gate.open()
      const first = h.gate.append(Buffer.from('first')).catch((err) => err)
      const queued = h.gate.append(Buffer.from('queued')).catch((err) => err)
      const failure = await first
      t.equal(failure, h.errors[0], `${type}: callers and listeners share the terminal error`)
      t.ok(failure instanceof Err.ErrorWithCode)
      t.equal(failure.message, original.message)
      t.equal(failure.stack, original.stack)
      t.equal(await queued, failure, 'queued work is canceled with the same error')
      t.equal(delivered, 1, `${type}: later event listener still runs`)
      t.equal(await h.gate.append(Buffer.from('second')).catch((err) => err), failure)
      t.equal(h.requests.filter(({ message, to }) =>
        to === 'procA' && message.type === 'append').length, 1,
      'queued and subsequent commands never reach the protocol owners')
      t.equal(h.errors.length, 1, `${type}: once listener is not called again`)
      t.equal(delivered, 1, `${type}: subsequent work cannot publish another event`)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate reports close listener failures without repeating shutdown', async (t) => {
  const h = harness()
  const events = []
  const failure = new Error('close listener failed')
  let later = 0
  h.gate.on('close', () => { events.push('close'); throw failure })
  h.gate.on('close', () => { later++ })
  h.gate.on('error', (err) => {
    events.push('error')
    t.notOk(h.gate.isOpen)
    t.equal(err.message, failure.message)
    t.equal(err.stack, failure.stack)
    h.gate.close().catch(() => {})
  })
  try {
    await h.gate.open()
    await h.gate.close()
    await h.gate.close()
    t.deepEqual(events, ['close', 'error'], 'the listener failure follows the close that triggered it')
    t.equal(later, 1, 'later close listeners still run exactly once')
    t.equal(h.requests.filter(({ message }) => message.type === 'close').length, 4,
      'reentrant close does not repeat owner shutdown')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate rejects diagnostic and unknown event outputs instead of forwarding them', async (t) => {
  for (const type of ['warn', 'error', 'fatal', 'unknown']) {
    const h = harness({
      outputs: (input) => input.type === 'append' ? [wire.encodePayload({
        to: 'gate', message: { type, error: { message: 'Proc diagnostic', code: Err.REPAIR_OUTSIDE } },
      }), client(input)] : [],
    })
    let forwarded = 0
    h.gate.on('fatal', () => { forwarded++ })
    h.gate.on('unknown', () => { forwarded++ })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from(type)), { code: Err.RPC_ILLEGAL })
      t.equal(h.errors.length, 1, `${type}: Gate reports only its invalid-output error`)
      t.equal(h.errors[0].code, Err.RPC_ILLEGAL)
      t.equal(h.warnings.length, 0)
      t.equal(forwarded, 0, 'no generic event forwarding')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate preserves supported protocol events', async (t) => {
  const status = {
    state: 'leader', leader: 'a', term: 1n, seq: 4n,
    commitSeq: 4n, commitTerm: 1n, followers: ['b'],
  }
  const messages = [
    { type: 'change' },
    { type: 'commit', seq: 3n },
    { type: 'cmd', cmdSeq: 3n, cmdCount: 1 },
    { type: 'sync', cmdSeq: 3n, syncSeq: 4n, quorum: true, agree: ['a', 'b'], disagree: [], outcomes: [[0, 'work']] },
  ]
  const h = harness({
    outputs: (input) => input.type === 'append'
      ? [...messages.map((message) => wire.encodePayload({
        to: 'gate', message: { ...message, status },
      })), client(input), client(input), wire.encodePayload({
        to: 'gate', message: { type: 'err', clientId: rpcId('old-request'), message: 'late failure', code: Err.NO_LEADER },
      })] : [],
  })
  const events = []
  for (const { type } of messages) { h.gate.on(type, (value) => events.push([type, value])) }
  try {
    await h.gate.open()
    t.deepEqual(await h.gate.append(Buffer.from('work')), [3n, 'work'])
    t.deepEqual(events.map(([type]) => type), messages.map(({ type }) => type))
    t.deepEqual(events[0][1], status, 'change contains only the seven status fields')
    t.equal(events[1][1], 3n)
    t.deepEqual(events[2][1], messages[2])
    t.deepEqual(events[3][1], { ...messages[3], outcomes: [{ status: 'fulfilled', value: 'work' }] })
    t.equal(h.errors.length, 0, 'duplicate and unrelated client results remain ignored')
    t.ok(h.requests.every(({ to }) => [...procs, 'apply'].includes(to)),
      'Gate handles its outputs without an additional localSend')
  } finally { await h.gate.close() }
  t.end()
})

test('both awaitLeader modes observe leader and commit changes without applied progress', async (t) => {
  let committed = false
  const h = harness({
    outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate',
      message: { type: 'change', status: {
        state: 'follower', leader: 'b', term: 2n, seq: 4n,
        commitSeq: committed ? 4n : 3n, commitTerm: committed ? 2n : 1n, followers: [],
      } },
    }), client(input)] : [],
  })
  try {
    await h.gate.open()
    const known = h.gate.awaitLeader()
    let ready = false
    const currentTerm = h.gate.awaitLeader(true).then(() => { ready = true })
    known.catch(() => {})
    currentTerm.catch(() => {})
    await h.gate.append(Buffer.from('leader known'))
    await known
    t.equal(h.gate.leader, 'b')
    t.notOk(ready, 'committed-leader wait remains pending until the current term commits')
    committed = true
    await h.gate.append(Buffer.from('current term committed'))
    await currentTerm
    t.ok(ready)
    t.notOk('appliedSeq' in h.gate)
    t.equal(h.errors.length, 0)
  } finally { await h.gate.close() }
  t.end()
})

test('Gate malformed checksum contribution cannot satisfy an input', async (t) => {
  for (const role of ['procB', 'procC']) {
    const cases = [undefined, null, 'checksum', ...[0, 7, 9, 16, 32].map((size) => Buffer.alloc(size))]
    for (const value of cases) {
      const h = harness({
        local({ to, message, reply }) {
          if (to !== role || message.type !== 'append') { return false }
          reply(to, { type: 'ack', cid: message.cid, tickCount: message.tickCount, outputs: [value] })
          return true
        },
      })
      try {
        await assert.rejects(h.gate.drainCmd(), { code: Err.NODE_NOT_OPEN })
        await h.gate.open()
        await assert.rejects(h.gate.append(Buffer.alloc(0)), { code: Err.RPC_ILLEGAL })
        t.equal(h.errors[0].code, Err.RPC_ILLEGAL,
          `${role}: invalid contribution ${Buffer.isBuffer(value) ? value.length : String(value)} is rejected`)
        t.equal(h.sent.length, 0)
      } finally { await h.gate.close() }
    }
  }
  t.end()
})

test('Gate does not release A/C outputs after synchronous A/B disagreement', async (t) => {
  const output = wire.encodePayload({ to: 'b', message: { type: 'append' } })
  const h = harness({
    local({ to, message, complete, reply }) {
      if (message.type !== 'append') { return false }
      if (to === 'procB') {
        reply(to, { type: 'ack', cid: message.cid, tickCount: message.tickCount, outputs: [Buffer.alloc(8)] })
      } else { complete(to, message, [output]) }
      return true
    },
  })
  await h.gate.open()
  await assert.rejects(h.gate.append(Buffer.from('work')), { code: Err.LOCAL_DISAGREE })
  t.equal(h.sent.length, 0, 'first disagreement prevents later matching evidence from releasing outputs')
  await h.gate.close()
  t.end()
})

test('Gate checks every output before releasing a matching prefix of the list', async (t) => {
  for (const mode of ['A payload', 'B half', 'C half', 'swapped halves', 'output order',
    'procA count', 'procB count', 'procC count']) {
    const h = harness({
      local({ to, message, reply }) {
        if (message.type !== 'append') { return false }
        const outputs = [
          wire.encodePayload({ to: 'b', message: { type: 'append' } }),
          wire.encodePayload({ to: 'apply', message: execution(rpcId('late-disagreement')) }),
          wire.encodePayload({ to: 'gate', message: { type: 'change', status: status() } }),
          client(message),
        ]
        let contributions = to === 'procA' ? outputs
          : outputs.map((payload) => contribution(to, payload))
        if (mode === 'A payload' && to === 'procA') {
          contributions[3] = client(message, [[0, 'different']])
        } else if ((mode === 'B half' && to === 'procB') || (mode === 'C half' && to === 'procC')) {
          contributions[3][0] ^= 1
        } else if (mode === 'swapped halves' && to !== 'procA') {
          contributions = outputs.map((payload) => contribution(to === 'procB' ? 'procC' : 'procB', payload))
        } else if (mode === 'output order' && to === 'procC') {
          [contributions[2], contributions[3]] = [contributions[3], contributions[2]]
        } else if (mode === `${to} count`) {
          contributions.pop()
        }
        reply(to, { type: 'ack', cid: message.cid, tickCount: message.tickCount, outputs: contributions })
        return true
      },
    })
    let changed = false
    h.gate.on('change', () => { changed = true })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code: Err.LOCAL_DISAGREE })
      t.equal(h.errors[0].code, Err.LOCAL_DISAGREE, `${mode}: disagreement is terminal`)
      t.equal(h.sent.length, 0, 'matching earlier remote output is not released')
      t.notOk(h.requests.some(({ message }) => message.type === 'execute'), 'earlier Apply request is withheld')
      t.notOk(changed, 'earlier event is withheld')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate correlates Proc completion ticks before releasing outputs', async (t) => {
  for (const [tickCount, code] of [
    [undefined, Err.RPC_ILLEGAL], [-1n, Err.RPC_ILLEGAL], [2, Err.RPC_ILLEGAL],
    [1n, Err.MONSTER_ILLEGAL], [3n, Err.MONSTER_ILLEGAL],
  ]) {
    const h = harness({
      local({ to, message, reply }) {
        if (message.type !== 'append') { return false }
        const completion = { type: 'ack', cid: message.cid,
          outputs: to === 'procA' ? [client(message)] : [contribution(to, client(message))] }
        if (tickCount !== undefined) { completion.tickCount = tickCount }
        reply(to, completion)
        return true
      },
    })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code })
      t.equal(h.errors.length, 1, `${String(tickCount)}: invalid completion stops Gate`)
      t.equal(h.errors[0].code, code)
      t.notOk(h.gate.isOpen)
      t.equal(h.sent.length, 0, 'invalid completion cannot release protocol outputs')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate correlates Apply replies with the execution tick', async (t) => {
  for (const [tickCount, code] of [
    [undefined, Err.RPC_ILLEGAL], [-1n, Err.RPC_ILLEGAL], [2, Err.RPC_ILLEGAL],
    [1n, Err.MONSTER_ILLEGAL], [3n, Err.MONSTER_ILLEGAL],
  ]) {
    const h = harness({
      outputs: (input) => input.type === 'append'
        ? [wire.encodePayload({ to: 'apply', message: execution(rpcId('apply-tick'), input.tickCount) })] : [],
      local({ to, message, reply }) {
        if (message.type !== 'execute') { return false }
        const completion = executionReply(message)
        if (tickCount === undefined) { delete completion.tickCount }
        else { completion.tickCount = tickCount }
        reply(to, completion)
        return true
      },
    })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code })
      t.equal(h.errors.length, 1)
      t.equal(h.errors[0].code, code)
      t.notOk(h.requests.some(({ message }) => message.type === 'apply_result'),
        'bad execution completion is not delivered to Procs')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate validates startup capture hash lengths before adoption', async (t) => {
  for (const field of ['state', 'receipt']) {
    for (const length of [0, 15, 17]) {
      const h = harness({
        local({ to, message, reply }) {
          if (message.type !== 'capture') { return false }
          reply(to, { type: 'ack', cid: message.cid, selection: {
            state: Buffer.alloc(16), receipt: Buffer.alloc(16), donor: 'procA',
            [field]: Buffer.alloc(length),
          } })
          return true
        },
      })
      try {
        await assert.rejects(h.gate.open(), { code: Err.RPC_ILLEGAL })
        t.notOk(h.requests.some(({ message }) => message.type === 'adopt'),
          `${field} length ${length}: invalid hashes cannot select durable state`)
        t.equal(h.errors.length, 1)
      } finally { await h.gate.close() }
    }
  }
  t.end()
})

test('Gate validates complete event status before changing public properties', async (t) => {
  const malformed = Object.keys(status()).map((field) => {
    const value = status()
    delete value[field]
    return value
  })
  malformed.push(status({ state: 'unknown' }), status({ term: 1 }),
    status({ followers: [3] }), status({ seq: -2n }), status({ leader: 3 }))
  for (const value of malformed) {
    const h = harness({ outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { type: 'change', status: value },
    }), client(input)] : [] })
    let changes = 0
    h.gate.on('change', () => { changes++ })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code: Err.RPC_ILLEGAL })
      t.equal(changes, 0, 'invalid status is not emitted')
      t.equal(h.gate.state, 'follower', 'invalid status cannot partially update public state')
      t.equal(h.gate.term, 0n)
      t.equal(h.gate.seq, -1n)
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate validates event-specific fields before delivery', async (t) => {
  const messages = [
    { type: 'commit' }, { type: 'commit', seq: -1n },
    { type: 'cmd', cmdSeq: 1n }, { type: 'cmd', cmdSeq: 1n, cmdCount: -1 },
    { type: 'sync', cmdSeq: 1n, syncSeq: 2n, quorum: 'yes', agree: ['a', 'b'], disagree: [], outcomes: null },
    { type: 'sync', cmdSeq: 1n, syncSeq: 2n, quorum: true, agree: [4], disagree: [], outcomes: null },
    { type: 'sync', cmdSeq: 1n, syncSeq: 2n, quorum: false, agree: [], disagree: ['a', 'b'], outcomes: [[0, 'work']] },
  ]
  for (const message of messages) {
    const h = harness({ outputs: (input) => input.type === 'append' ? [wire.encodePayload({
      to: 'gate', message: { ...message, status: status() },
    }), client(input)] : [] })
    let emitted = 0
    h.gate.on(message.type, () => { emitted++ })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(Buffer.from('work')), { code: Err.RPC_ILLEGAL })
      t.equal(emitted, 0, `${message.type}: invalid event is not published`)
      t.equal(h.gate.term, 0n, 'status is not updated before the whole event validates')
    } finally { await h.gate.close() }
  }
  t.end()
})

test('Gate invalid command results stop before releasing further outputs', async (t) => {
  const invalid = [
    { clientId: undefined, cid: rpcId('not-a-client-result') }, { clientId: '' },
    { clientId: null }, { clientId: 1 },
    { cmdSeq: undefined }, { cmdSeq: -1n }, { cmdSeq: 3 },
    { results: undefined }, { results: [[0]] },
    { results: [[0, 'ok', 'extra']] }, { results: [[1, 'failed', null, null, 3]] },
    { results: [[1, 'failed', 'code', null]] }, { results: [[2, 'unknown']] },
  ]
  for (const batch of [false, true]) {
    const mismatched = [
      { results: [] }, { results: [[0, 'one'], [0, 'two'], [0, 'three']] },
      ...(batch ? [{ results: [[0, 'missing second result']] }] : []),
    ]
    const cases = [
      ...invalid.map((fields) => [fields, Err.RPC_ILLEGAL]),
      ...mismatched.map((fields) => [fields, Err.MONSTER_ILLEGAL]),
    ]
    for (const [fields, code] of cases) {
      const h = harness({ outputs(input) {
        if (input.type !== 'append') { return [] }
        return [wire.encodePayload({ to: 'gate', message: {
          type: 'ack', clientId: input.clientId, cmdSeq: 3n,
          results: input.items.map(() => [0, 'ok']), ...fields,
        } }), wire.encodePayload({ to: 'b', message: { type: 'append' } }), client(input)]
      } })
      let closed = false
      h.gate.on('close', () => { closed = true })
      h.gate.on('error', () => t.notOk(h.gate.isOpen, 'Gate stops before reporting the error'))
      try {
        await h.gate.open()
        const items = [Buffer.from('one'), Buffer.from('two')]
        const work = (batch ? h.gate.appendBatch(items) : h.gate.append(items[0])).catch((err) => err)
        const queued = h.gate.append(Buffer.from('queued')).catch((err) => err)
        const failure = await work
        t.equal(failure.code, code, `${batch ? 'batch' : 'single'}: invalid result rejects`)
        t.equal(await queued, failure, 'other pending callers receive the terminal error')
        t.deepEqual(h.errors, [failure], 'invalid local result is reported once')
        t.equal(h.sent.length, 0, 'outputs following the invalid result are not released')
        t.equal(h.requests.filter(({ to, message }) => to === 'procA' && message.type === 'append').length, 1,
          'queued command never reaches Procs')
        t.notOk(closed, 'fatal stop does not emit close')
        t.notOk(h.requests.some(({ message }) => message.type === 'close'), 'fatal stop sends no close requests')
        await h.gate.close()
        t.ok(closed, 'explicit cleanup still emits close')
      } finally { await h.gate.close() }
    }
  }
  t.end()
})

test('Gate valid command errors and rejected outcomes remain nonfatal', async (t) => {
  const reason = new Err.ErrorWithCode('command failed', Err.APPLY_ERROR)
  let mode = 'err'
  const h = harness({ outputs(input) {
    if (input.type !== 'append') { return [] }
    if (mode === 'err') {
      return [wire.encodePayload({ to: 'gate', message: {
        type: 'err', clientId: input.clientId, error: wire.errorToWire(reason),
      } })]
    }
    return [client(input, input.items.map((item) => item.toString() === 'reject'
      ? [1, reason.message, reason.code, null, reason.stack] : [0, item.toString()]))]
  } })
  try {
    await h.gate.open()
    for (const batch of [false, true]) {
      const work = batch ? h.gate.appendBatch([Buffer.from('reject')]) : h.gate.append(Buffer.from('reject'))
      await assert.rejects(work, { message: reason.message, code: reason.code, stack: reason.stack })
      t.ok(h.gate.isOpen, 'protocol ERR leaves Gate running')
      t.equal(h.gate._clients.size, 0, 'protocol ERR removes its pending client')
    }
    mode = 'outcomes'
    await assert.rejects(h.gate.append(Buffer.from('reject')), {
      message: reason.message, code: reason.code, stack: reason.stack,
    })
    const [seq, outcomes] = await h.gate.appendBatch([Buffer.from('reject'), Buffer.from('keep')])
    t.equal(seq, 3n)
    t.deepEqual(outcomes.map((outcome) => outcome.status), ['rejected', 'fulfilled'])
    t.equal(outcomes[0].reason.stack, reason.stack)
    t.equal(outcomes[1].value, 'keep')
    t.ok(h.gate.isOpen, 'valid rejected outcomes leave Gate running')
    t.deepEqual(h.errors, [], 'command failures do not emit Gate errors')
    t.deepEqual(await h.gate.append(Buffer.from('next')), [3n, 'next'])
  } finally { await h.gate.close() }
  t.end()
})

test('Gate rejects repair_db1_prepare_result whose session disagrees with the requested session', async (t) => {
  const cid = '1'.repeat(32)
  const session = {
    target: 'c', attempt: '2'.repeat(32), leader: 'a', term: 1n, seq: 1n, hash: Buffer.alloc(16, 3),
  }
  const wrongSession = { ...session, term: 2n }
  let dispatched = false
  const h = harness({
    outputs(input) {
      if (input.type === 'append' && !dispatched) {
        dispatched = true
        return [wire.encodePayload({ to: 'gate', message: { type: 'repair_db1_prepare', cid, session } })]
      }
      return []
    },
  })
  try {
    await h.gate.open()
    const pending = h.gate.append(Buffer.from('trigger')).catch((err) => err)
    await new Promise((resolve) => setTimeout(resolve, 20))
    h.gate.onReceive(wire.encodeFrame({
      type: 'repair_db1_prepare_result', cid, session: wrongSession,
    }), 'procA')
    const failure = await pending
    t.equal(failure.code, Err.LOCAL_DISAGREE, 'session mismatch on repair_db1_prepare_result fatals with LOCAL_DISAGREE')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate enforces FT_MAX_INBOX and FT_MAX_WAITERS overrides', async (t) => {
  const prevInbox = process.env.FT_MAX_INBOX
  const prevWait = process.env.FT_MAX_WAITERS
  process.env.FT_MAX_INBOX = '2'
  process.env.FT_MAX_WAITERS = '2'
  const held = []
  let h
  try {
    h = harness({
      local({ to, message, complete }) {
        if (message.type !== 'append') { return false }
        held.push(() => complete(to, message, [client(message)]))
        return true
      },
    })
    t.equal(h.gate.maxInbox, 2, 'FT_MAX_INBOX overrides default')
    t.equal(h.gate.maxWaiters, 2, 'FT_MAX_WAITERS overrides default')
    await h.gate.open()
    const first = h.gate.append(Buffer.from('a'))
    first.catch(() => {})
    await immediate()
    const second = h.gate.append(Buffer.from('b'))
    second.catch(() => {})
    await assert.rejects(h.gate.append(Buffer.from('c')), { code: Err.SEND_ERROR })
    await assert.rejects(h.gate.drainCmd(), { code: Err.SEND_ERROR })
    t.equal(h.gate._drainWork, null, 'capacity-rejected drainCmd is not cached')
    t.ok(h.gate.isOpen, 'command capacity rejection does not stop Gate')
    const w1 = h.gate.awaitEvent('change', () => false)
    const w2 = h.gate.awaitEvent('change', () => false)
    w1.catch(() => {}); w2.catch(() => {})
    await assert.rejects(h.gate.awaitEvent('change', () => false), { code: Err.SEND_ERROR })
    t.ok(h.gate.isOpen, 'waiter capacity rejection does not stop Gate')
  } finally {
    if (prevInbox === undefined) { delete process.env.FT_MAX_INBOX } else { process.env.FT_MAX_INBOX = prevInbox }
    if (prevWait === undefined) { delete process.env.FT_MAX_WAITERS } else { process.env.FT_MAX_WAITERS = prevWait }
    if (h) { await h.gate.close() }
  }
  t.end()
})

test('Gate appendBatch rejects sparse arrays', async (t) => {
  const h = harness()
  try {
    await h.gate.open()
    const sparse1 = new Array(2)
    sparse1[1] = Buffer.from('x')
    const sparse2 = [Buffer.from('a'), , Buffer.from('b')] // eslint-disable-line no-sparse-arrays
    await assert.rejects(h.gate.appendBatch(sparse1), { code: Err.ARGUMENT_ILLEGAL })
    await assert.rejects(h.gate.appendBatch(sparse2), { code: Err.ARGUMENT_ILLEGAL })
    await assert.rejects(h.gate.appendBatch(new Array(1)), { code: Err.ARGUMENT_ILLEGAL })
  } finally {
    await h.gate.close()
  }
  t.end()
})

test('Gate handles runtime REPAIR_CORRUPT from Proc and Apply and stops immediately on fatal Apply ERR', async (t) => {
  // 1. Runtime REPAIR_CORRUPT from Proc sets repairNeeded and reports REPAIR_CORRUPT.
  const h1 = harness({
    local({ to, message, reply }) {
      if (message.type !== 'append' || to !== 'procB') { return false }
      reply(to, { type: 'err', cid: message.cid, code: Err.REPAIR_CORRUPT, message: 'log corrupt', sqlCode: 11 })
      return true
    },
  })
  try {
    await h1.gate.open()
    await assert.rejects(h1.gate.append(Buffer.from('x')), { code: Err.REPAIR_CORRUPT })
    t.ok(h1.gate.repairNeeded, 'Proc runtime REPAIR_CORRUPT marks Gate for online repair')
    t.equal(h1.errors[0]?.code, Err.REPAIR_CORRUPT)
  } finally { await h1.gate.close() }

  // 2. Runtime REPAIR_CORRUPT from Apply execute stops Gate immediately and sets repairNeeded.
  const h2 = harness({
    local({ to, message, complete, reply }) {
      if (message.type === 'execute') {
        reply(to, { type: 'err', cid: message.cid, tickCount: message.tickCount,
          code: Err.REPAIR_CORRUPT, message: 'db2 corrupt', sqlCode: 11 })
        return true
      }
      if (message.type !== 'append') { return false }
      complete(to, message, [
        wire.encodePayload({ to: 'apply', message: execution(rpcId('exec-corrupt'), message.tickCount) }),
      ])
      return true
    },
  })
  try {
    await h2.gate.open()
    await assert.rejects(h2.gate.append(Buffer.from('y')), { code: Err.REPAIR_CORRUPT })
    t.ok(h2.gate.repairNeeded, 'Apply runtime REPAIR_CORRUPT marks Gate for online repair')
    t.equal(h2.errors[0]?.code, Err.REPAIR_CORRUPT)
  } finally { await h2.gate.close() }

  // 3. Non-corruption runtime APPLY_ERROR from Apply execute fails Gate immediately without repairNeeded.
  const h3 = harness({
    local({ to, message, complete, reply }) {
      if (message.type === 'execute') {
        reply(to, { type: 'err', cid: message.cid, tickCount: message.tickCount,
          code: Err.APPLY_ERROR, message: 'rollback failed' })
        return true
      }
      if (message.type !== 'append') { return false }
      complete(to, message, [
        wire.encodePayload({ to: 'apply', message: execution(rpcId('exec-err'), message.tickCount) }),
      ])
      return true
    },
  })
  try {
    await h3.gate.open()
    await assert.rejects(h3.gate.append(Buffer.from('z')), { code: Err.APPLY_ERROR })
    t.notOk(h3.gate.repairNeeded, 'ordinary APPLY_ERROR does not trigger online repair')
    t.equal(h3.errors[0]?.code, Err.APPLY_ERROR)
  } finally { await h3.gate.close() }
  t.end()
})

test('Gate rejects oversized commands with ARGUMENT_ILLEGAL before local IPC', async (t) => {
  let sent = 0
  const h = harness({
    local({ message }) {
      if (message.type === 'append') { sent++ }
      return false
    },
  })
  try {
    await h.gate.open()
    const large = Buffer.alloc(1)
    Object.defineProperty(large, 'byteLength', { value: 999_999_000 })
    await assert.rejects(h.gate.append(large), { code: Err.ARGUMENT_ILLEGAL })
    await assert.rejects(h.gate.appendBatch([large]), { code: Err.ARGUMENT_ILLEGAL })
    t.equal(sent, 0, 'oversized command is rejected at Gate without sending IPC')
    t.ok(h.gate.isOpen, 'rejected oversized command leaves Gate open')
  } finally { await h.gate.close() }
  t.end()
})

test('Gate captures late REPAIR_CORRUPT replies arriving after stop()', async (t) => {
  // 1. Late startup REPAIR_CORRUPT from a Proc after Gate.stop() (simulating SIGCHLD beating IPC).
  let openCid = null
  const h1 = harness({
    local({ to, message }) {
      if (to === 'procB' && message.type === 'open') {
        openCid = message.cid
        return true
      }
      return false
    },
  })
  try {
    const opening = h1.gate.open().catch((err) => err)
    await immediate()
    await delay(10)
    t.ok(openCid !== null, 'procB open request is in flight')
    h1.gate.stop()
    await opening
    t.notOk(h1.gate.repairNeeded, 'stop() alone has no repair reason yet')
    h1.gate.onReceive(wire.encodeFrame({
      type: 'err', cid: openCid, code: Err.REPAIR_CORRUPT, message: 'startup db corrupt', sqlCode: 11,
    }), 'procB')
    t.ok(h1.gate.repairNeeded, 'late startup REPAIR_CORRUPT marks Gate for repair')
    t.equal(h1.gate._repairReason.code, Err.REPAIR_CORRUPT)
    t.notOk(h1.gate._localRepairCandidate, 'startup REPAIR_CORRUPT does not use local retry')
  } finally { await h1.gate.close() }

  // 2. Late runtime REPAIR_CORRUPT from a Proc after Gate.stop() preserves _localRepairCandidate.
  let appendCid = null
  const h2 = harness({
    local({ to, message }) {
      if (to === 'procB' && message.type === 'append') {
        appendCid = message.cid
        return true
      }
      return false
    },
  })
  try {
    await h2.gate.open()
    const pending = h2.gate.append(Buffer.from('x')).catch((err) => err)
    await immediate()
    t.ok(appendCid !== null, 'procB append request is in flight')
    h2.gate.stop()
    await pending
    h2.gate.onReceive(wire.encodeFrame({
      type: 'err', cid: appendCid, code: Err.REPAIR_CORRUPT, message: 'runtime db1 corrupt', sqlCode: 11,
    }), 'procB')
    t.ok(h2.gate.repairNeeded, 'late runtime Proc REPAIR_CORRUPT marks Gate for repair')
    t.ok(h2.gate._localRepairCandidate, 'runtime Proc REPAIR_CORRUPT remains eligible for local retry')
  } finally { await h2.gate.close() }

  // 3. Late runtime REPAIR_CORRUPT from Apply execute after Gate.stop() does not set _localRepairCandidate.
  let execMsg = null
  const h3 = harness({
    local({ to, message, complete }) {
      if (to === 'apply' && message.type === 'execute') {
        execMsg = message
        return true
      }
      if (message.type !== 'append') { return false }
      complete(to, message, [
        wire.encodePayload({ to: 'apply', message: execution(rpcId('late-exec'), message.tickCount) }),
      ])
      return true
    },
  })
  try {
    await h3.gate.open()
    const pending = h3.gate.append(Buffer.from('y')).catch((err) => err)
    await immediate()
    await immediate()
    t.ok(execMsg !== null, 'Apply execute request is in flight')
    h3.gate.stop()
    await pending
    h3.gate.onReceive(wire.encodeFrame({
      type: 'err', cid: execMsg.cid, tickCount: execMsg.tickCount,
      code: Err.REPAIR_CORRUPT, message: 'runtime db2 corrupt', sqlCode: 11,
    }), 'apply')
    t.ok(h3.gate.repairNeeded, 'late Apply REPAIR_CORRUPT marks Gate for repair')
    t.notOk(h3.gate._localRepairCandidate, 'Apply REPAIR_CORRUPT escalates directly to online repair')
  } finally { await h3.gate.close() }
  t.end()
})

test('Gate evicts oldest droppable cluster_message for startup start and runtime apply_result', async (t) => {
  const prevInbox = process.env.FT_MAX_INBOX
  process.env.FT_MAX_INBOX = '3'
  try {
    // 1. Saturated pre-open queue evicts oldest cluster_message so start succeeds.
    const delivered = []
    let releaseReady = null
    const h1 = harness({
      local({ to, message, reply, complete }) {
        if (to === 'apply' && message.type === 'ready') {
          releaseReady = () => reply(to, { type: 'ack', cid: message.cid, pageCount: 2 })
          return true
        }
        if (to === 'procA' && message.type === 'cluster_message') {
          delivered.push(wire.decodeFrame(message.frame).seq)
        }
        if (message.type === 'cluster_message') {
          complete(to, message, [])
          return true
        }
        return false
      },
    })
    try {
      const opening = h1.gate.open()
      while (releaseReady === null) { await immediate() }
      for (const seq of [1, 2, 3, 4]) {
        h1.gate.onReceive(wire.encodeFrame({ type: 'ping', seq }))
      }
      t.equal(h1.gate._queue.length, 3, 'pre-open queue stays bounded by FT_MAX_INBOX')
      releaseReady()
      await opening
      for (let i = 0; i < 6; i++) { await immediate() }
      t.ok(h1.gate.isOpen, 'startup succeeds under saturated pre-open cluster traffic')
      t.deepEqual(delivered, [2, 3], 'oldest pre-open cluster_message was evicted to make room for start')
    } finally { await h1.gate.close() }

    // 2. Runtime apply_result evicts oldest queued cluster_message instead of crashing Gate.
    let finishExecute = null
    let sawApplyResult = false
    const h2 = harness({
      local({ to, message, reply, complete }) {
        if (to === 'apply' && message.type === 'execute') {
          finishExecute = () => reply(to, {
            type: 'ack', cid: message.cid, tickCount: message.tickCount,
            receipt: { seq: 1n, entry_hash: Buffer.alloc(16, 1), local_digest: Buffer.alloc(16, 2) },
            patchsetHash: Buffer.alloc(16, 3),
            outcomes: [[0, 'ok']],
          })
          return true
        }
        if (message.type === 'append') {
          complete(to, message, [
            wire.encodePayload({ to: 'apply', message: execution(rpcId('evict-exec'), message.tickCount) }),
          ])
          return true
        }
        if (message.type === 'apply_result') {
          if (to === 'procA') { sawApplyResult = true }
          complete(to, message, [])
          return true
        }
        if (message.type === 'cluster_message') {
          complete(to, message, [])
          return true
        }
        return false
      },
    })
    try {
      await h2.gate.open()
      const pending = h2.gate.append(Buffer.from('cmd')).catch(() => {})
      while (finishExecute === null) { await immediate() }
      for (const seq of [10, 11, 12]) {
        h2.gate.onReceive(wire.encodeFrame({ type: 'ping', seq }))
      }
      t.equal(h2.gate._queue.length, 3, 'runtime queue saturated with cluster messages')
      finishExecute()
      for (let i = 0; i < 8; i++) { await immediate() }
      t.ok(h2.gate.isOpen, 'runtime apply_result evicts droppable cluster_message without fataling Gate')
      t.ok(sawApplyResult, 'evicted slot delivered apply_result to Procs')
      await h2.gate.close()
      await pending
    } finally { await h2.gate.close() }
  } finally {
    if (prevInbox === undefined) { delete process.env.FT_MAX_INBOX } else { process.env.FT_MAX_INBOX = prevInbox }
  }
  t.end()
})

test('commandBytes accounts for max node ID length and worst-case append/fwd_cmd/execute wire frames', async (t) => {
  const prevMax = process.env.FT_MAX_FRAME_BYTES
  process.env.FT_MAX_FRAME_BYTES = '4096'
  try {
    const longId = 'node-' + 'x'.repeat(80)
    const nodes = ['a', 'b', longId]
    const limit = wire.maxFrameBytes()
    const emptyOverhead = utilm.commandBytes([Buffer.alloc(0)], nodes)
    const maxItemLen = limit - emptyOverhead
    t.ok(maxItemLen > 0, 'boundary payload length is positive')
    const atLimit = Buffer.alloc(maxItemLen, 7)
    const overLimit = Buffer.alloc(maxItemLen + 1, 7)
    t.equal(utilm.commandBytes([atLimit], nodes), limit, 'atLimit hits maxFrameBytes exactly')
    t.equal(utilm.commandBytes([overLimit], nodes), limit + 1, 'overLimit exceeds maxFrameBytes by 1')

    // Verify every wire frame carrying atLimit encodes within FT_MAX_FRAME_BYTES.
    const packedCmd = wire.encodePayload({
      type: 'cmd',
      items: [atLimit],
      matchIndex: [1n << 60n, 1n << 60n, 1n << 60n],
    })
    const appendRpc = wire.encodePayload({
      to: longId,
      message: {
        from: longId, type: 'append', cid: (1n << 63n) - 1n,
        term: (1n << 62n) - 1n, seqP: (1n << 62n) - 1n, termP: (1n << 62n) - 1n,
        commitSeq: (1n << 62n) - 1n,
        data: [{ term: (1n << 62n) - 1n, entry: packedCmd }],
      },
    })
    t.ok(appendRpc.length + 16 <= limit, 'worst-case append RPC frame fits within maxFrameBytes')
    const fwdRpc = wire.encodePayload({
      to: longId,
      message: {
        from: longId, type: 'fwd_cmd', cid: (1n << 63n) - 1n, term: (1n << 62n) - 1n, items: [atLimit],
      },
    })
    t.ok(fwdRpc.length + 16 <= limit, 'worst-case fwd_cmd RPC frame fits within maxFrameBytes')
    const execFrame = wire.encodePayload({
      to: 'apply',
      message: {
        type: 'execute', cid: (1n << 63n) - 1n, tickCount: (1n << 62n) - 1n,
        term: (1n << 62n) - 1n, seq: (1n << 62n) - 1n, entryHash: Buffer.alloc(16, 1),
        items: [atLimit], matchIndex: [1n << 60n, 1n << 60n, 1n << 60n],
      },
    })
    t.ok(execFrame.length + 16 <= limit, 'worst-case execute frame fits within maxFrameBytes')

    const h = harness({
      id: 'a',
      nodes,
      outputs: (msg) => msg.type === 'append' ? [client(msg, [[0, 'ok']])] : [],
    })
    try {
      await h.gate.open()
      await assert.rejects(h.gate.append(overLimit), { code: Err.ARGUMENT_ILLEGAL },
        'Gate rejects 1-byte-over boundary payload')
      const [seq, result] = await h.gate.append(atLimit)
      t.equal(seq, 3n, 'Gate accepts exact-boundary payload')
      t.equal(result, 'ok')
    } finally { await h.gate.close() }
  } finally {
    if (prevMax === undefined) { delete process.env.FT_MAX_FRAME_BYTES } else { process.env.FT_MAX_FRAME_BYTES = prevMax }
  }
  t.end()
})

test('Gate startupTimeout defaults to 10x applyTimeout, validates overrides, and applies only to DB lifecycle stages', async (t) => {
  for (const bad of [0, -1, 1.5, NaN, '100']) {
    t.throws(() => new Gate('a', ['a', 'b', 'c'], () => {}, () => {}, { startupTimeout: bad }),
      { code: Err.ARGUMENT_ILLEGAL }, `rejects startupTimeout=${String(bad)}`)
  }

  // Default inheritance: appendTimeout=1500 -> applyTimeout=3000 -> startupTimeout=30000
  const hDefault = harness({ appendTimeout: 1_500, opts: { applyTimeout: undefined } })
  try {
    t.equal(hDefault.gate.startupTimeout, null, 'startupTimeout starts null until hello resolves')
    await hDefault.gate.open()
    t.equal(hDefault.gate.applyTimeout, 3_000)
    t.equal(hDefault.gate.startupTimeout, 30_000, 'startupTimeout defaults to 10x applyTimeout')
  } finally { await hDefault.gate.close() }

  // Explicit applyTimeout still derives startupTimeout = 10x applyTimeout unless overridden
  const hExplicitApply = harness({ opts: { applyTimeout: 400 } })
  try {
    await hExplicitApply.gate.open()
    t.equal(hExplicitApply.gate.startupTimeout, 4_000)
  } finally { await hExplicitApply.gate.close() }

  // Explicit startupTimeout override is preserved
  const hOverride = harness({ opts: { applyTimeout: 400, startupTimeout: 123 } })
  try {
    t.equal(hOverride.gate.startupTimeout, 123)
    await hOverride.gate.open()
    t.equal(hOverride.gate.startupTimeout, 123)
  } finally { await hOverride.gate.close() }

  // Delayed open/capture/adopt/reconcile/close (> localTimeout, < startupTimeout) succeed
  const delayed = ['open', 'capture', 'adopt', 'reconcile', 'close']
  const hSlowLifecycle = harness({
    opts: { localTimeout: 40, applyTimeout: 100, startupTimeout: 300 },
    local({ to, message, reply }) {
      if (!delayed.includes(message.type)) { return false }
      setTimeout(() => {
        if (message.type === 'capture') {
          reply(to, {
            type: 'ack', cid: message.cid,
            selection: { state: Buffer.alloc(16), receipt: Buffer.alloc(16), donor: 'procA' },
          })
        } else if (message.type === 'reconcile') {
          reply(to, { type: 'ack', cid: message.cid, state: Buffer.alloc(16) })
        } else {
          reply(to, { type: 'ack', cid: message.cid })
        }
      }, 75)
      return true
    },
  })
  await hSlowLifecycle.gate.open()
  await hSlowLifecycle.gate.close()
  t.pass('open, capture, adopt, reconcile, and close honor startupTimeout above localTimeout')

  // Ready remains on localTimeout (fails when delayed > localTimeout even with large startupTimeout)
  const hSlowReady = harness({
    opts: { localTimeout: 40, applyTimeout: 100, startupTimeout: 500 },
    local({ to, message, reply }) {
      if (message.type !== 'ready') { return false }
      setTimeout(() => reply(to, { type: 'ack', cid: message.cid, pageCount: 4 }), 120)
      return true
    },
  })
  await assert.rejects(hSlowReady.gate.open(), { code: Err.LOCAL_TIMEOUT },
    'ready stays on localTimeout rather than startupTimeout')
  await hSlowReady.gate.close().catch(() => {})
  t.end()
})
