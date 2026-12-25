import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import { pack, unpack } from 'msgpackr'
import { MonsterEngine } from '../src/monster.js'
import { Executor } from '../src/executor.js'
import { Random } from '../src/random.js'
import { protocol, append, record, cmd, messages, outputs } from './fixtures/protocol.js'
import { readDatabase, readState } from '../src/storage.js'
import { EMPTY_PATCHSET_HASH, digestWireCmd, isFwdCmdAck } from '../src/utilm.js'
import { encodeFrame } from '../src/wire.js'
import * as Err from '../src/error.js'

const digest = digestWireCmd(1n, 1n, EMPTY_PATCHSET_HASH, [[0, 'ok']])
const sync = (fields={}) => ({
  type: 'sync', cmdSeq: 1n, quorum: true, digest, agree: ['a', 'b'], disagree: [], ...fields,
})
function pending(f) {
  const r = f.rpc(append({ seqP: 0n, termP: 1n, data: [record(1n, cmd())], commitSeq: 1n }))
  f.complete(messages(r, 'execute', 'apply')[0], [[0, 'ok']])
}
const page = (r) => messages(r, 'append', 'b').find((msg) => msg.data)
const ack = (f, msg, from='b') => f.rpc({ type: 'ack', cid: msg.cid, term: msg.term, seq: msg.seqP + 1n }, from)
function active(f) {
  const request = f.input('append', { clientId: rpcId('user'), items: [Buffer.from('item')] })
  const r = ack(f, page(request))
  f.complete(messages(r, 'execute', 'apply')[0], [[0, 'ok']])
}

test('queued commands resume after first setup and later election no-ops', (t) => {
  for (const initialized of [false, true]) {
    const f = protocol()
    try {
      if (initialized) f.setup()
      const election = f.elect()
      const noopSeq = f.proc.log.seq
      const queued = f.input('append', { clientId: rpcId('queued'), items: [Buffer.from('item')] })
      t.equal(f.proc.log.seq, noopSeq, 'command waits for the election no-op to commit')
      t.equal(messages(queued, 'execute', 'apply').length, 0)
      let released = ack(f, page(election))
      if (!initialized) {
        t.equal(f.proc.log.seq, noopSeq, 'committed first no-op still waits for setup')
        released = f.complete(messages(released, 'execute', 'apply')[0])
      } else {
        t.equal(messages(released, 'execute', 'apply').length, 0, 'later no-op does not rerun setup')
      }
      t.equal(f.proc.log.seq, noopSeq + 1n, 'queued CMD starts as soon as the no-op is applied')
      const committed = ack(f, page(released))
      const execute = messages(committed, 'execute', 'apply')[0]
      t.deepEqual(execute.items, [Buffer.from('item')])
      f.complete(execute, [[0, 'ok']])
      const cmdDigest = Buffer.from(f.state().meta.pending_local_digest)
      const decision = f.rpc({ type: 'monster_outcome', cmdSeq: execute.seq, digest: cmdDigest })
      const committed1 = f.completeCommit(messages(decision, 'commit', 'apply')[0])
      t.deepEqual(messages(committed1, 'ack', 'gate').map(({ clientId, results }) => [clientId, results]),
        [[rpcId('queued'), [[0, 'ok']]]], 'queued caller receives its command result')
      ack(f, page(decision))
      t.equal(f.state().meta.pending_cmd_seq, null, 'SYNC completes the queued command')
    } finally { f.close() }
  }
  t.end()
})

test('Apply completions distinguish malformed ticks from pending execution mismatches', (t) => {
  for (const [name, fields, code] of [
    ['no pending execution', null, Err.MONSTER_ILLEGAL],
    ['different execution CID', { cid: rpcId('different') }, Err.MONSTER_ILLEGAL],
    ['different execution tick', { tickCount: 0n }, Err.MONSTER_ILLEGAL],
    ['malformed execution tick', { tickCount: -1n }, Err.RPC_ILLEGAL],
  ]) {
    const f = protocol()
    try {
      const execute = fields === null
        ? { cid: rpcId('completed'), tickCount: 0n, seq: 0n, entryHash: Buffer.alloc(16) }
        : messages(f.rpc(append({ data: [record()], commitSeq: 0n })), 'execute', 'apply')[0]
      const before = f.state().meta
      const reply = {
        type: 'ack', cid: execute.cid, tickCount: execute.tickCount,
        receipt: { seq: execute.seq, entry_hash: execute.entryHash, local_digest: Buffer.alloc(16) },
        outcomes: [], patchsetHash: Buffer.alloc(16), ...fields,
      }
      t.equal(f.input('apply_result', { frame: encodeFrame(reply) }), undefined, `${name}: input has no successful completion`)
      for (const proc of f.procs) {
        t.equal(proc._fatalError?.code, code, `${name}: ${proc.role} preserves fatal handling`)
      }
      t.deepEqual(f.state().meta, before, `${name}: protocol receipt remains unchanged`)
    } finally { f.close() }
  }
  t.end()
})

test('Apply completion errors distinguish corrupt receipts, malformed outcomes and execution mismatches', (t) => {
  for (const {
    name, setup = false, receipt: fields = {}, outcomes = [[0, 'ok']], patchsetHash, code, message,
  } of [
    { name: 'malformed receipt hash', receipt: { entry_hash: Buffer.alloc(15) },
      code: Err.REPAIR_CORRUPT },
    { name: 'missing patchsetHash', patchsetHash: null, code: Err.RPC_ILLEGAL },
    { name: 'wrong-size patchsetHash', patchsetHash: Buffer.alloc(15), code: Err.RPC_ILLEGAL },
    { name: 'nonzero setup digest', setup: true, receipt: { local_digest: digest }, outcomes: [],
      code: Err.REPAIR_CORRUPT, message: 'Apply setup receipt digest is not zero' },
    { name: 'nonzero setup patchsetHash', setup: true, patchsetHash: Buffer.alloc(16, 1), outcomes: [],
      code: Err.REPAIR_CORRUPT, message: 'Apply setup patchset hash is not zero' },
    { name: 'corrupt setup digest before sequence mismatch', receipt: { seq: 0n },
      code: Err.REPAIR_CORRUPT, message: 'Apply setup receipt digest is not zero' },
    { name: 'different receipt sequence', receipt: { seq: 2n },
      code: Err.MONSTER_ILLEGAL, message: 'Apply receipt sequence does not match execution' },
    { name: 'different receipt entry hash', receipt: { entry_hash: Buffer.alloc(16, 8) },
      code: Err.MONSTER_ILLEGAL, message: 'Apply receipt entry hash does not match execution' },
    { name: 'missing outcomes', outcomes: null, code: Err.RPC_ILLEGAL },
    { name: 'non-array outcomes', outcomes: {}, code: Err.RPC_ILLEGAL },
    { name: 'malformed fulfilled outcome', outcomes: [[0]], code: Err.RPC_ILLEGAL },
    { name: 'malformed rejected outcome', outcomes: [[1, 'failed']], code: Err.RPC_ILLEGAL },
    { name: 'too few outcomes', outcomes: [], code: Err.MONSTER_ILLEGAL,
      message: 'Apply outcome count does not match execution' },
    { name: 'too many outcomes', outcomes: [[0, 'ok'], [0, 'extra']], code: Err.MONSTER_ILLEGAL,
      message: 'Apply outcome count does not match execution' },
    { name: 'tampered fulfilled outcome', outcomes: [[0, 'tampered']], code: Err.MONSTER_ILLEGAL,
      message: 'Apply receipt digest does not match execution outcomes' },
    { name: 'tampered rejected outcome', outcomes: [[1, 'tampered', Err.APPLY_ERROR, null]],
      code: Err.MONSTER_ILLEGAL, message: 'Apply receipt digest does not match execution outcomes' },
    { name: 'mismatched patchsetHash', patchsetHash: Buffer.alloc(16, 9), code: Err.MONSTER_ILLEGAL,
      message: 'Apply receipt digest does not match execution outcomes' },
  ]) {
    const f = protocol()
    try {
      if (!setup) f.setup()
      const committed = f.rpc(append(setup ? { data: [record()], commitSeq: 0n } : {
        seqP: 0n, termP: 1n, data: [record(1n, cmd())], commitSeq: 1n,
      }))
      const execute = messages(committed, 'execute', 'apply')[0]
      const metadata = () => f.procs.map((proc) => readDatabase(f.paths[proc.role], readState).meta)
      const before = metadata()
      const published = []
      f.onSend = (proc, reply) => published.push({ role: proc.role, reply })
      const reply = {
        type: 'ack', cid: execute.cid, tickCount: execute.tickCount,
        receipt: { seq: execute.seq, entry_hash: execute.entryHash,
          local_digest: setup ? Buffer.alloc(16) : digest, ...fields },
        outcomes,
        patchsetHash: patchsetHash === undefined
          ? (setup ? Buffer.alloc(16) : EMPTY_PATCHSET_HASH)
          : patchsetHash,
      }
      if (patchsetHash === null) { delete reply.patchsetHash }
      f.input('apply_result', { frame: encodeFrame(reply) })
      t.equal(published.length, f.procs.length, `${name}: each Proc reports best-effort ERR`)
      t.ok(published.every(({ reply: out }) => out.type === 'err' && out.code === code),
        `${name}: best-effort ERR carries expected code`)
      for (const proc of f.procs) {
        t.equal(proc._fatalError?.code, code, `${name}: ${proc.role} reports the expected code`)
        if (message) t.equal(proc._fatalError?.message, message, `${name}: ${proc.role} identifies the failure`)
      }
      t.deepEqual(metadata(), before, `${name}: all DB1 metadata remains unchanged`)
    } finally { f.close() }
  }
  t.end()
})

test('committed malformed CMD and SYNC entries cannot advance Apply', (t) => {
  const cmds = [
    { type: 'unknown' }, { type: 'cmd', items: [], matchIndex: [0n, 0n, 0n] },
    { type: 'cmd', items: ['bad'], matchIndex: [0n, 0n, 0n] },
    ...[undefined, [], [0n, 0n], [0, 0n, 0n], [1n, 0n, 0n], [-2n, 0n, 0n]]
      .map((matchIndex) => ({ type: 'cmd', items: [Buffer.from('item')], matchIndex })),
  ]
  const syncs = [
    { cmdSeq: -1n }, { quorum: 'yes' }, { agree: ['a'] }, { agree: ['b', 'a'] },
    { agree: ['a', 'a'] }, { agree: ['a', 'foreign'] }, { disagree: ['c', 'c'] },
    { disagree: ['foreign'] }, { digest: null },
    ...[8, 15, 17, 32].map((size) => ({ digest: Buffer.alloc(size) })),
    { quorum: false, agree: ['a'] }, { cmdSeq: 99n },
  ].map(sync)
  for (const entry of [...cmds, ...syncs]) {
    const f = protocol().setup()
    try {
      if (entry.type === 'sync') pending(f)
      const before = f.state().meta
      const seq = before.applied_seq + 1n
      const r = f.rpc(append({ seqP: seq - 1n, termP: 1n, data: [record(1n, pack(entry))], commitSeq: seq }))
      t.equal(r, undefined, 'corrupt entry has no successful completion')
      t.equal(f.proc._fatalError.code, Err.REPAIR_CORRUPT)
      t.deepEqual(f.state().meta, before, 'checkpoint and receipt import state unchanged')
    } finally { f.close() }
  }
  for (const secondCmd of [false, true]) {
    const f = protocol().setup()
    try {
      if (secondCmd) pending(f)
      const seq = f.proc.engine.appliedSeq + 1n
      const entry = secondCmd ? cmd() : pack(sync())
      t.equal(f.rpc(append({ seqP: seq - 1n, termP: 1n, data: [record(1n, entry)], commitSeq: seq })), undefined)
      t.equal(f.proc._fatalError.code, Err.REPAIR_CORRUPT)
      t.equal(f.state().meta.pending_cmd_seq, secondCmd ? 1n : null)
    } finally { f.close() }
  }
  t.end()
})

test('unlisted SYNC members compare their local digest against entry.digest', (t) => {
  for (const [fields, expected] of [
    [{ agree: ['b', 'c'], disagree: [] }, 0],
    [{ agree: ['b', 'c'], disagree: [], digest: Buffer.alloc(16, 9) }, Err.REPAIR_OUTSIDE],
  ]) {
    const f = protocol().setup()
    try {
      pending(f)
      f.rpc(append({ seqP: 1n, termP: 1n, commitSeq: 2n, data: [record(1n, pack(sync(fields)))] }))
      t.equal(f.state().meta.repair_state, BigInt(expected))
      t.ok(f.proc.isOpen, 'Proc remains available for coordinated cleanup')
      t.equal(f.proc._fenced, expected !== 0)
    } finally { f.close() }
  }
  t.end()
})

test('early and stale reports remain isolated from later command decisions', (t) => {
  const f = protocol().leader()
  try {
    const r = ack(f, page(f.input('append', { clientId: rpcId('user'), items: [Buffer.from('item')] })))
    f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest })
    t.equal(f.proc.log.seq, 1n, 'remote outcome cannot decide before local receipt')
    for (const msg of [
      { type: 'monster_outcome', cmdSeq: -1n, digest },
      ...[8, 15, 17, 32].map((size) =>
        ({ type: 'monster_outcome', cmdSeq: 1n, digest: Buffer.alloc(size) })),
      { type: 'monster_outcome_request', cmdSeq: -1n },
      { type: 'monster_outcome', cmdSeq: 99n, digest },
    ]) f.rpc(msg)
    t.equal(f.proc.log.seq, 1n)
    t.equal(f.diagnostics.filter(({ role, type }) => role === 'procA' && type === 'warn').length, 6)
    const decided = f.complete(messages(r, 'execute', 'apply')[0], [[0, 'ok']], digest)
    t.equal(messages(decided, 'monster_outcome_request').length, 0, 'early report needs no query')
    t.equal(f.proc.log.seq, 2n, 'local receipt and retained report decide in the same input')
    f.completeCommit(messages(decided, 'commit', 'apply')[0])
    ack(f, page(decided))
    f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest })
    t.equal(f.proc.engine.reports.size, 0, 'late report cannot restore a completed decision')
    active(f)
    const old = f.proc.log.seq
    f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest })
    t.equal(f.proc.log.seq, old, 'previous command report cannot decide the next command')
  } finally { f.close() }
  t.end()
})

test('five-member quorum remains possible until all matching groups are exhausted', (t) => {
  const f = protocol({}, ['a', 'b', 'c', 'd', 'e']).leader()
  try {
    const submitted = f.input('append', { clientId: rpcId('user'), items: [Buffer.from('item')] })
    let applied
    for (const from of ['b', 'c']) applied = ack(f,
      messages(submitted, 'append', from).find((msg) => msg.data), from)
    f.complete(messages(applied, 'execute', 'apply')[0], [[0, 'ok']], digest)
    for (const [from, byte] of [['b', 8], ['c', 9]]) {
      f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: Buffer.alloc(16, byte) }, from)
      t.equal(f.proc.log.seq, 1n, 'remaining two members can still join an existing digest')
    }
    f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: Buffer.alloc(16, 8) }, 'b')
    t.equal(f.proc.log.seq, 1n, 'duplicate report does not consume an absent member')
    f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: Buffer.alloc(16, 10) }, 'd')
    t.equal(unpack(f.proc.log.head).quorum, false, 'four distinct reports make quorum impossible')
  } finally { f.close() }
  t.end()
})

test('forwarded responses validate complete tuples and settle only their correlated request', (t) => {
  const f = protocol().setup()
  try {
    const sent = f.input('append', { clientId: rpcId('client'), items: [Buffer.from('one'), Buffer.from('two')] })
    const request = messages(sent, 'fwd_cmd')[0]
    t.notEqual(request.cid, rpcId('client'), 'forwarding uses its own RPC call ID')
    t.notOk(Object.hasOwn(request, 'clientId'), 'the original client ID stays on its originating node')
    const valid = { type: 'ack', cid: request.cid, term: 1n, cmdSeq: 1n,
      results: [[0, 42], [1, 'failure', 17, 19, 'shared trace']] }
    const malformed = [
      { results: undefined }, { cmdSeq: -1n }, { cmdSeq: 1 },
      { results: [[0], [0, 1]] },
      ...[[2, 'bad', 1, null], [1, 5, 1, null], [1, 'bad', 'code', null],
        [1, 'bad', 1, {}], [1, 'bad', 1, null, 5], [1, 'bad', 1, null, 'trace', 'extra']]
        .map((item) => ({ results: [[0, 42], item] })),
    ]
    for (const fields of malformed) {
      const before = f.diagnostics.length
      t.notOk(isFwdCmdAck({ ...valid, ...fields }, 2))
      t.equal(outputs(f.rpc({ ...valid, ...fields })).filter(({ to, message }) =>
        to === 'gate' && ['ack', 'err'].includes(message.type)).length, 0)
      t.ok(f.proc.engine.requests.has(request.cid))
      t.deepEqual(f.diagnostics.slice(before).map(({ type, error }) => [type, error.code]),
        Array.from({ length: 2 }, () => ['warn', Err.RPC_ILLEGAL]),
        'malformed forwarded results warn on every Proc')
    }
    const before = f.diagnostics.length
    const short = { ...valid, results: [[0, 42]] }
    t.notOk(isFwdCmdAck(short, 2))
    t.equal(outputs(f.rpc(short)).filter(({ to, message }) =>
      to === 'gate' && ['ack', 'err'].includes(message.type)).length, 0)
    t.ok(f.proc.engine.requests.has(request.cid), 'a result count mismatch keeps the request pending')
    t.deepEqual(f.diagnostics.slice(before).map(({ type, error }) => [type, error.code]),
      Array.from({ length: 2 }, () => ['warn', Err.RPC_ILLEGAL]),
      'a count mismatch warns about the peer wire response')
    const result = outputs(f.rpc(valid)).find(({ to, message }) =>
      to === 'gate' && ['ack', 'err'].includes(message.type)).message
    t.deepEqual(result.results, valid.results)
    t.equal(result.clientId, rpcId('client'), 'local result preserves the original client ID')
    t.notOk(Object.hasOwn(result, 'cid'), 'local result does not rename the client ID')
    t.notOk(f.proc.engine.requests.has(request.cid))
    t.equal(outputs(f.rpc(valid)).filter(({ to, message }) =>
      to === 'gate' && ['ack', 'err'].includes(message.type)).length, 0, 'duplicate ACK ignored')
    const noStack = { ...valid, results: [[0, 42], [1, 'failure', 17, 19]] }
    t.ok(isFwdCmdAck(noStack, 2), 'missing optional stack is valid')

    const later = messages(f.input('append', { clientId: rpcId('later'), items: [Buffer.from('x')] }), 'fwd_cmd')[0]
    const timed = f.tick(f.proc.executor.timems + 500)
    t.equal(outputs(timed).find(({ to, message }) =>
      to === 'gate' && ['ack', 'err'].includes(message.type)).message.code, Err.APPEND_TIMEOUT)
    t.notOk(f.proc.engine.requests.has(later.cid))
    t.equal(outputs(f.rpc({ ...valid, cid: later.cid })).filter(({ to, message }) =>
      to === 'gate' && ['ack', 'err'].includes(message.type)).length, 0)
  } finally { f.close() }
  t.end()
})

test('forwarding preserves state rejections and shared remote error stacks', (t) => {
  const f = protocol()
  try {
    const response = (r, cid) => outputs(r).find(({ message }) => message.cid === cid)?.message
    const rejected = messages(f.input('append', { clientId: rpcId('no-leader'), items: [Buffer.from('x')] }), 'err', 'gate')[0]
    t.equal(rejected.code, Err.NO_LEADER)
    t.equal(rejected.clientId, rpcId('no-leader'))
    t.notOk(Object.hasOwn(rejected, 'cid'))
    const request = { type: 'fwd_cmd', cid: 1n, term: 0n, items: [Buffer.from('x')] }
    t.equal(response(f.rpc(request), request.cid).code, Err.NOT_LEADER)
    f.leader()
    t.equal(response(f.rpc(request), request.cid).code, Err.TERM_DIFF)
    f.input('drain', { clientId: rpcId('drain') })
    t.equal(response(f.rpc({ ...request, term: 1n }), request.cid).code, Err.DRAINING)
  } finally { f.close() }
  const receiver = protocol().setup()
  try {
    const request = messages(receiver.input('append', { clientId: rpcId('user'), items: [Buffer.from('x')] }), 'fwd_cmd')[0]
    const r = receiver.rpc({ type: 'err', term: 2n, cid: request.cid, message: 'remote failure',
      code: Err.SQLITE_ERROR, sqlCode: 5, stack: 'shared remote trace' })
    const result = outputs(r).find(({ to, message }) =>
      to === 'gate' && ['ack', 'err'].includes(message.type)).message
    t.equal(result.clientId, rpcId('user'), 'forwarding errors retain the original client ID')
    t.notOk(Object.hasOwn(result, 'cid'))
    t.equal(receiver.proc.engine.term, 2n, 'valid higher-term reply advances election')
    t.deepEqual([result.message, result.code, result.sqlCode, result.stack],
      ['remote failure', Err.SQLITE_ERROR, 5, 'shared remote trace'])
  } finally { receiver.close() }
  t.end()
})

test('leadership loss rejects queued work and recovery decides without replay', (t) => {
  for (const outcome of ['agree', 'outside', 'impossible']) {
    const f = protocol().leader()
    try {
      active(f)
      f.input('append', { clientId: rpcId('queued'), items: [Buffer.from('must not run')] })
      const lost = f.rpc(append({ term: 2n, seqP: 1n, termP: 1n, commitSeq: 1n }))
      t.deepEqual(outputs(lost).filter(({ to, message }) =>
        to === 'gate' && ['ack', 'err'].includes(message.type)).map(({ message }) => message.code),
        [Err.NOT_LEADER, Err.NOT_LEADER])
      const election = f.elect()
      const committed = ack(f, page(election))
      t.equal(messages(committed, 'execute', 'apply').length, 0, 'inherited CMD is not reapplied')
      t.equal(f.proc.engine.leaderCommand.request, null, 'recovery has no old caller')
      f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: outcome === 'agree' ? digest : Buffer.alloc(16, 8) })
      if (outcome !== 'agree') f.rpc({ type: 'monster_outcome', cmdSeq: 1n,
        digest: Buffer.alloc(16, outcome === 'outside' ? 8 : 9) }, 'c')
      if (outcome === 'outside') {
        t.equal(f.state().meta.repair_state, BigInt(Err.REPAIR_OUTSIDE))
        t.ok(f.proc.isOpen && f.proc._fenced, 'the fenced Proc awaits coordinated cleanup')
      } else {
        t.equal(unpack(f.proc.log.head).quorum, outcome === 'agree')
      }
      t.equal(f.state().meta.pending_cmd_seq, 1n, 'only the original CMD remains pending')
    } finally { f.close() }
  }
  t.end()
})

test('SYNC insertion failure discards buffered success; later timeout cannot replace released success', (t) => {
  for (const failure of ['insert', 'timeout', 'fence']) {
    const f = protocol({ electionTimeout: 1000, appendTimeout: 60 }).leader()
    try {
      active(f)
      if (failure !== 'timeout') for (const proc of f.procs) proc.db.exec(failure === 'insert' ? `
        CREATE TRIGGER fail_sync BEFORE INSERT ON raft_log WHEN NEW.seq = 2
        BEGIN SELECT RAISE(ABORT, 'SYNC insert failed'); END
      ` : `
        CREATE TRIGGER fail_fence BEFORE UPDATE OF repair_state ON monsterft_meta
        BEGIN SELECT RAISE(ABORT, 'fence update failed'); END
      `)
      let r = f.rpc({ type: 'monster_outcome', cmdSeq: 1n,
        digest: failure === 'fence' ? Buffer.alloc(16, 8) : digest })
      if (failure === 'fence') r = f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: Buffer.alloc(16, 8) }, 'c')
      if (failure === 'timeout') {
        const committed = f.completeCommit(messages(r, 'commit', 'apply')[0])
        const results = messages(committed, 'ack', 'gate')
        t.equal(results.length, 1)
        t.equal(results[0].clientId, rpcId('user'), 'leader result retains the client ID')
        t.notOk(Object.hasOwn(results[0], 'cid'))
        const timed = f.tick(f.proc.executor.timems + 60)
        t.equal(outputs(timed).filter(({ to, message }) =>
          to === 'gate' && ['ack', 'err'].includes(message.type)).length, 0, 'no second caller settlement')
        t.equal(f.proc.engine.state, 'leader', 'SYNC commit timeout does not step down')
        t.ok(f.diagnostics.some(({ type, error }) => type === 'warn' && error.code === Err.APPEND_TIMEOUT))
      } else {
        t.equal(r, undefined)
        t.equal(f.state().meta.repair_state, 0n, 'failed fence not durable')
        t.equal(f.state().meta.pending_cmd_seq, 1n)
        t.ok(f.diagnostics.some(({ error }) => /failed/.test(error.message)))
      }
    } finally { f.close() }
  }
  t.end()
})

test('MonsterEngine constructor rejects missing, non-CMD, or invalid pending CMD entries with MONSTER_CORRUPT', (t) => {
  const makeEngine = (entries) => {
    const seqs = [...entries.keys()].sort((a, b) => a < b ? -1 : a > b ? 1 : 0)
    const log = {
      seq: seqs.length ? seqs.at(-1) : -1n,
      begin: seqs.length ? seqs[0] : -1n,
      elec: { term: 1n, votedFor: null },
      iter: (seq) => (entries.has(seq) ? [entries.get(seq)] : [])[Symbol.iterator](),
    }
    const store = {
      log: { ...log, get: (seq) => entries.get(seq) ?? null },
      load: () => ({
        applied_seq: 2n,
        receipt_seq: 0n,
        pending_cmd_seq: 1n,
        pending_local_digest: Buffer.alloc(16, 7),
        repair_state: 0n,
        applied_local_digest: Buffer.alloc(16, 7),
      }),
    }
    return new MonsterEngine({
      id: 'a', nodes: ['a', 'b', 'c'], store,
      executor: new Executor(), random: new Random(Buffer.alloc(16, 1)),
      output: () => {}, queueLocalEvent: () => {},
    })
  }
  const applied = { term: 1n, entry: Buffer.alloc(0) }
  for (const [label, entries] of [
    ['missing pending CMD entry', new Map([[2n, applied]])],
    ['SYNC entry at pending_cmd_seq', new Map([
      [1n, { term: 1n, entry: pack({ type: 'sync', cmdSeq: 1n, quorum: true, digest: Buffer.alloc(16), agree: ['a', 'b'], disagree: [] }) }],
      [2n, applied],
    ])],
    ['malformed scrub on pending CMD entry', new Map([
      [1n, { term: 1n, entry: pack({ type: 'cmd', items: [], matchIndex: [0n, 0n, 0n], scrub: { start: 0, count: 1, cycleEnd: 1 } }) }],
      [2n, applied],
    ])],
  ]) {
    t.throws(() => makeEngine(entries),
      (err) => err instanceof Err.ErrorWithCode && err.code === Err.MONSTER_CORRUPT,
      label)
  }
  t.end()
})

test('leader scrub REPAIR_OUTSIDE steps down and rejects queued forwarded commands', (t) => {
  const f = protocol({
    scrubPages: 1, scrubIntervalCmd: 0, scrubIntervalMs: 60_000,
    keepTarget: 0, electionTimeout: 1_000, appendTimeout: 100,
  }).leader()
  try {
    const engine = f.proc.engine
    const replication = engine.replication.get('b')
    const committed = f.rpc({
      type: 'ack', cid: replication.cid, term: engine.term, seq: engine.leaderCommand.cmdSeq,
    }, 'b')
    const execute = messages(committed, 'execute', 'apply')[0]
    const fwdCid = 2n
    f.rpc({ type: 'fwd_cmd', cid: fwdCid, term: engine.term, items: [Buffer.from('queued')] }, 'b')
    t.equal(engine.commands.length, 1, 'forwarded command queued behind active scrub')
    const fenced = f.input('apply_result', {
      frame: encodeFrame({
        type: 'err', cid: execute.cid, tickCount: execute.tickCount,
        code: Err.REPAIR_OUTSIDE, message: 'freelist count does not match its graph', sqlCode: null,
      }),
    })
    const fwdErr = outputs(fenced).find(({ to, message }) => to === 'b' && message.cid === fwdCid)?.message
    t.equal(fwdErr?.code, Err.NOT_LEADER, 'queued forwarded command immediately receives NOT_LEADER')
    const change = messages(fenced, 'change', 'gate').at(-1)
    t.equal(change?.status.state, 'follower', 'final change reflects stepped-down follower state')
    t.equal(outputs(fenced).at(-1).message.code, Err.REPAIR_OUTSIDE, 'fence still emits REPAIR_OUTSIDE')
    t.equal(f.state().meta.repair_state, BigInt(Err.REPAIR_OUTSIDE))
  } finally { f.close() }
  t.end()
})

test('applySync rejects SYNC entries with overlapping agree and disagree members', (t) => {
  const f = protocol().setup()
  try {
    const cmdReply = f.rpc(append({
      seqP: 0n, termP: 1n, commitSeq: 1n,
      data: [record(1n, pack({ type: 'cmd', items: [Buffer.from('one')], matchIndex: [0n, 0n, 0n] }))],
    }))
    f.complete(messages(cmdReply, 'execute', 'apply')[0], [[0, 'ok']], digest)
    const overlap = pack({
      type: 'sync', cmdSeq: 1n, quorum: true, digest,
      agree: ['a', 'b'], disagree: ['a'],
    })
    const reply = f.rpc(append({ seqP: 1n, termP: 1n, commitSeq: 2n, data: [record(1n, overlap)] }))
    t.equal(reply, undefined, 'corrupt overlapping SYNC is fatal')
    for (const proc of f.procs) {
      t.equal(proc._fatalError?.code, Err.REPAIR_CORRUPT, `${proc.role} promotes overlapping SYNC to REPAIR_CORRUPT`)
    }
  } finally { f.close() }
  t.end()
})

test('applySync rejects SYNC whose agree or disagree contradicts localDigest', (t) => {
  const otherDigest = Buffer.from(digest)
  otherDigest[0] ^= 1
  for (const [name, entry, message] of [
    ['agree contradicts local digest',
      { type: 'sync', cmdSeq: 1n, quorum: true, digest: otherDigest, agree: ['a', 'b'], disagree: [] },
      'SYNC agree contradicts local digest'],
    ['disagree contradicts local digest',
      { type: 'sync', cmdSeq: 1n, quorum: true, digest, agree: ['b', 'c'], disagree: ['a'] },
      'SYNC disagree contradicts local digest'],
  ]) {
    const f = protocol().setup()
    try {
      pending(f)
      const before = f.procs.map((proc) => readDatabase(f.paths[proc.role], readState).meta)
      const reply = f.rpc(append({
        seqP: 1n, termP: 1n, commitSeq: 2n, data: [record(1n, pack(entry))],
      }))
      t.equal(reply, undefined, `${name}: contradictory SYNC is fatal`)
      for (const proc of f.procs) {
        t.equal(proc._fatalError?.code, Err.REPAIR_CORRUPT, `${name}: ${proc.role} promotes to REPAIR_CORRUPT`)
        t.equal(proc._fatalError?.message, message, `${name}: ${proc.role} reports expected message`)
      }
      t.deepEqual(f.procs.map((proc) => readDatabase(f.paths[proc.role], readState).meta), before,
        `${name}: all DB1 metadata rolls back`)
    } finally { f.close() }
  }
  t.end()
})
