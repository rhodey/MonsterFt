import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { MonsterProc } from '../src/proc.js'
import { Random } from '../src/random.js'
import {
  openApplyDatabase, readDatabase, readState, stateDigest, databasePaths,
} from '../src/storage.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'
import { protocol, append, record, cmd, messages, outputs } from './fixtures/protocol.js'
import { pack } from 'msgpackr'

const roles = ['procA', 'procB']
const seed = Buffer.from('10111213202122233031323340414243', 'hex')
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const malformedPayload = Buffer.from([0xdb, 0, 0, 0, 10, 65])

function assertOutputAgreement(t, completions) {
  const hashes = completions[0].outputs.map(wire.checksum)
  t.deepEqual(completions[1].outputs, hashes,
    'B supplies the full 128-bit checksum for each A output')
}

function fixture(opts={}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-proc-'))
  const base = path.join(dir, 'node')
  const replies = roles.map(() => [])
  const events = roles.map(() => [])
  const procs = roles.map((role, i) => {
    const proc = new MonsterProc(role, 'a', ['a', 'b', 'c'], (to, frame) => {
      if (to !== 'gate') { throw new Error('unexpected destination') }
      replies[i].push(wire.decodeFrame(frame))
    }, base, { scrubPages: 0, ...opts })
    for (const type of ['error', 'fatal', 'warn', 'close']) {
      proc.on(type, (value) => events[i].push({ type, value }))
    }
    return proc
  })
  let cid = 0
  return {
    base, procs, replies, events, paths: databasePaths(base),
    request(i, message) {
      message = { cid: rpcId(`request-${++cid}`), ...message }
      procs[i].onReceive(wire.encodeFrame(message), 'gate')
      return replies[i].find((reply) => reply.cid === message.cid)
    },
    startup(last = 'reconcile') {
      for (const type of ['hello', 'open', 'capture', 'adopt', 'reconcile']) {
        for (let i = 0; i < roles.length; i++) {
          const reply = this.request(i, type === 'hello' ? { type, seed } : { type })
          if (reply?.type !== 'ack') { throw new Error(`startup ${type}: ${JSON.stringify(reply)}`) }
        }
        if (type === 'open') { openApplyDatabase(base, seed).close() }
        if (type === last) { break }
      }
      return this
    },
    input(i, type, fields={}) {
      return this.request(i, {
        type, tickCount: procs[i].tickCount + 1n,
        ...(type === 'start' ? { frame: wire.encodeFrame({ type: 'ack', cid: rpcId('ready'), pageCount: 3 }) } : {}),
        timems: procs[i].executor.timems, ...fields,
      })
    },
    cleanup(failed = []) {
      for (const proc of procs) {
        if (failed.includes(proc)) { proc.store.close() }
        else { proc.close() }
      }
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('Proc hello retains one seed and initializes randomness only on leaving hello', (t) => {
  const f = fixture()
  try {
    t.equal(f.request(0, { type: 'hello', seed }).type, 'ack')
    t.equal(f.request(0, { type: 'hello', seed }).type, 'ack', 'repeated hello acknowledged')
    t.equal(f.procs[0].random, null, 'hello does not initialize or advance RNG')
    t.equal(f.request(0, { type: 'open' }).type, 'ack')
    t.equal(f.procs[0].random.rpcCid(), new Random(seed).rpcCid(), 'first draw uses complete shared state')
    const badHello = f.request(0, { type: 'hello', seed })
    t.equal(badHello?.type, 'err', 'post-hello startup returns ERR instead of ACK')
    t.equal(badHello?.code, Err.MONSTER_ILLEGAL)
    t.equal(f.events[0].filter((event) => event.type === 'error').length, 1)
    t.equal(f.events[0].find(({ type }) => type === 'error').value.code, Err.MONSTER_ILLEGAL)
    t.notOk(f.events[0].some((event) => event.type === 'fatal'), 'failure uses only the local error event')
    t.equal(f.request(0, { type: 'close' }).type, 'ack', 'already closed Proc acknowledges teardown')
  } finally { f.cleanup() }
  t.end()
})

test('Proc startup locks retain their SQLite codes instead of requesting repair', (t) => {
  for (const sqlCode of [5, 261, 517, 6, 262, 11]) {
    const f = fixture().startup('open')
    try {
      f.procs[0].store.capture = () => {
        throw Object.assign(new Error('SQLite capture failed'), { code: 'ERR_SQLITE_ERROR', errcode: sqlCode })
      }
      const reply = f.request(0, { type: 'capture' })
      const code = sqlCode === 11 ? Err.REPAIR_CORRUPT : Err.SQLITE_ERROR
      t.equal(reply.type, 'err')
      t.equal(reply.code, code, `SQLite ${sqlCode}: corruption requests repair, locks do not`)
      t.equal(reply.sqlCode, sqlCode, 'Gate retains the extended SQLite result')
      t.equal(f.events[0].find(({ type }) => type === 'error').value.code, code,
        'the owner reports the same failure before closing')
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc distinguishes startup work before hello from malformed seeds', (t) => {
  for (const [message, code] of [
    [{ type: 'open' }, Err.MONSTER_ILLEGAL],
    [{ type: 'hello', seed: Buffer.alloc(16) }, Err.RPC_ILLEGAL],
  ]) {
    const f = fixture()
    try {
      const reply = f.request(0, message)
      t.equal(reply?.type, 'err', 'invalid startup request returns best-effort ERR')
      t.equal(reply?.code, code)
      t.equal(f.events[0].find((event) => event.type === 'error').value.code, code)
      t.notOk(fs.existsSync(f.paths.procA), 'invalid request creates no database')
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc rejects skipped and repeated startup steps before changing durable state', (t) => {
  const cases = [
    ['hello', ['capture', 'adopt', 'reconcile', 'start', 'tick']],
    ['open', ['hello', 'open', 'adopt', 'reconcile', 'start', 'tick']],
    ['capture', ['hello', 'open', 'capture', 'reconcile', 'start', 'tick']],
    ['adopt', ['hello', 'open', 'capture', 'adopt', 'start', 'tick']],
    ['reconcile', ['hello', 'open', 'capture', 'adopt', 'reconcile', 'tick']],
    ['runtime', ['hello', 'open', 'capture', 'adopt', 'reconcile', 'start']],
  ]
  for (const [step, requests] of cases) for (const type of requests) {
    const f = fixture().startup(step === 'runtime' ? 'reconcile' : step)
    try {
      const proc = f.procs[0]
      if (step === 'runtime') { f.input(0, 'start') }
      const before = step === 'hello' ? null : readDatabase(f.paths.procA, (db) => stateDigest(readState(db)))
      const tick = proc.tickCount
      const reply = type === 'start' || type === 'tick'
        ? f.input(0, type) : f.request(0, type === 'hello' ? { type, seed } : { type })
      const context = `${type} after ${step}`
      t.equal(reply?.type, 'err', `${context}: returns best-effort fatal ERR reply`)
      t.equal(reply?.code, Err.MONSTER_ILLEGAL)
      t.equal(f.events[0].find(({ type }) => type === 'error').value.code,
        Err.MONSTER_ILLEGAL, `${context}: startup violation is fatal`)
      t.notOk(proc.isOpen, `${context}: runtime is unavailable`)
      t.equal(proc.tickCount, tick, `${context}: no input was processed`)
      if (before === null) {
        t.notOk(fs.existsSync(f.paths.procA), `${context}: database remains absent`)
      } else {
        const after = readDatabase(f.paths.procA, (db) => stateDigest(readState(db)))
        t.ok(after.equals(before), `${context}: durable state is unchanged`)
      }
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc rejects unsupported operations before hello and throughout startup', (t) => {
  for (const step of ['new', 'reconciled', 'runtime']) for (const type of ['input', 'rpc', 'apply', 'ready', 'execute']) {
    const f = fixture()
    try {
      const proc = f.procs[0]
      if (step !== 'new') { f.startup() }
      if (step === 'runtime') { f.input(0, 'start') }
      const tick = proc.tickCount
      const before = step === 'new' ? null : readDatabase(f.paths.procA, (db) => stateDigest(readState(db)))
      const reply = f.input(0, type, { kind: step === 'runtime' ? 'tick' : 'start' })
      t.equal(reply?.type, 'err', `${type} at ${step}: returns ERR instead of ACK`)
      t.equal(reply?.code, Err.RPC_ILLEGAL)
      t.equal(f.events[0].find(({ type }) => type === 'error').value.code, Err.RPC_ILLEGAL)
      t.notOk(proc.isOpen, 'unsupported local request stops Proc')
      t.equal(proc.tickCount, tick, 'unsupported request does not consume an input')
      if (before === null) {
        t.notOk(fs.existsSync(f.paths.procA), 'unsupported request creates no database')
      } else {
        t.ok(readDatabase(f.paths.procA, (db) => stateDigest(readState(db))).equals(before),
          'unsupported request leaves durable state unchanged')
      }
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc routes ordered work by type even when an extra kind disagrees', (t) => {
  const f = fixture().startup()
  try {
    const proc = f.procs[0]
    t.equal(f.input(0, 'start', { kind: 'tick' }).type, 'ack', 'type start completes startup')
    t.ok(proc.isOpen)
    t.equal(f.input(0, 'tick', { kind: 'start' }).type, 'ack', 'type tick does not restart Proc')
    const reply = f.input(0, 'cluster_message', { kind: 'tick', frame: wire.encodeFrame({
      to: 'a', message: { type: 'vote_request', from: 'b', term: 2n, termP: -1n, seqP: -1n },
    }) })
    t.equal(reply.type, 'ack', 'cluster message completes as ordered work')
    t.equal(proc.log.elec.term, 2n, 'cluster message reached Raft rather than becoming a tick')
    t.equal(proc.log.elec.votedFor, 'b', 'Raft vote was persisted')
    t.ok(proc.isOpen)
    t.notOk(f.events[0].some(({ type }) => type === 'error'), 'extension fields remain permitted')
  } finally { f.cleanup() }
  t.end()
})

test('Proc completes startup before synchronous ACK delivery can reenter', (t) => {
  for (const action of ['tick', 'close']) {
    const f = fixture().startup()
    try {
      const proc = f.procs[0]
      const start = proc.engine.start.bind(proc.engine)
      proc.engine.start = (pageCount) => {
        t.notOk(proc.isOpen, 'reconciliation alone does not expose runtime')
        start(pageCount)
        proc.log.election(4n, 'b')
      }
      const send = proc._localSend
      let delivered = 0
      proc._localSend = (to, frame) => {
        send(to, frame)
        if (wire.decodeFrame(frame).cid !== rpcId('start-completion')) { return }
        delivered++
        t.ok(proc.isOpen, 'runtime is available before the start ACK is delivered')
        t.equal(proc._startup, null, 'startup helper has been released')
        t.notOk(proc.db.isTransaction, 'start transaction has committed')
        t.equal(readDatabase(f.paths.procA, (db) =>
          db.prepare('SELECT current_term FROM raft_election').get().current_term),
        4n, 'another connection sees the committed startup write')
        const next = action === 'tick'
          ? f.input(0, 'tick') : f.request(0, { type: 'close' })
        t.equal(next.type, 'ack', `immediate ${action} is accepted`)
      }
      t.equal(f.input(0, 'start', { cid: rpcId('start-completion') }).type, 'ack')
      t.equal(delivered, 1, 'start is acknowledged once')
      t.equal(proc.isOpen, action === 'tick', 'returning from start does not undo reentrant shutdown')
      if (action === 'tick') { t.equal(proc.tickCount, 2n, 'the immediate runtime input completes') }
      t.notOk(f.events[0].some(({ type }) => type === 'error'), 'reentrant delivery raises no error')
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc reports fatal errors before close listeners can remove diagnostics', (t) => {
  for (const started of [false, true]) {
    const f = fixture()
    try {
      if (started) { f.startup(); f.input(0, 'start') }
      const proc = f.procs[0]
      let reported = null
      proc.on('error', () => {
        t.notOk(proc.isOpen, 'fatal error listeners see a stopped Proc')
        t.notOk(proc.log.isOpen, 'database cleanup precedes the diagnostic')
        proc.close()
        throw new Error('error listener failed')
      })
      proc.on('error', (err) => { reported = err })
      proc.on('close', () => proc.removeAllListeners())
      const bad = f.request(0, { type: 'invalid' })
      t.equal(bad?.type, 'err', 'fatal failure sends best-effort ERR reply')
      t.equal(bad?.code, Err.RPC_ILLEGAL)
      t.deepEqual(f.events[0].map(({ type }) => type), ['error', 'close'],
        `${started ? 'runtime' : 'startup'}: original error precedes the single close notification`)
      t.equal(reported, proc._fatalError, 'later listeners receive the original fatal error')
      t.equal(reported.code, Err.RPC_ILLEGAL)
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc preserves the original fatal error and never retries failed cleanup', (t) => {
  for (const retryInListener of [false, true]) {
    const f = fixture().startup()
    const proc = f.procs[0]
    const close = proc.store.close.bind(proc.store)
    try {
      f.input(0, 'start')
      const failure = new Err.ErrorWithCode('database close failed', Err.SQLITE_ERROR)
      let attempts = 0
      proc.store.close = () => {
        if (++attempts === 1) { throw failure }
        return close()
      }
      if (retryInListener) {
        proc.on('error', (err) => { if (err === failure) { proc.close() } })
      }
      proc.onReceive(Buffer.alloc(0), 'gate')
      t.equal(f.events[0][0].value.code, Err.FRAME_CORRUPT, 'the original failure is reported first')
      t.equal(f.events[0][1].value, failure, 'the cleanup failure is also reported')
      t.notOk(proc.isOpen, 'failed cleanup does not leave the Proc accepting work')
      t.ok(proc.log.isOpen, 'failed cleanup leaves the database open')
      t.equal(attempts, 1, 'a listener cannot recursively retry the active close')
      t.deepEqual(f.events[0].map(({ type }) => type), ['error', 'error'],
        'failed cleanup cannot publish close')
      t.throws(() => proc.close(), (err) => err === failure,
        'later close preserves the original cleanup failure')
      const reply = f.request(0, { type: 'close' })
      t.equal(reply.type, 'err', 'later close requests cannot acknowledge failed cleanup')
      t.equal(reply.message, failure.message)
      t.equal(reply.stack, failure.stack)
      t.equal(attempts, 1, 'later close calls do not retry cleanup')
      t.deepEqual(f.events[0].map(({ type }) => type), ['error', 'error'],
        'repeated close does not repeat diagnostics or emit close')
    } finally { proc.store.close = close; f.cleanup([proc]) }
  }
  t.end()
})

test('Proc startup reports agree and input completion carries matched output lists', (t) => {
  const f = fixture().startup()
  try {
    const selections = f.replies.map((replies) => replies.find((reply) => reply.selection).selection)
    t.deepEqual(selections[1], selections[0], 'B independently selects the same state')
    const start = f.procs.map((proc, i) => f.input(i, 'start'))
    t.ok(start.every((reply) => reply.type === 'ack' && reply.tickCount === 1n))
    assertOutputAgreement(t, start)
    t.ok(f.procs.every((proc) => proc.isOpen), 'normal runtime follows coordinated startup')
    const elections = f.procs.map((proc, i) => f.input(i, 'tick', { timems: 10_000 }))
    assertOutputAgreement(t, elections)
    t.ok(f.procs.every((proc) => proc.log.elec.term === 1n), 'tick drives election')
    const quiet = f.input(0, 'tick', { timems: 10_000 })
    t.deepEqual(quiet.outputs, [], 'empty output sequence is acknowledged')
    t.equal(f.procs[0].tickCount, 3n, 'equal timems still advances input count')
  } finally { f.cleanup() }
  t.end()
})

test('Proc commits runnable continuation writes before releasing any output', (t) => {
  const f = fixture().startup()
  try {
    const proc = f.procs[0]
    proc.engine.start = () => {
      proc.log.election(4n, 'b')
      proc.log.appendBatch([{ term: 4n, entry: Buffer.from('first') }])
      proc.engine.output('gate', { type: 'test' })
      t.equal(f.replies[0].filter((reply) => reply.outputs).length, 0, 'output remains buffered')
      t.equal(readDatabase(f.paths.procA, (db) => db.prepare('SELECT current_term FROM raft_election').get().current_term),
        0n, 'other connections cannot see intermediate input')
      proc.executor.enqueue(() => proc.log.append({ term: 4n, entry: Buffer.from('continuation') }))
    }
    const response = f.input(0, 'start')
    t.equal(response.type, 'ack')
    const outputs = response.outputs.map(wire.decodePayload)
    t.deepEqual(outputs.map(({ message }) => message.type), ['test', 'change'])
    t.equal(outputs[1].message.status.seq, 1n, 'final change includes the continuation write')
    t.notOk(proc.db.isTransaction, 'completion follows COMMIT')
    const state = readDatabase(f.paths.procA, (db) => ({
      election: db.prepare('SELECT current_term FROM raft_election').get().current_term,
      entries: db.prepare('SELECT entry FROM raft_log ORDER BY seq').all().map((row) => Buffer.from(row.entry).toString()),
    }))
    t.equal(state.election, 4n)
    t.deepEqual(state.entries, ['first', 'continuation'], 'ready work shares one durable input')
  } finally { f.cleanup() }
  t.end()
})

test('Proc failures discard success outputs and rollback uncommitted work on close', (t) => {
  for (const boundary of ['handler', 'continuation', 'timer', 'completion', 'commit before', 'commit after']) {
    const f = fixture().startup()
    try {
      const proc = f.procs[0]
      const original = new Error(`injected ${boundary}`)
      original.stack = `original ${boundary} stack`
      const fail = () => { throw original }
      const change = proc.engine.change.bind(proc.engine)
      let checks = 0
      proc.engine.change = () => {
        checks++
        t.notOk(proc.isOpen, 'startup is incomplete during final comparison')
        t.ok(proc.executor.running, 'final comparison runs inside executor')
        t.ok(proc.db.isTransaction, 'final comparison precedes commit')
        change()
        if (boundary === 'completion') { fail() }
      }
      proc.engine.start = () => {
        t.notOk(proc.isOpen, 'startup remains closed during processing')
        proc.log.election(5n, 'a')
        proc.log.append({ term: 5n, entry: Buffer.from('pending') })
        proc.engine.output('gate', { type: 'test' })
        if (boundary === 'handler') { fail() }
        if (boundary === 'continuation') { proc.executor.enqueue(fail) }
        if (boundary === 'timer') { proc.executor.after(0, fail) }
      }
      if (boundary.startsWith('commit')) {
        const exec = proc.db.exec.bind(proc.db)
        proc.db.exec = (sql) => {
          if (sql === 'COMMIT') {
            t.notOk(proc.isOpen, 'startup remains closed before COMMIT')
            if (boundary === 'commit after') { exec(sql) }
            t.notOk(proc.isOpen, 'a failing COMMIT cannot expose runtime')
            throw original
          }
          return exec(sql)
        }
      }
      const reply = f.input(0, 'start')
      t.equal(reply?.type, 'err', `${boundary}: sends best-effort fatal ERR`)
      t.notOk(proc.isOpen, 'failed startup remains unavailable')
      t.equal(checks, ['handler', 'continuation', 'timer'].includes(boundary) ? 0 : 1,
        'only successfully processed inputs reach the final comparison')
      t.equal(f.events[0].find((event) => event.type === 'error').value.stack, original.stack,
        'original trace remains available locally')
      const state = readDatabase(f.paths.procA, (db) => ({
        election: db.prepare('SELECT current_term FROM raft_election').get().current_term,
        entries: db.prepare('SELECT seq FROM raft_log').all().length,
      }))
      t.equal(state.election, boundary === 'commit after' ? 5n : 0n)
      t.equal(state.entries, boundary === 'commit after' ? 1 : 0,
        'only complete old/new state survives')
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc treats CMD insert failures as fatal for local and forwarded commands', (t) => {
  for (const forwarded of [false, true]) {
    const f = fixture().startup()
    try {
      const proc = f.procs[0]
      const receive = (message) => f.input(0, 'cluster_message', {
        frame: wire.encodeFrame({ to: 'a', message: { ...message, from: 'b' } }),
      })
      f.input(0, 'start')
      const started = f.input(0, 'tick', { timems: 10_000 })
      const { term, termP, seqP } = started.outputs.map(wire.decodePayload)
        .find(({ to, message }) => to === 'b' && message.type === 'vote_request').message
      const election = receive({ type: 'vote', term, termP, seqP, voteGranted: true })
      const append = election.outputs.map(wire.decodePayload)
        .find(({ to, message }) => to === 'b' && message.type === 'append').message
      const committed = receive({ type: 'ack', term: 1n, cid: append.cid, seq: 0n })
      const execute = committed.outputs.map(wire.decodePayload)
        .find(({ to }) => to === 'apply').message
      f.input(0, 'apply_result', { frame: wire.encodeFrame({
        type: 'ack', cid: execute.cid, tickCount: execute.tickCount,
        receipt: { seq: 0n, entry_hash: execute.entryHash, local_digest: Buffer.alloc(16) },
        outcomes: [], patchsetHash: Buffer.alloc(16),
      }) })
      t.equal(proc.engine.appliedSeq, 0n, 'real election no-op and setup completed')
      proc.db.exec(`
        CREATE TRIGGER reject_cmd BEFORE INSERT ON raft_log WHEN NEW.seq = 1
        BEGIN SELECT RAISE(ABORT, 'injected CMD insert'); END
      `)
      const response = forwarded ? receive({
        type: 'fwd_cmd', cid: 1n, term: 1n, items: [Buffer.from('cmd')],
      }) : f.input(0, 'append', { clientId: rpcId('local'), items: [Buffer.from('cmd')] })
      t.equal(response?.type, 'err', `${forwarded ? 'forwarded' : 'local'} SQL failure returns best-effort ERR`)
      t.equal(response?.code, Err.SQLITE_ERROR)
      t.notOk(proc.isOpen, 'node cannot keep a half-started command in runtime')
      t.match(f.events[0].find((event) => event.type === 'error').value.message, /injected CMD insert/,
        'failed input reports its diagnostic locally')
      t.equal(readDatabase(f.paths.procA, (db) => db.prepare('SELECT max(seq) AS seq FROM raft_log').get().seq),
        0n, 'durable history remains at completed setup')
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc independently matches Apply replies to the original execution identity', (t) => {
  for (const kind of ['original', 'corrupt frame', 'missing tick', 'delivery tick', 'number tick', 'wrong cid', 'missing cid']) {
    const f = fixture().startup()
    try {
      f.input(0, 'start')
      const committed = f.input(0, 'cluster_message', { frame: wire.encodeFrame({
        to: 'a', message: { type: 'append', from: 'b', cid: 2n, term: 1n,
          termP: -1n, seqP: -1n, commitSeq: 0n,
          data: [{ term: 1n, entry: Buffer.alloc(0) }],
        },
      }) })
      const execute = committed.outputs.map(wire.decodePayload)
        .find(({ to }) => to === 'apply').message
      f.input(0, 'tick')
      const proc = f.procs[0]
      const reply = { type: 'ack', cid: execute.cid, tickCount: execute.tickCount,
        receipt: { seq: 0n, entry_hash: execute.entryHash, local_digest: Buffer.alloc(16) },
        outcomes: [], patchsetHash: Buffer.alloc(16),
      }
      if (kind === 'missing tick') { delete reply.tickCount }
      if (kind === 'delivery tick') { reply.tickCount = proc.tickCount + 1n }
      if (kind === 'number tick') { reply.tickCount = Number(execute.tickCount) }
      if (kind === 'wrong cid') { reply.cid = rpcId('unrelated-execution') }
      if (kind === 'missing cid') { delete reply.cid }
      const frame = Buffer.from(wire.encodeFrame(reply))
      if (kind === 'corrupt frame') { frame[frame.length - 1] ^= 0xff }
      const completion = f.input(0, 'apply_result', { frame })
      const applied = readDatabase(f.paths.procA, (db) =>
        db.prepare('SELECT applied_seq FROM monsterft_meta').get().applied_seq)
      if (kind === 'original') {
        t.equal(completion.type, 'ack', 'reply remains valid after intervening inputs')
        t.equal(applied, 0n, 'the completed setup receipt is copied')
        t.ok(proc.isOpen)
      } else {
        const code = kind === 'corrupt frame'
          ? Err.FRAME_CORRUPT
          : kind === 'delivery tick' || kind === 'wrong cid'
            ? Err.MONSTER_ILLEGAL : Err.RPC_ILLEGAL
        t.equal(completion?.type, 'err', `${kind}: mismatched identity sends best-effort ERR`)
        t.equal(completion?.code, code)
        t.equal(f.events[0].find(({ type }) => type === 'error').value.code, code)
        t.equal(applied, -1n, 'rejected reply cannot advance durable checkpoint')
        t.notOk(proc.isOpen)
      }
    } finally { f.cleanup() }
  }
  t.end()
})

function repairDecision(f, code) {
  const committed = f.rpc(append({ seqP: 0n, termP: 1n, commitSeq: 1n,
    data: [record(1n, cmd())] }))
  f.complete(messages(committed, 'execute', 'apply')[0])
  const quorum = code === Err.REPAIR_OUTSIDE
  return f.rpc(append({ seqP: 1n, termP: 1n, commitSeq: 2n,
    data: [record(1n, pack({ type: 'sync', cmdSeq: 1n, quorum,
      agree: quorum ? ['b', 'c'] : [], disagree: quorum ? ['a'] : ['a', 'b', 'c'],
      ...(quorum ? { digest: Buffer.alloc(16, 1) } : {}),
    }))],
  }))
}

for (const code of [Err.REPAIR_OUTSIDE, Err.REPAIR_NO_QUORUM]) {
  test(`Proc repair ${code} commits, reports and waits alive for coordinated cleanup`, (t) => {
    const f = protocol().setup()
    try {
      const proc = f.proc
      const err = new Err.ErrorWithCode('repair required', code)
      err.stack = 'original local repair trace'
      proc.engine.repairError = () => err
      const completions = []
      let observed = null
      f.onSend = (owner, reply) => {
        if (reply.outputs && owner._fenced) {
          t.notOk(owner.db.isTransaction, 'fence completion follows COMMIT')
          completions.push(reply)
        }
      }
      proc.on('error', (error) => {
        observed = { error, open: proc.isOpen, fenced: proc._fenced,
          sent: completions.length, state: readDatabase(f.paths.procA, readState) }
      })
      const reply = repairDecision(f, code)
      const published = outputs(reply)
      t.ok(published.some(({ message }) => message.type === 'ack'), 'replication ACK is preserved')
      t.ok(published.some(({ message }) => message.type === 'sync'), 'SYNC event is preserved')
      const notice = published.at(-1)
      t.equal(notice.to, 'gate')
      t.equal(notice.message.type, 'fence', 'repair control follows every ordinary output')
      t.equal(notice.message.code, code)
      assertOutputAgreement(t, completions)
      t.equal(observed.error, err, 'listener keeps the original error and local trace')
      t.equal(err.stack, 'original local repair trace')
      t.ok(observed.open && observed.fenced, 'listener sees an inert owner with its database still open')
      t.equal(observed.sent, 1, 'completion is sent before the listener runs')
      t.equal(observed.state.meta.repair_state, BigInt(code), 'independent reader sees durable repair')
      t.equal(observed.state.meta.applied_seq, 2n)
      t.equal(observed.state.meta.pending_cmd_seq, null)
      t.equal(proc._fatalError, null, 'repair bypasses fatal teardown')
      const tick = proc.tickCount
      t.equal(f.tick(proc.executor.timems + 10_000), undefined, 'inert owner ignores protocol work')
      t.equal(proc.tickCount, tick)
      t.ok(stateDigest(f.state()).equals(stateDigest(observed.state)), 'ignored input cannot mutate DB1')
      t.equal(proc.executor.timers.size, 0, 'protocol timers are stopped')
      t.ok(proc._watchdog, 'native watchdog remains active')
      t.equal(f.request(proc, { type: 'close' }).type, 'ack', 'inert owner still acknowledges cleanup')
      t.notOk(proc.isOpen)
    } finally { f.close() }
    t.end()
  })
}

test('Proc keeps local diagnostics outside agreed outputs', (t) => {
  const f = fixture().startup()
  try {
    const proc = f.procs[0]
    const err = new Error('local diagnostic')
    err.stack = 'unique Proc stack'
    proc.engine.start = () => proc.engine.warn(err)
    const reply = f.input(0, 'start')
    t.deepEqual(reply.outputs.map((output) => wire.decodePayload(output).message.type), ['change'],
      'only the initial change is published; warnings are never protocol outputs')
    t.equal(f.events[0].find((event) => event.type === 'warn').value.stack, err.stack,
      'local diagnostic retains original trace')
  } finally { f.cleanup() }
  t.end()
})

test('Proc does not publish or report repair when its fence transaction fails', (t) => {
  const f = protocol().setup()
  try {
    for (const proc of f.procs) proc.db.exec(`
      CREATE TRIGGER fail_fence BEFORE UPDATE OF repair_state ON monsterft_meta
      WHEN NEW.repair_state != OLD.repair_state
      BEGIN SELECT RAISE(ABORT, 'failed fence'); END
    `)
    const sent = []
    f.onSend = (proc, reply) => sent.push(reply)
    const badFence = repairDecision(f, Err.REPAIR_NO_QUORUM)
    t.equal(badFence, undefined)
    const errs = sent.filter((reply) => reply.type === 'err')
    t.equal(errs.length, 2)
    t.ok(errs.every((reply) => reply.code === Err.SQLITE_ERROR))
    t.equal(f.state().meta.repair_state, BigInt(Err.REPAIR_NONE))
    t.equal(f.state().meta.applied_seq, 1n)
    t.ok(f.procs.every((proc) => !proc.isOpen && !proc._fenced))
    t.ok(f.diagnostics.filter(({ type }) => type === 'error').every(({ error }) => error.code === Err.SQLITE_ERROR),
      'failed transaction reports its real fatal failure, not a durable repair')
  } finally { f.close() }
  t.end()
})

test('Proc repair waits retain the normal watchdog timeout', async (t) => {
  const f = protocol({ localTimeout: 80 }).setup()
  try {
    repairDecision(f, Err.REPAIR_NO_QUORUM)
    t.ok(f.procs.every((proc) => proc.isOpen && proc._fenced))
    await delay(120)
    t.ok(f.procs.every((proc) => !proc.isOpen), 'Gate silence still makes each owner close itself')
    for (const proc of f.procs) {
      t.equal(proc._fatalError.code, Err.LOCAL_TIMEOUT)
      t.equal(readDatabase(f.paths[proc.role], readState).meta.repair_state, BigInt(Err.REPAIR_NO_QUORUM))
    }
  } finally { f.close() }
  t.end()
})

test('Proc independently verifies nested cluster frames before applying them', (t) => {
  const f = fixture().startup()
  try {
    f.input(0, 'start')
    const frame = wire.encodeFrame({ to: 'a', message: {
      type: 'append', from: 'b', cid: 3n, term: 9n,
      seqP: -1n, termP: -1n, commitSeq: -1n,
      data: [{ term: 9n, entry: Buffer.from('must not write') }],
    } })
    frame[0] ^= 1
    const reply = f.input(0, 'cluster_message', { frame })
    t.equal(reply?.type, 'err', 'corrupt frame sends best-effort fatal ERR reply')
    t.equal(reply?.code, Err.FRAME_CORRUPT)
    t.equal(f.events[0].find((event) => event.type === 'error').value.code, Err.FRAME_CORRUPT)
    t.equal(readDatabase(f.paths.procA, (db) => db.prepare('SELECT current_term FROM raft_election').get().current_term),
      0n, 'corrupt cluster frame does not change election')
    t.equal(readDatabase(f.paths.procA, (db) => db.prepare('SELECT seq FROM raft_log').all().length),
      0, 'corrupt cluster frame does not change log')
  } finally { f.cleanup() }
  t.end()
})

test('remote decode and envelope failures complete ordered inputs and still run due timers', (t) => {
  const envelope = { to: 'a', message: {
    from: 'b', type: 'append', cid: 4n, term: 9n,
    seqP: -1n, termP: -1n, commitSeq: -1n,
    data: [{ term: 9n, entry: Buffer.from('must not write') }],
  } }
  const cases = [
    [wire.framePayload(malformedPayload, wire.checksum(malformedPayload)), Err.FRAME_CORRUPT],
    [wire.encodeFrame({ to: 'a' }), Err.RPC_ILLEGAL],
    [wire.encodeFrame({ ...envelope, to: 'wrong-node' }), Err.RPC_ILLEGAL],
    [wire.encodeFrame({ ...envelope, message: { ...envelope.message, from: 'outside' } }), Err.RPC_ILLEGAL],
    [wire.encodeFrame({ ...envelope, message: { ...envelope.message, type: 1 } }), Err.RPC_ILLEGAL],
  ]
  for (const [frame, code] of cases) for (const electionDue of [false, true]) {
    const f = fixture().startup()
    try {
      f.procs.forEach((proc, i) => f.input(i, 'start'))
      const first = f.procs[0]
      const timems = electionDue ? first.executor.timers.get(first.engine.electionTimer).due : 0
      const replies = f.procs.map((proc, i) => {
        proc.on('warn', () => {
          t.notOk(proc.db.isTransaction, 'warning runs after commit')
          t.equal(f.replies[i].at(-1).tickCount, 2n, 'warning follows input completion')
        })
        const reply = f.input(i, 'cluster_message', { frame, timems })
        t.equal(reply.type, 'ack', 'discarding the RPC does not discard its Gate input')
        t.equal(reply.tickCount, 2n)
        t.equal(proc.executor.timems, timems)
        t.ok(proc.isOpen)
        t.deepEqual(f.events[i].map(({ type }) => type), ['warn'])
        t.equal(f.events[i][0].value.code, code)
        t.match(f.events[i][0].value.message, /^cluster frame:/)
        t.equal(proc.engine.state, electionDue ? 'candidate' : 'follower')
        t.equal(proc.db.prepare('SELECT current_term FROM raft_election').get().current_term,
          electionDue ? 1n : 0n, 'only a due timer changes durable election state')
        t.equal(proc.log.seq, -1n, 'malformed payload writes no log entries')
        return reply
      })
      assertOutputAgreement(t, replies)
      if (!electionDue) { t.deepEqual(replies[0].outputs, [], 'invalid envelopes produce no protocol response') }
      else {
        t.deepEqual(replies[0].outputs.map((bytes) => wire.decodePayload(bytes).message.type),
          ['vote_request', 'vote_request', 'change'], 'due election and final change still publish')
      }
      const heartbeat = wire.encodeFrame({ to: 'a', message: {
        from: 'b', type: 'append', cid: 5n, term: 2n,
        seqP: -1n, termP: -1n, commitSeq: -1n, replCancelled: false,
      } })
      const continued = f.procs.map((proc, i) => {
        const reply = f.input(i, 'cluster_message', { frame: heartbeat, timems })
        t.equal(reply.tickCount, 3n, 'the next valid remote input is accepted')
        t.equal(proc.engine.term, 2n)
        t.equal(proc.engine.leader, 'b')
        t.deepEqual(f.events[i].map(({ type }) => type), ['warn'], 'valid progress adds no diagnostic')
        return reply
      })
      assertOutputAgreement(t, continued)
    } finally { f.cleanup() }
  }
  t.end()
})

test('remote decode and envelope warnings cannot hide generation failures', (t) => {
  for (const frame of [
    wire.framePayload(malformedPayload, wire.checksum(malformedPayload)),
    wire.encodeFrame({ to: 'wrong-node', message: { from: 'b', type: 'append' } }),
  ]) {
    const f = fixture().startup()
    try {
      f.input(0, 'start')
      const proc = f.procs[0]
      proc.db.prepare('UPDATE monsterft_meta SET generation = ?').run(Buffer.alloc(16, 9))
      const genReply = f.input(0, 'cluster_message', { frame })
      t.equal(genReply?.type, 'err')
      t.equal(genReply?.code, Err.GENERATION_DIFF)
      t.notOk(proc.isOpen)
      t.equal(proc._fatalError.code, Err.GENERATION_DIFF)
      t.notOk(f.events[0].some(({ type }) => type === 'warn'), 'the failed input publishes no warning')
    } finally { f.cleanup() }
  }
  t.end()
})

test('Proc diagnostic listeners cannot hide later listeners or prevent teardown', (t) => {
  const f = fixture().startup()
  try {
    const proc = f.procs[0]
    f.input(0, 'start')
    let warned = 0
    let errored = 0
    const failure = new Err.ErrorWithCode('warning listener failed', Err.SQLITE_ERROR, 10)
    proc.on('warn', () => { throw failure })
    proc.on('warn', () => { warned++ })
    proc.on('error', () => { throw new Error('error listener failed') })
    proc.on('error', (err) => {
      errored++
      t.equal(err, failure, 'coded listener error is retained')
      t.notOk(proc.isOpen, 'the component stops before reporting the listener failure')
      proc.close()
    })
    const malformed = wire.framePayload(malformedPayload, wire.checksum(malformedPayload))
    t.equal(f.input(0, 'cluster_message', { frame: malformed }).type, 'ack')
    t.equal(warned, 1, 'later warning listener still runs')
    t.equal(errored, 1, 'later error listener still runs')
    let received = false
    proc.engine.receive = () => { received = true }
    const frame = wire.encodeFrame({ to: 'a', message: { from: 'b', type: 'test' } })
    t.equal(f.input(0, 'cluster_message', { frame }), undefined)
    t.equal(errored, 1, 'subsequent input does not restart the failure path')
    t.notOk(received, 'subsequent protocol work is refused')
    t.deepEqual(f.events[0].map(({ type }) => type), ['warn', 'error', 'close'])
    t.notOk(proc.log.isOpen, 'throwing error listener cannot prevent closing DB')
  } finally { f.cleanup() }
  t.end()
})

test('Proc reports close listener failures without recursive teardown', (t) => {
  const f = fixture().startup()
  const proc = f.procs[0]
  const failure = new Error('close listener failed')
  let later = 0
  proc.on('close', () => { throw failure })
  proc.on('close', () => { later++ })
  proc.on('error', () => {
    t.notOk(proc.isOpen)
    proc.close()
    throw new Error('error listener failed')
  })
  try {
    proc.close()
    const error = f.events[0].find(({ type }) => type === 'error').value
    t.ok(error instanceof Err.ErrorWithCode)
    t.equal(error.message, failure.message)
    t.equal(error.stack, failure.stack)
    t.deepEqual(f.events[0].map(({ type }) => type), ['close', 'error'])
    t.equal(later, 1, 'the remaining close listener still runs')
    proc.close()
    t.equal(later, 1, 'repeated close does not emit another notification')
  } finally { f.cleanup() }
  t.end()
})

test('Proc close failure reports an error and never confirms completed teardown', (t) => {
  const f = fixture().startup()
  const proc = f.procs[0]
  const close = proc.store.close.bind(proc.store)
  const failure = new Error('database close failed')
  let attempts = 0
  let repeated
  try {
    proc.store.close = () => { attempts++; throw failure }
    proc.on('error', () => { repeated = f.request(0, { type: 'close' }) })
    const failed = f.request(0, { type: 'close' })
    t.equal(failed.type, 'err', 'cannot ACK an unfinished close')
    t.match(failed.message, /database close failed/)
    t.equal(repeated.type, 'err', 'reentrant close request cannot ACK failed cleanup')
    t.equal(repeated.stack, failure.stack, 'reentrant close retains the original stack')
    t.ok(proc.log.isOpen, 'failed close remains visible')
    proc.store.close = close
    const again = f.request(0, { type: 'close' })
    t.equal(again.type, 'err', 'removing the fault does not permit another cleanup attempt')
    t.equal(again.message, failed.message)
    t.equal(again.code, failed.code)
    t.equal(again.stack, failed.stack)
    t.equal(attempts, 1, 'cleanup executes once')
    t.deepEqual(f.events[0].map(({ type }) => type), ['error'],
      'failed and repeated close emit one diagnostic and no close event')
    t.ok(proc.log.isOpen, 'failed cleanup requires stopping the owner process')
  } finally { proc.store.close = close; f.cleanup([proc]) }
  t.end()
})

test('Proc retains an engine cleanup failure even when the database closes', (t) => {
  const f = fixture().startup()
  const proc = f.procs[0]
  const failure = new Err.ErrorWithCode('engine stop failed', Err.RAFT_ILLEGAL)
  let attempts = 0
  proc.engine.stop = () => { attempts++; throw failure }
  try {
    t.throws(() => proc.close(), (err) => err === failure)
    t.notOk(proc.log.isOpen, 'database cleanup still completes')
    t.throws(() => proc.close(), (err) => err === failure,
      'closed database does not hide the earlier cleanup failure')
    const reply = f.request(0, { type: 'close' })
    t.equal(reply.type, 'err')
    t.equal(reply.code, failure.code)
    t.equal(reply.stack, failure.stack)
    t.equal(attempts, 1)
    t.deepEqual(f.events[0].map(({ type }) => type), ['error'])
  } finally { f.cleanup([proc]) }
  t.end()
})

test('Proc rejects malformed inputs, input reordering, and clock regressions', (t) => {
  for (const [bad, code] of [
    [{ cid: undefined }, Err.RPC_ILLEGAL], [{ cid: '' }, Err.RPC_ILLEGAL],
    [{ type: 1 }, Err.RPC_ILLEGAL], [{ tickCount: 2 }, Err.RPC_ILLEGAL],
    [{ timems: -1 }, Err.RPC_ILLEGAL],
    [{ tickCount: 1n, timems: 5 }, Err.MONSTER_ILLEGAL],
    [{ tickCount: 3n, timems: 5 }, Err.MONSTER_ILLEGAL],
    [{ tickCount: 2n, timems: 4 }, Err.MONSTER_ILLEGAL],
    [{ tickCount: 2n, timems: 5 + 15_001 }, Err.MONSTER_ILLEGAL],
  ]) {
    const f = fixture().startup()
    try {
      f.input(0, 'start', { timems: 5 })
      const reply = f.input(0, 'tick', bad)
      if (Object.hasOwn(bad, 'cid')) {
        t.equal(reply, undefined, 'bad input without valid cid sends no ERR reply')
      } else {
        t.equal(reply?.type, 'err', 'bad input sends best-effort ERR reply')
        t.equal(reply?.code, code)
      }
      t.equal(f.events[0].find((event) => event.type === 'error').value.code, code)
      t.notOk(f.procs[0].isOpen)
      t.equal(f.procs[0].tickCount, 1n, 'rejected input cannot advance the clock')
    } finally { f.cleanup() }
  }
  const f = fixture({ electionTimeout: 100, localTimeout: 200 }).startup()
  try {
    f.input(0, 'start', { timems: 50_000 })
    t.equal(f.input(0, 'tick', { timems: 51_000 }).type, 'ack', 'step at max(10*electionTimeout, 2*localTimeout) succeeds')
    const reply = f.input(0, 'tick', { timems: 52_001 })
    t.equal(reply?.type, 'err')
    t.equal(reply?.code, Err.MONSTER_ILLEGAL, 'step above bound fails fatally')
    t.notOk(f.procs[0].isOpen)
  } finally { f.cleanup() }
  t.end()
})

test('Proc watchdog is inactive during startup and only closes on Gate silence', async (t) => {
  const f = fixture({ localTimeout: 80, electionTimeout: 10 }).startup()
  try {
    await delay(100)
    t.ok(f.procs.every((proc) => proc.log.isOpen), 'startup wait does not arm watchdog')
    f.input(0, 'start')
    await delay(40)
    f.input(0, 'tick', { timems: 0 })
    await delay(50)
    t.ok(f.procs[0].isOpen, 'valid Gate input rearms native watchdog')
    t.equal(f.procs[0].engine.term, 0n, 'native elapsed time does not drive protocol election')
    await delay(60)
    t.notOk(f.procs[0].isOpen)
    t.equal(f.events[0].find((event) => event.type === 'error').value.code, Err.LOCAL_TIMEOUT)
    t.equal(f.procs[0].executor.timems, 0, 'watchdog does not advance supplied time')
  } finally { f.cleanup() }
  t.end()
})

test('Proc rejects reserved local destination names and closes repair1 on fence', (t) => {
  for (const reserved of ['procA', 'procB', 'apply', 'gate']) {
    t.throws(
      () => new MonsterProc('procA', 'a', ['a', 'b', reserved], () => {}, '/tmp/monsterft-reserved-test'),
      (err) => err.code === Err.ARGUMENT_ILLEGAL,
      `nodes cannot include reserved local destination ${reserved}`,
    )
  }
  const f = fixture().startup()
  try {
    const proc = f.procs[0]
    f.input(0, 'start')
    let closed = 0
    const realClose = proc._repair1.close.bind(proc._repair1)
    proc._repair1.close = () => {
      closed++
      realClose()
      if (closed === 1) { throw new Error('repair1 close failed') }
    }
    proc.engine.fatal(new Err.ErrorWithCode('repair required', Err.REPAIR_OUTSIDE))
    const reply = f.input(0, 'tick')
    t.equal(reply?.type, 'ack', 'fenced Proc still acknowledges its fence input even if repair1.close fails')
    t.equal(closed, 1, 'fenced Proc closes repair1 once before waiting for shutdown')
    t.ok(f.events[0].some((event) => event.type === 'error' && event.value.message.includes('repair1 close failed')),
      'repair1 close failure is still reported as a local error diagnostic')
  } finally { f.cleanup() }
  t.end()
})

test('runtime Proc corruption outside Db1Scrubber writes .corrupt hint', (t) => {
  const f = fixture().startup()
  try {
    f.input(0, 'start')
    const proc = f.procs[0]
    const hintPath = `${f.paths.procA}.corrupt`
    t.notOk(fs.existsSync(hintPath), 'no hint before corruption')
    proc.store.db.prepare('UPDATE monsterft_meta SET generation = zeroblob(16) WHERE id = 1').run()
    const reply = f.input(0, 'tick')
    t.equal(reply?.type, 'err')
    t.equal(reply?.code, Err.REPAIR_CORRUPT)
    t.ok(fs.existsSync(hintPath), 'runtime corruption in _input writes .corrupt hint')
  } finally { f.cleanup() }

  const f2 = fixture().startup()
  try {
    f2.input(0, 'start')
    const hintPath = `${f2.paths.procA}.corrupt`
    f2.procs[0]._fatal(new Err.ErrorWithCode('WAL checkpointer I/O error', Err.REPAIR_CORRUPT))
    t.ok(fs.existsSync(hintPath), 'runtime REPAIR_CORRUPT in _fatal writes .corrupt hint')
  } finally { f2.cleanup() }
  t.end()
})
