import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { MonsterProc } from '../src/proc.js'
import { RaftEngine } from '../src/raft.js'
import { Executor } from '../src/executor.js'
import { Random } from '../src/random.js'
import { openApplyDatabase, readDatabase, readState, stateDigest, databasePaths } from '../src/storage.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'

function fixture() {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-raft-'))
  const base = path.join(directory, 'node')
  const replies = []
  const procs = ['procA', 'procB'].map((role) => {
    const proc = new MonsterProc(role, 'a', ['a', 'b', 'c'], (to, frame) => {
      replies.push(wire.decodeFrame(frame))
    }, base, { electionTimeout: 150, localTimeout: 10_000, scrubPages: 0 })
    proc.on('error', () => {})
    return proc
  })
  let cid = 0
  const request = (proc, message) => {
    message = { cid: rpcId(`local-${++cid}`), ...message }
    proc.onReceive(wire.encodeFrame(message), 'gate')
    const reply = replies.find((value) => value.cid === message.cid)
    return reply
  }
  const seed = Buffer.from('10111213202122233031323340414243', 'hex')
  for (const proc of procs) { request(proc, { type: 'hello', seed }) }
  for (const proc of procs) { request(proc, { type: 'open' }) }
  const db2 = openApplyDatabase(base, seed)
  for (const type of ['capture', 'adopt', 'reconcile']) {
    for (const proc of procs) {
      const reply = request(proc, { type })
      if (reply.type !== 'ack') { throw new Error(`startup ${type}: ${reply.message}`) }
    }
  }
  const proc = procs[0]
  const input = (type, fields = {}) => request(proc, {
    type, tickCount: proc.tickCount + 1n,
    timems: proc.executor.timems, ...fields,
  })
  const rpc = (message, from = 'b', timems = proc.executor.timems) => input('cluster_message', {
    timems, frame: wire.encodeFrame({ to: 'a', message: { from, ...message } }),
  })
  const outputs = (reply) => (reply.outputs ?? []).map(wire.decodePayload)
  input('start', { frame: wire.encodeFrame({
    type: 'ack', cid: rpcId('ready'), pageCount: Number(db2.prepare('PRAGMA page_count').get().page_count),
  }) })
  return {
    proc, input, rpc, outputs,
    state: () => readDatabase(databasePaths(base).procA, readState),
    rows: () => [...proc.log.iter()].map((record) => ({ term: record.term, entry: record.entry })),
    elect() {
      const election = input('tick', { timems: 10_000 })
      const { term, termP, seqP } = outputs(election).find(({ to, message }) =>
        to === 'b' && message.type === 'vote_request').message
      return rpc({ type: 'vote', term, termP, seqP, voteGranted: true })
    },
    leader() {
      const election = this.elect()
      const append = outputs(election).find(({ to, message }) => to === 'b' && message.type === 'append').message
      const commit = rpc({ type: 'ack', term: proc.engine.term, cid: append.cid, seq: 0n })
      const execute = outputs(commit).find(({ to }) => to === 'apply').message
      const receipt = { seq: 0n, entry_hash: execute.entryHash, local_digest: Buffer.alloc(16) }
      db2.prepare('UPDATE monsterft_meta_apply SET seq=?, entry_hash=?, local_digest=?')
        .run(receipt.seq, receipt.entry_hash, receipt.local_digest)
      input('apply_result', { frame: wire.encodeFrame({ type: 'ack', cid: execute.cid,
        tickCount: execute.tickCount, receipt, outcomes: [], patchsetHash: Buffer.alloc(16) }) })
      return this
    },
    close() {
      for (const member of procs) { member.close() }
      db2.close()
      fs.rmSync(directory, { recursive: true, force: true })
    },
  }
}

const append = (overrides = {}) => ({
  type: 'append', cid: 1n, term: 1n,
  seqP: -1n, termP: -1n, commitSeq: -1n,
  ...(overrides.data === undefined ? { replCancelled: false } : {}), ...overrides,
})
const record = (term, payload) => ({ term, entry: Buffer.from(payload) })
const response = (f, reply, cid) => f.outputs(reply).find(({ message }) => message.cid === cid)?.message

test('Raft rejects malformed replication and forwarding before changing durable or runtime state', (t) => {
  for (const leader of [false, true]) {
    const f = fixture()
    try {
      if (leader) { f.leader() }
      const before = stateDigest(f.state())
      const term = f.proc.engine.term
      const role = f.proc.engine.state
      for (const incoming of [term, term + 9n]) {
        const cases = [
          { type: 'append', cid: 10n, term: incoming, data: [Buffer.from('not replication')] },
          append({ cid: 11n, term: incoming, data: Buffer.from('not records') }),
          append({ cid: 12n, term: incoming, data: [record(-1n, 'bad')] }),
          append({ cid: 13n, term: incoming, data: [{ term: 0n, entry: 'bad' }] }),
          append({ cid: 14n, term: incoming, commitSeq: 0 }),
          { type: 'fwd_cmd', cid: 15n, term: incoming, items: [1] },
        ]
        for (const message of cases) {
          const reply = f.rpc(message)
          t.equal(response(f, reply, message.cid).code, Err.RPC_ILLEGAL, String(message.cid))
          t.equal(f.proc.engine.term, term, 'term stays unchanged')
          t.equal(f.proc.engine.state, role, 'role stays unchanged')
          t.ok(stateDigest(f.state()).equals(before), 'durable state stays unchanged')
        }
      }
    } finally { f.close() }
  }
  t.end()
})

test('Raft same-term valid APPEND steps down a leader; lower term cannot', (t) => {
  const f = fixture().leader()
  try {
    const term = f.proc.engine.term
    const before = stateDigest(f.state())
    const old = f.rpc(append({ term: term - 1n, seqP: 0n, termP: term, commitSeq: 0n }))
    t.equal(response(f, old, 1n).code, Err.TERM_DIFF)
    t.equal(f.proc.engine.state, 'leader')
    t.ok(stateDigest(f.state()).equals(before))
    const valid = f.rpc(append({ term, seqP: 0n, termP: term, commitSeq: 0n }))
    t.equal(response(f, valid, 1n).type, 'ack')
    t.equal(f.proc.engine.state, 'follower')
    t.equal(f.proc.engine.leader, 'b')
    t.equal(f.proc.engine.term, term)
    t.equal(f.proc.log.seq, 0n)
  } finally { f.close() }
  t.end()
})

test('Raft progress events keep captured status and publish one final change per input', (t) => {
  const f = fixture().leader()
  try {
    const oldTerm = f.proc.engine.term
    const term = oldTerm + 1n
    const reply = f.rpc(append({
      term, seqP: 0n, termP: oldTerm, commitSeq: 1n,
      data: [record(oldTerm, ''), record(term, '')],
    }))
    const events = f.outputs(reply).filter(({ to, message }) =>
      to === 'gate' && ['change', 'commit', 'cmd', 'sync'].includes(message.type)).map(({ message }) => message)
    t.deepEqual(events.map(({ type }) => type), ['commit', 'change'],
      'the role transition and commitment produce one final change')
    t.equal(events[0].seq, 1n, 'the commit event still identifies the committed sequence')
    t.deepEqual(events[0].status, {
      state: 'follower', leader: 'b', term, seq: 2n,
      commitSeq: 1n, commitTerm: oldTerm, followers: [],
    }, 'commit reports its actual older term and includes the unapplied tail')
    t.deepEqual(events[1].status, events[0].status, 'change retains the final committed status')
    t.equal(f.outputs(reply).at(-1).message.type, 'change')
    t.ok(events.every(({ status }) => !Object.hasOwn(status, 'appliedSeq')),
      'protocol event snapshots do not carry applied progress')
    t.equal(f.proc.engine.appliedSeq, 1n, 'all snapshots are released after the input finishes')

    const later = f.rpc(append({ term, seqP: 2n, termP: term, commitSeq: 2n }))
    const laterEvents = f.outputs(later).filter(({ to, message }) =>
      to === 'gate' && ['change', 'commit', 'cmd', 'sync'].includes(message.type)).map(({ message }) => message)
    t.deepEqual(laterEvents.map(({ type }) => type), ['commit', 'change'])
    t.equal(laterEvents[0].status.commitTerm, term, 'the next commit uses its own entry term')
    t.equal(f.proc.engine.appliedSeq, 2n, 'the later no-op still advances the internal applied checkpoint')
    t.equal(events[0].status.commitTerm, oldTerm, 'earlier outputs retain their captured term')
    t.equal(events[0].status.commitSeq, 1n, 'earlier outputs retain their captured commit sequence')
  } finally { f.close() }
  t.end()
})

test('Raft reconciliation compares both terms and payload bytes', (t) => {
  for (const changed of [record(2n, 'same'), record(1n, 'different')]) {
    const f = fixture()
    try {
      const original = [record(1n, 'prefix'), record(1n, 'same'), record(1n, 'old tail')]
      t.equal(response(f, f.rpc(append({ data: original })), 1n).type, 'ack')
      const replacement = [original[0], changed, record(3n, 'new tail')]
      const reply = f.rpc(append({ term: 3n, data: replacement }))
      t.equal(response(f, reply, 1n).type, 'ack')
      t.deepEqual(f.rows(), replacement, 'only matching term-and-payload prefix survives')
      t.equal(f.proc.engine.term, 3n)
      t.equal(f.state().election.term, 3n, 'higher term and replacement committed together')
    } finally { f.close() }
  }
  t.end()
})

test('Raft cannot replace committed history even with identical payload bytes', (t) => {
  const f = fixture().leader()
  try {
    const before = f.state()
    const reply = f.rpc(append({ term: 2n, data: [{ term: 2n, entry: Buffer.alloc(0) }] }))
    t.equal(reply?.type, 'err', 'fatal replication failure sends best-effort fatal ERR')
    t.equal(reply?.code, Err.RAFT_ILLEGAL)
    t.equal(f.proc._fatalError.code, Err.RAFT_ILLEGAL)
    t.notOk(f.proc.isOpen)
    t.ok(stateDigest(f.state()).equals(stateDigest(before)),
      'fatal input rolls back its election change and leaves committed history intact')
  } finally { f.close() }
  t.end()
})

test('Raft malformed ACKs leave the pending request and election state unchanged', (t) => {
  for (const heartbeat of [false, true]) {
    const f = fixture()
    try {
      const election = f.elect()
      const page = f.outputs(election).find(({ to, message }) => to === 'b' && message.type === 'append').message
      const request = heartbeat
        ? f.outputs(f.input('tick', { timems: f.proc.executor.timems + 45 }))
          .find(({ to, message }) => to === 'b' && message.type === 'append' && !message.data).message
        : page
      const waiting = f.proc.engine.requests.get(request.cid)
      const before = stateDigest(f.state())
      for (const fields of [
        { seq: undefined }, { seq: -1n }, { seq: 0 }, { seq: 9_223_372_036_854_775_808n },
        { term: '50' }, { term: 9_223_372_036_854_775_808n }, { term: 0n },
        { cid: undefined }, { cid: '' }, { cid: 1 },
      ]) {
        f.rpc({ type: 'ack', cid: request.cid, term: 50n, seq: 0n, ...fields })
        t.equal(f.proc.engine.term, 1n)
        t.equal(f.proc.engine.commitSeq, -1n)
        t.equal(f.proc.engine.requests.get(request.cid), waiting, 'invalid ACK preserves the request')
        t.ok(f.proc.executor.timers.has(waiting.timer), 'invalid ACK preserves its deadline')
        t.ok(stateDigest(f.state()).equals(before), 'invalid ACK leaves durable state unchanged')
      }
      f.rpc({ type: 'ack', cid: request.cid, term: 50n, seq: 0n }, 'c')
      t.equal(f.proc.engine.term, 1n, 'wrong sender cannot satisfy the request')
      let reply = f.rpc({ type: 'ack', cid: request.cid, term: 1n, seq: 0n })
      t.notOk(f.proc.engine.requests.has(request.cid), 'valid ACK settles the request')
      if (heartbeat) {
        t.equal(f.proc.engine.commitSeq, -1n, 'heartbeat ACK does not establish replication')
        reply = f.rpc({ type: 'ack', cid: page.cid, term: 1n, seq: 0n })
      }
      t.equal(f.proc.engine.commitSeq, 0n, 'valid replication ACK needs no command results')
      t.ok(f.outputs(reply).some(({ to }) => to === 'apply'), 'valid ACK enables setup')
    } finally { f.close() }
  }
  t.end()
})

test('Raft head hints accelerate only matching-term backtracking', (t) => {
  for (const [hint, expected] of [
    [undefined, 7n], [null, 7n], ['2', 7n], [9_223_372_036_854_775_808n, 7n],
    [100n, 7n], [2n, 2n], [-1n, -1n],
  ]) {
    const f = fixture()
    try {
      f.rpc(append({ data: Array.from({ length: 9 }, () => record(1n, '')) }))
      const election = f.elect()
      const request = f.outputs(election).find(({ to, message }) => to === 'b' && message.type === 'append').message
      const error = { type: 'err', cid: request.cid, term: 2n,
        code: Err.REPL_BACKTRACK, message: 'missing predecessor', sqlCode: null }
      if (hint !== undefined) { error.logSeq = hint }
      const reply = f.rpc(error)
      const retry = f.outputs(reply).find(({ to, message }) => to === 'b' && message.type === 'append').message
      t.equal(retry.seqP, expected, `hint ${String(hint)}`)
      t.equal(f.proc.engine.replication.get('b').matchIndex, -1n, 'hint does not establish replicated history')
    } finally { f.close() }
  }
  const f = fixture()
  try {
    f.rpc(append({ data: Array.from({ length: 9 }, () => record(1n, '')) }))
    const election = f.elect()
    const request = f.outputs(election).find(({ to, message }) => to === 'b' && message.type === 'append').message
    const reply = f.rpc({ type: 'err', cid: request.cid, term: 1n,
      code: Err.REPL_BACKTRACK, message: 'old rejection', logSeq: -1n })
    t.notOk(f.outputs(reply).some(({ message }) => message.type === 'append'), 'stale error keeps normal delayed retry')
    t.equal(f.proc.engine.replication.get('b').nextIndex, 9n, 'stale hint cannot lower position')
  } finally { f.close() }
  t.end()
})

test('Raft denied higher-term vote preserves the existing election deadline', (t) => {
  const f = fixture()
  try {
    f.rpc(append({ term: 5n, data: [record(5n, 'retained')] }))
    const before = f.proc.executor.timers.get(f.proc.engine.electionTimer).due
    const denied = f.rpc({ type: 'vote_request', term: 6n, termP: 0n, seqP: 0n }, 'c', before - 1)
    const vote = f.outputs(denied).find(({ message }) => message.type === 'vote').message
    t.notOk(vote.voteGranted)
    t.equal(f.proc.engine.term, 6n, 'higher election term is persisted')
    t.equal(f.proc.executor.timers.get(f.proc.engine.electionTimer).due, before,
      'denial does not grant a new election delay')
    const expired = f.input('tick', { timems: before })
    t.equal(f.proc.engine.term, 7n)
    t.equal(f.proc.engine.state, 'candidate')
    t.ok(f.outputs(expired).some(({ message }) => message.type === 'vote_request'),
      'original deadline starts the next election')
  } finally { f.close() }
  t.end()
})

test('RaftEngine constructor rejects missing applied entry with MONSTER_CORRUPT', (t) => {
  const log = { seq: -1n, begin: -1n, elec: { term: 0n, votedFor: null }, get: () => null }
  const store = { log, load: () => ({ applied_seq: 0n }) }
  t.throws(() => new RaftEngine({
    id: 'a', nodes: ['a', 'b', 'c'], store, executor: new Executor(),
    random: new Random(Buffer.alloc(16, 1)), output: () => {}, queueLocalEvent: () => {},
  }), (err) => err instanceof Err.ErrorWithCode && err.code === Err.MONSTER_CORRUPT,
    'missing applied log entry throws MONSTER_CORRUPT instead of TypeError')
  t.end()
})

test('RaftEngine request always generates a fresh CID rather than reusing message.cid', (t) => {
  const log = { seq: -1n, begin: -1n, elec: { term: 0n, votedFor: null }, get: () => null }
  const store = { log, load: () => ({ applied_seq: -1n }) }
  const sent = []
  const executor = new Executor()
  const engine = new RaftEngine({
    id: 'a', nodes: ['a', 'b', 'c'], store, executor,
    random: new Random(Buffer.alloc(16, 1)),
    output: (to, message) => sent.push({ to, message }),
    queueLocalEvent: () => {},
  })
  const callerCid = rpcId('caller-supplied')
  let firstCid, secondCid
  executor.run(0, () => {
    firstCid = engine.request('b', { type: 'append', cid: callerCid }, 100, () => {})
    secondCid = engine.request('b', { type: 'append', cid: callerCid }, 100, () => {})
  })
  t.notEqual(firstCid, callerCid, 'first request ignores caller-supplied message.cid')
  t.notEqual(secondCid, callerCid, 'second request ignores caller-supplied message.cid')
  t.notEqual(firstCid, secondCid, 'requests receive distinct generated CIDs')
  t.equal(engine.requests.size, 2, 'both requests remain tracked independently')
  t.equal(sent[0].message.cid, firstCid)
  t.equal(sent[1].message.cid, secondCid)
  t.end()
})

test('Raft vote_request rejects mismatched empty-log sentinels without advancing term', (t) => {
  const f = fixture()
  try {
    const before = stateDigest(f.state())
    for (const fields of [
      { term: 10n, termP: 10n, seqP: -1n },
      { term: 10n, termP: -1n, seqP: 0n },
    ]) {
      const reply = f.rpc({ type: 'vote_request', ...fields }, 'b')
      const vote = f.outputs(reply).find(({ message }) => message.type === 'vote')?.message
      t.equal(vote.voteGranted, false, `rejected ${fields.termP}/${fields.seqP}`)
      t.equal(vote.term, 0n, 'term stays unchanged')
      t.equal(vote.termP, -1n)
      t.equal(vote.seqP, -1n)
      t.equal(f.proc.engine.term, 0n)
      t.ok(stateDigest(f.state()).equals(before), 'durable state stays unchanged')
    }
  } finally { f.close() }
  t.end()
})

test('Raft higher-term vote reply preserves election deadline for non-leaders', (t) => {
  const f = fixture()
  try {
    const before = f.proc.executor.timers.get(f.proc.engine.electionTimer).due
    f.rpc({ type: 'vote', term: 6n, termP: -1n, seqP: -1n, voteGranted: false }, 'c', before - 1)
    t.equal(f.proc.engine.term, 6n, 'higher term is persisted')
    t.equal(f.proc.executor.timers.get(f.proc.engine.electionTimer).due, before,
      'follower keeps existing election deadline')
    const expired = f.input('tick', { timems: before })
    t.equal(f.proc.engine.term, 7n)
    t.equal(f.proc.engine.state, 'candidate')
    t.ok(f.outputs(expired).some(({ message }) => message.type === 'vote_request'),
      'original deadline still starts election')
  } finally { f.close() }
  t.end()
})

test('Raft replicate throws LOG_CORRUPT when log rows for a page are missing', (t) => {
  const f = fixture().leader()
  try {
    const engine = f.proc.engine
    const state = engine.replication.get('b')
    state.nextIndex = 0n
    state.cid = null
    state.retryTimer = null
    const origSizes = engine.log.sizes.bind(engine.log)
    engine.log.sizes = () => []
    t.throws(() => engine.replicate(state),
      (err) => err instanceof Err.ErrorWithCode && err.code === Err.LOG_CORRUPT,
      'empty sizes throws LOG_CORRUPT instead of ARGUMENT_ILLEGAL')
    engine.log.sizes = origSizes
    engine.log.iter = () => [][Symbol.iterator]()
    t.throws(() => engine.replicate(state),
      (err) => err instanceof Err.ErrorWithCode && err.code === Err.LOG_CORRUPT,
      'empty iter throws LOG_CORRUPT instead of sending empty data')
  } finally { f.close() }
  t.end()
})

test('Raft append rejects data entries whose term exceeds message term', (t) => {
  const f = fixture()
  try {
    const before = stateDigest(f.state())
    const cid = 42n
    const reply = f.rpc(append({ cid, term: 2n, data: [record(3n, 'future')] }))
    t.equal(response(f, reply, cid).code, Err.RPC_ILLEGAL, 'rejects entry term > message term')
    t.equal(f.proc.engine.term, 0n, 'term stays unchanged')
    t.equal(f.proc.log.seq, -1n, 'entry is not appended')
    t.ok(stateDigest(f.state()).equals(before), 'durable state stays unchanged')
  } finally { f.close() }
  t.end()
})

test('Raft checkCommit sends one-way Commit and caps cancelled-follower heartbeats', (t) => {
  const f = fixture().leader()
  try {
    const engine = f.proc.engine
    const term = engine.term
    // Leader setup committed seq 0 via b: non-cancelled followers receive one-way Commit (0 heartbeats).
    t.equal(engine.replication.get('b').heartbeatCids.size, 0, 'normal follower receives Commit instead of heartbeat')
    t.equal(engine.replication.get('c').heartbeatCids.size, 0, 'offline follower receives no commit heartbeat')

    // Commit another entry via b: both non-cancelled followers receive Commit without ACK tracking.
    let seq
    f.proc.executor.enqueue(() => { seq = engine.appendEntry(Buffer.alloc(0), () => {}) })
    let page = f.outputs(f.input('tick')).find(({ to, message }) => to === 'b' && message.type === 'append' && message.data).message
    let committed = f.rpc({ type: 'ack', cid: page.cid, term, seq: page.seqP + 1n }, 'b')
    const commitB = f.outputs(committed).filter(({ to, message }) => to === 'b' && message.type === 'commit')
    const commitC = f.outputs(committed).filter(({ to, message }) => to === 'c' && message.type === 'commit')
    t.equal(commitB.length, 1, 'healthy b receives one-way commit')
    t.equal(commitB[0].message.seq, seq)
    t.equal(commitB[0].message.term, term)
    t.equal(commitC.length, 1, 'c receives one-way commit')
    t.equal(engine.replication.get('b').heartbeatCids.size, 0)

    // Make c live and cancel c's replication with REPL_FORGOT, then commit 6 entries via b:
    // live cancelled c is capped at 4 in-flight commit heartbeats.
    const cInit = engine.replication.get('c')
    f.rpc({ type: 'ack', cid: cInit.cid, term, seq: 0n }, 'c')
    const cPage = f.outputs(f.input('tick')).find(({ to, message }) => to === 'c' && message.type === 'append' && message.data)?.message
      ?? { cid: engine.replication.get('c').cid }
    f.rpc({ type: 'err', cid: cPage.cid, term, code: Err.REPL_FORGOT, message: 'pruned' }, 'c')
    t.equal(engine.replication.get('c').cancelled, true)
    let cHeartbeats = 0
    for (let i = 0; i < 6; i++) {
      f.proc.executor.enqueue(() => { seq = engine.appendEntry(Buffer.alloc(0), () => {}) })
      page = f.outputs(f.input('tick')).find(({ to, message }) => to === 'b' && message.type === 'append' && message.data).message
      committed = f.rpc({ type: 'ack', cid: page.cid, term, seq: page.seqP + 1n }, 'b')
      const hbC = f.outputs(committed).filter(({ to, message }) => to === 'c' && message.type === 'append' && !message.data)
      cHeartbeats += hbC.length
    }
    t.equal(cHeartbeats, 4, 'live cancelled silent c is capped at 4 commit heartbeats')
    t.equal(engine.replication.get('c').heartbeatCids.size, 4)
    // Periodic heartbeat still probes c even at the commit-heartbeat cap.
    const periodic = f.input('tick', { timems: f.proc.executor.timems + Math.ceil(engine.opts.electionTimeout * 0.3) })
    const periodicC = f.outputs(periodic).filter(({ to, message }) => to === 'c' && message.type === 'append' && !message.data)
    t.equal(periodicC.length, 1, 'periodic heartbeat still probes c')
    t.equal(engine.replication.get('c').heartbeatCids.size, 5)
  } finally { f.close() }
  t.end()
})

test('Raft one-way Commit advances follower commit without ACK and ignores stale/invalid hints', (t) => {
  const f = fixture()
  try {
    const stored = f.rpc(append({ cid: 1n, term: 1n, commitSeq: -1n, data: [record(1n, '')] }), 'b')
    t.equal(response(f, stored, 1n).type, 'ack')
    t.equal(f.proc.engine.commitSeq, -1n)
    for (const [from, msg] of [
      ['c', { type: 'commit', term: 1n, seq: 0n }],
      ['b', { type: 'commit', term: 2n, seq: 0n }],
      ['b', { type: 'commit', term: 1n, seq: 1n }],
    ]) {
      const ignored = f.rpc(msg, from)
      t.equal(f.outputs(ignored).length, 0)
      t.equal(f.proc.engine.commitSeq, -1n)
    }
    const committed = f.rpc({ type: 'commit', term: 1n, seq: 0n }, 'b')
    t.equal(f.proc.engine.commitSeq, 0n)
    t.notOk(f.outputs(committed).some(({ to }) => to === 'b'), 'one-way commit sends no reply to leader')
    t.ok(f.outputs(committed).some(({ to, message }) => to === 'apply' && message.seq === 0n),
      'one-way commit schedules Apply')
  } finally { f.close() }
  t.end()
})
