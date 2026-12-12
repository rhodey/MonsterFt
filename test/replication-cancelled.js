import test from 'tape'
import { protocol, append, record, messages, outputs } from './fixtures/protocol.js'
import { stateDigest } from '../src/storage.js'
import * as Err from '../src/error.js'

const page = (reply, to='b') => messages(reply, 'append', to).find((msg) => msg.data)
const heartbeat = (reply, to='b') => messages(reply, 'append', to).find((msg) => !msg.data)
test('cancellation heartbeats reject stale terms and malformed messages before leader adoption', (t) => {
  const f = protocol().setup()
  try {
    const before = stateDigest(f.state())
    const election = f.proc.engine.electionTimer
    for (const [from, fields, code] of [
      ['b', { term: 0n, replCancelled: true }, Err.TERM_DIFF],
      ...[undefined, null, 1, 'true'].map((replCancelled) =>
        ['b', { term: 9n, replCancelled }, Err.RPC_ILLEGAL]),
      ['b', { term: 9n, replCancelled: true, data: [record()] }, Err.RPC_ILLEGAL],
    ]) {
      const reply = f.rpc(append(fields), from)
      t.equal(messages(reply, 'err', from)[0]?.code, code)
      t.equal(f.proc.engine.leader, 'b', 'rejected notification preserves the accepted leader')
      t.equal(f.proc.engine.electionTimer, election, 'rejection does not refresh the election timer')
      t.ok(stateDigest(f.state()).equals(before), 'rejected notification changes no durable state')
      t.ok(f.procs.every((proc) => !proc._fenced), 'rejected notification leaves owners active')
    }
    const reply = f.rpc(append({ term: 2n, replCancelled: true }), 'c')
    t.equal(f.proc.engine.term, 2n, 'a newer term can establish a new leader')
    t.equal(f.proc.engine.leader, 'c')
    t.equal(f.state().meta.repair_state, BigInt(Err.REPAIR_NO_REPL))
    t.equal(outputs(reply).at(-1).message.code, Err.REPAIR_NO_REPL, 'accepted cancellation emits the gated fence')
    t.equal(messages(reply, 'execute').length, 0, 'cancelled replication schedules no Apply work')
  } finally { f.close() }
  t.end()
})

test('same-term cancellation follows ordinary leader adoption in every Raft state', (t) => {
  for (const state of ['fresh follower', 'candidate', 'follower', 'leader']) {
    const f = protocol()
    try {
      if (state === 'candidate') f.tick(f.proc.executor.timers.get(f.proc.engine.electionTimer).due)
      if (state === 'follower') f.setup()
      if (state === 'leader') f.leader()
      const term = f.proc.engine.term
      const reply = f.rpc(append({ term, replCancelled: true }), 'c')
      t.equal(f.proc.engine.state, 'follower', state)
      t.equal(f.proc.engine.leader, 'c')
      t.equal(f.proc.engine.term, term)
      t.equal(f.state().meta.repair_state, BigInt(Err.REPAIR_NO_REPL))
      t.equal(outputs(reply).at(-1).message.type, 'fence')
    } finally { f.close() }
  }
  t.end()
})

test('each follower heartbeat reports actual cancellation while ordinary retries remain active', (t) => {
  for (const terminal of [false, true]) {
    const f = protocol({ electionTimeout: 1000, appendTimeout: 500 })
    try {
      const elected = f.elect()
      const pending = page(elected)
      f.rpc({ type: 'err', cid: pending.cid, term: pending.term,
        code: terminal ? Err.REPL_FORGOT : Err.RPC_ILLEGAL, message: 'replication rejected',
      })
      const state = f.proc.engine.replication.get('b')
      t.equal(state.cancelled, terminal)
      t.equal(state.retryTimer !== null, !terminal, 'only an ordinary rejection schedules a retry')
      for (const proc of f.procs) proc.executor.enqueue(() => {
        for (const peer of proc.engine.replication.values()) proc.engine.heartbeatFollower(peer)
      })
      const reply = f.tick(f.proc.executor.timems)
      t.equal(heartbeat(reply, 'b').replCancelled, terminal, 'affected follower gets its own flag')
      t.equal(heartbeat(reply, 'c').replCancelled, false, 'another follower remains replicating')
      t.ok(f.procs.every((proc) => !proc._fenced), 'leader does not fence itself for a follower failure')
    } finally { f.close() }
  }
  t.end()
})

test('one lost page ACK can fence a caught-up follower after retention removes the retry predecessor', (t) => {
  const opts = { keepTarget: 2, keepTrigger: 5, electionTimeout: 1000, appendTimeout: 100 }
  const a = protocol(opts).leader()
  const b = protocol(opts, ['a', 'b', 'c'], 'b').setup()
  const c = protocol(opts, ['a', 'b', 'c'], 'c').setup()
  try {
    const initial = a.proc.engine.replication.get('c')
    a.rpc({ type: 'ack', cid: initial.cid, term: a.proc.engine.term, seq: 0n }, 'c')
    for (const proc of a.procs) proc.executor.enqueue(() =>
      proc.engine.appendEntries(Array.from({ length: 4 }, () => Buffer.alloc(0)), () => {}))
    const appended = a.tick(a.proc.executor.timems)
    const lost = page(appended, 'b')
    const delivered = b.rpc(lost, 'a')
    t.equal(messages(delivered, 'ack', 'a').length, 1, 'B received and acknowledged the whole page; this ACK is lost')
    const confirmed = c.rpc(page(appended, 'c'), 'a')
    const committed = a.rpc(messages(confirmed, 'ack', 'a')[0], 'c')
    b.rpc(messages(committed, 'commit', 'b')[0], 'a')
    c.rpc(messages(committed, 'commit', 'c')[0], 'a')
    t.equal(a.proc.engine.appliedSeq, 4n)
    t.equal(b.proc.engine.appliedSeq, 4n, 'heartbeat commits B through the identical head')
    t.equal(a.proc.log.begin, 3n)
    t.deepEqual(b.rows(), a.rows(), 'B has the same retained entries as the leader')
    t.deepEqual(c.rows(), a.rows())
    const state = a.proc.engine.replication.get('b')
    t.equal(state.nextIndex, 1n, 'lost ACK leaves the leader retrying from its older cursor')
    const timeout = a.proc.executor.timers.get(a.proc.engine.requests.get(lost.cid).timer).due
    a.tick(timeout)
    t.equal(state.cancelled, false, 'request timeout alone does not cancel replication')
    a.tick(a.proc.executor.timers.get(state.retryTimer).due)
    t.equal(state.cancelled, true, 'the retry discovers that its predecessor was pruned')
    t.ok(a.diagnostics.some(({ error }) => error.code === Err.REPL_FORGOT))
    const notified = a.tick(a.proc.executor.timers.get(a.proc.engine.heartbeatTimer).due)
    t.equal(heartbeat(notified, 'b').replCancelled, true)
    t.equal(heartbeat(notified, 'c').replCancelled, false)
    const before = b.rows()
    const fenced = b.rpc(heartbeat(notified, 'b'), 'a')
    t.equal(outputs(fenced).at(-1).message.code, Err.REPAIR_NO_REPL)
    t.equal(b.state().meta.repair_state, BigInt(Err.REPAIR_NO_REPL))
    t.deepEqual(b.rows(), before, 'the accepted policy fences even though B already has matching history')
    t.ok(b.procs.every((proc) => proc._fenced), 'all local owners commit and wait for Gate shutdown')
    t.equal(a.proc.engine.state, 'leader', 'healthy leader remains available')
  } finally { a.close(); b.close(); c.close() }
  t.end()
})
