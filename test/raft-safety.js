import { rpcId, attemptId } from './fixtures/rpc-id.js'
import test from 'tape'
import { DatabaseSync } from 'node:sqlite'
import { pack } from 'msgpackr'
import { protocol, append, record, cmd, messages, outputs } from './fixtures/protocol.js'
import { copyDb1Into, readState, stateDigest } from '../src/storage.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'

const max = 9_223_372_036_854_775_807n
const reply = (r, cid=1n) => outputs(r).find(({ message }) => message.cid === cid)?.message
const page = (r, to='b') => messages(r, 'append', to).find((msg) => msg.data)
const ack = (f, msg, from='b') => f.rpc({ type: 'ack', term: msg.term, cid: msg.cid, seq: msg.seqP + 1n }, from)

test('votes are durable before publication and survive restart', (t) => {
  const f = protocol()
  try {
    let observed = 0
    f.onSend = (proc, r) => {
      if (proc.role !== 'procA') return
      for (const msg of messages(r, 'vote')) {
        if (!msg.voteGranted) continue
        const saved = f.state().election
        t.equal(saved.term, msg.term)
        t.equal(saved.votedFor, 'b', 'durable vote precedes grant')
        observed++
      }
    }
    const vote = { type: 'vote_request', term: 1n, termP: -1n, seqP: -1n }
    t.ok(messages(f.rpc(vote), 'vote')[0].voteGranted)
    t.notOk(messages(f.rpc(vote, 'c'), 'vote')[0].voteGranted, 'competing candidate denied')
    t.ok(messages(f.rpc(vote), 'vote')[0].voteGranted, 'duplicate grant remains the same vote')
    f.reopen()
    t.equal(f.proc.engine.votedFor, 'b')
    t.notOk(messages(f.rpc(vote, 'c'), 'vote')[0].voteGranted, 'restart cannot grant second vote')
    t.equal(observed, 2)
    f.onSend = (proc, r) => {
      if (proc.role === 'procA' && messages(r, 'vote_request').length) {
        t.equal(f.state().election.votedFor, 'a', 'self vote is durable before requests')
        t.equal(f.state().election.term, f.proc.engine.term)
      }
    }
    f.elect()
  } finally { f.close() }
  t.end()
})

test('log freshness, unique votes, and configured quorum govern elections', (t) => {
  for (const [termP, seqP, granted] of [[1n, 9n, false], [2n, 0n, false], [2n, 1n, true], [3n, 0n, true]]) {
    const f = protocol()
    try {
      f.rpc(append({ term: 2n, data: [record(2n), record(2n)] }))
      const r = f.rpc({ type: 'vote_request', term: 4n, termP, seqP }, 'c')
      t.equal(messages(r, 'vote')[0].voteGranted, granted, `${termP}/${seqP} log freshness`)
    } finally { f.close() }
  }
  const f = protocol({ quorum: 4 }, ['a', 'b', 'c', 'd', 'e'])
  try {
    const election = f.tick(1000)
    const { term, termP, seqP } = messages(election, 'vote_request', 'b')[0]
    for (const from of ['b', 'b', 'c']) f.rpc({ type: 'vote', term, termP, seqP, voteGranted: true }, from)
    t.equal(f.proc.engine.state, 'candidate', 'self plus two unique peers cannot satisfy quorum four')
    f.rpc({ type: 'vote', term, termP, seqP, voteGranted: true }, 'd')
    t.equal(f.proc.engine.state, 'leader')
  } finally { f.close() }
  t.end()
})

test('a returning stale candidate cannot win votes from a more recent log', (t) => {
  const a = protocol().setup()
  const b = protocol({}, ['a', 'b', 'c'], 'b').setup()
  try {
    b.rpc(append({ seqP: 0n, termP: 1n, data: [record(1n), record(1n)] }), 'c')
    a.reopen()
    const election = a.tick(a.proc.executor.timers.get(a.proc.engine.electionTimer).due)
    const request = messages(election, 'vote_request', 'b')[0]
    const denied = messages(b.rpc(request, 'a'), 'vote', 'a')[0]
    t.equal(denied.voteGranted, false)
    a.rpc(denied, 'b')
    t.equal(a.proc.engine.state, 'candidate', 'higher election term cannot compensate for stale history')
    const fresh = b.tick(b.proc.executor.timers.get(b.proc.engine.electionTimer).due)
    const grant = messages(a.rpc(messages(fresh, 'vote_request', 'a')[0], 'b'), 'vote', 'b')[0]
    t.equal(grant.voteGranted, true)
    b.rpc(grant, 'a')
    t.equal(b.proc.engine.state, 'leader', 'the up-to-date candidate can establish leadership')
    t.equal(a.proc.engine.state, 'follower')
  } finally { a.close(); b.close() }
  t.end()
})

test('vote replies echo the requested log even when the grant is denied', (t) => {
  const f = protocol().setup()
  try {
    for (const [from, term, termP, seqP, granted] of [
      ['b', 4n, 2n, 9n, true], ['c', 4n, 3n, 11n, false], ['b', 3n, 1n, 0n, false],
    ]) {
      const vote = messages(f.rpc({ type: 'vote_request', term, termP, seqP }, from), 'vote', from)[0]
      t.equal(vote.voteGranted, granted)
      t.equal(vote.termP, termP, 'echoes candidate last-log term, not the voter log')
      t.equal(vote.seqP, seqP, 'echoes candidate last-log sequence, not the voter log')
      t.equal(vote.term, 4n, 'reply term remains the voter current term')
    }
  } finally { f.close() }
  t.end()
})

test('candidates count grants only when both log coordinates match', (t) => {
  const f = protocol({}, ['a', 'b', 'c', 'd', 'e']).setup()
  try {
    const election = f.tick(f.proc.executor.timers.get(f.proc.engine.electionTimer).due)
    const { term, termP, seqP } = messages(election, 'vote_request', 'b')[0]
    const grant = { type: 'vote', term, termP, seqP, voteGranted: true }
    f.rpc({ ...grant, termP: termP - 1n }, 'b')
    f.rpc({ ...grant, seqP: seqP + 1n }, 'c')
    t.deepEqual([...f.proc.engine.votes], ['a'], 'neither partial coordinate match counts')
    t.equal(f.proc.engine.state, 'candidate')
    f.rpc(grant, 'b')
    t.equal(f.proc.engine.state, 'candidate', 'two fresh votes are still short of quorum')
    f.rpc(grant, 'c')
    t.equal(f.proc.engine.state, 'leader', 'three fresh matching grants elect the candidate')
  } finally { f.close() }
  t.end()
})

test('a valid higher-term vote still advances term before checking echoed log coordinates', (t) => {
  for (const voteGranted of [false, true]) {
    const f = protocol().setup()
    try {
      const election = f.tick(f.proc.executor.timers.get(f.proc.engine.electionTimer).due)
      const request = messages(election, 'vote_request', 'b')[0]
      f.rpc({ type: 'vote', term: request.term + 1n,
        termP: -1n, seqP: -1n, voteGranted }, 'b')
      t.equal(f.proc.engine.state, 'follower')
      t.equal(f.proc.engine.term, request.term + 1n, 'valid higher term is observed despite stale echoes')
      t.equal(f.state().election.term, request.term + 1n, 'new term is durable')
      t.equal(f.state().election.votedFor, null, 'the old campaign vote is cleared')
    } finally { f.close() }
  }
  t.end()
})

test('successive donor DB1 replacements cannot revive a delayed grant when a numeric election term repeats', (t) => {
  const nodes = ['a', 'b', 'c', 'd', 'e']
  const a = protocol({}, nodes, 'a').setup()
  const b = protocol({}, nodes, 'b').setup()
  const c = protocol({}, nodes, 'c').leader()
  try {
    const election = a.tick(a.proc.executor.timers.get(a.proc.engine.electionTimer).due)
    const oldRequest = messages(election, 'vote_request', 'b')[0]
    const delayed = messages(b.rpc(oldRequest, 'a'), 'vote', 'a')[0]
    t.ok(delayed.voteGranted, 'B grants the earlier unsuccessful election')
    t.equal(oldRequest.term, 2n)
    t.equal(oldRequest.seqP, 0n)
    a.stop()

    // C still has the original term-1 leadership. C, D and E commit a new
    // repair boundary after A stops, without counting A or B in that quorum.
    for (const from of ['d', 'e']) {
      const state = c.proc.engine.replication.get(from)
      c.rpc({ type: 'ack', cid: state.cid, term: 1n, seq: 0n }, from)
    }
    const boundary = (target) => {
      const entry = pack({ type: 'repair_begin', repairPages: 256,
        session: { target, attempt: attemptId(`copy-${target}`), leader: 'c', term: 1n } })
      for (const proc of c.procs) { proc.executor.enqueue(() => proc.engine.appendEntry(entry, () => {})) }
      const proposed = c.tick(c.proc.executor.timems)
      let committed
      for (const from of ['d', 'e']) { committed = ack(c, page(proposed, from), from) }
      const pin = messages(committed, 'repair_db2_pin', 'apply')[0]
      c.input('repair_db2_pin_result', { frame: wire.encodeFrame({
        type: 'ack', cid: pin.cid, session: pin.session,
        receipt: c.proc.engine.lastReceipt, pageCount: Number(c.db2.prepare('PRAGMA page_count').get().page_count),
        pageSize: 4096, autoVacuum: 0,
      }) })
      return entry
    }
    const replace = (target) => {
      const reader = new DatabaseSync(c.paths.procA, { readBigInts: true, readOnly: true })
      try {
        reader.exec('BEGIN')
        const donorDigest = stateDigest(readState(reader))
        for (const role of ['procA', 'procB']) {
          const dest = new DatabaseSync(target.paths[role], { readBigInts: true })
          try {
            dest.exec('PRAGMA synchronous=FULL; BEGIN IMMEDIATE')
            copyDb1Into(dest, reader, donorDigest)
            dest.exec('COMMIT')
          } finally { dest.close() }
        }
      } finally { reader.close() }
      target.open()
    }
    boundary('a')
    t.equal(c.proc.engine.commitSeq, 1n, 'C/D/E commit the first fresh repair boundary')
    t.equal(c.proc.engine.appliedSeq, 1n)
    replace(a)
    t.equal(a.proc.engine.term, 1n, 'installed donor election state lowers the previously stored term')
    t.equal(a.proc.engine.votedFor, 'c', 'the donor vote is installed along with its log')

    // B later undergoes its own repair. Its earlier grant to A is also erased,
    // while the held network reply from that first campaign still exists.
    b.stop()
    const second = boundary('b')
    t.equal(c.proc.engine.commitSeq, 2n, 'C/D/E commit another boundary after B stops')
    replace(b)
    t.equal(b.proc.engine.term, 1n, 'the old voter also returns to the lower donor term')
    t.equal(b.proc.engine.votedFor, 'c')
    a.rpc(append({ seqP: 1n, termP: 1n, data: [record(1n, second)], commitSeq: 2n }), 'c')
    t.equal(a.proc.engine.appliedSeq, 2n, 'the first repaired node catches up through the second boundary')
    const retry = a.tick(a.proc.executor.timers.get(a.proc.engine.electionTimer).due)
    const freshRequest = messages(retry, 'vote_request', 'b')[0]
    t.equal(freshRequest.term, oldRequest.term, 'the numeric election term repeats')
    t.equal(freshRequest.termP, oldRequest.termP, 'the last-log term alone cannot distinguish the campaigns')
    t.equal(freshRequest.seqP, 2n, 'the committed repair boundaries change the echoed sequence')
    a.rpc(delayed, 'b')
    t.deepEqual([...a.proc.engine.votes], ['a'], 'the delayed old grant cannot join the new election')
    for (const voter of [b, c]) {
      const grant = messages(voter.rpc(freshRequest, 'a'), 'vote', 'a')[0]
      t.ok(grant.voteGranted, `${voter.id} can grant the new up-to-date request`)
      a.rpc(grant, voter.id)
    }
    t.equal(a.proc.engine.state, 'leader', 'a fresh majority can elect the repaired candidate normally')
  } finally { a.close(); b.close(); c.close() }
  t.end()
})

test('election SQL failures release no vote or election output', (t) => {
  for (const action of ['self', 'grant', 'higher append']) {
    const f = protocol()
    try {
      const before = stateDigest(f.state())
      for (const proc of f.procs) proc.db.exec(`
        CREATE TRIGGER reject_vote BEFORE UPDATE ON raft_election
        BEGIN SELECT RAISE(ABORT, 'vote write failed'); END
      `)
      const r = action === 'self' ? f.tick(1000) : action === 'grant'
        ? f.rpc({ type: 'vote_request', term: 5n, termP: -1n, seqP: -1n })
        : f.rpc(append({ term: 5n, data: [record(5n)] }))
      t.equal(r, undefined, `${action} sends no completion`)
      t.ok(stateDigest(f.state()).equals(before), 'election/log state rolls back')
      t.match(f.diagnostics.find(({ type }) => type === 'error').error.message, /vote write failed/)
    } finally { f.close() }
  }
  t.end()
})

test('old-term pages cannot commit until a current-term entry reaches quorum', (t) => {
  const f = protocol({ rpcMax: 1 })
  try {
    f.rpc(append({ data: [record(), record(), record()] }))
    const election = f.elect()
    const first = page(election)
    let r = f.rpc({ type: 'err', cid: first.cid, term: first.term,
      code: Err.REPL_BACKTRACK, message: 'empty', logSeq: -1n })
    f.input('append', { clientId: rpcId('queued'), items: [Buffer.from('later')] })
    for (let i = 0; i < 3; i++) {
      r = ack(f, page(r))
      t.equal(f.proc.engine.commitSeq, -1n, 'old-term replica count does not commit')
      t.equal(f.proc.engine.leaderCommand, null, 'queued command waits for election commitment')
    }
    r = ack(f, page(r))
    t.equal(f.proc.engine.commitSeq, 3n)
    const applied = f.complete(messages(r, 'execute', 'apply')[0])
    t.equal(f.proc.engine.leaderCommand.cmdSeq, 4n, 'command follows setup and committed election no-op')
    t.ok(page(applied))
  } finally { f.close() }
  t.end()
})

test('election no-op retries stay with their term and stop after commitment', (t) => {
  for (const pending of [false, true]) {
    for (const finish of ['commit', 'stepdown', 'retry']) {
      const f = protocol({ electionTimeout: 1000, appendTimeout: 60 })
      try {
        if (pending) {
          f.setup()
          const r = f.rpc(append({ seqP: 0n, termP: 1n, data: [record(1n, cmd())], commitSeq: 1n }))
          f.complete(messages(r, 'execute', 'apply')[0], [[0, 'ok']])
        }
        const r = f.elect()
        const head = f.proc.log.seq
        const now = f.proc.executor.timems
        if (finish === 'commit') ack(f, page(r))
        f.tick(now + 60)
        if (finish === 'stepdown') f.rpc(append({ term: f.proc.engine.term + 1n }))
        f.tick(now + 161)
        t.equal(f.proc.log.seq, finish === 'retry' ? head + 1n : head,
          `${pending ? 'pending CMD: ' : ''}${finish}`)
        if (pending) t.equal(f.proc.engine.pendingCommand.cmdSeq, 1n, 'no-op cannot replace pending CMD')
      } finally { f.close() }
    }
  }
  t.end()
})

test('duplicate pages preserve suffixes and commit only verified history', (t) => {
  const f = protocol().setup()
  try {
    const original = [record(), record(2n), record(2n)]
    f.rpc(append({ term: 3n, seqP: 0n, termP: 1n, data: original }))
    const before = f.rows()
    t.equal(reply(f.rpc(append({ term: 3n, seqP: 0n, termP: 1n, data: original }))).type, 'ack')
    t.deepEqual(f.rows(), before, 'fully duplicated suffix remains intact')
    f.rpc(append({ term: 3n, seqP: 0n, termP: 1n, data: original.slice(0, 1), commitSeq: 3n }))
    t.deepEqual(f.rows(), before, 'short duplicate does not truncate remaining history')
    t.equal(f.proc.engine.commitSeq, 1n, 'duplicate commit limited to verified page')
    f.rpc(append({ term: 3n, seqP: 1n, termP: 1n, commitSeq: 3n }))
    t.equal(f.proc.engine.commitSeq, 1n, 'nonmatching-head heartbeat cannot commit suffix')
    f.rpc(append({ term: 3n, seqP: 1n, termP: 1n, data: [record(3n), record(3n)], commitSeq: 3n }))
    t.equal(f.proc.engine.appliedSeq, 3n)
    f.rpc(append({ term: 3n, seqP: 3n, termP: 3n, commitSeq: 100n }))
    t.equal(f.proc.engine.commitSeq, 3n, 'matching heartbeat capped at predecessor')
  } finally { f.close() }
  t.end()
})

test('replacement append failure rolls back trim and election together', (t) => {
  const f = protocol().setup()
  try {
    f.rpc(append({ seqP: 0n, termP: 1n, data: [record(), record()] }))
    const before = f.rows()
    for (const proc of f.procs) proc.db.exec(`
      CREATE TRIGGER reject_replace BEFORE INSERT ON raft_log WHEN NEW.term = 2
      BEGIN SELECT RAISE(ABORT, 'replacement failed'); END
    `)
    t.equal(f.rpc(append({ term: 2n, seqP: 0n, termP: 1n, data: [record(2n)] })), undefined)
    t.deepEqual(f.rows(), before, 'trim is rolled back with replacement')
    t.equal(f.state().election.term, 1n, 'higher election term also rolls back')
    f.reopen()
    t.deepEqual(f.rows(), before, 'reopening preserves the previous suffix')
  } finally { f.close() }
  t.end()
})

test('Raft read failures abort replication, commitment, and application inputs', (t) => {
  for (const stage of ['predecessor', 'commit', 'apply']) {
    const f = protocol().leader()
    try {
      const before = stateDigest(f.state())
      const request = f.input('append', { clientId: rpcId('command'), items: [Buffer.from('one')] })
      for (const proc of f.procs) {
        if (stage === 'commit') {
          const termAt = proc.log.termAt.bind(proc.log)
          let reads = 0
          proc.log.termAt = (...args) => {
            if (++reads === 1) throw new Error(`${stage} read failed`)
            return termAt(...args)
          }
        } else if (stage === 'predecessor') {
          const sizes = proc.log.sizes.bind(proc.log)
          let reads = 0
          proc.log.sizes = (...args) => {
            if (++reads === 1) throw new Error(`${stage} read failed`)
            return sizes(...args)
          }
        } else {
          const get = proc.log._statements.get.get.bind(proc.log._statements.get)
          let reads = 0
          proc.log._statements.get.get = (...args) => {
            if (++reads === 1) throw new Error(`${stage} read failed`)
            return get(...args)
          }
        }
      }
      const r = stage === 'predecessor'
        ? f.rpc({ type: 'err', term: f.proc.engine.term, cid: page(request).cid,
          code: Err.REPL_BACKTRACK, message: 'retry', logSeq: 0n })
        : ack(f, page(request))
      t.equal(r, undefined, stage)
      t.ok(f.diagnostics.some(({ error }) => error.message.includes(`${stage} read failed`)))
      t.equal(f.state().meta.applied_seq, 0n, 'no successful checkpoint escapes')
      f.reopen()
      t.equal(f.proc.engine.appliedSeq, 0n)
      t.notOk(stateDigest(f.state()).equals(before), 'durable uncommitted command remains available')
    } finally { f.close() }
  }
  t.end()
})

test('genesis retry is attempted once and explicit rejection cancels it', (t) => {
  const f = protocol()
  try {
    f.rpc(append({ data: [record(), record()] }))
    const first = page(f.elect())
    const r = f.rpc({ type: 'err', cid: first.cid, term: first.term,
      code: Err.REPL_BACKTRACK, message: 'missing', logSeq: -1n })
    const root = page(r)
    t.equal(root.seqP, -1n)
    t.deepEqual(f.diagnostics.map(({ role, type, error }) => [role, type, error.code]),
      f.procs.map(({ role }) => [role, 'warn', Err.REPL_BACKTRACK]),
      'each Proc warns about ordinary backtracking before retrying')
    const rejected = f.rpc({ type: 'err', cid: root.cid, term: root.term,
      code: Err.REPL_BACKTRACK, message: 'genesis rejected', logSeq: -1n })
    t.equal(page(rejected), undefined)
    t.ok(f.proc.engine.replication.get('b').cancelled)
    t.equal(f.proc.engine.replication.get('b').matchIndex, -1n)
    t.ok(f.diagnostics.some(({ error }) => error.code === Err.RAFT_ILLEGAL))
  } finally { f.close() }
  t.end()
})

test('replication validation covers overflow, later bad records, and unrelated traffic', (t) => {
  const f = protocol().setup()
  try {
    const before = stateDigest(f.state())
    for (const fields of [
      { seqP: max, data: [record()] }, { seqP: -2n }, { seqP: 0 }, { termP: max + 1n },
      { termP: -2n }, { commitSeq: max + 1n }, { data: [record(), record(-1n)] },
      { data: [record(), { term: 1n, entry: 'text' }] }, { data: [] },
    ]) {
      const r = f.rpc(append({ term: 10n, ...fields }))
      t.equal(reply(r).code, Err.RPC_ILLEGAL)
      t.ok(stateDigest(f.state()).equals(before))
    }
    for (const from of ['unknown', 'a']) {
      const other = protocol().setup()
      try {
        const saved = stateDigest(other.state())
        const beforeWarnings = other.diagnostics.length
        other.rpc(append({ term: 50n, data: [record(50n)] }), from)
        t.ok(stateDigest(other.state()).equals(saved), `${from} cannot change durable state`)
        t.ok(other.procs.every(proc => proc.isOpen), 'an invalid remote sender leaves the Procs running')
        t.deepEqual(other.diagnostics.slice(beforeWarnings).map(({ role, type, error }) => [role, type, error.code]),
          other.procs.map(({ role }) => [role, 'warn', Err.RPC_ILLEGAL]),
          'each Proc reports the invalid sender')
      } finally { other.close() }
    }
    for (const message of [
      { type: 'ack', cid: 91n, term: 50n, seq: 1n },
      { type: 'err', cid: 92n, term: 50n, message: 'error' },
      { type: 'vote', term: 50n, voteGranted: 'yes' },
      { type: 'vote_request', term: '50', termP: 0n, seqP: 0n },
    ]) {
      f.rpc(message)
      t.ok(stateDigest(f.state()).equals(before), 'invalid/unrelated response cannot advance term')
    }
    const r = f.rpc(append({ term: max, seqP: 0n, termP: 1n, data: [record(max)] }))
    t.equal(reply(r).type, 'ack', 'maximum term is valid')
    t.equal(f.proc.log.term, max)
  } finally { f.close() }
  t.end()
})
