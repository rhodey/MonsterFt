import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import { pack, unpack } from 'msgpackr'
import { protocol, append, record, cmd, messages, outputs } from './fixtures/protocol.js'
import { readDatabase } from '../src/storage.js'
import { readApply, readMeta } from '../src/utils.js'
import { encodeFrame, checksum } from '../src/wire.js'
import * as Err from '../src/error.js'

// Real Proc transactions and Raft messages, with deterministic delivery/time.
// Apply completion is supplied by the protocol fixture; no Gate or wall-clock
// timeout is needed to decide when the next surviving member starts an election.
function network(ids, deliver = () => true) {
  const members = new Map()
  const queue = []
  const sent = []
  const clients = []
  const stopped = []
  const collect = (from, reply) => {
    for (const output of outputs(reply)) {
      if (output.to === 'gate') { clients.push({ from, ...output.message }) }
      else {
        const item = { from, ...output }
        queue.push(item)
        if (output.to !== 'apply') { sent.push(item) }
      }
    }
  }
  const invoke = (id, run) => {
    const member = members.get(id)
    if (!member.proc.isOpen || member.proc._fenced) { return }
    const wasLeader = member.proc.engine.state === 'leader'
    const term = member.proc.engine.term
    const completions = new Map()
    member.onSend = (proc, reply) => completions.set(proc.role, reply)
    const reply = run(member)
    if (reply) {
      for (const [index, role] of ['procB', 'procC'].entries()) {
        const other = completions.get(role)
        if (other?.tickCount !== reply.tickCount || other.outputs.length !== reply.outputs.length ||
            reply.outputs.some((payload, i) =>
              !checksum(payload).subarray(index * 8, index * 8 + 8).equals(Buffer.from(other.outputs[i])))) {
          throw new Error('local completion agreement failed')
        }
      }
    }
    collect(id, reply)
    if (member.proc._fenced) { stopped.push({ id, wasLeader, term, reply }) }
    return reply
  }
  const step = () => {
    const item = queue.shift()
    if (!item) { return false }
    const { from, to, message } = item
    if (to === 'apply') {
      invoke(from, (member) => member.complete(message,
        message.items?.map(() => [0, from]) ?? [],
        Buffer.alloc(16, message.seq === 0n ? 0 : ids.indexOf(from) + 1)))
    } else if (deliver(item)) {
      invoke(to, (member) => member.rpc(message, from))
    }
    return true
  }
  const drain = (done = () => false) => {
    let count = 0
    while (!done() && step()) {
      if (++count > 10_000) { throw new Error('protocol network did not settle') }
    }
  }
  const close = () => { for (const member of members.values()) { member.close() } }
  try {
    for (const id of ids) { members.set(id, protocol({}, ids, id)) }
  } catch (error) { close(); throw error }
  return {
    members, queue, sent, clients, stopped, invoke, drain, close,
    elect(id) {
      invoke(id, (member) => member.tick(
        member.proc.executor.timers.get(member.proc.engine.electionTimer).due))
      drain()
    },
  }
}

for (const size of [3, 5]) {
  test(`${size}-member no-quorum shutdown reaches a majority through successor elections`, (t) => {
    const ids = ['a', 'b', 'c', 'd', 'e'].slice(0, size)
    const quorum = Math.floor(size / 2) + 1
    // The first leader reaches only the minimum SYNC quorum. Later leaders must
    // backtrack and copy the missing prefix to remaining members to commit.
    const lostCommits = []
    const n = network(ids, ({ from, to, message }) => {
      // Final outputs are preserved, but remote delivery is not required for
      // the local shutdown handshake or the successor-election progression.
      if ((message.type === 'append' && message.commitSeq >= 2n) ||
          (message.type === 'commit' && message.seq >= 2n)) {
        lostCommits.push({ from, to, message })
        return false
      }
      return !(from === 'a' && ids.indexOf(to) >= quorum && message.type === 'append' &&
        message.data?.some(({ entry }) => entry.length && unpack(entry).type === 'sync'))
    })
    try {
      n.elect('a')
      const first = n.members.get('a')
      t.equal(first.proc.engine.state, 'leader', 'real peer votes elect the first leader')
      // Followers whose seq-0 ACK arrived after quorum learn commitSeq on the next heartbeat.
      n.invoke('a', (member) => member.tick(
        member.proc.executor.timers.get(member.proc.engine.heartbeatTimer).due))
      n.drain()
      t.ok([...n.members.values()].every((member) => member.proc.engine.appliedSeq === 0n),
        'the election no-op/setup is committed and applied everywhere')

      n.invoke('a', (member) => member.input('append', {
        clientId: rpcId('different-outcomes'), items: [Buffer.from('one')],
      }))
      n.drain(() => first.proc.log.seq === 2n)
      const sync = unpack(first.rows().find((row) => row.seq === 2n).entry)
      t.equal(sync.type, 'sync')
      t.equal(sync.quorum, false, 'distinct application outcomes produce the no-quorum SYNC')
      t.equal(n.clients.find((reply) => reply.clientId === rpcId('different-outcomes'))?.code,
        Err.REPAIR_NO_QUORUM, 'the client can learn the decision before SYNC commitment')
      t.equal(first.proc.engine.commitSeq, 1n, 'SYNC has not committed yet')
      t.ok([...n.members.values()].every((member) => member.procs.every((proc) => proc.isOpen)),
        'the early client error and uncommitted SYNC do not shut down any Proc')
      t.equal(first.state().meta.repair_state, BigInt(Err.REPAIR_NONE),
        'the early client error does not prematurely persist a repair fence')

      n.drain()
      t.deepEqual(n.stopped.map(({ id }) => id), ['a'], 'only the first leader knows SYNC committed')
      for (const id of ids.slice(1)) {
        const member = n.members.get(id)
        t.equal(member.proc.engine.commitSeq, 1n, `${id} has not learned the final commit`)
        t.equal(member.proc.log.seq, ids.indexOf(id) < quorum ? 2n : 1n,
          `${id} ${ids.indexOf(id) < quorum ? 'retains' : 'has not received'} the SYNC`)
      }

      for (const id of ids.slice(1, quorum)) {
        n.elect(id)
        const member = n.members.get(id)
        t.equal(n.stopped.at(-1)?.id, id, `${id} commits the inherited decision and stops`)
        const rows = member.rows()
        t.equal(rows.at(-1).term, member.proc.engine.term,
          'the successor appended its own current-term election no-op')
        t.equal(rows.at(-1).entry.length, 0, 'the inherited prefix commits through that no-op')
        t.ok(member.proc.engine.commitSeq > 2n, 'ordinary quorum replication establishes commitment')
      }

      t.equal(n.stopped.length, quorum, 'a majority has applied the durable fence')
      t.ok(n.stopped.every(({ wasLeader, reply }) => wasLeader &&
        outputs(reply).at(-1)?.message.type === 'fence'),
      'each terminal leader completes with an agreed fence control last')
      t.ok(lostCommits.length > 0, 'final commit notifications are attempted but deliberately lost')
      t.equal(lostCommits.length, n.sent.filter(({ message }) =>
        (message.type === 'append' && message.commitSeq >= 2n) ||
        (message.type === 'commit' && message.seq >= 2n)).length,
      'no final commit notification reaches another member')
      t.ok(n.sent.some(({ from, to, message }) => from !== 'a' &&
        ids.indexOf(to) >= quorum && message.type === 'append' &&
        message.data?.some(({ entry }) => entry.length && unpack(entry).type === 'sync')),
      'successor replication backtracks and supplies the missing SYNC to other members')
      for (const { id, term } of n.stopped) {
        const member = n.members.get(id)
        t.ok(member.procs.every((proc) => proc.isOpen && proc._fenced),
          `${id} keeps all local Procs alive and inert for coordinated cleanup`)
        for (const proc of member.procs) {
          const meta = readDatabase(member.paths[proc.role], readMeta)
          t.equal(meta.repair_state, BigInt(Err.REPAIR_NO_QUORUM), `${id}/${proc.role} fence is committed`)
          t.equal(meta.applied_seq, 2n, 'the fence and SYNC checkpoint committed together')
          t.equal(meta.pending_cmd_seq, null, 'the completed SYNC clears the pending command')
        }
        t.equal(member.proc.engine.term, term)
        const before = member.diagnostics.length
        member.reopen()
        t.ok(member.procs.every((proc) => proc.isOpen && proc._fenced), `${id} cannot rejoin by restarting`)
        t.deepEqual(member.diagnostics.slice(before).filter(({ type }) => type === 'error')
          .map(({ error }) => error.code), Array(3).fill(Err.REPAIR_NO_QUORUM),
        'restart fails with the original durable repair reason')
      }
      for (const id of ids.slice(quorum)) {
        const member = n.members.get(id)
        t.ok(member.procs.every((proc) => proc.isOpen), `${id} can remain unaware of commitment`)
        t.equal(member.state().meta.repair_state, BigInt(Err.REPAIR_NONE))
        t.equal(member.proc.engine.commitSeq, 1n)
        t.equal(unpack(member.rows().find((row) => row.seq === 2n).entry).quorum, false,
          'the remaining member now stores the previously missing no-quorum SYNC')
      }
      t.ok(size - n.stopped.length < quorum, 'the remaining participants cannot form a quorum')
    } finally { n.close() }
    t.end()
  })
}

for (const committed of [1, 2]) {
  test(`no-quorum restart follows local majority after ${committed} Proc fence commits`, (t) => {
    const f = protocol().setup()
    try {
      const started = f.rpc(append({ seqP: 0n, termP: 1n,
        data: [record(1n, cmd())], commitSeq: 1n }))
      f.complete(messages(started, 'execute', 'apply')[0])
      const receipt = readApply(f.db2)
      const sync = pack({ type: 'sync', cmdSeq: 1n, quorum: false,
        agree: [], disagree: ['a', 'b', 'c'] })
      f.rpc(append({ seqP: 1n, termP: 1n, data: [record(1n, sync)], commitSeq: 1n }))
      const confirmation = append({ seqP: 2n, termP: 1n, commitSeq: 2n })
      // Interrupt ordered local delivery after only some owners have committed.
      // All three already hold the SYNC, but only these owners learn commitment.
      for (const proc of f.procs.slice(0, committed)) {
        const reply = f.request(proc, {
          type: 'cluster_message', tickCount: proc.tickCount + 1n,
          timems: proc.executor.timems,
          frame: encodeFrame({ to: 'a', message: { from: 'b', ...confirmation } }),
        })
        t.equal(reply.type, 'ack', `${proc.role} completes the input after committing its fence`)
        t.ok(proc.isOpen && proc._fenced, `${proc.role} waits inertly for coordination`)
      }
      const states = () => f.procs.map((proc) =>
        readDatabase(f.paths[proc.role], readMeta))
      t.deepEqual(states().map((meta) => meta.repair_state),
        Array.from({ length: 3 }, (_, index) => BigInt(index < committed
          ? Err.REPAIR_NO_QUORUM : Err.REPAIR_NONE)), 'the interruption leaves a split local state')

      const executions = []
      f.onSend = (proc, reply) => {
        if (proc.role === 'procA') { executions.push(...messages(reply, 'execute', 'apply')) }
      }
      f.reopen()
      t.deepEqual(Buffer.from(f.rows().find((row) => row.seq === 2n).entry), sync,
        'startup retains the no-quorum SYNC bytes')
      if (committed === 2) {
        t.ok(f.procs.every((proc) => proc.isOpen && proc._fenced), 'the locally agreed fence blocks protocol startup')
        t.ok(states().every((meta) => meta.repair_state === BigInt(Err.REPAIR_NO_QUORUM) &&
          meta.applied_seq === 2n && meta.pending_cmd_seq === null),
        'the third copy adopts the fenced majority and its applied checkpoint')
      } else {
        t.ok(f.procs.every((proc) => proc.isOpen && !proc._fenced), 'the lone fence does not override two unfenced copies')
        t.ok(states().every((meta) => meta.repair_state === BigInt(Err.REPAIR_NONE) &&
          meta.applied_seq === 1n && meta.pending_cmd_seq === 1n),
        'startup adopts the earlier checkpoint with its completed Apply receipt')
        const elected = f.elect()
        const page = messages(elected, 'append', 'b').find((message) => message.data)
        t.equal(page.data.at(-1).entry.length, 0, 'the new leader appends its election no-op')
        t.equal(f.proc.engine.commitSeq, 1n, 'the inherited SYNC still needs normal commitment')
        const reply = f.rpc({ type: 'ack', cid: page.cid, term: page.term,
          seq: page.seqP + BigInt(page.data.length) }, 'b')
        t.equal(messages(reply, 'fence', 'gate')[0].code, Err.REPAIR_NO_QUORUM,
          'normal quorum replication commits the prefix and reports its fence')
        t.ok(f.procs.every((proc) => proc.isOpen && proc._fenced), 'every Proc becomes inert after reapplying the SYNC')
        t.ok(states().every((meta) => meta.repair_state === BigInt(Err.REPAIR_NO_QUORUM) &&
          meta.applied_seq === 2n && meta.pending_cmd_seq === null),
        'the replayed decision durably fences every local copy')
      }
      t.deepEqual(executions, [], 'restart and SYNC recovery never request Apply execution again')
      t.deepEqual(readApply(f.db2), receipt, 'the original DB2 command receipt remains unchanged')
    } finally { f.close() }
    t.end()
  })
}
