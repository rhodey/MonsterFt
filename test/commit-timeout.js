import test from 'tape'
import { unpack } from 'msgpackr'
import { protocol, messages, outputs } from './fixtures/protocol.js'
import { rpcId } from './fixtures/rpc-id.js'
import * as Err from '../src/error.js'

const page = reply => messages(reply, 'append', 'b').find(message => message.data)
const ack = (f, message) => f.rpc({ type: 'ack', cid: message.cid, term: message.term,
  seq: message.seqP + BigInt(message.data.length) }, 'b')
const client = reply => outputs(reply).filter(({ to, message }) =>
  to === 'gate' && message.clientId === rpcId('command')).map(({ message }) => message)

for (const phase of ['cmd', 'sync']) {
  test(`${phase.toUpperCase()} commitment continues after timeout without another append or caller reply`, t => {
    const f = protocol({ appendTimeout: 60, electionTimeout: 1000 }).leader()
    try {
      const engine = f.proc.engine
      const term = engine.term
      const submitted = f.input('append', { clientId: rpcId('command'), items: [Buffer.from('one')] })
      if (phase === 'sync') {
        const committed = ack(f, page(submitted))
        f.complete(messages(committed, 'execute', 'apply')[0])
        const decided = f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: Buffer.from(f.state().meta.pending_local_digest) }, 'b')
        const committed1 = f.completeCommit(messages(decided, 'commit', 'apply')[0])
        t.equal(client(committed1)[0].type, 'ack', 'outcome agreement already answered the caller')
      }
      const command = engine.leaderCommand
      const rows = f.rows()
      const waiter = [...engine.appendWaiters][0]
      const timeout = f.tick(f.proc.executor.timers.get(waiter.timer).due)
      t.equal(engine.state, 'leader')
      t.equal(engine.term, term)
      t.equal(engine.leaderCommand, command, 'timeout retains protocol progress')
      t.deepEqual(f.rows(), rows, 'timeout does not append another entry')
      if (phase === 'cmd') t.equal(client(timeout)[0].code, Err.APPEND_TIMEOUT)
      else t.equal(client(timeout).length, 0, 'SYNC timeout cannot replace the successful result')

      // Heartbeat replies remain healthy while another data attempt loses its ACK.
      const firstRetry = f.tick(f.proc.executor.timems + engine.retryms)
      t.ok(page(firstRetry), 'replication retries after the commit waiter has expired')
      for (const heartbeat of messages(firstRetry, 'append', 'b').filter(message => !message.data)) {
        f.rpc({ type: 'ack', cid: heartbeat.cid, term, seq: rows.at(-1).seq }, 'b')
      }
      f.tick(f.proc.executor.timems + engine.opts.appendTimeout)
      const nextRetry = f.tick(f.proc.executor.timems + engine.retryms)
      const committed = ack(f, page(nextRetry))
      t.equal(engine.state, 'leader', 'multiple data timeouts preserve healthy leadership')
      t.equal(client(committed).length, 0)
      if (phase === 'cmd') {
        const executed = f.complete(messages(committed, 'execute', 'apply')[0])
        t.equal(client(executed).length, 0)
        const decided = f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: Buffer.from(f.state().meta.pending_local_digest) }, 'b')
        const committed1 = f.completeCommit(messages(decided, 'commit', 'apply')[0])
        t.equal(client(committed1).length, 0, 'late outcome agreement cannot settle the caller twice')
        ack(f, page(decided))
      }
      t.equal(engine.appliedSeq, 2n)
      t.equal(engine.leaderCommand, null, 'ordinary commitment and application finish the command')
      t.deepEqual(f.rows().slice(1).map(row => unpack(row.entry).type), ['cmd', 'sync'])
      t.notOk(f.diagnostics.some(({ type }) => type === 'error'))
    } finally { f.close() }
    t.end()
  })
}
