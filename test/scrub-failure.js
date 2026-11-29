import test from 'tape'
import { unpack } from 'msgpackr'
import { protocol, messages, outputs } from './fixtures/protocol.js'
import * as Err from '../src/error.js'

for (const phase of ['cmd', 'sync']) {
  test(`failed scrub ${phase.toUpperCase()} append warns before leader step-down`, (t) => {
    const f = protocol({
      scrubPages: 1, scrubIntervalCmd: 0, scrubIntervalMs: 60_000,
      keepTarget: 0, electionTimeout: 1_000, appendTimeout: 100,
    }).leader()
    try {
      const engine = f.proc.engine
      const command = engine.leaderCommand
      t.ok(command.request.scrub, 'the elected leader scheduled an internal scrub')
      if (phase === 'sync') {
        const replication = engine.replication.get('b')
        const committed = f.rpc({
          type: 'ack', cid: replication.cid, term: engine.term, seq: command.cmdSeq,
        }, 'b')
        const execute = messages(committed, 'execute', 'apply')[0]
        const digest = Buffer.alloc(16, 7)
        f.complete(execute, [[0, {
          pageCount: Number(f.db2.prepare('PRAGMA page_count').get().page_count), digest,
        }]], digest)
        f.rpc({ type: 'monster_outcome', cmdSeq: command.cmdSeq, digest }, 'b')
      }
      t.equal(engine.leaderCommand.phase, phase, 'the requested append is awaiting commitment')
      const entry = f.rows().at(-1)
      t.equal(unpack(entry.entry).type, phase, 'the scrub CMD or its SYNC is in the Raft log')
      const waiter = [...engine.appendWaiters].find((item) => item.seq === entry.seq)
      const result = f.tick(f.proc.executor.timers.get(waiter.timer).due)
      const warnings = f.diagnostics.filter(({ type, error }) => type === 'warn' &&
        error.code === Err.APPEND_TIMEOUT && error.message === 'quorum append timeout')
      t.deepEqual(warnings.map(({ role }) => role), ['procA', 'procB', 'procC'],
        'each local Proc reports the failed quorum append')
      t.ok(f.procs.every((proc) => proc.engine.state === 'follower'),
        'the failed scrub append relinquishes leadership')
      t.notOk(outputs(result).some(({ message }) => message.type === 'ack' || message.type === 'err'),
        'an internal scrub sends no result to a nonexistent caller')
      t.notOk(f.diagnostics.some(({ type }) => type === 'error'),
        'append failure does not take a fatal shutdown path')
    } finally { f.close() }
    t.end()
  })
}
