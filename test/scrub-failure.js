import test from 'tape'
import { unpack } from 'msgpackr'
import { protocol, messages, outputs } from './fixtures/protocol.js'
import { readDatabase, readState } from '../src/storage.js'
import { EMPTY_PATCHSET_HASH, digestWireCmd } from '../src/utilm.js'
import * as Err from '../src/error.js'

for (const phase of ['cmd', 'sync']) {
  test(`timed out scrub ${phase.toUpperCase()} append warns while replication continues`, (t) => {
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
        const outcomes = [[0, {
          pageCount: Number(f.db2.prepare('PRAGMA page_count').get().page_count), digest: Buffer.alloc(16, 7),
        }]]
        const digest = digestWireCmd(execute.term, execute.seq, EMPTY_PATCHSET_HASH, outcomes)
        f.complete(execute, outcomes, digest)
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
      t.ok(f.procs.every((proc) => proc.engine.state === 'leader'),
        'the timed out scrub append retains leadership')
      t.equal(engine.leaderCommand, command, 'the same command remains pending')
      t.equal(engine.seq, entry.seq, 'the timeout does not append another entry')
      t.notOk(outputs(result).some(({ message }) => message.type === 'ack' || message.type === 'err'),
        'an internal scrub sends no result to a nonexistent caller')
      t.notOk(f.diagnostics.some(({ type }) => type === 'error'),
        'append failure does not take a fatal shutdown path')
    } finally { f.close() }
    t.end()
  })
}

const digest = Buffer.alloc(16, 7)
for (const [name, outcome, code] of [
  ['missing result', [0, null], Err.RPC_ILLEGAL],
  ['malformed result', [0, 'invalid'], Err.RPC_ILLEGAL],
  ['missing pageCount', [0, { digest }], Err.RPC_ILLEGAL],
  ['missing digest', [0, { pageCount: 4 }], Err.RPC_ILLEGAL],
  ...[0, 0xffffffff, 1.5].map((pageCount) =>
    [`invalid pageCount ${pageCount}`, [0, { pageCount, digest }], Err.RPC_ILLEGAL]),
  ['wrong digest size', [0, { pageCount: 4, digest: Buffer.alloc(15) }], Err.RPC_ILLEGAL],
  ['wrong digest type', [0, { pageCount: 4, digest: 'invalid' }], Err.RPC_ILLEGAL],
  ['rejected outcome', [1, 'scrub failed', Err.SQLITE_ERROR, null], Err.RPC_ILLEGAL],
]) {
  test(`scrub completion rejects ${name} without importing its receipt`, (t) => {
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
      const metadata = () => f.procs.map((proc) => readDatabase(f.paths[proc.role], readState).meta)
      const before = metadata()
      const expectedDigest = digestWireCmd(execute.term, execute.seq, EMPTY_PATCHSET_HASH, [outcome])
      t.equal(f.complete(execute, [outcome], expectedDigest), undefined,
        'the invalid completion publishes no successful output')
      for (const proc of f.procs) {
        t.equal(proc._fatalError?.code, code, `${proc.role} reports the expected error code`)
      }
      t.deepEqual(metadata(), before, 'all DB1 receipt and scrub metadata writes roll back')
    } finally { f.close() }
    t.end()
  })
}

test('scrub completion rejects mismatched local_digest with MONSTER_ILLEGAL', (t) => {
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
    const metadata = () => f.procs.map((proc) => readDatabase(f.paths[proc.role], readState).meta)
    const before = metadata()
    const outcomes = [[0, {
      pageCount: Number(f.db2.prepare('PRAGMA page_count').get().page_count), digest,
    }]]
    const tampered = Buffer.from(digestWireCmd(execute.term, execute.seq, EMPTY_PATCHSET_HASH, outcomes))
    tampered[0] ^= 1
    t.equal(f.complete(execute, outcomes, tampered), undefined,
      'tampered scrub digest publishes no successful output')
    for (const proc of f.procs) {
      t.equal(proc._fatalError?.code, Err.MONSTER_ILLEGAL, `${proc.role} reports MONSTER_ILLEGAL`)
    }
    t.deepEqual(metadata(), before, 'all DB1 metadata writes roll back')
  } finally { f.close() }
  t.end()
})

test('scrub completion rejects non-empty patchsetHash with MONSTER_ILLEGAL even with matching digest', (t) => {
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
    const metadata = () => f.procs.map((proc) => readDatabase(f.paths[proc.role], readState).meta)
    const before = metadata()
    const outcomes = [[0, {
      pageCount: Number(f.db2.prepare('PRAGMA page_count').get().page_count), digest,
    }]]
    const nonEmptyPatchsetHash = Buffer.alloc(16, 9)
    const matchingDigest = digestWireCmd(execute.term, execute.seq, nonEmptyPatchsetHash, outcomes)
    t.equal(f.complete(execute, outcomes, matchingDigest, nonEmptyPatchsetHash), undefined,
      'non-empty scrub patchsetHash publishes no successful output')
    for (const proc of f.procs) {
      t.equal(proc._fatalError?.code, Err.MONSTER_ILLEGAL, `${proc.role} reports MONSTER_ILLEGAL`)
      t.equal(proc._fatalError?.message, 'Apply internal command patchset hash is not empty')
    }
    t.deepEqual(metadata(), before, 'all DB1 metadata writes roll back')
  } finally { f.close() }
  t.end()
})
