import test from 'tape'
import { DatabaseSync } from 'node:sqlite'
import { pack } from 'msgpackr'
import { SQLiteLog } from '../src/log.js'
import { readApply } from '../src/utils.js'
import { EMPTY_PATCHSET_HASH, digestWireCmd } from '../src/utilm.js'
import * as sql from '../src/utils.js'
import { protocol, append, record, cmd, messages } from './fixtures/protocol.js'
import * as Err from '../src/error.js'

const digest = digestWireCmd(1n, 1n, EMPTY_PATCHSET_HASH, [[0, 'ok']])
const options = () => ({ keepTarget: 3, keepTrigger: 6 })
function noops(f, count, commit = true) {
  const head = f.proc.log.seq
  return f.rpc(append({
    term: f.proc.engine.term, termP: f.proc.log.term, seqP: head,
    commitSeq: commit ? head + BigInt(count) : f.proc.engine.commitSeq,
    data: Array.from({ length: count }, () => record(f.proc.engine.term)),
  }))
}
function command(f, count = 1) {
  const head = f.proc.log.seq
  const r = f.rpc(append({
    seqP: head, termP: f.proc.log.term, commitSeq: head + 1n,
    data: [record(1n, cmd(Array.from({ length: count }, () => Buffer.from('item'))))],
  }))
  return messages(r, 'execute', 'apply')[0]
}
function sync(f, quorum = true, beforeCommit = null) {
  const head = f.proc.log.seq
  const r = f.rpc(append({
    seqP: head, termP: f.proc.log.term, term: f.proc.engine.term, commitSeq: head + 1n,
    data: [record(f.proc.engine.term, pack({
      type: 'sync', cmdSeq: f.proc.engine.pendingCommand.cmdSeq, quorum,
      agree: quorum ? ['a', 'b'] : [], disagree: quorum ? [] : ['a', 'b', 'c'],
      digest: quorum ? digest : null,
    }))],
  }))
  const commit = quorum ? messages(r, 'commit', 'apply')[0] : undefined
  if (commit && beforeCommit) { beforeCommit() }
  return commit ? f.completeCommit(commit) : r
}
function editAll(f, sql) {
  for (const key of ['procA', 'procB']) {
    const db = new DatabaseSync(f.paths[key])
    try { db.exec(sql) } finally { db.close() }
  }
}

test('retention uses exact applied-entry thresholds with no queries below the trigger', (t) => {
  for (const enabled of [false, true]) {
    const f = protocol(enabled ? options() : {}).setup()
    try {
      const prepared = []
      let refreshed = 0
      const db = f.proc.db
      const prepare = db.prepare.bind(db)
      db.prepare = (sql, ...args) => { prepared.push(sql); return prepare(sql, ...args) }
      const readHead = f.proc.log.readHead.bind(f.proc.log)
      f.proc.log.readHead = () => { refreshed++; return readHead() }
      // Append refreshes the head itself. Isolate pruning by committing an
      // already stored page one entry at a time with matching duplicate pages.
      noops(f, 12, false)
      refreshed = 0
      prepared.length = 0
      for (let seq = 1n; seq <= 12n; seq++) {
        const before = refreshed
        const r = f.rpc(append({ seqP: seq - 1n, termP: 1n, data: [record()], commitSeq: seq }))
        t.equal(r.type, 'ack')
        const pruned = enabled && [5n, 8n, 11n].includes(seq)
        t.equal(refreshed - before, pruned ? 1 : 0, `checkpoint ${seq}: boundary refresh only after pruning`)
        const begin = enabled && seq >= 5n ? ((seq - 5n) / 3n) * 3n + 3n : 0n
        t.equal(f.proc.log.begin, begin)
        t.equal(f.proc.log.seq, 12n, 'unapplied tail is kept')
      }
      t.equal(refreshed, enabled ? 3 : 0)
      t.notOk(prepared.some((sql) => /count\s*\(/i.test(sql)), 'retention never queries row count')
    } finally { f.close() }
  }
  t.end()
})

test('pending batches pin history through no-ops, restart and election until SYNC', (t) => {
  const f = protocol(options()).setup()
  try {
    const execute = command(f, 20)
    f.complete(execute, Array.from({ length: 20 }, () => [0, 'ok']))
    const batchDigest = Buffer.from(f.state().meta.pending_local_digest)
    t.equal(f.proc.log.seq, 1n, 'twenty items occupy a single CMD entry')
    noops(f, 7)
    t.equal(f.proc.log.begin, 0n, 'unresolved CMD protects all retained history')
    f.reopen()
    t.equal(f.proc.log.begin, 0n, 'startup cannot prune pending history')
    const election = f.elect()
    const page = messages(election, 'append', 'b').find((msg) => msg.data)
    const r = f.rpc({ type: 'ack', cid: page.cid, term: page.term, seq: 9n }, 'b')
    t.equal(messages(r, 'execute').length, 0, 'election no-op does not reexecute the batch')
    t.equal(f.proc.log.begin, 0n)
    const decided = f.rpc({ type: 'monster_outcome', cmdSeq: 1n, digest: batchDigest }, 'b')
    const state = f.proc.engine.replication.get('b')
    const synced = f.rpc({ type: 'ack', cid: state.cid, term: f.proc.engine.term, seq: f.proc.log.seq }, 'b')
    const replayExec = messages(synced, 'execute', 'apply')[0]
    t.equal(replayExec.seq, 1n, 'Crash A replays pending batch on SYNC')
    const replayed = f.complete(replayExec, Array.from({ length: 20 }, () => [0, 'ok']))
    f.completeCommit(messages(replayed, 'commit', 'apply')[0])
    t.equal(f.proc.engine.pendingCommand, null)
    t.equal(f.proc.log.begin, f.proc.engine.appliedSeq - 2n, 'SYNC releases the pin and leaves target history')
    t.equal(readApply(f.db2).seq, 1n)
    f.reopen()
    t.equal(f.proc.engine.pendingApply, null, 'pruned receipt does not cause reexecution')
  } finally { f.close() }
  t.end()
})

test('slow Apply retains its unapplied tail and startup prunes only validated applied history', (t) => {
  const opts = {}
  const f = protocol(opts).setup()
  try {
    const execute = command(f)
    noops(f, 10)
    const tail = f.rows().filter((row) => row.seq > 1n)
    t.equal(f.proc.engine.appliedSeq, 0n, 'stored rows are not applied history')
    t.equal(f.proc.log.begin, 0n)
    f.complete(execute, [[0, 'ok']], digest)
    sync(f)
    t.equal(f.proc.log.begin, 0n, 'retention initially disabled')
    noops(f, 5, false)
    const unapplied = f.rows().filter((row) => row.seq > f.proc.engine.appliedSeq)
    Object.assign(opts, options())
    f.reopen()
    t.equal(f.proc.log.begin, 10n, 'startup leaves three applied entries')
    t.deepEqual(f.rows().filter((row) => row.seq > 12n), unapplied, 'startup preserves the exact unapplied suffix')
    t.deepEqual(f.rows().filter((row) => row.seq >= 10n && row.seq <= 11n),
      tail.filter((row) => row.seq >= 10n), 'retained payloads stay unchanged')
    t.equal(readApply(f.db2).seq, 1n, 'receipt may refer to legitimately pruned history')
  } finally { f.close() }
  const pinned = protocol(options()).setup()
  try {
    const execute = command(pinned)
    noops(pinned, 8)
    const before = pinned.rows()
    t.equal(pinned.proc.log.begin, 0n, 'slow Apply cannot trigger pruning from stored row count')
    pinned.complete(execute, [[0, 'ok']], digest)
    t.deepEqual(pinned.rows(), before, 'pending agreement still protects the whole tail')
    t.equal(messages(sync(pinned, false), 'fence', 'gate')[0].code, Err.REPAIR_NO_QUORUM,
      'no-quorum SYNC publishes a fence completion')
    t.equal(pinned.state().meta.repair_state, BigInt(Err.REPAIR_NO_QUORUM))
    t.equal(pinned.state().meta.applied_seq, 10n, 'the SYNC checkpoint commits before close')
    t.equal(pinned.rows()[0].seq, 0n, 'terminal SYNC stops before further retention work')
    t.ok(pinned.procs.every((proc) => proc.isOpen && proc._fenced))
  } finally { pinned.close() }
  t.end()
})

test('pruning preserves log corruption diagnostics and rolls back the input', (t) => {
  const f = protocol({ keepTarget: 2, keepTrigger: 3 }).setup()
  try {
    const before = f.rows()
    for (const proc of f.procs) {
      proc.db.exec('UPDATE raft_election SET current_term = -1')
    }
    t.equal(noops(f, 2), undefined, 'corrupt election detected during head refresh prevents completion')
    for (const proc of f.procs) {
      t.notOk(proc.isOpen, `${proc.role}: owner stopped`)
      t.equal(proc._fatalError.code, Err.REPAIR_CORRUPT, `${proc.role}: corruption promotes to REPAIR_CORRUPT`)
      t.equal(proc._fatalError.message, 'DB1 retention (log pruneBefore) stored election current_term is corrupt', 'retention prefix retained')
    }
    t.deepEqual(f.rows(), before, 'appends and retention deletions rolled back')
  } finally { f.close() }
  t.end()
})

test('runtime pruning and SYNC checkpoint failures roll back the entire input', (t) => {
  for (const fault of ['delete', 'head refresh', 'sync checkpoint']) {
    const f = protocol(options()).setup()
    try {
      const execute = command(f)
      f.complete(execute, [[0, 'ok']], digest)
      noops(f, 4)
      let before
      const installFault = () => {
        before = f.state()
        for (const proc of f.procs) {
          if (fault === 'head refresh') {
            const readHead = proc.log.readHead.bind(proc.log)
            proc.log.readHead = () => {
              if (proc.db.prepare('SELECT min(seq) AS seq FROM raft_log').get().seq > 0n) {
                throw new Error('retention refresh failed')
              }
              readHead()
            }
          } else {
            proc.db.exec(fault === 'delete'
              ? `CREATE TRIGGER retention_fault BEFORE DELETE ON raft_log
                 BEGIN SELECT RAISE(ABORT, 'retention delete failed'); END`
              : `CREATE TRIGGER retention_fault BEFORE UPDATE ON monsterft_meta
                 BEGIN SELECT RAISE(ABORT, 'SYNC checkpoint failed'); END`)
          }
        }
      }
      t.equal(sync(f, true, installFault), undefined, `${fault}: no success completion`)
      t.equal(f.proc._fatalError.code, Err.SQLITE_ERROR, `${fault}: SQL failure code retained`)
      if (fault === 'delete') {
        t.ok(Number.isInteger(f.proc._fatalError.sqlCode), 'native SQLite code retained')
      }
      t.deepEqual(f.state().meta, before.meta, 'checkpoint and deletions roll back together')
      t.equal(f.state().head.seq, 6n, 'committed SYNC entry remains in raft_log')
      t.equal(readApply(f.db2).seq, 1n, 'completed Apply receipt survives')
      t.ok(f.diagnostics.some(({ type, error }) => type === 'error' &&
        /retention|SYNC checkpoint/.test(error.message)), 'owner reports injected failure')
      f.stop()
      editAll(f, 'DROP TRIGGER IF EXISTS retention_fault')
      f.reopen()
      t.equal(f.proc.engine.pendingApply, null)
      const reaffirmed = f.rpc(append({ seqP: 6n, termP: 1n, term: f.proc.engine.term, commitSeq: 6n }))
      const commit = messages(reaffirmed, 'commit', 'apply')[0]
      const replay = messages(reaffirmed, 'execute', 'apply')[0]
      if (commit) {
        f.completeCommit(commit)
      } else if (replay) {
        const replayed = f.complete(replay, [[0, 'ok']], digest)
        f.completeCommit(messages(replayed, 'commit', 'apply')[0])
      }
      t.equal(f.proc.engine.pendingCommand, null)
      t.equal(f.proc.log.begin, 4n)
    } finally { f.close() }
  }
  t.end()
})

test('startup pruning rejects invalid checkpoints and survives cleanup failures', (t) => {
  for (const fault of ['delete', 'head refresh', 'checkpoint']) {
    const opts = {}
    const f = protocol(opts).setup()
    const readHead = SQLiteLog.prototype.readHead
    try {
      noops(f, 8)
      const before = f.rows()
      f.stop()
      Object.assign(opts, options())
      if (fault === 'delete') {
        editAll(f, `CREATE TRIGGER retention_fault BEFORE DELETE ON raft_log
          BEGIN SELECT RAISE(ABORT, 'startup delete failed'); END`)
      } else if (fault === 'head refresh') {
        SQLiteLog.prototype.readHead = function () {
          if (this.db.prepare('SELECT min(seq) AS seq FROM raft_log').get().seq > 0n) {
            throw new Error('startup refresh failed')
          }
          return readHead.call(this)
        }
      } else {
        editAll(f, 'UPDATE monsterft_meta SET applied_entry_hash = zeroblob(16)')
      }
      if (fault === 'checkpoint') {
        t.throws(() => f.reopen(), (err) => err.code === Err.REPAIR_CORRUPT || err.code === Err.MONSTER_CORRUPT)
      } else {
        f.reopen()
        t.notOk(f.proc.isOpen, 'startup failure closes owner')
        t.equal(f.proc._fatalError.code, Err.SQLITE_ERROR, 'startup SQL failure code retained')
      }
      t.deepEqual(f.rows(), before, `${fault}: failed startup removes no history`)
      f.stop()
      SQLiteLog.prototype.readHead = readHead
      editAll(f, 'DROP TRIGGER IF EXISTS retention_fault')
      if (fault === 'checkpoint') {
        // Restore the real checkpoint hash, not a new receipt or new application.
        for (const key of ['procA', 'procB']) {
          const db = new DatabaseSync(f.paths[key], { readBigInts: true })
          try {
            const head = db.prepare('SELECT entry_hash FROM raft_log ORDER BY seq DESC LIMIT 1').get()
            db.prepare('UPDATE monsterft_meta SET row_hash = ?').run(Buffer.alloc(16))
            const row = db.prepare('SELECT * FROM monsterft_meta WHERE id = 1').get()
            row.applied_entry_hash = Buffer.from(head.entry_hash)
            const rowHash = sql.computeMetaHash(row)
            db.prepare('UPDATE monsterft_meta SET applied_entry_hash = ?, row_hash = ?')
              .run(row.applied_entry_hash, rowHash)
          } finally { db.close() }
        }
      }
      f.reopen()
      t.equal(f.proc.log.begin, 6n)
      t.equal(f.proc.engine.pendingApply, null)
    } finally { SQLiteLog.prototype.readHead = readHead; f.close() }
  }
  t.end()
})
