import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Gate } from '../src/gate.js'
import { MonsterProc } from '../src/proc.js'
import { MonsterApply } from '../src/apply.js'
import { databasePaths, readDatabase, readState } from '../src/storage.js'
import { readApply, readMeta } from '../src/utils.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'
import { protocol, append, record, cmd, outputs } from './fixtures/protocol.js'
import { roles, until } from './helper.js'

const immediate = () => new Promise((resolve) => setImmediate(resolve))
const deferred = () => {
  let resolve
  const promise = new Promise((done) => { resolve = done })
  return { promise, resolve }
}

// One real local node, driven by deterministic messages from leader b. Keeping
// local deliveries controllable exposes the DB1/DB2 commit and Gate boundaries.
function localNode(base, callback, heldSeq = null) {
  const members = {}
  const errors = []
  const remote = []
  const fenceReplies = new Map()
  const applyReplies = []
  const paths = databasePaths(base)
  const node = { members, errors, remote, fenceReplies, applyReplies, paths, holdFence: false }
  const localSend = (from) => (to, frame) => {
    const message = wire.decodeFrame(frame)
    const deliver = () => members[to].onReceive(frame, from)
    if (from === 'apply' && message.receipt?.seq === heldSeq) {
      applyReplies.push({ message, deliver })
      return
    }
    if (roles.includes(from) && node.holdFence && members[from]._fenced && message.outputs) {
      fenceReplies.set(from, { message, deliver,
        inTransaction: members[from].db.isTransaction,
        meta: readDatabase(paths[from], readMeta) })
      return
    }
    return deliver()
  }
  const options = { tickInterval: 60_000, electionTimeout: 60_000,
    localTimeout: 10_000, applyTimeout: 10_000 }
  members.gate = new Gate('a', ['a', 'b', 'c'], (to, frame) => {
    remote.push({ to, message: wire.decodeFrame(frame).message })
  }, localSend('gate'), { ...options, firstEver: !fs.existsSync(paths.procA) })
  for (const role of roles) {
    members[role] = new MonsterProc(role, 'a', ['a', 'b', 'c'], localSend(role), base, options)
  }
  members.apply = new MonsterApply('a', localSend('apply'), base, callback)
  for (const [role, member] of Object.entries(members)) {
    member.on('error', (error) => errors.push({ role, error }))
  }
  node.rpc = (message) => members.gate.onReceive(wire.encodeFrame({
    to: 'a', message: { from: 'b', ...message },
  }))
  node.close = () => members.gate.close()
  return node
}

test('replication cancellation commits even before setup and remains fenced on restart', (t) => {
  const f = protocol()
  try {
    const completions = []
    f.onSend = (owner, reply) => {
      if (!owner._fenced || !reply.outputs) { return }
      completions.push(reply)
      t.notOk(owner.db.isTransaction, 'the fence completion follows COMMIT')
      t.equal(readDatabase(f.paths[owner.role], readMeta).repair_state,
        BigInt(Err.REPAIR_NO_REPL), 'a separate reader sees the committed fence')
    }
    const reply = f.rpc(append({ replCancelled: true }))
    t.deepEqual(outputs(reply).at(-1), {
      to: 'gate', message: { type: 'fence', code: Err.REPAIR_NO_REPL },
    })
    t.equal(completions.length, 2)
    for (const proc of f.procs) {
      t.ok(proc.isOpen && proc._fenced, 'Proc stays alive and inert for Gate')
      t.equal(proc._fatalError, null)
      t.equal(proc.executor.timers.size, 0)
      t.ok(proc._watchdog, 'the normal watchdog remains active')
    }
    t.equal(f.state().meta.applied_seq, -1n)
    t.equal(f.diagnostics.filter(({ type, error }) =>
      type === 'error' && error.code === Err.REPAIR_NO_REPL).length, 2)
    const state = f.state()
    f.rpc(append({ term: 99n, replCancelled: false }))
    t.deepEqual(f.state(), state, 'later leadership and false flags cannot clear the fence')
    f.onSend = null
    f.reopen()
    t.ok(f.procs.every((proc) => proc._fenced), 'normal restart remains inert')
    t.equal(f.state().meta.repair_state, BigInt(Err.REPAIR_NO_REPL))
    t.equal(f.state().meta.applied_seq, -1n, 'setup does not execute on restart')
  } finally { f.close() }
  t.end()
})

test('failed cancellation fence writes roll back without publishing a fence', (t) => {
  const f = protocol().setup()
  try {
    for (const proc of f.procs) proc.db.exec(`
      CREATE TRIGGER fail_fence BEFORE UPDATE OF repair_state ON monsterft_meta
      BEGIN SELECT RAISE(ABORT, 'failed cancellation fence'); END
    `)
    t.equal(f.rpc(append({ seqP: 0n, termP: 1n, commitSeq: 0n, replCancelled: true })), undefined)
    t.equal(f.state().meta.repair_state, BigInt(Err.REPAIR_NONE))
    t.ok(f.procs.every((proc) => !proc.isOpen && !proc._fenced))
    t.ok(f.diagnostics.filter(({ type }) => type === 'error').every(({ error }) =>
      error.code === Err.SQLITE_ERROR), 'owners report the failed write, not durable repair')
  } finally { f.close() }
  t.end()
})

test('an initial cancellation fence is not pristine partial initialization', (t) => {
  // Missing DB2 or two missing DB1s with REPAIR_NO_REPL must fail (never treated as pristine).
  const damagedSets = [['apply'], ['procA', 'procB']]
  for (const damaged of damagedSets) {
    for (const damage of ['missing file', 'empty schema']) {
      const f = protocol()
      try {
        f.rpc(append({ term: 0n, replCancelled: true }))
        t.equal(f.state().election.term, 0n, 'fencing need not change the initial term')
        f.stop()
        for (const role of damaged) {
          fs.rmSync(f.paths[role])
          if (damage === 'empty schema') {
            const db = new DatabaseSync(f.paths[role])
            db.exec('PRAGMA user_version=1')
            db.close()
          }
        }
        const before = new Map(Object.entries(f.paths).map(([role, filename]) =>
          [role, fs.existsSync(filename) ? fs.readFileSync(filename) : null]))
        t.throws(() => {
          const store = f.procs[0].store
          store.open(Buffer.alloc(16, 1), false)
        }, (error) => error.code === Err.MONSTER_CORRUPT,
        `${damaged.join(', ')} ${damage} cannot create an unfenced startup majority`)
        for (const [role, bytes] of before) {
          if (bytes === null) {
            t.notOk(fs.existsSync(f.paths[role]), `${role} is not recreated`)
          } else {
            t.deepEqual(fs.readFileSync(f.paths[role]), bytes, `${role} is not changed`)
          }
        }
        for (const role of roles.filter((role) => !damaged.includes(role))) {
          const meta = readDatabase(f.paths[role], readMeta)
          t.equal(meta.repair_state, BigInt(Err.REPAIR_NO_REPL), `${role} keeps its fence`)
          t.equal(meta.applied_seq, -1n, `${role} remains before setup`)
        }
      } finally { f.close() }
    }
  }

  // One missing or empty DB1 with one fenced peer + DB2 heals locally and preserves REPAIR_NO_REPL.
  for (const damaged of roles) {
    for (const damage of ['missing file', 'empty schema']) {
      const f = protocol()
      try {
        f.rpc(append({ term: 0n, replCancelled: true }))
        f.stop()
        fs.rmSync(f.paths[damaged])
        if (damage === 'empty schema') {
          const db = new DatabaseSync(f.paths[damaged])
          db.exec('PRAGMA user_version=1')
          db.close()
        }
        f.open()
        for (const role of roles) {
          const meta = readDatabase(f.paths[role], readMeta)
          t.equal(meta.repair_state, BigInt(Err.REPAIR_NO_REPL),
            `${damaged} ${damage}: ${role} preserves REPAIR_NO_REPL after local 2-Proc healing`)
          t.equal(meta.applied_seq, -1n, `${role} remains before setup`)
        }
      } finally { f.close() }
    }
  }
  t.end()
})

for (const seq of [0n, 1n]) {
  for (const boundary of ['receipt before fence', 'receipt after fence', 'rollback on close']) {
    test(`NO_REPL with ${seq === 0n ? 'setup' : 'CMD'} in flight: ${boundary}`, async (t) => {
      const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-no-repl-'))
      const base = path.join(directory, 'a')
      const release = deferred()
      const entered = deferred()
      const calls = []
      const node = localNode(base, async (db, value, term, appliedSeq) => {
        calls.push(appliedSeq)
        if (appliedSeq === 0n) {
          db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT')
        } else {
          db.prepare('INSERT INTO items(value) VALUES(?)').run(value)
        }
        if (appliedSeq === seq) { entered.resolve(); await release.promise }
        return value?.toString() ?? null
      }, seq)
      let replacement
      try {
        await node.members.gate.open()
        node.rpc(append({ data: [record()], commitSeq: 0n }))
        if (seq === 1n) {
          await until(() => node.members.procA.engine.appliedSeq === 0n, 'setup receipt copied')
          node.rpc(append({ seqP: 0n, termP: 1n, commitSeq: 1n,
            data: [record(1n, cmd([Buffer.from('once')]))] }))
        }
        await entered.promise
        t.ok(node.members.apply.db.isTransaction, 'Apply is inside its owned transaction')
        if (boundary === 'receipt before fence') {
          release.resolve()
          await until(() => node.applyReplies.length === 1, 'committed receipt with delayed ACK')
        }
        node.holdFence = true
        node.rpc(append({ cid: 99n, seqP: seq, termP: 1n, commitSeq: seq, replCancelled: true }))
        await until(() => node.fenceReplies.size === 2, 'both durable fence completions')
        for (const [role, completion] of node.fenceReplies) {
          t.notOk(completion.inTransaction, `${role} sends its completion after COMMIT`)
          t.equal(completion.meta.repair_state, BigInt(Err.REPAIR_NO_REPL))
          t.equal(completion.meta.applied_seq, seq - 1n, 'fencing does not invent Apply completion')
          t.ok(node.members[role]._fenced && node.members[role].isOpen)
        }
        node.fenceReplies.get(roles[0]).deliver()
        await immediate()
        t.ok(node.members.gate.isOpen, 'Gate waits for both matching completions')
        node.fenceReplies.get(roles[1]).deliver()
        await until(() => !node.members.gate.isOpen, 'Gate agrees to stop')
        t.equal(node.errors.find(({ role }) => role === 'gate').error.code, Err.REPAIR_NO_REPL)
        t.equal(node.errors.filter(({ role, error }) => roles.includes(role) &&
          error.code === Err.REPAIR_NO_REPL).length, 2, 'each Proc listener learns the repair reason')
        t.notOk(node.remote.some(({ message }) => message.type === 'ack' && message.cid === 99n),
          'shutdown needs no cancellation ACK from the follower')

        if (boundary === 'rollback on close') {
          const closing = node.close()
          await immediate()
          t.ok(node.members.apply._stopped, 'cleanup stops Apply while its callback is pending')
          release.resolve()
          await closing
        } else {
          release.resolve()
          await until(() => node.applyReplies.length === 1, 'receipt committed before owner cleanup')
          node.applyReplies[0].deliver()
          await immediate()
          t.ok(roles.every((role) => node.members[role].store.load().applied_seq === seq - 1n),
            'late Apply completion cannot resume a stopped Gate')
          await node.close()
        }
        const committed = boundary !== 'rollback on close'
        const db2Committed = committed && seq === 0n
        const receipt = readDatabase(node.paths.apply, readApply)
        t.equal(receipt.seq, db2Committed ? seq : seq - 1n)
        if (seq === 1n) {
          t.equal(readDatabase(node.paths.apply, (db) =>
            db.prepare('SELECT count(*) AS n FROM items').get().n), 0n)
        }
        let replayed = 0
        replacement = localNode(base, () => { replayed++; throw new Error('fenced Apply ran') })
        const error = await replacement.members.gate.open().catch((err) => err)
        t.equal(error.code, Err.REPAIR_NO_REPL, 'startup reports the durable repair reason')
        t.equal(replayed, 0, 'restart cannot execute setup or command work')
        t.equal(replacement.remote.length, 0, 'restart cannot participate in Raft')
        for (const role of roles) {
          const meta = readDatabase(node.paths[role], readMeta)
          t.equal(meta.repair_state, BigInt(Err.REPAIR_NO_REPL))
          t.equal(meta.applied_seq, receipt.seq, 'reconciliation imports only committed receipt progress')
          t.equal(meta.pending_cmd_seq, db2Committed && seq > 0n ? seq : null)
        }
        t.equal(calls.filter((called) => called === seq).length, 1)
      } finally {
        release.resolve()
        await node.close().catch(() => {})
        await replacement?.close().catch(() => {})
        fs.rmSync(directory, { recursive: true, force: true })
      }
      t.end()
    })
  }
}
