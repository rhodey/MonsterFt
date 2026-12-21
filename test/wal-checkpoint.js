import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import {
  DEFAULT_WAL_CHECKPOINT_MS,
  DEFAULT_WAL_JOURNAL_BYTES,
  WalCheckpointer,
  configureManagedWal,
  walCheckpointIntervalMs,
  walJournalBytes,
} from '../src/wal/checkpoint.js'
import { MonsterApply } from '../src/apply.js'
import { MonsterProc } from '../src/proc.js'
import { Gate } from '../src/gate.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

async function waitFor(predicate, timeoutMs = 3_000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (predicate()) { return true }
    await delay(15)
  }
  return predicate()
}

function tempDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix))
}

test('WAL env vars read and validate FT_WAL_CHECKPOINT_MS and FT_WAL_JOURNAL_BYTES', (t) => {
  const prevMs = process.env.FT_WAL_CHECKPOINT_MS
  const prevBytes = process.env.FT_WAL_JOURNAL_BYTES
  try {
    delete process.env.FT_WAL_CHECKPOINT_MS
    delete process.env.FT_WAL_JOURNAL_BYTES
    t.equal(walCheckpointIntervalMs(), DEFAULT_WAL_CHECKPOINT_MS)
    t.equal(walJournalBytes(), DEFAULT_WAL_JOURNAL_BYTES)
    process.env.FT_WAL_CHECKPOINT_MS = '250'
    process.env.FT_WAL_JOURNAL_BYTES = '1048576'
    t.equal(walCheckpointIntervalMs(), 250)
    t.equal(walJournalBytes(), 1_048_576)
    for (const bad of ['0', '-5', 'abc', '1.5', '']) {
      process.env.FT_WAL_CHECKPOINT_MS = bad
      t.throws(() => walCheckpointIntervalMs(), { code: Err.ARGUMENT_ILLEGAL }, `rejects ms=${JSON.stringify(bad)}`)
      process.env.FT_WAL_JOURNAL_BYTES = bad
      t.throws(() => walJournalBytes(), { code: Err.ARGUMENT_ILLEGAL }, `rejects bytes=${JSON.stringify(bad)}`)
    }
  } finally {
    if (prevMs === undefined) { delete process.env.FT_WAL_CHECKPOINT_MS }
    else { process.env.FT_WAL_CHECKPOINT_MS = prevMs }
    if (prevBytes === undefined) { delete process.env.FT_WAL_JOURNAL_BYTES }
    else { process.env.FT_WAL_JOURNAL_BYTES = prevBytes }
  }
  t.end()
})

test('WalCheckpointer drains WAL passively without blocking pinned readers and truncates on reset', async (t) => {
  const dir = tempDir('ft-wal-ckpt-')
  const dbPath = path.join(dir, 'managed.db')
  const errors = []
  let writer = null
  let reader = null
  let ckpt = null
  try {
    writer = new DatabaseSync(dbPath, { readBigInts: true })
    writer.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;')
    configureManagedWal(writer)
    t.equal(Number(writer.prepare('PRAGMA wal_autocheckpoint').get().wal_autocheckpoint), 0)
    t.equal(Number(writer.prepare('PRAGMA journal_size_limit').get().journal_size_limit), DEFAULT_WAL_JOURNAL_BYTES)
    writer.exec('CREATE TABLE t(x BLOB);')

    // Pin a reader snapshot before writing WAL frames.
    reader = new DatabaseSync(dbPath, { readOnly: true, readBigInts: true })
    reader.exec('BEGIN')
    reader.prepare('SELECT count(*) FROM t').get()

    const ins = writer.prepare('INSERT INTO t VALUES (?)')
    writer.exec('BEGIN IMMEDIATE')
    for (let i = 0; i < 64; i++) { ins.run(Buffer.alloc(4096, i & 0xff)) }
    writer.exec('COMMIT')

    ckpt = new WalCheckpointer(dbPath, {
      intervalMs: 25,
      onError: (err) => errors.push(err),
    })

    // While reader is pinned, passive checkpointing must not error or block writes.
    await delay(100)
    t.deepEqual(errors, [], 'pinned reader does not cause checkpointer errors')
    writer.exec('BEGIN IMMEDIATE')
    ins.run(Buffer.alloc(4096, 0xaa))
    writer.exec('COMMIT')

    // Release reader snapshot; background PASSIVE checkpointer drains the WAL.
    reader.exec('COMMIT')
    reader.close()
    reader = null

    const drained = await waitFor(() => {
      const info = writer.prepare('PRAGMA wal_checkpoint(PASSIVE)').get()
      return info.busy === 0n && info.log === info.checkpointed && info.log > 0n
    })
    t.ok(drained, 'background PASSIVE checkpointer drained WAL after reader released')
    t.deepEqual(errors, [])
  } finally {
    if (reader !== null) { try { reader.close() } catch { } }
    if (ckpt !== null) { await ckpt.close() }
    if (writer !== null) { try { writer.close() } catch { } }
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('WalCheckpointer propagates worker errors, unexpected exits, and corruption codes', async (t) => {
  const dir = tempDir('ft-wal-fail-')
  const dbPath = path.join(dir, 'dummy.db')
  const corruptWorker = path.join(dir, 'corrupt-worker.mjs')
  const crashWorker = path.join(dir, 'crash-worker.mjs')
  fs.writeFileSync(corruptWorker, `
    import { parentPort } from 'node:worker_threads'
    parentPort.postMessage({ type: 'error', message: 'database disk image is malformed', errcode: 11 })
    process.exit(1)
  `)
  fs.writeFileSync(crashWorker, 'process.exit(7)\n')
  try {
    const corruptErrors = []
    const c1 = new WalCheckpointer(dbPath, {
      intervalMs: 50,
      workerUrl: new URL(`file://${corruptWorker}`),
      onError: (err) => corruptErrors.push(err),
    })
    t.ok(await waitFor(() => corruptErrors.length === 1), 'corrupt worker failure reported')
    t.equal(corruptErrors[0].code, Err.REPAIR_CORRUPT, 'SQLITE_CORRUPT maps to REPAIR_CORRUPT')
    t.equal(corruptErrors[0].sqlCode, 11)
    await c1.close()
    t.equal(corruptErrors.length, 1, 'failure reported exactly once')

    const crashErrors = []
    const c2 = new WalCheckpointer(dbPath, {
      intervalMs: 50,
      workerUrl: new URL(`file://${crashWorker}`),
      onError: (err) => crashErrors.push(err),
    })
    t.ok(await waitFor(() => crashErrors.length === 1), 'unexpected worker exit reported')
    t.equal(crashErrors[0].code, Err.SQLITE_ERROR)
    t.match(crashErrors[0].message, /exited unexpectedly \(7\)/)
    await c2.close()
    t.equal(crashErrors.length, 1)
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('WalCheckpointer converges under active writes and truncates post-pin WAL to journal_size_limit', async (t) => {
  const dir = tempDir('ft-wal-conv-')
  const dbPath = path.join(dir, 'managed.db')
  const errors = []
  let writer = null
  let reader = null
  let ckpt = null
  try {
    writer = new DatabaseSync(dbPath, { readBigInts: true })
    writer.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;')
    configureManagedWal(writer, 1_048_576)
    writer.exec('CREATE TABLE t(id INTEGER PRIMARY KEY, x BLOB);')

    ckpt = new WalCheckpointer(dbPath, {
      intervalMs: 25,
      journalBytes: 1_048_576,
      onError: (err) => errors.push(err),
    })

    // Pin a reader snapshot so WAL grows well beyond 1 MiB.
    reader = new DatabaseSync(dbPath, { readOnly: true, readBigInts: true })
    reader.exec('BEGIN')
    reader.prepare('SELECT count(*) FROM t').get()

    const ins = writer.prepare('INSERT INTO t VALUES (?, ?)')
    writer.exec('BEGIN IMMEDIATE')
    for (let i = 0; i < 1200; i++) { ins.run(i, Buffer.alloc(4096, i & 0xff)) }
    writer.exec('COMMIT')

    const pinnedSize = fs.statSync(`${dbPath}-wal`).size
    t.ok(pinnedSize > 1_048_576, `pinned WAL grew beyond 1 MiB limit (${pinnedSize} bytes)`)

    // Release reader; background PASSIVE converges and writer-side maybeFinishReset wraps & truncates to 1 MiB.
    reader.exec('COMMIT')
    reader.close()
    reader = null

    let nextId = 1200
    const truncated = await waitFor(() => {
      writer.exec('BEGIN IMMEDIATE')
      ins.run(nextId++, Buffer.alloc(64, 0x77))
      writer.exec('COMMIT')
      ckpt.maybeFinishReset(writer)
      return fs.statSync(`${dbPath}-wal`).size <= 1_048_576
    }, 5_000)
    t.ok(truncated, 'post-pin WAL drained off-thread, reset, and truncated to journal_size_limit')
    t.deepEqual(errors, [])
  } finally {
    if (reader !== null) { try { reader.close() } catch { } }
    if (ckpt !== null) { await ckpt.close() }
    if (writer !== null) { try { writer.close() } catch { } }
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('Apply and Proc fail fatally when their background WAL checkpointer fails', async (t) => {
  const dir = tempDir('ft-wal-fatal-')
  const base = path.join(dir, 'node')
  const procs = {}
  const procErrors = {}
  const applyErrors = []
  let gate = null
  let apply = null
  const nodes = ['a', 'b', 'c']
  const prev = process.env.FT_WAL_CHECKPOINT_MS
  process.env.FT_WAL_CHECKPOINT_MS = '50'
  try {
    const localSend = (to, frame) => {
      if (to === 'gate') { throw new Error('unexpected gate target') }
      if (to === 'apply') { apply.onReceive(frame, 'gate'); return }
      procs[to].onReceive(frame, 'gate')
    }
    const fromOwner = (role) => (to, frame) => {
      if (to === 'gate') { gate.onReceive(frame, role) }
    }
    for (const role of ['procA', 'procB', 'procC']) {
      procErrors[role] = []
      procs[role] = new MonsterProc(role, 'a', nodes, fromOwner(role), base, {
        electionTimeout: 100, appendTimeout: 500,
      })
      procs[role].on('error', (err) => procErrors[role].push(err))
    }
    apply = new MonsterApply('a', fromOwner('apply'), base, () => 'ok')
    apply.on('error', (err) => applyErrors.push(err))
    gate = new Gate('a', nodes, () => {}, localSend, {
      tickInterval: 50, localTimeout: 500, firstEver: true,
    })
    gate.on('error', () => {})

    await gate.open()
    t.ok(apply._checkpointer !== null, 'Apply started background WAL checkpointer')
    t.ok(procs.procA._checkpointer !== null, 'ProcA started background WAL checkpointer')

    // Force ProcA's checkpointer worker to die unexpectedly -> ProcA must fail fatally.
    procs.procA._checkpointer._worker.terminate()
    t.ok(await waitFor(() => !procs.procA.isOpen && procErrors.procA.length > 0),
      'ProcA transitions to fatal closed state when its checkpointer dies')
    t.equal(procErrors.procA[0].code, Err.SQLITE_ERROR)

    // Force Apply's checkpointer worker to die unexpectedly -> Apply must fail fatally.
    apply._checkpointer._worker.terminate()
    t.ok(await waitFor(() => !apply.isOpen && applyErrors.length > 0),
      'Apply transitions to fatal closed state when its checkpointer dies')
    t.equal(applyErrors[0].code, Err.SQLITE_ERROR)
  } finally {
    if (prev === undefined) { delete process.env.FT_WAL_CHECKPOINT_MS }
    else { process.env.FT_WAL_CHECKPOINT_MS = prev }
    try { await gate?.close() } catch { }
    for (const role of ['procA', 'procB', 'procC']) { try { procs[role]?.close() } catch { } }
    try { await apply?.close() } catch { }
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})
