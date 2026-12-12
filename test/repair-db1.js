import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { RepairDb1 } from '../src/repair/repair-db1.js'
import { readDb1Image } from '../src/dbpage.js'
import * as Err from '../src/error.js'
import { rpcId, attemptId } from './fixtures/rpc-id.js'
import { until } from './helper.js'

const turn = () => new Promise((resolve) => setImmediate(resolve))
const prepareFixture = (prepare) => {
  const replies = []
  const repair = new RepairDb1({ _stopped: false,
    _ack(message, fields) { replies.push({ type: 'ack', cid: message.cid, ...fields }) },
    _send(message) { replies.push(message) },
  })
  const session = { target: 'b', leader: 'a', attempt: attemptId('attempt'), term: 1n,
    seq: 4n, hash: Buffer.alloc(16, 1) }
  const image = { pageSize: 4096, pageCount: 2, autoVacuum: 0, prepare,
    closed: false, close() { this.closed = true },
  }
  const state = { session, image, error: null, preparation: null,
    abort: new AbortController(), next: 1, last: null }
  repair.active = state
  const request = { type: 'repair_db1_prepare', cid: rpcId('prepare'), session }
  return { repair, replies, state, request }
}

test('DB1 preparation retains an asynchronous failure locally until ordered completion', async (t) => {
  const error = new Err.ErrorWithCode('preparation failed', Err.MONSTER_CORRUPT)
  const f = prepareFixture(async () => { throw error })
  try {
    f.repair.prepare(f.request)
    t.deepEqual(f.replies, [{ type: 'ack', cid: f.request.cid, accepted: true }])
    const notice = await until(() => f.replies.find((reply) => reply.type === 'repair_db1_prepare_result'),
      'failed DB1 preparation')
    t.deepEqual(notice, { type: 'repair_db1_prepare_result', cid: f.request.cid, session: f.request.session },
      'the notice contains no result or error bytes')
    const retained = f.state.preparation
    t.equal(retained.error.code, Err.MONSTER_CORRUPT)
    t.equal(retained.error.message, 'preparation failed')
    t.equal(f.repair.finishPrepare(), retained, 'ordered completion consumes this Proc\'s own outcome')
    t.equal(f.state.preparation, null)
  } finally { f.repair.close() }
  t.end()
})

test('releasing DB1 during preparation closes the image and suppresses a late completion', async (t) => {
  let finish
  let started = false
  const held = new Promise((resolve) => { finish = resolve })
  const f = prepareFixture(async () => { started = true; await held })
  try {
    f.repair.prepare(f.request)
    await turn()
    t.ok(started, 'preparation has started and remains pending')
    f.repair.release(f.request.session)
    t.equal(f.state.image.closed, true)
    t.equal(f.state.abort.signal.aborted, true)
    finish()
    await turn()
    t.equal(f.repair.active, null)
    t.equal(f.state.preparation, null)
    t.deepEqual(f.replies, [{ type: 'ack', cid: f.request.cid, accepted: true }],
      'retired preparation sends no result notification')
  } finally { finish(); f.repair.close() }
  t.end()
})

test('old DB1 preparation requests and completions cannot overwrite a newer session outcome', async (t) => {
  let finish
  let calls = 0
  const held = new Promise((resolve) => { finish = resolve })
  const f = prepareFixture(async () => { calls++; await held })
  try {
    f.repair.prepare(f.request)
    await turn()
    t.equal(calls, 1)
    f.repair.close()
    const outcome = { result: { pageSize: 4096, pageCount: 3, autoVacuum: 0 } }
    const current = { ...f.state, session: { ...f.request.session, attempt: attemptId('next-attempt') },
      image: { ...f.state.image, closed: false }, abort: new AbortController(), preparation: outcome,
    }
    f.repair.active = current
    f.repair.prepare({ ...f.request, cid: rpcId('late-prepare') })
    finish()
    await turn()
    t.equal(calls, 1, 'the delayed request does not run preparation for the new session')
    t.deepEqual(f.replies.map((reply) => reply.type), ['ack', 'ack'],
      'neither the old request nor its pending completion emits a result')
    t.equal(f.repair.finishPrepare(), outcome, 'the newer local outcome is preserved')
  } finally { finish(); f.repair.close() }
  t.end()
})

test('DB1 preparation is asynchronous while synchronous batches retain the snapshot and retry digest', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-repair-proc-'))
  const filename = path.join(directory, 'db1')
  const db = new DatabaseSync(filename, { readBigInts: true })
  const replies = []
  const owner = { role: 'procA', _stopped: false, store: { paths: { procA: filename } },
    _ack(message, fields) { replies.push({ type: 'ack', cid: message.cid, ...fields }) },
    _send(message) { replies.push(message) },
  }
  const repair = new RepairDb1(owner)
  const session = { target: 'b', leader: 'a', attempt: attemptId('attempt'), term: 1n,
    seq: 4n, hash: Buffer.alloc(16, 1) }
  try {
    db.exec(`PRAGMA page_size=1024; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
      CREATE TABLE items(id INTEGER PRIMARY KEY, data BLOB);
      INSERT INTO items VALUES(1, zeroblob(12000)), (2, zeroblob(5000));
      DELETE FROM items WHERE id=2`)
    repair.pin(session)
    const expected = readDb1Image(repair.active.image.db)
    const pages = [...expected.pages()].map(({ pgno, type, canonical }) =>
      ({ pgno, type, canonical: Buffer.from(canonical) }))
    repair.prepare({ type: 'repair_db1_prepare', cid: rpcId('prepare'), session })
    t.deepEqual(replies, [{ type: 'ack', cid: rpcId('prepare'), accepted: true }],
      'acceptance precedes preparation completion')
    const completed = await until(() => replies.find((reply) => reply.type === 'repair_db1_prepare_result'), 'DB1 preparation')
    t.deepEqual(completed, { type: 'repair_db1_prepare_result', cid: rpcId('prepare'), session },
      'Gate receives only the completed job identity')
    const info = repair.finishPrepare().result
    t.equal(info.pageCount, expected.pageCount)
    t.equal(repair.active.preparation, null, 'ordered completion consumes the local outcome')

    db.exec('INSERT INTO items VALUES(3, zeroblob(64000))')
    t.ok(Number(db.prepare('PRAGMA page_count').get().page_count) > expected.pageCount,
      'the live DB1 advances beyond the donated snapshot')
    db.exec('BEGIN IMMEDIATE')
    const donated = []
    let last
    for (let start = 1; start <= expected.pageCount; start += 3) {
      const count = Math.min(3, expected.pageCount - start + 1)
      last = repair.read(session, start, count)
      donated.push(...last.pages)
      if (start === 1) {
        t.deepEqual(repair.read(session, start, count), last, 'retrying the first batch returns the same pages')
      }
    }
    t.deepEqual(donated, pages, 'synchronous batches use the pinned reader while the live connection has a write transaction')
    t.deepEqual(last.complete, { pageCount: expected.pageCount, digest: expected.digest },
      'the final digest hashes every original page exactly once despite the retry')
    t.deepEqual(repair.read(session, repair.active.last.start, repair.active.last.count), last,
      'retrying the final batch retains its completion digest')
    db.exec('COMMIT')
    repair.release(session)
    t.throws(() => repair.read(session, 1, 1), (error) => error.code === Err.REPAIR_FAILED,
      'retired snapshots cannot serve later reads')
  } finally {
    repair.close()
    db.close()
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})
