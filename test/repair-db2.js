import { rpcId, attemptId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { MonsterApply } from '../src/apply.js'
import { RepairDb2 } from '../src/repair/repair-db2.js'
import * as utilr from '../src/repair/utilr.js'
import { ProtocolStore, databasePaths } from '../src/storage.js'
import { createApply, readApply } from '../src/utils.js'
import { EMPTY_PATCHSET_HASH, digestCmd, entryHash } from '../src/utilm.js'
import { ZERO_HASH } from '../src/util.js'
import { pinRepairImage, packedGroupDigest } from '../src/repair/repair-pages.js'
import { encodeFrame, decodeFrame } from '../src/wire.js'
import * as Err from '../src/error.js'

const seed = Buffer.alloc(16, 7)
const turn = () => new Promise((resolve) => setImmediate(resolve))
const session = (attempt='first') => ({
  target: 'target', attempt: attemptId(attempt), leader: 'node', term: 3n, seq: 2n,
  hash: entryHash(2n, 3n, ZERO_HASH, Buffer.from(attempt)),
})

function fixture(callback, { pageSize=4096 }={}) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-apply-repair-'))
  const base = path.join(directory, 'node')
  for (const role of ['procA', 'procB']) {
    const store = new ProtocolStore(role, base)
    store.open(seed)
    store.close()
  }
  if (pageSize !== 4096) {
    const db = new DatabaseSync(databasePaths(base).apply)
    try {
      db.exec(`PRAGMA page_size=${pageSize}; BEGIN IMMEDIATE`)
      createApply(db, seed)
      db.exec('COMMIT')
    } finally { db.close() }
  }
  const replies = []
  const errors = []
  const waiting = new Map()
  const replyWaiters = new Map()
  const apply = new MonsterApply('node', (_, frame) => {
    const reply = decodeFrame(frame)
    replies.push(reply)
    if (reply.type === 'repair_db2_inventory_result') { waiting.get(reply.reply.cid)?.(reply.reply) }
    else if (reply.cid !== undefined && replyWaiters.has(reply.cid)) {
      const waiter = replyWaiters.get(reply.cid)
      replyWaiters.delete(reply.cid)
      waiter(reply)
    }
  }, base, callback ?? ((db, data, term, seq) => {
    if (seq === 0n) { db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, bytes BLOB)') }
    else { db.prepare('INSERT INTO items(bytes) VALUES (zeroblob(?))').run(Number(data.toString())) }
    return null
  }))
  apply.on('error', (error) => errors.push(error))
  let next = 0
  let tick = 0n
  const send = async (fields) => {
    const cid = fields.cid ?? rpcId(`request-${++next}`)
    const request = { ...fields, cid }
    const wait = new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        replyWaiters.delete(cid)
        reject(new Error(`reply timeout for ${request.type}`))
      }, 10_000)
      replyWaiters.set(cid, (reply) => { clearTimeout(timeout); resolve(reply) })
    })
    await apply.onReceive(encodeFrame(request), 'gate')
    return wait
  }
  const f = {
    apply, base, replies, errors, send,
    async start() {
      await send({ type: 'hello', seed })
      await send({ type: 'open' })
      await send({ type: 'ready' })
      return f.execute(0n, null)
    },
    execute(seq, items, extra={}) {
      return send({ type: 'execute', term: 3n, seq, tickCount: ++tick,
        entryHash: entryHash(seq, 3n, ZERO_HASH, Buffer.from(String(seq))), items,
        matchIndex: seq === 0n ? null : [seq - 1n, seq - 1n, seq - 1n], ...extra })
    },
    commit(seq) {
      return send({ type: 'commit', tickCount: ++tick, seq,
        entryHash: entryHash(seq, 3n, ZERO_HASH, Buffer.from(String(seq))) })
    },
    pin(identity=session(), extra={}) {
      return send({ type: 'repair_db2_pin', session: identity,
        receipt: readApply(apply.db), pages: 64, ...extra })
    },
    async work(fields) {
      const cid = rpcId(`work-${++next}`)
      let timeout
      const completion = new Promise((resolve, reject) => {
        waiting.set(cid, (reply) => { clearTimeout(timeout); waiting.delete(cid); resolve(reply) })
        timeout = setTimeout(() => { waiting.delete(cid); reject(new Error('repair work did not complete')) }, 10_000)
      })
      const ack = await send({ cid, ...fields })
      return { ack, completion }
    },
    async close() {
      await apply.close()
      fs.rmSync(directory, { recursive: true, force: true })
    },
  }
  return f
}

test('Apply repair rejects unknown requests without accepting inventory work', async (t) => {
  for (const pinned of [false, true]) {
    const replies = []
    let inventories = 0
    const repair = new RepairDb2({ _stopped: false,
      _ack(message, fields) { replies.push({ type: 'ack', cid: message.cid, ...fields }) },
      _send(message) { replies.push(message) },
    })
    const identity = session()
    if (pinned) { repair.snapshot = { key: utilr.attemptKey(identity), session: identity } }
    repair.inventory = async () => { inventories++; return { pageCount: 1, hashes: Buffer.alloc(16) } }
    const request = { type: 'repair_db2_unknown', cid: rpcId('unknown'),
      ...(pinned ? { session: identity } : {}),
    }
    repair.receive(request)
    await turn()
    t.equal(replies.length, 1, 'unknown requests produce one final reply and no deferred completion')
    t.equal(replies[0].type, 'err')
    t.equal(replies[0].code, Err.RPC_ILLEGAL, 'unknown type is rejected even without a session or snapshot')
    t.equal(replies[0].cid, request.cid)
    t.equal(inventories, 0, 'inventory work never starts')
  }
  t.end()
})

test('Apply repair pins DB2 before newer writes and hashes without blocking command execution', async (t) => {
  const f = fixture()
  let control
  try {
    await f.start()
    await f.execute(1n, [Buffer.from(String(4 * 1024 * 1024))])
    await f.commit(1n)
    const pinned = await f.pin()
    t.equal(pinned.type, 'ack')
    t.equal(pinned.receipt.seq, 1n)
    t.equal(pinned.pageSize, 4096)
    control = pinRepairImage(databasePaths(f.base).apply)
    const work = await f.work({ type: 'repair_db2_inventory', session: session() })
    t.equal(work.ack.accepted, true, 'acceptance arrives before hashing starts')
    t.notOk(f.replies.some((reply) => reply.type === 'repair_db2_inventory_result'), 'no synchronous completion')
    const command = await f.execute(3n, [Buffer.from('65536')])
    t.equal(command.type, 'ack', 'normal Apply work runs while the inventory is pending')
    const result = await work.completion
    t.notOk(result.error)
    t.deepEqual(result.result, await control.inventory(64), 'inventory uses the earlier pinned view')
    t.ok(Number(f.apply.db.prepare('PRAGMA page_count').get().page_count) > pinned.pageCount)
    const repeated = await f.pin(session(), { receipt: pinned.receipt })
    t.equal(repeated.pageCount, pinned.pageCount, 'duplicate pin retains the original snapshot')
    const read = await f.send({ type: 'repair_db2_read', session: session(), group: 0 })
    t.equal(read.type, 'ack')
    t.deepEqual(packedGroupDigest(read.start, read.count, read.kinds, read.pages),
      result.result.hashes.subarray(0, 16), 'donated bytes match the voted group')
    t.equal(f.errors.length, 0)
  } finally { control?.close(); await f.close() }
  t.end()
})

test('Apply returns a complete configured group even above 256 pages with 64 KiB pages', async (t) => {
  const f = fixture(undefined, { pageSize: 65536 })
  try {
    await f.start()
    await f.execute(1n, [Buffer.from(String(280 * 65536))])
    await f.commit(1n)
    const pinned = await f.pin(session(), { pages: 257 })
    t.equal(pinned.pageSize, 65536)
    t.ok(pinned.pageCount > 257, 'the snapshot spans a full large group and a final shorter group')
    const inventory = await f.work({ type: 'repair_db2_inventory', session: session() })
    await inventory.completion
    const result = await f.send({ type: 'repair_db2_read', session: session(), group: 0 })
    t.equal(result.type, 'ack', 'the read returns its data in the ordinary ACK')
    t.notOk(result.accepted, 'there is no separate admission ACK')
    t.equal(result.start, 1)
    t.equal(result.count, 257, 'one reply carries every page in the configured group')
    t.equal(result.kinds.byteLength, 257)
    t.equal(result.pages.byteLength, 257 * 65536)
    const last = await f.send({ type: 'repair_db2_read', session: session(), group: 1 })
    t.equal(last.start, 258)
    t.equal(last.count, pinned.pageCount - 257, 'the last group ends at the pinned snapshot page count')
    t.equal(last.pages.byteLength, (pinned.pageCount - 257) * 65536)
    for (const group of [2, Number.MAX_SAFE_INTEGER]) {
      const invalid = await f.send({ type: 'repair_db2_read', session: session(), group })
      t.equal(invalid.type, 'err')
      t.equal(invalid.code, Err.RPC_ILLEGAL, 'a group beyond the snapshot is rejected')
    }
    await turn()
    t.equal(f.replies.filter((reply) => reply.cid === result.cid).length, 1, 'the read has one final reply')
    t.equal(f.replies.filter((reply) => reply.type === 'repair_db2_inventory_result').length, 1,
      'only the inventory emits a deferred result')
    t.equal(f.errors.length, 0, 'bad group bounds do not stop ordinary Apply')
  } finally { await f.close() }
  t.end()
})

test('Apply repair reads require a nonnegative integer group instead of a page range', (t) => {
  const request = { type: 'repair_db2_read', cid: rpcId('read-group'), session: session(), group: 0 }
  t.equal(utilr.validateRepairApplyRequest(request), request)
  for (const group of [undefined, -1, 0.5, '0']) {
    t.throws(() => utilr.validateRepairApplyRequest({ ...request, group }),
      (error) => error.code === Err.RPC_ILLEGAL)
  }
  const { group, ...withoutGroup } = request
  t.throws(() => utilr.validateRepairApplyRequest({ ...withoutGroup, start: 1, count: 64 }),
    (error) => error.code === Err.RPC_ILLEGAL, 'the old page-range request is not a group request')
  t.end()
})

test('Apply repair pin checks receipt coordinates while leaving digest disagreement to page voting', async (t) => {
  const f = fixture()
  try {
    await f.start()
    const receipt = readApply(f.apply.db)
    const wrongSequence = await f.pin(session(), { receipt: { ...receipt, seq: receipt.seq + 1n } })
    t.equal(wrongSequence.type, 'err')
    t.equal(wrongSequence.code, Err.MONSTER_ILLEGAL)
    t.equal(f.apply._repair.snapshot, null, 'failed pin closes its reader')
    const wrongHash = await f.pin(session(), { receipt: { ...receipt, entry_hash: Buffer.alloc(16, 1) } })
    t.equal(wrongHash.code, Err.MONSTER_ILLEGAL)
    const differentDigest = await f.pin(session(), { receipt: { ...receipt, local_digest: Buffer.alloc(16, 2) } })
    t.equal(differentDigest.type, 'ack')
    t.deepEqual(differentDigest.receipt.local_digest, Buffer.from(receipt.local_digest), 'reply reports actual receipt')
    const wrongPages = await f.pin(session(), { pages: 128 })
    t.equal(wrongPages.type, 'err')
    t.equal(wrongPages.code, Err.MONSTER_ILLEGAL, 'duplicate pin with different pages is rejected')
    const wrongDupReceipt = await f.pin(session(), { receipt: { ...receipt, seq: receipt.seq + 1n } })
    t.equal(wrongDupReceipt.type, 'err')
    t.equal(wrongDupReceipt.code, Err.MONSTER_ILLEGAL, 'duplicate pin with different receipt is rejected')
    t.equal(f.errors.length, 0, 'operation rejection does not stop ordinary Apply')
    t.equal((await f.execute(1n, [Buffer.from('8')])).type, 'ack')
  } finally { await f.close() }
  t.end()
})

test('accepted inventory failures use the typed completion without stopping Apply', async (t) => {
  const f = fixture()
  try {
    await f.start()
    const applyPath = databasePaths(f.base).apply
    const walPath = `${applyPath}-wal`
    if (fs.existsSync(walPath) && fs.statSync(walPath).size > 0) {
      f.apply.db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    }
    // Set header freelist count (bytes 36..40) larger than page_count so pin succeeds
    // (reads page 1 only) while inventory's freelist validation throws MONSTER_CORRUPT.
    const fd = fs.openSync(applyPath, 'r+')
    const bad = Buffer.alloc(4)
    bad.writeUInt32BE(0x00ff_ffff)
    fs.writeSync(fd, bad, 0, 4, 36)
    fs.closeSync(fd)
    await f.pin()
    const work = await f.work({ type: 'repair_db2_inventory', session: session() })
    t.equal(work.ack.accepted, true)
    const result = await work.completion
    t.equal(result.error.code, Err.MONSTER_CORRUPT)
    t.notOk(result.result)
    const notification = f.replies.find((reply) => reply.type === 'repair_db2_inventory_result')
    t.equal(utilr.validateRepairInventoryResult(notification), notification)
    t.equal((await f.execute(1n, [Buffer.from('8')])).type, 'ack')
    t.equal(f.errors.length, 0)
  } finally { await f.close() }
  t.end()
})

test('Apply retires release-before-pin and cancels accepted work without reopening old readers', async (t) => {
  const f = fixture()
  try {
    await f.start()
    const identity = session()
    const { seq, hash, ...attempt } = identity
    t.equal((await f.send({ type: 'repair_db2_release', session: attempt })).type, 'ack')
    t.equal((await f.pin(identity)).code, Err.NODE_NOT_OPEN, 'delayed pin cannot resurrect a released attempt')
    const next = session('second')
    await f.pin(next)
    t.equal(f.apply._repair.isReaderOpen, true, 'worker reader is open after pin')
    const ack = await f.send({ type: 'repair_db2_inventory', cid: rpcId('cancelled-work'), session: next })
    t.equal(ack.accepted, true)
    await f.send({ type: 'repair_db2_release', session: next })
    t.equal(f.apply._repair.isReaderOpen, false, 'release ACK follows actual reader closure')
    const read = await f.send({ type: 'repair_db2_read', session: next, group: 0 })
    t.equal(read.type, 'err')
    t.equal(read.code, Err.NODE_NOT_OPEN, 'a read of a retired snapshot fails in its ordinary reply')
    await turn()
    await turn()
    t.notOk(f.replies.some((reply) => reply.type === 'repair_db2_inventory_result' &&
      reply.reply.cid === rpcId('cancelled-work')),
      'retired work emits no stale completion')
    const third = session('third')
    await f.pin(third)
    await f.send({ type: 'repair_db2_release', session: next })
    t.equal(f.apply._repair.snapshot.session.attempt, attemptId('third'), 'old release cannot close a newer reader')
    const wrongBoundary = await f.send({ type: 'repair_db2_inventory', session: { ...third, seq: 9n } })
    t.equal(wrongBoundary.code, Err.MONSTER_ILLEGAL)
    t.equal(f.errors.length, 0)
  } finally { await f.close() }
  t.end()
})

test('Apply close releases its repair reader before waiting for an unfinished application callback', async (t) => {
  let finish
  const held = new Promise((resolve) => { finish = resolve })
  const f = fixture(async (db, data, term, seq) => {
    if (seq === 0n) { db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY)'); return }
    await held
  })
  try {
    await f.start()
    await f.pin()
    t.equal(f.apply._repair.isReaderOpen, true)
    const command = f.apply.onReceive(encodeFrame({
      cid: rpcId('held-cmd'),
      type: 'execute',
      term: 3n,
      seq: 1n,
      tickCount: 2n,
      entryHash: entryHash(1n, 3n, ZERO_HASH, Buffer.from('1')),
      items: [Buffer.from('held')],
      matchIndex: [0n, 0n, 0n],
    }), 'gate')
    await turn()
    const closing = f.apply.close()
    await turn()
    t.equal(f.apply._repair.isReaderOpen, false, 'snapshot does not wait for application cleanup')
    finish()
    await command
    await closing
    t.equal(f.apply.db, null)
  } finally { finish(); await f.close() }
  t.end()
})

test('release interrupts an inventory in flight and leaves the writer usable', async (t) => {
  const f = fixture()
  try {
    await f.start()
    await f.execute(1n, [Buffer.from(String(16 * 1024 * 1024))])
    await f.commit(1n)
    await f.pin()
    await f.send({ type: 'repair_db2_inventory', cid: rpcId('interrupted-inventory'), session: session() })
    await f.send({ type: 'repair_db2_release', session: session() })
    t.equal(f.apply._repair.isReaderOpen, false, 'reader is closed after release ACK')
    await turn()
    await turn()
    t.notOk(f.replies.some((reply) => reply.type === 'repair_db2_inventory_result' &&
      reply.reply.cid === rpcId('interrupted-inventory')))
    t.equal((await f.execute(3n, [Buffer.from('16')])).type, 'ack')
    t.equal(f.errors.length, 0)
  } finally { await f.close() }
  t.end()
})

for (const nominee of ['node', 'peer']) {
  test(`repair_complete returns ${nominee === 'node' ? 1 : 0} without invoking the application`, async (t) => {
    let calls = 0
    const f = fixture((db) => { calls++; db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY)') })
    try {
      await f.start()
      const result = await f.execute(1n, [], { repairComplete: nominee })
      const outcome = nominee === 'node' ? 1 : 0
      t.equal(result.type, 'ack')
      t.deepEqual(result.outcomes, [[0, outcome]])
      t.equal(calls, 1, 'only setup invokes the callback')
      t.deepEqual(result.patchsetHash, EMPTY_PATCHSET_HASH, 'internal repair_complete emits empty patchsetHash')
      t.deepEqual(result.receipt.local_digest, digestCmd(3n, 1n, EMPTY_PATCHSET_HASH, [
        { status: 'fulfilled', result: outcome },
      ]), 'the ordinary durable receipt includes the internal outcome')
    } finally { await f.close() }
    t.end()
  })
}
