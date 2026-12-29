import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { MonsterApply } from '../src/apply.js'
import { ProtocolStore, databasePaths } from '../src/storage.js'
import { readApply } from '../src/utils.js'
import { readDb2Image } from '../src/dbpage.js'
import { entryHash } from '../src/utilm.js'
import { ZERO_HASH } from '../src/util.js'
import { hash } from '../src/util.js'
import { encodeFrame, decodeFrame } from '../src/wire.js'
import * as Err from '../src/error.js'

function callback(db, data, term, seq) {
  if (seq === 0n) {
    db.exec(`
      CREATE TABLE items(id INTEGER PRIMARY KEY,k INTEGER NOT NULL,v BLOB NOT NULL);
      CREATE INDEX items_k ON items(k);
      CREATE TABLE labels(k TEXT PRIMARY KEY,v BLOB) WITHOUT ROWID;
      CREATE TABLE history(id INTEGER PRIMARY KEY AUTOINCREMENT,v TEXT);
      CREATE TABLE scratch(id INTEGER PRIMARY KEY,v BLOB);
    `)
    return null
  }
  const { index, fail } = JSON.parse(data.toString())
  if (fail) {
    db.exec('UPDATE items SET v=zeroblob(15000)')
    throw new Err.ErrorWithCode('rollback item', 123)
  }
  const value = Buffer.alloc(300 + index % 7 * 1300, index % 251)
  db.prepare(`INSERT INTO items VALUES(?,?,?) ON CONFLICT(id)
    DO UPDATE SET k=excluded.k,v=excluded.v`).run(index % 48, index * 13 % 11, value)
  db.prepare('INSERT OR REPLACE INTO labels VALUES(?,?)').run(`key-${index % 29}`, value)
  db.prepare('INSERT INTO history(v) VALUES(?)').run(`command-${index}`)
  if (index % 3 === 0) {
    db.prepare('DELETE FROM items WHERE id=?').run((index + 7) % 48)
  }
  if (index % 12 === 0) {
    const insert = db.prepare('INSERT INTO scratch VALUES(?,?)')
    for (let id = 0; id < 24; id++) { insert.run(id, Buffer.alloc(5000, index % 251)) }
    db.exec('DELETE FROM scratch')
  }
  return index
}

function member(base, id) {
  const generations = []
  const errors = []
  let apply
  let tick = 0n
  let cid = 0
  const replies = []
  const request = async (msg) => {
    const request = { cid: rpcId(`request-${++cid}`), ...msg }
    await apply.onReceive(encodeFrame(request), 'gate')
    const reply = replies.find((reply) => reply.cid === request.cid)
    if (!reply) { throw errors.at(-1) ?? new Error(`missing ${request.type} completion`) }
    return reply
  }
  return {
    generations, errors, paths: databasePaths(base),
    get db() { return apply.db },
    async open() {
      if (apply) { await apply.close() }
      const seed = hash(Buffer.from(`generation:${id}:${generations.length}`))
      generations.push(seed)
      for (const role of ['procA', 'procB']) {
        const store = new ProtocolStore(role, base)
        try { store.open(seed) } finally { store.close() }
      }
      apply = new MonsterApply(id, (to, frame) => replies.push(decodeFrame(frame)), base, callback)
      apply.on('error', (error) => errors.push(error))
      await request({ type: 'hello', seed })
      await request({ type: 'open' })
      await request({ type: 'ready' })
      apply.db.exec(`PRAGMA wal_autocheckpoint=0; PRAGMA secure_delete=OFF;
        PRAGMA cache_size=50; PRAGMA cache_spill=ON;`)
    },
    async execute(seq, index=0) {
      const items = seq === 0n ? null : [Buffer.from(JSON.stringify({ index }))]
      if (items && index % 5 === 0) { items.push(Buffer.from(JSON.stringify({ index, fail: true }))) }
      const eh = entryHash(seq, 7n, ZERO_HASH, Buffer.from(`entry:${seq}`))
      const reply = await request({
        type: 'execute', term: 7n, seq, tickCount: ++tick,
        entryHash: eh, items,
        matchIndex: seq === 0n ? null : [0n, 0n, seq - 1n],
      })
      if (seq > 0n) {
        await request({ type: 'commit', tickCount: ++tick, seq, entryHash: eh })
      }
      return reply
    },
    async close() { if (apply) { await apply.close() } },
  }
}

// Only these small test fixtures retain pages after their snapshot is closed.
function snapshot(db) {
  db.exec('BEGIN')
  try {
    const image = readDb2Image(db)
    const pages = [...image.pages()]
    return {
      ...image, pages, receipt: readApply(db),
      frames: pages.map(({ pgno, type, canonical }) => encodeFrame({ pgno, type, data: canonical })),
    }
  } finally { db.exec('ROLLBACK') }
}

function freshSnapshot(filename) {
  const db = new DatabaseSync(filename, { readOnly: true, readBigInts: true })
  try { return snapshot(db) } finally { db.close() }
}

function agree(t, members, label) {
  const views = members.map((member) => freshSnapshot(member.paths.apply))
  for (let i = 1; i < views.length; i++) {
    t.deepEqual(views[i].digest, views[0].digest, `${label}: member ${i} canonical DB2 matches`)
    t.deepEqual(views[i].receipt, views[0].receipt, `${label}: shared receipts match`)
    t.deepEqual(Buffer.concat(views[i].frames), Buffer.concat(views[0].frames),
      `${label}: canonical page RPC bytes and checksums match`)
  }
  return views
}

test('production DB2 pages remain equal through unequal Apply restarts, rollback and receipt widths', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-db2-pages-'))
  const members = ['a', 'b', 'c'].map((id) => member(path.join(directory, id), id))
  let previousFree = new Set()
  let sawFree = false
  let reusedFree = false
  try {
    for (const member of members) { await member.open(); await member.execute(0n) }
    const initial = agree(t, members, 'setup')
    const generationRoots = initial.map((view) => view.pages.find((page) => page.type === 2).pgno)
    t.deepEqual(generationRoots, Array(3).fill(generationRoots[0]), 'generation pages occupy the same page number')
    t.notDeepEqual(initial[0].pages[generationRoots[0] - 1].raw,
      initial[1].pages[generationRoots[1] - 1].raw, 'raw generation pages contain different local generations')
    const widths = [255n, 256n, 32767n, 32768n, 65535n, 65536n, 8388607n, 8388608n,
      2147483647n, 2147483648n, 140737488355327n, 140737488355328n,
      72057594037927935n, 72057594037927936n, 4611686018427387904n, 9223372036854775807n]
    const sequences = [...Array.from({ length: 160 }, (_, i) => BigInt(i + 1)), ...widths]
    for (const [offset, seq] of sequences.entries()) {
      const index = offset + 1
      if (index % 7 === 0) { await members[1].open() }
      if (index % 11 === 0) { await members[2].open() }
      const replies = []
      for (const member of members) { replies.push(await member.execute(seq, index)) }
      const outcomes = [[0, index]]
      if (index % 5 === 0) { outcomes.push([1, 'rollback item', 123, null]) }
      t.deepEqual(replies.map((reply) => reply.outcomes.map((outcome) => outcome.slice(0, 4))),
        Array(3).fill(outcomes), `seq ${seq}: all members execute the same success and rollback items`)
      t.deepEqual(replies.map((reply) => reply.receipt.local_digest),
        Array(3).fill(replies[0].receipt.local_digest), `seq ${seq}: session-derived command digests match`)
      if (index % 13 === 0) { members[1].db.exec('PRAGMA wal_checkpoint(TRUNCATE)') }
      if (index % 17 === 0) { members[2].db.exec('PRAGMA wal_checkpoint(FULL)') }
      const views = agree(t, members, `seq ${seq}`)
      const free = new Set(views[0].pages.filter((page) => page.type === 3).map((page) => page.pgno))
      sawFree ||= free.size > 0
      reusedFree ||= views[0].pages.some((page) => page.type === 0 && previousFree.has(page.pgno))
      previousFree = free
      if (index % 20 === 0) {
        for (const [i, member] of members.entries()) {
          t.deepEqual(snapshot(member.db).digest, views[i].digest,
            'the Apply connection and fresh reader have the same canonical page view')
        }
      }
    }
    t.deepEqual(members.map((member) => member.generations.length - 1), [0, 25, 16],
      'members completed different restart and generation claim counts')
    t.ok(sawFree, 'the workload created freelist leaf pages')
    t.ok(reusedFree, 'later commands reused pages previously classified as free leaves')
    for (const member of members) {
      t.deepEqual(member.errors, [], 'no Apply failed')
      t.equal(member.db.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
      t.equal(member.db.prepare('PRAGMA synchronous').get().synchronous, 2n)
      const view = freshSnapshot(member.paths.apply)
      t.equal(view.receipt.seq, 9223372036854775807n, 'receipt widths reach the signed 64-bit maximum')
      t.notOk(view.pages.some((page) => page.type !== 2 &&
        member.generations.some((generation) => page.raw.includes(generation))),
      'no current or prior local generation leaked onto shared pages')
    }
  } finally {
    for (const member of members) { await member.close() }
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})
