import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { collectDb1Image } from './fixtures/dbpage-image.js'
import {
  ProtocolStore, databasePaths, openApplyDatabase, readDatabase, readState, stateDigest,
} from '../src/storage.js'
import { digestEntry } from '../src/utilm.js'
import { cluster, roles } from './helper.js'
import { interceptPageWrites } from './fixtures/dbpage-fault.js'
import * as Err from '../src/error.js'

const seed = Buffer.alloc(16, 1)

function fixture() {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-db1-pages-'))
  const base = path.join(directory, 'node')
  const paths = databasePaths(base)
  const stores = roles.map((role) => new ProtocolStore(role, base))
  let apply = null
  const close = () => {
    for (const store of stores) { store.close() }
    apply?.close()
    apply = null
  }
  return {
    base, paths, stores,
    get apply() { return apply },
    open(generation = seed) {
      for (const store of stores) { store.open(generation) }
      apply = openApplyDatabase(base, generation)
      return this
    },
    images() { return roles.map((role) => readDatabase(paths[role], collectDb1Image)) },
    reconcile() {
      const reports = stores.map((store) => store.capture())
      for (const store of stores) { store.adopt() }
      for (const store of stores) { store.reconcile() }
      return reports
    },
    close,
    cleanup() { close(); fs.rmSync(directory, { recursive: true, force: true }) },
  }
}

function append(store, count, size = 1500) {
  const first = store.log.seq + 1n
  const records = Array.from({ length: count }, (_, i) => ({
    term: 1n,
    entry: Buffer.alloc(size, Number((first + BigInt(i)) % 251n) + 1),
  }))
  store.db.exec('BEGIN IMMEDIATE')
  store.log.appendBatch(records)
  store.db.exec('COMMIT')
}

function agreement(t, images, message) {
  t.ok(images.every((image) => image.pageCount === images[0].pageCount &&
    image.digest.equals(images[0].digest)), message)
}

function walFull(t, store) {
  t.equal(store.db.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
  t.equal(store.db.prepare('PRAGMA synchronous').get().synchronous, 2n)
}

test('DB1 capture finds every interior-log outlier even when protocol summaries agree', (t) => {
  for (let outlier = 0; outlier < 3; outlier++) {
    const f = fixture().open()
    try {
      for (const store of f.stores) { append(store, 64) }
      f.stores[outlier].db.prepare('UPDATE raft_log SET entry = ? WHERE seq = 11')
        .run(Buffer.alloc(1500, 251))
      const summaries = f.stores.map((store) => stateDigest(readState(store.db)))
      t.ok(summaries.every((digest) => digest.equals(summaries[0])),
        `${roles[outlier]}: election, metadata, and head alone miss the changed record`)
      const before = f.images()
      const donor = outlier === 0 ? 1 : 0
      t.notOk(before[outlier].digest.equals(before[donor].digest),
        'complete page manifest detects the interior difference')
      const reports = f.reconcile()
      t.ok(reports.every((report) => report.donor === roles[donor] &&
        report.state.equals(before[donor].digest)), 'every Proc independently selects the full-image pair')
      agreement(t, f.images(), 'all canonical pages agree after replacement and receipt reconciliation')
      t.deepEqual([...f.stores[outlier].log.iter(0n)], [...f.stores[donor].log.iter(0n)],
        'every retained record is restored')
      walFull(t, f.stores[outlier])
    } finally { f.cleanup() }
  }
  t.end()
})

test('DB1 selection includes unused bytes on ordinary pages, not only SQL rows', (t) => {
  const f = fixture().open()
  try {
    for (const store of f.stores) { append(store, 1, 32) }
    const target = f.stores[2].db
    const pgno = target.prepare("SELECT rootpage FROM sqlite_schema WHERE name = 'raft_log'")
      .get().rootpage
    const page = Buffer.from(target.prepare('SELECT data FROM sqlite_dbpage WHERE pgno = ?').get(pgno).data)
    const pointerEnd = 8 + 2 * page.readUInt16BE(3)
    t.ok(page[0] === 13 && pointerEnd < page.readUInt16BE(5), 'fixture has unused leaf bytes')
    page[pointerEnd] ^= 1
    target.enableDefensive(false)
    try { target.prepare('UPDATE sqlite_dbpage SET data = ? WHERE pgno = ?').run(page, pgno) }
    finally { target.enableDefensive(true) }
    t.deepEqual([...f.stores[2].log.iter()], [...f.stores[0].log.iter()], 'SQL rows still match')
    const images = f.images()
    t.notOk(images[2].digest.equals(images[0].digest), 'ordinary unused bytes participate in agreement')
    f.reconcile()
    agreement(t, f.images(), 'page replacement restores the selected physical layout')
  } finally { f.cleanup() }
  t.end()
})

test('DB1 replacement refreshes warmed owner statements after restoring a different root layout', (t) => {
  const f = fixture().open()
  try {
    for (const store of f.stores) { append(store, 3, 32) }
    const target = f.stores[2]
    const root = (store) => store.db.prepare(
      "SELECT rootpage FROM sqlite_schema WHERE name = 'raft_log'").get().rootpage
    const expectedRoot = root(f.stores[0])
    target.db.exec(`BEGIN IMMEDIATE;
      ALTER TABLE raft_log RENAME TO displaced_log;
      CREATE TABLE raft_log(seq INTEGER PRIMARY KEY, term INTEGER NOT NULL, entry BLOB NOT NULL) STRICT;
      INSERT INTO raft_log SELECT * FROM displaced_log;
      DROP TABLE displaced_log;
      COMMIT`)
    target.log.readHead()
    t.notEqual(root(target), expectedRoot, 'target uses a different b-tree root')
    t.deepEqual([...target.log.iter()], [...f.stores[0].log.iter()], 'warmed statements still read equal SQL rows')
    const oldDb = target.db
    f.reconcile()
    t.notEqual(target.db, oldDb, 'the old owner connection is replaced after page installation')
    t.equal(root(target), expectedRoot, 'donor schema and root-page layout restored')
    agreement(t, f.images(), 'restored complete images match')
    for (const store of f.stores) {
      store.checkGeneration()
      store.log.election(2n, 'leader')
      append(store, 4, 32)
      store.log.trim(4n)
    }
    t.deepEqual([...target.log.iter()], [...f.stores[0].log.iter()], 'refreshed range, append and trim statements work')
    t.equal(target.log.seq, 4n)
    t.equal(target.log.elec.term, 2n)
    agreement(t, f.images(), 'normal log operations remain physically equal after cache refresh')
  } finally { f.cleanup() }
  t.end()
})

test('DB1 installation grows or truncates every outlier and preserves later allocation behavior', (t) => {
  for (const direction of ['grow', 'shrink']) for (let outlier = 0; outlier < 3; outlier++) {
    const f = fixture().open()
    try {
      for (let i = 0; i < 3; i++) {
        append(f.stores[i], (i === outlier) === (direction === 'shrink') ? 96 : 2)
      }
      const before = f.images()
      const donor = outlier === 0 ? 1 : 0
      t.ok(direction === 'grow' ? before[outlier].pageCount < before[donor].pageCount :
        before[outlier].pageCount > before[donor].pageCount, `${roles[outlier]} requires ${direction}`)
      f.reconcile()
      const images = f.images()
      t.equal(images[outlier].pageCount, before[donor].pageCount, 'exact donor page count installed')
      agreement(t, images, 'committed installation and receipt reconciliation agree')
      const expected = f.stores[donor].log
      t.equal(f.stores[outlier].log.seq, expected.seq, 'cached head refreshed')
      t.equal(f.stores[outlier].log.begin, expected.begin, 'cached retained boundary refreshed')
      t.deepEqual(f.stores[outlier].log.elec, expected.elec, 'cached election refreshed')
      for (const store of f.stores) {
        append(store, 40)
        store.db.prepare('DELETE FROM raft_log WHERE seq < ?').run(store.log.seq - 2n)
        store.log.readHead()
      }
      const freed = f.images()
      agreement(t, freed, 'identical pruning leaves matching complete page views')
      t.ok(freed[0].pages.some((page) => page.type === 3), 'pruning creates whole freelist leaf pages')
      for (const store of f.stores) { append(store, 20) }
      const reused = f.images()
      agreement(t, reused, 'subsequent appends reuse pages identically')
      t.equal(reused[0].pageCount, freed[0].pageCount, 'continued appends actually reuse freed space')
      walFull(t, f.stores[outlier])
    } finally { f.cleanup() }
  }
  t.end()
})

test('DB1 canonical zero freelist installation preserves later variable-size and overflow allocation', (t) => {
  const f = fixture().open()
  try {
    for (const store of f.stores) { store.db.exec('PRAGMA secure_delete=OFF') }
    for (const store of f.stores.slice(0, 2)) {
      append(store, 96, 1500)
      append(store, 32, 9000)
      store.db.prepare('DELETE FROM raft_log WHERE seq < ?').run(store.log.seq - 1n)
      store.log.readHead()
    }
    append(f.stores[2], 2, 32)
    const donor = f.images()[0]
    const free = donor.pages.filter((page) => page.type === 3)
    t.ok(free.length > 1, 'donor already has multiple freelist leaves before installation')
    t.ok(free.some((page) => page.raw.some((byte) => byte !== 0)),
      'deleted log and overflow payloads leave nonzero donor leaf bytes')
    f.reconcile()
    const installed = f.images()
    agreement(t, installed, 'donor residues and installed zero leaves have equal canonical images')
    t.ok(free.every((page) => installed[2].pages[page.pgno - 1].raw.every((byte) => byte === 0)),
      'the recipient physically stores canonical zero pages for the existing donor free leaves')
    t.ok(free.every((page) => installed[0].pages[page.pgno - 1].raw.equals(page.raw) &&
      installed[1].pages[page.pgno - 1].raw.equals(page.raw)),
    'both donors retain their original free-leaf residues')
    t.comment(`secure_delete after owner reopen: ${f.stores.map((store) =>
      store.db.prepare('PRAGMA secure_delete').get().secure_delete).join('/')}`)
    // Adoption reopens the recipient. Reapply this fixture-only setting so
    // subsequent commands use the same settings on every owner connection.
    for (const store of f.stores) { store.db.exec('PRAGMA secure_delete=OFF') }
    const cycle = [[24, 96], [12, 1700], [9, 3500], [7, 9000], [5, 16000], [12, 2400]]
    const batches = [...cycle, ...cycle, [64, 11000]]
    let last = installed
    for (const [batch, [count, size]] of batches.entries()) {
      for (const store of f.stores) { append(store, count, size) }
      last = f.images()
      agreement(t, last, `batch ${batch}: ${count} records of ${size} bytes preserve every canonical page`)
    }
    t.ok(free.every((page) => last[0].pages[page.pgno - 1].type !== 3),
      'continued inserts consume every original freelist leaf')
    t.ok(last[0].pageCount > donor.pageCount, 'allocation exhausts the old free space and grows again')
    t.deepEqual([...f.stores[2].log.iter(f.stores[2].log.begin)],
      [...f.stores[0].log.iter(f.stores[0].log.begin)], 'all variable-size and overflow payloads match')
  } finally { f.cleanup() }
  t.end()
})

test('DB1 adoption rejects corrupt newly grown pages before marking the owner ready', (t) => {
  const f = fixture().open()
  let restore = () => {}
  try {
    for (let i = 0; i < 3; i++) { append(f.stores[i], i === 2 ? 2 : 64) }
    const images = f.images()
    const page = images[0].pages.find((page) => page.pgno > images[2].pageCount &&
      page.type === 0 && page.raw[0] === 13 &&
      8 + 2 * page.raw.readUInt16BE(3) < page.raw.readUInt16BE(5))
    t.ok(page, 'donor has an ordinary leaf beyond the original recipient page count')
    for (const store of f.stores) { store.capture() }
    let injected = false
    restore = interceptPageWrites((args, write) => {
      if (!injected && Number(args[0]) === page.pgno) {
        injected = true
        const changed = Buffer.from(args[1])
        changed[8 + 2 * changed.readUInt16BE(3)] ^= 1
        args[1] = changed
      }
      return write()
    })
    const target = f.stores[2]
    const originalConnection = target.db
    t.throws(() => target.adopt(), (error) => error.code === Err.MONSTER_CORRUPT &&
      /adopted DB1 state does not match majority/.test(error.message),
    'complete reopened verification rejects a changed newly grown page')
    restore()
    t.ok(injected)
    t.notEqual(target.db, originalConnection, 'detection happens after reopening the committed image')
    t.notOk(target._adopted, 'a failed postcommit check cannot approve participation')
    const after = f.images()
    t.equal(after[2].pageCount, images[0].pageCount, 'the committed target grew to donor size')
    t.notOk(after[2].digest.equals(images[0].digest), 'the test exercises the postcommit failure boundary')
    t.ok(after[0].digest.equals(images[0].digest) && after[1].digest.equals(images[1].digest),
      'the two good source images remain unchanged')
    f.close()
    f.open(Buffer.alloc(16, 2))
    f.reconcile()
    agreement(t, f.images(), 'a later startup repairs the rejected image from the unchanged pair')
  } finally { restore(); f.cleanup() }
  t.end()
})

test('DB1 equality survives unequal generation claims, common restarts, and WAL checkpoints', (t) => {
  const f = fixture().open()
  const extraClaims = [0, 0, 0]
  try {
    let sawFreeLeaves = false
    let sawDifferentHeaderCounters = false
    for (let round = 0; round < 24; round++) {
      for (let i = 0; i < 3; i++) {
        const store = f.stores[i]
        append(store, 12)
        if (round % 3 === 2) {
          store.db.prepare('DELETE FROM raft_log WHERE seq < ?').run(store.log.seq - 3n)
          store.log.readHead()
        }
        if (i === 1 || (i === 2 && round % 4 === 0)) {
          const interruptedGeneration = Buffer.alloc(16, 0x80 + i)
          interruptedGeneration.writeUInt32BE(round + 1)
          store.close()
          store.open(interruptedGeneration)
          extraClaims[i]++
        }
      }
      // A partial startup claimed only some owners. All participants must claim
      // a fresh common token before a new startup may compare their page views.
      f.close()
      f.open(Buffer.alloc(16, round + 2))
      f.stores[1].db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
      if (round % 2 === 0) { f.stores[2].db.exec('PRAGMA wal_checkpoint(PASSIVE)') }
      const images = f.images()
      sawFreeLeaves ||= images[0].pages.some((page) => page.type === 3)
      const counters = images.map((image) => [24, 92].map((offset) =>
        image.pages[0].raw.readUInt32BE(offset)).join('/'))
      sawDifferentHeaderCounters ||= new Set(counters).size > 1
      agreement(t, images, `same logical state after round ${round} despite unequal lifecycles`)
    }
    t.deepEqual(extraClaims, [0, 24, 6], 'partial startups claim different local tokens unequal numbers of times')
    t.deepEqual(extraClaims.map((count) => count + 24), [24, 48, 30],
      'common restarts plus interrupted claims produce different total owner restart counts')
    t.ok(sawFreeLeaves, 'workload includes freelist reuse and canonical zero leaves')
    t.comment(`Raw page-1 counters ${sawDifferentHeaderCounters ? 'differed' : 'remained equal'} in this workload`)
    f.reconcile()
    agreement(t, f.images(), 'later startup still agrees on the complete images')
    const old = f.images()[0].digest
    f.close()
    f.open(Buffer.alloc(16, 0x7f))
    f.reconcile()
    const current = f.images()
    agreement(t, current, 'a fresh common generation remains equal')
    t.notOk(current[0].digest.equals(old), 'DB1 generation participates in page agreement')
    for (const store of f.stores) { walFull(t, store) }
  } finally { f.cleanup() }
  t.end()
})

test('receipt reconciliation produces matching complete images after physical adoption', (t) => {
  const f = fixture().open()
  try {
    const setup = { term: 1n, entry: Buffer.alloc(0) }
    for (const store of f.stores.slice(0, 2)) { store.log.append(setup) }
    f.apply.prepare('UPDATE monsterft_meta_apply SET seq = 0, entry_hash = ?, local_digest = ?')
      .run(digestEntry(setup.term, setup.entry), Buffer.alloc(16))
    f.reconcile()
    t.ok(f.stores.every((store) => store.load().applied_seq === 0n), 'all copies import the fixed receipt')
    agreement(t, f.images(), 'metadata import leaves every canonical page identical')
    const receipt = f.apply.prepare('SELECT * FROM monsterft_meta_apply').get()
    f.reconcile()
    agreement(t, f.images(), 'repeated receipt reconciliation preserves complete equality')
    t.deepEqual(f.apply.prepare('SELECT * FROM monsterft_meta_apply').get(), receipt,
      'DB2 receipt remains unchanged')
  } finally { f.cleanup() }
  t.end()
})

test('DB1 startup heals one missing or unreadable participant from two agreeing peers and refuses directories or two damaged copies', (t) => {
  for (const role of roles) {
    // Directories are never overwritten.
    const fDir = fixture().open()
    try {
      for (const store of fDir.stores) { append(store, 2) }
      fDir.close()
      fs.rmSync(fDir.paths[role])
      fs.mkdirSync(fDir.paths[role])
      t.throws(() => fDir.stores[0].open(Buffer.alloc(16, 2)),
        `${role}/not a file: directory path fails startup`)
      t.ok(fs.statSync(fDir.paths[role]).isDirectory(), 'directory path preserved')
    } finally { fDir.cleanup() }

    // One missing or invalid-header DB1 heals locally when the other two agree.
    for (const damage of ['missing', 'invalid header']) {
      const f = fixture().open()
      try {
        for (const store of f.stores) { append(store, 2) }
        f.close()
        fs.rmSync(f.paths[role])
        if (damage === 'invalid header') { fs.writeFileSync(f.paths[role], Buffer.alloc(512, 0x55)) }
        f.open(Buffer.alloc(16, 2))
        f.reconcile()
        agreement(t, f.images(), `${role}/${damage}: healed locally from 2-of-3 DB1 majority`)
      } finally { f.cleanup() }

      // One damaged DB1 when the other two disagree on interior pages must fail without modifying files.
      const fDiv = fixture().open()
      try {
        for (const store of fDiv.stores) { append(store, 8) }
        const other = roles.find((peer) => peer !== role)
        fDiv.stores[roles.indexOf(other)].db.prepare('UPDATE raft_log SET entry = ? WHERE seq = 2')
          .run(Buffer.alloc(1500, 99))
        fDiv.close()
        fs.rmSync(fDiv.paths[role])
        if (damage === 'invalid header') { fs.writeFileSync(fDiv.paths[role], Buffer.alloc(512, 0x55)) }
        t.throws(() => fDiv.stores[0].open(Buffer.alloc(16, 2)),
          `${role}/${damage}: diverging peers refuse local rebuild`)
        if (damage === 'missing') { t.notOk(fs.existsSync(fDiv.paths[role]), 'missing file stays absent') }
        else { t.deepEqual(fs.readFileSync(fDiv.paths[role]), Buffer.alloc(512, 0x55), 'damaged file preserved') }
      } finally { fDiv.cleanup() }
    }
  }
  t.end()
})

test('full DB1 image agreement rejects three different interior histories', (t) => {
  const f = fixture().open()
  try {
    for (let i = 0; i < 3; i++) {
      append(f.stores[i], 8)
      f.stores[i].db.prepare('UPDATE raft_log SET entry = ? WHERE seq = 2').run(Buffer.alloc(1500, i + 10))
    }
    const before = f.images().map((image) => image.digest.toString('hex'))
    t.equal(new Set(before).size, 3)
    for (const store of f.stores) {
      t.throws(() => store.capture(), (error) => error.code === Err.MONSTER_CORRUPT && /no majority/.test(error.message))
    }
    t.deepEqual(f.images().map((image) => image.digest.toString('hex')), before, 'failed selection copies nothing')
  } finally { f.cleanup() }
  t.end()
})

test('DB1 startup heals one participant with invalid freelist metadata from two healthy peers and fails on two', (t) => {
  for (const role of roles) {
    const f = fixture().open()
    try {
      for (const store of f.stores) { append(store, 12) }
      f.close()
      const file = fs.readFileSync(f.paths[role])
      file.writeUInt32BE(1, 32) // Page 1 cannot be a freelist trunk.
      file.writeUInt32BE(1, 36)
      fs.writeFileSync(f.paths[role], file)
      f.open(Buffer.alloc(16, 2))
      f.reconcile()
      agreement(t, f.images(), `${role}: invalid freelist healed locally from 2-of-3 DB1 majority`)
    } finally { f.cleanup() }

    const f2 = fixture().open()
    try {
      for (const store of f2.stores) { append(store, 12) }
      f2.close()
      const peers = [role, roles[(roles.indexOf(role) + 1) % 3]]
      for (const damaged of peers) {
        const file = fs.readFileSync(f2.paths[damaged])
        file.writeUInt32BE(1, 32)
        file.writeUInt32BE(1, 36)
        fs.writeFileSync(f2.paths[damaged], file)
      }
      t.throws(() => {
        f2.open(Buffer.alloc(16, 2))
        f2.reconcile()
      }, (error) => error.code === Err.MONSTER_CORRUPT,
      `${role}: two invalid-freelist DB1s fail startup without replacement`)
      const header = readDatabase(f2.paths[role], (db) =>
        Buffer.from(db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno = 1').get().data))
      t.equal(header.readUInt32BE(32), 1, 'failed startup does not replace the damaged file')
    } finally { f2.cleanup() }
  }
  t.end()
})

test('normal clustered commands preserve complete local DB1 page agreement', async (t) => {
  const c = cluster({ opts: { keepTarget: 10, keepTrigger: 20 } })
  try {
    await c.open()
    for (let i = 0; i < 30; i++) { await c.leader().append(Buffer.alloc(1500, i + 1)) }
    await c.settled()
    for (const [id, members] of c.nodes) {
      const images = roles.map((role) => readDatabase(members[role].store.paths[role], collectDb1Image))
      agreement(t, images, `${id}: real ordered commands, receipts, SYNC, and pruning leave matching pages`)
    }
    t.equal(c.errors.length, 0, 'normal protocol execution has no repair or startup errors')
  } finally { await c.close() }
  t.end()
})
