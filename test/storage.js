import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { SQLiteLog, computeElectionHash } from '../src/log.js'
import { ProtocolStore, databasePaths, openApplyDatabase, readDatabase, readState } from '../src/storage.js'
import * as sql from '../src/utils.js'
import * as util from '../src/util.js'
import { entryHash } from '../src/utilm.js'
import * as Err from '../src/error.js'

const seed = Buffer.alloc(16, 1)
const roles = ['procA', 'procB']
const record = (term=1n, entry='entry') => ({ term, entry: Buffer.from(entry) })

function fixture() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-storage-'))
  const base = path.join(dir, 'node.db')
  let stores = []
  let apply = null
  const close = () => {
    for (const store of stores) { store.close() }
    if (apply !== null) { apply.close(); apply = null }
  }
  return {
    base, paths: databasePaths(base),
    get stores() { return stores },
    get apply() { return apply },
    open(generation = seed) {
      stores = roles.map((role) => new ProtocolStore(role, base))
      stores.forEach((store) => store.open(generation))
      apply = openApplyDatabase(base, generation)
      return this
    },
    capture() { return stores.map((store) => store.capture()) },
    reconcile() {
      this.capture()
      stores.forEach((store) => store.adopt())
      return stores.map((store) => store.reconcile())
    },
    close,
    cleanup() { close(); fs.rmSync(dir, { recursive: true, force: true }) },
  }
}

function receipt(db2, seq, hash, digest=Buffer.alloc(16)) {
  db2.prepare(`
    UPDATE monsterft_meta_apply SET seq = ?, entry_hash = ?, local_digest = ? WHERE id = 1
  `).run(seq, hash, digest)
}

test('log retains hash-chained payload records and joins executor transactions', (t) => {
  const f = fixture()
  const log = new SQLiteLog(f.base)
  try {
    t.throws(() => new SQLiteLog(':memory:'), /file path/, 'memory log rejected')
    log.open()
    const entries = [record(0n, ''), record(9_223_372_036_854_775_807n, '\0\xff'), record(2n, 'x')]
    log.db.exec('BEGIN IMMEDIATE')
    log.election(7n, 'a')
    log.appendBatch(entries)
    t.ok(log.db.isTransaction, 'batch leaves executor transaction open')
    t.equal(log.seq, 2n, 'cache includes transaction writes')
    t.equal(readDatabase(f.base, (db) => db.prepare('SELECT seq FROM raft_log').all().length),
      0, 'reader cannot see uncommitted input')
    log.db.exec('ROLLBACK')
    log.readHead()
    t.equal(log.seq, -1n, 'rollback refresh restores empty cache')
    t.deepEqual(log.headHash, util.ZERO_HASH)
    t.equal(log.elec.term, 0n, 'election and append rolled back together')
    log.db.exec('BEGIN IMMEDIATE')
    log.appendBatch(entries)
    log.db.exec('COMMIT')
    const rows = [...log.iter(0n)]
    t.deepEqual(rows.map((r) => ({ term: r.term, entry: r.entry })), entries,
      'paged iteration preserves mixed terms and exact binary payloads')
    t.deepEqual(rows[0].prevHash, util.ZERO_HASH)
    t.deepEqual(rows[1].prevHash, rows[0].entryHash)
    t.deepEqual(rows[2].prevHash, rows[1].entryHash)
    t.deepEqual(log.headHash, rows[2].entryHash)
    t.throws(() => log.append(record(-1n)), /term must be >=/, 'negative term rejected')
    t.throws(() => log.append(record(9_223_372_036_854_775_808n)), /term must be <=/,
      'oversized term rejected')
    t.throws(() => log.append({ term: 1, entry: Buffer.alloc(0) }), /term must be bigint/)
    t.throws(() => log.append({ term: 1n, entry: new Uint8Array(2) }), /entry must be buffer/)
    log.close()
    log.open()
    t.equal(log.seq, 2n, 'reopening restores head')
    t.deepEqual(log.headHash, rows[2].entryHash, 'reopening restores headHash')
    log.trim(0n)
    t.equal(log.seq, 0n, 'trim preserves lower record')
    t.deepEqual(log.headHash, rows[0].entryHash, 'trim restores prev headHash')
  } finally { log.close(); f.cleanup() }
  t.end()
})

test('batch failure leaves partial writes for the caller to roll back', (t) => {
  const f = fixture()
  const log = new SQLiteLog(f.base)
  try {
    log.open()
    log.append(record())
    log.db.exec(`
      CREATE TRIGGER reject_second BEFORE INSERT ON raft_log WHEN NEW.seq = 2
      BEGIN SELECT RAISE(ABORT, 'injected insert'); END
    `)
    log.db.exec('BEGIN IMMEDIATE')
    log.election(7n, 'a')
    t.throws(() => log.appendBatch([record(), record()]), (err) =>
      err.code === Err.SQLITE_ERROR && err.sqlCode === 1811 &&
      err.message === '(log appendBatch) injected insert', 'original insert failure is preserved')
    t.ok(log.db.isTransaction, 'failed batch leaves caller transaction open')
    t.equal(log.seq, 0n, 'cache remains at committed head')
    t.equal(log.db.prepare('SELECT count(*) AS n FROM raft_log').get().n, 2n,
      'inserted prefix remains in the caller transaction')
    t.equal(readDatabase(f.base, (db) => db.prepare('SELECT count(*) AS n FROM raft_log').get().n),
      1n, 'another connection cannot see the inserted prefix')
    log.db.exec('ROLLBACK')
    log.readHead()
    t.notOk(log.db.isTransaction, 'caller ends the failed transaction')
    t.equal(log.db.prepare('SELECT count(*) AS n FROM raft_log').get().n, 1n)
    t.equal(log.seq, 0n)
    t.equal(log.elec.term, 0n)
  } finally { log.close(); f.cleanup() }
  t.end()
})

test('all DB1 schema creation rolls back together', (t) => {
  const f = fixture()
  const log = new SQLiteLog(f.paths.procA)
  try {
    t.throws(() => log.open({ initialize(db) {
      sql.createMeta(db, seed)
      throw new Error('injected creation')
    } }), /injected creation/)
    t.equal(readDatabase(f.paths.procA, (db) => db.prepare('SELECT name FROM sqlite_schema').all().length),
      0, 'no partial Raft or Monster tables escape')
    f.open()
    t.ok(f.reconcile().every((meta) => meta.applied_seq === -1n), 'interrupted empty schema initializes')
  } finally { log.close(); f.cleanup() }
  t.end()
})

test('log rejects absent hash columns and corrupt stored terms', (t) => {
  const f = fixture()
  const old = new DatabaseSync(f.base)
  old.exec(`
    CREATE TABLE raft_log (seq INTEGER PRIMARY KEY, entry BLOB NOT NULL) STRICT;
    CREATE TABLE raft_election (id INTEGER PRIMARY KEY, current_term INTEGER, voted_for TEXT) STRICT;
    INSERT INTO raft_election VALUES (1, 0, NULL)
  `)
  old.close()
  const log = new SQLiteLog(f.base)
  try {
    t.throws(() => log.open(), /term|prev_hash/, 'missing columns fail preparation')
    fs.rmSync(f.base)
    log.open()
    log.append(record())
    log.db.exec('UPDATE raft_log SET term = -1')
    log.close()
    t.throws(() => log.open(), (err) => err.code === Err.LOG_CORRUPT, 'corrupt stored term rejected')
  } finally { log.close(); f.cleanup() }
  t.end()
})

test('missing DB1 tables report corruption at their owning layer', (t) => {
  for (const [table, code] of [
    ['raft_log', Err.LOG_CORRUPT],
    ['raft_election', Err.LOG_CORRUPT],
    ['monsterft_meta', Err.MONSTER_CORRUPT],
  ]) {
    const f = fixture().open()
    try {
      const db = f.stores[0].db
      db.exec(`DROP TABLE ${table}`)
      const expected = (err) => err.code === code && err.message === `${table} table is missing`
      t.throws(() => readState(db), expected, `${table}: state validation`)
      f.stores[1].db.exec(`DROP TABLE ${table}`)
      t.throws(() => new ProtocolStore('procA', f.base).open(seed), expected,
        `${table}: startup fails when both DB1s lack the table`)
    } finally { f.cleanup() }
  }
  t.end()
})

test('fresh metadata can resume after each creation boundary', (t) => {
  for (let completed = 0; completed <= 3; completed++) {
    const f = fixture()
    try {
      for (let i = 0; i < Math.min(2, completed); i++) {
        const store = new ProtocolStore(roles[i], f.base)
        store.open(seed)
        store.close()
      }
      if (completed === 3) { openApplyDatabase(f.base, seed).close() }
      f.open()
      const metas = f.reconcile()
      t.ok(metas.every((meta) => meta.applied_seq === -1n), `initial checkpoint after ${completed} creations`)
      for (const store of f.stores) {
        const names = store.db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'")
          .all().map((row) => row.name).sort()
        t.deepEqual(names, ['monsterft_meta', 'raft_election', 'raft_log'], 'all DB1 tables present')
      }
      t.equal(sql.readApply(f.apply).seq, -1n, 'initial receipt')
    } finally { f.cleanup() }
  }
  const f = fixture()
  try {
    openApplyDatabase(f.base, seed).close()
    f.open()
    t.equal(f.reconcile()[0].applied_seq, -1n, 'Apply may open before Procs')
  } finally { f.cleanup() }
  t.end()
})

test('single damaged established DB1 heals from verified sibling while both damaged fail startup', (t) => {
  for (const damage of ['missing', 'schema', 'meta', 'term', 'rowhash', 'unreadable']) {
    const f = fixture().open()
    try {
      f.stores.forEach((store) => store.log.append(record(2n, 'majority')))
      f.close()
      if (damage === 'missing') {
        fs.rmSync(f.paths.procB)
      } else if (damage === 'unreadable') {
        fs.writeFileSync(f.paths.procB, 'not a sqlite database')
      } else {
        const db = new DatabaseSync(f.paths.procB)
        if (damage === 'schema') { db.exec('DROP TABLE monsterft_meta') }
        if (damage === 'meta') { db.exec('DELETE FROM monsterft_meta') }
        if (damage === 'term') { db.exec('UPDATE raft_election SET current_term = -1') }
        if (damage === 'rowhash') { db.exec('UPDATE monsterft_meta SET scrub_page_count = 42') }
        db.close()
      }
      const nextSeed = Buffer.alloc(16, 9)
      f.open(nextSeed)
      f.reconcile()
      t.equal(f.stores[1].log.seq, 0n, `${damage}: healed DB1 restores log head`)
      t.equal(f.stores[1].log.term, 2n, `${damage}: healed DB1 restores entry term`)
      t.ok(f.stores[1].stateDigest().equals(f.stores[0].stateDigest()),
        `${damage}: healed DB1 matches verified sibling`)
    } finally { f.cleanup() }
  }
  const f2 = fixture().open()
  try {
    f2.stores.forEach((store) => store.log.append(record()))
    f2.close()
    fs.writeFileSync(f2.paths.procA, 'not a sqlite database')
    fs.rmSync(f2.paths.procB)
    t.throws(() => new ProtocolStore('procA', f2.base).open(seed), undefined,
      'both damaged DB1s stop startup')
    t.notOk(fs.existsSync(f2.paths.procB), 'missing DB1 stays absent without healthy sibling')
  } finally { f2.cleanup() }
  t.end()
})

test('2-Proc capture rolls forward adjacent rev, rejects same-rev divergence and >1 rev gap', (t) => {
  // Adjacent rev roll-forward
  const f = fixture().open()
  try {
    f.stores.forEach((store) => {
      store.db.exec('BEGIN IMMEDIATE')
      store.log.append(record(1n, 'zero'))
      store.db.exec('COMMIT')
    })
    f.stores[0].db.exec('BEGIN IMMEDIATE')
    f.stores[0].log.append(record(2n, 'one'))
    sql.bumpRev(f.stores[0].db)
    f.stores[0].db.exec('COMMIT')
    const reports = f.capture()
    t.ok(reports.every((r) => r.donor === 'procA'), 'higher adjacent rev wins')
    f.stores.forEach((store) => store.adopt())
    t.equal(f.stores[1].log.seq, 1n, 'sibling rolled forward to rev+1')
    t.deepEqual(f.stores[1].stateDigest(), f.stores[0].stateDigest())
  } finally { f.cleanup() }

  // Same-rev divergence
  const f2 = fixture().open()
  try {
    f2.stores[0].log.append(record(1n, 'x'))
    f2.stores[1].log.append(record(2n, 'y'))
    t.throws(() => f2.capture(), /disagree at the same revision/, 'same-rev divergence rejected')
  } finally { f2.cleanup() }

  // >1 rev gap
  const f3 = fixture().open()
  try {
    f3.stores[0].db.exec('BEGIN IMMEDIATE')
    sql.bumpRev(f3.stores[0].db)
    sql.bumpRev(f3.stores[0].db)
    f3.stores[0].db.exec('COMMIT')
    t.throws(() => f3.capture(), /more than one step/, 'rev gap > 1 rejected')
  } finally { f3.cleanup() }
  t.end()
})

test('owner teardown rolls back the entire failed history copy', (t) => {
  const f = fixture().open()
  try {
    f.stores[0].db.exec('BEGIN IMMEDIATE')
    f.stores[0].log.appendBatch([record(1n, 'zero'), record(1n, 'one'), record(1n, 'two')])
    sql.bumpRev(f.stores[0].db)
    f.stores[0].db.exec('COMMIT')
    const outlier = f.stores[1]
    f.capture()
    outlier.db.exec(`
      CREATE TRIGGER fail_copy BEFORE INSERT ON raft_log WHEN NEW.seq = 2
      BEGIN SELECT RAISE(ABORT, 'injected adoption'); END
    `)
    t.throws(() => outlier.adopt(), /injected adoption/)
    outlier.close()
    t.equal(readDatabase(f.paths.procB, (db) => db.prepare('SELECT count(*) AS n FROM raft_log').get().n),
      0n, 'failed adoption rolled back completely')
    const db = new DatabaseSync(f.paths.procB)
    db.exec('DROP TRIGGER fail_copy')
    db.close()
    outlier.open(seed)
    f.reconcile()
    t.equal(outlier.log.seq, 2n, 'reopened adoption completes')
  } finally { f.cleanup() }
  t.end()
})

test('receipt validation retains hash, pending and gap protections', (t) => {
  for (const kind of ['hash', 'gap', 'missing', 'pending', 'repair']) {
    const f = fixture().open()
    try {
      const data = record(1n, '')
      f.stores.forEach((store) => store.log.append(data))
      const h0 = f.stores[0].log.headHash
      receipt(f.apply, kind === 'gap' ? 2n : kind === 'missing' ? 1n : 0n,
        kind === 'hash' ? entryHash(0n, 1n, util.ZERO_HASH, Buffer.from('different')) : h0)
      if (kind === 'pending' || kind === 'repair') {
        receipt(f.apply, 0n, h0)
        f.reconcile()
        const next = record(1n, 'cmd')
        f.stores.forEach((store) => {
          store.log.append(next)
          sql.updateMeta(store.db, kind === 'pending'
            ? { pending_cmd_seq: 0n, pending_local_digest: Buffer.alloc(16) }
            : { repair_state: BigInt(Err.REPAIR_NO_QUORUM) })
        })
        receipt(f.apply, 1n, f.stores[0].log.headHash, Buffer.alloc(16, 4))
      }
      f.capture()
      f.stores.forEach((store) => store.adopt())
      t.throws(() => f.stores[0].reconcile(), (err) => err.code === Err.MONSTER_CORRUPT,
        `${kind} receipt rejected`)
    } finally { f.cleanup() }
  }
  t.end()
})

test('retained digest permits reopening after the receipt entry was pruned', (t) => {
  const f = fixture().open()
  try {
    const zero = record(1n, '')
    const cmd = record(1n, 'cmd')
    const tail = record(2n, '')
    const localDigest = Buffer.alloc(16, 7)
    f.stores.forEach((store) => store.log.append(zero))
    const h0 = f.stores[0].log.headHash
    receipt(f.apply, 0n, h0)
    f.reconcile()
    let hCmd
    let hTail
    f.stores.forEach((store) => {
      store.db.exec('BEGIN IMMEDIATE')
      store.log.append(cmd)
      hCmd = store.log.headHash
      store.log.append(tail)
      store.log.append(tail)
      store.log.append(tail)
      hTail = store.log.headHash
      store.db.exec('COMMIT')
    })
    receipt(f.apply, 1n, hCmd, localDigest)
    f.reconcile()
    for (const store of f.stores) {
      sql.updateMeta(store.db, {
        applied_seq: 4n,
        applied_entry_hash: hTail,
        pending_cmd_seq: null,
        pending_local_digest: null,
      })
      store.log.pruneBefore(3n)
    }
    f.close()
    f.open()
    const metas = f.reconcile()
    t.ok(metas.every((meta) => meta.applied_seq === 4n))
    t.ok(metas.every((meta) => Buffer.from(meta.applied_local_digest).equals(localDigest)))
    t.ok(f.stores.every((store) => store.log.begin === 3n))
    f.apply.prepare('UPDATE monsterft_meta_apply SET seq = 0').run()
    f.capture()
    f.stores.forEach((store) => store.adopt())
    t.throws(() => f.stores[0].reconcile(), /apply receipt sequence does not match/)
    f.apply.prepare('UPDATE monsterft_meta_apply SET seq = 1, entry_hash = ?').run(Buffer.alloc(16, 9))
    f.capture()
    f.stores.forEach((store) => store.adopt())
    t.throws(() => f.stores[0].reconcile(), /apply receipt entry hash does not match/)
    f.apply.prepare('UPDATE monsterft_meta_apply SET entry_hash = ?, local_digest = ?')
      .run(hCmd, Buffer.alloc(16, 8))
    f.capture()
    f.stores.forEach((store) => store.adopt())
    t.throws(() => f.stores[0].reconcile(), /apply local digest does not match/)
  } finally { f.cleanup() }
  t.end()
})

test('checkpoint authentication includes term, payload, and chain hash', (t) => {
  for (const column of ['term', 'entry']) {
    const f = fixture().open()
    try {
      const data = record(1n, '')
      f.stores.forEach((store) => store.log.append(data))
      receipt(f.apply, 0n, f.stores[0].log.headHash)
      f.reconcile()
      for (const store of f.stores) {
        if (column === 'term') { store.db.exec('UPDATE raft_log SET term = 2') }
        else { store.db.prepare('UPDATE raft_log SET entry = ?').run(Buffer.from('changed')) }
      }
      t.throws(() => readState(f.stores[0].db), (err) => err.code === Err.LOG_CORRUPT,
        `changing only ${column} fails log hash verification`)
      t.throws(() => f.capture(), (err) => err.code === Err.MONSTER_CORRUPT,
        `changing only ${column} on both DB1s fails capture`)
    } finally { f.cleanup() }
  }
  t.end()
})

test('2-Proc roll-forward enforces same-term voted_for monotonicity', (t) => {
  const cases = [
    { name: 'same term changed vote', loser: [2n, '1'], winner: [2n, '2'], ok: false },
    { name: 'same term cleared vote', loser: [2n, '1'], winner: [2n, null], ok: false },
    { name: 'same term cast vote', loser: [2n, null], winner: [2n, '1'], ok: true },
    { name: 'higher term changed vote', loser: [2n, '1'], winner: [3n, '2'], ok: true },
  ]
  for (const tc of cases) {
    const f = fixture().open()
    try {
      f.stores.forEach((store) => {
        store.db.exec('BEGIN IMMEDIATE')
        store.log.election(tc.loser[0], tc.loser[1])
        store.db.exec('COMMIT')
      })
      f.stores[0].db.exec('BEGIN IMMEDIATE')
      f.stores[0].log.election(tc.winner[0], tc.winner[1])
      sql.bumpRev(f.stores[0].db)
      f.stores[0].db.exec('COMMIT')
      if (tc.ok) {
        const reports = f.capture()
        t.ok(reports.every((r) => r.donor === 'procA'), `${tc.name}: higher rev wins`)
        f.stores.forEach((store) => store.adopt())
        t.equal(f.stores[1].log.elec.term, tc.winner[0], `${tc.name}: adopted term`)
        t.equal(f.stores[1].log.elec.votedFor, tc.winner[1], `${tc.name}: adopted votedFor`)
      } else {
        t.throws(() => f.capture(), /changed same-term voted_for/, `${tc.name}: rejected`)
      }
    } finally { f.cleanup() }
  }
  t.end()
})
