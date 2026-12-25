import test from 'tape'
import { DatabaseSync } from 'node:sqlite'
import * as util from '../src/util.js'
import * as sql from '../src/utils.js'
import * as Err from '../src/error.js'
import { entryHash } from '../src/utilm.js'
import { computeElectionHash } from '../src/log.js'
import { readState, stateDigest, copyDb1Into } from '../src/storage.js'

const max = 9_223_372_036_854_775_807n
const seed = Buffer.alloc(16, 1)
const isCorrupt = (code) => (err) => err instanceof Err.ErrorWithCode && err.code === code

function database() {
  const db = new DatabaseSync(':memory:', { readBigInts: true })
  const elecHash = computeElectionHash({ current_term: 0n, voted_for: null })
  db.exec(`
    CREATE TABLE raft_log (
      seq INTEGER PRIMARY KEY, term INTEGER NOT NULL,
      prev_hash BLOB NOT NULL, entry BLOB NOT NULL, entry_hash BLOB NOT NULL
    );
    CREATE TABLE raft_election (
      id INTEGER PRIMARY KEY, current_term INTEGER, voted_for TEXT, row_hash BLOB NOT NULL
    );
  `)
  db.prepare('INSERT INTO raft_election VALUES (1, 0, NULL, ?)').run(elecHash)
  sql.createMeta(db, seed)
  return db
}

function insertLog(db, seq, term, prevHash, entry) {
  const buf = Buffer.from(entry)
  const hash = entryHash(seq, term, prevHash, buf)
  db.prepare('INSERT INTO raft_log VALUES (?, ?, ?, ?, ?)').run(seq, term, prevHash, buf, hash)
  return hash
}

test('stored log schemas retain original objects, extra fields, and exact byte views', (t) => {
  const backing = Uint8Array.from([8, 9, 10, 11, 12])
  const entry = backing.subarray(1, 4)
  const row = {
    seq: max, term: max, prev_hash: Buffer.alloc(16), entry, entry_hash: Buffer.alloc(16, 1),
    extra: { retained: true },
  }
  t.equal(util.validate(util.logSchemas.row, row, 'log', Err.LOG_CORRUPT), row)
  t.equal(row.entry, entry, 'validation preserves the exact SQLite byte view')
  t.equal(row.entry.buffer, backing.buffer, 'validation does not copy payloads')
  t.equal(row.entry.byteOffset, backing.byteOffset + 1, 'view offset is unchanged')
  t.deepEqual([...row.entry], [9, 10, 11], 'unrelated bytes are excluded')
  t.deepEqual(row.extra, { retained: true }, 'extra fields remain intact')
  for (const empty of [Buffer.alloc(0), new Uint8Array(0)]) {
    const record = { term: 0n, entry: empty }
    t.equal(util.validate(util.logSchemas.record, record, 'log', Err.LOG_CORRUPT), record,
      'empty payload remains valid')
  }
  for (const fields of [
    { seq: -1n }, { seq: max + 1n }, { seq: 0 },
    { term: -1n }, { term: max + 1n }, { term: 0 },
    { prev_hash: Buffer.alloc(8) }, { entry_hash: Buffer.alloc(8) },
    { entry: null }, { entry: 'payload' },
  ]) {
    t.throws(() => util.validate(util.logSchemas.row, { ...row, ...fields }, 'log', Err.LOG_CORRUPT),
      isCorrupt(Err.LOG_CORRUPT), `${Object.keys(fields)[0]} is rejected as log corruption`)
  }
  const election = { term: 0n, votedFor: 'not-in-current-membership', id: 1n }
  t.equal(util.validate(util.logSchemas.election, election, 'election', Err.LOG_CORRUPT), election,
    'nonempty saved votes are not checked against membership')
  t.end()
})

test('Apply receipt variants preserve original hashes and reject invalid initial states', (t) => {
  const initial = { seq: -1n, entry_hash: null, local_digest: null, extra: 'kept' }
  t.equal(sql.validateReceipt(initial), initial, 'initial receipt is returned unchanged')
  const bytes = new Uint8Array(20).fill(7)
  const receipt = { seq: max, entry_hash: bytes.subarray(1, 17), local_digest: Buffer.alloc(16) }
  t.equal(sql.validateReceipt(receipt), receipt, 'completed receipt is returned unchanged')
  t.equal(receipt.entry_hash.buffer, bytes.buffer, 'hash view is not copied')
  t.equal(receipt.entry_hash.byteOffset, bytes.byteOffset + 1, 'hash offset is preserved')
  for (const invalid of [
    null,
    { ...initial, seq: -2n },
    { ...initial, seq: -1 },
    { ...initial, entry_hash: Buffer.alloc(16) },
    { ...initial, local_digest: undefined },
    { ...receipt, seq: max + 1n },
    { ...receipt, entry_hash: null },
    { ...receipt, local_digest: undefined },
  ]) {
    t.throws(() => sql.validateReceipt(invalid), isCorrupt(Err.MONSTER_CORRUPT),
      'invalid receipt remains Monster corruption')
  }
  t.end()
})

test('replication cancellation permits initial metadata and preserves its fence during receipt import', (t) => {
  for (const seq of [0n, 1n]) {
    const db = database()
    try {
      const entry = Buffer.from('committed Apply')
      const h0 = insertLog(db, 0n, 1n, util.ZERO_HASH, entry)
      const h1 = insertLog(db, 1n, 1n, h0, entry)
      if (seq === 1n) {
        sql.copyApplyInto(db, { seq: 0n, entry_hash: h0, local_digest: Buffer.alloc(16) })
      }
      sql.updateMeta(db, { repair_state: BigInt(Err.REPAIR_NO_REPL) })
      t.equal(sql.readMeta(db).repair_state, BigInt(Err.REPAIR_NO_REPL),
        `fence is valid before receipt ${seq}`)
      const receipt = { seq, entry_hash: seq === 0n ? h0 : h1, local_digest: Buffer.alloc(16, Number(seq)) }
      const meta = sql.reconcileReceipt(db, receipt)
      t.equal(meta.applied_seq, seq, 'completed Apply progress is imported')
      t.equal(meta.pending_cmd_seq, seq === 0n ? null : seq, 'pending CMD is preserved')
      t.equal(meta.repair_state, BigInt(Err.REPAIR_NO_REPL), 'receipt import does not clear the fence')
      t.deepEqual(sql.reconcileReceipt(db, receipt), meta, 'repeated reconciliation keeps the fence')
    } finally { db.close() }
  }
  t.end()
})

test('a cancellation fence retains receipt identity, gap and pending-CMD checks', (t) => {
  for (const fault of ['hash', 'gap', 'missing', 'pending', 'no quorum', 'outside']) {
    const db = database()
    try {
      const entry = Buffer.from('committed Apply')
      const h0 = insertLog(db, 0n, 1n, util.ZERO_HASH, entry)
      const h1 = insertLog(db, 1n, 1n, h0, entry)
      sql.copyApplyInto(db, { seq: 0n, entry_hash: h0, local_digest: Buffer.alloc(16) })
      const repair = fault === 'no quorum' ? Err.REPAIR_NO_QUORUM :
        fault === 'outside' ? Err.REPAIR_OUTSIDE : Err.REPAIR_NO_REPL
      sql.updateMeta(db, {
        repair_state: BigInt(repair),
        ...(fault === 'pending' ? { pending_cmd_seq: 0n, pending_local_digest: Buffer.alloc(16) } : {}),
      })
      if (fault === 'missing') { db.exec('DELETE FROM raft_log WHERE seq=1') }
      const receipt = { seq: fault === 'gap' ? 2n : 1n,
        entry_hash: fault === 'hash' ? Buffer.alloc(16, 1) : h1, local_digest: Buffer.alloc(16, 2) }
      const before = sql.readMeta(db)
      t.throws(() => sql.reconcileReceipt(db, receipt), isCorrupt(Err.MONSTER_CORRUPT), fault)
      t.deepEqual(sql.readMeta(db), before, `${fault} leaves checkpoint and fence unchanged`)
    } finally { db.close() }
  }
  t.end()
})

test('startup rows, row hashes, and checkpoint references retain their corruption classifications', (t) => {
  const db = database()
  try {
    const entry = Buffer.from('application payload')
    const h0 = insertLog(db, 0n, 7n, util.ZERO_HASH, entry)
    const validElecHash = computeElectionHash({ current_term: 0n, voted_for: 'former-member' })
    db.prepare('UPDATE raft_election SET current_term = 0, voted_for = ?, row_hash = ?')
      .run('former-member', validElecHash)
    t.deepEqual(readState(db).election, { term: 0n, votedFor: 'former-member' },
      'startup permits a lower election term and an unknown saved voter')
    db.exec('UPDATE raft_election SET current_term = 5')
    t.throws(() => readState(db), isCorrupt(Err.LOG_CORRUPT), 'election row_hash flip is caught')
    db.prepare('UPDATE raft_election SET current_term = 0, voted_for = NULL, row_hash = ?')
      .run(computeElectionHash({ current_term: 0n, voted_for: null }))
    db.exec('UPDATE monsterft_meta SET scrub_page_count = 99')
    t.throws(() => sql.readMeta(db), isCorrupt(Err.MONSTER_CORRUPT), 'meta row_hash flip is caught')
    const hFlip = Buffer.from(h0)
    db.prepare('UPDATE raft_log SET term = 8 WHERE seq = 0').run()
    t.throws(() => sql.verifyEntry(db, 0n, hFlip), isCorrupt(Err.LOG_CORRUPT),
      'tampered row fails entry_hash check as LOG_CORRUPT')
    const h8 = entryHash(0n, 8n, util.ZERO_HASH, entry)
    db.prepare('UPDATE raft_log SET entry_hash = ? WHERE seq = 0').run(h8)
    t.throws(() => sql.verifyEntry(db, 0n, hFlip), isCorrupt(Err.MONSTER_CORRUPT),
      'valid row with a different checkpoint hash remains Monster corruption')
  } finally { db.close() }
  t.end()
})

test('donor copying validates interior rows while preserving the destination on rollback', (t) => {
  for (const mutation of ['term = -1', "entry = 'not a blob'", "entry = X'ff'"]) {
    const donor = database()
    const target = database()
    try {
      let prev = util.ZERO_HASH
      for (let seq = 0n; seq < 3n; seq++) {
        prev = insertLog(donor, seq, 1n, prev, Buffer.from(`entry ${seq}`))
      }
      insertLog(target, 0n, 2n, util.ZERO_HASH, Buffer.from('original'))
      const before = stateDigest(readState(target))
      const donorDigest = stateDigest(readState(donor))
      donor.exec(`UPDATE raft_log SET ${mutation} WHERE seq = 1`)
      target.exec('BEGIN IMMEDIATE')
      t.throws(() => copyDb1Into(target, donor, donorDigest), isCorrupt(Err.LOG_CORRUPT),
        `donor iteration rejects damaged interior row (${mutation})`)
      target.exec('ROLLBACK')
      t.deepEqual(stateDigest(readState(target)), before, 'rollback preserves original target state')
    } finally { donor.close(); target.close() }
  }
  t.end()
})
