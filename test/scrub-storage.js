import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import {
  ProtocolStore, openApplyDatabase, readState, stateDigest, copyDb1Into,
} from '../src/storage.js'
import * as sql from '../src/utils.js'
import * as Err from '../src/error.js'
import { entryHash } from '../src/utilm.js'
import { ZERO_HASH } from '../src/util.js'

const seed = Buffer.alloc(16, 1)
const roles = ['procA', 'procB']
const fields = ['scrub_next_page', 'scrub_cycle_end', 'scrub_cmd_count', 'scrub_page_count']
const progress = (db) => {
  const meta = sql.readMeta(db)
  return Object.fromEntries(fields.map((field) => [field, meta[field]]))
}
const update = (db, values) => sql.updateMeta(db, {
  scrub_next_page: values[0], scrub_cycle_end: values[1],
  scrub_cmd_count: values[2], scrub_page_count: values[3],
})

function fixture() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-scrub-storage-'))
  const base = path.join(dir, 'node.db')
  let stores = []
  let apply = null
  return {
    get stores() { return stores },
    get apply() { return apply },
    open() {
      stores = roles.map((role) => new ProtocolStore(role, base))
      stores.forEach((store) => store.open(seed))
      apply = openApplyDatabase(base, seed)
      return this
    },
    close() {
      stores.forEach((store) => store.close())
      if (apply !== null) { apply.close(); apply = null }
    },
    reconcile() {
      stores.forEach((store) => store.capture())
      stores.forEach((store) => store.adopt())
      return stores.map((store) => store.reconcile())
    },
    cleanup() { this.close(); fs.rmSync(dir, { recursive: true, force: true }) },
  }
}

test('scrub progress survives reopening and removal of historical commands', (t) => {
  const f = fixture().open()
  try {
    for (const store of f.stores) {
      t.deepEqual(progress(store.db), {
        scrub_next_page: 1n, scrub_cycle_end: 0n, scrub_cmd_count: 0n, scrub_page_count: 0n,
      }, 'fresh progress starts at page one with no active cycle')
      store.db.exec('BEGIN IMMEDIATE')
      store.log.appendBatch([
        { term: 1n, entry: Buffer.alloc(0) },
        { term: 1n, entry: Buffer.from('old scrub command') },
        { term: 1n, entry: Buffer.from('old scrub SYNC') },
      ])
      update(store.db, [65n, 1000n, 19n, 1200n])
      store.db.exec('COMMIT')
      // A retained-history scan cannot recover progress from these old commands.
      store.db.exec('DELETE FROM raft_log WHERE seq < 2')
      store.log.readHead()
    }
    f.close()
    f.open()
    for (const store of f.stores) {
      t.equal(store.log.begin, 2n, 'old scrub command stays pruned')
      t.deepEqual(progress(store.db), {
        scrub_next_page: 65n, scrub_cycle_end: 1000n, scrub_cmd_count: 19n, scrub_page_count: 1200n,
      }, 'cursor, fixed cycle end, command count, and latest size remain durable')
    }
  } finally { f.cleanup() }
  t.end()
})

test('scrub progress participates in protocol state digests and logical copying', (t) => {
  const f = fixture().open()
  try {
    const donor = f.stores[0].db
    const target = f.stores[1].db
    update(donor, [1n, 10n, 0n, 0n])
    const before = stateDigest(readState(donor))
    for (const field of fields) {
      donor.exec('BEGIN IMMEDIATE')
      const cur = sql.readMeta(donor)
      sql.updateMeta(donor, { [field]: cur[field] + 1n })
      t.notDeepEqual(stateDigest(readState(donor)), before, `${field} changes protocol identity`)
      donor.exec('ROLLBACK')
    }
    update(donor, [49n, 500n, 20n, 900n])
    target.exec('BEGIN IMMEDIATE')
    sql.claimGeneration(target, 'monsterft_meta', Buffer.alloc(16, 2))
    const selected = stateDigest(readState(donor))
    copyDb1Into(target, donor, selected)
    target.exec('COMMIT')
    t.deepEqual(progress(target), progress(donor), 'logical copy includes all scrub state')
    t.deepEqual(stateDigest(readState(target)), selected, 'copied protocol state matches donor')
    t.deepEqual(Buffer.from(target.prepare('SELECT generation FROM monsterft_meta').get().generation),
      Buffer.alloc(16, 2), 'logical copy retains the recipient generation')
  } finally { f.cleanup() }
  t.end()
})

test('local 2-Proc reconciliation rolls forward an adjacent scrub cursor revision', (t) => {
  const f = fixture().open()
  try {
    update(f.stores[0].db, [33n, 80n, 9n, 120n])
    sql.bumpRev(f.stores[0].db)
    const selections = f.stores.map((store) => store.capture())
    t.ok(selections.every((selection) => selection.donor === 'procA'), 'adjacent rev+1 selects donor')
    f.stores.forEach((store) => store.adopt())
    const expected = progress(f.stores[0].db)
    t.deepEqual(progress(f.stores[1].db), expected, 'roll-forward installs donor scrub progress')
    f.close()
    f.open()
    t.deepEqual(progress(f.stores[1].db), expected, 'reconciled progress survives restart')
  } finally { f.cleanup() }
  t.end()
})

test('recovering a completed Apply receipt does not advance an unfinished scrub', (t) => {
  const f = fixture().open()
  try {
    const setup = { term: 1n, entry: Buffer.alloc(0) }
    const scrub = { term: 1n, entry: Buffer.from('pending scrub command') }
    const setupHash = entryHash(0n, setup.term, ZERO_HASH, setup.entry)
    const scrubHash = entryHash(1n, scrub.term, setupHash, scrub.entry)
    for (const store of f.stores) {
      store.db.exec('BEGIN IMMEDIATE')
      store.log.appendBatch([setup, scrub])
      sql.copyApplyInto(store.db, {
        seq: 0n, entry_hash: setupHash, local_digest: Buffer.alloc(16),
      })
      update(store.db, [25n, 100n, 15n, 130n])
      store.db.exec('COMMIT')
    }
    const expected = progress(f.stores[0].db)
    f.apply.prepare(`UPDATE monsterft_meta_apply SET seq = 1,
      entry_hash = ?, local_digest = ?`).run(scrubHash, Buffer.alloc(16, 3))
    const restored = f.reconcile()
    t.ok(restored.every((meta) => meta.applied_seq === 1n && meta.pending_cmd_seq === 1n),
      'startup imports the already committed Apply receipt as a pending CMD')
    t.ok(f.stores.every((store) => fields.every((field) => progress(store.db)[field] === expected[field])),
      'import preserves cursor, cycle, command count, and cached size')
    f.close()
    f.open()
    const reopened = f.reconcile()
    t.ok(reopened.every((meta) => meta.pending_cmd_seq === 1n), 'a second restart still awaits SYNC')
    t.deepEqual(progress(f.stores[0].db), expected, 'repeated reconciliation does not advance progress')
  } finally { f.cleanup() }
  t.end()
})

test('ProtocolStore open, adopt, stateDigest, and reconcile fail cleanly without leaking state or locks', (t) => {
  const f = fixture().open()
  try {
    const [a, b] = f.stores
    // 1. Re-calling open() with a different generation fails with GENERATION_DIFF.
    t.throws(() => a.open(Buffer.alloc(16, 9)), (err) => err.code === Err.GENERATION_DIFF,
      'open() on an already-open store rejects a different generation')

    // 2. Advance a by rev+1, capture on b, then force adopt() to fail via takeover on b.
    a.db.exec('BEGIN IMMEDIATE')
    a.log.appendBatch([{ term: 1n, entry: Buffer.from('newer') }])
    sql.bumpRev(a.db)
    a.db.exec('COMMIT')
    a.capture()
    b.capture()
    t.ok(b._donorSnapshot !== null, 'lagging store captured donor snapshot')
    // Claim a newer generation on b so adopt() fails before writing.
    b.db.exec('BEGIN IMMEDIATE')
    b.db.prepare('UPDATE monsterft_meta SET generation = ? WHERE id = 1').run(Buffer.alloc(16, 5))
    b.db.exec('COMMIT')
    t.throws(() => b.adopt(), (err) => err.code === Err.GENERATION_DIFF,
      'adopt() fails when recipient generation changed')
    // A second adopt() must NOT silently succeed by taking the else branch.
    t.throws(() => b.adopt(), (err) => err.code === Err.MONSTER_ILLEGAL,
      'failed adopt() clears captured state so retry cannot skip adoption')

    // 3. stateDigest() and reconcile() roll back open transactions on error.
    t.throws(() => b.stateDigest(), (err) => err.code === Err.GENERATION_DIFF,
      'stateDigest() fails on generation mismatch')
    t.equal(b.db.isTransaction, false, 'stateDigest() rolls back its read transaction on error')
    a.adopt()
    a.db.exec('BEGIN IMMEDIATE')
    a.db.prepare('UPDATE monsterft_meta SET generation = ? WHERE id = 1').run(Buffer.alloc(16, 6))
    a.db.exec('COMMIT')
    t.throws(() => a.reconcile(), (err) => err.code === Err.GENERATION_DIFF,
      'reconcile() fails on generation mismatch')
    t.equal(a.db.isTransaction, false, 'reconcile() rolls back its write transaction on error')

    // 4. Failed open() after log.open() closes the store cleanly.
    a.db.exec('PRAGMA ignore_check_constraints = ON; UPDATE monsterft_meta SET applied_seq = -99 WHERE id = 1')
    a.close()
    t.throws(() => a.open(Buffer.alloc(16, 7)), (err) => err.code === Err.MONSTER_CORRUPT,
      'open() rejects corrupt DB1 meta')
    t.equal(a.log.isOpen, false, 'failed open() closes log cleanly without leaking transaction')
  } finally { f.cleanup() }
  t.end()
})
