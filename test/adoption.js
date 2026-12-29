import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import {
  ProtocolStore, databasePaths, openApplyDatabase, readDatabase, readState, stateDigest,
} from '../src/storage.js'
import * as sql from '../src/utils.js'
import * as Err from '../src/error.js'

const roles = ['procA', 'procB']
const orders = [[0, 1], [1, 0]]

function fixture(ahead = 0) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-adoption-'))
  const base = path.join(directory, 'node')
  const paths = databasePaths(base)
  let generation = 0
  let stores = []
  let db2 = null
  const close = () => {
    for (const store of stores) { store.close() }
    db2?.close()
    db2 = null
  }
  const open = () => {
    const seed = Buffer.alloc(16, ++generation)
    stores = roles.map((role) => new ProtocolStore(role, base))
    for (const store of stores) { store.open(seed) }
    db2 = openApplyDatabase(base, seed)
  }
  const snapshot = () => roles.map((role) => readDatabase(paths[role], (db) => ({
    state: readState(db),
    entries: db.prepare('SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log ORDER BY seq').all(),
  })))
  open()
  // Advance the winning sibling by exactly 1 rev (mid-input crash split).
  stores[ahead].db.exec('BEGIN IMMEDIATE')
  stores[ahead].log.election(5n, 'leader')
  stores[ahead].log.append({ term: 5n, entry: Buffer.alloc(0) })
  sql.bumpRev(stores[ahead].db)
  stores[ahead].db.exec('COMMIT')
  const capture = () => stores.map((store) => store.capture())
  const reports = capture()
  const selected = reports[0].state
  const donorIndex = roles.indexOf(reports[0].donor)
  const selectedSummary = stateDigest(snapshot()[donorIndex].state)
  return {
    get stores() { return stores }, paths, snapshot, selected, selectedSummary, ahead,
    capture,
    cleanup() { close(); fs.rmSync(directory, { recursive: true, force: true }) },
  }
}

test('2-Proc adoption preserves the rev+1 winner for both owners and execution orders', (t) => {
  for (const ahead of [0, 1]) {
    for (const order of orders) {
      const f = fixture(ahead)
      try {
        for (const index of order) { f.stores[index].adopt() }
        t.ok(f.snapshot().every(({ state }) => stateDigest(state).equals(f.selectedSummary)),
          `${roles[ahead]} ahead with order ${order.join('/')}: all copies match`)
        t.ok(f.stores.every((store) => store._adopted && !store.db.isTransaction),
          'successful adoption commits and marks both owners ready')
      } finally { f.cleanup() }
    }
  }
  t.end()
})

test('adoption uses the captured donor snapshot without reading later live mutations', (t) => {
  const f = fixture(0)
  try {
    const target = f.stores[1]
    const donorReader = target._donorSnapshot.db
    t.ok(donorReader.isTransaction, 'capture keeps the selected donor snapshot pinned')
    f.stores[0].db.exec('BEGIN IMMEDIATE')
    f.stores[0].log.election(6n, 'new-donor-vote')
    f.stores[0].log.append({ term: 6n, entry: Buffer.from('after capture') })
    sql.bumpRev(f.stores[0].db)
    f.stores[0].db.exec('COMMIT')
    const changed = f.snapshot()
    target.adopt()
    t.deepEqual(target.stateDigest(), f.selected, 'installed state matches the captured snapshot')
    t.equal(target.log.elec.term, 5n, 'later donor metadata is not installed')
    t.equal(target.log.seq, 0n, 'later donor entries are not installed')
    t.deepEqual(f.snapshot()[0], changed[0], 'adoption does not modify the donor')
    t.ok(target._adopted)
    t.notOk(donorReader.isOpen, 'installation releases the captured donor reader')
  } finally { f.cleanup() }
  t.end()
})

test('matching owner retains no donor reader and skips writes', (t) => {
  const f = fixture(0)
  try {
    const winner = f.stores[0]
    const donorReader = f.stores[1]._donorSnapshot.db
    t.equal(winner._donorSnapshot, null, 'winner retains no donor reader')
    winner.adopt()
    t.ok(winner._adopted)
    t.ok(donorReader.isTransaction, 'outlier still owns its donor snapshot until it adopts')
  } finally { f.cleanup() }
  t.end()
})

test('failed adoption rolls back without modifying target rows', (t) => {
  const f = fixture(0)
  try {
    const target = f.stores[1]
    const before = f.snapshot()[1]
    target.db.exec(`
      CREATE TRIGGER fail_adopt BEFORE INSERT ON raft_log
      BEGIN SELECT RAISE(ABORT, 'adopt write failed'); END
    `)
    t.throws(() => target.adopt(), /adopt write failed/)
    t.notOk(target._adopted)
    t.deepEqual(f.snapshot()[1], before, 'rollback preserves target state')
    const db = new DatabaseSync(f.paths.procB)
    db.exec('DROP TRIGGER fail_adopt')
    db.close()
    target.close()
  } finally { f.cleanup() }
  t.end()
})
