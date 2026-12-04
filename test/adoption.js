import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import { DatabaseSync } from 'node:sqlite'
import { readDb1Image } from '../src/dbpage.js'
import path from 'node:path'
import {
  ProtocolStore, databasePaths, openApplyDatabase, readDatabase, readState, stateDigest,
} from '../src/storage.js'
import * as Err from '../src/error.js'
import { interceptPageWrites } from './fixtures/dbpage-fault.js'

const roles = ['procA', 'procB', 'procC']
const orders = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]]

function fixture(outlier = 1) {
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
    entries: db.prepare('SELECT seq, term, entry FROM raft_log ORDER BY seq').all(),
  })))
  open()
  for (let i = 0; i < stores.length; i++) {
    if (i === outlier) { continue }
    stores[i].log.election(5n, 'leader')
    stores[i].log.append({ term: 5n, entry: Buffer.alloc(0) })
  }
  const capture = () => stores.map((store) => store.capture())
  const reports = capture()
  const selected = reports[0].state
  const selectedSummary = stateDigest(snapshot()[roles.indexOf(reports[0].donor)].state)
  return {
    get stores() { return stores }, paths, snapshot, selected, selectedSummary,
    capture,
    restart(t) {
      close()
      open()
      const reports = capture()
      t.ok(reports.every(({ state }) => state.equals(reports[0].state)),
        'fresh owners still independently select the original majority')
      for (const store of stores) { store.adopt() }
      for (const store of stores) { store.reconcile() }
      t.ok(snapshot().every(({ state }) => stateDigest(state).equals(selectedSummary)),
        'reopening converges to the original majority')
    },
    cleanup() { close(); fs.rmSync(directory, { recursive: true, force: true }) },
  }
}

test('adoption preserves the selected majority for every outlier and execution order', (t) => {
  for (let outlier = 0; outlier < roles.length; outlier++) {
    for (const order of orders) {
      const f = fixture(outlier)
      try {
        for (const index of order) { f.stores[index].adopt() }
        t.ok(f.snapshot().every(({ state }) => stateDigest(state).equals(f.selectedSummary)),
          `${roles[outlier]} outlier with order ${order.join('/')}: all copies match`)
        const images = roles.map((role) => readDatabase(f.paths[role], readDb1Image))
        t.ok(images.every((image) => image.digest.equals(images[0].digest)),
          'complete canonical images match after adoption')
        t.ok(f.stores.every((store) => store._adopted && !store.db.isTransaction),
          'successful adoption commits and marks every owner ready')
      } finally { f.cleanup() }
    }
  }
  t.end()
})

test('adoption uses the captured donor image without reopening or reconfirming its peers', (t) => {
  const f = fixture()
  try {
    const target = f.stores[1]
    const donorReader = target._donorSnapshot.db
    t.ok(donorReader.isTransaction, 'capture keeps the selected donor snapshot pinned')
    // Startup is normally quiescent. Changing both live peers here makes a new
    // donor scan or second majority check distinguishable from snapshot reuse.
    f.stores[0].log.election(6n, 'new-donor-vote')
    f.stores[0].log.append({ term: 6n, entry: Buffer.from('after capture') })
    f.stores[2].log.election(7n, 'new-peer-vote')
    const changed = f.snapshot()
    target.adopt()
    const installed = readDatabase(f.paths.procB, (db) => readDb1Image(db).digest)
    t.deepEqual(installed, f.selected, 'the installed image is the one approved during capture')
    t.equal(target.log.elec.term, 5n, 'later donor metadata is not installed')
    t.equal(target.log.seq, 0n, 'later donor entries are not installed')
    const after = f.snapshot()
    t.deepEqual(after[0], changed[0], 'adoption does not modify the donor')
    t.deepEqual(after[2], changed[2], 'adoption does not modify the second peer')
    t.ok(target._adopted)
    t.notOk(donorReader.isOpen, 'installation releases the captured donor reader')
  } finally { f.cleanup() }
  t.end()
})

test('matching owners keep their databases without page installation', (t) => {
  const f = fixture()
  let writes = 0
  const restore = interceptPageWrites((args, write) => { writes++; return write() })
  try {
    const donorReader = f.stores[1]._donorSnapshot.db
    for (const store of [f.stores[0], f.stores[2]]) {
      const db = store.db
      t.equal(store._donorSnapshot, null, 'a matching owner retains no donor reader')
      store.adopt()
      t.equal(store.db, db, 'a matching owner keeps its existing connection')
      t.ok(store._adopted)
    }
    t.equal(writes, 0, 'the captured keep decisions perform no page writes')
    t.ok(donorReader.isTransaction, 'the outlier still owns its donor snapshot until it adopts')
  } finally { restore(); f.cleanup() }
  t.end()
})

test('destination verification rejects altered page bytes before commit', (t) => {
  for (const table of ['raft_election', 'raft_log', 'monsterft_meta']) {
    const f = fixture()
    const target = f.stores[1]
    const prepare = DatabaseSync.prototype.prepare
    let injected = false
    try {
      const before = f.snapshot()
      const beforeImages = roles.map((role) =>
        readDatabase(f.paths[role], readDb1Image).digest.toString('hex'))
      const pgno = Number(f.stores[0].db.prepare(
        'SELECT rootpage FROM sqlite_schema WHERE name = ?').get(table).rootpage)
      DatabaseSync.prototype.prepare = function (sql) {
        const statement = prepare.call(this, sql)
        if (!/INSERT INTO (?:main\.)?sqlite_dbpage/i.test(sql)) { return statement }
        const run = statement.run
        statement.run = function (...args) {
          const index = args.findIndex((value) => ArrayBuffer.isView(value))
          if (!injected && Number(args[0]) === pgno && index >= 0) {
            injected = true
            const page = Buffer.from(args[index])
            const pointerEnd = 8 + 2 * page.readUInt16BE(3)
            if (page[0] !== 13 || pointerEnd >= page.readUInt16BE(5)) {
              throw new Error('fixture must leave unused bytes in a table leaf')
            }
            // A valid but different byte must fail complete-image verification.
            page[pointerEnd] ^= 1
            args[index] = page
          }
          return run.apply(this, args)
        }
        return statement
      }
      t.throws(() => target.adopt(), (error) => error.code === Err.MONSTER_CORRUPT,
        `${table}: full-page readback detects changed unused bytes`)
      DatabaseSync.prototype.prepare = prepare
      t.ok(injected, 'one copied page was changed')
      t.notOk(target._adopted)
      t.deepEqual(f.snapshot(), before, 'no altered protocol state commits')
      t.deepEqual(roles.map((role) =>
        readDatabase(f.paths[role], readDb1Image).digest.toString('hex')), beforeImages,
      'rollback preserves every original canonical page')
      target.close()
      f.restart(t)
    } finally {
      DatabaseSync.prototype.prepare = prepare
      f.cleanup()
    }
  }
  t.end()
})
