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

const adoptionError = (error) => error.code === Err.MONSTER_CORRUPT ||
  error.code === Err.MONSTER_ILLEGAL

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

test('isolated adoption selection and donor faults cannot commit unsupported replacement', (t) => {
  const cases = ['selected reference', 'selected bit', 'own reference', 'self donor', 'unknown donor']
  for (const fault of cases) {
    const f = fixture()
    try {
      const before = f.snapshot()
      const outlier = f.stores[1]
      const target = fault === 'selected reference' || fault === 'own reference'
        ? f.stores[0] : outlier
      const captured = target._captured
      if (fault === 'selected reference') { captured.selectedDigest = outlier._captured.ownDigest }
      if (fault === 'selected bit') { captured.selectedDigest[0] ^= 1 }
      if (fault === 'own reference') { captured.ownDigest = outlier._captured.ownDigest }
      if (fault === 'self donor') { captured.donor = target.role }
      if (fault === 'unknown donor') { captured.donor = 'procD' }
      t.throws(() => target.adopt(), adoptionError, `${fault}: rejects the fault`)
      t.notOk(target._adopted, 'failed adoption never marks the owner ready')
      t.deepEqual(f.snapshot(), before, 'independent readers see no committed replacement')
      target.close()
      t.deepEqual(f.snapshot(), before, 'owner cleanup preserves the original durable copies')
      f.restart(t)
    } finally { f.cleanup() }
  }
  t.end()
})

test('a donor change to the other supporting local Proc remains a valid adoption', (t) => {
  const f = fixture()
  try {
    const target = f.stores[1]
    t.equal(target._captured.donor, 'procA')
    target._captured.donor = 'procC'
    target.adopt()
    t.ok(f.snapshot().every(({ state }) => stateDigest(state).equals(f.selectedSummary)),
      'the expected state is unchanged when the donor is another majority member')
  } finally { f.cleanup() }
  t.end()
})

test('replacing a complete captured decision cannot turn the minority into the next majority', (t) => {
  for (let outlier = 0; outlier < roles.length; outlier++) {
    const f = fixture(outlier)
    try {
      const before = f.snapshot()
      const target = f.stores.find((store, index) => index !== outlier)
      const captured = target._captured
      // One aggregate-reference substitution changes source and expected state
      // together. The independent read of the other local DB1 must contradict this choice.
      target._captured = {
        ownDigest: captured.ownDigest,
        selectedDigest: f.stores[outlier]._captured.ownDigest,
        donor: roles[outlier],
        receipt: captured.receipt,
      }
      t.throws(() => target.adopt(), (error) => error.code === Err.MONSTER_CORRUPT &&
        /DB1 proc[ABC] does not match selected state/.test(error.message),
      `${roles[outlier]} minority: the unaffected local Proc refuses its promotion`)
      t.deepEqual(f.snapshot(), before, 'no incorrect copy commits before failure')
      target.close()
      t.deepEqual(f.snapshot(), before, 'rollback leaves the original majority intact')
      f.restart(t)
    } finally { f.cleanup() }
  }
  t.end()
})

test('one flipped copy decision cannot install or approve an unsupported state', (t) => {
  for (const mode of ['skip outlier copy', 'copy matching owner']) {
    const f = fixture()
    const equals = Buffer.prototype.equals
    let injected = false
    try {
      const target = f.stores[mode === 'skip outlier copy' ? 1 : 2]
      const { ownDigest, selectedDigest } = target._captured
      const before = f.snapshot()
      Buffer.prototype.equals = function (other) {
        const same = equals.call(this, other)
        if (!injected && this === ownDigest && other === selectedDigest) {
          injected = true
          return !same
        }
        return same
      }
      t.throws(() => target.adopt(), adoptionError, `${mode}: independent evidence rejects the decision`)
      Buffer.prototype.equals = equals
      t.ok(injected, 'exactly the intended decision was changed once')
      t.notOk(target._adopted, 'the faulty decision does not mark adoption complete')
      t.deepEqual(f.snapshot(), before, 'the decision does not change durable state')
      target.close()
      f.restart(t)
    } finally {
      Buffer.prototype.equals = equals
      f.cleanup()
    }
  }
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
