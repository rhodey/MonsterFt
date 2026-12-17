import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { MonsterProc } from '../src/proc.js'
import { databasePaths, openApplyDatabase, readDatabase } from '../src/storage.js'
import { digestEntry } from '../src/utilm.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'
import { interceptPageWrites } from './fixtures/dbpage-fault.js'
import { readDb1Image } from '../src/dbpage.js'

const roles = ['procA', 'procB', 'procC']
const seed = Buffer.alloc(16, 1)
const replacementSeed = Buffer.alloc(16, 2)

function fixture() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-storage-cleanup-'))
  const base = path.join(dir, 'node')
  const groups = []
  let cid = 0
  return {
    base, paths: databasePaths(base),
    group(generation = seed) {
      const replies = roles.map(() => [])
      const events = roles.map(() => [])
      const procs = roles.map((role, i) => {
        const proc = new MonsterProc(role, 'a', ['a', 'b', 'c'], (to, frame) => {
          if (to !== 'gate') { throw new Error('unexpected destination') }
          replies[i].push(wire.decodeFrame(frame))
        }, base)
        proc.on('error', (error) => events[i].push({ type: 'error', error }))
        proc.on('close', () => events[i].push({ type: 'close' }))
        return proc
      })
      const group = {
        procs, replies, events,
        request(i, type, fields = {}) {
          const message = { cid: rpcId(`cleanup-${++cid}`), type, ...fields }
          procs[i].onReceive(wire.encodeFrame(message), 'gate')
          return replies[i].find((reply) => reply.cid === message.cid)
        },
        phase(type) {
          for (let i = 0; i < procs.length; i++) {
            const reply = this.request(i, type, type === 'hello' ? { seed: generation } : {})
            if (reply?.type !== 'ack') { throw new Error(`startup failed at ${type}`) }
          }
        },
        open() {
          this.phase('hello')
          this.phase('open')
          openApplyDatabase(base, generation).close()
          return this
        },
      }
      groups.push(group)
      return group
    },
    cleanup() {
      for (const { procs } of groups) {
        for (const proc of procs) {
          try { proc.close() } catch { }
          // Release injected failed-close handles, as process exit would.
          if (proc.log.isOpen) { proc.store.close() }
        }
      }
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('Proc startup preserves operation failures and attempts database cleanup only once', (t) => {
  for (const phase of ['open', 'adopt', 'reconcile']) {
    const f = fixture()
    const nativeClose = DatabaseSync.prototype.close
    try {
      let group
      if (phase === 'open') {
        const initial = f.group().open()
        for (const proc of initial.procs) { proc.close() }
        const db = new DatabaseSync(f.paths.procA)
        try {
          db.exec(`CREATE TRIGGER reject_claim BEFORE UPDATE ON monsterft_meta
            BEGIN SELECT RAISE(ABORT, 'generation claim failed'); END`)
        } finally { db.close() }
        group = f.group(replacementSeed)
        group.phase('hello')
      } else {
        group = f.group().open()
        group.phase('capture')
        if (phase === 'reconcile') { group.phase('adopt') }
        f.group(replacementSeed).open()
      }
      const proc = group.procs[0]
      const cleanupError = new Err.ErrorWithCode('native close failed', Err.SQLITE_ERROR)
      cleanupError.stack = 'original native close stack'
      let attempts = 0
      DatabaseSync.prototype.close = function () {
        if (this === proc.db && ++attempts === 1) { throw cleanupError }
        return nativeClose.call(this)
      }
      const reentrant = []
      proc.on('error', () => {
        try { proc.close() } catch (err) { reentrant.push(err) }
      })
      const response = group.request(0, phase)
      if (phase === 'open') {
        t.equal(response?.type, 'err', 'failed open never sends a successful completion')
        t.equal(response?.code, Err.REPAIR_CORRUPT, 'database startup failure is offered to repair')
      } else {
        t.equal(response?.type, 'err', `${phase}: stale generation sends best-effort ERR`)
        t.equal(response?.code, Err.GENERATION_DIFF, `${phase}: stale generation reports GENERATION_DIFF`)
      }
      t.deepEqual(group.events[0].map(({ type }) => type), ['error', 'error'],
        `${phase}: reports original and cleanup failures without close`)
      const original = group.events[0][0].error
      t.equal(original.code, phase === 'open' ? Err.REPAIR_CORRUPT : Err.GENERATION_DIFF,
        `${phase}: original failure is reported first`)
      t.ok(original.message.includes(phase === 'open' ? 'generation claim failed' : 'generation different'),
        `${phase}: original diagnostic is preserved`)
      t.equal(group.events[0][1]?.error, cleanupError, `${phase}: cleanup failure is also reported`)
      t.equal(cleanupError.stack, 'original native close stack', `${phase}: cleanup stack is preserved`)
      t.equal(proc._fatalError, original, `${phase}: fatal state retains the original failure`)
      t.ok(proc._stopped, `${phase}: Proc has stopped despite failed cleanup`)
      t.ok(proc.log.isOpen, `${phase}: failed cleanup leaves the owner handle open`)
      t.equal(attempts, 1, `${phase}: native close is attempted only once`)
      t.deepEqual(reentrant, [cleanupError, cleanupError], `${phase}: listeners cannot retry teardown`)
      t.throws(() => proc.close(), (err) => err === cleanupError,
        `${phase}: explicit close retains its first failure`)
      t.equal(group.request(0, 'close').type, 'err', `${phase}: close request cannot ACK failed cleanup`)
      t.equal(attempts, 1, `${phase}: later close does not retry native cleanup`)
      const replies = group.replies[0].length
      group.request(0, 'hello', { seed })
      t.equal(group.replies[0].length, replies, `${phase}: stopped owner accepts no new work`)
    } finally {
      DatabaseSync.prototype.close = nativeClose
      f.cleanup()
    }
  }
  t.end()
})

test('temporary reader cleanup preserves a stale Proc generation failure', (t) => {
  const f = fixture()
  const nativeClose = DatabaseSync.prototype.close
  let reader = null
  try {
    const old = f.group().open()
    const replacement = f.group(replacementSeed).open()
    const owners = new Set([...old.procs, ...replacement.procs].map((proc) => proc.db))
    let readerCloses = 0
    let ownerCloses = 0
    DatabaseSync.prototype.close = function () {
      if (!owners.has(this)) {
        reader = this
        readerCloses++
        throw new Err.ErrorWithCode('reader close failed', Err.SQLITE_ERROR)
      }
      ownerCloses++
      return nativeClose.call(this)
    }
    const response = old.request(0, 'capture')
    t.equal(response?.type, 'err', 'stale capture sends best-effort ERR')
    t.equal(response?.code, Err.GENERATION_DIFF, 'stale capture ERR carries GENERATION_DIFF')
    t.deepEqual(old.events[0].map(({ type }) => type), ['error', 'close'],
      'original failure precedes successful owner close notification')
    const error = old.events[0][0].error
    t.equal(error.code, Err.GENERATION_DIFF, 'reader close failure does not hide generation failure')
    t.equal(error.message, 'DB1 generation different')
    t.ok(error.stack.includes('checkGeneration'), 'generation failure retains its original stack')
    t.equal(readerCloses, 1, 'temporary reader cleanup is attempted once')
    t.equal(ownerCloses, 1, 'Proc owner cleanup is attempted once')
    t.notOk(old.procs[0].log.isOpen, 'owner database closes after the capture failure')
  } finally {
    DatabaseSync.prototype.close = nativeClose
    if (reader !== null) { nativeClose.call(reader) }
    f.cleanup()
  }
  t.end()
})

test('Proc cleanup rolls back failed adoption and allows a replacement to finish startup', (t) => {
  const f = fixture()
  try {
    const group = f.group().open()
    const proc = group.procs[0]
    proc.log.append({ term: 1n, entry: Buffer.from('minority history') })
    group.phase('capture')
    let writes = 0
    const restore = interceptPageWrites((args, write) => {
      if (++writes === 2) { throw new Error('adoption rejected') }
      return write()
    })
    try { t.equal(group.request(0, 'adopt')?.type, 'err', 'failed adoption sends best-effort ERR') }
    finally { restore() }
    t.equal(writes, 2, 'one page is written before the injected failure')
    t.deepEqual(group.events[0].map(({ type }) => type), ['error', 'close'],
      'Proc reports the failure and closes its database')
    t.ok(group.events[0][0].error.message.includes('adoption rejected'))
    t.notOk(proc.log.isOpen, 'Proc owns cleanup after failed storage work')
    const db = new DatabaseSync(f.paths.procA, { readBigInts: true })
    try {
      t.equal(Buffer.from(db.prepare('SELECT entry FROM raft_log').get().entry).toString(),
        'minority history', 'partial donor replacement rolls back the removed log row')
      t.equal(db.prepare('SELECT current_term FROM raft_election').get().current_term,
        0n, 'partial donor replacement rolls back the removed election row')
    } finally { db.close() }
    const replacement = f.group(replacementSeed).open()
    for (const phase of ['capture', 'adopt', 'reconcile']) { replacement.phase(phase) }
    t.ok(replacement.procs.every((owner) => owner.log.seq === -1n),
      'new owners adopt the majority and complete startup')
    t.ok(replacement.events.every((events) => events.length === 0),
      'replacement startup has no diagnostic or close events')
  } finally { f.cleanup() }
  t.end()
})

test('adoption readback rejects altered pages before commit and preserves recovery', (t) => {
  for (const table of ['raft_election', 'monsterft_meta', 'raft_log']) {
    const f = fixture()
    let restore = () => {}
    try {
      const group = f.group().open()
      const entryHash = digestEntry(1n, Buffer.alloc(0))
      for (const [index, proc] of group.procs.entries()) {
        proc.log.append({ term: 1n, entry: Buffer.alloc(0) })
        proc.log.election(index === 0 ? 7n : 5n, 'b')
        proc.db.prepare(`UPDATE monsterft_meta SET applied_seq = 0,
          applied_entry_hash = ?, receipt_seq = 0, receipt_entry_hash = ?,
          applied_local_digest = ?`).run(entryHash, entryHash, Buffer.alloc(16))
      }
      const db2 = new DatabaseSync(f.paths.apply)
      try {
        db2.prepare(`UPDATE monsterft_meta_apply SET seq = 0,
          entry_hash = ?, local_digest = ?`).run(entryHash, Buffer.alloc(16))
      } finally { db2.close() }
      const snapshot = () => roles.map((role) =>
        readDatabase(f.paths[role], (db) => readDb1Image(db).digest.toString('hex')))
      const before = snapshot()
      const pgno = Number(group.procs[1].db.prepare(
        'SELECT rootpage FROM sqlite_schema WHERE name = ?').get(table).rootpage)
      let injected = false
      group.phase('capture')
      restore = interceptPageWrites((args, write) => {
        const index = args.findIndex((value) => ArrayBuffer.isView(value))
        if (!injected && Number(args[0]) === pgno && index >= 0) {
          injected = true
          const page = Buffer.from(args[index])
          const pointerEnd = 8 + 2 * page.readUInt16BE(3)
          if (page[0] !== 13 || pointerEnd >= page.readUInt16BE(5)) {
            throw new Error('fixture must leave unused bytes in a table leaf')
          }
          page[pointerEnd] ^= 1
          args[index] = page
        }
        return write()
      })
      const response = group.request(0, 'adopt')
      t.equal(response?.type, 'err', `${table}: failed copy cannot ACK adoption`)
      t.equal(response?.code, Err.REPAIR_CORRUPT)
      restore()
      t.ok(injected, 'the copied page was changed')
      t.deepEqual(group.events[0].map(({ type }) => type), ['error', 'close'],
        `${table}: original failure precedes owner shutdown`)
      t.equal(group.events[0][0].error.code, Err.REPAIR_CORRUPT,
        `${table}: structurally valid wrong page fails verification`)
      t.deepEqual(snapshot(), before, `${table}: rollback preserves every original page image`)
      for (const proc of group.procs) { proc.close() }
      const replacement = f.group(replacementSeed).open()
      for (const phase of ['capture', 'adopt', 'reconcile']) { replacement.phase(phase) }
      const after = snapshot()
      t.ok(after.every((digest) => digest === after[0]),
        `${table}: reopening still adopts the original majority`)
      t.ok(replacement.procs.every((proc) => proc.log.elec.term === 5n), 'majority election preserved')
      t.ok(replacement.events.every((events) => events.length === 0),
        `${table}: replacement finishes without diagnostics`)
    } finally { restore(); f.cleanup() }
  }
  t.end()
})

test('readDatabase preserves read transaction failures but reports cleanup failure after success', (t) => {
  const f = fixture()
  const nativeClose = DatabaseSync.prototype.close
  const nativeExec = DatabaseSync.prototype.exec
  const db = new DatabaseSync(f.paths.apply)
  db.close()
  try {
    for (const phase of ['BEGIN', 'read', 'COMMIT', 'success']) {
      const original = new Error(`original ${phase} failure`)
      original.stack = `original ${phase} stack`
      const cleanupError = new Error('reader close failed')
      let reader = null
      let attempts = 0
      DatabaseSync.prototype.exec = function (sql) {
        if (sql === phase) { throw original }
        return nativeExec.call(this, sql)
      }
      DatabaseSync.prototype.close = function () {
        reader = this
        attempts++
        throw cleanupError
      }
      try {
        t.throws(() => readDatabase(f.paths.apply, () => {
          if (phase === 'read') { throw original }
          return 42
        }), (err) => err === (phase === 'success' ? cleanupError : original),
        `${phase}: preserves the correct error identity`)
        t.equal(attempts, 1, `${phase}: native close is attempted once`)
        t.equal(original.stack, `original ${phase} stack`, `${phase}: original stack is unchanged`)
      } finally {
        DatabaseSync.prototype.close = nativeClose
        DatabaseSync.prototype.exec = nativeExec
        if (reader !== null) { nativeClose.call(reader) }
      }
    }
  } finally { f.cleanup() }
  t.end()
})

test('captured donor readers are released on adoption, cancellation, failure, and recapture', (t) => {
  for (const action of ['adopt', 'close', 'failed adopt', 'recapture']) {
    const f = fixture()
    const nativeExec = DatabaseSync.prototype.exec
    let restore = () => {}
    try {
      const group = f.group().open()
      const proc = group.procs[0]
      proc.log.append({ term: 1n, entry: Buffer.from('minority') })
      const readers = []
      DatabaseSync.prototype.exec = function (sql) {
        if (sql === 'BEGIN') { readers.push(this) }
        return nativeExec.call(this, sql)
      }
      t.equal(group.request(0, 'capture').type, 'ack')
      DatabaseSync.prototype.exec = nativeExec
      const snapshot = proc.store._donorSnapshot
      t.deepEqual(readers.filter((db) => db.isOpen), [snapshot.db],
        `${action}: capture retains only the selected donor reader`)
      t.ok(snapshot.db.isTransaction, 'the selected snapshot remains pinned')

      if (action === 'close') {
        proc.close()
      } else if (action === 'recapture') {
        proc.store.capture()
        t.notEqual(proc.store._donorSnapshot.db, snapshot.db, 'recapture replaces the old reader')
        t.ok(proc.store._donorSnapshot.db.isTransaction, 'the new capture pins its selected image')
        const replacement = proc.store._donorSnapshot.db
        proc.close()
        t.notOk(replacement.isOpen, 'cancellation also releases the replacement reader')
      } else if (action === 'failed adopt') {
        let writes = 0
        restore = interceptPageWrites((args, write) => {
          if (++writes === 2) { throw new Error('interrupted install') }
          return write()
        })
        t.equal(group.request(0, 'adopt')?.type, 'err', 'failed installation sends best-effort ERR')
        t.equal(writes, 2, 'the failure follows an actual page write')
      } else {
        t.equal(group.request(0, 'adopt').type, 'ack')
        t.ok(proc.log.isOpen, 'successful adoption keeps the recipient owner open')
        t.ok(proc.store._adopted)
      }
      t.notOk(snapshot.db.isOpen, `${action}: the original donor reader is closed`)
      t.equal(proc.store._donorSnapshot, null, `${action}: no donor reader remains owned`)
    } finally {
      restore()
      DatabaseSync.prototype.exec = nativeExec
      f.cleanup()
    }
  }
  t.end()
})

test('matching copies retain no donor reader after capture', (t) => {
  const f = fixture()
  const nativeExec = DatabaseSync.prototype.exec
  try {
    const group = f.group().open()
    const readers = []
    DatabaseSync.prototype.exec = function (sql) {
      if (sql === 'BEGIN') { readers.push(this) }
      return nativeExec.call(this, sql)
    }
    t.equal(group.request(0, 'capture').type, 'ack')
    DatabaseSync.prototype.exec = nativeExec
    t.ok(readers.length > 0, 'capture actually read the local databases')
    t.ok(readers.every((db) => !db.isOpen), 'all temporary readers are closed')
    t.equal(group.procs[0].store._donorSnapshot, null)
  } finally {
    DatabaseSync.prototype.exec = nativeExec
    f.cleanup()
  }
  t.end()
})

test('partial capture failures release every reader already opened', (t) => {
  // 1. Non-corruption errors (SQLITE_BUSY) abort immediately at every reader and close all opened readers.
  for (const failAt of [1, 2, 3, 4]) {
    const f = fixture()
    const nativeExec = DatabaseSync.prototype.exec
    try {
      const group = f.group().open()
      const readers = []
      const failure = new Err.ErrorWithCode('capture database busy', Err.SQLITE_ERROR, 5)
      DatabaseSync.prototype.exec = function (sql) {
        if (sql === 'BEGIN') {
          readers.push(this)
          if (readers.length === failAt) { throw failure }
        }
        return nativeExec.call(this, sql)
      }
      const response = group.request(0, 'capture')
      t.equal(response?.type, 'err', `busy reader ${failAt}: failed capture cannot ACK`)
      t.equal(response?.code, Err.SQLITE_ERROR)
      DatabaseSync.prototype.exec = nativeExec
      t.equal(readers.length, failAt, 'the failure occurs at the intended reader')
      t.ok(readers.every((db) => !db.isOpen), 'every opened reader is closed')
      t.equal(group.events[0][0].error, failure, 'the original capture failure is reported')
      t.notOk(group.procs[0].log.isOpen, 'Proc cleanup closes the owner too')
      t.equal(group.procs[0].store._donorSnapshot, null)
    } finally {
      DatabaseSync.prototype.exec = nativeExec
      f.cleanup()
    }
  }

  // 2. Corruption errors on DB2 (reader 4) or two DB1 readers close all opened readers and report REPAIR_CORRUPT.
  for (const failingReaders of [[1, 2], [2, 3], [4]]) {
    const f = fixture()
    const nativeExec = DatabaseSync.prototype.exec
    try {
      const group = f.group().open()
      const readers = []
      const failure = new Err.ErrorWithCode('capture read failed', Err.SQLITE_ERROR)
      DatabaseSync.prototype.exec = function (sql) {
        if (sql === 'BEGIN') {
          readers.push(this)
          if (failingReaders.includes(readers.length)) { throw failure }
        }
        return nativeExec.call(this, sql)
      }
      const response = group.request(0, 'capture')
      t.equal(response?.type, 'err', `corrupt readers ${failingReaders.join(',')}: failed capture cannot ACK`)
      t.equal(response?.code, Err.REPAIR_CORRUPT)
      DatabaseSync.prototype.exec = nativeExec
      t.ok(readers.every((db) => !db.isOpen), 'every opened reader is closed')
      t.notOk(group.procs[0].log.isOpen, 'Proc cleanup closes the owner too')
      t.equal(group.procs[0].store._donorSnapshot, null)
    } finally {
      DatabaseSync.prototype.exec = nativeExec
      f.cleanup()
    }
  }
  t.end()
})

test('donor reader close failure does not prevent recipient owner cleanup', (t) => {
  const f = fixture()
  const nativeClose = DatabaseSync.prototype.close
  let donorDb
  try {
    const group = f.group().open()
    const proc = group.procs[0]
    proc.log.append({ term: 1n, entry: Buffer.from('minority') })
    group.phase('capture')
    donorDb = proc.store._donorSnapshot.db
    const ownerDb = proc.db
    const failure = new Err.ErrorWithCode('donor close failed', Err.SQLITE_ERROR)
    let donorAttempts = 0
    let ownerAttempts = 0
    DatabaseSync.prototype.close = function () {
      if (this === donorDb) { donorAttempts++; throw failure }
      if (this === ownerDb) { ownerAttempts++ }
      return nativeClose.call(this)
    }
    t.throws(() => proc.close(), (error) => error === failure)
    t.equal(donorAttempts, 1, 'snapshot cleanup is attempted once')
    t.equal(ownerAttempts, 1, 'owner cleanup is attempted despite the reader failure')
    t.notOk(ownerDb.isOpen)
    t.equal(proc.store._donorSnapshot, null, 'the failed close is not retried through a retained handle')
    t.throws(() => proc.close(), (error) => error === failure)
    t.equal(donorAttempts, 1, 'later close retains the first failure without retrying')
  } finally {
    DatabaseSync.prototype.close = nativeClose
    if (donorDb?.isOpen) { nativeClose.call(donorDb) }
    f.cleanup()
  }
  t.end()
})

test('capture cleanup failure releases the selected donor and every remaining reader', (t) => {
  const f = fixture()
  const nativeExec = DatabaseSync.prototype.exec
  const nativeClose = DatabaseSync.prototype.close
  const readers = []
  try {
    const group = f.group().open()
    const proc = group.procs[0]
    proc.log.append({ term: 1n, entry: Buffer.from('minority') })
    const failure = new Err.ErrorWithCode('unselected reader close failed', Err.SQLITE_ERROR)
    const attempts = new Map()
    DatabaseSync.prototype.exec = function (sql) {
      if (sql === 'BEGIN') { readers.push(this) }
      return nativeExec.call(this, sql)
    }
    DatabaseSync.prototype.close = function () {
      attempts.set(this, (attempts.get(this) ?? 0) + 1)
      if (this === readers[0]) { throw failure }
      return nativeClose.call(this)
    }
    const response = group.request(0, 'capture')
    t.equal(response?.type, 'err', 'cleanup failure prevents successful capture completion')
    t.equal(response?.code, Err.REPAIR_CORRUPT)
    t.equal(group.events[0][0].error, failure)
    t.ok(readers.every((db) => attempts.get(db) === 1), 'every reader receives one cleanup attempt')
    t.ok(readers.slice(1).every((db) => !db.isOpen), 'selected donor and other readers are released')
    t.equal(proc.store._donorSnapshot, null)
    t.notOk(proc.log.isOpen, 'owner cleanup also completes')
  } finally {
    DatabaseSync.prototype.exec = nativeExec
    DatabaseSync.prototype.close = nativeClose
    for (const db of readers) { if (db.isOpen) { nativeClose.call(db) } }
    f.cleanup()
  }
  t.end()
})

test('failed donor cleanup cannot replace an installation failure', (t) => {
  const f = fixture()
  const nativeClose = DatabaseSync.prototype.close
  let donorDb
  let restore = () => {}
  try {
    const group = f.group().open()
    const proc = group.procs[0]
    proc.log.append({ term: 1n, entry: Buffer.from('minority') })
    group.phase('capture')
    donorDb = proc.store._donorSnapshot.db
    const failure = new Err.ErrorWithCode('installation failed', Err.SQLITE_ERROR)
    let attempts = 0
    DatabaseSync.prototype.close = function () {
      if (this === donorDb) { attempts++; throw new Error('donor cleanup failed') }
      return nativeClose.call(this)
    }
    restore = interceptPageWrites(() => { throw failure })
    const response = group.request(0, 'adopt')
    t.equal(response?.type, 'err')
    t.equal(response?.code, Err.REPAIR_CORRUPT)
    t.equal(group.events[0][0].error, failure, 'the original installation error reaches listeners')
    t.equal(attempts, 1, 'donor cleanup is attempted only once')
    t.notOk(proc.log.isOpen, 'owner cleanup still completes')
    t.equal(proc.store._donorSnapshot, null)
  } finally {
    restore()
    DatabaseSync.prototype.close = nativeClose
    if (donorDb?.isOpen) { nativeClose.call(donorDb) }
    f.cleanup()
  }
  t.end()
})
