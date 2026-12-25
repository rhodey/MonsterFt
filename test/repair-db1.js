import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { SQLiteLog } from '../src/log.js'
import { createMeta } from '../src/utils.js'
import { RepairDb1 } from '../src/repair/repair-db1.js'
import * as Err from '../src/error.js'
import { attemptId } from './fixtures/rpc-id.js'

test('DB1 logical repair snapshots serve verified descending hash-chained entries across live writes and pruning', (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-repair-proc-'))
  const filename = path.join(directory, 'db1')
  const generation = Buffer.alloc(16, 7)
  const log = new SQLiteLog(filename)
  const owner = { role: 'procA', store: { paths: { procA: filename }, _generation: generation } }
  const repair = new RepairDb1(owner)
  try {
    log.open({ initialize: (db) => createMeta(db, generation) })
    log.db.exec('BEGIN IMMEDIATE')
    for (let i = 0; i < 6; i++) {
      log.append({ term: 1n, entry: Buffer.from(`entry-${i}`) })
    }
    log.db.exec('COMMIT')
    const boundarySeq = 5n
    const boundaryHash = Buffer.from(log.headHash)
    const session = {
      target: 'b', leader: 'a', attempt: attemptId('attempt'), term: 1n,
      seq: boundarySeq, hash: boundaryHash,
    }
    repair.pin(session)

    // Live DB1 continues appending and pruning past the snapshot start.
    log.db.exec('BEGIN IMMEDIATE')
    log.append({ term: 1n, entry: Buffer.from('live-6') })
    log.append({ term: 1n, entry: Buffer.from('live-7') })
    log.pruneBefore(4n)
    log.db.exec('COMMIT')

    const collected = []
    let toSeq = boundarySeq
    while (true) {
      const page = repair.readLog(session, toSeq, 2, 1024 * 1024)
      collected.push(...page.entries)
      if (page.done) { break }
      toSeq = page.entries.at(-1).seq - 1n
    }
    t.deepEqual(collected.map((row) => row.seq), [5n, 4n, 3n, 2n, 1n, 0n],
      'snapshot serves the complete pre-prune chain in descending order')
    t.deepEqual(collected.at(-1).prevHash, Buffer.alloc(16))

    // Byte cap always permits at least one oversized entry.
    const single = repair.readLog(session, boundarySeq, 10, 1)
    t.equal(single.entries.length, 1)
    t.equal(single.entries[0].seq, 5n)
    t.equal(single.done, false)

    repair.release(session)
    t.throws(() => repair.readLog(session, boundarySeq, 2, 1024), (error) => error.code === Err.REPAIR_FAILED,
      'retired snapshots cannot serve later reads')
  } finally {
    repair.close()
    log.close()
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})

test('DB1 logical repair rejects corrupt log rows and missing boundary rows', (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-repair-proc-'))
  const filename = path.join(directory, 'db1')
  const generation = Buffer.alloc(16, 9)
  const log = new SQLiteLog(filename)
  const owner = { role: 'procA', store: { paths: { procA: filename }, _generation: generation } }
  const repair = new RepairDb1(owner)
  try {
    log.open({ initialize: (db) => createMeta(db, generation) })
    log.db.exec('BEGIN IMMEDIATE')
    log.append({ term: 1n, entry: Buffer.from('a') })
    log.append({ term: 1n, entry: Buffer.from('b') })
    log.db.exec('COMMIT')
    const wrongSession = {
      target: 'b', leader: 'a', attempt: attemptId('wrong'), term: 1n,
      seq: 1n, hash: Buffer.alloc(16, 2),
    }
    t.throws(() => repair.pin(wrongSession), (err) => err.code === Err.LOG_CORRUPT,
      'boundary hash mismatch is rejected on pin')

    const validSession = { ...wrongSession, hash: Buffer.from(log.headHash) }
    log.db.exec("UPDATE raft_log SET entry = X'63' WHERE seq = 0")
    repair.pin(validSession)
    t.throws(() => repair.readLog(validSession, 1n, 10, 1024), (err) => err.code === Err.LOG_CORRUPT,
      'corrupt entry payload fails hash verification during readLog')
  } finally {
    repair.close()
    log.close()
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})
