import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { SQLiteLog, computeElectionHash } from '../src/log.js'
import { ProtocolStore, openApplyDatabase, readDatabase, readState, stateDigest, databasePaths, verifyDb1Full } from '../src/storage.js'
import { Supervisor } from '../src/supervisor.js'
import { Gate } from '../src/gate.js'
import { UdxRouter } from '../src/net/udxrouter.js'
import * as sql from '../src/utils.js'
import { Db1Scrubber } from '../src/repair/scrub-db1.js'
import * as Err from '../src/error.js'
import { until, pause } from './helper.js'

const seed = Buffer.alloc(16, 1)
const record = (term = 1n, entry = 'entry') => ({ term, entry: Buffer.from(entry) })

function makeDb1() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-scrub-db1-'))
  const base = path.join(dir, 'node.db')
  const store = new ProtocolStore('procA', base)
  store.open(seed)
  return {
    dir, base, store, path: store.paths.procA,
    cleanup() {
      try { store.close() } catch { }
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('Db1Scrubber verifies full chain across multi-step sweeps and tolerates pruning and tail truncation', (t) => {
  const f = makeDb1()
  const scrubber = new Db1Scrubber(f.path, { expectedGeneration: seed })
  try {
    f.store.db.exec('BEGIN IMMEDIATE')
    for (let i = 0; i < 10; i++) {
      f.store.log.append(record(1n, `row-${i}`))
    }
    sql.updateMeta(f.store.db, {
      applied_seq: 6n,
      applied_entry_hash: f.store.log.get(6n).entryHash,
      receipt_seq: 6n,
      receipt_entry_hash: f.store.log.get(6n).entryHash,
      applied_local_digest: Buffer.alloc(16, 3),
    })
    f.store.db.exec('COMMIT')

    // First step anchors at applied_seq=6 and verifies uncommitted tail 7..9.
    const s1 = scrubber.step({ maxRows: 2, maxBytes: 1024 * 1024 })
    t.equal(s1.done, false)
    t.equal(s1.checkedRows, 2)
    t.equal(scrubber.cursorSeq, 4n)

    // Truncate uncommitted tail 7..9 and prune 0..2 while mid-cycle.
    f.store.db.exec('BEGIN IMMEDIATE')
    f.store.log.trim(6n)
    f.store.log.pruneBefore(3n)
    f.store.db.exec('COMMIT')

    const s2 = scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 })
    t.equal(s2.done, true)
    t.equal(s2.cycleComplete, true)
    t.equal(s2.checkedRows, 2)
    t.equal(scrubber.completedCycles, 1)

    // If live pruning passes our cursor mid-cycle, cycle completes cleanly.
    const s3 = scrubber.step({ maxRows: 1, maxBytes: 1024 * 1024 })
    t.equal(s3.done, false)
    f.store.db.exec('BEGIN IMMEDIATE')
    f.store.log.pruneBefore(6n)
    f.store.db.exec('COMMIT')
    const s4 = scrubber.step({ maxRows: 1, maxBytes: 1024 * 1024 })
    t.equal(s4.done, true)
    t.equal(s4.cycleComplete, true)
  } finally {
    scrubber.close()
    f.cleanup()
  }
  t.end()
})

test('Db1Scrubber detects corruption in raft_log, raft_election, and monsterft_meta', (t) => {
  for (const fault of ['log_payload', 'log_prev', 'election_hash', 'meta_hash']) {
    const f = makeDb1()
    const scrubber = new Db1Scrubber(f.path, { expectedGeneration: seed })
    try {
      f.store.db.exec('BEGIN IMMEDIATE')
      f.store.log.append(record(1n, 'zero'))
      f.store.log.append(record(1n, 'one'))
      f.store.log.append(record(1n, 'two'))
      sql.updateMeta(f.store.db, {
        applied_seq: 2n,
        applied_entry_hash: f.store.log.headHash,
        receipt_seq: 2n,
        receipt_entry_hash: f.store.log.headHash,
        applied_local_digest: Buffer.alloc(16, 4),
      })
      f.store.db.exec('COMMIT')

      const writer = new DatabaseSync(f.path)
      try {
        if (fault === 'log_payload') {
          writer.exec("UPDATE raft_log SET entry = X'ff' WHERE seq = 1")
        } else if (fault === 'log_prev') {
          writer.prepare('UPDATE raft_log SET prev_hash = ? WHERE seq = 1').run(Buffer.alloc(16, 9))
        } else if (fault === 'election_hash') {
          writer.exec('UPDATE raft_election SET current_term = 99')
        } else if (fault === 'meta_hash') {
          writer.exec('UPDATE monsterft_meta SET scrub_cmd_count = 77')
        }
      } finally { writer.close() }

      const expectedCode = fault === 'meta_hash' ? Err.MONSTER_CORRUPT : Err.LOG_CORRUPT
      t.throws(() => {
        while (!scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 }).done) {}
      }, (err) => err.code === expectedCode, `${fault} detected as ${expectedCode}`)
    } finally {
      scrubber.close()
      f.cleanup()
    }
  }
  t.end()
})

test('Db1Scrubber flushes PCache via PRAGMA shrink_memory to catch on-disk byte flips', (t) => {
  const f = makeDb1()
  const scrubber = new Db1Scrubber(f.path, { expectedGeneration: seed })
  try {
    const marker = Buffer.from('A'.repeat(200))
    f.store.db.exec('BEGIN IMMEDIATE')
    f.store.log.append({ term: 1n, entry: marker })
    sql.updateMeta(f.store.db, {
      applied_seq: 0n,
      applied_entry_hash: f.store.log.headHash,
      receipt_seq: 0n,
      receipt_entry_hash: f.store.log.headHash,
      applied_local_digest: Buffer.alloc(16, 1),
    })
    f.store.db.exec('COMMIT')

    // Checkpoint into main DB1 file so the payload bytes live directly on disk.
    f.store.db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    t.equal(scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 }).cycleComplete, true,
      'initial scrub populates scrubber PCache and succeeds')

    const raw = fs.readFileSync(f.path)
    const pos = raw.indexOf(marker)
    t.ok(pos > 0, 'marker bytes found in main DB1 file')
    const fd = fs.openSync(f.path, 'r+')
    try { fs.writeSync(fd, Buffer.from('B'), 0, 1, pos); fs.fsyncSync(fd) }
    finally { fs.closeSync(fd) }

    t.throws(() => scrubber.step({ maxRows: 10, maxBytes: 1024 * 1024 }),
      (err) => err.code === Err.LOG_CORRUPT,
      'subsequent scrub catches direct on-disk flip via PRAGMA shrink_memory')
  } finally {
    scrubber.close()
    f.cleanup()
  }
  t.end()
})

test('corrupt DB1 detected by 2-Proc checkLocals heals cleanly from verified sibling', (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-scrub-heal-'))
  const base = path.join(dir, 'node.db')
  const a = new ProtocolStore('procA', base)
  const b = new ProtocolStore('procB', base)
  let db2 = null
  try {
    a.open(seed); b.open(seed)
    db2 = openApplyDatabase(base, seed)
    for (const s of [a, b]) {
      s.db.exec('BEGIN IMMEDIATE')
      s.log.append(record(1n, 'healthy'))
      sql.bumpRev(s.db)
      s.db.exec('COMMIT')
    }
    a.close(); b.close(); db2.close(); db2 = null

    const corruptor = new DatabaseSync(a.paths.procA)
    corruptor.exec("UPDATE raft_log SET entry = X'ff' WHERE seq = 0")
    corruptor.close()

    const nextSeed = Buffer.alloc(16, 2)
    a.open(nextSeed); b.open(nextSeed)
    db2 = openApplyDatabase(base, nextSeed)
    t.equal(a.log.get(0n).entry.toString(), 'healthy', 'procA healed from verified procB')
    t.deepEqual(a.stateDigest(), b.stateDigest(), 'both DB1s agree after local heal')
  } finally {
    try { a.close() } catch { }
    try { b.close() } catch { }
    try { db2?.close() } catch { }
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('Supervisor restarts and locally heals a single DB1 corruption caught by background Db1Scrubber', async (t) => {
  const dir = fs.mkdtempSync('/tmp/mf-scrub-db1-sup-')
  const ownerFile = path.join(dir, 'owner.mjs')
  const procUrl = new URL('../src/proc.js', import.meta.url).href
  const applyUrl = new URL('../src/apply.js', import.meta.url).href
  const udxUrl = new URL('../src/net/udx.js', import.meta.url).href
  const errUrl = new URL('../src/error.js', import.meta.url).href
  fs.writeFileSync(ownerFile, `
import { MonsterProc } from ${JSON.stringify(procUrl)}
import { MonsterApply } from ${JSON.stringify(applyUrl)}
import { udxClient } from ${JSON.stringify(udxUrl)}
import { REPAIR_CORRUPT, REPAIR_NO_QUORUM, REPAIR_OUTSIDE, REPAIR_NO_REPL } from ${JSON.stringify(errUrl)}
const [role, id, base, socketPath] = process.argv.slice(2)
const conn = await udxClient(socketPath)
const send = (to, frame) => { if (to === 'gate') conn.write(frame) }
const opts = { electionTimeout: 600, appendTimeout: 2000, localTimeout: 3000, keepTarget: 1000, scrubPages: 1, scrubIntervalCmd: 0, scrubIntervalMs: 50 }
const comp = role === 'apply'
  ? new MonsterApply(id, send, base, (db, data, term, seq) => {
      if (seq === 0n) { db.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT'); return null }
      db.prepare('INSERT INTO items (value) VALUES (?)').run(data)
      return data.toString()
    })
  : new MonsterProc(role, id, ['a', 'b', 'c'], send, base, opts)
let timer = null
comp.on('error', (err) => {
  if ([REPAIR_CORRUPT, REPAIR_NO_QUORUM, REPAIR_OUTSIDE, REPAIR_NO_REPL].includes(err.code)) {
    timer ??= setTimeout(() => process.exit(1), 5000)
  } else { process.exit(1) }
})
conn.on('data', (frame) => comp.onReceive(frame, 'gate'))
conn.on('error', () => process.exit(1))
conn.on('close', () => process.exit(0))
`)

  const ids = ['a', 'b', 'c']
  const allRoles = ['procA', 'procB', 'apply']
  const supervisors = new Map()
  const runs = new Map(ids.map((id) => [id, []]))
  let repairCallbacks = 0
  let stopped = false

  for (const id of ids) {
    const base = path.join(dir, id)
    const supervisor = new Supervisor(async () => {
      const attempt = fs.mkdtempSync(path.join(dir, `${id}-`))
      const local = new UdxRouter(allRoles, { directory: attempt })
      let gate
      try {
        local.on('message', (role, frame) => gate?.onReceive(frame, role))
        await local.open()
        gate = new Gate(id, ids, (to, frame) => {
          if (!stopped) { supervisors.get(to)?.gate?.onReceive(frame) }
        }, (to, frame) => local.send(to, frame), {
          tickInterval: 20, localTimeout: 2_000, applyTimeout: 1_000,
          firstEver: runs.get(id).length === 0,
          beforeRepair() { repairCallbacks++; return false },
        })
        gate.on('error', () => {})
        runs.get(id).push({ gate })
        return {
          gate,
          children: Object.fromEntries(allRoles.map((role) => [
            role, { file: ownerFile, args: [id, base, local.paths[role]] },
          ])),
          ready: () => local.ready(),
          failed: local.failed,
          stop: () => local.stop(),
          cleanup: async () => {
            await local.close()
            fs.rmSync(attempt, { recursive: true, force: true })
          },
        }
      } catch (err) {
        await local.close().catch(() => {})
        fs.rmSync(attempt, { recursive: true, force: true })
        throw err
      }
    }, { restartDelay: 25, startupTimeout: 10_000 })
    supervisor.on('error', () => {})
    supervisors.set(id, supervisor)
  }

  try {
    await Promise.all([...supervisors.values()].map((s) => s.open()))
    const leaderId = (await until(() => {
      for (const id of ids) {
        const g = supervisors.get(id).gate
        if (g?.isOpen && g.state === 'leader') { return id }
      }
      return null
    }, 'initial leader', 10_000))
    const marker = Buffer.from('S'.repeat(8192))
    const [cmdSeq] = await supervisors.get(leaderId).gate.append(marker)
    const targetId = ids.find((id) => id !== leaderId)
    await until(() => supervisors.get(targetId).gate?.commitSeq >= cmdSeq, 'follower commits command', 10_000)
    await pause(100)

    const paths = databasePaths(path.join(dir, targetId))
    const cp = new DatabaseSync(paths.procA)
    try { cp.exec('PRAGMA wal_checkpoint(TRUNCATE)') } finally { cp.close() }
    const raw = fs.readFileSync(paths.procA)
    const pos = raw.indexOf(Buffer.from('S'.repeat(3000)))
    t.ok(pos > 0, 'marker overflow page bytes exist in checkpointed procA DB1 file')
    const fd = fs.openSync(paths.procA, 'r+')
    try { fs.writeSync(fd, Buffer.from('T'), 0, 1, pos + 100); fs.fsyncSync(fd) }
    finally { fs.closeSync(fd) }

    await until(() => runs.get(targetId).length >= 2 && supervisors.get(targetId).gate?.isOpen,
      'Supervisor restarts target after Db1Scrubber detects disk flip', 10_000)
    t.equal(repairCallbacks, 0, 'single-DB1 scrub corruption heals locally without online cluster repair')

    const digestA = readDatabase(paths.procA, (db) => stateDigest(verifyDb1Full(db)))
    const digestB = readDatabase(paths.procB, (db) => stateDigest(verifyDb1Full(db)))
    t.deepEqual(digestA, digestB, 'procA and procB pass full verification and agree after Supervisor local heal')
    t.equal(fs.existsSync(`${paths.procA}.corrupt`), false, 'corrupt hint cleared after successful heal')

    const activeLeader = await until(() => {
      for (const id of ids) {
        const g = supervisors.get(id).gate
        if (g?.isOpen && g.state === 'leader') { return g }
      }
      return null
    }, 'leader after local heal', 10_000)
    const [afterSeq, afterVal] = await activeLeader.append(Buffer.from('after-scrub-heal'))
    t.equal(afterVal, 'after-scrub-heal')
    await until(() => {
      const g = supervisors.get(targetId).gate
      return g?.isOpen && g.commitSeq >= afterSeq
    }, `healed target replicates subsequent command (afterSeq=${afterSeq}, targetCommit=${supervisors.get(targetId).gate?.commitSeq}, targetSeq=${supervisors.get(targetId).gate?.seq}, targetOpen=${supervisors.get(targetId).gate?.isOpen}, leaderSeq=${activeLeader.seq}, leaderId=${activeLeader.id}, targetId=${targetId}, runs=${runs.get(targetId).length})`, 10_000)
  } finally {
    stopped = true
    await Promise.all([...supervisors.values()].map((s) => s.close().catch(() => {})))
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})
