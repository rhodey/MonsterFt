import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'
import { DatabaseSync } from 'node:sqlite'
import { pack } from 'msgpackr'
import { Gate } from '../src/gate.js'
import { MonsterProc } from '../src/proc.js'
import { MonsterApply } from '../src/apply.js'
import { SQLiteLog } from '../src/log.js'
import { createApply, createMeta, updateMeta } from '../src/utils.js'
import { databasePaths } from '../src/storage.js'
import { entryHash } from '../src/utilm.js'
import { ZERO_HASH } from '../src/util.js'
import { readRepairMarker } from '../src/repair/repair-pages.js'
import * as Err from '../src/error.js'

const roles = ['procA', 'procB']
const worker = fileURLToPath(new URL('./fixtures/repair-crash.js', import.meta.url))
const checkpoints = [
  ...['write', 'generation'].flatMap((operation) => [...roles, 'apply'].flatMap((role) =>
    ['before', 'after'].map((when) => `${when}-${operation}-${role}-commit`))),
  ...[...roles, 'apply'].flatMap((role) =>
    ['before', 'after'].map((when) => `${when}-generation-${role}`)),
  'before-validation', 'after-validation', 'before-marker-removal',
  'after-marker-removal', 'after-marker-directory-sync',
]

function donor(base) {
  const paths = databasePaths(base)
  const generation = Buffer.alloc(16, 1)
  const setupHash = entryHash(0n, 1n, ZERO_HASH, Buffer.alloc(0))
  const db = new DatabaseSync(paths.apply, { readBigInts: true })
  try {
    db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; BEGIN IMMEDIATE')
    createApply(db, generation)
    db.exec("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT) STRICT; INSERT INTO items VALUES(1,'donated')")
    db.prepare('UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?')
      .run(setupHash, Buffer.alloc(16))
    db.exec('COMMIT')
  } finally { db.close() }
  const log = new SQLiteLog(paths.procA)
  log.open({ initialize: (db) => createMeta(db, generation) })
  log.append({ term: 1n, entry: Buffer.alloc(0) })
  log.election(1n, 'b')
  log.close()
  return (attempt) => {
    const current = new SQLiteLog(paths.procA)
    current.open()
    try {
      const entry = pack({ type: 'repair_begin', repairPages: 2,
        session: { target: 'a', attempt, leader: 'b', term: 1n } })
      current.append({ term: 1n, entry })
      updateMeta(current.db, {
        applied_seq: current.seq, applied_entry_hash: current.headHash,
        receipt_seq: 0n, receipt_entry_hash: setupHash,
        applied_local_digest: Buffer.alloc(16),
      })
      return current.seq
    } finally { current.close() }
  }
}

async function normalStartup(base) {
  const members = {}
  const localSend = (from) => (to, frame) => members[to]?.onReceive(frame, from)
  const settings = { scrubPages: 0, keepTarget: 0, repairPages: 2, repairTimeout: 10_000,
    electionTimeout: 5_000, tickInterval: 1_000, localTimeout: 5_000 }
  members.gate = new Gate('a', ['a', 'b', 'c'], () => {}, localSend('gate'), settings)
  for (const role of roles) {
    members[role] = new MonsterProc(role, 'a', ['a', 'b', 'c'], localSend(role), base, settings)
  }
  members.apply = new MonsterApply('a', localSend('apply'), base, () => {
    throw new Error('installed receipt must not rerun the user callback')
  })
  for (const member of Object.values(members)) { member.on('error', () => {}) }
  try {
    const error = await members.gate.open().then(() => null, (error) => error)
    return { error, open: members.gate.isOpen,
      ownersOpen: [...roles, 'apply'].some((role) => members[role].isOpen),
      value: members.apply.isOpen ? members.apply.db.prepare('SELECT value FROM items').get().value : null }
  } finally {
    await members.gate.close().catch(() => {})
    for (const role of roles) { members[role].close() }
    await members.apply.close()
  }
}

test('crashes around every repair commit, generation claim, validation and activation marker recover safely', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-repair-crash-'))
  const source = path.join(directory, 'donor')
  const boundary = donor(source)
  const child = (base, checkpoint) => spawnSync(process.execPath, [worker, source, base, checkpoint], {
    timeout: 15_000, encoding: 'utf8', maxBuffer: 1024 * 1024,
  })
  try {
    for (const [index, checkpoint] of checkpoints.entries()) {
      const base = path.join(directory, `target-${index}`)
      const before = boundary(`crash-${index}`)
      const crashed = child(base, checkpoint)
      t.equal(crashed.signal, 'SIGKILL', `${checkpoint}: the actual process dies at the requested boundary`)
      if (crashed.signal !== 'SIGKILL') {
        t.fail(crashed.stderr || `child exited ${crashed.status}`)
        continue
      }
      const complete = checkpoint.startsWith('after-marker-')
      const marker = readRepairMarker(base)
      t.equal(marker === null, complete, `${checkpoint}: activation marker reflects completion`)
      const startup = await normalStartup(base)
      if (complete) {
        t.equal(startup.error, null, `${checkpoint}: fully validated installation starts normally`)
        t.equal(startup.value, 'donated')
      } else {
        t.equal(startup.error?.code, Err.REPAIR_OUTSIDE, `${checkpoint}: interrupted installation cannot join Raft`)
        t.notOk(startup.ownersOpen, 'the marker blocks normal owners before opening either database')
        const next = boundary(`recover-${index}`)
        t.ok(next > before, 'the retry uses a fresh committed donor boundary')
        const retry = child(base, 'none')
        t.equal(retry.status, 0, `${checkpoint}: a fresh full installation succeeds${retry.stderr ? `: ${retry.stderr}` : ''}`)
        t.equal(readRepairMarker(base), null, 'successful validation and writer retirement clear the marker')
        const recovered = await normalStartup(base)
        t.equal(recovered.error, null, 'the newly installed pair passes real Gate startup reconciliation')
        t.equal(recovered.value, 'donated', 'recovery preserves the donor data without rerunning Apply')
      }
    }
  } finally { fs.rmSync(directory, { recursive: true, force: true }) }
  t.end()
})
