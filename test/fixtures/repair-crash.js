import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { unpack } from 'msgpackr'
import { RepairTarget } from '../../src/repair/repair-target.js'
import { databasePaths, readState } from '../../src/storage.js'
import { readApply } from '../../src/utils.js'
import { pinRepairImage, repairMarkerPath } from '../../src/repair/repair-pages.js'
import { SQLiteLog } from '../../src/log.js'

const [source, base, checkpoint] = process.argv.slice(2)
const sources = databasePaths(source)
const paths = databasePaths(base)
const db1Log = new SQLiteLog(sources.procA)
db1Log.open()
const db2 = pinRepairImage(sources.apply, 'db2')
await db2.prepare()
const state = readState(db1Log.db)
const entry = unpack(state.head.entry)
const session = { ...entry.session, seq: state.head.seq, hash: state.meta.applied_entry_hash }
const boundary = { seq: session.seq, term: state.head.term, hash: session.hash, receipt: readApply(db2.db), scrubMeta: {
  nextPage: Number(state.meta.scrub_next_page),
  cycleEnd: Number(state.meta.scrub_cycle_end),
  cmdCount: state.meta.scrub_cmd_count,
} }
const image = (value) => ({ pageSize: value.pageSize, pageCount: value.pageCount, autoVacuum: value.autoVacuum })
const status = { session, boundary, db2: {
  ...image(db2), ...await db2.inventory(2), repairPages: 2,
}, groups: [] }

const target = new RepairTarget({ id: 'a', _emitSafe() {} }, {
  databasePath: base, repairPages: 2, repairTimeout: 10_000,
  rpcTimeout: 50, retryms: 10, deadline: Date.now() + 10_000,
  rpcMax: 64, rpcMaxBytes: 1024 * 1024,
})
target.session = session
target.request = async (to, type, request) => {
  if (type === 'repair_read_db1') {
    const rows = db1Log.db.prepare(
      'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?',
    ).all(request.toSeq, request.maxEntries).map((r) => ({
      seq: r.seq, term: r.term, prevHash: Buffer.from(r.prev_hash),
      entry: Buffer.from(r.entry), entryHash: Buffer.from(r.entry_hash),
    }))
    const last = rows.at(-1)
    return { session, entries: rows, done: !last || last.seq <= 0n }
  }
  const start = request.group * status.db2.repairPages + 1
  const count = Math.min(status.db2.repairPages, db2.pageCount - start + 1)
  return { session, pages: db2.pages(start, count) }
}

// Crash the actual install process without running JS cleanup. The parent then
// reopens the WAL files and the durable marker in a separate process lifetime.
const hit = (name) => {
  if (checkpoint === name) { process.kill(process.pid, 'SIGKILL') }
}
const prepare = DatabaseSync.prototype.prepare
const exec = DatabaseSync.prototype.exec
const close = DatabaseSync.prototype.close
const targetFiles = new Map(Object.entries(paths).map(([role, filename]) => [path.resolve(filename), role]))
const roleOf = (db) => {
  const databases = prepare.call(db, 'PRAGMA database_list').all()
  const attached = databases.find((row) => row.name === 'repair')
  const main = databases.find((row) => row.name === 'main')
  return { role: targetFiles.get(path.resolve((attached ?? main).file || '/unused')),
    attached: Boolean(attached) }
}
const reads = new WeakMap()
const txKind = new WeakMap()
const readCounts = new Map()
let validated = false
DatabaseSync.prototype.exec = function (sql) {
  const { role, attached } = roleOf(this)
  const trimmed = sql.trim().toUpperCase()
  const commit = trimmed === 'COMMIT'
  if (role && !attached && trimmed === 'BEGIN') {
    if (role === 'procA' && !readCounts.has(role)) { hit('before-validation') }
    const count = (readCounts.get(role) ?? 0) + 1
    readCounts.set(role, count)
    reads.set(this, { role, count })
  }
  const kind = attached ? 'write' : (txKind.get(this) ?? (role === 'apply' ? 'generation' : 'write'))
  const operation = `${kind}-${role}-commit`
  if (role && commit) { hit(`before-${operation}`) }
  const result = exec.call(this, sql)
  if (role && commit) { hit(`after-${operation}`); txKind.delete(this) }
  return result
}
DatabaseSync.prototype.prepare = function (sql) {
  const statement = prepare.call(this, sql)
  if (/UPDATE monsterft_(meta|generation)\s+SET generation =/m.test(sql)) {
    const { role } = roleOf(this)
    const run = statement.run.bind(statement)
    statement.run = (...args) => {
      if (role) { txKind.set(this, 'generation'); hit(`before-generation-${role}`) }
      const result = run(...args)
      if (role) { hit(`after-generation-${role}`) }
      return result
    }
  } else if (/^INSERT INTO raft_log/.test(sql.trim())) {
    txKind.set(this, 'write')
  }
  return statement
}
DatabaseSync.prototype.close = function () {
  const read = reads.get(this)
  const result = close.call(this)
  if (read?.role === 'procB' && read.count === 1) {
    validated = true
    hit('after-validation')
  }
  return result
}
const remove = fs.rmSync
const sync = fs.fsyncSync
let removed = false
fs.rmSync = (filename, options) => {
  const marker = filename === repairMarkerPath(base)
  if (marker) {
    if (!validated || target.active || target.writers.length !== 0) {
      throw new Error('marker removal preceded validation or writer retirement')
    }
    hit('before-marker-removal')
  }
  const result = remove(filename, options)
  if (marker) { removed = true; hit('after-marker-removal') }
  return result
}
fs.fsyncSync = (fd) => {
  const result = sync(fd)
  if (removed) { hit('after-marker-directory-sync') }
  return result
}

try {
  await target.install(null, status)
  if (checkpoint !== 'none') { throw new Error(`crash checkpoint was not reached: ${checkpoint}`) }
} finally {
  target.close()
  db1Log.close()
  db2.close()
}
