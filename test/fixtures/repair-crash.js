import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { unpack } from 'msgpackr'
import { RepairTarget } from '../../src/repair/repair-target.js'
import { databasePaths, readState } from '../../src/storage.js'
import { readApply } from '../../src/utils.js'
import { readDb1Image } from '../../src/dbpage.js'
import { pinRepairImage, repairMarkerPath } from '../../src/repair/repair-pages.js'

const [source, base, checkpoint] = process.argv.slice(2)
const sources = databasePaths(source)
const paths = databasePaths(base)
const db1 = pinRepairImage(sources.procA, 'db1')
const db2 = pinRepairImage(sources.apply, 'db2')
await db1.prepare()
await db2.prepare()
const state = readState(db1.db)
const entry = unpack(state.head.entry)
const session = { ...entry.session, seq: state.head.seq, hash: state.meta.applied_entry_hash }
const boundary = { seq: session.seq, hash: session.hash, receipt: readApply(db2.db) }
const image = (value) => ({ pageSize: value.pageSize, pageCount: value.pageCount, autoVacuum: value.autoVacuum })
const complete = { pageCount: db1.pageCount, digest: readDb1Image(db1.db).digest }
const status = { session, boundary, db1: image(db1), db2: {
  ...image(db2), ...await db2.inventory(2), repairPages: 2,
}, groups: [] }

const target = new RepairTarget({ id: 'a', _emitSafe() {} }, {
  databasePath: base, repairPages: 2, repairTimeout: 10_000,
  appendTimeout: 50, retryms: 10, deadline: Date.now() + 10_000,
})
target.session = session
target.request = async (to, type, request) => {
  const db1Read = type === 'repair_read_db1'
  const image = db1Read ? db1 : db2
  const start = db1Read ? request.start : request.group * status.db2.repairPages + 1
  const count = db1Read ? request.count : Math.min(status.db2.repairPages, image.pageCount - start + 1)
  return { session, pages: image.pages(start, count),
    ...(db1Read && start + count > db1.pageCount ? { complete } : {}) }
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
const readCounts = new Map()
let validated = false
DatabaseSync.prototype.exec = function (sql) {
  const { role, attached } = roleOf(this)
  const commit = sql.trim().toUpperCase() === 'COMMIT'
  const operation = `${attached ? 'write' : 'generation'}-${role}-commit`
  if (role && !attached && sql.trim().toUpperCase() === 'BEGIN') {
    if (role === 'procA' && !readCounts.has(role)) { hit('before-validation') }
    const count = (readCounts.get(role) ?? 0) + 1
    readCounts.set(role, count)
    reads.set(this, { role, count })
  }
  if (role && commit) { hit(`before-${operation}`) }
  const result = exec.call(this, sql)
  if (role && commit) { hit(`after-${operation}`) }
  return result
}
DatabaseSync.prototype.prepare = function (sql) {
  const statement = prepare.call(this, sql)
  if (/^UPDATE monsterft_(meta|generation) SET generation =/.test(sql)) {
    const { role } = roleOf(this)
    const run = statement.run.bind(statement)
    statement.run = (...args) => {
      if (role) { hit(`before-generation-${role}`) }
      const result = run(...args)
      if (role) { hit(`after-generation-${role}`) }
      return result
    }
  }
  return statement
}
DatabaseSync.prototype.close = function () {
  const read = reads.get(this)
  const result = close.call(this)
  if (read?.role === 'procC' && read.count === 2) {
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
  db1.close()
  db2.close()
}
