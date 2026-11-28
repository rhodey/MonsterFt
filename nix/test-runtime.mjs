import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'

assert.equal(process.version, 'v26.13.1')
assert.equal(process.config.variables.node_shared_sqlite, true)
const directory = mkdtempSync(join(tmpdir(), 'monsterft-runtime-'))
const required = ['ENABLE_DBPAGE_VTAB', 'ENABLE_SESSION', 'ENABLE_PREUPDATE_HOOK']
let compileOptions

function settings(db, schema = 'main') {
  assert.equal(db.prepare(`PRAGMA ${schema}.journal_mode = WAL`).get().journal_mode, 'wal')
  db.exec(`PRAGMA ${schema}.synchronous = FULL`)
  assert.equal(db.prepare(`PRAGMA ${schema}.synchronous`).get().synchronous, 2)
}

function seed(path, count) {
  const db = new DatabaseSync(path)
  try {
    settings(db)
    assert.equal(db.prepare('SELECT sqlite_version() AS version').get().version, '3.54.0')
    const options = db.prepare('PRAGMA compile_options').all().map((row) => row.compile_options)
    for (const option of required) { assert.ok(options.includes(option), `missing ${option}`) }
    assert.equal(db.prepare('PRAGMA secure_delete').get().secure_delete, 1)
    compileOptions = options
    db.exec('CREATE TABLE records(id INTEGER PRIMARY KEY, payload BLOB NOT NULL)')
    const session = db.createSession({ table: 'records' })
    try {
      const insert = db.prepare('INSERT INTO records VALUES(?, ?)')
      db.exec('BEGIN IMMEDIATE')
      for (let id = 1; id <= count; id += 1) {
        insert.run(id, Buffer.alloc(2500, id))
      }
      db.exec('COMMIT')
      assert.ok(session.patchset().byteLength > 0, 'public Session.patchset captures committed writes')
    } finally { session.close() }
    const first = db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno = 1').get().data
    assert.equal(first.byteLength, 4096)
    assert.throws(() => db.prepare('UPDATE sqlite_dbpage SET data = ? WHERE pgno = 1').run(first),
      'ordinary defensive connections must reject page writes')
  } finally { db.close() }
}

function pages(path) {
  const db = new DatabaseSync(path, { readOnly: true })
  try {
    db.exec('BEGIN')
    const rows = db.prepare('SELECT pgno, data FROM sqlite_dbpage ORDER BY pgno').all()
    assert.equal(rows.length, db.prepare('PRAGMA page_count').get().page_count)
    const image = rows.map((row, index) => {
      assert.equal(row.pgno, index + 1)
      return Buffer.from(row.data)
    })
    db.exec('COMMIT')
    return image
  } finally { db.close() }
}

function install(path, image, commit) {
  const db = new DatabaseSync(':memory:', { defensive: false })
  try {
    db.prepare('ATTACH DATABASE ? AS target').run(path)
    settings(db, 'target')
    const write = db.prepare("INSERT INTO main.sqlite_dbpage(pgno, data, schema) VALUES(?, ?, 'target')")
    db.exec('BEGIN IMMEDIATE')
    for (const [index, page] of image.entries()) { write.run(index + 1, page) }
    // Truncation must be the final page write in this transaction.
    write.run(image.length + 1, null)
    db.exec(commit ? 'COMMIT' : 'ROLLBACK')
  } finally { db.close() }
}

function rows(path) {
  const db = new DatabaseSync(path)
  try {
    settings(db)
    assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok')
    return db.prepare('SELECT id, payload FROM records ORDER BY id').all()
      .map(({ id, payload }) => [id, Buffer.from(payload)])
  } finally { db.close() }
}

try {
  const childEnv = { ...process.env }
  for (const name of Object.keys(childEnv)) {
    if (name.startsWith('LD_') || name.startsWith('DYLD_')) { delete childEnv[name] }
  }
  const child = JSON.parse(execFileSync(process.execPath, ['--input-type=module', '-e', `
    import { DatabaseSync } from 'node:sqlite'
    const db = new DatabaseSync(':memory:')
    db.exec('CREATE TABLE probe(id INTEGER PRIMARY KEY, value TEXT)')
    const session = db.createSession({ table: 'probe' })
    db.exec("INSERT INTO probe VALUES(1, 'child')")
    console.log(JSON.stringify({ node: process.version,
      sqlite: db.prepare('SELECT sqlite_version() AS version').get().version,
      options: db.prepare('PRAGMA compile_options').all().map(row => row.compile_options),
      pages: db.prepare('SELECT count(*) AS count FROM sqlite_dbpage').get().count,
      patchsetBytes: session.patchset().byteLength }))
    session.close()
    db.close()
  `], { env: childEnv, encoding: 'utf8' }))
  assert.equal(child.node, process.version)
  assert.equal(child.sqlite, '3.54.0')
  for (const option of required) { assert.ok(child.options.includes(option)) }
  assert.ok(child.pages > 0)
  assert.ok(child.patchsetBytes > 0)

  const small = join(directory, 'small.db')
  const large = join(directory, 'large.db')
  seed(small, 3)
  seed(large, 80)
  const smallImage = pages(small)
  const largeImage = pages(large)
  const smallRows = rows(small)
  const largeRows = rows(large)
  assert.ok(largeImage.length > smallImage.length)

  install(small, largeImage, false)
  assert.deepEqual(pages(small), smallImage, 'rollback preserves the entire prior page view')
  assert.deepEqual(rows(small), smallRows)

  install(small, largeImage, true)
  assert.equal(pages(small).length, largeImage.length, 'committed page writes grow the database')
  assert.deepEqual(pages(small).slice(1), largeImage.slice(1))
  assert.deepEqual(rows(small), largeRows, 'fresh SQL connection sees donated rows after growth')

  install(large, smallImage, true)
  assert.equal(pages(large).length, smallImage.length, 'final NULL write truncates the database')
  assert.deepEqual(pages(large).slice(1), smallImage.slice(1))
  assert.deepEqual(rows(large), smallRows, 'fresh SQL connection sees donated rows after truncation')

  console.log(JSON.stringify({ node: process.version, sqlite: process.versions.sqlite,
    compileOptions, checks: ['clean-environment process.execPath child', 'DBPAGE reads', 'defensive rejection', 'patchset capture',
      'page-write rollback', 'committed growth', 'committed truncation', 'reopen and integrity', 'WAL/FULL'] }))
} finally { rmSync(directory, { recursive: true, force: true }) }
