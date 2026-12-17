import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { createGeneration, readGeneration, canonicalGenerationPage } from '../src/generation.js'
import { createApply, checkGeneration, claimGeneration, readApply } from '../src/utils.js'
import { readDb1Image, readDb2Image } from '../src/dbpage.js'
import { hash } from '../src/util.js'
import * as Err from '../src/error.js'

const seed = Buffer.alloc(16, 1)
const replacement = Buffer.alloc(16, 2)
const corrupt = (err) => err.code === Err.MONSTER_CORRUPT

function fixture() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-generation-page-'))
  const connections = []
  const filename = (name) => path.join(dir, name)
  const open = (name, options={}) => {
    const db = new DatabaseSync(name === ':memory:' ? name : filename(name),
      { readBigInts: true, ...options })
    connections.push(db)
    return db
  }
  return {
    filename, open,
    seed(name='db', pageSize=4096) {
      const db = open(name)
      db.exec(`PRAGMA page_size=${pageSize}; PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL; BEGIN IMMEDIATE`)
      createApply(db, seed)
      db.exec('COMMIT')
      return db
    },
    close() {
      for (const db of connections) { if (db.isOpen) { db.close() } }
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

function snapshot(db, read=readDb2Image, schema='main') {
  db.exec('BEGIN')
  try {
    const image = read(db, schema)
    return { ...image, pages: [...image.pages()] }
  } finally { db.exec('ROLLBACK') }
}

test('DB2 isolates generation and hashes its typed canonical image under a separate domain', (t) => {
  const f = fixture()
  try {
    const db = f.seed()
    t.deepEqual(db.prepare('PRAGMA table_info(monsterft_meta_apply)').all().map((row) => row.name),
      ['id', 'seq', 'entry_hash', 'local_digest'], 'shared receipt has no generation')
    const before = snapshot(db)
    const generationPage = before.pages.find((page) => page.type === 2)
    t.equal(generationPage.pgno, readGeneration(db).root, 'generation classification follows the schema root')
    t.equal(generationPage.raw[0], 13, 'the generation table uses an ordinary leaf page')
    t.equal(generationPage.raw.readUInt16BE(3), 1, 'one fixed-size record')
    const dimensions = Buffer.alloc(8)
    dimensions.writeUInt32BE(before.pageSize)
    dimensions.writeUInt32BE(before.pageCount, 4)
    const tuples = before.pages.flatMap((page) => {
      const identity = Buffer.alloc(5)
      identity.writeUInt32BE(page.pgno)
      identity[4] = page.type
      return [identity, page.canonical]
    })
    t.deepEqual(before.digest, hash(Buffer.concat([
      Buffer.from('monsterft:db2:canonical:v1\0'), dimensions, ...tuples,
    ])), 'hash binds the DB2 domain, dimensions, page numbers, types, and bytes')
    const db1 = snapshot(db, readDb1Image)
    db.exec('BEGIN IMMEDIATE')
    claimGeneration(db, 'monsterft_generation', replacement)
    db.exec('COMMIT')
    t.deepEqual(snapshot(db).digest, before.digest, 'a local claim preserves canonical DB2 equality')
    t.notDeepEqual(snapshot(db, readDb1Image).digest, db1.digest, 'DB1 still compares generation bytes')
    generationPage.canonical.fill(99)
    t.deepEqual(snapshot(db).digest, before.digest, 'a returned page cannot modify the cached template')
    db.prepare('UPDATE monsterft_meta_apply SET seq=0, entry_hash=?, local_digest=?')
      .run(Buffer.alloc(16, 3), Buffer.alloc(16, 4))
    t.notDeepEqual(snapshot(db).digest, before.digest, 'shared receipt bytes remain fully compared')
  } finally { f.close() }
  t.end()
})

test('generation schema and singleton corruption are rejected before normalization', (t) => {
  const cases = [
    ['index', 'CREATE INDEX generation_value ON monsterft_generation(generation)'],
    ['trigger', `CREATE TRIGGER generation_change AFTER UPDATE ON monsterft_generation
      BEGIN SELECT 1; END`],
    ['column', 'ALTER TABLE monsterft_generation ADD COLUMN extra BLOB'],
    ['missing table', 'DROP TABLE monsterft_generation'],
    ['missing row', 'DELETE FROM monsterft_generation'],
    ['zero generation', 'UPDATE monsterft_generation SET generation=zeroblob(16)'],
    ['generation length', `PRAGMA ignore_check_constraints=ON;
      UPDATE monsterft_generation SET generation=zeroblob(15)`],
    ['wrong id', 'PRAGMA ignore_check_constraints=ON; UPDATE monsterft_generation SET id=2'],
    ['extra row', `PRAGMA ignore_check_constraints=ON;
      INSERT INTO monsterft_generation VALUES(2,randomblob(16))`],
  ]
  for (const [label, sql] of cases) {
    const f = fixture()
    try {
      const db = f.seed()
      db.exec(sql)
      t.throws(() => readApply(db), corrupt, `${label}: invalid generation rejects receipt access`)
      t.throws(() => snapshot(db), corrupt, `${label}: invalid generation cannot be masked`)
    } finally { f.close() }
  }
  const f = fixture()
  try {
    const generationPage = snapshot(f.seed()).pages.find((page) => page.type === 2)
    const cell = generationPage.raw.readUInt16BE(8)
    for (const [label, offset] of [
      ['leaf kind', 0], ['first freeblock hi', 1], ['first freeblock lo', 2],
      ['cell count', 4], ['content start hi', 5], ['content start lo', 6],
      ['fragmented free bytes', 7], ['cell address', 8],
      ['unallocated start', 10], ['unallocated end', cell - 1],
      ['record header', cell + 2],
      ['generation bytes', generationPage.raw.length - 1],
    ]) {
      const damaged = Buffer.from(generationPage.raw)
      damaged[offset] ^= 1
      t.throws(() => canonicalGenerationPage(damaged, seed), corrupt, label)
    }
    t.throws(() => canonicalGenerationPage(Buffer.alloc(123), seed), corrupt, 'invalid page size')
  } finally { f.close() }
  t.end()
})

test('each pinned snapshot resolves its own generation root after relocation', (t) => {
  const f = fixture()
  try {
    const writer = f.open('moving')
    writer.exec(`PRAGMA auto_vacuum=FULL; PRAGMA journal_mode=WAL;
      PRAGMA synchronous=FULL; CREATE TABLE predecessor(id INTEGER PRIMARY KEY)`)
    createGeneration(writer, seed)
    const reader = f.open('moving', { readOnly: true })
    t.throws(() => readDb2Image(reader), (err) => err.code === Err.MONSTER_ILLEGAL)
    reader.exec('BEGIN')
    const before = readDb2Image(reader)
    const oldRoot = readGeneration(reader).root
    writer.exec('DROP TABLE predecessor')
    const newRoot = readGeneration(writer).root
    t.notEqual(newRoot, oldRoot, 'FULL auto-vacuum moved the root')
    t.equal(readGeneration(reader).root, oldRoot, 'the old reader retains its schema snapshot')
    t.deepEqual(readDb2Image(reader).digest, before.digest, 'pinned generation bytes remain at that root')
    t.equal([...before.pages()].find((p) => p.type === 2).pgno, oldRoot)
    reader.exec('ROLLBACK')
    t.throws(() => [...before.pages()], (err) => err.code === Err.MONSTER_ILLEGAL)
    const after = snapshot(reader)
    t.equal(after.pages.find((p) => p.type === 2).pgno, newRoot, 'a fresh snapshot uses the new root')
    const attached = f.open(':memory:')
    attached.prepare('ATTACH DATABASE ? AS donor').run(f.filename('moving'))
    t.deepEqual(snapshot(attached, readDb2Image, 'donor').digest, after.digest,
      'attached schema lookup and page reads refer to the same image')
  } finally { f.close() }
  t.end()
})

test('SQLite-generated generation templates install atomically with a fresh local generation', (t) => {
  for (const pageSize of [512, 4096, 65536]) {
    const f = fixture()
    try {
      const db = f.seed('target', pageSize)
      const before = snapshot(db)
      const generationPage = before.pages.find((page) => page.type === 2)
      db.close()
      const controller = f.open(':memory:', { defensive: false })
      controller.prepare('ATTACH DATABASE ? AS repair').run(f.filename('target'))
      controller.exec('PRAGMA repair.synchronous=FULL; BEGIN IMMEDIATE')
      const insert = controller.prepare('INSERT INTO sqlite_dbpage(pgno,data,schema) VALUES(?,?,?)')
      insert.run(generationPage.pgno, generationPage.canonical, 'repair')
      controller.exec('ROLLBACK')
      controller.close()
      let target = f.open('target')
      checkGeneration(target, 'monsterft_generation', seed)
      t.deepEqual(snapshot(target).digest, before.digest, `${pageSize}: interrupted install rolls back`)
      target.close()
      const install = f.open(':memory:', { defensive: false })
      install.prepare('ATTACH DATABASE ? AS repair').run(f.filename('target'))
      install.exec('PRAGMA repair.synchronous=FULL; BEGIN IMMEDIATE')
      install.prepare('INSERT INTO sqlite_dbpage(pgno,data,schema) VALUES(?,?,?)')
        .run(generationPage.pgno, generationPage.canonical, 'repair')
      t.throws(() => readGeneration(install, 'repair'), corrupt, 'placeholder cannot be an active generation')
      claimGeneration(install, 'repair.monsterft_generation', replacement)
      install.exec('COMMIT')
      install.close()
      target = f.open('target')
      checkGeneration(target, 'monsterft_generation', replacement)
      t.throws(() => checkGeneration(target, 'monsterft_generation', seed),
        (err) => err.code === Err.GENERATION_DIFF, 'previous generation is rejected')
      t.deepEqual(snapshot(target).digest, before.digest, `${pageSize}: valid template survives a fresh claim`)
      t.equal(target.prepare('PRAGMA integrity_check').get().integrity_check, 'ok')
      t.equal(target.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
      t.equal(install.isOpen, false)
    } finally { f.close() }
  }
  t.end()
})

test('canonicalGenerationPage rejects truncated pages and corrupt cell content area offsets', (t) => {
  const f = fixture()
  try {
    const db = f.seed('gen', 4096)
    const { root, generation } = readGeneration(db)
    const raw = Buffer.from(db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno=?').get(root).data)
    t.throws(() => canonicalGenerationPage(Buffer.alloc(4), generation), corrupt,
      'truncated page fails with MONSTER_CORRUPT instead of RangeError')
    const badLow = Buffer.from(raw)
    badLow.writeUInt16BE(0, 5)
    t.throws(() => canonicalGenerationPage(badLow, generation), corrupt,
      'zero cell content area start is rejected')
    const badHigh = Buffer.from(raw)
    badHigh.writeUInt16BE(raw.readUInt16BE(8) + 1, 5)
    t.throws(() => canonicalGenerationPage(badHigh, generation), corrupt,
      'cell content area start past cell offset is rejected')
  } finally { f.close() }
  t.end()
})
