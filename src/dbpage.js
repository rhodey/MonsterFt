import xxhash from 'xxhash-addon'
import * as Err from './error.js'
import { readGeneration, canonicalGenerationPage } from './generation.js'

const { XXHash128 } = xxhash
const ORDINARY = 0
const HEADER = 1
const GENERATION = 2
const FREE_LEAF = 3
const MISSING = 4
const DOMAINS = {
  db1: Buffer.from('monsterft:db1:canonical:v1\0'),
  db2: Buffer.from('monsterft:db2:canonical:v1\0'),
  scrub: Buffer.from('monsterft:db2:scrub:v1\0'),
}
const MAGIC = Buffer.from('SQLite format 3\0')
const quoted = (schema) => `"${schema.replaceAll('"', '""')}"`
const scalar = (db, statement) => Object.values(db.prepare(statement).get())[0]
const corrupt = (message) => {
  throw new Err.ErrorWithCode(`database page image: ${message}`, Err.MONSTER_CORRUPT)
}

function requireTransaction(db) {
  if (!db.isTransaction) {
    throw new Err.ErrorWithCode('database page operation requires a transaction', Err.MONSTER_ILLEGAL)
  }
}

function freeLeaves(header, pageCount, readPage) {
  const expected = header.readUInt32BE(36)
  if (expected >= pageCount) { corrupt('freelist count exceeds the image') }
  let trunk = header.readUInt32BE(32)
  // One bit per page in each index; only the leaf index survives validation.
  const seen = new Uint8Array(Math.ceil(pageCount / 8))
  const leaves = new Uint8Array(seen.length)
  let total = 0
  const visit = (pgno, leaf=false) => {
    const index = (pgno - 1) >>> 3
    const mask = 1 << ((pgno - 1) & 7)
    if (pgno < 2 || pgno > pageCount || (seen[index] & mask)) {
      corrupt('freelist contains an invalid, repeated, or cyclic page')
    }
    seen[index] |= mask
    if (leaf) { leaves[index] |= mask }
    total++
  }
  while (trunk !== 0) {
    visit(trunk)
    const bytes = readPage(trunk)
    const count = bytes.readUInt32BE(4)
    if (count > (bytes.length - 8) / 4) { corrupt('freelist trunk is overfull') }
    for (let i = 0; i < count; i++) {
      visit(bytes.readUInt32BE(8 + i * 4), true)
    }
    trunk = bytes.readUInt32BE(0)
  }
  if (total !== expected) { corrupt('freelist count does not match its graph') }
  return { seen, leaves }
}

function imageDigest(domain, pageSize, pageCount, pages) {
  const hash = new XXHash128(Buffer.alloc(8))
  hash.update(domain)
  const dimensions = Buffer.alloc(8)
  dimensions.writeUInt32BE(pageSize, 0)
  dimensions.writeUInt32BE(pageCount, 4)
  hash.update(dimensions)
  const identity = Buffer.alloc(5)
  for (const page of pages) {
    identity.writeUInt32BE(page.pgno, 0)
    identity[4] = page.type
    hash.update(identity)
    hash.update(page.canonical)
  }
  return hash.digest()
}

// The caller keeps the same transaction open for hashing and every pages() pass.
// The image retains classification bits, not page contents; copying and readback
// reread the pinned donor snapshot.
function readImage(db, schema, kind) {
  requireTransaction(db)
  const name = quoted(schema)
  const pageSize = Number(scalar(db, `PRAGMA ${name}.page_size`))
  const pageCount = Number(scalar(db, `PRAGMA ${name}.page_count`))
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0 ||
      !Number.isInteger(pageCount) || pageCount < 1 || pageCount > 0xfffffffe) {
    corrupt('invalid page size or count')
  }
  const read = db.prepare('SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?')
  const readPage = (pgno) => {
    const data = read.get(schema, pgno)?.data
    if (data?.byteLength !== pageSize) {
      corrupt(`page ${pgno} is missing or incorrectly sized`)
    }
    return Buffer.from(data.buffer, data.byteOffset, data.byteLength)
  }
  const header = readPage(1)
  const encodedSize = header.readUInt16BE(16)
  if (!header.subarray(0, 16).equals(MAGIC) ||
      (encodedSize === 1 ? 65536 : encodedSize) !== pageSize || header[20] !== 0) {
    corrupt('unsupported database header or reserved page bytes')
  }
  const [major, minor, patch] = scalar(db, 'SELECT sqlite_version()').split('.').map(Number)
  if (header.readUInt32BE(96) !== major * 1_000_000 + minor * 1_000 + patch) {
    corrupt('writing SQLite version differs from the current build')
  }
  const { seen, leaves } = freeLeaves(header, pageCount, readPage)
  // Graph bounds alone cannot detect a free list that also names an active page.
  const checks = db.prepare(`PRAGMA ${name}.integrity_check`).all()
  if (checks.length !== 1 || Object.values(checks[0])[0] !== 'ok') {
    corrupt(`integrity_check failed: ${checks.map((row) => Object.values(row)[0]).join('; ')}`)
  }
  const generationPage = kind === 'db2' ? readGeneration(db, schema) : null
  let template = null
  if (generationPage !== null) {
    if (!Number.isInteger(generationPage.root) || generationPage.root <= 1 || generationPage.root > pageCount ||
        (seen[(generationPage.root - 1) >>> 3] & (1 << ((generationPage.root - 1) & 7)))) {
      corrupt('generation root is outside the image')
    }
    template = canonicalGenerationPage(readPage(generationPage.root), generationPage.generation)
  }
  const zero = Buffer.alloc(pageSize)
  function* pages() {
    requireTransaction(db)
    for (let pgno = 1; pgno <= pageCount; pgno++) {
      const raw = readPage(pgno)
      let type = ORDINARY
      let canonical = raw
      if (pgno === 1) {
        type = HEADER
        canonical = Buffer.from(raw)
        canonical.fill(0, 24, 28)
        canonical.fill(0, 92, 96)
      } else if (pgno === generationPage?.root) {
        type = GENERATION
        canonical = template
      } else if (leaves[(pgno - 1) >>> 3] & (1 << ((pgno - 1) & 7))) {
        type = FREE_LEAF
        canonical = zero
      }
      yield { pgno, type, raw, canonical }
    }
  }
  return { pageSize, pageCount, pages, digest: imageDigest(DOMAINS[kind], pageSize, pageCount, pages()) }
}

function readDb1Image(db, schema='main') { return readImage(db, schema, 'db1') }
function readDb2Image(db, schema='main') { return readImage(db, schema, 'db2') }

// Scrubs read only their selected pages plus schema, generation and freelist
// metadata. The caller supplies the committed range and keeps its Apply
// transaction open until hashing finishes.
function readDb2Range(db, { start, count, cycleEnd }, schema='main') {
  requireTransaction(db)
  if (!Number.isInteger(start) || !Number.isInteger(count) || !Number.isInteger(cycleEnd) ||
      start < 1 || count < 1 || cycleEnd > 0xfffffffe || start + count - 1 > cycleEnd) {
    throw new Err.ErrorWithCode('scrub range is illegal', Err.MONSTER_ILLEGAL)
  }
  const name = quoted(schema)
  const pageSize = Number(scalar(db, `PRAGMA ${name}.page_size`))
  const pageCount = Number(scalar(db, `PRAGMA ${name}.page_count`))
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0 ||
      !Number.isInteger(pageCount) || pageCount < 1 || pageCount > 0xfffffffe) {
    corrupt('invalid page size or count')
  }
  const read = db.prepare('SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?')
  const readPage = (pgno) => {
    const data = read.get(schema, pgno)?.data
    if (data?.byteLength !== pageSize) { corrupt(`page ${pgno} is missing or incorrectly sized`) }
    return Buffer.from(data.buffer, data.byteOffset, data.byteLength)
  }
  const header = readPage(1)
  const encodedSize = header.readUInt16BE(16)
  if (!header.subarray(0, 16).equals(MAGIC) ||
      (encodedSize === 1 ? 65536 : encodedSize) !== pageSize || header[20] !== 0) {
    corrupt('unsupported database header or reserved page bytes')
  }
  const { seen, leaves } = freeLeaves(header, pageCount, readPage)
  const generationPage = readGeneration(db, schema)
  if (!Number.isInteger(generationPage.root) || generationPage.root <= 1 || generationPage.root > pageCount ||
      (seen[(generationPage.root - 1) >>> 3] & (1 << ((generationPage.root - 1) & 7)))) {
    corrupt('generation root is outside the image')
  }
  const template = canonicalGenerationPage(readPage(generationPage.root), generationPage.generation)
  const hash = new XXHash128(Buffer.alloc(8))
  hash.update(DOMAINS.scrub)
  const dimensions = Buffer.alloc(20)
  dimensions.writeUInt32BE(pageSize)
  dimensions.writeUInt32BE(pageCount, 4)
  dimensions.writeUInt32BE(start, 8)
  dimensions.writeUInt32BE(count, 12)
  dimensions.writeUInt32BE(cycleEnd, 16)
  hash.update(dimensions)
  const zero = Buffer.alloc(pageSize)
  const identity = Buffer.alloc(5)
  for (let pgno = start; pgno < start + count; pgno++) {
    let type = ORDINARY
    let canonical
    if (pgno > pageCount) {
      type = MISSING
      canonical = zero
    } else if (pgno === 1) {
      type = HEADER
      canonical = Buffer.from(header)
      canonical.fill(0, 24, 28)
      canonical.fill(0, 92, 96)
    } else if (pgno === generationPage.root) {
      type = GENERATION
      canonical = template
    } else if (leaves[(pgno - 1) >>> 3] & (1 << ((pgno - 1) & 7))) {
      readPage(pgno)
      type = FREE_LEAF
      canonical = zero
    } else {
      canonical = readPage(pgno)
    }
    identity.writeUInt32BE(pgno)
    identity[4] = type
    hash.update(identity)
    hash.update(canonical)
  }
  return { pageCount, digest: hash.digest() }
}

// Use an in-memory main database controlling an attached recipient. The caller
// checks generation before these writes, commits immediately after them, and
// closes/reopens the recipient before interpreting its new schema through SQL.
function writeDb1Image(controller, image, schema='repair') {
  requireTransaction(controller)
  const name = quoted(schema)
  if (Number(scalar(controller, `PRAGMA ${name}.page_size`)) !== image.pageSize) {
    corrupt('recipient page size differs from the donor')
  }
  const originalPageCount = Number(scalar(controller, `PRAGMA ${name}.page_count`))
  const insert = controller.prepare(
    'INSERT INTO main.sqlite_dbpage(pgno, data, schema) VALUES (?, ?, ?)',
  )
  const read = controller.prepare(
    'SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?',
  )
  const lockPage = 0x40000000 / image.pageSize + 1
  for (const page of image.pages()) {
    // DBPAGE returns zeros for SQLite's reserved lock-byte page but rejects writes.
    if (page.pgno === lockPage) { continue }
    insert.run(page.pgno, page.type === HEADER ? page.raw : page.canonical, schema)
  }
  // A later DBPAGE write would cancel this pending truncation.
  // At SQLite's maximum page count no larger recipient exists, and N+1 is illegal.
  if (image.pageCount < 0xfffffffe) { insert.run(image.pageCount + 1, null, schema) }
  // DBPAGE reads are bounded by the B-tree's original page count until commit.
  // Verify the visible donor range while rollback is possible; the caller must
  // verify the complete image after reopening, including any newly grown pages.
  // Donor classification avoids interpreting the recipient's new schema/freelist.
  for (const page of image.pages()) {
    if (page.pgno > originalPageCount) { break }
    const data = read.get(schema, page.pgno)?.data
    if (data?.byteLength !== image.pageSize) {
      corrupt(`installed page ${page.pgno} is missing or incorrectly sized`)
    }
    if (page.type === FREE_LEAF) { continue }
    const bytes = Buffer.from(data)
    if (page.type === HEADER) {
      bytes.fill(0, 24, 28)
      bytes.fill(0, 92, 96)
    }
    if (!bytes.equals(page.canonical)) { corrupt(`installed page ${page.pgno} differs from the donor`) }
  }
}

export { readDb1Image, readDb2Image, readDb2Range, writeDb1Image }
