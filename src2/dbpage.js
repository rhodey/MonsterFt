import { DatabaseSync } from 'node:sqlite'
import xxhash from 'xxhash-addon'
import * as Err from './error.js'

const { XXHash128 } = xxhash
const ORDINARY = 0
const HEADER = 1
const NORMALIZED = 2 // DB2 monsterft_generation OR DB1 bft_state root page
const FREE_LEAF = 3
const MISSING = 4

const DOMAINS = {
  db1: Buffer.from('monsterft:bft:db1:canonical:v1\0'),
  db2: Buffer.from('monsterft:bft:db2:canonical:v1\0'),
  scrub: Buffer.from('monsterft:bft:db2:scrub:v1\0'),
}
const MAGIC = Buffer.from('SQLite format 3\0')

const GENERATION_SQL = `CREATE TABLE monsterft_generation (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      generation BLOB NOT NULL CHECK (length(generation) = 16)
    ) STRICT`

const BFT_STATE_CANONICAL_SQL = `CREATE TABLE bft_state (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      generation BLOB NOT NULL,
      current_view INTEGER NOT NULL,
      voted_view INTEGER NOT NULL,
      voted_seq INTEGER NOT NULL,
      voted_hash BLOB,
      timeout_view INTEGER NOT NULL,
      locked_qc BLOB,
      commit_seq INTEGER NOT NULL,
      commit_view INTEGER NOT NULL,
      commit_qc BLOB
    ) STRICT`

const genTemplates = new Map()
const bftStateTemplates = new Map()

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

function readGeneration(db, schema = 'main') {
  const name = quoted(schema)
  const entries = db.prepare(`
    SELECT type, rootpage FROM ${name}.sqlite_schema
    WHERE tbl_name = 'monsterft_generation'
  `).all()
  if (entries.length !== 1 || entries[0].type !== 'table') {
    corrupt('generation table schema changed or has indexes/triggers')
  }
  const rows = db.prepare(`SELECT id, generation FROM ${name}.monsterft_generation`).all()
  if (rows.length !== 1 || (rows[0].id !== 1n && rows[0].id !== 1)) {
    corrupt('generation row is missing or not singleton')
  }
  const generation = Buffer.from(rows[0].generation)
  if (generation.length !== 16 || !generation.some((b) => b !== 0)) {
    corrupt('generation must be a nonzero 16-byte blob')
  }
  return { root: Number(entries[0].rootpage), generation }
}

function generationTemplate(pageSize) {
  if (!genTemplates.has(pageSize)) {
    const db = new DatabaseSync(':memory:')
    try {
      db.exec(`PRAGMA page_size = ${pageSize}`)
      db.exec(GENERATION_SQL)
      db.prepare('INSERT INTO monsterft_generation (id, generation) VALUES (1, ?)').run(Buffer.alloc(16))
      const { rootpage } = db.prepare(
        "SELECT rootpage FROM sqlite_schema WHERE name = 'monsterft_generation'",
      ).get()
      const { data } = db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno = ?').get(rootpage)
      genTemplates.set(pageSize, Buffer.from(data))
    } finally {
      db.close()
    }
  }
  return Buffer.from(genTemplates.get(pageSize))
}

function canonicalGenerationPage(raw, generation) {
  if (raw.length < 512 || raw.length > 65536 || (raw.length & (raw.length - 1)) !== 0 ||
      generation.length !== 16) {
    corrupt('generation root is not the expected singleton leaf')
  }
  const template = generationTemplate(raw.length)
  const cell = template.readUInt16BE(8)
  const genStart = cell + 5
  const genEnd = cell + 21
  if (!raw.subarray(0, genStart).equals(template.subarray(0, genStart)) ||
      !raw.subarray(genStart, genEnd).equals(generation) ||
      !raw.subarray(genEnd).equals(template.subarray(genEnd))) {
    corrupt('generation root is not the expected singleton leaf')
  }
  return template
}

function readBftStateRoot(db, schema = 'main') {
  const name = quoted(schema)
  const entries = db.prepare(`
    SELECT type, rootpage FROM ${name}.sqlite_schema
    WHERE tbl_name = 'bft_state'
  `).all()
  if (entries.length !== 1 || entries[0].type !== 'table') {
    corrupt('bft_state table schema changed or has indexes/triggers')
  }
  const rows = db.prepare(`SELECT id FROM ${name}.bft_state`).all()
  if (rows.length !== 1 || (rows[0].id !== 1n && rows[0].id !== 1)) {
    corrupt('bft_state row is missing or not singleton')
  }
  return Number(entries[0].rootpage)
}

function bftStateTemplate(pageSize) {
  if (!bftStateTemplates.has(pageSize)) {
    const db = new DatabaseSync(':memory:')
    try {
      db.exec(`PRAGMA page_size = ${pageSize}`)
      db.exec(BFT_STATE_CANONICAL_SQL)
      db.prepare(`
        INSERT INTO bft_state (
          id, generation, current_view, voted_view, voted_seq, voted_hash,
          timeout_view, locked_qc, commit_seq, commit_view, commit_qc
        ) VALUES (1, ?, 0, -1, -1, NULL, -1, NULL, -1, -1, NULL)
      `).run(Buffer.alloc(16))
      const { rootpage } = db.prepare(
        "SELECT rootpage FROM sqlite_schema WHERE name = 'bft_state'",
      ).get()
      const { data } = db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno = ?').get(rootpage)
      bftStateTemplates.set(pageSize, Buffer.from(data))
    } finally {
      db.close()
    }
  }
  return Buffer.from(bftStateTemplates.get(pageSize))
}

function canonicalBftStatePage(raw) {
  // Verify raw page is a valid single-row SQLite table leaf B-tree page (type 0x0d, 1 cell).
  if (raw.length < 512 || raw.length > 65536 || (raw.length & (raw.length - 1)) !== 0) {
    corrupt('bft_state root page size is invalid')
  }
  if (raw[0] !== 0x0d || raw.readUInt16BE(3) !== 1) {
    corrupt('bft_state root is not a single-row leaf page')
  }
  return bftStateTemplate(raw.length)
}

function freeLeaves(header, pageCount, readPage) {
  const expected = header.readUInt32BE(36)
  if (expected >= pageCount) { corrupt('freelist count exceeds the image') }
  let trunk = header.readUInt32BE(32)
  const seen = new Uint8Array(Math.ceil(pageCount / 8))
  const leaves = new Uint8Array(seen.length)
  let total = 0
  const visit = (pgno, leaf = false) => {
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

// Scrubs read only their selected pages plus schema, generation and freelist metadata.
function readDb2Range(db, { start, count, cycleEnd }, schema = 'main') {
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
  const hasher = new XXHash128(Buffer.alloc(8))
  hasher.update(DOMAINS.scrub)
  const dimensions = Buffer.alloc(20)
  dimensions.writeUInt32BE(pageSize, 0)
  dimensions.writeUInt32BE(pageCount, 4)
  dimensions.writeUInt32BE(start, 8)
  dimensions.writeUInt32BE(count, 12)
  dimensions.writeUInt32BE(cycleEnd, 16)
  hasher.update(dimensions)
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
      type = NORMALIZED
      canonical = template
    } else if (leaves[(pgno - 1) >>> 3] & (1 << ((pgno - 1) & 7))) {
      readPage(pgno)
      type = FREE_LEAF
      canonical = zero
    } else {
      canonical = readPage(pgno)
    }
    identity.writeUInt32BE(pgno, 0)
    identity[4] = type
    hasher.update(identity)
    hasher.update(canonical)
  }
  return { pageCount, digest: hasher.digest() }
}

export {
  ORDINARY,
  HEADER,
  NORMALIZED,
  FREE_LEAF,
  MISSING,
  DOMAINS,
  MAGIC,
  readGeneration,
  canonicalGenerationPage,
  readBftStateRoot,
  canonicalBftStatePage,
  freeLeaves,
  readDb2Range,
}
