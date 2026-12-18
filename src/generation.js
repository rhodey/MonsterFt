import { DatabaseSync } from 'node:sqlite'
import * as Err from './error.js'
import { isSeed } from './util.js'

const GENERATION_SQL = `CREATE TABLE monsterft_generation (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  generation BLOB NOT NULL CHECK (length(generation) = 16)
) STRICT`
const templates = new Map()
const quoted = (schema) => `"${schema.replaceAll('"', '""')}"`
const corrupt = (message) => {
  throw new Err.ErrorWithCode(`DB2 generation: ${message}`, Err.MONSTER_CORRUPT)
}

function createGeneration(db, generation) {
  db.exec(GENERATION_SQL)
  db.prepare('INSERT INTO monsterft_generation(id, generation) VALUES(1, ?)').run(generation)
}

function readGeneration(db, schema='main') {
  const name = quoted(schema)
  const entries = db.prepare(`
    SELECT type, rootpage, sql FROM ${name}.sqlite_schema
    WHERE tbl_name = 'monsterft_generation'
  `).all()
  if (entries.length !== 1 || entries[0].type !== 'table' || entries[0].sql !== GENERATION_SQL) {
    corrupt('generation table schema changed or has indexes/triggers')
  }
  const rows = db.prepare(`SELECT id, generation FROM ${name}.monsterft_generation`).all()
  if (rows.length !== 1 || (rows[0].id !== 1n && rows[0].id !== 1)) {
    corrupt('generation row is missing or not singleton')
  }
  const generation = rows[0].generation
  if (!(generation instanceof Uint8Array) || !isSeed(Buffer.from(generation))) {
    corrupt('generation must be a nonzero 16-byte blob')
  }
  return { root: Number(entries[0].rootpage), generation: Buffer.from(generation) }
}

function generationTemplate(pageSize) {
  if (!templates.has(pageSize)) {
    const db = new DatabaseSync(':memory:')
    try {
      db.exec(`PRAGMA page_size = ${pageSize}`)
      // Zero is a deterministic placeholder, rejected by generation checks.
      createGeneration(db, Buffer.alloc(16))
      const { rootpage } = db.prepare(
        "SELECT rootpage FROM sqlite_schema WHERE name = 'monsterft_generation'",
      ).get()
      const { data } = db.prepare('SELECT data FROM sqlite_dbpage WHERE pgno = ?').get(rootpage)
      templates.set(pageSize, Buffer.from(data))
    } finally { db.close() }
  }
  return Buffer.from(templates.get(pageSize))
}

function canonicalGenerationPage(raw, generation) {
  // This reserved singleton has a 19-byte payload, rowid 1, and the fixed
  // record header (NULL INTEGER PRIMARY KEY alias, 16-byte BLOB). No overflow.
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

export { createGeneration, readGeneration, canonicalGenerationPage }
