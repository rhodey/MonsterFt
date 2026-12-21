import fs from 'node:fs'
import path from 'node:path'
import { randomBytes } from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import xxhash from 'xxhash-addon'
import * as Err from '../error.js'
import * as util from '../util.js'
import * as wire from '../wire.js'
import * as C from '../crypto.js'
import { ProtocolStore, databasePaths, readApply } from '../storage.js'
import {
  ORDINARY,
  HEADER,
  GENERATION,
  FREE_LEAF,
  MAGIC,
  readGeneration,
  canonicalGenerationPage,
} from '../dbpage.js'

const { XXHash128 } = xxhash
const MAX_PAGE = 0xfffffffe
const STEP_PAGES = 256
const GROUP_DOMAIN = Buffer.from('monsterft:bft:db2:repair:v1\0')

const quoted = (schema) => `"${schema.replaceAll('"', '""')}"`
const scalar = (db, statement) => Object.values(db.prepare(statement).get())[0]
const corrupt = (message) => {
  throw new Err.ErrorWithCode(`repair pages: ${message}`, Err.MONSTER_CORRUPT)
}
const repairFailed = (message) => {
  throw new Err.ErrorWithCode(`repair pages: ${message}`, Err.REPAIR_FAILED)
}

const active = ({ signal, checkActive } = {}) => {
  checkActive?.()
  if (signal?.aborted) {
    throw signal.reason ?? new Err.ErrorWithCode('repair cancelled', Err.NODE_NOT_OPEN)
  }
}

const yieldWork = async (options) => {
  active(options)
  await new Promise((resolve) => setImmediate(resolve))
  active(options)
}

function repairPageFormat(header) {
  if (!(header instanceof Uint8Array) || header.byteLength < 100) {
    corrupt('page header is incomplete')
  }
  const bytes = Buffer.from(header)
  const encoded = bytes.readUInt16BE(16)
  const pageSize = encoded === 1 ? 65536 : encoded
  if (!bytes.subarray(0, 16).equals(MAGIC) || pageSize < 512 || pageSize > 65536 ||
      (pageSize & (pageSize - 1)) !== 0 || bytes.length !== pageSize || bytes[20] !== 0) {
    corrupt('unsupported page header, size, or reserved bytes')
  }
  const autoVacuum = bytes.readUInt32BE(52) === 0 ? 0 : bytes.readUInt32BE(64) === 0 ? 1 : 2
  return { pageSize, autoVacuum }
}

function readRepairImage(db, schema = 'main') {
  if (!db.isTransaction) {
    throw new Err.ErrorWithCode('repair image requires a transaction', Err.MONSTER_ILLEGAL)
  }
  const name = quoted(schema)
  const pageSize = Number(scalar(db, `PRAGMA ${name}.page_size`))
  const pageCount = Number(scalar(db, `PRAGMA ${name}.page_count`))
  if (!Number.isInteger(pageCount) || pageCount < 1 || pageCount > MAX_PAGE) {
    corrupt('invalid page count')
  }
  const select = db.prepare('SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?')
  let closed = false
  const read = (pgno) => {
    if (closed || !db.isTransaction) {
      throw new Err.ErrorWithCode('repair image is closed', Err.NODE_NOT_OPEN)
    }
    const data = select.get(schema, pgno)?.data
    if (data?.byteLength !== pageSize) { corrupt(`page ${pgno} is missing or incorrectly sized`) }
    return Buffer.from(data.buffer, data.byteOffset, data.byteLength)
  }
  const header = Buffer.from(read(1))
  const format = repairPageFormat(header)
  if (format.pageSize !== pageSize) { corrupt('page size differs from the header') }

  const leaves = new Uint8Array(Math.ceil(pageCount / 8))
  const zero = Buffer.alloc(pageSize)
  let generationRoot = null
  let generationTemplate = null
  let prepared = false
  let preparation = null

  const image = {
    db,
    pageSize,
    pageCount,
    autoVacuum: format.autoVacuum,
    close() { closed = true },
    prepare(options = {}) {
      preparation ??= (async () => {
        active(options)
        const expected = header.readUInt32BE(36)
        if (expected >= pageCount) { corrupt('freelist count exceeds the image') }
        const seen = new Uint8Array(leaves.length)
        let total = 0
        let work = 0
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
        let trunk = header.readUInt32BE(32)
        while (trunk !== 0) {
          active(options)
          visit(trunk)
          const bytes = read(trunk)
          const count = bytes.readUInt32BE(4)
          if (count > (pageSize - 8) / 4) { corrupt('freelist trunk is overfull') }
          for (let i = 0; i < count; i++) { visit(bytes.readUInt32BE(8 + i * 4), true) }
          trunk = bytes.readUInt32BE(0)
          if (++work % STEP_PAGES === 0) { await yieldWork(options) }
        }
        if (total !== expected) { corrupt('freelist count does not match its graph') }
        active(options)

        const generation = readGeneration(db, schema)
        generationRoot = generation.root
        if (!Number.isInteger(generationRoot) || generationRoot <= 1 || generationRoot > pageCount ||
            (seen[(generationRoot - 1) >>> 3] & (1 << ((generationRoot - 1) & 7)))) {
          corrupt('generation root is outside the allocated image')
        }
        generationTemplate = canonicalGenerationPage(read(generationRoot), generation.generation)
        prepared = true
        return image
      })()
      return preparation
    },
    page(pgno) {
      if (!prepared || !Number.isInteger(pgno) || pgno < 1 || pgno > pageCount) {
        throw new Err.ErrorWithCode('repair page is outside the prepared image', Err.MONSTER_ILLEGAL)
      }
      const raw = read(pgno)
      let type = ORDINARY
      let canonical = raw
      if (pgno === 1) {
        type = HEADER
        canonical = Buffer.from(raw)
        canonical.fill(0, 24, 28)
        canonical.fill(0, 92, 96)
      } else if (pgno === generationRoot) {
        type = GENERATION
        canonical = generationTemplate
      } else if (leaves[(pgno - 1) >>> 3] & (1 << ((pgno - 1) & 7))) {
        type = FREE_LEAF
        canonical = zero
      }
      return { pgno, type, canonical }
    },
    pages(start, count) {
      if (!Number.isInteger(start) || start < 1 || !Number.isInteger(count) || count < 0 ||
          start + count > pageCount + 1) {
        throw new Err.ErrorWithCode('repair range is outside the image', Err.MONSTER_ILLEGAL)
      }
      return Array.from({ length: count }, (_, offset) => image.page(start + offset))
    },
    async inventory(groupPages, options = {}) {
      if (!Number.isSafeInteger(groupPages) || groupPages < 1 || groupPages > MAX_PAGE) {
        throw new Err.ErrorWithCode('repair group size is illegal', Err.MONSTER_ILLEGAL)
      }
      await image.prepare(options)
      const groupCount = Math.ceil(pageCount / groupPages)
      const hashes = Buffer.allocUnsafe(groupCount * 16)
      let groupIndex = 0
      for (let start = 1; start <= pageCount; start += groupPages) {
        const count = Math.min(groupPages, pageCount - start + 1)
        const digest = createRepairGroupDigest(start, count)
        for (let offset = 0; offset < count; offset++) {
          active(options)
          digest.update(image.page(start + offset))
        }
        digest.digest().copy(hashes, groupIndex * 16)
        groupIndex++
        if (start + count <= pageCount) { await yieldWork(options) }
      }
      active(options)
      return { pageCount, hashes }
    },
  }
  return image
}

function pinRepairImage(filename) {
  const db = new DatabaseSync(filename, { readOnly: true, readBigInts: true })
  try {
    db.exec('BEGIN')
    const image = readRepairImage(db)
    const close = image.close
    image.close = () => { close(); if (db.isOpen) { db.close() } }
    return image
  } catch (err) {
    try { db.close() } catch {}
    throw err
  }
}

function pageDigest(domain, dimensions, start, count) {
  const hasher = new XXHash128(Buffer.alloc(8))
  hasher.update(domain)
  hasher.update(dimensions)
  const identity = Buffer.alloc(5)
  let next = start
  return {
    update(page) {
      if (page.pgno !== next || next >= start + count ||
          !Number.isInteger(page.type) || page.type < ORDINARY || page.type > FREE_LEAF ||
          !(page.canonical instanceof Uint8Array)) {
        throw new Err.ErrorWithCode('repair page tuple is illegal or out of order', Err.RPC_ILLEGAL)
      }
      identity.writeUInt32BE(page.pgno, 0)
      identity[4] = page.type
      hasher.update(identity)
      hasher.update(util.asBuffer(page.canonical))
      next++
    },
    digest() {
      if (next !== start + count) { corrupt('page digest is incomplete') }
      return hasher.digest()
    },
  }
}

function createRepairGroupDigest(start, count) {
  const dimensions = Buffer.alloc(8)
  dimensions.writeUInt32BE(start, 0)
  dimensions.writeUInt32BE(count, 4)
  return pageDigest(GROUP_DOMAIN, dimensions, start, count)
}

function repairGroupDigest(start, pages) {
  const hasher = createRepairGroupDigest(start, pages.length)
  for (const page of pages) { hasher.update(page) }
  return hasher.digest()
}

function syncDirectory(filename) {
  const fd = fs.openSync(path.dirname(filename), 'r')
  try { fs.fsyncSync(fd) } finally { fs.closeSync(fd) }
}

function openRepairWriter(filename, format, { full = false, ...options } = {}) {
  active(options)
  const { pageSize, autoVacuum } = format
  if (!Number.isInteger(pageSize) || pageSize < 512 || pageSize > 65536 ||
      (pageSize & (pageSize - 1)) !== 0 || ![0, 1, 2].includes(autoVacuum)) {
    repairFailed('recipient format is illegal')
  }
  if (full) {
    for (const suffix of ['', '-wal', '-shm', '-journal']) {
      fs.rmSync(filename + suffix, { force: true })
    }
    fs.mkdirSync(path.dirname(filename), { recursive: true })
    const fresh = new DatabaseSync(filename, { readBigInts: true })
    try {
      fresh.exec(`PRAGMA page_size=${pageSize}; PRAGMA auto_vacuum=${autoVacuum};
        PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
        CREATE TABLE monsterft_repair_seed(value);`)
    } finally { fresh.close() }
  }
  const db = new DatabaseSync(':memory:', { defensive: false, readBigInts: true })
  try {
    db.prepare('ATTACH DATABASE ? AS repair').run(filename)
    if (Number(scalar(db, 'PRAGMA repair.page_size')) !== pageSize ||
        Number(scalar(db, 'PRAGMA repair.auto_vacuum')) !== autoVacuum) {
      repairFailed('recipient page size or auto-vacuum mode differs from the donor')
    }
    db.exec('PRAGMA repair.journal_mode=OFF; PRAGMA repair.synchronous=OFF; BEGIN IMMEDIATE')
    const write = db.prepare('INSERT INTO main.sqlite_dbpage(pgno, data, schema) VALUES (?, ?, ?)')
    const lockPage = 0x40000000 / pageSize + 1
    let closed = false
    const ready = () => {
      active(options)
      if (closed) { throw new Err.ErrorWithCode('repair writer is closed', Err.NODE_NOT_OPEN) }
    }
    return {
      write(pages) {
        ready()
        for (const page of pages) {
          active(options)
          if (!Number.isInteger(page.pgno) || page.pgno < 1 || page.pgno > MAX_PAGE ||
              page.canonical?.byteLength !== pageSize) {
            throw new Err.ErrorWithCode('repair write page is illegal', Err.RPC_ILLEGAL)
          }
          if (page.pgno !== lockPage) { write.run(page.pgno, util.asBuffer(page.canonical), 'repair') }
        }
      },
      finish(pageCount) {
        ready()
        if (!Number.isInteger(pageCount) || pageCount < 1 || pageCount > MAX_PAGE) {
          throw new Err.ErrorWithCode('repair completion page count is illegal', Err.RPC_ILLEGAL)
        }
        if (pageCount < MAX_PAGE) { write.run(pageCount + 1, null, 'repair') }
        db.exec('COMMIT')
        db.exec('PRAGMA repair.journal_mode=WAL; PRAGMA repair.synchronous=FULL')
        closed = true
        db.close()
        const fd = fs.openSync(filename, 'r')
        try { fs.fsyncSync(fd) } finally { fs.closeSync(fd) }
        syncDirectory(filename)
      },
      close() {
        closed = true
        if (db.isOpen) { db.close() }
      },
    }
  } catch (err) {
    try { db.close() } catch {}
    throw err
  }
}

const repairMarkerPath = (base) => `${base}.repair`

function writeRepairMarker(base, marker) {
  const filename = repairMarkerPath(base)
  fs.mkdirSync(path.dirname(filename), { recursive: true })
  const temporary = `${filename}.tmp`
  const fd = fs.openSync(temporary, 'w', 0o600)
  try { fs.writeFileSync(fd, wire.encodeFrame(marker)); fs.fsyncSync(fd) }
  finally { fs.closeSync(fd) }
  fs.renameSync(temporary, filename)
  syncDirectory(filename)
}

function readRepairMarker(base) {
  try { return wire.decodeFrame(fs.readFileSync(repairMarkerPath(base))) }
  catch (err) {
    if (err.code === 'ENOENT') { return null }
    throw err
  }
}

function removeRepairMarker(base) {
  const filename = repairMarkerPath(base)
  fs.rmSync(filename, { force: true })
  syncDirectory(filename)
}

function readPreservedBftState(base) {
  try {
    const marker = readRepairMarker(base)
    if (marker && typeof marker === 'object' && marker.preservedState) {
      return marker.preservedState
    }
  } catch {}
  const { db1 } = databasePaths(base)
  try {
    const db = new DatabaseSync(db1, { readOnly: true, readBigInts: true })
    try {
      const row = db.prepare(`
        SELECT current_view, voted_view, voted_seq, voted_hash, timeout_view
        FROM bft_state WHERE id = 1
      `).get()
      if (!row) { return null }
      return {
        currentView: row.current_view,
        votedView: row.voted_view,
        votedSeq: row.voted_seq,
        votedHash: row.voted_hash === null ? null : Buffer.from(util.asBuffer(row.voted_hash)),
        timeoutView: row.timeout_view,
      }
    } finally { db.close() }
  } catch {
    return null
  }
}

function sameBytes(a, b) {
  return util.asBuffer(a).equals(util.asBuffer(b))
}

// Reconstructs a fresh, zero-fragmentation DB1 from hash-chain-verified bft_log rows
// anchored by Q-signed boundarySyncQc, and verifies installed DB2 against >= f+1
// certified group hashes & boundary receipt.
async function finalizeRepair(base, {
  db1Rows, db2, boundary, boundarySyncQc, scrubMeta, preservedState = null,
}, options = {}) {
  const paths = databasePaths(base)
  active(options)

  // 1. Validate hash-chained DB1 rows end at boundary (seq, hash) and verify chain integrity!
  if (!Array.isArray(db1Rows) || db1Rows.length === 0) {
    repairFailed('DB1 logical rows are empty')
  }
  const headRow = db1Rows[db1Rows.length - 1]
  if (headRow.seq !== boundary.seq || !sameBytes(headRow.entryHash, boundary.hash)) {
    repairFailed('DB1 logical head does not match committed boundary')
  }
  for (let i = db1Rows.length - 1; i >= 0; i--) {
    const r = db1Rows[i]
    const computed = C.entryHash(r.seq, r.entryView, r.prevHash, r.prevDigest, r.entry)
    if (!computed.equals(util.asBuffer(r.entryHash))) {
      repairFailed(`DB1 logical row hash mismatch at seq ${r.seq}`)
    }
    if (i > 0) {
      const prev = db1Rows[i - 1]
      if (prev.seq !== r.seq - 1n || !sameBytes(prev.entryHash, r.prevHash)) {
        repairFailed(`DB1 logical hash chain discontinuity at seq ${r.seq}`)
      }
    }
  }

  // 2. Claim a fresh nonzero generation on DB2 and verify full DB2 group hashes + receipt!
  const newGeneration = randomBytes(16)
  if (!newGeneration.some((b) => b !== 0)) { newGeneration[0] = 1 }
  {
    const db = new DatabaseSync(paths.db2, { readBigInts: true })
    try {
      db.exec('PRAGMA synchronous=FULL; BEGIN IMMEDIATE')
      const changes = db.prepare('UPDATE monsterft_generation SET generation = ? WHERE id = 1')
        .run(newGeneration).changes
      if (changes !== 1n) { repairFailed('DB2 generation row is missing') }
      db.exec('COMMIT')
    } finally { db.close() }
  }

  active(options)
  let receipt
  const db2Image = pinRepairImage(paths.db2)
  try {
    if (db2Image.pageCount !== db2.pageCount || db2Image.pageSize !== db2.pageSize) {
      repairFailed('installed DB2 dimensions differ from certified manifest')
    }
    const inv = await db2Image.inventory(db2.repairPages, options)
    if (!sameBytes(inv.hashes, db2.hashes)) {
      repairFailed('installed DB2 group hashes differ from certified manifest')
    }
    active(options)
    receipt = readApply(db2Image.db)
    if (receipt.seq !== boundary.receipt.seq ||
        !sameBytes(receipt.entryHash, boundary.receipt.entryHash) ||
        !sameBytes(receipt.localDigest, boundary.receipt.localDigest)) {
      repairFailed('installed DB2 receipt differs from repair boundary')
    }
  } finally {
    db2Image.close()
  }

  // 3. Rebuild clean DB1 atomically from verified bft_log rows, certified meta, and safe bft_state!
  active(options)
  util.deleteSQLiteFiles(paths.db1)
  const store = new ProtocolStore(base)
  store.open()
  try {
    store.inTransaction(() => {
      const insert = store.db.prepare(
        'INSERT INTO bft_log (seq, entry_view, prev_hash, prev_digest, entry, entry_hash) VALUES (?, ?, ?, ?, ?, ?)',
      )
      for (const r of db1Rows) {
        insert.run(
          r.seq,
          r.entryView,
          util.asBuffer(r.prevHash),
          util.asBuffer(r.prevDigest),
          util.asBuffer(r.entry),
          util.asBuffer(r.entryHash),
        )
      }

      const metaChanges = store.db.prepare(`
        UPDATE monsterft_meta SET
          applied_seq = ?,
          applied_entry_hash = ?,
          receipt_seq = ?,
          receipt_entry_hash = ?,
          repair_state = 0,
          pending_cmd_seq = NULL,
          applied_local_digest = ?,
          scrub_next_page = ?,
          scrub_cycle_end = ?,
          scrub_cmd_count = ?,
          scrub_page_count = ?
        WHERE id = 1
      `).run(
        boundary.seq,
        util.asBuffer(boundary.hash),
        receipt.seq,
        util.asBuffer(receipt.entryHash),
        util.asBuffer(receipt.localDigest),
        scrubMeta.nextPage,
        scrubMeta.cycleEnd,
        scrubMeta.cmdCount,
        scrubMeta.pageCount,
      ).changes
      if (metaChanges !== 1n) { repairFailed('DB1 monsterft_meta row is missing') }

      const view = preservedState && preservedState.currentView > boundarySyncQc.view
        ? preservedState.currentView
        : boundarySyncQc.view
      const votedView = preservedState ? preservedState.votedView : -1n
      const votedSeq = preservedState ? preservedState.votedSeq : -1n
      const votedHash = preservedState?.votedHash ? util.asBuffer(preservedState.votedHash) : null
      const timeoutView = preservedState ? preservedState.timeoutView : -1n
      const commitQcBytes = wire.encodePayload(boundarySyncQc)

      const stateChanges = store.db.prepare(`
        UPDATE bft_state SET
          generation = ?,
          current_view = ?,
          voted_view = ?,
          voted_seq = ?,
          voted_hash = ?,
          timeout_view = ?,
          locked_qc = NULL,
          commit_seq = ?,
          commit_view = ?,
          commit_qc = ?
        WHERE id = 1
      `).run(
        newGeneration, view, votedView, votedSeq, votedHash, timeoutView,
        boundary.seq, boundarySyncQc.view, commitQcBytes,
      ).changes
      if (stateChanges !== 1n) { repairFailed('DB1 bft_state row is missing') }
    })
  } finally {
    store.close()
  }

  // Fsync rebuilt DB1 + parent directory before removing repair marker.
  const fd = fs.openSync(paths.db1, 'r')
  try { fs.fsyncSync(fd) } finally { fs.closeSync(fd) }
  syncDirectory(paths.db1)

  active(options)
  return { generation: newGeneration, receipt }
}

export {
  pinRepairImage,
  readRepairImage,
  repairPageFormat,
  createRepairGroupDigest,
  repairGroupDigest,
  openRepairWriter,
  repairMarkerPath,
  writeRepairMarker,
  readRepairMarker,
  removeRepairMarker,
  readPreservedBftState,
  finalizeRepair,
}
