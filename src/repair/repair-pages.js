import fs from 'node:fs'
import path from 'node:path'
import { randomBytes } from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import xxhash from 'xxhash-addon'
import * as Err from '../error.js'
import * as util from '../util.js'
import { readGeneration, canonicalGenerationPage } from '../generation.js'
import { SQLiteLog, computeElectionHash } from '../log.js'
import { PROCS, databasePaths, readDatabase, readState } from '../storage.js'
import { claimGeneration, createMeta, readApply, reconcileReceipt, writeMetaRow, readMetaRaw } from '../utils.js'
import { entryHash } from '../utilm.js'
import { encodeFrame, decodeFrame } from '../wire.js'

const { XXHash128 } = xxhash
const ORDINARY = 0
const HEADER = 1
const GENERATION = 2
const FREE_LEAF = 3
const MAX_PAGE = 0xfffffffe
const STEP_PAGES = 256
const MAGIC = Buffer.from('SQLite format 3\0')
const GROUP_DOMAIN = Buffer.from('monsterft:db2:repair:v1\0')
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
  if (!(header instanceof Uint8Array) || header.byteLength < 100) { corrupt('page header is incomplete') }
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

// Pinning reads page 1 immediately. The potentially large freelist walk is
// separate, so the owner may release its application barrier before hashing.
function readRepairImage(db, kind='db2', schema='main') {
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
  const prepareSync = (options={}) => {
    if (prepared) { return image }
    active(options)
    const expected = header.readUInt32BE(36)
    if (expected >= pageCount) { corrupt('freelist count exceeds the image') }
    const seen = new Uint8Array(leaves.length)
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
    let trunk = header.readUInt32BE(32)
    while (trunk !== 0) {
      active(options)
      visit(trunk)
      const bytes = read(trunk)
      const count = bytes.readUInt32BE(4)
      if (count > (pageSize - 8) / 4) { corrupt('freelist trunk is overfull') }
      for (let i = 0; i < count; i++) { visit(bytes.readUInt32BE(8 + i * 4), true) }
      trunk = bytes.readUInt32BE(0)
    }
    if (total !== expected) { corrupt('freelist count does not match its graph') }
    active(options)
    if (kind === 'db2') {
      const generation = readGeneration(db, schema)
      generationRoot = generation.root
      if (!Number.isInteger(generationRoot) || generationRoot <= 1 || generationRoot > pageCount ||
          (seen[(generationRoot - 1) >>> 3] & (1 << ((generationRoot - 1) & 7)))) {
        corrupt('generation root is outside the allocated image')
      }
      generationTemplate = canonicalGenerationPage(read(generationRoot), generation.generation)
    }
    prepared = true
    return image
  }
  const image = {
    db, pageSize, pageCount, autoVacuum: format.autoVacuum,
    close() { closed = true },
    prepareSync,
    prepare(options={}) {
      preparation ??= (async () => {
        active(options)
        const expected = header.readUInt32BE(36)
        if (expected >= pageCount) { corrupt('freelist count exceeds the image') }
        const seen = new Uint8Array(leaves.length)
        let total = 0
        let work = 0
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
        if (kind === 'db2') {
          const generation = readGeneration(db, schema)
          generationRoot = generation.root
          if (!Number.isInteger(generationRoot) || generationRoot <= 1 || generationRoot > pageCount ||
              (seen[(generationRoot - 1) >>> 3] & (1 << ((generationRoot - 1) & 7)))) {
            corrupt('generation root is outside the allocated image')
          }
          generationTemplate = canonicalGenerationPage(read(generationRoot), generation.generation)
        }
        prepared = true
        return image
      })()
      return preparation
    },
    page(pgno) {
      if (!prepared || !Number.isInteger(pgno) || pgno < 1 || pgno > pageCount) {
        throw new Err.ErrorWithCode('repair page is outside the prepared image', Err.MONSTER_ILLEGAL)
      }
      // Read even normalized pages: an unreadable page must not be hidden by
      // substituting its generation template or freelist zeros.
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
    pagesPacked(start, count) {
      if (!prepared || !Number.isInteger(start) || start < 1 || !Number.isInteger(count) || count < 0 ||
          start + count > pageCount + 1) {
        throw new Err.ErrorWithCode('repair range is outside the image', Err.MONSTER_ILLEGAL)
      }
      const kinds = Buffer.allocUnsafeSlow(count)
      const pages = Buffer.allocUnsafeSlow(count * pageSize)
      for (let offset = 0; offset < count; offset++) {
        const pgno = start + offset
        // Read even normalized pages: an unreadable page must not be hidden by
        // substituting its generation template or freelist zeros.
        const raw = read(pgno)
        const dst = pages.subarray(offset * pageSize, (offset + 1) * pageSize)
        if (pgno === 1) {
          kinds[offset] = HEADER
          raw.copy(dst)
          dst.fill(0, 24, 28)
          dst.fill(0, 92, 96)
        } else if (pgno === generationRoot) {
          kinds[offset] = GENERATION
          generationTemplate.copy(dst)
        } else if (leaves[(pgno - 1) >>> 3] & (1 << ((pgno - 1) & 7))) {
          kinds[offset] = FREE_LEAF
          dst.fill(0)
        } else {
          kinds[offset] = ORDINARY
          raw.copy(dst)
        }
      }
      return { start, count, kinds, pages }
    },
    inventorySync(groupPages, options={}) {
      if (!Number.isSafeInteger(groupPages) || groupPages < 1 || groupPages > MAX_PAGE) {
        throw new Err.ErrorWithCode('repair group size is illegal', Err.MONSTER_ILLEGAL)
      }
      prepareSync(options)
      const groupCount = Math.ceil(pageCount / groupPages)
      const hashes = Buffer.allocUnsafeSlow(groupCount * 16)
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
      }
      active(options)
      return { pageCount, hashes }
    },
    async inventory(groupPages, options={}) {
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
    async targetInventory(groupPages, options={}) {
      if (!Number.isSafeInteger(groupPages) || groupPages < 1 || groupPages > MAX_PAGE) {
        throw new Err.ErrorWithCode('repair group size is illegal', Err.MONSTER_ILLEGAL)
      }
      await image.prepare(options)
      const groupCount = Math.ceil(pageCount / groupPages)
      const hashes = new Array(groupCount)
      let groupIndex = 0
      for (let start = 1; start <= pageCount; start += groupPages) {
        const count = Math.min(groupPages, pageCount - start + 1)
        const digest = createRepairGroupDigest(start, count)
        let bad = false
        for (let offset = 0; offset < count; offset++) {
          active(options)
          try {
            digest.update(image.page(start + offset))
          } catch (err) {
            if (Err.isCorruptionError(Err.wrapError(err))) {
              bad = true
              break
            }
            throw err
          }
        }
        hashes[groupIndex] = bad ? null : digest.digest()
        groupIndex++
        if (start + count <= pageCount) { await yieldWork(options) }
      }
      active(options)
      return { pageCount, hashes }
    },
  }
  return image
}

function pinRepairImage(filename, kind='db2') {
  const db = new DatabaseSync(filename, { readOnly: true, readBigInts: true })
  try {
    db.exec('BEGIN')
    const image = readRepairImage(db, kind)
    const close = image.close
    image.close = () => { close(); if (db.isOpen) { db.close() } }
    return image
  } catch (err) {
    try { db.close() } catch { }
    throw err
  }
}

function pageDigest(domain, dimensions, start, count) {
  const hash = new XXHash128(Buffer.alloc(8))
  hash.update(domain)
  hash.update(dimensions)
  const identity = Buffer.alloc(5)
  let next = start
  return {
    update(page) {
      if (page.pgno !== next || next >= start + count ||
          !Number.isInteger(page.type) || page.type < ORDINARY || page.type > FREE_LEAF ||
          !(page.canonical instanceof Uint8Array)) {
        throw new Err.ErrorWithCode('repair page tuple is illegal or out of order', Err.RPC_ILLEGAL)
      }
      identity.writeUInt32BE(page.pgno)
      identity[4] = page.type
      hash.update(identity)
      hash.update(Buffer.from(page.canonical.buffer, page.canonical.byteOffset, page.canonical.byteLength))
      next++
    },
    digest() {
      if (next !== start + count) { corrupt('page digest is incomplete') }
      return hash.digest()
    },
  }
}

function createRepairGroupDigest(start, count) {
  const dimensions = Buffer.alloc(8)
  dimensions.writeUInt32BE(start)
  dimensions.writeUInt32BE(count, 4)
  return pageDigest(GROUP_DOMAIN, dimensions, start, count)
}

function repairGroupDigest(start, pages) {
  const hash = createRepairGroupDigest(start, pages.length)
  for (const page of pages) { hash.update(page) }
  return hash.digest()
}

function packedGroupDigest(start, count, kinds, pages) {
  if (!Number.isInteger(start) || start < 1 || !Number.isInteger(count) || count < 1 ||
      start + count - 1 > MAX_PAGE || !(kinds instanceof Uint8Array) || kinds.byteLength !== count ||
      !(pages instanceof Uint8Array) || pages.byteLength === 0 || pages.byteLength % count !== 0) {
    throw new Err.ErrorWithCode('packed repair pages are illegal', Err.RPC_ILLEGAL)
  }
  const pageSize = pages.byteLength / count
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0) {
    throw new Err.ErrorWithCode('packed repair page size is illegal', Err.RPC_ILLEGAL)
  }
  const hash = new XXHash128(Buffer.alloc(8))
  hash.update(GROUP_DOMAIN)
  const dimensions = Buffer.alloc(8)
  dimensions.writeUInt32BE(start)
  dimensions.writeUInt32BE(count, 4)
  hash.update(dimensions)
  const identity = Buffer.alloc(5)
  const pageBytes = Buffer.isBuffer(pages)
    ? pages
    : Buffer.from(pages.buffer, pages.byteOffset, pages.byteLength)
  for (let i = 0; i < count; i++) {
    const kind = kinds[i]
    if (kind > FREE_LEAF) {
      throw new Err.ErrorWithCode('packed repair page kind is illegal', Err.RPC_ILLEGAL)
    }
    identity.writeUInt32BE(start + i)
    identity[4] = kind
    hash.update(identity)
    hash.update(pageBytes.subarray(i * pageSize, (i + 1) * pageSize))
  }
  return hash.digest()
}

// Streams verified descending raft_log batches straight into a fresh DB1 SQLite
// file so target RAM stays bounded at O(rpcMaxBytes).
function openDb1LogWriter(filename, options = {}) {
  active(options)
  util.deleteSQLiteFiles(filename)
  const tempGen = randomBytes(16)
  if (!tempGen.some((b) => b !== 0)) { tempGen[0] = 1 }
  const log = new SQLiteLog(filename)
  log.open({ initialize: (db1) => createMeta(db1, tempGen) })
  let closed = false
  try {
    log.db.exec('PRAGMA synchronous = OFF')
    const insert = log.db.prepare(
      'INSERT INTO raft_log (seq, term, prev_hash, entry, entry_hash) VALUES (?, ?, ?, ?, ?)',
    )
    return {
      writeBatch(rows) {
        active(options)
        if (closed) { throw new Err.ErrorWithCode('DB1 log writer is closed', Err.NODE_NOT_OPEN) }
        log.db.exec('BEGIN IMMEDIATE')
        try {
          for (const r of rows) {
            const entryBuf = r.entry.byteLength ? Buffer.from(r.entry) : Buffer.alloc(0)
            insert.run(r.seq, r.term, Buffer.from(r.prevHash), entryBuf, Buffer.from(r.entryHash))
          }
          log.db.exec('COMMIT')
        } catch (err) {
          if (log.db.isTransaction) { try { log.db.exec('ROLLBACK') } catch { } }
          throw err
        }
      },
      finish() {
        active(options)
        if (closed) { throw new Err.ErrorWithCode('DB1 log writer is closed', Err.NODE_NOT_OPEN) }
        log.db.exec('PRAGMA synchronous = FULL')
        const fd = fs.openSync(filename, 'r')
        try { fs.fsyncSync(fd) } finally { fs.closeSync(fd) }
        syncDirectory(filename)
        closed = true
        log.close()
      },
      close() {
        if (closed) { return }
        closed = true
        try { log.close() } catch { }
      },
    }
  } catch (err) {
    closed = true
    try { log.close() } catch { }
    throw err
  }
}

// The caller has stopped every old owner and durably created the repair marker.
function openRepairWriter(filename, format, { full=false, ...options }={}) {
  active(options)
  const { pageSize, autoVacuum } = format
  if (!Number.isInteger(pageSize) || pageSize < 512 || pageSize > 65536 ||
      (pageSize & (pageSize - 1)) !== 0 || ![0, 1, 2].includes(autoVacuum)) {
    repairFailed('recipient format is illegal')
  }
  if (full) {
    for (const suffix of ['', '-wal', '-shm', '-journal']) { fs.rmSync(filename + suffix, { force: true }) }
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
    const write = db.prepare('INSERT INTO main.sqlite_dbpage(pgno,data,schema) VALUES(?,?,?)')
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
          if (page.pgno !== lockPage) { write.run(page.pgno, page.canonical, 'repair') }
        }
      },
      writePacked(start, count, pages) {
        ready()
        if (!Number.isInteger(start) || start < 1 || !Number.isInteger(count) || count < 1 ||
            start + count - 1 > MAX_PAGE || !(pages instanceof Uint8Array) ||
            pages.byteLength !== count * pageSize) {
          throw new Err.ErrorWithCode('repair write page is illegal', Err.RPC_ILLEGAL)
        }
        const buf = Buffer.isBuffer(pages)
          ? pages
          : Buffer.from(pages.buffer, pages.byteOffset, pages.byteLength)
        for (let offset = 0; offset < count; offset++) {
          active(options)
          const pgno = start + offset
          if (pgno !== lockPage) {
            write.run(pgno, buf.subarray(offset * pageSize, (offset + 1) * pageSize), 'repair')
          }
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
      close() { closed = true; if (db.isOpen) { db.close() } },
    }
  } catch (err) {
    try { db.close() } catch { }
    throw err
  }
}

const repairMarkerPath = (base) => `${base}.repair`
function syncDirectory(filename) {
  const fd = fs.openSync(path.dirname(filename), 'r')
  try { fs.fsyncSync(fd) } finally { fs.closeSync(fd) }
}
function writeRepairMarker(base, marker) {
  const filename = repairMarkerPath(base)
  fs.mkdirSync(path.dirname(filename), { recursive: true })
  const temporary = `${filename}.tmp`
  const fd = fs.openSync(temporary, 'w', 0o600)
  try { fs.writeFileSync(fd, encodeFrame(marker)); fs.fsyncSync(fd) }
  finally { fs.closeSync(fd) }
  fs.renameSync(temporary, filename)
  syncDirectory(filename)
}
function readRepairMarker(base) {
  try { return decodeFrame(fs.readFileSync(repairMarkerPath(base))) }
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

function parseElection(value) {
  if (value === null || value === undefined) { return null }
  const parsed = util.logSchemas.election.safeParse(value)
  if (!parsed.success) { return null }
  return { term: parsed.data.term, votedFor: parsed.data.votedFor }
}
function sameElection(a, b) {
  return a.term === b.term && a.votedFor === b.votedFor
}
function readPreservedElection(base) {
  let marker = null
  try { marker = readRepairMarker(base) }
  catch { marker = null }
  if (marker !== null && typeof marker === 'object' && !Array.isArray(marker) &&
      Object.hasOwn(marker, 'election')) {
    return parseElection(marker.election)
  }
  const paths = databasePaths(base)
  const elections = []
  for (const role of PROCS) {
    try {
      const state = readDatabase(paths[role], readState)
      elections.push(state.election)
    } catch { }
  }
  if (elections.length === 0) { return null }
  let best = elections[0]
  for (const candidate of elections.slice(1)) {
    if (candidate.term > best.term) {
      best = candidate
    } else if (candidate.term === best.term) {
      if (best.votedFor === null && candidate.votedFor !== null) {
        best = candidate
      } else if (best.votedFor !== null && candidate.votedFor !== null &&
          best.votedFor !== candidate.votedFor) {
        // Conflicting non-null votes in the same term: advance term so Raft cannot double-vote.
        best = { term: best.term + 1n, votedFor: null }
      }
    }
  }
  return { term: best.term, votedFor: best.votedFor }
}

function same(left, right) { return Buffer.from(left).equals(Buffer.from(right)) }
function claimDb2(filename, generation) {
  const db = new DatabaseSync(filename, { readBigInts: true })
  try {
    db.exec('PRAGMA synchronous=FULL; BEGIN IMMEDIATE')
    claimGeneration(db, 'monsterft_generation', generation)
    db.exec('COMMIT')
  } finally { db.close() }
}

async function finalizeRepair(base, { db2, generation=randomBytes(16), boundary, election=null }, options={}) {
  if (election !== null) {
    util.validate(util.logSchemas.election, election, 'preserved election', Err.REPAIR_FAILED)
  }
  const paths = databasePaths(base)
  const safeElection = election !== null && (
    election.term > boundary.term ||
    (election.term === boundary.term && election.votedFor !== null)
  ) ? { term: election.term, votedFor: election.votedFor }
    : { term: boundary.term, votedFor: null }
  const electionRowHash = computeElectionHash({
    current_term: safeElection.term,
    voted_for: safeElection.votedFor,
  })
  const scrubMeta = boundary.scrubMeta ?? { nextPage: 1, cycleEnd: 0 }
  for (const role of PROCS) {
    active(options)
    const db = new DatabaseSync(paths[role], { readBigInts: true })
    try {
      db.exec('PRAGMA synchronous=FULL; BEGIN IMMEDIATE')
      const head = db.prepare(
        'SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log ORDER BY seq DESC LIMIT 1',
      ).get()
      if (!head || head.seq !== boundary.seq ||
          !same(head.entry_hash, boundary.hash) ||
          !same(entryHash(head.seq, head.term, head.prev_hash, head.entry), boundary.hash)) {
        repairFailed(`${role} does not contain the donated repair boundary`)
      }
      const elecResult = db.prepare(
        'UPDATE raft_election SET current_term = ?, voted_for = ?, row_hash = ? WHERE id = 1',
      ).run(safeElection.term, safeElection.votedFor, electionRowHash)
      if (elecResult.changes !== 1n) { repairFailed('election row is missing') }
      readMetaRaw(db)
      writeMetaRow(db, {
        generation,
        rev: 0n,
        applied_seq: boundary.seq,
        applied_entry_hash: Buffer.from(boundary.hash),
        receipt_seq: boundary.receipt.seq,
        receipt_entry_hash: Buffer.from(boundary.receipt.entry_hash),
        repair_state: BigInt(Err.REPAIR_NONE),
        pending_cmd_seq: null,
        pending_local_digest: null,
        applied_local_digest: Buffer.from(boundary.receipt.local_digest),
        scrub_next_page: BigInt(scrubMeta.nextPage),
        scrub_cycle_end: BigInt(scrubMeta.cycleEnd),
        scrub_page_count: BigInt(db2.pageCount),
      })
      db.exec('COMMIT')
    } catch (err) {
      if (db.isTransaction) { try { db.exec('ROLLBACK') } catch { } }
      throw err
    } finally { db.close() }
    const fd = fs.openSync(paths[role], 'r')
    try { fs.fsyncSync(fd) } finally { fs.closeSync(fd) }
    syncDirectory(paths[role])
  }
  active(options)
  claimDb2(paths.apply, generation)
  let receipt
  const image = pinRepairImage(paths.apply, 'db2')
  try {
    if (image.pageCount !== db2.pageCount) { repairFailed('DB2 donation page count differs') }
    const result = await image.inventory(db2.groupPages, options)
    if (!same(result.hashes, db2.hashes)) {
      repairFailed('DB2 donation group digest differs')
    }
    active(options)
    receipt = readApply(image.db)
    if (receipt.seq !== boundary.receipt.seq ||
        !same(receipt.entry_hash, boundary.receipt.entry_hash) ||
        !same(receipt.local_digest, boundary.receipt.local_digest)) {
      repairFailed('DB2 receipt differs from the repair boundary')
    }
  } finally { image.close() }
  for (const role of PROCS) {
    active(options)
    const db = new DatabaseSync(paths[role], { readOnly: true, readBigInts: true })
    try {
      db.exec('BEGIN')
      reconcileReceipt(db, receipt)
      db.exec('COMMIT')
    } finally { db.close() }
  }
  active(options)
  return { generation, receipt }
}

export {
  pinRepairImage, readRepairImage, repairPageFormat,
  createRepairGroupDigest, repairGroupDigest, packedGroupDigest,
  openRepairWriter, openDb1LogWriter, repairMarkerPath, writeRepairMarker, readRepairMarker,
  removeRepairMarker, readPreservedElection, finalizeRepair,
}
