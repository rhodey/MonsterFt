import { z } from 'zod'
import * as Err from './error.js'
import * as util from './util.js'
import * as wire from './wire.js'
import { entryHash } from './utilm.js'
import { createGeneration, readGeneration } from './generation.js'

const META_DOMAIN = Buffer.from('monsterft:meta:v1\0')

const generationSchema = z.custom((value) => value instanceof Uint8Array &&
  value.byteLength === 16 && value.some((byte) => byte !== 0))
const metaFields = z.looseObject({
  generation: generationSchema,
  rev: util.schemas.nonnegativeSeq,
  pending_cmd_seq: util.schemas.nonnegativeSeq.nullable(),
  pending_local_digest: util.schemas.digest.nullable(),
  scrub_next_page: z.bigint().min(1n).max(0xfffffffen),
  scrub_cycle_end: z.bigint().min(0n).max(0xfffffffen),
  scrub_cmd_count: util.schemas.nonnegativeSeq,
  scrub_page_count: z.bigint().min(0n).max(0xfffffffen),
  row_hash: util.schemas.digest,
})
const initialMetaSchema = metaFields.extend({
  applied_seq: z.literal(-1n),
  receipt_seq: z.literal(-1n),
  receipt_entry_hash: z.null(),
  repair_state: z.literal([BigInt(Err.REPAIR_NONE), BigInt(Err.REPAIR_NO_REPL)]),
  applied_entry_hash: z.null(), applied_local_digest: z.null(),
})
const appliedMetaSchema = metaFields.extend({
  applied_seq: util.schemas.nonnegativeSeq,
  receipt_seq: util.schemas.nonnegativeSeq,
  receipt_entry_hash: util.schemas.digest,
  repair_state: z.literal([
    BigInt(Err.REPAIR_NONE), BigInt(Err.REPAIR_NO_QUORUM), BigInt(Err.REPAIR_OUTSIDE), BigInt(Err.REPAIR_NO_REPL),
  ]),
  applied_entry_hash: util.schemas.digest, applied_local_digest: util.schemas.digest,
})
const initialReceiptSchema = z.looseObject({
  seq: z.literal(-1n), entry_hash: z.null(), local_digest: z.null(),
})
const appliedReceiptSchema = z.looseObject({
  seq: util.schemas.nonnegativeSeq,
  entry_hash: util.schemas.digest, local_digest: util.schemas.digest,
})

const asBuffer = (value) =>
  Buffer.from(value.buffer, value.byteOffset, value.byteLength)

const optBuf = (value) => value === null || value === undefined ? null : asBuffer(value)

function computeMetaHash(row) {
  return util.hashParts(
    META_DOMAIN,
    wire.encodePayload([
      asBuffer(row.generation),
      row.rev,
      row.applied_seq,
      optBuf(row.applied_entry_hash),
      row.receipt_seq,
      optBuf(row.receipt_entry_hash),
      row.repair_state,
      row.pending_cmd_seq ?? null,
      optBuf(row.pending_local_digest),
      optBuf(row.applied_local_digest),
      row.scrub_next_page,
      row.scrub_cycle_end,
      row.scrub_cmd_count,
      row.scrub_page_count,
    ]),
  )
}

const corrupt = (message) => {
  throw new Err.ErrorWithCode(message, Err.MONSTER_CORRUPT)
}

function validateReceipt(receipt) {
  const schema = receipt?.seq === -1n ? initialReceiptSchema : appliedReceiptSchema
  return util.validate(schema, receipt, 'apply receipt', Err.MONSTER_CORRUPT)
}

function checkGeneration(db, table, generation, statement = null) {
  const row = (statement ?? db.prepare(`SELECT generation FROM ${table} WHERE id = 1`)).get()
  const name = table === 'monsterft_meta' ? 'DB1' : 'DB2'
  util.validate(generationSchema, row?.generation, `${name} generation`, Err.MONSTER_CORRUPT)
  if (!asBuffer(row.generation).equals(generation)) {
    throw new Err.ErrorWithCode(`${name} generation different`, Err.GENERATION_DIFF)
  }
}

function claimGeneration(db, table, generation) {
  if (!util.isSeed(generation)) {
    throw new Err.ErrorWithCode('generation must be a nonzero 16-byte Buffer', Err.MONSTER_ILLEGAL)
  }
  if (!db.isTransaction) {
    throw new Err.ErrorWithCode('generation claim requires a transaction', Err.MONSTER_ILLEGAL)
  }
  if (table === 'monsterft_meta') {
    const row = readMetaRaw(db)
    const next = { ...row, generation: asBuffer(generation) }
    const rowHash = computeMetaHash(next)
    if (db.prepare('UPDATE monsterft_meta SET generation = ?, row_hash = ? WHERE id = 1')
      .run(generation, rowHash).changes !== 1n) {
      corrupt(`${table} row is missing`)
    }
    return
  }
  if (db.prepare(`UPDATE ${table} SET generation = ? WHERE id = 1`).run(generation).changes !== 1n) {
    corrupt(`${table} row is missing`)
  }
}

function verifyEntry(db1, seq, hash, name='applied') {
  const row = db1.prepare('SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq = ?').get(seq)
  if (row === undefined) { corrupt(`${name} log entry not found`) }
  util.validate(util.logSchemas.row, row, 'stored log', Err.LOG_CORRUPT)
  const prevHash = asBuffer(row.prev_hash)
  const entry = asBuffer(row.entry)
  const storedHash = asBuffer(row.entry_hash)
  if (row.seq === 0n && !prevHash.equals(util.ZERO_HASH)) {
    throw new Err.ErrorWithCode('stored genesis prev_hash must be zero', Err.LOG_CORRUPT)
  }
  if (!entryHash(row.seq, row.term, prevHash, entry).equals(storedHash)) {
    throw new Err.ErrorWithCode(`stored log hash mismatch at seq ${row.seq}`, Err.LOG_CORRUPT)
  }
  if (!asBuffer(hash).equals(storedHash)) {
    corrupt(`${name} entry hash does not match`)
  }
}

function createApply(db2, generation) {
  createGeneration(db2, generation)
  db2.exec(`
    CREATE TABLE monsterft_meta_apply (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      seq INTEGER NOT NULL,
      entry_hash BLOB,
      local_digest BLOB,
      CHECK (
        (seq = -1 AND entry_hash IS NULL AND local_digest IS NULL) OR
        (seq >= 0 AND entry_hash IS NOT NULL AND length(entry_hash) = ${util.HASH_BYTES} AND
         local_digest IS NOT NULL AND length(local_digest) = ${util.HASH_BYTES})
      )
    ) STRICT;
  `)
  db2.prepare(`
    INSERT INTO monsterft_meta_apply (id, seq, entry_hash, local_digest)
    VALUES (1, -1, NULL, NULL)
  `).run()
}

function createMeta(db1, generation) {
  if (!util.isSeed(generation)) {
    throw new Err.ErrorWithCode('generation must be a nonzero 16-byte Buffer', Err.MONSTER_ILLEGAL)
  }
  db1.exec(`
    CREATE TABLE monsterft_meta (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      generation BLOB NOT NULL CHECK (length(generation) = 16),
      rev INTEGER NOT NULL CHECK (rev >= 0),
      applied_seq INTEGER NOT NULL,
      applied_entry_hash BLOB,
      receipt_seq INTEGER NOT NULL,
      receipt_entry_hash BLOB,
      repair_state INTEGER NOT NULL CHECK (repair_state IN (${Err.REPAIR_NONE}, ${Err.REPAIR_NO_QUORUM}, ${Err.REPAIR_OUTSIDE}, ${Err.REPAIR_NO_REPL})),
      pending_cmd_seq INTEGER,
      pending_local_digest BLOB,
      applied_local_digest BLOB,
      scrub_next_page INTEGER NOT NULL CHECK (scrub_next_page BETWEEN 1 AND 4294967294),
      scrub_cycle_end INTEGER NOT NULL CHECK (scrub_cycle_end BETWEEN 0 AND 4294967294),
      scrub_cmd_count INTEGER NOT NULL CHECK (scrub_cmd_count >= 0),
      scrub_page_count INTEGER NOT NULL CHECK (scrub_page_count BETWEEN 0 AND 4294967294),
      row_hash BLOB NOT NULL CHECK (length(row_hash) = ${util.HASH_BYTES}),
      CHECK (
        (applied_seq = -1 AND applied_entry_hash IS NULL AND
         receipt_seq = -1 AND receipt_entry_hash IS NULL AND
         applied_local_digest IS NULL) OR
        (applied_seq >= 0 AND applied_entry_hash IS NOT NULL AND
         length(applied_entry_hash) = ${util.HASH_BYTES} AND
         receipt_seq >= 0 AND receipt_seq <= applied_seq AND
         receipt_entry_hash IS NOT NULL AND length(receipt_entry_hash) = ${util.HASH_BYTES} AND
         applied_local_digest IS NOT NULL AND
         length(applied_local_digest) = ${util.HASH_BYTES})
      ),
      CHECK ((pending_cmd_seq IS NULL AND pending_local_digest IS NULL) OR
             (pending_cmd_seq >= 0 AND pending_cmd_seq <= applied_seq AND
              receipt_seq <= pending_cmd_seq AND
              pending_local_digest IS NOT NULL AND length(pending_local_digest) = ${util.HASH_BYTES})),
      CHECK ((scrub_cycle_end = 0 AND scrub_next_page = 1) OR
             (scrub_cycle_end > 0 AND scrub_next_page <= scrub_cycle_end))
    ) STRICT;
  `)
  const initRow = {
    generation,
    rev: 0n,
    applied_seq: -1n,
    applied_entry_hash: null,
    receipt_seq: -1n,
    receipt_entry_hash: null,
    repair_state: BigInt(Err.REPAIR_NONE),
    pending_cmd_seq: null,
    pending_local_digest: null,
    applied_local_digest: null,
    scrub_next_page: 1n,
    scrub_cycle_end: 0n,
    scrub_cmd_count: 0n,
    scrub_page_count: 0n,
  }
  const rowHash = computeMetaHash(initRow)
  db1.prepare(`
    INSERT INTO monsterft_meta
      (id, generation, rev, applied_seq, applied_entry_hash, receipt_seq, receipt_entry_hash,
       repair_state, pending_cmd_seq, pending_local_digest, applied_local_digest, scrub_next_page,
       scrub_cycle_end, scrub_cmd_count, scrub_page_count, row_hash)
    VALUES (1, ?, 0, -1, NULL, -1, NULL, ${Err.REPAIR_NONE}, NULL, NULL, NULL, 1, 0, 0, 0, ?)
  `).run(generation, rowHash)
}

function readApply(db2) {
  readGeneration(db2)
  const table = db2.prepare(`
    SELECT type FROM sqlite_schema WHERE name = 'monsterft_meta_apply'
  `).get()
  if (table?.type !== 'table') { corrupt('apply meta table is missing') }
  const rows = db2.prepare(`
    SELECT id, seq, entry_hash, local_digest FROM monsterft_meta_apply
  `).all()
  if (rows.length !== 1 || rows[0].id !== 1n) {
    corrupt('apply meta row is missing or not singleton')
  }
  const { id, ...receipt } = rows[0]
  return validateReceipt(receipt)
}

function readMetaRaw(db1) {
  const table = db1.prepare(`
    SELECT type FROM sqlite_schema WHERE name = 'monsterft_meta'
  `).get()
  if (table?.type !== 'table') { corrupt('meta table is missing') }
  const rows = db1.prepare(`
    SELECT id, generation, rev, applied_seq, applied_entry_hash, receipt_seq, receipt_entry_hash,
           repair_state, pending_cmd_seq, pending_local_digest, applied_local_digest, scrub_next_page,
           scrub_cycle_end, scrub_cmd_count, scrub_page_count, row_hash
    FROM monsterft_meta
  `).all()
  if (rows.length !== 1 || rows[0].id !== 1n) {
    corrupt('meta row is missing or not singleton')
  }
  const schema = rows[0].applied_seq === -1n ? initialMetaSchema : appliedMetaSchema
  util.validate(schema, rows[0], 'DB1 meta', Err.MONSTER_CORRUPT)
  const meta = rows[0]
  if (!computeMetaHash(meta).equals(asBuffer(meta.row_hash))) {
    corrupt('meta row_hash mismatch')
  }
  if (meta.applied_seq >= 0n && meta.receipt_seq > meta.applied_seq) {
    corrupt('receipt sequence exceeds applied sequence')
  }
  const pending = meta.pending_cmd_seq
  if ((pending === null) !== (meta.pending_local_digest === null)) {
    corrupt('pending command metadata is incomplete')
  }
  if (pending !== null && (pending > meta.applied_seq || meta.receipt_seq > pending)) {
    corrupt('pending command sequence is corrupt')
  }
  if ((meta.scrub_cycle_end === 0n && meta.scrub_next_page !== 1n) ||
      (meta.scrub_cycle_end > 0n && meta.scrub_next_page > meta.scrub_cycle_end)) {
    corrupt('scrub progress is corrupt')
  }
  return meta
}

function readMeta(db1) {
  const { id, generation, row_hash, ...meta } = readMetaRaw(db1)
  return meta
}

function writeMetaRow(db1, row) {
  const rowHash = computeMetaHash(row)
  const result = db1.prepare(`
    UPDATE monsterft_meta
    SET generation = ?, rev = ?, applied_seq = ?, applied_entry_hash = ?,
        receipt_seq = ?, receipt_entry_hash = ?,
        repair_state = ?, pending_cmd_seq = ?, pending_local_digest = ?, applied_local_digest = ?,
        scrub_next_page = ?, scrub_cycle_end = ?, scrub_cmd_count = ?, scrub_page_count = ?,
        row_hash = ?
    WHERE id = 1
  `).run(
    row.generation, row.rev, row.applied_seq, row.applied_entry_hash,
    row.receipt_seq, row.receipt_entry_hash,
    row.repair_state, row.pending_cmd_seq, row.pending_local_digest, row.applied_local_digest,
    row.scrub_next_page, row.scrub_cycle_end, row.scrub_cmd_count, row.scrub_page_count,
    rowHash,
  )
  if (result.changes !== 1n) {
    throw new Err.ErrorWithCode('update count not one', Err.SQLITE_ERROR)
  }
  return rowHash
}

function updateMeta(db1, patch) {
  const current = readMetaRaw(db1)
  const next = { ...current, ...patch }
  return writeMetaRow(db1, next)
}

function bumpRev(db1) {
  const current = readMetaRaw(db1)
  return writeMetaRow(db1, { ...current, rev: current.rev + 1n })
}

function copyApplyInto(db1, receipt, bump = false) {
  validateReceipt(receipt)
  if (receipt.seq < 0n) {
    corrupt('apply receipt sequence is corrupt')
  }
  try {
    const current = readMetaRaw(db1)
    const okRepair = current.repair_state === BigInt(Err.REPAIR_NONE) ||
      current.repair_state === BigInt(Err.REPAIR_NO_REPL)
    if (current.applied_seq !== receipt.seq - 1n || current.pending_cmd_seq !== null || !okRepair) {
      throw new Err.ErrorWithCode('update count not one', Err.SQLITE_ERROR)
    }
    writeMetaRow(db1, {
      ...current,
      rev: bump ? current.rev + 1n : current.rev,
      applied_seq: receipt.seq,
      applied_entry_hash: receipt.entry_hash,
      receipt_seq: receipt.seq,
      receipt_entry_hash: receipt.entry_hash,
      pending_cmd_seq: receipt.seq === 0n ? null : receipt.seq,
      pending_local_digest: receipt.seq === 0n ? null : receipt.local_digest,
      applied_local_digest: receipt.local_digest,
    })
  } catch (err) {
    throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB1 copy apply ')
  }
}

function recordStagedApply(db1, receipt) {
  validateReceipt(receipt)
  if (receipt.seq <= 0n) {
    corrupt('staged apply receipt sequence is corrupt')
  }
  try {
    const current = readMetaRaw(db1)
    const okRepair = current.repair_state === BigInt(Err.REPAIR_NONE) ||
      current.repair_state === BigInt(Err.REPAIR_NO_REPL)
    if (current.applied_seq !== receipt.seq - 1n || current.pending_cmd_seq !== null || !okRepair) {
      throw new Err.ErrorWithCode('update count not one', Err.SQLITE_ERROR)
    }
    writeMetaRow(db1, {
      ...current,
      applied_seq: receipt.seq,
      applied_entry_hash: receipt.entry_hash,
      pending_cmd_seq: receipt.seq,
      pending_local_digest: receipt.local_digest,
    })
  } catch (err) {
    throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB1 record staged apply ')
  }
}

function commitApplyReceipt(db1, receipt, bump = false) {
  validateReceipt(receipt)
  if (receipt.seq <= 0n) {
    corrupt('committed apply receipt sequence is corrupt')
  }
  try {
    const current = readMetaRaw(db1)
    const okRepair = current.repair_state === BigInt(Err.REPAIR_NONE) ||
      current.repair_state === BigInt(Err.REPAIR_NO_REPL)
    if (current.pending_cmd_seq !== receipt.seq || current.receipt_seq >= receipt.seq || !okRepair) {
      throw new Err.ErrorWithCode('update count not one', Err.SQLITE_ERROR)
    }
    writeMetaRow(db1, {
      ...current,
      rev: bump ? current.rev + 1n : current.rev,
      receipt_seq: receipt.seq,
      receipt_entry_hash: receipt.entry_hash,
      applied_local_digest: receipt.local_digest,
    })
  } catch (err) {
    throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB1 commit apply receipt ')
  }
}

function reconcileReceipt(db1, receipt) {
  validateReceipt(receipt)
  const meta = readMeta(db1)
  if (meta.applied_seq >= 0n) {
    verifyEntry(db1, meta.applied_seq, meta.applied_entry_hash)
  }
  if (receipt.seq > meta.applied_seq) {
    if (receipt.seq !== meta.applied_seq + 1n) {
      corrupt('apply receipt is more than one entry ahead of DB1 checkpoint')
    }
    if (meta.pending_cmd_seq !== null) {
      corrupt('apply receipt is ahead of DB1 checkpoint while a CMD is pending')
    }
    // Cancellation can fence DB1 while an already-dispatched Apply commits DB2.
    // Import that receipt without changing the durable repair reason.
    if (meta.repair_state !== BigInt(Err.REPAIR_NONE) && meta.repair_state !== BigInt(Err.REPAIR_NO_REPL)) {
      corrupt('apply receipt is ahead of DB1 checkpoint while a repair fence is set')
    }
    verifyEntry(db1, receipt.seq, receipt.entry_hash, 'apply')
    copyApplyInto(db1, receipt, true)
    return readMeta(db1)
  }
  if (receipt.seq === -1n) {
    if (meta.applied_seq !== -1n) {
      corrupt('apply receipt seq is -1 but DB1 applied_seq is not')
    }
    return meta
  }
  // Crash B: DB2 committed the pending CMD before DB1 imported the committed receipt.
  if (meta.pending_cmd_seq !== null &&
      receipt.seq === meta.pending_cmd_seq &&
      receipt.seq > meta.receipt_seq) {
    if (meta.repair_state !== BigInt(Err.REPAIR_NONE) && meta.repair_state !== BigInt(Err.REPAIR_NO_REPL)) {
      corrupt('apply receipt is ahead of DB1 receipt while a repair fence is set')
    }
    if (!asBuffer(meta.pending_local_digest).equals(asBuffer(receipt.local_digest))) {
      corrupt('apply local digest does not match pending CMD digest')
    }
    verifyEntry(db1, receipt.seq, receipt.entry_hash, 'apply')
    commitApplyReceipt(db1, receipt, true)
    return readMeta(db1)
  }
  if (receipt.seq !== meta.receipt_seq) {
    corrupt('apply receipt sequence does not match')
  }
  if (!asBuffer(meta.receipt_entry_hash).equals(asBuffer(receipt.entry_hash))) {
    corrupt('apply receipt entry hash does not match')
  }
  if (!asBuffer(meta.applied_local_digest).equals(asBuffer(receipt.local_digest))) {
    corrupt('apply local digest does not match')
  }
  if (meta.pending_cmd_seq !== null) {
    if (receipt.seq > meta.pending_cmd_seq) {
      corrupt('pending command seq does not match apply receipt')
    }
    if (receipt.seq === meta.pending_cmd_seq) {
      if (!asBuffer(meta.pending_local_digest).equals(asBuffer(receipt.local_digest))) {
        corrupt('pending command digest does not match apply receipt')
      }
    } else {
      // Crash A: DB2 rolled back while pending CMD awaited SYNC; ensure log entry exists for replay.
      const row = db1.prepare('SELECT seq, term, prev_hash, entry, entry_hash FROM raft_log WHERE seq = ?').get(meta.pending_cmd_seq)
      if (row === undefined) { corrupt('pending command log entry not found') }
      util.validate(util.logSchemas.row, row, 'stored log', Err.LOG_CORRUPT)
      const prevHash = asBuffer(row.prev_hash)
      const entry = asBuffer(row.entry)
      const storedHash = asBuffer(row.entry_hash)
      if (row.seq === 0n && !prevHash.equals(util.ZERO_HASH)) {
        throw new Err.ErrorWithCode('stored genesis prev_hash must be zero', Err.LOG_CORRUPT)
      }
      if (!entryHash(row.seq, row.term, prevHash, entry).equals(storedHash)) {
        throw new Err.ErrorWithCode(`stored log hash mismatch at seq ${row.seq}`, Err.LOG_CORRUPT)
      }
    }
  }
  const first = db1.prepare('SELECT seq FROM raft_log ORDER BY seq LIMIT 1').get()
  util.validate(util.schemas.nonnegativeSeq, first?.seq, 'stored log begin', Err.LOG_CORRUPT)
  if (receipt.seq >= first.seq) {
    verifyEntry(db1, receipt.seq, receipt.entry_hash, 'apply')
  }
  return meta
}

function reconcile(db1, db2) {
  return reconcileReceipt(db1, readApply(db2))
}

export {
  claimGeneration, checkGeneration, computeMetaHash,
  readMeta, readMetaRaw, writeMetaRow, updateMeta, bumpRev,
  readApply, verifyEntry, copyApplyInto, recordStagedApply, commitApplyReceipt,
  createMeta, createApply, validateReceipt, reconcileReceipt, reconcile,
}
