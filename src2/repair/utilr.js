import * as Err from '../error.js'
import * as util from '../util.js'
import * as wire from '../wire.js'
import * as C from '../crypto.js'

const MAX_PAGE = 0xfffffffe

function normalizeScrubOptions(opts = {}) {
  const { scrubPages = 4_096, scrubIntervalCmd = 0, scrubIntervalMs = 4_000 } = opts
  if (scrubPages === 0) { return null }
  for (const [name, value] of Object.entries({ scrubPages, scrubIntervalCmd, scrubIntervalMs })) {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new Err.ErrorWithCode(`${name} must be a nonnegative safe integer`, Err.ARGUMENT_ILLEGAL)
    }
  }
  if (scrubPages > MAX_PAGE || (scrubIntervalCmd === 0 && scrubIntervalMs === 0)) {
    throw new Err.ErrorWithCode(
      'scrub requires scrubPages <= 4294967294 and at least one interval',
      Err.ARGUMENT_ILLEGAL,
    )
  }
  return {
    pages: scrubPages,
    intervalCmd: scrubIntervalCmd === 0 ? null : BigInt(scrubIntervalCmd),
    intervalMs: scrubIntervalMs === 0 ? null : scrubIntervalMs,
  }
}

function normalizeRepairOptions(opts = {}) {
  const repairPages = opts.repairPages ?? 1_024
  const repairTimeout = opts.repairTimeout ?? 3_600_000
  if (!Number.isSafeInteger(repairPages) || repairPages < 0 || repairPages > MAX_PAGE ||
      !Number.isSafeInteger(repairTimeout) || repairTimeout < 0 ||
      (repairPages === 0) !== (repairTimeout === 0)) {
    throw new Err.ErrorWithCode(
      'repairPages and repairTimeout must both be positive or both zero',
      Err.ARGUMENT_ILLEGAL,
    )
  }
  // F-08: Conservatively reject repairPages that cannot fit inside FT_MAX_FRAME_BYTES even at SQLite's 512 B minimum page_size.
  if (repairPages > 0 && repairPages * (512 + 64) + 4_096 > wire.maxFrameBytes() - 64) {
    throw new Err.ErrorWithCode('repairPages exceeds FT_MAX_FRAME_BYTES frame budget', Err.ARGUMENT_ILLEGAL)
  }
  return { repairPages, repairTimeout }
}

const isAttemptSession = (s) => Boolean(
  s && typeof s === 'object' &&
  typeof s.target === 'string' && typeof s.leader === 'string' &&
  util.isAttempt(s.attempt) && util.isView(s.view),
)

const attemptKey = (session) => JSON.stringify([
  session.target, session.attempt, session.leader, String(session.view),
])

const sameAttempt = (a, b) => Boolean(isAttemptSession(a) && isAttemptSession(b) && attemptKey(a) === attemptKey(b))

const sameSession = (a, b) => Boolean(
  sameAttempt(a, b) &&
  util.isNonNegSeq(a.seq) && a.seq === b.seq &&
  util.isHash(a.hash) && util.isHash(b.hash) &&
  util.asBuffer(a.hash).equals(util.asBuffer(b.hash)),
)

const hashCount = (hashes) => util.asBuffer(hashes).length / util.HASH_BYTES
const hashSlice = (hashes, index) => util.asBuffer(hashes).subarray(index * 16, (index + 1) * 16)
const hashEqualsAt = (left, right, index) => hashSlice(left, index).equals(hashSlice(right, index))

function isValidRepairBegin(entry, nodes, entryView, pubKeys = null, localRepairPages = null) {
  if (!entry || entry.type !== 'repair_begin') { return false }
  const s = entry.session
  if (!s || typeof s.target !== 'string' || typeof s.leader !== 'string' ||
      !util.isAttempt(s.attempt) || !util.isView(s.view) || s.view !== entryView) {
    return false
  }
  if (!nodes.includes(s.target) || !nodes.includes(s.leader) || s.target === s.leader) {
    return false
  }
  if (s.leader !== util.leaderOf(nodes, s.view)) {
    return false
  }
  if (!Number.isSafeInteger(entry.repairPages) || entry.repairPages < 1 || entry.repairPages > MAX_PAGE) {
    return false
  }
  if (localRepairPages !== null && (localRepairPages < 1 || entry.repairPages !== localRepairPages)) {
    return false
  }
  if (pubKeys !== null) {
    const pk = pubKeys.get(s.target)
    if (!pk || !C.verifyRepairRequest(s.view, s.attempt, entry.repairPages, entry.requestSig, pk, C.clusterId(pubKeys))) {
      return false
    }
  }
  return true
}

function isValidPageTupleList(pages, expectedStart, expectedCount, expectedPageSize) {
  if (!Array.isArray(pages) || pages.length !== expectedCount) { return false }
  for (let i = 0; i < expectedCount; i++) {
    const p = pages[i]
    if (!p || p.pgno !== expectedStart + i ||
        !Number.isInteger(p.type) || p.type < 0 || p.type > 3 ||
        !(p.canonical instanceof Uint8Array) || p.canonical.byteLength !== expectedPageSize) {
      return false
    }
  }
  return true
}

export {
  MAX_PAGE,
  normalizeScrubOptions,
  normalizeRepairOptions,
  isAttemptSession,
  attemptKey,
  sameAttempt,
  sameSession,
  hashCount,
  hashSlice,
  hashEqualsAt,
  isValidRepairBegin,
  isValidPageTupleList,
}
