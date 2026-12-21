import sodium from 'libsodium-wrappers'
import * as Err from './error.js'
import * as wire from './wire.js'
import {
  HASH_BYTES,
  asBuffer,
  hash,
  isHash,
  isNonNegSeq,
  isSeq,
  isView,
} from './util.js'

await sodium.ready

const PUBLIC_KEY_BYTES = sodium.crypto_sign_PUBLICKEYBYTES // 32
const SECRET_KEY_BYTES = sodium.crypto_sign_SECRETKEYBYTES // 64
const SEED_BYTES = sodium.crypto_sign_SEEDBYTES // 32
const SIGNATURE_BYTES = sodium.crypto_sign_BYTES // 64

const DOMAIN_PREFIX = 'monsterft:bft:v1:'
const ENTRY_DOMAIN = Buffer.from('monsterft:entry:v1\0')
const CMD_DIGEST_DOMAIN = Buffer.from('monsterft:cmd:v1\0')

function generateKeyPair(seed = null) {
  let kp
  if (seed !== null) {
    const buf = asBuffer(seed)
    if (!buf || buf.length !== SEED_BYTES) {
      throw new Err.ErrorWithCode(`seed must be ${SEED_BYTES} bytes`, Err.ARGUMENT_ILLEGAL)
    }
    kp = sodium.crypto_sign_seed_keypair(buf)
  } else {
    kp = sodium.crypto_sign_keypair()
  }
  return {
    publicKey: Buffer.from(kp.publicKey),
    secretKey: Buffer.from(kp.privateKey),
  }
}

function publicKeyFromSecret(secretKey) {
  const sk = asBuffer(secretKey)
  if (!sk || sk.length !== SECRET_KEY_BYTES) {
    throw new Err.ErrorWithCode(`secretKey must be ${SECRET_KEY_BYTES} bytes`, Err.ARGUMENT_ILLEGAL)
  }
  const kp = sodium.crypto_sign_seed_keypair(sk.subarray(0, SEED_BYTES))
  const pk = Buffer.from(kp.publicKey)
  if (!pk.equals(sk.subarray(SEED_BYTES, SECRET_KEY_BYTES))) {
    throw new Err.ErrorWithCode('secretKey public suffix does not match seed', Err.ARGUMENT_ILLEGAL)
  }
  return pk
}

function normalizePeers(peers) {
  const entries = peers instanceof Map
    ? [...peers.entries()]
    : (peers && typeof peers === 'object' && !Array.isArray(peers) ? Object.entries(peers) : null)
  if (!entries) {
    throw new Err.ErrorWithCode('peers must be an object or Map of nodeId -> publicKey', Err.ARGUMENT_ILLEGAL)
  }
  const pubKeys = new Map()
  for (const [id, key] of entries) {
    if (typeof id !== 'string' || id.length === 0) {
      throw new Err.ErrorWithCode('peer id must be a non-empty string', Err.ARGUMENT_ILLEGAL)
    }
    const buf = asBuffer(key)
    if (!buf || buf.length !== PUBLIC_KEY_BYTES) {
      throw new Err.ErrorWithCode(`peer ${id} public key must be ${PUBLIC_KEY_BYTES} bytes`, Err.ARGUMENT_ILLEGAL)
    }
    if (pubKeys.has(id)) {
      throw new Err.ErrorWithCode(`duplicate peer id: ${id}`, Err.ARGUMENT_ILLEGAL)
    }
    pubKeys.set(id, Buffer.from(buf))
  }
  const nodes = [...pubKeys.keys()].sort()
  if (nodes.length < 4) {
    throw new Err.ErrorWithCode('BFT cluster requires at least 4 peers', Err.ARGUMENT_ILLEGAL)
  }
  return { nodes, pubKeys }
}

function entryHash(seq, entryView, prevHash, prevDigest, entry) {
  const body = wire.encodePayload([
    seq,
    entryView,
    asBuffer(prevHash),
    asBuffer(prevDigest),
    asBuffer(entry),
  ])
  return hash(Buffer.concat([ENTRY_DOMAIN, body]))
}

function digestOutcomes(outcomesWire) {
  return hash(wire.encodePayload(outcomesWire))
}

function digestCmd(entryView, seq, hashOfEntry, patchsetHash, outcomesHash) {
  const body = wire.encodePayload([
    entryView,
    seq,
    asBuffer(hashOfEntry),
    asBuffer(patchsetHash),
    asBuffer(outcomesHash),
  ])
  return hash(Buffer.concat([CMD_DIGEST_DOMAIN, body]))
}

function preimage(tag, fields) {
  return Buffer.concat([
    Buffer.from(`${DOMAIN_PREFIX}${tag}\0`),
    wire.encodePayload(fields),
  ])
}

function signPayload(tag, fields, secretKey) {
  const sk = asBuffer(secretKey)
  if (!sk || sk.length !== SECRET_KEY_BYTES) {
    throw new Err.ErrorWithCode('invalid secretKey', Err.ARGUMENT_ILLEGAL)
  }
  return Buffer.from(sodium.crypto_sign_detached(preimage(tag, fields), sk))
}

function verifyPayload(tag, fields, sig, publicKey) {
  const s = asBuffer(sig)
  const pk = asBuffer(publicKey)
  if (!s || s.length !== SIGNATURE_BYTES || !pk || pk.length !== PUBLIC_KEY_BYTES) {
    return false
  }
  try {
    return sodium.crypto_sign_verify_detached(s, preimage(tag, fields), pk)
  } catch {
    return false
  }
}

function sortSignatures(sigMap) {
  return [...sigMap.entries()]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([id, sig]) => [id, Buffer.from(asBuffer(sig))])
}

function verifySignatureList(tag, fields, signatures, pubKeys, threshold) {
  if (!Array.isArray(signatures) || signatures.length < threshold) { return false }
  const msg = preimage(tag, fields)
  const seen = new Set()
  let prevId = null
  for (const item of signatures) {
    if (!Array.isArray(item) || item.length !== 2) { return false }
    const [id, rawSig] = item
    if (typeof id !== 'string' || seen.has(id)) { return false }
    if (prevId !== null && id < prevId) { return false }
    const pk = pubKeys.get(id)
    if (!pk) { return false }
    const sig = asBuffer(rawSig)
    if (!sig || sig.length !== SIGNATURE_BYTES) { return false }
    let ok = false
    try {
      ok = sodium.crypto_sign_verify_detached(sig, msg, pk)
    } catch {
      ok = false
    }
    if (!ok) { return false }
    seen.add(id)
    prevId = id
  }
  return true
}

function qcRankCompare(a, b) {
  if (a === null && b === null) { return 0 }
  if (a === null) { return -1 }
  if (b === null) { return 1 }
  if (a.view !== b.view) { return a.view < b.view ? -1 : 1 }
  if (a.seq !== b.seq) { return a.seq < b.seq ? -1 : 1 }
  return 0
}

function highQcRef(qc) {
  if (qc === null || qc === undefined) { return null }
  return [qc.view, qc.seq, asBuffer(qc.entryHash)]
}

function validHighQcRef(ref) {
  if (ref === null) { return true }
  return Array.isArray(ref) && ref.length === 3 &&
    isView(ref[0]) && isNonNegSeq(ref[1]) && isHash(ref[2])
}

function signPrepareVote(view, seq, prevHash, prevDigest, hashOfEntry, secretKey) {
  return signPayload('prepare', [
    view, seq, asBuffer(prevHash), asBuffer(prevDigest), asBuffer(hashOfEntry),
  ], secretKey)
}

function verifyPrepareVote(view, seq, prevHash, prevDigest, hashOfEntry, sig, publicKey) {
  if (!isView(view) || !isNonNegSeq(seq) || !isHash(prevHash) ||
      !isHash(prevDigest) || !isHash(hashOfEntry)) { return false }
  return verifyPayload('prepare', [
    view, seq, asBuffer(prevHash), asBuffer(prevDigest), asBuffer(hashOfEntry),
  ], sig, publicKey)
}

function buildPrepareQc(view, seq, prevHash, prevDigest, hashOfEntry, sigMap) {
  return {
    kind: 'prepare',
    view,
    seq,
    prevHash: Buffer.from(asBuffer(prevHash)),
    prevDigest: Buffer.from(asBuffer(prevDigest)),
    entryHash: Buffer.from(asBuffer(hashOfEntry)),
    signatures: sortSignatures(sigMap),
  }
}

function verifyPrepareQc(qc, pubKeys, quorum) {
  if (!qc || typeof qc !== 'object' || qc.kind !== 'prepare') { return false }
  if (!isView(qc.view) || !isNonNegSeq(qc.seq) || !isHash(qc.prevHash) ||
      !isHash(qc.prevDigest) || !isHash(qc.entryHash)) { return false }
  return verifySignatureList('prepare', [
    qc.view, qc.seq, asBuffer(qc.prevHash), asBuffer(qc.prevDigest), asBuffer(qc.entryHash),
  ], qc.signatures, pubKeys, quorum)
}

function signSyncVote(view, seq, hashOfEntry, localDigest, secretKey) {
  return signPayload('sync', [
    view, seq, asBuffer(hashOfEntry), localDigest === null ? null : asBuffer(localDigest),
  ], secretKey)
}

function verifySyncVote(view, seq, hashOfEntry, localDigest, sig, publicKey) {
  if (!isView(view) || !isNonNegSeq(seq) || !isHash(hashOfEntry)) { return false }
  if (localDigest !== null && !isHash(localDigest)) { return false }
  return verifyPayload('sync', [
    view, seq, asBuffer(hashOfEntry), localDigest === null ? null : asBuffer(localDigest),
  ], sig, publicKey)
}

function buildSyncQc(view, seq, hashOfEntry, localDigest, sigMap) {
  return {
    kind: 'sync',
    view,
    seq,
    entryHash: Buffer.from(asBuffer(hashOfEntry)),
    localDigest: localDigest === null ? null : Buffer.from(asBuffer(localDigest)),
    signatures: sortSignatures(sigMap),
  }
}

function verifySyncQc(qc, pubKeys, quorum) {
  if (!qc || typeof qc !== 'object' || qc.kind !== 'sync') { return false }
  if (!isView(qc.view) || !isNonNegSeq(qc.seq) || !isHash(qc.entryHash)) { return false }
  if (qc.localDigest !== null && !isHash(qc.localDigest)) { return false }
  return verifySignatureList('sync', [
    qc.view, qc.seq, asBuffer(qc.entryHash),
    qc.localDigest === null ? null : asBuffer(qc.localDigest),
  ], qc.signatures, pubKeys, quorum)
}

function verifyNoQuorumProof(proof, pubKeys, quorum) {
  if (!proof || typeof proof !== 'object' || proof.kind !== 'no_quorum') { return false }
  if (!isView(proof.view) || !isNonNegSeq(proof.seq) || !isHash(proof.entryHash)) { return false }
  if (!Array.isArray(proof.votes)) { return false }
  const n = pubKeys.size
  const requiredConflicts = n - quorum + 1
  if (proof.votes.length < requiredConflicts) { return false }
  const seen = new Set()
  const counts = new Map()
  for (const vote of proof.votes) {
    if (!Array.isArray(vote) || vote.length !== 3) { return false }
    const [id, digest, sig] = vote
    if (typeof id !== 'string' || seen.has(id) || !isHash(digest)) { return false }
    const pk = pubKeys.get(id)
    if (!pk) { return false }
    if (!verifySyncVote(proof.view, proof.seq, proof.entryHash, digest, sig, pk)) { return false }
    seen.add(id)
    const key = asBuffer(digest).toString('hex')
    counts.set(key, (counts.get(key) ?? 0) + 1)
  }
  // For EVERY candidate digest d, there must be at least (N - Q + 1) valid voters
  // who signed a digest != d, making quorum Q for d mathematically impossible even
  // if all remaining unvoted nodes voted for d.
  const total = seen.size
  const largest = Math.max(0, ...counts.values())
  return total - largest >= requiredConflicts
}

function signTimeoutVote(view, highQc, secretKey) {
  return signPayload('timeout', [view, highQcRef(highQc)], secretKey)
}

function verifyTimeoutVote(view, ref, sig, publicKey) {
  if (!isView(view) || !validHighQcRef(ref)) { return false }
  return verifyPayload('timeout', [view, ref], sig, publicKey)
}

function buildTimeoutQc(view, voteEntries, highestQc) {
  const votes = [...voteEntries]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([id, ref, sig]) => [
      id,
      ref === null ? null : [ref[0], ref[1], Buffer.from(asBuffer(ref[2]))],
      Buffer.from(asBuffer(sig)),
    ])
  return {
    kind: 'timeout',
    view,
    highQc: highestQc ?? null,
    votes,
  }
}

function verifyTimeoutQc(tqc, pubKeys, quorum) {
  if (!tqc || typeof tqc !== 'object' || tqc.kind !== 'timeout') { return false }
  if (!isView(tqc.view) || !Array.isArray(tqc.votes) || tqc.votes.length < quorum) { return false }
  const seen = new Set()
  let prevId = null
  let maxRef = null
  for (const item of tqc.votes) {
    if (!Array.isArray(item) || item.length !== 3) { return false }
    const [id, ref, sig] = item
    if (typeof id !== 'string' || seen.has(id)) { return false }
    if (prevId !== null && id < prevId) { return false }
    const pk = pubKeys.get(id)
    if (!pk || !validHighQcRef(ref)) { return false }
    if (ref !== null && ref[0] > tqc.view) { return false }
    if (!verifyTimeoutVote(tqc.view, ref, sig, pk)) { return false }
    seen.add(id)
    prevId = id
    if (ref !== null) {
      if (maxRef === null || ref[0] > maxRef[0] || (ref[0] === maxRef[0] && ref[1] > maxRef[1])) {
        maxRef = ref
      }
    }
  }
  if (maxRef === null) {
    return tqc.highQc === null
  }
  if (!tqc.highQc || !verifyPrepareQc(tqc.highQc, pubKeys, quorum)) { return false }
  if (tqc.highQc.view > tqc.view) { return false }
  // Attached highQc must be >= maxRef reported by any voter in the TimeoutQC.
  if (tqc.highQc.view < maxRef[0]) { return false }
  if (tqc.highQc.view === maxRef[0] && tqc.highQc.seq < maxRef[1]) { return false }
  if (tqc.highQc.view === maxRef[0] && tqc.highQc.seq === maxRef[1] &&
      !asBuffer(tqc.highQc.entryHash).equals(asBuffer(maxRef[2]))) {
    return false
  }
  return true
}

function outcomesToCanonicalWire(outcomes) {
  if (!Array.isArray(outcomes)) { return null }
  const wireOutcomes = []
  for (const item of outcomes) {
    if (Array.isArray(item)) {
      if (item.length === 2 && item[0] === 0) {
        wireOutcomes.push([0, item[1]])
      } else if ((item.length === 4 || item.length === 5) && item[0] === 1 &&
          typeof item[1] === 'string' &&
          (item[2] === null || Number.isSafeInteger(item[2])) &&
          (item[3] === null || Number.isSafeInteger(item[3]))) {
        wireOutcomes.push([1, item[1], item[2], item[3]])
      } else {
        return null
      }
    } else if (item && typeof item === 'object') {
      if (item.status === 'fulfilled') {
        wireOutcomes.push([0, item.value])
      } else if (item.status === 'rejected') {
        const r = item.reason
        const msg = r?.message ?? String(r)
        const code = Number.isSafeInteger(r?.code) ? r.code : null
        const sqlCode = Number.isSafeInteger(r?.sqlCode) ? r.sqlCode : null
        wireOutcomes.push([1, msg, code, sqlCode])
      } else {
        return null
      }
    } else {
      return null
    }
  }
  return wireOutcomes
}

function verifyClientSyncQc(peers, quorum, cmdSeq, entryView, entryHashBuf, patchsetHash, outcomesWire, syncQc) {
  const { nodes, pubKeys } = normalizePeers(peers)
  const q = quorum ?? (nodes.length - Math.floor((nodes.length - 1) / 3))
  if (!verifySyncQc(syncQc, pubKeys, q)) { return false }
  if (syncQc.seq !== cmdSeq) { return false }
  if (!asBuffer(syncQc.entryHash).equals(asBuffer(entryHashBuf))) { return false }
  const outHash = digestOutcomes(outcomesWire)
  const expected = digestCmd(entryView, cmdSeq, entryHashBuf, patchsetHash, outHash)
  return syncQc.localDigest !== null && asBuffer(syncQc.localDigest).equals(expected)
}

function verifyClientReceipt(peers, quorum, cmdSeq, outcomes, syncQc) {
  try {
    if (!syncQc || typeof syncQc !== 'object') { return false }
    if (!isNonNegSeq(cmdSeq) || !isView(syncQc.entryView) || !isHash(syncQc.patchsetHash)) {
      return false
    }
    const { nodes, pubKeys } = normalizePeers(peers)
    const q = quorum ?? (nodes.length - Math.floor((nodes.length - 1) / 3))
    if (!verifySyncQc(syncQc, pubKeys, q)) { return false }
    if (syncQc.seq !== cmdSeq) { return false }
    const canonical = outcomesToCanonicalWire(outcomes)
    if (canonical === null) { return false }
    const outHash = digestOutcomes(canonical)
    const expected = digestCmd(syncQc.entryView, cmdSeq, syncQc.entryHash, syncQc.patchsetHash, outHash)
    return syncQc.localDigest !== null && asBuffer(syncQc.localDigest).equals(expected)
  } catch {
    return false
  }
}

function signPropose(view, seq, entryView, prevHash, prevDigest, hashOfEntry, secretKey) {
  return signPayload('propose', [
    view, seq, entryView, asBuffer(prevHash), asBuffer(prevDigest), asBuffer(hashOfEntry),
  ], secretKey)
}

function verifyPropose(view, seq, entryView, prevHash, prevDigest, hashOfEntry, sig, publicKey) {
  if (!isView(view) || !isNonNegSeq(seq) || !isView(entryView) ||
      !isHash(prevHash) || !isHash(prevDigest) || !isHash(hashOfEntry)) { return false }
  return verifyPayload('propose', [
    view, seq, entryView, asBuffer(prevHash), asBuffer(prevDigest), asBuffer(hashOfEntry),
  ], sig, publicKey)
}

function signHeartbeat(view, commitSeq, commitHash, secretKey) {
  return signPayload('heartbeat', [
    view, commitSeq, commitHash === null ? null : asBuffer(commitHash),
  ], secretKey)
}

function verifyHeartbeat(view, commitSeq, commitHash, sig, publicKey) {
  if (!isView(view) || !isSeq(commitSeq)) { return false }
  if (commitHash !== null && !isHash(commitHash)) { return false }
  return verifyPayload('heartbeat', [
    view, commitSeq, commitHash === null ? null : asBuffer(commitHash),
  ], sig, publicKey)
}

// --- Layer 3: Repair Cryptographic Signatures & ManifestQC ---
function sessionFields(session) {
  return [
    session.target,
    session.attempt,
    session.leader,
    session.view,
    session.seq ?? null,
    session.hash ? asBuffer(session.hash) : null,
  ]
}

function signRepairRequest(view, attempt, repairPages, secretKey) {
  return signPayload('repair_request', [view, attempt, repairPages], secretKey)
}

function verifyRepairRequest(view, attempt, repairPages, sig, publicKey) {
  if (!isView(view) || typeof attempt !== 'string' || !Number.isSafeInteger(repairPages) || repairPages < 1) {
    return false
  }
  return verifyPayload('repair_request', [view, attempt, repairPages], sig, publicKey)
}

function repairReportFields(session, receipt, db1Info, db1Digest, db2Info, db2GroupHashes) {
  return [
    sessionFields(session),
    [receipt.seq, asBuffer(receipt.entryHash), asBuffer(receipt.localDigest)],
    [db1Info.pageSize, db1Info.pageCount, db1Info.autoVacuum],
    asBuffer(db1Digest),
    [db2Info.pageSize, db2Info.pageCount, db2Info.autoVacuum, db2Info.repairPages],
    asBuffer(db2GroupHashes),
  ]
}

function signRepairReport(session, receipt, db1Info, db1Digest, db2Info, db2GroupHashes, secretKey) {
  return signPayload(
    'repair_report',
    repairReportFields(session, receipt, db1Info, db1Digest, db2Info, db2GroupHashes),
    secretKey,
  )
}

function verifyRepairReport(session, receipt, db1Info, db1Digest, db2Info, db2GroupHashes, sig, publicKey) {
  if (!session || typeof session.target !== 'string' || typeof session.attempt !== 'string' ||
      typeof session.leader !== 'string' || !isView(session.view) ||
      !isNonNegSeq(session.seq) || !isHash(session.hash)) { return false }
  if (!receipt || !isNonNegSeq(receipt.seq) || !isHash(receipt.entryHash) || !isHash(receipt.localDigest)) {
    return false
  }
  if (!db1Info || !Number.isSafeInteger(db1Info.pageSize) || !Number.isSafeInteger(db1Info.pageCount) ||
      !Number.isSafeInteger(db1Info.autoVacuum) || !isHash(db1Digest)) { return false }
  if (!db2Info || !Number.isSafeInteger(db2Info.pageSize) || !Number.isSafeInteger(db2Info.pageCount) ||
      !Number.isSafeInteger(db2Info.autoVacuum) || !Number.isSafeInteger(db2Info.repairPages) ||
      db2Info.repairPages < 1) { return false }
  const hashes = asBuffer(db2GroupHashes)
  const expectedGroups = Math.ceil(db2Info.pageCount / db2Info.repairPages)
  if (!hashes || hashes.length !== expectedGroups * HASH_BYTES) { return false }
  return verifyPayload(
    'repair_report',
    repairReportFields(session, receipt, db1Info, db1Digest, db2Info, hashes),
    sig,
    publicKey,
  )
}

function signRepairReadDb1(session, start, count, secretKey) {
  return signPayload('repair_read_db1', [sessionFields(session), start, count], secretKey)
}

function verifyRepairReadDb1(session, start, count, sig, publicKey) {
  if (!Number.isSafeInteger(start) || start < 1 || !Number.isSafeInteger(count) || count < 1) { return false }
  return verifyPayload('repair_read_db1', [sessionFields(session), start, count], sig, publicKey)
}

function signRepairReadDb2(session, group, secretKey) {
  return signPayload('repair_read_db2', [sessionFields(session), group], secretKey)
}

function verifyRepairReadDb2(session, group, sig, publicKey) {
  if (!Number.isSafeInteger(group) || group < 0) { return false }
  return verifyPayload('repair_read_db2', [sessionFields(session), group], sig, publicKey)
}

function signRepairControl(tag, session, secretKey) {
  return signPayload(tag, sessionFields(session), secretKey)
}

function verifyRepairControl(tag, session, sig, publicKey) {
  if (!session || typeof session.target !== 'string' || typeof session.attempt !== 'string' ||
      typeof session.leader !== 'string' || !isView(session.view)) { return false }
  return verifyPayload(tag, sessionFields(session), sig, publicKey)
}

function verifyRepairManifestQc(manifestQc, session, boundarySyncQc, pubKeys, quorum) {
  if (!manifestQc || !Array.isArray(manifestQc.reports)) { return null }
  if (!verifySyncQc(boundarySyncQc, pubKeys, quorum)) { return null }
  if (boundarySyncQc.seq !== session.seq || !asBuffer(boundarySyncQc.entryHash).equals(asBuffer(session.hash))) {
    return null
  }
  const required = pubKeys.size - quorum + 1 // f + 1 honest threshold
  if (manifestQc.reports.length < required) { return null }

  const seen = new Set()
  const valid = []
  for (const r of manifestQc.reports) {
    if (!r || typeof r.from !== 'string' || r.from === session.target || seen.has(r.from)) { continue }
    const pk = pubKeys.get(r.from)
    if (!pk) { continue }
    if (!verifyRepairReport(session, r.receipt, r.db1Info, r.db1Digest, r.db2Info, r.db2GroupHashes, r.sig, pk)) {
      continue
    }
    seen.add(r.from)
    valid.push({
      from: r.from,
      receipt: {
        seq: r.receipt.seq,
        entryHash: Buffer.from(asBuffer(r.receipt.entryHash)),
        localDigest: Buffer.from(asBuffer(r.receipt.localDigest)),
      },
      db1Info: { ...r.db1Info },
      db1Digest: Buffer.from(asBuffer(r.db1Digest)),
      db2Info: { ...r.db2Info },
      db2GroupHashes: Buffer.from(asBuffer(r.db2GroupHashes)),
    })
  }
  if (valid.length < required) { return null }

  // Group by (receipt, db1Info, db1Digest, db2Info) to find >= f+1 agreeing survivors!
  const ctxKey = (r) => wire.encodePayload([
    r.receipt.seq, r.receipt.entryHash, r.receipt.localDigest,
    r.db1Info.pageSize, r.db1Info.pageCount, r.db1Info.autoVacuum, r.db1Digest,
    r.db2Info.pageSize, r.db2Info.pageCount, r.db2Info.autoVacuum, r.db2Info.repairPages,
  ]).toString('hex')

  const byCtx = new Map()
  for (const r of valid) {
    const k = ctxKey(r)
    let list = byCtx.get(k)
    if (!list) { list = []; byCtx.set(k, list) }
    list.push(r)
  }
  let agreedCtx = null
  for (const list of byCtx.values()) {
    if (list.length >= required) { agreedCtx = list; break }
  }
  if (!agreedCtx) { return null }

  const ref = agreedCtx[0]
  const groupCount = Math.ceil(ref.db2Info.pageCount / ref.db2Info.repairPages)
  const agreedHashes = Buffer.allocUnsafe(groupCount * HASH_BYTES)
  const groupDonors = []

  // For each DB2 group, find >= f+1 agreeing signed reports (among valid reports with same DB2 context).
  const db2CtxKey = (r) => wire.encodePayload([
    r.receipt.seq, r.receipt.entryHash, r.receipt.localDigest,
    r.db2Info.pageSize, r.db2Info.pageCount, r.db2Info.autoVacuum, r.db2Info.repairPages,
  ]).toString('hex')
  const refDb2Key = db2CtxKey(ref)
  const db2Matching = valid.filter((r) => db2CtxKey(r) === refDb2Key)

  for (let g = 0; g < groupCount; g++) {
    const counts = new Map()
    for (const r of db2Matching) {
      const h = r.db2GroupHashes.subarray(g * HASH_BYTES, (g + 1) * HASH_BYTES)
      const hex = h.toString('hex')
      let entry = counts.get(hex)
      if (!entry) { entry = { hash: h, donors: [] }; counts.set(hex, entry) }
      entry.donors.push(r.from)
    }
    let winner = null
    for (const entry of counts.values()) {
      if (entry.donors.length >= required) { winner = entry; break }
    }
    if (!winner) { return null }
    winner.hash.copy(agreedHashes, g * HASH_BYTES)
    groupDonors.push(winner.donors.sort())
  }

  return {
    receipt: ref.receipt,
    db1: {
      ...ref.db1Info,
      digest: ref.db1Digest,
      donors: agreedCtx.map((r) => r.from).sort(),
    },
    db2: {
      ...ref.db2Info,
      hashes: agreedHashes,
      groupDonors,
    },
  }
}

export {
  PUBLIC_KEY_BYTES,
  SECRET_KEY_BYTES,
  SEED_BYTES,
  SIGNATURE_BYTES,
  HASH_BYTES,
  generateKeyPair,
  publicKeyFromSecret,
  normalizePeers,
  entryHash,
  digestOutcomes,
  digestCmd,
  preimage,
  signPayload,
  verifyPayload,
  sortSignatures,
  verifySignatureList,
  qcRankCompare,
  highQcRef,
  signPrepareVote,
  verifyPrepareVote,
  buildPrepareQc,
  verifyPrepareQc,
  signSyncVote,
  verifySyncVote,
  buildSyncQc,
  verifySyncQc,
  verifyNoQuorumProof,
  signTimeoutVote,
  verifyTimeoutVote,
  buildTimeoutQc,
  verifyTimeoutQc,
  outcomesToCanonicalWire,
  verifyClientSyncQc,
  verifyClientReceipt,
  signPropose,
  verifyPropose,
  signHeartbeat,
  verifyHeartbeat,
  signRepairRequest,
  verifyRepairRequest,
  signRepairReport,
  verifyRepairReport,
  signRepairReadDb1,
  verifyRepairReadDb1,
  signRepairReadDb2,
  verifyRepairReadDb2,
  signRepairControl,
  verifyRepairControl,
  verifyRepairManifestQc,
}
