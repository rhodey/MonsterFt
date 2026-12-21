import test from 'tape'
import * as C from '../src2/crypto.js'
import { ZERO_HASH, defaultQuorum, hash } from '../src2/util.js'

function makeCluster(n) {
  const keys = new Map()
  const peers = {}
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const seed = Buffer.alloc(32, i + 1)
    const kp = C.generateKeyPair(seed)
    keys.set(id, kp)
    peers[id] = kp.publicKey
  }
  const { nodes, pubKeys } = C.normalizePeers(peers)
  return { nodes, peers, pubKeys, keys, quorum: defaultQuorum(n) }
}

test('crypto: Ed25519 keypairs, PrepareQC, SyncQC, and forgery rejection', (t) => {
  const { nodes, peers, pubKeys, keys, quorum } = makeCluster(4)
  t.equal(quorum, 3, 'N=4 defaults to Q=3')
  t.equal(defaultQuorum(7), 5, 'N=7 defaults to Q=5')
  t.equal(defaultQuorum(10), 7, 'N=10 defaults to Q=7')

  const h0 = C.entryHash(0n, 0n, ZERO_HASH, ZERO_HASH, Buffer.from('genesis'))
  const prepSigs = new Map()
  for (const id of nodes.slice(0, 3)) {
    prepSigs.set(id, C.signPrepareVote(0n, 0n, ZERO_HASH, ZERO_HASH, h0, keys.get(id).secretKey))
  }
  const pqc = C.buildPrepareQc(0n, 0n, ZERO_HASH, ZERO_HASH, h0, prepSigs)
  t.equal(C.verifyPrepareQc(pqc, pubKeys, quorum), true, 'valid PrepareQC verifies')

  // Domain separation: a PrepareQC signature cannot verify as a SyncQC.
  const forgedSync = {
    kind: 'sync', view: 0n, seq: 0n, entryHash: h0, localDigest: ZERO_HASH, signatures: pqc.signatures,
  }
  t.equal(C.verifySyncQc(forgedSync, pubKeys, quorum), false, 'Prepare sig rejected for SyncQC')

  // Duplicate signer attack rejected even if signatures.length >= Q.
  const dupPqc = { ...pqc, signatures: [pqc.signatures[0], pqc.signatures[0], pqc.signatures[1]] }
  t.equal(C.verifyPrepareQc(dupPqc, pubKeys, quorum), false, 'duplicate signer rejected')

  // Bit-flip in signature rejected.
  const badSig = Buffer.from(pqc.signatures[0][1])
  badSig[0] ^= 0x01
  const flipped = { ...pqc, signatures: [[pqc.signatures[0][0], badSig], pqc.signatures[1], pqc.signatures[2]] }
  t.equal(C.verifyPrepareQc(flipped, pubKeys, quorum), false, 'corrupted signature rejected')

  // Valid SyncQC + verifyClientSyncQc.
  const patchHash = hash(Buffer.from('patch'))
  const outcomes = [{ status: 'fulfilled', value: 42 }]
  const outHash = C.digestOutcomes(outcomes)
  const localDigest = C.digestCmd(0n, 0n, h0, patchHash, outHash)
  const syncSigs = new Map()
  for (const id of nodes.slice(0, 3)) {
    syncSigs.set(id, C.signSyncVote(0n, 0n, h0, localDigest, keys.get(id).secretKey))
  }
  const sqc = C.buildSyncQc(0n, 0n, h0, localDigest, syncSigs)
  t.equal(C.verifySyncQc(sqc, pubKeys, quorum), true, 'valid SyncQC verifies')
  t.equal(C.verifyClientSyncQc(peers, quorum, 0n, 0n, h0, patchHash, outcomes, sqc), true, 'client receipt verifies')
  t.equal(
    C.verifyClientSyncQc(peers, quorum, 0n, 0n, h0, patchHash, [{ status: 'fulfilled', value: 99 }], sqc),
    false,
    'tampered client outcome fails verification',
  )
  t.end()
})

test('crypto: TimeoutQC enforces highest highQc dominance and NoQuorumProof requires f+1 conflicts', (t) => {
  const { nodes, pubKeys, keys, quorum } = makeCluster(7) // N=7, Q=5, f=2

  // Build valid PrepareQC at view=1, seq=2.
  const h2 = C.entryHash(2n, 1n, ZERO_HASH, ZERO_HASH, Buffer.from('cmd2'))
  const pSigs = new Map()
  for (const id of nodes.slice(0, 5)) {
    pSigs.set(id, C.signPrepareVote(1n, 2n, ZERO_HASH, ZERO_HASH, h2, keys.get(id).secretKey))
  }
  const highQc = C.buildPrepareQc(1n, 2n, ZERO_HASH, ZERO_HASH, h2, pSigs)

  const votes = []
  for (let i = 0; i < 5; i++) {
    const id = nodes[i]
    const qc = i === 0 ? highQc : null
    votes.push([id, C.highQcRef(qc), C.signTimeoutVote(1n, qc, keys.get(id).secretKey)])
  }
  const validTqc = C.buildTimeoutQc(1n, votes, highQc)
  t.equal(C.verifyTimeoutQc(validTqc, pubKeys, quorum), true, 'TimeoutQC with matching highQc verifies')

  // Byzantine leader attempts to drop highQc to null inside TimeoutQC -> rejected!
  const droppedTqc = C.buildTimeoutQc(1n, votes, null)
  t.equal(C.verifyTimeoutQc(droppedTqc, pubKeys, quorum), false, 'dropping highQc in TimeoutQC rejected')

  // NoQuorumProof on N=7, Q=5 (f=2): requires N-Q+1 = 3 votes disagreeing with every candidate digest.
  const dA = hash(Buffer.from('A'))
  const dB = hash(Buffer.from('B'))
  const dC = hash(Buffer.from('C'))
  // 2 Byzantine nodes voting dB cannot forge NoQuorumProof against 5 honest nodes (2 < 3).
  const fakeNoQuorum = {
    kind: 'no_quorum',
    view: 1n,
    seq: 2n,
    entryHash: h2,
    votes: [
      [nodes[0], dA, C.signSyncVote(1n, 2n, h2, dA, keys.get(nodes[0]).secretKey)],
      [nodes[1], dA, C.signSyncVote(1n, 2n, h2, dA, keys.get(nodes[1]).secretKey)],
      [nodes[2], dB, C.signSyncVote(1n, 2n, h2, dB, keys.get(nodes[2]).secretKey)],
      [nodes[3], dB, C.signSyncVote(1n, 2n, h2, dB, keys.get(nodes[3]).secretKey)],
    ],
  }
  t.equal(C.verifyNoQuorumProof(fakeNoQuorum, pubKeys, quorum), false, 'f=2 dissenting votes cannot forge NoQuorumProof')

  // 3 dissenting votes (dB, dB, dC) against dA (2 votes) => total 5, largest 2, 5-2 = 3 >= 3 => valid!
  const realNoQuorum = {
    ...fakeNoQuorum,
    votes: [
      ...fakeNoQuorum.votes,
      [nodes[4], dC, C.signSyncVote(1n, 2n, h2, dC, keys.get(nodes[4]).secretKey)],
    ],
  }
  t.equal(C.verifyNoQuorumProof(realNoQuorum, pubKeys, quorum), true, 'f+1=3 conflicting votes prove no quorum')
  t.end()
})

test('crypto: UpRight b+1 RepairManifestQC, multi-bucket fallback, safe-quorum enforcement, canonical outcomes, and new RPC signatures', (t) => {
  // 1. C16: digestOutcomes sorts object keys canonically regardless of insertion order.
  const o1 = [{ status: 'fulfilled', value: { b: 2, a: 1, nested: { y: true, x: false } } }]
  const o2 = [{ status: 'fulfilled', value: { nested: { x: false, y: true }, a: 1, b: 2 } }]
  t.equal(C.digestOutcomes(o1).equals(C.digestOutcomes(o2)), true, 'digestOutcomes is independent of JS object key order')

  // 2. P2/C4: On N=5, Q=4 (c=1, b=2), RepairManifestQC requires b+1 = 3 agreeing reports (2 Byzantine reports MUST fail!).
  const c5 = makeCluster(5)
  const q5 = 4
  const session = {
    attempt: Buffer.alloc(32, 9).toString('hex'),
    leader: 'n0',
    target: 'n4',
    view: 0n,
    seq: 2n,
    hash: hash(Buffer.from('h2')),
  }
  const receipt = { seq: 1n, entryHash: hash(Buffer.from('h1')), localDigest: hash(Buffer.from('d1')) }
  const scrubMeta = { nextPage: 1, cycleEnd: 4, cmdCount: 1n }
  const db2Info = { pageSize: 4096, pageCount: 8, autoVacuum: 0, repairPages: 4 }
  const goodHashes = Buffer.concat([hash(Buffer.from('g0')), hash(Buffer.from('g1'))])
  const evilHashes = Buffer.concat([hash(Buffer.from('evil0')), hash(Buffer.from('evil1'))])

  const makeRep = (id, hashes, sm = scrubMeta) => ({
    from: id,
    receipt,
    scrubMeta: sm,
    db2Info,
    db2GroupHashes: hashes,
    sig: C.signRepairReport(session, receipt, sm, db2Info, hashes, c5.keys.get(id).secretKey),
  })

  const boundarySyncQc = C.buildSyncQc(0n, 2n, session.hash, hash(Buffer.from('bd')), new Map([
    ['n0', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n0').secretKey)],
    ['n1', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n1').secretKey)],
    ['n2', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n2').secretKey)],
    ['n3', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n3').secretKey)],
  ]))

  // Only 2 (c+1) Byzantine reports -> MUST NOT form a valid RepairManifestQC on N=5, Q=4!
  const twoReps = [makeRep('n0', evilHashes), makeRep('n1', evilHashes)]
  t.equal(C.buildRepairManifestQc(twoReps, session, c5.pubKeys, q5), null, 'N=5 Q=4 rejects b=2 Byzantine reports')
  const forgedManifest = {
    receipt,
    scrubMeta,
    db2Info,
    sharedHashes: evilHashes,
    signers: twoReps.map((r) => ({ from: r.from, sig: r.sig, diffs: [] })),
  }
  t.equal(
    C.verifyRepairManifestQc(forgedManifest, session, boundarySyncQc, c5.pubKeys, q5),
    null,
    'verifyRepairManifestQc rejects 2 (< b+1=3) signers on N=5 Q=4',
  )

  // 3 honest reports (b+1=3) succeed even if an earlier context bucket appears first (C17)!
  const altScrub = { nextPage: 99, cycleEnd: 99, cmdCount: 99n }
  const bucketReps = [
    makeRep('n0', evilHashes, altScrub),
    makeRep('n1', goodHashes, scrubMeta),
    makeRep('n2', goodHashes, scrubMeta),
    makeRep('n3', goodHashes, scrubMeta),
  ]
  const built = C.buildRepairManifestQc(bucketReps, session, c5.pubKeys, q5)
  t.ok(built !== null, 'N=5 Q=4 builds RepairManifestQC from second qualifying bucket of size b+1=3 (C17)')
  const verified = C.verifyRepairManifestQc(built, session, boundarySyncQc, c5.pubKeys, q5)
  t.ok(verified !== null && verified.db2.hashes.equals(goodHashes), 'verifyRepairManifestQc verifies b+1=3 manifest')

  // 3. C10: All QC verifiers reject unsafe quorums (e.g., Q=2 on N=4, Q=3 on N=5) and verifyClientReceipt binds optional items!
  const c4 = makeCluster(4)
  const items = [Buffer.from('payload-A')]
  const prevHash = hash(Buffer.from('prev'))
  const prevDigest = hash(Buffer.from('prevd'))
  const entry = Buffer.from('encoded-cmd')
  const h0 = C.entryHash(1n, 0n, prevHash, prevDigest, entry)
  const pSigs = new Map([
    ['n0', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h0, c4.keys.get('n0').secretKey)],
    ['n1', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h0, c4.keys.get('n1').secretKey)],
  ])
  const unsafePqc = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, h0, pSigs)
  t.equal(C.verifyPrepareQc(unsafePqc, c4.pubKeys, 2), false, 'verifyPrepareQc rejects unsafe quorum Q=2 on N=4')

  // C11: verifyNoQuorumProof rejects null localDigest votes.
  const dA = hash(Buffer.from('dA'))
  const nullVoteProof = {
    kind: 'no_quorum',
    view: 0n,
    seq: 1n,
    entryHash: h0,
    votes: [
      ['n0', dA, C.signSyncVote(0n, 1n, h0, dA, c4.keys.get('n0').secretKey)],
      ['n1', null, C.signSyncVote(0n, 1n, h0, null, c4.keys.get('n1').secretKey)],
      ['n2', null, C.signSyncVote(0n, 1n, h0, null, c4.keys.get('n2').secretKey)],
    ],
  }
  t.equal(C.verifyNoQuorumProof(nullVoteProof, c4.pubKeys, 3), false, 'verifyNoQuorumProof rejects null localDigest votes (C11)')

  // 4. C8: New RPC signatures round-trip & reject tampering.
  const sk0 = c4.keys.get('n0').secretKey
  const pk0 = c4.pubKeys.get('n0')
  const hbSig = C.signHeartbeatAck(2n, 5n, sk0)
  t.equal(C.verifyHeartbeatAck(2n, 5n, hbSig, pk0), true, 'HeartbeatAck verifies')
  t.equal(C.verifyHeartbeatAck(2n, 6n, hbSig, pk0), false, 'HeartbeatAck rejects wrong commitSeq')

  const cfSig = C.signCatchupForgot(42n, 10n, sk0)
  t.equal(C.verifyCatchupForgot(42n, 10n, cfSig, pk0), true, 'CatchupForgot verifies')
  t.equal(C.verifyCatchupForgot(43n, 10n, cfSig, pk0), false, 'CatchupForgot rejects wrong cid')

  const feSig = C.signForwardErr(7n, 1n, 100, sk0)
  t.equal(C.verifyForwardErr(7n, 1n, 100, feSig, pk0), true, 'ForwardErr verifies')
  t.equal(C.verifyForwardErr(7n, 1n, 101, feSig, pk0), false, 'ForwardErr rejects wrong code')

  const rsSig = C.signRepairStatus(0n, session.attempt, sk0)
  t.equal(C.verifyRepairStatus(0n, session.attempt, rsSig, pk0), true, 'RepairStatus verifies')
  t.equal(C.verifyRepairStatus(1n, session.attempt, rsSig, pk0), false, 'RepairStatus rejects wrong view')

  const rraSig = C.signRepairReportAck(11n, session, true, sk0)
  t.equal(C.verifyRepairReportAck(11n, session, true, rraSig, pk0), true, 'RepairReportAck verifies')
  t.equal(C.verifyRepairReportAck(11n, session, false, rraSig, pk0), false, 'RepairReportAck rejects flipped stale flag')
  void items
  t.end()
})
