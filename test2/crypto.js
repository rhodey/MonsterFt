import test from 'tape'
import * as C from '../src2/crypto.js'
import * as Err from '../src2/error.js'
import { ZERO_HASH, defaultQuorum, hash } from '../src2/util.js'

function makeCluster(n, seedOffset = 1) {
  const keys = new Map()
  const peers = {}
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const seed = Buffer.alloc(32, i + seedOffset)
    const kp = C.generateKeyPair(seed)
    keys.set(id, kp)
    peers[id] = kp.publicKey
  }
  const { nodes, pubKeys } = C.normalizePeers(peers)
  const cid = C.clusterId(pubKeys)
  return { nodes, peers, pubKeys, cid, keys, quorum: defaultQuorum(n) }
}

test('crypto: Ed25519 keypairs, PrepareQC, SyncQC, and forgery rejection', (t) => {
  const { nodes, peers, pubKeys, cid, keys, quorum } = makeCluster(4)
  t.equal(quorum, 3, 'N=4 defaults to Q=3')
  t.equal(defaultQuorum(7), 5, 'N=7 defaults to Q=5')
  t.equal(defaultQuorum(10), 7, 'N=10 defaults to Q=7')

  const h0 = C.entryHash(0n, 0n, ZERO_HASH, ZERO_HASH, Buffer.from('genesis'))
  const prepSigs = new Map()
  for (const id of nodes.slice(0, 3)) {
    prepSigs.set(id, C.signPrepareVote(0n, 0n, ZERO_HASH, ZERO_HASH, h0, keys.get(id).secretKey, cid))
  }
  const pqc = C.buildPrepareQc(0n, 0n, ZERO_HASH, ZERO_HASH, h0, prepSigs)
  t.equal(C.verifyPrepareQc(pqc, pubKeys, quorum), true, 'valid PrepareQC verifies')

  // Domain separation: a PrepareQC signature cannot verify as a SyncQC.
  const forgedSync = {
    kind: 'sync', view: 0n, seq: 0n, entryHash: h0, localDigest: ZERO_HASH, signatures: pqc.signatures,
  }
  t.equal(C.verifySyncQc(forgedSync, pubKeys, quorum), false, 'Prepare sig rejected for SyncQC')

  // P-9: Cross-cluster domain separation (same n0..n2 keys, different n3 peer -> different clusterId).
  const otherPeers = { ...peers, n3: C.generateKeyPair(Buffer.alloc(32, 99)).publicKey }
  const { pubKeys: otherPubKeys } = C.normalizePeers(otherPeers)
  t.equal(C.verifyPrepareQc(pqc, otherPubKeys, quorum), false, 'P-9: PrepareQC rejected across different cluster roster')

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
    syncSigs.set(id, C.signSyncVote(0n, 0n, h0, localDigest, keys.get(id).secretKey, cid))
  }
  const sqc = C.buildSyncQc(0n, 0n, h0, localDigest, syncSigs)
  t.equal(C.verifySyncQc(sqc, pubKeys, quorum), true, 'valid SyncQC verifies')
  t.equal(C.verifySyncQc(sqc, otherPubKeys, quorum), false, 'P-9: SyncQC rejected across different cluster roster')
  t.equal(C.verifyClientSyncQc(peers, quorum, 0n, 0n, h0, patchHash, outcomes, sqc), true, 'client receipt verifies')
  t.equal(
    C.verifyClientSyncQc(peers, quorum, 0n, 0n, h0, patchHash, [{ status: 'fulfilled', value: 99 }], sqc),
    false,
    'tampered client outcome fails verification',
  )
  t.end()
})

test('crypto: TimeoutQC enforces exact maxRef match and NoQuorumProof requires PrepareQC + f+1 conflicts', (t) => {
  const { nodes, pubKeys, cid, keys, quorum } = makeCluster(7) // N=7, Q=5, f=2

  // Build valid PrepareQC at view=1, seq=2.
  const h2 = C.entryHash(2n, 1n, ZERO_HASH, ZERO_HASH, Buffer.from('cmd2'))
  const pSigs = new Map()
  for (const id of nodes.slice(0, 5)) {
    pSigs.set(id, C.signPrepareVote(1n, 2n, ZERO_HASH, ZERO_HASH, h2, keys.get(id).secretKey, cid))
  }
  const highQc = C.buildPrepareQc(1n, 2n, ZERO_HASH, ZERO_HASH, h2, pSigs)

  // Also build a higher-seq PrepareQC at view=1, seq=3 to test strict maxRef match (C-12).
  const h3 = C.entryHash(3n, 1n, h2, ZERO_HASH, Buffer.from('cmd3'))
  const pSigs3 = new Map()
  for (const id of nodes.slice(0, 5)) {
    pSigs3.set(id, C.signPrepareVote(1n, 3n, h2, ZERO_HASH, h3, keys.get(id).secretKey, cid))
  }
  const higherQc = C.buildPrepareQc(1n, 3n, h2, ZERO_HASH, h3, pSigs3)

  const votes = []
  for (let i = 0; i < 5; i++) {
    const id = nodes[i]
    const qc = i === 0 ? highQc : null
    votes.push([id, C.highQcRef(qc), C.signTimeoutVote(1n, qc, keys.get(id).secretKey, cid)])
  }
  const validTqc = C.buildTimeoutQc(1n, votes, highQc)
  t.equal(C.verifyTimeoutQc(validTqc, pubKeys, quorum), true, 'TimeoutQC with matching highQc verifies')

  // Byzantine leader attempts to drop highQc to null or substitute a non-matching higher QC -> rejected!
  const droppedTqc = C.buildTimeoutQc(1n, votes, null)
  t.equal(C.verifyTimeoutQc(droppedTqc, pubKeys, quorum), false, 'dropping highQc in TimeoutQC rejected')
  const substitutedTqc = C.buildTimeoutQc(1n, votes, higherQc)
  t.equal(C.verifyTimeoutQc(substitutedTqc, pubKeys, quorum), false, 'C-12: TimeoutQC rejects substituted highQc not matching exact maxRef')

  // NoQuorumProof on N=7, Q=5 (f=2): requires matching PrepareQC + N-Q+1 = 3 votes disagreeing with every candidate digest.
  const dA = hash(Buffer.from('A'))
  const dB = hash(Buffer.from('B'))
  const dC = hash(Buffer.from('C'))
  // 2 Byzantine nodes voting dB cannot forge NoQuorumProof against 5 honest nodes (2 < 3).
  const fakeNoQuorum = {
    kind: 'no_quorum',
    view: 1n,
    seq: 2n,
    entryHash: h2,
    prepareQc: highQc,
    votes: [
      [nodes[0], dA, C.signSyncVote(1n, 2n, h2, dA, keys.get(nodes[0]).secretKey, cid)],
      [nodes[1], dA, C.signSyncVote(1n, 2n, h2, dA, keys.get(nodes[1]).secretKey, cid)],
      [nodes[2], dB, C.signSyncVote(1n, 2n, h2, dB, keys.get(nodes[2]).secretKey, cid)],
      [nodes[3], dB, C.signSyncVote(1n, 2n, h2, dB, keys.get(nodes[3]).secretKey, cid)],
    ],
  }
  t.equal(C.verifyNoQuorumProof(fakeNoQuorum, pubKeys, quorum), false, 'f=2 dissenting votes cannot forge NoQuorumProof')

  // 3 dissenting votes (dB, dB, dC) against dA (2 votes) => total 5, largest 2, 5-2 = 3 >= 3 => valid!
  const realNoQuorum = {
    ...fakeNoQuorum,
    votes: [
      ...fakeNoQuorum.votes,
      [nodes[4], dC, C.signSyncVote(1n, 2n, h2, dC, keys.get(nodes[4]).secretKey, cid)],
    ],
  }
  t.equal(C.verifyNoQuorumProof(realNoQuorum, pubKeys, quorum), true, 'f+1=3 conflicting votes + PrepareQC prove no quorum')

  // P-7: NoQuorumProof without valid matching PrepareQC is rejected!
  t.equal(C.verifyNoQuorumProof({ ...realNoQuorum, prepareQc: null }, pubKeys, quorum), false, 'P-7: NoQuorumProof without prepareQc rejected')
  t.equal(C.verifyNoQuorumProof({ ...realNoQuorum, prepareQc: higherQc }, pubKeys, quorum), false, 'P-7: NoQuorumProof with mismatched prepareQc rejected')
  t.end()
})

test('crypto: UpRight b+1 RepairManifestQC, signed raw frames (P-4), clusterId (P-9), and C-12 bounds', (t) => {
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

  const makeRep = (id, hashes, sm = scrubMeta, rcpt = receipt, info = db2Info) => ({
    from: id,
    receipt: rcpt,
    scrubMeta: sm,
    db2Info: info,
    db2GroupHashes: hashes,
    sig: C.signRepairReport(session, rcpt, sm, info, hashes, c5.keys.get(id).secretKey, c5.cid),
  })

  const boundarySyncQc = C.buildSyncQc(0n, 2n, session.hash, hash(Buffer.from('bd')), new Map([
    ['n0', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n0').secretKey, c5.cid)],
    ['n1', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n1').secretKey, c5.cid)],
    ['n2', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n2').secretKey, c5.cid)],
    ['n3', C.signSyncVote(0n, 2n, session.hash, hash(Buffer.from('bd')), c5.keys.get('n3').secretKey, c5.cid)],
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

  // C-12: verifyRepairManifestQc rejects null boundarySyncQc.localDigest, receipt.seq >= session.seq, and bad db2Info.
  const nullBoundaryQc = C.buildSyncQc(0n, 2n, session.hash, null, new Map([
    ['n0', C.signSyncVote(0n, 2n, session.hash, null, c5.keys.get('n0').secretKey, c5.cid)],
    ['n1', C.signSyncVote(0n, 2n, session.hash, null, c5.keys.get('n1').secretKey, c5.cid)],
    ['n2', C.signSyncVote(0n, 2n, session.hash, null, c5.keys.get('n2').secretKey, c5.cid)],
    ['n3', C.signSyncVote(0n, 2n, session.hash, null, c5.keys.get('n3').secretKey, c5.cid)],
  ]))
  t.equal(C.verifyRepairManifestQc(built, session, nullBoundaryQc, c5.pubKeys, q5), null, 'C-12: rejects null-digest boundarySyncQc')

  const badReceipt = { seq: 2n, entryHash: hash(Buffer.from('h2')), localDigest: hash(Buffer.from('d2')) }
  const badRcptReps = ['n1', 'n2', 'n3'].map((id) => makeRep(id, goodHashes, scrubMeta, badReceipt, db2Info))
  t.equal(C.buildRepairManifestQc(badRcptReps, session, c5.pubKeys, q5), null, 'C-12: rejects receipt.seq >= session.seq')

  const badDb2Info = { pageSize: 1234, pageCount: 8, autoVacuum: 0, repairPages: 4 }
  const badInfoReps = ['n1', 'n2', 'n3'].map((id) => makeRep(id, goodHashes, scrubMeta, receipt, badDb2Info))
  t.equal(C.buildRepairManifestQc(badInfoReps, session, c5.pubKeys, q5), null, 'C-12: rejects non-power-of-2 pageSize')

  // 3. C10: All QC verifiers reject unsafe quorums (e.g., Q=2 on N=4) and C11 rejects null localDigest votes.
  const c4 = makeCluster(4)
  const prevHash = hash(Buffer.from('prev'))
  const prevDigest = hash(Buffer.from('prevd'))
  const entry = Buffer.from('encoded-cmd')
  const h0 = C.entryHash(1n, 0n, prevHash, prevDigest, entry)
  const pSigs = new Map([
    ['n0', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h0, c4.keys.get('n0').secretKey, c4.cid)],
    ['n1', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h0, c4.keys.get('n1').secretKey, c4.cid)],
    ['n2', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h0, c4.keys.get('n2').secretKey, c4.cid)],
  ])
  const pqc4 = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, h0, pSigs)
  t.equal(C.verifyPrepareQc(pqc4, c4.pubKeys, 2), false, 'verifyPrepareQc rejects unsafe quorum Q=2 on N=4')

  const dA = hash(Buffer.from('dA'))
  const nullVoteProof = {
    kind: 'no_quorum',
    view: 0n,
    seq: 1n,
    entryHash: h0,
    prepareQc: pqc4,
    votes: [
      ['n0', dA, C.signSyncVote(0n, 1n, h0, dA, c4.keys.get('n0').secretKey, c4.cid)],
      ['n1', null, C.signSyncVote(0n, 1n, h0, null, c4.keys.get('n1').secretKey, c4.cid)],
      ['n2', null, C.signSyncVote(0n, 1n, h0, null, c4.keys.get('n2').secretKey, c4.cid)],
    ],
  }
  t.equal(C.verifyNoQuorumProof(nullVoteProof, c4.pubKeys, 3), false, 'verifyNoQuorumProof rejects null localDigest votes (C11)')

  // 4. P-4 & P-9: Signed raw RPC frame round-trip, tamper rejection, and cross-cluster rejection.
  const sk0 = c4.keys.get('n0').secretKey
  const sk1 = c4.keys.get('n1').secretKey
  const msg = { type: 'heartbeat', from: 'n0', view: 2n, commitSeq: 5n }
  const signedFrame = C.encodeSignedFrame(msg, sk0, c4.cid)
  const decoded = C.decodeSignedFrame(signedFrame, c4.pubKeys)
  t.equal(decoded.type, 'heartbeat', 'P-4: encodeSignedFrame/decodeSignedFrame round-trips cleanly')
  t.equal(decoded.commitSeq, 5n, 'P-4: bigint fields preserved')

  const flippedSig = Buffer.from(signedFrame)
  flippedSig[0] ^= 0x01
  t.throws(() => C.decodeSignedFrame(flippedSig, c4.pubKeys), (err) => err.code === Err.SIG_INVALID, 'P-4: flipped signature byte rejected with SIG_INVALID')

  const flippedBody = Buffer.from(signedFrame)
  flippedBody[flippedBody.length - 1] ^= 0x01
  t.throws(
    () => C.decodeSignedFrame(flippedBody, c4.pubKeys),
    (err) => err.code === Err.SIG_INVALID || err.code === Err.FRAME_CORRUPT,
    'P-4: flipped payload byte rejected',
  )

  const wrongKeyFrame = C.encodeSignedFrame(msg, sk1, c4.cid)
  t.throws(() => C.decodeSignedFrame(wrongKeyFrame, c4.pubKeys), (err) => err.code === Err.SIG_INVALID, 'P-4: mismatched sender key rejected with SIG_INVALID')

  t.throws(() => C.decodeSignedFrame(Buffer.alloc(10), c4.pubKeys), (err) => err.code === Err.FRAME_CORRUPT, 'P-4: truncated frame rejected with FRAME_CORRUPT')

  const c4Other = makeCluster(4, 20)
  t.throws(() => C.decodeSignedFrame(signedFrame, c4Other.pubKeys), (err) => err.code === Err.SIG_INVALID, 'P-9: signed frame rejected across different clusterId')

  // 5. C-2, M-2, L-1: normalizePeers forbids '\0'; verifyRepairManifestQc rejects bad session & view mismatch;
  //    buildRepairManifestQc excludes unnecessary full-diff dissenters!
  t.throws(
    () => C.normalizePeers({ ...c4.peers, 'bad\0id': c4.keys.get('n0').publicKey }),
    /null bytes/,
    'L-1: normalizePeers rejects peer id containing null byte',
  )
  t.equal(
    C.verifyRepairManifestQc(built, { ...session, hash: null }, boundarySyncQc, c5.pubKeys, q5),
    null,
    'C-2: verifyRepairManifestQc returns null safely when session.hash is null',
  )
  t.equal(
    C.verifyRepairManifestQc(built, { ...session, view: 9n }, boundarySyncQc, c5.pubKeys, q5),
    null,
    'M-2: verifyRepairManifestQc rejects boundarySyncQc.view !== session.view',
  )
  // Full-diff dissenter n0 in same context bucket MUST be omitted when n1, n2, n3 (3 = b+1) already agree with 0 diffs!
  const withFullDiffDissenter = [
    makeRep('n0', evilHashes, scrubMeta),
    makeRep('n1', goodHashes, scrubMeta),
    makeRep('n2', goodHashes, scrubMeta),
    makeRep('n3', goodHashes, scrubMeta),
  ]
  const compactManifest = C.buildRepairManifestQc(withFullDiffDissenter, session, c5.pubKeys, q5)
  t.equal(compactManifest?.signers.length, 3, 'M-2: buildRepairManifestQc excluded unnecessary full-diff dissenter n0')
  t.equal(compactManifest?.signers.every((s) => s.diffs.length === 0), true, 'M-2: selected signers have zero diffs')

  // 6. C-12: verifyRepairManifestQc strictly rejects ANY invalid/duplicate signer even when >= b+1 others are valid,
  //    and verifyClientReceipt rejects entryView > view!
  const withBadSigner = {
    ...compactManifest,
    signers: [...compactManifest.signers, { from: 'n0', sig: Buffer.alloc(64, 0xaa), diffs: [] }],
  }
  t.equal(
    C.verifyRepairManifestQc(withBadSigner, session, boundarySyncQc, c5.pubKeys, q5),
    null,
    'C-12: verifyRepairManifestQc rejects manifest containing an invalid signer instead of silently skipping',
  )
  const sqcGood = C.buildSyncQc(0n, 1n, h0, dA, new Map([
    ['n0', C.signSyncVote(0n, 1n, h0, dA, c4.keys.get('n0').secretKey, c4.cid)],
    ['n1', C.signSyncVote(0n, 1n, h0, dA, c4.keys.get('n1').secretKey, c4.cid)],
    ['n2', C.signSyncVote(0n, 1n, h0, dA, c4.keys.get('n2').secretKey, c4.cid)],
  ]))
  t.equal(
    C.verifyClientReceipt(c4.peers, 3, 1n, [{ status: 'fulfilled', value: 'ok' }], {
      ...sqcGood, entryView: 5n, prevHash: Buffer.alloc(16), prevDigest: Buffer.alloc(16), patchsetHash: hash(Buffer.from('ps')),
    }, [Buffer.from('item')]),
    false,
    'C-12: verifyClientReceipt rejects entryView > view',
  )

  // 7. S-14.4: All exported QC verification helpers accept plain-object PeersMap (not just Map)!
  t.equal(C.verifyPrepareQc(pqc4, c4.peers, 3), true, 'S-14.4: verifyPrepareQc accepts plain-object PeersMap')
  t.equal(C.verifySyncQc(sqcGood, c4.peers, 3), true, 'S-14.4: verifySyncQc accepts plain-object PeersMap')
  const tqc4 = C.buildTimeoutQc(0n, ['n0', 'n1', 'n2'].map((id) => [
    id, null, C.signTimeoutVote(0n, null, c4.keys.get(id).secretKey, c4.cid),
  ]), null)
  t.equal(C.verifyTimeoutQc(tqc4, c4.peers, 3), true, 'S-14.4: verifyTimeoutQc accepts plain-object PeersMap')
  const validNqProof = {
    kind: 'no_quorum',
    view: 0n,
    seq: 1n,
    entryHash: h0,
    prepareQc: pqc4,
    votes: [
      ['n0', dA, C.signSyncVote(0n, 1n, h0, dA, c4.keys.get('n0').secretKey, c4.cid)],
      ['n1', dA, C.signSyncVote(0n, 1n, h0, dA, c4.keys.get('n1').secretKey, c4.cid)],
      ['n2', hash(Buffer.from('B')), C.signSyncVote(0n, 1n, h0, hash(Buffer.from('B')), c4.keys.get('n2').secretKey, c4.cid)],
      ['n3', hash(Buffer.from('C')), C.signSyncVote(0n, 1n, h0, hash(Buffer.from('C')), c4.keys.get('n3').secretKey, c4.cid)],
    ],
  }
  t.equal(C.verifyNoQuorumProof(validNqProof, c4.peers, 3), true, 'S-14.4: verifyNoQuorumProof accepts plain-object PeersMap')
  const builtObj = C.buildRepairManifestQc(withFullDiffDissenter, session, c5.peers, q5)
  t.ok(builtObj !== null, 'S-14.4: buildRepairManifestQc accepts plain-object PeersMap')
  t.ok(C.verifyRepairManifestQc(builtObj, session, boundarySyncQc, c5.peers, q5) !== null, 'S-14.4: verifyRepairManifestQc accepts plain-object PeersMap')

  // 8. I-09: Caller-constructed malformed Map passed directly to QC verifiers returns false (never throws!).
  const badKeyLenMap = new Map([
    ['n0', Buffer.alloc(16)],
    ['n1', c4.keys.get('n1').publicKey],
    ['n2', c4.keys.get('n2').publicKey],
    ['n3', c4.keys.get('n3').publicKey],
  ])
  const badNullIdMap = new Map([
    ['n0\0evil', c4.keys.get('n0').publicKey],
    ['n1', c4.keys.get('n1').publicKey],
    ['n2', c4.keys.get('n2').publicKey],
    ['n3', c4.keys.get('n3').publicKey],
  ])
  t.equal(C.verifyPrepareQc(pqc4, badKeyLenMap, 3), false, 'I-09: verifyPrepareQc returns false on Map with wrong key length')
  t.equal(C.verifySyncQc(sqcGood, badKeyLenMap, 3), false, 'I-09: verifySyncQc returns false on Map with wrong key length')
  t.equal(C.verifyTimeoutQc(tqc4, badNullIdMap, 3), false, 'I-09: verifyTimeoutQc returns false on Map with NUL in nodeId')
  t.equal(C.verifyNoQuorumProof(validNqProof, badKeyLenMap, 3), false, 'I-09: verifyNoQuorumProof returns false on malformed Map')
  t.equal(
    C.verifyClientReceipt(badKeyLenMap, 3, 1n, [{ status: 'fulfilled', value: 'ok' }], {
      ...sqcGood, entryView: 0n, prevHash: Buffer.alloc(16), prevDigest: Buffer.alloc(16), patchsetHash: hash(Buffer.from('ps')),
    }, [Buffer.from('item')]),
    false,
    'I-09: verifyClientReceipt returns false on malformed Map',
  )

  t.end()
})
