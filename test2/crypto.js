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
