import test from 'tape'
import * as C from '../src2/crypto.js'
import { ZERO_HASH } from '../src2/util.js'
import { createBftCluster } from './bft.js'

test('bft byzantine: equivocating leader cannot commit conflicting entries; replicas reject double-vote and forged QCs', (t) => {
  const c = createBftCluster(4, { viewTimeout: 1_000, viewChangeTimeout: 300 })
  try {
    c.start()
    const n0 = c.instances.get('n0')
    const n1 = c.instances.get('n1')
    const n2 = c.instances.get('n2')
    const n3 = c.instances.get('n3')

    const prevHash = n0.engine.log.get(0n).entryHash
    const prevDigest = ZERO_HASH
    const entryA = Buffer.from('fork-A')
    const entryB = Buffer.from('fork-B')
    const hA = C.entryHash(1n, 0n, prevHash, prevDigest, entryA)
    const hB = C.entryHash(1n, 0n, prevHash, prevDigest, entryB)

    const mkProp = (entry, h) => ({
      type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
      prevHash, prevDigest, entry, entryHash: h,
      parentQc: n0.engine.commitQc, newView: null,
      sig: C.signPropose(0n, 1n, 0n, prevHash, prevDigest, h, c.secrets.get('n0')),
    })

    // Byzantine leader n0 sends fork-A to n1, and fork-B to n2 & n3!
    c.isolated.add('n0')
    n1.store.inTransaction(() => n1.executor.run(c.now, () => n1.engine.onMessage(mkProp(entryA, hA))))
    // Now n0 tries to make n1 ALSO vote for fork-B in the same (view=0, seq=1): MUST be rejected!
    const beforeQueue = c.queue.length
    n1.store.inTransaction(() => n1.executor.run(c.now, () => n1.engine.onMessage(mkProp(entryB, hB))))
    t.equal(c.queue.length, beforeQueue, 'honest replica n1 refused to double-vote for fork-B in (0, 1)')

    // n2 and n3 vote for fork-B (plus Byzantine n0 = 3 votes = Q=3 -> fork-B legally gets PrepareQC, fork-A can NEVER get Q=3!).
    n2.store.inTransaction(() => n2.executor.run(c.now, () => n2.engine.onMessage(mkProp(entryB, hB))))
    n3.store.inTransaction(() => n3.executor.run(c.now, () => n3.engine.onMessage(mkProp(entryB, hB))))

    // Verify forged PrepareQC with only 2 signatures is ignored by n1.
    const twoSigs = new Map([
      ['n0', C.signPrepareVote(0n, 1n, prevHash, prevDigest, hB, c.secrets.get('n0'))],
      ['n2', C.signPrepareVote(0n, 1n, prevHash, prevDigest, hB, c.secrets.get('n2'))],
    ])
    const badPqc = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, hB, twoSigs)
    n1.store.inTransaction(() => n1.executor.run(c.now, () => n1.engine.onMessage({ type: 'prepare', from: 'n0', prepareQc: badPqc })))
    t.equal(n1.engine.lockedQc.seq, 0n, 'replica rejected PrepareQC with < Q signatures')

    // After view timeout, honest n1 becomes view 1 leader and cluster converges cleanly on ONE value with zero split-brain.
    c.queue.length = 0
    c.stepAll(1_050)
    c.stepAll(50)
    t.equal(n1.engine.commitView, 1n)
    t.ok(n1.engine.log.get(1n).entryHash.equals(n2.engine.log.get(1n).entryHash), 'n1 and n2 converged on identical seq 1')
    t.ok(n1.engine.log.get(1n).entryHash.equals(n3.engine.log.get(1n).entryHash), 'n1 and n3 converged on identical seq 1')
  } finally {
    c.close()
  }
  t.end()
})

test('bft byzantine: tampered catchup_res and single-peer fake forgot are rejected and fail over to honest peer', (t) => {
  const c = createBftCluster(4, { viewTimeout: 1_000, rpcTimeout: 50 })
  try {
    c.start()
    const ldr = c.leader()
    const lagging = c.instances.get('n3')
    c.isolated.add('n3')
    for (let i = 1; i <= 5; i++) {
      ldr.store.inTransaction(() => {
        ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from(`ok-${i}`)))
      })
      c.stepAll(5)
    }
    t.equal(ldr.engine.commitSeq, 5n)

    let forgotCalled = false
    lagging.engine.onReplicationForgotten = () => { forgotCalled = true }

    // Trigger catch-up on n3 manually with verified commitQc(5) hinting Byzantine peer n1 first!
    c.isolated.delete('n3')
    c.queue.length = 0
    lagging.store.inTransaction(() => {
      lagging.executor.run(c.now, () => lagging.engine._startCatchup(ldr.engine.commitQc, 'n1'))
    })
    const req1 = c.queue.shift()
    t.ok(req1, 'n3 sent catchup_req to n1')
    const cid1 = lagging.engine.catchup.cid

    // 1. Byzantine n1 lies with forgot: true -> MUST NOT trigger onReplicationForgotten (needs f+1=2 peers)!
    lagging.store.inTransaction(() => {
      lagging.executor.run(c.now, () => lagging.engine.onMessage({
        type: 'catchup_res', from: 'n1', cid: cid1, entries: [], forgot: true,
      }))
    })
    t.equal(forgotCalled, false, 'single Byzantine peer forgot=true does not halt replica')

    // 2. Next peer (n0): inject a tampered entry byte -> hash-chain check rejects and rotates!
    const req2 = c.queue.shift()
    t.ok(req2, 'n3 rotated to next peer after fake forgot')
    const peer2 = lagging.engine.catchup.peers[lagging.engine.catchup.peerIndex % lagging.engine.catchup.peers.length]
    const cid2 = lagging.engine.catchup.cid
    const realRow5 = ldr.engine.log.get(5n)
    lagging.store.inTransaction(() => {
      lagging.executor.run(c.now, () => lagging.engine.onMessage({
        type: 'catchup_res',
        from: peer2,
        cid: cid2,
        entries: [{ ...realRow5, entry: Buffer.from('BYZANTINE-TAMPERED') }],
        forgot: false,
      }))
    })
    t.equal(lagging.engine.commitSeq, 0n, 'tampered catchup_res rejected immediately')

    // 3. Let normal network messages deliver from remaining honest peer -> n3 catches up cleanly!
    c.stepAll(10)
    t.equal(lagging.engine.commitSeq, 5n, 'n3 rotated past bad peers and verified honest catch-up')
    t.equal(
      lagging.store.db.prepare('SELECT count(*) AS n FROM bft_catchup_stage').get().n,
      0n,
      'bft_catchup_stage cleared after promoting verified slice into bft_log',
    )
  } finally {
    c.close()
  }
  t.end()
})

test('bft byzantine: future-view timeout spam is bounded to O(N) memory per peer', (t) => {
  const c = createBftCluster(4, { viewTimeout: 1_000 })
  try {
    c.start()
    const victim = c.instances.get('n1')
    const byzSk = c.instances.get('n3').engine.secretKey

    // Byzantine n3 spams 500 valid signed timeouts for future views 10..509!
    victim.store.inTransaction(() => {
      victim.executor.run(c.now, () => {
        for (let v = 10n; v < 510n; v++) {
          const sig = C.signTimeoutVote(v, null, byzSk)
          victim.engine.onMessage({ type: 'timeout', from: 'n3', view: v, highQc: null, highEntry: null, sig })
        }
      })
    })
    t.equal(victim.engine.view, 0n, 'single Byzantine peer cannot advance victim view')
    t.equal(victim.engine.futureTimeouts.size, 1, 'futureTimeouts holds at most 1 entry per peer (O(N) bound)')
    t.equal(victim.engine.futureTimeouts.get('n3').view, 509n, 'retained highest future timeout view for n3')
  } finally {
    c.close()
  }
  t.end()
})
