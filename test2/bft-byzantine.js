import test from 'tape'
import * as C from '../src2/crypto.js'
import * as Err from '../src2/error.js'
import * as util from '../src2/util.js'
import { ZERO_HASH } from '../src2/util.js'
import { createBftCluster } from './bft.js'

test('bft byzantine: equivocating leader cannot commit conflicting entries; replicas reject double-vote and forged QCs', (t) => {
  const c = createBftCluster(4, { viewTimeout: 1_000 })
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

    // 1a. Unsigned catchup_res(forgot: true) rejected with SIG_INVALID (C8)!
    const warnsBefore = lagging.events.filter((e) => e.type === 'warn' && e.payload?.code === Err.SIG_INVALID).length
    lagging.store.inTransaction(() => {
      lagging.executor.run(c.now, () => lagging.engine.onMessage({
        type: 'catchup_res', from: 'n1', cid: cid1, toSeq: 5n, entries: [], forgot: true,
      }))
    })
    t.ok(
      lagging.events.filter((e) => e.type === 'warn' && e.payload?.code === Err.SIG_INVALID).length > warnsBefore,
      'C8: unsigned catchup_res(forgot: true) rejected with SIG_INVALID',
    )

    // 1b. Single signed Byzantine peer lying with forgot: true -> MUST NOT trigger onReplicationForgotten (needs b+1=2 peers)!
    lagging.store.inTransaction(() => {
      lagging.executor.run(c.now, () => lagging.engine.onMessage({
        type: 'catchup_res', from: 'n1', cid: cid1, toSeq: 5n, entries: [], forgot: true,
        sig: C.signCatchupForgot(cid1, 5n, c.secrets.get('n1')),
      }))
    })
    t.equal(forgotCalled, false, 'single signed Byzantine peer forgot=true does not halt replica')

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

test('bft byzantine: UpRight N=5 Q=4 (b=2) enforces b+1=3 for Bracha amplification & forgot, blocks MAX_INT overflow (P2/C4), and randomizes nextCid (C8)', (t) => {
  const c = createBftCluster(5, { quorum: 4, viewTimeout: 1_000 })
  try {
    c.start()
    const ldr = c.leader()
    const victim = c.instances.get('n1')

    // C8: nextCid initialized from CSPRNG (virtually never 1n).
    t.ok(victim.engine.nextCid > 1n, 'C8: BftEngine.nextCid is CSPRNG-initialized')

    // P2/C4: 2 Byzantine nodes (n3, n4) = b on N=5 Q=4 MUST NOT trigger Bracha amplification (requires b+1=3)!
    victim.store.inTransaction(() => {
      victim.executor.run(c.now, () => {
        for (const byzId of ['n3', 'n4']) {
          const sig = C.signTimeoutVote(50n, null, c.secrets.get(byzId))
          victim.engine.onMessage({ type: 'timeout', from: byzId, view: 50n, highQc: null, highEntry: null, sig })
        }
      })
    })
    t.equal(victim.engine.view, 0n, 'P2/C4: b=2 Byzantine nodes cannot Bracha-amplify on N=5 Q=4')

    // P2/C4: Even 3 nodes sending timeout(MAX_INT) MUST be rejected before overflowing MAX_INT + 1n!
    const warnsBefore = victim.events.filter((e) => e.type === 'warn' && e.payload?.code === Err.RPC_ILLEGAL).length
    victim.store.inTransaction(() => {
      victim.executor.run(c.now, () => {
        for (const id of ['n2', 'n3', 'n4']) {
          const sig = C.signTimeoutVote(util.MAX_INT, null, c.secrets.get(id))
          victim.engine.onMessage({ type: 'timeout', from: id, view: util.MAX_INT, highQc: null, highEntry: null, sig })
        }
      })
    })
    t.equal(victim.engine.view, 0n, 'P2/C4: timeout(MAX_INT) rejected without view jump or overflow')
    t.ok(
      victim.events.filter((e) => e.type === 'warn' && e.payload?.code === Err.RPC_ILLEGAL).length >= warnsBefore + 3,
      'P2/C4: timeout(MAX_INT) warned RPC_ILLEGAL',
    )

    // P2/C4: Catchup forgot requires b+1=3 distinct signed peers on N=5 Q=4 (2 Byzantine peers MUST NOT halt!).
    c.isolated.add('n1')
    ldr.store.inTransaction(() => ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from('x1'))))
    c.stepAll(10)
    c.isolated.delete('n1')
    c.queue.length = 0

    let forgotCalled = false
    victim.engine.onReplicationForgotten = () => { forgotCalled = true }
    victim.store.inTransaction(() => victim.executor.run(c.now, () => victim.engine._startCatchup(ldr.engine.commitQc, 'n3')))
    // Deliver 2 signed forgot=true from Byzantine n3 and n4 (reordering peers to query both).
    const deliverForgot = (fromId) => {
      victim.engine.catchup.peers = [fromId, 'n2', 'n0']
      victim.engine.catchup.peerIndex = 0
      const cid = victim.engine.catchup.cid
      const toSeq = victim.engine.catchup.expectedSeq
      victim.store.inTransaction(() => victim.executor.run(c.now, () => victim.engine.onMessage({
        type: 'catchup_res', from: fromId, cid, toSeq, entries: [], forgot: true,
        sig: C.signCatchupForgot(cid, toSeq, c.secrets.get(fromId)),
      })))
    }
    deliverForgot('n3')
    deliverForgot('n4')
    t.equal(forgotCalled, false, 'P2/C4: b=2 signed forgot=true peers do NOT trigger REPAIR_NO_REPL on N=5 Q=4')

    // 3rd distinct signed forgot=true (b+1=3) DOES trigger onReplicationForgotten!
    deliverForgot('n2')
    t.equal(forgotCalled, true, 'P2/C4: b+1=3 distinct signed forgot=true peers trigger REPAIR_NO_REPL on N=5 Q=4')
  } finally {
    c.close()
  }
  t.end()
})

test('bft byzantine: N=7 (f=2 Byzantine) and N=10 (f=3 Byzantine) survive equivocating/silent leaders and converge safely (F1)', (t) => {
  for (const [n, f] of [[7, 2], [10, 3]]) {
    const c = createBftCluster(n, { viewTimeout: 400 })
    try {
      c.start()
      // Take f leaders (n0..n{f-1}) Byzantine/silent after genesis so round-robin must rotate f times to n{f}!
      for (let i = 0; i < f; i++) { c.isolated.add(`n${i}`) }
      // Step through f view changes (initial viewTimeout + (f-1) viewChangeTimeouts).
      for (let step = 0; step < 30; step++) { c.stepAll(50) }
      const ldr = c.leader()
      t.ok(ldr && ldr.id === `n${f}`, `N=${n}: rotated past ${f} faulty leaders to honest n${f}`)
      t.equal(ldr.engine.commitView, BigInt(f), `N=${n}: committed view ${f}`)

      // Commit 3 entries with f nodes faulty, then verify all N-f honest nodes agree!
      for (let k = 1; k <= 3; k++) {
        ldr.store.inTransaction(() => ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from(`tier-${n}-${k}`))))
        c.stepAll(10)
      }
      const refHash = ldr.engine.log.get(ldr.engine.commitSeq).entryHash
      for (let i = f; i < n; i++) {
        const eng = c.instances.get(`n${i}`).engine
        t.equal(eng.commitSeq, ldr.engine.commitSeq, `N=${n} n${i}: converged commitSeq`)
        t.equal(eng.log.get(eng.commitSeq).entryHash.equals(refHash), true, `N=${n} n${i}: identical entryHash`)
      }
    } finally {
      c.close()
    }
  }
  t.end()
})
