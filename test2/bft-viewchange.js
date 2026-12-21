import test from 'tape'
import * as C from '../src2/crypto.js'
import { createBftCluster } from './bft.js'

test('bft view-change: round-robin skips f offline leaders and commits post-view-change no-op', (t) => {
  // N=7, Q=5, f=2: isolate n0 (view 0 leader) AND n1 (view 1 leader) AND n2 (view 2 leader)?
  // Wait: f=2 allows 2 offline hosts (n0 and n1). View 0 -> timeout -> View 1 (n1 offline!) -> timeout -> View 2 (n2 online!).
  const c = createBftCluster(7, { viewTimeout: 1_000, viewChangeTimeout: 300 })
  try {
    c.start()
    t.equal(c.leader().id, 'n0')
    t.equal(c.leader().engine.commitSeq, 0n)

    // Take both n0 and n1 offline simultaneously (2 offline = f on N=7).
    c.isolated.add('n0')
    c.isolated.add('n1')

    // Advance past viewTimeout (1000ms) -> TimeoutQC(0) -> view 1 (n1 offline) -> viewChangeTimeout (300ms) -> TimeoutQC(1) -> view 2 (n2 online)!
    c.stepAll(1_050)
    c.stepAll(350)
    c.stepAll(50)

    const ldr = c.leader()
    t.ok(ldr, 'new leader took over after skipping offline n0 and n1')
    t.equal(ldr.id, 'n2', 'round-robin landed on n2 at view 2')
    t.equal(ldr.engine.view, 2n, 'cluster advanced to view 2')
    t.equal(ldr.engine.commitView, 2n, 'post-view-change no-op committed in view 2')
    t.equal(ldr.engine.commitSeq, 1n, 'no-op occupied seq 1')

    // Propose a normal command in view 2 with 5 live nodes.
    ldr.store.inTransaction(() => {
      ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from('after-skip')))
    })
    c.stepAll(10)
    t.equal(ldr.engine.commitSeq, 2n, 'command committed in view 2')

    // Bring n0 and n1 back online -> they advance view and catch up backwards!
    c.isolated.delete('n0')
    c.isolated.delete('n1')
    c.stepAll(400)
    c.stepAll(50)
    t.equal(c.instances.get('n0').engine.commitSeq, 2n, 'recovered n0 caught up to seq 2')
    t.equal(c.instances.get('n1').engine.commitSeq, 2n, 'recovered n1 caught up to seq 2')
    t.equal(c.instances.get('n0').engine.view, 2n, 'recovered n0 adopted view 2')
  } finally {
    c.close()
  }
  t.end()
})

test('bft view-change: uncommitted PrepareQC (locked highQC) is preserved and completed by next leader', (t) => {
  const c = createBftCluster(4, { viewTimeout: 1_000, viewChangeTimeout: 300 })
  try {
    c.start()
    const n0 = c.instances.get('n0')
    const n1 = c.instances.get('n1')
    const n2 = c.instances.get('n2')
    const n3 = c.instances.get('n3')

    // Propose seq 1 in view 0, allow PrepareQC to reach n1 & n2, then kill n0 BEFORE SyncQC finishes!
    const payload = Buffer.from('locked-cmd-1')
    const prevRow = n0.engine.log.get(0n)
    const prevHash = prevRow.entryHash
    const prevDigest = n0.engine.commitQc.localDigest ?? Buffer.alloc(16)
    const h1 = C.entryHash(1n, 0n, prevHash, prevDigest, payload)

    // Craft valid Propose + PrepareQC in view 0 and deliver to n1, n2, n3 while isolating n0 before commit.
    const propSig = C.signPropose(0n, 1n, 0n, prevHash, prevDigest, h1, c.secrets.get('n0'))
    const propMsg = {
      type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
      prevHash, prevDigest, entry: payload, entryHash: h1,
      parentQc: n0.engine.commitQc, newView: null, sig: propSig,
    }
    const sigMap = new Map()
    for (const id of ['n0', 'n1', 'n2']) {
      sigMap.set(id, C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c.secrets.get(id)))
    }
    const pqc = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, h1, sigMap)

    // Deliver propose + prepareQC to n1 and n2 (NOT n3!), then kill n0 so SyncQC never completes in view 0.
    c.isolated.add('n0')
    for (const inst of [n1, n2]) {
      inst.store.inTransaction(() => {
        inst.executor.run(c.now, () => {
          inst.engine.onMessage(propMsg)
          inst.engine.onMessage({ type: 'prepare', from: 'n0', prepareQc: pqc })
        })
      })
    }
    c.queue.length = 0 // drop votes addressed to dead n0
    t.equal(n1.engine.commitSeq, 0n, 'seq 1 is NOT yet committed')
    t.equal(n1.engine.lockedQc.seq, 1n, 'n1 locked PrepareQC at seq 1')
    t.equal(n3.engine.lockedQc.seq, 0n, 'n3 never saw seq 1')

    // Trigger view change to view 1 (leader n1). n1 MUST re-propose locked-cmd-1 with entryView=0n!
    c.stepAll(1_050)
    c.stepAll(50)
    t.equal(n1.engine.view, 1n)
    t.equal(n1.engine.commitSeq, 1n, 'view 1 leader completed locked seq 1')
    t.equal(n3.engine.commitSeq, 1n, 'n3 committed locked seq 1')
    t.ok(n3.engine.log.get(1n).entry.equals(payload), 'exact locked payload preserved')
    t.equal(n3.engine.log.get(1n).entryView, 0n, 'original entryView=0n preserved across view change')
  } finally {
    c.close()
  }
  t.end()
})
