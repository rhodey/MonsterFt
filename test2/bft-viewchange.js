import test from 'tape'
import * as Err from '../src2/error.js'
import * as util from '../src2/util.js'
import * as wire from '../src2/wire.js'
import * as C from '../src2/crypto.js'
import { computeBftStateHash } from '../src2/log.js'
import { createBftCluster } from './bft.js'

test('bft view-change: round-robin skips f offline leaders and commits post-view-change no-op', (t) => {
  // N=7, Q=5, f=2: isolate n0 (view 0 leader) AND n1 (view 1 leader) AND n2 (view 2 leader)?
  // Wait: f=2 allows 2 offline hosts (n0 and n1). View 0 -> timeout -> View 1 (n1 offline!) -> timeout -> View 2 (n2 online!).
  const c = createBftCluster(7, { viewTimeout: 1_000 })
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
  const c = createBftCluster(4, { viewTimeout: 1_000 })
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
    const propMsg = {
      type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
      prevHash, prevDigest, entry: payload, entryHash: h1,
      parentQc: n0.engine.commitQc, newView: null,
    }
    const sigMap = new Map()
    for (const id of ['n0', 'n1', 'n2']) {
      sigMap.set(id, C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c.secrets.get(id), c.cid))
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

test('bft view-change: sticky idle leader does not thrash, tracks replicas via heartbeat_ack, and stalled work breaks heartbeat freeze (P4/C6)', (t) => {
  const c = createBftCluster(4, { viewTimeout: 300, heartbeatInterval: 60 })
  try {
    c.start()
    const n0 = c.instances.get('n0')
    t.equal(n0.engine.view, 0n, 'starts at view 0')
    t.equal(n0.engine.commitSeq, 0n, 'genesis committed')

    // Stay completely idle for 5x viewTimeout (1,500ms) -> leader MUST remain sticky at view 0!
    for (let i = 0; i < 30; i++) { c.stepAll(50) }
    t.equal(n0.engine.view, 0n, 'healthy idle leader remained sticky at view 0 (zero thrashing)')
    t.equal(n0.engine.commitSeq, 0n, 'zero spurious no-op spam while idle')
    t.equal(n0.engine.replicas.length, 3, 'idle leader maintained all 3 active replicas via signed heartbeat_ack')

    // Now simulate Byzantine silent-heartbeat leader: n0 keeps sending valid heartbeats while
    // honest replicas have stalled client work (hasStalledClientWork() === true).
    for (const id of ['n1', 'n2', 'n3']) {
      c.instances.get(id).engine.hasStalledClientWork = () => true
    }
    for (let i = 0; i < 10; i++) { c.stepAll(50) }
    const n1 = c.instances.get('n1')
    t.equal(n1.engine.view >= 1n, true, 'stalled replicas ignored silent heartbeats and rotated away from view 0')
    t.equal(n1.engine.commitView >= 1n, true, 'new view 1 leader n1 committed cleanly')
  } finally {
    c.close()
  }
  t.end()
})

test('bft view-change: leader self-lock, restart persistence of lastTimeoutQc, safe unlock rule, C13 VIEW_CHANGE guard, and C15 entryView checks', (t) => {
  // 1. P3/C5: Leader respects its own lockedQc even when TimeoutQC carries lower highQc!
  const c1 = createBftCluster(4, { viewTimeout: 1_000 })
  try {
    c1.start()
    const n0 = c1.instances.get('n0')
    const n1 = c1.instances.get('n1')
    const n2 = c1.instances.get('n2')
    const n3 = c1.instances.get('n3')

    const payload = Buffer.from('self-locked-cmd')
    const prevHash = n0.engine.log.get(0n).entryHash
    const prevDigest = Buffer.alloc(16)
    const h1 = C.entryHash(1n, 0n, prevHash, prevDigest, payload)
    const propMsg = {
      type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
      prevHash, prevDigest, entry: payload, entryHash: h1,
      parentQc: n0.engine.commitQc, newView: null,
    }
    const pqc = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, h1, new Map([
      ['n0', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c1.secrets.get('n0'), c1.cid)],
      ['n1', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c1.secrets.get('n1'), c1.cid)],
      ['n2', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c1.secrets.get('n2'), c1.cid)],
    ]))

    // Deliver PrepareQC(0, 1, payload) ONLY to n1 (next leader), while n0, n2, n3 still have highQc at seq 0.
    n1.store.inTransaction(() => n1.executor.run(c1.now, () => {
      n1.engine.onMessage(propMsg)
      n1.engine.onMessage({ type: 'prepare', from: 'n0', prepareQc: pqc })
    }))
    c1.queue.length = 0
    t.equal(n1.engine.lockedQc.seq, 1n, 'n1 holds local lockedQc at seq 1')

    // Deliver TimeoutQC(0) signed by n0, n2, n3 (carrying highQc at seq 0, NOT seq 1) to n1!
    const lowQc = n0.engine.lockedQc
    const tqc = C.buildTimeoutQc(0n, [
      ['n0', C.highQcRef(lowQc), C.signTimeoutVote(0n, lowQc, c1.secrets.get('n0'), c1.cid)],
      ['n2', C.highQcRef(lowQc), C.signTimeoutVote(0n, lowQc, c1.secrets.get('n2'), c1.cid)],
      ['n3', C.highQcRef(lowQc), C.signTimeoutVote(0n, lowQc, c1.secrets.get('n3'), c1.cid)],
    ], lowQc)

    c1.isolated.add('n0')
    n1.store.inTransaction(() => n1.executor.run(c1.now, () => {
      n1.engine.onMessage({ type: 'new_view', from: 'n2', view: 1n, timeoutQc: tqc, highQc: lowQc, highEntry: null })
    }))
    c1.stepAll(50)
    t.equal(n1.engine.commitSeq, 1n, 'view 1 leader n1 committed seq 1')
    t.equal(n1.engine.log.get(1n).entry.equals(payload), true, 'n1 obeyed its own lockedQc and preserved payload (did NOT overwrite with no-op!)')
    t.equal(n2.engine.log.get(1n).entry.equals(payload), true, 'n2 committed n1 self-locked payload')

    // 2. C13: Replica in VIEW_CHANGE with timeoutView >= msg.view MUST NOT flip to REPLICA or clear timeoutRetryTimer!
    n3.store.inTransaction(() => n3.executor.run(c1.now, () => {
      n3.engine._triggerTimeout(1n)
    }))
    t.equal(n3.engine.state, 'view_change', 'n3 entered VIEW_CHANGE for view 1')
    t.ok(n3.engine.timeoutRetryTimer !== null, 'n3 armed timeoutRetryTimer')
    const staleProp = {
      type: 'propose', from: 'n1', view: 1n, seq: 2n, entryView: 1n,
      prevHash: n1.engine.log.get(1n).entryHash, prevDigest: Buffer.alloc(16),
      entry: Buffer.from('stale'), entryHash: C.entryHash(2n, 1n, n1.engine.log.get(1n).entryHash, Buffer.alloc(16), Buffer.from('stale')),
      parentQc: n1.engine.commitQc, newView: null,
    }
    n3.store.inTransaction(() => n3.executor.run(c1.now, () => n3.engine.onMessage(staleProp)))
    t.equal(n3.engine.state, 'view_change', 'C13: stale propose did NOT flip VIEW_CHANGE back to REPLICA')
    t.ok(n3.engine.timeoutRetryTimer !== null, 'C13: stale propose did NOT cancel timeoutRetryTimer')
  } finally {
    c1.close()
  }

  // 3. P3/C5: Leader persists lastTimeoutQc across crash-restart before committing view 1!
  const c2 = createBftCluster(4, { viewTimeout: 300 })
  try {
    c2.start()
    c2.isolated.add('n0')
    // Isolate n1's outbound so n1 enters view 1 and saves lastTimeoutQc, then crashes BEFORE committing view 1!
    const n1 = c2.instances.get('n1')
    const origOut = n1.host.output
    let n1SawView1 = false
    n1.host.output = (to, msg) => {
      if (n1.engine.view === 1n) { n1SawView1 = true; return }
      origOut(to, msg)
    }
    c2.stepAll(350)
    t.equal(n1SawView1, true, 'n1 entered view 1 with TimeoutQC(0)')
    t.equal(n1.engine.commitView, 0n, 'n1 did not yet commit view 1')
    t.ok(n1.store.log.state.lastTimeoutQc?.view === 0n, 'n1 persisted last_timeout_qc(0) to DB1')

    // Simulate hard crash & restart of n1 from DB1!
    const n1Db = n1.store.databasePath
    n1.engine.stop()
    n1.store.close()
    n1.store.open()
    n1.host.output = origOut
    n1.engine = new n1.engine.constructor(n1.host, { viewTimeout: 300 })
    n1.store.inTransaction(() => n1.executor.run(c2.now, () => n1.engine.start()))
    t.ok(n1.engine.pendingNewView !== null, 'restarted n1 restored pendingNewView from persisted last_timeout_qc')
    c2.stepAll(50)
    t.equal(n1.engine.commitView, 1n, 'restarted view 1 leader committed cleanly with restored TimeoutQC(0)')
    void n1Db
  } finally {
    c2.close()
  }

  // 4. C15: Reject entryView > view or fresh proposal with entryView !== view, and C5 reject unlock when highQc.seq !== msg.seq.
  const c3 = createBftCluster(4, { viewTimeout: 1_000 })
  try {
    c3.start()
    const n0 = c3.instances.get('n0')
    const n1 = c3.instances.get('n1')
    const prevHash = n0.engine.log.get(0n).entryHash
    const prevDigest = Buffer.alloc(16)
    const entry = Buffer.from('bad-ev')
    const hBad = C.entryHash(1n, 5n, prevHash, prevDigest, entry)
    const badEvProp = {
      type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 5n,
      prevHash, prevDigest, entry, entryHash: hBad,
      parentQc: n0.engine.commitQc, newView: null,
    }
    const beforeWarn = n1.events.filter((e) => e.type === 'warn').length
    n1.store.inTransaction(() => n1.executor.run(c3.now, () => n1.engine.onMessage(badEvProp)))
    t.ok(n1.events.filter((e) => e.type === 'warn').length > beforeWarn, 'C15: rejected propose with entryView > view')
    t.equal(n1.engine.log.seq, 0n, 'C15: invalid entryView did not write to bft_log')
  } finally {
    c3.close()
  }
  t.end()
})

test('bft view-change: delayed Commit during active catchup defers cleanly (C14) and startup verifies stored QCs (C18)', (t) => {
  const c = createBftCluster(4, { viewTimeout: 1_000, rpcTimeout: 50, rpcMax: 2 })
  try {
    c.start()
    const ldr = c.leader()
    const n3 = c.instances.get('n3')
    c.isolated.add('n3')
    for (let i = 1; i <= 5; i++) {
      ldr.store.inTransaction(() => ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from(`m-${i}`))))
      c.stepAll(5)
    }
    t.equal(ldr.engine.commitSeq, 5n)

    // Unisolate n3 and start catchup toward commitQc(5), pausing before catchup finishes.
    c.isolated.delete('n3')
    c.queue.length = 0
    n3.store.inTransaction(() => n3.executor.run(c.now, () => n3.engine._startCatchup(ldr.engine.commitQc, 'n0')))
    t.ok(n3.engine.catchup !== null, 'n3 started multi-page catchup')

    // Leader commits seq 6 and a Commit(6) arrives at n3 WHILE n3.catchup is still active!
    ldr.store.inTransaction(() => ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from('m-6'))))
    // Step only non-n3 packets so ldr reaches commitSeq 6 while n3 still has catchup active.
    const savedN3Pkts = []
    let guard = 0
    while (ldr.engine.commitSeq < 6n && guard++ < 500) {
      const next = []
      while (c.queue.length > 0) {
        const pkt = c.queue.shift()
        if (pkt.to === 'n3') { savedN3Pkts.push(pkt); continue }
        next.push(pkt)
      }
      for (const pkt of next) {
        const target = c.instances.get(pkt.to)
        const decoded = target.engine && JSON.parse ? null : null
        void decoded
        c.queue.push(pkt)
      }
      c.isolated.add('n3')
      c.stepAll(5)
      c.isolated.delete('n3')
    }
    t.equal(ldr.engine.commitSeq, 6n, 'leader committed seq 6 while n3 catchup is in progress')
    t.ok(n3.engine.catchup !== null, 'n3 catchup still active')

    // Inject Commit(6) directly into n3 while catchup is active -> MUST defer into nextTargetQc, NOT crash!
    n3.store.inTransaction(() => n3.executor.run(c.now, () => {
      n3.engine.onMessage({ type: 'commit', from: 'n0', syncQc: ldr.engine.commitQc })
    }))
    t.equal(n3.engine.catchup.nextTargetQc?.seq, 6n, 'C14: Commit(6) deferred into catchup.nextTargetQc')

    // Resume message delivery -> n3 catches up cleanly all the way to seq 6!
    c.queue.push(...savedN3Pkts)
    c.stepAll(60)
    c.stepAll(60)
    t.equal(n3.engine.commitSeq, 6n, 'C14: n3 finished catchup cleanly to seq 6 without LOG_CORRUPT')

    // C18: Tamper a signature byte inside persisted bft_state.commit_qc -> BftEngine constructor throws LOG_CORRUPT!
    const badQc = {
      ...n3.store.log.state.commitQc,
      signatures: n3.store.log.state.commitQc.signatures.map(([id, sig], idx) => {
        if (idx !== 0) { return [id, sig] }
        const flipped = Buffer.from(sig)
        flipped[0] ^= 0xff
        return [id, flipped]
      }),
    }
    n3.store.inTransaction(() => n3.store.log.saveState({ commitQc: badQc }))
    n3.engine.stop()
    n3.store.close()
    n3.store.open()
    let startErr = null
    try {
      const freshEngine = new n3.engine.constructor(n3.host, { viewTimeout: 1_000 })
      n3.store.inTransaction(() => n3.executor.run(c.now, () => freshEngine.start()))
    } catch (err) {
      startErr = err
    }
    t.equal(startErr?.code, 10002 /* LOG_CORRUPT */, 'C18: BftEngine rejects forged stored commit_qc with LOG_CORRUPT')
  } finally {
    c.close()
  }
  t.end()
})

test('bft view-change: P-3 timed-out replica ignores Prepare(v) & never signs SyncVote(v); C-3 lockQc unlocks replicas cleanly', (t) => {
  // 1. P-3: Replica in VIEW_CHANGE (timeoutView === 0n) ignores Prepare(0, 1) so lockedQc and TimeoutVote(0) stay immutable!
  const c1 = createBftCluster(4, { viewTimeout: 1_000 })
  try {
    c1.start()
    const n0 = c1.instances.get('n0')
    const n1 = c1.instances.get('n1')
    const prevHash = n0.engine.log.get(0n).entryHash
    const prevDigest = Buffer.alloc(16)
    const entry = Buffer.from('late-prepare')
    const h1 = C.entryHash(1n, 0n, prevHash, prevDigest, entry)
    const pqc = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, h1, new Map([
      ['n0', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c1.secrets.get('n0'), c1.cid)],
      ['n1', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c1.secrets.get('n1'), c1.cid)],
      ['n2', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c1.secrets.get('n2'), c1.cid)],
    ]))

    let preparedCalls = 0
    n1.engine.onPrepared = () => { preparedCalls += 1 }
    n1.store.inTransaction(() => n1.executor.run(c1.now, () => {
      n1.engine.onMessage({
        type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
        prevHash, prevDigest, entry, entryHash: h1, parentQc: n0.engine.commitQc, newView: null,
      })
      n1.engine._triggerTimeout(0n)
    }))
    t.equal(n1.engine.log.state.timeoutView, 0n, 'P-3: n1 timed out of view 0')
    t.equal(n1.engine.lockedQc.seq, 0n, 'P-3: lockedQc is seq 0 before late Prepare')
    c1.queue.length = 0

    n1.store.inTransaction(() => n1.executor.run(c1.now, () => {
      n1.engine.onMessage({ type: 'prepare', from: 'n0', prepareQc: pqc })
      n1.engine.submitSyncVote(0n, 1n, h1, null)
    }))
    t.equal(n1.engine.lockedQc.seq, 0n, 'P-3: late Prepare(0, 1) did NOT mutate lockedQc after timeout(0)')
    t.equal(preparedCalls, 0, 'P-3: late Prepare(0, 1) did NOT fire onPrepared()')
    t.equal(c1.queue.length, 0, 'P-3: timed-out replica did NOT emit SyncVote(0, 1)')
  } finally {
    c1.close()
  }

  // 2. C-3: Leader n2 holds higher lockedQc = PrepareQC(1, 1, H_A) while TimeoutQC(1).highQc = PrepareQC(0, 1, H_B).
  // Leader attaches lockQc; honest replicas locked on PrepareQC(0, 1, H_B) unlock via bestQc = max(lockQc, highQc) and commit H_A!
  const c2 = createBftCluster(4, { viewTimeout: 1_000 })
  try {
    c2.start()
    const n0 = c2.instances.get('n0')
    const n1 = c2.instances.get('n1')
    const n2 = c2.instances.get('n2')
    const n3 = c2.instances.get('n3')
    const prevHash = n0.engine.log.get(0n).entryHash
    const prevDigest = Buffer.alloc(16)
    const entryB = Buffer.from('view0-val-B')
    const entryA = Buffer.from('view1-val-A')
    const hB = C.entryHash(1n, 0n, prevHash, prevDigest, entryB)
    const hA = C.entryHash(1n, 1n, prevHash, prevDigest, entryA)

    const pqcB = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, hB, new Map([
      ['n0', C.signPrepareVote(0n, 1n, prevHash, prevDigest, hB, c2.secrets.get('n0'), c2.cid)],
      ['n1', C.signPrepareVote(0n, 1n, prevHash, prevDigest, hB, c2.secrets.get('n1'), c2.cid)],
      ['n3', C.signPrepareVote(0n, 1n, prevHash, prevDigest, hB, c2.secrets.get('n3'), c2.cid)],
    ]))
    const pqcA = C.buildPrepareQc(1n, 1n, prevHash, prevDigest, hA, new Map([
      ['n1', C.signPrepareVote(1n, 1n, prevHash, prevDigest, hA, c2.secrets.get('n1'), c2.cid)],
      ['n2', C.signPrepareVote(1n, 1n, prevHash, prevDigest, hA, c2.secrets.get('n2'), c2.cid)],
      ['n3', C.signPrepareVote(1n, 1n, prevHash, prevDigest, hA, c2.secrets.get('n3'), c2.cid)],
    ]))

    // Lock n1 and n3 on PrepareQC(0, 1, H_B).
    for (const inst of [n1, n3]) {
      inst.store.inTransaction(() => inst.executor.run(c2.now, () => {
        inst.engine.onMessage({
          type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
          prevHash, prevDigest, entry: entryB, entryHash: hB, parentQc: n0.engine.commitQc, newView: null,
        })
        inst.engine.onMessage({ type: 'prepare', from: 'n0', prepareQc: pqcB })
      }))
    }
    // Lock n2 (view 2 leader) on PrepareQC(1, 1, H_A) with entryA in bft_log.
    n2.store.inTransaction(() => n2.executor.run(c2.now, () => {
      n2.engine.log.putEntry({ seq: 1n, entryView: 1n, prevHash, prevDigest, entry: entryA, entryHash: hA })
      n2.engine.lockedQc = pqcA
      n2.engine.log.saveState({ lockedQc: pqcA })
    }))
    c2.queue.length = 0

    // TimeoutQC(1) from n0, n1, n3 carries highQc = pqcB (view 0 < n2's lockedQc view 1)!
    const tqc1 = C.buildTimeoutQc(1n, [
      ['n0', null, C.signTimeoutVote(1n, null, c2.secrets.get('n0'), c2.cid)],
      ['n1', C.highQcRef(pqcB), C.signTimeoutVote(1n, pqcB, c2.secrets.get('n1'), c2.cid)],
      ['n3', C.highQcRef(pqcB), C.signTimeoutVote(1n, pqcB, c2.secrets.get('n3'), c2.cid)],
    ], pqcB)

    c2.isolated.add('n0')
    n2.store.inTransaction(() => n2.executor.run(c2.now, () => {
      n2.engine.onMessage({
        type: 'new_view', from: 'n1', view: 2n, timeoutQc: tqc1,
        highEntry: { seq: 1n, entryView: 0n, prevHash, prevDigest, entry: entryB, entryHash: hB },
      })
    }))
    c2.stepAll(50)
    t.equal(n2.engine.commitSeq, 1n, 'C-3: view 2 leader n2 committed seq 1 without livelock')
    t.equal(n2.engine.log.get(1n).entry.equals(entryA), true, 'C-3: n2 preserved its higher-view lockedQc entryA')
    t.equal(n1.engine.commitSeq, 1n, 'C-3: n1 unlocked from pqcB via lockQc and committed entryA')
    t.equal(n1.engine.log.get(1n).entry.equals(entryA), true, 'C-3: n1 converged on entryA')
    t.equal(n3.engine.commitSeq, 1n, 'C-3: n3 unlocked from pqcB via lockQc and committed entryA')
    t.equal(n3.engine.log.get(1n).entry.equals(entryA), true, 'C-3: n3 converged on entryA')
  } finally {
    c2.close()
  }
  t.end()
})

test('bft view-change: H-4 lagging node carries justifying commitQc in gossiped new_view; M-5 _onPropose passes matchedEntry & catchup clears stale pendingNewView', (t) => {
  // 1. H-4: N=7, Q=5. n0..n4 commit seq 1 (highQc = PrepareQC(0,1), commitQc = SyncQC(0,1)) while n5 & n6 lag at commitSeq=0.
  //    n0..n4 time out of view 0 with highEntry=null + commitQc=SyncQC(0,1); n5 forms TimeoutQC(0) and gossips new_view to n6!
  const c = createBftCluster(7, { viewTimeout: 1_000 })
  try {
    c.start()
    c.isolated.add('n5')
    c.isolated.add('n6')
    const ldr = c.leader()
    ldr.store.inTransaction(() => ldr.executor.run(c.now, () => ldr.engine.proposeEntry(Buffer.from('committed-seq-1'))))
    c.stepAll(10)
    t.equal(ldr.engine.commitSeq, 1n, 'H-4: n0..n4 committed seq 1')
    const sqc1 = ldr.engine.commitQc
    const pqc1 = ldr.engine.lockedQc
    const n5 = c.instances.get('n5')
    const n6 = c.instances.get('n6')
    t.equal(n5.engine.commitSeq, 0n, 'H-4: n5 lags at seq 0')
    t.equal(n6.engine.commitSeq, 0n, 'H-4: n6 lags at seq 0')

    // Deliver Q=5 valid Timeout(0) votes from n0..n4 (carrying highQc=pqc1, highEntry=null, commitQc=sqc1) directly to n5!
    c.isolated.delete('n5')
    c.isolated.delete('n6')
    c.queue.length = 0
    const n6WarnsBefore = n6.events.filter((e) => e.type === 'warn' && e.payload?.code === 10013 /* RPC_ILLEGAL */).length
    for (const id of ['n0', 'n1', 'n2', 'n3', 'n4']) {
      const sig = C.signTimeoutVote(0n, pqc1, c.secrets.get(id), c.cid)
      n5.store.inTransaction(() => n5.executor.run(c.now, () => {
        n5.engine.onMessage({ type: 'timeout', from: id, view: 0n, highQc: pqc1, highEntry: null, commitQc: sqc1, sig })
      }))
    }
    t.equal(n5.engine.view, 1n, 'H-4: lagging n5 completed TimeoutQC(0) and entered view 1')
    t.equal(n5.engine._bestCommitQc()?.seq, 1n, 'H-4: n5 retained highestSeenCommitQc(1) for gossip')

    // Step queued messages (including n5's gossiped new_view to n6!)
    c.stepAll(10)
    t.equal(n6.engine.view, 1n, 'H-4: lagging n6 accepted n5 gossiped new_view cleanly!')
    t.equal(
      n6.events.filter((e) => e.type === 'warn' && e.payload?.code === 10013 /* RPC_ILLEGAL */).length,
      n6WarnsBefore,
      'H-4: zero RPC_ILLEGAL warnings on lagging n6 when receiving gossiped new_view',
    )
  } finally {
    c.close()
  }

  // 2. M-5: _onPropose receiving msg matching validNewView.highQc preserves matchedEntry in _enterView!
  const c2 = createBftCluster(4, { viewTimeout: 1_000 })
  try {
    c2.start()
    const n0 = c2.instances.get('n0')
    const n3 = c2.instances.get('n3')
    const prevHash = n0.engine.log.get(0n).entryHash
    const prevDigest = Buffer.alloc(16)
    const payload = Buffer.from('matched-entry-m5')
    const h1 = C.entryHash(1n, 0n, prevHash, prevDigest, payload)
    const pqc1 = C.buildPrepareQc(0n, 1n, prevHash, prevDigest, h1, new Map([
      ['n0', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c2.secrets.get('n0'), c2.cid)],
      ['n1', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c2.secrets.get('n1'), c2.cid)],
      ['n2', C.signPrepareVote(0n, 1n, prevHash, prevDigest, h1, c2.secrets.get('n2'), c2.cid)],
    ]))
    const tqc0 = C.buildTimeoutQc(0n, [
      ['n0', C.highQcRef(pqc1), C.signTimeoutVote(0n, pqc1, c2.secrets.get('n0'), c2.cid)],
      ['n1', null, C.signTimeoutVote(0n, null, c2.secrets.get('n1'), c2.cid)],
      ['n2', null, C.signTimeoutVote(0n, null, c2.secrets.get('n2'), c2.cid)],
    ], pqc1)
    n3.store.inTransaction(() => n3.executor.run(c2.now, () => {
      n3.engine.onMessage({
        type: 'propose', from: 'n1', view: 1n, seq: 1n, entryView: 0n,
        prevHash, prevDigest, entry: payload, entryHash: h1,
        parentQc: n0.engine.commitQc, newView: tqc0,
      })
    }))
    t.equal(n3.engine.view, 1n, 'M-5: n3 entered view 1 via propose')
    t.ok(n3.engine.lastHighEntry?.entry.equals(payload), 'M-5: _onPropose passed matchedEntry into _enterView instead of null')
  } finally {
    c2.close()
  }
  t.end()
})

test('bft view-change: S-2 restarted leader with same-view lockedQc rotates cleanly, P-2 un-exiles single replica, S-4 slow catchup & S-10 forgotPeers reset', (t) => {
  // --- 1. S-2: Fast-restarted leader with lockedQc.view === this.view rotates cleanly with ZERO QC_INVALID warnings! ---
  const c1 = createBftCluster(4, { viewTimeout: 300, retryMs: 30 })
  try {
    c1.start()
    const n0 = c1.instances.get('n0')
    // Intercept sync_vote so PrepareQC(0, 1) forms & persists on n0, then crash-restart n0 BEFORE SyncQC commits!
    const origOuts = new Map()
    for (const [id, inst] of c1.instances) {
      const orig = inst.host.output
      origOuts.set(id, orig)
      inst.host.output = (to, msg) => {
        if (msg.type === 'sync_vote' && msg.view === 0n && msg.seq === 1n) { return }
        orig(to, msg)
      }
    }
    const payload = Buffer.from('s2-locked-in-view-0')
    n0.store.inTransaction(() => n0.executor.run(c1.now, () => n0.engine.proposeEntry(payload)))
    c1.stepAll(10)
    t.equal(n0.engine.lockedQc?.view, 0n, 'S-2: n0 persisted lockedQc in view 0')
    t.equal(n0.engine.lockedQc?.seq, 1n, 'S-2: n0 lockedQc is at seq 1')
    t.equal(n0.engine.commitSeq, 0n, 'S-2: seq 1 not yet committed')

    // Restore sync_vote delivery on peers and simulate fast crash-restart of n0 in view 0!
    for (const [id, inst] of c1.instances) {
      inst.host.output = origOuts.get(id)
    }
    n0.engine.stop()
    n0.store.close()
    n0.store.open()
    n0.engine = new n0.engine.constructor(n0.host, { viewTimeout: 300, retryMs: 30 })
    n0.store.inTransaction(() => n0.executor.run(c1.now, () => n0.engine.start()))
    c1.stepAll(40)

    const qcInvalidWarns = [...c1.instances.values()].flatMap((i) =>
      i.events.filter((e) => e.type === 'warn' && e.payload?.code === 10037 /* QC_INVALID */),
    )
    t.equal(qcInvalidWarns.length, 0, 'S-2: ZERO QC_INVALID warnings across all replicas after same-view lockedQc leader restart')
    t.equal(c1.instances.get('n1').engine.commitView, 1n, 'S-2: cluster rotated cleanly to view 1 leader n1')
    t.equal(c1.instances.get('n1').engine.commitSeq >= 1n, true, 'S-2: locked seq 1 committed cleanly in view 1')
    t.equal(c1.instances.get('n1').engine.log.get(1n).entry.equals(payload), true, 'S-2: locked payload preserved intact')
  } finally {
    c1.close()
  }

  // --- 2. P-2 Option A: Sticky leader voluntarily un-exiles a single honest replica stuck at timeout_view === 0 ---
  const c2 = createBftCluster(4, { viewTimeout: 300, retryMs: 30 })
  try {
    c2.start()
    const n3 = c2.instances.get('n3')
    // Exile ONLY n3 in view 0 (simulating a brief partition that persisted timeout_view = 0n).
    n3.store.inTransaction(() => n3.executor.run(c2.now, () => n3.engine._triggerTimeout(0n)))
    t.equal(n3.engine.state, 'view_change', 'P-2: n3 is exiled in VIEW_CHANGE at view 0')
    t.equal(c2.instances.get('n0').engine.state, 'leader', 'P-2: n0 remains sticky leader at view 0')

    // Advance clock past grace = 2 * viewTimeout (600 ms) so sticky leader n0 triggers voluntary view_advance(0)!
    c2.stepAll(750)
    t.equal(c2.instances.get('n1').engine.view >= 1n, true, 'P-2: sticky leader cleanly rotated cluster to view >= 1')
    t.equal(n3.engine.view >= 1n, true, 'P-2: exiled n3 joined view >= 1')
    t.notEqual(n3.engine.state, 'view_change', 'P-2: n3 is no longer exiled in VIEW_CHANGE!')
    t.equal(n3.engine.log.state.timeoutView < n3.engine.view, true, 'P-2: n3 can vote again in new view')
  } finally {
    c2.close()
  }

  // --- 3. S-4: Multi-page backward catch-up exceeding viewChangeTimeout does NOT wedge replica in VIEW_CHANGE ---
  const c3 = createBftCluster(4, { viewTimeout: 300, retryMs: 30, rpcMax: 1 })
  try {
    c3.start()
    c3.isolated.add('n3')
    const n0 = c3.instances.get('n0')
    for (let i = 1; i <= 5; i++) {
      n0.store.inTransaction(() => n0.executor.run(c3.now, () => n0.engine.proposeEntry(Buffer.from(`s4-${i}`))))
      c3.stepAll(10)
    }
    t.equal(n0.engine.commitSeq, 5n, 'S-4: leader committed 5 entries while n3 was isolated')
    // Rotate {n0, n1, n2} = Q=3 cleanly to view 1 (leader n1) so n3 enters view 1 via heartbeat (viewChangeTimeout = 100 ms!).
    n0.store.inTransaction(() => n0.executor.run(c3.now, () => n0.engine._executeExileAdvance()))
    c3.stepAll(30)
    const n1 = c3.instances.get('n1')
    t.equal(n1.engine.view, 1n, 'S-4: cluster rotated to view 1')
    t.equal(n1.engine.commitView, 1n, 'S-4: view 1 committed')
    c3.isolated.delete('n3')

    // Intercept catchup_res to n3 and delay delivery by 50 ms per page (5 pages = 250 ms > viewChangeTimeout 100 ms!).
    const delayed = []
    for (const [id, inst] of c3.instances) {
      if (id === 'n3') { continue }
      const orig = inst.host.output
      inst.host.output = (to, msg) => {
        if (to === 'n3' && msg.type === 'catchup_res') {
          delayed.push({ at: c3.now + 50, deliver: () => orig(to, msg) })
          return
        }
        orig(to, msg)
      }
    }
    const n3 = c3.instances.get('n3')
    for (let step = 0; step < 50; step++) {
      c3.stepAll(10)
      for (let i = delayed.length - 1; i >= 0; i--) {
        if (delayed[i].at <= c3.now) {
          const item = delayed.splice(i, 1)[0]
          item.deliver()
        }
      }
      c3.stepAll(0)
      if (n3.engine.commitSeq >= n1.engine.commitSeq) { break }
    }
    t.equal(n3.engine.commitSeq, n1.engine.commitSeq, 'S-4: n3 completed slow multi-page catch-up')
    t.equal(n3.engine.state, 'replica', 'S-4: n3 stayed REPLICA (NOT wedged in VIEW_CHANGE!)')
    t.equal(n3.engine.log.state.timeoutView < n3.engine.view, true, 'S-4: n3 did NOT persist timeout_view = 1')
  } finally {
    c3.close()
  }

  // --- 4. S-10: BftEngine._onCatchupRes clears forgotPeers on verified progress (no false REPAIR_NO_REPL) ---
  const c4 = createBftCluster(4, { viewTimeout: 1_000, rpcMax: 1 })
  try {
    c4.start()
    c4.isolated.add('n3')
    const n0 = c4.instances.get('n0')
    for (let i = 1; i <= 3; i++) {
      n0.store.inTransaction(() => n0.executor.run(c4.now, () => n0.engine.proposeEntry(Buffer.from(`s10-${i}`))))
      c4.stepAll(10)
    }
    const sqc3 = n0.engine.commitQc
    const n3 = c4.instances.get('n3')
    let forgotTriggered = false
    n3.engine.onReplicationForgotten = () => { forgotTriggered = true }

    // Start catchup on n3 manually; peers order is ['n0', 'n1', 'n2'].
    n3.store.inTransaction(() => n3.executor.run(c4.now, () => n3.engine._tryApplyCommitQc(sqc3, 'n0')))
    // 1) n0 lies with forgot: true at seq 3 -> forgotPeers = {n0} (size 1 < b+1=2), rotates to n1!
    const cid1 = n3.engine.catchup.cid
    n3.store.inTransaction(() => n3.executor.run(c4.now, () => {
      n3.engine.onMessage({ type: 'catchup_res', from: 'n0', cid: cid1, entries: [], forgot: true })
    }))
    t.equal(n3.engine.catchup.forgotPeers.size, 1, 'S-10: recorded n0 forgot claim at seq 3')
    // 2) n1 serves valid seq 3 -> MUST clear forgotPeers on progress!
    const row3 = n0.engine.log.get(3n)
    const cid2 = n3.engine.catchup.cid
    n3.store.inTransaction(() => n3.executor.run(c4.now, () => {
      n3.engine.onMessage({ type: 'catchup_res', from: 'n1', cid: cid2, entries: [row3], forgot: false })
    }))
    t.equal(n3.engine.catchup.forgotPeers.size, 0, 'S-10: verified progress at seq 3 cleared stale forgotPeers!')
    // 3) Now n1 legitimately pruned seq 2 and returns forgot: true at seq 2 -> size is 1 (not 2!), NO false halt!
    const cid3 = n3.engine.catchup.cid
    n3.store.inTransaction(() => n3.executor.run(c4.now, () => {
      n3.engine.onMessage({ type: 'catchup_res', from: 'n1', cid: cid3, entries: [], forgot: true })
    }))
    t.equal(forgotTriggered, false, 'S-10: 1 stale Byzantine forgot + 1 later honest forgot did NOT falsely trigger REPAIR_NO_REPL!')
    // 4) n2 finishes seq 2 and seq 1 cleanly!
    const cid4 = n3.engine.catchup.cid
    n3.store.inTransaction(() => n3.executor.run(c4.now, () => {
      n3.engine.onMessage({ type: 'catchup_res', from: 'n2', cid: cid4, entries: [n0.engine.log.get(2n)], forgot: false })
    }))
    const cid5 = n3.engine.catchup.cid
    n3.store.inTransaction(() => n3.executor.run(c4.now, () => {
      n3.engine.onMessage({ type: 'catchup_res', from: 'n2', cid: cid5, entries: [n0.engine.log.get(1n)], forgot: false })
    }))
    t.equal(n3.engine.commitSeq, 3n, 'S-10: n3 finished catch-up cleanly to seq 3')
  } finally {
    c4.close()
  }
  t.end()
})

test('bft view-change: C-1 viewTimer freeze blocked, C-3 immutable TimeoutVote, C-4 catchup ordering, P-2 backoff, P-3 propose_req, C-10/C-11', (t) => {
  // --- 1. C-1: Faulty leader replaying committed Propose(0,0) or duplicate Propose(0,1) cannot freeze view ---
  const c1 = createBftCluster(4, { viewTimeout: 200, retryMs: 30 })
  try {
    c1.start()
    const n0 = c1.instances.get('n0')
    const n1 = c1.instances.get('n1')
    const n2 = c1.instances.get('n2')
    const n3 = c1.instances.get('n3')
    // Simulate stalled client work on honest replicas while faulty n0 spams old committed Propose(0, 0) every 50ms!
    for (const inst of [n1, n2, n3]) {
      inst.engine.hasStalledClientWork = () => true
    }
    const row0 = n0.engine.log.get(0n)
    const oldProp0 = {
      type: 'propose', from: 'n0', view: 0n, seq: 0n, entryView: 0n,
      prevHash: row0.prevHash, prevDigest: row0.prevDigest, entry: row0.entry,
      entryHash: row0.entryHash, parentQc: null, newView: null,
    }
    for (let i = 0; i < 12; i++) {
      for (const inst of [n1, n2, n3]) {
        inst.store.inTransaction(() => inst.executor.run(c1.now, () => inst.engine.onMessage(oldProp0)))
      }
      c1.stepAll(40)
    }
    t.ok(n1.engine.view >= 1n, 'C-1: replaying committed Propose(0, 0) did NOT freeze honest replicas in view 0!')
  } finally {
    c1.close()
  }

  // --- 2. C-3: Honest node in VIEW_CHANGE never signs a second conflicting TimeoutVote(v) after catch-up clears lockedQc ---
  const c3 = createBftCluster(4, { viewTimeout: 300, retryMs: 30 })
  try {
    c3.start()
    const n0 = c3.instances.get('n0')
    const n1 = c3.instances.get('n1')
    // Lock n1 on PrepareQC(0, 1) of entryA (uncommitted), put n1 in VIEW_CHANGE(0), capture all emitted Timeout(0) sigs.
    const row0 = n0.engine.log.get(0n)
    const entryA = Buffer.from('c3-entryA')
    const hA = C.entryHash(1n, 0n, row0.entryHash, Buffer.alloc(16), entryA)
    const pqcA = C.buildPrepareQc(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, new Map([
      ['n0', C.signPrepareVote(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, c3.secrets.get('n0'), c3.cid)],
      ['n1', C.signPrepareVote(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, c3.secrets.get('n1'), c3.cid)],
      ['n2', C.signPrepareVote(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, c3.secrets.get('n2'), c3.cid)],
    ]))
    n1.store.inTransaction(() => n1.executor.run(c3.now, () => {
      n1.engine.lockedQc = pqcA
      n1.engine.log.saveState({ lockedQc: pqcA })
    }))
    const timeoutSigs = new Set()
    const origOut = n1.host.output
    n1.host.output = (to, msg) => {
      if (msg.type === 'timeout' && msg.view === 0n) {
        timeoutSigs.add(Buffer.from(msg.sig).toString('hex'))
      }
      origOut(to, msg)
    }
    n1.store.inTransaction(() => n1.executor.run(c3.now, () => n1.engine._triggerTimeout(0n)))
    // Clear lockedQc while still in view 0 and re-invoke _triggerTimeout(0n) + step timers!
    n1.store.inTransaction(() => n1.executor.run(c3.now, () => {
      n1.engine.lockedQc = null
      n1.engine._triggerTimeout(0n)
    }))
    c3.stepAll(150)
    t.equal(timeoutSigs.size, 1, 'C-3: honest node emitted strictly ONE immutable TimeoutVote(0) signature even after lockedQc changed!')
  } finally {
    c3.close()
  }

  // --- 3. C-4: _onCatchupRes updates commitSeq & clears superseded lockedQc BEFORE _enterView triggers _triggerTimeout ---
  const c4 = createBftCluster(4, { viewTimeout: 1_000 })
  try {
    c4.start()
    const n0 = c4.instances.get('n0')
    const n3 = c4.instances.get('n3')
    const row0 = n0.engine.log.get(0n)
    // Give n3 an aborted lockedQc(0, 1, A) and 2 pre-buffered futureTimeouts for view 1!
    const entryA = Buffer.from('c4-aborted-A')
    const hA = C.entryHash(1n, 0n, row0.entryHash, Buffer.alloc(16), entryA)
    const pqcA = C.buildPrepareQc(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, new Map([
      ['n0', C.signPrepareVote(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, c4.secrets.get('n0'), c4.cid)],
      ['n1', C.signPrepareVote(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, c4.secrets.get('n1'), c4.cid)],
      ['n2', C.signPrepareVote(0n, 1n, row0.entryHash, Buffer.alloc(16), hA, c4.secrets.get('n2'), c4.cid)],
    ]))
    const entryB = Buffer.from('c4-committed-B')
    const hB = C.entryHash(1n, 1n, row0.entryHash, Buffer.alloc(16), entryB)
    const sqcB = C.buildSyncQc(1n, 1n, hB, null, new Map([
      ['n0', C.signSyncVote(1n, 1n, hB, null, c4.secrets.get('n0'), c4.cid)],
      ['n1', C.signSyncVote(1n, 1n, hB, null, c4.secrets.get('n1'), c4.cid)],
      ['n2', C.signSyncVote(1n, 1n, hB, null, c4.secrets.get('n2'), c4.cid)],
    ]))
    let emittedT1 = null
    const origN3Out = n3.host.output
    n3.host.output = (to, msg) => {
      if (msg.type === 'timeout' && msg.view === 1n && !emittedT1) { emittedT1 = msg }
      origN3Out(to, msg)
    }
    n3.store.inTransaction(() => n3.executor.run(c4.now, () => {
      n3.engine.lockedQc = pqcA
      n3.engine.log.saveState({ lockedQc: pqcA })
      // Buffer 2 futureTimeouts for view 1 (ampThreshold = 2 on N=4).
      for (const peer of ['n0', 'n1']) {
        const sig = C.signTimeoutVote(1n, null, c4.secrets.get(peer), c4.cid)
        n3.engine.futureTimeouts.set(peer, { view: 1n, ref: null, sig, highQc: null, highEntry: null })
      }
      // Start catchup to sqcB (view 1, seq 1) and deliver row B!
      n3.engine._startCatchup(sqcB, 'n0')
      const cid = n3.engine.catchup.cid
      n3.engine.onMessage({
        type: 'catchup_res', from: 'n0', cid, forgot: false,
        entries: [{ seq: 1n, entryView: 1n, prevHash: row0.entryHash, prevDigest: Buffer.alloc(16), entry: entryB, entryHash: hB }],
      })
    }))
    t.ok(emittedT1 !== null, 'C-4: n3 entered view 1 and triggered Timeout(1) from buffered futureTimeouts')
    t.equal(emittedT1?.highQc, null, 'C-4: Timeout(1) cleared aborted lockedQc(A) BEFORE _enterView triggered _triggerTimeout!')
    t.equal(emittedT1?.commitQc?.seq, 1n, 'C-4: Timeout(1) advertised updated commitQc(1) instead of stale commitQc(0)!')
  } finally {
    c4.close()
  }

  // --- 4. P-2 Option A: Cluster-wide per-peer backoff prevents 1 faulty peer from thrashing views on N=7 ---
  const cp2 = createBftCluster(7, { viewTimeout: 200, retryMs: 25 })
  try {
    cp2.start()
    const n6 = cp2.instances.get('n6')
    // Faulty peer n6 repeatedly sends signed Timeout(currentView) in every view for 2_000 ms!
    for (let step = 0; step < 80; step++) {
      const curView = cp2.instances.get('n0').engine.view
      const sig = C.signTimeoutVote(curView, null, cp2.secrets.get('n6'), cp2.cid)
      for (const [id, inst] of cp2.instances) {
        if (id === 'n6') { continue }
        inst.store.inTransaction(() => inst.executor.run(cp2.now, () => {
          inst.engine.onMessage({ type: 'timeout', from: 'n6', view: curView, highQc: null, highEntry: null, commitQc: null, sig })
        }))
      }
      cp2.stepAll(25)
    }
    const finalView = cp2.instances.get('n0').engine.view
    t.ok(finalView <= 2n, `P-2: cluster-wide per-peer backoff throttled 1 faulty peer to view=${finalView} (<= 2, zero thrashing!)`)
    void n6
  } finally {
    cp2.close()
  }

  // --- 5. P-3 Option A: Dropped Propose + post-PrepareVote crash recovers in 1 RTT via propose_req! ---
  const cp3 = createBftCluster(4, { viewTimeout: 1_000, retryMs: 30 })
  try {
    cp3.start()
    const n0 = cp3.instances.get('n0')
    const n3 = cp3.instances.get('n3')
    let droppedFirstPropose = false
    let proposeReqSeen = false
    const origN0Out = n0.host.output
    n0.host.output = (to, msg) => {
      if (to === 'n3' && msg.type === 'propose' && msg.seq === 1n && !droppedFirstPropose) {
        droppedFirstPropose = true
        return // drop Propose to n3!
      }
      if (msg.type === 'prepare' && msg.prepareQc?.seq === 1n) {
        // Isolate n2 right as PrepareQC(0, 1) forms (1 post-prepare crash!)
        cp3.isolated.add('n2')
      }
      origN0Out(to, msg)
    }
    const origN3Out = n3.host.output
    n3.host.output = (to, msg) => {
      if (msg.type === 'propose_req') { proposeReqSeen = true }
      origN3Out(to, msg)
    }
    n0.store.inTransaction(() => n0.executor.run(cp3.now, () => n0.engine.proposeEntry(Buffer.from('p3-pull'))))
    cp3.stepAll(0)
    t.equal(droppedFirstPropose, true, 'P-3: dropped initial Propose to n3')
    t.equal(proposeReqSeen, true, 'P-3: n3 sent propose_req upon receiving Prepare(PrepareQC) without local row')
    t.equal(n0.engine.commitSeq, 1n, 'P-3: {n0, n1, n3} committed seq 1 in view 0 without view timeout!')
    t.equal(n0.engine.view, 0n, 'P-3: stayed in view 0 cleanly')
    t.equal(n3.engine.commitSeq, 1n, 'P-3: n3 pulled entry and committed seq 1')
  } finally {
    cp3.close()
  }

  // --- 6. C-10 & C-11: Catch-up empty-response backoff + highestSeenCommitQc persistence across restart ---
  const c10 = createBftCluster(4, { viewTimeout: 1_000, retryMs: 50 })
  try {
    c10.start()
    c10.isolated.add('n3')
    const n0 = c10.instances.get('n0')
    n0.store.inTransaction(() => n0.executor.run(c10.now, () => n0.engine.proposeEntry(Buffer.from('c11-row'))))
    c10.stepAll(10)
    const sqc1 = n0.engine.commitQc
    const n3 = c10.instances.get('n3')

    // C-10: Start catchup on n3; reply entries=[] from all 3 peers -> verify backoff timer armed (no tight storm)!
    let reqCount = 0
    const origOut = n3.host.output
    n3.host.output = (to, msg) => {
      if (msg.type === 'catchup_req') { reqCount++ }
      origOut(to, msg)
    }
    n3.store.inTransaction(() => n3.executor.run(c10.now, () => n3.engine._tryApplyCommitQc(sqc1, 'n0')))
    for (const peer of ['n0', 'n1', 'n2']) {
      const cid = n3.engine.catchup.cid
      n3.store.inTransaction(() => n3.executor.run(c10.now, () => {
        n3.engine.onMessage({ type: 'catchup_res', from: peer, cid, entries: [], forgot: false })
      }))
    }
    t.equal(reqCount, 3, 'C-10: tried each peer once then backed off via timer instead of tight packet storm!')
    t.equal(n3.engine.catchup.cid, null, 'C-10: awaiting retryMs backoff timer before next catchup round')

    // C-11: Simulate crash-restart of n3 before catch-up finishes -> highest_commit_qc persisted & catchup resumes on start()!
    n3.engine.stop()
    n3.store.close()
    n3.store.open()
    n3.host.output = origOut
    c10.isolated.delete('n3')
    n3.engine = new n3.engine.constructor(n3.host, { viewTimeout: 1_000, retryMs: 50 })
    t.equal(n3.engine.highestSeenCommitQc?.seq, 1n, 'C-11: restored persisted highest_commit_qc(1) from DB1 across restart!')
    n3.store.inTransaction(() => n3.executor.run(c10.now, () => n3.engine.start()))
    c10.stepAll(30)
    t.equal(n3.engine.commitSeq, 1n, 'C-11: restarted n3 automatically resumed catch-up from persisted highest_commit_qc!')
  } finally {
    c10.close()
  }

  // --- 7. Round-6: S-1/P-3 (propose_req storm prevention + higher-view PrepareQC unlock),
  //        S-4 (persisted TimeoutVote across crash-restart), S-7 (exile timer reschedule + SyncQC backoff clear),
  //        P-2 (equivocation warn emission), S-13 (parentQc sig check + pre-_enterView guard) ---
  // (a) S-1: Equivocation suppresses propose_req (0 storm), and higher-view PrepareQC unlocks stale lock in 1 RTT!
  const cs1 = createBftCluster(4, { viewTimeout: 1_000, retryMs: 50 })
  try {
    cs1.start()
    const n0 = cs1.instances.get('n0')
    const n1 = cs1.instances.get('n1')
    const n2 = cs1.instances.get('n2')
    const n3 = cs1.instances.get('n3')
    const pred = n0.store.log.get(0n)

    // Same-view equivocation on n3: n3 votes forkA, leader sends forkB -> equivocation warn AND 0 propose_req on Prepare(forkB)!
    const n3Warns = []
    n3.host.warn = (err) => n3Warns.push(err)
    let n3ProposeReqs = 0
    const origN3Out = n3.host.output
    n3.host.output = (to, msg) => {
      if (msg.type === 'propose_req') { n3ProposeReqs++ }
      origN3Out(to, msg)
    }
    const forkA = Buffer.from('s1-fork-A')
    const forkB = Buffer.from('s1-fork-B')
    const hashA = C.entryHash(1n, 0n, pred.entryHash, util.ZERO_HASH, forkA)
    const hashB = C.entryHash(1n, 0n, pred.entryHash, util.ZERO_HASH, forkB)
    n3.store.inTransaction(() => n3.executor.run(cs1.now, () => {
      n3.engine.onMessage({
        type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
        prevHash: pred.entryHash, prevDigest: util.ZERO_HASH,
        entry: forkA, entryHash: hashA, parentQc: n0.engine.commitQc, newView: null,
      })
      n3.engine.onMessage({
        type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
        prevHash: pred.entryHash, prevDigest: util.ZERO_HASH,
        entry: forkB, entryHash: hashB, parentQc: n0.engine.commitQc, newView: null,
      })
    }))
    t.equal(n3Warns.some((w) => w.code === Err.BFT_ILLEGAL && /equivocation/i.test(w.message)), true, 'P-2: leader equivocation emitted BFT_ILLEGAL warn')
    // Now deliver valid PrepareQC(0, 1, forkB) to n3 -> MUST suppress propose_req (0 storm)!
    const sigsB = new Map()
    for (const id of ['n0', 'n1', 'n2']) {
      sigsB.set(id, C.signPrepareVote(0n, 1n, pred.entryHash, util.ZERO_HASH, hashB, cs1.secrets.get(id), cs1.cid))
    }
    const pqcB = C.buildPrepareQc(0n, 1n, pred.entryHash, util.ZERO_HASH, hashB, sigsB)
    n3.store.inTransaction(() => n3.executor.run(cs1.now, () => {
      n3.engine.onMessage({ type: 'prepare', from: 'n0', prepareQc: pqcB })
    }))
    t.equal(n3ProposeReqs, 0, 'S-1: equivocated replica sent 0 propose_req messages (zero packet storm!)')

    // S-13a: parentQc with corrupted signature matching commitQc metadata MUST emit QC_INVALID!
    const badPqc = {
      ...n0.engine.commitQc,
      signatures: n0.engine.commitQc.signatures.map(([id, sig], idx) => [id, idx === 0 ? Buffer.alloc(64, 0xaa) : sig]),
    }
    const prevWarnCount = n3Warns.length
    n3.store.inTransaction(() => n3.executor.run(cs1.now, () => {
      n3.engine.onMessage({
        type: 'propose', from: 'n0', view: 0n, seq: 1n, entryView: 0n,
        prevHash: pred.entryHash, prevDigest: util.ZERO_HASH,
        entry: forkA, entryHash: hashA, parentQc: badPqc, newView: null,
      })
    }))
    t.equal(n3Warns.slice(prevWarnCount).some((w) => w.code === Err.QC_INVALID), true, 'S-13: corrupted parentQc signature emitted QC_INVALID instead of being skipped')

    // S-13b: Propose for view 1 with uncommitted newView.highQc withholding highEntry must NOT enter view 1!
    const tqVotes0 = ['n0', 'n1', 'n2'].map((id) => [
      id, C.highQcRef(pqcB), C.signTimeoutVote(0n, pqcB, cs1.secrets.get(id), cs1.cid),
    ])
    const tqcWithHigh = C.buildTimeoutQc(0n, tqVotes0, pqcB)
    const forkC = Buffer.from('s13-fork-C')
    const hashC = C.entryHash(1n, 1n, pred.entryHash, util.ZERO_HASH, forkC)
    n3.store.inTransaction(() => n3.executor.run(cs1.now, () => {
      n3.engine.onMessage({
        type: 'propose', from: 'n1', view: 1n, seq: 1n, entryView: 1n,
        prevHash: pred.entryHash, prevDigest: util.ZERO_HASH,
        entry: forkC, entryHash: hashC, parentQc: n0.engine.commitQc, newView: tqcWithHigh,
      })
    }))
    t.equal(n3.engine.view, 0n, 'S-13: rejected propose with conflicting/uncommitted newView.highQc BEFORE _enterView')

    // P-3 + S-1: Stale lower-view lockedQc(0, 1, forkA) unlocks cleanly on valid Prepare(PrepareQC(1, 1, noop)) via 1 propose_req!
    const sigsA = new Map()
    for (const id of ['n0', 'n1', 'n3']) {
      sigsA.set(id, C.signPrepareVote(0n, 1n, pred.entryHash, util.ZERO_HASH, hashA, cs1.secrets.get(id), cs1.cid))
    }
    const pqcA = C.buildPrepareQc(0n, 1n, pred.entryHash, util.ZERO_HASH, hashA, sigsA)
    n3.engine.lockedQc = pqcA
    n3.store.inTransaction(() => n3.store.log.saveState({ lockedQc: pqcA }))
    const nullVotes = ['n0', 'n1', 'n2'].map((id) => [
      id, null, C.signTimeoutVote(0n, null, cs1.secrets.get(id), cs1.cid),
    ])
    const tqcNull = C.buildTimeoutQc(0n, nullVotes, null)
    let droppedToN3 = false
    let n1PrepareReplies = 0
    const origN1Out = n1.host.output
    n1.host.output = (to, msg) => {
      if (to === 'n3' && msg.type === 'propose' && msg.seq === 1n && !droppedToN3) {
        droppedToN3 = true
        return
      }
      if (to === 'n3' && msg.type === 'prepare' && msg.prepareQc?.seq === 1n) {
        n1PrepareReplies++
        cs1.isolated.add('n2')
      }
      origN1Out(to, msg)
    }
    n3ProposeReqs = 0
    for (const inst of [n0, n2, n3]) {
      inst.store.inTransaction(() => inst.executor.run(cs1.now, () => inst.engine._enterView(1n, tqcNull, null)))
    }
    cs1.queue.length = 0
    // Entering view 1 on leader n1 naturally proposes the view-1 no-op at seq 1 (conflicting with n3's stale forkA lock!).
    n1.store.inTransaction(() => n1.executor.run(cs1.now, () => n1.engine._enterView(1n, tqcNull, null)))
    cs1.stepAll(0)
    const hashNoop = C.entryHash(1n, 1n, pred.entryHash, util.ZERO_HASH, Buffer.alloc(0))
    t.equal(n3ProposeReqs, 1, 'S-1 + P-3: stale-locked n3 sent exactly 1 propose_req (zero storm!)')
    t.equal(n1PrepareReplies, 1, 'S-1: leader _onProposeReq replied with Propose ONLY (did not re-send Prepare!)')
    t.equal(n3.engine.commitSeq, 1n, 'P-3: n3 unlocked stale lock via valid higher-view PrepareQC and committed seq 1!')
    t.ok(n3.store.log.get(1n).entryHash.equals(hashNoop), 'P-3: n3 committed view-1 no-op cleanly')
  } finally {
    cs1.close()
  }

  // (b) S-4: Persisted TimeoutVote(v) prevents honest equivocation across crash-restart in VIEW_CHANGE(v)!
  const cs4 = createBftCluster(4, { viewTimeout: 500, retryMs: 50 })
  try {
    cs4.start()
    const n0 = cs4.instances.get('n0')
    const n2 = cs4.instances.get('n2')
    const pred = n0.store.log.get(0n)
    const forkA = Buffer.from('s4-fork-A')
    const forkB = Buffer.from('s4-fork-B')
    const hashA = C.entryHash(1n, 0n, pred.entryHash, util.ZERO_HASH, forkA)
    const hashB = C.entryHash(1n, 0n, pred.entryHash, util.ZERO_HASH, forkB)
    const sigsA = new Map()
    for (const id of ['n0', 'n1', 'n2']) {
      sigsA.set(id, C.signPrepareVote(0n, 1n, pred.entryHash, util.ZERO_HASH, hashA, cs4.secrets.get(id), cs4.cid))
    }
    const pqcA = C.buildPrepareQc(0n, 1n, pred.entryHash, util.ZERO_HASH, hashA, sigsA)
    n2.store.inTransaction(() => {
      n2.store.log.putEntry({ seq: 1n, entryView: 0n, prevHash: pred.entryHash, prevDigest: util.ZERO_HASH, entry: forkA, entryHash: hashA })
      n2.store.log.saveState({ lockedQc: pqcA })
      n2.engine.lockedQc = pqcA
    })
    const votesBefore = []
    n2.host.output = (_to, msg) => { if (msg.type === 'timeout') { votesBefore.push(msg) } }
    n2.store.inTransaction(() => n2.executor.run(cs4.now, () => n2.engine._triggerTimeout(0n)))
    t.ok(votesBefore.length >= 1 && votesBefore[0].highQc?.seq === 1n, 'S-4: initial TimeoutVote(0) carried lockedQc(0, 1, forkA)')
    const origSig = Buffer.from(votesBefore[0].sig)

    // Supersede forkA with committed forkB (clears lockedQc = null while staying in view 0, timeoutView = 0)
    const syncSigsB = new Map()
    for (const id of ['n0', 'n1', 'n3']) {
      syncSigsB.set(id, C.signSyncVote(0n, 1n, hashB, null, cs4.secrets.get(id), cs4.cid))
    }
    const sqcB = C.buildSyncQc(0n, 1n, hashB, null, syncSigsB)
    n2.store.inTransaction(() => {
      n2.store.log.putEntry({ seq: 1n, entryView: 0n, prevHash: pred.entryHash, prevDigest: util.ZERO_HASH, entry: forkB, entryHash: hashB })
      n2.executor.run(cs4.now, () => n2.engine._tryApplyCommitQc(sqcB, 'n0'))
    })
    t.equal(n2.engine.lockedQc, null, 'S-4: lockedQc cleared to null after superseded forkB committed')

    // Crash and restart n2 from DB1 -> start() MUST rebroadcast exact same TimeoutVote(0, forkA, origSig)!
    n2.engine.stop()
    n2.store.close()
    n2.store.open()
    const votesAfter = []
    n2.host.output = (_to, msg) => { if (msg.type === 'timeout') { votesAfter.push(msg) } }
    n2.engine = new n2.engine.constructor(n2.host, { viewTimeout: 500, retryMs: 50 })
    n2.store.inTransaction(() => n2.executor.run(cs4.now, () => n2.engine.start()))
    t.ok(votesAfter.length >= 1, 'S-4: restarted n2 rebroadcast TimeoutVote(0)')
    t.equal(votesAfter[0].highQc?.seq, 1n, 'S-4: restarted n2 preserved original highQc(1) instead of equivocating with null!')
    t.equal(Buffer.from(votesAfter[0].sig).equals(origSig), true, 'S-4: restarted n2 emitted identical Ed25519 signature!')
  } finally {
    cs4.close()
  }

  // (c) S-7 + P-2: Exile-advance timer reschedules for earlier peer, heartbeat_ack cannot bypass backoff,
  //     SyncQC clears backoff after cooldown, and vote/timeout equivocation emits BFT_ILLEGAL warn!
  // Use N=7 (Q=5, b+1=3) so 2 exiled peers (n3 + n2) do NOT Bracha-amplify out of view 0.
  const cs7 = createBftCluster(7, { viewTimeout: 500, retryMs: 50 })
  try {
    cs7.start()
    const n0 = cs7.instances.get('n0')
    const n0Warns = []
    n0.host.warn = (err) => n0Warns.push(err)

    // Place n3 into deep backoff (nextAllowedMs = now + 20_000), then exile n3, then exile honest n2 (0 backoff, due at now + 1_000)!
    n0.engine._peerExileBackoff.set('n3', { count: 3, nextAllowedMs: cs7.now + 20_000 })
    const sigT3 = C.signTimeoutVote(0n, null, cs7.secrets.get('n3'), cs7.cid)
    const sigT2 = C.signTimeoutVote(0n, null, cs7.secrets.get('n2'), cs7.cid)
    n0.store.inTransaction(() => n0.executor.run(cs7.now, () => {
      n0.engine.onMessage({ type: 'timeout', from: 'n3', view: 0n, highQc: null, highEntry: null, commitQc: null, sig: sigT3 })
    }))
    const dueAfterN3 = n0.engine._exileAdvanceDueMs
    t.ok(dueAfterN3 >= cs7.now + 20_000, 'S-7: backed-off n3 scheduled exile check at >= +20s')
    n0.store.inTransaction(() => n0.executor.run(cs7.now, () => {
      n0.engine.onMessage({ type: 'timeout', from: 'n2', view: 0n, highQc: null, highEntry: null, commitQc: null, sig: sigT2 })
    }))
    t.ok(n0.engine._exileAdvanceDueMs <= cs7.now + 1_005, 'S-7: honest exiled n2 rescheduled timer to ~2*viewTimeout (no 20s starvation!)')

    // Sending heartbeat_ack from n3 must NOT clear _peerExileBackoff!
    n0.store.inTransaction(() => n0.executor.run(cs7.now, () => {
      n0.engine.onMessage({ type: 'heartbeat_ack', from: 'n3', view: 0n, commitSeq: 0n })
    }))
    t.equal(n0.engine._peerExileBackoff.has('n3'), true, 'S-7: single heartbeat_ack cannot bypass _peerExileBackoff!')

    // P-2: Equivocating TimeoutVote from n3 for view 0 (different highQcRef) emits BFT_ILLEGAL warn!
    const pred0 = n0.store.log.get(0n)
    const e1 = Buffer.from('eq-1')
    const h1 = C.entryHash(1n, 0n, pred0.entryHash, util.ZERO_HASH, e1)
    const pqc1 = C.buildPrepareQc(0n, 1n, pred0.entryHash, util.ZERO_HASH, h1, new Map(
      ['n0', 'n1', 'n2', 'n3', 'n4'].map((id) => [id, C.signPrepareVote(0n, 1n, pred0.entryHash, util.ZERO_HASH, h1, cs7.secrets.get(id), cs7.cid)]),
    ))
    const sigT3Conflict = C.signTimeoutVote(0n, pqc1, cs7.secrets.get('n3'), cs7.cid)
    n0.store.inTransaction(() => n0.executor.run(cs7.now, () => {
      n0.engine.onMessage({
        type: 'timeout', from: 'n3', view: 0n, highQc: pqc1,
        highEntry: { entryView: 0n, entry: e1 }, commitQc: null, sig: sigT3Conflict,
      })
    }))
    t.equal(n0Warns.some((w) => w.code === Err.BFT_ILLEGAL && /equivocation.*timeout/i.test(w.message)), true, 'P-2: conflicting TimeoutVote(0) emitted BFT_ILLEGAL equivocation warn!')

    // P-2: Equivocating PrepareVote & SyncVote on activeProposal emit BFT_ILLEGAL warn!
    n0.store.inTransaction(() => n0.executor.run(cs7.now, () => n0.engine.proposeEntry(e1)))
    const fakeHash = Buffer.alloc(16, 0x55)
    const badPvSig = C.signPrepareVote(0n, 1n, pred0.entryHash, util.ZERO_HASH, fakeHash, cs7.secrets.get('n3'), cs7.cid)
    n0.store.inTransaction(() => n0.executor.run(cs7.now, () => {
      n0.engine.onMessage({ type: 'prepare_vote', from: 'n3', view: 0n, seq: 1n, entryHash: fakeHash, sig: badPvSig })
    }))
    t.equal(n0Warns.some((w) => w.code === Err.BFT_ILLEGAL && /equivocation.*prepare_vote/i.test(w.message)), true, 'P-2: conflicting PrepareVote emitted BFT_ILLEGAL equivocation warn!')

    // Advance past PrepareQC, then send two conflicting SyncVotes from n3!
    n0.engine.activeProposal.prepareQc = pqc1
    const d1 = Buffer.alloc(16, 0x11)
    const d2 = Buffer.alloc(16, 0x22)
    n0.store.inTransaction(() => n0.executor.run(cs7.now, () => {
      n0.engine.onMessage({ type: 'sync_vote', from: 'n3', view: 0n, seq: 1n, entryHash: h1, localDigest: d1, sig: C.signSyncVote(0n, 1n, h1, d1, cs7.secrets.get('n3'), cs7.cid) })
      n0.engine.onMessage({ type: 'sync_vote', from: 'n3', view: 0n, seq: 1n, entryHash: h1, localDigest: d2, sig: C.signSyncVote(0n, 1n, h1, d2, cs7.secrets.get('n3'), cs7.cid) })
    }))
    t.equal(n0Warns.some((w) => w.code === Err.BFT_ILLEGAL && /equivocation.*sync_vote/i.test(w.message)), true, 'P-2: conflicting SyncVote emitted BFT_ILLEGAL equivocation warn!')

    // S-7: Once cooldown elapsed (now >= nextAllowedMs) and n3 signs a committed SyncQC, backoff clears cleanly!
    const sqcWithN3 = C.buildSyncQc(0n, 1n, h1, null, new Map(
      ['n0', 'n1', 'n2', 'n3', 'n4'].map((id) => [id, C.signSyncVote(0n, 1n, h1, null, cs7.secrets.get(id), cs7.cid)]),
    ))
    n0.store.inTransaction(() => n0.executor.run(cs7.now + 25_000, () => n0.engine._tryApplyCommitQc(sqcWithN3, 'n1')))
    t.equal(n0.engine._peerExileBackoff.has('n3'), false, 'S-7: SyncQC participation after cooldown cleared _peerExileBackoff cleanly!')
  } finally {
    cs7.close()
  }

  // --- 8. Round-7: F-02 (supersededByLockQc in _onPropose), F-04a (benign post-repair TimeoutVote(v, null)),
  //        F-07 (_onViewAdvance backoff view guard), F-12 (corrupt last_high_entry fail-closed),
  //        F-13.3 (clear stale lastTimeoutQc/lastHighEntry on commit-driven _enterView) ---
  const cr7 = createBftCluster(4, { viewTimeout: 1_000, retryMs: 50 })
  try {
    cr7.start()
    const n0 = cr7.instances.get('n0')
    const n1 = cr7.instances.get('n1')
    const n2 = cr7.instances.get('n2')
    const n3 = cr7.instances.get('n3')
    const pred0 = n0.store.log.get(0n)

    // (a) F-02: lockQc (view 1, seq 1, forkB) supersedes newView.highQc (view 0, seq 1, forkA) even when n3 lacks forkA!
    const forkA = Buffer.from('f02-dead-fork-A')
    const forkB = Buffer.from('f02-live-fork-B')
    const hashA = C.entryHash(1n, 0n, pred0.entryHash, util.ZERO_HASH, forkA)
    const hashB = C.entryHash(1n, 1n, pred0.entryHash, util.ZERO_HASH, forkB)
    const pqc0A = C.buildPrepareQc(0n, 1n, pred0.entryHash, util.ZERO_HASH, hashA, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signPrepareVote(0n, 1n, pred0.entryHash, util.ZERO_HASH, hashA, cr7.secrets.get(id), cr7.cid)]),
    ))
    const pqc0B = C.buildPrepareQc(0n, 1n, pred0.entryHash, util.ZERO_HASH, hashB, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signPrepareVote(0n, 1n, pred0.entryHash, util.ZERO_HASH, hashB, cr7.secrets.get(id), cr7.cid)]),
    ))
    const pqc1B = C.buildPrepareQc(1n, 1n, pred0.entryHash, util.ZERO_HASH, hashB, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signPrepareVote(1n, 1n, pred0.entryHash, util.ZERO_HASH, hashB, cr7.secrets.get(id), cr7.cid)]),
    ))
    const tqc1OldA = C.buildTimeoutQc(1n, ['n0', 'n1', 'n2'].map((id) => [
      id, C.highQcRef(pqc0A), C.signTimeoutVote(1n, pqc0A, cr7.secrets.get(id), cr7.cid),
    ]), pqc0A)

    // F-02b: Stale/same-view lockQc (pqc0B.view === pqc0A.view) MUST still be rejected BEFORE _enterView!
    n3.store.inTransaction(() => n3.executor.run(cr7.now, () => {
      n3.engine.onMessage({
        type: 'propose', from: 'n2', view: 2n, seq: 1n, entryView: 1n,
        prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH,
        entry: forkB, entryHash: hashB, parentQc: n0.engine.commitQc,
        newView: tqc1OldA, lockQc: pqc0B,
      })
    }))
    t.equal(n3.engine.view, 0n, 'F-02b: rejected same-view lockQc (not strictly > newView.highQc.view) BEFORE _enterView')

    // F-02a: Strictly higher-view lockQc (pqc1B.view = 1 > pqc0A.view = 0) MUST succeed even though n3 lacks forkA!
    const n3SentVotes = []
    const origN3Out = n3.host.output
    n3.host.output = (to, msg) => {
      if (msg.type === 'prepare_vote') { n3SentVotes.push(msg) }
      origN3Out(to, msg)
    }
    n3.store.inTransaction(() => n3.executor.run(cr7.now, () => {
      n3.engine.onMessage({
        type: 'propose', from: 'n2', view: 2n, seq: 1n, entryView: 1n,
        prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH,
        entry: forkB, entryHash: hashB, parentQc: n0.engine.commitQc,
        newView: tqc1OldA, lockQc: pqc1B,
      })
    }))
    n3.host.output = origN3Out
    t.equal(n3.engine.view, 2n, 'F-02a: accepted Propose with lockQc.view > newView.highQc.view despite missing dead forkA!')
    t.equal(n3SentVotes.some((v) => v.view === 2n && v.seq === 1n && util.asBuffer(v.entryHash).equals(hashB)), true, 'F-02a: emitted PrepareVote(2, 1, forkB)')

    // (b) F-07: view_advance from leaderOf(otherView) for wrong/past view MUST NOT poison _peerExileBackoff!
    n2.store.inTransaction(() => n2.executor.run(cr7.now, () => {
      n2.engine.onMessage({ type: 'view_advance', from: 'n1', view: 1n, peer: 'n3' }) // n2 is in view 0, msg.view=1
    }))
    t.equal(n2.engine._peerExileBackoff.has('n3'), false, 'F-07: future-view view_advance did NOT poison _peerExileBackoff')
    n3.store.inTransaction(() => n3.executor.run(cr7.now, () => {
      n3.engine.onMessage({ type: 'view_advance', from: 'n0', view: 0n, peer: 'n1' }) // n3 is in view 2, msg.view=0
    }))
    t.equal(n3.engine._peerExileBackoff.has('n1'), false, 'F-07: past-view view_advance did NOT poison _peerExileBackoff')

    // (c) F-13.3: Commit-driven _enterView(v, null, null) clears stale lastTimeoutQc & lastHighEntry!
    const tqc0Null = C.buildTimeoutQc(0n, ['n0', 'n1', 'n2'].map((id) => [
      id, null, C.signTimeoutVote(0n, null, cr7.secrets.get(id), cr7.cid),
    ]), null)
    n1.store.inTransaction(() => n1.executor.run(cr7.now, () => {
      n1.engine._enterView(1n, tqc0Null, { seq: 1n, entryView: 0n, prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH, entry: forkA, entryHash: hashA })
      t.equal(n1.engine.lastTimeoutQc?.view, 0n, 'F-13.3: set lastTimeoutQc(0) in view 1')
      n1.engine._enterView(2n, null, null)
    }))
    t.equal(n1.engine.lastTimeoutQc, null, 'F-13.3: _enterView(2, null, null) cleared stale lastTimeoutQc in memory')
    t.equal(n1.engine.lastHighEntry, null, 'F-13.3: _enterView(2, null, null) cleared stale lastHighEntry in memory')
    t.equal(n1.store.log.state.lastTimeoutQc, null, 'F-13.3: _enterView(2, null, null) persisted cleared lastTimeoutQc to DB1')

    // (d) F-04a: TimeoutVote(v, null) after TimeoutVote(v, committedHighQc) emits 0 equivocation warns,
    //     while uncommitted highQc > commitSeq followed by null STILL emits equivocation warn!
    const n0Warns = []
    n0.host.warn = (err) => n0Warns.push(err)
    const sqc1A = C.buildSyncQc(0n, 1n, hashA, null, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signSyncVote(0n, 1n, hashA, null, cr7.secrets.get(id), cr7.cid)]),
    ))
    n0.store.inTransaction(() => n0.executor.run(cr7.now, () => {
      // Commit seq 1 (forkA) on n0 so commitSeq = 1n!
      n0.store.log.putEntry({ seq: 1n, entryView: 0n, prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH, entry: forkA, entryHash: hashA })
      n0.engine._tryApplyCommitQc(sqc1A, 'n1')
      // Receive TimeoutVote(0, pqc0A) (seq 1 <= commitSeq 1) then TimeoutVote(0, null) from n3!
      n0.engine.onMessage({ type: 'timeout', from: 'n3', view: 0n, highQc: pqc0A, highEntry: null, commitQc: null, sig: C.signTimeoutVote(0n, pqc0A, cr7.secrets.get('n3'), cr7.cid) })
      n0.engine.onMessage({ type: 'timeout', from: 'n3', view: 0n, highQc: null, highEntry: null, commitQc: null, sig: C.signTimeoutVote(0n, null, cr7.secrets.get('n3'), cr7.cid) })
    }))
    t.equal(n0Warns.some((w) => /equivocation/i.test(w.message)), false, 'F-04a: post-repair TimeoutVote(0, null) after committed highQc emitted 0 equivocation warns')
    // Now test uncommitted highQc (seq 2 > commitSeq 1) followed by null on n2 (fresh currentViewTimeouts -> no Bracha amplification!) -> MUST emit equivocation warn!
    const n2Warns = []
    n2.host.warn = (err) => n2Warns.push(err)
    const e2 = Buffer.from('f04-seq2')
    const h2 = C.entryHash(2n, 0n, hashA, util.ZERO_HASH, e2)
    const pqc2 = C.buildPrepareQc(0n, 2n, hashA, util.ZERO_HASH, h2, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signPrepareVote(0n, 2n, hashA, util.ZERO_HASH, h2, cr7.secrets.get(id), cr7.cid)]),
    ))
    n2.store.inTransaction(() => n2.executor.run(cr7.now, () => {
      n2.store.log.putEntry({ seq: 1n, entryView: 0n, prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH, entry: forkA, entryHash: hashA })
      n2.engine._tryApplyCommitQc(sqc1A, 'n0')
      n2.engine.onMessage({ type: 'timeout', from: 'n3', view: 0n, highQc: pqc2, highEntry: { entryView: 0n, entry: e2 }, commitQc: null, sig: C.signTimeoutVote(0n, pqc2, cr7.secrets.get('n3'), cr7.cid) })
      n2.engine.onMessage({ type: 'timeout', from: 'n3', view: 0n, highQc: null, highEntry: null, commitQc: null, sig: C.signTimeoutVote(0n, null, cr7.secrets.get('n3'), cr7.cid) })
    }))
    t.equal(n2Warns.some((w) => w.code === Err.BFT_ILLEGAL && /equivocation/i.test(w.message)), true, 'F-04a: uncommitted highQc(2) -> null STILL emitted equivocation BFT_ILLEGAL warn!')

    // (e) F-12: Corrupt last_high_entry (with valid bft_state.row_hash) fails closed with LOG_CORRUPT in BftEngine constructor!
    n3.engine.stop()
    n3.store.db.prepare('UPDATE bft_state SET last_high_entry = ? WHERE id = 1').run(wire.encodePayload({ corrupt: true }))
    const stRow = n3.store.db.prepare('SELECT * FROM bft_state WHERE id = 1').get()
    n3.store.db.prepare('UPDATE bft_state SET row_hash = ? WHERE id = 1').run(computeBftStateHash(stRow))
    n3.store.close()
    n3.store.open()
    t.throws(
      () => new n3.engine.constructor(n3.host, { viewTimeout: 1_000, retryMs: 50 }),
      (err) => err.code === Err.LOG_CORRUPT,
      'F-12: BftEngine constructor fails closed with LOG_CORRUPT on corrupt last_high_entry!',
    )
  } finally {
    cr7.close()
  }

  // --- 9. Round-8: S-05 (MAX_INT SyncQC rejected), S-06 (_onPropose parentQc noted before _enterView),
  //        S-07 + P-04 (lagging peer futureTimeouts benign post-repair TimeoutVote(v, null)),
  //        S-10 (heartbeatAcks Map across heartbeatInterval), S-13 (_checkExileAdvance clears stale pending),
  //        S-14.1 (_jumpToTimeoutView resets stale state), S-14.6 (forgot retryMs backoff) ---
  const cr8 = createBftCluster(4, { viewTimeout: 1_000, retryMs: 50 })
  try {
    cr8.start()
    const n0 = cr8.instances.get('n0')
    const n1 = cr8.instances.get('n1')
    const n2 = cr8.instances.get('n2')
    const n3 = cr8.instances.get('n3')
    const pred0 = n0.store.log.get(0n)

    // (a) S-05: SyncQC at view === MAX_INT MUST be rejected without corrupting bft_state (commit_view > current_view)!
    const n2Warns = []
    n2.host.warn = (err) => n2Warns.push(err)
    const sqcMaxView = C.buildSyncQc(util.MAX_INT, 0n, pred0.entryHash, null, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signSyncVote(util.MAX_INT, 0n, pred0.entryHash, null, cr8.secrets.get(id), cr8.cid)]),
    ))
    n2.store.inTransaction(() => n2.executor.run(cr8.now, () => {
      n2.engine.onMessage({ type: 'commit', from: 'n0', syncQc: sqcMaxView })
    }))
    t.equal(n2Warns.some((w) => w.code === Err.QC_INVALID), true, 'S-05: SyncQC(view=MAX_INT) rejected with QC_INVALID')
    t.equal(n2.store.log.state.commitView, 0n, 'S-05: bft_state.commitView did NOT corrupt to MAX_INT')

    // (b) S-07 + P-04: Lagging peer (view=0, commitSeq=0) receiving future TimeoutVote(1, pqc1) then post-repair
    //     TimeoutVote(1, null, commitQc=sqc1) suppresses false-positive equivocation warn!
    const e1 = Buffer.from('r8-e1')
    const h1 = C.entryHash(1n, 1n, pred0.entryHash, util.ZERO_HASH, e1)
    const pqc1 = C.buildPrepareQc(1n, 1n, pred0.entryHash, util.ZERO_HASH, h1, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signPrepareVote(1n, 1n, pred0.entryHash, util.ZERO_HASH, h1, cr8.secrets.get(id), cr8.cid)]),
    ))
    const sqc1 = C.buildSyncQc(1n, 1n, h1, null, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signSyncVote(1n, 1n, h1, null, cr8.secrets.get(id), cr8.cid)]),
    ))
    const prevN2WarnLen = n2Warns.length
    n2.store.inTransaction(() => n2.executor.run(cr8.now, () => {
      n2.engine.onMessage({
        type: 'timeout', from: 'n3', view: 1n, highQc: pqc1,
        highEntry: { entryView: 1n, entry: e1 }, commitQc: null,
        sig: C.signTimeoutVote(1n, pqc1, cr8.secrets.get('n3'), cr8.cid),
      })
      n2.engine.onMessage({
        type: 'timeout', from: 'n3', view: 1n, highQc: null,
        highEntry: null, commitQc: sqc1,
        sig: C.signTimeoutVote(1n, null, cr8.secrets.get('n3'), cr8.cid),
      })
    }))
    t.equal(
      n2Warns.slice(prevN2WarnLen).some((w) => /equivocation/i.test(w.message)),
      false,
      'S-07 + P-04: lagging peer futureTimeouts suppressed false equivocation warn on post-repair TimeoutVote(1, null) with commitQc(1)!',
    )

    // (c) S-06: _onPropose records verified parentQc BEFORE _enterView so gossiped new_view carries fresh commitQc!
    const e2 = Buffer.from('r8-e2')
    const h2 = C.entryHash(2n, 1n, h1, util.ZERO_HASH, e2)
    const tqc0 = C.buildTimeoutQc(0n, ['n0', 'n1', 'n2'].map((id) => [
      id, null, C.signTimeoutVote(0n, null, cr8.secrets.get(id), cr8.cid),
    ]), null)
    let gossipedNv = null
    const origN3Out = n3.host.output
    n3.host.output = (to, msg) => {
      if (msg.type === 'new_view' && !gossipedNv) { gossipedNv = msg }
      origN3Out(to, msg)
    }
    n3.store.inTransaction(() => n3.executor.run(cr8.now, () => {
      n3.engine.onMessage({
        type: 'propose', from: 'n1', view: 1n, seq: 2n, entryView: 1n,
        prevHash: h1, prevDigest: util.ZERO_HASH, entry: e2, entryHash: h2,
        parentQc: sqc1, newView: tqc0,
      })
    }))
    n3.host.output = origN3Out
    t.equal(gossipedNv?.commitQc?.seq, 1n, 'S-06: new_view gossiped during _onPropose carried fresh parentQc (seq=1, not stale seq=0)!')

    // (d) S-10: Idle leader heartbeatAcks persists across heartbeatInterval (only expiring at viewTimeout)!
    n0.store.inTransaction(() => n0.executor.run(cr8.now + 200, () => {
      n0.engine._sendHeartbeat()
      n0.engine.onMessage({ type: 'heartbeat_ack', from: 'n1', view: 0n, commitSeq: 0n })
    }))
    // Second heartbeat fires at +500ms (would previously wipe n1's ack!), then n2 acks at +700ms!
    n0.store.inTransaction(() => n0.executor.run(cr8.now + 500, () => n0.engine._sendHeartbeat()))
    n0.store.inTransaction(() => n0.executor.run(cr8.now + 700, () => {
      n0.engine.onMessage({ type: 'heartbeat_ack', from: 'n2', view: 0n, commitSeq: 0n })
    }))
    // Advance to +1_300ms (> initial viewTimeout=1_000ms) -> leader MUST remain LEADER because Q-1=2 acked within viewTimeout!
    n0.store.inTransaction(() => n0.executor.run(cr8.now + 1_300, () => {}))
    t.equal(n0.engine.state, 'leader', 'S-10: idle leader stayed LEADER when Q-1 heartbeat_acks straddled heartbeatInterval!')

    // (e) S-13: _checkExileAdvance clears _pendingExileAdvance if exiled peer goes silent during repair!
    const exileT0 = n0.engine.now
    n0.engine._armViewTimer(10_000)
    n0.engine.canVoluntaryViewAdvance = () => false
    n0.engine._exiledPeers.set('n3', { firstSeenMs: exileT0 - 2_100, lastSeenMs: exileT0 - 100, count: 3 })
    n0.store.inTransaction(() => n0.executor.run(exileT0, () => n0.engine._checkExileAdvance()))
    t.equal(n0.engine._pendingExileAdvance, true, 'S-13: deferred exile advance while repair active')
    // Now n3 goes silent past grace (2_000 ms) -> _checkExileAdvance MUST clear _pendingExileAdvance!
    n0.store.inTransaction(() => n0.executor.run(exileT0 + 2_500, () => n0.engine._checkExileAdvance()))
    t.equal(n0.engine._pendingExileAdvance, false, 'S-13: cleared stale _pendingExileAdvance after exiled peer went silent!')
    t.equal(n0.engine._pendingExilePeer, null, 'S-13: cleared stale _pendingExilePeer')

    // (f) S-14.1: _jumpToTimeoutView clears _pendingPrepareQc, _lastProposeReq, heartbeatAcks, and stale lastTimeoutQc/lastHighEntry!
    n1.store.inTransaction(() => n1.executor.run(cr8.now, () => {
      n1.engine._enterView(1n, tqc0, { entryView: 0n, entry: Buffer.alloc(0) })
      n1.engine._pendingPrepareQc = pqc1
      n1.engine._lastProposeReq = { key: 'x', at: cr8.now }
      n1.engine.heartbeatAcks.set('n0', cr8.now)
      n1.engine._jumpToTimeoutView(3n)
    }))
    t.equal(n1.engine._pendingPrepareQc, null, 'S-14.1: _jumpToTimeoutView cleared _pendingPrepareQc')
    t.equal(n1.engine._lastProposeReq, null, 'S-14.1: _jumpToTimeoutView cleared _lastProposeReq')
    t.equal(n1.engine.heartbeatAcks.size, 0, 'S-14.1: _jumpToTimeoutView cleared heartbeatAcks')
    t.equal(n1.engine.lastTimeoutQc, null, 'S-14.1: _jumpToTimeoutView cleared stale lastTimeoutQc')
    t.equal(n1.store.log.state.lastTimeoutQc, null, 'S-14.1: _jumpToTimeoutView persisted cleared lastTimeoutQc')

    // (g) S-14.6: Catch-up msg.forgot=true routes through _retryNextCatchupPeer so full round applies retryMs backoff!
    let reqs = 0
    n3.host.output = (_to, msg) => { if (msg.type === 'catchup_req') { reqs++ } }
    n3.store.inTransaction(() => n3.executor.run(cr8.now, () => {
      n3.engine._cancelCatchup()
      n3.engine._startCatchup(sqc1, 'n0')
      // Peer 0 replies forgot=true (1 < b+1=2), peer 1 & 2 reply entries=[] -> must hit retryMs backoff (cid === null)!
      const p0 = n3.engine.catchup.peers[0]
      n3.engine.onMessage({ type: 'catchup_res', from: p0, cid: n3.engine.catchup.cid, entries: [], forgot: true })
      const p1 = n3.engine.catchup.peers[1]
      n3.engine.onMessage({ type: 'catchup_res', from: p1, cid: n3.engine.catchup.cid, entries: [], forgot: false })
      const p2 = n3.engine.catchup.peers[2]
      n3.engine.onMessage({ type: 'catchup_res', from: p2, cid: n3.engine.catchup.cid, entries: [], forgot: false })
    }))
    t.equal(reqs, 3, 'S-14.6: queried each peer once across round including forgot=true')
    t.equal(n3.engine.catchup?.cid, null, 'S-14.6: entered retryMs backoff after forgot=true round instead of tight spinning!')
  } finally {
    cr8.close()
  }
  t.end()
})

test('bft view change: B1 unlocking lockedQc via higher-view bestQc advances & persists lockedQc cleanly (no permanent deadlock)', (t) => {
  const c = createBftCluster(4, { viewTimeout: 300, retryMs: 25 })
  try {
    c.start()
    const n0 = c.instances.get('n0')
    const n1 = c.instances.get('n1')
    const n2 = c.instances.get('n2')
    const n3 = c.instances.get('n3')
    const pred0 = n0.store.log.get(0n)

    // Construct two distinct verified PrepareQCs at seq=1:
    //   pqc0A in view 0 (held by n1 & n2 as lockedQc with entryA in bft_log[1])
    //   pqc2B in view 2 (outranks pqc0A, carried in TimeoutQC(2) when n3 proposes B in view 3!)
    const entryA = Buffer.from('fork-A')
    const hashA = C.entryHash(1n, 0n, pred0.entryHash, util.ZERO_HASH, entryA)
    const pqc0A = C.buildPrepareQc(0n, 1n, pred0.entryHash, util.ZERO_HASH, hashA, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signPrepareVote(0n, 1n, pred0.entryHash, util.ZERO_HASH, hashA, c.secrets.get(id), c.cid)]),
    ))

    const entryB = Buffer.from('fork-B')
    const hashB = C.entryHash(1n, 2n, pred0.entryHash, util.ZERO_HASH, entryB)
    const pqc2B = C.buildPrepareQc(2n, 1n, pred0.entryHash, util.ZERO_HASH, hashB, new Map(
      ['n0', 'n2', 'n3'].map((id) => [id, C.signPrepareVote(2n, 1n, pred0.entryHash, util.ZERO_HASH, hashB, c.secrets.get(id), c.cid)]),
    ))

    // Put n1 & n2 in view 3 locked on pqc0A with entryA in bft_log[1], and isolate n0 so only {n1, n2, n3} are online!
    const tqc2 = C.buildTimeoutQc(2n, [
      ['n0', C.highQcRef(pqc2B), C.signTimeoutVote(2n, pqc2B, c.secrets.get('n0'), c.cid)],
      ['n2', C.highQcRef(pqc2B), C.signTimeoutVote(2n, pqc2B, c.secrets.get('n2'), c.cid)],
      ['n3', C.highQcRef(pqc2B), C.signTimeoutVote(2n, pqc2B, c.secrets.get('n3'), c.cid)],
    ], pqc2B)

    c.isolated.add('n0')
    for (const inst of [n1, n2]) {
      inst.store.inTransaction(() => inst.executor.run(c.now, () => {
        inst.store.log.putEntry({
          seq: 1n, entryView: 0n, prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH, entry: entryA, entryHash: hashA,
        })
        inst.engine.lockedQc = pqc0A
        inst.store.log.saveState({ lockedQc: pqc0A })
      }))
    }
    // Also give leader n3 stale lockedQc=pqc0A so leader-side _proposeSlot unlock is exercised too!
    n3.store.inTransaction(() => n3.executor.run(c.now, () => {
      n3.store.log.putEntry({
        seq: 1n, entryView: 0n, prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH, entry: entryA, entryHash: hashA,
      })
      n3.engine.lockedQc = pqc0A
      n3.store.log.saveState({ lockedQc: pqc0A })
      n3.engine._enterView(3n, tqc2, { entryView: 2n, entry: entryB })
    }))

    // Let n3 propose (3, 1, B) and deliver Propose to n1 & n2, while dropping prepare_vote so PrepareQC(3) NEVER forms!
    c.queue.length = 0
    for (const inst of [n1, n2]) {
      inst.store.inTransaction(() => inst.executor.run(c.now, () => {
        inst.engine.onMessage({
          type: 'propose', from: 'n3', view: 3n, seq: 1n, entryView: 2n,
          prevHash: pred0.entryHash, prevDigest: util.ZERO_HASH,
          entry: entryB, entryHash: hashB, parentQc: pred0.seq === 0n ? n0.engine.commitQc : null,
          newView: tqc2, lockQc: null,
        })
      }))
    }

    // B1 invariant: ALL THREE nodes (leader n3 + replicas n1, n2) atomically advanced lockedQc to pqc2B matching bft_log[1]!
    for (const inst of [n1, n2, n3]) {
      t.equal(inst.engine.lockedQc.view, 2n, `B1: ${inst.id} advanced in-memory lockedQc to pqc2B (view 2)`)
      t.equal(inst.store.log.state.lockedQc.view, 2n, `B1: ${inst.id} persisted lockedQc=pqc2B to DB1`)
      t.equal(inst.store.log.get(1n).entryHash.equals(hashB), true, `B1: ${inst.id} bft_log[1] matches lockedQc.entryHash`)
    }

    // Isolate n3 just long enough for view 3 to time out before PrepareQC(3) forms, then reconnect n3!
    // Survivors {n1, n2, n3} MUST form TimeoutQC(3) (with ZERO withheld-highEntry rejections!), advance to view >= 4, and commit B!
    c.queue.length = 0
    c.isolated.add('n3')
    c.stepAll(350)
    c.isolated.delete('n3')
    for (let step = 0; step < 30; step++) { c.stepAll(60) }

    for (const inst of [n1, n2, n3]) {
      const withheldWarns = inst.events.filter((e) => e.type === 'warn' && /withheld highEntry/.test(e.payload?.message ?? '')).length
      t.equal(withheldWarns, 0, `B1: ${inst.id} had ZERO withheld-highEntry rejections`)
      t.ok(inst.engine.view >= 4n, `B1: ${inst.id} rotated cleanly past view 3 to view ${inst.engine.view}`)
      t.ok(inst.engine.commitSeq >= 1n, `B1: ${inst.id} committed locked slot 1 (commitSeq=${inst.engine.commitSeq})`)
      t.equal(inst.store.log.get(1n).entryHash.equals(hashB), true, `B1: ${inst.id} committed fork-B safely`)
    }
  } finally {
    c.close()
  }
  t.end()
})

test('bft view-change: I-01/T-01 mid-slot heartbeat stalls (Round-1, Round-2, applyTimeout:null), I-07 commitQc QC_INVALID, I-08 lastHighEntry=null gossip guard', (t) => {
  // 1. I-01/T-01a: Round-1 stall WITHOUT monkey-patching hasStalledClientWork — leader proposes seq 1, drops prepare_vote, keeps heartbeating!
  const c1 = createBftCluster(4, { viewTimeout: 200, heartbeatInterval: 40, retryMs: 30 })
  try {
    c1.start()
    const n0 = c1.instances.get('n0')
    const n1 = c1.instances.get('n1')
    t.equal(n0.engine.commitSeq, 0n, 'I-01a: genesis committed in view 0')

    // Leader proposes seq 1; drop prepare_vote while still allowing n0 heartbeats!
    const origOut = n0.host.output
    for (const id of ['n1', 'n2', 'n3']) {
      const inst = c1.instances.get(id)
      const prev = inst.host.output
      inst.host.output = (to, msg) => {
        if (msg.type === 'prepare_vote' && msg.view === 0n && msg.seq === 1n) { return }
        prev(to, msg)
      }
    }
    n0.store.inTransaction(() => n0.executor.run(c1.now, () => n0.engine.proposeEntry(Buffer.from('r1-stall'))))
    c1.stepAll(20)
    t.equal(n1.store.log.state.votedSeq, 1n, 'I-01a: replica n1 voted in Round 1 for seq 1')
    t.equal(n1.engine.hasStalledClientWork(), false, 'I-01a: hasStalledClientWork is NOT monkey-patched (false)')

    // Advance past viewTimeout while n0 continues sending valid heartbeats -> replicas MUST rotate to view >= 1!
    for (let i = 0; i < 12; i++) { c1.stepAll(40) }
    n0.host.output = origOut
    t.ok(n1.engine.view >= 1n, `I-01a: Round-1 stall rotated cleanly to view ${n1.engine.view} despite leader heartbeats!`)
  } finally {
    c1.close()
  }

  // 2. I-01/T-01b: Round-2 PrepareQC stall under applyTimeout: null WITHOUT monkey-patching hasStalledClientWork!
  const c2 = createBftCluster(4, { viewTimeout: 200, heartbeatInterval: 40, retryMs: 30, applyTimeout: null })
  try {
    c2.start()
    const n0 = c2.instances.get('n0')
    const n1 = c2.instances.get('n1')
    const n2 = c2.instances.get('n2')
    const n3 = c2.instances.get('n3')

    // Drop sync_vote & commit for (view 0, seq 1) so PrepareQC locks on all replicas, local apply finishes,
    // and leader n0 keeps sending valid heartbeats without ever delivering SyncQC!
    for (const inst of [n0, n1, n2, n3]) {
      const prev = inst.host.output
      inst.host.output = (to, msg) => {
        if (msg.type === 'sync_vote' && msg.view === 0n && msg.seq === 1n) { return }
        if (msg.type === 'commit' && msg.syncQc?.view === 0n && msg.syncQc?.seq === 1n) { return }
        prev(to, msg)
      }
    }
    n0.store.inTransaction(() => n0.executor.run(c2.now, () => n0.engine.proposeEntry(Buffer.from('r2-null-timeout'))))
    c2.stepAll(20)
    c2.stepAll(20)
    t.equal(n1.engine.lockedQc?.seq, 1n, 'I-01b: replica n1 locked PrepareQC(0, 1)')
    t.equal(n1.engine.hasStalledClientWork(), false, 'I-01b: hasStalledClientWork is NOT monkey-patched (false)')

    // Advance past finite proportional post-apply skew grace (2 * viewTimeout = 400ms) + viewTimeout (200ms).
    for (let i = 0; i < 25; i++) { c2.stepAll(40) }
    t.ok(n1.engine.view >= 1n, `I-01b: applyTimeout: null post-apply stall rotated cleanly to view ${n1.engine.view}!`)
    t.equal(n1.engine.commitSeq >= 1n, true, 'I-01b: new leader committed locked slot 1 cleanly!')
  } finally {
    c2.close()
  }

  // 3. I-07 + I-08: Invalid commitQc in timeout/new_view emits QC_INVALID; lastTimeoutQc with null highEntry does NOT gossip broken new_view!
  const c3 = createBftCluster(4, { viewTimeout: 300, retryMs: 30 })
  try {
    c3.start()
    const n0 = c3.instances.get('n0')
    const n1 = c3.instances.get('n1')
    const n3 = c3.instances.get('n3')
    const badCommitQc = {
      ...n0.engine.commitQc,
      signatures: n0.engine.commitQc.signatures.map(([id, sig]) => {
        const corrupted = Buffer.from(sig)
        corrupted[0] ^= 0xff
        return [id, corrupted]
      }),
    }
    n1.events.length = 0
    n1.store.inTransaction(() => n1.executor.run(c3.now, () => {
      n1.engine.onMessage({
        type: 'timeout', from: 'n3', view: 0n, highQc: null, highEntry: null, commitQc: badCommitQc,
        sig: C.signTimeoutVote(0n, null, c3.secrets.get('n3'), c3.cid),
      })
      n1.engine.onMessage({
        type: 'new_view', from: 'n2', view: 1n, timeoutQc: null, highEntry: null, commitQc: badCommitQc,
      })
    }))
    const qcWarns = n1.events.filter((e) => e.type === 'warn' && e.payload?.code === Err.QC_INVALID)
    t.equal(qcWarns.length, 2, 'I-07: both timeout and new_view with invalid commitQc emitted QC_INVALID warn')

    // I-08: Put n1 in view 2 with persisted lastTimeoutQc carrying uncommitted highQc(seq=1) and lastHighEntry=null.
    const row0 = n0.engine.log.get(0n)
    const missingEntry = Buffer.from('unpersisted-high-entry')
    const missingHash = C.entryHash(1n, 1n, row0.entryHash, util.ZERO_HASH, missingEntry)
    const pqc1 = C.buildPrepareQc(1n, 1n, row0.entryHash, util.ZERO_HASH, missingHash, new Map(
      ['n0', 'n1', 'n2'].map((id) => [id, C.signPrepareVote(1n, 1n, row0.entryHash, util.ZERO_HASH, missingHash, c3.secrets.get(id), c3.cid)]),
    ))
    const tqc1 = C.buildTimeoutQc(1n, ['n0', 'n1', 'n2'].map((id) => [
      id, C.highQcRef(pqc1), C.signTimeoutVote(1n, pqc1, c3.secrets.get(id), c3.cid),
    ]), pqc1)
    n1.store.inTransaction(() => n1.executor.run(c3.now, () => {
      n1.engine._enterView(2n, tqc1, null, { skipGossip: true })
    }))
    const sentToN3 = []
    const origOut = n1.host.output
    n1.host.output = (to, msg) => {
      if (to === 'n3') { sentToN3.push(msg) }
      origOut(to, msg)
    }
    n3.events.length = 0
    n1.store.inTransaction(() => n1.executor.run(c3.now, () => {
      n1.engine.onMessage({
        type: 'timeout', from: 'n3', view: 0n, highQc: null, highEntry: null, commitQc: null,
        sig: C.signTimeoutVote(0n, null, c3.secrets.get('n3'), c3.cid),
      })
    }))
    t.equal(sentToN3.some((m) => m.type === 'new_view'), false, 'I-08: did NOT gossip new_view with uncommitted highQc and missing highEntry')
    t.equal(n3.events.some((e) => e.type === 'warn' && e.payload?.code === Err.RPC_ILLEGAL), false, 'I-08: zero spurious RPC_ILLEGAL warnings on lagging peer')
  } finally {
    c3.close()
  }
  t.end()
})
