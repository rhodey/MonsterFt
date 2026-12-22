import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
import * as wire from '../src2/wire.js'
import { Executor } from '../src2/executor.js'
import { ProtocolStore } from '../src2/storage.js'
import { BftEngine, LEADER } from '../src2/bft.js'
import { MonsterEngine } from '../src2/monster.js'
import { ApplyRunner } from '../src2/apply.js'

function mulberry32(seed) {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = Math.imul(a ^ (a >>> 15), 1 | a)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

function runSimulation({ n, byzantineIds, seed, steps = 250, dropRate = 0.08 }) {
  const rng = mulberry32(seed)
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `monsterft2-sim-${n}-${seed}-`))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + seed + 1))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const { nodes: nodeIds, pubKeys } = C.normalizePeers(peers)
  const byzSet = new Set(byzantineIds)
  const honestIds = nodeIds.filter((id) => !byzSet.has(id))

  const engines = new Map()
  const stores = new Map()
  const executors = new Map()
  const offline = new Set()
  const inFlight = [] // { deliverAt, from, to, frame }
  let now = 0
  let safetyViolations = 0
  const committedTruth = new Map() // seq -> entryHash hex

  const checkSafety = () => {
    for (const id of honestIds) {
      if (offline.has(id)) { continue }
      const eng = engines.get(id)
      if (!eng) { continue }
      for (let s = 0n; s <= eng.commitSeq; s++) {
        const row = eng.log.get(s)
        if (!row) { safetyViolations++; continue }
        const hex = row.entryHash.toString('hex')
        const prev = committedTruth.get(s)
        if (prev === undefined) { committedTruth.set(s, hex) }
        else if (prev !== hex) { safetyViolations++ }
      }
    }
  }

  const spawnNode = (id, timems) => {
    const store = new ProtocolStore(path.join(dir, id))
    store.open()
    const executor = new Executor()
    executor.timems = timems
    const eng = new BftEngine({
      id,
      nodes: nodeIds,
      pubKeys,
      secretKey: keys.get(id).secretKey,
      store,
      executor,
      output(to, msg) {
        if (offline.has(id)) { return }
        // Byzantine behavior: when a Byzantine node proposes, equivocate to half the peers!
        if (byzSet.has(id) && msg.type === 'propose' && rng() < 0.7) {
          const halfIdx = nodeIds.indexOf(to)
          if (halfIdx % 2 === 1) {
            const altEntry = Buffer.from(`byz-fork-${msg.view}-${msg.seq}`)
            const altHash = C.entryHash(msg.seq, msg.entryView, msg.prevHash, msg.prevDigest, altEntry)
            msg = { ...msg, entry: altEntry, entryHash: altHash }
          }
        }
        // Byzantine behavior: occasionally corrupt vote signatures or send bogus digest.
        if (byzSet.has(id) && (msg.type === 'prepare_vote' || msg.type === 'sync_vote') && rng() < 0.5) {
          const badSig = Buffer.from(msg.sig)
          badSig[0] ^= 0x80
          msg = { ...msg, sig: badSig }
        }
        if (rng() < dropRate) { return }
        const delay = 1 + Math.floor(rng() * 35)
        inFlight.push({ deliverAt: now + delay, from: id, to, frame: wire.encodeFrame(msg) })
      },
      emitEvent() {},
      warn() {},
    }, {
      viewTimeout: 120,
      heartbeatInterval: 30,
      retryMs: 20,
      rpcTimeout: 50,
      rpcMax: 4,
    })
    // In Layer 1 simulation, honest replicas always have pending workload so a silent/equivocating
    // Byzantine leader cannot freeze a view indefinitely via empty heartbeats (P4/C6).
    if (!byzSet.has(id)) {
      eng.hasStalledClientWork = () => true
    }
    stores.set(id, store)
    executors.set(id, executor)
    engines.set(id, eng)
    store.inTransaction(() => executor.run(timems, () => eng.start()))
  }

  try {
    for (const id of nodeIds) { spawnNode(id, 0) }

    let nextCmd = 1
    const tickAll = (dt, faultsActive) => {
      now += dt
      // Deliver due messages in randomized order to stress reordering!
      const due = []
      let writeIdx = 0
      for (let i = 0; i < inFlight.length; i++) {
        if (inFlight[i].deliverAt <= now) { due.push(inFlight[i]) }
        else { inFlight[writeIdx++] = inFlight[i] }
      }
      inFlight.length = writeIdx

      for (const pkt of due) {
        if (offline.has(pkt.to)) { continue }
        const eng = engines.get(pkt.to)
        const store = stores.get(pkt.to)
        const exec = executors.get(pkt.to)
        if (!eng || !store || !exec) { continue }
        const msg = wire.decodeFrame(pkt.frame)
        store.inTransaction(() => exec.run(now, () => eng.onMessage(msg)))
      }

      for (const id of nodeIds) {
        if (offline.has(id)) { continue }
        const store = stores.get(id)
        const exec = executors.get(id)
        store.inTransaction(() => exec.run(now, () => {}))
      }

      // Propose client commands on whoever is currently an honest leader.
      for (const id of honestIds) {
        if (offline.has(id)) { continue }
        const eng = engines.get(id)
        if (eng.state === LEADER && eng.canPropose() && eng.commitView === eng.view) {
          const payload = Buffer.from(`sim-cmd-${nextCmd++}`)
          stores.get(id).inTransaction(() => executors.get(id).run(now, () => eng.proposeEntry(payload)))
        }
      }

      // Fault injection phase: transient node crash-restarts (never exceeding f total faulty/offline).
      if (faultsActive && rng() < 0.06) {
        const candidate = honestIds[Math.floor(rng() * honestIds.length)]
        if (offline.has(candidate)) {
          // Restart crashed honest node from persistent DB1 on disk!
          offline.delete(candidate)
          spawnNode(candidate, now)
        } else if (offline.size + byzSet.size < util.crashTolerance(n, util.defaultQuorum(n))) {
          // Crash honest node cleanly (only if offline + byzantine <= f, or transiently during partition).
          offline.add(candidate)
          engines.get(candidate).stop()
          stores.get(candidate).close()
        } else if (offline.size === 0 && rng() < 0.4) {
          // Temporary brief stall of 1 honest node even alongside byzantine nodes to trigger view changes!
          offline.add(candidate)
          engines.get(candidate).stop()
          stores.get(candidate).close()
        }
      }

      checkSafety()
    }

    // Phase A: Active chaos (drops + reordering + Byzantine equivocation + crashes).
    for (let step = 0; step < steps; step++) {
      tickAll(10, true)
    }

    // Phase B: Heal network drops & bring all crashed honest nodes back online (Byzantine nodes remain active!).
    dropRate = 0
    for (const id of [...offline]) {
      offline.delete(id)
      spawnNode(id, now)
    }
    const beforeHealMax = Math.max(...honestIds.map((id) => Number(engines.get(id).commitSeq)))

    for (let step = 0; step < 180; step++) {
      tickAll(10, false)
    }

    const commitSeqs = honestIds.map((id) => engines.get(id).commitSeq)
    const minCommit = commitSeqs.reduce((a, b) => (a < b ? a : b))
    const maxCommit = commitSeqs.reduce((a, b) => (a > b ? a : b))

    // Verify all honest nodes have identical log entries up to minCommit.
    let logMatches = true
    const ref = engines.get(honestIds[0])
    for (let s = 0n; s <= minCommit; s++) {
      const refHash = ref.log.get(s).entryHash
      for (const id of honestIds.slice(1)) {
        const row = engines.get(id).log.get(s)
        if (!row || !row.entryHash.equals(refHash)) { logMatches = false }
      }
    }

    return {
      safetyViolations,
      logMatches,
      beforeHealMax,
      minCommit: Number(minCommit),
      maxCommit: Number(maxCommit),
      totalCommittedTruth: committedTruth.size,
    }
  } finally {
    for (const eng of engines.values()) { try { eng.stop() } catch {} }
    for (const store of stores.values()) { try { store.close() } catch {} }
    fs.rmSync(dir, { recursive: true, force: true })
  }
}

test('sim: deterministic BFT chaos simulation on N=4 (f=1 Byzantine) maintains zero safety violations and converges', (t) => {
  for (const seed of [101, 202, 303]) {
    const res = runSimulation({ n: 4, byzantineIds: ['n0'], seed, steps: 200, dropRate: 0.08 })
    t.equal(res.safetyViolations, 0, `N=4 seed=${seed}: ZERO safety violations despite Byzantine n0`)
    t.equal(res.logMatches, true, `N=4 seed=${seed}: all honest logs identical`)
    t.ok(res.minCommit >= 5, `N=4 seed=${seed}: committed ${res.minCommit} entries (max ${res.maxCommit})`)
    t.ok(res.maxCommit - res.minCommit <= 1, `N=4 seed=${seed}: honest replicas converged (${res.minCommit}..${res.maxCommit})`)
  }
  t.end()
})

test('sim: deterministic BFT chaos simulation on N=7 (f=2 Byzantine) maintains zero safety violations and converges', (t) => {
  for (const seed of [404, 505]) {
    const res = runSimulation({ n: 7, byzantineIds: ['n0', 'n1'], seed, steps: 220, dropRate: 0.08 })
    t.equal(res.safetyViolations, 0, `N=7 seed=${seed}: ZERO safety violations despite 2 Byzantine hosts (n0, n1)`)
    t.equal(res.logMatches, true, `N=7 seed=${seed}: all 5 honest logs identical`)
    t.ok(res.minCommit >= 5, `N=7 seed=${seed}: committed ${res.minCommit} entries (max ${res.maxCommit})`)
    t.ok(res.maxCommit - res.minCommit <= 1, `N=7 seed=${seed}: all 5 honest replicas converged (${res.minCommit}..${res.maxCommit})`)
  }
  t.end()
})

async function runLayer2Simulation({ n, byzantineIds, seed, steps = 160, dropRate = 0.08, selectivePrepareDrop = 0.25 }) {
  const rng = mulberry32(seed)
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `monsterft2-sim2-${n}-${seed}-`))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + seed + 31))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const { nodes: nodeIds, pubKeys } = C.normalizePeers(peers)
  const byzSet = new Set(byzantineIds)
  const honestIds = nodeIds.filter((id) => !byzSet.has(id))

  const engines = new Map()
  const stores = new Map()
  const runners = new Map()
  const executors = new Map()
  const offline = new Set()
  const inFlight = []
  let now = 0
  let safetyViolations = 0
  let fatalErrors = 0
  const committedTruth = new Map()

  const applyFn = (db, data, _view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE sim_kv (k INTEGER PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO sim_kv (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}:${op.v}`
  }

  const checkSafety = () => {
    for (const id of honestIds) {
      if (offline.has(id)) { continue }
      const eng = engines.get(id)
      if (!eng) { continue }
      for (let s = 0n; s <= eng.commitSeq; s++) {
        const row = eng.log.get(s)
        if (!row) { safetyViolations++; continue }
        const hex = row.entryHash.toString('hex')
        const prev = committedTruth.get(s)
        if (prev === undefined) { committedTruth.set(s, hex) }
        else if (prev !== hex) { safetyViolations++ }
      }
    }
  }

  const spawnNode = (id, timems) => {
    const base = path.join(dir, id)
    const store = new ProtocolStore(base)
    store.open()
    const runner = new ApplyRunner(id, base, applyFn, { walCheckpoint: false })
    runner.open(store.generation)
    const executor = new Executor()
    executor.timems = timems
    let eng = null
    const host = {
      id,
      nodes: nodeIds,
      pubKeys,
      secretKey: keys.get(id).secretKey,
      store,
      executor,
      output(to, msg) {
        if (offline.has(id)) { return }
        if (byzSet.has(id) && (msg.type === 'prepare_vote' || msg.type === 'sync_vote') && rng() < 0.45) {
          const badSig = Buffer.from(msg.sig)
          badSig[0] ^= 0x80
          msg = { ...msg, sig: badSig }
        }
        // Selectively drop `prepare` frames to stress deferred DB2 COMMIT / ROLLBACK under aborted PrepareQCs!
        if (msg.type === 'prepare' && rng() < selectivePrepareDrop) { return }
        if (rng() < dropRate) { return }
        const delay = 1 + Math.floor(rng() * 30)
        inFlight.push({ deliverAt: now + delay, from: id, to, frame: wire.encodeFrame(msg) })
      },
      emitEvent() {},
      warn() {},
      clientReply() {},
      onFatal() { fatalErrors++ },
      runApply(task) {
        runner.execute(task).then((res) => {
          if (offline.has(id) || engines.get(id) !== eng) { return }
          store.inTransaction(() => executor.run(now, () => eng.onApplyDone(task.cid, null, res)))
        }, (err) => {
          if (offline.has(id) || engines.get(id) !== eng) { return }
          store.inTransaction(() => executor.run(now, () => eng.onApplyDone(task.cid, err, null)))
        })
      },
      commitApply(task) {
        Promise.resolve().then(() => {
          if (offline.has(id) || engines.get(id) !== eng || eng.stopped) { return }
          try {
            runner.commitStaged(task.seq, task.entryHash)
            store.inTransaction(() => executor.run(now, () => eng.onCommitDone(task.cid, null)))
          } catch (err) {
            store.inTransaction(() => executor.run(now, () => eng.onCommitDone(task.cid, err)))
          }
        })
      },
      rollbackApply() {
        runner.rollbackStaged()
      },
    }
    eng = new MonsterEngine(host, {
      viewTimeout: 140,
      heartbeatInterval: 35,
      retryMs: 20,
      rpcTimeout: 60,
      rpcMax: 4,
      appendTimeout: 400,
      keepTarget: 0,
    })
    stores.set(id, store)
    runners.set(id, runner)
    executors.set(id, executor)
    engines.set(id, eng)
    store.inTransaction(() => executor.run(timems, () => eng.start()))
  }

  const closeNode = async (id) => {
    const eng = engines.get(id)
    const runner = runners.get(id)
    const store = stores.get(id)
    if (eng) { try { eng.stop() } catch {} }
    if (runner) { try { await runner.close() } catch {} }
    if (store) { try { store.close() } catch {} }
  }

  try {
    for (const id of nodeIds) { spawnNode(id, 0) }
    await new Promise((r) => setImmediate(r))

    let nextCmd = 1
    const tickAll = async (dt, faultsActive, allowSubmit = true) => {
      now += dt
      const due = []
      let writeIdx = 0
      for (let i = 0; i < inFlight.length; i++) {
        if (inFlight[i].deliverAt <= now) { due.push(inFlight[i]) }
        else { inFlight[writeIdx++] = inFlight[i] }
      }
      inFlight.length = writeIdx

      for (const pkt of due) {
        if (offline.has(pkt.to)) { continue }
        const eng = engines.get(pkt.to)
        const store = stores.get(pkt.to)
        const exec = executors.get(pkt.to)
        if (!eng || !store || !exec) { continue }
        const msg = wire.decodeFrame(pkt.frame)
        store.inTransaction(() => exec.run(now, () => eng.onMessage(msg)))
      }

      for (const id of nodeIds) {
        if (offline.has(id)) { continue }
        stores.get(id).inTransaction(() => executors.get(id).run(now, () => {}))
      }
      // Flush async ApplyRunner microtasks!
      await new Promise((r) => setImmediate(r))

      // Submit real client appends through honest nodes (both direct leader and forwarded replicas!).
      if (allowSubmit) {
        for (const id of honestIds) {
          if (offline.has(id)) { continue }
          const eng = engines.get(id)
          if (eng.state === LEADER && eng.canPropose() && eng.commitView === eng.view && !eng.pendingCommand && eng.appliedSeq >= 0n) {
            const k = nextCmd++
            const payload = Buffer.from(JSON.stringify({ k, v: `v-${k}` }))
            stores.get(id).inTransaction(() => executors.get(id).run(now, () => {
              eng.submit(BigInt(k), [payload])
            }))
          } else if (eng.state !== LEADER && eng.forwarded.size === 0 && eng.appliedSeq >= 0n && rng() < 0.08) {
            const k = nextCmd++
            const payload = Buffer.from(JSON.stringify({ k, v: `fwd-${k}` }))
            stores.get(id).inTransaction(() => executors.get(id).run(now, () => {
              eng.submit(BigInt(k), [payload])
            }))
          }
        }
      }
      await new Promise((r) => setImmediate(r))

      // Crash & restart honest nodes (including mid-staged DB2 transactions!).
      if (faultsActive && rng() < 0.05) {
        const candidate = honestIds[Math.floor(rng() * honestIds.length)]
        if (offline.has(candidate)) {
          offline.delete(candidate)
          spawnNode(candidate, now)
        } else if (offline.size === 0) {
          offline.add(candidate)
          await closeNode(candidate)
        }
      }

      checkSafety()
    }

    for (let step = 0; step < steps; step++) {
      await tickAll(12, true)
    }

    // Heal drops & bring all honest nodes back online.
    dropRate = 0
    selectivePrepareDrop = 0
    for (const id of [...offline]) {
      offline.delete(id)
      spawnNode(id, now)
    }
    for (let step = 0; step < 180; step++) {
      await tickAll(12, false)
    }

    // Final crash-restart of ALL honest nodes to verify DB1/DB2 reconciliation & zero phantom rows!
    for (const id of honestIds) {
      await closeNode(id)
      spawnNode(id, now)
    }
    await new Promise((r) => setImmediate(r))
    for (let step = 0; step < 30; step++) {
      await tickAll(12, false, false)
    }

    const appliedSeqs = honestIds.map((id) => engines.get(id).appliedSeq)
    const minApplied = appliedSeqs.reduce((a, b) => (a < b ? a : b))
    const maxApplied = appliedSeqs.reduce((a, b) => (a > b ? a : b))

    // Compare full SQLite DB2 state across all honest nodes!
    const dumpDb2 = (id) => runners.get(id).db.prepare('SELECT k, v FROM sim_kv ORDER BY k').all()
      .map((r) => `${r.k}=${r.v}`)
    const refRows = dumpDb2(honestIds[0])
    let db2Matches = true
    for (const id of honestIds.slice(1)) {
      const rows = dumpDb2(id)
      if (rows.length !== refRows.length || rows.some((v, idx) => v !== refRows[idx])) {
        db2Matches = false
      }
    }

    return {
      safetyViolations,
      fatalErrors,
      db2Matches,
      rowCount: refRows.length,
      minApplied: Number(minApplied),
      maxApplied: Number(maxApplied),
    }
  } finally {
    for (const id of nodeIds) { await closeNode(id) }
    fs.rmSync(dir, { recursive: true, force: true })
  }
}

test('sim: Layer 2 (MonsterEngine + ApplyRunner + DB2) chaos simulation maintains zero SDC and identical DB2 across restarts (P1/C1, F1)', async (t) => {
  for (const cfg of [
    { label: '0-Byzantine selective-PrepareQC drops', n: 4, byzantineIds: [], seed: 707 },
    { label: '1-Byzantine n0 + drops + restarts', n: 4, byzantineIds: ['n0'], seed: 808 },
  ]) {
    const res = await runLayer2Simulation({ ...cfg, steps: 150 })
    t.equal(res.safetyViolations, 0, `${cfg.label}: ZERO bft_log safety violations`)
    t.equal(res.fatalErrors, 0, `${cfg.label}: ZERO fatal corruption/divergence errors`)
    t.equal(res.db2Matches, true, `${cfg.label}: ALL honest SQLite DB2 tables are 100% identical after restarts (${res.rowCount} rows)`)
    t.ok(res.minApplied >= 4, `${cfg.label}: applied ${res.minApplied} entries (max ${res.maxApplied})`)
    t.ok(res.maxApplied - res.minApplied <= 1, `${cfg.label}: honest replicas converged (${res.minApplied}..${res.maxApplied})`)
  }
})
