import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as Err from '../src2/error.js'
import * as C from '../src2/crypto.js'
import { MonsterNode } from '../src2/node.js'
import { MonsterApply } from '../src2/apply.js'
import { MonsterEngine } from '../src2/monster.js'

function makeRetentionCluster(n, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-ret-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = C.generateKeyPair(Buffer.alloc(32, i + 61))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }
  const nodes = new Map()
  const applies = new Map()
  const dropped = new Set()

  const send = (from) => (to, frame) => {
    if (dropped.has(from) || dropped.has(to)) { return }
    const target = nodes.get(to)
    if (target) { setImmediate(() => target.onReceive(frame)) }
  }

  const apply = (db, data, _view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE log_kv (k INTEGER PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const v = data.toString('utf8')
    db.prepare('INSERT INTO log_kv (k, v) VALUES (?, ?)').run(seq, v)
    return v
  }

  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send(id), (to, frame) => {
      local.get(to)?.onReceive(frame, 'node')
    }, dbPath, {
      firstEver: true,
      walCheckpoint: false,
      viewTimeout: 400,
      heartbeatInterval: 60,
      retryMs: 30,
      rpcTimeout: 100,
      appendTimeout: 3_000,
      tickInterval: 10,
      keepTarget: opts.keepTarget ?? 4,
      keepTrigger: opts.keepTrigger ?? 6,
      engineClass: MonsterEngine,
    })
    const applyProc = new MonsterApply(id, (to, frame) => {
      local.get(to)?.onReceive(frame, 'apply')
    }, dbPath, apply, { walCheckpoint: false })
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    nodes.set(id, node)
    applies.set(id, applyProc)
  }

  return {
    nodes,
    applies,
    dropped,
    async openAll() {
      await Promise.all([...nodes.values()].map((node) => node.open()))
    },
    async closeAll() {
      await Promise.allSettled([
        ...[...nodes.values()].map((node) => node.close()),
        ...[...applies.values()].map((a) => a.close()),
      ])
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

test('retention: keepTarget/keepTrigger prunes bft_log and lagging replica halts with REPAIR_NO_REPL', async (t) => {
  const cluster = makeRetentionCluster(4, { keepTarget: 4, keepTrigger: 6 })
  try {
    cluster.dropped.add('n3')
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)

    for (let i = 1; i <= 8; i++) {
      const [seq] = await cluster.nodes.get('n0').append(Buffer.from(`v${i}`))
      t.equal(seq, BigInt(i), `committed seq ${i}`)
    }

    // All 3 online nodes should have pruned older bft_log entries while keeping >= 4 entries.
    const begin0 = cluster.nodes.get('n0').store.log.begin
    t.ok(begin0 >= 3n, `leader pruned log.begin to ${begin0}`)
    t.ok(cluster.nodes.get('n0').commitSeq - begin0 + 1n >= 4n, 'retained at least keepTarget entries')

    // Reconnect n3 (which is still at commitSeq = -1): f+1 = 2 peers respond forgot=true -> REPAIR_NO_REPL!
    const n3ErrPromise = new Promise((resolve) => cluster.nodes.get('n3').once('error', resolve))
    cluster.dropped.delete('n3')
    const err = await n3ErrPromise
    t.equal(err.code, Err.REPAIR_NO_REPL, 'pruned-behind replica halts with REPAIR_NO_REPL')
    t.equal(cluster.nodes.get('n3').repairNeeded, true, 'n3 marks repairNeeded')
  } finally {
    await cluster.closeAll()
  }
})

test('retention: drainCmd finishes in-flight command and rejects new appends with DRAINING', async (t) => {
  const cluster = makeRetentionCluster(4, { keepTarget: 0 })
  try {
    await cluster.openAll()
    await cluster.nodes.get('n0').awaitLeader(true)

    const p1 = cluster.nodes.get('n0').append(Buffer.from('in-flight'))
    const drainPromise = cluster.nodes.get('n0').drainCmd()

    let drainErr = null
    try {
      await cluster.nodes.get('n0').append(Buffer.from('after-drain'))
    } catch (err) {
      drainErr = err
    }
    t.equal(drainErr?.code, Err.DRAINING, 'append after drainCmd rejected with DRAINING')

    const [seq1, val1] = await p1
    t.equal(seq1, 1n, 'in-flight command finished cleanly')
    t.equal(val1, 'in-flight', 'in-flight result intact')
    await drainPromise
    t.pass('drainCmd resolved once in-flight command completed')
  } finally {
    await cluster.closeAll()
  }
})

test('retention: S-8 drainCmd resolves on leader step-down, awaits replica forwards, and blocks RepairBegin admission', async (t) => {
  // 1. Leader drainCmd() settles cleanly if leader steps down while activeProposal is in flight!
  const c1 = makeRetentionCluster(4, { keepTarget: 0, viewTimeout: 250 })
  try {
    await c1.openAll()
    const n0 = c1.nodes.get('n0')
    await n0.awaitLeader(true)
    // Drop n0's network right as we submit a command so activeProposal stays pending until leader loses view!
    c1.dropped.add('n0')
    const pCmd = n0.append(Buffer.from('stuck-cmd')).catch((e) => e)
    const pDrain = n0.drainCmd()
    const [cmdRes, drainRes] = await Promise.all([
      pCmd,
      Promise.race([pDrain.then(() => 'drained'), new Promise((r) => setTimeout(() => r('hung'), 2_000))]),
    ])
    t.equal(cmdRes?.code, Err.NOT_LEADER, 'S-8a: in-flight command failed with NOT_LEADER on step-down')
    t.equal(drainRes, 'drained', 'S-8a: leader drainCmd() resolved cleanly upon step-down (did not hang forever!)')
  } finally {
    await c1.closeAll()
  }

  // 2. Replica drainCmd() waits for in-flight forwarded command to settle before resolving!
  const c2 = makeRetentionCluster(4, { keepTarget: 0 })
  try {
    await c2.openAll()
    await c2.nodes.get('n0').awaitLeader(true)
    const n1 = c2.nodes.get('n1')
    await n1.awaitLeader(true)
    // Pause delivery from n1 briefly so the forwarded append is genuinely in flight when drainCmd() is called.
    c2.dropped.add('n1')
    let drainSettled = false
    const pFwd = n1.append(Buffer.from('replica-inflight'))
    const pDrain = n1.drainCmd().then(() => { drainSettled = true })
    await new Promise((r) => setTimeout(r, 40))
    t.equal(n1.engine.forwarded.size, 1, 'S-8b: replica has 1 in-flight forwarded command')
    t.equal(drainSettled, false, 'S-8b: replica drainCmd() stayed pending while forwarded command was in flight!')
    c2.dropped.delete('n1')
    const [seqFwd, valFwd] = await pFwd
    await pDrain
    t.equal(seqFwd, 1n, 'S-8b: in-flight forwarded command committed cleanly')
    t.equal(valFwd, 'replica-inflight', 'S-8b: forwarded command outcome intact')
    t.equal(drainSettled, true, 'S-8b: replica drainCmd() resolved once forwarded command settled')
    let afterErr = null
    try { await n1.append(Buffer.from('after-replica-drain')) } catch (e) { afterErr = e }
    t.equal(afterErr?.code, Err.DRAINING, 'S-8b: replica rejected new append with DRAINING after drainCmd()')
  } finally {
    await c2.closeAll()
  }

  // 3. Draining leader rejects repair_request with DRAINING and ignores repair_forward!
  const c3 = makeRetentionCluster(4, { keepTarget: 0 })
  try {
    const { RepairEngine } = await import('../src2/repair/repair-engine.js')
    const { default: crypto } = await import('node:crypto')
    await c3.closeAll()
    // Build a quick RepairEngine cluster to test _onRepairRequest / _onRepairForward during drain.
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-s8-rep-'))
    const peers = {}
    const keys = new Map()
    const nodes = new Map()
    const applies = new Map()
    const replies = []
    for (let i = 0; i < 4; i++) {
      const id = `n${i}`
      const kp = C.generateKeyPair(Buffer.alloc(32, i + 91))
      peers[id] = kp.publicKey
      keys.set(id, kp)
    }
    const { pubKeys } = C.normalizePeers(peers)
    const cid = C.clusterId(pubKeys)
    try {
      for (let i = 0; i < 4; i++) {
        const id = `n${i}`
        const dbPath = path.join(dir, id)
        const local = new Map()
        const send = (to, frame) => {
          const msg = C.decodeSignedFrame(frame, pubKeys)
          if (to === 'n3' && msg.type === 'repair_err') { replies.push(msg) }
          const dst = nodes.get(to)
          if (dst && dst.isOpen) { setImmediate(() => dst.onReceive(frame)) }
        }
        const node = new MonsterNode(id, peers, keys.get(id).secretKey, send, (to, frame) => {
          local.get(to)?.onReceive(frame, 'node')
        }, dbPath, { firstEver: true, walCheckpoint: false, engineClass: RepairEngine, repairPages: 4, scrubPages: 0 })
        const applyProc = new MonsterApply(id, (to, frame) => {
          local.get(to)?.onReceive(frame, 'apply')
        }, dbPath, (_db, data, _v, seq) => {
          if (seq === 0n) { return null }
          return data.toString('utf8')
        }, { walCheckpoint: false })
        node.on('error', () => {})
        applyProc.on('error', () => {})
        local.set('node', node)
        local.set('apply', applyProc)
        nodes.set(id, node)
        applies.set(id, applyProc)
      }
      await Promise.all([...nodes.values()].map((n) => n.open()))
      const n0 = nodes.get('n0')
      await n0.awaitLeader(true)
      await n0.drainCmd()
      const seqBefore = n0.commitSeq
      const attempt = crypto.randomUUID()
      const sig = C.signRepairRequest(0n, attempt, 4, keys.get('n3').secretKey, cid)
      n0.onReceive(C.encodeSignedFrame({
        from: 'n3', type: 'repair_request', cid: 77n, view: 0n, attempt, repairPages: 4, sig,
      }, keys.get('n3').secretKey, cid))
      n0.onReceive(C.encodeSignedFrame({
        from: 'n1', type: 'repair_forward', target: 'n3', view: 0n, attempt, repairPages: 4, sig,
      }, keys.get('n1').secretKey, cid))
      await new Promise((r) => setTimeout(r, 80))
      t.equal(replies.some((r) => r.error?.code === Err.DRAINING), true, 'S-8c: draining leader rejected repair_request with DRAINING')
      t.equal(n0.engine.donor, null, 'S-8c: draining leader ignored repair_forward and did not open donor session')
      t.equal(n0.commitSeq, seqBefore, 'S-8c: draining leader did not commit RepairBegin')
    } finally {
      await Promise.allSettled([
        ...[...nodes.values()].map((n) => n.close()),
        ...[...applies.values()].map((a) => a.close()),
      ])
      fs.rmSync(dir, { recursive: true, force: true })
    }
  } finally {
    await c3.closeAll().catch(() => {})
  }
})
