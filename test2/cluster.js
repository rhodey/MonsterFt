import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import net from 'node:net'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import {
  MonsterNode,
  Supervisor,
  TcpCluster,
  generateKeyPair,
  verifySyncQc,
  ErrorCodes,
} from '../src2/index.js'
import { databasePaths } from '../src2/storage.js'

function hasDbpage() {
  const db = new DatabaseSync(':memory:')
  try {
    db.prepare('SELECT pgno FROM sqlite_dbpage LIMIT 1').all()
    return true
  } catch {
    return false
  } finally {
    db.close()
  }
}

const DBPAGE_OK = hasDbpage()
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
async function waitUntil(pred, timeoutMs = 12_000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    if (pred()) { return true }
    await sleep(25)
  }
  return false
}

async function reservePorts(count) {
  const servers = []
  const ports = []
  try {
    for (let i = 0; i < count; i++) {
      const srv = net.createServer()
      await new Promise((resolve, reject) => {
        srv.once('error', reject)
        srv.listen(0, '127.0.0.1', resolve)
      })
      servers.push(srv)
      ports.push(srv.address().port)
    }
  } finally {
    await Promise.all(servers.map((s) => new Promise((r) => s.close(() => r()))))
  }
  return ports
}

async function createTcpCluster(n, applyFn, nodeOpts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `monsterft2-tcp-${n}-`))
  const ports = await reservePorts(n)
  const peers = {}
  const tcpPeers = {}
  const keys = new Map()
  for (let i = 0; i < n; i++) {
    const id = `n${i}`
    const kp = generateKeyPair(Buffer.alloc(32, i + 150))
    peers[id] = kp.publicKey
    tcpPeers[id] = { host: '127.0.0.1', port: ports[i] }
    keys.set(id, kp)
  }

  const members = new Map()
  const buildMember = async (id, firstEver, extraOpts = {}) => {
    const transport = new TcpCluster(id, tcpPeers, { bindHost: '127.0.0.1', reconnectDelay: 40 })
    transport.on('error', () => {})
    transport.on('warn', () => {})
    const node = new MonsterNode(
      id, peers, keys.get(id).secretKey,
      (to, frame) => { transport.send(to, frame) },
      path.join(dir, id),
      applyFn(id),
      {
        firstEver,
        walCheckpoint: false,
        viewTimeout: 600,
        heartbeatInterval: 100,
        retryMs: 40,
        rpcTimeout: 300,
        appendTimeout: 5_000,
        tickInterval: 15,
        scrubPages: 0,
        repairPages: 4,
        repairTimeout: 15_000,
        ...nodeOpts,
        ...extraOpts,
      },
    )
    node.on('error', () => {})
    transport.on('message', (frame) => node.onReceive(frame))
    await transport.open()
    const member = { id, transport, node }
    members.set(id, member)
    return member
  }

  return {
    dir,
    peers,
    tcpPeers,
    keys,
    members,
    buildMember,
    async closeAll() {
      await Promise.allSettled([...members.values()].flatMap((m) => [m.node.close(), m.transport.close()]))
      fs.rmSync(dir, { recursive: true, force: true })
    },
  }
}

const simpleKvApply = () => (db, data, _view, seq) => {
  if (seq === 0n) {
    db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
    return null
  }
  const op = JSON.parse(data.toString('utf8'))
  db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
  return `${op.k}=${op.v}`
}

test('cluster: end-to-end TcpCluster N=4 with leader failover, proofs, and restart catch-up', async (t) => {
  const c = await createTcpCluster(4, simpleKvApply)
  try {
    for (let i = 0; i < 4; i++) { await c.buildMember(`n${i}`, true) }
    await Promise.all([...c.members.values()].map((m) => m.node.open()))
    await c.members.get('n0').node.awaitLeader(true)
    await c.members.get('n1').node.awaitLeader(true)

    const [s1, v1, qc1] = await c.members.get('n0').node.appendWithProof(
      Buffer.from(JSON.stringify({ k: 'tcp1', v: 'ok' })),
    )
    t.equal(v1, 'tcp1=ok', 'N=4 TCP leader appendWithProof succeeded')
    t.equal(verifySyncQc(c.peers, 3, s1, [{ status: 'fulfilled', value: v1 }], qc1), true, 'TCP SyncQC verified off-host')

    const [s2, v2, qc2] = await c.members.get('n2').node.appendWithProof(
      Buffer.from(JSON.stringify({ k: 'tcp2', v: 'fwd' })),
    )
    t.equal(v2, 'tcp2=fwd', 'N=4 TCP forwarded appendWithProof succeeded')
    t.equal(verifySyncQc(c.peers, 3, s2, [{ status: 'fulfilled', value: v2 }], qc2), true, 'forwarded TCP SyncQC verified')

    // Crash leader n0 over real TCP and verify n1 takes over view 1!
    await c.members.get('n0').node.close()
    await c.members.get('n0').transport.close()

    const rotated = await waitUntil(() => c.members.get('n1').node.state === 'leader' && c.members.get('n1').node.commitView >= 1n)
    t.equal(rotated, true, 'n1 took over leadership over real TCP after n0 crashed')

    const [, v3] = await c.members.get('n1').node.append(Buffer.from(JSON.stringify({ k: 'tcp3', v: 'view1' })))
    t.equal(v3, 'tcp3=view1', 'new view leader committed over real TCP')

    // Restart n0 from disk (firstEver=false) and verify it catches up over TCP!
    const n0 = await c.buildMember('n0', false)
    await n0.node.open()
    const caught = await waitUntil(() => n0.node.engine.appliedSeq === c.members.get('n1').node.engine.appliedSeq)
    t.equal(caught, true, 'restarted n0 caught up over real TCP')

    const rows0 = n0.node.applyRunner.db.prepare('SELECT k, v FROM kv ORDER BY k').all().map((r) => ({ k: r.k, v: r.v }))
    t.deepEqual(rows0, [
      { k: 'tcp1', v: 'ok' },
      { k: 'tcp2', v: 'fwd' },
      { k: 'tcp3', v: 'view1' },
    ], 'n0 SQLite DB2 matches all committed writes after restart')
  } finally {
    await c.closeAll()
  }
})

test('cluster: end-to-end TcpCluster N=7 (Q=5, f=2) survives 2 simultaneous offline leaders', async (t) => {
  const c = await createTcpCluster(7, simpleKvApply)
  try {
    for (let i = 0; i < 7; i++) { await c.buildMember(`n${i}`, true) }
    await Promise.all([...c.members.values()].map((m) => m.node.open()))
    await c.members.get('n0').node.awaitLeader(true)

    const [, v1] = await c.members.get('n0').node.append(Buffer.from(JSON.stringify({ k: 'seven', v: 'start' })))
    t.equal(v1, 'seven=start', 'N=7 committed initial write over TCP')

    // Simultaneously kill BOTH n0 AND n1 (f=2 crashes)! Round-robin skips view 1 -> lands on n2 (view 2)!
    await Promise.all([
      c.members.get('n0').node.close(),
      c.members.get('n0').transport.close(),
      c.members.get('n1').node.close(),
      c.members.get('n1').transport.close(),
    ])

    const elected = await waitUntil(() => c.members.get('n2').node.state === 'leader' && c.members.get('n2').node.commitView >= 2n)
    t.equal(elected, true, 'N=7 skipped offline n0 & n1 and elected n2 over real TCP')

    const [seq2, v2, qc2] = await c.members.get('n2').node.appendWithProof(
      Buffer.from(JSON.stringify({ k: 'seven2', v: 'survived-f2' })),
    )
    t.equal(v2, 'seven2=survived-f2', 'N=7 committed with 2 nodes dead')
    t.equal(qc2.signatures.length >= 5, true, 'N=7 SyncQC carries >= Q=5 Ed25519 signatures')
    t.equal(verifySyncQc(c.peers, 5, seq2, [{ status: 'fulfilled', value: v2 }], qc2), true, 'N=7 SyncQC verifies off-host')
  } finally {
    await c.closeAll()
  }
})

test('cluster: Supervisor automatically detects REPAIR_OUTSIDE and completes quorum-verified online repair over TCP', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const c = await createTcpCluster(4, () => () => {})
  let supervisor = null
  try {
    let corruptN3Once = true
    const applyFor = (id) => (db, data, _view, seq) => {
      if (seq === 0n) {
        db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
        return null
      }
      const op = JSON.parse(data.toString('utf8'))
      if (id === 'n3' && op.k === 'trigger_flip' && corruptN3Once) {
        corruptN3Once = false
        db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, 'CORRUPT_BITFLIP')
        return 'BAD'
      }
      db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
      return `${op.k}=${op.v}`
    }

    // Boot n0, n1, n2 directly on TcpCluster.
    for (const id of ['n0', 'n1', 'n2']) {
      const transport = new TcpCluster(id, c.tcpPeers, { bindHost: '127.0.0.1', reconnectDelay: 40 })
      transport.on('error', () => {})
      transport.on('warn', () => {})
      const node = new MonsterNode(
        id, c.peers, c.keys.get(id).secretKey,
        (to, frame) => { transport.send(to, frame) },
        path.join(c.dir, id),
        applyFor(id),
        {
          firstEver: true, walCheckpoint: false, viewTimeout: 600,
          heartbeatInterval: 100, retryMs: 40, rpcTimeout: 300, appendTimeout: 5_000,
          tickInterval: 15, scrubPages: 0, repairPages: 4, repairTimeout: 15_000,
        },
      )
      node.on('error', () => {})
      transport.on('message', (frame) => node.onReceive(frame))
      await transport.open()
      c.members.set(id, { id, transport, node })
    }

    // Boot n3 under Supervisor!
    let repairedCount = 0
    let readyCount = 0
    let n3Base = path.join(c.dir, 'n3')
    supervisor = new Supervisor(async (attempt) => {
      const transport = new TcpCluster('n3', c.tcpPeers, { bindHost: '127.0.0.1', reconnectDelay: 40 })
      transport.on('error', () => {})
      transport.on('warn', () => {})
      const node = new MonsterNode(
        'n3', c.peers, c.keys.get('n3').secretKey,
        (to, frame) => { transport.send(to, frame) },
        n3Base,
        applyFor('n3'),
        {
          firstEver: attempt === 1,
          walCheckpoint: false, viewTimeout: 600,
          heartbeatInterval: 100, retryMs: 40, rpcTimeout: 300, appendTimeout: 5_000,
          tickInterval: 15, scrubPages: 0, repairPages: 4, repairTimeout: 15_000,
        },
      )
      transport.on('message', (frame) => node.onReceive(frame))
      await transport.open()
      return {
        node,
        failed: transport.failed,
        stop: () => transport.stop(),
        cleanup: () => transport.close(),
      }
    }, { restartDelay: 50, startupTimeout: 15_000 })

    supervisor.on('error', () => {})
    supervisor.on('repair', () => { repairedCount++ })
    supervisor.on('ready', () => { readyCount++ })

    await Promise.all([
      c.members.get('n0').node.open(),
      c.members.get('n1').node.open(),
      c.members.get('n2').node.open(),
      supervisor.open(),
    ])
    await c.members.get('n0').node.awaitLeader(true)
    t.equal(readyCount, 1, 'Supervisor opened n3 cleanly on attempt 1')

    // Trigger silent DB2 bit-flip on n3 -> n3 halts with REPAIR_OUTSIDE -> Supervisor auto-repairs!
    await c.members.get('n0').node.append(Buffer.from(JSON.stringify({ k: 'before', v: '1' })))
    await c.members.get('n0').node.append(Buffer.from(JSON.stringify({ k: 'trigger_flip', v: 'GOOD' })))

    const autoRepaired = await waitUntil(() => repairedCount >= 1 && readyCount >= 2 && supervisor.node?.isOpen)
    t.equal(autoRepaired, true, 'Supervisor detected REPAIR_OUTSIDE, ran online repair over TCP, and reopened n3!')
    // P-1: Every completed repair triggers voluntary view advance v -> v + 1; await new leader commit!
    await supervisor.node.awaitLeader(true)
    await supervisor.node.append(Buffer.from(JSON.stringify({ k: 'after', v: '2' })))
    const caught = await waitUntil(() => supervisor.node?.engine?.appliedSeq === c.members.get('n0').node.engine.appliedSeq)
    t.equal(caught, true, 'auto-repaired n3 caught up to post-repair writes')

    const rows = supervisor.node.applyRunner.db.prepare('SELECT k, v FROM kv ORDER BY k').all().map((r) => ({ k: r.k, v: r.v }))
    t.deepEqual(rows, [
      { k: 'after', v: '2' },
      { k: 'before', v: '1' },
      { k: 'trigger_flip', v: 'GOOD' },
    ], 'auto-repaired n3 replaced corrupted row with authentic cluster state!')
    void databasePaths
    void ErrorCodes
  } finally {
    if (supervisor) { await supervisor.close() }
    await c.closeAll()
  }
})

test('cluster: Supervisor aborts hung open() and repair() immediately when transport cfg.failed rejects (C20)', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-sup-c20-'))
  const peers = {}
  const kps = []
  for (let i = 0; i < 4; i++) {
    const kp = generateKeyPair(Buffer.alloc(32, i + 210))
    peers[`n${i}`] = kp.publicKey
    kps.push(kp)
  }
  let attempts = 0
  let stoppedCount = 0
  const startMs = Date.now()

  const sup = new Supervisor(async (attempt) => {
    attempts = attempt
    let failTransport = null
    const failed = new Promise((_res, rej) => { failTransport = rej })
    failed.catch(() => {})

    const node = new MonsterNode('n0', peers, kps[0].secretKey, () => {}, path.join(dir, 'n0'), () => {}, {
      firstEver: true,
      walCheckpoint: false,
    })
    const origStop = node.stop.bind(node)
    node.stop = () => { stoppedCount++; return origStop() }
    node.close = async () => {}
    node.prepareAutoRepair = async () => ({ id: 'n0', deadline: Date.now() + 60_000 })

    if (attempt === 1) {
      // Hang open() forever while transport fails after 50ms!
      node.open = () => new Promise(() => {})
      setTimeout(() => failTransport(new Error('transport died during open')), 50)
    } else if (attempt === 2) {
      // Open fails with repairNeeded=true -> schedules pendingRepair for attempt 3.
      node.open = async () => {
        node._repairReason = new Error('needs repair')
        throw node._repairReason
      }
    } else if (attempt === 3) {
      // Hang repair() forever while transport fails after 50ms!
      node.repair = () => new Promise(() => {})
      setTimeout(() => failTransport(new Error('transport died during repair')), 50)
    } else {
      // Attempt 4 finishes repair() and open() cleanly!
      node.repair = async () => {}
      node.open = async () => { node._open = true }
    }
    return { node, failed, stop: () => {}, cleanup: async () => {} }
  }, { restartDelay: 20, startupTimeout: 10_000 })

  sup.on('error', () => {})
  try {
    await sup.open()
    const elapsed = Date.now() - startMs
    t.equal(attempts, 4, 'C20: Supervisor recovered on attempt 4 after aborting hung open() and hung repair()')
    t.ok(stoppedCount >= 2, `C20: node.stop() called on transport abort (${stoppedCount} times)`)
    t.ok(elapsed < 3_000, `C20: aborted rapidly in ${elapsed}ms (did not wait 10s startupTimeout / 1hr repairTimeout)`)
  } finally {
    await sup.close()
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('cluster: TcpCluster N=4 with walCheckpoint: true commits cleanly and shuts down worker threads (F1)', async (t) => {
  const c = await createTcpCluster(4, simpleKvApply, { walCheckpoint: true })
  try {
    for (let i = 0; i < 4; i++) { await c.buildMember(`n${i}`, true) }
    await Promise.all([...c.members.values()].map((m) => m.node.open()))
    await c.members.get('n0').node.awaitLeader(true)

    for (let k = 1; k <= 5; k++) {
      const [, v] = await c.members.get('n0').node.append(Buffer.from(JSON.stringify({ k: `wal${k}`, v: `v${k}` })))
      t.equal(v, `wal${k}=v${k}`, `walCheckpoint=true write ${k} committed`)
    }
    const synced = await waitUntil(() => [...c.members.values()].every((m) => m.node.engine.appliedSeq === 5n))
    t.equal(synced, true, 'F1: all 4 nodes synced with walCheckpoint: true')
  } finally {
    await c.closeAll()
  }
})

test('cluster: C-12 Supervisor.drainCmd() stops restart loop cleanly without leaking', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-sup-drain-'))
  const peers = {}
  const kps = []
  for (let i = 0; i < 4; i++) {
    const kp = generateKeyPair(Buffer.alloc(32, i + 230))
    peers[`n${i}`] = kp.publicKey
    kps.push(kp)
  }
  let setupCount = 0
  let drained = false
  let cleanedUp = false
  const sup = new Supervisor(async () => {
    setupCount++
    const node = new MonsterNode('n0', peers, kps[0].secretKey, () => {}, path.join(dir, 'n0'), () => {}, {
      firstEver: true, walCheckpoint: false,
    })
    node.open = async () => { node._open = true }
    node.drainCmd = async () => { drained = true }
    node.close = async () => { node._open = false }
    return { node, stop: () => {}, cleanup: async () => { cleanedUp = true } }
  }, { restartDelay: 20, startupTimeout: 5_000 })
  sup.on('error', () => {})
  try {
    await sup.open()
    await sup.drainCmd()
    t.equal(drained, true, 'C-12: Supervisor.drainCmd() delegated to node.drainCmd()')
    t.equal(sup.isStopped, true, 'C-12: Supervisor.drainCmd() stopped supervisor loop')
    t.equal(cleanedUp, true, 'C-12: Supervisor.drainCmd() awaited cleanup of running loop')
    await sleep(60)
    t.equal(setupCount, 1, 'C-12: no spurious restarts spawned after Supervisor.drainCmd()')
  } finally {
    await sup.close()
    fs.rmSync(dir, { recursive: true, force: true })
  }

  // M-6: Supervisor.drainCmd() still stops loop & awaits cleanup even when node.drainCmd() rejects!
  const dir2 = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-sup-drain-err-'))
  let cleanedUp2 = false
  let setupCount2 = 0
  const sup2 = new Supervisor(async () => {
    setupCount2++
    const node = new MonsterNode('n0', peers, kps[0].secretKey, () => {}, path.join(dir2, 'n0'), () => {}, {
      firstEver: true, walCheckpoint: false,
    })
    node.open = async () => { node._open = true }
    node.drainCmd = async () => { throw new Error('drain-failed') }
    node.close = async () => { node._open = false }
    return { node, stop: () => {}, cleanup: async () => { cleanedUp2 = true } }
  }, { restartDelay: 20, startupTimeout: 5_000 })
  sup2.on('error', () => {})
  try {
    await sup2.open()
    let drainErr = null
    try {
      await sup2.drainCmd()
    } catch (err) {
      drainErr = err
    }
    t.equal(drainErr?.message, 'drain-failed', 'M-6: Supervisor.drainCmd() propagated node.drainCmd() rejection')
    t.equal(sup2.isStopped, true, 'M-6: Supervisor.drainCmd() still marked stopped on rejection')
    t.equal(cleanedUp2, true, 'M-6: Supervisor.drainCmd() still ran cleanup in finally')
    await sleep(60)
    t.equal(setupCount2, 1, 'M-6: no spurious restarts after rejecting Supervisor.drainCmd()')
  } finally {
    await sup2.close()
    fs.rmSync(dir2, { recursive: true, force: true })
  }

  // F-13.7: Supervisor.drainCmd() called BEFORE open() marks _closed = true and emits 'close' once!
  const sup3 = new Supervisor(async () => { throw new Error('should-not-run') }, { restartDelay: 20 })
  let closed3 = 0
  sup3.on('close', () => { closed3++ })
  await sup3.drainCmd()
  t.equal(sup3.isStopped, true, 'F-13.7: Supervisor.drainCmd() before open() sets isStopped = true')
  t.equal(sup3._closed, true, 'F-13.7: Supervisor.drainCmd() before open() sets _closed = true')
  t.equal(closed3, 1, 'F-13.7: Supervisor.drainCmd() before open() emits close event')
  await sup3.close()
  t.equal(closed3, 1, 'F-13.7: subsequent close() does not duplicate close event')
})
