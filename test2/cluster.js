import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import net from 'node:net'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import {
  MonsterNode,
  MonsterApply,
  Supervisor,
  TcpCluster,
  UdxRouter,
  generateKeyPair,
  verifySyncQc,
  ErrorCodes,
} from '../src2/index.js'
import { databasePaths } from '../src2/storage.js'

const FIXTURE_DIR = path.resolve(path.dirname(new URL(import.meta.url).pathname), 'fixtures')
const SUP_NODE_FILE = path.join(FIXTURE_DIR, 'sup-node.js')
const SUP_APPLY_FILE = path.join(FIXTURE_DIR, 'sup-apply.js')
const MOCK_CHILD_FILE = path.join(FIXTURE_DIR, 'mock-child.js')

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
    const dbPath = path.join(dir, id)
    const transport = new TcpCluster(id, tcpPeers, { bindHost: '127.0.0.1', reconnectDelay: 40 })
    transport.on('error', () => {})
    transport.on('warn', () => {})
    const local = new Map()
    const mergedOpts = {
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
    }
    const node = new MonsterNode(
      id, peers, keys.get(id).secretKey,
      (to, frame) => { transport.send(to, frame) },
      (to, frame) => { local.get(to)?.onReceive(frame, 'node') },
      dbPath,
      mergedOpts,
    )
    const applyProc = new MonsterApply(
      id,
      (to, frame) => { local.get(to)?.onReceive(frame, 'apply') },
      dbPath,
      applyFn(id),
      { walCheckpoint: mergedOpts.walCheckpoint },
    )
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    transport.on('message', (frame) => node.onReceive(frame))
    await transport.open()
    const member = { id, transport, node, applyProc }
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
    async closeMember(id) {
      const m = members.get(id)
      if (!m) { return }
      await Promise.allSettled([m.node.close(), m.applyProc.close(), m.transport.close()])
    },
    async closeAll() {
      await Promise.allSettled([...members.values()].flatMap((m) => [m.node.close(), m.applyProc.close(), m.transport.close()]))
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

    const p1 = Buffer.from(JSON.stringify({ k: 'tcp1', v: 'ok' }))
    const [s1, v1, qc1] = await c.members.get('n0').node.appendWithProof(p1)
    t.equal(v1, 'tcp1=ok', 'N=4 TCP leader appendWithProof succeeded')
    t.equal(verifySyncQc(c.peers, 3, s1, [{ status: 'fulfilled', value: v1 }], qc1, [p1]), true, 'TCP SyncQC verified off-host')

    const p2 = Buffer.from(JSON.stringify({ k: 'tcp2', v: 'fwd' }))
    const [s2, v2, qc2] = await c.members.get('n2').node.appendWithProof(p2)
    t.equal(v2, 'tcp2=fwd', 'N=4 TCP forwarded appendWithProof succeeded')
    t.equal(verifySyncQc(c.peers, 3, s2, [{ status: 'fulfilled', value: v2 }], qc2, [p2]), true, 'forwarded TCP SyncQC verified')

    // Crash leader n0 over real TCP and verify n1 takes over view 1!
    await c.closeMember('n0')

    const rotated = await waitUntil(() => c.members.get('n1').node.state === 'leader' && c.members.get('n1').node.commitView >= 1n)
    t.equal(rotated, true, 'n1 took over leadership over real TCP after n0 crashed')

    const [, v3] = await c.members.get('n1').node.append(Buffer.from(JSON.stringify({ k: 'tcp3', v: 'view1' })))
    t.equal(v3, 'tcp3=view1', 'new view leader committed over real TCP')

    // Restart n0 from disk (firstEver=false) and verify it catches up over TCP!
    const n0 = await c.buildMember('n0', false)
    await n0.node.open()
    const caught = await waitUntil(() => n0.node.engine.appliedSeq === c.members.get('n1').node.engine.appliedSeq)
    t.equal(caught, true, 'restarted n0 caught up over real TCP')

    const rows0 = n0.applyProc.db.prepare('SELECT k, v FROM kv ORDER BY k').all().map((r) => ({ k: r.k, v: r.v }))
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
    await Promise.all([c.closeMember('n0'), c.closeMember('n1')])

    const elected = await waitUntil(() => c.members.get('n2').node.state === 'leader' && c.members.get('n2').node.commitView >= 2n)
    t.equal(elected, true, 'N=7 skipped offline n0 & n1 and elected n2 over real TCP')

    const p7 = Buffer.from(JSON.stringify({ k: 'seven2', v: 'survived-f2' }))
    const [seq2, v2, qc2] = await c.members.get('n2').node.appendWithProof(p7)
    t.equal(v2, 'seven2=survived-f2', 'N=7 committed with 2 nodes dead')
    t.equal(qc2.signatures.length >= 5, true, 'N=7 SyncQC carries >= Q=5 Ed25519 signatures')
    t.equal(verifySyncQc(c.peers, 5, seq2, [{ status: 'fulfilled', value: v2 }], qc2, [p7]), true, 'N=7 SyncQC verifies off-host')
  } finally {
    await c.closeAll()
  }
})

test('cluster: 2-child UDS Supervisor detects REPAIR_OUTSIDE and completes quorum-verified online repair over TCP via localSend', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const c = await createTcpCluster(4, simpleKvApply)
  const [ctrlPort] = await reservePorts(1)
  let supervisor = null
  try {
    // Boot n0, n1, n2 in-process on TcpCluster.
    for (const id of ['n0', 'n1', 'n2']) { await c.buildMember(id, true) }

    const peersHex = Object.fromEntries(
      Object.entries(c.peers).map(([id, pk]) => [id, Buffer.from(pk).toString('hex')]),
    )
    const n3Base = path.join(c.dir, 'n3')
    const corruptMarker = path.join(c.dir, 'corrupt-once.flag')
    let repairedCount = 0
    let openCount = 0

    supervisor = new Supervisor(async (attempt) => {
      const local = new UdxRouter(['node', 'apply'])
      local.on('error', () => {})
      local.on('message', (from, frame) => supervisor.onReceive(frame, from))
      await local.open()

      const nodeApplyPath = path.join(local.directory, 'na')
      const nodeCfgPath = path.join(local.directory, `node-${attempt}.json`)
      const applyCfgPath = path.join(local.directory, `apply-${attempt}.json`)
      const baseOpts = {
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
        supervisorHeartbeatInterval: 250,
      }
      fs.writeFileSync(nodeCfgPath, JSON.stringify({
        id: 'n3',
        peersHex,
        secretKeyHex: Buffer.from(c.keys.get('n3').secretKey).toString('hex'),
        tcpPeers: c.tcpPeers,
        dbPath: n3Base,
        superPath: local.paths.node,
        nodeApplyPath,
        controlPort: ctrlPort,
        opts: baseOpts,
      }))
      fs.writeFileSync(applyCfgPath, JSON.stringify({
        id: 'n3',
        dbPath: n3Base,
        superPath: local.paths.apply,
        nodeApplyPath,
        corruptKey: 'trigger_flip',
        corruptMarker,
        opts: baseOpts,
      }))

      return {
        localSend: (to, frame) => local.send(to, frame),
        children: {
          node: { file: SUP_NODE_FILE, args: [nodeCfgPath] },
          apply: { file: SUP_APPLY_FILE, args: [applyCfgPath] },
        },
        ready: (roles) => local.ready(roles),
        failed: local.failed,
        stop: () => local.stop(),
        cleanup: () => local.close(),
      }
    }, { firstEver: true, restartDelay: 50, startupTimeout: 15_000, heartbeatInterval: 250 })

    supervisor.on('error', () => {})
    supervisor.on('repair', () => { repairedCount++ })
    supervisor.on('open', () => { openCount++ })

    await Promise.all([
      c.members.get('n0').node.open(),
      c.members.get('n1').node.open(),
      c.members.get('n2').node.open(),
      supervisor.open(),
    ])
    await c.members.get('n0').node.awaitLeader(true)
    t.equal(openCount, 1, 'Supervisor opened 2-child UDS n3 cleanly on attempt 1')

    // Trigger silent DB2 bit-flip on n3's Apply process -> n3 halts with REPAIR_OUTSIDE ->
    // Supervisor kills both children, spawns 'node' ONLY, sends sup_repair over localSend, then reopens both!
    await c.members.get('n0').node.append(Buffer.from(JSON.stringify({ k: 'before', v: '1' })))
    await c.members.get('n0').node.append(Buffer.from(JSON.stringify({ k: 'trigger_flip', v: 'GOOD' })))

    const autoRepaired = await waitUntil(() => repairedCount >= 1 && openCount >= 2, 15_000)
    t.equal(autoRepaired, true, 'Supervisor detected REPAIR_OUTSIDE, ran online repair via sup_repair over localSend, and reopened n3!')

    // Call append() directly inside the supervised 'node' child process via HTTP control endpoint!
    const callCtrl = async (urlPath, body = {}) => {
      const r = await fetch(`http://127.0.0.1:${ctrlPort}${urlPath}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(body),
      })
      const json = await r.json()
      if (!json.ok) { throw new Error(`ctrl ${urlPath} failed: ${json.message}`) }
      return json
    }

    await callCtrl('/awaitLeader', { commit: true })
    const appRes = await callCtrl('/append', { payload: JSON.stringify({ k: 'after', v: '2' }) })
    t.equal(appRes.value, 'after=2', 'user app called node.append() directly inside supervised node child process!')

    const caught = await waitUntil(async () => false, 1) // wait via polling /status
    void caught
    let syncedOk = false
    const syncDeadline = Date.now() + 8_000
    while (Date.now() < syncDeadline) {
      const st = await callCtrl('/status')
      if (BigInt(st.appliedSeq) === c.members.get('n0').node.engine.appliedSeq) {
        syncedOk = true
        break
      }
      await sleep(30)
    }
    t.equal(syncedOk, true, 'auto-repaired 2-child UDS n3 caught up to post-repair writes')

    // Close supervisor gracefully so DB2 WAL flushes, then verify authentic rows on disk!
    await supervisor.close(true)
    supervisor = null
    const checkDb = new DatabaseSync(databasePaths(n3Base).db2, { readBigInts: true })
    try {
      const rows = checkDb.prepare('SELECT k, v FROM kv ORDER BY k').all().map((r) => ({ k: r.k, v: r.v }))
      t.deepEqual(rows, [
        { k: 'after', v: '2' },
        { k: 'before', v: '1' },
        { k: 'trigger_flip', v: 'GOOD' },
      ], 'auto-repaired 2-child n3 replaced corrupted row with authentic cluster state!')
    } finally {
      checkDb.close()
    }
    void ErrorCodes
  } finally {
    if (supervisor) { await supervisor.close() }
    await c.closeAll()
  }
})

test('cluster: Supervisor aborts hung open() and repair() immediately when transport setup.failed rejects (C20)', async (t) => {
  let attempts = 0
  let stoppedCount = 0
  const startMs = Date.now()

  const sup = new Supervisor(async (attempt) => {
    attempts = attempt
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => sup.onReceive(frame, from))
    await local.open()

    let failTransport = null
    const failed = Promise.race([
      local.failed,
      new Promise((_res, rej) => { failTransport = rej }),
    ])
    failed.catch(() => {})

    const mode = attempt === 1
      ? 'hang_open'
      : attempt === 2
        ? 'need_repair'
        : attempt === 3
          ? 'hang_repair'
          : 'ok'

    const cfgPath = path.join(local.directory, `mock-${attempt}.json`)
    fs.writeFileSync(cfgPath, JSON.stringify({
      superNodePath: local.paths.node,
      superApplyPath: local.paths.apply,
      heartbeatInterval: 100,
      mode,
    }))

    if (attempt === 1) {
      setTimeout(() => failTransport(new Error('transport died during open')), 120)
    } else if (attempt === 3) {
      setTimeout(() => failTransport(new Error('transport died during repair')), 120)
    }

    return {
      localSend: (to, frame) => local.send(to, frame),
      children: {
        node: { file: MOCK_CHILD_FILE, args: [cfgPath] },
        apply: { file: MOCK_CHILD_FILE, args: [cfgPath] },
      },
      ready: (roles) => local.ready(roles),
      failed,
      stop: () => { stoppedCount++; local.stop() },
      cleanup: () => local.close(),
    }
  }, { restartDelay: 20, startupTimeout: 10_000, heartbeatInterval: 200 })

  sup.on('error', () => {})
  try {
    await sup.open()
    const elapsed = Date.now() - startMs
    t.equal(attempts, 5, 'C20: Supervisor aborted hung open (1), caught repairNeeded (2), aborted hung repair (3), completed repair (4), and opened cleanly (5)')
    t.ok(stoppedCount >= 4, `C20: setup.stop() called on abort & repair transitions (${stoppedCount} times)`)
    t.ok(elapsed < 5_000, `C20: aborted rapidly in ${elapsed}ms (did not wait 10s startupTimeout / 1hr repairTimeout)`)
  } finally {
    await sup.close()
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
  let setupCount = 0
  let cleanedUp = false
  const drainMarker = path.join(dir, 'drained.flag')
  const sup = new Supervisor(async (attempt) => {
    setupCount++
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => sup.onReceive(frame, from))
    await local.open()
    const cfgPath = path.join(local.directory, `drain-${attempt}.json`)
    fs.writeFileSync(cfgPath, JSON.stringify({
      superNodePath: local.paths.node,
      superApplyPath: local.paths.apply,
      heartbeatInterval: 100,
      mode: 'ok',
      drainMarker,
    }))
    return {
      localSend: (to, frame) => local.send(to, frame),
      children: {
        node: { file: MOCK_CHILD_FILE, args: [cfgPath] },
        apply: { file: MOCK_CHILD_FILE, args: [cfgPath] },
      },
      ready: (roles) => local.ready(roles),
      failed: local.failed,
      stop: () => local.stop(),
      cleanup: async () => { cleanedUp = true; await local.close() },
    }
  }, { restartDelay: 20, startupTimeout: 5_000, heartbeatInterval: 200 })
  sup.on('error', () => {})
  try {
    await sup.open()
    await sup.drainCmd()
    t.equal(fs.existsSync(drainMarker), true, 'C-12: Supervisor.drainCmd() sent sup_drain to node child')
    t.equal(sup.isStopped, true, 'C-12: Supervisor.drainCmd() stopped supervisor loop')
    t.equal(cleanedUp, true, 'C-12: Supervisor.drainCmd() awaited cleanup of running loop')
    await sleep(60)
    t.equal(setupCount, 1, 'C-12: no spurious restarts spawned after Supervisor.drainCmd()')
  } finally {
    await sup.close()
    fs.rmSync(dir, { recursive: true, force: true })
  }

  // M-6: Supervisor.drainCmd() still stops loop & awaits cleanup even when node sup_drain rejects!
  let cleanedUp2 = false
  let setupCount2 = 0
  const sup2 = new Supervisor(async (attempt) => {
    setupCount2++
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => sup2.onReceive(frame, from))
    await local.open()
    const cfgPath = path.join(local.directory, `drain2-${attempt}.json`)
    fs.writeFileSync(cfgPath, JSON.stringify({
      superNodePath: local.paths.node,
      superApplyPath: local.paths.apply,
      heartbeatInterval: 100,
      mode: 'ok',
      drainMode: 'fail',
    }))
    return {
      localSend: (to, frame) => local.send(to, frame),
      children: {
        node: { file: MOCK_CHILD_FILE, args: [cfgPath] },
        apply: { file: MOCK_CHILD_FILE, args: [cfgPath] },
      },
      ready: (roles) => local.ready(roles),
      failed: local.failed,
      stop: () => local.stop(),
      cleanup: async () => { cleanedUp2 = true; await local.close() },
    }
  }, { restartDelay: 20, startupTimeout: 5_000, heartbeatInterval: 200 })
  sup2.on('error', () => {})
  try {
    await sup2.open()
    let drainErr = null
    try {
      await sup2.drainCmd()
    } catch (err) {
      drainErr = err
    }
    t.equal(drainErr?.message, 'drain-failed', 'M-6: Supervisor.drainCmd() propagated node sup_drain rejection')
    t.equal(sup2.isStopped, true, 'M-6: Supervisor.drainCmd() still marked stopped on rejection')
    t.equal(cleanedUp2, true, 'M-6: Supervisor.drainCmd() still ran cleanup in finally')
    await sleep(60)
    t.equal(setupCount2, 1, 'M-6: no spurious restarts after rejecting Supervisor.drainCmd()')
  } finally {
    await sup2.close()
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
