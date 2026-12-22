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
  udxClient,
  udxServer,
  generateKeyPair,
  verifySyncQc,
  ErrorCodes,
} from '../src2/index.js'
import { databasePaths } from '../src2/storage.js'
import * as wire from '../src2/wire.js'

const FIXTURE_DIR = path.resolve(path.dirname(new URL(import.meta.url).pathname), 'fixtures')
const SUP_NODE_FILE = path.join(FIXTURE_DIR, 'sup-node.js')
const SUP_APPLY_FILE = path.join(FIXTURE_DIR, 'sup-apply.js')
const MOCK_CHILD_FILE = path.join(FIXTURE_DIR, 'mock-child.js')

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
async function waitUntil(pred, timeoutMs = 15_000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    if (await pred()) { return true }
    await sleep(30)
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

async function callCtrl(port, urlPath, body = {}) {
  const r = await fetch(`http://127.0.0.1:${port}${urlPath}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  })
  const json = await r.json()
  if (!json.ok) {
    const err = new Error(`ctrl ${urlPath} failed: ${json.message}`)
    err.code = json.code
    throw err
  }
  return json
}

function readLogLines(logPath) {
  if (!fs.existsSync(logPath)) { return [] }
  return fs.readFileSync(logPath, 'utf8')
    .trim()
    .split('\n')
    .filter(Boolean)
    .map((line) => JSON.parse(line))
}

test('supervisor: concise single-process Map localSend wiring commits append and appendWithProof cleanly', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-simple-'))
  const peers = {}
  const keys = new Map()
  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    const kp = generateKeyPair(Buffer.alloc(32, i + 11))
    peers[id] = kp.publicKey
    keys.set(id, kp)
  }

  const nodes = new Map()
  const applies = new Map()
  const send = (to, frame) => {
    const target = nodes.get(to)
    if (target) { setImmediate(() => target.onReceive(frame)) }
  }
  const apply = (db, data, _view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const { k, v } = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(k, v)
    return `${k}:${v}`
  }

  // Concise single-process wiring: 3-line Map localSend per node!
  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    const dbPath = path.join(dir, id)
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, send, (to, frame) => local.get(to)?.onReceive(frame, 'node'), dbPath, {
      firstEver: true, walCheckpoint: false, scrubPages: 0,
    })
    const applyProc = new MonsterApply(id, (to, frame) => local.get(to)?.onReceive(frame, 'apply'), dbPath, apply, { walCheckpoint: false })
    local.set('node', node)
    local.set('apply', applyProc)
    nodes.set(id, node)
    applies.set(id, applyProc)
  }

  try {
    await Promise.all([...nodes.values()].map((n) => n.open()))
    await nodes.get('n0').awaitLeader(true)
    const p1 = Buffer.from(JSON.stringify({ k: 'a', v: '1' }))
    const [seq1, val1, qc1] = await nodes.get('n0').appendWithProof(p1)
    const [seq2, val2] = await nodes.get('n2').append(Buffer.from(JSON.stringify({ k: 'b', v: '2' })))
    t.equal(seq1, 1n, 'single-process localSend leader append committed at seq 1')
    t.equal(val1, 'a:1', 'leader append value matches')
    t.equal(verifySyncQc(peers, 3, seq1, [{ status: 'fulfilled', value: val1 }], qc1, [p1]), true, 'off-host SyncQC verified')
    t.equal(verifySyncQc(peers, 3, seq1, [{ status: 'fulfilled', value: val1 }], qc1), false, 'P3: verifySyncQc requires items')
    t.equal(seq2, 2n, 'forwarded replica append committed at seq 2')
    t.equal(val2, 'b:2', 'forwarded value matches')
  } finally {
    await Promise.allSettled([
      ...[...nodes.values()].map((n) => n.close()),
      ...[...applies.values()].map((a) => a.close()),
    ])
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('supervisor: 4-node 2-child UDS cluster survives slow sync & async apply() (3.4x viewTimeout, 4x sup heartbeat) with ZERO view changes and ZERO SUPERVISOR_ERROR', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-slow-apply-'))
  const ports = await reservePorts(8) // 4 TCP cluster ports + 4 HTTP control ports
  const tcpPorts = ports.slice(0, 4)
  const ctrlPorts = ports.slice(4, 8)
  const peers = {}
  const peersHex = {}
  const tcpPeers = {}
  const keys = new Map()
  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    const kp = generateKeyPair(Buffer.alloc(32, i + 31))
    peers[id] = kp.publicKey
    peersHex[id] = Buffer.from(kp.publicKey).toString('hex')
    tcpPeers[id] = { host: '127.0.0.1', port: tcpPorts[i] }
    keys.set(id, kp)
  }

  const sups = []
  const supErrors = []
  const openCounts = new Map()

  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    openCounts.set(id, 0)
    const dbPath = path.join(dir, id)
    let sup = null
    sup = new Supervisor(async (attempt) => {
      const local = new UdxRouter(['node', 'apply'])
      local.on('error', () => {})
      local.on('message', (from, frame) => sup.onReceive(frame, from))
      await local.open()

      const nodeApplyPath = path.join(local.directory, 'na')
      const nodeCfgPath = path.join(local.directory, `node-${attempt}.json`)
      const applyCfgPath = path.join(local.directory, `apply-${attempt}.json`)
      const baseOpts = {
        walCheckpoint: false,
        viewTimeout: 350, // tight BFT view timeout!
        heartbeatInterval: 60,
        retryMs: 30,
        rpcTimeout: 200,
        appendTimeout: 5_000,
        applyTimeout: 6_000,
        tickInterval: 15,
        scrubPages: 0,
        repairPages: 4,
        supervisorHeartbeatInterval: 100, // derived heartbeatTimeout = 300ms!
      }
      fs.writeFileSync(nodeCfgPath, JSON.stringify({
        id,
        peersHex,
        secretKeyHex: Buffer.from(keys.get(id).secretKey).toString('hex'),
        tcpPeers,
        dbPath,
        superPath: local.paths.node,
        nodeApplyPath,
        controlPort: ctrlPorts[i],
        opts: baseOpts,
      }))
      fs.writeFileSync(applyCfgPath, JSON.stringify({
        id,
        dbPath,
        superPath: local.paths.apply,
        nodeApplyPath,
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
    }, {
      firstEver: true,
      restartDelay: 50,
      startupTimeout: 15_000,
      heartbeatInterval: 100, // derived heartbeatTimeout = 300ms
      applyTimeout: 6_000,
    })
    sup.on('error', (err) => supErrors.push({ id, err }))
    sup.on('open', () => openCounts.set(id, openCounts.get(id) + 1))
    sups.push(sup)
  }

  try {
    t.equal(sups[0].heartbeatTimeout, 300, 'Supervisor derived heartbeatTimeout = heartbeatInterval * 3 (300ms)')
    await Promise.all(sups.map((s) => s.open()))
    await callCtrl(ctrlPorts[0], '/awaitLeader', { commit: true })
    await callCtrl(ctrlPorts[1], '/awaitLeader', { commit: true })

    // 1. Slow SYNCHRONOUS CPU-blocking apply() (1,200ms = 3.4x viewTimeout, 4x supervisor heartbeatTimeout!)
    const syncRes = await callCtrl(ctrlPorts[0], '/append', {
      payload: JSON.stringify({ k: 'slow_sync', v: 'ok', syncDelayMs: 1_200 }),
    })
    t.equal(syncRes.value, 'slow_sync=ok', '1,200ms synchronous blocking apply() committed cleanly across 4-node UDS cluster')
    t.equal(syncRes.view, '0', 'ZERO BFT view changes during 1,200ms sync apply() (view stayed 0)')

    // 2. Slow ASYNC apply() (1,200ms) forwarded via replica n1!
    const asyncRes = await callCtrl(ctrlPorts[1], '/append', {
      payload: JSON.stringify({ k: 'slow_async', v: 'ok', asyncDelayMs: 1_200 }),
    })
    t.equal(asyncRes.value, 'slow_async=ok', '1,200ms forwarded async apply() committed cleanly')
    t.equal(asyncRes.view, '0', 'ZERO BFT view changes during 1,200ms async apply() (view stayed 0)')

    t.equal(supErrors.length, 0, 'ZERO Supervisor errors during both 1,200ms slow apply() calls')
    for (let i = 0; i < 4; i++) {
      t.equal(openCounts.get(`n${i}`), 1, `n${i} had ZERO spurious Supervisor restarts`)
    }
  } finally {
    await Promise.allSettled(sups.map((s) => s.close()))
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('supervisor: Node detects APPLY_TIMEOUT on infinite-loop sync & hung async apply(), Supervisor SIGKILLs and recovers', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-apply-to-'))
  const ports = await reservePorts(5) // 4 TCP + 1 control port for n3
  const tcpPorts = ports.slice(0, 4)
  const ctrlPort = ports[4]
  const peers = {}
  const peersHex = {}
  const tcpPeers = {}
  const keys = new Map()
  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    const kp = generateKeyPair(Buffer.alloc(32, i + 51))
    peers[id] = kp.publicKey
    peersHex[id] = Buffer.from(kp.publicKey).toString('hex')
    tcpPeers[id] = { host: '127.0.0.1', port: tcpPorts[i] }
    keys.set(id, kp)
  }

  const members = new Map()
  const simpleApply = (db, data, _v, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
      return null
    }
    const op = JSON.parse(data.toString('utf8'))
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
    return `${op.k}=${op.v}`
  }

  for (const id of ['n0', 'n1', 'n2']) {
    const dbPath = path.join(dir, id)
    const transport = new TcpCluster(id, tcpPeers, { bindHost: '127.0.0.1', reconnectDelay: 30 })
    transport.on('error', () => {})
    transport.on('warn', () => {})
    const local = new Map()
    const node = new MonsterNode(id, peers, keys.get(id).secretKey, (to, f) => transport.send(to, f), (to, f) => local.get(to)?.onReceive(f, 'node'), dbPath, {
      firstEver: true, walCheckpoint: false, viewTimeout: 600, heartbeatInterval: 100,
      retryMs: 40, rpcTimeout: 250, appendTimeout: 4_000, applyTimeout: 8_000, tickInterval: 15, scrubPages: 0,
    })
    const applyProc = new MonsterApply(id, (to, f) => local.get(to)?.onReceive(f, 'apply'), dbPath, simpleApply, { walCheckpoint: false })
    node.on('error', () => {})
    applyProc.on('error', () => {})
    local.set('node', node)
    local.set('apply', applyProc)
    transport.on('message', (f) => node.onReceive(f))
    await transport.open()
    members.set(id, { transport, node, applyProc })
  }

  const n3Log = path.join(dir, 'n3.log')
  const hangSyncMarker = path.join(dir, 'hang-sync.flag')
  const hangAsyncMarker = path.join(dir, 'hang-async.flag')
  let activeHangMarker = hangSyncMarker
  let openCount = 0
  let sup = null
  const supErrors = []

  sup = new Supervisor(async (attempt) => {
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => sup.onReceive(frame, from))
    await local.open()
    const nodeApplyPath = path.join(local.directory, 'na')
    const nodeCfgPath = path.join(local.directory, `node-${attempt}.json`)
    const applyCfgPath = path.join(local.directory, `apply-${attempt}.json`)
    const baseOpts = {
      walCheckpoint: false,
      viewTimeout: 600,
      heartbeatInterval: 100,
      retryMs: 40,
      rpcTimeout: 250,
      appendTimeout: 4_000,
      applyTimeout: 350, // short applyTimeout on n3 so Node catches hung Apply quickly!
      tickInterval: 15,
      scrubPages: 0,
      supervisorHeartbeatInterval: 200,
    }
    fs.writeFileSync(nodeCfgPath, JSON.stringify({
      id: 'n3',
      peersHex,
      secretKeyHex: Buffer.from(keys.get('n3').secretKey).toString('hex'),
      tcpPeers,
      dbPath: path.join(dir, 'n3'),
      superPath: local.paths.node,
      nodeApplyPath,
      controlPort: ctrlPort,
      logPath: n3Log,
      opts: baseOpts,
    }))
    fs.writeFileSync(applyCfgPath, JSON.stringify({
      id: 'n3',
      dbPath: path.join(dir, 'n3'),
      superPath: local.paths.apply,
      nodeApplyPath,
      hangMarker: activeHangMarker,
      logPath: n3Log,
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
  }, {
    firstEver: true,
    restartDelay: 40,
    startupTimeout: 15_000,
    heartbeatInterval: 200,
    applyTimeout: 2_000,
  })
  sup.on('error', (err) => supErrors.push(err))
  sup.on('open', () => { openCount++ })

  try {
    await Promise.all([
      ...[...members.values()].map((m) => m.node.open()),
      sup.open(),
    ])
    await members.get('n0').node.awaitLeader(true)
    t.equal(openCount, 1, 'supervised n3 opened on attempt 1')

    // 1. Infinite synchronous CPU loop inside n3's Apply process!
    await members.get('n0').node.append(Buffer.from(JSON.stringify({ k: 'k1', v: 'after-sync-hang', hangSync: true, target: 'n3' })))
    const recoveredSync = await waitUntil(() => openCount >= 2, 10_000)
    t.equal(recoveredSync, true, 'Supervisor SIGKILLed infinite-loop sync Apply and restarted n3 cleanly')
    const logs1 = readLogLines(n3Log)
    t.equal(
      logs1.some((e) => e.event === 'node_error' && e.code === ErrorCodes.APPLY_TIMEOUT),
      true,
      'Node detected APPLY_TIMEOUT on infinite-loop sync Apply',
    )
    const caught1 = await waitUntil(async () => {
      try { return BigInt((await callCtrl(ctrlPort, '/status')).appliedSeq) >= 1n } catch { return false }
    }, 8_000)
    t.equal(caught1, true, 'restarted n3 caught up to seq 1 after sync hang recovery')

    // 2. Hung async Promise inside n3's Apply process!
    activeHangMarker = hangAsyncMarker
    // Trigger one more write so we can test hung async on the current supervised run? Wait: activeHangMarker is read at spawn!
    // Restart once? No — hangSyncMarker already exists on disk, so let's delete hangSyncMarker? No, k1 already committed!
    // Even simpler: use hangAsync with the SAME hangMarker removed? No, k1 won't re-run on n3 (n3 already at seq 1)!
    fs.rmSync(hangSyncMarker, { force: true })
    const opensBeforeAsync = openCount
    await members.get('n0').node.append(Buffer.from(JSON.stringify({ k: 'k2', v: 'after-async-hang', hangAsync: true, target: 'n3' })))
    const recoveredAsync = await waitUntil(() => openCount >= opensBeforeAsync + 1, 10_000)
    t.equal(recoveredAsync, true, 'Supervisor SIGKILLed hung async Apply and restarted n3 cleanly')
    const logs2 = readLogLines(n3Log)
    t.ok(
      logs2.filter((e) => e.event === 'node_error' && e.code === ErrorCodes.APPLY_TIMEOUT).length >= 2,
      'Node detected APPLY_TIMEOUT on hung async Apply too',
    )
    const caught2 = await waitUntil(async () => {
      try { return BigInt((await callCtrl(ctrlPort, '/status')).appliedSeq) >= 2n } catch { return false }
    }, 8_000)
    t.equal(caught2, true, 'restarted n3 caught up to seq 2 after async hang recovery')

    await sup.close(true)
    sup = null
    const db = new DatabaseSync(databasePaths(path.join(dir, 'n3')).db2, { readBigInts: true })
    try {
      const rows = db.prepare('SELECT k, v FROM kv ORDER BY k').all().map((r) => ({ k: r.k, v: r.v }))
      t.deepEqual(rows, [
        { k: 'k1', v: 'after-sync-hang' },
        { k: 'k2', v: 'after-async-hang' },
      ], 'n3 DB2 matches all committed writes cleanly after both APPLY_TIMEOUT recoveries')
    } finally {
      db.close()
    }
  } finally {
    if (sup) { await sup.close() }
    await Promise.allSettled([...members.values()].flatMap((m) => [m.node.close(), m.applyProc.close(), m.transport.close()]))
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('supervisor: bidirectional heartbeat watchdog emits SUPERVISOR_ERROR for stalled node, stalled apply, and stalled super', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-hb-watch-'))
  const ports = await reservePorts(5)
  const tcpPorts = ports.slice(0, 4)
  const ctrlPort = ports[4]
  const peers = {}
  const peersHex = {}
  const tcpPeers = {}
  const keys = new Map()
  for (let i = 0; i < 4; i++) {
    const id = `n${i}`
    const kp = generateKeyPair(Buffer.alloc(32, i + 71))
    peers[id] = kp.publicKey
    peersHex[id] = Buffer.from(kp.publicKey).toString('hex')
    tcpPeers[id] = { host: '127.0.0.1', port: tcpPorts[i] }
    keys.set(id, kp)
  }

  // --- Direction 1 & 2: Supervisor detects stalled 'node' AND stalled idle 'apply' -> SUPERVISOR_ERROR + restart ---
  let openCount = 0
  let stallApplyNext = false
  const stallApplyMarker = path.join(dir, 'stall-apply.flag')
  const supErrors = []
  let sup = null
  sup = new Supervisor(async (attempt) => {
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => sup.onReceive(frame, from))
    await local.open()
    const nodeApplyPath = path.join(local.directory, 'na')
    const nodeCfgPath = path.join(local.directory, `node-${attempt}.json`)
    const applyCfgPath = path.join(local.directory, `apply-${attempt}.json`)
    const baseOpts = {
      walCheckpoint: false,
      viewTimeout: 600,
      heartbeatInterval: 100,
      scrubPages: 0,
      supervisorHeartbeatInterval: 100, // timeout = 300ms
    }
    fs.writeFileSync(nodeCfgPath, JSON.stringify({
      id: 'n0',
      peersHex,
      secretKeyHex: Buffer.from(keys.get('n0').secretKey).toString('hex'),
      tcpPeers,
      dbPath: path.join(dir, 'n0'),
      superPath: local.paths.node,
      nodeApplyPath,
      controlPort: ctrlPort,
      opts: baseOpts,
    }))
    fs.writeFileSync(applyCfgPath, JSON.stringify({
      id: 'n0',
      dbPath: path.join(dir, 'n0'),
      superPath: local.paths.apply,
      nodeApplyPath,
      ...(stallApplyNext ? { stallApplyAfterMs: 120, stallMarker: stallApplyMarker } : {}),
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
  }, {
    firstEver: true,
    restartDelay: 40,
    startupTimeout: 10_000,
    heartbeatInterval: 100, // derived timeout = 300ms
  })
  sup.on('error', (err) => supErrors.push(err))
  sup.on('open', () => { openCount++ })

  try {
    await sup.open()
    t.equal(openCount, 1, 'supervised n0 opened cleanly')

    // Direction 1: Stall 'node' child -> Supervisor detects 'node heartbeat timeout' (SUPERVISOR_ERROR) and restarts!
    stallApplyNext = true
    await callCtrl(ctrlPort, '/stall')
    const restartedAfterNodeStall = await waitUntil(() => openCount >= 2, 6_000)
    t.equal(restartedAfterNodeStall, true, 'Supervisor restarted after stalled node heartbeat timeout')
    t.equal(
      supErrors.some((e) => e.code === ErrorCodes.SUPERVISOR_ERROR && /node heartbeat timeout/.test(e.message)),
      true,
      'Supervisor emitted SUPERVISOR_ERROR for stalled node child',
    )

    // Direction 2: On attempt 2, idle 'apply' stalls after 120ms -> Supervisor detects 'apply heartbeat timeout' and restarts!
    const restartedAfterApplyStall = await waitUntil(() => openCount >= 3, 6_000)
    t.equal(restartedAfterApplyStall, true, 'Supervisor restarted after stalled idle apply heartbeat timeout')
    t.equal(
      supErrors.some((e) => e.code === ErrorCodes.SUPERVISOR_ERROR && /apply heartbeat timeout/.test(e.message)),
      true,
      'Supervisor emitted SUPERVISOR_ERROR for stalled idle apply child',
    )
    await sup.close()
    sup = null

    // --- Direction 3: Stalled 'super' -> BOTH 'node' AND 'apply' detect supervisor heartbeat timeout -> SUPERVISOR_ERROR! ---
    const dir3 = path.join(dir, 'dir3')
    fs.mkdirSync(dir3)
    const db3 = path.join(dir3, 'n0')
    const local3 = new Map()
    let dropSuperToChildren = false
    const node3 = new MonsterNode('n0', peers, keys.get('n0').secretKey, () => {}, (to, frame) => {
      if (to === 'super') {
        const msg = wire.decodeFrame(frame)
        if (msg.type === 'sup_hello' && !dropSuperToChildren) {
          setImmediate(() => node3.onReceive(wire.encodeFrame({ type: 'sup_start', firstEver: true }), 'super'))
        }
        return
      }
      local3.get(to)?.onReceive(frame, 'node')
    }, db3, {
      firstEver: true,
      walCheckpoint: false,
      scrubPages: 0,
      supervised: true,
      supervisorHeartbeatInterval: 80, // derived timeout = 240ms
    })
    const apply3 = new MonsterApply('n0', (to, frame) => {
      if (to === 'super') { return }
      local3.get(to)?.onReceive(frame, 'apply')
    }, db3, () => null, {
      walCheckpoint: false,
      supervised: true,
      supervisorHeartbeatInterval: 80, // derived timeout = 240ms
    })
    local3.set('node', node3)
    local3.set('apply', apply3)

    let node3Err = null
    let apply3Err = null
    const node3ErrP = new Promise((r) => node3.once('error', (e) => { node3Err = e; r(e) }))
    const apply3ErrP = new Promise((r) => apply3.once('error', (e) => { apply3Err = e; r(e) }))

    apply3.start()
    node3.supervise()
    // Wait until node3 opens cleanly, then let 'super' stop sending sup_hb!
    await waitUntil(() => node3.isOpen, 4_000)
    dropSuperToChildren = true

    await Promise.race([Promise.all([node3ErrP, apply3ErrP]), sleep(3_000)])
    t.equal(node3Err?.code, ErrorCodes.SUPERVISOR_ERROR, 'Node child failed closed with SUPERVISOR_ERROR when super stopped heartbeating')
    t.equal(apply3Err?.code, ErrorCodes.SUPERVISOR_ERROR, 'Apply child failed closed with SUPERVISOR_ERROR when super stopped heartbeating')
    await Promise.allSettled([node3.close(), apply3.close()])
  } finally {
    if (sup) { await sup.close() }
    fs.rmSync(dir, { recursive: true, force: true })
  }
})

test('supervisor: UdxRouter partial ready, option validation, and v1 permanent stop on cleanup failure', async (t) => {
  // 1. Derived heartbeatTimeout & constructor validation.
  const defSup = new Supervisor(async () => {})
  t.equal(defSup.heartbeatInterval, 1_000, 'default Supervisor.heartbeatInterval is 1_000 ms')
  t.equal(defSup.heartbeatTimeout, 3_000, 'default Supervisor.heartbeatTimeout derived as 3 * heartbeatInterval (3_000 ms)')

  t.throws(() => new Supervisor(async () => {}, { heartbeatInterval: 0 }), (e) => e.code === ErrorCodes.ARGUMENT_ILLEGAL, 'rejects heartbeatInterval=0')
  t.throws(() => new Supervisor(async () => {}, { applyTimeout: 0 }), (e) => e.code === ErrorCodes.ARGUMENT_ILLEGAL, 'rejects applyTimeout=0')
  t.throws(() => new Supervisor(async () => {}, { firstEver: 'yes' }), (e) => e.code === ErrorCodes.ARGUMENT_ILLEGAL, 'rejects non-boolean firstEver')

  // 2. Direct UdxRouter partial ready(['node']), bidirectional framing, and temp directory cleanup!
  const router = new UdxRouter(['node', 'apply'])
  router.on('error', () => {})
  await router.open()
  const routerDir = router.directory
  t.equal(fs.existsSync(routerDir), true, 'UdxRouter created temp socket directory')
  const receivedBySuper = []
  router.on('message', (from, frame) => receivedBySuper.push([from, wire.decodeFrame(frame)]))

  const nodeClient = await udxClient(router.paths.node)
  await router.ready(['node'])
  t.pass('UdxRouter.ready([node]) resolved before apply connected')

  const receivedByNode = []
  nodeClient.on('data', (frame) => receivedByNode.push(wire.decodeFrame(frame)))
  router.send('node', wire.encodeFrame({ type: 'ping', n: 1 }))
  nodeClient.write(wire.encodeFrame({ type: 'pong', n: 2 }))
  await waitUntil(() => receivedBySuper.length === 1 && receivedByNode.length === 1, 2_000)
  t.deepEqual(receivedByNode[0], { type: 'ping', n: 1 }, 'UdxRouter delivered frame to node')
  t.deepEqual(receivedBySuper[0], ['node', { type: 'pong', n: 2 }], 'UdxRouter tagged inbound frame with sender name')

  nodeClient.destroy()
  await router.close()
  t.equal(fs.existsSync(routerDir), false, 'UdxRouter.close() removed temp socket directory cleanly')

  // 3. v1 lesson: If setup.cleanup() throws during _stopRun, Supervisor halts permanently and does NOT restart!
  let attempts = 0
  const errors = []
  let sup = null
  sup = new Supervisor(async (attempt) => {
    attempts = attempt
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => sup.onReceive(frame, from))
    await local.open()
    const cfgPath = path.join(local.directory, `clean-${attempt}.json`)
    fs.writeFileSync(cfgPath, JSON.stringify({
      superNodePath: local.paths.node,
      superApplyPath: local.paths.apply,
      heartbeatInterval: 100,
      mode: 'hang_open',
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
      cleanup: async () => {
        await local.close()
        throw new Error('simulated cleanup failure')
      },
    }
  }, { restartDelay: 20, startupTimeout: 150, heartbeatInterval: 100 })
  sup.on('error', (e) => errors.push(e))

  let openErr = null
  try {
    await sup.open()
  } catch (err) {
    openErr = err
  }
  await sleep(100)
  t.equal(openErr?.code, ErrorCodes.SUPERVISOR_ERROR, 'cleanup failure rejected open() with SUPERVISOR_ERROR')
  t.equal(sup.isStopped, true, 'v1 lesson: Supervisor stopped permanently after cleanup failure')
  t.equal(attempts, 1, 'v1 lesson: Supervisor did NOT spawn attempt 2 after cleanup failure')
  t.equal(
    errors.some((e) => e.code === ErrorCodes.SUPERVISOR_ERROR && /simulated cleanup failure/.test(e.message)),
    true,
    'Supervisor reported cleanup SUPERVISOR_ERROR',
  )
  let closeErr = null
  try {
    await sup.close()
  } catch (err) {
    closeErr = err
  }
  t.equal(closeErr?.code, ErrorCodes.SUPERVISOR_ERROR, 'v1 lesson: close() also surfaces failed cleanup SUPERVISOR_ERROR')
})

test('supervisor: B3a (supervise repair throw -> sup_fatal), B5c (applyTimeout: null & sup_hello sync), B7 (post-open sup_repair_aborted), B8 (node.isStopped), B14 (udxServer default errCb)', async (t) => {
  // 1. B5c: Supervisor accepts applyTimeout: null AND adopts node's applyTimeout via sup_hello when omitted!
  const nullSup = new Supervisor(async () => {}, { applyTimeout: null })
  t.equal(nullSup.applyTimeout, null, 'B5c: Supervisor accepts applyTimeout: null')

  let seenRunApplyTimeout = undefined
  let adoptSup = null
  adoptSup = new Supervisor(async (attempt) => {
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => adoptSup.onReceive(frame, from))
    await local.open()
    const cfgPath = path.join(local.directory, `adopt-${attempt}.json`)
    fs.writeFileSync(cfgPath, JSON.stringify({
      superNodePath: local.paths.node,
      superApplyPath: local.paths.apply,
      heartbeatInterval: 100,
      mode: 'ok',
      applyTimeout: 12_345,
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
      cleanup: () => local.close(),
    }
  }, { restartDelay: 20, startupTimeout: 5_000, heartbeatInterval: 100 })
  adoptSup.on('error', () => {})
  try {
    await adoptSup.open()
    seenRunApplyTimeout = adoptSup._run?.applyTimeout
    t.equal(seenRunApplyTimeout, 12_345, 'B5c: Supervisor adopted MonsterNode applyTimeout (12_345) from sup_hello!')
    t.equal(adoptSup.applyTimeout, 12_345, 'I-06: public supervisor.applyTimeout getter reflects adopted applyTimeout (12_345)!')
  } finally {
    await adoptSup.close()
  }

  // 2. B7: Post-open sup_repair_aborted sets isStopped === true BEFORE emitting 'error', then emits 'close' with isClosed === true!
  let abortSup = null
  const abortEvents = []
  let closedCount = 0
  abortSup = new Supervisor(async (attempt) => {
    const local = new UdxRouter(['node', 'apply'])
    local.on('error', () => {})
    local.on('message', (from, frame) => abortSup.onReceive(frame, from))
    await local.open()
    const cfgPath = path.join(local.directory, `abort-${attempt}.json`)
    fs.writeFileSync(cfgPath, JSON.stringify({
      superNodePath: local.paths.node,
      superApplyPath: local.paths.apply,
      heartbeatInterval: 100,
      mode: attempt === 1 ? 'open_then_need_repair' : 'abort_repair',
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
      cleanup: () => local.close(),
    }
  }, { restartDelay: 20, startupTimeout: 5_000, heartbeatInterval: 100 })
  abortSup.on('error', (err) => {
    abortEvents.push({ message: err.message, isStoppedInHandler: abortSup.isStopped })
  })
  const closeP = new Promise((resolve) => abortSup.on('close', () => { closedCount++; resolve() }))
  try {
    await abortSup.open()
    await Promise.race([closeP, sleep(5_000)])
    t.equal(closedCount, 1, 'B7: post-open sup_repair_aborted emitted close event')
    t.equal(abortSup.isStopped, true, 'B7: supervisor.isStopped is true')
    t.equal(abortSup.isClosed, true, 'B7: supervisor.isClosed is true')
    const abortEv = abortEvents.find((e) => /declined/.test(e.message))
    t.equal(abortEv?.isStoppedInHandler, true, 'B7: supervisor.isStopped was ALREADY true inside error handler for sup_repair_aborted!')
  } finally {
    await abortSup.close()
  }

  // 3. B3a + B8: MonsterNode.isStopped flips cleanly AND supervise() repair failure sends sup_fatal & stops heartbeat timer!
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-b3a-b8-'))
  try {
    const peers = {}
    const kps = []
    for (let i = 0; i < 4; i++) {
      const kp = generateKeyPair(Buffer.alloc(32, i + 181))
      peers[`n${i}`] = kp.publicKey
      kps.push(kp)
    }
    const superSent = []
    const node = new MonsterNode('n0', peers, kps[0].secretKey, () => {}, (to, frame) => {
      if (to === 'super') {
        const msg = wire.decodeFrame(frame)
        superSent.push(msg)
        if (msg.type === 'sup_hello') {
          setImmediate(() => node.onReceive(wire.encodeFrame({
            type: 'sup_repair',
            reason: { message: 'corrupt', code: ErrorCodes.REPAIR_OUTSIDE, sqlCode: null },
          }), 'super'))
        }
      }
    }, path.join(dir, 'n0'), {
      supervised: true,
      supervisorHeartbeatInterval: 80,
      beforeRepair: async () => { throw new Error('boom-in-beforeRepair') },
    })
    node.on('error', () => {})
    t.equal(node.isStopped, false, 'B8: fresh MonsterNode.isStopped is false')
    let supErr = null
    try { await node.supervise() } catch (e) { supErr = e }
    t.equal(supErr?.message, 'boom-in-beforeRepair', 'B3a: supervise() propagated prepareAutoRepair() throw')
    t.equal(node.isStopped, true, 'B8 + B3a: MonsterNode.isStopped flipped to true on supervise() repair throw')
    t.equal(node._supHbTimer, null, 'B3a: _supHbTimer stopped on supervise() repair throw (cannot keep heartbeating Supervisor!)')
    t.equal(superSent.some((m) => m.type === 'sup_fatal'), true, 'B3a: sent sup_fatal to super when repair threw!')
    await node.close()

    // 4. B14: udxServer works cleanly when optional errCb is omitted!
    const sockPath = path.join(dir, 'b14.sock')
    let accepted = false
    const srv = await udxServer(sockPath, (conn) => {
      accepted = true
      conn.destroy()
    })
    const cli = await udxClient(sockPath)
    await waitUntil(() => accepted, 2_000)
    t.equal(accepted, true, 'B14: udxServer accepted connection with omitted errCb without TypeError')
    cli.destroy()
    await new Promise((r) => srv.close(() => r()))

    // 5. I-05a: MonsterApply detects dead Supervisor during hung async apply() (no longer masked by !this._busy)
    //    AND does NOT false-fire after a sync CPU burst > supHbTimeout followed by await!
    const dbHung = path.join(dir, 'i05-hung')
    let hungErr = null
    let openAck1 = false
    let releaseHang = null
    const hungApply = new MonsterApply('n0', (to, frame) => {
      if (to === 'node' && wire.decodeFrame(frame).type === 'apply_open_ack') { openAck1 = true }
    }, dbHung, async (_db, _data, _v, seq) => {
      if (seq === 0n) { return null }
      await new Promise((r) => { releaseHang = r })
    }, {
      walCheckpoint: false,
      supervised: true,
      supervisorHeartbeatInterval: 50, // timeout = 150ms
    })
    const hungErrP = new Promise((r) => hungApply.once('error', (e) => { hungErr = e; r(e) }))
    hungApply.start()
    hungApply.onReceive(wire.encodeFrame({ type: 'sup_hb', seq: 1 }), 'super')
    hungApply.onReceive(wire.encodeFrame({ type: 'apply_open', cid: 1n, generation: Buffer.alloc(16, 1) }), 'node')
    await waitUntil(() => openAck1, 2_000)
    // Start hung async apply_exec (seq 0 completes, then seq 1 awaits forever while super stops sending sup_hb!).
    hungApply.onReceive(wire.encodeFrame({
      type: 'apply_exec', cid: 2n, entryView: 0n, seq: 0n, entryHash: Buffer.alloc(16, 1), items: null, deferCommit: false,
    }), 'node')
    hungApply.onReceive(wire.encodeFrame({
      type: 'apply_exec', cid: 3n, entryView: 0n, seq: 1n, entryHash: Buffer.alloc(16, 2), items: [Buffer.from('x')], deferCommit: true,
    }), 'node')
    await Promise.race([hungErrP, sleep(1_500)])
    t.equal(hungErr?.code, ErrorCodes.SUPERVISOR_ERROR, 'I-05a: MonsterApply detected dead Supervisor during hung async apply()!')
    releaseHang?.()
    await hungApply.close()

    const dbBurst = path.join(dir, 'i05-burst')
    let burstErr = null
    let burstDone = false
    const burstApply = new MonsterApply('n0', (to, frame) => {
      if (to === 'node' && wire.decodeFrame(frame).type === 'apply_exec_res' && wire.decodeFrame(frame).cid === 3n) {
        burstDone = true
      }
    }, dbBurst, async (_db, _data, _v, seq) => {
      if (seq === 0n) { return null }
      // Synchronous CPU burst (220ms > 150ms supHbTimeout) followed by await!
      const end = Date.now() + 220
      while (Date.now() < end) {}
      await sleep(120)
      return 'burst-ok'
    }, {
      walCheckpoint: false,
      supervised: true,
      supervisorHeartbeatInterval: 50, // timeout = 150ms
    })
    burstApply.on('error', (e) => { burstErr = e })
    burstApply.start()
    const supHbTick = setInterval(() => {
      burstApply.onReceive(wire.encodeFrame({ type: 'sup_hb', seq: 1 }), 'super')
    }, 45)
    try {
      burstApply.onReceive(wire.encodeFrame({ type: 'apply_open', cid: 1n, generation: Buffer.alloc(16, 2) }), 'node')
      burstApply.onReceive(wire.encodeFrame({
        type: 'apply_exec', cid: 2n, entryView: 0n, seq: 0n, entryHash: Buffer.alloc(16, 1), items: null, deferCommit: false,
      }), 'node')
      burstApply.onReceive(wire.encodeFrame({
        type: 'apply_exec', cid: 3n, entryView: 0n, seq: 1n, entryHash: Buffer.alloc(16, 2), items: [Buffer.from('y')], deferCommit: true,
      }), 'node')
      await waitUntil(() => burstDone, 3_000)
      t.equal(burstDone, true, 'I-05a: sync-burst + await async apply() completed cleanly')
      t.equal(burstErr, null, 'I-05a: ZERO false SUPERVISOR_ERROR after sync CPU burst > supHbTimeout before await!')
    } finally {
      clearInterval(supHbTick)
      await burstApply.close()
    }

    // 6. I-05b: Supervisor enforces hb.busySince on an async-hung Apply that keeps sending sup_hb!
    let busySup = null
    const busySupErrors = []
    let busyAttempt = 0
    busySup = new Supervisor(async (attempt) => {
      busyAttempt = attempt
      const local = new UdxRouter(['node', 'apply'])
      local.on('error', () => {})
      local.on('message', (from, frame) => {
        busySup.onReceive(frame, from)
        if (attempt === 1 && from === 'apply' && wire.decodeFrame(frame).type === 'sup_hello') {
          // Immediately mark apply as busy forever while mock child keeps sending sup_hb!
          setImmediate(() => busySup.onReceive(wire.encodeFrame({ type: 'sup_busy', busy: true }), 'apply'))
        }
      })
      await local.open()
      const cfgPath = path.join(local.directory, `busy-${attempt}.json`)
      fs.writeFileSync(cfgPath, JSON.stringify({
        superNodePath: local.paths.node,
        superApplyPath: local.paths.apply,
        heartbeatInterval: 40,
        mode: 'ok',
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
        cleanup: () => local.close(),
      }
    }, {
      restartDelay: 30,
      startupTimeout: 5_000,
      heartbeatInterval: 50, // heartbeatTimeout = 150ms
      applyTimeout: 180, // busy limit = 330ms
    })
    busySup.on('error', (e) => busySupErrors.push(e))
    try {
      await busySup.open()
      const timedOutBusy = await waitUntil(
        () => busyAttempt >= 2 && busySupErrors.some((e) => e.code === ErrorCodes.SUPERVISOR_ERROR && /apply busy timeout/.test(e.message)),
        4_000,
      )
      t.equal(timedOutBusy, true, 'I-05b: Supervisor enforced hb.busySince and restarted hung async Apply despite fresh sup_hb!')
    } finally {
      await busySup.close()
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
