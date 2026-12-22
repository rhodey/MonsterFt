import fs from 'node:fs'
import http from 'node:http'
import {
  MonsterNode,
  TcpCluster,
  udxClient,
  udxServer,
} from '../../src2/index.js'

const role = process.argv[2]
const cfgPath = process.argv[3]
if (role !== 'node' || !cfgPath) {
  process.stderr.write(`sup-node invalid args: ${process.argv.slice(2).join(' ')}\n`)
  process.exit(2)
}

const cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8'))
const peers = Object.fromEntries(
  Object.entries(cfg.peersHex).map(([id, hex]) => [id, Buffer.from(hex, 'hex')]),
)
const secretKey = Buffer.from(cfg.secretKeyHex, 'hex')

let shuttingDown = false
let applyConn = null
let applyClosed = false
const pendingToApply = []
let superConn = null
let applyServer = null
let tcp = null
let node = null
let ctrlServer = null

function exitSoon(code) {
  if (shuttingDown) { return }
  shuttingDown = true
  try { ctrlServer?.close() } catch {}
  try { tcp?.stop() } catch {}
  // Give sup_fatal a brief window to flush over UDS before exiting.
  setTimeout(() => process.exit(code), 80).unref()
}

const sendCluster = (to, frame) => {
  tcp?.send(to, frame)
}

const localSend = (to, frame) => {
  if (to === 'super') {
    if (!superConn || !superConn.canSend(frame)) {
      throw new Error('super UDS disconnected')
    }
    superConn.write(frame)
    return
  }
  if (to === 'apply') {
    if (applyClosed) {
      throw new Error('apply UDS disconnected')
    }
    if (applyConn) {
      if (!applyConn.canSend(frame)) {
        throw new Error('apply UDS queue full')
      }
      applyConn.write(frame)
    } else {
      pendingToApply.push(frame)
    }
    return
  }
  throw new Error(`illegal localSend target ${to}`)
}

node = new MonsterNode(cfg.id, peers, secretKey, sendCluster, localSend, cfg.dbPath, {
  walCheckpoint: false,
  supervised: true,
  ...cfg.opts,
})

node.on('error', (err) => {
  if (cfg.logPath) {
    try { fs.appendFileSync(cfg.logPath, JSON.stringify({ event: 'node_error', code: err?.code ?? null, message: err?.message ?? String(err) }) + '\n') } catch {}
  }
  exitSoon(1)
})
node.on('close', () => {
  exitSoon(0)
})

let blockSuperHb = false
if (cfg.stallNodeAfterOpenMs) {
  node.once('open', () => {
    setTimeout(() => { blockSuperHb = true }, cfg.stallNodeAfterOpenMs).unref()
  })
}

async function main() {
  tcp = new TcpCluster(cfg.id, cfg.tcpPeers, { bindHost: '127.0.0.1', reconnectDelay: 30 })
  tcp.on('error', () => { exitSoon(1) })
  tcp.on('warn', () => {})
  tcp.on('message', (frame) => node.onReceive(frame))
  await tcp.open()

  // Bind direct 'node' <-> 'apply' UDS socket BEFORE connecting to 'super'!
  applyServer = await udxServer(cfg.nodeApplyPath, (conn) => {
    if (applyConn !== null) { conn.destroy(); return }
    applyConn = conn
    conn.on('data', (frame) => {
      node.onReceive(frame, 'apply')
    })
    conn.on('error', () => {})
    conn.once('close', () => {
      applyClosed = true
      applyConn = null
    })
    while (pendingToApply.length > 0) {
      const f = pendingToApply.shift()
      if (conn.canSend(f)) { conn.write(f) }
    }
  }, () => { exitSoon(1) })

  superConn = await udxClient(cfg.superPath)
  superConn.on('data', (frame) => {
    if (blockSuperHb) { return }
    node.onReceive(frame, 'super')
  })
  superConn.on('error', () => { exitSoon(1) })
  superConn.once('close', () => { exitSoon(1) })

  // Wrap superConn.write if blockSuperHb is triggered so super sees heartbeat timeout.
  const rawWrite = superConn.write.bind(superConn)
  superConn.write = (frame) => {
    if (blockSuperHb) { return true }
    return rawWrite(frame)
  }

  if (cfg.controlPort) {
    ctrlServer = http.createServer(async (req, res) => {
      const chunks = []
      for await (const ch of req) { chunks.push(ch) }
      const bodyStr = Buffer.concat(chunks).toString('utf8')
      const body = bodyStr ? JSON.parse(bodyStr) : {}
      try {
        if (req.url === '/status') {
          res.writeHead(200, { 'content-type': 'application/json' })
          res.end(JSON.stringify({
            ok: true,
            id: node.id,
            isOpen: node.isOpen,
            state: node.state,
            leader: node.leader,
            view: node.view.toString(),
            commitView: node.commitView.toString(),
            commitSeq: node.commitSeq.toString(),
            appliedSeq: (node.engine?.appliedSeq ?? -1n).toString(),
          }))
          return
        }
        if (req.url === '/awaitLeader') {
          await node.awaitLeader(Boolean(body.commit))
          res.writeHead(200, { 'content-type': 'application/json' })
          res.end(JSON.stringify({
            ok: true,
            state: node.state,
            leader: node.leader,
            view: node.view.toString(),
            commitView: node.commitView.toString(),
          }))
          return
        }
        if (req.url === '/append') {
          const [seq, value] = await node.append(Buffer.from(body.payload, 'utf8'))
          res.writeHead(200, { 'content-type': 'application/json' })
          res.end(JSON.stringify({
            ok: true,
            seq: seq.toString(),
            value,
            view: node.view.toString(),
            commitView: node.commitView.toString(),
          }))
          return
        }
        if (req.url === '/stall') {
          res.writeHead(200, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ ok: true }))
          // Freeze the node event loop so only Supervisor's heartbeat watchdog + SIGKILL can recover it!
          setTimeout(() => { while (true) {} }, 25)
          return
        }
        res.writeHead(404)
        res.end(JSON.stringify({ ok: false, error: 'not found' }))
      } catch (err) {
        res.writeHead(500, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ ok: false, code: err?.code ?? null, message: err?.message ?? String(err) }))
      }
    })
    await new Promise((resolve, reject) => {
      ctrlServer.once('error', reject)
      ctrlServer.listen(cfg.controlPort, '127.0.0.1', resolve)
    })
  }

  node.supervise().catch((err) => {
    if (cfg.logPath) {
      try { fs.appendFileSync(cfg.logPath, JSON.stringify({ event: 'supervise_error', code: err?.code ?? null, message: err?.message ?? String(err) }) + '\n') } catch {}
    }
    exitSoon(1)
  })
}

main().catch((err) => {
  process.stderr.write(`sup-node fatal: ${err?.stack ?? err}\n`)
  exitSoon(1)
})
