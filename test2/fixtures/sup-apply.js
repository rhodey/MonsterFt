import fs from 'node:fs'
import {
  MonsterApply,
  udxClient,
} from '../../src2/index.js'

const role = process.argv[2]
const cfgPath = process.argv[3]
if (role !== 'apply' || !cfgPath) {
  process.stderr.write(`sup-apply invalid args: ${process.argv.slice(2).join(' ')}\n`)
  process.exit(2)
}

const cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8'))

let shuttingDown = false
let nodeConn = null
let superConn = null
let blockSuperHb = false

function exitSoon(code) {
  if (shuttingDown) { return }
  shuttingDown = true
  setTimeout(() => process.exit(code), 80).unref()
}

const localSend = (to, frame) => {
  if (to === 'super') {
    if (blockSuperHb) { return }
    if (!superConn || !superConn.canSend(frame)) {
      throw new Error('super UDS disconnected')
    }
    superConn.write(frame)
    return
  }
  if (to === 'node') {
    if (!nodeConn || !nodeConn.canSend(frame)) {
      throw new Error('node UDS disconnected')
    }
    nodeConn.write(frame)
    return
  }
  throw new Error(`illegal localSend target ${to}`)
}

const applyFn = async (db, data, _view, seq) => {
  if (seq === 0n) {
    db.exec('CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) STRICT')
    return null
  }
  const op = JSON.parse(data.toString('utf8'))

  // Corrupt once across restarts using a marker file (for Supervisor auto-repair tests).
  if (cfg.corruptKey && op.k === cfg.corruptKey && cfg.corruptMarker && !fs.existsSync(cfg.corruptMarker)) {
    fs.writeFileSync(cfg.corruptMarker, '1')
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, 'CORRUPT_BITFLIP')
    return 'BAD'
  }

  // Slow synchronous CPU-blocking apply (proves BFT viewTimer & Supervisor stay alive!).
  if (op.syncDelayMs && op.syncDelayMs > 0) {
    const end = Date.now() + op.syncDelayMs
    while (Date.now() < end) { /* busy wait */ }
  }

  // Slow async apply.
  if (op.asyncDelayMs && op.asyncDelayMs > 0) {
    await new Promise((r) => setTimeout(r, op.asyncDelayMs))
  }

  // Hang infinitely (sync or async) on a specific target node to test APPLY_TIMEOUT + SIGKILL!
  if (op.hangSync && (!op.target || op.target === cfg.id)) {
    if (!cfg.hangMarker || !fs.existsSync(cfg.hangMarker)) {
      if (cfg.hangMarker) { fs.writeFileSync(cfg.hangMarker, '1') }
      while (true) { /* infinite sync stall */ }
    }
  }
  if (op.hangAsync && (!op.target || op.target === cfg.id)) {
    if (!cfg.hangMarker || !fs.existsSync(cfg.hangMarker)) {
      if (cfg.hangMarker) { fs.writeFileSync(cfg.hangMarker, '1') }
      await new Promise(() => {})
    }
  }

  db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run(op.k, op.v)
  return `${op.k}=${op.v}`
}

const applyProc = new MonsterApply(cfg.id, localSend, cfg.dbPath, applyFn, {
  walCheckpoint: false,
  supervised: true,
  ...(cfg.opts?.supervisorHeartbeatInterval ? { supervisorHeartbeatInterval: cfg.opts.supervisorHeartbeatInterval } : {}),
})

applyProc.on('error', (err) => {
  if (cfg.logPath) {
    try { fs.appendFileSync(cfg.logPath, JSON.stringify({ event: 'apply_error', code: err?.code ?? null, message: err?.message ?? String(err) }) + '\n') } catch {}
  }
  exitSoon(1)
})
applyProc.on('close', () => {
  exitSoon(0)
})

async function main() {
  // Connect to 'node' FIRST so direct 'node' <-> 'apply' UDS is established before sending sup_hello!
  nodeConn = await udxClient(cfg.nodeApplyPath)
  nodeConn.on('data', (frame) => {
    applyProc.onReceive(frame, 'node')
  })
  nodeConn.on('error', () => { exitSoon(1) })
  nodeConn.once('close', () => { exitSoon(1) })

  superConn = await udxClient(cfg.superPath)
  superConn.on('data', (frame) => {
    if (blockSuperHb) { return }
    applyProc.onReceive(frame, 'super')
  })
  superConn.on('error', () => { exitSoon(1) })
  superConn.once('close', () => { exitSoon(1) })

  if (cfg.stallApplyAfterMs && (!cfg.stallMarker || !fs.existsSync(cfg.stallMarker))) {
    if (cfg.stallMarker) { fs.writeFileSync(cfg.stallMarker, '1') }
    setTimeout(() => { while (true) {} }, cfg.stallApplyAfterMs).unref()
  }

  applyProc.start()
}

main().catch((err) => {
  process.stderr.write(`sup-apply fatal: ${err?.stack ?? err}\n`)
  exitSoon(1)
})
