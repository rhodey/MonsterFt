import fs from 'node:fs'
import { udxClient } from '../../src2/index.js'
import * as wire from '../../src2/wire.js'
import * as Err from '../../src2/error.js'

const role = process.argv[2]
const cfgPath = process.argv[3]
const cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8'))

const superPath = role === 'node' ? cfg.superNodePath : cfg.superApplyPath
let conn = null

function send(msg) {
  if (conn && conn.canSend(wire.encodeFrame(msg))) {
    conn.write(wire.encodeFrame(msg))
  }
}

async function main() {
  conn = await udxClient(superPath)
  conn.on('error', () => process.exit(1))
  conn.once('close', () => process.exit(0))

  const hbInterval = cfg.heartbeatInterval ?? 200
  const hbTimer = setInterval(() => {
    send({ type: 'sup_hb', seq: 1 })
  }, hbInterval)
  hbTimer.unref()

  conn.on('data', (frame) => {
    const msg = wire.decodeFrame(frame)
    if (msg.type === 'sup_hb') { return }
    if (msg.type === 'sup_stop') {
      send({ type: 'sup_stop_ack', cid: msg.cid })
      setTimeout(() => process.exit(0), 10)
      return
    }
    if (role === 'node' && msg.type === 'sup_start') {
      if (cfg.mode === 'hang_open') {
        return // never send sup_open
      }
      if (cfg.mode === 'need_repair') {
        const err = new Err.ErrorWithCode('needs repair', Err.REPAIR_OUTSIDE)
        send({
          type: 'sup_fatal',
          role: 'node',
          error: wire.errorToWire(err),
          repairNeeded: true,
          repairReason: wire.errorToWire(err),
        })
        return
      }
      if (cfg.mode === 'open_then_need_repair') {
        send({ type: 'sup_open', id: 'n0' })
        setTimeout(() => {
          const err = new Err.ErrorWithCode('post-open corrupt', Err.REPAIR_CORRUPT)
          send({
            type: 'sup_fatal',
            role: 'node',
            error: wire.errorToWire(err),
            repairNeeded: true,
            repairReason: wire.errorToWire(err),
          })
        }, 40)
        return
      }
      send({ type: 'sup_open', id: 'n0' })
      return
    }
    if (role === 'node' && msg.type === 'sup_repair') {
      if (cfg.mode === 'hang_repair') {
        return // never send sup_repair_done
      }
      if (cfg.mode === 'abort_repair') {
        const err = new Err.ErrorWithCode('repair declined by beforeRepair', Err.REPAIR_FAILED)
        send({ type: 'sup_repair_aborted', error: wire.errorToWire(err) })
        return
      }
      send({ type: 'sup_repair_done' })
      return
    }
    if (role === 'node' && msg.type === 'sup_drain') {
      if (cfg.drainMode === 'fail') {
        send({ type: 'sup_drain_ack', cid: msg.cid, error: { message: 'drain-failed', code: Err.MONSTER_ILLEGAL, sqlCode: null } })
      } else {
        if (cfg.drainMarker) { fs.writeFileSync(cfg.drainMarker, '1') }
        send({ type: 'sup_drain_ack', cid: msg.cid })
      }
    }
  })

  send({
    type: 'sup_hello',
    role,
    id: 'n0',
    pid: process.pid,
    ...(role === 'node' && cfg.applyTimeout !== undefined ? { applyTimeout: cfg.applyTimeout } : {}),
  })
}

main().catch(() => process.exit(1))
