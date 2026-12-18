import { rpcId, attemptId } from './fixtures/rpc-id.js'
import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { EventEmitter } from 'node:events'
import { DatabaseSync } from 'node:sqlite'
import { Gate } from '../src/gate.js'
import { MonsterProc } from '../src/proc.js'
import { MonsterApply } from '../src/apply.js'
import { RepairTarget, RepairInstalled } from '../src/repair/repair-target.js'
import { createApply } from '../src/utils.js'
import { ProtocolStore, databasePaths, openApplyDatabase } from '../src/storage.js'
import { writeRepairMarker } from '../src/repair/repair-pages.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'
import { pause, until } from './helper.js'

const session = () => ({ target: 'a', attempt: attemptId('attempt'), leader: 'b', term: 4n,
  seq: 10n, hash: Buffer.alloc(16, 9) })
const settings = (fields = {}) => ({ repairPages: 8, repairTimeout: 1_000,
  rpcTimeout: 20, retryms: 5, deadline: Date.now() + 1_000, ...fields })
const respond = (message, fields = {}, from = 'b') => wire.encodeFrame({ to: 'a',
  message: { from, type: 'ack', cid: message.cid, ...fields } })
const observeTerm = (target, term, type = 'append') => target.receive(wire.encodeFrame({ to: 'a',
  message: { from: 'c', type, term, termP: 4n, seqP: 10n,
    ...(type === 'append' ? { cid: term + 1n, commitSeq: 10n, replCancelled: false } : {}),
  } }))

function remoteGate(send) {
  const gate = new EventEmitter()
  Object.assign(gate, { id: 'a', nodes: ['a', 'b', 'c'], isOpen: true,
    term: 4n, leader: 'b', warnings: [], sent: [] })
  gate._emitSafe = (_, error) => gate.warnings.push(error)
  gate._send = (to, frame) => {
    const message = wire.decodeFrame(frame).message
    gate.sent.push(message)
    return send?.(message, to)
  }
  return gate
}

test('repair target retries lost requests within one total deadline and retires pending work', async (t) => {
  const gate = remoteGate()
  const target = new RepairTarget(gate, settings({ deadline: Date.now() + 75 }))
  let closes = 0
  target.writers.push({ close() { closes += 1 } })
  try {
    const result = await target.request('b', 'repair_status', { attempt: target.attempt, term: 4n })
      .catch((error) => error)
    t.equal(result.code, Err.REPAIR_TIMEOUT, 'request retries cannot renew the total deadline')
    t.ok(gate.sent.length > 1, 'an unanswered request retries')
    t.equal(new Set(gate.sent.map((message) => message.cid)).size, gate.sent.length,
      'every retry uses a fresh correlation ID')
    t.equal(target.requests.size, 0)
    t.equal(closes, 1, 'expiry retires every maintenance writer')
    target.receive(respond(gate.sent.at(-1)))
    t.equal(closes, 1, 'late replies cannot reopen the retired handler')
    t.throws(() => target.checkActive(), (error) => error === result)
  } finally { target.close() }
  t.end()
})

test('repair page requests allow relay time while control requests use the short timeout', async (t) => {
  for (const type of ['repair_status', 'repair_read_db1', 'repair_read_db2']) {
    const gate = remoteGate((message) => {
      setTimeout(() => target.receive(respond(message, { marker: 'delayed reply' })), 80)
    })
    gate.nodes = ['a', 'b', 'c', 'd', 'e']
    const target = new RepairTarget(gate, settings({ rpcTimeout: 40 }))
    try {
      const result = await target.request('b', type, {}, false).catch((error) => error)
      if (type === 'repair_status') {
        t.equal(result.code, Err.RPC_TIMEOUT, 'control delivery does not wait for a whole group budget')
      } else {
        t.equal(result.marker, 'delayed reply', `${type} permits a response after the per-peer timeout`)
      }
      t.equal(gate.sent.length, 1, 'the request completes without a retry')
    } finally { target.close() }
  }
  const gate = remoteGate()
  const target = new RepairTarget(gate, settings({ rpcTimeout: 40, deadline: Date.now() + 60 }))
  try {
    const result = await target.request('b', 'repair_read_db2', {}).catch((error) => error)
    t.equal(result.code, Err.REPAIR_TIMEOUT, 'a group budget cannot extend the total repair deadline')
    t.equal(target.requests.size, 0)
  } finally { target.close() }
  t.end()
})

test('repair target accepts only the current peer request and observes validated newer terms', async (t) => {
  const gate = remoteGate()
  const target = new RepairTarget(gate, settings())
  try {
    const pending = target.request('b', 'repair_status', { attempt: target.attempt, term: 4n })
    await until(() => gate.sent.length === 2, 'request retry')
    target.receive(respond(gate.sent[0], { marker: 'late' }))
    target.receive(respond(gate.sent[1], { marker: 'wrong peer' }, 'c'))
    t.equal(target.requests.size, 1, 'old correlation IDs and another peer cannot resolve it')
    target.receive(respond(gate.sent[1], { marker: 'current' }))
    t.equal((await pending).marker, 'current')
    target.session = session()
    target.receive(wire.encodeFrame({ to: 'a', message: { from: 'c', type: 'append', term: 9n } }))
    t.ok(target.active, 'a malformed high-term packet does not retire repair')
    const waiting = target.wait().catch((error) => error)
    target.receive(wire.encodeFrame({ to: 'a', message: {
      from: 'c', type: 'append', cid: 99n, term: 5n,
      termP: 4n, seqP: 10n, commitSeq: 10n, replCancelled: false,
    } }))
    t.equal((await waiting).code, Err.TERM_DIFF)
    t.notOk(target.active, 'a valid new term retires installation before any later writes')
  } finally { target.close() }
  t.end()
})

test('repair admission binds discovery terms and rediscovers after a term mismatch', async (t) => {
  let term = 4n
  const gate = remoteGate((message, to) => {
    if (message.type === 'repair_discover') {
      target.receive(respond(message, { leader: 'b', term }, to))
    } else if (message.term === 4n) {
      term = 5n
      target.receive(respond(message, { type: 'err', term, code: Err.TERM_DIFF,
        message: 'repair leader term changed' }))
    } else {
      target.receive(respond(message, { accepted: true, attempt: message.attempt, leader: 'b', term }))
    }
  })
  const target = new RepairTarget(gate, settings())
  try {
    const admission = await target.admit()
    const requests = gate.sent.filter((message) => message.type === 'repair_request')
    t.equal(requests[0].term, 4n, 'the first request uses its discovery term')
    t.equal(requests.at(-1).term, 5n, 'rediscovery supplies the replacement term')
    t.equal(admission.term, 5n)
    t.ok(requests.every((message) => message.attempt === target.attempt), 'rediscovery keeps the target attempt')
  } finally { target.close() }
  t.end()
})

test('repair admission rejects an ACK with a different term from the request', async (t) => {
  const gate = remoteGate((message, to) => {
    const fields = message.type === 'repair_discover' ? { leader: 'b', term: 4n }
      : { accepted: true, attempt: message.attempt, leader: 'b', term: 5n }
    target.receive(respond(message, fields, to))
  })
  const target = new RepairTarget(gate, settings())
  try {
    const failure = await target.admit(null).catch((error) => error)
    t.equal(failure.code, Err.RPC_ILLEGAL)
  } finally { target.close() }
  t.end()
})

test('repair discovery remembers only the highest validated Raft term', async (t) => {
  let round = 0
  const gate = remoteGate((message, to) => {
    if (message.type === 'repair_discover') {
      if (to === 'b') { round++ }
      if (round === 1 && to === 'b') {
        target.receive(wire.encodeFrame({ to: 'a', message: { from: 'c', type: 'append', term: 9n } }))
        observeTerm(target, 5n, 'vote_request')
        observeTerm(target, 4n)
      }
      target.receive(respond(message, { leader: 'b', term: round === 1 ? 4n : 5n }, to))
    } else if (message.type === 'repair_request') {
      target.receive(respond(message, { accepted: true, attempt: message.attempt, leader: 'b', term: message.term }))
    }
  })
  const target = new RepairTarget(gate, settings())
  try {
    const admission = await target.admit()
    t.equal(admission.term, 5n, 'malformed higher terms and validated lower terms do not replace the observation')
    t.deepEqual(gate.sent.filter((message) => message.type === 'repair_request').map((message) => message.term),
      [5n], 'stale discovery responses cannot initiate admission')
    t.ok(target.active, 'discovery can continue in the observed term')
  } finally { target.close() }
  t.end()
})

test('a newer Raft term while admission is pending invalidates its delayed ACK', async (t) => {
  let round = 0
  const gate = remoteGate((message, to) => {
    if (message.type === 'repair_discover') {
      if (to === 'b') { round++ }
      target.receive(respond(message, { leader: 'b', term: round === 1 ? 4n : 5n }, to))
    } else if (message.type === 'repair_request') {
      if (message.term === 4n) { observeTerm(target, 5n) }
      target.receive(respond(message, { accepted: true, attempt: message.attempt, leader: 'b', term: message.term }))
    }
  })
  const target = new RepairTarget(gate, settings())
  const deadline = target.settings.deadline
  const timer = target.timer
  try {
    const admission = await target.admit()
    t.equal(admission.term, 5n, 'the old ACK cannot establish a term-4 session')
    t.deepEqual(gate.sent.filter((message) => message.type === 'repair_request').map((message) => message.term),
      [4n, 5n], 'the target rediscovers before requesting the new term')
    t.equal(target.settings.deadline, deadline, 'rediscovery keeps the original total deadline')
    t.equal(target.timer, timer, 'rediscovery does not restart the deadline timer')
  } finally { target.close() }
  t.end()
})

test('admission records its session before handing control back to repair run', async (t) => {
  const gate = remoteGate((message, to) => {
    if (message.type === 'repair_discover') {
      target.receive(respond(message, { leader: 'b', term: 4n }, to))
    } else if (message.type === 'repair_request') {
      target.receive(respond(message, { accepted: true, attempt: message.attempt, leader: 'b', term: 4n }))
    }
  })
  const target = new RepairTarget(gate, settings())
  const admit = target.admit.bind(target)
  target.inventory = async () => null
  target.admit = async () => {
    const reply = await admit()
    observeTerm(target, 5n)
    return reply
  }
  try {
    const failure = await target.run().catch((error) => error)
    t.equal(failure.code, Err.TERM_DIFF, 'a newer term between admission and run retires the attempt')
    t.notOk(target.active)
    t.notOk(gate.sent.some((message) => message.type === 'repair_status'), 'the retired attempt starts no snapshot transfer')
    t.equal(gate.sent.at(-1).type, 'repair_cancel')
    t.equal(gate.sent.at(-1).session.term, 4n, 'cleanup still identifies the admitted session')
  } finally { target.close() }
  t.end()
})

test('repair target inventories readable DB2 independently of unreadable DB1', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-target-inventory-'))
  const base = path.join(directory, 'node')
  const paths = databasePaths(base)
  const target = new RepairTarget(remoteGate(), settings({ databasePath: base }))
  try {
    const db = new DatabaseSync(paths.apply)
    db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; BEGIN IMMEDIATE')
    createApply(db, Buffer.alloc(16, 1))
    db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT); COMMIT')
    db.close()
    for (const role of ['procA', 'procB', 'procC']) { fs.writeFileSync(paths[role], 'broken DB1') }
    const inventory = await target.inventory()
    t.ok(inventory.pageCount > 0)
    t.equal(inventory.hashes.byteLength, Math.ceil(inventory.pageCount / 8) * 16)
    fs.writeFileSync(paths.apply, 'broken DB2')
    t.equal(await target.inventory(), null, 'unreadable DB2 requests full replacement')
  } finally { target.close(); fs.rmSync(directory, { recursive: true, force: true }) }
  t.end()
})

test('repair target cancellation after admission identifies the existing attempt', async (t) => {
  const gate = remoteGate((message, to) => {
    if (message.type === 'repair_discover') {
      target.receive(respond(message, { leader: 'b', term: 4n }, to))
    } else if (message.type === 'repair_request') {
      target.receive(respond(message, { accepted: true, attempt: message.attempt, leader: 'b', term: 4n }))
    }
  })
  const target = new RepairTarget(gate, settings())
  const failure = new Err.ErrorWithCode('quorum impossible', Err.REPAIR_FAILED)
  target.inventory = async () => null
  target.status = async () => { throw failure }
  t.equal(await target.run().catch((error) => error), failure)
  t.deepEqual(gate.sent.at(-1).session, { target: 'a', attempt: target.attempt, leader: 'b', term: 4n })
  t.equal(gate.sent.at(-1).type, 'repair_cancel')
  t.notOk(target.active)
  t.end()
})

test('repair-installed retries independently after activation and ignores obsolete send failures', async (t) => {
  let rejectFirst
  const gate = remoteGate((message) => gate.sent.length === 1
    ? new Promise((_, reject) => { rejectFirst = reject }) : undefined)
  const installed = new RepairInstalled(gate, session(), settings())
  try {
    installed.start()
    await until(() => gate.sent.length === 2, 'installed retry')
    const current = installed.cid
    rejectFirst(new Error('old send failed late'))
    await pause(0)
    t.equal(installed.cid, current, 'old send failure cannot cancel the current retry')
    t.notOk(installed.receive(respond(gate.sent[0])), 'an old ACK is ignored')
    t.ok(installed.receive(respond(gate.sent[1])))
    t.notOk(installed.active, 'current ACK completes the notifier')
    t.ok(gate.isOpen, 'normal operation continues independently')
    t.equal(gate.listenerCount('change'), 0)
  } finally { installed.close() }
  t.end()
})

test('repair-installed stops on leadership change or explicit session rejection', (t) => {
  for (const initial of [false, true]) {
    const gate = remoteGate()
    if (initial) { gate.term = 5n; gate.leader = 'c' }
    const installed = new RepairInstalled(gate, session(), settings())
    installed.start()
    if (!initial) { gate.emit('change', { term: 5n, leader: 'c' }) }
    t.notOk(installed.active)
    t.equal(gate.sent.length, initial ? 0 : 1, 'a known replacement leader prevents retries')
  }
  const gate = remoteGate()
  const installed = new RepairInstalled(gate, session(), settings())
  installed.start()
  installed.receive(respond(gate.sent[0], { type: 'err', code: Err.REPAIR_FAILED, message: 'retired' }))
  t.notOk(installed.active)
  t.ok(gate.isOpen, 'expired donor state does not undo activation')
  t.end()
})

test('Gate asks beforeRepair only when enabled and retains a fixed prepared deadline', async (t) => {
  let calls = 0
  let answer = true
  const gate = new Gate('a', ['a', 'b', 'c'], () => {}, () => {}, {
    beforeRepair(context) { calls += 1; t.equal(context.id, 'a'); return answer },
  })
  try {
    gate._repairReason = new Err.ErrorWithCode('repair needed', Err.REPAIR_OUTSIDE)
    gate._repairSettings = settings({ repairPages: 0, repairTimeout: 0 })
    t.equal(await gate.prepareAutoRepair(), null)
    t.equal(calls, 0, 'disabled online repair never asks the callback')
    gate._repairSettings = settings({ databasePath: '/unused' })
    const prepared = await gate.prepareAutoRepair()
    t.ok(prepared.deadline >= Date.now())
    t.equal(prepared.reason, gate._repairReason)
    answer = false
    t.equal(await gate.prepareAutoRepair(), null)
    answer = undefined
    t.equal((await gate.prepareAutoRepair().catch((error) => error)).code, Err.ARGUMENT_ILLEGAL)
    t.equal(calls, 3)
  } finally { gate.stop() }
  t.end()
})

test('Gate repair marker prevents all database opens after a crash', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-target-marker-'))
  const databasePath = path.join(directory, 'node')
  const repair = { ...settings(), databasePath }
  const requests = []
  let gate
  gate = new Gate('a', ['a', 'b', 'c'], () => {}, (to, frame) => {
    const message = wire.decodeFrame(frame)
    requests.push(message.type)
    gate.onReceive(wire.encodeFrame({ type: 'ack', cid: message.cid,
      ...(to === 'apply' ? {} : { repair }),
    }), to)
  })
  gate.on('error', () => {})
  try {
    writeRepairMarker(databasePath, { session: session() })
    const failure = await gate.open().catch((error) => error)
    t.equal(failure.code, Err.REPAIR_OUTSIDE)
    t.ok(gate.repairNeeded)
    t.deepEqual(requests, ['hello', 'hello', 'hello', 'hello'],
      'no owner can claim or open a partially installed pair')
  } finally { gate.stop(); fs.rmSync(directory, { recursive: true, force: true }) }
  t.end()
})

test('Gate recognizes explicit repair failures throughout startup', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-target-startup-'))
  try {
    for (const stage of ['open', 'capture', 'adopt', 'reconcile', 'ready']) {
      for (const code of [Err.SQLITE_ERROR, Err.REPAIR_CORRUPT]) {
        const repair = { ...settings(), databasePath: path.join(directory, 'node') }
        let gate
        gate = new Gate('a', ['a', 'b', 'c'], () => {}, (to, frame) => {
          const message = wire.decodeFrame(frame)
          let fields = {}
          if (message.type === stage) {
            fields = { type: 'err', message: 'startup database cannot be read', code }
          } else if (message.type === 'hello' && to !== 'apply') { fields = { repair } }
          else if (message.type === 'capture') {
            fields = { selection: { state: Buffer.alloc(16), receipt: Buffer.alloc(16), donor: 'procA' } }
          } else if (message.type === 'reconcile') { fields = { state: Buffer.alloc(16) } }
          gate.onReceive(wire.encodeFrame({ type: 'ack', cid: message.cid, ...fields }), to)
        }, { firstEver: true })
        gate.on('error', () => {})
        const failure = await gate.open().catch((error) => error)
        t.equal(failure.code, code, `${stage}: the reported code is retained`)
        t.equal(gate.repairNeeded, code === Err.REPAIR_CORRUPT, `${stage}: only the explicit startup repair notice changes the lifecycle`)
        gate.stop()
      }
    }
  } finally { fs.rmSync(directory, { recursive: true, force: true }) }
  t.end()
})

test('Gate fatal startup repair errors retain the reason for automatic repair', (t) => {
  const gate = new Gate('a', ['a', 'b', 'c'], () => {}, () => {})
  const error = new Err.ErrorWithCode('startup database cannot be read', Err.REPAIR_CORRUPT)
  gate.on('error', () => {})
  gate._fatal(error)
  t.ok(gate.repairNeeded)
  t.equal(gate._repairReason, error)
  t.notOk(gate.isOpen)
  t.end()
})

test('Gate waits for all DB1 preparation notices before ordering completion', (t) => {
  const requests = []
  const inputs = []
  const errors = []
  let gate
  gate = new Gate('a', ['a', 'b', 'c'], () => {}, (role, frame) => {
    const message = wire.decodeFrame(frame)
    requests.push({ role, message })
    gate.onReceive(wire.encodeFrame({ type: 'ack', cid: message.cid, accepted: true }), role)
  })
  gate._open = true
  gate._enqueue = (input) => inputs.push(input)
  gate.on('error', (error) => errors.push(error))
  const request = { type: 'repair_db1_prepare', cid: rpcId('db1-work'), session: session() }
  const output = wire.encodePayload({ to: 'gate', message: request })
  try {
    gate._release(output, wire.checksum(output))
    t.equal(requests.length, 3)
    t.equal(inputs.length, 0, 'acceptance ACKs are not completion')
    const notice = wire.encodeFrame({ type: 'repair_db1_prepare_result', cid: request.cid, session: request.session })
    for (const role of ['procB', 'procA', 'procB']) { gate.onReceive(notice, role) }
    t.equal(inputs.length, 0, 'a repeated notice cannot replace the third Proc')
    gate.onReceive(notice, 'procC')
    t.deepEqual(inputs, [{ type: 'repair_db1_prepare_finish', reply: {
      cid: request.cid, session: request.session,
    } }], 'the ordered input carries identity, not preparation data')
    gate.onReceive(notice, 'procC')
    t.equal(inputs.length, 1, 'duplicate completion does not run the job twice')
    t.deepEqual(errors, [])
    t.ok(gate.isOpen)
  } finally { gate.stop() }
  t.end()
})

test('Gate retires DB1 preparation when an accepted asynchronous completion was lost', async (t) => {
  const inputs = []
  let gate
  gate = new Gate('a', ['a', 'b', 'c'], () => {}, (role, frame) => {
    const decoded = wire.decodeFrame(frame)
    const message = decoded.to === 'apply' ? decoded.message : decoded
    gate.onReceive(wire.encodeFrame({ type: 'ack', cid: message.cid, accepted: true }), role)
  })
  gate._open = true
  gate._enqueue = (input) => inputs.push(input)
  const earlier = session()
  const current = { ...session(), attempt: attemptId('new-attempt') }
  const sessions = new Map([[rpcId('old-work'), earlier], [rpcId('new-work'), current]])
  const complete = (role, cid) => gate.onReceive(wire.encodeFrame({
    type: 'repair_db1_prepare_result', cid, session: sessions.get(cid),
  }), role)
  try {
    for (const [cid, repairSession] of sessions) {
      const output = wire.encodePayload({ to: 'gate', message: {
        type: 'repair_db1_prepare', cid, session: repairSession,
      } })
      gate._release(output, wire.checksum(output))
      complete('procA', cid)
    }
    t.equal(gate._db1PrepareWork.size, 2, 'partial completions retain only readiness tracking')
    const release = wire.encodePayload({ to: 'apply', message: {
      type: 'repair_db2_release', cid: rpcId('release-old'), session: earlier,
    } })
    gate._release(release, wire.checksum(release))
    await pause(0)
    t.deepEqual([...gate._db1PrepareWork.keys()], [rpcId('new-work')], 'release retires only matching work')
    complete('procB', rpcId('old-work'))
    complete('procC', rpcId('old-work'))
    t.equal(inputs.filter((input) => input.type === 'repair_db1_prepare_finish').length, 0,
      'late completions from the retired attempt cannot re-create a result')
    complete('procB', rpcId('new-work'))
    complete('procC', rpcId('new-work'))
    t.equal(inputs.filter((input) => input.type === 'repair_db1_prepare_finish').length, 1)
    t.equal(gate._db1PrepareWork.size, 0)
    t.ok(gate.isOpen)
  } finally { gate.stop() }
  t.end()
})

test('Gate routes operation-local Apply repair failures without stopping healthy owners', async (t) => {
  for (const fields of [
    { code: Err.MONSTER_ILLEGAL, message: 'snapshot unavailable' },
    { error: { code: Err.RPC_ILLEGAL, message: 'repair operation rejected' } },
  ]) {
    const inputs = []
    const errors = []
    const reply = { type: 'err', cid: rpcId('release'), session: session(), ...fields }
    const replyFrame = wire.encodeFrame(reply)
    let gate
    gate = new Gate('a', ['a', 'b', 'c'], () => {}, () => {
      gate.onReceive(replyFrame, 'apply')
    })
    gate._open = true
    gate._enqueue = (input) => inputs.push(input)
    gate.on('error', (error) => errors.push(error))
    try {
      const payload = wire.encodePayload({ to: 'apply', message: {
        type: 'repair_db2_release', cid: reply.cid, session: session(),
      } })
      gate._release(payload, wire.checksum(payload))
      await pause(0)
      t.equal(inputs.length, 1, 'the explicit release outcome reaches Proc')
      t.equal(inputs[0].type, 'repair_db2_release_result')
      t.ok(inputs[0].frame.equals(replyFrame), 'Gate forwards Apply release frame unchanged')
      t.ok(gate.isOpen)
      t.deepEqual(errors, [])
    } finally { gate.stop() }
  }
  t.end()
})

test('Gate consumes inventory acceptance and orders only the explicit inventory result', async (t) => {
  const inputs = []
  const errors = []
  let rejection = false
  let lastRejectFrame = null
  let gate
  gate = new Gate('a', ['a', 'b', 'c'], () => {}, (_, frame) => {
    const { message } = wire.decodeFrame(frame)
    const reply = rejection
      ? { type: 'err', cid: message.cid, session: message.session, code: Err.REPAIR_FAILED, message: 'snapshot unavailable' }
      : { type: 'ack', cid: message.cid, accepted: true }
    const encoded = wire.encodeFrame(reply)
    if (rejection) { lastRejectFrame = encoded }
    gate.onReceive(encoded, 'apply')
  }, { localTimeout: 20 })
  gate._open = true
  gate._enqueue = (input) => inputs.push(input)
  gate.on('error', (error) => errors.push(error))
  const request = { type: 'repair_db2_inventory', cid: rpcId('inventory'), session: session() }
  const release = () => {
    const payload = wire.encodePayload({ to: 'apply', message: request })
    gate._release(payload, wire.checksum(payload))
  }
  try {
    release()
    await pause(30)
    t.deepEqual(inputs, [], 'acceptance does not enter the Proc input stream')
    t.equal(gate._requests.size, 0, 'acceptance clears the short local timeout')
    t.deepEqual(errors, [])
    const outcome = { type: 'repair_db2_inventory_result', reply: {
      cid: request.cid, session: request.session, result: { pageCount: 1, hashes: Buffer.alloc(16) },
    } }
    const outcomeFrame = wire.encodeFrame(outcome)
    gate.onReceive(outcomeFrame, 'apply')
    t.equal(inputs.length, 1)
    t.equal(inputs[0].type, 'repair_db2_inventory_result')
    t.ok(inputs[0].frame.equals(outcomeFrame), 'asynchronous completion forwards Apply frame unchanged')
    rejection = true
    request.cid = rpcId('rejected-inventory')
    release()
    await pause(0)
    t.equal(inputs.length, 2)
    t.equal(inputs[1].type, 'repair_db2_inventory_result')
    t.ok(inputs[1].frame.equals(lastRejectFrame), 'an admission error forwards Apply frame unchanged')
    t.ok(gate.isOpen)
  } finally { gate.stop() }
  t.end()
})

test('Gate stops when a local Apply repair exchange fails', async (t) => {
  for (const [failure, code] of [
    ['send', Err.SEND_ERROR], ['send rejection', Err.SEND_ERROR],
    ['timeout', Err.LOCAL_TIMEOUT], ['checksum', Err.FRAME_CORRUPT],
    ['malformed reply', Err.RPC_ILLEGAL],
  ]) {
    const inputs = []
    const errors = []
    const cid = rpcId('failed-repair-exchange')
    let gate
    gate = new Gate('a', ['a', 'b', 'c'], () => {}, () => {
      if (failure === 'send') { throw new Error('local send failed') }
      if (failure === 'send rejection') { return Promise.reject(new Error('local send failed')) }
      if (failure === 'timeout') { return }
      const frame = wire.encodeFrame({ type: failure === 'checksum' ? 'ack' : 'invalid', cid })
      if (failure === 'checksum') { frame[0] ^= 1 }
      gate.onReceive(frame, 'apply')
    }, { localTimeout: 20 })
    gate._open = true
    gate._enqueue = (input) => inputs.push(input)
    gate.on('error', (error) => errors.push(error))
    try {
      const payload = wire.encodePayload({ to: 'apply', message: {
        type: 'repair_db2_release', cid, session: session(),
      } })
      gate._release(payload, wire.checksum(payload))
      await until(() => errors.length > 0, failure)
      t.deepEqual(errors.map((error) => error.code), [code], `${failure}: one fatal error`)
      t.notOk(gate.isOpen, `${failure}: Gate stops`)
      t.deepEqual(inputs, [], `${failure}: no operation reply is invented`)
      t.equal(gate._requests.size, 0, `${failure}: pending request is retired`)
    } finally { gate.stop() }
  }
  t.end()
})

test('repair target validates status, discovery terms, deduplication, and page elements', async (t) => {
  // status() rejects malformed payloads with RPC_ILLEGAL before install can touch disk
  const validStatus = (target) => {
    const sess = { target: 'a', attempt: target.attempt, leader: 'b', term: 4n,
      seq: 10n, hash: Buffer.alloc(16, 9) }
    return {
      session: sess,
      boundary: { seq: 10n, hash: Buffer.alloc(16, 9), receipt: {
        seq: 9n, entry_hash: Buffer.alloc(16, 1), local_digest: Buffer.alloc(16, 2),
      } },
      db1: { pageSize: 4096, pageCount: 2, autoVacuum: 0 },
      db2: { pageSize: 4096, pageCount: 8, autoVacuum: 0, repairPages: 8, hashes: Buffer.alloc(16, 3) },
    }
  }
  const mutations = [
    ['missing db1', (s) => { delete s.db1 }],
    ['zero db2 pageCount', (s) => { s.db2.pageCount = 0; s.db2.hashes = Buffer.alloc(0) }],
    ['missing boundary receipt', (s) => { delete s.boundary.receipt }],
    ['mismatched hash count', (s) => { s.db2.hashes = Buffer.alloc(32, 3) }],
    ['unaligned hashes length', (s) => { s.db2.hashes = Buffer.alloc(15, 3) }],
    ['missing session seq/hash', (s) => { delete s.session.seq; delete s.boundary.seq; delete s.session.hash; delete s.boundary.hash }],
  ]
  for (const [name, mutate] of mutations) {
    let target
    const gate = remoteGate((message) => {
      const payload = validStatus(target)
      mutate(payload)
      target.receive(respond(message, payload))
    })
    target = new RepairTarget(gate, settings())
    try {
      const err = await target.status({ leader: 'b', term: 4n }).catch((e) => e)
      t.equal(err.code, Err.RPC_ILLEGAL, `status rejects ${name} with RPC_ILLEGAL`)
    } finally { target.close() }
  }

  // admit() ignores negative discovery terms and deduplicates duplicate leader responses
  {
    let reqCount = 0
    let target
    const gate = remoteGate((message, to) => {
      if (message.type === 'repair_discover') {
        if (to === 'b') { target.receive(respond(message, { leader: 'c', term: -1n }, to)) }
        else { target.receive(respond(message, { leader: 'b', term: 4n }, to)) }
      } else if (message.type === 'repair_request') {
        reqCount++
        if (reqCount === 1) {
          target.receive(respond(message, { type: 'err', term: 4n, code: Err.REPAIR_BUSY, message: 'busy' }, to))
        } else {
          target.receive(respond(message, { accepted: true, attempt: message.attempt, leader: 'b', term: 4n }, to))
        }
      }
    })
    gate.nodes = ['a', 'b', 'c', 'd']
    target = new RepairTarget(gate, settings())
    try {
      const admitted = await target.admit()
      t.equal(admitted.leader, 'b', 'negative term discovery reply is ignored and valid leader succeeds')
      t.equal(reqCount, 2, 'duplicate leader discovery replies are deduplicated per round')
    } finally { target.close() }
  }

  // read() rejects non-object elements in pages with RPC_ILLEGAL rather than TypeError
  {
    let target
    const gate = remoteGate((message) => {
      target.receive(respond(message, { session: target.session, pages: [null] }))
    })
    target = new RepairTarget(gate, settings())
    target.session = session()
    try {
      const err = await target.read('repair_read_db2', { group: 0 }, 1, 1).catch((e) => e)
      t.equal(err.code, Err.RPC_ILLEGAL, 'null page element fails with RPC_ILLEGAL, not TypeError')
    } finally { target.close() }
  }
  t.end()
})

test('Gate enforces blank-disk and existing-cluster FT_FIRST_EVER guards before open', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-first-ever-'))
  const databasePath = path.join(directory, 'node')
  const repair = { ...settings(), databasePath }
  const openBlankOrFull = async (firstEver) => {
    const requests = []
    let gate
    gate = new Gate('a', ['a', 'b', 'c'], () => {}, (to, frame) => {
      const message = wire.decodeFrame(frame)
      requests.push(message.type)
      gate.onReceive(wire.encodeFrame({ type: 'ack', cid: message.cid,
        ...(to === 'apply' ? {} : { repair }),
      }), to)
    }, firstEver === undefined ? {} : { firstEver })
    gate.on('error', () => {})
    try {
      const failure = await gate.open().catch((error) => error)
      return { failure, repairNeeded: gate.repairNeeded, requests }
    } finally { gate.stop() }
  }
  try {
    // 1. Blank disk without FT_FIRST_EVER triggers online repair without opening owners.
    const blank = await openBlankOrFull(false)
    t.equal(blank.failure.code, Err.REPAIR_OUTSIDE)
    t.equal(blank.failure.message, 'blank disk requires online repair')
    t.ok(blank.repairNeeded)
    t.deepEqual(blank.requests, ['hello', 'hello', 'hello', 'hello'])
    t.deepEqual(fs.readdirSync(directory), [], 'blank-disk guard creates zero database files')

    // 2. All 4 files existing with FT_FIRST_EVER=1 fails loudly with MONSTER_ILLEGAL and no repair.
    const paths = databasePaths(databasePath)
    for (const file of Object.values(paths)) { fs.writeFileSync(file, 'existing') }
    const prev = process.env.FT_FIRST_EVER
    try {
      process.env.FT_FIRST_EVER = '1'
      const fullEnv = await openBlankOrFull(undefined)
      t.equal(fullEnv.failure.code, Err.MONSTER_ILLEGAL)
      t.equal(fullEnv.failure.message, 'FT_FIRST_EVER=1 cannot be set when database files already exist')
      t.notOk(fullEnv.repairNeeded, 'existing cluster with FT_FIRST_EVER=1 does not request repair')
      t.deepEqual(fullEnv.requests, ['hello', 'hello', 'hello', 'hello'])
    } finally {
      if (prev === undefined) { delete process.env.FT_FIRST_EVER } else { process.env.FT_FIRST_EVER = prev }
    }
    const fullOpt = await openBlankOrFull(true)
    t.equal(fullOpt.failure.code, Err.MONSTER_ILLEGAL)
    t.equal(fullOpt.failure.message, 'FT_FIRST_EVER=1 cannot be set when database files already exist')
    t.notOk(fullOpt.repairNeeded)
  } finally { fs.rmSync(directory, { recursive: true, force: true }) }
  t.end()
})

test('partial empty or pristine files without FT_FIRST_EVER request online repair instead of cold bootstrapping', async (t) => {
  const runCase = async (prepare) => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-partial-wipe-'))
    const databasePath = path.join(directory, 'node')
    try {
      prepare(databasePath)
      const local = new Map()
      const localSend = (from) => (to, frame) => {
        queueMicrotask(() => local.get(to)?.onReceive(frame, from))
      }
      const gate = new Gate('a', ['a', 'b', 'c'], () => {}, localSend('gate'), { firstEver: false })
      gate.on('error', () => {})
      local.set('gate', gate)
      for (const role of ['procA', 'procB', 'procC']) {
        const proc = new MonsterProc(role, 'a', ['a', 'b', 'c'], localSend(role), databasePath)
        proc.on('error', () => {})
        local.set(role, proc)
      }
      const apply = new MonsterApply('a', localSend('apply'), databasePath, () => {})
      apply.on('error', () => {})
      local.set('apply', apply)
      try {
        const failure = await gate.open().catch((error) => error)
        return { failure, repairNeeded: gate.repairNeeded }
      } finally {
        await gate.close().catch(() => {})
        for (const role of ['procA', 'procB', 'procC', 'apply']) {
          try { await local.get(role).close() } catch { }
        }
      }
    } finally { fs.rmSync(directory, { recursive: true, force: true }) }
  }

  // 1. Single 0-byte DB1 file with firstEver: false.
  const oneEmpty = await runCase((base) => {
    fs.writeFileSync(databasePaths(base).procA, '')
  })
  t.equal(oneEmpty.failure.code, Err.REPAIR_CORRUPT, 'single 0-byte file promotes to REPAIR_CORRUPT')
  t.ok(oneEmpty.repairNeeded, 'single 0-byte file triggers online repair')

  // 2. All 4 files as 0-byte files with firstEver: false.
  const fourEmpty = await runCase((base) => {
    for (const file of Object.values(databasePaths(base))) { fs.writeFileSync(file, '') }
  })
  t.equal(fourEmpty.failure.code, Err.REPAIR_CORRUPT, 'four 0-byte files promote to REPAIR_CORRUPT')
  t.ok(fourEmpty.repairNeeded, 'four 0-byte files trigger online repair')

  // 3. Three pristine DB1s with missing DB2 and firstEver: false.
  const missingApply = await runCase((base) => {
    const seed = Buffer.alloc(16, 7)
    for (const role of ['procA', 'procB', 'procC']) {
      const store = new ProtocolStore(role, base)
      store.open(seed, true)
      store.close()
    }
  })
  t.equal(missingApply.failure.code, Err.REPAIR_CORRUPT, 'three pristine DB1s + missing DB2 promotes to REPAIR_CORRUPT')
  t.ok(missingApply.repairNeeded, 'three pristine DB1s + missing DB2 triggers online repair')

  // 4. All 4 initialized pristine files still open cleanly with firstEver: false.
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-pristine-restart-'))
  try {
    const base = path.join(directory, 'node')
    const seed = Buffer.alloc(16, 8)
    for (const role of ['procA', 'procB', 'procC']) {
      const store = new ProtocolStore(role, base)
      store.open(seed, true)
      store.close()
    }
    openApplyDatabase(base, seed, true).close()
    const store = new ProtocolStore('procA', base)
    store.open(seed, false)
    store.close()
    t.pass('all 4 initialized pristine files reopen cleanly with firstEver: false')
  } finally { fs.rmSync(directory, { recursive: true, force: true }) }

  t.end()
})
