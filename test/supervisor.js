import test from 'tape'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { fileURLToPath } from 'node:url'
import { Supervisor } from '../src/supervisor.js'
import { Gate } from '../src/gate.js'
import { UdxRouter } from '../src/net/udxrouter.js'
import { databasePaths } from '../src/storage.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'
import { isInputType } from '../src/utilm.js'
import { until, pause } from './helper.js'

const roles = ['procA', 'procB', 'apply']
const idle = new URL('./fixtures/supervisor-idle.js', import.meta.url)
const deferred = () => {
  let resolve
  let reject
  const promise = new Promise((yes, no) => { resolve = yes; reject = no })
  return { promise, resolve, reject }
}
const exited = (child) => child.exitCode !== null || child.signalCode !== null
const completionOutputs = (role, outputs) => role === 'procA' ? outputs
  : outputs.map((output) => wire.checksum(output))

function harness(options = {}) {
  const runs = []
  const errors = []
  const opens = []
  let closes = 0
  const supervisor = new Supervisor(async () => {
    const number = runs.length
    await options.before?.(number)
    const run = {
      number, requests: [], diagnostics: [], children: null,
      cleaned: 0, stopped: 0, gateClosed: 0, transportFailed: deferred(),
    }
    let gate
    const reply = (from, message) => gate.onReceive(wire.encodeFrame(message), from)
    const localSend = (to, frame) => {
      const decoded = wire.decodeFrame(frame)
      const message = decoded.to === 'apply' ? decoded.message : decoded
      run.requests.push({ to, message })
      if (options.local?.(run, to, message, reply)) { return }
      if (message.type === 'hello' && to !== 'apply') {
        reply(to, { type: 'ack', cid: message.cid, appendTimeout: 1_500 })
      } else if (message.type === 'capture') {
        reply(to, {
          type: 'ack', cid: message.cid,
          selection: { state: Buffer.alloc(16), receipt: Buffer.alloc(16), donor: 'procA' },
        })
      } else if (message.type === 'reconcile') {
        reply(to, { type: 'ack', cid: message.cid, state: Buffer.alloc(16) })
      } else if (message.type === 'ready') {
        reply(to, { type: 'ack', cid: message.cid, pageCount: 4 })
      } else if (isInputType(message.type)) {
        let outputs = []
        if (message.type === 'append') {
          outputs = [wire.encodePayload({
            to: 'gate', message: {
              type: 'ack', clientId: message.clientId, cmdSeq: 1n,
              results: message.items.map((item) => [0, item.toString()]),
            },
          })]
        } else if (message.type === 'drain') {
          outputs = [wire.encodePayload({
            to: 'gate', message: { type: 'ack', clientId: message.clientId },
          })]
        }
        reply(to, {
          type: 'ack', cid: message.cid, tickCount: message.tickCount,
          outputs: completionOutputs(to, outputs),
        })
      } else {
        reply(to, { type: 'ack', cid: message.cid })
      }
    }
    gate = new Gate('a', ['a', 'b', 'c'], () => {}, localSend, {
      tickInterval: 10_000, localTimeout: 100, applyTimeout: 100,
      firstEver: true,
      ...options.gateOptions,
    })
    if (options.repair) { gate.repair = (context) => options.repair(run, context) }
    gate.on('error', (error) => run.diagnostics.push(error))
    gate.on('close', () => { run.gateClosed += 1 })
    run.gate = gate
    runs.push(run)
    return {
      gate,
      children: Object.fromEntries(roles.map((role, index) => [
        role, options.child?.(run, role) ?? {
          file: index % 2 ? fileURLToPath(idle) : idle,
        },
      ])),
      ready: async (children) => {
        run.children = children
        await options.ready?.(run)
      },
      failed: run.transportFailed.promise,
      stop: () => {
        run.stopped += 1
        run.gateStoppedAtStop = !gate.isOpen
        run.ownersAliveAtStop = run.children !== null &&
          [...run.children.values()].some((child) => !exited(child))
        options.stop?.(run)
      },
      cleanup: async () => {
        run.cleaned += 1
        run.exitedAtCleanup = run.children === null ||
          [...run.children.values()].every(exited)
        await options.cleanup?.(run)
      },
    }
  }, {
    restartDelay: 5,
    startupTimeout: 1_000,
    ...options.opts,
  })
  supervisor.on('error', (error) => errors.push(error))
  supervisor.on('open', (gate) => opens.push(gate))
  supervisor.on('close', () => { closes += 1 })
  return { supervisor, runs, errors, opens, get closes() { return closes } }
}

test('Supervisor validates options without starting children', (t) => {
  for (const create of [null, {}, 'factory']) {
    t.throws(() => new Supervisor(create), (err) => err.code === Err.ARGUMENT_ILLEGAL)
  }
  for (const opts of [
    { restartDelay: -1 }, { restartDelay: 0.5 }, { restartDelay: Infinity },
    { startupTimeout: 0 }, { startupTimeout: -1 }, { startupTimeout: NaN },
  ]) {
    t.throws(() => new Supervisor(() => {}, opts),
      (err) => err.code === Err.ARGUMENT_ILLEGAL)
  }
  t.doesNotThrow(() => new Supervisor(() => {}, { restartDelay: 0 }))
  t.end()
})

test('Supervisor launches three children with a transport-independent Gate and force-closes', async (t) => {
  const h = harness()
  try {
    t.equal(h.supervisor.gate, null)
    t.equal(h.supervisor.isStopped, false, 'new supervisor can start')
    const opening = h.supervisor.open()
    t.equal(h.supervisor.isStopped, false, 'startup is not stopped')
    t.equal(await opening, undefined)
    const run = h.runs[0]
    t.equal(h.supervisor.gate, run.gate)
    t.deepEqual(h.opens, [run.gate])
    t.ok(run.children instanceof Map)
    t.deepEqual([...run.children.keys()], roles)
    const children = [...run.children.values()]
    t.equal(new Set(children.map((child) => child.pid)).size, 3)
    t.ok(children.every((child) => child.pid !== process.pid && !exited(child)))
    t.deepEqual(await run.gate.append(Buffer.from('one')), [1n, 'one'],
      'synchronous host-supplied localSend works without sockets')
    t.equal(await h.supervisor.open(), undefined)
    t.equal(h.runs.length, 1, 'repeated open retains the live attempt')
    const closing = h.supervisor.close()
    t.equal(h.supervisor.isStopped, true, 'close disables retries immediately')
    t.equal(run.gate.isOpen, false, 'close stops command admission before returning')
    await Promise.all([closing, h.supervisor.close()])
    t.ok(children.every((child) => child.signalCode === 'SIGKILL'),
      'forced shutdown kills and awaits every child')
    t.ok(run.exitedAtCleanup, 'cleanup runs after all owners exit')
    t.ok(run.gateStoppedAtStop, 'Gate stops before the transport stop hook')
    t.ok(run.ownersAliveAtStop, 'transport stops before owners are killed')
    t.equal(run.stopped, 1, 'transport stop hook runs once')
    t.equal(run.cleaned, 1)
    t.equal(run.gateClosed, 0, 'forced shutdown is not coordinated Gate close')
    t.equal(run.requests.filter(({ message }) => message.type === 'close').length, 0)
    t.equal(h.closes, 1)
    t.equal(h.supervisor.gate, null)
    t.equal(h.errors.length, 0)
    const reopened = await h.supervisor.open().catch((err) => err)
    t.equal(reopened.code, Err.NODE_NOT_OPEN, 'shutdown is terminal')
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor graceful close keeps transports and owners alive until Gate closes', async (t) => {
  const held = []
  const h = harness({
    local(run, to, message, reply) {
      if (message.type !== 'close') { return }
      held.push(() => reply(to, { type: 'ack', cid: message.cid }))
      return true
    },
    stop(run) { t.equal(run.gateClosed, 1, 'Gate closes before the transport stops') },
  })
  try {
    await h.supervisor.open()
    const run = h.runs[0]
    let gateReentrant
    let supervisorReentrant
    run.gate.on('close', () => { gateReentrant = h.supervisor.close() })
    h.supervisor.on('close', () => { supervisorReentrant = h.supervisor.close(false) })
    const closing = h.supervisor.close(true)
    t.ok(h.supervisor.isStopped, 'graceful close disables retries immediately')
    t.notOk(run.gate.isOpen, 'graceful close stops command admission immediately')
    t.equal(h.supervisor.close(), closing, 'later forceful close shares the chosen operation')
    await until(() => held.length === 3, 'all owner close requests')
    t.equal(run.stopped, 0, 'transport remains available for owner replies')
    t.equal(run.cleaned, 0)
    t.ok([...run.children.values()].every((child) => !exited(child)),
      'owners are not killed while their close replies are pending')
    for (const reply of held) { reply() }
    await closing
    t.equal(gateReentrant, closing, 'Gate close listeners share the original close operation')
    t.equal(supervisorReentrant, closing, 'Supervisor close listeners share the original operation')
    t.equal(h.supervisor.close(true), closing, 'successful close remains cached after settlement')
    t.equal(run.gateClosed, 1)
    t.equal(run.stopped, 1)
    t.ok(run.ownersAliveAtStop, 'owners are killed only after the transport stop hook')
    t.ok([...run.children.values()].every((child) => child.signalCode === 'SIGKILL'))
    t.ok(run.exitedAtCleanup)
    t.equal(run.cleaned, 1)
    t.equal(h.closes, 1)
    t.equal(h.runs.length, 1)
    t.deepEqual(h.errors, [])
  } finally {
    for (const reply of held) { reply() }
    await h.supervisor.close().catch(() => {})
  }
  t.end()
})

test('Supervisor first forceful close cannot be upgraded by a later graceful close', async (t) => {
  const h = harness()
  try {
    await h.supervisor.open()
    const closing = h.supervisor.close(false)
    t.equal(h.supervisor.close(true), closing)
    await closing
    const run = h.runs[0]
    t.equal(run.requests.filter(({ message }) => message.type === 'close').length, 0)
    t.equal(run.gateClosed, 0)
    t.equal(run.stopped, 1)
    t.ok(run.exitedAtCleanup)
    t.equal(h.closes, 1)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor graceful close preserves owner errors and timeouts after forced cleanup', async (t) => {
  for (const fault of ['error', 'timeout']) {
    const cleanup = deferred()
    const reason = new Err.ErrorWithCode('database close failed', Err.SQLITE_ERROR, 10)
    reason.stack = 'original owner close trace'
    const h = harness({
      local(run, to, message, reply) {
        if (message.type !== 'close' || to !== 'apply') { return }
        if (fault === 'error') {
          reply(to, { type: 'err', cid: message.cid, error: wire.errorToWire(reason) })
        }
        return true
      },
      cleanup: () => cleanup.promise,
    })
    try {
      await h.supervisor.open()
      const run = h.runs[0]
      let settled = false
      const closing = h.supervisor.close(true)
      const result = closing.then(() => { settled = true }, (err) => { settled = true; return err })
      await until(() => run.cleaned === 1, `${fault}: forced cleanup started`)
      t.notOk(settled, `${fault}: close waits for host cleanup before rejecting`)
      t.ok([...run.children.values()].every(exited), `${fault}: every child is already reaped`)
      t.equal(run.stopped, 1)
      t.ok(run.exitedAtCleanup)
      cleanup.resolve()
      const error = await result
      t.equal(error?.code, fault === 'error' ? Err.SQLITE_ERROR : Err.LOCAL_TIMEOUT,
        `${fault}: graceful failure code is preserved`)
      if (fault === 'error') {
        t.equal(error.message, reason.message)
        t.equal(error.sqlCode, reason.sqlCode)
        t.equal(error.stack, reason.stack)
      } else { t.match(error.message, /apply close timeout/) }
      t.equal(h.supervisor.close(false), closing, `${fault}: failed close is cached`)
      t.equal(await h.supervisor.close(true).catch((err) => err), error)
      t.equal(run.requests.filter(({ message }) => message.type === 'close').length, 3,
        `${fault}: close requests are not retried`)
      t.equal(run.cleaned, 1)
      t.equal(run.gateClosed, 0)
      t.equal(h.closes, 0, `${fault}: failure cannot advertise successful close`)
      t.equal(h.runs.length, 1)
    } finally {
      cleanup.resolve()
      await h.supervisor.close().catch(() => {})
    }
  }
  t.end()
})

test('Supervisor graceful close cancels startup in factory, readiness, hello and open', async (t) => {
  for (const phase of ['factory', 'ready', 'hello', 'open']) {
    const waiting = deferred()
    const entered = deferred()
    const h = harness({
      before() {
        if (phase !== 'factory') { return }
        entered.resolve()
        return waiting.promise
      },
      ready() {
        if (phase !== 'ready') { return }
        entered.resolve()
        return waiting.promise
      },
      local(run, to, message) {
        if ((phase === 'hello' && to === 'apply' && message.type === 'hello') ||
            (phase === 'open' && to === 'procA' && message.type === 'open')) {
          entered.resolve()
          return true
        }
      },
    })
    try {
      const opening = h.supervisor.open().catch((err) => err)
      await entered.promise
      const closing = h.supervisor.close(true)
      waiting.resolve()
      await closing
      t.equal((await opening).code, Err.NODE_NOT_OPEN, `${phase}: initial open is cancelled`)
      const run = h.runs[0]
      const closed = run.requests.filter(({ message }) => message.type === 'close').map(({ to }) => to)
      t.deepEqual(closed.sort(), phase === 'hello' ? roles.slice(0, 2).sort()
        : phase === 'open' ? [...roles].sort() : [], `${phase}: only acknowledged owners close`)
      t.equal(run.stopped, 1)
      t.equal(run.cleaned, 1)
      t.ok(run.exitedAtCleanup)
      t.equal(h.opens.length, 0, `${phase}: late startup never publishes open`)
      t.equal(h.runs.length, 1)
      t.equal(h.closes, 1)
      t.deepEqual(h.errors, [])
      if (phase === 'factory') { t.equal(run.children, null, 'late factory launches no children') }
    } finally {
      waiting.resolve()
      await h.supervisor.close().catch(() => {})
    }
  }
  t.end()
})

test('Supervisor graceful close still reaps owners after transport failure or child exit', async (t) => {
  for (const fault of ['transport', 'exit']) {
    const requested = deferred()
    const h = harness({
      local(run, to, message) {
        if (to !== 'apply' || message.type !== 'close') { return }
        requested.resolve()
        return true
      },
    })
    try {
      await h.supervisor.open()
      const run = h.runs[0]
      const closing = h.supervisor.close(true).catch((err) => err)
      await requested.promise
      if (fault === 'transport') { run.transportFailed.reject(new Error('transport lost during close')) }
      else { run.children.get('apply').kill('SIGKILL') }
      const error = await closing
      t.equal(error?.code, Err.LOCAL_TIMEOUT, `${fault}: pending Gate close remains bounded`)
      t.ok([...run.children.values()].every(exited), `${fault}: every child is reaped`)
      t.equal(run.stopped, 1)
      t.equal(run.cleaned, 1)
      t.ok(run.exitedAtCleanup)
      t.equal(h.runs.length, 1, `${fault}: no restart during graceful close`)
      t.equal(h.closes, 0)
      t.equal(run.gateClosed, 0)
    } finally { await h.supervisor.close().catch(() => {}) }
  }
  t.end()
})

test('Supervisor graceful close releases real SQLite owners and reopens retained work', async (t) => {
  const directory = fs.mkdtempSync('/tmp/mf-supervisor-close-')
  const owner = new URL('./fixtures/supervisor-owner.js', import.meta.url)
  const ids = ['a', 'b', 'c']
  const databases = ids.flatMap((id) => Object.values(databasePaths(path.join(directory, id))))
  const sidecars = databases.flatMap((file) => [`${file}-wal`, `${file}-shm`])
  const supervisors = []
  const runs = []
  const errors = []
  let current = new Map()
  const values = (id) => {
    const db = new DatabaseSync(databasePaths(path.join(directory, id)).apply, { readOnly: true })
    try {
      if (!db.prepare("SELECT name FROM sqlite_schema WHERE name = 'items'").get()) { return [] }
      return db.prepare('SELECT value FROM items ORDER BY id').all()
        .map((row) => Buffer.from(row.value).toString())
    } finally { db.close() }
  }
  const open = async (firstEver = false) => {
    current = new Map(ids.map((id) => {
      const supervisor = new Supervisor(async () => {
        const base = path.join(directory, id)
        const local = new UdxRouter(roles, { directory })
        const run = { gate: null, children: null, cleaned: false, closed: false }
        local.on('error', (error) => errors.push(error))
        await local.open()
        const gate = new Gate(id, ids,
          (to, frame) => current.get(to)?.gate?.onReceive(frame),
          (to, frame) => local.send(to, frame), {
            tickInterval: 5, localTimeout: 3_000, applyTimeout: 3_000, firstEver,
          })
        gate.on('error', (error) => errors.push(error))
        gate.on('close', () => { run.closed = true })
        local.on('message', (role, frame) => gate.onReceive(frame, role))
        run.gate = gate
        runs.push(run)
        return {
          gate,
          children: Object.fromEntries(roles.map((role) => [role, {
            file: owner, args: [id, base, local.paths[role]],
          }])),
          ready: async (children) => { run.children = children; await local.ready() },
          failed: local.failed,
          stop: () => {
            run.closedAtStop = run.closed
            run.sidecarsAtStop = Object.values(databasePaths(base))
              .flatMap((file) => [`${file}-wal`, `${file}-shm`]).filter((file) => fs.existsSync(file))
            local.stop()
          },
          cleanup: async () => {
            run.exitedAtCleanup = [...run.children.values()].every(exited)
            await local.close()
            run.cleaned = true
          },
        }
      }, { restartDelay: 10, startupTimeout: 5_000 })
      supervisor.on('error', (error) => {
        errors.push(error)
        supervisor.close().catch(() => {})
      })
      supervisors.push(supervisor)
      return [id, supervisor]
    }))
    await Promise.all([...current.values()].map((supervisor) => supervisor.open()))
    return until(() => [...current.values()].map((supervisor) => supervisor.gate).find((gate) =>
      gate?.isOpen && gate.state === 'leader' && gate.commitTerm === gate.term),
    'real owner cluster leader', 10_000)
  }
  try {
    const first = await open(true)
    t.ok(sidecars.every((file) => fs.existsSync(file)), 'each live SQLite owner has WAL and SHM files')
    t.equal((await first.append(Buffer.from('retained')))[1], 'retained')
    await until(() => ids.every((id) => values(id).includes('retained')), 'retained work on every Apply')
    await Promise.all([...current.values()].map((supervisor) => supervisor.close(true)))
    t.ok(sidecars.every((file) => !fs.existsSync(file)), 'graceful owner close removes every WAL and SHM')
    t.ok(runs.every((run) => run.closedAtStop && run.sidecarsAtStop.length === 0),
      'databases close before local transports are stopped')
    t.ok(runs.every((run) => run.exitedAtCleanup && run.cleaned), 'cleanup follows every owner exit')
    t.ok(databases.every((file) => fs.existsSync(file)), 'database files are retained')
    t.deepEqual(values(first.id), ['retained'])
    const reopened = await open()
    t.equal((await reopened.append(Buffer.from('continued')))[1], 'continued')
    await until(() => ids.every((id) => values(id).includes('continued')), 'reopened work on every Apply')
    await Promise.all([...current.values()].map((supervisor) => supervisor.close(true)))
    t.ok(sidecars.every((file) => !fs.existsSync(file)), 'reopened owners also close their SQLite handles')
    for (const id of ids) {
      t.deepEqual(values(id), ['retained', 'continued'], `${id}: retained work survives reopening`)
      const calls = fs.readFileSync(`${path.join(directory, id)}.calls`, 'utf8').trim().split('\n')
      t.equal(calls.filter((seq) => seq === '0').length, 1, `${id}: reopening does not replay setup`)
    }
    t.equal(runs.length, 6, 'only the two explicitly created owner groups run')
    t.deepEqual(errors, [])
  } finally {
    await Promise.all(supervisors.map((supervisor) => supervisor.close().catch(() => {})))
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})

test('real startup database failures reach Gate over IPC before coordinated owner shutdown', async (t) => {
  const owner = new URL('./fixtures/supervisor-owner.js', import.meta.url)
  for (const fault of ['DB1', 'DB2']) {
    const directory = fs.mkdtempSync('/tmp/monsterft-startup-ipc-')
    const base = path.join(directory, 'a')
    const paths = databasePaths(base)
    if (fault === 'DB1') { fs.writeFileSync(paths.procA, 'unreadable database'); fs.writeFileSync(paths.procB, 'unreadable database') }
    let children
    let ownersAliveAtStop = false
    let cleaned = false
    let attempts = 0
    let callbacks = 0
    const errors = []
    const supervisor = new Supervisor(async () => {
      attempts += 1
      const local = new UdxRouter(roles, { directory })
      await local.open()
      let gate
      gate = new Gate('a', ['a', 'b', 'c'], () => {}, (to, frame) => {
        if (fault === 'DB2' && to === 'apply' && wire.decodeFrame(frame).type === 'open') {
          fs.writeFileSync(paths.apply, 'unreadable database')
        }
        return local.send(to, frame)
      }, {
        localTimeout: 3_000,
        firstEver: fault === 'DB2',
        beforeRepair(context) {
          callbacks += 1
          t.equal(context.reason.code, Err.REPAIR_CORRUPT, `${fault}: startup failure requests repair`)
          t.ok(cleaned && [...children.values()].every(exited), `${fault}: callback follows confirmed owner cleanup`)
          return false
        },
      })
      gate.on('error', (error) => errors.push(error))
      local.on('message', (role, frame) => gate.onReceive(frame, role))
      return {
        gate,
        children: Object.fromEntries(roles.map((role) => [role, {
          file: owner, args: ['a', base, local.paths[role]],
        }])),
        ready: async (owners) => { children = owners; await local.ready() },
        failed: local.failed,
        stop: () => {
          ownersAliveAtStop = [...children.values()].every((child) => !exited(child))
          local.stop()
        },
        cleanup: async () => { await local.close(); cleaned = true },
      }
    }, { restartDelay: 5, startupTimeout: 5_000 })
    supervisor.on('error', (error) => errors.push(error))
    try {
      const failure = await supervisor.open().catch((error) => error)
      t.equal(failure.code, Err.REPAIR_CORRUPT)
      t.ok(supervisor.isStopped)
      t.equal(callbacks, 1, `${fault}: unreadable startup enters repair directly`)
      t.equal(attempts, 1, 'the child exit does not turn repair into an ordinary restart')
      t.ok(ownersAliveAtStop,
        'owners remain alive until Supervisor starts coordinated cleanup')
      t.deepEqual(errors.map((error) => error.code), [Err.REPAIR_CORRUPT], 'Gate owns the startup failure diagnostic')
    } finally {
      await supervisor.close()
      fs.rmSync(directory, { recursive: true, force: true })
    }
  }
  t.end()
})

test('Supervisor reaps the old group before restarting after a child exits', async (t) => {
  let stoppedBeforeReport = false
  const h = harness({
    before(number) {
      if (number > 0) {
        const old = h.runs[number - 1]
        t.ok([...old.children.values()].every(exited), 'all previous children exited before setup')
        t.equal(old.cleaned, 1, 'transport cleanup finished before setup')
      }
    },
  })
  h.supervisor.on('error', () => {
    stoppedBeforeReport = h.supervisor.gate?.isOpen === false
    t.equal(h.supervisor.isStopped, false, 'ordinary child failure still permits restart')
  })
  try {
    await h.supervisor.open()
    const first = h.runs[0]
    first.children.get('procB').kill('SIGKILL')
    await until(() => h.opens.length === 2, 'replacement group startup')
    t.notEqual(h.supervisor.gate, first.gate, 'replacement gets a fresh Gate')
    t.ok([...first.children.values()].every(exited))
    t.ok(h.errors.some((err) => err.code === Err.SUPERVISOR_ERROR),
      'unexpected child exit is a Supervisor diagnostic')
    t.ok(stoppedBeforeReport, 'failure closes command admission before error listeners run')
    first.gate.emit('error', new Error('late error from old Gate'))
    await pause(20)
    t.equal(h.runs.length, 2, 'old Gate callbacks cannot stop a replacement')
    t.deepEqual(await h.supervisor.gate.append(Buffer.from('continued')), [1n, 'continued'])
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor restarts a fatal Gate without mirroring its diagnostic', async (t) => {
  const h = harness()
  try {
    await h.supervisor.open()
    const run = h.runs[0]
    run.gate.onReceive(Buffer.alloc(17), 'procA')
    await until(() => h.opens.length === 2, 'replacement after Gate fatal')
    t.equal(run.diagnostics.at(-1).code, Err.FRAME_CORRUPT)
    t.ok([...run.children.values()].every(exited))
    t.notOk(h.errors.some((err) => err.code === Err.FRAME_CORRUPT),
      'Gate remains the owner of the original fatal diagnostic')
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor force-stops an agreed NO_REPL fence and stays stopped when repair is disabled', async (t) => {
  const directory = fs.mkdtempSync('/tmp/monsterft-disabled-repair-')
  const h = harness({
    local(run, to, message, reply) {
      if (message.type === 'hello' && to !== 'apply') {
        reply(to, { type: 'ack', cid: message.cid, appendTimeout: 100, repair: {
          databasePath: path.join(directory, 'node'), repairPages: 0, repairTimeout: 0,
          rpcTimeout: 450, retryms: 150,
        } })
        return true
      }
      if (message.type !== 'append') { return }
      const outputs = [wire.encodePayload({
        to: 'gate', message: { type: 'fence', code: Err.REPAIR_NO_REPL },
      })]
      reply(to, { type: 'ack', cid: message.cid, tickCount: message.tickCount,
        outputs: completionOutputs(to, outputs) })
      return true
    },
  })
  try {
    await h.supervisor.open()
    const first = h.runs[0]
    const error = await first.gate.append(Buffer.from('cancelled replication')).catch((err) => err)
    t.equal(error.code, Err.REPAIR_NO_REPL)
    await until(() => h.supervisor.isStopped && first.cleaned === 1,
      'fenced owners cleaned up without replacement')
    for (const run of h.runs) {
      t.equal(run.diagnostics.at(-1).code, Err.REPAIR_NO_REPL)
      t.notOk(run.requests.some(({ message }) => message.type === 'close'),
        'automatic repair shutdown takes the forceful path without close RPCs')
      t.ok([...run.children.values()].every((child) => child.signalCode === 'SIGKILL'),
        'all child owners are killed before cleanup finishes')
      t.equal(run.stopped, 1)
      t.equal(run.cleaned, 1)
      t.ok(run.exitedAtCleanup)
    }
    t.equal(h.opens.length, 1)
    t.equal(h.runs.length, 1, 'disabled repair prohibits normal restart of fenced databases')
    t.deepEqual(h.errors, [], 'Gate owns the repair diagnostic')
  } finally {
    await h.supervisor.close()
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})

for (const brokenRole of roles) {
  test(`Supervisor asks beforeRepair after ${brokenRole} startup failure and owner cleanup`, async (t) => {
    const directory = fs.mkdtempSync('/tmp/monsterft-startup-repair-')
    let callbacks = 0
    const h = harness({
      gateOptions: {
        beforeRepair(context) {
          callbacks++
          const run = h.runs[0]
          t.equal(context.id, 'a')
          t.equal(context.reason.code, Err.REPAIR_CORRUPT)
          t.equal(run.cleaned, 1, 'transport cleanup precedes operator approval')
          t.ok([...run.children.values()].every(exited), 'every old owner has been reaped')
          return false
        },
      },
      local(run, to, message, reply) {
        if (message.type === 'hello' && to !== 'apply') {
          reply(to, { type: 'ack', cid: message.cid, appendTimeout: 100, repair: {
            databasePath: path.join(directory, 'node'), repairPages: 256, repairTimeout: 600_000,
            rpcTimeout: 450, retryms: 150,
          } })
          return true
        }
        if (message.type === 'open' && to === brokenRole) {
          reply(to, { type: 'err', cid: message.cid,
            message: 'database cannot open', code: Err.REPAIR_CORRUPT })
          return true
        }
      },
    })
    try {
      const failure = await h.supervisor.open().catch((err) => err)
      t.equal(failure.code, Err.REPAIR_CORRUPT)
      t.equal(callbacks, 1)
      t.equal(h.supervisor.isStopped, true, 'a veto leaves the node stopped')
      t.equal(h.runs.length, 1, 'unreadable startup does not loop through reconciliation')
      t.equal(h.opens.length, 0)
      t.notOk(h.runs[0].requests.some(({ message }) => message.type === 'capture'),
        'repair admission needs no readable DB1 or persisted fence')
    } finally {
      await h.supervisor.close()
      fs.rmSync(directory, { recursive: true, force: true })
    }
    t.end()
  })
}

test('Supervisor repairs on a fresh transport before launching replacement owners', async (t) => {
  const directory = fs.mkdtempSync('/tmp/monsterft-supervised-repair-')
  const repairing = deferred()
  let repairStarted = false
  let callbacks = 0
  const h = harness({
    gateOptions: { beforeRepair() { callbacks++; return true } },
    async repair(run, context) {
      repairStarted = true
      t.equal(run.number, 1)
      t.equal(run.children, null, 'the target is outside Raft with no replacement DB owners')
      t.ok([...h.runs[0].children.values()].every(exited))
      t.equal(h.runs[0].cleaned, 1)
      t.equal(context.databasePath, path.join(directory, 'node'))
      t.equal(context.repairPages, 256)
      t.ok(context.deadline > Date.now())
      await repairing.promise
    },
    local(run, to, message, reply) {
      if (message.type === 'hello' && to !== 'apply') {
        reply(to, { type: 'ack', cid: message.cid, appendTimeout: 100, repair: {
          databasePath: path.join(directory, 'node'), repairPages: 256, repairTimeout: 600_000,
          rpcTimeout: 450, retryms: 150,
        } })
        return true
      }
      if (run.number === 0 && message.type === 'open' && to === 'procB') {
        reply(to, { type: 'err', cid: message.cid,
          message: 'DB1 cannot open', code: Err.REPAIR_CORRUPT })
        return true
      }
    },
  })
  try {
    const opening = h.supervisor.open()
    await until(() => repairStarted, 'repair-only transport startup')
    t.equal(h.runs[1].requests.length, 0, 'repair mode has not started local database opening')
    repairing.resolve()
    await opening
    t.equal(callbacks, 1)
    t.equal(h.runs.length, 2)
    t.equal(h.opens.length, 1, 'normal operation starts only after durable activation')
    t.ok(h.runs[1].children)
    t.ok(h.supervisor.gate.isOpen)
  } finally {
    repairing.resolve()
    await h.supervisor.close()
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})

test('Supervisor awaits retired target work before transport cleanup', async (t) => {
  const directory = fs.mkdtempSync('/tmp/monsterft-retired-repair-')
  const retired = deferred()
  let repairing = false
  const h = harness({
    async repair() { repairing = true; await retired.promise },
    local(run, to, message, reply) {
      if (message.type === 'hello' && to !== 'apply') {
        reply(to, { type: 'ack', cid: message.cid, appendTimeout: 100, repair: {
          databasePath: path.join(directory, 'node'), repairPages: 256, repairTimeout: 600_000,
          rpcTimeout: 450, retryms: 150,
        } })
        return true
      }
      if (run.number === 0 && message.type === 'open' && to === 'apply') {
        reply(to, { type: 'err', cid: message.cid,
          message: 'DB2 cannot open', code: Err.REPAIR_CORRUPT })
        return true
      }
    },
  })
  try {
    const opening = h.supervisor.open().catch((error) => error)
    await until(() => repairing, 'repair target startup')
    const target = h.runs[1]
    const closing = h.supervisor.close()
    await pause(10)
    t.equal(target.stopped, 1, 'transport stops while cancelled work unwinds')
    t.equal(target.cleaned, 0, 'cleanup cannot race an outstanding maintenance reader')
    t.equal(target.children, null, 'no normal owner was launched')
    retired.resolve()
    await closing
    t.equal(target.cleaned, 1)
    t.equal((await opening).code, Err.NODE_NOT_OPEN)
    t.equal(h.runs.length, 2, 'retired installation cannot start another owner group')
  } finally {
    retired.resolve()
    await h.supervisor.close()
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})

test('a corrupt remote frame does not restart Supervisor or reap healthy owners', async (t) => {
  const h = harness()
  try {
    await h.supervisor.open()
    const run = h.runs[0]
    const warnings = []
    run.gate.on('warn', (error) => warnings.push(error))
    run.gate.onReceive(Buffer.alloc(17))
    t.equal(warnings.length, 1)
    t.equal(warnings[0].code, Err.FRAME_CORRUPT)
    t.equal(warnings[0].message, 'cluster frame: frame checksum differs')
    t.deepEqual(await run.gate.append(Buffer.from('continued')), [1n, 'continued'])
    await pause(20)
    t.equal(h.supervisor.gate, run.gate, 'the same Gate continues serving commands')
    t.equal(h.runs.length, 1, 'no replacement is started')
    t.ok([...run.children.values()].every((child) => !exited(child)), 'all original owners remain alive')
    t.equal(run.stopped, 0)
    t.equal(run.cleaned, 0)
    t.notOk(run.requests.some(({ message }) => message.type === 'cluster_message'), 'corrupt input is not fanned out')
    t.deepEqual(run.diagnostics, [])
    t.deepEqual(h.errors, [])
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor replaces a failed transport without mirroring its diagnostic or replaying commands', async (t) => {
  const h = harness({
    local(run, to, message) { return run.number === 0 && message.type === 'append' },
  })
  try {
    await h.supervisor.open()
    const first = h.runs[0]
    const pending = first.gate.append(Buffer.from('uncertain')).catch((err) => err)
    await until(() => first.requests.some(({ message }) => message.type === 'append'),
      'command awaiting transport progress')
    first.transportFailed.reject(new Error('host transport failed'))
    t.equal((await pending).code, Err.NODE_NOT_OPEN)
    await until(() => h.opens.length === 2, 'replacement after transport failure')
    t.ok([...first.children.values()].every(exited), 'old owners have all exited')
    t.ok(first.gateStoppedAtStop, 'Gate stops before transport cancellation')
    t.ok(first.ownersAliveAtStop, 'transport cancellation precedes child termination')
    t.equal(first.stopped, 1)
    t.equal(first.cleaned, 1)
    t.ok(first.exitedAtCleanup)
    t.deepEqual(h.errors, [], 'the transport owns its diagnostic')
    t.notOk(h.runs[1].requests.some(({ message }) => message.type === 'append'),
      'transport restart does not replay the pending command')
    t.deepEqual(await h.supervisor.gate.append(Buffer.from('continued')), [1n, 'continued'])
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor observes transport failure throughout startup and ignores late readiness', async (t) => {
  for (const phase of ['ready', 'hello']) {
    const waiting = deferred()
    const h = harness({
      ready(run) {
        if (phase !== 'ready' || run.number !== 0) { return }
        run.transportFailed.reject(new Error('transport failed before readiness'))
        return waiting.promise
      },
      local(run, to, message) {
        if (phase !== 'hello' || run.number !== 0 || message.type !== 'hello') { return }
        run.transportFailed.reject(new Error('transport failed while opening Gate'))
        return true
      },
    })
    try {
      await h.supervisor.open()
      const first = h.runs[0]
      t.equal(h.runs.length, 2, `${phase}: failed transport is replaced`)
      t.equal(h.opens.length, 1)
      if (phase === 'ready') { t.equal(first.requests.length, 0, 'failed readiness cannot start Gate') }
      else { t.ok(first.requests.some(({ message }) => message.type === 'hello')) }
      t.equal(first.stopped, 1)
      t.ok(first.exitedAtCleanup)
      t.deepEqual(h.errors, [], 'startup transport diagnostic is not forwarded')
      t.deepEqual(first.diagnostics, [], 'stopping Gate does not invent another diagnostic')
      waiting.resolve()
      await pause(20)
      if (phase === 'ready') {
        t.equal(first.requests.length, 0, 'late readiness cannot start an obsolete Gate')
      }
      t.equal(h.runs.length, 2)
    } finally { await h.supervisor.close() }
  }
  t.end()
})

test('Supervisor ignores obsolete failure promises and cancellation diagnostics', async (t) => {
  const h = harness({
    stop(run) {
      if (run.number > 0) { run.transportFailed.reject(new Error('intentional transport cancellation')) }
    },
  })
  try {
    await h.supervisor.open()
    const first = h.runs[0]
    first.children.get('procA').kill('SIGKILL')
    await until(() => h.opens.length === 2, 'replacement before old failure promise rejects')
    const errorCount = h.errors.length
    first.transportFailed.reject(new Error('obsolete transport failed'))
    await pause(20)
    t.equal(h.runs.length, 2)
    t.ok(h.supervisor.gate.isOpen)
    t.equal(h.errors.length, errorCount, 'superseded failure causes no diagnostic')
    await h.supervisor.close()
    t.equal(h.errors.length, errorCount, 'shutdown failure promise cannot restart or report')
    t.equal(h.runs[1].stopped, 1)
    t.equal(h.closes, 1)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor stop hook failure still reaps owners and cleans up without replacement', async (t) => {
  const failure = new Error('transport cancellation failed')
  const h = harness({ stop() { throw failure } })
  try {
    await h.supervisor.open()
    const first = h.runs[0]
    first.transportFailed.reject(new Error('transport stopped working'))
    await until(() => h.supervisor.isStopped, 'stop hook failure terminates supervision')
    const result = await h.supervisor.close().catch((err) => err)
    t.equal(result.message, failure.message)
    t.equal(result.stack, failure.stack)
    t.equal(result.code, Err.SUPERVISOR_ERROR)
    t.ok([...first.children.values()].every(exited), 'throwing stop cannot leave children running')
    t.ok(first.exitedAtCleanup, 'cleanup still follows owner exit')
    t.equal(first.cleaned, 1, 'cleanup runs despite stop hook failure')
    t.equal(first.stopped, 1)
    t.equal(h.closes, 0, 'failed cancellation cannot advertise successful cleanup')
    t.equal(await h.supervisor.close().catch((err) => err), result,
      'later close retains the original failure')
    await pause(20)
    t.equal(h.runs.length, 1, 'failed stop prevents replacement')
    t.equal(h.errors.length, 1)
    t.equal(h.errors[0], result)
  } finally { await h.supervisor.close().catch(() => {}) }
  t.end()
})

test('Gate listener failures restart its group while Supervisor diagnostics remain nonterminal', async (t) => {
  const h = harness({
    local(run, to, message, reply) {
      if (run.number !== 0 || message.type !== 'append') { return false }
      const outputs = [wire.encodePayload({
        to: 'gate', message: { type: 'change', status: {
          state: 'leader', leader: 'a', term: 1n, seq: 1n,
          commitSeq: 1n, commitTerm: 1n, followers: ['b', 'c'],
        } },
      }), wire.encodePayload({
        to: 'gate', message: {
          type: 'ack', clientId: message.clientId, cmdSeq: 1n, results: [[0, 'must not escape']],
        },
      })]
      reply(to, {
        type: 'ack', cid: message.cid, tickCount: message.tickCount,
        outputs: completionOutputs(to, outputs),
      })
      return true
    },
  })
  const supervisorFailure = new Error('Supervisor listener failed')
  h.supervisor.once('open', () => { throw supervisorFailure })
  try {
    await h.supervisor.open()
    const original = h.runs[0]
    t.equal(h.errors[0].message, supervisorFailure.message)
    t.ok(original.gate.isOpen, 'Supervisor listener diagnostic does not stop Gate')
    t.equal(h.runs.length, 1)
    const gateFailure = new Error('Gate listener failed')
    let stoppedBeforeError = false
    original.gate.on('error', () => { stoppedBeforeError = !original.gate.isOpen })
    original.gate.once('change', () => { throw gateFailure })
    const failure = await original.gate.append(Buffer.from('stopped')).catch((err) => err)
    t.equal(failure.message, gateFailure.message, 'queued success cannot escape after listener failure')
    t.equal(failure.stack, gateFailure.stack)
    t.ok(stoppedBeforeError)
    await until(() => h.opens.length === 2, 'replacement after Gate listener failed')
    t.ok([...original.children.values()].every(exited))
    t.equal(h.errors.length, 1, 'Gate retains its diagnostic without Supervisor forwarding')
    t.deepEqual(await h.supervisor.gate.append(Buffer.from('continued')), [1n, 'continued'])
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor retries a failed factory and startup failure until first success', async (t) => {
  let factories = 0
  const h = harness({
    before() {
      factories += 1
      if (factories === 1) { throw new Error('setup unavailable') }
    },
    ready(run) {
      if (run.number === 0) { throw new Error('transport unavailable') }
    },
  })
  try {
    const first = h.supervisor.open()
    const second = h.supervisor.open()
    await Promise.all([first, second])
    t.equal(factories, 3)
    t.equal(h.runs.length, 2)
    t.equal(h.opens.length, 1, 'failed attempts never publish open')
    t.equal(h.runs[0].cleaned, 1)
    t.ok(h.runs[0].exitedAtCleanup)
    t.ok(h.errors.length >= 2)
    t.ok(h.errors.every((error) => error.code === Err.SUPERVISOR_ERROR))
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor startup deadline covers readiness and Gate opening', async (t) => {
  for (const phase of ['ready', 'hello']) {
    const waiting = deferred()
    const h = harness({
      opts: { startupTimeout: 40 },
      ready(run) {
        if (phase === 'ready' && run.number === 0) { return waiting.promise }
      },
      local(run, to, message) {
        return phase === 'hello' && run.number === 0 && message.type === 'hello'
      },
    })
    try {
      await h.supervisor.open()
      t.equal(h.runs.length, 2, `${phase}: second attempt opens`)
      t.equal(h.opens.length, 1)
      t.ok(h.runs[0].exitedAtCleanup)
      t.ok(h.errors.some((err) =>
        err.code === Err.SUPERVISOR_ERROR && /timeout/i.test(err.message)))
      t.equal(h.runs[0].requests.filter(({ message }) => message.type === 'close').length, 0)
      const errors = h.errors.length
      waiting.resolve()
      await pause(10)
      t.equal(h.errors.length, errors, 'late readiness cannot fail a replacement')
      t.equal(h.runs.length, 2)
      if (phase === 'ready') {
        t.equal(h.runs[0].requests.length, 0, 'late readiness cannot open the old Gate')
      }
    } finally { await h.supervisor.close() }
  }
  t.end()
})

test('Supervisor handles synchronous spawn failure and child exit during startup', async (t) => {
  for (const failure of ['spawn', 'exit']) {
    const h = harness({
      child(run, role) {
        if (run.number !== 0 || role !== 'procB') { return }
        return failure === 'spawn'
          ? { file: '\0' }
          : { file: idle, args: ['exit', '7'] }
      },
      ready(run) {
        if (run.number === 0) { return new Promise(() => {}) }
      },
    })
    try {
      await h.supervisor.open()
      t.equal(h.runs.length, 2, `${failure}: failed startup is replaced`)
      t.equal(h.opens.length, 1)
      t.equal(h.runs[0].cleaned, 1)
      t.ok(h.errors.some((err) => err.code === Err.SUPERVISOR_ERROR))
      if (failure === 'exit') {
        t.equal(h.runs[0].children.get('procB').exitCode, 7)
        t.ok([...h.runs[0].children.values()].every(exited))
      }
    } finally { await h.supervisor.close() }
  }
  t.end()
})

test('Supervisor cancels pending readiness and ignores its eventual rejection', async (t) => {
  const waiting = deferred()
  const h = harness({ ready: () => waiting.promise })
  try {
    const opening = h.supervisor.open().catch((err) => err)
    await until(() => h.runs[0]?.children, 'children launched')
    await h.supervisor.close()
    t.equal((await opening).code, Err.NODE_NOT_OPEN)
    t.ok(h.runs[0].exitedAtCleanup)
    waiting.reject(new Error('obsolete ready failed'))
    await pause(20)
    t.equal(h.runs.length, 1)
    t.equal(h.errors.length, 0, 'late readiness cannot add a diagnostic or retry')
    t.equal(h.closes, 1)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor closes a factory result that arrives after shutdown was requested', async (t) => {
  const waiting = deferred()
  const h = harness({ before: () => waiting.promise })
  const opening = h.supervisor.open().catch((err) => err)
  await pause(5)
  const closing = h.supervisor.close()
  waiting.resolve()
  try {
    await closing
    t.equal((await opening).code, Err.NODE_NOT_OPEN)
    t.equal(h.opens.length, 0)
    t.equal(h.runs[0].cleaned, 1, 'late factory transport is disposed of')
    t.equal(h.runs[0].children, null, 'late factory does not launch children')
    t.equal(h.runs[0].gate.isOpen, false)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor close cancels restart delay and does not replace failed owners', async (t) => {
  const h = harness({ opts: { restartDelay: 200 } })
  try {
    await h.supervisor.open()
    h.runs[0].children.get('apply').kill('SIGKILL')
    await until(() => h.runs[0].cleaned === 1, 'old group cleanup')
    t.equal(h.supervisor.gate, null)
    t.equal(h.supervisor.isStopped, false, 'waiting to restart is not permanently stopped')
    await h.supervisor.close()
    await pause(220)
    t.equal(h.runs.length, 1)
    t.equal(h.closes, 1)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor cleanup failure prevents replacement and is never retried', async (t) => {
  const failure = new Error('transport cleanup failed')
  const h = harness({
    cleanup() { throw failure },
  })
  let diagnostic
  let closing
  h.supervisor.on('error', (err) => {
    if (err.message !== failure.message) { return }
    diagnostic = err
    t.equal(h.supervisor.isStopped, true, 'terminal state precedes cleanup diagnostic')
    closing = h.supervisor.close()
    closing.catch(() => {})
  })
  try {
    await h.supervisor.open()
    h.runs[0].children.get('procB').kill('SIGKILL')
    await until(() => h.runs[0].cleaned > 0, 'failing transport cleanup')
    await pause(30)
    t.equal(h.runs.length, 1, 'failed cleanup prohibits automatic replacement')
    t.ok([...h.runs[0].children.values()].every(exited))
    t.equal(h.supervisor.close(), closing, 'reentrant close shares the cached operation')
    const error = await closing.catch((err) => err)
    t.equal(error, diagnostic, 'close retains the terminal cleanup diagnostic')
    t.equal(error.code, Err.SUPERVISOR_ERROR)
    t.match(error.message, /transport cleanup failed/)
    t.equal(h.closes, 0, 'failed cleanup cannot advertise successful close')
    t.equal(await h.supervisor.close().catch((err) => err), error,
      'later close returns the same failure')
    t.equal(h.runs[0].cleaned, 1, 'cleanup is attempted only once')
    t.equal(h.runs.length, 1)
  } finally { await h.supervisor.close().catch(() => {}) }
  t.end()
})

test('Supervisor rejects initial open if failed startup cannot clean up', async (t) => {
  const h = harness({
    ready() { throw new Error('readiness failed') },
    cleanup() { throw new Error('cannot remove transport') },
  })
  try {
    const failure = await h.supervisor.open().catch((err) => err)
    t.equal(failure.code, Err.SUPERVISOR_ERROR)
    t.match(failure.message, /cannot remove transport/)
    t.equal(h.runs.length, 1)
    t.equal(h.opens.length, 0)
    t.ok(h.runs[0].exitedAtCleanup)
    t.equal(h.supervisor.isStopped, true)
    t.equal(await h.supervisor.close().catch((err) => err), failure)
    t.equal(h.runs[0].cleaned, 1, 'close cannot repeat failed startup cleanup')
    t.equal(h.runs.length, 1)
    t.equal(h.closes, 0)
  } finally { await h.supervisor.close().catch(() => {}) }
  t.end()
})

test('Supervisor caches explicit close failure while supervision also awaits cleanup', async (t) => {
  const cleanup = deferred()
  const failure = new Error('delayed cleanup failure')
  const h = harness({ cleanup: () => cleanup.promise })
  let diagnostic
  h.supervisor.on('error', (err) => {
    diagnostic = err
    t.equal(h.supervisor.isStopped, true, 'cleanup error observes permanent shutdown')
  })
  try {
    await h.supervisor.open()
    const closing = h.supervisor.close()
    closing.catch(() => {})
    t.equal(h.supervisor.close(), closing)
    await until(() => h.runs[0].cleaned === 1, 'transport cleanup started')
    t.ok(h.runs[0].exitedAtCleanup)
    t.equal(h.supervisor.isStopped, true, 'stopped does not claim cleanup succeeded')
    cleanup.reject(failure)
    const error = await closing.catch((err) => err)
    await until(() => diagnostic !== undefined, 'terminal cleanup diagnostic')
    t.equal(error, diagnostic)
    t.equal(error.stack, failure.stack)
    t.equal(await h.supervisor.close().catch((err) => err), error)
    t.equal(h.runs[0].cleaned, 1)
    t.equal(h.closes, 0)
  } finally {
    cleanup.resolve()
    await h.supervisor.close().catch(() => {})
  }
  t.end()
})

test('Supervisor never retries failed owner termination or replaces an unconfirmed owner', async (t) => {
  const h = harness()
  const failure = new Error('cannot kill owner')
  let owner
  let kill
  let attempts = 0
  try {
    await h.supervisor.open()
    const run = h.runs[0]
    owner = run.children.get('procA')
    kill = owner.kill.bind(owner)
    owner.kill = () => { attempts += 1; throw failure }
    run.children.get('procB').kill('SIGKILL')
    await until(() => h.supervisor.isStopped, 'terminal owner cleanup failure')
    t.notOk(exited(owner), 'failed termination leaves ownership unconfirmed')
    t.ok([...run.children.values()].filter((child) => child !== owner).every(exited),
      'remaining children are killed and reaped before failure returns')
    const error = await h.supervisor.close().catch((err) => err)
    t.equal(error.code, Err.SUPERVISOR_ERROR)
    t.equal(error.stack, failure.stack)
    t.equal(await h.supervisor.close().catch((err) => err), error)
    t.equal(attempts, 1, 'explicit close cannot retry failed termination')
    t.equal(run.cleaned, 0, 'transport cleanup cannot run before every owner exits')
    t.equal(h.closes, 0)
    await pause(20)
    t.equal(h.runs.length, 1, 'no replacement can open databases still owned by a child')
  } finally {
    if (owner && !exited(owner)) {
      const done = new Promise((resolve) => owner.once('exit', resolve))
      kill('SIGKILL')
      await done
    }
    await h.supervisor.close().catch(() => {})
  }
  t.end()
})

test('Supervisor explicit drain coordinates Gate close before reaping children', async (t) => {
  const h = harness()
  try {
    await h.supervisor.open()
    const run = h.runs[0]
    const draining = h.supervisor.drainCmd()
    t.equal(h.supervisor.isStopped, true, 'drain disables retries before cleanup')
    const append = run.gate.append(Buffer.from('too late')).catch((err) => err)
    const batch = run.gate.appendBatch([Buffer.from('too late')]).catch((err) => err)
    t.equal((await append).code, Err.DRAINING, 'drain closes single-command admission immediately')
    t.equal((await batch).code, Err.DRAINING, 'drain closes batch admission immediately')
    await draining
    t.notOk(run.requests.some(({ message }) => message.type === 'append'),
      'neither command reaches the local owners')
    t.equal(run.requests.filter(({ message }) => message.type === 'drain').length, 2)
    t.equal(run.requests.filter(({ message }) => message.type === 'close').length, 3)
    t.equal(run.gateClosed, 1)
    t.ok(run.exitedAtCleanup)
    t.equal(h.closes, 1)
    t.equal(h.runs.length, 1)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor draining from an open listener rejects appends from later listeners', async (t) => {
  const h = harness()
  let draining
  let append
  h.supervisor.on('open', () => { draining = h.supervisor.drainCmd() })
  h.supervisor.on('open', (gate) => {
    append = gate.append(Buffer.from('listener command')).catch((err) => err)
  })
  try {
    await h.supervisor.open()
    t.equal((await append).code, Err.DRAINING,
      'a later listener sees draining in the same event emission')
    await draining
    t.notOk(h.runs[0].requests.some(({ message }) => message.type === 'append'))
    t.equal(h.runs[0].requests.filter(({ message }) => message.type === 'drain').length, 2)
    t.equal(h.closes, 1)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor retains a drain failure after forced cleanup and does not replay commands', async (t) => {
  const h = harness({
    local(run, to, message, reply) {
      if (message.type !== 'drain') { return false }
      const output = wire.encodePayload({
        to: 'gate', message: {
          type: 'err', clientId: message.clientId,
          error: { msg: 'cannot drain', code: Err.NOT_LEADER, stack: 'original drain trace' },
        },
      })
      reply(to, {
        type: 'ack', cid: message.cid, tickCount: message.tickCount,
        outputs: completionOutputs(to, [output]),
      })
      return true
    },
  })
  try {
    await h.supervisor.open()
    const run = h.runs[0]
    const failure = await h.supervisor.drainCmd().catch((err) => err)
    t.equal(failure.code, Err.NOT_LEADER)
    t.equal(failure.message, 'cannot drain')
    t.equal(failure.stack, 'original drain trace')
    t.ok(run.exitedAtCleanup)
    t.equal(h.runs.length, 1)
    t.equal(run.requests.filter(({ message }) => message.type === 'close').length, 0)
  } finally { await h.supervisor.close() }

  const pending = harness({
    local(run, to, message) { return run.number === 0 && message.type === 'append' },
  })
  try {
    await pending.supervisor.open()
    const run = pending.runs[0]
    const result = run.gate.append(Buffer.from('uncertain')).catch((err) => err)
    await until(() => run.requests.some(({ message }) => message.type === 'append'), 'pending command')
    run.children.get('apply').kill('SIGKILL')
    t.equal((await result).code, Err.NODE_NOT_OPEN)
    await until(() => pending.opens.length === 2, 'replacement after pending command')
    t.notOk(pending.runs[1].requests.some(({ message }) => message.type === 'append'),
      'Supervisor cannot replay a caller command onto its replacement')
  } finally { await pending.supervisor.close() }
  t.end()
})

test('Supervisor retries invalid setup, handles drain/close ordering, avoids duplicate diagnostics, and restarts on direct Gate stop', async (t) => {
  // 1. Invalid setup (null / missing gate) retries cleanly without crashing _loop.
  let attempts = 0
  const errors = []
  const h1 = harness()
  const invalid = new Supervisor(async () => {
    attempts += 1
    if (attempts === 1) { return null }
    return h1.supervisor._setup()
  }, { restartDelay: 5, startupTimeout: 1_000 })
  invalid.on('error', (err) => errors.push(err))
  try {
    await invalid.open()
    t.equal(attempts, 2, 'invalid setup retries cleanly')
    t.equal(errors.length, 1)
    t.equal(errors[0].code, Err.SUPERVISOR_ERROR)
  } finally {
    await invalid.close()
    await h1.supervisor.close()
  }

  // 2. close(true) waits for pending drainCmd(), while close(false) preempts it.
  {
    const held = []
    const h = harness({
      local(run, to, message, reply) {
        if (message.type !== 'drain') { return false }
        held.push(() => {
          const out = wire.encodePayload({
            to: 'gate', message: { type: 'ack', clientId: message.clientId },
          })
          reply(to, {
            type: 'ack', cid: message.cid, tickCount: message.tickCount,
            outputs: completionOutputs(to, [out]),
          })
        })
        return true
      },
    })
    try {
      await h.supervisor.open()
      const run = h.runs[0]
      const draining = h.supervisor.drainCmd()
      await until(() => held.length === 2, 'drain in flight')
      const graceful = h.supervisor.close(true)
      await pause(15)
      t.equal(run.cleaned, 0, 'close(true) waits for pending drain')
      t.ok([...run.children.values()].every((child) => !exited(child)))
      for (const reply of held) { reply() }
      await Promise.all([draining, graceful])
      t.equal(run.gateClosed, 1)
      t.equal(run.cleaned, 1)
      t.equal(h.closes, 1)
      t.deepEqual(h.errors, [])
    } finally { await h.supervisor.close() }
  }
  {
    const held = []
    const h = harness({
      local(run, to, message) {
        if (message.type !== 'drain') { return false }
        held.push(to)
        return true
      },
    })
    try {
      await h.supervisor.open()
      const run = h.runs[0]
      const draining = h.supervisor.drainCmd().catch((err) => err)
      await until(() => held.length === 2, 'drain in flight for forced preempt')
      await h.supervisor.close(false)
      t.equal((await draining).code, Err.NODE_NOT_OPEN, 'close(false) preempts pending drain')
      t.equal(run.cleaned, 1)
      t.equal(h.closes, 1)
      t.deepEqual(h.errors, [])
    } finally { await h.supervisor.close() }
  }

  // 3. Failed drain + failed cleanup emits cleanup error only once, and close(true) owner error is not emitted.
  {
    const h = harness({
      local(run, to, message, reply) {
        if (message.type !== 'drain') { return false }
        const out = wire.encodePayload({
          to: 'gate', message: {
            type: 'err', clientId: message.clientId,
            error: { msg: 'cannot drain', code: Err.NOT_LEADER },
          },
        })
        reply(to, {
          type: 'ack', cid: message.cid, tickCount: message.tickCount,
          outputs: completionOutputs(to, [out]),
        })
        return true
      },
      cleanup() { throw new Error('cleanup failed after drain') },
    })
    try {
      await h.supervisor.open()
      const err = await h.supervisor.drainCmd().catch((e) => e)
      t.equal(err.code, Err.NOT_LEADER)
      await pause(10)
      t.equal(h.errors.length, 1, 'cleanup failure after failed drain is emitted once')
      t.match(h.errors[0].message, /cleanup failed after drain/)
    } finally { await h.supervisor.close().catch(() => {}) }
  }
  {
    const h = harness({
      local(run, to, message, reply) {
        if (message.type !== 'close' || to !== 'apply') { return false }
        reply(to, {
          type: 'err', cid: message.cid,
          error: wire.errorToWire(new Err.ErrorWithCode('owner close error', Err.SQLITE_ERROR, 10)),
        })
        return true
      },
    })
    try {
      await h.supervisor.open()
      const err = await h.supervisor.close(true).catch((e) => e)
      t.equal(err.code, Err.SQLITE_ERROR)
      t.deepEqual(h.errors, [], 'graceful Gate close failure is not emitted as Supervisor diagnostic')
    } finally { await h.supervisor.close().catch(() => {}) }
  }

  // 4. Direct gate.stop() restarts the supervised group.
  {
    const h = harness()
    try {
      await h.supervisor.open()
      const first = h.runs[0]
      first.gate.stop()
      await until(() => h.opens.length === 2, 'replacement after direct Gate stop')
      t.ok([...first.children.values()].every(exited))
      t.equal(first.cleaned, 1)
      t.deepEqual(h.errors, [])
    } finally { await h.supervisor.close() }
  }
  t.end()
})

test('Supervisor retries single-Proc runtime REPAIR_CORRUPT locally once before escalating to online repair', async (t) => {
  const directory = fs.mkdtempSync('/tmp/monsterft-supervisor-local-corrupt-')
  try {
    // 1. One transient single-Proc runtime REPAIR_CORRUPT heals via local restart with 0 beforeRepair calls.
    {
      const base = path.join(directory, 'local')
      const paths = databasePaths(base)
      const repairSettings = {
        databasePath: base,
        repairPages: 4, repairTimeout: 5_000, rpcTimeout: 450, retryms: 50,
      }
      let injected = false
      let callbacks = 0
      const h = harness({
        gateOptions: { tickInterval: 10, beforeRepair() { callbacks += 1; return false } },
        local(run, to, message, reply) {
          if (message.type === 'hello' && to !== 'apply') {
            reply(to, { type: 'ack', cid: message.cid, appendTimeout: 1_500, repair: repairSettings })
            return true
          }
          if (message.type === 'open') {
            fs.writeFileSync(paths[to], 'created')
            return false
          }
          if (injected || run.number !== 0 || to !== 'procB' || message.type !== 'tick') { return false }
          injected = true
          reply(to, {
            type: 'err', cid: message.cid,
            error: wire.errorToWire(new Err.ErrorWithCode('single DB1 corrupt', Err.REPAIR_CORRUPT, 11)),
          })
          return true
        },
      })
      try {
        await h.supervisor.open()
        await until(() => h.opens.length === 2, 'local restart after single-Proc runtime REPAIR_CORRUPT')
        t.equal(callbacks, 0, 'single-Proc runtime REPAIR_CORRUPT tries local restart before online repair')
      } finally { await h.supervisor.close() }
    }

    // 2. Repeated runtime Proc REPAIR_CORRUPT at the same (term, commitSeq) escalates to beforeRepair.
    {
      const base = path.join(directory, 'escalate')
      const paths = databasePaths(base)
      const repairSettings = {
        databasePath: base,
        repairPages: 4, repairTimeout: 5_000, rpcTimeout: 450, retryms: 50,
      }
      let callbacks = 0
      const h = harness({
        gateOptions: { tickInterval: 10, beforeRepair() { callbacks += 1; return false } },
        local(run, to, message, reply) {
          if (message.type === 'hello' && to !== 'apply') {
            reply(to, { type: 'ack', cid: message.cid, appendTimeout: 1_500, repair: repairSettings })
            return true
          }
          if (message.type === 'open') {
            fs.writeFileSync(paths[to], 'created')
            return false
          }
          if (to !== 'procB' || message.type !== 'tick') { return false }
          reply(to, {
            type: 'err', cid: message.cid,
            error: wire.errorToWire(new Err.ErrorWithCode('persistent corrupt', Err.REPAIR_CORRUPT, 11)),
          })
          return true
        },
      })
      try {
        await h.supervisor.open()
        await until(() => h.supervisor.isStopped, 'escalation to beforeRepair on repeated runtime REPAIR_CORRUPT')
        t.equal(h.runs.length, 2, 'one local restart attempted before escalating')
        t.equal(callbacks, 1, 'second runtime REPAIR_CORRUPT at same (term, commitSeq) escalates to online repair')
      } finally { await h.supervisor.close() }
    }
  } finally { fs.rmSync(directory, { recursive: true, force: true }) }
  t.end()
})

test('Supervisor drains late REPAIR_CORRUPT frame when child exit beats IPC', async (t) => {
  const repairSettings = {
    databasePath: '/tmp/monsterft-supervisor-late-corrupt',
    repairPages: 4, repairTimeout: 5_000, rpcTimeout: 450, retryms: 50,
  }
  let callbacks = 0
  let delivered = false
  const h = harness({
    gateOptions: { tickInterval: 10, beforeRepair() { callbacks += 1; return false } },
    local(run, to, message, reply) {
      if (message.type === 'hello' && to !== 'apply') {
        reply(to, { type: 'ack', cid: message.cid, appendTimeout: 1_500, repair: repairSettings })
        return true
      }
      if (to === 'procB' && message.type === 'open') {
        // Simulate SIGCHLD arriving BEFORE the child's REPAIR_CORRUPT frame reaches Gate.
        run.children.get('procB').kill('SIGKILL')
        setTimeout(() => {
          delivered = true
          reply(to, {
            type: 'err', cid: message.cid,
            error: wire.errorToWire(new Err.ErrorWithCode('late startup corrupt', Err.REPAIR_CORRUPT, 11)),
          })
        }, 5)
        return true
      }
      return false
    },
  })
  try {
    const err = await h.supervisor.open().catch((e) => e)
    t.ok(delivered, 'late REPAIR_CORRUPT frame was drained before transport teardown')
    t.equal(callbacks, 1, 'Supervisor invoked beforeRepair instead of infinite restart loop')
    t.ok(h.supervisor.isStopped)
    t.ok(err instanceof Error)
  } finally { await h.supervisor.close() }
  t.end()
})

test('Supervisor clears firstEver on replacement Gate after initial open succeeds', async (t) => {
  const directory = fs.mkdtempSync('/tmp/monsterft-sup-first-ever-')
  const base = path.join(directory, 'node')
  const paths = databasePaths(base)
  const repairSettings = {
    databasePath: base, repairPages: 4, repairTimeout: 5_000, rpcTimeout: 450, retryms: 50,
  }
  const firstEvers = []
  const h = harness({
    gateOptions: { tickInterval: 10 },
    local(run, to, message, reply) {
      if (message.type === 'hello') {
        if (to === 'procA') { firstEvers.push(run.gate._firstEver) }
        reply(to, {
          type: 'ack', cid: message.cid,
          ...(to === 'apply' ? {} : { appendTimeout: 1_500, repair: repairSettings }),
        })
        return true
      }
      if (message.type === 'open') {
        fs.writeFileSync(paths[to], 'created')
        return false
      }
      return false
    },
  })
  try {
    await h.supervisor.open()
    h.runs[0].children.get('apply').kill('SIGKILL')
    await until(() => h.opens.length >= 2 && h.runs[1]?.gate?.isOpen, 'replacement Gate opens cleanly', 5_000)
    t.deepEqual(firstEvers, [true, false],
      'Supervisor clears firstEver before opening replacement Gate on existing database files')
    t.equal(h.runs[1].gate._repairReason, null)
  } finally {
    await h.supervisor.close()
    fs.rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})

test('Supervisor skips restartDelay on first online repair entry and keeps it on retry', async (t) => {
  const times = []
  let repairAttempts = 0
  const repairSettings = {
    databasePath: '/tmp/monsterft-sup-skip-delay',
    repairPages: 4,
    repairTimeout: 5_000,
    rpcTimeout: 450,
    retryms: 50,
    rpcMax: 1024,
    rpcMaxBytes: 33_554_432,
  }
  const h = harness({
    opts: { restartDelay: 180, startupTimeout: 5_000 },
    gateOptions: {
      beforeRepair: async () => true,
    },
    local(run, to, message, reply) {
      if (message.type === 'hello' && to !== 'apply') {
        reply(to, {
          type: 'ack', cid: message.cid, appendTimeout: 1_500, repair: repairSettings,
        })
        return true
      }
      return false
    },
    repair() {
      times.push(Date.now())
      repairAttempts++
      return Promise.reject(new Err.ErrorWithCode('repair retry test', Err.REPAIR_FAILED))
    },
  })
  try {
    const opening = h.supervisor.open()
    opening.catch(() => {})
    await until(() => h.runs.length >= 1 && h.runs[0].gate?.isOpen, 'initial open')
    const fencedAt = Date.now()
    h.runs[0].gate._fatal(new Err.ErrorWithCode('force repair', Err.REPAIR_OUTSIDE))
    await until(() => repairAttempts >= 2, 'initial repair and one retry', 5_000)
    const firstGap = times[0] - fencedAt
    const retryGap = times[1] - times[0]
    t.ok(firstGap < 140, `first repair entry skipped restartDelay (gap=${firstGap}ms)`)
    t.ok(retryGap >= 150, `repair retry preserved restartDelay (gap=${retryGap}ms)`)
  } finally {
    await h.supervisor.close()
  }
  t.end()
})
