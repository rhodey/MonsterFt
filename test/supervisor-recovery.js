import test from 'tape'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Supervisor } from '../src/supervisor.js'
import { Gate } from '../src/gate.js'
import { udxServer } from '../src/net/udx.js'
import { UdxRouter } from '../src/net/udxrouter.js'
import { decodeFrame, decodePayload } from '../src/wire.js'
import { readApply, readMeta } from '../src/utils.js'
import { repairMarkerPath, writeRepairMarker, readRepairMarker } from '../src/repair/repair-pages.js'
import * as Err from '../src/error.js'
import { roles, until, pause } from './helper.js'

const owner = new URL('./fixtures/supervisor-owner.js', import.meta.url)
const allRoles = [...roles, 'apply']
const read = (file, callback) => {
  const db = new DatabaseSync(file, { readOnly: true, readBigInts: true })
  try { return callback(db) } finally { db.close() }
}
const closeServer = (server) => new Promise((resolve, reject) =>
  server.close((err) => err ? reject(err) : resolve()))
const diagnostics = (base) => fs.existsSync(`${base}.diagnostics`)
  ? fs.readFileSync(`${base}.diagnostics`, 'utf8').trim().split('\n').map(JSON.parse)
  : []

async function processCluster(options = {}) {
  const directory = fs.mkdtempSync('/tmp/mf-supervisor-')
  const ids = ['a', 'b', 'c']
  const supervisors = new Map()
  const runs = new Map(ids.map((id) => [id, []]))
  const bootstrapped = new Set()
  const errors = []
  let stopped = false
  for (const id of ids) {
    const base = path.join(directory, id)
    const supervisor = new Supervisor(async () => {
      const previous = runs.get(id).at(-1)
      if (previous && ![...previous.children.values()].every((child) =>
        child.exitCode !== null || child.signalCode !== null)) {
        throw new Error('replacement started before owners exited')
      }
      const attempt = fs.mkdtempSync(path.join(directory, `${id}-`))
      const local = options.router ? new UdxRouter(allRoles, { directory: attempt }) : null
      const sockets = local ? local._connections : new Map()
      const servers = []
      const ready = []
      const run = { base, sockets, attempt, children: null, gate: null, cleaned: false }
      let gate
      const cleanup = async () => {
        if (local) { await local.close() }
        else {
          for (const connection of sockets.values()) { connection.destroy() }
          await Promise.all(servers.map(closeServer))
        }
        fs.rmSync(attempt, { recursive: true, force: true })
        run.cleaned = true
      }
      try {
        const receive = (role, frame) => {
          if (options.receive?.({ id, role, frame, run }) === false) { return }
          gate.onReceive(frame, role)
        }
        if (local) {
          local.on('message', receive)
          local.on('error', (error) => errors.push({ id, role: 'transport', error }))
          await local.open()
          ready.push(local.ready())
        }
        for (const role of local ? [] : allRoles) {
          ready.push(new Promise((resolve) => {
            run[`ready${role}`] = resolve
          }))
          const server = await udxServer(path.join(attempt, role), (connection) => {
            if (sockets.has(role)) { throw new Error('duplicate owner connection') }
            sockets.set(role, connection)
            connection.on('data', (frame) => receive(role, frame))
            run[`ready${role}`]()
          }, (error) => errors.push({ id, role: 'transport', error }))
          servers.push(server)
        }
        gate = new Gate(id, ids, (to, frame) => {
          if (!stopped) { supervisors.get(to)?.gate?.onReceive(frame) }
        }, (to, frame) => {
          const deliver = () => local ? local.send(to, frame) : sockets.get(to).write(frame)
          if (options.send?.({ id, to, frame, run, deliver }) === false) { return }
          return deliver()
        }, {
          tickInterval: 5, localTimeout: 1_500, applyTimeout: 400,
          beforeRepair: options.beforeRepair,
          firstEver: options.firstEver !== undefined
            ? options.firstEver(id)
            : (() => {
              const first = !bootstrapped.has(id)
              bootstrapped.add(id)
              return first
            })(),
        })
        gate.on('error', (error) => {
          errors.push({ id, role: 'gate', error })
          options.gateError?.({ id, error, run })
        })
        run.gate = gate
        runs.get(id).push(run)
        return {
          gate,
          children: Object.fromEntries(allRoles.map((role) => [role, {
            file: owner, args: [id, base, local ? local.paths[role] : path.join(attempt, role)],
          }])),
          ready: async (children) => {
            run.children = children
            await Promise.all(ready)
          },
          failed: local?.failed,
          stop: () => local?.stop(),
          cleanup,
        }
      } catch (err) {
        await cleanup()
        throw err
      }
    }, { restartDelay: 10, startupTimeout: 5_000 })
    supervisor.on('error', (error) => errors.push({ id, role: 'supervisor', error }))
    supervisors.set(id, supervisor)
  }
  const gates = () => [...supervisors.values()].map((supervisor) => supervisor.gate).filter(Boolean)
  const leader = () => gates().find((gate) =>
    gate.isOpen && gate.state === 'leader' && gate.commitTerm === gate.term)
  const close = async () => {
    stopped = true
    await Promise.all([...supervisors.values()].map((supervisor) => supervisor.close()))
    fs.rmSync(directory, { recursive: true, force: true })
  }
  const open = async () => {
    await Promise.all([...supervisors.values()].map((supervisor) => supervisor.open()))
    await until(leader, 'supervised cluster leader', 10_000)
    await until(() => ids.every((id) => read(`${path.join(directory, id)}2`, readApply).seq >= 0n),
      'setup on each supervised Apply')
  }
  const settled = async () => {
    await until(() => ids.every((id) => {
      const gate = supervisors.get(id).gate
      if (!gate?.isOpen) { return false }
      const base = path.join(directory, id)
      const receipt = read(`${base}2`, readApply)
      return roles.every((role) => {
        const meta = read(`${base}1${role.at(-1).toLowerCase()}`, readMeta)
        return meta.pending_cmd_seq === null && meta.applied_seq >= receipt.seq
      })
    }), 'supervised protocol settlement', 10_000)
  }
  return { directory, supervisors, runs, errors, ids, gates, leader, open, close, settled }
}

test('Supervisor restarts temporarily locked members without entering online repair', async (t) => {
  const blocked = new Set()
  const locks = new Map()
  let repairs = 0
  const c = await processCluster({
    router: true,
    beforeRepair() { repairs += 1; return false },
    send({ id, to, frame, run }) {
      if (id === 'c' || to !== 'procA' || blocked.has(id) || decodeFrame(frame).type !== 'open') { return }
      const db = new DatabaseSync(`${run.base}1a`)
      db.exec('BEGIN EXCLUSIVE')
      locks.set(id, db)
      blocked.add(id)
    },
    gateError({ id }) {
      locks.get(id)?.close()
      locks.delete(id)
    },
  })
  try {
    await c.open()
    t.equal(blocked.size, 2, 'two members encounter a real startup lock')
    t.equal(repairs, 0, 'neither invokes beforeRepair')
    for (const id of blocked) {
      t.ok(c.runs.get(id).length >= 2, `${id}: Supervisor starts replacement owners`)
      t.ok(c.runs.get(id)[0].cleaned, `${id}: the failed group was cleaned up`)
    }
    t.equal((await c.leader().append(Buffer.from('after locks')))[1], 'after locks',
      'the cluster elects a leader and accepts work after normal restart')
  } finally {
    for (const db of locks.values()) { db.close() }
    await c.close()
  }
  t.end()
})

test('Supervisor restarts four owners and imports a committed Apply receipt without replay', async (t) => {
  let target = null
  let held = null
  const c = await processCluster({
    router: true,
    receive({ id, role, frame, run }) {
      if (id !== target || role !== 'apply') { return }
      const message = decodeFrame(frame)
      if (message.type === 'ack' && message.receipt?.seq > 0n) {
        held = { run, receipt: message.receipt }
        return false
      }
    },
  })
  try {
    await c.open()
    const processes = [...c.runs.values()].flatMap((runs) => [...runs[0].children.values()])
    t.equal(new Set(processes.map((child) => child.pid)).size, 12, 'each owner has its own process')
    t.ok(processes.every((child) => child.pid !== process.pid))
    target = c.ids.find((id) => id !== c.leader().id)
    const supervisor = c.supervisors.get(target)
    const base = path.join(c.directory, target)
    t.equal((await c.leader().append(Buffer.from('committed once')))[1], 'committed once')
    await until(() => held, 'Apply receipt held before DB1 import')
    const receipt = read(`${base}2`, readApply)
    t.equal(receipt.seq, held.receipt.seq)
    t.ok(roles.every((role) =>
      read(`${base}1${role.at(-1).toLowerCase()}`, readMeta).applied_seq < receipt.seq),
    'all DB1 copies still precede the completed Apply receipt')
    const previous = held.run
    target = null
    previous.children.get('procB').kill('SIGKILL')
    await until(() => supervisor.gate?.isOpen && supervisor.gate !== previous.gate,
      'replacement group', 10_000)
    await c.settled()
    t.ok([...previous.children.values()].every((child) =>
      child.exitCode !== null || child.signalCode !== null), 'old owners are all gone')
    t.ok(previous.cleaned, 'old sockets are discarded before replacement')
    const calls = fs.readFileSync(`${base}.calls`, 'utf8').trim().split('\n')
    t.equal(calls.filter((seq) => seq === receipt.seq.toString()).length, 1,
      'restart does not repeat committed Apply work')
    t.equal(calls.filter((seq) => seq === '0').length, 1, 'setup is not rerun')
    t.deepEqual(read(`${base}2`, (db) => db.prepare('SELECT value FROM items ORDER BY id').all()
      .map((row) => Buffer.from(row.value).toString())), ['committed once'])
    await until(() => c.leader(), 'leader after replacement')
    const continued = await supervisor.gate.append(Buffer.from('continued'))
    t.equal(continued[1], 'continued',
      'forwarded command succeeds after recovery')
    await until(() => read(`${base}2`, readApply).seq >= continued[0],
      'continued command receipt')
    await c.settled()
    const second = c.runs.get(supervisor.gate.id).at(-1)
    second.sockets.get('procB').destroy()
    await until(() => supervisor.gate?.isOpen && supervisor.gate !== second.gate,
      'replacement after local transport disconnection', 10_000)
    await c.settled()
    t.ok([...second.children.values()].every((child) =>
      child.exitCode !== null || child.signalCode !== null),
    'local socket loss replaces and reaps the entire previous group')
    t.equal(c.runs.get(supervisor.gate.id).length, 3,
      'the same Supervisor handles repeated recovery')
    const transportError = c.errors.find(({ id, role, error }) => id === supervisor.gate.id &&
      role === 'transport' && error.message.includes('disconnected'))?.error
    t.ok(transportError, 'the router reports its own disconnection diagnostic')
    t.notOk(c.errors.some(({ role, error }) => role === 'supervisor' && error === transportError),
      'Supervisor restarts without forwarding the router diagnostic')
    const afterDisconnect = fs.readFileSync(`${base}.calls`, 'utf8').trim().split('\n')
    t.equal(afterDisconnect.filter((seq) => seq === continued[0].toString()).length, 1,
      'transport disconnection does not replay completed work')
    t.equal(afterDisconnect.filter((seq) => seq === receipt.seq.toString()).length, 1)
    t.notOk(c.errors.some(({ error }) =>
      [Err.MONSTER_CORRUPT, Err.REPAIR_CORRUPT, Err.LOCAL_DISAGREE].includes(error.code)))
  } finally { await c.close() }
  t.end()
})

test('Supervisor repairs a corrupted marker and resumes normal replication', async (t) => {
  let target = null
  let failed = null
  let callbacks = 0
  const requests = new Map()
  const c = await processCluster({
    send({ id, frame, run }) {
      if (id !== target) { return }
      if (!requests.has(run)) { requests.set(run, []) }
      requests.get(run).push(decodeFrame(frame).type)
    },
    gateError({ id, error, run }) {
      if (id === target && error.code === Err.FRAME_CORRUPT) { failed = run }
    },
    beforeRepair(context) {
      callbacks++
      t.equal(context.id, target)
      t.equal(context.reason.code, Err.FRAME_CORRUPT, 'marker corruption selects automatic repair')
      t.ok(failed.cleaned, 'failed-startup transport cleanup precedes the callback')
      t.ok([...failed.children.values()].every((child) =>
        child.exitCode !== null || child.signalCode !== null), 'all failed-startup owners have exited')
      t.throws(() => readRepairMarker(failed.base), (error) => error.code === Err.FRAME_CORRUPT,
        'repair is allowed while the old marker is still unreadable')
      return true
    },
  })
  try {
    await c.open()
    const retained = await c.leader().append(Buffer.from('before marker corruption'))
    await until(() => c.ids.every((id) =>
      read(`${path.join(c.directory, id)}2`, readApply).seq >= retained[0]), 'retained command on all members')
    await c.settled()
    target = c.ids.find((id) => id !== c.leader().id)
    const supervisor = c.supervisors.get(target)
    const original = c.runs.get(target)[0]
    const base = path.join(c.directory, target)
    writeRepairMarker(base, { attempt: 'interrupted repair' })
    const damaged = fs.readFileSync(repairMarkerPath(base))
    damaged[damaged.length - 1] ^= 1
    fs.writeFileSync(repairMarkerPath(base), damaged)
    original.children.get('procB').kill('SIGKILL')
    await until(() => supervisor.gate?.isOpen && supervisor.gate._repairSession !== null,
      'automatic repair after corrupted marker', 10_000)
    await c.settled()
    t.equal(callbacks, 1, 'one failed startup leads to one repair attempt')
    t.deepEqual(requests.get(failed), Array(4).fill('hello'), 'the damaged marker blocks every database open')
    t.notEqual(supervisor.gate, failed.gate, 'repair runs on a fresh Gate')
    t.equal(c.runs.get(target).length, 3, 'original, blocked startup, and repaired startup are the only runs')
    t.equal(readRepairMarker(base), null, 'real installation and validation remove the replacement marker')
    t.deepEqual(read(`${base}2`, (db) => db.prepare('SELECT value FROM items ORDER BY id').all()
      .map((row) => Buffer.from(row.value).toString())), ['before marker corruption'],
    'repair preserves previously committed application data')
    await supervisor.gate.awaitLeader(true)
    const continued = await supervisor.gate.append(Buffer.from('after marker repair'))
    t.equal(continued[1], 'after marker repair')
    await until(() => c.ids.every((id) =>
      read(`${path.join(c.directory, id)}2`, readApply).seq >= continued[0]), 'replication after marker repair')
    await c.settled()
    for (const id of c.ids) {
      t.deepEqual(read(`${path.join(c.directory, id)}2`, (db) => db.prepare('SELECT value FROM items ORDER BY id').all()
        .map((row) => Buffer.from(row.value).toString())), ['before marker corruption', 'after marker repair'],
      `${id}: normal replication and Apply continue after recovery`)
    }
  } finally { await c.close() }
  t.end()
})

test('Supervisor kills hung Apply, rolls back its transaction, and resumes committed protocol work', async (t) => {
  const c = await processCluster()
  try {
    await c.open()
    const target = c.ids.find((id) => id !== c.leader().id)
    const supervisor = c.supervisors.get(target)
    const before = supervisor.gate
    const original = c.runs.get(target)[0]
    const base = path.join(c.directory, target)
    fs.writeFileSync(`${base}.hang`, '')
    const result = await c.leader().append(Buffer.from('hang'))
    t.equal(result[1], 'hang',
      'other cluster nodes can agree while the follower Apply is hung')
    await until(() => fs.existsSync(`${base}.blocked`), 'hung Apply callback')
    t.deepEqual(read(`${base}2`, (db) => db.prepare('SELECT value FROM items').all()), [],
      'unfinished Apply transaction is not externally visible')
    await until(() => supervisor.gate?.isOpen && supervisor.gate !== before,
      'Apply-timeout replacement', 10_000)
    await until(() => read(`${base}2`, readApply).seq >= result[0],
      'retried Apply receipt', 10_000)
    await c.settled()
    t.equal(original.children.get('apply').signalCode, 'SIGKILL',
      'hung callback cannot prevent owner termination')
    t.ok(c.errors.some(({ id, role, error }) =>
      id === target && role === 'gate' && error.code === Err.APPLY_TIMEOUT))
    t.deepEqual(read(`${base}2`, (db) => db.prepare('SELECT value FROM items ORDER BY id').all()
      .map((row) => Buffer.from(row.value).toString())), ['hang'],
    'uncommitted first execution rolls back; recovery commits the command once')
    const receipt = read(`${base}2`, readApply)
    const calls = fs.readFileSync(`${base}.calls`, 'utf8').trim().split('\n')
    t.equal(calls.filter((seq) => seq === receipt.seq.toString()).length, 2,
      'only unfinished work is executed again')
    t.equal(calls.filter((seq) => seq === '0').length, 1)
    await pause(20)
    t.equal(c.runs.get(target).length, 2, 'replacement remains stable')
    t.equal((await supervisor.gate.append(Buffer.from('after hang')))[1], 'after hang')
  } finally { await c.close() }
  t.end()
})

test('supervised repair waits for all three durable fences before terminating owners', async (t) => {
  let target = null
  let delayed = null
  let heldFence = false
  const completions = []
  const c = await processCluster({
    send({ id, to, frame, deliver }) {
      if (id !== target || to !== 'procC') { return }
      const message = decodeFrame(frame)
      if (message.tickCount === undefined) { return }
      delayed = { cid: message.cid, deliver }
      return false
    },
    receive({ id, role, frame }) {
      if (id !== target || !roles.includes(role)) { return }
      const message = decodeFrame(frame)
      if (message.type === 'ack' && Array.isArray(message.outputs)) {
        completions.push({ role, message })
        if (role === 'procA' && delayed?.cid === message.cid) {
          heldFence = message.outputs.some((output) => {
            const { to, message } = decodePayload(output)
            return to === 'gate' && message.type === 'fence'
          })
          if (!heldFence) {
            const next = delayed
            delayed = null
            next.deliver()
          }
        }
      }
    },
  })
  try {
    await c.open()
    target = c.ids.find((id) => id !== c.leader().id)
    const supervisor = c.supervisors.get(target)
    const run = c.runs.get(target)[0]
    const base = path.join(c.directory, target)
    const syncs = []
    run.gate.on('sync', (message) => syncs.push(message))
    let stopped = null
    let shutdownState = null
    run.gate.on('error', (error) => {
      if (error.code !== Err.REPAIR_OUTSIDE) { return }
      shutdownState = roles.map((role) =>
        read(`${base}1${role.at(-1).toLowerCase()}`, readMeta).repair_state)
      stopped = supervisor.close()
    })
    fs.writeFileSync(`${base}.reject`, '')
    const result = await c.leader().append(Buffer.from('repair'))
    t.equal(result[1], 'repair', 'the healthy quorum still returns its accepted result')
    await until(() => heldFence && ['procA', 'procB'].every((role) =>
      diagnostics(base).some((item) => item.role === role && item.code === Err.REPAIR_OUTSIDE)),
    'two fenced Procs wait for the third input')
    t.deepEqual(roles.map((role) =>
      read(`${base}1${role.at(-1).toLowerCase()}`, readMeta).repair_state),
    [BigInt(Err.REPAIR_OUTSIDE), BigInt(Err.REPAIR_OUTSIDE), BigInt(Err.REPAIR_NONE)],
    'the third Proc has not installed its fence yet')
    t.ok([...run.children.values()].every((child) =>
      child.exitCode === null && child.signalCode === null), 'repair notifications leave all owners alive')
    t.ok(run.gate.isOpen, 'Gate has not stopped after only two completions')
    t.equal(stopped, null, 'Supervisor has not begun teardown')
    t.equal(c.runs.get(target).length, 1, 'no replacement races the remaining Proc')
    const completionId = delayed.cid
    const last = delayed
    delayed = null
    last.deliver()
    await until(() => stopped, 'Gate signals the agreed repair shutdown')
    await stopped
    t.deepEqual(shutdownState, Array(3).fill(BigInt(Err.REPAIR_OUTSIDE)),
      'all three fences are durable before Gate requests teardown')
    t.deepEqual(completions.filter(({ message }) => message.cid === completionId)
      .map(({ role }) => role).sort(), [...roles], 'Gate received all three completions')
    const final = completions.find(({ role, message }) => role === 'procA' &&
      message.outputs.some((output) => {
        const envelope = decodePayload(output)
        return envelope.to === 'gate' && envelope.message.type === 'sync' &&
          envelope.message.cmdSeq === result[0]
      }))
    t.ok(final, 'the repair input preserves its final completion and ordinary outputs')
    t.ok(syncs.some((sync) => sync.cmdSeq === result[0]),
      'Gate publishes the agreed SYNC before shutdown')
    const local = diagnostics(base)
    t.deepEqual(local.filter(({ kind }) => kind === 'warn').map(({ role, code }) => [role, code]),
      [['apply', Err.APPLY_ERROR]], 'Apply keeps the dissent diagnostic local')
    const repairs = local.filter(({ code }) => code === Err.REPAIR_OUTSIDE)
    t.ok(repairs.length >= 2, 'repair errors remain visible to Proc listeners')
    t.ok(repairs.every(({ open }) => open === true), 'repair observers see alive inert owners')
    t.ok(repairs.every(({ role }) =>
      read(`${base}1${role.at(-1).toLowerCase()}`, readMeta).repair_state === BigInt(Err.REPAIR_OUTSIDE)),
    'each reported repair fence is durable before its process exits')
    t.ok([...run.children.values()].every((child) =>
      child.exitCode !== null || child.signalCode !== null),
    'Supervisor reaps every old owner after three-way repair agreement')
    t.ok(c.errors.some(({ id, role, error }) => id === target && role === 'gate' &&
      error.code === Err.REPAIR_OUTSIDE), 'Gate reports the agreed repair shutdown')
    t.notOk(c.errors.some(({ id, role, error }) => id === target && role === 'gate' &&
      error.code === Err.APPLY_ERROR), 'Apply diagnostics remain local')
    t.equal(supervisor.gate, null)
  } finally { await c.close() }
  t.end()
})

test('supervised Apply warnings keep their owners running', async (t) => {
  const c = await processCluster()
  try {
    await c.open()
    const rejection = await c.leader().append(Buffer.from('reject')).catch((err) => err)
    t.equal(rejection.message, 'agreed rejection')
    await until(() => c.ids.every((id) => diagnostics(path.join(c.directory, id))
      .some(({ role, kind, code }) => role === 'apply' && kind === 'warn' && code === Err.APPLY_ERROR)),
    'ordinary warning on each Apply')
    await c.settled()
    t.ok(c.ids.every((id) => c.runs.get(id).length === 1),
      'ordinary command rejection never restarts a child group')
    t.ok(c.ids.every((id) => [...c.runs.get(id)[0].children.values()].every((child) =>
      child.exitCode === null && child.signalCode === null)))

    t.deepEqual(c.errors, [], 'owner diagnostics stay local and cause no Supervisor restart')
  } finally { await c.close() }
  t.end()
})

test('supervised no-quorum shutdown preserves fences when online repair is declined', async (t) => {
  const completions = []
  const declined = new Set()
  const shutdowns = []
  const c = await processCluster({
    beforeRepair({ id }) { declined.add(id); return false },
    receive({ id, role, frame, run }) {
      const message = decodeFrame(frame)
      if (roles.includes(role) && message.type === 'ack' && Array.isArray(message.outputs)) {
        completions.push({ id, role, run, message })
      }
    },
    gateError({ id, error, run }) {
      if (error.code !== Err.REPAIR_NO_QUORUM) { return }
      shutdowns.push({ id, run, states: roles.map((role) =>
        read(`${run.base}1${role.at(-1).toLowerCase()}`, readMeta).repair_state) })
    },
  })
  try {
    await c.open()
    const impossible = await c.leader().append(Buffer.from('diverge')).catch((err) => err)
    t.equal(impossible.code, Err.REPAIR_NO_QUORUM, 'the early client error remains available')
    await until(() => declined.size >= 2 && [...declined].every((id) => c.supervisors.get(id).isStopped),
      'a majority shuts down and declines online repair', 10_000)
    const fenced = c.ids.filter((id) => declined.has(id))
    t.ok(fenced.length >= 2, 'successor elections carry the no-quorum fence to a majority')
    for (const id of fenced) {
      const base = path.join(c.directory, id)
      const runs = c.runs.get(id)
      const repairs = diagnostics(base).filter(({ code }) => code === Err.REPAIR_NO_QUORUM)
      t.ok(repairs.length > 0, `${id}: Procs report the repair reason locally`)
      t.ok(repairs.every(({ open }) => open), `${id}: repair observers see alive inert owners`)
      t.ok(repairs.every(({ role }) =>
        read(`${base}1${role.at(-1).toLowerCase()}`, readMeta).repair_state === BigInt(Err.REPAIR_NO_QUORUM)),
      `${id}: each reporting Proc retains its durable fence`)
      t.equal(runs.length, 1, `${id}: declining repair prevents replacement`)
      for (const run of runs) {
        t.deepEqual(shutdowns.find((shutdown) => shutdown.run === run)?.states,
          Array(3).fill(BigInt(Err.REPAIR_NO_QUORUM)), `${id}: teardown observes three durable fences`)
        t.ok([...run.children.values()].every((child) =>
          child.exitCode !== null || child.signalCode !== null), `${id}: all owners are reaped`)
        const completion = completions.find((item) => item.run === run && item.role === 'procA' &&
          item.message.outputs.some((output) => {
            const { to, message } = decodePayload(output)
            return to === 'gate' && message.type === 'fence' && message.code === Err.REPAIR_NO_QUORUM
          }))
        t.ok(completion, `${id}: owners publish their fence completion`)
        t.deepEqual(completions.filter((item) => item.run === run && item.message.cid === completion.message.cid)
          .map(({ role }) => role).sort(), [...roles], `${id}: all three completions authorize shutdown`)
      }
      t.ok(completions.some(({ id: sender, role, message }) => sender === id && role === 'procA' &&
        message.outputs.some((output) => {
          const { to, message: event } = decodePayload(output)
          return to === 'gate' && event.type === 'sync' && !event.quorum
        })), `${id}: terminal SYNC retains its ordinary output`)
      t.equal(c.supervisors.get(id).gate, null, `${id}: declined repair cannot restore participation`)
    }
  } finally { await c.close() }
  t.end()
})

test('a fatal Apply diagnostic exits its child and Supervisor replaces the group', async (t) => {
  const c = await processCluster()
  try {
    await c.open()
    const target = c.ids.find((id) => id !== c.leader().id)
    const supervisor = c.supervisors.get(target)
    const original = c.runs.get(target)[0]
    const base = path.join(c.directory, target)
    original.sockets.get('apply').write(Buffer.alloc(33))
    await until(() => supervisor.gate?.isOpen && supervisor.gate !== original.gate,
      'replacement after Apply exited', 10_000)
    const reported = diagnostics(base).find(({ role, kind }) => role === 'apply' && kind === 'error')
    t.equal(reported.code, Err.FRAME_CORRUPT)
    t.equal(reported.open, false, 'Apply marks itself stopped before the child diagnostic')
    t.equal(original.children.get('apply').exitCode, 1, 'Apply exits without waiting for Gate timeout')
    t.ok([...original.children.values()].every((child) =>
      child.exitCode !== null || child.signalCode !== null))
    t.notOk(c.errors.some(({ role, error }) => role === 'gate' && error.code === Err.FRAME_CORRUPT),
      'Gate does not mirror the Apply error')
    t.equal(fs.readFileSync(`${base}.calls`, 'utf8').trim().split('\n')
      .filter((seq) => seq === '0').length, 1, 'completed setup is not repeated')
    await until(() => supervisor.gate.leader !== null, 'replacement learns its leader')
    t.equal((await supervisor.gate.append(Buffer.from('after fatal')))[1], 'after fatal',
      'Supervisor parent continues serving after child replacement')
  } finally { await c.close() }
  t.end()
})

test('blank-disk replacement without FT_FIRST_EVER repairs automatically instead of cold bootstrapping', async (t) => {
  const errors = []
  const c = await processCluster({ router: true })
  try {
    await c.open()
    t.equal((await c.leader().append(Buffer.from('before wipe')))[1], 'before wipe')
    await c.settled()
    const target = c.ids.find((id) => id !== c.leader().id)
    const base = path.join(c.directory, target)
    await c.supervisors.get(target).close()
    for (const suffix of ['1a', '1b', '1c', '2']) {
      for (const sidecar of ['', '-wal', '-shm']) {
        fs.rmSync(`${base}${suffix}${sidecar}`, { force: true })
      }
    }
    const replacement = new Supervisor(async () => {
      const attempt = fs.mkdtempSync(path.join(c.directory, `${target}-`))
      const local = new UdxRouter(allRoles, { directory: attempt })
      let gate
      const cleanup = async () => {
        await local.close()
        fs.rmSync(attempt, { recursive: true, force: true })
      }
      try {
        local.on('error', (error) => errors.push(error))
        await local.open()
        gate = new Gate(target, c.ids, (to, frame) => {
          c.supervisors.get(to)?.gate?.onReceive(frame)
        }, (to, frame) => local.send(to, frame), {
          tickInterval: 5, localTimeout: 1_500, applyTimeout: 400, firstEver: false,
        })
        gate.on('error', (error) => errors.push(error))
        local.on('message', (role, frame) => gate.onReceive(frame, role))
        return {
          gate,
          children: Object.fromEntries(allRoles.map((role) => [role, {
            file: owner, args: [target, base, local.paths[role]],
          }])),
          ready: () => local.ready(),
          failed: local.failed,
          stop: () => local.stop(),
          cleanup,
        }
      } catch (err) {
        await cleanup()
        throw err
      }
    }, { restartDelay: 10, startupTimeout: 5_000 })
    replacement.on('error', (error) => errors.push(error))
    c.supervisors.set(target, replacement)
    await replacement.open()
    t.ok(replacement.gate?.isOpen, 'blank-disk replacement finishes online repair and opens')
    t.equal((await c.leader().append(Buffer.from('after wipe')))[1], 'after wipe')
    await c.settled()
    const rows = read(`${base}2`, (db) => db.prepare('SELECT value FROM items ORDER BY id').all()
      .map((r) => Buffer.from(r.value).toString()))
    t.deepEqual(rows, ['before wipe', 'after wipe'], 'wiped replacement recovers cluster history via online repair')
    t.ok(errors.some((error) => error.code === Err.REPAIR_OUTSIDE),
      'blank-disk replacement entered online repair')
  } finally { await c.close() }
  t.end()
})
