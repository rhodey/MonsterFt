import test from 'tape'
import { cluster, until } from './helper.js'
import { decodeFrame } from '../src/wire.js'
import * as Err from '../src/error.js'

const rows = (node) => node.apply.db.prepare('SELECT value FROM items ORDER BY id').all()
  .map((row) => Buffer.from(row.value).toString())
const setup = (db) => db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT')
const insert = (db, buffer) => {
  db.prepare('INSERT INTO items(value) VALUES(?)').run(buffer)
  return buffer.toString()
}

test('public append deadlines cover held Apply on both leader and follower without cancelling work', async (t) => {
  let hold = null
  let release = () => {}
  const c = cluster({
    opts: { appendTimeout: 250, electionTimeout: 2_000, applyTimeout: 2_000 },
    async apply(id, db, buffer, term, seq) {
      if (seq === 0n) { setup(db); return null }
      if (hold !== null) { await hold }
      return insert(db, buffer)
    },
  })
  try {
    await c.open()
    const leader = c.leader()
    const follower = c.nodes.get(c.ids.find((id) => id !== leader.id)).gate
    const expected = []
    for (const [name, gate] of [['leader', leader], ['follower', follower]]) {
      hold = new Promise((resolve) => { release = resolve })
      let outcome = null
      let settlements = 0
      const started = performance.now()
      gate.append(Buffer.from(name)).then(
        (value) => { settlements++; outcome = { value } },
        (error) => { settlements++; outcome = { error } },
      )
      await until(() => outcome, `${name} public deadline`)
      const elapsed = performance.now() - started
      t.equal(outcome.error?.code, Err.APPEND_TIMEOUT, `${name} reports the configured append deadline`)
      // Allow small libuv timer-wheel slack when measuring a 250ms setTimeout.
      t.ok(elapsed >= 220, `${name} waits for its configured append budget (${Math.round(elapsed)}ms)`)
      t.ok(elapsed < 1_000, `${name} expires before the longer Apply watchdog`)
      t.ok([...c.nodes.values()].every((node) => node.gate.isOpen),
        'a caller timeout does not stop the database owners')
      t.equal(gate.applyTimeout, 2_000, 'the explicit Apply watchdog remains independent')
      release()
      hold = null
      expected.push(name)
      await until(() => [...c.nodes.values()].every((node) => rows(node).length === expected.length),
        'timed-out command completes on all members')
      await c.settled()
      t.deepEqual(rows(c.nodes.get(gate.id)), expected, 'the timed-out work executes exactly once')
      t.equal(settlements, 1, 'a late result cannot settle the public call again')
      t.equal(gate._clients.size, 0, 'the expired public request is retired')
    }
    t.equal(c.history.filter(({ from, message }) => from === follower.id && message.type === 'fwd_cmd').length,
      1, 'forwarding is not retried after the public timeout')
    t.equal(c.errors.length, 0, 'the timeout and late replies require no fatal path')
  } catch (error) { t.fail(error.stack) }
  finally { release(); await c.close() }
  t.end()
})

test('queued appendBatch survives its public deadline and keeps the supplied buffers', async (t) => {
  let target = null
  let holdTick = false
  let release = null
  const c = cluster({
    opts: { appendTimeout: 250, electionTimeout: 2_000 },
    local({ id, from, to, frame, deliver }) {
      if (id !== target || from !== 'gate' || to !== 'procC' || !holdTick) { return }
      if (decodeFrame(frame).type !== 'tick') { return }
      holdTick = false
      release = deliver
      return false
    },
  })
  try {
    await c.open()
    await c.settled()
    const gate = c.leader()
    target = gate.id
    holdTick = true
    await until(() => release !== null, 'held local input before append')
    const first = Buffer.from('first')
    const second = Buffer.from('second')
    const items = [first, second]
    const error = await gate.appendBatch(items).catch((error) => error)
    t.equal(error.code, Err.APPEND_TIMEOUT, 'the deadline includes time in the local Gate queue')
    t.equal(c.calls.filter(({ seq }) => seq > 0n).length, 0, 'the queued batch has not reached Apply yet')
    const queued = gate._queue.find(({ input }) => input.type === 'append').input
    t.equal(queued.items, items, 'the submitted array remains owned by the queued append')
    t.equal(queued.items[0], first, 'timeout does not replace the submitted buffer with a copy')
    release()
    release = null
    await until(() => [...c.nodes.values()].every((node) => rows(node).length === 2),
      'the expired queued batch still executes')
    await c.settled()
    for (const node of c.nodes.values()) {
      t.deepEqual(rows(node), ['first', 'second'], 'the queued batch still executes once after timeout')
    }
    t.equal(gate._clients.size, 0, 'late completion does not restore the expired caller')
    t.equal((await gate.append(Buffer.from('after')))[1], 'after', 'later public appends still complete normally')
    await c.settled()
    t.equal(c.errors.length, 0)
  } catch (error) { t.fail(error.stack) }
  finally { release?.(); await c.close() }
  t.end()
})

test('raising appendTimeout alone extends the inherited Apply watchdog beyond the former five-second default', async (t) => {
  const c = cluster({
    opts: { appendTimeout: 8_000, applyTimeout: undefined, electionTimeout: 1_500 },
    async apply(id, db, buffer, term, seq) {
      if (seq === 0n) { setup(db); return null }
      await new Promise((resolve) => setTimeout(resolve, 5_200))
      return insert(db, buffer)
    },
  })
  try {
    await c.open()
    t.ok(c.gates().every((gate) => gate.applyTimeout === 16_000),
      'omitted Apply watchdog is twice the normalized append timeout')
    const follower = c.nodes.get(c.ids.find((id) => id !== c.leader().id)).gate
    t.equal((await follower.append(Buffer.from('longer')))[1], 'longer',
      'a longer append configuration alone permits the longer execution and forwarded result')
    await c.settled()
    t.ok(c.gates().every((gate) => gate.isOpen), 'all owners remain in normal operation')
    t.equal(c.errors.length, 0)
  } catch (error) { t.fail(error.stack) }
  finally { await c.close() }
  t.end()
})

test('an explicit Apply watchdog can expire before the public append deadline', async (t) => {
  let release
  const hold = new Promise((resolve) => { release = resolve })
  const c = cluster({
    opts: { appendTimeout: 2_000, applyTimeout: 150, electionTimeout: 2_000 },
    async apply(id, db, buffer, term, seq) {
      if (seq === 0n) { setup(db); return null }
      await hold
      return insert(db, buffer)
    },
  })
  try {
    await c.open()
    const leader = c.leader()
    const error = await leader.append(Buffer.from('held')).catch((error) => error)
    t.equal(error.code, Err.APPLY_TIMEOUT, 'the explicit watchdog is not replaced by appendTimeout')
    t.equal(leader.applyTimeout, 150)
    t.notOk(leader.isOpen, 'the Apply watchdog retains its owner-shutdown behavior')
    t.ok(c.errors.some(({ id, role, error }) => id === leader.id && role === 'gate' &&
      error.code === Err.APPLY_TIMEOUT), 'the stopped Gate reports the Apply timeout')
  } catch (error) { t.fail(error.stack) }
  finally { release(); await c.close() }
  t.end()
})
