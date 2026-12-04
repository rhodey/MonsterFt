import test from 'tape'
import { DatabaseSync } from 'node:sqlite'
import { unpack } from 'msgpackr'
import { cluster, until, pause, roles } from './helper.js'
import { readDatabase } from '../src/storage.js'
import { readMeta } from '../src/utils.js'
import { decodeFrame } from '../src/wire.js'
import * as Err from '../src/error.js'

const command = (value = 'item') => Buffer.from(value)
const pageCount = (db) => Number(db.prepare('PRAGMA page_count').get().page_count)
const meta = (node) => readDatabase(node.procA.store.paths.procA, readMeta)
const progress = (node) => {
  const row = meta(node)
  return [row.scrub_next_page, row.scrub_cycle_end, row.scrub_cmd_count]
}
const scrubEntries = (node) => readDatabase(node.procA.store.paths.procA, (db) =>
  db.prepare('SELECT seq, entry FROM raft_log WHERE length(entry) > 0 ORDER BY seq').all()
    .map((row) => ({ seq: row.seq, entry: unpack(row.entry) }))
    .filter(({ entry }) => entry.type === 'cmd' && entry.scrub))
const scrubEvents = (c, id) => c.events.filter((item) => item.id === id &&
  item.type === 'cmd' && item.event.cmdCount === 0)
const waitProgress = async (c, check) => {
  await until(() => [...c.nodes.values()].filter((node) => node.gate.isOpen)
    .every((node) => check(meta(node))), 'durable scrub progress', 10_000)
  await c.settled()
}

test('default options enable scrubbing and retention through normal cluster startup', async (t) => {
  const c = cluster({ opts: { scrubPages: undefined, keepTarget: undefined } })
  try {
    await c.open()
    await until(() => [...c.nodes.values()].every((node) => scrubEntries(node).length === 1),
      'default startup scrub on every member')
    await c.settled()
    for (const node of c.nodes.values()) {
      for (const role of roles) {
        t.deepEqual(node[role].engine.scrub,
          { pages: 1024, intervalCmd: 100n, intervalMs: 30_000 }, 'Proc uses the default scrub schedule')
        t.deepEqual(node[role].engine.keep,
          { target: 100_000n, trigger: 102_000n }, 'Proc enables default retention')
      }
      t.equal(c.calls.filter((call) => call.id === node.gate.id && call.seq > 0n).length, 0,
        'the initial internal scrub does not call the application')
    }
    const leader = c.leader()
    t.equal((await leader.append(command('default command')))[1], 'default command',
      'application commands still complete with both features enabled')
    await waitProgress(c, (row) => row.scrub_cmd_count === 1n)
    await Promise.all(Array.from({ length: 99 }, (_, index) => leader.append(command(`default-${index}`))))
    await until(() => [...c.nodes.values()].every((node) => scrubEntries(node).length === 2),
      'default command interval scrub on every member')
    await waitProgress(c, (row) => row.scrub_cmd_count === 0n)
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('scrub command cadence counts application batches, including rejected batches', async (t) => {
  const c = cluster({
    opts: { scrubPages: 1, scrubIntervalCmd: 2, scrubIntervalMs: 0 },
    apply(id, db, data, term, seq) {
      if (seq === 0n) {
        db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT')
        return null
      }
      if (data.toString() === 'reject') { throw new Error('expected rejection') }
      db.prepare('INSERT INTO items(value) VALUES(?)').run(data)
      return data.toString()
    },
  })
  try {
    await c.open()
    await c.leader().appendBatch([command('one'), command('two'), command('three')])
    await waitProgress(c, (row) => row.scrub_cmd_count === 1n)
    t.equal(scrubEntries(c.nodes.get(c.leader().id)).length, 0,
      'three items in one application batch do not reach a two-batch interval')
    const rejected = await c.leader().append(command('reject')).catch((error) => error)
    t.equal(rejected.message, 'expected rejection')
    await waitProgress(c, (row) => row.scrub_cmd_count === 0n && row.scrub_next_page === 2n)
    const first = scrubEntries(c.nodes.get(c.leader().id))
    t.equal(first.length, 1, 'the rejected batch still advances the cadence')
    t.equal(first[0].entry.scrub.start, 1)
    t.equal(first[0].entry.scrub.count, 1)
    await pause(100)
    t.equal(scrubEntries(c.nodes.get(c.leader().id)).length, 1,
      'scrub and SYNC entries do not schedule another command-only scrub')
    for (const node of c.nodes.values()) {
      t.equal(c.calls.filter((call) => call.id === node.gate.id && call.seq > 0n).length, 4,
        'internal scrubbing never calls the application callback')
      t.equal(node.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 3n)
      t.equal(meta(node).scrub_page_count, BigInt(pageCount(node.apply.db)),
        'the existing scrub completion refreshes the cached page count')
    }
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('scrub cycles keep their boundary while DB2 grows and use refreshed size on wrap', async (t) => {
  const c = cluster({
    opts: { scrubPages: 1, scrubIntervalCmd: 1, scrubIntervalMs: 0 },
    apply(id, db, data, term, seq) {
      if (seq === 0n) {
        db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT')
      } else if (data.toString() === 'grow') {
        db.exec('INSERT INTO items(value) VALUES(zeroblob(65536))')
      }
      return null
    },
  })
  try {
    await c.open()
    await c.leader().append(command('grow'))
    await waitProgress(c, (row) => row.scrub_next_page === 2n && row.scrub_cmd_count === 0n)
    const leader = c.nodes.get(c.leader().id)
    const first = scrubEntries(leader)[0].entry.scrub
    const enlarged = pageCount(leader.apply.db)
    t.ok(enlarged > first.cycleEnd, 'DB2 grew after the startup count initialized this cycle')
    for (let page = 2; page <= first.cycleEnd; page++) {
      await c.leader().append(command('noop'))
      await waitProgress(c, (row) => row.scrub_cmd_count === 0n &&
        row.scrub_next_page === BigInt(page === first.cycleEnd ? 1 : page + 1))
    }
    const cycle = scrubEntries(leader).map(({ entry }) => entry.scrub)
    t.deepEqual(cycle.map((step) => step.start),
      Array.from({ length: first.cycleEnd }, (_, index) => index + 1),
      'the first cycle covers each original page once')
    t.ok(cycle.every((step) => step.cycleEnd === first.cycleEnd),
      'refreshed size does not keep moving an existing cycle boundary')
    t.equal(meta(leader).scrub_cycle_end, 0n, 'wrapping marks the start of a new cycle')
    await c.leader().append(command('noop'))
    await waitProgress(c, (row) => row.scrub_next_page === 2n && row.scrub_cmd_count === 0n)
    const next = scrubEntries(leader).at(-1).entry.scrub
    t.equal(next.start, 1)
    t.equal(next.cycleEnd, enlarged, 'the next cycle includes pages learned from scrub completions')
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('a busy application queue cannot postpone a due scrub', async (t) => {
  const c = cluster({ opts: { scrubPages: 1, scrubIntervalCmd: 2, scrubIntervalMs: 0 } })
  try {
    await c.open()
    const leader = c.leader()
    await Promise.all(Array.from({ length: 8 }, (_, index) =>
      leader.append(command(`queued-${index}`))))
    await waitProgress(c, (row) => row.scrub_cmd_count === 0n)
    const commands = readDatabase(c.nodes.get(leader.id).procA.store.paths.procA, (db) =>
      db.prepare('SELECT entry FROM raft_log WHERE length(entry) > 0 ORDER BY seq').all()
        .map((row) => unpack(row.entry)).filter((entry) => entry.type === 'cmd'))
    t.deepEqual(commands.map((entry) => entry.scrub ? 'scrub' : 'application'),
      Array.from({ length: 4 }, () => ['application', 'application', 'scrub']).flat(),
      'each two application batches is followed by one standalone scrub')
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('scrub progress survives pruning, whole-cluster restart, and leadership replacement', async (t) => {
  const c = cluster({ opts: {
    scrubPages: 1, scrubIntervalCmd: 3, scrubIntervalMs: 0, keepTarget: 2, keepTrigger: 5,
  } })
  try {
    await c.open()
    for (let i = 0; i < 5; i++) { await c.leader().append(command(`before-${i}`)) }
    await waitProgress(c, (row) => row.scrub_next_page === 2n && row.scrub_cmd_count === 2n)
    const before = progress(c.nodes.get(c.leader().id))
    t.ok([...c.nodes.values()].every((node) => node.procA.log.begin > 0n),
      'retention already removed early history')
    t.ok([...c.nodes.values()].every((node) => scrubEntries(node).length === 0),
      'even the last scrub CMD has been pruned before restart')
    await Promise.all(c.gates().map((gate) => gate.close()))
    c.ids.forEach(c.makeNode)
    await c.open()
    await c.settled()
    for (const node of c.nodes.values()) {
      t.deepEqual(progress(node), before, 'restart preserves both range and partial command interval')
    }
    const oldLeader = c.leader()
    await oldLeader.close()
    const replacement = await until(() => c.leader([oldLeader.id]), 'replacement leader')
    await c.settled()
    t.equal(meta(c.nodes.get(replacement.id)).scrub_cmd_count, 2n,
      'election entries do not consume the remaining application interval')
    // Restore this member before more commands can exceed the deliberately tiny
    // retention window; falling outside it correctly requires online repair.
    const returned = c.makeNode(oldLeader.id)
    await returned.gate.open()
    await until(() => returned.procA.engine.appliedSeq === c.nodes.get(replacement.id).procA.engine.appliedSeq,
      'returning member catches the election entry')
    await replacement.append(command('after-election'))
    await waitProgress(c, (row) => row.scrub_cmd_count === 0n && row.scrub_next_page === 3n)
    const step = scrubEntries(c.nodes.get(replacement.id)).at(-1).entry.scrub
    t.equal(step.start, 2, 'the next scrub continues the saved cycle')
    t.equal(step.cycleEnd, Number(before[1]))
    await until(() => progress(returned).every((value, i) =>
      value === progress(c.nodes.get(replacement.id))[i]), 'returning member adopts committed progress')
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('timer scrubs cover an idle database without application callbacks', async (t) => {
  const c = cluster({ opts: { scrubPages: 1, scrubIntervalCmd: 0, scrubIntervalMs: 200 } })
  try {
    await c.open()
    const id = c.leader().id
    await until(() => scrubEvents(c, id).length >= 2, 'two idle scrub steps', 10_000)
    t.equal(c.calls.filter((call) => call.seq > 0n).length, 0)
    t.ok(scrubEntries(c.nodes.get(id)).length >= 2, 'timer work is committed through Raft')
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('timer-enabled successor scrubs early and continues the durable cycle', async (t) => {
  const c = cluster({ opts: { scrubPages: 1, scrubIntervalCmd: 0, scrubIntervalMs: 60_000 } })
  try {
    await c.open()
    await waitProgress(c, (row) => row.scrub_next_page === 2n)
    const original = c.leader()
    const before = progress(c.nodes.get(original.id))
    await original.close()
    const replacement = await until(() => c.leader([original.id]), 'timer successor')
    await waitProgress(c, (row) => row.scrub_next_page === 3n)
    const step = scrubEntries(c.nodes.get(replacement.id)).at(-1).entry.scrub
    t.equal(step.start, Number(before[0]), 'new leader does not restart at page one')
    t.equal(step.cycleEnd, Number(before[1]))
    t.equal(c.calls.filter((call) => call.seq > 0n).length, 0)
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('command and timer intervals trigger independently and share one reset', async (t) => {
  const c = cluster({ opts: { scrubPages: 1, scrubIntervalCmd: 2, scrubIntervalMs: 60_000 } })
  try {
    await c.open()
    await waitProgress(c, (row) => row.scrub_next_page === 2n && row.scrub_cmd_count === 0n)
    const leader = c.nodes.get(c.leader().id)
    const firstTimer = leader.procA.executor.timers.get(leader.procA.engine.scrubTimer).due
    t.equal(scrubEntries(leader).length, 1, 'the election scrub needs no application batches')
    await leader.gate.append(command('first'))
    await waitProgress(c, (row) => row.scrub_cmd_count === 1n)
    t.equal(scrubEntries(leader).length, 1, 'one batch leaves the command threshold unmet')
    await leader.gate.append(command('second'))
    await waitProgress(c, (row) => row.scrub_next_page === 3n && row.scrub_cmd_count === 0n)
    t.equal(scrubEntries(leader).length, 2, 'two batches trigger a scrub before the minute timer')
    const resetTimer = leader.procA.executor.timers.get(leader.procA.engine.scrubTimer).due
    t.ok(resetTimer > firstTimer, 'command-triggered completion also restarts the time interval')
    await leader.gate.append(command('after reset'))
    await waitProgress(c, (row) => row.scrub_cmd_count === 1n)
    t.equal(scrubEntries(leader).length, 2, 'both triggers share the completed scrub reset')
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('drain waits for a pending scrub decision and cancels future timer scrubs', async (t) => {
  let heldId = null
  let held = null
  const requests = []
  const c = cluster({
    opts: { scrubPages: 1, scrubIntervalCmd: 1, scrubIntervalMs: 500 },
    local({ id, from, to, frame, deliver }) {
      const decoded = decodeFrame(frame)
      const message = decoded.to === 'apply' ? decoded.message : decoded
      if (from === 'gate' && to === 'apply' && message.scrub) {
        requests.push({ id, seq: message.seq })
      }
      if (id === heldId && from === 'apply' && message.receipt &&
          requests.some((request) => request.id === id && request.seq === message.receipt.seq)) {
        held = { message, deliver }
        return false
      }
    },
  })
  try {
    await c.open()
    await waitProgress(c, (row) => row.scrub_next_page === 2n)
    heldId = c.leader().id
    const node = c.nodes.get(heldId)
    await node.gate.append(command('trigger pending scrub'))
    await until(() => held !== null, 'pending scrub completion')
    let drained = false
    const draining = node.gate.drainCmd().then(() => { drained = true })
    await until(() => roles.every((role) => node[role].engine.draining), 'all Procs begin drain')
    t.notOk(drained, 'drain cannot finish before the pending scrub is agreed')
    t.ok(node.gate.isOpen, 'Gate remains available to finish the pending decision')
    for (const role of roles) {
      t.equal(node[role].engine.scrubTimer, null, 'drain cancels the scheduled timer')
      t.equal(node[role].engine.scrubDue, false, 'drain clears already-due scheduling state')
    }
    const count = requests.filter((request) => request.id === heldId).length
    await pause(550)
    t.equal(requests.filter((request) => request.id === heldId).length, count,
      'elapsed intervals do not accumulate another scrub while draining')
    held.deliver()
    await draining
    t.notOk(node.gate.isOpen, 'Gate closes after the pending scrub SYNC is applied')
    const row = meta(node)
    t.equal(row.pending_cmd_seq, null, 'the pending scrub decision is durable before closure')
    t.equal(row.scrub_next_page, 3n, 'the completed step advances exactly once')
    t.equal(requests.filter((request) => request.id === heldId).length, count,
      'drain finishes without scheduling a replacement timer scrub')
    t.equal(c.errors.length, 0)
  } finally {
    held?.deliver()
    await c.close()
  }
  t.end()
})

test('scrub resumes a simulated stale cycle beyond DB2 current page count and wraps', async (t) => {
  const c = cluster({ opts: { scrubPages: 2, scrubIntervalCmd: 1, scrubIntervalMs: 0 } })
  try {
    await c.open()
    const pages = pageCount(c.nodes.get(c.leader().id).apply.db)
    await Promise.all(c.gates().map((gate) => gate.close()))
    // Model the durable cursor left after a common truncation. This deliberately
    // changes protocol fixture state; it does not claim VACUUM support.
    for (const node of c.nodes.values()) {
      for (const role of roles) {
        const db = new DatabaseSync(node[role].store.paths[role])
        try {
          db.exec('PRAGMA synchronous=FULL')
          db.prepare(`UPDATE monsterft_meta SET scrub_next_page=?,
            scrub_cycle_end=?, scrub_page_count=? WHERE id=1`)
            .run(pages + 1, pages + 2, pages + 2)
        } finally { db.close() }
      }
    }
    c.ids.forEach(c.makeNode)
    await c.open()
    for (const node of c.nodes.values()) {
      t.equal(meta(node).scrub_page_count, BigInt(pages), 'startup refreshes the stale size hint')
      t.equal(meta(node).scrub_cycle_end, BigInt(pages + 2), 'startup preserves the existing cycle')
    }
    await c.leader().append(command('finish stale cycle'))
    await waitProgress(c, (row) => row.scrub_next_page === 1n && row.scrub_cycle_end === 0n &&
      row.scrub_cmd_count === 0n)
    const leader = c.nodes.get(c.leader().id)
    const missing = scrubEntries(leader).at(-1).entry.scrub
    t.deepEqual(missing, { start: pages + 1, count: 2, cycleEnd: pages + 2 },
      'all members execute the committed missing-page range without clipping it')
    await c.leader().append(command('new current-size cycle'))
    await waitProgress(c, (row) => row.scrub_next_page === 3n && row.scrub_cmd_count === 0n)
    const next = scrubEntries(leader).at(-1).entry.scrub
    t.deepEqual(next, { start: 1, count: 2, cycleEnd: pages },
      'wrapping starts the next cycle at the current observed size')
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('a lost scrub completion recovers its pending decision without re-reading the step', async (t) => {
  let heldId = null
  let heldReply = null
  const requests = []
  const c = cluster({
    opts: { scrubPages: 1, scrubIntervalCmd: 1, scrubIntervalMs: 0 },
    local({ id, from, to, frame }) {
      const decoded = decodeFrame(frame)
      const message = decoded.to === 'apply' ? decoded.message : decoded
      if (from === 'gate' && to === 'apply' && message.scrub) {
        requests.push({ id, seq: message.seq })
      }
      if (id === heldId && from === 'apply' && message.receipt &&
          requests.some((request) => request.id === id && request.seq === message.receipt.seq)) {
        heldReply = message
        return false
      }
    },
  })
  try {
    await c.open()
    heldId = c.leader().id
    await c.leader().append(command('trigger'))
    await until(() => heldReply !== null, 'scrub receipt committed but completion held')
    const seq = heldReply.receipt.seq
    await until(() => [...c.nodes.values()].filter((node) => node.gate.id !== heldId)
      .every((node) => node.procA.engine.pendingCommand?.cmdSeq === seq), 'peer scrub receipts')
    const original = c.nodes.get(heldId)
    t.ok(meta(original).applied_seq < seq, 'DB1 has not imported the held Apply receipt')
    for (const node of c.nodes.values()) {
      t.equal(meta(node).scrub_next_page, 1n,
        'a completed but unagreed scrub has not advanced the durable cursor')
      t.equal(meta(node).scrub_cmd_count, 1n, 'the application interval resets only at agreeing SYNC')
    }
    await original.gate.close()
    const replacement = await until(() => c.leader([heldId]), 'replacement resolves inherited scrub')
    await waitProgress(c, (row) => row.scrub_next_page === 2n && row.scrub_cmd_count === 0n)
    const recoveringId = heldId
    heldId = null
    const reopened = c.makeNode(recoveringId)
    await reopened.gate.open()
    await until(() => meta(reopened).scrub_next_page === 2n &&
      meta(reopened).pending_cmd_seq === null, 'restart imports receipt and applies the existing SYNC')
    t.equal(requests.filter((request) => request.id === recoveringId && request.seq === seq).length, 1,
      'restart never re-runs the committed scrub against its newer receipt')
    t.deepEqual(progress(reopened), progress(c.nodes.get(replacement.id)))
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

for (const damaged of ['follower', 'leader', 'all']) {
  test(`scrub detects latent page disagreement on ${damaged} and coordinates repair shutdown`, async (t) => {
    const c = cluster({ opts: { scrubPages: 1, scrubIntervalCmd: 1, scrubIntervalMs: 0 } })
    try {
      await c.open()
      const leader = c.leader()
      const target = damaged === 'leader' ? leader.id : c.ids.find((id) => id !== leader.id)
      for (const [index, id] of c.ids.entries()) {
        if (damaged === 'all' || id === target) {
          c.nodes.get(id).apply.db.exec(`PRAGMA user_version = ${index + 1}`)
        }
      }
      t.equal((await leader.append(command('same command')))[1], 'same command',
        'ordinary command digests agree despite pre-existing page differences')
      const code = damaged === 'all' ? Err.REPAIR_NO_QUORUM : Err.REPAIR_OUTSIDE
      if (damaged === 'all') {
        await until(() => [...c.nodes.values()].filter((node) => roles.every((role) =>
          node[role]._fenced && node[role].engine.repairState === code)).length >= 2,
        'a majority installs no-quorum fences', 10_000)
      } else {
        await until(() => !c.nodes.get(target).gate.isOpen, 'dissenting member Gate shuts down')
      }
      const fenced = [...c.nodes.values()].filter((node) => node.procA._fenced)
      t.ok(fenced.length >= (damaged === 'all' ? 2 : 1))
      for (const node of fenced) {
        for (const role of roles) {
          const row = readDatabase(node[role].store.paths[role], readMeta)
          t.equal(row.repair_state, BigInt(code), 'each Proc commits the repair fence')
          t.equal(row.scrub_next_page, 1n, 'disagreeing scrub does not advance local coverage')
          t.ok(node[role].isOpen && node[role]._fenced,
            'Proc remains inert while Gate coordinates lifecycle shutdown')
        }
        t.ok(c.errors.some((item) => item.id === node.gate.id && item.role === 'gate' &&
          item.error.code === code), 'Gate reports the agreed repair reason')
      }
      if (damaged !== 'all') {
        t.ok(c.ids.filter((id) => id !== target).every((id) =>
          meta(c.nodes.get(id)).repair_state === BigInt(Err.REPAIR_NONE)),
        'matching members remain unfenced')
      }
      t.ok(c.errors.every(({ error }) => error.code === code), 'no unrelated fatal path is needed')
    } finally { await c.close() }
    t.end()
  })
}
