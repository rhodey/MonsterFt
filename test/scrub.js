import test from 'tape'
import { DatabaseSync } from 'node:sqlite'
import { unpack } from 'msgpackr'
import { protocol } from './fixtures/protocol.js'
import { cluster, until, pause, roles } from './helper.js'
import { readDatabase } from '../src/storage.js'
import { readMeta, updateMeta } from '../src/utils.js'
import { decodeFrame } from '../src/wire.js'
import * as Err from '../src/error.js'

const command = (value = 'item') => Buffer.from(value)
const pageCount = (db) => Number(db.prepare('PRAGMA page_count').get().page_count)
const meta = (node) => readDatabase(node.procA.store.paths.procA, readMeta)
const progress = (node) => {
  const row = meta(node)
  return [row.scrub_next_page, row.scrub_cycle_end]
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
          { pages: 4_096, interval: 4_000 }, 'Proc uses the default scrub schedule')
        t.deepEqual(node[role].engine.keep,
          { target: 400_000n, trigger: 410_000n }, 'Proc enables default retention')
      }
      t.equal(c.calls.filter((call) => call.id === node.gate.id && call.seq > 0n).length, 0,
        'the initial internal scrub does not call the application')
    }
    const leader = c.leader()
    t.equal((await leader.append(command('default command')))[1], 'default command',
      'application commands still complete with both features enabled')
    await until(() => [...c.nodes.values()].every((node) => scrubEntries(node).length === 2),
      'default timer interval scrub on every member', 10_000)
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('scrub cycles keep their boundary while DB2 grows and use refreshed size on wrap', async (t) => {
  const c = cluster({
    opts: { scrubPages: 1, scrubInterval: 100 },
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
    await waitProgress(c, (row) => row.scrub_next_page === 2n)
    await c.leader().append(command('grow'))
    const leader = c.nodes.get(c.leader().id)
    const first = scrubEntries(leader)[0].entry.scrub
    const enlarged = pageCount(leader.apply.db)
    t.ok(enlarged > first.cycleEnd, 'DB2 grew after the startup count initialized this cycle')
    for (let page = 2; page <= first.cycleEnd; page++) {
      await waitProgress(c, (row) =>
        row.scrub_next_page === BigInt(page === first.cycleEnd ? 1 : page + 1))
    }
    const cycle = scrubEntries(leader).map(({ entry }) => entry.scrub)
    t.deepEqual(cycle.map((step) => step.start),
      Array.from({ length: first.cycleEnd }, (_, index) => index + 1),
      'the first cycle covers each original page once')
    t.ok(cycle.every((step) => step.cycleEnd === first.cycleEnd),
      'refreshed size does not keep moving an existing cycle boundary')
    await waitProgress(c, (row) => row.scrub_next_page === 2n)
    const next = scrubEntries(leader).at(-1).entry.scrub
    t.equal(next.start, 1)
    t.equal(next.cycleEnd, enlarged, 'the next cycle includes pages learned from scrub completions')
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('a busy application queue cannot postpone a due scrub', (t) => {
  const f = protocol({ scrubPages: 1, scrubInterval: 1_000, keepTarget: 0 }).leader()
  try {
    const engine = f.proc.engine
    // Enqueue application command while initial scrub is in flight; then make the timer due.
    f.rpc({ type: 'fwd_cmd', cid: 99n, term: engine.term, items: [command('queued-0')] }, 'b')
    for (const proc of f.procs) { proc.engine.scrubDue = true }
    const next = engine.nextCommand(null)
    t.ok(next?.scrub, 'due scrub takes priority over queued application command')
    t.equal(engine.commands.length, 1, 'queued application command stays queued')
  } finally { f.close() }
  t.end()
})

test('scrub progress survives pruning, whole-cluster restart, and leadership replacement', async (t) => {
  const c = cluster({ opts: {
    scrubPages: 1, scrubInterval: 60_000, keepTarget: 2, keepTrigger: 5,
  } })
  try {
    await c.open()
    await waitProgress(c, (row) => row.scrub_next_page === 2n)
    for (let i = 0; i < 5; i++) { await c.leader().append(command(`before-${i}`)) }
    await c.settled()
    const before = progress(c.nodes.get(c.leader().id))
    t.ok([...c.nodes.values()].every((node) => node.procA.log.begin > 0n),
      'retention already removed early history')
    t.ok([...c.nodes.values()].every((node) => scrubEntries(node).length === 0),
      'even the last scrub CMD has been pruned before restart')
    await Promise.all(c.gates().map((gate) => gate.close()))
    c.ids.forEach(c.makeNode)
    await c.open()
    await c.settled()
    const leader = c.leader()
    const nextOf = (p) => {
      const end = p[1] === 0n ? BigInt(pageCount(c.nodes.get(leader.id).apply.db)) : p[1]
      return p[0] >= end ? 1n : p[0] + 1n
    }
    const afterRestart = nextOf(before)
    await waitProgress(c, (row) => row.scrub_next_page === afterRestart)
    const step = scrubEntries(c.nodes.get(leader.id)).at(-1).entry.scrub
    t.equal(step.start, Number(before[0]), 'restart continues the saved cycle')
    if (before[1] > 0n) { t.equal(step.cycleEnd, Number(before[1])) }
    const beforeReplace = progress(c.nodes.get(leader.id))
    const afterReplace = nextOf(beforeReplace)
    const oldLeader = leader
    await oldLeader.close()
    const replacement = await until(() => c.leader([oldLeader.id]), 'replacement leader')
    await waitProgress(c, (row) => row.scrub_next_page === afterReplace)
    const nextStep = scrubEntries(c.nodes.get(replacement.id)).at(-1).entry.scrub
    t.equal(nextStep.start, Number(beforeReplace[0]), 'replacement leader continues the saved cycle')
    if (beforeReplace[1] > 0n) { t.equal(nextStep.cycleEnd, Number(beforeReplace[1])) }
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})

test('timer scrubs cover an idle database without application callbacks', async (t) => {
  const c = cluster({ opts: { scrubPages: 1, scrubInterval: 200 } })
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
  const c = cluster({ opts: { scrubPages: 1, scrubInterval: 60_000 } })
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

test('drain waits for a pending scrub decision and cancels future timer scrubs', async (t) => {
  let heldId = null
  let held = null
  const requests = []
  const c = cluster({
    opts: { scrubPages: 1, scrubInterval: 500 },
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
  const c = cluster({ opts: { scrubPages: 2, scrubInterval: 150 } })
  try {
    await c.open()
    const pages = pageCount(c.nodes.get(c.leader().id).apply.db)
    await Promise.all(c.gates().map((gate) => gate.close()))
    // Model the durable cursor left after a common truncation. This deliberately
    // changes protocol fixture state; it does not claim VACUUM support.
    for (const node of c.nodes.values()) {
      for (const role of roles) {
        const db = new DatabaseSync(node[role].store.paths[role], { readBigInts: true })
        try {
          db.exec('PRAGMA synchronous=FULL')
          updateMeta(db, {
            scrub_next_page: BigInt(pages + 1),
            scrub_cycle_end: BigInt(pages + 2),
            scrub_page_count: BigInt(pages + 2),
          })
        } finally { db.close() }
      }
    }
    c.ids.forEach(c.makeNode)
    await c.open()
    for (const node of c.nodes.values()) {
      t.equal(meta(node).scrub_page_count, BigInt(pages), 'startup refreshes the stale size hint')
      t.ok(meta(node).scrub_cycle_end === BigInt(pages + 2) || meta(node).scrub_cycle_end === 0n,
        'startup preserves the existing cycle until its final step finishes')
    }
    await waitProgress(c, (row) => row.scrub_next_page === 1n && row.scrub_cycle_end === 0n)
    const leader = c.nodes.get(c.leader().id)
    const missing = scrubEntries(leader).at(-1).entry.scrub
    t.deepEqual(missing, { start: pages + 1, count: 2, cycleEnd: pages + 2 },
      'all members execute the committed missing-page range without clipping it')
    await waitProgress(c, (row) => row.scrub_next_page === 3n)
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
  const commits = new Map()
  const c = cluster({
    opts: { scrubPages: 1, scrubInterval: 200 },
    local({ id, from, to, frame }) {
      const decoded = decodeFrame(frame)
      const message = decoded.to === 'apply' ? decoded.message : decoded
      if (from === 'gate' && to === 'apply' && message.scrub) {
        requests.push({ id, seq: message.seq })
      }
      if (from === 'gate' && to === 'apply' && message.type === 'commit' &&
          requests.some((request) => request.id === id && request.seq === message.seq)) {
        commits.set(message.cid, message.seq)
      }
      if (id === heldId && from === 'apply' && message.type === 'ack' && !message.receipt &&
          commits.has(message.cid)) {
        heldReply = { receipt: { seq: commits.get(message.cid) } }
        return false
      }
    },
  })
  try {
    await c.open()
    await waitProgress(c, (row) => row.scrub_next_page === 2n)
    heldId = c.leader().id
    await until(() => heldReply !== null, 'scrub receipt committed but completion held')
    const seq = heldReply.receipt.seq
    await until(() => [...c.nodes.values()].filter((node) => node.gate.id !== heldId)
      .every((node) => meta(node).scrub_next_page === 3n ||
        node.procA.engine.pendingCommand?.cmdSeq === seq), 'peer scrub receipts')
    const original = c.nodes.get(heldId)
    t.ok(meta(original).receipt_seq < seq, 'DB1 has not imported the held Apply commit receipt')
    await original.gate.close()
    const replacement = await until(() => c.leader([heldId]), 'replacement resolves inherited scrub')
    await waitProgress(c, (row) => row.scrub_next_page === 3n)
    const recoveringId = heldId
    heldId = null
    const reopened = c.makeNode(recoveringId)
    await reopened.gate.open()
    await until(() => meta(reopened).scrub_next_page === 3n &&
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
    const c = cluster({ opts: { scrubPages: 1, scrubInterval: 150 } })
    try {
      await c.open()
      await waitProgress(c, (row) => row.scrub_next_page === 2n)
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
