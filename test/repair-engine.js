import { rpcId, attemptId } from './fixtures/rpc-id.js'
import test from 'tape'
import { protocol, messages, append, record, cmd } from './fixtures/protocol.js'
import { pack } from 'msgpackr'
import { Gate } from '../src/gate.js'
import * as Err from '../src/error.js'
import * as wire from '../src/wire.js'
import * as utilr from '../src/repair/utilr.js'

const hash = (value) => Buffer.alloc(16, value)
const packHashes = (...values) => Buffer.concat(values.map((value) => hash(value)))
const page = (reply, to) => messages(reply, 'append', to).find((message) => message.data)
const envelope = (reply, type, to) => messages(reply, type, to)[0]

function fixture(nodes=['a', 'b', 'c', 'd', 'e'], options={}) {
  const f = protocol({ repairPages: 2, ...options }, nodes).leader()
  let nextCid = 0n
  const rpc = (type, fields, from=nodes.at(-1)) => f.rpc({ type, cid: ++nextCid, ...fields }, from)
  const ack = (message, from) => f.rpc({ type: 'ack', term: message.term,
    cid: message.cid, seq: message.seqP + 1n }, from)
  const receipt = f.proc.engine.lastReceipt
  const report = (fields={}) => ({ receipt, pageSize: 4096, pageCount: 4, autoVacuum: 0,
    hashes: packHashes(1, 2), ...fields })
  const local = (request, result) => f.input(`${request.type}_result`, {
    frame: wire.encodeFrame(request.type === 'repair_db2_inventory'
      ? { type: 'repair_db2_inventory_result', reply: { cid: request.cid, session: request.session, result } }
      : { type: 'ack', cid: request.cid, session: request.session, ...result }),
  })
  const pin = (request, image=report()) => local(request, {
    receipt: image.receipt, pageSize: image.pageSize, pageCount: image.pageCount, autoVacuum: image.autoVacuum,
  })
  const finishDb1 = () => {}
  return Object.assign(f, {
    rpcRepair: rpc, report, local, pin, finishDb1,
    getSession() { return f.proc.engine.donor.session },
    begin({ localReport=report(), attempt=attemptId('first'), finishLocal=true }={}) {
      // All healthy followers have the setup entry. Their repair readers may
      // become available in any order after the boundary commits.
      for (const from of nodes.slice(1, -1)) {
        const state = f.proc.engine.replication.get(from)
        if (state.cid !== null) { f.rpc({ type: 'ack', term: 1n, cid: state.cid, seq: 0n }, from) }
      }
      const proposed = rpc('repair_request', { term: f.proc.engine.term, attempt, repairPages: 2 })
      let committed
      for (const from of nodes.slice(1, f.proc.engine.quorum)) { committed = ack(page(proposed, from), from) }
      const pinRequest = envelope(committed, 'repair_db2_pin', 'apply')
      const pinned = pin(pinRequest, localReport)
      f.inventoryRequest = envelope(pinned, 'repair_db2_inventory', 'apply')
      if (finishLocal) {
        local(f.inventoryRequest, { pageCount: localReport.pageCount, hashes: localReport.hashes })
      }
      return proposed
    },
    pinned(from, image=report()) {
      return rpc('repair_pinned', { session: f.proc.engine.donor.session,
        receipt: image.receipt, pageCount: image.pageCount }, from)
    },
    vote(from, image=report()) {
      return rpc('repair_report', { session: f.proc.engine.donor.session, report: image }, from)
    },
    unavailable(from) {
      return rpc('repair_report', { session: f.proc.engine.donor.session,
        error: { code: Err.REPAIR_FAILED, message: 'reader is unavailable' } }, from)
    },
  })
}

for (const type of ['repair_pinned', 'repair_report']) {
  test(`${type} cannot hide a local command append failure`, (t) => {
    const f = fixture(['a', 'b', 'c'])
    try {
      f.begin()
      f.input('append', { clientId: rpcId('queued-command'), items: [Buffer.from('next')] })
      t.equal(f.proc.engine.commands.length, 1, 'the command waits for the repair pin quorum')
      const rows = f.rows()
      const seq = f.proc.engine.seq + 1n
      for (const proc of f.procs) {
        proc.db.exec(`CREATE TEMP TRIGGER fail_append BEFORE INSERT ON raft_log
          WHEN NEW.seq = ${seq} BEGIN SELECT RAISE(ABORT, 'repair append failed'); END`)
      }
      const reply = type === 'repair_pinned' ? f.pinned('b') : f.vote('b')
      t.equal(reply, undefined, 'the failed input publishes no peer reply')
      for (const proc of f.procs) {
        t.notOk(proc.isOpen, `${proc.role} stops instead of remaining a stalled leader`)
        t.equal(proc._fatalError.code, Err.SQLITE_ERROR)
        t.match(proc._fatalError.message, /repair append failed/)
      }
      t.equal(f.diagnostics.filter(({ type, error }) =>
        type === 'error' && error.code === Err.SQLITE_ERROR).length, 2,
      'both Procs report the local storage failure')
      t.notOk(f.diagnostics.some(({ type, error }) =>
        type === 'warn' && error.code === Err.SQLITE_ERROR), 'storage failure is not downgraded to a warning')
      t.deepEqual(f.rows(), rows, 'the failed input leaves no partial log append')
    } finally { f.close() }
    t.end()
  })
}

test('repair request rejections leave protocol processing available', (t) => {
  const f = fixture()
  const follower = protocol({ repairPages: 2 }, f.nodes, 'd').setup()
  try {
    f.begin()
    const session = f.getSession()
    const checks = [
      [f.rpcRepair('repair_read_db2', { session, group: -1 }), Err.RPC_ILLEGAL],
      [f.rpcRepair('repair_request', { term: session.term + 1n, attempt: attemptId('stale-term'),
        repairPages: 2 }), Err.TERM_DIFF],
      [f.rpcRepair('repair_request', { term: session.term, attempt: attemptId('busy'),
        repairPages: 2 }), Err.REPAIR_BUSY],
      [f.rpcRepair('repair_report', { session, report: f.report() }), Err.REPAIR_FAILED],
      [follower.rpc({ type: 'repair_request', cid: 101n, term: session.term,
        attempt: attemptId('follower-attempt'), repairPages: 2 }, 'e'), Err.NOT_LEADER],
    ]
    for (const [reply, code] of checks) { t.equal(envelope(reply, 'err', 'e').code, code) }
    t.ok([...f.procs, ...follower.procs].every((proc) => proc.isOpen), 'bad peer requests do not stop Procs')
    t.notOk([...f.diagnostics, ...follower.diagnostics].some(({ type }) => type === 'error'))
  } finally { f.close(); follower.close() }
  t.end()
})

test('repair status returns a recorded timeout without stopping the donor', (t) => {
  const f = fixture(['a', 'b', 'c'], { electionTimeout: 5000, repairTimeout: 300 })
  try {
    f.begin()
    const session = f.getSession()
    f.tick(f.proc.executor.timers.get(f.proc.engine.donor.timer).due)
    const reply = f.rpcRepair('repair_status', { term: session.term, attempt: session.attempt })
    t.equal(envelope(reply, 'err', 'c').code, Err.REPAIR_TIMEOUT)
    t.ok(f.procs.every((proc) => proc.isOpen))
    t.notOk(f.diagnostics.some(({ type }) => type === 'error'))
  } finally { f.close() }
  t.end()
})

for (const expire of [false, true]) {
  test(`repair marker commit timeout preserves leadership (${expire ? 'repair expires' : 'late commitment'})`, t => {
    const f = fixture(['a', 'b', 'c'], { appendTimeout: 60, electionTimeout: 1000, repairTimeout: 300 })
    try {
      f.rpcRepair('repair_request', { term: f.proc.engine.term, attempt: attemptId('slow-marker'),
        repairPages: 2 })
      const engine = f.proc.engine
      const donor = engine.donor
      const deadline = f.proc.executor.timers.get(donor.timer).due
      const seq = engine.seq
      const waiter = [...engine.appendWaiters].find(waiter => waiter.seq === seq)
      f.tick(f.proc.executor.timers.get(waiter.timer).due)
      t.equal(engine.state, 'leader')
      t.equal(engine.donor, donor, 'commit timeout retains the repair attempt')
      t.equal(f.proc.executor.timers.get(donor.timer).due, deadline, 'commit timeout does not renew repair')
      t.ok(f.diagnostics.some(({ type, error }) => type === 'warn' && error.code === Err.APPEND_TIMEOUT))
      let retry = page(f.tick(f.proc.executor.timems + engine.retryms), 'b')
      if (expire) {
        f.tick(deadline)
        t.equal(engine.donor, null, 'the original repair deadline retires the attempt')
        t.equal(engine.state, 'leader', 'repair expiry does not require a leadership change')
        retry = page(f.tick(f.proc.executor.timems + engine.retryms), 'b')
      }
      const committed = f.rpc({ type: 'ack', cid: retry.cid, term: engine.term, seq }, 'b')
      t.equal(engine.appliedSeq, seq, 'the original marker can still commit')
      t.equal(engine.seq, seq, 'no replacement marker was appended')
      if (expire) {
        t.equal(engine.localRepair, null, 'late commitment cannot recreate retired readers')
        t.equal(messages(committed, 'repair_db2_pin', 'apply').length, 0)
      } else {
        t.equal(engine.donor, donor)
        t.equal(engine.donor.session.seq, seq)
        t.equal(messages(committed, 'repair_db2_pin', 'apply').length, 1)
      }
      t.notOk(f.diagnostics.some(({ type }) => type === 'error'))
    } finally { f.close() }
    t.end()
  })
}

test('DB1 log reads finish in the ordinary input and use two-Proc output agreement', async (t) => {
  for (const disagree of [false, true]) {
    const f = fixture()
    const sent = []
    const reads = []
    const errors = []
    const localTypes = []
    const gate = new Gate('a', f.nodes, (to, frame) => sent.push(wire.decodeFrame(frame)),
      (role, frame) => {
        localTypes.push(wire.decodeFrame(frame).type)
        f.procs.find((proc) => proc.role === role).onReceive(frame, 'gate')
      })
    try {
      f.begin()
      f.pinned('b'); f.pinned('c'); f.vote('b'); f.vote('c')
      const session = f.getSession()
      const row = {
        seq: session.seq, term: session.term,
        prevHash: Buffer.alloc(16, 0), entry: Buffer.from('x'),
        entryHash: Buffer.alloc(16, 1),
      }
      for (const proc of f.procs) {
        proc._repair1.readLog = (identity, toSeq, maxEntries, maxBytes) => {
          reads.push({ role: proc.role, identity, toSeq, maxEntries, maxBytes, transaction: proc.db.isTransaction })
          return {
            entries: [{ ...row, entry: Buffer.from(disagree && proc.role === 'procB' ? 'y' : 'x') }],
            nextSeq: null,
          }
        }
      }
      f.onSend = (proc, reply) => gate.onReceive(wire.encodeFrame(reply), proc.role)
      gate._open = true
      gate.on('error', (error) => errors.push(error))
      const work = gate._runInput({ type: 'cluster_message', cid: rpcId('read-input'),
        tickCount: f.proc.tickCount + 1n, timems: f.proc.executor.timems,
        frame: wire.encodeFrame({ to: 'a', message: {
          from: 'e', type: 'repair_read_db1', cid: 103n, session,
          toSeq: session.seq, maxEntries: 2, maxBytes: 4096,
        } }),
      })
      t.equal(reads.length, 2, 'each Proc reads before its ordinary input returns')
      t.ok(reads.every((read) => read.transaction && read.toSeq === session.seq && read.maxEntries === 2),
        'reads run inside normal Proc input execution')
      t.deepEqual(reads.map((read) => read.identity), [session, session])
      const failure = await work.catch((error) => error)
      t.deepEqual(localTypes, ['cluster_message', 'cluster_message'],
        'log reads need no separate local work request')
      if (disagree) {
        t.equal(failure.code, Err.LOCAL_DISAGREE)
        t.deepEqual(errors.map((error) => error.code), [Err.LOCAL_DISAGREE])
        t.equal(sent.length, 0, 'disagreeing log bytes never leave Gate')
      } else {
        const reply = sent.find(({ to, message }) => to === 'e' && message.cid === 103n).message
        t.equal(reply.type, 'ack')
        t.deepEqual(reply.entries[0].entry, Buffer.from('x'))
        t.deepEqual(errors, [])
      }
    } finally { gate.stop(); f.close() }
  }
  t.end()
})

test('repair votes require distinct healthy members and quorum on both context and every group', (t) => {
  const f = fixture()
  try {
    f.begin()
    const session = f.getSession()
    const targetVote = f.rpcRepair('repair_report', { session, report: f.report() })
    t.equal(envelope(targetVote, 'err', 'e').code, Err.REPAIR_FAILED, 'the repair target is not a voter')
    f.pinned('b')
    f.pinned('c')
    f.vote('b')
    f.vote('b')
    t.equal(f.proc.engine.donor.reports.size, 2, 'duplicate reports cannot add votes')
    t.equal(f.proc.engine.donor.phase, 'voting')
    f.vote('c', f.report({ pageCount: 3 }))
    t.equal(f.proc.engine.donor.phase, 'voting', 'matching hash bytes alone cannot override page-count context')
    f.vote('d')
    t.equal(f.proc.engine.donor.phase, 'ready', 'A, B and D agree on context and all groups')
    t.deepEqual(f.proc.engine.donor.sources, [['a', 'b', 'd'], ['a', 'b', 'd']])
    t.equal(f.proc.engine.donor.nominee, 'c', 'the mismatched context nominates the first disagreeing member')
    t.deepEqual(f.proc.engine.donor.hashes, packHashes(1, 2), 'packed quorum hashes are recorded')
  } finally { f.close() }
  t.end()
})

test('three-member repair needs both normal members on every page group', (t) => {
  const f = fixture(['a', 'b', 'c'])
  try {
    f.begin()
    f.pinned('b')
    f.vote('b', f.report({ hashes: packHashes(1, 8) }))
    t.equal(f.proc.engine.donor, null, 'one disagreement makes the remaining two-member vote impossible')
    t.equal(f.proc.engine.readyRepair.success, false)
    t.equal(f.proc.engine.readyRepair.error.code, Err.REPAIR_FAILED)
    t.match(f.proc.engine.readyRepair.error.message, /group 1 has no quorum/)
    t.equal(f.proc.engine.localRepair, null, 'failed agreement releases the local snapshot')
  } finally { f.close() }
  t.end()
})

test('a losing leader can select follower-approved bytes and nominate itself for later repair', (t) => {
  const f = fixture()
  try {
    f.begin({ localReport: f.report({ hashes: packHashes(9, 2) }) })
    f.pinned('b')
    f.pinned('c')
    for (const from of ['b', 'c', 'd']) { f.vote(from) }
    const donor = f.proc.engine.donor
    t.equal(donor.phase, 'ready')
    t.deepEqual(donor.sources[0], ['b', 'c', 'd'], 'the leader cannot supply its losing page group')
    t.deepEqual(donor.sources[1], ['a', 'b', 'c', 'd'], 'matching leader pages remain preferred')
    t.equal(donor.nominee, 'a', 'the leader is nominated only for a later repair')
    const reply = f.rpcRepair('repair_read_db2', { session: donor.session, group: 0 })
    const request = envelope(reply, 'repair_fetch', 'b')
    t.equal(request.group, 0, 'the donor requests the entire group from an agreeing follower')
    t.notOk(Object.hasOwn(request, 'start'), 'group reads have no subrange offset')
    t.notOk(Object.hasOwn(request, 'count'), 'group reads have no subrange size')
    t.equal(f.proc.engine.state, 'leader', 'finding its own disagreement does not fence mid-transfer')
  } finally { f.close() }
  t.end()
})

test('a late D reader replaces unavailable C after the initial A/B/C pin quorum', (t) => {
  const f = fixture()
  const d = protocol({ repairPages: 2 }, f.nodes, 'd').setup()
  try {
    const proposed = f.begin()
    const session = f.getSession()
    f.pinned('b')
    f.pinned('c')
    t.equal(f.proc.engine.donor.phase, 'voting', 'the first pin quorum is A/B/C')
    f.vote('b')
    f.unavailable('c')
    t.equal(f.proc.engine.donor.phase, 'voting', 'C failure leaves time for D rather than fixing the voter set')
    const boundary = page(proposed, 'd')
    const committed = d.rpc({ ...boundary, commitSeq: session.seq }, 'a')
    const pin = envelope(committed, 'repair_db2_pin', 'apply')
    t.deepEqual(pin.session, session, 'D pins the same boundary when its delayed log reaches repair_begin')
    const image = f.report()
    const pinned = d.input('repair_db2_pin_result', { frame: wire.encodeFrame({
      type: 'ack', cid: pin.cid, session,
      receipt: image.receipt, pageSize: image.pageSize, pageCount: image.pageCount, autoVacuum: image.autoVacuum,
    }) })
    f.rpc(envelope(pinned, 'repair_pinned', 'a'), 'd')
    const inventory = envelope(pinned, 'repair_db2_inventory', 'apply')
    const reported = d.input('repair_db2_inventory_result', { frame: wire.encodeFrame({
      type: 'repair_db2_inventory_result', reply: { cid: inventory.cid, session,
        result: { pageCount: image.pageCount, hashes: image.hashes } },
    }) })
    f.rpc(envelope(reported, 'repair_report', 'a'), 'd')
    t.equal(f.proc.engine.donor.phase, 'ready', 'A/B/D complete voting while C and E are unavailable')
    t.deepEqual(f.proc.engine.donor.sources, [['a', 'b', 'd'], ['a', 'b', 'd']])
    t.equal(f.proc.engine.donor.session.seq, session.seq, 'replacing the participant does not move the snapshot')
  } finally { f.close(); d.close() }
  t.end()
})

test('late reports during copying still nominate disagreements and extend agreeing page sources', (t) => {
  for (const agrees of [false, true]) {
    const f = fixture()
    try {
      f.begin({ finishLocal: false })
      f.pinned('b')
      f.pinned('c')
      for (const from of ['b', 'c', 'd']) { f.vote(from) }
      const donor = f.proc.engine.donor
      t.equal(donor.phase, 'ready', 'the first full vote may precede the leader hash result')
      t.equal(donor.nominee, null)
      t.deepEqual(donor.sources, [['b', 'c', 'd'], ['b', 'c', 'd']])
      f.local(f.inventoryRequest, { pageCount: 4, hashes: packHashes(agrees ? 1 : 9, 2) })
      t.equal(f.proc.engine.donor, donor, 'the current repair continues using its established image')
      t.equal(donor.nominee, agrees ? null : 'a', 'late leader disagreement is retained for follow-up repair')
      t.deepEqual(donor.sources[0], agrees ? ['a', 'b', 'c', 'd'] : ['b', 'c', 'd'],
        'a late agreeing leader becomes a preferred page source')
      t.deepEqual(donor.sources[1], ['a', 'b', 'c', 'd'], 'late agreement can extend sources group by group')
      t.deepEqual(donor.hashes, packHashes(1, 2), 'later reports cannot change the quorum-approved hashes')
    } finally { f.close() }
  }
  t.end()
})

test('release before delayed repair_begin application retires reader creation', (t) => {
  const f = fixture()
  const d = protocol({ repairPages: 2 }, f.nodes, 'd').setup()
  try {
    const proposed = f.begin()
    const session = f.getSession()
    const release = d.rpc({ type: 'repair_release', cid: 104n, session }, 'a')
    const local = envelope(release, 'repair_db2_release', 'apply')
    t.notOk(envelope(release, 'ack', 'a'), 'release waits for Apply reader cleanup')
    const released = d.input('repair_db2_release_result', { frame: wire.encodeFrame({
      type: 'ack', cid: local.cid, session,
    }) })
    t.equal(envelope(released, 'ack', 'a').cid, 104n)
    const committed = d.rpc({ ...page(proposed, 'd'), commitSeq: session.seq }, 'a')
    t.notOk(envelope(committed, 'repair_db2_pin', 'apply'), 'the late boundary cannot ask Apply to pin')
    t.equal(d.proc.engine.localRepair, null)
    t.equal(d.proc._repair1.active, null, 'DB1 does not reopen a reader either')
    t.equal(d.proc.engine.appliedSeq, session.seq, 'retirement does not block ordinary committed progress')
  } finally { f.close(); d.close() }
  t.end()
})

test('release before a snapshot is assigned completes using the attempt identity', (t) => {
  const f = fixture()
  const d = protocol({ repairPages: 2 }, f.nodes, 'd').setup()
  try {
    const session = { leader: 'a', target: 'e', term: 1n, attempt: attemptId('uncommitted') }
    const cid = 105n
    const request = d.rpc({ type: 'repair_release', cid, session }, 'a')
    const local = envelope(request, 'repair_db2_release', 'apply')
    const reply = d.input('repair_db2_release_result', { frame: wire.encodeFrame({
      type: 'ack', cid: local.cid, session,
    }) })
    t.equal(envelope(reply, 'ack', 'a').cid, cid, 'reader release does not require a committed boundary')
    t.ok(d.procs.every((proc) => proc.engine.db2Releases.size === 0))
  } finally { f.close(); d.close() }
  t.end()
})

test('nested Apply repair errors preserve their details through Proc coordination', (t) => {
  const f = fixture()
  const d = protocol({ repairPages: 2 }, f.nodes, 'd').setup()
  try {
    f.begin()
    const session = f.getSession()
    const cid = 106n
    const request = d.rpc({ type: 'repair_release', cid, session }, 'a')
    const local = envelope(request, 'repair_db2_release', 'apply')
    const error = { code: Err.SQLITE_ERROR, sqlCode: 10, message: 'reader close failed' }
    const reply = d.input('repair_db2_release_result', { frame: wire.encodeFrame({
      type: 'err', cid: local.cid, session, ...error,
    }) })
    const reported = envelope(reply, 'err', 'a')
    t.equal(reported.cid, cid)
    t.equal(reported.code, error.code)
    t.equal(reported.sqlCode, error.sqlCode)
    t.equal(reported.message, error.message)
    t.ok(d.procs.every((proc) => proc.isOpen), 'an operation error leaves ordinary Proc execution available')
    t.ok(d.procs.every((proc) => !proc.engine.db2Releases.has(local.cid)), 'all Procs finish the failed job')
  } finally { f.close(); d.close() }
  t.end()
})

test('restart before a retired boundary cannot leave a reader held after the leader rejects it', (t) => {
  const f = fixture()
  const d = protocol({ repairPages: 2 }, f.nodes, 'd').setup()
  try {
    const proposed = f.begin()
    const session = f.getSession()
    const cancelled = f.rpcRepair('repair_cancel', { session })
    const release = envelope(cancelled, 'repair_release', 'd')
    const requested = d.rpc(release, 'a')
    const local = envelope(requested, 'repair_db2_release', 'apply')
    const released = d.input('repair_db2_release_result', { frame: wire.encodeFrame({
      type: 'ack', cid: local.cid, session,
    }) })
    f.rpc(envelope(released, 'ack', 'a'), 'd')
    t.notOk([...f.proc.engine.repairReleases.keys()].some((key) => key.endsWith(':d')),
      'the leader no longer retries D after its completed release ACK')
    d.reopen()
    const committed = d.rpc({ ...page(proposed, 'd'), commitSeq: session.seq }, 'a')
    const pin = envelope(committed, 'repair_db2_pin', 'apply')
    t.ok(pin, 'the new process can briefly pin a replayed boundary without its old in-memory retirement')
    const image = f.report()
    const pinned = d.input('repair_db2_pin_result', { frame: wire.encodeFrame({
      type: 'ack', cid: pin.cid, session,
      receipt: image.receipt, pageSize: image.pageSize, pageCount: image.pageCount, autoVacuum: image.autoVacuum,
    }) })
    const inventory = envelope(pinned, 'repair_db2_inventory', 'apply')
    const rejection = f.rpc(envelope(pinned, 'repair_pinned', 'a'), 'd')
    const error = envelope(rejection, 'err', 'd')
    t.equal(error.code, Err.REPAIR_FAILED)
    const cleanup = d.rpc(error, 'a')
    const close = envelope(cleanup, 'repair_db2_release', 'apply')
    t.ok(close, 'terminal inactive-attempt rejection requests Apply reader closure')
    t.equal(d.proc.engine.localRepair, null)
    t.equal(d.proc._repair1.active, null, 'the restarted DB1 reader also closes')
    d.input('repair_db2_release_result', { frame: wire.encodeFrame({ type: 'ack', cid: close.cid, session }) })
    const late = d.input('repair_db2_inventory_result', { frame: wire.encodeFrame({
      type: 'repair_db2_inventory_result', reply: { cid: inventory.cid, session,
        result: { pageCount: image.pageCount, hashes: image.hashes } },
    }) })
    t.notOk(envelope(late, 'repair_report', 'a'), 'a late inventory completion cannot restart reporting')
    t.equal(d.proc.engine.state, 'follower', 'cleanup leaves normal replication available')
  } finally { f.close(); d.close() }
  t.end()
})

test('repair reports retry only transient failures and use a new request CID', (t) => {
  for (const code of [Err.RPC_TIMEOUT, Err.SEND_ERROR]) {
    const f = fixture()
    const d = protocol({ repairPages: 2 }, f.nodes, 'd').setup()
    try {
      const proposed = f.begin()
      const session = f.getSession()
      const committed = d.rpc({ ...page(proposed, 'd'), commitSeq: session.seq }, 'a')
      const pin = envelope(committed, 'repair_db2_pin', 'apply')
      const image = f.report()
      const pinned = d.input('repair_db2_pin_result', { frame: wire.encodeFrame({
        type: 'ack', cid: pin.cid, session,
        receipt: image.receipt, pageSize: image.pageSize, pageCount: image.pageCount, autoVacuum: image.autoVacuum,
      }) })
      const original = envelope(pinned, 'repair_pinned', 'a')
      const failed = d.rpc({ type: 'err', cid: original.cid, term: session.term,
        code, message: 'transient delivery failure' }, 'a')
      t.notOk(envelope(failed, 'repair_pinned', 'a'), 'retry waits for retryms')
      t.ok(d.proc.engine.localRepair, 'a transient failure keeps the pinned snapshot')
      const retried = d.tick(d.proc.executor.timems + d.proc.engine.retryms)
      const next = envelope(retried, 'repair_pinned', 'a')
      t.notEqual(next.cid, original.cid, 'the retry has a fresh correlation ID')
      t.deepEqual(next.session, original.session, 'the snapshot identity remains unchanged')
      const accepted = f.rpc(next, 'd')
      d.rpc(envelope(accepted, 'ack', 'd'), 'a')
      const completed = d.tick(d.proc.executor.timems + d.proc.engine.retryms)
      t.notOk(envelope(completed, 'repair_pinned', 'a'), 'a successful report stops retries')
    } finally { f.close(); d.close() }
  }
  t.end()
})

test('duplicate repair admission preserves its deadline and old attempts remain retired', (t) => {
  const f = fixture()
  try {
    f.begin()
    const first = f.getSession()
    const timer = f.proc.engine.donor.timer
    const deadline = f.proc.executor.timers.get(timer).due
    const repeat = f.rpcRepair('repair_request', { term: first.term, attempt: first.attempt, repairPages: 2 })
    t.ok(envelope(repeat, 'ack', 'e').accepted)
    t.equal(f.proc.engine.donor.timer, timer, 'a repeated request keeps the existing timeout')
    t.equal(f.proc.executor.timers.get(timer).due, deadline)
    f.rpcRepair('repair_cancel', { session: first })
    t.equal(f.proc.engine.donor, null)

    f.rpcRepair('repair_request', { term: first.term, attempt: attemptId('second'), repairPages: 2 })
    const second = f.getSession()
    f.rpcRepair('repair_cancel', { session: second })
    t.equal(f.proc.engine.readyRepair.session.attempt, attemptId('second'))
    const stale = f.rpcRepair('repair_request', { term: first.term, attempt: first.attempt, repairPages: 2 })
    t.equal(envelope(stale, 'err', 'e').code, Err.REPAIR_FAILED, 'retirement outlives the latest completed attempt')
    t.equal(f.proc.engine.donor, null, 'a delayed old request cannot create a new pin hold')
  } finally { f.close() }
  t.end()
})

test('a restarted and reelected donor rejects admission from its previous term', (t) => {
  const f = fixture()
  try {
    f.begin()
    const first = f.getSession()
    f.rpcRepair('repair_cancel', { session: first })
    f.reopen()
    t.equal(f.proc.engine.state, 'follower', 'restart does not restore leadership')
    t.equal(f.proc.engine.repairRetired.size, 0, 'restart forgets in-memory retirement')
    f.elect()
    const engine = f.proc.engine
    t.ok(engine.term > first.term, 'reelection advances the term')
    const replication = engine.replication.get('e')
    const seq = engine.seq
    const request = { term: first.term, attempt: first.attempt, repairPages: 2 }
    for (const [term, code] of [[first.term, Err.TERM_DIFF], [engine.term + 1n, Err.TERM_DIFF],
      [undefined, Err.RPC_ILLEGAL]]) {
      const reply = f.rpcRepair('repair_request', { ...request, term })
      t.equal(envelope(reply, 'err', 'e').code, code)
      t.equal(engine.donor, null, 'invalid admission cannot create a donor operation')
      t.equal(engine.replication.get('e'), replication, 'target replication is preserved')
      t.equal(engine.seq, seq, 'invalid admission appends no repair boundary')
      t.equal(envelope(reply, 'repair_db2_pin', 'apply'), undefined, 'no snapshot work is started')
    }
    const accepted = f.rpcRepair('repair_request', { ...request, term: engine.term })
    t.ok(envelope(accepted, 'ack', 'e').accepted, 'current-term discovery can admit an attempt')
    const donor = engine.donor
    const deadline = f.proc.executor.timers.get(donor.timer).due
    const late = f.rpcRepair('repair_request', request)
    t.equal(envelope(late, 'err', 'e').code, Err.TERM_DIFF,
      'a stale request cannot use the duplicate-admission shortcut')
    t.equal(engine.donor, donor)
    t.equal(f.proc.executor.timers.get(donor.timer).due, deadline, 'the active deadline is unchanged')
  } finally { f.close() }
  t.end()
})

test('repair defaults enable bounded attempts and both options must be disabled together', (t) => {
  t.deepEqual(utilr.normalizeRepairOptions({}), { repairPages: 1_024, repairTimeout: 3_600_000 })
  t.deepEqual(utilr.normalizeRepairOptions({ repairPages: 0, repairTimeout: 0 }), { repairPages: 0, repairTimeout: 0 })
  for (const options of [{ repairPages: 0 }, { repairTimeout: 0 }, { repairPages: -1 },
    { repairPages: 1.5 }, { repairPages: 0xffffffff }, { repairTimeout: Infinity }]) {
    t.throws(() => utilr.normalizeRepairOptions(options), (error) => error.code === Err.ARGUMENT_ILLEGAL)
  }
  const f = fixture(undefined, { quorum: 5 })
  try {
    const reply = f.rpcRepair('repair_request', { term: f.proc.engine.term, attempt: attemptId('all-members'), repairPages: 2 })
    t.equal(envelope(reply, 'err', 'e').code, Err.REPAIR_FAILED, 'all-member quorum cannot exclude a repair target')
    t.equal(f.proc.engine.donor, null)
  } finally { f.close() }
  t.end()
})

test('admission retires old replication requests and repair_installed restores ordinary progress once', (t) => {
  const f = fixture()
  try {
    const old = f.proc.engine.replication.get('e')
    const oldCid = old.cid
    f.begin()
    const session = f.getSession()
    t.equal(old.cancelled, true)
    t.notOk(f.proc.engine.replication.has('e'), 'the target is absent from ordinary replication')
    t.notOk(f.proc.engine.requests.has(oldCid), 'old data request IDs are discarded')
    t.ok([...old.heartbeatCids].every((cid) => !f.proc.engine.requests.has(cid)), 'old heartbeat requests are discarded')
    const stale = f.rpc({ type: 'ack', term: session.term, cid: oldCid, seq: 0n }, 'e')
    t.equal(messages(stale, 'append', 'e').length, 0, 'old ACK cannot restart replication during repair')
    f.pinned('b'); f.pinned('c'); f.vote('b'); f.vote('c')
    const installed = f.rpcRepair('repair_installed', { session })
    const state = f.proc.engine.replication.get('e')
    t.equal(state.matchIndex, -1n, 'restored replication has unknown match progress')
    t.equal(state.nextIndex, f.proc.engine.seq + 1n, 'normal head-based starting point')
    const heartbeat = messages(installed, 'append', 'e').find((message) => !message.data)
    const caught = f.rpc({ type: 'ack', term: session.term, cid: heartbeat.cid, seq: session.seq }, 'e')
    t.ok(page(caught, 'e'), 'ordinary heartbeat starts the usual data probe')
    const cid = state.cid
    const nextIndex = state.nextIndex
    f.rpcRepair('repair_installed', { session })
    t.equal(f.proc.engine.replication.get('e'), state, 'duplicate repair_installed preserves the restored state')
    t.equal(state.cid, cid)
    t.equal(state.nextIndex, nextIndex)
    f.rpc({ type: 'ack', term: session.term, cid: oldCid, seq: session.seq }, 'e')
    t.equal(state.matchIndex, -1n, 'an old ACK cannot advance the new state')
  } finally { f.close() }
  t.end()
})

test('repair expiry starts release retries and a new term ends them', (t) => {
  const f = fixture(undefined, { electionTimeout: 5_000, appendTimeout: 20, repairTimeout: 80 })
  try {
    f.begin()
    const session = f.getSession()
    const deadline = f.proc.executor.timers.get(f.proc.engine.donor.timer).due
    const expired = f.tick(deadline)
    const release = envelope(expired, 'repair_release', 'b')
    t.ok(release, 'expiry immediately requests follower reader release')
    t.equal(f.proc.engine.donor, null)
    t.equal(f.proc.engine.readyRepair.error.code, Err.REPAIR_TIMEOUT)
    const rpcTimeout = f.proc.engine.rpcTimeout
    f.tick(deadline + rpcTimeout)
    const retried = f.tick(deadline + rpcTimeout + f.proc.engine.retryms)
    const repeat = envelope(retried, 'repair_release', 'b')
    t.ok(repeat, 'release retries continue beyond the repair deadline')
    t.notEqual(repeat.cid, release.cid)
    t.deepEqual(repeat.session, session)
    f.rpc({ type: 'append', cid: 107n, term: session.term + 1n,
      seqP: f.proc.engine.seq, termP: f.proc.engine.log.term,
      commitSeq: f.proc.engine.commitSeq, replCancelled: false }, 'b')
    t.equal(f.proc.engine.repairReleases.size, 0, 'leadership change retires release retries')
    const later = f.tick(f.proc.executor.timems + 600)
    t.equal(messages(later, 'repair_release').length, 0)
  } finally { f.close() }
  t.end()
})

test('winning groups may use different quorums and failed byte providers are skipped on later groups', (t) => {
  const f = fixture()
  try {
    f.begin({ localReport: f.report({ hashes: packHashes(9, 2) }) })
    f.pinned('b'); f.pinned('c')
    f.vote('b')
    f.vote('c', f.report({ hashes: packHashes(1, 8) })); f.vote('d')
    const donor = f.proc.engine.donor
    t.deepEqual(donor.sources, [['b', 'c', 'd'], ['a', 'b', 'd']], 'each group has its own agreeing member set')
    const initial = f.rpcRepair('repair_read_db2', { session: donor.session, group: 0 })
    const first = envelope(initial, 'repair_fetch', 'b')
    const fallback = f.rpc({ type: 'err', term: donor.session.term, cid: first.cid,
      code: Err.REPAIR_FAILED, message: 'reader closed' }, 'b')
    const replacement = envelope(fallback, 'repair_fetch', 'c')
    t.ok(replacement, 'another winning provider can replace an unavailable reader')
    const packed = {
      start: 1, count: 2, kinds: Buffer.from([0, 0]), pages: Buffer.alloc(2 * 4096),
    }
    const relayed = f.rpc({ type: 'ack', term: donor.session.term, cid: replacement.cid, ...packed }, 'c')
    const forwarded = envelope(relayed, 'ack', 'e')
    t.equal(forwarded.start, 1, 'the replacement provider supplies the entire group')
    t.equal(forwarded.count, 2)
    t.deepEqual(Buffer.from(forwarded.kinds), packed.kinds)
    t.deepEqual(Buffer.from(forwarded.pages), packed.pages)
    const next = f.rpcRepair('repair_read_db2', { session: donor.session, group: 1 })
    const local = envelope(next, 'repair_db2_read', 'apply')
    t.equal(local.group, 1, 'the leader first tries its own agreeing group')
    const unavailable = f.input('repair_db2_read_result', { frame: wire.encodeFrame({
      type: 'err', cid: local.cid, session: donor.session,
      code: Err.REPAIR_FAILED, message: 'leader reader closed',
    }) })
    t.ok(envelope(unavailable, 'repair_fetch', 'd'), 'later groups skip the previously unavailable winner')
    t.notOk(envelope(unavailable, 'repair_fetch', 'b'), 'a closed provider does not cost another request')
  } finally { f.close() }
  t.end()
})

for (const [name, code] of [['timeout', Err.RPC_TIMEOUT], ['send failure', Err.SEND_ERROR]]) {
  test(`repair fetch ${name} preserves providers and the repair deadline`, (t) => {
    const f = fixture(undefined, { electionTimeout: 10_000, appendTimeout: 100 })
    try {
      f.begin({ localReport: f.report({ hashes: packHashes(9, 9) }) })
      for (const id of ['b', 'c', 'd']) { f.pinned(id); f.vote(id) }
      const engine = f.proc.engine
      const donor = engine.donor
      const { session } = donor
      const deadline = f.proc.executor.timers.get(donor.timer).due
      const fail = (request, from) => {
        if (code === Err.RPC_TIMEOUT) {
          for (const id of ['b', 'c', 'd']) {
            for (const cid of [...engine.replication.get(id).heartbeatCids]) {
              f.rpc({ type: 'ack', cid, term: engine.term, seq: engine.seq }, id)
            }
          }
          return f.tick(f.proc.executor.timers.get(engine.requests.get(request.cid).timer).due)
        }
        return f.rpc({ type: 'err', term: session.term, cid: request.cid,
          code, message: 'transient send failure' }, from)
      }
      const packed0 = { start: 1, count: 2, kinds: Buffer.from([0, 0]), pages: Buffer.alloc(2 * 4096) }
      const packed1 = { start: 3, count: 2, kinds: Buffer.from([0, 0]), pages: Buffer.alloc(2 * 4096) }
      const initial = f.rpcRepair('repair_read_db2', { session, group: 0 })
      const firstFetch = envelope(initial, 'repair_fetch', 'b')
      t.equal(f.proc.executor.timers.get(engine.requests.get(firstFetch.cid).timer).due - f.proc.executor.timems,
        engine.rpcTimeout, 'provider fetch uses the short RPC timeout rather than appendTimeout')
      const fallback = fail(firstFetch, 'b')
      const replacement = envelope(fallback, 'repair_fetch', 'c')
      t.ok(replacement, 'the current read still tries another agreeing provider')
      const first = f.rpc({ type: 'ack', term: session.term, cid: replacement.cid, ...packed0 }, 'c')
      const firstAck = envelope(first, 'ack', 'e')
      t.equal(firstAck.start, 1)
      t.equal(firstAck.count, 2)
      t.deepEqual(Buffer.from(firstAck.pages), packed0.pages)

      let reply = f.rpcRepair('repair_read_db2', { session, group: 1 })
      const old = envelope(reply, 'repair_fetch', 'b')
      t.ok(old, 'a transient failure does not exclude B from the next group')
      for (const id of ['b', 'c', 'd']) { reply = fail(envelope(reply, 'repair_fetch', id), id) }
      t.equal(envelope(reply, 'err', 'e').code, code, 'exhausted transient attempts return a retryable error')
      t.equal(donor.unavailable.size, 0, 'healthy providers remain eligible for retry')
      t.equal(engine.donor, donor, 'temporary transport failures preserve the active repair')
      t.equal(f.proc.executor.timers.get(donor.timer).due, deadline, 'failures never renew the total deadline')

      const retry = f.rpcRepair('repair_read_db2', { session, group: 1 })
      const current = envelope(retry, 'repair_fetch', 'b')
      t.notEqual(current.cid, old.cid, 'the retry has a fresh request identity')
      const late = f.rpc({ type: 'ack', term: session.term, cid: old.cid, ...packed1 }, 'b')
      t.notOk(envelope(late, 'ack', 'e'), 'a delayed reply from the expired request is ignored')
      t.ok(engine.requests.has(current.cid), 'the current retry still awaits its own reply')
      const repaired = f.rpc({ type: 'ack', term: session.term, cid: current.cid, ...packed1 }, 'b')
      const repairedAck = envelope(repaired, 'ack', 'e')
      t.equal(repairedAck.start, 3, 'the same group succeeds on retry')
      t.equal(repairedAck.count, 2)
      t.deepEqual(Buffer.from(repairedAck.pages), packed1.pages)
      t.equal(f.proc.executor.timers.get(donor.timer).due, deadline)
    } finally { f.close() }
    t.end()
  })
}

test('whole-group reads retry independently and relay supplied bytes without another hash check', (t) => {
  const f = fixture()
  try {
    const pages = Array.from({ length: 4 }, (_, index) => ({ pgno: index + 1,
      type: 0, canonical: Buffer.alloc(4096, index) }))
    f.begin()
    f.pinned('b'); f.pinned('c'); f.vote('b'); f.vote('c')
    const donor = f.proc.engine.donor
    const requests = []
    for (const group of [0, 1, 0]) {
      const requested = f.rpcRepair('repair_read_db2', { session: donor.session, group })
      const local = envelope(requested, 'repair_db2_read', 'apply')
      requests.push(local.cid)
      t.equal(local.group, group)
      const supplied = {
        start: group * 2 + 1,
        count: 2,
        kinds: Buffer.from([0, 0]),
        pages: Buffer.alloc(2 * 4096, group),
      }
      const result = f.local(local, supplied)
      const ack = envelope(result, 'ack', 'e')
      t.equal(ack.start, supplied.start)
      t.equal(ack.count, supplied.count)
      t.deepEqual(Buffer.from(ack.pages), supplied.pages,
        'supplied pages are relayed; target validates each group digest immediately')
    }
    t.equal(new Set(requests).size, 3, 'a delayed retry performs another whole-group read from the pinned image')
    t.equal(f.proc.engine.donor, donor, 'group retries keep the same repair attempt and deadline')
  } finally { f.close() }
  t.end()
})

test('leader DB2 read failures may use follower quorum', (t) => {
  const f = fixture()
  try {
    f.begin({ finishLocal: false })
    const session = f.getSession()
    const request = f.inventoryRequest
    const error = new Err.ErrorWithCode('unreadable repair page', Err.SQLITE_ERROR)
    f.input('repair_db2_inventory_result', { frame: wire.encodeFrame({
      type: 'repair_db2_inventory_result',
      reply: { cid: request.cid, session, error: wire.errorToWire(error, false) },
    }) })
    t.ok(f.proc.engine.donor, 'a failed leader DB2 inventory is an unavailable vote')
    for (const id of ['b', 'c', 'd']) { f.pinned(id); f.vote(id) }
    t.equal(f.proc.engine.donor.phase, 'ready', 'the remaining three healthy members can agree')
    t.deepEqual(f.proc.engine.donor.sources, [['b', 'c', 'd'], ['b', 'c', 'd']])
    t.equal(f.proc.engine.donor.nominee, null, 'a missing report alone does not nominate a node')
  } finally { f.close() }
  t.end()
})

test('applyControl rejects repair_begin at seq 0 or while a CMD is pending', (t) => {
  const beginEntry = pack({
    type: 'repair_begin',
    session: { target: 'c', attempt: attemptId('bad-boundary'), leader: 'b', term: 1n },
    repairPages: 2,
  })
  {
    const f = protocol({}, ['a', 'b', 'c'])
    try {
      f.rpc(append({ seqP: -1n, termP: -1n, data: [record(1n, beginEntry)], commitSeq: 0n }), 'b')
      const err = f.diagnostics.find(({ type }) => type === 'error')?.error
      t.equal(err?.code, Err.REPAIR_CORRUPT, 'repair_begin at seq 0 promotes to REPAIR_CORRUPT')
      t.match(err?.message, /precedes setup/)
    } finally { f.close() }
  }
  {
    const f = protocol({}, ['a', 'b', 'c']).setup()
    try {
      const r = f.rpc(append({ seqP: 0n, termP: 1n, data: [record(1n, cmd())], commitSeq: 1n }), 'b')
      f.complete(messages(r, 'execute', 'apply')[0], [[0, 'ok']])
      f.rpc(append({ seqP: 1n, termP: 1n, data: [record(1n, beginEntry)], commitSeq: 2n }), 'b')
      const err = f.diagnostics.find(({ type }) => type === 'error')?.error
      t.equal(err?.code, Err.REPAIR_CORRUPT, 'repair_begin while CMD pending promotes to REPAIR_CORRUPT')
      t.match(err?.message, /CMD is pending/)
    } finally { f.close() }
  }
  t.end()
})

test('leaderChanged keeps scrubDue cleared while draining', (t) => {
  const f = protocol({ scrubPages: 1, scrubInterval: 1_000 }, ['a', 'b', 'c'])
  try {
    f.input('drain', { clientId: rpcId('drain-before-election') })
    f.leader()
    t.ok(f.procs.every((proc) => proc.engine.scrubDue === false), 'draining leader does not mark scrubDue')
  } finally { f.close() }
  t.end()
})

test('repair_status only returns readyRepair.error for the matching target, attempt, and term', (t) => {
  const f = fixture(undefined, { electionTimeout: 5_000, repairTimeout: 300 })
  try {
    f.begin()
    const session = f.getSession()
    f.tick(f.proc.executor.timers.get(f.proc.engine.donor.timer).due)
    const same = f.rpcRepair('repair_status', { term: session.term, attempt: session.attempt }, 'e')
    t.equal(envelope(same, 'err', 'e').code, Err.REPAIR_TIMEOUT, 'matching attempt receives its saved failure')
    const otherAttempt = f.rpcRepair('repair_status', { term: session.term, attempt: attemptId('other-attempt') }, 'e')
    t.equal(envelope(otherAttempt, 'err', 'e').code, Err.REPAIR_FAILED, 'different attempt does not inherit previous failure')
    const otherTarget = f.rpcRepair('repair_status', { term: session.term, attempt: session.attempt }, 'd')
    t.equal(envelope(otherTarget, 'err', 'd').code, Err.REPAIR_FAILED, 'different target does not inherit previous failure')
    const staleTerm = f.rpcRepair('repair_status', { term: session.term + 1n, attempt: session.attempt }, 'e')
    t.equal(envelope(staleTerm, 'err', 'e').code, Err.TERM_DIFF, 'mismatched term returns TERM_DIFF')
  } finally { f.close() }
  t.end()
})

test('fetchGroup rejects malformed repair_fetch ACKs and fails over to the next provider', (t) => {
  const f = fixture()
  try {
    f.begin({ localReport: f.report({ hashes: packHashes(9, 2) }) })
    for (const id of ['b', 'c', 'd']) { f.pinned(id); f.vote(id) }
    const donor = f.proc.engine.donor
    const initial = f.rpcRepair('repair_read_db2', { session: donor.session, group: 0 })
    const first = envelope(initial, 'repair_fetch', 'b')
    const fallback = f.rpc({ type: 'ack', term: donor.session.term, cid: first.cid }, 'b')
    t.ok(donor.unavailable.has('b'), 'provider sending an ACK without pages is marked unavailable')
    const replacement = envelope(fallback, 'repair_fetch', 'c')
    t.ok(replacement, 'fetchGroup fails over to the next agreeing provider')
    const packed = {
      start: 1, count: 2, kinds: Buffer.from([0, 0]), pages: Buffer.alloc(2 * 4096),
    }
    const relayed = f.rpc({ type: 'ack', term: donor.session.term, cid: replacement.cid, ...packed }, 'c')
    const ack = envelope(relayed, 'ack', 'e')
    t.equal(ack.start, 1, 'the replacement provider completes the group read')
    t.equal(ack.count, 2)
    t.deepEqual(Buffer.from(ack.pages), packed.pages)
  } finally { f.close() }
  t.end()
})

test('pumpLeader does not append repair_begin when leader is fenced or fatal during draining', (t) => {
  const f = fixture()
  try {
    f.rpcRepair('repair_request', { term: f.proc.engine.term, attempt: attemptId('draining-fenced'),
      repairPages: 2 })
    const seqBefore = f.proc.engine.seq
    for (const proc of f.procs) {
      proc.engine.donor.phase = 'draining'
      proc.engine.repairState = Err.REPAIR_NO_QUORUM
    }
    f.tick(f.proc.executor.timems + 1)
    t.equal(f.proc.engine.seq, seqBefore, 'fenced draining leader appends no repair_begin')
    t.equal(f.proc.engine.donor.phase, 'draining')
  } finally { f.close() }
  t.end()
})

test('repair_request rejects group sizes exceeding local repairPages and repair_read_db1 validates slice bounds', (t) => {
  const f = fixture()
  try {
    const tooLarge = f.rpcRepair('repair_request', {
      term: f.proc.engine.term, attempt: attemptId('too-large'), repairPages: 3,
    })
    t.equal(envelope(tooLarge, 'err', 'e').code, Err.RPC_ILLEGAL,
      'repair_request exceeding local repairPages is rejected')
    t.equal(f.proc.engine.donor, null, 'rejected repair_request does not admit a donor')
    f.begin({ localReport: f.report() })
    for (const id of ['b', 'c', 'd']) { f.pinned(id); f.vote(id) }
    const donor = f.proc.engine.donor
    const badRead = f.rpcRepair('repair_read_db1', {
      session: donor.session, toSeq: donor.session.seq + 1n, maxEntries: 10, maxBytes: 4096,
    })
    t.equal(envelope(badRead, 'err', 'e').code, Err.RPC_ILLEGAL,
      'repair_read_db1 beyond boundary seq is rejected')
  } finally { f.close() }
  t.end()
})

test('follower release retries back off up to electionTimeout until ACK, replacement, or term change', (t) => {
  // 1. Retries do not stop after 2 * electionTimeout or 8 attempts; they back off up to electionTimeout.
  const f = fixture(undefined, { electionTimeout: 1_000, appendTimeout: 20, repairTimeout: 80 })
  try {
    f.begin()
    const deadline = f.proc.executor.timers.get(f.proc.engine.donor.timer).due
    let out = f.tick(deadline)
    let rel = envelope(out, 'repair_release', 'b')
    t.ok(rel, 'initial repair_release sent on repair end')
    t.ok(rel.session.seq !== undefined, 'repair_release carries boundary seq')
    const delays = []
    for (let i = 0; i < 10; i++) {
      f.rpc({ type: 'err', cid: rel.cid, term: rel.session.term, code: Err.SEND_ERROR, message: 'offline' }, 'b')
      const timer = f.proc.engine.repairReleases.get('b')?.timer
      t.ok(timer, `attempt ${i + 1}: release timer remains armed past old caps`)
      const due = f.proc.executor.timers.get(timer).due
      delays.push(due - f.proc.executor.timems)
      rel = null
      while (f.proc.executor.timems < due) {
        const next = Math.min(due, f.proc.executor.timems + 250)
        out = f.tick(next)
        for (const peer of ['c', 'd']) {
          for (const item of messages(out, 'append', peer)) {
            f.rpc({ type: 'ack', cid: item.cid, term: f.proc.engine.term, seq: item.seqP + 1n }, peer)
          }
        }
        rel = rel ?? envelope(out, 'repair_release', 'b')
      }
      t.ok(rel, `attempt ${i + 2}: release retries until acknowledged`)
    }
    t.deepEqual(delays.slice(0, 6), [100, 200, 400, 800, 1000, 1000],
      'release retry delay doubles from retryms and caps at electionTimeout')
    f.rpc({ type: 'ack', cid: rel.cid, term: rel.session.term }, 'b')
    t.equal(f.proc.engine.repairReleases.has('b'), false, 'ACK clears the follower release')
  } finally { f.close() }

  // 2. Cancelling in PHASE_DRAINING emits no repair_release, and newer repairs replace the 1 slot per peer.
  const f2 = fixture(undefined, { electionTimeout: 5_000, appendTimeout: 20, repairTimeout: 80 })
  try {
    const attempt1 = attemptId('draining-cancel')
    f2.rpcRepair('repair_request', { term: f2.proc.engine.term, attempt: attempt1, repairPages: 2 })
    // Queue a pending CMD before cancelling? Even without one, pumpLeader appended repair_begin already;
    // cancel right after a repair that did NOT append repair_begin by blocking with a pending CMD.
    const draining = fixture(undefined, { electionTimeout: 5_000, appendTimeout: 20, repairTimeout: 80 })
    try {
      draining.input('append', { clientId: rpcId('busy'), items: [Buffer.from('item')] })
      const attempt = attemptId('blocked-in-draining')
      draining.rpcRepair('repair_request', { term: draining.proc.engine.term, attempt, repairPages: 2 })
      t.equal(draining.proc.engine.donor.phase, 'draining')
      const cancelled = draining.rpcRepair('repair_cancel', {
        session: { target: 'e', attempt, leader: 'a', term: draining.proc.engine.term },
      })
      t.equal(messages(cancelled, 'repair_release', 'b').length, 0,
        'cancelling before repair_begin is appended sends no repair_release')
      t.equal(draining.proc.engine.repairReleases.size, 0)
    } finally { draining.close() }

    // Two appended repairs in the same term keep only 1 pending release per follower (the latest seq).
    f2.rpcRepair('repair_cancel', {
      session: { target: 'e', attempt: attempt1, leader: 'a', term: f2.proc.engine.term },
    })
    const firstSeq = f2.proc.engine.repairReleases.get('b').session.seq
    const attempt2 = attemptId('second-appended')
    f2.rpcRepair('repair_request', { term: f2.proc.engine.term, attempt: attempt2, repairPages: 2 })
    f2.rpcRepair('repair_cancel', {
      session: { target: 'e', attempt: attempt2, leader: 'a', term: f2.proc.engine.term },
    })
    const secondSeq = f2.proc.engine.repairReleases.get('b').session.seq
    t.ok(secondSeq > firstSeq, 'newer repair replaces the earlier pending release for the follower')
    t.equal(f2.proc.engine.repairReleases.size, 3, 'at most one pending release per non-target follower')
  } finally { f2.close() }
  t.end()
})

test('followers do not pin DB1, auto-release DB2 on repairTimeout, and apply (term, seq) release watermarks', (t) => {
  const f = protocol({ repairPages: 2, repairTimeout: 500, electionTimeout: 5_000 }, ['a', 'b', 'c', 'd', 'e'], 'd').setup()
  try {
    const beginEntry = (attempt) => pack({
      type: 'repair_begin',
      session: { target: 'e', attempt: attemptId(attempt), leader: 'a', term: 1n },
      repairPages: 2,
    })
    // 1. Applying repair_begin on follower pins DB2 (not DB1) and arms local repairTimeout.
    const r1 = f.rpc(append({ seqP: 0n, termP: 1n, data: [record(1n, beginEntry('first'))], commitSeq: 1n }), 'a')
    t.equal(messages(r1, 'repair_db2_pin', 'apply').length, 1, 'follower requests DB2 pin')
    t.ok(f.procs.every((proc) => proc._repair1.active === null), 'follower never pins DB1 readers')
    const timer = f.proc.engine.localRepair.timer
    t.ok(timer, 'follower arms local repairTimeout timer')
    const due = f.proc.executor.timers.get(timer).due
    t.equal(due, f.proc.executor.timems + 500)
    const expired = f.tick(due)
    t.equal(f.proc.engine.localRepair, null, 'local repairTimeout clears follower localRepair')
    t.equal(messages(expired, 'repair_db2_release', 'apply').length, 1, 'local repairTimeout releases DB2 pin')

    // 2. A higher-seq repair_release releases an older active localRepair and skips intermediate repair_begins.
    const r2 = f.rpc(append({ seqP: 1n, termP: 1n, data: [record(1n, beginEntry('second'))], commitSeq: 2n }), 'a')
    const secondSession = messages(r2, 'repair_db2_pin', 'apply')[0].session
    t.equal(secondSession.seq, 2n)
    const higherSession = {
      target: 'e', attempt: attemptId('fourth'), leader: 'a', term: 1n,
      seq: 4n, hash: Buffer.alloc(16, 4),
    }
    const rel = f.rpc({ type: 'repair_release', cid: 99n, session: higherSession }, 'a')
    const db2Rel = messages(rel, 'repair_db2_release', 'apply')[0]
    t.equal(db2Rel.session.attempt, secondSession.attempt,
      'higher-seq repair_release releases the active lower-seq Apply DB2 pin')
    t.equal(f.proc.engine.localRepair, null)
    // Catching up on an intermediate repair_begin at seq 3 (<= watermark 4) skips pinning completely.
    const r3 = f.rpc(append({ seqP: 2n, termP: 1n, data: [record(1n, beginEntry('third'))], commitSeq: 3n }), 'a')
    t.equal(messages(r3, 'repair_db2_pin', 'apply').length, 0,
      'historical repair_begin at or below retiredRepair watermark is skipped')

    // 3. Stale lower-seq repair_release does NOT disturb a newer active localRepair.
    const r4 = f.rpc(append({
      seqP: 3n, termP: 1n,
      data: [record(1n, beginEntry('fourth')), record(1n, beginEntry('fifth'))],
      commitSeq: 5n,
    }), 'a')
    t.equal(messages(r4, 'repair_db2_pin', 'apply').length, 1, 'only seq 5 (> watermark 4) pins')
    t.equal(f.proc.engine.localRepair.session.seq, 5n)
    f.rpc({ type: 'repair_release', cid: 100n, session: higherSession }, 'a')
    t.equal(f.proc.engine.localRepair?.session.seq, 5n, 'stale lower-seq repair_release leaves newer localRepair active')
  } finally { f.close() }
  t.end()
})

test('donor DB2 corruption during pin/inventory/read fences REPAIR_OUTSIDE', (t) => {
  const corruptWire = () => ({ message: 'database disk image is malformed', code: Err.SQLITE_ERROR, sqlCode: 11 })

  // 1. Leader pin corruption fences REPAIR_OUTSIDE and steps down.
  const f1 = fixture()
  try {
    for (const from of f1.nodes.slice(1, -1)) {
      const state = f1.proc.engine.replication.get(from)
      if (state.cid !== null) { f1.rpc({ type: 'ack', term: 1n, cid: state.cid, seq: 0n }, from) }
    }
    const proposed = f1.rpcRepair('repair_request', {
      term: f1.proc.engine.term, attempt: attemptId('pin-corrupt'), repairPages: 2,
    })
    let committed
    for (const from of f1.nodes.slice(1, f1.proc.engine.quorum)) {
      const msg = page(proposed, from)
      committed = f1.rpc({ type: 'ack', term: msg.term, cid: msg.cid, seq: msg.seqP + 1n }, from)
    }
    const pin = envelope(committed, 'repair_db2_pin', 'apply')
    const session = pin.session
    const out = f1.input('repair_db2_pin_result', { frame: wire.encodeFrame({
      type: 'err', cid: pin.cid, session, error: corruptWire(),
    }) })
    t.equal(messages(out, 'fence', 'gate')[0]?.code, Err.REPAIR_OUTSIDE, 'leader emits REPAIR_OUTSIDE fence')
    t.equal(f1.proc.engine.repairState, Err.REPAIR_OUTSIDE)
    t.equal(f1.proc.engine.fatalError?.code, Err.REPAIR_OUTSIDE)
    t.equal(f1.proc.engine.fatalError?.sqlCode, 11)
    t.equal(f1.proc.engine.state, 'follower', 'leader steps down')
    for (const proc of f1.procs) {
      t.equal(proc.store.load().repair_state, BigInt(Err.REPAIR_OUTSIDE))
    }
  } finally { f1.close() }

  // 2. Follower inventory corruption reports failure to leader AND fences REPAIR_OUTSIDE.
  const f2 = fixture()
  const d2 = protocol({ repairPages: 2 }, f2.nodes, 'd').setup()
  try {
    const proposed = f2.begin()
    const session = f2.getSession()
    const committed = d2.rpc({ ...page(proposed, 'd'), commitSeq: session.seq }, 'a')
    const pin = envelope(committed, 'repair_db2_pin', 'apply')
    const image = f2.report()
    const pinned = d2.input('repair_db2_pin_result', { frame: wire.encodeFrame({
      type: 'ack', cid: pin.cid, session,
      receipt: image.receipt, pageSize: image.pageSize, pageCount: image.pageCount, autoVacuum: image.autoVacuum,
    }) })
    const inv = envelope(pinned, 'repair_db2_inventory', 'apply')
    const out = d2.input('repair_db2_inventory_result', { frame: wire.encodeFrame({
      type: 'repair_db2_inventory_result', reply: { cid: inv.cid, session, error: corruptWire() },
    }) })
    t.ok(envelope(out, 'repair_report', 'a')?.error, 'follower reports inventory failure to leader')
    t.equal(messages(out, 'fence', 'gate')[0]?.code, Err.REPAIR_OUTSIDE, 'follower emits REPAIR_OUTSIDE fence')
    for (const proc of d2.procs) {
      t.equal(proc.store.load().repair_state, BigInt(Err.REPAIR_OUTSIDE))
    }
  } finally { f2.close(); d2.close() }

  // 3. Follower direct read corruption replies err to leader AND fences REPAIR_OUTSIDE.
  const f3 = fixture()
  const d3 = protocol({ repairPages: 2 }, f3.nodes, 'd').setup()
  try {
    const proposed = f3.begin()
    const session = f3.getSession()
    const committed = d3.rpc({ ...page(proposed, 'd'), commitSeq: session.seq }, 'a')
    const pin = envelope(committed, 'repair_db2_pin', 'apply')
    const image = f3.report()
    const pinned = d3.input('repair_db2_pin_result', { frame: wire.encodeFrame({
      type: 'ack', cid: pin.cid, session,
      receipt: image.receipt, pageSize: image.pageSize, pageCount: image.pageCount, autoVacuum: image.autoVacuum,
    }) })
    const inv = envelope(pinned, 'repair_db2_inventory', 'apply')
    d3.input('repair_db2_inventory_result', { frame: wire.encodeFrame({
      type: 'repair_db2_inventory_result',
      reply: { cid: inv.cid, session, result: { pageCount: image.pageCount, hashes: image.hashes } },
    }) })
    const fetched = d3.rpc({ type: 'repair_fetch', cid: 77n, session, group: 0 }, 'a')
    const readReq = envelope(fetched, 'repair_db2_read', 'apply')
    const out = d3.input('repair_db2_read_result', { frame: wire.encodeFrame({
      type: 'err', cid: readReq.cid, session, error: corruptWire(),
    }) })
    t.equal(envelope(out, 'err', 'a')?.cid, 77n, 'follower replies err to leader repair_fetch')
    t.equal(messages(out, 'fence', 'gate')[0]?.code, Err.REPAIR_OUTSIDE, 'follower emits REPAIR_OUTSIDE fence')
    for (const proc of d3.procs) {
      t.equal(proc.store.load().repair_state, BigInt(Err.REPAIR_OUTSIDE))
    }
  } finally { f3.close(); d3.close() }
  t.end()
})
