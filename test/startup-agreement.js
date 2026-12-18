import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { Gate } from '../src/gate.js'
import { MonsterProc } from '../src/proc.js'
import { MonsterApply } from '../src/apply.js'
import {
  ProtocolStore, databasePaths, openApplyDatabase, readDatabase, readState, stateDigest,
} from '../src/storage.js'
import { digestEntry } from '../src/utilm.js'
import { readApply } from '../src/utils.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'
import { roles, until } from './helper.js'

const nodes = ['a', 'b', 'c']

function localNode(base, options = {}) {
  const local = {}
  const sent = []
  const errors = []
  const calls = []
  const opts = {
    electionTimeout: 10_000, tickInterval: 1_000, localTimeout: 1_000,
    ...options.opts,
  }
  const localSend = (from) => (to, frame) => {
    const message = wire.decodeFrame(frame)
    const deliver = () => local[to].onReceive(frame, from)
    if (options.local?.({ from, to, message, deliver }) === false) { return }
    if (options.delayed) { setImmediate(deliver) }
    else { deliver() }
  }
  local.gate = new Gate('a', nodes, (to, frame) => {
    // Decoding verifies the checksum of every actual outbound frame.
    const { message } = wire.decodeFrame(frame)
    sent.push({ to, message })
    options.send?.({ to, message, gate: local.gate })
  }, localSend('gate'), { ...opts, firstEver: options.firstEver ?? !fs.existsSync(databasePaths(base).procA) })
  for (const role of roles) {
    local[role] = new MonsterProc(role, 'a', nodes, localSend(role), base, opts)
  }
  local.apply = new MonsterApply('a', localSend('apply'), base,
    (db, data, term, seq) => {
      calls.push({ data, seq })
      if (seq === 0n) { db.exec('CREATE TABLE items (value TEXT NOT NULL)'); return null }
      db.prepare('INSERT INTO items (value) VALUES (?)').run(data.toString())
      return data.toString()
    })
  for (const [role, component] of Object.entries(local)) {
    component.on('error', (error) => errors.push({ role, error }))
  }
  const close = async () => {
    local.gate.stop()
    for (const role of roles) { local[role].close() }
    await local.apply.close()
  }
  return { ...local, sent, errors, calls, close }
}

// An interrupted replication input left A/B ahead of C. One interior CMD bit
// was damaged in A, leaving three different complete DB1 histories.
function damagedDonor(base) {
  const seed = Buffer.alloc(16, 1)
  const stores = roles.map((role) => new ProtocolStore(role, base))
  let db2
  try {
    for (const store of stores) { store.open(seed) }
    db2 = openApplyDatabase(base, seed)
    const setup = { term: 1n, entry: Buffer.alloc(0) }
    for (const store of stores) { store.log.append(setup) }
    db2.exec('CREATE TABLE items (value TEXT NOT NULL)')
    db2.prepare('UPDATE monsterft_meta_apply SET seq = 0, entry_hash = ?, local_digest = ?')
      .run(digestEntry(1n, setup.entry), Buffer.alloc(16))
    for (const store of stores) { store.capture() }
    for (const store of stores) { store.adopt() }
    for (const store of stores) { store.reconcile() }
    const cmd = wire.encodePayload({
      type: 'cmd', items: [Buffer.from('amount=1')], matchIndex: [0n, 0n, 0n],
    })
    for (const store of stores.slice(0, 2)) {
      store.db.exec('BEGIN IMMEDIATE')
      store.log.election(2n, 'b')
      store.log.appendBatch([{ term: 1n, entry: cmd }, { term: 2n, entry: Buffer.alloc(0) }])
      store.db.exec('COMMIT')
    }
    const damaged = Buffer.from(cmd)
    damaged[damaged.indexOf(Buffer.from('amount=1')) + 7] ^= 1
    stores[0].db.prepare('UPDATE raft_log SET entry = ? WHERE seq = 1').run(damaged)
  } finally {
    for (const store of stores) { store.close() }
    db2?.close()
  }
}

for (const delayed of [false, true]) {
  test(`final DB1 agreement rejects a copy changed after capture (${delayed ? 'delayed' : 'sync'})`, async (t) => {
    for (const outlier of roles) {
      const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-adoption-agreement-'))
      const base = path.join(directory, 'db')
      const paths = databasePaths(base)
      const seed = Buffer.alloc(16, 1)
      const stores = roles.map((role) => new ProtocolStore(role, base))
      try {
        for (const store of stores) { store.open(seed) }
        openApplyDatabase(base, seed).close()
        for (const store of stores) {
          if (store.role !== outlier) { store.log.election(5n, 'b') }
        }
      } finally {
        for (const store of stores) { store.close() }
      }
      const snapshot = () => roles.map((role) => readDatabase(paths[role],
        (db) => stateDigest(readState(db))))
      const before = snapshot()
      const target = roles.find((role) => role !== outlier)
      const majority = readDatabase(paths[target], readState)
      let changed = false
      const phases = []
      const first = localNode(base, {
        delayed,
        opts: { localTimeout: 200 },
        local({ from, to, message }) {
          if (from !== 'gate') { return }
          phases.push(message.type)
          if (message.type === 'adopt' && to === target) {
            // Adoption trusts capture. The final barrier must still detect a
            // database changed at this normally quiescent phase boundary.
            first[target].log.election(6n, 'c')
            changed = true
          }
        },
      })
      let second
      try {
        const failure = await first.gate.open().then(() => null, (error) => error)
        t.ok(changed, `${outlier}: one previously matching copy changed after capture`)
        t.equal(failure?.code, Err.LOCAL_DISAGREE, 'final page disagreement prevents startup completion')
        t.ok(roles.every((role) => first[role].store._adopted),
          'each owner follows its captured copy or keep decision')
        t.ok(phases.includes('reconcile'), 'startup reaches the final agreement phase')
        t.notOk(phases.includes('ready') || phases.includes('start'),
          'disagreement prevents Apply readiness and normal protocol startup')
        const adopted = snapshot()
        t.ok(roles.filter((role) => role !== target).every((role) =>
          adopted[roles.indexOf(role)].equals(before[roles.indexOf(target)])),
        'the outlier receives the captured image and preserves an agreeing pair')
        t.equal(first.sent.length, 0, 'failed startup sends no remote RPC')
        t.equal(first.calls.length, 0, 'failed startup invokes no Apply callback')
        await first.close()

        second = localNode(base, { delayed })
        await second.gate.open()
        t.ok(roles.every((role) => second[role].log.elec.term === 5n &&
          second[role].log.elec.votedFor === 'b'), 'fresh startup retains the original majority vote')
        const recovered = snapshot()
        const expected = stateDigest({ ...majority, meta: {
          ...majority.meta, scrub_page_count: second.apply.db.prepare('PRAGMA page_count').get().page_count,
        } })
        t.ok(recovered.every((digest) => digest.equals(expected)),
          'every recovered DB1 matches the original majority plus the startup size hint')
        t.deepEqual(second.errors, [], 'replacement startup has no errors')
        t.equal(second.calls.length, 0, 'reconciliation does not invoke Apply')
      } finally {
        await first.close()
        await second?.close()
        fs.rmSync(directory, { recursive: true, force: true })
      }
    }
    t.end()
  })

  test(`missing Proc startup completion blocks remote output despite a Gate scheduling fault (${delayed ? 'delayed' : 'sync'})`, async (t) => {
    for (const missing of ['procB', 'procC']) {
      const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-startup-agreement-'))
      let held = false
      const node = localNode(path.join(directory, 'db'), {
        delayed,
        opts: { localTimeout: 200 },
        local({ from, to, message }) {
          if (from === 'gate' && to === missing && message.type === 'start') {
            held = true
            return false
          }
        },
      })
      const opening = node.gate.open().then(() => null, (error) => error)
      try {
        await until(() => held && roles.filter((role) => role !== missing)
          .every((role) => node[role].isOpen), 'two Procs started')
        // Model loss of the single-copy dispatch barrier at a real phase boundary.
        node.gate._current = null
        node.gate.onReceive(wire.encodeFrame({ to: 'a', message: {
          type: 'vote_request', from: 'b', term: 1n, termP: -1n, seqP: -1n,
        } }))
        await until(() => roles.filter((role) => role !== missing)
          .every((role) => node[role].log.elec.term === 1n), 'two Procs processed vote')
        t.equal(node.sent.length, 0, `${missing}: two durable votes cannot release an RPC`)
        t.equal((await opening).code, Err.MONSTER_ILLEGAL, 'incomplete startup fails')
        t.equal(node.sent.length, 0, 'timeout cannot release buffered outputs')
        t.equal(node.calls.length, 0, 'Apply never executes')
      } finally {
        await node.close()
        await opening
        fs.rmSync(directory, { recursive: true, force: true })
      }
    }
    t.end()
  })
}

for (const delayed of [false, true]) {
  test(`full-page capture blocks a damaged interior donor before startup (${delayed ? 'delayed' : 'sync'})`, async (t) => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-donor-agreement-'))
    const base = path.join(directory, 'db')
    damagedDonor(base)
    const paths = databasePaths(base)
    const node = localNode(base, { delayed, opts: { localTimeout: 200 } })
    const histories = () => roles.map((role) => readDatabase(paths[role], (db) =>
      db.prepare('SELECT seq, term, entry FROM raft_log ORDER BY seq').all()))
    const before = histories()
    try {
      const failure = await node.gate.open().then(() => null, (error) => error)
      t.equal(failure?.code, Err.REPAIR_CORRUPT, 'capture failure prevents startup completion')
      t.ok(node.gate.repairNeeded, 'capture corruption can enter online repair after cleanup')
      t.ok(node.errors.some(({ role, error }) => roles.includes(role) &&
        error.code === Err.REPAIR_CORRUPT && /no majority/.test(error.message)),
      'the different interior pages prevent a false A/B majority')
      t.deepEqual(histories(), before, 'no damaged donor history is copied into another owner')
      t.equal(node.calls.length, 0, 'no application callback runs')
      t.equal(node.sent.length, 0, 'no election, replication, or command output is released')
      t.equal(readDatabase(paths.apply, readApply).seq, 0n, 'DB2 receipt remains at setup')
      t.equal(readDatabase(paths.apply, (db) => db.prepare('SELECT count(*) AS n FROM items').get().n),
        0n, 'DB2 rows remain unchanged')
    } finally {
      await node.close()
      fs.rmSync(directory, { recursive: true, force: true })
    }
    t.end()
  })
}
