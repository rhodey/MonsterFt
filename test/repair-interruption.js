import test from 'tape'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { cluster, until, pause, roles } from './helper.js'
import { databasePaths } from '../src/storage.js'
import { pinRepairImage, readRepairMarker } from '../src/repair/repair-pages.js'
import * as Err from '../src/error.js'
import { encodeFrame } from '../src/wire.js'

const appendOnLeader = async (c, payload) => {
  const end = Date.now() + 5_000
  while (Date.now() < end) {
    const leader = await until(() => c.leader(), 'leader available')
    try { return await leader.append(payload) }
    catch (err) {
      if (err?.code !== Err.NOT_LEADER) { throw err }
      await pause(10)
    }
  }
  throw new Error('timed out waiting for leader append')
}
const stopOwners = async (node) => {
  await node.gate.close().catch(() => {})
  for (const role of roles) { node[role].close() }
  await node.apply.close()
}
const diagnose = (t, c, error) => {
  t.fail(error.stack)
  console.error('interrupted repair diagnostics', c.errors.map(({ id, role, error }) =>
    [id, role, error.code, error.message]), c.warnings.slice(-8).map(({ id, role, error }) =>
    [id, role, error.code, error.message]))
}
const inventory = async (filename) => {
  const image = pinRepairImage(filename, 'db2')
  try { return await image.inventory(2) } finally { image.close() }
}

test('startup with one unreadable DB1 heals locally without entering online repair', async (t) => {
  let callbacks = 0
  const c = cluster({ opts: { repairPages: 2, repairTimeout: 10_000,
    beforeRepair() { callbacks++; return true },
  } })
  try {
    await c.open()
    await appendOnLeader(c, Buffer.alloc(16 * 1024, 17))
    await c.settled()
    const id = c.ids.find((id) => id !== c.leader().id)
    await stopOwners(c.nodes.get(id))
    const paths = databasePaths(path.join(c.directory, id))
    fs.writeFileSync(paths.procB, 'unreadable SQLite database')
    const reopened = c.makeNode(id)
    await reopened.gate.open()
    t.equal(callbacks, 0, 'single unreadable DB1 heals locally without online repair')
    t.notOk(reopened.gate.repairNeeded, 'local 2-of-3 healing clears startup cleanly')
    await appendOnLeader(c, Buffer.from('after local DB1 heal'))
    await c.settled()
    t.equal(reopened.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 2n,
      'locally healed node resumes ordinary replication and Apply')
    t.ok(roles.every((role) => reopened[role].isOpen), 'all three DB1 owners open after local healing')
  } catch (error) { diagnose(t, c, error) }
  finally { await c.close() }
  t.end()
})

for (const damaged of [['procB', 'procC'], ['apply']]) {
  test(`startup with unreadable ${damaged[0] === 'apply' ? 'DB2' : 'two DB1s'} enters repair and rejoins`, async (t) => {
    let callbacks = 0
    const c = cluster({ opts: { repairPages: 2, repairTimeout: 10_000,
      beforeRepair() { callbacks++; return true },
    } })
    try {
      await c.open()
      await c.leader().append(Buffer.alloc(96 * 1024, 17))
      await c.settled()
      const id = c.ids.find((id) => id !== c.leader().id)
      await stopOwners(c.nodes.get(id))
      const paths = databasePaths(path.join(c.directory, id))
      for (const role of damaged) { fs.writeFileSync(paths[role], 'unreadable SQLite database') }
      const failed = c.makeNode(id)
      const failure = await failed.gate.open().catch((error) => error)
      t.equal(failure.code, Err.REPAIR_CORRUPT, 'startup reports the unreadable file')
      t.ok(failed.gate.repairNeeded, 'startup failure selects the online repair path')
      await stopOwners(failed)
      const context = await failed.gate.prepareAutoRepair()
      t.equal(callbacks, 1, 'the optional callback approves after owners stop')
      const target = c.makeNode(id)
      const historyStart = c.history.length
      await target.gate.repair(context)
      const traffic = c.history.slice(historyStart)
      const status = traffic.find(({ to, message }) => to === id && message.db2)?.message
      const groupCount = status.db2.hashes.byteLength / 16
      const reads = traffic.filter(({ from, message }) => from === id && message.type === 'repair_read_db2')
      if (damaged[0] === 'apply') {
        t.equal(reads.length, groupCount, 'unreadable DB2 replaces every DB2 group')
      } else {
        t.ok(reads.length < groupCount, 'DB1 failure preserves readable DB2 for partial repair')
      }
      t.ok(traffic.some(({ from, message }) => from === id && message.type === 'repair_read_db1'),
        'DB1 is fully donated even when only DB2 was unreadable')
      t.equal(readRepairMarker(context.databasePath), null)
      await target.gate.open()
      await until(() => c.leader() && !c.nodes.get(c.leader().id).procA.engine.donor, 'repair completion')
      await appendOnLeader(c, Buffer.from('after unreadable repair'))
      await c.settled()
      t.equal(target.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 2n,
        'the repaired target resumes ordinary replication and Apply')
      t.ok(roles.every((role) => target[role].isOpen), 'all three replacement DB1 owners open')
    } catch (error) { diagnose(t, c, error) }
    finally { await c.close() }
    t.end()
  })
}

test('expired copy leaves a durable marker; restart repairs it and ignores retired page replies', async (t) => {
  let oldAttempt = null
  let firstRead = null
  let oldPage = null
  let reads = 0
  const c = cluster({ opts: { repairPages: 2, repairTimeout: 10_000 },
    transport({ message, frame }) {
      if (message.type === 'repair_read_db2' && message.session.attempt === oldAttempt) {
        if (++reads === 1) { firstRead = message.cid }
        else { return false }
      }
      if (firstRead !== null && message.cid === firstRead && message.pages) { oldPage = frame }
    },
  })
  try {
    await c.open()
    await c.leader().append(Buffer.alloc(96 * 1024, 23))
    await c.settled()
    const id = c.ids.find((id) => id !== c.leader().id)
    await stopOwners(c.nodes.get(id))
    const base = path.join(c.directory, id)
    const paths = databasePaths(base)
    fs.writeFileSync(paths.apply, 'unreadable SQLite database')
    const failed = c.makeNode(id)
    await failed.gate.open().catch(() => {})
    await stopOwners(failed)
    const context = await failed.gate.prepareAutoRepair()
    context.deadline = Date.now() + 1_500
    const interrupted = c.makeNode(id)
    const work = interrupted.gate.repair(context).catch((error) => error)
    const retired = interrupted.gate._repairTarget
    oldAttempt = retired.attempt
    await until(() => reads >= 2, 'copy reaches its interrupted second DB2 group')
    const failure = await work
    t.equal(failure.code, Err.REPAIR_TIMEOUT, 'the original target deadline expires while a group is withheld')
    t.ok(oldPage, 'a real old-session page response was retained')
    t.notOk(retired.active)
    const marker = readRepairMarker(base)
    t.equal(marker.session.attempt, oldAttempt, 'the incomplete pair remains durably marked')
    await stopOwners(interrupted)
    await until(() => c.leader() && !c.nodes.get(c.leader().id).procA.engine.donor, 'cancel releases donor')

    const restart = c.makeNode(id)
    const blocked = await restart.gate.open().catch((error) => error)
    t.equal(blocked.code, Err.REPAIR_OUTSIDE, 'restart cannot activate a partially installed pair')
    t.ok(roles.every((role) => !restart[role].store.db?.isOpen) && !restart.apply.db?.isOpen,
      'the marker blocks every normal database owner before open')
    await stopOwners(restart)
    const fresh = await restart.gate.prepareAutoRepair()
    const target = c.makeNode(id)
    await target.gate.repair(fresh)
    t.equal(readRepairMarker(base), null, 'a new successful attempt removes the marker')
    t.notEqual(target.gate._repairSession.attempt, oldAttempt, 'retry uses a new repair identity')
    await target.gate.open()
    await until(() => c.leader() && !c.nodes.get(c.leader().id).procA.engine.donor, 'fresh repair completion')
    await appendOnLeader(c, Buffer.from('after interrupted repair'))
    await c.settled()
    const before = await inventory(paths.apply)
    retired.receive(oldPage)
    target.gate.onReceive(oldPage)
    retired.close(failure)
    await pause(25)
    t.deepEqual(await inventory(paths.apply), before, 'old handlers and late page replies cannot write after activation')
    t.ok(target.gate.isOpen)
    t.equal(target.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 2n)
  } catch (error) { diagnose(t, c, error) }
  finally { await c.close() }
  t.end()
})

test('a checksummed altered page commits before full post-reopen validation rejects it', async (t) => {
  const requests = new Set()
  let changed = false
  let targetId = null
  const c = cluster({ opts: { repairPages: 8, repairTimeout: 10_000, electionTimeout: 1_500 },
    transport({ to, message }) {
      if (message.type === 'repair_read_db2') { requests.add(message.cid) }
      if (changed || to !== targetId || !requests.has(message.cid) || !message.pages) { return }
      const pattern = Buffer.alloc(32, 42)
      const selected = message.pages.find((page) => page.type === 0 && page.canonical.indexOf(pattern) >= 0)
      if (!selected) { return }
      const bytes = Buffer.from(selected.canonical)
      bytes[bytes.indexOf(pattern) + 16] ^= 1
      const pages = message.pages.map((page) => page === selected ? { ...page, canonical: bytes } : page)
      const valid = encodeFrame({ to, message: { ...message, pages } })
      const invalid = Buffer.from(valid)
      invalid[0] ^= 1
      changed = true
      // Ordinary transport damage is still rejected. Recomputing the checksum
      // deliberately models wrong page contents delivered in a valid RPC.
      c.nodes.get(to).gate.onReceive(invalid)
      c.nodes.get(to).gate.onReceive(valid)
      return false
    },
  })
  try {
    await c.open()
    await c.leader().append(Buffer.alloc(32 * 1024, 42))
    await c.settled()
    targetId = c.ids.find((id) => id !== c.leader().id)
    const old = c.nodes.get(targetId)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    fs.rmSync(old.procA.store.paths.apply)
    const context = await old.gate.prepareAutoRepair()
    const target = c.makeNode(targetId)
    const failure = await target.gate.repair(context).catch((error) => error)
    t.ok(changed, 'the test supplied a changed application-data byte')
    t.ok(c.warnings.some(({ id, error }) => id === targetId && error.code === Err.FRAME_CORRUPT),
      'a bad transport checksum is still rejected')
    t.equal(failure.code, Err.REPAIR_FAILED)
    t.equal(failure.message, 'repair pages: DB2 donation group digest differs',
      'full installed-image validation detects the changed bytes')
    const db = new DatabaseSync(databasePaths(context.databasePath).apply, { readOnly: true })
    try {
      const value = db.prepare('SELECT value FROM items WHERE id=1').get().value
      t.equal(value.length, 32 * 1024)
      t.equal(value.filter((byte) => byte !== 42).length, 1,
        'a new reader sees the changed byte, proving the page transaction committed')
      t.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok',
        'the failure is canonical-image disagreement, not a damaged SQLite structure')
    } finally { db.close() }
    t.ok(readRepairMarker(context.databasePath), 'failed validation leaves the repair marker durable')
    t.ok(roles.every((role) => !target[role].isOpen) && target.apply.db === null,
      'normal owners never start on the rejected image')
    const blocked = await target.gate.open().catch((error) => error)
    t.equal(blocked.code, Err.REPAIR_OUTSIDE, 'the marker continues to prevent normal startup')
  } catch (error) { diagnose(t, c, error) }
  finally { await c.close() }
  t.end()
})
