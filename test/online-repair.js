import test from 'tape'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { cluster, until, roles } from './helper.js'
import { readRepairMarker } from '../src/repair/repair-pages.js'
import { ProtocolStore, databasePaths } from '../src/storage.js'
import { computeElectionHash } from '../src/log.js'
import { createApply } from '../src/utils.js'
import * as Err from '../src/error.js'

const command = (value) => Buffer.from(value)
const stopOwners = async (node) => {
  await node.gate.close().catch(() => {})
  for (const role of roles) { node[role].close() }
  await node.apply.close()
}

test('online repair replaces DB1, repairs only changed DB2 groups, and rejoins normal Raft', async (t) => {
  let disagree = null
  let concurrent = null
  const requests = new Map()
  const dropped = new Set()
  const c = cluster({ opts: { repairPages: 2, repairTimeout: 15_000, appendTimeout: 300, electionTimeout: 1_500 },
    transport({ message }) {
      if (message.type.startsWith('repair_')) { requests.set(message.cid, message.type) }
      if (message.type === 'repair_read_db1' && concurrent === null) {
        concurrent = c.leader().append(command('during repair'))
      }
      const type = requests.get(message.cid)
      if (message.type === 'ack' && ['repair_read_db1', 'repair_read_db2', 'repair_installed', 'repair_release'].includes(type) &&
          !dropped.has(type)) { dropped.add(type); return false }
    },
    apply(id, db, buffer, term, seq) {
      if (seq === 0n) { db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT'); return null }
      db.prepare('INSERT INTO items(value) VALUES(?)').run(buffer)
      return id === disagree ? 'different result' : buffer.length
    },
  })
  try {
    await c.open()
    await c.leader().append(Buffer.alloc(64 * 1024, 42))
    await c.settled()
    const targetId = c.ids.find((id) => id !== c.leader().id)
    const old = c.nodes.get(targetId)
    disagree = targetId
    await c.leader().append(command('fence target'))
    await until(() => old.gate.repairNeeded && !old.gate.isOpen, 'target repair fence')
    await stopOwners(old)
    disagree = null
    const context = await old.gate.prepareAutoRepair()
    t.equal(context.reason.code, Err.REPAIR_OUTSIDE)
    const target = c.makeNode(targetId)
    await target.gate.repair(context)
    t.equal(readRepairMarker(context.databasePath), null, 'validated installation removes its marker')
    t.ok(roles.every((role) => !target[role].isOpen) && target.apply.db === null,
      'repair completes before replacement database owners open')
    const copies = c.history.filter(({ from, message }) => from === targetId && message.type === 'repair_read_db1')
    t.ok(copies.length > 0, 'DB1 is streamed from the leader')
    const status = c.history.find(({ to, message }) => to === targetId && message.db2)?.message
    const db2Reads = c.history.filter(({ from, message }) => from === targetId && message.type === 'repair_read_db2')
    const uniqueGroups = new Set(db2Reads.map(({ message }) => message.group))
    t.ok(uniqueGroups.size > 0 && uniqueGroups.size < status.db2.hashes.byteLength / 16,
      'only changed DB2 groups need copying')
    await target.gate.open()
    await until(() => !c.nodes.get(c.leader().id).procA.engine.donor, 'ready releases donor')
    await concurrent
    const leader = await until(() => c.leader(), 'committed leader after repair')
    await leader.append(command('after repair'))
    await c.settled()
    t.equal(target.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 4n,
      'normal replication resumes immediately after activation')
    await until(() => [...c.nodes.values()].every((node) => node.apply._repair.snapshot === null &&
      !node.apply._repair.isReaderOpen) && dropped.has('repair_release'), 'snapshot release')
    t.deepEqual([...dropped].sort(), ['repair_installed', 'repair_read_db1', 'repair_read_db2', 'repair_release'],
      'lost transfer, activation and release ACKs all recover')
  } catch (error) {
    t.fail(error.stack)
    console.error('repair diagnostics', c.errors.map(({ id, role, error }) => [id, role, error.code, error.message]),
      c.warnings.slice(-12).map(({ id, role, error }) => [id, role, error.code, error.message]))
  } finally { await c.close() }
  t.end()
})

test('lost installed notifications can elect a new leader and release every repair reader', async (t) => {
  let notifications = 0
  const c = cluster({ opts: { repairPages: 2, repairTimeout: 15_000,
    appendTimeout: 1_500, electionTimeout: 500 },
    transport({ message }) {
      if (message.type === 'repair_installed') { notifications++; return false }
    },
  })
  try {
    await c.open()
    await c.leader().append(command('before repair'))
    await c.settled()
    const leader = c.leader()
    const term = leader.term
    const targetId = c.ids.find((id) => id !== leader.id)
    const old = c.nodes.get(targetId)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    const context = await old.gate.prepareAutoRepair()
    const target = c.makeNode(targetId)
    await target.gate.repair(context)
    const donors = [...c.nodes.values()].filter((node) => node.gate.id !== targetId)
    const followers = donors.filter((node) => node.gate.id !== leader.id)
    t.ok(followers.every((node) => roles.every((role) => node[role]._repair1.active === null)),
      'followers do not pin DB1 readers during online repair')
    const readers = [
      ...roles.map((role) => c.nodes.get(leader.id)[role]._repair1.active),
    ]
    t.equal(readers.length, 2, 'leader holds two DB1 readers')
    t.ok(readers.every((image) => image.db.isOpen), 'DB1 repair readers remain open until completion is learned')
    t.ok(donors.every((node) => node.apply._repair.isReaderOpen), 'each donor/verifier holds one DB2 reader')
    await target.gate.open()
    t.equal(notifications, 1, 'the first installed request is lost before reaching the donor')
    t.ok(c.nodes.get(leader.id).procA.engine.donor, 'the donor still holds the admitted repair')
    await until(() => c.leader()?.term > term, 'election after lost installed notifications')
    await until(() => donors.every((node) => node.apply._repair.snapshot === null &&
      !node.apply._repair.isReaderOpen &&
      roles.every((role) => node[role]._repair1.active === null && node[role].engine.localRepair === null)),
    'all repair snapshots released after the election')
    t.ok(notifications > 1, 'the short RPC timeout permits retries before the election')
    t.ok(readers.every((image) => !image.db.isOpen), 'all captured SQLite reader connections are closed')
    t.equal(c.nodes.get(leader.id).procA.engine.donor, null, 'the old leader abandons its donor operation')
    t.notOk(c.history.some(({ message }) => message.type === 'repair_release'),
      'each member releases locally on term change without a release RPC')
    t.ok(target.gate.isOpen && !target.gate.repairNeeded, 'the activated target remains in normal operation')
    t.equal(readRepairMarker(context.databasePath), null, 'the election does not undo activation')
    const continued = await c.leader().append(command('after lost installed request'))
    await until(() => [...c.nodes.values()].every((node) =>
      node.apply.db.prepare('SELECT count(*) AS n FROM items').get().n === 2n), 'replication after election')
    await c.settled()
    t.equal(continued[1], 'after lost installed request')
    t.deepEqual(target.apply.db.prepare('SELECT value FROM items ORDER BY id').all()
      .map((row) => Buffer.from(row.value).toString()), ['before repair', 'after lost installed request'],
    'the repaired target preserves its data and applies subsequent commands')
  } catch (error) { t.fail(error.stack) }
  finally { await c.close() }
  t.end()
})

test('a lost installed request retries before the target election timeout', async (t) => {
  let notifications = 0
  const c = cluster({ opts: { repairPages: 2, repairTimeout: 15_000,
    appendTimeout: 1_500, electionTimeout: 500 },
    transport({ message }) {
      if (message.type === 'repair_installed' && ++notifications === 1) { return false }
    },
  })
  try {
    await c.open()
    await c.settled()
    const leader = c.leader()
    const term = leader.term
    const targetId = c.ids.find((id) => id !== leader.id)
    const old = c.nodes.get(targetId)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    const target = c.makeNode(targetId)
    await target.gate.repair(await old.gate.prepareAutoRepair())
    await target.gate.open()
    await until(() => !c.nodes.get(leader.id).procA.engine.donor, 'installed retry restores replication')
    await until(() => [...c.nodes.values()].every((node) => node.apply._repair.snapshot === null), 'reader release')
    t.equal(notifications, 2, 'one lost request needs one short-timeout retry')
    t.equal(leader.term, term, 'the retry completes before another election')
    t.ok(target.gate.isOpen && !target.gate.repairNeeded)
    await leader.append(command('after installed retry'))
    await c.settled()
    t.equal(target.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 1n)
  } catch (error) { t.fail(error.stack) }
  finally { await c.close() }
  t.end()
})

test('a whole-group deadline leaves time for a healthy fallback after a lost provider reply', async (t) => {
  let blocked = null
  const fetches = new Map()
  const c = cluster({ ids: ['a', 'b', 'c', 'd', 'e'],
    opts: { repairPages: 256, repairTimeout: 4_000, electionTimeout: 500, appendTimeout: 100 },
    transport({ to, message, deliver }) {
      if (message.type === 'repair_fetch') {
        blocked ??= to
        fetches.set(message.cid, to)
        if (to === blocked) { return false }
      }
      if (message.type === 'ack' && fetches.has(message.cid)) {
        setTimeout(deliver, 75)
        return false
      }
    },
    apply(id, db, buffer, term, seq) {
      if (seq === 0n) {
        db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT')
        db.prepare('INSERT INTO items(value) VALUES(?)').run(Buffer.alloc(64 * 1024, 42))
        return null
      }
      return null
    },
  })
  try {
    await c.open()
    await c.settled()
    const leader = c.leader()
    const leaderNode = c.nodes.get(leader.id)
    const targetId = c.ids.find((id) => id !== leader.id)
    const old = c.nodes.get(targetId)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    fs.rmSync(old.procA.store.paths.apply)
    leaderNode.apply.db.exec("UPDATE items SET value = CAST(replace(CAST(value AS TEXT), '*', '!') AS BLOB)")
    const target = c.makeNode(targetId)
    const context = await old.gate.prepareAutoRepair()
    await target.gate.repair(context)
    const reads = c.history.filter(({ from, message }) => from === targetId && message.type === 'repair_read_db2')
    t.equal(reads.length, 1, 'the fallback response arrives within the original whole-group request')
    t.equal(fetches.size, 2, 'one silent provider is followed by a healthy provider')
    t.equal(new Set(fetches.values()).size, 2)
    t.equal(readRepairMarker(context.databasePath), null, 'the completed copy passes final validation')
    await target.gate.open()
    t.equal(target.apply.db.prepare('SELECT value FROM items').get().value[0], 42,
      'the target installs the quorum-winning follower bytes')
  } catch (error) { t.fail(error.stack) }
  finally { await c.close() }
  t.end()
})

test('a five-member repair relays the winning follower pages when its leader disagrees', async (t) => {
  const repairPages = 512
  const c = cluster({ ids: ['a', 'b', 'c', 'd', 'e'],
    opts: { repairPages, repairTimeout: 15_000, electionTimeout: 1_500 },
    apply(id, db, buffer, term, seq) {
      if (seq === 0n) {
        db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT')
        db.prepare('INSERT INTO items(value) VALUES(?)').run(Buffer.alloc(3 * 1024 * 1024, 42))
        return null
      }
      db.prepare('INSERT INTO items(value) VALUES(?)').run(buffer)
      return buffer.length
    },
  })
  try {
    await c.open()
    await c.leader().append(Buffer.alloc(2 * 1024 * 1024, 42))
    await c.settled()
    const leader = c.leader()
    const leaderNode = c.nodes.get(leader.id)
    const targetId = c.ids.find((id) => id !== leader.id)
    const old = c.nodes.get(targetId)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    fs.rmSync(old.procA.store.paths.apply)
    leaderNode.apply.db.exec("UPDATE items SET value = CAST(replace(CAST(value AS TEXT), '*', '!') AS BLOB)")
    const context = await old.gate.prepareAutoRepair()
    const target = c.makeNode(targetId)
    await target.gate.repair(context)
    const status = c.history.find(({ to, message }) => to === targetId && message.db2).message
    const groupCount = status.db2.hashes.byteLength / 16
    const reads = c.history.filter(({ from, message }) => from === targetId && message.type === 'repair_read_db2')
    t.equal(reads.length, groupCount, 'one target RPC transfers each whole DB2 replacement group')
    t.deepEqual(reads.map(({ message }) => message.group), Array.from({ length: groupCount }, (_, i) => i))
    t.ok(reads.every(({ message }) => !('start' in message) && !('count' in message)),
      'DB2 requests identify a group without subranges')
    const first = c.history.find(({ message }) => message.cid === reads[0].message.cid && message.pages).message
    t.equal(first.count, repairPages, 'one target reply carries all 512 pages')
    const fetches = c.history.filter(({ from, message }) => from === leader.id && message.type === 'repair_fetch')
    t.ok(fetches.length > 0, 'leader fetches a quorum-approved group from a follower')
    t.equal(new Set(fetches.map(({ message }) => message.group)).size, fetches.length,
      'each relayed group needs one follower RPC')
    t.ok(fetches.every(({ message }) => !('start' in message) && !('count' in message)),
      'follower requests also identify complete groups')
    const relayed = c.history.find(({ message }) => message.cid === fetches[0].message.cid && message.pages).message
    t.equal(relayed.count, repairPages, 'one follower reply carries all 512 pages')
    const db1Read = c.history.find(({ from, message }) => from === targetId && message.type === 'repair_read_db1').message
    t.ok(db1Read.maxEntries >= 1 && db1Read.maxBytes >= 1, 'DB1 donation uses logical log-slice bounds')
    await target.gate.open()
    await until(() => leaderNode.procA.engine.donor === null, 'repair activation')
    t.equal(target.apply.db.prepare('SELECT value FROM items').get().value[0], 42,
      'the repaired target has the winning bytes, not its donor’s damaged bytes')
    await leader.append(command('replication after repair'))
    await until(() => leader.repairNeeded, 'opportunistic leader nomination')
    t.equal(leader._repairReason.code, Err.REPAIR_OUTSIDE, 'fresh replication progress triggers the nominated leader fence')
    const nominations = c.events.filter(({ type, event }) => type === 'cmd' && event.cmdCount === 0)
    t.ok(nominations.length > 0, 'repair nomination uses the ordinary committed CMD machinery')
    await stopOwners(leaderNode)
    await until(() => c.leader([leader.id]), 'successor resolves the nominated leader’s CMD')
    await c.settled()
    const nextContext = await leader.prepareAutoRepair()
    const nextTarget = c.makeNode(leader.id)
    await nextTarget.gate.repair(nextContext)
    await nextTarget.gate.open()
    const successor = await until(() => c.leader(), 'leader after second repair')
    await until(() => c.nodes.get(successor.id).procA.engine.donor === null, 'second activation')
    await successor.append(command('after both repairs'))
    await c.settled()
    t.equal(nextTarget.apply.db.prepare('SELECT value FROM items ORDER BY id LIMIT 1').get().value[0], 42,
      'the former donor is repaired by its successor')
    t.notOk(nextTarget.gate.repairNeeded, 'the inherited nomination is resolved before the new donated boundary')
    t.equal(nextTarget.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 4n,
      'successive repairs preserve application commands without replay')
  } catch (error) {
    t.fail(error.stack)
    console.error('five-node repair diagnostics', c.errors.map(({ id, role, error }) => [id, role, error.code, error.message]),
      c.warnings.slice(-12).map(({ id, role, error }) => [id, role, error.code, error.message]))
  } finally { await c.close() }
  t.end()
})

test('a 32-page group with 64 KiB SQLite pages is transferred in one RPC', async (t) => {
  const c = cluster({ opts: { firstEver: false, repairPages: 32, repairTimeout: 15_000, electionTimeout: 1_500 },
    apply(id, db, buffer, term, seq) {
      if (seq === 0n) {
        db.exec(`CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB NOT NULL) STRICT;
          INSERT INTO items(value) VALUES(zeroblob(3145728))`)
        return null
      }
      db.prepare('INSERT INTO items(value) VALUES(?)').run(buffer)
      return buffer.length
    },
  })
  try {
    for (const id of c.ids) {
      const base = path.join(c.directory, id)
      const seed = Buffer.alloc(16, 7)
      for (const role of roles) {
        const store = new ProtocolStore(role, base)
        store.open(seed, true)
        store.close()
      }
      const db = new DatabaseSync(databasePaths(base).apply)
      try {
        db.exec('PRAGMA page_size=65536; PRAGMA journal_mode=WAL; BEGIN IMMEDIATE')
        createApply(db, seed)
        db.exec('COMMIT')
      } finally { db.close() }
    }
    await c.open()
    const id = c.ids.find((candidate) => candidate !== c.leader().id)
    const old = c.nodes.get(id)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    fs.rmSync(old.procA.store.paths.apply)
    const target = c.makeNode(id)
    await target.gate.repair(await old.gate.prepareAutoRepair())
    const status = c.history.find(({ to, message }) => to === id && message.db2).message
    t.equal(status.db2.pageSize, 65536)
    const reads = c.history.filter(({ from, message }) => from === id && message.type === 'repair_read_db2')
    t.equal(reads.length, status.db2.hashes.byteLength / 16, 'each configured group is one request at this page size too')
    const first = c.history.find(({ message }) => message.cid === reads[0].message.cid && message.pages)
    t.equal(first.message.count, 32)
    t.equal(first.message.pages.byteLength, 2 * 1024 * 1024,
      'the 2 MiB group is not split by a byte cap')
    t.ok(first.frame.length > 2 * 1024 * 1024, 'the ordinary RPC checksum and framing wrap the complete group')
    await target.gate.open()
    await until(() => !c.nodes.get(c.leader().id).procA.engine.donor, '64 KiB repair activation')
    await c.leader().append(command('after 64 KiB repair'))
    await c.settled()
    t.equal(target.apply.db.prepare('PRAGMA page_size').get().page_size, 65536n)
    t.equal(target.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 2n)
  } catch (error) { t.fail(error.stack) }
  finally { await c.close() }
  t.end()
})

test('retention can overtake repair and any resulting fence requires a fresh repair boundary', async (t) => {
  let held = null
  let hold = true
  const c = cluster({ opts: { repairPages: 2, repairTimeout: 15_000,
    keepTarget: 6, keepTrigger: 10, electionTimeout: 1_500 },
    transport({ message, deliver }) {
      if (hold && message.type === 'repair_read_db1') { held = deliver; return false }
    },
  })
  try {
    await c.open()
    await c.leader().append(command('before repair'))
    await c.settled()
    const id = c.ids.find((id) => id !== c.leader().id)
    const old = c.nodes.get(id)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    const context = await old.gate.prepareAutoRepair()
    const first = c.makeNode(id)
    const work = first.gate.repair(context)
    work.catch(() => {})
    await until(() => held, 'paused donation')
    const source = c.nodes.get(c.leader().id)
    const boundary = source.procA.engine.donor.session
    for (let index = 0; index < 15; index++) { await c.leader().append(command(`prune-${index}`)) }
    t.ok(source.procA.log.begin > boundary.seq, 'retention advances beyond the pinned repair boundary')
    hold = false
    held()
    await work
    await first.gate.open()
    await until(() => first.gate.repairNeeded, 'ordinary replication fences an expired snapshot')
    t.equal(first.gate._repairReason.code, Err.REPAIR_NO_REPL)
    await stopOwners(first)
    const next = c.makeNode(id)
    await next.gate.repair(await first.gate.prepareAutoRepair())
    t.ok(next.gate._repairSession.seq > boundary.seq, 'a new attempt commits a new boundary')
    t.notEqual(next.gate._repairSession.attempt, boundary.attempt)
    await next.gate.open()
    await until(() => source.procA.engine.donor === null, 'replacement activation')
    await c.leader().append(command('after retention repair'))
    await c.settled()
    t.equal(next.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 17n,
      'the next attempt catches up normally when retention leaves sufficient history')
  } catch (error) { t.fail(error.stack) }
  finally { await c.close() }
  t.end()
})

test('online repair preserves a higher 2-Proc local election across donation from a lower-term leader', async (t) => {
  const c = cluster({ opts: { repairPages: 2, repairTimeout: 10_000, electionTimeout: 600 } })
  try {
    await c.open()
    await c.leader().append(command('before term preservation'))
    await c.settled()
    const leaderId = c.leader().id
    const leaderTerm = c.leader().term
    const id = c.ids.find((peer) => peer !== leaderId)
    const old = c.nodes.get(id)
    old.gate._fatal(new Err.ErrorWithCode('test repair fence', Err.REPAIR_OUTSIDE))
    await stopOwners(old)
    const paths = databasePaths(path.join(c.directory, id))
    const preservedTerm = leaderTerm + 1n
    // One verified surviving DB1 holds a higher election vote while the other DB1 is damaged.
    const db = new DatabaseSync(paths.procA)
    db.prepare('UPDATE raft_election SET current_term = ?, voted_for = ?, row_hash = ? WHERE id = 1')
      .run(preservedTerm, 'other-peer', computeElectionHash({ current_term: preservedTerm, voted_for: 'other-peer' }))
    db.close()
    fs.writeFileSync(paths.procB, 'corrupt second DB1')
    const context = await old.gate.prepareAutoRepair()
    const repaired = c.makeNode(id)
    await repaired.gate.repair(context)
    for (const role of roles) {
      const db = new DatabaseSync(paths[role], { readBigInts: true })
      try {
        const row = db.prepare('SELECT current_term AS term, voted_for AS votedFor FROM raft_election WHERE id = 1').get()
        t.equal(row.term, preservedTerm, `${role}: preserved higher term survives online repair`)
        t.equal(row.votedFor, 'other-peer', `${role}: preserved vote survives online repair`)
      } finally { db.close() }
    }
    await repaired.gate.open()
    t.ok(repaired.gate.term >= preservedTerm, 'repaired node activates without rolling back its term')
    await until(() => c.leader() && c.leader().term >= preservedTerm, 'cluster advances past preserved term', 10_000)
    await c.leader().append(command('after term preservation'))
    await c.settled()
    t.equal(repaired.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 2n,
      'repaired node continues ordinary replication after term preservation')
  } catch (error) { t.fail(error.stack) }
  finally { await c.close() }
  t.end()
})
