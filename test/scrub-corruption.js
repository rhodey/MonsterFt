import test from 'tape'
import fs from 'node:fs'
import path from 'node:path'
import { cluster, until, roles } from './helper.js'
import { databasePaths, readDatabase } from '../src/storage.js'
import { readApply, readMeta } from '../src/utils.js'
import { readRepairMarker } from '../src/repair/repair-pages.js'
import { decodeFrame } from '../src/wire.js'
import * as Err from '../src/error.js'

const stopOwners = async (node) => {
  await node.gate.close().catch(() => {})
  for (const role of roles) { node[role].close() }
  await node.apply.close()
}
const meta = (node, role = 'procA') => readDatabase(node[role].store.paths[role], readMeta)

test('openable DB2 classification corruption fences all Procs and repairs instead of replaying', async (t) => {
  let targetId = null
  let held = null
  let holdThird = true
  let callbacks = 0
  const c = cluster({
    opts: {
      scrubPages: 1, scrubIntervalCmd: 1, scrubIntervalMs: 0,
      electionTimeout: 1_500, repairPages: 2, repairTimeout: 10_000,
      beforeRepair() { callbacks++; return true },
    },
    local({ id, from, to, frame, deliver }) {
      if (id !== targetId || from !== 'gate' || to !== 'procC' || !holdThird) { return }
      const message = decodeFrame(frame)
      if (message.type === 'apply_result' && message.reply.type === 'err') {
        held = { message, deliver }
        return false
      }
    },
  })
  try {
    await c.open()
    targetId = c.ids.find((id) => id !== c.leader().id)
    await stopOwners(c.nodes.get(targetId))
    const paths = databasePaths(path.join(c.directory, targetId))
    const bytes = fs.readFileSync(paths.apply)
    t.equal(bytes.readUInt32BE(32), 0, 'the undamaged database has no freelist trunk')
    t.equal(bytes.readUInt32BE(36), 0, 'the undamaged database has no free pages')
    // Flip one header bit: startup and application writes still work, but the
    // page classifier finds a count that disagrees with the empty freelist.
    bytes.writeUInt32BE(1, 36)
    fs.writeFileSync(paths.apply, bytes)
    const broken = c.makeNode(targetId)
    await broken.gate.open()
    t.ok(broken.gate.isOpen && !broken.gate.repairNeeded,
      'this corruption remains readable through ordinary startup')

    const [commandSeq] = await c.leader().append(Buffer.from('before damaged scrub'))
    await until(() => held && broken.procA._fenced && broken.procB._fenced,
      'the first two Procs durably fence on the failed scrub')
    t.equal(held.message.reply.code, Err.REPAIR_OUTSIDE, 'Apply reports a repair-required execution result')
    t.ok(held.message.reply.message.includes('freelist count does not match its graph'),
      'the result preserves the classification diagnostic')
    for (const role of ['procA', 'procB']) {
      t.equal(meta(broken, role).repair_state, BigInt(Err.REPAIR_OUTSIDE), `${role} committed its fence`)
    }
    t.equal(meta(broken, 'procC').repair_state, BigInt(Err.REPAIR_NONE), 'the held Proc has not fenced yet')
    t.ok(broken.gate.isOpen, 'Gate waits for the third durable fence before stopping')
    t.ok(broken.apply.isOpen, 'Apply remains alive for coordinated cleanup')
    t.notOk(broken.apply.db.isTransaction, 'the failed scrub transaction rolled back')
    t.equal(readDatabase(paths.apply, readApply).seq, commandSeq, 'the failed scrub commits no DB2 receipt')
    t.equal(meta(broken).scrub_next_page, 1n, 'the failed step does not advance durable scrub progress')

    holdThird = false
    held.deliver()
    await until(() => !broken.gate.isOpen && broken.gate.repairNeeded, 'three-Proc fence stops Gate')
    for (const role of roles) {
      t.equal(meta(broken, role).repair_state, BigInt(Err.REPAIR_OUTSIDE), `${role} retains its fence on disk`)
      t.ok(broken[role].isOpen && broken[role]._fenced, `${role} remains inert until cleanup`)
    }
    t.ok(c.errors.some(({ id, role, error }) => id === targetId && role === 'gate' &&
      error.code === Err.REPAIR_OUTSIDE), 'Gate selects automatic repair without waiting for Apply timeout')
    t.ok(c.errors.some(({ id, role, error }) => id === targetId && role === 'procA' &&
      error.message.includes('freelist count does not match its graph')), 'Proc listeners retain the diagnostic')
    t.notOk(c.errors.some(({ id, error }) => id === targetId &&
      [Err.APPLY_ERROR, Err.APPLY_TIMEOUT].includes(error.code)), 'corruption does not take the fatal Apply/restart path')

    await stopOwners(broken)
    const context = await broken.gate.prepareAutoRepair()
    t.equal(callbacks, 1, 'the optional callback runs after shutdown')
    t.equal(context.reason.code, Err.REPAIR_OUTSIDE)
    const target = c.makeNode(targetId)
    const historyStart = c.history.length
    await target.gate.repair(context)
    const traffic = c.history.slice(historyStart)
    const request = traffic.find(({ from, message }) => from === targetId && message.type === 'repair_request').message
    const status = traffic.find(({ to, message }) => to === targetId && message.db2)?.message
    t.equal(request.inventory, null, 'unclassifiable target metadata requests full DB2 replacement')
    t.equal(status.groups.length, status.db2.hashes.length, 'the leader replaces every DB2 group')
    t.equal(readRepairMarker(context.databasePath), null, 'validated repair clears the durable marker')
    await target.gate.open()
    await until(() => !c.nodes.get(c.leader().id).procA.engine.donor, 'repair completion')
    const nextPage = meta(target).scrub_next_page
    await c.leader().append(Buffer.from('after repaired scrub'))
    await until(() => meta(target).scrub_next_page !== nextPage && meta(target).scrub_cmd_count === 0n,
      'a later scrub completes on the repaired target')
    await c.settled()
    t.ok(target.gate.isOpen && !target.gate.repairNeeded, 'the repaired node rejoins and scrubs normally')
    t.equal(target.apply.db.prepare('SELECT count(*) AS n FROM items').get().n, 2n)
    t.equal(meta(target).scrub_next_page, meta(c.nodes.get(c.leader().id)).scrub_next_page,
      'the target resumes the shared durable scrub cursor')
  } catch (error) {
    t.fail(error.stack)
    console.error('scrub corruption diagnostics', c.errors.map(({ id, role, error }) =>
      [id, role, error.code, error.message]))
  } finally {
    if (holdThird && held) { holdThird = false; held.deliver() }
    await c.close()
  }
  t.end()
})
