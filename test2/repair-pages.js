import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
import * as Err from '../src2/error.js'
import { ProtocolStore, openApplyDatabase, writeReceipt, databasePaths, randomGeneration } from '../src2/storage.js'
import { RepairDb2 } from '../src2/repair/repair-db2.js'
import {
  pinRepairImage,
  openRepairWriter,
  openDb1LogWriter,
  finalizeRepair,
} from '../src2/repair/repair-pages.js'

function hasDbpage() {
  const db = new DatabaseSync(':memory:')
  try {
    db.prepare('SELECT pgno FROM sqlite_dbpage LIMIT 1').all()
    return true
  } catch {
    return false
  } finally {
    db.close()
  }
}

const DBPAGE_OK = hasDbpage()

test('repair-pages: canonical DB2 group hashes normalize generation, and streaming DB1 log writer + finalizeRepair rebuild DB1 safely', async (t) => {
  if (!DBPAGE_OK) {
    t.pass('SKIP: sqlite_dbpage not enabled on host Node (run npm run test2nix)')
    return
  }
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-rp-'))
  try {
    const baseA = path.join(dir, 'nodeA')
    const baseB = path.join(dir, 'nodeB')
    const baseTarget = path.join(dir, 'target')

    const kp0 = C.generateKeyPair(Buffer.alloc(32, 1))
    const kp1 = C.generateKeyPair(Buffer.alloc(32, 2))
    const kp2 = C.generateKeyPair(Buffer.alloc(32, 3))

    const h0 = C.entryHash(0n, 0n, util.ZERO_HASH, util.ZERO_HASH, Buffer.alloc(0))
    const h1 = C.entryHash(1n, 0n, h0, util.ZERO_HASH, Buffer.from('payload-1'))
    const d1 = util.hash(Buffer.from('local-digest-1'))

    const sqcA = C.buildSyncQc(0n, 1n, h1, d1, new Map([
      ['n0', C.signSyncVote(0n, 1n, h1, d1, kp0.secretKey)],
      ['n1', C.signSyncVote(0n, 1n, h1, d1, kp1.secretKey)],
      ['n2', C.signSyncVote(0n, 1n, h1, d1, kp2.secretKey)],
    ]))

    // Two independent DB2 files with different random monsterft_generation blobs.
    for (const base of [baseA, baseB]) {
      const db2 = openApplyDatabase(databasePaths(base).db2)
      db2.exec('BEGIN IMMEDIATE')
      db2.exec('CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT NOT NULL) STRICT')
      db2.prepare('INSERT INTO t (k, v) VALUES (1, ?)').run('hello')
      writeReceipt(db2, { seq: 1n, entryHash: h1, localDigest: d1 })
      db2.exec('COMMIT')
      db2.close()
    }

    const imgA2 = pinRepairImage(databasePaths(baseA).db2)
    const imgB2 = pinRepairImage(databasePaths(baseB).db2)
    try {
      const invA2 = await imgA2.inventory(4)
      const invB2 = await imgB2.inventory(4)
      t.equal(invA2.hashes.equals(invB2.hashes), true, 'canonical DB2 group hashes match despite different random generations')

      // Install DB2 onto target.
      const tPaths = databasePaths(baseTarget)
      const w2 = openRepairWriter(tPaths.db2, { pageSize: imgA2.pageSize, autoVacuum: imgA2.autoVacuum }, { full: true })
      w2.write(imgA2.pages(1, imgA2.pageCount))
      w2.finish(imgA2.pageCount)

      const db1Rows = [
        { seq: 0n, entryView: 0n, prevHash: util.ZERO_HASH, prevDigest: util.ZERO_HASH, entry: Buffer.alloc(0), entryHash: h0 },
        { seq: 1n, entryView: 0n, prevHash: h0, prevDigest: util.ZERO_HASH, entry: Buffer.from('payload-1'), entryHash: h1 },
      ]
      const scrubMeta = { nextPage: 3, cycleEnd: 10, cmdCount: 1n, pageCount: imgA2.pageCount }

      // Tampered logical DB1 row on disk must be rejected by finalizeRepair's streaming chain check!
      const badWriter = openDb1LogWriter(baseTarget)
      badWriter.writeBatch([
        { ...db1Rows[1], entry: Buffer.from('TAMPERED!') },
        db1Rows[0],
      ])
      badWriter.finish()

      let tamperErr = null
      try {
        await finalizeRepair(baseTarget, {
          db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
          boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
          boundarySyncQc: sqcA,
          scrubMeta,
        })
      } catch (err) { tamperErr = err }
      t.equal(tamperErr?.code, Err.REPAIR_FAILED, 'finalizeRepair rejects tampered logical DB1 row on disk')

      // Stream valid descending batches via openDb1LogWriter and finalize!
      const okWriter = openDb1LogWriter(baseTarget)
      okWriter.writeBatch([db1Rows[1]])
      okWriter.writeBatch([db1Rows[0]])
      okWriter.finish()

      await finalizeRepair(baseTarget, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcA,
        scrubMeta,
        preservedState: { currentView: 5n, votedView: 5n, votedSeq: 2n, votedHash: h1, timeoutView: 4n },
      })

      const restored = new ProtocolStore(baseTarget)
      restored.open()
      t.equal(restored.log.state.currentView, 5n, 'finalizeRepair preserved higher currentView (non-equivocation safety)')
      t.equal(restored.log.state.votedView, 5n, 'finalizeRepair preserved votedView')
      t.equal(restored.log.state.commitSeq, 1n, 'finalizeRepair initialized commitSeq at boundary')
      t.equal(restored.log.state.commitQc.seq, 1n, 'finalizeRepair installed boundarySyncQc')
      t.equal(restored.log.get(0n).entryHash.equals(h0), true, 'rebuilt DB1 contains verified seq 0')
      t.equal(restored.log.get(1n).entryHash.equals(h1), true, 'rebuilt DB1 contains verified seq 1')
      const meta = restored.loadMeta()
      t.equal(meta.scrub_next_page, 3, 'rebuilt DB1 preserved certified scrubMeta.nextPage')
      t.equal(meta.scrub_cycle_end, 10, 'rebuilt DB1 preserved certified scrubMeta.cycleEnd')
      restored.close()

      // Verify RepairDb2.pin rejects a stale generation with GENERATION_DIFF.
      const rdb2 = new RepairDb2(databasePaths(baseTarget).db2)
      let db2PinErr = null
      try {
        rdb2.pin(
          { attempt: Buffer.alloc(32, 2), leader: 'n0', target: 'n1', view: 1n, seq: 1n, hash: h1 },
          { seq: 1n, entryHash: h1, localDigest: d1 },
          4,
          randomGeneration(),
        )
      } catch (err) {
        db2PinErr = err
      } finally {
        rdb2.close()
      }
      t.equal(db2PinErr?.code, Err.GENERATION_DIFF, 'RepairDb2.pin rejects stale generation with GENERATION_DIFF')
    } finally {
      imgA2.close()
      imgB2.close()
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
