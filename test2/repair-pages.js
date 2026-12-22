import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
import * as Err from '../src2/error.js'
import { ProtocolStore, openApplyDatabase, writeReceipt, databasePaths, randomGeneration } from '../src2/storage.js'
import { computeBftStateHash } from '../src2/log.js'
import { RepairDb1 } from '../src2/repair/repair-db1.js'
import { RepairDb2 } from '../src2/repair/repair-db2.js'
import {
  pinRepairImage,
  openRepairWriter,
  openDb1LogWriter,
  writeRepairMarker,
  removeRepairMarker,
  writeInstalledMarker,
  readInstalledMarker,
  removeInstalledMarker,
  readPreservedBftState,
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
    const kp3 = C.generateKeyPair(Buffer.alloc(32, 4))
    const { pubKeys } = C.normalizePeers({ n0: kp0.publicKey, n1: kp1.publicKey, n2: kp2.publicKey, n3: kp3.publicKey })
    const cid = C.clusterId(pubKeys)

    const h0 = C.entryHash(0n, 0n, util.ZERO_HASH, util.ZERO_HASH, Buffer.alloc(0))
    const h1 = C.entryHash(1n, 0n, h0, util.ZERO_HASH, Buffer.from('payload-1'))
    const d1 = util.hash(Buffer.from('local-digest-1'))

    const sqcA = C.buildSyncQc(0n, 1n, h1, d1, new Map([
      ['n0', C.signSyncVote(0n, 1n, h1, d1, kp0.secretKey, cid)],
      ['n1', C.signSyncVote(0n, 1n, h1, d1, kp1.secretKey, cid)],
      ['n2', C.signSyncVote(0n, 1n, h1, d1, kp2.secretKey, cid)],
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
      t.equal(restored.log.state.timeoutView, 5n, 'F-10: finalizeRepair clamped timeoutView = view (5n) to prevent voting without discarded lock/vote history')
      t.equal(restored.log.state.votedView, -1n, 'F-10: finalizeRepair cleared votedView to -1n')
      t.equal(restored.log.state.votedSeq, -1n, 'F-10: finalizeRepair cleared votedSeq to -1n')
      t.equal(restored.log.state.votedHash, null, 'F-10: finalizeRepair cleared votedHash to null')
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

      // --- P5/C7: Blank-disk finalizeRepair MUST set timeout_view = boundarySyncQc.view (not -1)! ---
      const baseBlank = path.join(dir, 'blank-target')
      const blankPaths = databasePaths(baseBlank)
      const bw2 = openRepairWriter(blankPaths.db2, { pageSize: imgA2.pageSize, autoVacuum: imgA2.autoVacuum }, { full: true })
      bw2.write(imgA2.pages(1, imgA2.pageCount))
      bw2.finish(imgA2.pageCount)
      const sqcV4 = C.buildSyncQc(4n, 1n, h1, d1, new Map([
        ['n0', C.signSyncVote(4n, 1n, h1, d1, kp0.secretKey, cid)],
        ['n1', C.signSyncVote(4n, 1n, h1, d1, kp1.secretKey, cid)],
        ['n2', C.signSyncVote(4n, 1n, h1, d1, kp2.secretKey, cid)],
      ]))
      const blankLog = openDb1LogWriter(baseBlank)
      blankLog.writeBatch([db1Rows[1], db1Rows[0]])
      blankLog.finish()
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
        preservedState: null,
        pubKeys,
        quorum: 3,
      })
      const blankStore = new ProtocolStore(baseBlank)
      blankStore.open()
      t.equal(blankStore.log.state.currentView, 4n, 'P5/C7: blank-disk currentView = boundarySyncQc.view')
      t.equal(blankStore.log.state.timeoutView, 4n, 'P5/C7: blank-disk timeoutView = boundarySyncQc.view (prevents view-v equivocation!)')
      t.equal(blankStore.loadMeta().scrub_page_count, imgA2.pageCount, 'C9: scrub_page_count derived canonically from db2.pageCount')

      // C-12 #7: RepairDb1.readLog verifies entryHash and throws LOG_CORRUPT on tampered log row!
      const genBlank = blankStore.generation
      blankStore.close()
      const corruptLogDb = new DatabaseSync(blankPaths.db1, { readBigInts: true })
      corruptLogDb.prepare('UPDATE bft_log SET entry = ? WHERE seq = 1').run(Buffer.from('CORRUPT-ROW'))
      corruptLogDb.close()
      const rdb1Bad = new RepairDb1(blankPaths.db1)
      let logCorruptErr = null
      const badSession = { attempt: '3'.repeat(32), leader: 'n0', target: 'n3', view: 4n, seq: 1n, hash: h1 }
      try {
        rdb1Bad.pin(badSession, genBlank)
        rdb1Bad.readLog(badSession, 1n, 10, 1024 * 1024)
      } catch (err) {
        logCorruptErr = err
      } finally {
        rdb1Bad.close()
      }
      t.equal(logCorruptErr?.code, Err.LOG_CORRUPT, 'C-12: RepairDb1.readLog detects corrupted bft_log row with LOG_CORRUPT')
      // Restore valid row 1 for subsequent tests.
      const fixLogDb = new DatabaseSync(blankPaths.db1, { readBigInts: true })
      fixLogDb.prepare('UPDATE bft_log SET entry = ? WHERE seq = 1').run(Buffer.from('payload-1'))
      fixLogDb.close()

      // S-02: Interior bft_log gap at toSeq (begin <= toSeq <= session.seq) MUST throw LOG_CORRUPT, not done: true!
      const s02Base = path.join(dir, 's02-gap')
      const s02Store = new ProtocolStore(s02Base)
      s02Store.open()
      const s02R0 = s02Store.log.putEntry({ seq: 0n, entryView: 0n, prevHash: util.ZERO_HASH, prevDigest: util.ZERO_HASH, entry: Buffer.alloc(0) })
      const s02R1 = s02Store.log.putEntry({ seq: 1n, entryView: 0n, prevHash: s02R0.entryHash, prevDigest: util.ZERO_HASH, entry: Buffer.from('r1') })
      const s02R2 = s02Store.log.putEntry({ seq: 2n, entryView: 0n, prevHash: s02R1.entryHash, prevDigest: util.ZERO_HASH, entry: Buffer.from('r2') })
      s02Store.db.prepare('DELETE FROM bft_log WHERE seq = 1').run()
      s02Store.close()
      const rdb1Gap = new RepairDb1(databasePaths(s02Base).db1)
      let gapErr = null
      try {
        const gapSess = { attempt: 'g'.repeat(32), leader: 'n0', target: 'n3', view: 0n, seq: 2n, hash: s02R2.entryHash }
        rdb1Gap.pin(gapSess, null)
        rdb1Gap.readLog(gapSess, 1n, 10, 1024 * 1024)
      } catch (err) {
        gapErr = err
      } finally {
        rdb1Gap.close()
      }
      t.equal(gapErr?.code, Err.LOG_CORRUPT, 'S-02: RepairDb1.readLog throws LOG_CORRUPT on missing interior row at toSeq (not done: true)!')

      // --- P5/C7: readPreservedBftState rejects corrupted current_view / illegal timeout_view without QC justification! ---
      // 1) Corrupted current_view = 9e15 with no justifying QC -> discarded (returns null)
      const rawDb1 = new DatabaseSync(blankPaths.db1, { readBigInts: true })
      rawDb1.prepare('UPDATE bft_state SET current_view = ? WHERE id = 1').run(9_000_000_000_000_000n)
      rawDb1.close()
      t.equal(
        readPreservedBftState(baseBlank, { pubKeys, quorum: 3, boundaryView: 4n }),
        null,
        'P5/C7: corrupted current_view=9e15 without justifying QC discarded by readPreservedBftState',
      )

      // 2) Illegal timeout_view = -999 -> discarded (returns null)
      const rawDb1b = new DatabaseSync(blankPaths.db1, { readBigInts: true })
      rawDb1b.prepare('UPDATE bft_state SET current_view = 4, timeout_view = -999 WHERE id = 1').run()
      rawDb1b.close()
      t.equal(
        readPreservedBftState(baseBlank, { pubKeys, quorum: 3, boundaryView: 4n }),
        null,
        'P5/C7: illegal timeout_view=-999 discarded by readPreservedBftState',
      )

      // 3) Legitimate higher view (current_view = 5n) backed by verified TimeoutQC(4n) -> preserved!
      const tqc4 = C.buildTimeoutQc(4n, [
        ['n0', null, C.signTimeoutVote(4n, null, kp0.secretKey, cid)],
        ['n1', null, C.signTimeoutVote(4n, null, kp1.secretKey, cid)],
        ['n2', null, C.signTimeoutVote(4n, null, kp2.secretKey, cid)],
      ], null)
      const validStore = new ProtocolStore(baseBlank)
      const rawDb1c = new DatabaseSync(blankPaths.db1, { readBigInts: true })
      rawDb1c.prepare('UPDATE bft_state SET current_view = 4, timeout_view = 4 WHERE id = 1').run()
      const restoredRow = rawDb1c.prepare('SELECT * FROM bft_state WHERE id = 1').get()
      rawDb1c.prepare('UPDATE bft_state SET row_hash = ? WHERE id = 1').run(computeBftStateHash(restoredRow))
      rawDb1c.close()
      validStore.open()
      validStore.inTransaction(() => validStore.log.saveState({ currentView: 5n, timeoutView: 4n, lastTimeoutQc: tqc4 }))
      validStore.close()
      const preserved = readPreservedBftState(baseBlank, { pubKeys, quorum: 3, boundaryView: 4n })
      t.equal(preserved?.currentView, 5n, 'P5/C7: legitimate higher view backed by verified TimeoutQC(4) preserved')

      // 4) C-9: Stale last_timeout_qc(4) + newer commit_qc(10) -> currentView=10n verified via commit_qc!
      const sqcV10 = C.buildSyncQc(10n, 1n, h1, d1, new Map([
        ['n0', C.signSyncVote(10n, 1n, h1, d1, kp0.secretKey, cid)],
        ['n1', C.signSyncVote(10n, 1n, h1, d1, kp1.secretKey, cid)],
        ['n2', C.signSyncVote(10n, 1n, h1, d1, kp2.secretKey, cid)],
      ]))
      const storeC9 = new ProtocolStore(baseBlank)
      storeC9.open()
      storeC9.inTransaction(() => storeC9.log.saveState({ currentView: 10n, timeoutView: 9n, lastTimeoutQc: tqc4, commitQc: sqcV10 }))
      storeC9.close()
      const preservedC9 = readPreservedBftState(baseBlank, { pubKeys, quorum: 3, boundaryView: 4n })
      t.equal(preservedC9?.currentView, 10n, 'C-9: readPreservedBftState accepts currentView=10 justified by commit_qc(10) despite stale last_timeout_qc(4)')

      // 5) C-2a: When a .repair marker exists with preservedState: null, NEVER fall through to DB1 on disk!
      writeRepairMarker(baseBlank, { session: 'test', preservedState: null })
      t.equal(
        readPreservedBftState(baseBlank, { pubKeys, quorum: 3, boundaryView: 4n }),
        null,
        'C-2a: .repair marker with preservedState=null never falls through to half-written DB1',
      )
      removeRepairMarker(baseBlank)

      // 6) C-12 #3: finalizeRepair rejects invalid/unjustified preservedState when { pubKeys, quorum } provided!
      const badPresLog = openDb1LogWriter(baseBlank)
      badPresLog.writeBatch([db1Rows[1], db1Rows[0]])
      badPresLog.finish()
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
        preservedState: { currentView: 999_999n, votedView: -1n, votedSeq: -1n, votedHash: null, timeoutView: -1n },
        pubKeys,
        quorum: 3,
      })
      const checkedStore = new ProtocolStore(baseBlank)
      checkedStore.open()
      t.equal(checkedStore.log.state.currentView, 4n, 'C-12 #3: finalizeRepair discarded unjustified preservedState(999999) and fell back to boundaryView=4')
      t.equal(checkedStore.log.state.timeoutView, 4n, 'C-12 #3: finalizeRepair safely set timeoutView=4 after discarding invalid preservedState')
      checkedStore.close()

      // 7) M-4: finalizeRepair preserves justifyTimeoutQc into last_timeout_qc when keeping currentView > boundaryView!
      const presLogM4 = openDb1LogWriter(baseBlank)
      presLogM4.writeBatch([db1Rows[1], db1Rows[0]])
      presLogM4.finish()
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
        preservedState: preserved,
        pubKeys,
        quorum: 3,
      })
      const m4Store = new ProtocolStore(baseBlank)
      m4Store.open()
      t.equal(m4Store.log.state.currentView, 5n, 'M-4: finalizeRepair preserved currentView=5 > boundaryView=4')
      t.equal(m4Store.log.state.lastTimeoutQc?.view, 4n, 'M-4: finalizeRepair persisted justifyTimeoutQc(4) into last_timeout_qc')
      m4Store.close()

      // 8) M-4: Installed marker write/read/remove round-trip!
      const instSession = { attempt: 'b'.repeat(32), leader: 'n0', target: 'n3', view: 4n, seq: 1n, hash: h1, blankDisk: true }
      writeInstalledMarker(baseBlank, instSession)
      const readInst = readInstalledMarker(baseBlank)
      t.equal(readInst?.blankDisk, true, 'M-4: readInstalledMarker restored blankDisk=true')
      t.equal(readInst?.attempt, instSession.attempt, 'M-4: readInstalledMarker restored session.attempt')
      t.equal(util.asBuffer(readInst?.hash)?.equals(h1), true, 'M-4: readInstalledMarker restored session.hash')
      removeInstalledMarker(baseBlank)
      t.equal(readInstalledMarker(baseBlank), null, 'M-4: removeInstalledMarker removed marker cleanly')

      // 9) S-11: finalizeRepair drops unverified/corrupt justifyTimeoutQc even when currentView is justified by justifyCommitQc!
      const presLogS11 = openDb1LogWriter(baseBlank)
      presLogS11.writeBatch([db1Rows[1], db1Rows[0]])
      presLogS11.finish()
      const badTqc = { kind: 'timeout', view: 4n, highQc: null, votes: [['n0', null, Buffer.alloc(64, 0xaa)]] }
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
        preservedState: {
          currentView: 10n,
          votedView: -1n,
          votedSeq: -1n,
          votedHash: null,
          timeoutView: 9n,
          justifyTimeoutQc: badTqc,
          justifyCommitQc: sqcV10,
        },
        pubKeys,
        quorum: 3,
      })
      const s11Store = new ProtocolStore(baseBlank)
      s11Store.open()
      t.equal(s11Store.log.state.currentView, 10n, 'S-11: kept currentView=10 justified by valid justifyCommitQc')
      t.equal(s11Store.log.state.timeoutView, 10n, 'F-10: clamped timeoutView = currentView (10n)')
      t.equal(s11Store.log.state.lastTimeoutQc, null, 'S-11: discarded corrupt justifyTimeoutQc instead of persisting into last_timeout_qc!')
      s11Store.close()

      // 10) F-10: finalizeRepair drops VALID but stale justifyTimeoutQc (qc.view + 1 !== view)!
      const presLogF10 = openDb1LogWriter(baseBlank)
      presLogF10.writeBatch([db1Rows[1], db1Rows[0]])
      presLogF10.finish()
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
        preservedState: {
          currentView: 10n,
          votedView: -1n,
          votedSeq: -1n,
          votedHash: null,
          timeoutView: 9n,
          justifyTimeoutQc: tqc4, // valid TimeoutQC(4), but 4 + 1 !== 10!
          justifyCommitQc: sqcV10,
        },
        pubKeys,
        quorum: 3,
      })
      const f10Store = new ProtocolStore(baseBlank)
      f10Store.open()
      t.equal(f10Store.log.state.currentView, 10n, 'F-10: kept currentView=10 justified by sqcV10')
      t.equal(f10Store.log.state.lastTimeoutQc, null, 'F-10: dropped stale valid TimeoutQC(4) because 4 + 1 !== 10!')
      f10Store.close()

      // 11) F-04 Option A + F-05: readPreservedBftState verifies bft_state.row_hash & decodes timeout_vote,
      //     and finalizeRepair preserves verified TimeoutVote(view) when highQc is null or <= boundary.seq!
      // Reset baseBlank cleanly to boundaryView=4 first so advancing to view 5 does not regress from view 10!
      const resetLogF04 = openDb1LogWriter(baseBlank)
      resetLogF04.writeBatch([db1Rows[1], db1Rows[0]])
      resetLogF04.finish()
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
      })
      const pqc1 = C.buildPrepareQc(4n, 1n, h0, util.ZERO_HASH, h1, new Map([
        ['n0', C.signPrepareVote(4n, 1n, h0, util.ZERO_HASH, h1, kp0.secretKey, cid)],
        ['n1', C.signPrepareVote(4n, 1n, h0, util.ZERO_HASH, h1, kp1.secretKey, cid)],
        ['n2', C.signPrepareVote(4n, 1n, h0, util.ZERO_HASH, h1, kp2.secretKey, cid)],
      ]))
      const tvSig = C.signTimeoutVote(5n, pqc1, kp0.secretKey, cid)
      const tvObj = { view: 5n, highQc: pqc1, sig: tvSig }
      const tvStore = new ProtocolStore(baseBlank)
      tvStore.open()
      tvStore.inTransaction(() => tvStore.log.saveState({
        currentView: 5n,
        timeoutView: 5n,
        lastTimeoutQc: tqc4,
        timeoutVote: tvObj,
      }))
      tvStore.close()
      const presTv = readPreservedBftState(baseBlank, { pubKeys, quorum: 3, boundaryView: 4n })
      t.equal(presTv?.timeoutVote?.view, 5n, 'F-04: readPreservedBftState decoded persisted timeout_vote')

      // Flip a scalar in bft_state without updating row_hash -> readPreservedBftState MUST return null (F-05)!
      const badRowDb = new DatabaseSync(blankPaths.db1, { readBigInts: true })
      badRowDb.prepare('UPDATE bft_state SET voted_view = 0 WHERE id = 1').run()
      badRowDb.close()
      t.equal(
        readPreservedBftState(baseBlank, { pubKeys, quorum: 3, boundaryView: 4n }),
        null,
        'F-05: silent scalar flip in bft_state rejected by readPreservedBftState via row_hash!',
      )

      const presLogF04 = openDb1LogWriter(baseBlank)
      presLogF04.writeBatch([db1Rows[1], db1Rows[0]])
      presLogF04.finish()
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
        preservedState: presTv,
        pubKeys,
        quorum: 3,
        nodeId: 'n0',
      })
      const f04Store = new ProtocolStore(baseBlank)
      f04Store.open()
      t.equal(f04Store.log.state.timeoutVote?.view, 5n, 'F-04: finalizeRepair preserved cryptographically verified TimeoutVote(5)')
      t.equal(Buffer.from(f04Store.log.state.timeoutVote?.sig ?? []).equals(tvSig), true, 'F-04: preserved exact TimeoutVote(5) signature')
      f04Store.close()

      // Tampered timeoutVote signature is discarded (not persisted)!
      const presLogF04Bad = openDb1LogWriter(baseBlank)
      presLogF04Bad.writeBatch([db1Rows[1], db1Rows[0]])
      presLogF04Bad.finish()
      await finalizeRepair(baseBlank, {
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcV4,
        scrubMeta: { nextPage: 2, cycleEnd: 8, cmdCount: 1n },
        preservedState: { ...presTv, timeoutVote: { view: 5n, highQc: pqc1, sig: Buffer.alloc(64, 0xee) } },
        pubKeys,
        quorum: 3,
        nodeId: 'n0',
      })
      const f04BadStore = new ProtocolStore(baseBlank)
      f04BadStore.open()
      t.equal(f04BadStore.log.state.timeoutVote, null, 'F-04: finalizeRepair rejected tampered TimeoutVote signature')
      f04BadStore.close()
    } finally {
      imgA2.close()
      imgB2.close()
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
