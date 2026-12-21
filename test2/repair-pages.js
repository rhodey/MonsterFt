import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
import { ProtocolStore, openApplyDatabase, writeReceipt, databasePaths } from '../src2/storage.js'
import {
  pinRepairImage,
  openRepairWriter,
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

test('repair-pages: canonical DB1/DB2 digests normalize node-local bft_state & generation and finalizeRepair preserves view safety', async (t) => {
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

    const h0 = C.entryHash(0n, 0n, util.ZERO_HASH, util.ZERO_HASH, Buffer.alloc(0))
    const h1 = C.entryHash(1n, 0n, h0, util.ZERO_HASH, Buffer.from('payload-1'))
    const d1 = util.hash(Buffer.from('local-digest-1'))

    // Two different valid Q=3 SyncQCs for the SAME committed seq=1 (different signer subsets)!
    const sqcA = C.buildSyncQc(0n, 1n, h1, d1, new Map([
      ['n0', C.signSyncVote(0n, 1n, h1, d1, kp0.secretKey)],
      ['n1', C.signSyncVote(0n, 1n, h1, d1, kp1.secretKey)],
      ['n2', C.signSyncVote(0n, 1n, h1, d1, kp2.secretKey)],
    ]))
    const sqcB = C.buildSyncQc(2n, 1n, h1, d1, new Map([
      ['n1', C.signSyncVote(2n, 1n, h1, d1, kp1.secretKey)],
      ['n2', C.signSyncVote(2n, 1n, h1, d1, kp2.secretKey)],
      ['n3', C.signSyncVote(2n, 1n, h1, d1, kp3.secretKey)],
    ]))

    // Populate nodeA and nodeB with identical bft_log + meta, but DIFFERENT bft_state & DB2 generations!
    for (const [base, view, sqc] of [[baseA, 0n, sqcA], [baseB, 2n, sqcB]]) {
      const store = new ProtocolStore(base)
      store.open()
      store.inTransaction(() => {
        store.log.putEntry({ seq: 0n, entryView: 0n, prevHash: util.ZERO_HASH, prevDigest: util.ZERO_HASH, entry: Buffer.alloc(0), entryHash: h0 })
        store.log.putEntry({ seq: 1n, entryView: 0n, prevHash: h0, prevDigest: util.ZERO_HASH, entry: Buffer.from('payload-1'), entryHash: h1 })
        store.log.saveState({ currentView: view, votedView: view, votedSeq: 1n, votedHash: h1, commitSeq: 1n, commitView: view, commitQc: sqc })
        store.db.prepare(`
          UPDATE monsterft_meta SET applied_seq = 1, applied_entry_hash = ?, receipt_seq = 1, receipt_entry_hash = ?, applied_local_digest = ? WHERE id = 1
        `).run(h1, h1, d1)
      })
      store.close()

      const db2 = openApplyDatabase(databasePaths(base).db2)
      db2.exec('BEGIN IMMEDIATE')
      db2.exec('CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT NOT NULL) STRICT')
      db2.prepare('INSERT INTO t (k, v) VALUES (1, ?)').run('hello')
      writeReceipt(db2, { seq: 1n, entryHash: h1, localDigest: d1 })
      db2.exec('COMMIT')
      db2.close()
    }

    const imgA1 = pinRepairImage(databasePaths(baseA).db1, 'db1')
    const imgB1 = pinRepairImage(databasePaths(baseB).db1, 'db1')
    const imgA2 = pinRepairImage(databasePaths(baseA).db2, 'db2')
    const imgB2 = pinRepairImage(databasePaths(baseB).db2, 'db2')
    try {
      const dA1 = await imgA1.digest()
      const dB1 = await imgB1.digest()
      t.equal(dA1.equals(dB1), true, 'canonical DB1 digests match bit-for-bit despite different views & QCs in bft_state!')

      const invA2 = await imgA2.inventory(4)
      const invB2 = await imgB2.inventory(4)
      t.equal(invA2.hashes.equals(invB2.hashes), true, 'canonical DB2 group hashes match despite different random generations!')

      // Install onto target and run finalizeRepair with a higher preserved view (view 5)!
      const tPaths = databasePaths(baseTarget)
      const w1 = openRepairWriter(tPaths.db1, { pageSize: imgA1.pageSize, autoVacuum: imgA1.autoVacuum }, { full: true })
      w1.write(imgA1.pages(1, imgA1.pageCount))
      w1.finish(imgA1.pageCount)

      const w2 = openRepairWriter(tPaths.db2, { pageSize: imgA2.pageSize, autoVacuum: imgA2.autoVacuum }, { full: true })
      w2.write(imgA2.pages(1, imgA2.pageCount))
      w2.finish(imgA2.pageCount)

      await finalizeRepair(baseTarget, {
        db1: { pageSize: imgA1.pageSize, pageCount: imgA1.pageCount, autoVacuum: imgA1.autoVacuum, digest: dA1 },
        db2: { pageSize: imgA2.pageSize, pageCount: imgA2.pageCount, autoVacuum: imgA2.autoVacuum, repairPages: 4, hashes: invA2.hashes },
        boundary: { seq: 1n, hash: h1, receipt: { seq: 1n, entryHash: h1, localDigest: d1 } },
        boundarySyncQc: sqcA,
        preservedState: { currentView: 5n, votedView: 5n, votedSeq: 2n, votedHash: h1, timeoutView: 4n },
      })

      const restored = new ProtocolStore(baseTarget)
      restored.open()
      t.equal(restored.log.state.currentView, 5n, 'finalizeRepair preserved higher currentView (non-equivocation safety)')
      t.equal(restored.log.state.votedView, 5n, 'finalizeRepair preserved votedView')
      t.equal(restored.log.state.commitSeq, 1n, 'finalizeRepair initialized commitSeq at boundary')
      t.equal(restored.log.state.commitQc.seq, 1n, 'finalizeRepair installed boundarySyncQc')
      restored.close()
    } finally {
      imgA1.close()
      imgB1.close()
      imgA2.close()
      imgB2.close()
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
})
