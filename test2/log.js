import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'tape'
import * as C from '../src2/crypto.js'
import * as Err from '../src2/error.js'
import { ProtocolStore } from '../src2/storage.js'
import { ZERO_HASH, hash } from '../src2/util.js'

test('log & storage: hash-chained entries, backward catchup query, rollback safety, and persistence', (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft2-log-'))
  try {
    const base = path.join(dir, 'node')
    const store = new ProtocolStore(base)
    store.open()

    let prevHash = ZERO_HASH
    let prevDigest = ZERO_HASH
    const hashes = []
    store.inTransaction(() => {
      for (let i = 0n; i < 10n; i++) {
        const entry = Buffer.from(`cmd-${i}`)
        const h = C.entryHash(i, 0n, prevHash, prevDigest, entry)
        store.log.putEntry({ seq: i, entryView: 0n, prevHash, prevDigest, entry, entryHash: h })
        hashes.push(h)
        prevHash = h
        prevDigest = hash(Buffer.from(`digest-${i}`))
      }
      store.log.saveState({ currentView: 1n, commitSeq: 5n, commitView: 0n })
    })

    // Backward catch-up query returns descending seq order with verified hash links.
    const rev = store.log.rangeReverse(9n, 4, 1024 * 1024)
    t.deepEqual(rev.map((r) => r.seq), [9n, 8n, 7n, 6n], 'rangeReverse returns descending page')
    t.ok(rev[0].prevHash.equals(rev[1].entryHash), 'backward hash chain links cleanly')

    // Overwriting committed slot fails; overwriting uncommitted slot (seq 6..9) trims tail.
    t.throws(() => {
      store.inTransaction(() => {
        const bad = Buffer.from('conflict')
        const h = C.entryHash(5n, 1n, hashes[4], ZERO_HASH, bad)
        store.log.putEntry({ seq: 5n, entryView: 1n, prevHash: hashes[4], prevDigest: ZERO_HASH, entry: bad, entryHash: h })
      })
    }, /cannot overwrite committed/, 'committed slot cannot be overwritten')

    // Verify rollback restored in-memory state cleanly.
    t.equal(store.log.seq, 9n, 'head remains 9 after rolled-back tx')

    store.inTransaction(() => {
      const replacement = Buffer.from('view1-cmd6')
      const h = C.entryHash(6n, 1n, hashes[5], hash(Buffer.from('digest-5')), replacement)
      store.log.putEntry({
        seq: 6n, entryView: 1n, prevHash: hashes[5],
        prevDigest: hash(Buffer.from('digest-5')), entry: replacement, entryHash: h,
      })
    })
    t.equal(store.log.seq, 6n, 'uncommitted tail trimmed when seq 6 replaced in higher view')

    // Reopen and verify persistence + hash verification.
    store.close()
    const reopened = new ProtocolStore(base)
    reopened.open()
    t.equal(reopened.log.seq, 6n)
    t.equal(reopened.log.state.currentView, 1n)
    t.equal(reopened.log.state.commitSeq, 5n)
    reopened.close()

    // Corrupt a byte in bft_log entry on disk -> readHead throws LOG_CORRUPT!
    const raw = new ProtocolStore(base)
    raw.open()
    raw.db.prepare('UPDATE bft_log SET entry = ? WHERE seq = 6').run(Buffer.from('tampered'))
    t.throws(() => raw.log.get(6n), (err) => err.code === Err.LOG_CORRUPT, 'tampered log row triggers LOG_CORRUPT')
    raw.close()
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})
