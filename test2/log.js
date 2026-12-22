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

    const kp0 = C.generateKeyPair(Buffer.alloc(32, 1))
    const kp1 = C.generateKeyPair(Buffer.alloc(32, 2))
    const kp2 = C.generateKeyPair(Buffer.alloc(32, 3))
    const kp3 = C.generateKeyPair(Buffer.alloc(32, 4))
    const { pubKeys } = C.normalizePeers({ n0: kp0.publicKey, n1: kp1.publicKey, n2: kp2.publicKey, n3: kp3.publicKey })
    const cid = C.clusterId(pubKeys)

    let prevHash = ZERO_HASH
    let prevDigest = ZERO_HASH
    const hashes = []
    let commitQc5 = null
    let timeoutQc0 = null
    store.inTransaction(() => {
      for (let i = 0n; i < 10n; i++) {
        const entry = Buffer.from(`cmd-${i}`)
        const h = C.entryHash(i, 0n, prevHash, prevDigest, entry)
        store.log.putEntry({ seq: i, entryView: 0n, prevHash, prevDigest, entry, entryHash: h })
        hashes.push(h)
        prevHash = h
        prevDigest = hash(Buffer.from(`digest-${i}`))
      }
      commitQc5 = C.buildSyncQc(0n, 5n, hashes[5], null, new Map([
        ['n0', C.signSyncVote(0n, 5n, hashes[5], null, kp0.secretKey, cid)],
        ['n1', C.signSyncVote(0n, 5n, hashes[5], null, kp1.secretKey, cid)],
        ['n2', C.signSyncVote(0n, 5n, hashes[5], null, kp2.secretKey, cid)],
      ]))
      timeoutQc0 = C.buildTimeoutQc(0n, [
        ['n0', null, C.signTimeoutVote(0n, null, kp0.secretKey, cid)],
        ['n1', null, C.signTimeoutVote(0n, null, kp1.secretKey, cid)],
        ['n2', null, C.signTimeoutVote(0n, null, kp2.secretKey, cid)],
      ], null)
      store.log.saveState({
        currentView: 1n,
        commitSeq: 5n,
        commitView: 0n,
        commitQc: commitQc5,
        lastTimeoutQc: timeoutQc0,
        lastHighEntry: { seq: 5n, entryView: 0n, prevHash: hashes[4], prevDigest: ZERO_HASH, entry: Buffer.from('cmd-5'), entryHash: hashes[5] },
      })
      store.db.prepare(
        'UPDATE monsterft_meta SET applied_seq = ?, applied_entry_hash = ?, applied_patchset_hash = ? WHERE id = 1',
      ).run(5n, hashes[5], hash(Buffer.from('ps-5')))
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

    // Reopen and verify persistence + hash verification + lastTimeoutQc/lastHighEntry + applied_patchset_hash.
    store.close()
    const reopened = new ProtocolStore(base)
    reopened.open()
    t.equal(reopened.log.seq, 6n)
    t.equal(reopened.log.state.currentView, 1n)
    t.equal(reopened.log.state.commitSeq, 5n)
    t.equal(reopened.log.state.lastTimeoutQc?.view, 0n, 'lastTimeoutQc persisted across reopen')
    t.equal(reopened.log.state.lastHighEntry?.seq, 5n, 'lastHighEntry persisted across reopen')
    const meta = reopened.loadMeta()
    t.ok(meta.applied_patchset_hash.equals(hash(Buffer.from('ps-5'))), 'applied_patchset_hash persisted across reopen')
    reopened.close()

    // Corrupt a byte in bft_log entry on disk -> readHead throws LOG_CORRUPT!
    const raw = new ProtocolStore(base)
    raw.open()
    raw.db.prepare('UPDATE bft_log SET entry = ? WHERE seq = 6').run(Buffer.from('tampered'))
    t.throws(() => raw.log.get(6n), (err) => err.code === Err.LOG_CORRUPT, 'tampered log row triggers LOG_CORRUPT')

    // Corrupt monsterft_meta bounds -> loadMeta() throws MONSTER_CORRUPT (C18)!
    raw.db.prepare('UPDATE monsterft_meta SET scrub_next_page = 0 WHERE id = 1').run()
    t.throws(() => raw.loadMeta(), (err) => err.code === Err.MONSTER_CORRUPT, 'invalid scrub_next_page triggers MONSTER_CORRUPT')
    raw.db.prepare('UPDATE monsterft_meta SET scrub_next_page = 1, applied_seq = -5 WHERE id = 1').run()
    t.throws(() => raw.loadMeta(), (err) => err.code === Err.MONSTER_CORRUPT, 'invalid applied_seq triggers MONSTER_CORRUPT')
    raw.db.prepare('UPDATE monsterft_meta SET applied_seq = 5, applied_patchset_hash = ? WHERE id = 1').run(Buffer.from([1, 2, 3]))
    t.throws(() => raw.loadMeta(), (err) => err.code === Err.MONSTER_CORRUPT, 'bad applied_patchset_hash length triggers MONSTER_CORRUPT')
    raw.db.prepare('UPDATE monsterft_meta SET applied_patchset_hash = NULL WHERE id = 1').run()

    // Corrupt bft_state consistency (commit_seq >= 0 with commit_qc = NULL) -> open() throws LOG_CORRUPT (C18)!
    raw.db.prepare('UPDATE bft_state SET commit_qc = NULL WHERE id = 1').run()
    raw.close()
    const badState = new ProtocolStore(base)
    t.throws(() => badState.open(), (err) => err.code === Err.LOG_CORRUPT, 'commit_seq >= 0 without commit_qc triggers LOG_CORRUPT')

    // C-2b: ProtocolStore with requireExisting: true rejects 0-byte or missing DB1 files with REPAIR_CORRUPT.
    const zeroBase = path.join(dir, 'zero')
    fs.writeFileSync(`${zeroBase}1`, Buffer.alloc(0))
    const zeroStore = new ProtocolStore(zeroBase)
    t.throws(() => zeroStore.open(null, { requireExisting: true }), (err) => err.code === Err.REPAIR_CORRUPT, 'C-2b: 0-byte DB1 with requireExisting throws REPAIR_CORRUPT')

    // S-14: BftLog.putEntry validates genesis prevHash === ZERO_HASH & uncommitted overwrite prevHash;
    // rangeReverse enforces 160-byte per-row framing overhead!
    const s14Base = path.join(dir, 's14')
    const s14Store = new ProtocolStore(s14Base)
    s14Store.open()
    try {
      t.throws(() => {
        s14Store.log.putEntry({
          seq: 0n, entryView: 0n, prevHash: Buffer.alloc(16, 0xaa), prevDigest: ZERO_HASH, entry: Buffer.alloc(0),
        })
      }, (err) => err.code === Err.BFT_ILLEGAL, 'S-14: putEntry rejected non-ZERO_HASH genesis prevHash')
      const g0 = s14Store.log.putEntry({
        seq: 0n, entryView: 0n, prevHash: ZERO_HASH, prevDigest: ZERO_HASH, entry: Buffer.alloc(0),
      })
      const r1 = s14Store.log.putEntry({
        seq: 1n, entryView: 0n, prevHash: g0.entryHash, prevDigest: ZERO_HASH, entry: Buffer.from('a'),
      })
      t.throws(() => {
        s14Store.log.putEntry({
          seq: 1n, entryView: 1n, prevHash: Buffer.alloc(16, 0xbb), prevDigest: ZERO_HASH, entry: Buffer.from('b'),
        })
      }, (err) => err.code === Err.BFT_ILLEGAL, 'S-14: putEntry rejected broken prevHash on uncommitted overwrite')
      const r2 = s14Store.log.putEntry({
        seq: 2n, entryView: 0n, prevHash: r1.entryHash, prevDigest: ZERO_HASH, entry: Buffer.from('c'),
      })
      // With 160-byte overhead per row, 2 rows need >= 322 bytes -> maxBytes = 250 returns only 1 row!
      const limited = s14Store.log.rangeReverse(r2.seq, 10, 250)
      t.equal(limited.length, 1, 'S-14: rangeReverse respected 160-byte row overhead estimate')
    } finally {
      s14Store.close()
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})
