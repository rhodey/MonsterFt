import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'tape'
import * as api from '../src2/index.js'
import * as C from '../src2/crypto.js'
import * as util from '../src2/util.js'
import * as wire from '../src2/wire.js'
import { ApplyRunner } from '../src2/apply.js'
import { decodeEntry } from '../src2/monster.js'
import { ProtocolStore, randomGeneration, databasePaths, fileExists } from '../src2/storage.js'
import { countDatabaseFiles } from '../src2/node.js'
import { RepairDb1 } from '../src2/repair/repair-db1.js'

function makeLocalPair(id, peers, secretKey, send, dbPath, applyFn, opts = {}) {
  const local = new Map()
  const node = new api.MonsterNode(id, peers, secretKey, send, (to, frame) => {
    local.get(to)?.onReceive(frame, 'node')
  }, dbPath, opts)
  const applyProc = new api.MonsterApply(id, (to, frame) => {
    local.get(to)?.onReceive(frame, 'apply')
  }, dbPath, applyFn, { walCheckpoint: opts.walCheckpoint })
  applyProc.on('error', () => {})
  local.set('node', node)
  local.set('apply', applyProc)
  return {
    node,
    applyProc,
    async close() {
      await Promise.allSettled([node.close(), applyProc.close()])
    },
  }
}

test('public API: exports, 3f+1 tier defaults, and quorum/key validation', (t) => {
  t.equal(typeof api.MonsterNode, 'function', 'MonsterNode exported')
  t.equal(typeof api.MonsterApply, 'function', 'MonsterApply exported')
  t.equal(typeof api.Supervisor, 'function', 'Supervisor exported')
  t.equal(typeof api.TcpCluster, 'function', 'TcpCluster exported')
  t.equal(typeof api.tcpServer, 'function', 'tcpServer exported')
  t.equal(typeof api.tcpClient, 'function', 'tcpClient exported')
  t.equal(typeof api.UdxRouter, 'function', 'UdxRouter exported')
  t.equal(typeof api.udxServer, 'function', 'udxServer exported')
  t.equal(typeof api.udxClient, 'function', 'udxClient exported')
  t.equal(typeof api.generateKeyPair, 'function', 'generateKeyPair exported')
  t.equal(typeof api.publicKeyFromSecret, 'function', 'publicKeyFromSecret exported')
  t.equal(typeof api.verifySyncQc, 'function', 'verifySyncQc exported')
  t.equal(typeof api.ErrorWithCode, 'function', 'ErrorWithCode exported')
  t.equal('HEARTBEAT_TIMEOUT' in api.ErrorCodes, false, 'HEARTBEAT_TIMEOUT dropped from v2 ErrorCodes')
  t.equal('REPL_FORGOT' in api.ErrorCodes, false, 'REPL_FORGOT dropped from v2 ErrorCodes')
  t.equal(api.LEADER, 'leader', 'LEADER constant')
  t.equal(api.REPLICA, 'replica', 'REPLICA constant')
  t.equal(api.VIEW_CHANGE, 'view_change', 'VIEW_CHANGE constant')

  // Recommended 3-tier ladder (N=4/Q=3, N=7/Q=5, N=10/Q=7)
  t.equal(api.defaultQuorum(4), 3, 'Tier 1: N=4 -> Q=3')
  t.equal(api.byzantineTolerance(4, 3), 1, 'Tier 1: b=1')
  t.equal(api.crashTolerance(4, 3), 1, 'Tier 1: c=1')

  t.equal(api.defaultQuorum(7), 5, 'Tier 2: N=7 -> Q=5')
  t.equal(api.byzantineTolerance(7, 5), 2, 'Tier 2: b=2')
  t.equal(api.crashTolerance(7, 5), 2, 'Tier 2: c=2')

  t.equal(api.defaultQuorum(10), 7, 'Tier 3 (Flagship): N=10 -> Q=7')
  t.equal(api.byzantineTolerance(10, 7), 3, 'Tier 3: b=3')
  t.equal(api.crashTolerance(10, 7), 3, 'Tier 3: c=3')

  // UpRight safety bound: 2Q - N >= 2 MUST be enforced!
  t.throws(() => api.validateQuorum(4, 2), /quorum/, 'N=4 Q=2 rejected (2Q-N=0)')
  t.throws(() => api.validateQuorum(5, 3), /quorum/, 'N=5 Q=3 rejected (2Q-N=1 < 2, b=0!)')
  t.equal(api.validateQuorum(5, 4), 4, 'N=5 Q=4 accepted (2Q-N=3, b=2, c=1)')

  // Keypair round-trip & mismatched key rejection in MonsterNode constructor.
  const peers = {}
  const kps = []
  for (let i = 0; i < 4; i++) {
    const kp = api.generateKeyPair()
    t.equal(api.publicKeyFromSecret(kp.secretKey).equals(kp.publicKey), true, `sk->pk matches for n${i}`)
    peers[`n${i}`] = kp.publicKey
    kps.push(kp)
  }

  // Wrong secretKey for id must throw ARGUMENT_ILLEGAL.
  let mismatchErr = null
  try {
    new api.MonsterNode('n0', peers, kps[1].secretKey, () => {}, () => {}, '/tmp/unused')
  } catch (err) {
    mismatchErr = err
  }
  t.equal(mismatchErr?.code, api.ErrorCodes.ARGUMENT_ILLEGAL, 'mismatched secretKey rejected with ARGUMENT_ILLEGAL')

  // Unsafe quorum option rejected in MonsterNode constructor.
  let qErr = null
  try {
    new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, () => {}, '/tmp/unused', { quorum: 2 })
  } catch (err) {
    qErr = err
  }
  t.equal(qErr?.code, api.ErrorCodes.ARGUMENT_ILLEGAL, 'unsafe quorum rejected in MonsterNode')

  // v1 option parity: applyTimeout defaults to 2 * appendTimeout; repairPages=0/repairTimeout=0 disables repair;
  // viewChangeTimeout is strictly derived (floor(viewTimeout / 3)); supervisorHeartbeatTimeout = 3 * supervisorHeartbeatInterval.
  const node = new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, () => {}, '/tmp/unused', {
    viewTimeout: 900,
    viewChangeTimeout: 99_999, // ignored: strictly derived
    appendTimeout: 4_000,
    repairPages: 0,
    repairTimeout: 0,
    supervisorHeartbeatInterval: 500,
  })
  t.equal(node.applyTimeout, 8_000, 'applyTimeout defaults to 2 * appendTimeout')
  t.equal(node.opts.viewChangeTimeout, 300, 'viewChangeTimeout is strictly derived as floor(viewTimeout / 3)')
  t.equal(node.opts.repairPages, 0, 'repairPages=0 with repairTimeout=0 accepted to disable repair')
  t.equal(node.opts.repairTimeout, 0, 'repairTimeout=0 accepted when repairPages=0')
  t.equal(node._supHbInterval, 500, 'supervisorHeartbeatInterval respected')
  t.equal(node._supHbTimeout, 1_500, 'supervisorHeartbeatTimeout strictly derived as 3 * supervisorHeartbeatInterval')

  t.throws(
    () => new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, () => {}, '/tmp/unused', { repairPages: 0, repairTimeout: 100 }),
    /repairPages and repairTimeout/,
    'mismatched repairPages=0 / repairTimeout>0 rejected',
  )

  t.end()
})

test('generation fencing: duplicate process open fences stale node with GENERATION_DIFF without triggering repair', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-gen-'))
  const dbPath = path.join(dir, 'node.db')
  const peers = {}
  const kps = []
  for (let i = 0; i < 4; i++) {
    const kp = api.generateKeyPair()
    peers[`n${i}`] = kp.publicKey
    kps.push(kp)
  }

  const pairA = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, dbPath, () => {}, {
    firstEver: true,
    walCheckpoint: false,
    tickInterval: 10,
  })
  const pairB = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, dbPath, () => {}, {
    firstEver: false,
    walCheckpoint: false,
    tickInterval: 10,
  })
  const nodeA = pairA.node
  const nodeB = pairB.node

  try {
    let errA = null
    const errAPromise = new Promise((resolve) => {
      nodeA.once('error', (err) => { errA = err; resolve(err) })
    })
    nodeB.on('error', () => {})

    await nodeA.open()
    t.equal(nodeA.isOpen, true, 'first node opened cleanly')

    // Opening a second MonsterNode on the same databasePath claims a fresh generation in DB1 & DB2.
    await nodeB.open()
    t.equal(nodeB.isOpen, true, 'second node claimed fresh generation and opened cleanly')

    await errAPromise
    t.equal(errA?.code, api.ErrorCodes.GENERATION_DIFF, 'stale first node halted with GENERATION_DIFF')
    t.equal(nodeA.isOpen, false, 'stale first node is closed/stopped')
    t.equal(nodeA.repairNeeded, false, 'GENERATION_DIFF does not falsely mark disk for repair')
    t.equal(nodeB.isOpen, true, 'newer node remains healthy')

    // Verify RepairDb1.pin rejects a mismatched generation with GENERATION_DIFF.
    const db1Path = databasePaths(dbPath).db1
    const rdb1 = new RepairDb1(db1Path)
    let pinErr = null
    try {
      rdb1.pin({ attempt: Buffer.alloc(32, 1), leader: 'n0', target: 'n1', view: 0n, seq: 0n, hash: Buffer.alloc(16, 1) }, randomGeneration())
    } catch (err) {
      pinErr = err
    } finally {
      rdb1.close()
    }
    t.equal(pinErr?.code, api.ErrorCodes.GENERATION_DIFF, 'RepairDb1.pin rejects stale generation with GENERATION_DIFF')
  } finally {
    await pairA.close()
    await pairB.close()
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('generation fencing: DB2 generation change fences ApplyRunner with GENERATION_DIFF before commit', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-gen-db2-'))
  const dbPath = path.join(dir, 'node.db')
  const runner = new ApplyRunner('n0', dbPath, (db, data, view, seq) => {
    if (seq === 0n) {
      db.exec('CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)')
      return null
    }
    db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run('k', data.toString())
    return 'ok'
  }, { walCheckpoint: false })

  try {
    const gen1 = randomGeneration()
    runner.open(gen1)
    const h0 = C.entryHash(0n, 0n, Buffer.alloc(16), Buffer.alloc(16), Buffer.from('seq0'))
    await runner.execute({ entryView: 0n, seq: 0n, entryHash: h0, items: null })
    t.equal(runner.readReceipt().seq, 0n, 'seq 0 applied under gen1')

    // Simulate another process claiming gen2 in DB2.
    const gen2 = randomGeneration()
    const ext = new DatabaseSync(databasePaths(dbPath).db2, { readBigInts: true })
    try {
      ext.prepare('UPDATE monsterft_generation SET generation = ? WHERE id = 1').run(gen2)
    } finally {
      ext.close()
    }

    const h1 = C.entryHash(1n, 0n, h0, Buffer.alloc(16), Buffer.from('seq1'))
    let applyErr = null
    try {
      await runner.execute({ entryView: 0n, seq: 1n, entryHash: h1, items: [Buffer.from('v1')] })
    } catch (err) {
      applyErr = err
    }
    t.equal(applyErr?.code, api.ErrorCodes.GENERATION_DIFF, 'ApplyRunner fenced with GENERATION_DIFF')

    // Verify the rolled-back DB2 still has receipt seq 0 and no row written.
    const check = new DatabaseSync(databasePaths(dbPath).db2, { readBigInts: true })
    try {
      const receiptRow = check.prepare('SELECT seq FROM monsterft_meta_apply WHERE id = 1').get()
      const kvRow = check.prepare('SELECT COUNT(*) AS n FROM kv').get()
      t.equal(receiptRow.seq, 0n, 'DB2 receipt stayed at seq 0 after GENERATION_DIFF rollback')
      t.equal(kvRow.n, 0n, 'DB2 user table stayed unmodified after GENERATION_DIFF rollback')
    } finally {
      check.close()
    }
  } finally {
    await runner.close().catch(() => {})
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('FRAME_CORRUPT vs RPC_ILLEGAL: bad msgpack frame warns without crashing; stored BLOB corruption triggers REPAIR_CORRUPT', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-frame-'))
  const dbPath = path.join(dir, 'node.db')
  const peers = {}
  const kps = []
  for (let i = 0; i < 4; i++) {
    const kp = api.generateKeyPair()
    peers[`n${i}`] = kp.publicKey
    kps.push(kp)
  }

  const pair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, dbPath, () => {}, {
    firstEver: true,
    walCheckpoint: false,
    tickInterval: 20,
  })
  const node = pair.node
  const warnings = []
  const errors = []
  node.on('warn', (err) => warnings.push(err))
  node.on('error', (err) => errors.push(err))

  try {
    await node.open()
    const cid = C.clusterId(C.normalizePeers(peers).pubKeys)

    // 1. Corrupt MessagePack payload after 64-byte signature slot -> warn(FRAME_CORRUPT), NO crash!
    const badPayload = Buffer.from([0xc4, 0x05, 0x01]) // bin8 declaring 5 bytes, only 1 present
    const badFrame = Buffer.concat([Buffer.alloc(64, 0xaa), badPayload])
    node.onReceive(badFrame)

    // 2. P-4: Valid MessagePack frame with tampered Ed25519 signature -> warn(SIG_INVALID), NO crash!
    const tamperedFrame = C.encodeSignedFrame({ from: 'n1', type: 'heartbeat', view: 0n, commitSeq: 0n }, kps[1].secretKey, cid)
    tamperedFrame[0] ^= 0xff
    node.onReceive(tamperedFrame)

    // 3. Valid signed raw frames with unknown RPC type and malformed propose -> warn(RPC_ILLEGAL), NO crash!
    node.onReceive(C.encodeSignedFrame({ from: 'n1', type: 'not_a_real_rpc' }, kps[1].secretKey, cid))
    node.onReceive(C.encodeSignedFrame({ from: 'n1', type: 'propose', view: 'bad' }, kps[1].secretKey, cid))

    // Flush queued turns.
    await new Promise((r) => setTimeout(r, 30))

    t.equal(errors.length, 0, 'bad network frames never cause fatal error')
    t.equal(node.isOpen, true, 'node stays open after bad network frames')
    t.equal(warnings.some((w) => w.code === api.ErrorCodes.FRAME_CORRUPT), true, 'invalid msgpack frame emitted warn(FRAME_CORRUPT)')
    t.equal(warnings.some((w) => w.code === api.ErrorCodes.SIG_INVALID), true, 'P-4: tampered frame signature emitted warn(SIG_INVALID)')
    t.equal(
      warnings.filter((w) => w.code === api.ErrorCodes.RPC_ILLEGAL).length >= 2,
      true,
      'unknown type and malformed propose emitted warn(RPC_ILLEGAL)',
    )
    await pair.close()

    // 3. Stored bft_log.entry invalid MessagePack -> MONSTER_CORRUPT (not FRAME_CORRUPT).
    let entryErr = null
    try { decodeEntry(badPayload) } catch (err) { entryErr = err }
    t.equal(entryErr?.code, api.ErrorCodes.MONSTER_CORRUPT, 'corrupt stored entry BLOB throws MONSTER_CORRUPT')

    // 4. Stored bft_state.commit_qc invalid MessagePack -> LOG_CORRUPT -> startup REPAIR_CORRUPT (repairNeeded = true).
    const ext = new DatabaseSync(databasePaths(dbPath).db1, { readBigInts: true })
    try {
      ext.prepare('UPDATE bft_state SET commit_qc = ? WHERE id = 1').run(badPayload)
    } finally {
      ext.close()
    }

    const store = new ProtocolStore(dbPath)
    let logErr = null
    try { store.open() } catch (err) { logErr = err }
    t.equal(logErr?.code, api.ErrorCodes.LOG_CORRUPT, 'corrupt stored bft_state QC BLOB throws LOG_CORRUPT')

    const reopenedPair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, dbPath, () => {}, {
      firstEver: false,
      walCheckpoint: false,
    })
    const reopened = reopenedPair.node
    reopened.on('error', () => {})
    let openErr = null
    try { await reopened.open() } catch (err) { openErr = err }
    t.equal(openErr?.code, api.ErrorCodes.REPAIR_CORRUPT, 'corrupt bft_state QC BLOB classifies as startup REPAIR_CORRUPT')
    t.equal(reopened.repairNeeded, true, 'node marks repairNeeded for auto-repair on corrupt bft_state QC BLOB')
    await reopenedPair.close()

    // 5. Runtime engine.fatal(MONSTER_CORRUPT) maps through _fatal() -> REPAIR_CORRUPT (repairNeeded = true).
    const dir2 = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-fatal-'))
    const dbPath2 = path.join(dir2, 'node.db')
    const pair2 = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, dbPath2, () => {}, {
      firstEver: true,
      walCheckpoint: false,
    })
    const node2 = pair2.node
    try {
      let fatalErr = null
      node2.on('error', (err) => { fatalErr = err })
      await node2.open()
      node2.engine.fatal(new api.ErrorWithCode('simulated metadata corruption', api.ErrorCodes.MONSTER_CORRUPT))
      t.equal(fatalErr?.code, api.ErrorCodes.REPAIR_CORRUPT, 'runtime engine.fatal(MONSTER_CORRUPT) maps to REPAIR_CORRUPT')
      t.equal(node2.repairNeeded, true, 'runtime engine.fatal(MONSTER_CORRUPT) sets repairNeeded = true')
      await pair2.close()

      // 6. Invalid integer repair_state (999) AND persisted REPAIR_CORRUPT both fail closed with startup REPAIR_CORRUPT.
      for (const badState of [999, api.ErrorCodes.REPAIR_CORRUPT]) {
        const ext2 = new DatabaseSync(databasePaths(dbPath2).db1, { readBigInts: true })
        try {
          ext2.prepare('UPDATE monsterft_meta SET repair_state = ? WHERE id = 1').run(badState)
        } finally {
          ext2.close()
        }
        const reopened2Pair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, dbPath2, () => {}, {
          firstEver: false,
          walCheckpoint: false,
        })
        const reopened2 = reopened2Pair.node
        reopened2.on('error', () => {})
        let metaErr = null
        try { await reopened2.open() } catch (err) { metaErr = err }
        t.equal(metaErr?.code, api.ErrorCodes.REPAIR_CORRUPT, `stored repair_state=${badState} classifies as startup REPAIR_CORRUPT`)
        t.equal(reopened2.repairNeeded, true, `stored repair_state=${badState} sets repairNeeded = true`)
        await reopened2Pair.close()
      }

      // 6b. S-9: Corrupt DB2 monsterft_meta_apply.local_digest (wrong hash & invalid length) fails open() with REPAIR_CORRUPT!
      const s9Path = path.join(dir2, 's9.db')
      const s9Pair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, s9Path, () => {}, {
        firstEver: true,
        walCheckpoint: false,
      })
      const s9Node = s9Pair.node
      s9Node.on('error', () => {})
      await s9Node.open()
      // Write a committed receipt at seq 0 in both DB1 and DB2, then close cleanly.
      const zeroHash = Buffer.alloc(16, 0x00)
      const h0 = Buffer.alloc(16, 0x42)
      s9Node.store.inTransaction(() => {
        s9Node.store.updateMeta({
          applied_seq: 0n,
          applied_entry_hash: h0,
          receipt_seq: 0n,
          receipt_entry_hash: h0,
          applied_local_digest: zeroHash,
        })
      })
      s9Pair.applyProc.db.prepare(
        'UPDATE monsterft_meta_apply SET seq = 0, entry_hash = ?, local_digest = ? WHERE id = 1',
      ).run(h0, zeroHash)
      await s9Pair.close()

      for (const [label, badDigest] of [['wrong-hash', Buffer.alloc(16, 0xee)], ['bad-len', Buffer.from([1, 2, 3])]]) {
        const db2Ext = new DatabaseSync(databasePaths(s9Path).db2, { readBigInts: true })
        try {
          db2Ext.prepare('UPDATE monsterft_meta_apply SET local_digest = ? WHERE id = 1').run(badDigest)
        } finally {
          db2Ext.close()
        }
        const s9ReopenPair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, s9Path, () => {}, {
          firstEver: false,
          walCheckpoint: false,
        })
        const s9Reopen = s9ReopenPair.node
        s9Reopen.on('error', () => {})
        let s9Err = null
        try { await s9Reopen.open() } catch (err) { s9Err = err }
        t.equal(s9Err?.code, api.ErrorCodes.REPAIR_CORRUPT, `S-9 (${label}): corrupt DB2 local_digest fails open() with REPAIR_CORRUPT`)
        t.equal(s9Reopen.repairNeeded, true, `S-9 (${label}): marks repairNeeded = true`)
        await s9ReopenPair.close()
      }

      // 7. C-2b: Opening with firstEver=false over 0-byte DB1/DB2 files fails closed with REPAIR_CORRUPT!
      const zeroPath = path.join(dir2, 'zero.db')
      fs.writeFileSync(databasePaths(zeroPath).db1, Buffer.alloc(0))
      fs.writeFileSync(databasePaths(zeroPath).db2, Buffer.alloc(0))
      const zeroPair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, zeroPath, () => {}, {
        firstEver: false,
        walCheckpoint: false,
      })
      const zeroNode = zeroPair.node
      zeroNode.on('error', () => {})
      let zeroErr = null
      try { await zeroNode.open() } catch (err) { zeroErr = err }
      t.equal(zeroErr?.code, api.ErrorCodes.REPAIR_CORRUPT, 'C-2b: 0-byte DB1/DB2 with firstEver=false fails closed with REPAIR_CORRUPT')
      t.equal(zeroNode.repairNeeded, true, 'C-2b: 0-byte DB1/DB2 sets repairNeeded = true')
      await zeroPair.close()
    } finally {
      await pair2.close()
      fs.rmSync(dir2, { recursive: true, force: true })
    }
  } finally {
    await pair.close()
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('C-2 & M-1: malformed-type RPC fuzzing across all handlers never crashes node; assertDepth guards nested Map/Set', async (t) => {
  // M-1: wire.encodePayload enforces MAX_DEPTH on nested Maps and Sets!
  let deepMap = new Map()
  let cur = deepMap
  for (let i = 0; i < 140; i++) {
    const next = new Map()
    cur.set('k', next)
    cur = next
  }
  t.throws(() => wire.encodePayload(deepMap), (err) => err.code === api.ErrorCodes.FRAME_CORRUPT, 'M-1: deeply nested Map throws FRAME_CORRUPT')

  let deepSet = new Set()
  let curSet = deepSet
  for (let i = 0; i < 140; i++) {
    const next = new Set()
    curSet.add(next)
    curSet = next
  }
  t.throws(() => wire.encodePayload(deepSet), (err) => err.code === api.ErrorCodes.FRAME_CORRUPT, 'M-1: deeply nested Set throws FRAME_CORRUPT')

  // C-2: Fuzz every RPC handler on a live MonsterNode with wrong-type fields (numbers/strings/nulls/objects) -> ZERO fatal errors!
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-fuzz-'))
  const peers = {}
  const kps = []
  for (let i = 0; i < 4; i++) {
    const kp = api.generateKeyPair(Buffer.alloc(32, i + 71))
    peers[`n${i}`] = kp.publicKey
    kps.push(kp)
  }
  const { pubKeys } = C.normalizePeers(peers)
  const cid = C.clusterId(pubKeys)
  const pair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, path.join(dir, 'n0'), () => {}, {
    firstEver: true, walCheckpoint: false, tickInterval: 10,
  })
  const node = pair.node
  const errors = []
  node.on('error', (err) => errors.push(err))
  node.on('warn', () => {})
  try {
    await node.open()
    const fuzzMsgs = [
      { from: 'n1', type: 'propose', view: 0n, seq: 1n, entryView: 0n, prevHash: 123, prevDigest: 'x', entryHash: [], entry: 456, lockQc: 99 },
      { from: 'n1', type: 'prepare_vote', view: 0n, seq: 1n, entryHash: 123, sig: 456 },
      { from: 'n1', type: 'prepare', prepareQc: { kind: 'prepare', view: 0n, seq: 1n, prevHash: 1, prevDigest: 2, entryHash: 3, signatures: [['n0', 123], ['n1', 456], ['n2', 789]] } },
      { from: 'n1', type: 'sync_vote', view: 0n, seq: 1n, entryHash: Buffer.alloc(16), localDigest: Buffer.alloc(16), sig: 123 },
      { from: 'n1', type: 'commit', syncQc: { kind: 'sync', view: 0n, seq: 1n, entryHash: Buffer.alloc(16), localDigest: Buffer.alloc(16), signatures: [['n0', 123], ['n1', 'x'], ['n2', {}]] } },
      { from: 'n1', type: 'timeout', view: 0n, highQc: null, highEntry: 123, sig: 123 },
      { from: 'n1', type: 'new_view', view: 1n, timeoutQc: { kind: 'timeout', view: 0n, highQc: null, votes: [['n0', null, 123], ['n1', null, 456], ['n2', null, 789]] } },
      { from: 'n1', type: 'heartbeat', view: 0n, commitSeq: 0n, commitQc: 123 },
      { from: 'n1', type: 'no_quorum', proof: { kind: 'no_quorum', view: 0n, seq: 1n, entryHash: Buffer.alloc(16), prepareQc: 123, votes: [['n0', Buffer.alloc(16), 999]] } },
      { from: 'n1', type: 'forward', cid: 1n, view: 0n, items: [123] },
      { from: 'n1', type: 'forward_ack', cid: 1n, view: 0n, cmdSeq: 1n, syncQc: 123 },
      { from: 'n1', type: 'repair_request', cid: 1n, view: 0n, attempt: 'a'.repeat(32), repairPages: 4, sig: 123 },
      { from: 'n1', type: 'repair_forward', target: 'n3', view: 0n, attempt: 'a'.repeat(32), repairPages: 4, sig: 123 },
      { from: 'n1', type: 'repair_report', cid: 1n, session: { seq: 1n, hash: null }, report: { from: 'n1', sig: 123 } },
      { from: 'n1', type: 'repair_nominee', session: { seq: 1n, hash: null }, boundarySyncQc: 123, manifestQc: {} },
      { from: 'n1', type: 'repair_installed', cid: 1n, session: 123, blankDisk: true },
      { from: 'n1', type: 'repair_release', cid: 1n, session: 123, advanceView: 'bad' },
      { from: 'n1', type: 'repair_read_db1_log', cid: 1n, session: 123, toSeq: 1n, maxEntries: 10, maxBytes: 1000 },
      { from: 'n1', type: 'repair_read_db2', cid: 1n, session: 123, group: 0 },
    ]
    for (const msg of fuzzMsgs) {
      node.onReceive(C.encodeSignedFrame(msg, kps[1].secretKey, cid))
    }
    await new Promise((r) => setTimeout(r, 50))
    t.equal(errors.length, 0, 'C-2: ZERO fatal crashes across all 19 malformed-type RPC fuzz packets')
    t.equal(node.isOpen, true, 'C-2: node stayed completely healthy and open after malformed-type fuzzing')
  } finally {
    await pair.close()
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})

test('S-12, S-13, S-14: BftLog.open FD cleanup, ApplyRunner deferCommit:false on staged tx, and validation/TcpCluster bounds', async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mft2-s1214-'))
  try {
    // 1. S-12: BftLog.open() closes DB handle and leaves _open=false when prepare() fails on corrupt DB1!
    const s12Base = path.join(dir, 's12')
    const store1 = new ProtocolStore(s12Base)
    store1.open()
    store1.close()
    const raw = new DatabaseSync(databasePaths(s12Base).db1)
    raw.exec('DROP TABLE bft_log')
    raw.close()
    const store2 = new ProtocolStore(s12Base)
    let openErr = null
    try { store2.open(null, { requireExisting: true }) } catch (err) { openErr = err }
    t.ok(openErr !== null, 'S-12: open(requireExisting) throws on missing bft_log table')
    t.equal(store2.log.isOpen, false, 'S-12: failed BftLog.open() leaves isOpen === false')
    t.equal(store2.log.db, null, 'S-12: failed BftLog.open() closed and cleared SQLite connection (zero FD leak)')
    store2.close()

    // 2. S-13: ApplyRunner.execute({ deferCommit: false }) commits matching _staged tx!
    const arPath = path.join(dir, 's13.db')
    const ar = new ApplyRunner('s13', arPath, (db, data, _v, seq) => {
      if (seq === 0n) { db.exec('CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT) STRICT'); return null }
      const op = JSON.parse(data.toString('utf8'))
      db.prepare('INSERT INTO t (k, v) VALUES (?, ?)').run(op.k, op.v)
      return op.v
    })
    ar.open(randomGeneration(), { firstEver: true })
    try {
      const h0 = C.entryHash(0n, 0n, util.ZERO_HASH, util.ZERO_HASH, Buffer.alloc(0))
      const r0 = await ar.execute({ entryView: 0n, seq: 0n, entryHash: h0, items: [], deferCommit: false })
      t.equal(r0.staged, false, 'S-13: seq 0 committed')
      const item1 = Buffer.from(JSON.stringify({ k: 1, v: 'hi' }))
      const h1 = C.entryHash(1n, 0n, h0, util.ZERO_HASH, item1)
      const r1Staged = await ar.execute({ entryView: 0n, seq: 1n, entryHash: h1, items: [item1], deferCommit: true })
      t.equal(r1Staged.staged, true, 'S-13: seq 1 staged uncommitted')
      t.equal(ar.db.isTransaction, true, 'S-13: DB2 transaction open while staged')
      const r1Committed = await ar.execute({ entryView: 0n, seq: 1n, entryHash: h1, items: [item1], deferCommit: false })
      t.equal(r1Committed.staged, false, 'S-13: matching _staged committed when deferCommit: false requested!')
      t.equal(ar.db.isTransaction, false, 'S-13: DB2 transaction committed cleanly')
    } finally {
      await ar.close()
    }

    // 3. S-14: validateQuorum(n < 4), wire.maxFrameBytes(<= 64), MonsterNode scrub validation, and TcpCluster options!
    t.throws(() => util.validateQuorum(3, 3), (err) => err.code === api.ErrorCodes.ARGUMENT_ILLEGAL, 'S-14: validateQuorum rejects N < 4')
    const prevMax = process.env.FT_MAX_FRAME_BYTES
    process.env.FT_MAX_FRAME_BYTES = '32'
    try {
      t.throws(() => wire.maxFrameBytes(), (err) => err.code === api.ErrorCodes.ARGUMENT_ILLEGAL, 'S-14: maxFrameBytes rejects <= 64 B')
    } finally {
      if (prevMax === undefined) { delete process.env.FT_MAX_FRAME_BYTES }
      else { process.env.FT_MAX_FRAME_BYTES = prevMax }
    }
    const peers = {}
    const kps = []
    for (let i = 0; i < 4; i++) {
      const kp = api.generateKeyPair(Buffer.alloc(32, i + 91))
      peers[`n${i}`] = kp.publicKey
      kps.push(kp)
    }
    t.throws(
      () => new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, () => {}, path.join(dir, 'badscrub'), { scrubPages: -1 }),
      (err) => err.code === api.ErrorCodes.ARGUMENT_ILLEGAL,
      'S-14: MonsterNode constructor validates scrub options immediately',
    )
    const tcpPeers = Object.fromEntries(['n0', 'n1', 'n2', 'n3'].map((id, i) => [id, { host: '127.0.0.1', port: 41000 + i }]))
    const tcp = new api.TcpCluster('n0', tcpPeers, { bodyTimeout: 2_500, maxConnections: 12 })
    t.equal(tcp.bodyTimeout, 2_500, 'S-14: TcpCluster respects bodyTimeout option')
    t.equal(tcp.maxConnections, 12, 'S-14: TcpCluster respects maxConnections option')
    t.throws(
      () => new api.TcpCluster('n0', tcpPeers, { bodyTimeout: 0 }),
      (err) => err.code === api.ErrorCodes.ARGUMENT_ILLEGAL,
      'S-14: TcpCluster rejects invalid bodyTimeout',
    )

    // 4. C-13: leaderOf([]) throws ARGUMENT_ILLEGAL; fileExists/countDatabaseFiles preserve MONSTER_CORRUPT!
    t.throws(() => util.leaderOf([], 0n), (err) => err.code === api.ErrorCodes.ARGUMENT_ILLEGAL, 'C-13: leaderOf([]) throws ARGUMENT_ILLEGAL')
    const dirDb = path.join(dir, 'dir-as-db')
    fs.mkdirSync(`${dirDb}1`)
    t.throws(() => fileExists(`${dirDb}1`), (err) => err.code === api.ErrorCodes.MONSTER_CORRUPT, 'C-13: fileExists preserves MONSTER_CORRUPT on directory')
    t.throws(() => countDatabaseFiles(dirDb), (err) => err.code === api.ErrorCodes.MONSTER_CORRUPT, 'C-13: countDatabaseFiles preserves MONSTER_CORRUPT on directory')

    // 5. F-08: repairPages * pageSize bounded against FT_MAX_FRAME_BYTES in constructor & open()!
    t.throws(
      () => new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, () => {}, path.join(dir, 'f08-huge'), {
        repairPages: 200_000,
      }),
      (err) => err.code === api.ErrorCodes.ARGUMENT_ILLEGAL,
      'F-08: constructor rejects repairPages exceeding FT_MAX_FRAME_BYTES even at 512 B min pageSize',
    )
    const f08Path = path.join(dir, 'f08-frame.db')
    const prevMaxF08 = process.env.FT_MAX_FRAME_BYTES
    process.env.FT_MAX_FRAME_BYTES = String(512 * 1024) // 512 KiB max frame -> 128 * 4 KiB > 512 KiB - overhead!
    try {
      const f08SmallPair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, f08Path, () => {}, {
        firstEver: true,
        walCheckpoint: false,
        repairPages: 128, // fits at 512 B min pageSize (74 KiB), but 128 * (4096 + 64) + 4096 = 536_576 > 524_224!
      })
      const f08Small = f08SmallPair.node
      f08Small.on('error', () => {})
      let f08Err = null
      try { await f08Small.open() } catch (err) { f08Err = err }
      t.equal(f08Err?.code, api.ErrorCodes.ARGUMENT_ILLEGAL, 'F-08: open() rejects repairPages * actual pageSize exceeding FT_MAX_FRAME_BYTES with ARGUMENT_ILLEGAL')
      await f08SmallPair.close()
      for (const p of [databasePaths(f08Path).db1, databasePaths(f08Path).db2]) {
        for (const s of ['', '-wal', '-shm']) { fs.rmSync(p + s, { force: true }) }
      }

      const f08OkPair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, f08Path, () => {}, {
        firstEver: true,
        walCheckpoint: false,
        repairPages: 64, // 64 * (4096 + 64) + 4096 = 270_336 <= 524_224!
      })
      const f08Ok = f08OkPair.node
      f08Ok.on('error', () => {})
      await f08Ok.open()
      t.equal(f08Ok.isOpen, true, 'F-08: open() accepts repairPages fitting safely inside FT_MAX_FRAME_BYTES')
      await f08OkPair.close()
    } finally {
      if (prevMaxF08 === undefined) { delete process.env.FT_MAX_FRAME_BYTES }
      else { process.env.FT_MAX_FRAME_BYTES = prevMaxF08 }
    }

    // 6. S-14.5: MonsterNode.repair() validates context.databasePath, repairPages, and deadline!
    const ctxNode = new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, () => {}, path.join(dir, 's145'), {
      firstEver: false, walCheckpoint: false,
    })
    for (const [label, badCtx] of [
      ['empty databasePath', { id: 'n0', databasePath: '', repairPages: 4, deadline: Date.now() + 1_000 }],
      ['bad repairPages', { id: 'n0', databasePath: path.join(dir, 's145'), repairPages: 0, deadline: Date.now() + 1_000 }],
      ['NaN deadline', { id: 'n0', databasePath: path.join(dir, 's145'), repairPages: 4, deadline: Number.NaN }],
    ]) {
      let repErr = null
      try { await ctxNode.repair(badCtx) } catch (err) { repErr = err }
      t.equal(repErr?.code, api.ErrorCodes.ARGUMENT_ILLEGAL, `S-14.5: repair() rejected ${label} with ARGUMENT_ILLEGAL`)
    }
    await ctxNode.close()

    // 7. B10: _clientCall succeeds when _queue is full of evictable cluster_message items!
    const prevMaxInbox = process.env.FT_MAX_INBOX
    process.env.FT_MAX_INBOX = '4'
    const b10Pair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, path.join(dir, 'b10'), () => {}, {
      firstEver: true, walCheckpoint: false,
    })
    try {
      b10Pair.node.on('error', () => {})
      await b10Pair.node.open()
      // Fill _queue to maxInbox=4 with lossy cluster_message items without pumping yet.
      b10Pair.node._pumpScheduled = true
      for (let i = 0; i < 4; i++) {
        b10Pair.node._queue.push({ type: 'cluster_message', msg: { type: 'heartbeat', from: 'n1', view: 0n, commitSeq: -1n } })
      }
      b10Pair.node._pumpScheduled = false
      const drainP = b10Pair.node.drainCmd()
      await drainP
      t.pass('B10: local drainCmd() evicted cluster_message instead of failing SEND_ERROR when _queue was full')
    } finally {
      if (prevMaxInbox === undefined) { delete process.env.FT_MAX_INBOX }
      else { process.env.FT_MAX_INBOX = prevMaxInbox }
      await b10Pair.close()
    }

    // 8. B12: Stored highest_commit_qc with localDigest === null rejected on startup with REPAIR_CORRUPT/LOG_CORRUPT!
    const b12Path = path.join(dir, 'b12')
    const b12Pair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, b12Path, () => {}, {
      firstEver: true, walCheckpoint: false,
    })
    b12Pair.node.on('error', () => {})
    await b12Pair.node.open()
    await b12Pair.close()
    const b12Cid = C.clusterId(C.normalizePeers(peers).pubKeys)
    const nullDigestQc = C.buildSyncQc(0n, 1n, Buffer.alloc(16, 5), null, new Map(
      ['n0', 'n1', 'n2'].map((id, i) => [id, C.signSyncVote(0n, 1n, Buffer.alloc(16, 5), null, kps[i].secretKey, b12Cid)]),
    ))
    const b12Store = new ProtocolStore(b12Path)
    b12Store.open()
    try {
      b12Store.inTransaction(() => b12Store.log.saveState({ highestCommitQc: nullDigestQc }))
    } finally {
      b12Store.close()
    }
    const b12Reopen = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, b12Path, () => {}, {
      firstEver: false, walCheckpoint: false,
    })
    b12Reopen.node.on('error', () => {})
    let b12Err = null
    try { await b12Reopen.node.open() } catch (e) { b12Err = e } finally { await b12Reopen.close() }
    t.equal(b12Err?.code, api.ErrorCodes.REPAIR_CORRUPT, 'B12: stored highest_commit_qc missing localDigest fails open() with REPAIR_CORRUPT')

    // 9. B13: _reconcileReceipts rejects out-of-order DB2 receipt WITHOUT mutating DB1 monsterft_meta!
    const b13Path = path.join(dir, 'b13')
    const b13Pair = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, b13Path, () => {}, {
      firstEver: true, walCheckpoint: false,
    })
    b13Pair.node.on('error', () => {})
    await b13Pair.node.open()
    const row0 = b13Pair.node.store.log.get(0n)
    const h1 = C.entryHash(1n, 0n, row0.entryHash, util.ZERO_HASH, Buffer.from('uncommitted-seq1'))
    b13Pair.node.store.inTransaction(() => {
      b13Pair.node.store.log.putEntry({
        seq: 1n, entryView: 0n, prevHash: row0.entryHash, prevDigest: util.ZERO_HASH, entry: Buffer.from('uncommitted-seq1'), entryHash: h1,
      })
    })
    b13Pair.applyProc.db.prepare(
      'UPDATE monsterft_meta_apply SET seq = 1, entry_hash = ?, local_digest = ? WHERE id = 1',
    ).run(h1, Buffer.alloc(16, 9))
    await b13Pair.close()
    const b13Reopen = makeLocalPair('n0', peers, kps[0].secretKey, () => {}, b13Path, () => {}, {
      firstEver: false, walCheckpoint: false,
    })
    b13Reopen.node.on('error', () => {})
    let b13Err = null
    try { await b13Reopen.node.open() } catch (e) { b13Err = e } finally { await b13Reopen.close() }
    t.equal(b13Err?.code, api.ErrorCodes.REPAIR_CORRUPT, 'B13: out-of-order DB2 receipt (seq=1 while applied_seq=-1, commitSeq=-1) rejected with REPAIR_CORRUPT')
    const b13Check = new ProtocolStore(b13Path)
    b13Check.open()
    try {
      const m = b13Check.loadMeta()
      t.equal(m.receipt_seq, -1n, 'B13: DB1 monsterft_meta.receipt_seq was NOT mutated before rejection!')
      t.equal(m.pending_cmd_seq, null, 'B13: DB1 monsterft_meta.pending_cmd_seq stayed null!')
    } finally {
      b13Check.close()
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
  t.end()
})
