import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'tape'
import * as api from '../src2/index.js'
import * as C from '../src2/crypto.js'
import { ApplyRunner } from '../src2/apply.js'
import { randomGeneration, databasePaths } from '../src2/storage.js'
import { RepairDb1 } from '../src2/repair/repair-db1.js'

test('public API: exports, 3f+1 tier defaults, and quorum/key validation', (t) => {
  t.equal(typeof api.MonsterNode, 'function', 'MonsterNode exported')
  t.equal(typeof api.Supervisor, 'function', 'Supervisor exported')
  t.equal(typeof api.TcpCluster, 'function', 'TcpCluster exported')
  t.equal(typeof api.tcpServer, 'function', 'tcpServer exported')
  t.equal(typeof api.tcpClient, 'function', 'tcpClient exported')
  t.equal(typeof api.generateKeyPair, 'function', 'generateKeyPair exported')
  t.equal(typeof api.publicKeyFromSecret, 'function', 'publicKeyFromSecret exported')
  t.equal(typeof api.verifySyncQc, 'function', 'verifySyncQc exported')
  t.equal(typeof api.ErrorWithCode, 'function', 'ErrorWithCode exported')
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
    new api.MonsterNode('n0', peers, kps[1].secretKey, () => {}, '/tmp/unused', () => {})
  } catch (err) {
    mismatchErr = err
  }
  t.equal(mismatchErr?.code, api.ErrorCodes.ARGUMENT_ILLEGAL, 'mismatched secretKey rejected with ARGUMENT_ILLEGAL')

  // Unsafe quorum option rejected in MonsterNode constructor.
  let qErr = null
  try {
    new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, '/tmp/unused', () => {}, { quorum: 2 })
  } catch (err) {
    qErr = err
  }
  t.equal(qErr?.code, api.ErrorCodes.ARGUMENT_ILLEGAL, 'unsafe quorum rejected in MonsterNode')

  // v1 option parity: applyTimeout defaults to 2 * appendTimeout; repairPages=0/repairTimeout=0 disables repair;
  // viewChangeTimeout is strictly derived (floor(viewTimeout / 3)).
  const node = new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, '/tmp/unused', () => {}, {
    viewTimeout: 900,
    viewChangeTimeout: 99_999, // ignored: strictly derived
    appendTimeout: 4_000,
    repairPages: 0,
    repairTimeout: 0,
  })
  t.equal(node.applyTimeout, 8_000, 'applyTimeout defaults to 2 * appendTimeout')
  t.equal(node.opts.viewChangeTimeout, 300, 'viewChangeTimeout is strictly derived as floor(viewTimeout / 3)')
  t.equal(node.opts.repairPages, 0, 'repairPages=0 with repairTimeout=0 accepted to disable repair')
  t.equal(node.opts.repairTimeout, 0, 'repairTimeout=0 accepted when repairPages=0')

  t.throws(
    () => new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, '/tmp/unused', () => {}, { repairPages: 0, repairTimeout: 100 }),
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

  const nodeA = new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, dbPath, () => {}, {
    firstEver: true,
    walCheckpoint: false,
    tickInterval: 10,
  })
  const nodeB = new api.MonsterNode('n0', peers, kps[0].secretKey, () => {}, dbPath, () => {}, {
    firstEver: false,
    walCheckpoint: false,
    tickInterval: 10,
  })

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
    await nodeA.close().catch(() => {})
    await nodeB.close().catch(() => {})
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
