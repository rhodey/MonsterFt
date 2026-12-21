import test from 'tape'
import * as api from '../src2/index.js'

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
