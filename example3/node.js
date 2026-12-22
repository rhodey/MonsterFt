import { randomUUID } from 'node:crypto'
import {
  MonsterNode,
  TcpCluster,
  udxClient,
  udxServer,
  generateKeyPair,
} from '../src2/index.js'

const nodeIds = ['1', '2', '3', '4']
const [id, superSocketPath, applySocketPath, databasePath] = process.argv.slice(3)

// Deterministic demo keys; generate and distribute real Ed25519 keys in production.
const keys = new Map(nodeIds.map((nodeId, index) => [nodeId, generateKeyPair(Buffer.alloc(32, index + 1))]))
const peers = Object.fromEntries(nodeIds.map((nodeId) => [nodeId, keys.get(nodeId).publicKey]))

const basePort = Number(process.env.MONSTERFT_PORT ?? 42000)
const tcpPeers = Object.fromEntries(nodeIds.map((nodeId, index) => [nodeId, {
  host: '127.0.0.1', port: basePort + index,
}]))

const cluster = new TcpCluster(id, tcpPeers)
cluster.on('error', (err) => {
  console.error(`${id}/tcp`, err.message, err)
  process.exit(1)
})
await cluster.open()

let applySocket = null
let applyClosed = false
const pendingToApply = []
let superSocket = null

const localSend = (to, frame) => {
  if (to === 'super') {
    superSocket.write(frame)
    return
  }
  if (to === 'apply') {
    if (applyClosed) { throw new Error('apply socket closed') }
    if (applySocket) { applySocket.write(frame) }
    else { pendingToApply.push(frame) }
    return
  }
  throw new Error(`unexpected local destination: ${to}`)
}

const send = (to, frame) => cluster.send(to, frame)
const node = new MonsterNode(id, peers, keys.get(id).secretKey, send, localSend, databasePath, {
  supervised: true,
})

cluster.on('message', (frame) => node.onReceive(frame))

// Bind direct 'node' <-> 'apply' UDS listener before connecting to 'super'.
const applyServer = await udxServer(applySocketPath, (socket) => {
  if (applySocket !== null) { socket.destroy(); return }
  applySocket = socket
  socket.on('data', (frame) => node.onReceive(frame, 'apply'))
  socket.on('error', (err) => console.error(`${id}/apply-socket`, err.message, err))
  socket.once('close', () => { applyClosed = true; applySocket = null })
  while (pendingToApply.length > 0) { socket.write(pendingToApply.shift()) }
}, (err) => {
  console.error(`${id}/apply-server`, err.message, err)
  process.exit(1)
})

superSocket = await udxClient(superSocketPath)
superSocket.on('data', (frame) => node.onReceive(frame, 'super'))
superSocket.on('error', (err) => {
  console.error(`${id}/super-socket`, err.message, err)
  process.exit(1)
})
superSocket.on('close', () => process.exit(node.isStopped ? 0 : 1))

let fatalExit = null
node.on('error', (err) => {
  console.error(`${id}/node`, err.message, err)
  // Give Supervisor time to receive sup_fatal and coordinate shutdown/repair.
  fatalExit ??= setTimeout(() => process.exit(1), 5_000)
})
node.on('close', () => {
  setImmediate(() => {
    applyServer.close()
    cluster.close().catch(() => {})
  })
})

try {
  const { mode } = await node.supervise()
  if (mode === 'start' && id === '1') {
    await node.awaitLeader(true)

    const requestId = randomUUID()
    const fact = { account: 'alice', balance: 42 }
    const postCommand = Buffer.from(JSON.stringify({
      method: 'POST', requestId, fact,
    }))
    const [postSeq, postResult] = await node.append(postCommand)
    console.log('POST', postSeq, postResult)

    const getCommand = Buffer.from(JSON.stringify({
      method: 'GET', requestId, observationId: randomUUID(),
    }))
    const [getSeq, getResult] = await node.append(getCommand)
    console.log('GET', getSeq, getResult)
    if (getResult.status !== 'confirmed') {
      throw new Error('the remote service did not confirm the fact')
    }
    // Demo complete; ask Supervisor to perform graceful shutdown.
    process.kill(process.ppid, 'SIGTERM')
  }
} catch (err) {
  if (!node.isStopped) { console.error(`${id}/node`, err.message, err) }
  fatalExit ??= setTimeout(() => process.exit(1), 5_000)
}
