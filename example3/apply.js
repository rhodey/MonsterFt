import { MonsterApply, udxClient } from '../src2/index.js'

const [id, superSocketPath, applySocketPath, databasePath, serverUrl] = process.argv.slice(3)

const requestJson = async (url, options) => {
  const response = await fetch(url, options)
  const value = await response.json()
  if (!response.ok) { throw new Error(value.error) }
  return value
}

const apply = async (db, data, view, seq) => {
  if (seq === 0n) { return }

  const command = JSON.parse(data.toString())
  if (command.method === 'POST') {
    return requestJson(serverUrl, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'MonsterFt-Node-Id': id,
      },
      body: JSON.stringify({ requestId: command.requestId, fact: command.fact }),
    })
  }
  if (command.method === 'GET') {
    const url = new URL(serverUrl)
    url.searchParams.set('requestId', command.requestId)
    url.searchParams.set('observationId', command.observationId)
    return requestJson(url)
  }
  throw new Error(`unknown method: ${command.method}`)
}

// Connect direct 'apply' <-> 'node' UDS before announcing ready to 'super'.
const nodeSocket = await udxClient(applySocketPath)
const superSocket = await udxClient(superSocketPath)

const localSend = (to, frame) => {
  if (to === 'node') { nodeSocket.write(frame); return }
  if (to === 'super') { superSocket.write(frame); return }
  throw new Error(`unexpected local destination: ${to}`)
}

const proc = new MonsterApply(id, localSend, databasePath, apply, {
  supervised: true,
})

let fatalExit = null
proc.on('error', (err) => {
  console.error(`${id}/apply`, err.message, err)
  // Give Supervisor time to receive sup_fatal and coordinate shutdown.
  fatalExit ??= setTimeout(() => process.exit(1), 5_000)
})

nodeSocket.on('data', (frame) => proc.onReceive(frame, 'node'))
nodeSocket.on('error', (err) => {
  console.error(`${id}/apply/node-socket`, err.message, err)
  process.exit(1)
})
nodeSocket.on('close', () => { if (!proc.isStopped) { process.exit(1) } })

superSocket.on('data', (frame) => proc.onReceive(frame, 'super'))
superSocket.on('error', (err) => {
  console.error(`${id}/apply/super-socket`, err.message, err)
  process.exit(1)
})
superSocket.on('close', () => process.exit(proc.isStopped ? 0 : 1))

proc.start()
