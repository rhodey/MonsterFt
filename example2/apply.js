import { MonsterApply, udxClient } from '../src2/index.js'

const [id, superSocketPath, applySocketPath, databasePath] = process.argv.slice(3)

const apply = (db, data, view, seq) => {
  if (seq === 0n) {
    db.exec(`
      CREATE TABLE IF NOT EXISTS counters (
        name TEXT PRIMARY KEY NOT NULL,
        value INTEGER NOT NULL
      ) STRICT
    `)
    return
  }

  const command = JSON.parse(data.toString())
  if (command.type !== 'increment') {
    throw new Error(`unknown command: ${command.type}`)
  }

  db.prepare(`
    INSERT INTO counters (name, value) VALUES (?, 1)
      ON CONFLICT (name) DO UPDATE SET value = value + 1
  `).run(command.name)

  return db.prepare(
    'SELECT value FROM counters WHERE name = ?',
  ).get(command.name).value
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
