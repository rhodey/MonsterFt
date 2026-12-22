import { mkdirSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { Supervisor, UdxRouter } from '../src2/index.js'

const nodeIds = ['1', '2', '3', '4']
const roles = ['node', 'apply']
const id = process.argv[2]
if (!nodeIds.includes(id)) { throw new Error('usage: node example3/entry.js 1|2|3|4') }
const exitWithError = (err) => {
  console.error(`${id}/entry`, err.message, err)
  process.exit(1)
}

const serverUrl = process.env.MONSTERFT_FACT_URL
if (!serverUrl) { throw new Error('MONSTERFT_FACT_URL is required; use example3/entry.sh') }
const directory = process.env.MONSTERFT_DATA ?? fileURLToPath(new URL('data/', import.meta.url))
mkdirSync(directory, { recursive: true })

const supervisor = new Supervisor(async () => {
  const local = new UdxRouter(roles)
  local.on('message', (from, frame) => supervisor.onReceive(frame, from))
  local.on('error', (err) => console.error(`${id}/udx`, err))

  const stop = () => local.stop()
  const cleanup = () => local.close()

  try {
    await local.open()
    const databasePath = `${directory}/node-${id}.db`
    const applySocket = `${local.directory}/na`
    const children = Object.fromEntries(roles.map((role) => [role, {
      file: new URL(`${role}.js`, import.meta.url),
      args: role === 'apply'
        ? [id, local.paths[role], applySocket, databasePath, serverUrl]
        : [id, local.paths[role], applySocket, databasePath],
    }]))

    return {
      localSend: (to, frame) => local.send(to, frame),
      children,
      ready: (needed) => local.ready(needed),
      failed: local.failed,
      stop,
      cleanup,
    }
  } catch (err) {
    stop()
    await cleanup().catch(exitWithError)
    throw err
  }
})
supervisor.on('error', (err) => {
  if (supervisor.isStopped) { exitWithError(err) }
  console.error(`${id}/supervisor`, err)
})

let stopping = false
let closeWork
const stopped = Promise.withResolvers()
const close = () => {
  if (closeWork) { return closeWork }
  stopping = true
  closeWork = supervisor.close(true).finally(() => stopped.resolve())
  return closeWork
}
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => close().catch(exitWithError))
}

try {
  await supervisor.open()
  await stopped.promise
} catch (err) {
  if (!stopping) { console.error(err); process.exitCode = 1 }
} finally {
  await close().catch(exitWithError)
}
