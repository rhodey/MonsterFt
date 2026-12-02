import { MonsterProc, udxClient, ErrorCodes } from '../src/index.js'

const nodeIds = ['1', '2', '3']
const [id, socketPath, databasePath] = process.argv.slice(2)
const socket = await udxClient(socketPath)
const localSend = (to, frame) => {
  if (to !== 'gate') { throw new Error(`unexpected local destination: ${to}`) }
  socket.write(frame)
}

const opts = { electionTimeout: 100 }
const proc = new MonsterProc(
  'procC', id, nodeIds, localSend, databasePath, opts
)

let repairExit = null
proc.on('error', (err) => {
  console.error(`${id}/procC`, err.message, err)
  if ([ErrorCodes.REPAIR_STARTUP, ErrorCodes.REPAIR_NO_QUORUM, ErrorCodes.REPAIR_OUTSIDE, ErrorCodes.REPAIR_NO_REPL].includes(err.code)) {
    // Gate/Supervisor coordinates repair shutdown; bound the wait if it cannot.
    repairExit ??= setTimeout(() => process.exit(1), 5_000)
  } else { process.exit(1) }
})
socket.on('data', (frame) => proc.onReceive(frame, 'gate'))
socket.on('error', (err) => {
  console.error(`${id}/procC/socket`, err.message, err)
  process.exit(1)
})
socket.on('close', () => process.exit(1))
