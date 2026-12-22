import { mkdirSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { MonsterNode, MonsterApply, generateKeyPair } from '../src2/index.js'

const directory = process.env.MONSTERFT_DATA ?? fileURLToPath(new URL('data/', import.meta.url))
mkdirSync(directory, { recursive: true })

const nodeIds = ['1', '2', '3', '4']
// Deterministic demo keys; generate and distribute real Ed25519 keys in production.
const keys = new Map(nodeIds.map((id, index) => [id, generateKeyPair(Buffer.alloc(32, index + 1))]))
const peers = Object.fromEntries(nodeIds.map((id) => [id, keys.get(id).publicKey]))
const nodesById = new Map()

function createNode(id) {
  const send = (to, frame) => {
    return nodesById.get(to).onReceive(frame)
  }

  const apply = (db, data, view, seq, index) => {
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

  const local = new Map()
  const localSend = (from) => (to, frame) => {
    return local.get(to).onReceive(frame, from)
  }

  const databasePath = `${directory}/node-${id}.db`
  const node = new MonsterNode(id, peers, keys.get(id).secretKey, send, localSend('node'), databasePath)
  const applyProc = new MonsterApply(id, localSend('apply'), databasePath, apply)
  local.set('node', node)
  local.set('apply', applyProc)

  for (const [role, proc] of local) {
    proc.on('error', (err) => console.error(`${id}/${role}`, err))
  }

  nodesById.set(id, node)
  return { node, applyProc }
}

const members = nodeIds.map(createNode)
try {
  await Promise.all(members.map(({ node }) => node.open()))
  await Promise.all(members.map(({ node }) => node.awaitLeader(true)))

  const command = Buffer.from(JSON.stringify({
    type: 'increment',
    name: 'count',
  }))
  const [cmdSeq, value] = await members[0].node.append(command)
  console.log('count =', value)
} finally {
  await Promise.all(members.flatMap(({ node, applyProc }) => [node.close(), applyProc.close()]))
}
