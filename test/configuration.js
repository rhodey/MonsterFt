import test from 'tape'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { Gate, MonsterProc } from '../src/index.js'
import { openApplyDatabase } from '../src/storage.js'
import { encodeFrame, decodeFrame } from '../src/wire.js'
import { protocol } from './fixtures/protocol.js'
import { rpcId } from './fixtures/rpc-id.js'
import * as Err from '../src/error.js'

test('component membership and protocol configuration retain supported boundaries', (t) => {
  const noop = () => {}
  const invalid = (fn) => t.throws(fn, (err) => err.code === Err.ARGUMENT_ILLEGAL)
  for (const [id, nodes] of [
    ['', ['a', 'b', 'c']], [1, ['a', 'b', 'c']], ['d', ['a', 'b', 'c']],
    ['a', ['a', 'b']], ['a', ['a', 'a', 'b']], ['a', null], ['a', 'abc'],
    ['a', ['a', '', 'c']], ['a', ['a', 2, 'c']],
  ]) {
    invalid(() => new Gate(id, nodes, noop, noop))
    invalid(() => new MonsterProc('procA', id, nodes, noop, '/tmp/not-opened'))
  }
  for (const name of ['electionTimeout', 'appendTimeout', 'rpcMax', 'rpcMaxBytes']) {
    const minimum = name === 'electionTimeout' ? 10 : 1
    for (const value of [null, false, 0, -1, 1.5, NaN, Infinity, '100', 100n, minimum - 1]) {
      invalid(() => new MonsterProc('procA', 'a', ['a', 'b', 'c'], noop,
        '/tmp/not-opened', { [name]: value }))
    }
    const defaulted = new MonsterProc('procA', 'a', ['a', 'b', 'c'], noop,
      '/tmp/not-opened', { [name]: undefined })
    t.ok(defaulted._startup.opts[name] >= minimum, `${name}: undefined selects default`)
    const f = protocol({ [name]: minimum })
    t.equal(f.proc.engine.opts[name], minimum)
    f.close()
  }
  for (const quorum of [1, 4, 2.5, NaN, '3']) invalid(() => protocol({ quorum }))
  const f = protocol({ quorum: 3 })
  t.equal(f.proc.engine.quorum, 3, 'all-node quorum is allowed')
  f.close()
  t.end()
})

test('hello supplies repair settings before database opens with the same timing as Raft', (t) => {
  for (const [options, appendTimeout, rpcTimeout, retryms, repairPages, repairTimeout] of [
    [{}, 3_000, 450, 150, 1_024, 3_600_000],
    [{ appendTimeout: 83, electionTimeout: 730, repairPages: 17, repairTimeout: 32_000 },
      83, 219, 73, 17, 32_000],
    [{ electionTimeout: 10, repairPages: 0, repairTimeout: 0 }, 3_000, 3, 2, 0, 0],
  ]) {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-repair-settings-'))
    const databasePath = path.join(directory, 'node')
    const replies = new Map()
    const procs = []
    let apply
    let next = 0
    const request = (proc, type) => {
      const cid = rpcId(`settings-${++next}`)
      proc.onReceive(encodeFrame({ type, cid, seed: Buffer.alloc(16, 1) }), 'gate')
      return replies.get(cid)
    }
    try {
      for (const role of ['procA', 'procB']) {
        procs.push(new MonsterProc(role, 'a', ['a', 'b', 'c'], (_, frame) => {
          const reply = decodeFrame(frame)
          replies.set(reply.cid, reply)
        }, databasePath, options))
      }
      const settings = procs.map((proc) => {
        const hello = request(proc, 'hello')
        t.equal(hello.type, 'ack')
        t.equal(hello.appendTimeout, appendTimeout, 'hello supplies the public append deadline separately')
        t.deepEqual(hello.repair, {
          databasePath, repairPages, repairTimeout, rpcTimeout, retryms,
          rpcMax: 1024, rpcMaxBytes: 33_554_432,
        }, `${proc.role}: hello contains resolved repair settings`)
        t.equal(proc.db, null, 'hello does not need a database connection')
        t.equal(proc.engine, null, 'hello does not need a Raft engine')
        return hello.repair
      })
      t.deepEqual(fs.readdirSync(directory), [], 'hello creates no database files')
      for (const proc of procs) { t.equal(request(proc, 'open').type, 'ack') }
      apply = openApplyDatabase(databasePath, Buffer.alloc(16, 1))
      for (const type of ['capture', 'adopt', 'reconcile']) {
        for (const proc of procs) { t.equal(request(proc, type).type, 'ack') }
      }
      for (const [index, proc] of procs.entries()) {
        t.equal(proc.engine.opts.appendTimeout, appendTimeout, `${proc.role}: Raft retains its append timeout`)
        t.equal(proc.engine.rpcTimeout, settings[index].rpcTimeout,
          `${proc.role}: repair uses the resolved short RPC timeout`)
        t.equal(proc.engine.retryms, settings[index].retryms,
          `${proc.role}: Raft and repair use the same retry delay`)
      }
    } finally {
      for (const proc of procs) { proc.close() }
      apply?.close()
      fs.rmSync(directory, { recursive: true, force: true })
    }
  }
  t.end()
})

test('Gate firstEver option and FT_FIRST_EVER env var reject non-boolean or invalid values', (t) => {
  const noop = () => {}
  for (const firstEver of [null, 0, 1, 'true', '1']) {
    t.throws(() => new Gate('a', ['a', 'b', 'c'], noop, noop, { firstEver }),
      (err) => err.code === Err.ARGUMENT_ILLEGAL)
  }
  const prev = process.env.FT_FIRST_EVER
  try {
    for (const bad of ['', '2', 'true', 'yes']) {
      process.env.FT_FIRST_EVER = bad
      t.throws(() => new Gate('a', ['a', 'b', 'c'], noop, noop),
        (err) => err.code === Err.ARGUMENT_ILLEGAL)
    }
    for (const [val, expected] of [['0', false], ['1', true]]) {
      process.env.FT_FIRST_EVER = val
      const g = new Gate('a', ['a', 'b', 'c'], noop, noop)
      t.equal(g._firstEver, expected)
      g.stop()
    }
  } finally {
    if (prev === undefined) { delete process.env.FT_FIRST_EVER } else { process.env.FT_FIRST_EVER = prev }
  }
  t.end()
})
