import { rpcId } from './fixtures/rpc-id.js'
import test from 'tape'
import * as utilm from '../src/utilm.js'
import * as utilr from '../src/repair/utilr.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'
import { protocol } from './fixtures/protocol.js'

const nodes = ['a', 'b', 'c']
const illegal = (code) => (err) => err instanceof Err.ErrorWithCode && err.code === code
const command = (changes={}) => ({
  type: 'cmd', items: [], matchIndex: [0n, 0n, 0n],
  scrub: { start: 17, count: 16, cycleEnd: 100 }, ...changes,
})
const execute = (entry=command()) => ({
  ...entry, type: 'execute', cid: rpcId('scrub'), term: 1n, seq: 1n,
  tickCount: 2n, entryHash: Buffer.alloc(16),
})

test('scrub configuration defaults to enabled and supports either interval', (t) => {
  const defaults = { pages: 4_096, intervalCmd: null, intervalMs: 2_000 }
  t.deepEqual(utilr.normalizeScrubOptions({}), defaults, 'omitted settings enable the default timer interval')
  t.deepEqual(utilr.normalizeScrubOptions({
    scrubPages: undefined, scrubIntervalCmd: undefined, scrubIntervalMs: undefined,
  }), defaults, 'explicit undefined settings also use defaults')
  for (const [options, expected] of [
    [{}, defaults],
    [{ scrubPages: 16 }, { ...defaults, pages: 16 }],
    [{ scrubIntervalCmd: 200 }, { ...defaults, intervalCmd: 200n }],
    [{ scrubIntervalMs: 1000 }, { ...defaults, intervalMs: 1000 }],
    [{ scrubPages: 16, scrubIntervalCmd: 100, scrubIntervalMs: 0 },
      { pages: 16, intervalCmd: 100n, intervalMs: null }],
    [{ scrubPages: 16, scrubIntervalCmd: 0, scrubIntervalMs: 1000 },
      { pages: 16, intervalCmd: null, intervalMs: 1000 }],
    [{ scrubPages: 16, scrubIntervalCmd: 100, scrubIntervalMs: 1000 },
      { pages: 16, intervalCmd: 100n, intervalMs: 1000 }],
  ]) {
    t.deepEqual(utilr.normalizeScrubOptions(options), expected, 'partial settings preserve the other defaults')
    const f = protocol({ scrubPages: undefined, ...options })
    try {
      t.deepEqual(f.proc.engine.scrub, expected, 'MonsterProc passes configuration to the protocol')
      t.equal(f.proc.engine.scrubPageCount,
        Number(f.db2.prepare('PRAGMA page_count').get().page_count), 'startup initializes the cached DB2 size')
    } finally { f.close() }
  }
  t.deepEqual(utilr.normalizeScrubOptions({ scrubPages: 0xfffffffe, scrubIntervalCmd: Number.MAX_SAFE_INTEGER }),
    { pages: 0xfffffffe, intervalCmd: BigInt(Number.MAX_SAFE_INTEGER), intervalMs: 2_000 },
    'largest supported page count and exact command interval are accepted')
  t.end()
})

test('zero scrub pages disables scheduling and ignores both intervals', (t) => {
  for (const intervals of [
    {}, { scrubIntervalCmd: 100, scrubIntervalMs: 30_000 },
    { scrubIntervalCmd: 0, scrubIntervalMs: 0 },
    { scrubIntervalCmd: -1, scrubIntervalMs: null },
  ]) {
    t.equal(utilr.normalizeScrubOptions({ scrubPages: 0, ...intervals }), null,
      'the zero page budget disables both triggers regardless of their settings')
  }
  const f = protocol({ scrubPages: 0, scrubIntervalCmd: 100, scrubIntervalMs: 30_000 })
  try {
    t.equal(f.proc.engine.scrub, null, 'Proc receives disabled scheduling')
  } finally { f.close() }
  t.end()
})

test('scrub configuration rejects unusable budgets and two disabled intervals', (t) => {
  for (const options of [
    { scrubIntervalMs: 0 },
    { scrubPages: 16, scrubIntervalCmd: 0, scrubIntervalMs: 0 },
    { scrubPages: 0xffffffff, scrubIntervalCmd: 1 },
    ...['scrubPages', 'scrubIntervalCmd', 'scrubIntervalMs'].flatMap((name) =>
      [-1, 0.5, Number.MAX_SAFE_INTEGER + 1, Infinity, NaN, null, false, '100', 100n].map((value) =>
        ({ scrubPages: 16, scrubIntervalCmd: 100, [name]: value }))),
  ]) {
    t.throws(() => utilr.normalizeScrubOptions(options), illegal(Err.ARGUMENT_ILLEGAL),
      'configuration requires a positive page budget and at least one positive interval')
  }
  t.throws(() => protocol({ scrubPages: 16, scrubIntervalCmd: 0, scrubIntervalMs: 0 }),
    illegal(Err.ARGUMENT_ILLEGAL), 'two disabled intervals fail real Proc startup when scrubbing is enabled')
  t.end()
})

test('internal scrub commands carry an exact standalone page range through the wire', (t) => {
  const node = { nodes, quorum: 2 }
  for (const range of [
    { start: 1, count: 1, cycleEnd: 1 },
    { start: 17, count: 16, cycleEnd: 100 },
    { start: 97, count: 4, cycleEnd: 100 },
    { start: 0xfffffffe, count: 1, cycleEnd: 0xfffffffe },
  ]) {
    const entry = command({ scrub: range })
    t.doesNotThrow(() => utilm.validateCmdEntry(node, entry, 1n), 'committed range is valid')
    const request = wire.decodeFrame(wire.encodeFrame(execute(entry)))
    t.deepEqual(utilm.validateApplyRequest(request).scrub, range,
      'Apply receives the exact committed range, including its cycle boundary')
  }
  const application = command({ items: [Buffer.from('user command')], scrub: undefined })
  t.doesNotThrow(() => utilm.validateCmdEntry(node, application, 1n), 'ordinary CMD remains valid')
  t.doesNotThrow(() => utilm.validateApplyRequest(execute(application)), 'ordinary Apply execution remains valid')
  for (const entry of [
    command({ items: [Buffer.from('user command')] }),
    command({ scrub: undefined }),
    ...[
      { start: 0, count: 1, cycleEnd: 100 },
      { start: 1, count: 0, cycleEnd: 100 },
      { start: 97, count: 5, cycleEnd: 100 },
      { start: 101, count: 1, cycleEnd: 100 },
      { start: 1, count: 1, cycleEnd: 0xffffffff },
    ].map((scrub) => command({ scrub })),
  ]) {
    t.throws(() => utilm.validateCmdEntry(node, entry, 1n), illegal(Err.MONSTER_CORRUPT),
      'invalid range or mixed application/scrub CMD is rejected in the log')
    t.throws(() => utilm.validateApplyRequest(execute(entry)), illegal(Err.RPC_ILLEGAL),
      'the same invalid work cannot pass Apply request validation')
  }
  t.end()
})

test('startup carries a bounded page count from Apply ready to ordered Proc start', (t) => {
  const ready = { type: 'ready', cid: rpcId('ready') }
  const reply = { type: 'ack', cid: rpcId('ready'), pageCount: 4 }
  t.equal(utilm.validateLocalAckErr(reply, ready, 'apply'), reply, 'ready returns the initial DB2 size')
  const start = { type: 'start', cid: rpcId('start'), tickCount: 1n, timems: 0, frame: wire.encodeFrame(reply) }
  const parsed = utilm.parseProcRequest(start, 'a', nodes)
  t.equal(parsed.message, start, 'the raw ready frame travels in the existing ordered start input')
  t.equal(parsed.pageCount, reply.pageCount, 'Proc verifies and extracts the initial DB2 size directly')
  const tampered = Buffer.from(start.frame)
  tampered[tampered.length - 1] ^= 0xff
  t.throws(() => utilm.parseProcRequest({ ...start, frame: tampered }, 'a', nodes),
    illegal(Err.FRAME_CORRUPT), 'a corrupted start ready frame fails checksum verification')
  for (const pageCount of [undefined, 0, -1, 1.5, 0xffffffff, 4n]) {
    t.throws(() => utilm.validateLocalAckErr({ ...reply, pageCount }, ready, 'apply'),
      illegal(Err.RPC_ILLEGAL), 'invalid ready size is rejected')
    t.throws(() => utilm.parseProcRequest({ ...start, frame: wire.encodeFrame({ ...reply, pageCount }) }, 'a', nodes),
      illegal(Err.RPC_ILLEGAL), 'invalid size cannot enter ordered protocol state')
  }
  t.end()
})
